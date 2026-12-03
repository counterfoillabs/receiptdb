"""Every outbound HTTP call's answer, read with a size cap and an overall deadline (GB-16).

httpx reads a whole answer into memory, and its timeout is per read: a receiver that answers without end (compromised,
or a proxy's error page in a loop) grew the API process until it was killed, and held the calling thread meanwhile.
`call` streams the answer instead and stops at `cap` bytes, and gives up once the answer has taken `deadline` seconds:

- a sender that keeps only a line of the answer (webhooks, the SIEM, span and lineage sinks, Sombra's results) passes
  `truncate=True`: the status and the first `cap` bytes are what it gets, the rest is never read;
- a caller that parses the answer (a model's reply, an embeddings batch, a scanner's verdict, OneTrust's pages) gets
  `AnswerTooLarge` past its cap, since a cut JSON document is no answer.

Either way the connection is closed with the stream, unread. Both errors are httpx's (`AnswerTooLarge` an
`httpx.HTTPError`, `AnswerTooSlow` an `httpx.TimeoutException`), so every caller's handling of an unreachable endpoint
takes them as it is. A client without `stream` (a test's stand-in) is called as before.

The deadline covers the whole call, connecting, TLS, the request, the status line and headers included, not only the
body: every network operation of the client's connections (`_DeadlineStream`, installed on its transports once by
`_guard`) waits at most until the deadline of the call on that thread, whatever the client's own per-operation
timeout, and past it raises httpx's timeout. A server that drips its headers a byte at a time is cut off at the
deadline, on a new connection or a kept-alive one. `_guard` reaches httpx's transport for its connection pool's
network backend (`HTTPTransport._pool._network_backend`, httpcore's documented extension point, which httpx doesn't
expose); a transport without one (a test's MockTransport) is left as it is, and the body's deadline still holds. An
httpx whose `HTTPTransport` keeps its pool elsewhere would leave the status line and headers under the client's
per-read timeout only: `_guard_transport` says so in the log, once, and tests/test_webhooks.py fails on it (uv.lock
pins the httpx the images ship). Resolving the host's name is the system resolver's, under its own timeouts.

httpx is the server extra's: this module is imported by the code that sends, never at a core install's import.
"""

import functools
import logging
import sys
import threading
import time

import httpx

log = logging.getLogger("receiptdb.outbound")

SINK_CAP = 64 * 1024  # what a sender keeps of an answer is its first line: 64 KiB is plenty
JSON_CAP = 16 * 1024 * 1024  # a model's reply, a scanner's verdict, a page of DSR requests
EMBEDDINGS_CAP = 256 * 1024 * 1024  # a batch of vectors: 1,000 texts of 3,072 floats is about 60 MB as JSON
DEADLINE = 60.0  # seconds for a whole answer unless the caller says otherwise


class AnswerTooLarge(httpx.HTTPError):
    """The answer ran past the caller's cap: it was not read further."""


class AnswerTooSlow(httpx.TimeoutException):
    """The answer took longer than the caller's deadline as a whole, however steadily it arrived."""


class ClientFailed(httpx.TransportError):
    """The HTTP client raised something of its own while sending or reading (a bug in it or its TLS stack): no answer
    came, so a caller takes it as it takes an unreachable endpoint (a delivery as an outage, GB-9), never as a fault
    of what it was sending."""


def call(client, method: str, url: str, *, cap: int = SINK_CAP, deadline: float = DEADLINE, truncate: bool = False,
         **kw) -> httpx.Response:
    """`client.request(method, url, **kw)`, its answer read to at most `cap` bytes (decoded) within `deadline`
    seconds. Past the cap: the first `cap` bytes with `truncate`, else AnswerTooLarge."""
    stream = getattr(client, "stream", None)
    try:
        if stream is None:  # a stand-in with only the verbs
            return getattr(client, method.lower())(url, **kw)
        _guard(client)
        start = time.monotonic()
        outer = getattr(_call, "deadline", None)
        _call.deadline = start + deadline if outer is None else min(outer, start + deadline)
        try:
            return _read(stream, method, url, cap, deadline, truncate, start, kw)
        except httpx.TimeoutException as e:
            if time.monotonic() - start >= deadline and not isinstance(e, AnswerTooSlow):
                raise AnswerTooSlow(f"{method} {_where(url)}: no whole answer within {deadline:g} s") from e
            raise
        finally:
            _call.deadline = outer
    except (httpx.HTTPError, OSError):
        raise
    except Exception as e:  # noqa: BLE001 - the client's own failure (a bug in it or its TLS stack): no answer came
        raise ClientFailed(f"{method} {_where(url)}: the HTTP client failed: {type(e).__name__}: {e}") from e


def _read(stream, method, url, cap, deadline, truncate, start, kw) -> httpx.Response:
    with stream(method, url, **kw) as r:
        body = bytearray()
        for part in r.iter_bytes():
            body += part
            if len(body) > cap:
                if not truncate:
                    raise AnswerTooLarge(f"{method} {_where(url)}: the answer is longer than {cap} bytes; "
                                         "not read further")
                del body[cap:]
                break
            if time.monotonic() - start > deadline:
                raise AnswerTooSlow(f"{method} {_where(url)}: the answer took longer than {deadline:g} s",
                                    request=r.request)
        headers = [(k, v) for k, v in r.headers.multi_items()
                   if k.lower() not in ("content-encoding", "content-length", "transfer-encoding")]
        return httpx.Response(r.status_code, headers=headers, content=bytes(body), request=r.request,
                              extensions=r.extensions)


_call = threading.local()  # the deadline (monotonic) of the call this thread is making, if any


def _left(kind: type[Exception], timeout: float | None) -> float | None:
    """A network operation's timeout on this thread: the client's, cut to what the call's deadline leaves."""
    end = getattr(_call, "deadline", None)
    if end is None:
        return timeout
    left = end - time.monotonic()
    if left <= 0:
        raise kind("the call's deadline passed")
    return left if timeout is None else min(timeout, left)


class _DeadlineStream:
    """A connection whose every read, write and TLS handshake waits no longer than the call's deadline (GB-16).
    `core` is the httpcore the pool is (httpcore, or the httpcore2 under Anthropic's SDK): its timeouts are raised."""

    def __init__(self, inner, core):
        self._inner, self._core = inner, core

    def read(self, max_bytes: int, timeout: float | None = None) -> bytes:
        return self._inner.read(max_bytes, _left(self._core.ReadTimeout, timeout))

    def write(self, buffer: bytes, timeout: float | None = None) -> None:
        return self._inner.write(buffer, _left(self._core.WriteTimeout, timeout))

    def close(self) -> None:
        self._inner.close()

    def start_tls(self, ssl_context, server_hostname=None, timeout=None):
        return _DeadlineStream(self._inner.start_tls(ssl_context, server_hostname,
                                                     _left(self._core.ConnectTimeout, timeout)), self._core)

    def get_extra_info(self, info: str):
        return self._inner.get_extra_info(info)


class _DeadlineBackend:
    """Connections made under the call's deadline, each a `_DeadlineStream`."""

    def __init__(self, inner, core):
        self._inner, self._core = inner, core

    def connect_tcp(self, host, port, timeout=None, local_address=None, socket_options=None):
        return _DeadlineStream(self._inner.connect_tcp(host, port, _left(self._core.ConnectTimeout, timeout),
                                                       local_address, socket_options), self._core)

    def connect_unix_socket(self, path, timeout=None, socket_options=None):
        return _DeadlineStream(self._inner.connect_unix_socket(path, _left(self._core.ConnectTimeout, timeout),
                                                               socket_options), self._core)

    def sleep(self, seconds: float) -> None:
        self._inner.sleep(seconds)


_unguarded: set[str] = set()  # the transport classes already reported as not guardable


def _guard_transport(t) -> bool:
    """Put a transport's connections under the call's deadline, once (`HTTPTransport._pool._network_backend`). False
    for a transport with no such backend: a test's stand-in, or a network transport of an HTTP library that keeps its
    pool elsewhere, which is said in the log once, never passed over in silence."""
    pool = getattr(t, "_pool", None)
    backend = getattr(pool, "_network_backend", None)
    if backend is None:
        name = f"{type(t).__module__}.{type(t).__qualname__}"
        if type(t).__name__ == "HTTPTransport" and name not in _unguarded:
            _unguarded.add(name)
            log.warning("%s has no `_pool._network_backend` in this version: outbound calls' status line and headers "
                        "are bounded by the client's per-read timeout only, not by the call's deadline (the body's "
                        "deadline and size cap still hold); use the httpx version ReceiptDB is locked with", name)
        return False
    if not isinstance(backend, _DeadlineBackend):
        core = sys.modules[type(pool).__module__.split(".")[0]]  # the pool's own package, loaded with its class
        pool._network_backend = _DeadlineBackend(backend, core)
    return True


def _guard(client) -> None:
    """Put the client's transports' connections under the call's deadline, once per transport."""
    own = getattr(client, "_transport", None)
    if own is None and isinstance(client, httpx.Client) and "httpx.Client" not in _unguarded:
        _unguarded.add("httpx.Client")
        log.warning("httpx.Client has no `_transport` in this version: outbound calls' status line and headers are "
                    "bounded by the client's per-read timeout only, not by the call's deadline (the body's deadline "
                    "and size cap still hold); use the httpx version ReceiptDB is locked with")
    for t in [own, *getattr(client, "_mounts", {}).values()]:
        _guard_transport(getattr(t, "inner", t))


class _Deadline:
    """`with _Deadline(end):` the network operations of this thread wait no longer than `end` (monotonic), or an
    outer call's, if sooner."""

    def __init__(self, end: float | None):
        self.end = end

    def __enter__(self):
        self.outer = getattr(_call, "deadline", None)
        if self.end is not None:
            _call.deadline = self.end if self.outer is None else min(self.outer, self.end)

    def __exit__(self, *exc):
        _call.deadline = self.outer


def _module(name: str):
    """An HTTP library the guard knows, imported under its literal name: no caller's text names a module to import."""
    if name == "httpx":
        return httpx
    if name == "httpx2":
        import httpx2  # Anthropic's SDK's, there when the SDK is
        return httpx2
    raise ValueError(f"the outbound guard knows httpx and httpx2 (Anthropic's SDK's), not {name!r}")


@functools.cache
def _library(name: str):
    """The guarded transport, and its two errors, for an HTTP library (`httpx`, or `httpx2`, Anthropic's SDK's): a
    request through it is bounded as `call` bounds one, and its errors are that library's, so the code using the
    client (an SDK's retry loop, a connector's error handling) takes them as its own timeouts and errors."""
    lib = _module(name)
    if name == "httpx":
        too_large, too_slow = AnswerTooLarge, AnswerTooSlow
    else:
        too_large = type("AnswerTooLarge", (AnswerTooLarge, lib.HTTPError), {"__doc__": AnswerTooLarge.__doc__})
        too_slow = type("AnswerTooSlow", (AnswerTooSlow, lib.TimeoutException), {"__doc__": AnswerTooSlow.__doc__})

    class CappedStream(lib.SyncByteStream):
        """A body read under its request's deadline, refused past `cap` bytes as they arrive: decoded bytes when the
        answer was compressed (`handle_request` decodes it), so a small compressed answer can't unpack past the cap."""

        def __init__(self, inner, cap: int | None, end: float | None, where: str):
            self.inner, self.cap, self.end, self.where = inner, cap, end, where

        def __iter__(self):
            n, parts = 0, iter(self.inner)
            while True:
                with _Deadline(self.end):  # around each read only: never left set on the thread between parts
                    try:
                        part = next(parts)
                    except StopIteration:
                        return
                    except lib.TimeoutException as e:
                        if self.end is not None and time.monotonic() >= self.end:
                            raise too_slow(f"{self.where}: the answer took longer than the call's deadline") from e
                        raise
                n += len(part)
                if self.cap is not None and n > self.cap:
                    raise too_large(f"{self.where}: the answer is longer than {self.cap} bytes; not read further")
                if self.end is not None and time.monotonic() > self.end:
                    raise too_slow(f"{self.where}: the answer took longer than the call's deadline")
                yield part

        def close(self) -> None:
            close = getattr(self.inner, "close", None)
            if close is not None:
                close()

    class Decoded:
        """A compressed answer's body as the library decodes it, part by part."""

        def __init__(self, response):
            self.response = response

        def __iter__(self):
            return self.response.iter_bytes()

        def close(self) -> None:
            self.response.close()

    class Guarded(lib.BaseTransport):
        __doc__ = GUARDED_DOC

        def __init__(self, inner=None, *, cap: int | None = JSON_CAP, deadline: float | None = DEADLINE, **transport_kw):
            self.inner = inner if inner is not None else lib.HTTPTransport(**transport_kw)
            self.cap, self.deadline = cap, deadline
            _guard_transport(self.inner)

        def handle_request(self, request):
            own = request.extensions.get("outbound") or {}
            deadline, cap = own.get("deadline", self.deadline), own.get("cap", self.cap)
            end = time.monotonic() + deadline if deadline is not None else None
            where = f"{request.method} {_where(request.url)}"
            try:
                with _Deadline(end):
                    response = self.inner.handle_request(request)
            except lib.TimeoutException as e:
                if end is not None and time.monotonic() >= end:
                    raise too_slow(f"{where}: no whole answer within {deadline:g} s", request=request) from e
                raise
            headers, body = response.headers, response.stream
            if cap is not None and "content-encoding" in headers:
                # the cap is on what the client would hold: decoded here and counted decoded, as `call` counts
                headers = [(k, v) for k, v in headers.multi_items()
                           if k.lower() not in ("content-encoding", "content-length")]
                body = Decoded(response)
            return lib.Response(response.status_code, headers=headers,
                                stream=CappedStream(body, cap, end, where), extensions=response.extensions)

        def close(self) -> None:
            self.inner.close()

    Guarded.__name__ = Guarded.__qualname__ = "GuardedTransport"
    return Guarded, too_large, too_slow


GUARDED_DOC = """`call`'s bounds for a client whose calls are made by code that isn't ours (an SDK) or by many call
    sites (Enterprise's connectors, engines, identity provider and Vault): each request's whole exchange, connecting
    to the last byte of the body, within `deadline` seconds, and its body refused past `cap` bytes. A request may set
    its own in `extensions["outbound"]` (`{"deadline": None, "cap": None}` for a feed that is meant to stay open: it is
    then bounded by its client's per-read timeout). `inner` is the network (an `HTTPTransport`, its connections put
    under the deadline) or a test's transport."""


def GuardedTransport(inner=None, *, cap: int | None = JSON_CAP, deadline: float | None = DEADLINE, **transport_kw):
    """An httpx transport with `call`'s bounds on every request (`GUARDED_DOC`)."""
    return _library("httpx")[0](inner, cap=cap, deadline=deadline, **transport_kw)


TRANSPORT_KW = ("verify", "cert", "trust_env", "http1", "http2", "limits")  # a client's settings that are its transport's


def client(library: str = "httpx", *, cap: int | None = JSON_CAP, deadline: float | None = DEADLINE, inner=None,
           **client_kw):
    """A client of `library` (`httpx`, or an SDK's own: `httpx2` for Anthropic's) whose every request is bounded as
    `GuardedTransport` bounds one. It is made as the library makes its own client, and its transports are then put
    under the guard, so the environment's proxies (HTTPS_PROXY, ALL_PROXY, NO_PROXY) and CA bundle apply as they do
    to any client of the library: a client given a `transport=` ignores the environment's proxies, and a deployment
    whose way out is a proxy would reach nothing. `inner` is a test's transport in the network's place."""
    lib = _module(library)
    guarded = _library(library)[0]
    if inner is not None:
        return lib.Client(transport=guarded(inner, cap=cap, deadline=deadline), **client_kw)
    made = lib.Client(**client_kw)
    own, mounts = getattr(made, "_transport", None), getattr(made, "_mounts", None)
    if not isinstance(own, lib.BaseTransport) or not isinstance(mounts, dict):
        # a version of the library that keeps its transports elsewhere: bounded without the environment's proxies
        # rather than unbounded with them, and said
        made.close()
        log.warning("%s.Client has no `_transport` and `_mounts` in this version: this client is bounded, and doesn't "
                    "read the environment's proxies; use the version ReceiptDB is locked with", library)
        of_transport = {k: client_kw.pop(k) for k in TRANSPORT_KW if k in client_kw}
        return lib.Client(transport=guarded(cap=cap, deadline=deadline, **of_transport), **client_kw)
    made._transport = guarded(own, cap=cap, deadline=deadline)
    made._mounts = {pattern: t if t is None else guarded(t, cap=cap, deadline=deadline) for pattern, t in mounts.items()}
    return made


def sdk_client(library: str, *, cap: int | None = JSON_CAP, deadline: float, timeout: float):
    """A client of `library` (an SDK's own HTTP library: `httpx2` for Anthropic's) whose requests are bounded as
    `call` bounds one: `timeout` for each phase, `deadline` for the whole exchange, `cap` bytes of answer."""
    return client(library, cap=cap, deadline=deadline, timeout=timeout)


def guarded(http) -> bool:
    """Whether every transport of `http` (a client made by `client`) is the guard over a network transport whose
    connections are under the deadline: what a test asserts, so an HTTP library's upgrade can't unbound it unseen."""
    transports = [getattr(http, "_transport", None), *[t for t in getattr(http, "_mounts", {}).values() if t is not None]]
    return all(type(t).__name__ == "GuardedTransport" and _guard_transport(t.inner) for t in transports)


def _where(url) -> str:
    """The URL's scheme, host and port: never its credentials, path or query (a token may ride there)."""
    from urllib.parse import urlsplit
    try:
        u = urlsplit(str(url))
        return f"{u.scheme}://{u.hostname}{f':{u.port}' if u.port else ''}" if u.hostname else "(a relative URL)"
    except ValueError:
        return "(an unreadable URL)"
