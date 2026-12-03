"""GB-4: a request takes a gate slot only once its body is whole (`receiptdb.server.WholeBody`).

The gate admits RECEIPTDB_POOL_SIZE requests at a time. A request used to take its slot before its body arrived, so a
client that sends its body a byte a minute held a slot for as long as its connection stayed open. `HeaderAuth` closed
that for a key the headers refuse; what the headers can't refuse (a server without a key, an Enterprise bearer the
database checks, SCIM's own tokens, the DSR webhooks) now reads its body whole before the gate, under its own bounds:
RECEIPTDB_BODY_TIMEOUT for the whole body, RECEIPTDB_BODY_BUFFERS bodies at once, RECEIPTDB_BODY_BUFFER_BYTES between
them and the whole bodies waiting for a slot. Past the bound a body still arriving gives way (408), so a flood of slow
uploads keeps out no request that sends its body promptly: the oldest of the client address holding the most, so a
flood from one address displaces itself and not another client's large upload.

The end-to-end tests run a real uvicorn, both of its HTTP parsers (h11 and httptools), in this process with no lifespan:
no database is opened, and every request sent ends before a ledger is taken. The slow uploads are raw sockets that send
their headers and a first chunk, then nothing."""

import asyncio
import json
import socket
import threading
import time
import types

import httpx
import pytest
from starlette.requests import Request

KEY = "k" * 40
CLEARED = ("RECEIPTDB_API_KEY", "RECEIPTDB_API_KEY_PREVIOUS", "RECEIPTDB_AUTH_FAILURES_PER_MINUTE",
           "RECEIPTDB_RATE_LIMIT", "RECEIPTDB_CORS_ORIGINS", "RECEIPTDB_ALLOWED_HOSTS", "RECEIPTDB_EMBED_MODEL",
           "RECEIPTDB_MEMORY_MODEL", "RECEIPTDB_BODY_TIMEOUT", "RECEIPTDB_BODY_BUFFERS", "RECEIPTDB_BODY_BUFFER_BYTES",
           "RECEIPTDB_MAX_BODY_BYTES", "RECEIPTDB_SCIM_TOKEN")
PROMPT = 3.0  # seconds: a request served "at once" (milliseconds here); one stuck behind the gate waits 30


def _whole_body(app):
    """The app's `WholeBody` layer, once uvicorn has built the middleware stack."""
    from receiptdb.server import WholeBody
    layer = app.middleware_stack
    while layer is not None and not isinstance(layer, WholeBody):
        layer = getattr(layer, "app", None)
    return layer


def _until(check, what: str, seconds: float = 10) -> None:
    end = time.monotonic() + seconds
    while not check():
        assert time.monotonic() < end, f"timed out waiting for {what}"
        time.sleep(0.02)


class Served:
    """The app under a real uvicorn on a free port, in a thread of this process."""

    def __init__(self, monkeypatch, http: str, *, api_key: str = "", enterprise: bool = False, scim: bool = False,
                 **env):
        import uvicorn

        from receiptdb.server import create_app
        for name in CLEARED:
            monkeypatch.delenv(name, raising=False)
        for name, value in {"RECEIPTDB_POOL_SIZE": "1", "RECEIPTDB_POOL_TIMEOUT": "30",
                            "RECEIPTDB_BODY_TIMEOUT": "30", **env}.items():
            monkeypatch.setenv(name, value)
        app = self.app = create_app(dsn="postgresql://nobody@127.0.0.1:1/none", schema="receipt_test_body_gate",
                                    api_key=api_key)
        if enterprise:  # Enterprise's authenticator: any bearer passes the headers, only "the database" refuses it
            from fastapi import HTTPException

            def authenticate(request, authorization):
                raise HTTPException(401, "unknown key")
            app.state.key_authenticator = authenticate
        if scim:  # SCIM's own authentication: a token "the database" admits, then a body the route reads
            from receiptdb_ee import scim as scim_routes
            app.include_router(scim_routes.router(lambda: types.SimpleNamespace(conn=None),
                                                  tenant_schema=lambda request, bearer: "tenant_acme"
                                                  if bearer == "scim_t1_valid" else None))
            app.add_exception_handler(scim_routes.ScimError, scim_routes.error_handler)

        @app.post("/v1/echo")  # an open route that reads its body: a normal request, served
        async def echo(request: Request):
            return {"bytes": len(await request.body())}

        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            self.port = s.getsockname()[1]
        self.server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=self.port, http=http, lifespan="off",
                                                    log_level="warning"))
        self.thread = threading.Thread(target=self.server.run, daemon=True)
        self.thread.start()
        _until(lambda: self.server.started, "uvicorn to start")
        self.base = f"http://127.0.0.1:{self.port}"
        self.sockets: list[socket.socket] = []

    def slow(self, path: str, headers: dict[str, str] | None = None, first: bytes = b'{"u',
             length: int = 100_000) -> socket.socket:
        """A POST whose body never ends: its headers and `first`, then nothing; the connection stays open."""
        lines = [f"POST {path} HTTP/1.1", f"Host: 127.0.0.1:{self.port}", "Content-Type: application/json",
                 f"Content-Length: {length}", *(f"{k}: {v}" for k, v in (headers or {}).items())]
        s = socket.create_connection(("127.0.0.1", self.port))
        s.sendall(("\r\n".join(lines) + "\r\n\r\n").encode() + first)
        self.sockets.append(s)
        return s

    def arriving(self) -> int:
        layer = _whole_body(self.app)
        return len(layer._arriving) if layer is not None else 0

    def close(self) -> None:
        for s in self.sockets:
            s.close()
        self.server.should_exit = True
        self.thread.join(10)


@pytest.fixture
def serve(monkeypatch):
    started: list[Served] = []

    def start(http, **kw) -> Served:
        started.append(Served(monkeypatch, http, **kw))
        return started[-1]
    yield start
    for s in started:
        s.close()


def _answered_at_once(base: str, method: str, path: str, **kw) -> int:
    started = time.monotonic()
    r = httpx.request(method, base + path, timeout=PROMPT * 4, **kw)
    took = time.monotonic() - started
    assert took < PROMPT, f"{method} {path} took {took:.1f} s behind slow uploads: they hold the gate"
    return r.status_code


def _reply(s: socket.socket, seconds: float = 10) -> bytes:
    """What the server sent on a slow upload's connection until it closed it."""
    s.settimeout(seconds)
    got = b""
    while chunk := s.recv(65536):
        got += chunk
    return got


HTTP = ["h11", "httptools"]
SLOW = 12  # slow uploads: twelve times the pool


@pytest.mark.parametrize("http", HTTP)
def test_slow_uploads_on_a_keyless_server_keep_no_request_waiting(serve, http):
    """No key: every request passes the headers. Twelve uploads that never finish, at pool size one, and a request
    with a body and one without are each served at once; the gate's only slot was never taken by the slow ones."""
    srv = serve(http)
    for _ in range(SLOW):
        srv.slow("/v1/sources")
    _until(lambda: srv.arriving() == SLOW, "the slow uploads to be arriving")
    assert _answered_at_once(srv.base, "POST", "/v1/echo", json={"text": "x" * 5000}) == 200
    assert _answered_at_once(srv.base, "GET", "/health") == 200
    assert srv.arriving() == SLOW  # still there, holding places, not slots


@pytest.mark.parametrize("http", HTTP)
def test_slow_uploads_with_an_enterprise_bearer_keep_no_request_waiting(serve, http):
    """Enterprise: any non-empty bearer passes the headers, since only the database knows the keys. Twelve uploads
    with a made-up bearer that never finish keep out neither a normal request nor another bearer's refusal."""
    srv = serve(http, enterprise=True)
    for i in range(SLOW):
        srv.slow("/v1/sources", {"Authorization": f"Bearer rdb_made_up_{i}"})
    _until(lambda: srv.arriving() == SLOW, "the slow uploads to be arriving")
    assert _answered_at_once(srv.base, "POST", "/v1/echo", json={"text": "x"}) == 200
    assert _answered_at_once(srv.base, "POST", "/v1/sources", json={"uri": "u"},
                             headers={"Authorization": "Bearer rdb_other"}) == 401


@pytest.mark.parametrize("http", HTTP)
def test_slow_uploads_to_scim_keep_no_request_waiting(serve, http):
    """SCIM authenticates with its own tokens, then its routes read their bodies: twelve uploads with a token the
    directory admits, never finished, keep out neither a normal request nor a SCIM refusal."""
    pytest.importorskip("receiptdb_ee")  # SCIM is Enterprise's; pytest's own reason is the one tests/skips.py allows
    srv = serve(http, api_key=KEY, scim=True)
    for _ in range(SLOW):
        srv.slow("/scim/v2/Users", {"Authorization": "Bearer scim_t1_valid"})
    _until(lambda: srv.arriving() == SLOW, "the slow uploads to be arriving")
    assert _answered_at_once(srv.base, "POST", "/v1/echo", json={"text": "x"}) == 200
    assert _answered_at_once(srv.base, "POST", "/scim/v2/Users", json={"userName": "a"},
                             headers={"Authorization": "Bearer scim_t9_wrong"}) == 401


@pytest.mark.parametrize("http", HTTP)
def test_past_the_bound_the_oldest_slow_upload_gives_way(serve, http):
    """RECEIPTDB_BODY_BUFFERS=4 and twelve slow uploads: each newcomer past four displaces the one arriving longest,
    which is answered 408 with `connection: close` and its connection closed. A request with a body that arrives
    now, the bound full, takes the place of the oldest still arriving and is served at once."""
    srv = serve(http, RECEIPTDB_BODY_BUFFERS="4")
    slow = []
    for i in range(SLOW):
        slow.append(srv.slow("/v1/sources"))
        _until(lambda: srv.arriving() == min(i + 1, 4), f"upload {i + 1} to be arriving")
    for s in slow[:-4]:
        reply = _reply(s)
        assert reply.startswith(b"HTTP/1.1 408"), reply[:80]
        assert b"connection: close" in reply.lower()
        assert json.loads(reply.split(b"\r\n\r\n", 1)[1])["error"] == "RequestTimeout"
    assert srv.arriving() == 4
    assert _answered_at_once(srv.base, "POST", "/v1/echo", json={"text": "x"}) == 200
    assert _reply(slow[-4]).startswith(b"HTTP/1.1 408")
    _until(lambda: srv.arriving() == 3, "the last three to be all that is arriving")


@pytest.mark.parametrize("http", HTTP)
def test_a_body_that_takes_too_long_is_answered_408_and_closed(serve, http):
    """RECEIPTDB_BODY_TIMEOUT is for the whole body, from the request's arrival: a body unfinished after it is
    answered 408, the connection closed, and its place goes back. Size is still 413 (RECEIPTDB_MAX_BODY_BYTES)."""
    srv = serve(http, RECEIPTDB_BODY_TIMEOUT="1", RECEIPTDB_MAX_BODY_BYTES="1000")
    started = time.monotonic()
    s = srv.slow("/v1/sources", first=b"{", length=500)
    reply = _reply(s)
    assert reply.startswith(b"HTTP/1.1 408") and 0.9 < time.monotonic() - started < 5, reply[:80]
    assert b"RECEIPTDB_BODY_TIMEOUT" in reply and b"connection: close" in reply.lower()
    _until(lambda: srv.arriving() == 0, "its place to go back")
    assert httpx.post(srv.base + "/v1/echo", content=b"x" * 2000, timeout=5).status_code == 413
    assert httpx.post(srv.base + "/v1/echo", content=b"x" * 900, timeout=5).json() == {"bytes": 900}


@pytest.mark.parametrize("http", HTTP)
def test_a_chunked_body_and_one_sent_after_100_continue_arrive_whole(serve, http):
    """Chunked encoding has no Content-Length: the body is read whole all the same, and a chunked body past
    RECEIPTDB_MAX_BODY_BYTES is still 413. A client that sends `Expect: 100-continue` is told to continue at once
    (the body is asked for before the gate), then answered."""
    srv = serve(http, RECEIPTDB_MAX_BODY_BYTES="1000")

    def post(head: list[str], *parts: bytes, await_continue: bool = False) -> bytes:
        s = socket.create_connection(("127.0.0.1", srv.port))
        srv.sockets.append(s)
        s.sendall(("\r\n".join(["POST /v1/echo HTTP/1.1", f"Host: 127.0.0.1:{srv.port}", "Connection: close",
                                 *head]) + "\r\n\r\n").encode())
        if await_continue:
            s.settimeout(PROMPT)
            assert s.recv(65536).startswith(b"HTTP/1.1 100 Continue")
        for part in parts:
            s.sendall(part)
            time.sleep(0.05)
        return _reply(s)

    def chunk(data: bytes) -> bytes:
        return f"{len(data):x}\r\n".encode() + data + b"\r\n"
    reply = post(["Transfer-Encoding: chunked"], chunk(b"a" * 300), chunk(b"b" * 300), chunk(b""))
    assert reply.startswith(b"HTTP/1.1 200") and reply.endswith(b'{"bytes":600}'), reply[:200]
    reply = post(["Transfer-Encoding: chunked"], chunk(b"a" * 600), chunk(b"b" * 600))  # refused before its end
    assert reply.startswith(b"HTTP/1.1 413"), reply[:200]
    reply = post(["Content-Length: 5", "Expect: 100-continue"], b"hello", await_continue=True)
    assert reply.startswith(b"HTTP/1.1 200") and reply.endswith(b'{"bytes":5}'), reply[:200]
    _until(lambda: srv.arriving() == 0 and _whole_body(srv.app)._held == 0, "every place and byte to go back")



# The layer on its own: an app that records what it is given.


def _scope(headers: dict[str, str], http_version: str = "1.1", client: str = "203.0.113.9") -> dict:
    return {"type": "http", "asgi": {"version": "3.0"}, "http_version": http_version, "method": "POST",
            "scheme": "http", "path": "/v1/sources", "raw_path": b"/v1/sources", "query_string": b"", "root_path": "",
            "headers": [(k.lower().encode(), v.encode()) for k, v in headers.items()],
            "client": (client, 40000), "server": ("127.0.0.1", 8000), "state": {}}


def _client(*chunks: bytes, then_wait: bool = False):
    """A client that sends `chunks`, then waits forever (`then_wait`) or disconnects."""
    queue = [{"type": "http.request", "body": c, "more_body": i < len(chunks) - 1 or then_wait}
             for i, c in enumerate(chunks)]

    async def receive():
        if queue:
            return queue.pop(0)
        if then_wait:
            await asyncio.Event().wait()
        return {"type": "http.disconnect"}
    return receive


class Recorder:
    def __init__(self):
        self.calls: list[list[dict]] = []

    async def __call__(self, scope, receive, send):
        got = [await receive()]
        if got[0]["type"] == "http.request" and not got[0].get("more_body"):
            got.append(await receive())  # the client's next word
        self.calls.append(got)
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b""})


async def _call(layer, scope, receive) -> list[dict]:
    sent: list[dict] = []

    async def send(message):
        sent.append(message)
    await layer(scope, receive, send)
    return sent


def test_the_app_gets_the_body_whole_in_one_message():
    from receiptdb.server import WholeBody

    async def main():
        app = Recorder()
        layer = WholeBody(app, seconds=5, most=4, most_bytes=1000)
        await _call(layer, _scope({"content-length": "6"}), _client(b"ab", b"cd", b"ef"))
        assert app.calls == [[{"type": "http.request", "body": b"abcdef", "more_body": False},
                              {"type": "http.disconnect"}]]
        assert layer._held == 0 and not layer._arriving
    asyncio.run(main())


def test_a_bodiless_http1_request_passes_straight_through_and_http2_is_read():
    """HTTP/1 with neither Content-Length nor Transfer-Encoding has no body: it takes no place. HTTP/2 needs neither
    header for a body, so its body is read whole first."""
    from receiptdb.server import WholeBody

    async def main():
        seen = []

        async def app(scope, receive, send):
            seen.append(len(layer._arriving))
            await Recorder()(scope, receive, send)
        layer = WholeBody(app, seconds=5, most=4, most_bytes=1000)
        await _call(layer, _scope({}), _client(b""))
        await _call(layer, _scope({}, http_version="2"), _client(b"a", b"b"))
        assert seen == [0, 0]
    asyncio.run(main())


def test_bytes_past_the_bound_displace_the_oldest_and_only_whole_bodies_mean_503():
    """RECEIPTDB_BODY_BUFFER_BYTES: a body that needs more room than is left displaces the bodies arriving longest
    (408). When the bytes are held by nothing that can give way, the newcomer is answered 503 with Retry-After."""
    from receiptdb.server import WholeBody

    async def main():
        app = Recorder()
        layer = WholeBody(app, seconds=30, most=10, most_bytes=100)
        stalled = asyncio.ensure_future(_call(layer, _scope({"content-length": "1000"}), _client(b"x" * 80,
                                                                                                  then_wait=True)))
        await asyncio.sleep(0.05)
        assert layer._held == 80
        sent = await _call(layer, _scope({"content-length": "60"}), _client(b"y" * 60))
        assert sent[0]["status"] == 200 and app.calls[-1][0]["body"] == b"y" * 60
        stalled_sent = await asyncio.wait_for(stalled, 3)
        assert stalled_sent[0]["status"] == 408 and (b"connection", b"close") in stalled_sent[0]["headers"]

        # a single body that needs more than the bound has nothing to displace: 503, retry
        sent = await _call(layer, _scope({"content-length": "1000"}), _client(b"z" * 60, b"z" * 60))
        assert sent[0]["status"] == 503 and (b"retry-after", b"1") in sent[0]["headers"]
        assert layer._held == 0 and not layer._arriving
    asyncio.run(main())


def test_a_client_that_leaves_while_its_body_arrives_is_not_served():
    from receiptdb.server import WholeBody

    async def main():
        app = Recorder()
        layer = WholeBody(app, seconds=5, most=4, most_bytes=1000)
        queue = [{"type": "http.request", "body": b"ab", "more_body": True}, {"type": "http.disconnect"}]

        async def receive():
            return queue.pop(0)
        sent = await _call(layer, _scope({"content-length": "6"}), receive)
        assert sent[0]["status"] == 499  # to no one: a layer outside needs a response to count
        assert app.calls == [] and layer._held == 0 and not layer._arriving
    asyncio.run(main())


# Who gives way: the address holding the most, and its body arriving longest.

FLOOD, IMPORT = "198.51.100.7", "203.0.113.20"


def _stalled(layer, client: str, first: bytes = b"x"):
    """An upload from `client` that sends `first` and then nothing."""
    return asyncio.ensure_future(_call(layer, _scope({"content-length": "100000"}, client=client),
                                       _client(first, then_wait=True)))


async def _status_of(call, seconds: float = 3) -> int:
    return (await asyncio.wait_for(call, seconds))[0]["status"]


def test_a_flood_from_one_address_displaces_itself_not_another_addresses_slow_upload():
    """A large import over a slow link is the body arriving longest. Slow uploads opened from another address, as
    many and as fast as it likes, never evict it: the address holding the most places gives way, its oldest first.
    The import ends whole, and a prompt request from a third address is served throughout."""
    from receiptdb.server import WholeBody

    async def main():
        app = Recorder()
        layer = WholeBody(app, seconds=30, most=4, most_bytes=10_000)
        more = asyncio.Event()
        sent_first = False

        async def slow_import():
            nonlocal sent_first
            if not sent_first:
                sent_first = True
                return {"type": "http.request", "body": b"import-", "more_body": True}
            if not more.is_set():
                await more.wait()
                return {"type": "http.request", "body": b"done", "more_body": False}
            return {"type": "http.disconnect"}
        importing = asyncio.ensure_future(_call(layer, _scope({"content-length": "11"}, client=IMPORT), slow_import))
        await asyncio.sleep(0.02)
        flood = [_stalled(layer, FLOOD) for _ in range(40)]
        await asyncio.sleep(0.05)
        assert [await _status_of(f) for f in flood[:-3]] == [408] * 37  # its own oldest, each time
        assert not importing.done() and len(layer._arriving) == 4
        sent = await _call(layer, _scope({"content-length": "1"}, client="192.0.2.1"), _client(b"p"))
        assert sent[0]["status"] == 200 and await _status_of(flood[-3]) == 408 and not importing.done()
        more.set()
        assert await _status_of(importing) == 200
        assert [c[0]["body"] for c in app.calls] == [b"p", b"import-done"]
        for f in flood[-2:]:
            f.cancel()
    asyncio.run(main())


def test_between_addresses_that_hold_the_same_the_body_arriving_longest_gives_way():
    """A flood from as many addresses as places (or every client behind one proxy address) is not told apart by
    address: the body arriving longest gives way, so a prompt request is still never kept out. An IPv6 /64 is one
    address."""
    from receiptdb.server import WholeBody

    async def main():
        layer = WholeBody(Recorder(), seconds=30, most=3, most_bytes=10_000)
        first, second, third = (_stalled(layer, a) for a in ("192.0.2.1", "192.0.2.2", "192.0.2.3"))
        await asyncio.sleep(0.02)
        sent = await _call(layer, _scope({"content-length": "1"}, client="192.0.2.4"), _client(b"p"))
        assert sent[0]["status"] == 200 and await _status_of(first) == 408 and not second.done()

        v6 = [_stalled(layer, f"2001:db8:0:1::{i}") for i in (1, 2)]  # one /64: its second would make two places
        await asyncio.sleep(0.02)
        assert await _status_of(v6[0]) == 408 and not second.done() and not third.done()  # so its own first goes
        sent = await _call(layer, _scope({"content-length": "1"}, client="192.0.2.5"), _client(b"p"))
        assert sent[0]["status"] == 200 and await _status_of(second) == 408 and not third.done()
        for call in (third, v6[1]):
            call.cancel()
    asyncio.run(main())


def test_for_bytes_the_address_holding_the_most_gives_way():
    """RECEIPTDB_BODY_BUFFER_BYTES ran out: the address holding the most bytes, the newcomer's own counted with the
    chunk it brings, gives up its oldest body. A flood's own next chunk displaces the flood."""
    from receiptdb.server import WholeBody

    async def main():
        layer = WholeBody(Recorder(), seconds=30, most=10, most_bytes=100)
        importing = _stalled(layer, IMPORT, b"i" * 30)  # the oldest, 30 bytes
        await asyncio.sleep(0.02)
        flood = [_stalled(layer, FLOOD, b"f" * 25) for _ in range(4)]  # 25, 50, 75 bytes fit; the fourth doesn't
        await asyncio.sleep(0.05)
        assert await _status_of(flood[0]) == 408 and not importing.done() and layer._held == 105 - 25
        sent = await _call(layer, _scope({"content-length": "40"}, client="192.0.2.1"), _client(b"p" * 40))
        assert sent[0]["status"] == 200 and await _status_of(flood[1]) == 408 and not importing.done()
        for call in (importing, *flood[2:]):
            call.cancel()
        await asyncio.sleep(0.02)
        assert layer._held == 0 and not layer._arriving
    asyncio.run(main())


def test_a_newcomer_as_the_oldest_bodys_deadline_fires_is_served():
    """A body's deadline fires and, in the same pass of the event loop, a newcomer needs its place: the body is
    ending already, and the newcomer is served (bringing an expiring deadline forward raised RuntimeError: a 500)."""
    from receiptdb.server import WholeBody

    async def main():
        app = Recorder()
        layer = WholeBody(app, seconds=30, most=1, most_bytes=1000)
        late = _stalled(layer, IMPORT)
        await asyncio.sleep(0.02)
        (arrival,) = layer._arriving
        arrival.timer.reschedule(asyncio.get_running_loop().time())  # its deadline is now: it fires in the next pass,
        await asyncio.sleep(0)                                       # and this runs after it, before the body's task
        assert arrival.timer.expired() and arrival in layer._arriving
        sent = await _call(layer, _scope({"content-length": "1"}), _client(b"p"))
        assert sent[0]["status"] == 200 and await _status_of(late) == 408
        assert layer._held == 0 and not layer._arriving
    asyncio.run(main())


# The bytes count until the request has its turn.


def test_whole_bodies_waiting_for_a_slot_count_and_only_they_mean_503():
    """RECEIPTDB_BODY_BUFFER_BYTES bounds the bodies arriving and the whole ones waiting at the gate together:
    without the second, whole bodies queued behind a busy pool were held without bound. A body's bytes go back when
    the gate admits its request. A newcomer that finds the bytes held by waiting bodies, nothing arriving to give
    way, is answered 503 with Retry-After."""
    from receiptdb.server import ConcurrencyGate, WholeBody

    async def main():
        release = asyncio.Event()
        served: list[bytes] = []
        outcomes: list[str] = []

        async def app(scope, receive, send):
            served.append((await receive())["body"])
            await release.wait()
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b""})
        layer = WholeBody(ConcurrencyGate(app, limit=1, timeout=30), seconds=30, most=10, most_bytes=100,
                          observe=outcomes.append)

        def post(body: bytes):
            return asyncio.ensure_future(_call(layer, _scope({"content-length": str(len(body))}),
                                               _client(body, then_wait=False)))

        async def whole(body: bytes):  # the body, then the client waits for its answer
            sent = [False]

            async def receive():
                if not sent[0]:
                    sent[0] = True
                    return {"type": "http.request", "body": body, "more_body": False}
                await asyncio.Event().wait()
            return asyncio.ensure_future(_call(layer, _scope({"content-length": str(len(body))}), receive))
        serving = await whole(b"a" * 90)
        await asyncio.sleep(0.02)
        assert served == [b"a" * 90] and layer._held == 0  # it has the slot: its bytes are the pool's, not counted
        waiting = [await whole(b"b" * 45), await whole(b"c" * 45)]
        await asyncio.sleep(0.02)
        assert layer._held == 90 and not layer._arriving  # whole, waiting for the slot
        refused = await _call(layer, _scope({"content-length": "20"}), _client(b"d" * 20))
        assert refused[0]["status"] == 503 and (b"retry-after", b"1") in refused[0]["headers"]
        assert (b"connection", b"close") in refused[0]["headers"] and outcomes == ["body_busy"]
        fits = await whole(b"e" * 10)
        release.set()
        assert [await _status_of(c) for c in (serving, *waiting, fits)] == [200] * 4
        assert served == [b"a" * 90, b"b" * 45, b"c" * 45, b"e" * 10] and layer._held == 0
    asyncio.run(main())

