"""Logging for the server and the CLI (roadmap M1-09): text or JSON lines, a request ID on every line
written while a request is handled, and one access line per request.

    RECEIPTDB_LOG_FORMAT=text|json     # text by default; json in the container image
    RECEIPTDB_LOG_LEVEL=info           # debug, info, warning, error

Every request gets an ID: the caller's ``X-Request-ID`` header when it's a printable string of up to
128 characters, else a new one. It's echoed in the response's ``X-Request-ID`` header, carried by every
log record the request produces (``request_id``), and by the access line, so a client's report and the
server's logs meet. uvicorn's loggers go through the same handler; its own access log is off, since the
access line here carries the route template, the status, the duration and the tenant. httpx's request line
(INFO) is shown at ``debug`` only, each URL's query cut: a query can carry a credential (an Azure SAS token).

Fields of a JSON line: ``ts`` (UTC, ISO 8601), ``level``, ``logger``, ``msg``, ``request_id`` (when in a
request), and for access lines ``event`` = ``request``, ``method``, ``route`` (the template, never the raw
path), ``status``, ``duration_ms``, ``tenant`` (Enterprise, when the key names one) and ``client``;
``exc`` carries a traceback when one was logged. Extra fields a record was given appear as they are.

The process also keeps its last 200 warnings and errors (`RING`, for the support bundle: ADR-0034, decision 90),
without their data: a ReceiptDB logger's template (a string constant, which `tests/test_support_bundle.py` checks of
every logging call) with each argument shown only when it is a number, a boolean or None, any other logger's name
alone, and an exception's type and frames, never its message.
"""

import collections
import contextvars
import json
import logging
import re
import sys
import threading
import time
import traceback
import uuid
from datetime import datetime, timezone

from . import config

REQUEST_ID: contextvars.ContextVar[str | None] = contextvars.ContextVar("receiptdb_request_id", default=None)
# The request's route template, for the ring: a holder the request's middleware sets and its authentication fills,
# once the router has matched (a context variable set there wouldn't reach the middleware's context, nor the ring's).
REQUEST_ROUTE: contextvars.ContextVar[dict | None] = contextvars.ContextVar("receiptdb_request_route", default=None)
HEADER = "X-Request-ID"
_VALID_ID = re.compile(r"^[\x21-\x7e]{1,128}$")  # printable ASCII without spaces, bounded
# A URL's start, its path (to a `?`, a space or a quote) and its query: `cut_query` scans them by hand so a stretch with
# no `?` is read once, where the regex `(https?://[^?\s'"]+)\?[^\s'"]*` read it again from each `http://` in it,
# quadratic in their number (4.6 s for 100,000 characters; Fable's read of the reason check's fix, 2026-10-29).
_URL_START = re.compile(r"https?://")
_URL_PATH = re.compile(r"[^?\s'\"]*")
_URL_QUERY = re.compile(r"[^\s'\"]*")
_STANDARD = set(logging.LogRecord("", 0, "", 0, "", (), None).__dict__) | {"message", "asctime", "request_id"}


def new_request_id(offered: str | None) -> str:
    """The caller's ID when it's usable, else a fresh one."""
    if offered and _VALID_ID.match(offered):
        return offered
    return uuid.uuid4().hex


def cut_query(text: str) -> str:
    """`text` with each URL's query cut to `?…`, the path kept: where a credential rides (a SAS token's `sig`)."""
    out, last, dead = [], 0, -1
    for m in _URL_START.finditer(text):
        if m.start() < last or m.start() < dead:
            continue  # inside a URL already cut, or a stretch already read to its end with no `?`
        end = _URL_PATH.match(text, m.end()).end()
        if end > m.end() and end < len(text) and text[end] == "?":
            out.append(text[last:end] + "?…")
            last = _URL_QUERY.match(text, end + 1).end()
        else:
            dead = end
    return "".join(out) + text[last:]


class QueryCutFilter(logging.Filter):
    """A record's message with each URL's query cut (`cut_query`): on httpx's logger, whose request line carries the
    URL whole (review BS-9). On the logger, not our handler, so every handler sees the cut line."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.msg, record.args = cut_query(record.getMessage()), None
        return True


class RequestIdFilter(logging.Filter):
    """Adds `request_id` (or "-") to every record, from the request's context."""

    def filter(self, record: logging.LogRecord) -> bool:
        record.request_id = REQUEST_ID.get() or "-"
        return True


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        out = {"ts": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds"),
               "level": record.levelname.lower(), "logger": record.name, "msg": record.getMessage()}
        rid = getattr(record, "request_id", None)
        if rid and rid != "-":
            out["request_id"] = rid
        for key, value in record.__dict__.items():  # fields given as `extra=`
            if key not in _STANDARD and not key.startswith("_"):
                out[key] = value
        if record.exc_info:
            out["exc"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str)


_CONTROL = re.compile(r"[\x00-\x1f\x7f-\x9f\u2028\u2029]")  # C0, DEL, C1 (NEL, the 8-bit CSI) and the line separators


def escape_controls(text: str) -> str:
    """Control characters and line separators as escapes (`\\n`, `\\x1b`): a value in a text line, a caller's
    `%0A` say, can't start a line of its own (GB-15)."""
    return _CONTROL.sub(lambda m: m.group().encode("unicode_escape").decode("ascii"), text)


class TextFormatter(logging.Formatter):
    """One line per record: the message and its extras with control characters escaped; a traceback follows on
    lines of its own, as Python writes it, but for an exception's own text (its message and notes), escaped too:
    a message often quotes what a caller sent (PostgreSQL's `invalid input syntax …: "…"` does), and its newline
    would start a line as a path's did."""

    def __init__(self):
        super().__init__("%(asctime)s %(levelname)s %(name)s [%(request_id)s] %(message)s", "%Y-%m-%dT%H:%M:%S")

    def formatMessage(self, record: logging.LogRecord) -> str:
        line = escape_controls(super().formatMessage(record))
        extras = {k: v for k, v in record.__dict__.items() if k not in _STANDARD and not k.startswith("_")}
        if extras:
            line += " " + " ".join(f"{k}={escape_controls(str(v))}" for k, v in extras.items())
        return line

    def formatException(self, ei) -> str:
        # A frame's lines start with a space and are Python's own (a file, a line of source), as are the lines between
        # chained exceptions (they start with a newline); an exception group indents every line it writes. What starts
        # at the margin is an exception's `Type: message` or a note: the text a caller can reach.
        whole = traceback.TracebackException(*ei)
        todo, seen = [whole], set()
        while todo:  # Python writes a note a line at a time, so a note is escaped before it is split
            te = todo.pop()
            if te is None or id(te) in seen:
                continue
            seen.add(id(te))
            if isinstance(notes := getattr(te, "__notes__", None), (list, tuple)):
                te.__notes__ = [escape_controls(n) if isinstance(n, str) else n for n in notes]
            todo += [te.__cause__, te.__context__, *(getattr(te, "exceptions", None) or ())]
        out = []
        for chunk in whole.format():
            if chunk[:1] not in (" ", "\n") and chunk != "Traceback (most recent call last):\n":
                chunk = escape_controls(chunk.removesuffix("\n")) + "\n"
            out.append(chunk)
        return "".join(out).removesuffix("\n")

    def format(self, record: logging.LogRecord) -> str:
        if not hasattr(record, "request_id"):
            record.request_id = "-"
        # `exc_text` is a record's cache of its traceback, shared by every handler: one that formatted the record
        # first (as Python writes it) would hand this line its unescaped text, and ours isn't left for the next.
        cached, record.exc_text = record.exc_text, None
        try:
            return super().format(record)
        finally:
            record.exc_text = cached


OURS = ("receiptdb", "receiptdb_ee")  # the loggers whose templates are ours, so code and not data
RING_SIZE = 200
TEMPLATE_CHARS = 500
FRAMES = 30
CAUSES = 10


def _argument(value) -> object:
    """An argument as the ring keeps it: a number, a boolean or None as itself, anything else as its type's name."""
    if value is None or isinstance(value, (bool, int, float)):
        return value
    return f"<{type(value).__name__}>"


def _exception(exc: BaseException) -> dict:
    """An exception as the ring keeps it: its type's qualified name, its frames (module, line, function; the module's
    name, never a file's path, and the last FRAMES, innermost last), and the types of what it was raised from or
    during, never a message or a local."""
    def name(t: type) -> str:
        return t.__qualname__ if t.__module__ == "builtins" else f"{t.__module__}.{t.__qualname__}"
    frames = [{"module": f.f_globals.get("__name__", "?"), "line": line, "function": f.f_code.co_name}
              for f, line in traceback.walk_tb(exc.__traceback__)]
    causes, seen, at = [], {id(exc)}, exc
    while len(causes) < CAUSES:
        at = at.__cause__ if at.__cause__ is not None else at.__context__
        if at is None or id(at) in seen:
            break
        seen.add(id(at))
        causes.append(name(type(at)))
    return {"type": name(type(exc)), "frames": frames[-FRAMES:], "causes": causes}


class Ring(logging.Handler):
    """The process's last RING_SIZE records at WARNING and above, without their data (ADR-0034 point 5, decided
    point 5): the time, the level, the logger; for a logger under OURS the template (`record.msg`, cut at
    TEMPLATE_CHARS; a `msg` that isn't a string is its type's name) and each argument by `_argument` (a mapping, as
    `%(name)s` takes, is one argument); for any other logger no message at all (httpx's is the formatted line, by our
    own `QueryCutFilter`); the request ID and route template in a request; an exception by `_exception`. Fields given
    as `extra=` are never kept. Counts what it drops."""

    def __init__(self, size: int = RING_SIZE):
        super().__init__(logging.WARNING)
        self.entries: collections.deque = collections.deque(maxlen=size)
        self.dropped = 0
        self._lock = threading.Lock()

    def emit(self, record: logging.LogRecord) -> None:
        try:
            entry = {"at": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds"),
                     "level": record.levelname.lower(), "logger": record.name}
            if record.name.split(".")[0] in OURS:
                msg = record.msg
                entry["template"] = msg[:TEMPLATE_CHARS] if isinstance(msg, str) else f"<{type(msg).__name__}>"
                args = record.args
                if args:
                    entry["args"] = [_argument(a) for a in args] if isinstance(args, tuple) else [_argument(args)]
            rid, route = REQUEST_ID.get(), REQUEST_ROUTE.get()
            if rid:
                entry["request_id"] = rid
            if route and route.get("route"):
                entry["route"] = route["route"]
            if record.exc_info and record.exc_info[1] is not None:
                entry["exception"] = _exception(record.exc_info[1])
        except Exception:  # noqa: BLE001 - the ring never breaks a log call
            return
        with self._lock:
            if len(self.entries) == self.entries.maxlen:
                self.dropped += 1
            self.entries.append(entry)

    def snapshot(self) -> dict:
        with self._lock:
            return {"entries": list(self.entries), "dropped": self.dropped, "size": self.entries.maxlen}


RING = Ring()


def configure(level: str | None = None, fmt: str | None = None, stream=None) -> logging.Handler:
    """Install one handler on the root logger (replacing an earlier one of ours), so ReceiptDB's and
    uvicorn's loggers all write the same lines. Idempotent: worker processes call it again."""
    fmt = (fmt or config.get("RECEIPTDB_LOG_FORMAT")).lower()
    if fmt not in ("text", "json"):
        raise ValueError(f"RECEIPTDB_LOG_FORMAT={fmt!r}: expected text or json")
    level_name = (level or config.get("RECEIPTDB_LOG_LEVEL")).upper()
    root = logging.getLogger()
    for h in list(root.handlers):
        if getattr(h, "_receiptdb", False):
            root.removeHandler(h)
    handler = logging.StreamHandler(stream or sys.stderr)
    handler._receiptdb = True
    handler.addFilter(RequestIdFilter())
    handler.setFormatter(JsonFormatter() if fmt == "json" else TextFormatter())
    root.addHandler(handler)
    if RING not in root.handlers:  # the support bundle's (ADR-0034): one per process, kept across reconfiguring
        root.addHandler(RING)
    root.setLevel(getattr(logging, level_name, logging.INFO))
    for name in ("uvicorn", "uvicorn.error", "uvicorn.access"):  # through our handler, not uvicorn's own
        lg = logging.getLogger(name)
        lg.handlers.clear()
        lg.propagate = True
    logging.getLogger("uvicorn.access").disabled = True  # the access line below replaces it
    # httpx logs every request at INFO with the URL whole, a SAS token's `sig` in its query (review BS-9): shown at
    # `debug` only, where an operator asks for the requests, and cut there; the connectors' own lines say the rest.
    lg = logging.getLogger("httpx")
    lg.setLevel(logging.NOTSET if root.level <= logging.DEBUG else logging.WARNING)
    if not any(isinstance(f, QueryCutFilter) for f in lg.filters):
        lg.addFilter(QueryCutFilter())
    return handler


access_log = logging.getLogger("receiptdb.access")


def log_access(method: str, route: str, status: int, started: float, tenant: str | None, client: str | None) -> None:
    access_log.info("%s %s %d %.1fms", method, route, status, (time.perf_counter() - started) * 1000,
                    extra={"event": "request", "method": method, "route": route, "status": status,
                           "duration_ms": round((time.perf_counter() - started) * 1000, 1),
                           **({"tenant": tenant} if tenant else {}), **({"client": client} if client else {})})
