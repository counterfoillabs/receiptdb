"""The SIEM export (roadmap M3-22): the audit log (every event, the lifecycle change feed and access denials among
them) streamed to a SIEM, from the default schema and every Enterprise tenant, by the deployment.

    RECEIPTDB_SIEM_SPLUNK_URL=https://splunk:8088            # Splunk's HTTP Event Collector
    RECEIPTDB_SIEM_SPLUNK_TOKEN=...                          # the HEC token (or RECEIPTDB_SIEM_SPLUNK_TOKEN_FILE)
    RECEIPTDB_SIEM_OTLP_URL=http://otel-collector:4318       # OpenTelemetry logs, OTLP over HTTP (JSON)
    RECEIPTDB_SIEM_OTLP_HEADERS=authorization=Bearer%20...   # optional, OTEL_EXPORTER_OTLP_HEADERS' form
    RECEIPTDB_SIEM_SYSLOG_URL=tls://siem.internal:6514       # RFC 5424 syslog: tcp:// or tls:// (RFC 6587 octet
                                                             # counting), or udp://
    RECEIPTDB_SIEM_OPS=erase,relabel,access_denied           # optional; default: every operation
    RECEIPTDB_SIEM_FROM=start                                # optional: also send the past (default: from now)

Each sink is a webhook round (ADR-0028 point 7): the same lock, cursor, backoff, bisection and dead letters, with a
sender and a cursor key of its own (`siem:<sink>`) in each schema, so delivery is at least once, in feed order, and a
restart resumes from the cursor. A sink's event (`siem_event`) says who (`actor`: an API key's ID, a signed-in user's
name, or the deployment's API key: staff identifiers, in plaintext), what (`op`), which records and why (`reason`),
with the event's detail as the log holds it: never content and never a plaintext subject (ADR-0019).
"""

from __future__ import annotations

import errno
import json
import logging
import socket
import ssl
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import Callable
from urllib.parse import unquote, urlsplit

import psycopg
from psycopg import sql

from . import _version, config, migrate
from .hashing import Hasher
from .ledger import ACCESS_DENIED, LIFECYCLE_OPS, Ledger, plural
from .webhooks import HTTP_TIMEOUT, Target, Webhook, public_url, start_cursor

try:
    from . import metrics as _metrics
except ImportError:  # prometheus_client not installed
    _metrics = None

log = logging.getLogger("receiptdb.siem")
SINKS = ("splunk", "otlp", "syslog")
DENIED_OPS = (ACCESS_DENIED, "egress_violation")
WRITE_OPS = ("put_source", "put_source_batch", "derive", "derive_batch")
MAX_RECORDS = 1000        # record IDs an event carries (HEC, OTLP); a batch's list beyond it is counted, not sent
SYSLOG_RECORDS = 100      # ... in a syslog message: 100 keep it under 8 KiB, rsyslog's default maximum, and a UDP datagram
HOST = socket.gethostname()


def cursor_key(sink: str) -> str:
    """A sink's cursor key in each schema's `settings` (its state is `<key>:state`, the dead letters' `cursor_key`)."""
    return f"siem:{sink}"


# ------------------------------------------------------------------------------------------ the event

def actor(by: str | None) -> dict | None:
    """Who, from an event's `detail.by` (Ledger.actor): None for an event written without a caller (the CLI,
    background work, events before 0.6)."""
    if not by:
        return None
    if by == "api-key":
        return {"type": "api_key"}
    if by.startswith("key:"):
        return {"type": "key", "id": by[4:]}
    if by == "scim" or by.startswith("scim:"):  # a SCIM token: the deployment's, or a tenant's by its ID (FJ-8)
        return {"type": "scim", "id": by[5:]} if by != "scim" else {"type": "scim"}
    if by.startswith("service:"):  # a platform authenticated by its own signature, e.g. Transcend's webhook (M3-09)
        return {"type": "service", "name": by[8:]}
    if Hasher.is_hashed(by):  # a user erased as a data subject (decision 35): the `by_h` their events carried
        return {"type": "user", "hash": by}
    return {"type": "user", "name": by.removeprefix("user:")}


def category(op: str) -> str:
    if op == ACCESS_DENIED:
        return "access"
    if op in LIFECYCLE_OPS:
        return "lifecycle"
    if op in WRITE_OPS:
        return "write"
    return "admin"


def siem_event(event: dict, tenant: str, max_records: int = MAX_RECORDS) -> dict:
    """An event of the log (Ledger.events) as every sink sends it: who, what, which records, why, and the detail
    itself (what the log holds: hashes for subjects, no content). The record lists a detail holds (`ids`, a batch's
    `records`) are lifted into `records`, the first `max_records` of them, and `record_count` says how many there were
    when not all are sent: a batch of thousands of chunks is one event, and its size is bounded here (AH-1)."""
    detail = dict(event.get("detail") or {})
    records = [event["record_id"]] if event.get("record_id") else []
    for key in ("ids", "records"):
        records += [r for r in detail.pop(key, None) or [] if isinstance(r, str)]
    out = {"id": event["id"], "time": event["at"], "tenant": tenant, "op": event["op"], "category": category(event["op"]),
           "outcome": "denied" if event["op"] in DENIED_OPS else "success", "actor": actor(detail.get("by")),
           "records": records[:max_records], "reason": detail.get("reason"), "detail": detail}
    if len(records) > max_records:
        out["record_count"] = len(records)
    return out


def _epoch(at: str) -> float:
    return datetime.fromisoformat(at).timestamp()


# ------------------------------------------------------------------------------------------ the sinks

@dataclass
class Sink:
    """One destination. `send(tenant, events, msg_id)` returns (status, the answer's first line) as a webhook sender
    does (2xx accepted; a 4xx other than an outage's refuses the content), and raises when no answer came."""
    name: str
    url: str
    http: object = field(default=None, repr=False)

    @property
    def cursor_key(self) -> str:
        return cursor_key(self.name)

    def _client(self):
        if self.http is None:
            import httpx  # the server extra's, imported when a sink is made
            self.http = httpx.Client(timeout=HTTP_TIMEOUT, follow_redirects=False)
        return self.http

    def observe(self, tenant: str, outcome: str, n: int = 1) -> None:
        if _metrics is not None:
            _metrics.observe_siem(self.name, outcome, n, tenant)


def _first_line(text: str) -> str:
    return (text.strip().splitlines() or [""])[0][:200]


@dataclass
class SplunkSink(Sink):
    """Splunk's HTTP Event Collector: a POST of one JSON object per event, `Authorization: Splunk <token>`. A base URL
    gets HEC's path, `/services/collector/event`."""
    token: str = field(default="", repr=False)
    index: str | None = None
    sourcetype: str = "receiptdb:audit"

    def __post_init__(self):
        if urlsplit(self.url).path in ("", "/"):
            self.url = self.url.rstrip("/") + "/services/collector/event"

    def body(self, tenant: str, events: list[dict]) -> bytes:
        def one(e):
            out = {"time": round(_epoch(e["at"]), 6), "host": HOST, "source": "receiptdb", "sourcetype": self.sourcetype,
                   "event": siem_event(e, tenant)}
            if self.index:
                out["index"] = self.index
            return json.dumps(out, default=str)
        return "\n".join(one(e) for e in events).encode()

    def send(self, tenant: str, events: list[dict], msg_id: str) -> tuple[int, str]:
        from .outbound import call  # GB-16
        r = call(self._client(), "POST", self.url, truncate=True, content=self.body(tenant, events), headers={
            "authorization": f"Splunk {self.token}", "content-type": "application/json"})
        return r.status_code, _first_line(r.text or "")


def _kv(key: str, value) -> dict:
    if isinstance(value, bool):
        v = {"boolValue": value}
    elif isinstance(value, int):
        v = {"intValue": str(value)}
    elif isinstance(value, (list, tuple)):
        v = {"arrayValue": {"values": [{"stringValue": str(x)} for x in value]}}
    else:
        v = {"stringValue": str(value)}
    return {"key": key, "value": v}


@dataclass
class OtlpSink(Sink):
    """OpenTelemetry logs over OTLP/HTTP in JSON: one log record per event, the SIEM event as its body and its
    who/what/which/why as attributes (`user.name` for a signed-in user, OpenTelemetry's own name). A base URL gets the
    logs path, `/v1/logs`. `headers` are `name=value` pairs, values percent-encoded (OTEL_EXPORTER_OTLP_HEADERS)."""
    headers: dict = field(default_factory=dict, repr=False)

    def __post_init__(self):
        if urlsplit(self.url).path in ("", "/"):
            self.url = self.url.rstrip("/") + "/v1/logs"

    @staticmethod
    def record(e: dict, tenant: str) -> dict:
        ev = siem_event(e, tenant)
        attrs = [_kv("receiptdb.event.id", ev["id"]), _kv("receiptdb.tenant", tenant), _kv("receiptdb.op", ev["op"]),
                 _kv("receiptdb.category", ev["category"]), _kv("receiptdb.outcome", ev["outcome"])]
        who = ev["actor"]
        if who is not None:
            attrs.append(_kv("receiptdb.actor.type", who["type"]))
            if who["type"] == "user" and "name" in who:
                attrs.append(_kv("user.name", who["name"]))
            elif who["type"] == "user":  # erased as a data subject (decision 35): their keyed hash, never a name (GB-9)
                attrs.append(_kv("receiptdb.actor.hash", who["hash"]))
            elif who["type"] == "key":
                attrs.append(_kv("receiptdb.actor.key", who["id"]))
            elif who["type"] == "service":
                attrs.append(_kv("receiptdb.actor.service", who["name"]))
        if ev["records"]:
            attrs.append(_kv("receiptdb.records", ev["records"]))
        if ev["reason"]:
            attrs.append(_kv("receiptdb.reason", ev["reason"]))
        denied = ev["outcome"] == "denied"
        return {"timeUnixNano": str(int(_epoch(e["at"]) * 1e9)), "observedTimeUnixNano": str(time.time_ns()),
                "severityNumber": 13 if denied else 9, "severityText": "WARN" if denied else "INFO",
                "eventName": f"receiptdb.{ev['op']}", "body": {"stringValue": json.dumps(ev, default=str)},
                "attributes": attrs}

    def body(self, tenant: str, events: list[dict]) -> bytes:
        resource = {"attributes": [_kv("service.name", "receiptdb"), _kv("service.version", _version.__version__),
                                   _kv("host.name", HOST)]}
        scope = {"name": "receiptdb.siem", "version": _version.__version__}
        return json.dumps({"resourceLogs": [{"resource": resource, "scopeLogs": [
            {"scope": scope, "logRecords": [self.record(e, tenant) for e in events]}]}]}).encode()

    def send(self, tenant: str, events: list[dict], msg_id: str) -> tuple[int, str]:
        from .outbound import call  # GB-16
        r = call(self._client(), "POST", self.url, truncate=True, content=self.body(tenant, events),
                 headers={**self.headers, "content-type": "application/json"})
        if 200 <= r.status_code < 300:  # a partial success is a success: the collector says what it dropped
            try:
                partial = r.json()
                partial = (partial.get("partialSuccess") if isinstance(partial, dict) else None) or {}
                rejected = int(partial.get("rejectedLogRecords") or 0) if isinstance(partial, dict) else 0
            except (ValueError, TypeError):  # an answer that isn't the collector's shape: accepted is what the status said
                partial, rejected = {}, 0
            if rejected:
                log.warning("the OTLP collector dropped %s of %s: %s", partial["rejectedLogRecords"],
                            plural(len(events), "event"), partial.get("errorMessage") or "")
        return r.status_code, _first_line(r.text or "")


@dataclass
class SyslogSink(Sink):
    """RFC 5424 syslog: over TCP or TLS framed by octet counting (RFC 6587), or one UDP datagram per event (no
    acknowledgement: delivery past the socket is the network's). APP-NAME `receiptdb`, MSGID the operation, the SIEM
    event as JSON for the message, with at most SYSLOG_RECORDS record IDs; facility RECEIPTDB_SIEM_SYSLOG_FACILITY
    (13, log audit), severity notice, or warning for a denial. A connection per round. TLS verifies the server against
    the system's CAs (SSL_CERT_FILE names a private CA's bundle). A message longer than a UDP datagram can be here is
    refused as content (413), so the round isolates and dead-letters that event instead of retrying it forever."""
    facility: int = 13
    timeout: float = HTTP_TIMEOUT

    def __post_init__(self):
        u = urlsplit(self.url)
        self.scheme, self.host = u.scheme, u.hostname
        self.port = u.port or {"udp": 514, "tcp": 514, "tls": 6514}[u.scheme]

    def message(self, e: dict, tenant: str) -> bytes:
        ev = siem_event(e, tenant, SYSLOG_RECORDS)
        severity = 4 if ev["outcome"] == "denied" else 5
        host = "".join(c for c in HOST if 33 <= ord(c) <= 126)[:255] or "-"
        return (f"<{self.facility * 8 + severity}>1 {e['at']} {host} receiptdb - {ev['op'][:32]} - "
                + json.dumps(ev, default=str)).encode()

    def send(self, tenant: str, events: list[dict], msg_id: str) -> tuple[int, str]:
        messages = [self.message(e, tenant) for e in events]
        if self.scheme == "udp":
            family, kind, proto, _, address = socket.getaddrinfo(self.host, self.port, type=socket.SOCK_DGRAM)[0]
            with socket.socket(family, kind, proto) as s:
                for m in messages:
                    try:
                        s.sendto(m, address)
                    except OSError as e:
                        if e.errno != errno.EMSGSIZE:
                            raise
                        return 413, f"a message of {len(m)} bytes is longer than a UDP datagram here"
            return 200, ""
        with socket.create_connection((self.host, self.port), timeout=self.timeout) as raw:
            if self.scheme == "tls":
                ctx = ssl.create_default_context()
                ctx.minimum_version = ssl.TLSVersion.TLSv1_2  # the default already, stated: never an older protocol
                s = ctx.wrap_socket(raw, server_hostname=self.host)
            else:
                s = raw
            try:
                s.sendall(b"".join(str(len(m)).encode() + b" " + m for m in messages))
            finally:
                if s is not raw:
                    s.close()
        return 200, ""


def config_errors(v: dict) -> list[str]:
    """What `receipt config check` says about the SIEM settings (`v`: the parsed environment)."""
    errors = []
    if v.get("RECEIPTDB_SIEM_SPLUNK_URL") and not v.get("RECEIPTDB_SIEM_SPLUNK_TOKEN"):
        errors.append("RECEIPTDB_SIEM_SPLUNK_URL needs RECEIPTDB_SIEM_SPLUNK_TOKEN: the HTTP Event Collector's token")
    for name, schemes in (("RECEIPTDB_SIEM_SPLUNK_URL", ("http", "https")), ("RECEIPTDB_SIEM_OTLP_URL", ("http", "https")),
                          ("RECEIPTDB_SIEM_SYSLOG_URL", ("tcp", "tls", "udp"))):
        url = v.get(name)
        if url:
            u = urlsplit(url)
            if u.scheme not in schemes or not u.hostname:
                errors.append(f"{name}: {' or '.join(s + '://' for s in schemes)} and a host, not {public_url(url)!r}")
    for item in v.get("RECEIPTDB_SIEM_OTLP_HEADERS") or ():
        if "=" not in item or not item.split("=", 1)[0].strip():
            errors.append("RECEIPTDB_SIEM_OTLP_HEADERS: comma-separated name=value pairs (values percent-encoded)")
            break
    if (v.get("RECEIPTDB_SIEM_SYSLOG_FACILITY") or 0) > 23:
        errors.append("RECEIPTDB_SIEM_SYSLOG_FACILITY: a syslog facility is 0 to 23 (13 is log audit)")
    return errors


def sinks_from_env() -> list[Sink]:
    """The sinks the environment configures; ValueError for a combination that doesn't work (the server doesn't
    start), the same messages as `receipt config check`."""
    names = ("RECEIPTDB_SIEM_SPLUNK_URL", "RECEIPTDB_SIEM_SPLUNK_TOKEN", "RECEIPTDB_SIEM_OTLP_URL",
             "RECEIPTDB_SIEM_OTLP_HEADERS", "RECEIPTDB_SIEM_SYSLOG_URL", "RECEIPTDB_SIEM_SYSLOG_FACILITY")
    v = {n: config.get(n) for n in names}
    errors = config_errors(v)
    if errors:
        raise ValueError("; ".join(errors))
    sinks: list[Sink] = []
    if v["RECEIPTDB_SIEM_SPLUNK_URL"]:
        sinks.append(SplunkSink("splunk", v["RECEIPTDB_SIEM_SPLUNK_URL"], token=v["RECEIPTDB_SIEM_SPLUNK_TOKEN"],
                                index=config.get("RECEIPTDB_SIEM_SPLUNK_INDEX"),
                                sourcetype=config.get("RECEIPTDB_SIEM_SPLUNK_SOURCETYPE")))
    if v["RECEIPTDB_SIEM_OTLP_URL"]:
        headers = {}
        for item in v["RECEIPTDB_SIEM_OTLP_HEADERS"]:
            k, val = item.split("=", 1)
            headers[k.strip().lower()] = unquote(val.strip())
        sinks.append(OtlpSink("otlp", v["RECEIPTDB_SIEM_OTLP_URL"], headers=headers))
    if v["RECEIPTDB_SIEM_SYSLOG_URL"]:
        sinks.append(SyslogSink("syslog", v["RECEIPTDB_SIEM_SYSLOG_URL"], facility=v["RECEIPTDB_SIEM_SYSLOG_FACILITY"]))
    return sinks


# ------------------------------------------------------------------------------------------ the rounds

class Source:
    """The webhook scheduler's source of SIEM rounds (ADR-0028 point 3): a round per sink and schema, the default
    schema and every tenant's (`tenants(conn)` -> [(name, schema)], Enterprise). Before a schema's first round its
    cursor is written: at the position the schema's feed had when the sink was first configured (a mark in the
    default schema's settings, `siem:<sink>:since`, says when: `started`'s time, the server's start before it served,
    so what was logged before the first round is still sent, G-38; the first round's time without it), or its start
    with RECEIPTDB_SIEM_FROM=start. The default schema's cursor is `started`'s feed position when this process writes
    the mark (G-38a); with several replicas starting at once the first to write it sets the mark for all. So a schema
    that appears after that (a new tenant) is sent from its start, nothing it logged before the next refresh
    skipped, and a schema whose first round comes later for another reason (a tenant M3-03's conversion hadn't
    reached, a replica that refreshed after another wrote the mark) starts where the rest did, not at its own
    beginning (AH-2). A cursor once written is kept: a sink removed and added again resumes where it stopped."""

    def __init__(self, sinks: list[Sink], schema: str, tenants: Callable | None = None,
                 ops: tuple[str, ...] | None = None, from_start: bool = False, batch: int = 100,
                 started: tuple[str, int] | None = None):
        self.sinks, self.schema, self.tenants = sinks, schema, tenants
        self.ops = tuple(ops) if ops else None
        self.from_start, self.batch, self.started = from_start, batch, started
        self._ready: set[tuple[str, str]] = set()
        self._position: dict[str, int] = {}  # per sink, once this process wrote its mark: kept across a failed first round

    @classmethod
    def from_env(cls, sinks: list[Sink], schema: str, tenants: Callable | None = None,
                 started: tuple[str, int] | None = None) -> "Source":
        return cls(sinks, schema, tenants, config.get("RECEIPTDB_SIEM_OPS") or None,
                   config.get("RECEIPTDB_SIEM_FROM") == "start", started=started)

    def target(self, sink: Sink) -> Target:
        return Target(sink.url, (), self.ops)

    def __call__(self, connect) -> list[Webhook]:
        conn = connect()
        pairs = [("default", self.schema)] + (list(self.tenants(conn)) if self.tenants is not None else [])
        hooks = []
        for sink in self.sinks:
            self._prepare(conn, sink, pairs)
            hooks += [self.hook(sink, name, schema) for name, schema in pairs if (sink.name, schema) in self._ready]
        return hooks

    def hook(self, sink: Sink, tenant: str, schema: str) -> Webhook:
        hook = Webhook(schema, self.target(sink), tenant=tenant, cursor_key=sink.cursor_key, sender=lambda *a: None,
                       batch=self.batch, kind=f"SIEM sink {sink.name}", observe=sink.observe,
                       dead_letters_hint=f"receipt webhook dead-letters --sink {sink.name}")
        hook.send = lambda target, events, msg_id: sink.send(hook.tenant, events, msg_id)  # a renamed tenant's new name
        return hook

    def _prepare(self, conn, sink: Sink, pairs: list[tuple[str, str]]) -> None:
        waiting = [(name, schema) for name, schema in pairs if (sink.name, schema) not in self._ready]
        if not waiting:
            return
        _in(conn, self.schema)
        mark = f"{sink.cursor_key}:since"
        marked = conn.execute("""INSERT INTO settings (key, value) VALUES (%s, coalesce(%s, now()::text))
                                 ON CONFLICT (key) DO NOTHING RETURNING value""",
                              (mark, self.started[0] if self.started else None)).fetchone()
        since = (marked or conn.execute("SELECT value FROM settings WHERE key = %s", (mark,)).fetchone())["value"]
        # The default schema's position at the start, when this process wrote the mark (G-38a), kept until its cursor
        # is written (G-38d); a tenant has no position taken then, and goes by the time.
        if self.started and marked:
            self._position[sink.name] = self.started[1]
        position = self._position.get(sink.name)
        for name, schema in waiting:
            try:
                if conn.execute("SELECT to_regnamespace(quote_ident(%s)) IS NULL AS gone", (schema,)).fetchone()["gone"]:
                    continue
                _in(conn, schema)
                found = migrate.recorded(conn, "core")
                if found is None or found[0] < migrate.latest_version():
                    continue  # M3-03's conversion hasn't reached it: its cursor is written once it has
                start_cursor(Ledger(conn, schema), from_start=self.from_start, cursor_key=sink.cursor_key, at=since,
                             after=position if schema == self.schema else None)
                self._ready.add((sink.name, schema))
            except psycopg.Error as e:
                log.warning("the SIEM sink %s can't start in %s yet: %s", sink.name, name, e)


def _in(conn, schema: str) -> None:
    conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))


def status(led: Ledger, sinks: list[Sink], ops: tuple[str, ...] | None = None) -> dict:
    """Each sink's state in `led`'s schema, as `/v1/status` shows it to the deployment (webhooks.status)."""
    from .webhooks import status as round_status
    return {s.name: round_status(led, Target(s.url, (), ops), s.cursor_key) for s in sinks}
