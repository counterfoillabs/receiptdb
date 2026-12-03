"""Signed webhooks for lifecycle events (retractions, supersessions, erasures, quarantine, ...): one endpoint
for the default schema, from the environment, and one per Enterprise tenant (ADR-0028).

    RECEIPTDB_WEBHOOK_URL=https://app.internal/receiptdb-events
    RECEIPTDB_WEBHOOK_SECRET=whsec_...             # required with a URL; `receipt webhook secret` prints one
    RECEIPTDB_WEBHOOK_SECRET_PREVIOUS=whsec_...    # optional: also signs, while the receiver moves to the new one
    RECEIPTDB_WEBHOOK_OPS=retract,supersede,erase   # optional; default: every lifecycle operation, and feed_fork
    RECEIPTDB_WEBHOOK_FROM=start                    # optional: also send past events (default: from now)

Deliveries are Standard Webhooks (https://www.standardwebhooks.com): a POST of ``{"events": [...]}`` (the change
feed's format; see Ledger.events) with

    webhook-id: <the same on every retry of this batch>
    webhook-timestamp: <unix seconds>
    webhook-signature: v1,<base64 HMAC-SHA256 of "<id>.<timestamp>.<body>">   (one per valid secret, space-separated)

keyed by the secret's bytes (the base64 after ``whsec_``). Receivers verify with any Standard Webhooks library,
or with `verify()`, and de-duplicate by `webhook-id` or event ID: delivery is at least once, in order (a batch in
flight at a crash, a lost connection or a failover may arrive twice). During a rotation every delivery is signed by
both secrets.

Before each POST the round pins the batch (`<cursor key>:inflight` in `settings`: the cursor, the batch's first and
last event, a digest of its IDs, its `webhook-id`) in one committed statement on its own lock-holding connection
(roadmap M5-10 PR-A). A later round at the same cursor sends that batch again as itself, never a longer one: the same
events under the same `webhook-id` (re-filtered, and then renamed, only if the target's filter or the dead letters
changed what it takes). The commit is the fence: it succeeds only while the round's session, so its lock, is alive on a
writable primary and, with a synchronous standby (the scheduler's connections raise `synchronous_commit` from `off` or
`local` to `on`), once the standby has everything before it, the events just read included. A fence that fails, blocks
past FENCE_TIMEOUT or comes back with a WARNING (a cancelled synchronous-replication wait: committed locally only)
sends nothing and ends the round's connection.

A `webhook-id` is ``msg_<schema>_<cursor key>_<first event>_<last event>`` for a feed batch and each part of one
halved, a refused event's retry alone, the head and its probe, and a replay of one dead letter. Two kinds add
``_<12 hex>``, the start of a SHA-256 of the batch's event IDs, since bounds don't name their events: a replay of several
dead letters (a set, not a range of the feed), and a resumed batch that the filter or the dead letters changed.

One `Scheduler` per process runs every endpoint's rounds on a pool of workers. A round (`Webhook.round`) holds
the endpoint's advisory lock, so one replica at a time sends and moves the cursor; the cursor, the endpoint's
state (due time, backoff, failure streak) and its dead letters live in the endpoint's schema, so replicas share
one schedule. A receiver that is down or failing is retried forever; an event it refuses as content (most 4xx)
is isolated by halving the batch and, once another event was accepted beside it, leaves the line and is retried
alone, then dead-lettered (`webhook_dead_letters`) while later events go on.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import json
import logging
import queue
import secrets as _secrets
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Callable, Iterable, Sequence
from urllib.parse import urlsplit, urlunsplit

import psycopg
from psycopg.rows import dict_row

from . import config, migrate, pooling
from .ledger import LIFECYCLE_OPS, Ledger, plural

if TYPE_CHECKING:  # httpx is the server extra's: imported when a sender is made, so `receipt webhook secret`,
    import httpx   # `receipt check` and the dead-letter commands run on a core install (review AD-2)

try:
    from . import metrics as _metrics
except ImportError:  # prometheus_client not installed
    _metrics = None

log = logging.getLogger("receiptdb.webhooks")
CURSOR_KEY = "webhook_cursor"
LOCK = "receiptdb:webhooks"
SECRET_PREFIX = "whsec_"
TOLERANCE = 300           # seconds a receiver accepts between the timestamp and its clock (against replays)
HTTP_TIMEOUT = 10.0
# 4xx statuses that say the endpoint is misconfigured or overloaded, not that it refuses the content: an outage.
OUTAGE_4XX = frozenset({401, 403, 404, 408, 410, 429})
# Of those, the ones that say the credentials or the URL are wrong: retried like any outage, but waiting won't end the
# streak (a key without the right to delete, BK-1).
MISCONFIGURED_4XX = frozenset({401, 403, 404, 410})
IDLE, MAX_IDLE = 2.0, 30.0          # an endpoint with nothing to send is asked again after this, doubling
BACKOFF, MAX_BACKOFF = 1.0, 300.0   # a failing endpoint is retried after this, doubling
PENDING_BACKOFF = 30.0              # a refused event out of the line is retried alone after this, doubling
STUCK_LOCK = 300.0                  # an endpoint's lock held this long by an idle session is logged, then again after as long
FENCE_TIMEOUT = 30.0                # a fence blocked this long (a synchronous standby that never acknowledges) is cancelled
REFRESH = 5.0                       # the scheduler reads the endpoints at most this often


# ------------------------------------------------------------------------------------------ the format

def new_secret() -> str:
    """A signing secret in Standard Webhooks' form: ``whsec_`` and the base64 of 32 random bytes."""
    return SECRET_PREFIX + base64.b64encode(_secrets.token_bytes(32)).decode()


def secret_key(secret: str) -> bytes:
    """The key bytes of a ``whsec_`` secret; ValueError for anything else."""
    if not isinstance(secret, str) or not secret.startswith(SECRET_PREFIX):
        raise ValueError("a webhook secret is whsec_ and base64, Standard Webhooks' form "
                         "(`receipt webhook secret` prints a new one)")
    try:
        key = base64.b64decode(secret[len(SECRET_PREFIX):], validate=True)
    except (binascii.Error, ValueError):
        raise ValueError("a webhook secret is whsec_ and base64: what follows whsec_ isn't base64") from None
    if not 24 <= len(key) <= 64:
        raise ValueError("a webhook secret's key is 24 to 64 bytes (`receipt webhook secret` prints one of 32)")
    return key


def sign(secret: str, msg_id: str, timestamp: str, body: bytes) -> str:
    """One signature, ``v1,<base64 HMAC-SHA256 of "<id>.<timestamp>.<body>">``."""
    mac = hmac.new(secret_key(secret), f"{msg_id}.{timestamp}.".encode() + body, hashlib.sha256).digest()
    return "v1," + base64.b64encode(mac).decode()


def signature_header(secrets: Sequence[str], msg_id: str, timestamp: str, body: bytes) -> str:
    """The ``webhook-signature`` header: a signature per valid secret, space-separated."""
    return " ".join(sign(s, msg_id, timestamp, body) for s in secrets)


def verify(secret: str | Sequence[str], body: bytes, headers, tolerance: int = TOLERANCE,
           now: float | None = None) -> bool:
    """True if a delivery is authentic and recent: `headers` (any mapping; names in any case) carry
    ``webhook-id``, ``webhook-timestamp`` within `tolerance` seconds of now, and a ``webhook-signature`` list
    with a signature by `secret` (or by any of several, for a receiver mid-rotation)."""
    h = {str(k).lower(): v for k, v in headers.items()}
    msg_id, timestamp, given = h.get("webhook-id"), h.get("webhook-timestamp"), h.get("webhook-signature")
    if not msg_id or not timestamp or not given or not _readable_timestamp(timestamp):
        return False
    if abs((now if now is not None else time.time()) - int(timestamp)) > tolerance:
        return False
    expected = [sign(s, msg_id, timestamp, body) for s in ([secret] if isinstance(secret, str) else secret)]
    return any(hmac.compare_digest(g.encode(), e.encode()) for g in given.split() for e in expected)


def _readable_timestamp(timestamp) -> bool:
    """Seconds as `int` reads them without raising: ASCII digits (`str.isdigit` also takes `²`), and few enough of
    them (more than 4,300 raise in `int`; twelve reach the year 33658)."""
    return isinstance(timestamp, str) and timestamp.isascii() and timestamp.isdigit() and len(timestamp) <= 12


# What a sender raises on an event's shape (GB-9): Python's own exceptions for a value it can't read or format. Only
# these are the sender's own. Anything else is taken for an outage, as every exception was before: the network's and
# TLS's (OSError), the HTTP client's, psycopg's, a key store's or a tenant's (ReceiptError and the like), an SDK's, a
# RuntimeError or MemoryError of the process. A dead letter needs an operator, an outage retries by itself, so the
# doubt goes to the outage: a bug that raises something else stalls its feed and is named in /v1/status, as before.
OWN_EXCEPTIONS = (TypeError, ValueError, LookupError, AttributeError, ArithmeticError, RecursionError, AssertionError)
OWN_MODULES = frozenset({"builtins", "json", "json.decoder"})


def senders_own(e: BaseException) -> bool:
    """Whether a sender's exception is its own (a shape it can't format, a bug) and never an outage's: one of Python's
    own exceptions for a bad value (`OWN_EXCEPTIONS`), raised as itself, not a library's or ReceiptDB's subclass of
    one (psycopg's, an SDK's, `ReceiptError`s: an endpoint, a database or a key store that didn't answer)."""
    if isinstance(e, OSError) or not isinstance(e, OWN_EXCEPTIONS):
        return False
    return type(e).__module__ in OWN_MODULES


def refusal_name(status: int | None) -> str:
    """How a refusal is named in errors and the log: its HTTP status, or the sender's own failure (no request)."""
    return f"HTTP {status}" if status is not None else "the sender's own error"


def refused_as_content(status: int) -> bool:
    """A 4xx other than those that mean a misconfigured or overloaded endpoint (ADR-0028 point 5)."""
    return 400 <= status < 500 and status not in OUTAGE_4XX


def lock_key(schema: str, cursor_key: str = CURSOR_KEY) -> str:
    """The advisory-lock key of an endpoint's rounds, held by a round on its connection and taken as a transaction
    lock by `set` and `remove`. The delivery cursor's is 0.5's key, `receiptdb:webhooks:<schema>`, so that in the
    rolling-upgrade window a 0.5 replica leading delivery and 0.6's rounds exclude each other (review AD-1); any
    other sink's carries its cursor key, so M3-22's sinks exclude only their own rounds (E-4)."""
    return f"{LOCK}:{schema}" if cursor_key == CURSOR_KEY else f"{LOCK}:{schema}:{cursor_key}"


def public_url(url: str) -> str:
    """A URL as `/v1/status`, `show` and the log carry it: without the credentials its userinfo may hold (an
    endpoint behind basic auth), which are the deployment's, not the tenant's (review AD-3)."""
    parts = urlsplit(url)
    if "@" not in parts.netloc:
        return url
    host = parts.netloc.rsplit("@", 1)[1]
    return urlunsplit((parts.scheme, host, parts.path, parts.query, parts.fragment))


@dataclass(frozen=True)
class Target:
    """Where an endpoint sends and how it signs: re-read under the round's lock, so a removal, a rotation or a new
    URL is exact at the next round. `secrets` is the current secret, then the previous one while it is valid. `ops`
    None sends every operation (M3-22's SIEM sinks: the whole audit log). `filter(event)`, when set, narrows the
    events sent further than their operation can (M3-07's answer spans: a `derive` of an answer, not of a chunk): an
    event it declines passes without a request, so it is never a refusal's evidence (point 5: evidence is a request the
    receiver accepted; review AK-2)."""
    url: str
    secrets: tuple[str, ...]
    ops: tuple[str, ...] | None = LIFECYCLE_OPS
    previous_until: datetime | None = None
    filter: Callable | None = field(default=None, compare=False)

    def wants(self, op: str) -> bool:
        return self.ops is None or op in self.ops

    def takes(self, event: dict) -> bool:
        """Whether the endpoint is sent this event: its operation is wanted and its filter, if any, takes it."""
        return self.wants(event["op"]) and (self.filter is None or self.filter(event))


def target_from_env() -> Target | None:
    """The default schema's endpoint (RECEIPTDB_WEBHOOK_URL and the rest), or None without a URL. A URL without a secret, or a
    secret not in the ``whsec_`` form, is refused: the server doesn't start."""
    url = config.get("RECEIPTDB_WEBHOOK_URL")
    if not url:
        return None
    secret = config.get("RECEIPTDB_WEBHOOK_SECRET")
    if not secret:
        raise ValueError("webhooks need a secret: set RECEIPTDB_WEBHOOK_SECRET (`receipt webhook secret` prints one)")
    secrets = [secret] + ([config.get("RECEIPTDB_WEBHOOK_SECRET_PREVIOUS")] if config.get("RECEIPTDB_WEBHOOK_SECRET_PREVIOUS") else [])
    for name, s in zip(("RECEIPTDB_WEBHOOK_SECRET", "RECEIPTDB_WEBHOOK_SECRET_PREVIOUS"), secrets):
        try:
            secret_key(s)
        except ValueError as e:
            raise ValueError(f"{name}: {e}") from None
    return Target(url, tuple(secrets), tuple(config.get("RECEIPTDB_WEBHOOK_OPS") or LIFECYCLE_OPS))


class HttpSender:
    """POSTs a batch to the target as Standard Webhooks. Returns (status, the body's first line); raises when no
    answer came (a timeout, a refused connection). Redirects are not followed."""

    def __init__(self, client: httpx.Client | None = None):
        if client is None:
            import httpx
            client = httpx.Client(timeout=HTTP_TIMEOUT, follow_redirects=False)
        self.http = client

    def __call__(self, target: Target, events: list[dict], msg_id: str) -> tuple[int, str]:
        body = json.dumps({"events": events}, default=str).encode()
        ts = str(int(time.time()))
        from .outbound import call  # the answer's first 64 KiB at most, within a deadline (GB-16)
        r = call(self.http, "POST", target.url, truncate=True, content=body, headers={
            "content-type": "application/json", "webhook-id": msg_id, "webhook-timestamp": ts,
            "webhook-signature": signature_header(target.secrets, msg_id, ts, body)})
        return r.status_code, _first_line(getattr(r, "text", "") or "")


def _first_line(text: str) -> str:
    return (text.strip().splitlines() or [""])[0][:200]


# ------------------------------------------------------------------------------------------ the round

@dataclass
class Result:
    """What a round did: `outcome` is sent, idle, failed, not_due, busy (another replica's round), removed (no
    endpoint row or cursor), gone (the schema was dropped) or behind (its schema is older than the code);
    `next_in`, when the endpoint's state decides it, the seconds until it is due again."""
    outcome: str
    sent: int = 0
    next_in: float | None = None


class _Outage(Exception):
    def __init__(self, status: int | None, error: str):
        super().__init__(error)
        self.status, self.error = status, error


class Unfenced(psycopg.OperationalError):
    """The fence before a POST didn't hold: its commit was cancelled, or blocked past FENCE_TIMEOUT, or came back with a
    WARNING (a synchronous-replication wait cancelled or terminated: committed locally only). Nothing is sent; the round
    raises like any database error, and the scheduler closes the connection, so the endpoint's lock goes with it."""


class _Round:
    def __init__(self, target: Target, cursor: int, conn=None, pin: dict | None = None, now: float | None = None,
                 dead_letters: bool = True):
        self.target, self.cursor = target, cursor
        self.saved = cursor  # the cursor as committed: a move is written before the next POST or with the round's state
        self.conn = conn    # the round's own connection, holding the endpoint's lock: the fence commits on it
        self.pin = pin      # the feed batch pinned when the round began (None: none, or not a feed batch's)
        self.dead_letters = dead_letters  # whether the endpoint had any refused event when the round began
        self.accepted = 0   # events this round POSTed and the receiver accepted: the evidence for a refusal
        self.delivered = 0
        self.moved = False
        self.refusal: tuple[int | None, str] = (None, "")  # the last refusal as content: status, the body's first line
        # The database's clock when the round began, and ours then: `now()` is the database's clock without a round trip.
        self._clock = (now, time.monotonic())

    def now(self) -> float:
        return self._clock[0] + (time.monotonic() - self._clock[1])


class Webhook:
    """One endpoint: a schema's change feed, a cursor key and where it sends (ADR-0028 point 7: M3-22's sinks are
    the same class with a sender and a cursor key of their own). `target` is a Target, or `target(conn)` returning
    one (None: the endpoint was removed), read under the round's lock. `sender(target, events, msg_id)` returns
    (status, the body's first line) and raises when no answer came; HttpSender by default."""

    def __init__(self, schema: str, target, *, tenant: str = "default", cursor_key: str = CURSOR_KEY,
                 sender: Callable | None = None, client: httpx.Client | None = None, batch: int = 100,
                 max_attempts: int | None = None, retry_pause: float = 2.0, kind: str = "webhook endpoint",
                 observe: Callable | None = None, dead_letters_hint: str = "receipt webhook dead-letters"):
        self.schema, self.tenant, self.cursor_key = schema, tenant, cursor_key
        self.kind = kind                          # what the log calls it
        self.observe = observe or _observe        # (tenant label, outcome, n): the metrics' counter
        self.dead_letters_hint = dead_letters_hint  # the command the log names for its dead letters
        self._target = target
        self.send = sender or HttpSender(client)
        self.batch = batch
        self.max_attempts = max_attempts or config.get("RECEIPTDB_WEBHOOK_MAX_ATTEMPTS")
        self.retry_pause = retry_pause            # before the second try of a batch refused as content
        self.pending_backoff = PENDING_BACKOFF
        self.lock_key = lock_key(schema, cursor_key)
        self.state_key = f"{cursor_key}:state"
        self.inflight_key = f"{cursor_key}:inflight"  # the pin: the batch being sent, written before each POST
        self.idle = IDLE                          # the scheduler's hint: when to try again after an empty round
        self.max_idle = MAX_IDLE                  # ... doubling up to this
        self.error_backoff = BACKOFF              # the scheduler's hint after a round that raised
        self._behind_logged = False
        self._stuck_logged = float("-inf")       # when a lock held by an idle session was last logged (AY-9)
        # The round's ledger while a round runs, on the round's connection: for a sender that reads the schema (M3-07's
        # answer spans read the answers their events name). None between rounds.
        self.ledger: Ledger | None = None

    @property
    def key(self) -> tuple[str, str]:
        return self.schema, self.cursor_key

    @property
    def label(self) -> str:
        """The metrics' tenant label: `default`, or the tenant's name, as every tenant series is labelled (AY-12)."""
        return self.tenant

    def round(self, conn: psycopg.Connection, force: bool = False) -> Result:
        """One round on `conn` (autocommit, dict rows; any schema: the round sets its own `search_path`). `force`
        ignores the endpoint's due time (tests, and a round run by hand). Raises on a database error: the caller
        closes the connection, so the lock never outlives it.

        A round that catches up sends one batch in seven statements: the lock (with the schema's presence and the
        `search_path`), the endpoint's row of state, the feed (stamped and read in one pipeline), the fence, the POST,
        the cursor and state written in one statement, and the unlock. Each is a round trip; the fence and the write
        each wait for a commit."""
        # A schema dropped since the scheduler listed it: setting a search_path to it creates nothing, but a
        # Ledger.connect would (E-9).
        head = conn.execute(_ROUND_HEAD_SQL, (self.schema, self.lock_key, self.schema)).fetchone()
        if not head["ok"]:
            self._busy(conn)
            return Result("busy")
        write = None
        try:
            result, write = self._locked_round(conn, force, head["gone"])
            return result
        finally:
            try:
                if write is not None:  # the cursor and the state, committed before the lock goes
                    conn.execute(*write)
            finally:
                conn.execute("SELECT pg_advisory_unlock(hashtext(%s))", (self.lock_key,))

    def _busy(self, conn) -> None:
        """Another session holds this endpoint's lock: counted (outcome `busy`), and logged when that session has been
        idle for STUCK_LOCK, which no round is (each one's statements and its receiver's timeout are far shorter): the
        session of a host lost mid-round, kept until the server's TCP keepalives end it (AY-9, pooling.KEEPALIVES)."""
        self.observe(self.label, "busy")
        if time.monotonic() - self._stuck_logged < STUCK_LOCK:
            return
        holder = conn.execute(
            """SELECT a.pid, host(a.client_addr) AS client, a.application_name AS application,
                      extract(epoch FROM now() - a.state_change) AS idle
               FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
               WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
                 AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
                 AND ((l.classid::bigint << 32) | l.objid::bigint) = hashtext(%s)::bigint AND a.state = 'idle'""",
            (self.lock_key,)).fetchone()
        if holder is not None and holder["idle"] >= STUCK_LOCK:
            self._stuck_logged = time.monotonic()
            log.warning("the %s for %s is not delivering: an idle session has held its lock for %.0f s (pid %s, client %s, "
                        "application %r), as a host lost mid-round leaves it until the database's TCP keepalives end the "
                        "session; SELECT pg_terminate_backend(%s) frees it now", self.kind, self.tenant, holder["idle"],
                        holder["pid"], holder["client"] or "local", holder["application"], holder["pid"])

    def _locked_round(self, conn, force: bool, gone: bool) -> tuple[Result, tuple | None]:
        """The round under the lock: its result, and the write (the cursor moved, the state) to commit before the
        unlock, or None."""
        if gone:
            return Result("gone"), None
        row = self._read_state(conn)
        found = row["version"]
        if found is None or found < migrate.latest_version():
            # A tenant M3-03's background conversion hasn't reached: the worker never migrates (E-11).
            if not self._behind_logged:
                log.info("the %s for %s waits: its schema %s is version %s, this release expects %s",
                         self.kind, self.tenant, self.schema, found, migrate.latest_version())
                self._behind_logged = True
            return Result("behind"), None
        self._behind_logged = False
        if "cursor" not in row:  # a table of this version missing (dropped by hand): read as before, which says so
            row = {**conn.execute(_STATE_SQL, (self.cursor_key, self.state_key, self.inflight_key)).fetchone(),
                   "dead_letters": True}
        target = self._target(conn) if callable(self._target) else self._target
        if target is None or row["cursor"] is None:  # removed, or not set yet: never "from the start" (E-7)
            return Result("removed"), None
        state = json.loads(row["state"]) if row["state"] else {}
        if not force and (state.get("next_due") or 0) > row["now"]:
            return Result("not_due", next_in=state["next_due"] - row["now"]), None
        led = self.ledger = Ledger(conn, self.schema)
        r = _Round(target, int(row["cursor"]), conn, _feed_pin(row["inflight"]), now=row["now"],
                   dead_letters=row["dead_letters"])
        try:
            if r.dead_letters:  # none at the round's start: no replay asked for, no refusal pending (only rounds add them)
                self._replays(led, r)
                self._pending(led, r)
            self._feed(led, r)
        except _Outage as o:
            return self._failed(state, r, o)
        finally:
            self.ledger = None
        saved = None
        if r.delivered or state.get("failures"):
            saved = {**state, "next_due": None, "failures": 0, "streak_since": None,
                     "delivered": state.get("delivered", 0) + r.delivered,
                     **({"last_delivery_at": r.now(), "last_status": None} if r.delivered else {})}
        result = Result("sent", sent=r.delivered, next_in=0.0) if r.delivered or r.moved else Result("idle")
        return result, self._write(r, saved)

    def _read_state(self, conn) -> dict:
        """The schema's recorded version and, at this release's, the endpoint's cursor, state and pin, the database's
        clock, and whether it has any refused event (`dead_letters`), in one statement. A schema without the tables
        this one names (never versioned, or from before them) is read as `migrate.recorded` reads it: its version alone."""
        params = ("core", self.cursor_key, self.state_key, self.inflight_key, self.cursor_key)
        try:
            if conn.autocommit:
                return conn.execute(_ROUND_STATE_SQL, params).fetchone()
            with conn.transaction():  # a savepoint: a missing table doesn't end the caller's transaction
                return conn.execute(_ROUND_STATE_SQL, params).fetchone()
        except (psycopg.errors.UndefinedTable, psycopg.errors.UndefinedColumn):
            found = migrate.recorded(conn, "core")
            return {"version": found[0] if found else None}

    # -- the three kinds of work, in order: replays asked for, refused events out of the line, the feed

    def _replays(self, led: Ledger, r: _Round) -> None:
        """Dead letters an admin asked to replay: sent first, in ID order, `batch` at a time; each accepted goes. Only
        those the cursor has passed: one dead-lettered by hand at the head of the feed is passed by the feed first,
        or its row would be gone before the feed passed over it, and it would be sent twice."""
        ids = [x["event_id"] for x in led.conn.execute(
            """SELECT d.event_id FROM webhook_dead_letters d JOIN events e ON e.id = d.event_id
               WHERE d.cursor_key = %s AND d.replay_requested_at IS NOT NULL
                 AND e.feed_seq <= (SELECT receiptdb_feed_after(%s))
               ORDER BY d.event_id LIMIT %s""", (self.cursor_key, r.cursor, self.batch))]
        if not ids:
            return
        events = _events_by_id(led, ids)

        def accepted(evs):
            led.conn.execute("DELETE FROM webhook_dead_letters WHERE cursor_key = %s AND event_id = ANY(%s)",
                             (self.cursor_key, [e["id"] for e in evs]))
            r.delivered += len(evs)
        refused = self._deliver(r, events, accepted, kind="replay")
        if refused is not None:  # still a dead letter; GET shows it, and it may be replayed again
            led.conn.execute("""UPDATE webhook_dead_letters SET replay_requested_at = NULL, attempts = attempts + 1,
                                    last_status = %s, last_error = %s WHERE cursor_key = %s AND event_id = %s""",
                             (r.refusal[0], r.refusal[1], self.cursor_key, refused["id"]))

    def _pending(self, led: Ledger, r: _Round) -> None:
        """Refused events with evidence, out of the line: each retried alone on its own backoff, dead-lettered after
        RECEIPTDB_WEBHOOK_MAX_ATTEMPTS refusals in all."""
        rows = led.conn.execute(
            """SELECT event_id FROM webhook_dead_letters WHERE cursor_key = %s AND dead_at IS NULL AND evidence
                 AND replay_requested_at IS NULL AND coalesce(next_attempt_at, '-infinity') <= now()
               ORDER BY event_id LIMIT 10""", (self.cursor_key,)).fetchall()
        for e in _events_by_id(led, [x["event_id"] for x in rows]):
            if self._attempt(r, [e], tries=1, kind="pending"):
                led.conn.execute("DELETE FROM webhook_dead_letters WHERE cursor_key = %s AND event_id = %s",
                                 (self.cursor_key, e["id"]))
                r.delivered += 1
            else:
                self._refused(led, e, r, evidence=True)

    def _feed(self, led: Ledger, r: _Round) -> None:
        """The feed after the cursor, a batch at a time. A batch pinned by an earlier round at this cursor (sent, and
        then the round ended before the cursor moved: a crash, a lost connection, a failover) is sent again as itself:
        the feed up to its last event, so the same events under the same `webhook-id`, never a longer batch."""
        feed = led.events(after=r.cursor, limit=self.batch, ops=None, pipelined=True)  # everything, to move past other ops
        if not feed:
            return
        pin = _pinned(r.pin, r.cursor, feed)
        if pin is not None:
            feed = feed[:[e["id"] for e in feed].index(pin["last_id"]) + 1]
        rows = {x["event_id"]: x for x in led.conn.execute(
            "SELECT event_id, evidence, dead_at FROM webhook_dead_letters WHERE cursor_key = %s AND event_id = ANY(%s)",
            (self.cursor_key, [e["id"] for e in feed]))} if r.dead_letters else {}
        # An event out of the line (refused with evidence, or dead-lettered by hand) is passed over.
        sendable = [e for e in feed if r.target.takes(e)
                    and not (e["id"] in rows and (rows[e["id"]]["evidence"] or rows[e["id"]]["dead_at"]))]
        if sendable and sendable[0]["id"] in rows:
            return self._head(led, r, sendable[0])
        before = {e["id"]: prev["id"] for prev, e in zip(feed, feed[1:])}  # each event's predecessor in the feed

        def accepted(evs):
            self._move(led, r, evs[-1]["id"])
            r.delivered += len(evs)
        name = _resumed_name(pin, sendable, self._msg_id(sendable)) if pin is not None and sendable else None
        refused = self._deliver(r, sendable, accepted, kind="feed", msg_id=name) if sendable else None
        if refused is None:
            self._move(led, r, feed[-1]["id"])
            if len(feed) < self.batch and pin is None:
                r.moved = False  # the end of the feed: nothing more right now
            return
        evidence = r.accepted > 0
        self._refused(led, refused, r, evidence=evidence)
        if evidence:  # it leaves the line: later events go on while it is retried from its row
            self._move(led, r, refused["id"])
            return
        if refused["id"] in before:  # wait at the head of the feed, for a probe
            self._move(led, r, before[refused["id"]])
        raise _Outage(r.refusal[0], f"{refusal_name(r.refusal[0])} refusing event {refused['id']}: {r.refusal[1]}")

    def _head(self, led: Ledger, r: _Round, head: dict) -> None:
        """A refused event with no evidence heads the feed: it is retried alone, on the endpoint's backoff, so a
        receiver that was refusing everything for a while gets it in order once it recovers. Refused again, the
        next event in `ops` after it, sent alone once, is the probe: accepted, the refusal has its evidence and the
        event leaves the line; refused, the endpoint is in an outage. With nothing after it, it waits (E-5)."""
        if self._attempt(r, [head], tries=1, kind="head"):
            led.conn.execute("DELETE FROM webhook_dead_letters WHERE cursor_key = %s AND event_id = %s",
                             (self.cursor_key, head["id"]))
            r.delivered += 1
            self._move(led, r, head["id"])
            return
        self._refused(led, head, r, evidence=False)
        probe = self._probe(led, r, head)
        if probe:
            if self._attempt(r, probe, tries=1, kind="probe"):
                r.delivered += 1
                led.conn.execute("""UPDATE webhook_dead_letters SET evidence = true,
                                        next_attempt_at = now() + make_interval(secs => %s)
                                    WHERE cursor_key = %s AND event_id = %s""",
                                 (self.pending_backoff, self.cursor_key, head["id"]))
                self._kill_if_spent(led, head["id"])
                self._move(led, r, probe[0]["id"])
                return
            raise _Outage(r.refusal[0], f"{refusal_name(r.refusal[0])} refusing event {probe[0]['id']}, the probe for event "
                                        f"{head['id']} which was refused: {r.refusal[1]}")
        raise _Outage(r.refusal[0], f"{refusal_name(r.refusal[0])} refusing event {head['id']} (nothing after it to show the "
                                    f"receiver accepts others): {r.refusal[1]}")

    def _probe(self, led: Ledger, r: _Round, head: dict) -> list[dict]:
        """The event sent alone after a refused head, to show the receiver accepts others: the next one the target
        takes. With a filter, the first it takes among the next `batch` events in `ops` (none there: the head waits, as
        with nothing after it)."""
        found = led.events(after=head["id"], limit=1 if r.target.filter is None else self.batch, ops=r.target.ops)
        return [e for e in found if r.target.takes(e)][:1]

    # -- sending

    def _deliver(self, r: _Round, events: list[dict], accepted: Callable, kind: str,
                 msg_id: str | None = None) -> dict | None:
        """POST `events`, halving a batch refused as content (tried twice first) down to single events, in order;
        `accepted(part)` after each part the receiver takes. Returns the first event refused alone, or None. `msg_id`
        names the whole batch (a resumed pin's); each part is named by its own bounds."""
        if self._attempt(r, events, tries=2, kind=kind, msg_id=msg_id):
            accepted(events)
            return None
        if len(events) == 1:
            return events[0]
        mid = len(events) // 2
        return self._deliver(r, events[:mid], accepted, kind) or self._deliver(r, events[mid:], accepted, kind)

    def _msg_id(self, events: list[dict]) -> str:
        return f"msg_{self.schema}_{self.cursor_key}_{events[0]['id']}_{events[-1]['id']}"

    def _attempt(self, r: _Round, events: list[dict], tries: int, kind: str, msg_id: str | None = None) -> bool:
        """True when the receiver accepts `events`; False when it refuses them as content `tries` times; raises
        _Outage for anything else (no answer, 5xx, 401, 429, ...). Every POST follows its fence (`_fence`), which
        raises, sending nothing, when the round no longer holds the endpoint on a writable primary."""
        if msg_id is None:
            msg_id = self._msg_id(events)
            if kind == "replay" and len(events) > 1:  # a set of dead letters, not a range of the feed: by content too
                msg_id = f"{msg_id}_{_digest(events)[:12]}"
        for i in range(tries):
            if i and self.retry_pause:
                time.sleep(self.retry_pause)
            self._fence(r, events, msg_id, kind)
            try:
                status, text = self.send(r.target, events, msg_id)
            except Exception as e:  # noqa: BLE001 - whatever failed, delivery must go on (issue hunt H-015)
                if not senders_own(e):
                    # the HTTP client's own failure, by what it raised (outbound.ClientFailed carries it)
                    shown = e.__cause__ if type(e).__name__ == "ClientFailed" and e.__cause__ is not None else e
                    raise _Outage(None, f"{type(shown).__name__}: {shown}") from e
                # The sender couldn't make a request of these events (GB-9: a shape it can't format): a refusal of
                # them as content, so the round isolates the event, later ones go on, and it is dead-lettered with
                # the error, instead of the batch being retried for good as an outage would be
                log.warning("%s for %s: the sender failed on events %s to %s: %s: %s", self.kind, self.tenant,
                            events[0]["id"], events[-1]["id"], type(e).__name__, e)
                r.refusal = (None, f"the sender failed on it: {type(e).__name__}: {e}"[:300])
                continue
            if 200 <= status < 300:
                r.accepted += len(events)
                return True
            if not refused_as_content(status):
                raise _Outage(status, f"HTTP {status}: {text}" if text else f"HTTP {status}")
            r.refusal = (status, text)
        return False

    def _fence(self, r: _Round, events: list[dict], msg_id: str, kind: str) -> None:
        """Pin `events` (the cursor, their bounds, a digest of their IDs, the `webhook-id`, the kind of send) in one
        committed statement on the round's own connection before they are POSTed (roadmap M5-10 PR-A). A feed batch's
        pin lets a later round send the same batch again; the commit is the fence: it succeeds only while this session
        (so the endpoint's lock) is alive on a writable primary and, under a synchronous standby (`synchronous_commit`
        raised to `on` on the scheduler's connections), once the standby has everything before it, the events just
        read included. Another kind's send keeps a feed pin still at this cursor, nested, so a crash then doesn't lose it."""
        if r.cursor != r.saved:  # a part accepted before this one: the cursor past it committed before this POST
            self._save_cursor(r)
        pin = {"cursor": r.cursor, "first_id": events[0]["id"], "last_id": events[-1]["id"], "msg_id": msg_id,
               "kind": kind, "digest": _digest(events)}
        if kind == "feed":
            r.pin = pin
        elif r.pin is not None and r.pin.get("cursor") == r.cursor:
            pin["feed"] = r.pin
        fence(r.conn, self.inflight_key, json.dumps(pin))

    # -- bookkeeping, under the lock

    def _move(self, led: Ledger, r: _Round, position: int) -> None:
        """Move the cursor. It is written before the round's next POST (`_fence`) or with its state at the end
        (`_write`), so a batch accepted and the round's bookkeeping after it commit together."""
        if position != r.cursor:
            r.cursor, r.moved = position, True

    def _save_cursor(self, r: _Round) -> None:
        r.conn.execute(_UPSERT_SQL, (self.cursor_key, str(r.cursor)))
        r.saved = r.cursor

    def _write(self, r: _Round, state: dict | None) -> tuple | None:
        """The round's last write: the cursor where it moved and the endpoint's `state`, in one statement (None: no
        change)."""
        rows = ([(self.cursor_key, str(r.cursor))] if r.cursor != r.saved else []) + \
               ([(self.state_key, json.dumps(state))] if state is not None else [])
        if not rows:
            return None
        return (_UPSERT_SQL.replace("(%s, %s)", ", ".join(["(%s, %s)"] * len(rows))), [v for row in rows for v in row])

    def _refused(self, led: Ledger, event: dict, r: _Round, evidence: bool) -> None:
        """Record a refusal of one event: a pending row (or one more attempt on it); with evidence, retried alone
        later, and dead-lettered once it has been refused RECEIPTDB_WEBHOOK_MAX_ATTEMPTS times."""
        status, text = r.refusal
        attempts = led.conn.execute(
            """INSERT INTO webhook_dead_letters (cursor_key, event_id, attempts, evidence, last_status, last_error)
               VALUES (%s, %s, 1, %s, %s, %s)
               ON CONFLICT (cursor_key, event_id) DO UPDATE SET attempts = webhook_dead_letters.attempts + 1,
                   evidence = webhook_dead_letters.evidence OR EXCLUDED.evidence,
                   last_status = EXCLUDED.last_status, last_error = EXCLUDED.last_error
               RETURNING attempts""", (self.cursor_key, event["id"], evidence, status, text)).fetchone()["attempts"]
        if evidence:
            led.conn.execute("""UPDATE webhook_dead_letters SET next_attempt_at = now() + make_interval(secs => %s)
                                WHERE cursor_key = %s AND event_id = %s""",
                             (self._pending_delay(attempts), self.cursor_key, event["id"]))
            self._kill_if_spent(led, event["id"])

    def _kill_if_spent(self, led: Ledger, event_id: int) -> None:
        dead = led.conn.execute(
            """UPDATE webhook_dead_letters SET dead_at = now(), next_attempt_at = NULL
               WHERE cursor_key = %s AND event_id = %s AND evidence AND dead_at IS NULL AND attempts >= %s
               RETURNING attempts, last_status""", (self.cursor_key, event_id, self.max_attempts)).fetchone()
        if dead:
            log.warning("%s for %s: event %s dead-lettered after %s (last %s); "
                        "`%s` lists it, --replay sends it again",
                        self.kind, self.tenant, event_id, plural(dead["attempts"], "refusal"),
                        refusal_name(dead["last_status"]),
                        self.dead_letters_hint)
            self.observe(self.label, "dead_lettered")

    def _pending_delay(self, attempts: int) -> float:
        return min(self.pending_backoff * 2 ** max(0, attempts - 1), MAX_BACKOFF)

    def _failed(self, state: dict, r: _Round, o: _Outage) -> tuple[Result, tuple | None]:
        failures = state.get("failures", 0) + 1
        backoff = min(BACKOFF * 2 ** (failures - 1), MAX_BACKOFF)
        now = r.now()
        url = r.target.url
        write = self._write(r, {**state, "next_due": now + backoff, "failures": failures,
                                "streak_since": state.get("streak_since") or now, "last_status": o.status,
                                "last_error": o.error, "failures_total": state.get("failures_total", 0) + 1,
                                "delivered": state.get("delivered", 0) + r.delivered,
                                **({"last_delivery_at": now} if r.delivered else {})})
        self.observe(self.label, "failed")
        log.warning("%s delivery for %s to %s failed (%s); retrying in %.0fs", self.kind, self.tenant, public_url(url),
                    o.error, backoff)
        return Result("failed", sent=r.delivered, next_in=backoff), write


_UPSERT_SQL = """INSERT INTO settings (key, value) VALUES (%s, %s)
                 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value"""
_FENCE_SQL = _UPSERT_SQL
# A round's first statement: the endpoint's lock, whether its schema is gone, and, when it holds the lock in a schema
# still there, the schema's search_path (OFFSET 0: the lock is taken once, before the CASE reads it).
_ROUND_HEAD_SQL = """SELECT ok, gone, CASE WHEN ok AND NOT gone
                                           THEN set_config('search_path', quote_ident(%s) || ', public', false) END
                     FROM (SELECT pg_try_advisory_lock(hashtext(%s)) AS ok,
                                  to_regnamespace(quote_ident(%s)) IS NULL AS gone OFFSET 0) head"""
# The endpoint's row of state: its cursor, state and pin, and the database's clock.
_STATE_SQL = """SELECT (SELECT value FROM settings WHERE key = %s) AS cursor,
                       (SELECT value FROM settings WHERE key = %s) AS state,
                       (SELECT value FROM settings WHERE key = %s) AS inflight,
                       extract(epoch FROM clock_timestamp())::float8 AS now"""
# ... with the schema's version first (migrate.recorded's) and whether the endpoint has any refused event.
_ROUND_STATE_SQL = """SELECT (SELECT version FROM schema_versions WHERE component = %s) AS version,
                             (SELECT value FROM settings WHERE key = %s) AS cursor,
                             (SELECT value FROM settings WHERE key = %s) AS state,
                             (SELECT value FROM settings WHERE key = %s) AS inflight,
                             extract(epoch FROM clock_timestamp())::float8 AS now,
                             EXISTS (SELECT 1 FROM webhook_dead_letters WHERE cursor_key = %s) AS dead_letters"""


def fence(conn, key: str, value: str, timeout: float | None = None) -> None:
    """Write `value` to `settings` at `key` in one committed statement on `conn` (autocommit), or raise Unfenced: the
    statement blocked past `timeout` (FENCE_TIMEOUT; a watchdog cancels it), or a WARNING came back with it. A
    synchronous-replication wait that is cancelled or terminated returns success with a WARNING ("canceling wait for
    synchronous replication ... already committed locally"); its text follows `lc_messages` and it has no SQLSTATE of
    its own, so any WARNING during the statement counts (Fable's D1). The watchdog firing fails the fence by itself:
    a cancel that lands in the synchronous wait returns success, and a role at `client_min_messages = error` would
    hide its WARNING (the scheduler's connections lower that to `warning`, for a cancel by anyone else)."""
    assert conn.autocommit, "the fence is one committed statement: an autocommit connection"
    warnings: list[str] = []

    def heard(diag) -> None:
        if diag.severity_nonlocalized == "WARNING":
            warnings.append(diag.message_primary or "")
    done, fired = threading.Event(), threading.Event()

    def watchdog() -> None:
        if done.is_set():
            return
        fired.set()
        try:
            conn.cancel_safe()
        except Exception as e:  # noqa: BLE001 - the fence fails anyway: `fired` is set
            log.warning("cancelling a blocked webhook fence failed: %s", e)
    timer = threading.Timer(FENCE_TIMEOUT if timeout is None else timeout, watchdog)
    timer.daemon = True
    conn.add_notice_handler(heard)
    timer.start()
    try:
        conn.execute(_FENCE_SQL, (key, value))
    except psycopg.errors.QueryCanceled as e:
        when = f"after {timer.interval:.0f} s" if fired.is_set() else "(not by its watchdog)"
        raise Unfenced(f"the fence before a webhook POST was cancelled {when}: "
                       f"the database didn't commit it ({e})") from e
    finally:
        done.set()
        timer.cancel()
        conn.remove_notice_handler(heard)
    if fired.is_set() or warnings:
        why = (f"committed with a warning, so it may be on this server only: {warnings[0]}" if warnings else
               f"blocked for {timer.interval:.0f} s and was cancelled, so it may be on this server only")
        raise Unfenced(f"the fence before a webhook POST {why}")


def _digest(events: list[dict]) -> str:
    return hashlib.sha256(",".join(str(e["id"]) for e in events).encode()).hexdigest()[:16]


def _feed_pin(raw: str | None) -> dict | None:
    """The feed batch an endpoint's pin holds: the pin itself, or the one another kind of send kept nested in it."""
    try:
        pin = json.loads(raw) if raw else None
    except ValueError:
        return None
    if not isinstance(pin, dict):
        return None
    pin = pin if pin.get("kind") == "feed" else pin.get("feed")
    return pin if isinstance(pin, dict) else None


def _pinned(pin: dict | None, cursor: int, feed: list[dict]) -> dict | None:
    """`pin` when it still names a batch of `feed` (read from `cursor`): pinned at this cursor, its first and last
    events both there, in order. Otherwise None: the cursor moved since, an event it names is gone (archived, or
    lost to a restore: Fable's D2), or the batch size shrank past it."""
    if pin is None or pin.get("cursor") != cursor:
        return None
    ids = [e["id"] for e in feed]
    first, last = pin.get("first_id"), pin.get("last_id")
    if first not in ids or last not in ids or ids.index(first) > ids.index(last):
        return None
    return pin


def _resumed_name(pin: dict, sendable: list[dict], default: str) -> str:
    """The `webhook-id` of a resumed batch: the pinned one for the same events; otherwise (the target's filter or the
    dead letters changed what it takes) a new one, named by its content (its default name and the first 12 of its
    digest), never an earlier batch's for other events."""
    digest = _digest(sendable)
    return pin["msg_id"] if digest == pin.get("digest") else f"{default}_{digest[:12]}"


def _events_by_id(led: Ledger, ids: list[int]) -> list[dict]:
    if not ids:
        return []
    rows = led.conn.execute("SELECT id, at, op, record_id, detail FROM events WHERE id = ANY(%s) ORDER BY id", (ids,))
    return [{**x, "at": x["at"].isoformat()} for x in rows]


def _observe(tenant: str, outcome: str, n: int = 1) -> None:
    if _metrics is not None:
        _metrics.observe_webhook(outcome, n, tenant)


# ------------------------------------------------------------------------------------------ cursors and status

def start_cursor(led: Ledger, from_start: bool = False, cursor_key: str = CURSOR_KEY, replace: bool = False,
                 at: str | None = None, after: int | None = None) -> None:
    """Write an endpoint's cursor: the feed's end (from now on), or its start with `from_start`. `replace` writes it
    over one left behind (a new endpoint never inherits a removed one's position); otherwise one that exists stays.
    `at` (a timestamp) puts it where the feed was then, the last event written at or before it, instead of at the
    feed's end: a schema whose first round comes after its SIEM sink was configured starts where the others did
    (M3-22, AH-2); a schema with no event that old starts at 0, its start. `after` (a feed position: an event's ID, or
    0) is written as it is: the position taken at the server's start, which a time can't stand for when a transaction
    open across the start stamps its event after one written since (G-38a)."""
    led._stamp_feed()  # the feed's last position now (ADR-0017)
    led.conn.execute(
        f"""INSERT INTO settings (key, value)
            SELECT %(key)s, CASE WHEN %(start)s THEN '0' WHEN %(after)s::bigint IS NOT NULL THEN %(after)s::text
                                 ELSE coalesce((SELECT id FROM events
                                                WHERE feed_seq IS NOT NULL AND (%(at)s::timestamptz IS NULL OR at <= %(at)s::timestamptz)
                                                ORDER BY feed_seq DESC LIMIT 1), 0)::text END
            ON CONFLICT (key) DO {'UPDATE SET value = EXCLUDED.value' if replace else 'NOTHING'}""",
        {"key": cursor_key, "start": from_start, "at": at, "after": after})


def feed_start(led: Ledger) -> tuple[str, int]:
    """The server's start as the exports' "from now": the time and the feed's position (the last stamped event, or 0).
    Taken before it serves; their first rounds come later, on the scheduler's thread (G-38), and a transaction open
    across the start stamps its event after one written since, so the position, not the time, places a cursor (G-38a)."""
    led._stamp_feed()
    row = led.conn.execute("""SELECT now()::text AS at, coalesce((SELECT id FROM events WHERE feed_seq IS NOT NULL
                                                                  ORDER BY feed_seq DESC LIMIT 1), 0) AS position""").fetchone()
    return row["at"], row["position"]


def forget(led: Ledger, cursor_key: str = CURSOR_KEY) -> None:
    """An endpoint removed: its cursor, its state, its pin and its dead letters go."""
    led.conn.execute("DELETE FROM settings WHERE key IN (%s, %s, %s)",
                     (cursor_key, f"{cursor_key}:state", f"{cursor_key}:inflight"))
    if _has_dead_letters(led):
        led.conn.execute("DELETE FROM webhook_dead_letters WHERE cursor_key = %s", (cursor_key,))


def _has_dead_letters(led: Ledger) -> bool:
    return led.conn.execute("SELECT to_regclass('webhook_dead_letters') IS NOT NULL AS t").fetchone()["t"]


def _iso(epoch: float | None) -> str | None:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(epoch)) if epoch else None


def misconfigured_streak(conn, cursor_key: str) -> dict | None:
    """The endpoint's failure streak when its last failure says the credentials or the URL are wrong (MISCONFIGURED_4XX):
    `since`, `status` and `error`. None when it isn't failing, or is failing as a tool that is down does."""
    row = conn.execute("SELECT value FROM settings WHERE key = %s", (f"{cursor_key}:state",)).fetchone()
    state = json.loads(row["value"]) if row else {}
    if not state.get("streak_since") or state.get("last_status") not in MISCONFIGURED_4XX:
        return None
    return {"since": _iso(state["streak_since"]), "status": state["last_status"], "error": state.get("last_error")}


def status(led: Ledger, target: Target, cursor_key: str = CURSOR_KEY) -> dict:
    """An endpoint as `/v1/status` shows it, from its state row: the same from every replica, and never a secret (nor
    credentials in its URL)."""
    row = led.conn.execute("SELECT value FROM settings WHERE key = %s", (f"{cursor_key}:state",)).fetchone()
    state = json.loads(row["value"]) if row else {}
    counts = dead_letter_counts(led, cursor_key)
    rotating = len(target.secrets) > 1
    return {"url": public_url(target.url), "ops": list(target.ops) if target.ops is not None else None,
            "delivered": state.get("delivered", 0),
            "failures": state.get("failures_total", 0), "failing_since": _iso(state.get("streak_since")),
            "last_status": state.get("last_status"), "last_error": state.get("last_error"),
            "last_delivery_at": _iso(state.get("last_delivery_at")), "retry_at": _iso(state.get("next_due")),
            "pending_refusals": counts["pending"], "dead_letters": counts["dead"],
            "rotation": {"previous_valid_until": target.previous_until.isoformat() if target.previous_until else None}
            if rotating else None}


# ------------------------------------------------------------------------------------------ dead letters

DEAD_LETTERS_PAGE = 500     # rows a page of the dead-letter list holds unless asked for fewer (AY-15)
DEAD_LETTERS_MAX = 5000


def dead_letters(led: Ledger, cursor_key: str = CURSOR_KEY, limit: int | None = None,
                 after: int | None = None) -> list[dict]:
    """Pending refusals and dead letters, oldest event first, each with its state (its event is in the feed): `limit`
    of them (all when None) after the event `after`. A receiver refusing for a week leaves tens of thousands (AY-15)."""
    if not _has_dead_letters(led):
        return []
    rows = led.conn.execute(
        """SELECT d.event_id, e.op, e.at, d.attempts, d.evidence, d.first_refused_at, d.next_attempt_at, d.last_status,
                  d.last_error, d.replay_requested_at, d.dead_at
           FROM webhook_dead_letters d JOIN events e ON e.id = d.event_id
           WHERE d.cursor_key = %s AND (%s::bigint IS NULL OR d.event_id > %s)
           ORDER BY d.event_id LIMIT %s""", (cursor_key, after, after, limit)).fetchall()
    return [{**{k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in x.items()},
             "state": "dead" if x["dead_at"] else "pending"} for x in rows]


def dead_letter_counts(led: Ledger, cursor_key: str = CURSOR_KEY) -> dict:
    """How many refused events are `pending` (retried) and `dead` (no longer), whatever a page of them shows."""
    if not _has_dead_letters(led):
        return {"pending": 0, "dead": 0}
    return led.conn.execute("""SELECT count(*) FILTER (WHERE dead_at IS NULL) AS pending,
                                      count(*) FILTER (WHERE dead_at IS NOT NULL) AS dead
                               FROM webhook_dead_letters WHERE cursor_key = %s""", (cursor_key,)).fetchone()


def replay(led: Ledger, event_ids: Iterable[int] | None = None, cursor_key: str = CURSOR_KEY) -> int:
    """Ask the endpoint's next round to send dead letters again (all, or those listed). Returns how many."""
    if not _has_dead_letters(led):
        return 0
    ids = list(event_ids) if event_ids is not None else None
    return led.conn.execute(
        """UPDATE webhook_dead_letters SET replay_requested_at = now()
           WHERE cursor_key = %s AND dead_at IS NOT NULL AND (%s::bigint[] IS NULL OR event_id = ANY(%s))""",
        (cursor_key, ids, ids)).rowcount


def discard(led: Ledger, event_ids: Iterable[int] | None = None, cursor_key: str = CURSOR_KEY) -> int:
    """Drop dead letters (all, or those listed): they won't be sent again. Pending refusals stay. Returns how many."""
    if not _has_dead_letters(led):
        return 0
    ids = list(event_ids) if event_ids is not None else None
    return led.conn.execute(
        """DELETE FROM webhook_dead_letters
           WHERE cursor_key = %s AND dead_at IS NOT NULL AND (%s::bigint[] IS NULL OR event_id = ANY(%s))""",
        (cursor_key, ids, ids)).rowcount


def add_dead_letter(led: Ledger, event_id: int, cursor_key: str = CURSOR_KEY) -> bool:
    """Dead-letter by hand the refused event waiting at the head of the feed with no evidence (nothing after it to
    probe with): the operator's judgment stands in for the evidence, and the next round moves past it. Any other
    event is refused (False)."""
    if not _has_dead_letters(led):
        return False
    return led.conn.execute(
        """UPDATE webhook_dead_letters SET dead_at = now(), evidence = true, next_attempt_at = NULL
           WHERE cursor_key = %s AND event_id = %s AND dead_at IS NULL AND NOT evidence""",
        (cursor_key, event_id)).rowcount == 1


# ------------------------------------------------------------------------------------------ the scheduler

class Scheduler:
    """One per process (ADR-0028 point 3): reads the endpoints from `sources` at most every REFRESH seconds (each
    `source(connect)` returns Webhooks; `connect()` is the scheduler's own direct connection, opened on first use) and
    runs each endpoint's rounds, when due, on `workers` threads with a direct connection each, opened when it
    first has work. The due times kept here are only hints; the endpoint's state row decides."""

    def __init__(self, dsn: "config.Dsn", sources: list[Callable], workers: int | None = None, refresh: float = REFRESH):
        self.dsn, self.sources, self.refresh = dsn, sources, refresh
        self.workers = workers or config.get("RECEIPTDB_WEBHOOK_WORKERS")
        self._hooks: dict[tuple[str, str], Webhook] = {}
        self._due: dict[tuple[str, str], float] = {}
        self._inflight: set[tuple[str, str]] = set()
        self._queue: queue.Queue = queue.Queue()
        self._cv = threading.Condition()
        self._stop = threading.Event()
        self._threads: list[threading.Thread] = []
        self._conn = None
        self._refreshed = -1e9

    def start(self) -> None:
        self._threads = [threading.Thread(target=self._run, name="receiptdb-webhooks", daemon=True)]
        self._threads += [threading.Thread(target=self._work, name=f"receiptdb-webhooks-{i}", daemon=True)
                          for i in range(self.workers)]
        for t in self._threads:
            t.start()
        if _metrics is not None:
            _metrics.WEBHOOK_UP.labels("scheduler").set(1)

    def stop(self, timeout: float = 5.0) -> None:
        self._stop.set()
        with self._cv:
            self._cv.notify_all()
        deadline = time.monotonic() + timeout
        for t in self._threads:
            t.join(max(0.0, deadline - time.monotonic()))
        self._close()
        if _metrics is not None:
            _metrics.WEBHOOK_UP.labels("scheduler").set(0)

    @property
    def alive(self) -> bool:
        return bool(self._threads) and self._threads[0].is_alive()

    def describe(self) -> dict:
        with self._cv:
            return {"alive": self.alive, "endpoints": len(self._hooks)}

    def _connect(self):
        # `synchronous`: a commit here waits for a synchronous standby even where the role or database set
        # `synchronous_commit` lower, so each POST's fence holds (roadmap M5-10 PR-A); no extra round trip.
        return pooling.connect(self.dsn, row_factory=dict_row, autocommit=True, synchronous=True)

    def _close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None

    def _source_conn(self):
        if self._conn is None or self._conn.closed:
            self._conn = self._connect()
        return self._conn

    def _refresh(self) -> None:
        found: dict[tuple[str, str], Webhook] = {}
        for source in self.sources:
            for hook in source(self._source_conn):
                found[hook.key] = hook
        with self._cv:
            for key in list(self._hooks):
                if key not in found:
                    del self._hooks[key]
                    self._due.pop(key, None)
            for key, hook in found.items():
                if key in self._hooks:  # keep its hints; take its new target (the memo) for the next round
                    self._hooks[key]._target, self._hooks[key].tenant = hook._target, hook.tenant
                else:
                    self._hooks[key] = hook
                    self._due[key] = 0.0

    def _run(self) -> None:
        while not self._stop.is_set():
            if time.monotonic() - self._refreshed >= self.refresh:
                try:
                    self._refresh()
                except Exception as e:  # noqa: BLE001 - the control table unreadable for a moment: try again later
                    pooling.log_failure(log, e, "reading the webhook endpoints failed")
                    self._close()
                self._refreshed = time.monotonic()
            with self._cv:
                now = time.monotonic()
                for key, hook in self._hooks.items():
                    if key not in self._inflight and self._due.get(key, 0.0) <= now:
                        self._inflight.add(key)
                        self._queue.put(hook)
                waiting = [self._due[k] for k in self._hooks if k not in self._inflight]
                wake = min(waiting + [self._refreshed + self.refresh])
                self._cv.wait(max(0.01, min(wake - time.monotonic(), 1.0)))
        self._close()

    def _work(self) -> None:
        conn = None
        while not self._stop.is_set():
            try:
                hook = self._queue.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                if conn is None or conn.closed:
                    conn = self._connect()
                result = hook.round(conn)
                hook.error_backoff = BACKOFF
            except Exception as e:  # noqa: BLE001 - a database error: a new connection next time, and on we go
                (log.warning if isinstance(e, psycopg.Error) else log.exception)(
                    "a %s round for %s failed (%s); retrying in %.0fs", hook.kind, hook.tenant, e, hook.error_backoff)
                hook.observe(hook.label, "failed")
                if conn is not None:
                    conn.close()  # the session lock goes with it
                conn = None
                result = Result("error", next_in=hook.error_backoff)
                hook.error_backoff = min(hook.error_backoff * 2, MAX_BACKOFF)
            if result.outcome == "sent":
                hook.idle = min(IDLE, hook.max_idle)
                delay = 0.0
            elif result.next_in is not None:
                delay = result.next_in
            else:  # idle, busy, removed, gone, behind
                delay = hook.idle
                if result.outcome == "idle":
                    hook.idle = min(hook.idle * 2, hook.max_idle)
            if result.sent:
                hook.observe(hook.label, "delivered", result.sent)
            with self._cv:
                self._inflight.discard(hook.key)
                self._due[hook.key] = time.monotonic() + delay
                self._cv.notify_all()
        if conn is not None:
            conn.close()


def default_endpoint(dsn: "config.Dsn", schema: str, target: Target, **kw) -> Webhook:
    """The default schema's endpoint, from the environment: its cursor is written at the feed's end (or its start,
    RECEIPTDB_WEBHOOK_FROM=start) unless one exists."""
    led = Ledger.connect(dsn, schema)
    try:
        start_cursor(led, from_start=config.get("RECEIPTDB_WEBHOOK_FROM") == "start")
    finally:
        led.close()
    return Webhook(schema, target, **kw)
