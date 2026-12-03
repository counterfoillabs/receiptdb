"""Webhook rounds, refusals and dead letters (ADR-0028, roadmap M3-02): the Consequences' test list for the core.
Enterprise's per-tenant endpoints are in ee/tests/test_tenant_webhooks.py."""

import json
import os
import time

import httpx
import psycopg
import pytest

from receiptdb import Ledger, webhooks
from tests.helpers import DIRECT_DSN, DSN
from receiptdb.webhooks import Target, Webhook
from tests.helpers import WEBHOOK_SECRET as SECRET
from tests.helpers import days_ago, deliver, drain, settle, webhook

SCHEMA = "receipt_test_webhooks"
LABELS = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    led.conn.execute("DELETE FROM settings WHERE key LIKE 'webhook_cursor%%'")
    yield led
    led.close()


class Receiver:
    """Accepts a batch unless it holds a refused event (422, as a receiver that can't parse one), or answers
    `always` to everything. Keeps what it accepted, in order, every batch it was sent and each one's `webhook-id`. A
    batch in `lose` (a tuple of its IDs) is handled once and its answer lost: the sender sees a timeout."""

    def __init__(self, refuse=(), always: int | None = None):
        self.refuse, self.always = set(refuse), always
        self.lose: set[tuple[int, ...]] = set()
        self.accepted: list[int] = []
        self.batches: list[list[int]] = []
        self.msg_ids: list[str] = []
        self.client = httpx.Client(transport=httpx.MockTransport(self.handle))

    def handle(self, request: httpx.Request) -> httpx.Response:
        assert webhooks.verify(SECRET, request.content, request.headers)
        ids = [e["id"] for e in json.loads(request.content)["events"]]
        self.batches.append(ids)
        self.msg_ids.append(request.headers["webhook-id"])
        if self.always is not None:
            return httpx.Response(self.always, text="nope")
        refused = bool(self.refuse & set(ids))
        if not refused:
            self.accepted.extend(ids)
        if tuple(ids) in self.lose:
            self.lose.discard(tuple(ids))
            raise httpx.ReadTimeout("the answer was lost", request=request)
        if refused:
            return httpx.Response(422, text="cannot parse event\nmore detail")
        return httpx.Response(204)


def retracts(led, n: int, start: int = 0) -> list[int]:
    """`n` lifecycle events (one retraction each); their IDs in feed order."""
    for i in range(start, start + n):
        led.retract_ids([led.put_source(f"doc {i}", f"doc://{i}", LABELS)], f"withdrawn {i}")
    settle(led)
    return [e["id"] for e in led.events(limit=1000)][-n:]


def rows(led) -> dict[int, dict]:
    return {r["event_id"]: r for r in webhooks.dead_letters(led)}


def test_a_poison_event_is_isolated_and_dead_lettered_while_later_events_arrive(led):
    rx = Receiver()
    hook = webhook(led, rx.client)
    ids = retracts(led, 8)
    poison = ids[3]
    rx.refuse = {poison}
    drain(hook, led)
    assert rx.accepted == [i for i in ids if i != poison]          # everything else, in order, once
    assert [len(b) for b in rx.batches[:2]] == [8, 8]               # the batch was tried twice before it was halved
    pending = rows(led)[poison]
    assert pending["state"] == "pending" and pending["evidence"] and pending["attempts"] == 1
    later = retracts(led, 2, start=8)
    hook.pending_backoff = 0  # its own retries at once (30 s, doubling, by default)
    led.conn.execute("UPDATE webhook_dead_letters SET next_attempt_at = now()")
    for _ in range(6):                                              # its own retries, alone, beside later events
        deliver(hook, led)
    assert rx.accepted[-2:] == later
    dead = rows(led)[poison]
    assert dead["state"] == "dead" and dead["attempts"] == 5 and dead["last_status"] == 422
    assert dead["last_error"] == "cannot parse event"
    assert sum(1 for b in rx.batches if b == [poison]) == 2 + 4     # two tries alone in the bisection, four retries
    # Replayed once the receiver is fixed: the next round sends it, and the row goes.
    rx.refuse = set()
    assert webhooks.replay(led) == 1 and rows(led)[poison]["replay_requested_at"]
    assert deliver(hook, led).sent == 1 and rx.accepted[-1] == poison and rows(led) == {}


def test_a_senders_own_exception_dead_letters_its_event_and_the_feed_goes_on(led):
    """Review GB-9: a sender that raises on an event's shape (the OTLP sink's KeyError on an erased user's actor) was
    taken for an outage, and the feed stalled at that batch for good. A sender's own exception is a refusal of those
    events: the round isolates the event, later ones are delivered, and it is dead-lettered with the error. An outage
    (the network, the HTTP client, the database) is still an outage."""
    rx = Receiver()
    poison = []

    def sender(target, events, msg_id):
        if any(e["id"] in poison for e in events):
            raise KeyError("name")
        return webhooks.HttpSender(rx.client)(target, events, msg_id)
    hook = webhook(led, sender=sender)
    ids = retracts(led, 6)
    poison.append(ids[2])
    drain(hook, led)
    assert rx.accepted == [i for i in ids if i != ids[2]]
    hook.pending_backoff = 0
    for _ in range(6):
        led.conn.execute("UPDATE webhook_dead_letters SET next_attempt_at = now()")
        deliver(hook, led)
    dead = rows(led)[ids[2]]
    assert dead["state"] == "dead" and dead["last_status"] is None
    assert dead["last_error"] == "the sender failed on it: KeyError: 'name'"
    # A sender failing on every event never dead-letters anything: no event has the evidence (E-1)
    led.conn.execute("DELETE FROM webhook_dead_letters")

    def broken(target, events, msg_id):
        raise TypeError("a bug")
    hook.send = broken
    retracts(led, 3, start=6)
    for _ in range(3):
        assert deliver(hook, led).outcome == "failed"
    assert all(r["state"] == "pending" and not r["evidence"] for r in rows(led).values())


@pytest.mark.parametrize("error, own", [
    (KeyError("name"), True), (TypeError("x"), True), (ValueError("x"), True), (UnicodeEncodeError("ascii", "é", 0, 1, "x"), True),
    (httpx.ConnectError("refused"), False), (httpx.ReadTimeout("slow"), False), (OSError("reset"), False),
    (TimeoutError(), False), (ConnectionResetError(), False), (psycopg.OperationalError("gone"), False),
    (json.JSONDecodeError("x", "y", 0), True), (IndexError(), True), (ZeroDivisionError(), True),
    # Anything but Python's own exceptions for a bad value is an outage, as before GB-9: a dead letter is for good
    (RuntimeError("the client has been closed"), False), (MemoryError(), False), (Exception("an SDK's"), False)])
def test_a_senders_own_exception_is_told_from_an_outage(error, own):
    from receiptdb import outbound
    assert webhooks.senders_own(error) is own
    # A key store, a tenant or an SDK that didn't answer, though a ValueError or a LookupError by its bases
    from receiptdb.labels import LabelError
    from receiptdb.ledger import KeyStoreUnavailableError, VectorsUnavailableError

    class SdkEndpointError(LookupError):  # as botocore's EndpointConnectionError is no OSError
        pass
    for outage in (KeyStoreUnavailableError(), VectorsUnavailableError("x"), LabelError("x"), SdkEndpointError("x"),
                   psycopg.errors.InvalidTextRepresentation("x"), psycopg.DataError("x")):
        assert not webhooks.senders_own(outage), outage
    assert not webhooks.senders_own(outbound.AnswerTooLarge("x")) and not webhooks.senders_own(outbound.AnswerTooSlow("x"))


def test_the_http_clients_own_failure_is_an_outage_not_the_events():
    """H-015 beside GB-9: an exception the HTTP client raises while sending (a bug in it or its TLS stack) means no
    answer came, so `outbound.call` gives it as an httpx transport error, and a delivery takes it as an outage, never
    as a refusal of the events it was sending."""
    from receiptdb import outbound

    class Broken:
        def post(self, url, **kw):
            raise RuntimeError("inside the client")
    with pytest.raises(outbound.ClientFailed, match="RuntimeError: inside the client") as e:
        outbound.call(Broken(), "POST", "https://receiver.example/x")
    assert not webhooks.senders_own(e.value)


def test_a_receiver_refusing_everything_dead_letters_nothing_however_long(led):
    """E-1: a 400 from a gateway, or a receiver that can't parse anything, is an outage: no event has the evidence
    a dead letter needs (another accepted beside it)."""
    rx = Receiver(always=400)
    hook = webhook(led, rx.client)
    ids = retracts(led, 5)
    for _ in range(12):
        assert deliver(hook, led).outcome == "failed"
    head = rows(led)
    assert list(head) == [ids[0]] and head[ids[0]]["state"] == "pending" and not head[ids[0]]["evidence"]
    assert led.operational_stats()["webhook_pending"] >= 5           # the position never moved past anything
    state = webhooks.status(led, hook._target)
    assert state["dead_letters"] == 0 and state["pending_refusals"] == 1 and state["failing_since"]
    assert f"event {ids[1]}" in state["last_error"] and "HTTP 400" in state["last_error"]  # the probe, refused
    rx.always = None                                                 # the receiver is fixed: everything, in order
    drain(hook, led)
    assert rx.accepted == ids and rows(led) == {}


def test_a_refusal_at_the_head_of_the_feed_is_proven_by_a_probe_across_replicas(led):
    """E-5: the first refusal has nothing accepted before it. The next event, sent alone, is the probe; the count of
    attempts lives in the table, so it grows to the limit while rounds move between replicas."""
    rx = Receiver()
    hook = webhook(led, rx.client)
    hook.pending_backoff = 0
    first = retracts(led, 1)[0]
    rx.refuse = {first}
    assert deliver(hook, led).outcome == "failed" and not rows(led)[first]["evidence"]
    then = retracts(led, 1, start=1)[0]
    other = Ledger.connect(schema=SCHEMA)                             # a second replica, its own connection
    replica = Webhook(SCHEMA, hook._target, client=rx.client, retry_pause=0)
    replica.pending_backoff = 0
    try:
        assert replica.round(other.conn, force=True).sent == 1        # the probe: accepted, the evidence
        assert rx.accepted == [then] and rows(led)[first]["evidence"] and rows(led)[first]["state"] == "pending"
        for i in range(4):                                            # retried alone, by either replica
            (hook.round(led.conn, force=True) if i % 2 else replica.round(other.conn, force=True))
    finally:
        other.close()
    assert rows(led)[first]["state"] == "dead" and rows(led)[first]["attempts"] == 5


def test_a_lone_refused_event_waits_until_a_sibling_comes_or_an_operator_sets_it_aside(led):
    rx = Receiver()
    hook = webhook(led, rx.client)
    lone = retracts(led, 1)[0]
    rx.refuse = {lone}
    for _ in range(8):
        assert deliver(hook, led).outcome == "failed"               # retried, on the endpoint's backoff
    assert rows(led)[lone]["attempts"] == 8 and rows(led)[lone]["state"] == "pending"
    assert not webhooks.add_dead_letter(led, lone + 1000)            # only the refused event at the head
    assert webhooks.add_dead_letter(led, lone)                       # the operator's judgment stands in
    after = retracts(led, 1, start=1)[0]
    drain(hook, led)
    assert rx.accepted == [after] and rows(led)[lone]["state"] == "dead"
    assert webhooks.discard(led, [lone]) == 1 and rows(led) == {}


def test_outages_are_retried_never_dead_lettered_and_replicas_share_one_backoff(led):
    """5xx, timeouts and 429 wait in the feed; the backoff is the endpoint's (E-6): another replica's round finds it
    not yet due, and /v1/status says the same from either."""
    calls = []

    def down(request):
        calls.append(request)
        if len(calls) % 3 == 0:
            raise httpx.ConnectTimeout("no answer", request=request)
        return httpx.Response(503 if len(calls) % 3 == 1 else 429)

    client = httpx.Client(transport=httpx.MockTransport(down))
    hook = webhook(led, client)
    retracts(led, 3)
    backoffs = [deliver(hook, led).next_in for _ in range(6)]
    assert backoffs == [1.0, 2.0, 4.0, 8.0, 16.0, 32.0] and rows(led) == {}
    other = Ledger.connect(schema=SCHEMA)
    try:
        replica = Webhook(SCHEMA, hook._target, client=client)
        before = len(calls)
        assert replica.round(other.conn).outcome == "not_due" and len(calls) == before
        assert webhooks.status(other, hook._target) == webhooks.status(led, hook._target)
    finally:
        other.close()
    assert 30 < led.operational_stats()["webhook_retry_seconds"] + 32 and led.operational_stats()["webhook_dead_letters"] == 0


def test_a_removed_endpoint_sends_nothing_whatever_the_memo_says(led):
    """E-7: the round re-reads the endpoint and its cursor under the lock; either missing ends it, and a missing cursor
    is never the feed's start."""
    rx = Receiver()
    hook = webhook(led, rx.client, from_start=True)
    retracts(led, 2)
    gone = Webhook(SCHEMA, lambda conn: None, client=rx.client)     # a stale memo: its row was removed
    assert deliver(gone, led).outcome == "removed"
    webhooks.forget(led)                                             # `remove`: the cursor, state and dead letters
    assert deliver(hook, led).outcome == "removed" and rx.batches == []


def pin(led) -> dict | None:
    row = led.conn.execute("SELECT value FROM settings WHERE key = 'webhook_cursor:inflight'").fetchone()
    return json.loads(row["value"]) if row else None


def test_a_batch_resent_after_a_crash_is_the_same_batch(led):
    """M5-10 PR-A, M5-46's W2: a repeat carries the same event IDs and the same `webhook-id`. The round's backend dies
    after the receiver took the batch and before the cursor moved (a crash, a lost connection, a failover); events
    written since don't join the batch when it is sent again.

    This fails on the code before PR-A: its next round re-read the feed from the unmoved cursor, five events by then,
    and sent all five, named by their first and last IDs (`msg_..._<first>_<last>`): `rx.batches[1]` was
    `first + later` and its `webhook-id` another. Nothing kept the first batch's bounds; now its pin does."""
    rx = Receiver()
    hook = webhook(led, rx.client)
    first = retracts(led, 3)
    crashing = Ledger.connect(DIRECT_DSN, schema=SCHEMA)              # a direct backend, so its pid is the round's
    pid = crashing.conn.execute("SELECT pg_backend_pid() AS p").fetchone()["p"]
    post = hook.send

    def crash_after_posting(target, events, msg_id):
        answer = post(target, events, msg_id)
        led.conn.execute("SELECT pg_terminate_backend(%s, 5000)", (pid,))  # waits until the backend is gone
        return answer
    hook.send = crash_after_posting
    try:
        with pytest.raises(psycopg.OperationalError):
            hook.round(crashing.conn, force=True)
    finally:
        hook.send = post
        crashing.close()
    assert rx.accepted == first and pin(led)["last_id"] == first[-1]
    later = retracts(led, 2, start=3)
    sent = deliver(hook, led).sent
    assert rx.batches == [first, first] and rx.msg_ids[1] == rx.msg_ids[0]
    assert sent == 3
    drain(hook, led)
    assert rx.batches[2:] == [later] and rx.accepted == first + first + later
    webhooks.forget(led)                                             # `remove` takes the pin with the cursor
    assert pin(led) is None


def test_a_pinned_halving_part_resumes(led):
    """A refused batch is halved; each part is pinned as it is sent. The round ends while the second half is in
    flight (its answer lost); the next round sends that half again, as itself, and goes on halving it."""
    rx = Receiver()
    hook = webhook(led, rx.client)
    ids = retracts(led, 8)
    poison = ids[6]
    rx.refuse = {poison}
    rx.lose = {tuple(ids[4:])}
    assert deliver(hook, led).outcome == "failed"
    assert rx.batches == [ids, ids, ids[:4], ids[4:]] and rx.accepted == ids[:4]
    assert pin(led)["cursor"] == ids[3] and (pin(led)["first_id"], pin(led)["last_id"]) == (ids[4], ids[7])
    more = retracts(led, 2, start=8)
    drain(hook, led)
    assert rx.batches[4] == ids[4:] and rx.msg_ids[4] == rx.msg_ids[3]  # not ids[4:] + more, under another name
    assert rx.batches[5:11] == [ids[4:], ids[4:6], [ids[6], ids[7]], [ids[6], ids[7]], [poison], [poison]]
    assert rx.accepted == ids[:4] + ids[4:6] + [ids[7]] + more
    assert rows(led)[poison]["evidence"]                             # out of the line, retried alone later


def test_a_changed_filter_refilters_the_pin(led):
    """The pin holds the batch's bounds, not its events: it is sent again from the feed through the target as it is
    now, so an event the filter now declines is left out, and the batch, no longer the same, gets a new
    `webhook-id`. Events written since still don't join it."""
    rx = Receiver()
    hook = webhook(led, rx.client)
    ids = retracts(led, 4)
    rx.lose = {tuple(ids)}
    assert deliver(hook, led).outcome == "failed"
    retracts(led, 2, start=4)
    hook._target = Target(hook._target.url, hook._target.secrets, filter=lambda e: e["id"] != ids[1])
    assert deliver(hook, led).sent == 3
    assert rx.batches[1] == [ids[0], ids[2], ids[3]] and rx.msg_ids[1] != rx.msg_ids[0]


def test_a_pin_naming_an_event_that_no_longer_exists_is_ignored(led):
    """Fable's D2: a pin whose events are gone (archived, or lost to a restore) is stale: the feed is read as if
    there were none, and nothing is sent under its name."""
    rx = Receiver()
    hook = webhook(led, rx.client)
    ids = retracts(led, 3)
    cursor = int(led.conn.execute("SELECT value FROM settings WHERE key = 'webhook_cursor'").fetchone()["value"])
    for first, last in ((ids[0], ids[-1] + 1000), (-1, ids[1])):    # its last event gone; its first
        led.conn.execute("INSERT INTO settings (key, value) VALUES ('webhook_cursor:inflight', %s) "
                         "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                         (json.dumps({"cursor": cursor, "first_id": first, "last_id": last, "msg_id": "msg_gone",
                                      "kind": "feed", "digest": "0"}),))
        assert webhooks._pinned(webhooks._feed_pin(json.dumps(pin(led))), cursor, led.events(after=cursor, ops=None)) is None
    assert deliver(hook, led).sent == 3 and rx.batches == [ids] and "msg_gone" not in rx.msg_ids


def test_scheduler_connections_raise_synchronous_commit_from_local():
    """Each POST's fence is a commit that, under a synchronous standby, returns only once the standby has it: the
    scheduler's connections raise `synchronous_commit` from `off` or `local` (set by the role, the database, the DSN)
    to `on`, in the keepalives' statement. `remote_write`, weaker than `on` but still acknowledged by the standby,
    and `remote_apply` are left alone; `client_min_messages = error` is lowered to `warning`."""
    from psycopg.conninfo import make_conninfo
    for given, expected in (("local", "on"), ("off", "on"), ("remote_write", "remote_write"),
                            ("remote_apply", "remote_apply"), ("on", "on")):
        scheduler = webhooks.Scheduler(make_conninfo(DIRECT_DSN, options=f"-c synchronous_commit={given}"), [])
        try:
            conn = scheduler._connect()
        except psycopg.OperationalError:
            pytest.skip("Postgres not running; `make up`")
        try:
            assert conn.execute("SHOW synchronous_commit").fetchone()["synchronous_commit"] == expected, given
            assert int(conn.execute("SHOW tcp_keepalives_idle").fetchone()["tcp_keepalives_idle"]) <= 60
        finally:
            conn.close()
    conn = webhooks.Scheduler(make_conninfo(DIRECT_DSN, options="-c client_min_messages=error"), [])._connect()
    try:
        assert conn.execute("SHOW client_min_messages").fetchone()["client_min_messages"] == "warning"
    finally:
        conn.close()


def test_a_schema_behind_the_code_is_skipped_and_a_dropped_one_is_not_made_again(led):
    rx = Receiver()
    hook = webhook(led, rx.client)
    retracts(led, 1)
    led.conn.execute("UPDATE schema_versions SET version = version - 1 WHERE component = 'core'")
    try:
        assert deliver(hook, led).outcome == "behind" and rx.batches == []   # not a failure (E-11)
        assert webhooks.status(led, hook._target)["failures"] == 0
    finally:
        led.conn.execute("UPDATE schema_versions SET version = version + 1 WHERE component = 'core'")
    assert deliver(hook, led).sent == 1
    missing = "receipt_test_webhooks_dropped_by_hand"
    assert Webhook(missing, hook._target).round(led.conn).outcome == "gone"   # E-9
    assert led.conn.execute("SELECT to_regnamespace(%s) AS n", (missing,)).fetchone()["n"] is None


class CountingConn:
    """A round's connection that records each statement it is sent, and whether it went in a pipeline with others."""

    def __init__(self, conn):
        self._conn, self.sent, self._piped = conn, [], False

    def execute(self, query, params=None, **kw):
        self.sent.append((" ".join(str(query).split()), self._piped))
        return self._conn.execute(query, params, **kw)

    def pipeline(self):
        import contextlib

        @contextlib.contextmanager
        def piped():
            with self._conn.pipeline() as p:
                self._piped = True
                try:
                    yield p
                finally:
                    self._piped = False
        return piped()

    def __getattr__(self, name):
        return getattr(self._conn, name)


def test_a_round_that_catches_up_sends_a_batch_in_seven_statements(led):
    """bench/webhook_catchup.py: a round sent 17 statements (17 round trips, three commits), and re-read the migration
    files. Now seven in six round trips: the lock with the schema's presence and search_path, the state with the
    schema's version and whether any event was refused, the feed's stamp and read in one pipeline, the fence, then
    after the POST the cursor and the state in one statement, committed before the unlock."""
    rx = Receiver()
    hook = webhook(led, rx.client)
    ids = retracts(led, 3)
    conn = Ledger.connect(DIRECT_DSN, schema=SCHEMA)
    counting = CountingConn(conn.conn)
    try:
        assert hook.round(counting, force=True).sent == 3
        sent = [q for q, _ in counting.sent]
        assert len(sent) == 7 and [p for _, p in counting.sent] == [False, False, True, True, False, False, False]
        assert sent[0].startswith("SELECT ok, gone") and "schema_versions" in sent[1] and "dead_letters" in sent[1]
        assert sent[2] == "SELECT receiptdb_stamp_feed()" and sent[3].startswith("SELECT id, at, op")
        assert sent[4].startswith("INSERT INTO settings") and sent[6].startswith("SELECT pg_advisory_unlock")
        assert sent[5].startswith("INSERT INTO settings (key, value) VALUES (%s, %s), (%s, %s)")
        state = {r["key"]: r["value"] for r in led.conn.execute(
            "SELECT key, value FROM settings WHERE key LIKE 'webhook_cursor%%'").fetchall()}
        assert int(state["webhook_cursor"]) >= ids[-1]
        saved = json.loads(state["webhook_cursor:state"])
        assert saved["delivered"] == 3 and saved["last_delivery_at"] > 0 and saved["next_due"] is None
        counting.sent.clear()
        assert hook.round(counting, force=True).outcome == "idle"
        assert len(counting.sent) == 5                                 # nothing to send: nothing written
    finally:
        conn.close()
    assert rx.batches == [ids] and rx.accepted == ids


def test_a_round_with_refused_events_reads_them_and_one_without_does_not(led):
    """The replays, the pending refusals and the feed's dead-letter lookup are read only when the endpoint has a row in
    `webhook_dead_letters` at the round's start: only a round adds one, under the lock."""
    rx = Receiver(refuse=set())
    hook = webhook(led, rx.client, max_attempts=1)
    ids = retracts(led, 3)
    rx.refuse = {ids[1]}
    drain(hook, led)
    assert rx.accepted == [ids[0], ids[2]] and rows(led)[ids[1]]["dead_at"] is not None
    conn = Ledger.connect(DIRECT_DSN, schema=SCHEMA)
    counting = CountingConn(conn.conn)
    try:
        later = retracts(led, 1, start=3)
        assert hook.round(counting, force=True).sent == 1
        assert sum("webhook_dead_letters" in q for q, _ in counting.sent) == 4  # the state's EXISTS, replays, pending, feed
        rx.refuse = set()
        assert webhooks.replay(led) == 1
        assert drain(hook, led) == 1 and rx.accepted == [ids[0], ids[2], later[0], ids[1]] and rows(led) == {}
        counting.sent.clear()
        assert hook.round(counting, force=True).outcome == "idle"
        assert sum("webhook_dead_letters" in q for q, _ in counting.sent) == 1  # the state's EXISTS alone
    finally:
        conn.close()


def test_an_archive_takes_the_dead_letters_of_its_events_and_says_so(led, tmp_path):
    """E-13: the archive deletes a prefix of the feed; the cascade takes that prefix's dead letters, counted."""
    rx = Receiver()
    hook = webhook(led, rx.client)
    hook.pending_backoff = 0
    ids = retracts(led, 3)
    rx.refuse = {ids[1]}
    for _ in range(6):
        deliver(hook, led)
    assert rows(led)[ids[1]]["state"] == "dead"
    led.conn.execute("UPDATE events SET at = now() - interval '400 days'")
    cutoff = days_ago(led, 300)
    assert led.archive_events(cutoff, tmp_path / "x.jsonl", dry_run=True)["webhook_dead_letters"] == 1
    done = led.archive_events(cutoff, tmp_path / "x.jsonl")
    assert done["webhook_dead_letters"] == 1 and rows(led) == {}


@pytest.mark.timing
def test_the_delivery_lock_is_0_5s_key_and_another_sink_carries_its_cursor_key(led):
    """Review AD-1: in the rolling-upgrade window a 0.5 replica leading delivery holds `receiptdb:webhooks:<schema>`
    for its life; a 0.6 round on the same key finds it busy, so one deliverer sends at a time and the format changes
    once, when that replica stops. Another sink's key carries its cursor key (E-4)."""
    rx = Receiver()
    hook = webhook(led, rx.client)
    retracts(led, 1)
    assert hook.lock_key == f"{webhooks.LOCK}:{hook.schema}" == webhooks.lock_key(hook.schema)
    assert Webhook(SCHEMA, hook._target, cursor_key="siem_cursor").lock_key == f"{webhooks.LOCK}:{hook.schema}:siem_cursor"
    leader = Ledger.connect(schema=SCHEMA)                           # a 0.5 replica's deliverer, its session lock
    try:
        leader.conn.execute("SELECT pg_advisory_lock(hashtext(%s))", (f"{webhooks.LOCK}:{hook.schema}",))
        assert deliver(hook, led).outcome == "busy" and rx.batches == []
    finally:  # unlocked before closing: through PgBouncer the close returns the backend, whose reset (the
        leader.conn.execute("SELECT pg_advisory_unlock_all()")  # unlock) can land after the next round (G-13)
        leader.close()
    assert deliver(hook, led).sent == 1


def test_a_lock_an_idle_session_keeps_is_counted_logged_and_ends_with_keepalives(led, monkeypatch, caplog):
    """Review AY-9: a host lost mid-round left its backend idle holding the endpoint's lock for up to two hours (the
    OS's keepalive default), every other replica's round `busy`, which said nothing. Connections now ask the server to
    probe an idle peer (`pooling.KEEPALIVES`), and a round kept waiting is counted and, past STUCK_LOCK, logged with
    the session holding the lock."""
    rx = Receiver()
    seen = []
    hook = webhook(led, rx.client, observe=lambda tenant, outcome, n=1: seen.append(outcome))
    lost = Ledger.connect(schema=SCHEMA)                             # the lost host's session, idle with the lock
    try:
        assert int(lost.conn.execute("SHOW tcp_keepalives_idle").fetchone()["tcp_keepalives_idle"]) <= 60
        pid = lost.conn.execute("SELECT pg_backend_pid() AS p, pg_advisory_lock(hashtext(%s))",
                                (hook.lock_key,)).fetchone()["p"]
        assert deliver(hook, led).outcome == "busy" and seen == ["busy"]
        assert "pg_terminate_backend" not in caplog.text            # idle for less than STUCK_LOCK: a round in progress
        monkeypatch.setattr(webhooks, "STUCK_LOCK", 0.0)
        with caplog.at_level("WARNING", logger="receiptdb.webhooks"):
            assert deliver(hook, led).outcome == "busy"
        assert seen == ["busy", "busy"] and "is not delivering: an idle session has held its lock" in caplog.text
        assert f"pg_terminate_backend({pid})" in caplog.text
    finally:
        lost.conn.execute("SELECT pg_advisory_unlock_all()")
        lost.close()
    assert deliver(hook, led).outcome in ("idle", "sent")


def test_a_core_install_without_httpx_prints_a_secret_and_verifies():
    """Review AD-2: httpx is the server extra's; `receipt webhook secret`, `receipt check` with a secret set and the
    dead-letter commands import this module on a core install, so it imports httpx only when it makes a sender."""
    import subprocess
    import sys
    code = ("import sys; sys.modules['httpx'] = None\n"
            "from receiptdb import webhooks\n"
            "s = webhooks.new_secret(); webhooks.secret_key(s)\n"
            "assert webhooks.verify(s, b'x', {'webhook-id': 'm', 'webhook-timestamp': '1', 'webhook-signature': 'v1,x'},"
            " now=1) is False\n"
            "from receiptdb.cli import main; main(['webhook', 'secret'])\n")
    run = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert run.returncode == 0 and run.stdout.startswith("whsec_"), run.stderr


def test_verify_is_false_for_a_timestamp_int_cannot_read():
    """Review GB-17: a superscript digit passes `str.isdigit` and a run of 5,000 digits passes it too; `int` raises on
    both. `verify`'s contract is a bool, so a receiver answers 401, not 500."""
    secret = webhooks.new_secret()
    for timestamp in ("²", "1" * 5000, "١٢٣", "-5", " 5", "1234567890123"):
        headers = {"webhook-id": "m", "webhook-timestamp": timestamp, "webhook-signature": "v1,AAAA"}
        assert webhooks.verify(secret, b"{}", headers) is False, timestamp


class _Endless(httpx.SyncByteStream):
    """An answer that never ends (or `parts` of it), each part 64 KiB, counting what the client pulled."""

    def __init__(self, parts=None, pause=0.0):
        self.parts, self.pause, self.pulled = parts, pause, 0

    def __iter__(self):
        n = 0
        while self.parts is None or n < self.parts:
            n += 1
            self.pulled += 65536
            if self.pause:
                time.sleep(self.pause)
            yield b"x" * 65535 + b"\n"


def test_every_outbound_answer_is_read_to_a_cap_within_a_deadline():
    """Review GB-16: httpx reads a whole answer into memory and its timeout is per read, so a receiver that answered
    without end grew the process until it was killed. `outbound.call` stops at the cap (cut with `truncate`, refused
    without) and at the deadline however steadily the answer arrives; a webhook sender, which keeps a line, cuts it."""
    from receiptdb import outbound
    endless = _Endless()
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, stream=endless)))
    status, line = webhooks.HttpSender(client)(webhooks.Target("https://receiver.example/hook", (SECRET,)), [{"id": 1}],
                                               "msg_1")
    assert status == 200 and line == "x" * 200 and endless.pulled <= 2 * outbound.SINK_CAP
    r = outbound.call(client, "GET", "https://receiver.example/x", cap=1000, truncate=True)
    assert r.status_code == 200 and len(r.content) == 1000 and r.text == "x" * 1000
    with pytest.raises(outbound.AnswerTooLarge, match="https://receiver.example: the answer is longer than 1000"):
        outbound.call(client, "GET", "https://user:pw@receiver.example/x?token=t", cap=1000)
    slow = httpx.Client(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, stream=_Endless(pause=0.05))))
    started = time.monotonic()
    with pytest.raises(httpx.TimeoutException):
        outbound.call(slow, "GET", "https://receiver.example/x", cap=1 << 40, deadline=0.3)
    assert time.monotonic() - started < 2
    ok = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(
        201, json={"a": 1}, headers={"x-kept": "yes"})))
    r = outbound.call(ok, "POST", "https://receiver.example/x", cap=outbound.JSON_CAP, json={})
    assert r.status_code == 201 and r.json() == {"a": 1} and r.headers["x-kept"] == "yes"
    import gzip
    zipped = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(
        200, content=gzip.compress(b'{"b": 2}'), headers={"content-encoding": "gzip"})))
    assert outbound.call(zipped, "GET", "https://receiver.example/x").json() == {"b": 2}  # decoded once, counted decoded


class _Dripper:
    """A local HTTP server that answers its `n`th request on a connection (keep-alive) by dripping the status line and
    headers a byte every `every` seconds without end; earlier requests get a whole, short answer."""

    def __init__(self, n=1, every=0.05):
        import socket
        import threading
        self.n, self.every, self.served = n, every, 0
        self.sock = socket.socket()
        self.sock.bind(("127.0.0.1", 0))
        self.sock.listen()
        self.url = f"http://127.0.0.1:{self.sock.getsockname()[1]}/"
        self.stop = threading.Event()
        threading.Thread(target=self.serve, daemon=True).start()

    def serve(self):
        import threading
        while not self.stop.is_set():
            try:
                conn, _ = self.sock.accept()
            except OSError:
                return
            threading.Thread(target=self.handle, args=(conn,), daemon=True).start()

    def handle(self, conn):
        with conn:
            i = 0
            while not self.stop.is_set():
                data = b""
                while b"\r\n\r\n" not in data:
                    part = conn.recv(65536)
                    if not part:
                        return
                    data += part
                i += 1
                self.served += 1
                if i < self.n:
                    conn.sendall(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok")
                    continue
                try:
                    conn.sendall(b"HTTP/1.1 200 OK\r\nx-drip: ")
                    while not self.stop.is_set():
                        conn.sendall(b"a")
                        time.sleep(self.every)
                except OSError:
                    return

    def close(self):
        self.stop.set()
        self.sock.close()


@pytest.mark.parametrize("n", [1, 2], ids=["a new connection", "a kept-alive one"])
def test_the_deadline_holds_against_a_server_dripping_its_headers(n):
    """GB-16's header gap: the client's timeout is per read, so a server sending a header byte every 50 ms held the
    call for as long as it liked (h11's 16 KiB header limit at 50 ms a byte is 14 minutes; at 10 s a byte, 45 hours).
    The call's deadline now bounds every network operation of the call, the status line and headers included, on a
    new connection and on one kept alive from an earlier call."""
    from receiptdb import outbound
    server = _Dripper(n=n)
    try:
        client = httpx.Client(timeout=10)
        if n == 2:
            assert outbound.call(client, "GET", server.url, deadline=5).text == "ok"
        started = time.monotonic()
        with pytest.raises(httpx.TimeoutException):
            outbound.call(client, "GET", server.url, deadline=0.5)
        took = time.monotonic() - started
        assert 0.4 < took < 2, took
        assert server.served == n  # the dripping answer was the call's own, on the same connection for n=2
        # A call with no deadline left over: the client's own timeouts again, nothing cut short
        plain = _Dripper(n=99)
        try:
            assert outbound.call(client, "GET", plain.url, deadline=5).text == "ok"
        finally:
            plain.close()
    finally:
        server.close()


def test_a_guarded_client_is_under_the_deadline_and_reads_the_environments_proxies(monkeypatch):
    """The guard reaches into httpx (`Client._transport`, `._mounts`, `HTTPTransport._pool._network_backend`): this
    fails on an httpx (or the httpx2 under Anthropic's SDK) that keeps them elsewhere, instead of calls going unbounded
    unseen. And a guarded client is made as httpx makes its own, so a deployment whose way out is HTTPS_PROXY still
    reaches its model, engine, identity provider and Vault: a client given `transport=` ignores the environment."""
    from receiptdb import outbound
    for var in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY", "http_proxy", "https_proxy", "all_proxy", "no_proxy"):
        monkeypatch.delenv(var, raising=False)
    plain = httpx.Client()
    outbound._guard(plain)
    assert isinstance(plain._transport._pool._network_backend, outbound._DeadlineBackend)
    with pytest.raises(ValueError, match="httpx and httpx2"):  # a library by name is one of the two, never an import of
        outbound.client("os")                                 # whatever a caller names
    libraries = ["httpx"]
    try:
        import httpx2  # noqa: F401 - Anthropic's SDK's, with the `live` extra
        libraries.append("httpx2")
    except ImportError:
        pass
    for library in libraries:
        direct = outbound.client(library, cap=10, deadline=1.0, timeout=3)
        assert outbound.guarded(direct) and direct._mounts == {} and direct.timeout.read == 3
        assert isinstance(direct._transport.inner._pool._network_backend, outbound._DeadlineBackend)
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.internal:3128")
    monkeypatch.setenv("NO_PROXY", "vault.internal")
    for library in libraries:
        proxied = outbound.client(library, cap=10, deadline=1.0)
        assert outbound.guarded(proxied) and len(proxied._mounts) == 2
        through = proxied._transport_for_url(type(proxied.base_url)("https://idp.example/keys"))
        assert type(through).__name__ == "GuardedTransport" and (through.cap, through.deadline) == (10, 1.0)
        assert "Proxy" in type(through.inner._pool).__name__ and "proxy.internal" in repr(through.inner._pool._proxy_url)
        assert isinstance(through.inner._pool._network_backend, outbound._DeadlineBackend)
        assert proxied._transport_for_url(type(proxied.base_url)("https://vault.internal/v1")) is proxied._transport
    assert not outbound.guarded(httpx.Client())
    assert not outbound.guarded(httpx.Client(transport=outbound.GuardedTransport(httpx.MockTransport(lambda r: None))))


def test_a_guarded_client_counts_a_compressed_answer_as_it_unpacks():
    """A guarded transport's cap is on what the client would hold: 10 MiB of zeros is 10 KiB of gzip, which passed a
    cap counted on the wire and unpacked in the client. It is decoded under the cap, and given on decoded, once."""
    import gzip

    from receiptdb import outbound
    bomb = gzip.compress(b"\0" * (10 << 20))
    assert len(bomb) < 64 * 1024

    def answer(request):
        body = bomb if request.url.path == "/bomb" else gzip.compress(b'{"keys": []}')
        return httpx.Response(200, stream=httpx.ByteStream(body),
                              headers={"content-encoding": "gzip", "content-length": str(len(body)), "x-kept": "yes"})
    http = outbound.client(cap=64 * 1024, deadline=5.0, inner=httpx.MockTransport(answer))
    with pytest.raises(outbound.AnswerTooLarge, match="longer than 65536 bytes"):
        http.get("https://idp.example/bomb")
    r = http.get("https://idp.example/keys")
    assert r.json() == {"keys": []} and r.headers["x-kept"] == "yes" and "content-encoding" not in r.headers
    # A request that lifts the cap (a connector's file, bounded by its own limit as it is read) is left as it came
    r = http.get("https://idp.example/keys", extensions={"outbound": {"cap": None}})
    assert r.json() == {"keys": []} and r.headers["content-encoding"] == "gzip"


def test_every_sender_reads_its_answer_through_the_capped_call():
    """GB-16, by source: no outbound module reads an answer with httpx's own verbs any more."""
    import inspect
    import re as _re

    from receiptdb import answer_spans, dsr, embedders, importers, llm, onetrust, openlineage, pii, scanners, siem
    for module in (answer_spans, dsr, embedders, importers, llm, onetrust, openlineage, pii, scanners, siem, webhooks):
        source = inspect.getsource(module)
        found = _re.findall(r"(?:self\.http|self\.client|self\._http\(\)|self\._client\(\))\.(?:post|get|request|put)\(",
                            source)
        assert not found, (module.__name__, found)


def test_status_and_the_log_carry_the_url_without_its_credentials(led, caplog):
    """Review AD-3: a URL may embed basic-auth credentials; `/v1/status` is read scope and the log is the operator's."""
    rx = Receiver(always=503)
    hook = webhook(led, rx.client, url="https://svc:hunter2@hooks.test/x")
    retracts(led, 1)
    with caplog.at_level("WARNING", logger="receiptdb.webhooks"):
        assert deliver(hook, led).outcome == "failed"
    assert webhooks.status(led, hook._target)["url"] == "https://hooks.test/x"
    assert "hunter2" not in caplog.text and "hooks.test/x" in caplog.text
    assert webhooks.public_url("http://hooks.test/?a=1#f") == "http://hooks.test/?a=1#f"


def test_the_start_line_names_the_endpoint_without_its_credentials(led, monkeypatch, caplog):
    """GB-14: the server's start line for the default schema's endpoint went by `webhook_target.url`, the password
    of a basic-auth endpoint included, at INFO at every start."""
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    monkeypatch.setenv("RECEIPTDB_WEBHOOK_URL", "http://svc:hunter2@127.0.0.1:9/unreachable")
    monkeypatch.setenv("RECEIPTDB_WEBHOOK_SECRET", SECRET)
    with caplog.at_level("INFO", logger="receiptdb.server"):
        with TestClient(create_app(dsn=DSN, schema=SCHEMA, api_key="k")) as c:
            c.app.state.webhooks.stop()
    assert "delivering lifecycle events to http://127.0.0.1:9/unreachable" in caplog.text
    assert "hunter2" not in caplog.text


def test_a_standard_webhooks_library_verifies_deliveries_with_either_secret_during_a_rotation(led):
    """Decision 31: a receiver verifies with the specification's own library, with the new secret or the old one
    while both sign, and with only the new one after."""
    swh = pytest.importorskip("standardwebhooks")
    old, new = SECRET, webhooks.new_secret()
    got = []
    client = httpx.Client(transport=httpx.MockTransport(lambda r: got.append(r) or httpx.Response(204)))
    rotating = webhook(led, client, secrets=(new, old))
    retracts(led, 2)
    drain(rotating, led)
    last = got[-1]
    for secret in (old, new):
        assert swh.Webhook(secret).verify(last.content, dict(last.headers))["events"]
    assert last.headers["webhook-id"].startswith("msg_") and last.headers["webhook-signature"].count("v1,") == 2
    finished = Webhook(SCHEMA, Target("http://hooks.test/", (new,)), client=client)
    retracts(led, 1, start=2)
    drain(finished, led)
    swh.Webhook(new).verify(got[-1].content, dict(got[-1].headers))
    with pytest.raises(swh.webhooks.WebhookVerificationError):
        swh.Webhook(old).verify(got[-1].content, dict(got[-1].headers))


def test_the_environment_rotates_the_default_secret_and_refuses_one_not_in_the_whsec_form(monkeypatch):
    pytest.importorskip("fastapi")
    from receiptdb.server import create_app
    new = webhooks.new_secret()
    monkeypatch.setenv("RECEIPTDB_WEBHOOK_URL", "http://hooks.test/")
    monkeypatch.setenv("RECEIPTDB_WEBHOOK_SECRET", new)
    monkeypatch.setenv("RECEIPTDB_WEBHOOK_SECRET_PREVIOUS", SECRET)
    assert webhooks.target_from_env().secrets == (new, SECRET)
    monkeypatch.setenv("RECEIPTDB_WEBHOOK_SECRET", "a hex secret 0.5 took")
    with pytest.raises(ValueError, match="RECEIPTDB_WEBHOOK_SECRET: a webhook secret is whsec_"):
        create_app(schema=SCHEMA, api_key="k")


def test_the_server_delivers_reports_from_the_state_row_and_takes_dead_letter_requests(led, monkeypatch):
    """`/v1/status` shows the endpoint from its state row; replay, discard and the by-hand dead letter write rows and
    answer 202, and the endpoint's next round does the work (E-10)."""
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    monkeypatch.setenv("RECEIPTDB_WEBHOOK_URL", "http://127.0.0.1:9/unreachable")
    monkeypatch.setenv("RECEIPTDB_WEBHOOK_SECRET", SECRET)
    lone = None
    with TestClient(create_app(dsn=DSN, schema=SCHEMA, api_key="k")) as c:
        c.headers["Authorization"] = "Bearer k"
        assert c.app.state.webhooks.alive
        lone = retracts(led, 1)[0]
        deadline = time.time() + 10
        while time.time() < deadline and not c.get("/v1/status").json()["webhooks"]["last_error"]:
            time.sleep(0.2)
        hooks = c.get("/v1/status").json()["webhooks"]
        assert hooks["url"] == "http://127.0.0.1:9/unreachable" and hooks["running"] and hooks["failing_since"]
        assert hooks["rotation"] is None and hooks["dead_letters"] == 0
        c.app.state.webhooks.stop()                                  # the requests below, then rounds by hand
    rx = Receiver(refuse={lone})
    hook = webhook(led, rx.client)
    assert deliver(hook, led).outcome == "failed"
    with TestClient(create_app(dsn=DSN, schema=SCHEMA, api_key="k")) as c:
        c.headers["Authorization"] = "Bearer k"
        c.app.state.webhooks.stop()
        listed = c.get("/v1/webhooks/dead-letters").json()["dead_letters"]
        assert [(d["event_id"], d["state"], d["evidence"]) for d in listed] == [(lone, "pending", False)]
        assert c.post("/v1/webhooks/dead-letters", json={"event_id": lone + 1}).status_code == 409
        sent = len(rx.batches)
        r = c.post("/v1/webhooks/dead-letters", json={"event_id": lone})
        assert r.status_code == 202 and len(rx.batches) == sent       # nothing sent from the request
        assert c.get("/v1/webhooks/dead-letters").json()["dead_letters"][0]["state"] == "dead"
        rx.refuse = set()
        assert c.post("/v1/webhooks/dead-letters/replay", json={"event_ids": [lone]}).json() == {"replaying": 1}
        # the replay is sent once, by the endpoint's rounds: the feed passing it first is one round or none, by timing
        # (one leg of the 2026-11-30 merge train's CI sent it in the first round), so two rounds send it exactly once
        rounds = [deliver(hook, led) for _ in range(2)]
        assert sum(r.sent for r in rounds) == 1 and rx.accepted == [lone], rounds
        assert c.get("/v1/webhooks/dead-letters").json()["dead_letters"] == []
        assert c.delete("/v1/webhooks/dead-letters", params={"event_ids": "x"}).status_code == 422
        assert c.delete("/v1/webhooks/dead-letters").json() == {"discarded": 0}


def test_the_dead_letter_list_pages_and_counts_them_all(led, monkeypatch, capsys):
    """AY-15: a receiver refusing for a week leaves tens of thousands of rows; the route, the CLI and the Deliveries
    screen read them a page at a time, oldest first, with the totals of every row."""
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb import cli
    from receiptdb.server import create_app
    ids = retracts(led, 7)
    for i, event in enumerate(ids):
        led.conn.execute("INSERT INTO webhook_dead_letters (cursor_key, event_id, evidence, dead_at) "
                         "VALUES (%s, %s, true, CASE WHEN %s THEN now() END)", (webhooks.CURSOR_KEY, event, i % 2 == 0))
    monkeypatch.delenv("RECEIPTDB_WEBHOOK_URL", raising=False)
    with TestClient(create_app(dsn=DSN, schema=SCHEMA, api_key="k")) as c:
        c.headers["Authorization"] = "Bearer k"
        first = c.get("/v1/webhooks/dead-letters", params={"limit": 3}).json()
        assert [d["event_id"] for d in first["dead_letters"]] == ids[:3] and first["next_after"] == ids[2]
        assert (first["pending"], first["dead"]) == (3, 4)                 # every row, not the page's
        second = c.get("/v1/webhooks/dead-letters", params={"limit": 3, "after": first["next_after"]}).json()
        last = c.get("/v1/webhooks/dead-letters", params={"limit": 3, "after": second["next_after"]}).json()
        assert [d["event_id"] for d in second["dead_letters"] + last["dead_letters"]] == ids[3:]
        assert last["next_after"] is None
        everything = c.get("/v1/webhooks/dead-letters").json()               # 500 by default: these fit
        assert len(everything["dead_letters"]) == 7 and everything["next_after"] is None
        assert len(c.get("/v1/webhooks/dead-letters", params={"limit": 0}).json()["dead_letters"]) == 1  # at least one

    capsys.readouterr()
    cli.main(["--schema", SCHEMA, "webhook", "dead-letters", "--limit", "3", "--json"])
    out, err = capsys.readouterr()
    assert [json.loads(line)["event_id"] for line in out.splitlines()] == ids[:3]    # stdout stays one row per line
    assert err.strip() == f"3 pending and 4 dead in all; the next 3: --after {ids[2]}"
    cli.main(["--schema", SCHEMA, "webhook", "dead-letters", "--after", str(ids[5])])
    out, err = capsys.readouterr()
    assert out.split()[0] == str(ids[6]) and len(out.splitlines()) == 1 and err == ""
    cli.main(["--schema", SCHEMA, "webhook", "dead-letters", "--after", str(ids[6])])
    assert capsys.readouterr().out == f"no refused events after event {ids[6]}\n"


def test_a_fence_on_a_primary_without_its_synchronous_standby_fails_and_commits_locally_only():
    """Decision 84, Fable's S3, on a real server: RECEIPTDB_TEST_SYNC_STANDBY_DSN names a throwaway primary (or a
    session-mode PgBouncer in front of one) whose `synchronous_standby_names` names a standby that isn't there
    (`ALTER SYSTEM SET synchronous_standby_names = 'nobody'`). Each fence blocks in the synchronous wait, its watchdog
    cancels it, and it raises Unfenced: with the WARNING on a scheduler connection, even when the role sets
    `client_min_messages = error` (the scheduler lowers it), and without one on a session that keeps `error` (the
    watchdog's own failure). The connection stays usable and the pin is committed locally."""
    dsn = os.environ.get("RECEIPTDB_TEST_SYNC_STANDBY_DSN")
    if not dsn:
        pytest.skip("no primary waiting on a missing synchronous standby: RECEIPTDB_TEST_SYNC_STANDBY_DSN names one")
    from psycopg import sql
    from psycopg.rows import dict_row
    schema = "receipt_test_fence_sync"
    admin = psycopg.connect(dsn, autocommit=True, row_factory=dict_row)
    admin.execute("SET synchronous_commit = local")                  # its own writes don't wait for the standby
    admin.execute(sql.SQL("DROP SCHEMA IF EXISTS {0} CASCADE; CREATE SCHEMA {0}; "
                          "CREATE TABLE {0}.settings (key text PRIMARY KEY, value text NOT NULL)").format(sql.Identifier(schema)))
    path = sql.SQL("SET search_path TO {}").format(sql.Identifier(schema))

    def committed(key):
        row = admin.execute(sql.SQL("SELECT value FROM {}.settings WHERE key = %s").format(sql.Identifier(schema)),
                            (key,)).fetchone()
        return row and row["value"]
    try:
        for role_level in ("notice", "error"):
            admin.execute(sql.SQL("ALTER ROLE CURRENT_USER SET client_min_messages = {}").format(sql.SQL(role_level)))
            with psycopg.connect(dsn, autocommit=True) as plain:  # a pooler may reuse a server connection: check
                assert plain.execute("SHOW client_min_messages").fetchone()[0] == role_level  # the role's default took
            conn = webhooks.Scheduler(dsn, [])._connect()
            try:
                assert conn.execute("SHOW synchronous_commit").fetchone()["synchronous_commit"] == "on"
                conn.execute(path)
                started = time.monotonic()
                with pytest.raises(webhooks.Unfenced, match="committed with a warning") as e:
                    webhooks.fence(conn, f"{role_level}:inflight", '{"n": 1}', timeout=1)
                print(f"scheduler connection, role at {role_level}: {e.value} ({time.monotonic() - started:.2f} s)")
                assert "synchronous replication" in str(e.value) and time.monotonic() - started < 5
                assert conn.execute("SELECT 1 AS one").fetchone()["one"] == 1
                assert committed(f"{role_level}:inflight") == '{"n": 1}'
            finally:
                conn.close()
        hidden = psycopg.connect(dsn, autocommit=True)                 # a session that keeps `error`: no WARNING
        try:
            hidden.execute("SET client_min_messages = error")
            hidden.execute(path)
            with pytest.raises(webhooks.Unfenced, match="blocked for 1 s and was cancelled") as e:
                webhooks.fence(hidden, "hidden:inflight", '{"n": 2}', timeout=1)
            print(f"session at error: {e.value}")
            assert hidden.execute("SELECT 1").fetchone()[0] == 1 and committed("hidden:inflight") == '{"n": 2}'
        finally:
            hidden.close()
    finally:
        admin.execute("ALTER ROLE CURRENT_USER RESET client_min_messages")
        admin.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        admin.close()
