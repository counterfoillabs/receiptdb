"""The RC1 gate's hunt (2026-11-30, Fable), the HA area: M5-10's four PRs (#248 primary-only connections, #249 the
webhook fence and pin, #250 the incarnation marker and watch, #255 the feed fork and synchronous replication).
RECEIPTDB_HUNT=1. A probe that passes holds; one that fails is a finding (named in its docstring). The probes that
need Postgres were written from the code and not run during the hunt (the shared database was busy); the others ran.

A new incarnation is simulated as `tests/test_feed_fork.py` does: the unlogged marker emptied (`TRUNCATE incarnation`)
and, since the fix (internal/roadmap/ga-3-6-feed-fork-design.md), the feed's unlogged `feed_floor` reset with it, as a
crash, promotion or physical restore resets every unlogged relation (`tests.helpers.new_incarnation`)."""

import threading
from contextlib import contextmanager

import psycopg
import pytest

from receiptdb import Ledger, incarnation, pooling, replication, webhooks
from receiptdb.ledger import _cursor_id
from tests.helpers import DSN, new_incarnation

SCHEMA = "receipt_hunt_gate8_ha"
OTHER = "receipt_hunt_gate8_ha_b"
L = {"trust": "verified", "license": "internal"}


def _ledger(schema: str = SCHEMA) -> Ledger:
    try:
        led = Ledger.connect(schema=schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    return led


@pytest.fixture
def led():
    led = _ledger()
    yield led
    led.close()


@pytest.fixture
def second():
    """Another session on the same ledger, with the server's lock timeout shortened to a second."""
    conn = Ledger.connect(schema=SCHEMA)
    conn.conn.execute("SET lock_timeout = '1s'")
    yield conn
    conn.close()


def _new_incarnation(led: Ledger) -> None:
    led.put_source("before", "doc://before", L)  # an event ID handed out: a later marker change is a fork, not a new ledger
    led.events(ops=None)
    new_incarnation(led)


# -- findings ---------------------------------------------------------------------------------------------------------

def test_a_second_writer_isnt_held_by_the_first_writers_open_transaction_after_a_new_incarnation(led, second):
    """GA-3. The first INSERT into `events` after a crash, failover or restore forks the feed inside the writer's own
    transaction (`receiptdb_feed_guard`): it claims the marker (`receiptdb_incarnation`: an uncommitted row under a
    transaction-level advisory lock) and takes the feed's lock, both held until that transaction ends. Every other
    writer to the ledger can't see the marker, tries to claim it and waits on the lock: under the server's
    RECEIPTDB_LOCK_TIMEOUT (5 s) it answers 503 for as long as the first transaction runs (a cascade: up to
    RECEIPTDB_CASCADE_TIMEOUT, 600 s; a CLI import: no limit). Fails with LockNotAvailable when the finding is real."""
    _new_incarnation(led)
    with led.conn.transaction():
        led.put_source("first writer", "doc://first", L)  # forks; its transaction stays open
        second.put_source("second writer", "doc://second", L)  # 55P03 after a second: held by the first


def test_a_feed_read_isnt_held_by_the_first_writers_open_transaction_after_a_new_incarnation(led, second):
    """GA-3, the readers' side: `Ledger.events` stamps first, the stamp forks first, and the fork waits for the marker
    the first writer claimed: `GET /v1/events` answers 503 and every webhook, SIEM and lineage round of the ledger
    waits (the scheduler's connections have no lock timeout) until that transaction ends."""
    _new_incarnation(led)
    with led.conn.transaction():
        led.put_source("first writer", "doc://first", L)
        second.events(ops=None)  # 55P03 after a second


def test_the_watch_reads_the_marker_while_the_home_ledgers_first_writer_is_open(led):
    """GA-3, the watch's side (a deployment whose home schema is a ledger: Community, and Enterprise without tenants):
    `incarnation.current` waits on the same claim, so the watch's check times out at every tick (and
    `prepare_now`'s read, on a direct connection with no timeout, waits without bound): no sealed ledger's rebuild is
    queued until the first writer's transaction ends."""
    _new_incarnation(led)
    with led.conn.transaction():
        led.put_source("first writer", "doc://first", L)
        with pooling.connect(DSN, autocommit=True) as conn:
            conn.execute("SET lock_timeout = '1s'")
            assert incarnation.current(conn, SCHEMA, SCHEMA) is not None  # 55P03 after a second


def test_one_ledgers_open_writer_doesnt_cost_the_watch_the_other_ledgers_of_its_batch(led):
    """GA-4. The watch forks FORK_BATCH (20) ledgers in one statement: one of them held by its first writer's open
    transaction makes the statement wait its lock timeout with the earlier ledgers' markers claimed and feed locks
    held (their writers and feed readers wait behind the watch for those seconds: one tenant's transaction delays
    others'), and then the whole batch is given up, not read again one ledger at a time (only GONE and a missing
    function are). Expected: the free ledger is forked by the watch."""
    other = _ledger(OTHER)
    try:
        _new_incarnation(led)
        _new_incarnation(other)

        @contextmanager
        def connect():
            with pooling.connect(DSN, autocommit=True) as conn:
                conn.execute("SET lock_timeout = '1s'")
                yield conn

        with led.conn.transaction():
            led.put_source("first writer", "doc://first", L)  # SCHEMA's fork, uncommitted
            forked = incarnation.fork_feeds(connect, [OTHER, SCHEMA])
        assert forked == 1 and len(other.feed_forks()) == 1
    finally:
        other.close()


def test_two_writers_after_a_new_incarnation_dont_deadlock_over_the_fork(led, second):
    """GA-5. The fork adds a lock a writer's event INSERT never took before: the first writer holds it, the second
    waits on it while holding its own row locks, and when the first then needs one of those rows the two deadlock
    (40P01 for one of them), once per incarnation. Here: each relabels its own source, then touches the other's."""
    a = led.put_source("a", "doc://a", L)
    b = led.put_source("b", "doc://b", L)
    led.events(ops=None)
    new_incarnation(led)
    second.conn.execute("SET lock_timeout = 0")
    errors: list[BaseException] = []
    ready = threading.Event()

    def other():
        try:
            with second.conn.transaction():
                second.conn.execute("SELECT 1 FROM records WHERE id = %s FOR UPDATE", (b,))
                ready.set()
                second.retract_ids([b], "second")  # its event: waits on the first writer's fork
        except BaseException as e:  # noqa: BLE001 - the probe reports it
            errors.append(e)
            ready.set()

    with led.conn.transaction():
        led.retract_ids([a], "first")  # forks, holds the marker and the feed's lock
        t = threading.Thread(target=other)
        t.start()
        ready.wait(10)
        try:
            led.conn.execute("SELECT 1 FROM records WHERE id = %s FOR UPDATE", (b,))  # waits on the second writer
        except psycopg.errors.DeadlockDetected as e:
            errors.append(e)
    t.join(30)
    assert not errors, errors


def test_the_feed_reads_in_a_schema_the_conversion_hasnt_reached(led):
    """GA-6. `Ledger.events` calls `receiptdb_feed_after` (0033) whatever the schema's version, while
    `operational_stats`, the answer spans' count and `verify` ask first (`FEED_AFTER_KNOWN`) and the webhook round
    waits (`behind`): `GET /v1/events` and `receipt events` on a tenant the background conversion hasn't reached
    raise UndefinedFunction (a 500), where the release before read the feed. Simulated by dropping the function."""
    led.put_source("x", "doc://x", L)
    led.conn.execute("DROP FUNCTION receiptdb_feed_after(bigint)")
    led.operational_stats()  # holds: it asks first
    assert isinstance(led.events(ops=None), list)  # psycopg.errors.UndefinedFunction


# -- probes that hold (no database) -----------------------------------------------------------------------------------

def test_every_connection_asks_for_a_primary_unless_its_dsn_says_otherwise():
    assert pooling.connect_defaults({})["target_session_attrs"] == "read-write"
    assert pooling.connect_defaults({})["connect_timeout"] == str(pooling.CONNECT_TIMEOUT)
    assert "target_session_attrs" not in pooling.connect_defaults({"target_session_attrs": "any"})
    assert pooling.refuses_standby("host=a,b dbname=x")
    assert not pooling.refuses_standby("host=a dbname=x target_session_attrs=any")
    assert not pooling.refuses_standby("host=a dbname=x target_session_attrs=prefer-standby")


def test_the_scheduler_raises_synchronous_commit_only_from_off_and_local():
    assert "IN ('off', 'local')" in pooling._SYNCHRONOUS_SQL and "'synchronous_commit', 'on', false" in pooling._SYNCHRONOUS_SQL


class _Diag:
    severity_nonlocalized = "WARNING"
    message_primary = "canceling wait for synchronous replication due to user request"


class _FenceConn:
    """A connection whose INSERT returns with a WARNING (a cancelled synchronous wait), or blocks past the watchdog."""
    autocommit = True

    def __init__(self, warn: bool = False, block: float = 0.0):
        self.warn, self.block, self.handlers, self.cancelled = warn, block, [], threading.Event()

    def add_notice_handler(self, h):
        self.handlers.append(h)

    def remove_notice_handler(self, h):
        self.handlers.remove(h)

    def cancel_safe(self):
        self.cancelled.set()

    def execute(self, *a):
        if self.block:
            self.cancelled.wait(self.block)  # a cancel that lands in the synchronous wait returns success
        if self.warn:
            for h in self.handlers:
                h(_Diag())


def test_the_fence_fails_on_a_warning_and_on_its_watchdog_and_sends_nothing():
    webhooks.fence(_FenceConn(), "k", "v")
    with pytest.raises(webhooks.Unfenced):
        webhooks.fence(_FenceConn(warn=True), "k", "v")
    with pytest.raises(webhooks.Unfenced):
        webhooks.fence(_FenceConn(block=5.0), "k", "v", timeout=0.05)

    class Sent(Exception):
        pass

    def send(*a):
        raise Sent

    hook = webhooks.Webhook("s", webhooks.Target("http://x", ("whsec_" + "a" * 32,)), sender=send, max_attempts=1)
    r = webhooks._Round(hook._target, 0, _FenceConn(warn=True))
    with pytest.raises(webhooks.Unfenced):  # never Sent: the fence comes first, for every kind of send
        hook._attempt(r, [{"id": 1, "op": "retract"}], tries=1, kind="replay")


def test_a_pin_resumes_only_its_own_batch_at_its_own_cursor():
    feed = [{"id": i} for i in (5, 6, 9, 12)]
    pin = {"cursor": 4, "first_id": 6, "last_id": 9, "msg_id": "m", "kind": "feed",
           "digest": webhooks._digest([{"id": 6}, {"id": 9}])}
    assert webhooks._pinned(pin, 4, feed) is pin
    assert webhooks._pinned(pin, 5, feed) is None  # the cursor moved
    assert webhooks._pinned(pin, 4, feed[:2]) is None  # its last event isn't in the feed read (lost, or a smaller batch)
    assert webhooks._pinned({**pin, "first_id": 12}, 4, feed) is None  # out of order
    assert webhooks._feed_pin('{"kind": "replay", "feed": %s}' % __import__("json").dumps(pin)) == pin  # kept nested
    assert webhooks._feed_pin("not json") is None and webhooks._feed_pin('{"kind": "replay"}') is None
    assert webhooks._resumed_name(pin, [{"id": 6}, {"id": 9}], "d") == "m"
    assert webhooks._resumed_name(pin, [{"id": 6}], "d") != "m"  # other events never under the pinned webhook-id


def test_a_cursor_out_of_bigints_range_names_no_event():
    assert _cursor_id(2 ** 63) == 0 and _cursor_id(-2 ** 63 - 1) == 0 and _cursor_id(2 ** 63 - 1) == 2 ** 63 - 1


def test_the_watch_keeps_a_change_it_couldnt_survey_and_never_marks_a_failed_check_seen():
    seen, queued, fail = iter(["g1", "g2", "g2"]), [], [False]

    def check():
        return next(seen)

    def survey(now):
        if fail[0]:
            raise psycopg.OperationalError("pool busy")
        return [("s", 1.0)]

    w = incarnation.IncarnationWatch(check, survey, queued.append, fork=lambda: None)
    w.tick()
    assert w.seen == "g1" and queued == ["s"]
    fail[0] = True
    w.tick()
    assert w.seen == "g1"  # the change is seen again at the next tick
    fail[0] = False
    w.tick()
    assert w.seen == "g2" and queued == ["s", "s"]

    def away():
        raise psycopg.OperationalError("connection refused")
    w.check = away
    w.tick()
    assert w.seen == "g2"


def test_replication_reads_off_and_local_as_not_synchronous_whatever_the_standbys():
    d = {"synchronous_commit": "local", "standby_names_set": True, "standbys": 1, "synchronous": 1, "unknown": 0}
    assert replication.state(d) == replication.NOT_SYNCHRONOUS and replication.assess(d)
    assert replication.state({**d, "synchronous_commit": "remote_write"}) == replication.SYNCHRONOUS
    assert replication.state({**d, "synchronous_commit": "on", "synchronous": 0, "unknown": 1}) == replication.UNKNOWN
