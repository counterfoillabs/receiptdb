"""Fault injection (roadmap M2-19): connection loss, cancellation and a full disk in the middle of each lifecycle
operation, a webhook receiver down for hours, and clocks that disagree. For each: fail closed, no partial state,
and recovery without editing a table by hand (the retry simply works). A real Postgres crash is
tests/test_crash.py (opt-in: it restarts the database). tests/test_faults.py has the earlier cases (a dropped
pool, an exhausted pool, a hanging receiver)."""

import threading
import time
from datetime import datetime, timedelta, timezone

import httpx
import psycopg
import pytest
from psycopg import sql

from receiptdb import Ledger, Policy
from receiptdb.ledger import CascadeTimeoutError
from tests.helpers import DSN

SCHEMA = "receipt_test_fault_injection"
LABELS = {"trust": "verified", "license": "internal"}
APP = "receiptdb-fault-inject"
N = 300


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.conn.execute("DROP FUNCTION IF EXISTS fault_disk_full() CASCADE")
    led.close()


def document(led, uri="doc://big", subjects=None) -> tuple[str, list[str]]:
    src = led.put_source("the document", uri, {**LABELS, **({"subjects": subjects} if subjects else {})})
    chunks = led.derive_many([{"kind": "chunk", "payload": f"passage {i}", "inputs": [src], "transform": "split@1"}
                              for i in range(N)])
    return src, chunks


def snapshot(led) -> dict:
    """What a fault must not change: every record's status, labels and content, and the event log."""
    return {"records": {r["id"]: (r["status"], r["acl"], r["payload"]) for r in led.conn.execute(
                "SELECT id, status, acl, payload FROM records")},
            "events": led.conn.execute("SELECT count(*) AS n FROM events").fetchone()["n"]}


OPERATIONS = {
    "retract": lambda led: led.retract("doc://big", "withdrawn"),
    "quarantine": lambda led: led.quarantine("doc://big", "suspect"),
    "erase": lambda led: led.erase(uri="doc://big", reason="request #7"),
    "relabel": lambda led: led.relabel("doc://big", {"readers": ["group:legal"]}, "tighter"),
}


def interrupted(led, op: str, interrupt) -> Exception | None:
    """Run `op` on its own connection, hold it on a row lock part-way (a chunk another transaction holds FOR
    SHARE, which every lifecycle operation's row lock waits for), then `interrupt(pid)` it."""
    victim = Ledger.connect(f"{DSN}?application_name={APP}", SCHEMA)
    victim.cascade_timeout = 600
    locker = Ledger.connect(schema=SCHEMA)
    result: list = []

    def run():
        try:
            OPERATIONS[op](victim)
            result.append(None)
        except Exception as e:  # noqa: BLE001
            result.append(e)

    try:
        with locker.conn.transaction():
            locker.conn.execute("SELECT 1 FROM records WHERE kind = 'chunk' ORDER BY id DESC LIMIT 1 FOR SHARE")
            t = threading.Thread(target=run)
            t.start()
            pid = victim.conn.info.backend_pid
            deadline = time.time() + 10
            while time.time() < deadline and not led.conn.execute(
                    "SELECT 1 FROM pg_stat_activity WHERE pid = %s AND wait_event_type = 'Lock'", (pid,)).fetchone():
                time.sleep(0.02)
            interrupt(pid)
            t.join(timeout=15)
    finally:
        locker.close()
        try:
            victim.close()
        except Exception:  # noqa: BLE001 - the connection may be gone
            pass
    return result[0] if result else AssertionError("the operation never finished")


def admin(statement: str, pid: int) -> None:
    with psycopg.connect(DSN, autocommit=True) as c:
        c.execute(statement, (pid,))


# ---- connection loss and cancellation, mid-operation ---------------------------------------------------------

@pytest.mark.parametrize("op", OPERATIONS)
def test_a_connection_lost_mid_operation_changes_nothing(led, op):
    document(led, subjects=["person:ann"] if op == "erase" else None)
    before = snapshot(led)
    error = interrupted(led, op, lambda pid: admin("SELECT pg_terminate_backend(%s)", pid))
    assert isinstance(error, psycopg.OperationalError), error
    assert snapshot(led) == before                                   # all or nothing, no event logged
    OPERATIONS[op](led)                                              # the retry just works
    assert snapshot(led) != before


@pytest.mark.parametrize("op", OPERATIONS)
def test_a_cancelled_operation_changes_nothing_and_is_not_called_a_timeout(led, op):
    document(led, subjects=["person:ann"] if op == "erase" else None)
    before = snapshot(led)
    error = interrupted(led, op, lambda pid: admin("SELECT pg_cancel_backend(%s)", pid))
    # A cancel (an operator, a shutdown) is not the cascade ceiling: the error says what happened.
    assert isinstance(error, psycopg.errors.QueryCanceled) and not isinstance(error, CascadeTimeoutError), error
    assert snapshot(led) == before
    OPERATIONS[op](led)
    assert snapshot(led) != before


# ---- a full disk ---------------------------------------------------------------------------------------------

def disk_full_after(led, table: str, n: int) -> None:
    """Make the n-th row written to `table` fail as a full disk does (SQLSTATE 53100), mid-statement."""
    led.conn.execute("DROP SEQUENCE IF EXISTS fault_rows; CREATE SEQUENCE fault_rows")
    led.conn.execute(sql.SQL("""CREATE OR REPLACE FUNCTION fault_disk_full() RETURNS trigger AS $$
        BEGIN
            IF nextval('fault_rows') >= {} THEN
                RAISE EXCEPTION 'could not extend file: No space left on device' USING ERRCODE = 'disk_full';
            END IF;
            RETURN NEW;
        END $$ LANGUAGE plpgsql""").format(sql.Literal(n)))
    led.conn.execute(sql.SQL("CREATE TRIGGER fault_disk_full BEFORE INSERT OR UPDATE ON {} FOR EACH ROW "
                             "EXECUTE FUNCTION fault_disk_full()").format(sql.Identifier(table)))


def disk_has_room(led, table: str) -> None:
    led.conn.execute(sql.SQL("DROP TRIGGER IF EXISTS fault_disk_full ON {}").format(sql.Identifier(table)))


@pytest.mark.parametrize("op", OPERATIONS)
def test_a_full_disk_mid_operation_changes_nothing(led, op):
    document(led, subjects=["person:ann"] if op == "erase" else None)
    before = snapshot(led)
    disk_full_after(led, "records", N // 2)                          # half-way through the descendants
    with pytest.raises(psycopg.errors.DiskFull):
        OPERATIONS[op](led)
    assert snapshot(led) == before
    disk_has_room(led, "records")
    OPERATIONS[op](led)
    assert snapshot(led) != before


def test_a_full_disk_mid_batch_write_writes_nothing(led):
    src = led.put_source("the document", "doc://big", LABELS)
    before = {t: led.conn.execute(f"SELECT count(*) AS n FROM {t}").fetchone()["n"] for t in ("records", "edges", "vectors", "events")}
    disk_full_after(led, "edges", 250)
    items = [{"kind": "chunk", "payload": f"passage {i}", "inputs": [src], "transform": "split@1",
              "embedding": [1.0, float(i % 7), 0.5], "embedding_model": "m@3"} for i in range(N)]
    with pytest.raises(psycopg.errors.DiskFull):
        led.derive_many(items)
    assert {t: led.conn.execute(f"SELECT count(*) AS n FROM {t}").fetchone()["n"] for t in before} == before
    disk_has_room(led, "edges")
    assert len(led.derive_many(items)) == N


def test_the_api_answers_a_full_disk_with_503_and_retry_after(led, api):
    document(led)
    disk_full_after(led, "records", N // 2)
    r = api.post("/v1/retract", json={"uri": "doc://big", "reason": "withdrawn"})
    assert r.status_code == 503 and r.headers["Retry-After"] and r.json()["error"] == "Unavailable", r.text
    assert "out of resources" in r.json()["detail"]
    disk_has_room(led, "records")
    assert api.post("/v1/retract", json={"uri": "doc://big", "reason": "withdrawn"}).status_code == 200


def test_a_full_disk_when_saving_the_webhook_position_resends_and_loses_nothing(led):
    from tests.helpers import deliver, webhook
    for i in range(3):
        led.retract_ids([led.put_source(f"doc {i}", f"doc://{i}", LABELS)], f"r{i}")
    got = []
    d = webhook(led, httpx.Client(transport=httpx.MockTransport(lambda r: got.append(r) or httpx.Response(204))),
                from_start=True)
    # The first `settings` row of a round is the fence's pin, before the POST (roadmap M5-10 PR-A): full there,
    # nothing is sent.
    disk_full_after(led, "settings", 1)
    with pytest.raises(psycopg.errors.DiskFull):
        deliver(d, led)
    led.conn.execute("SELECT pg_advisory_unlock_all()")              # the scheduler closes such a connection
    assert got == []
    disk_has_room(led, "settings")
    # The second is the position, after the POST: the pin commits, the batch is sent, the position isn't saved.
    disk_full_after(led, "settings", 2)
    with pytest.raises(psycopg.errors.DiskFull):
        deliver(d, led)                                              # sent, but the position wasn't saved
    led.conn.execute("SELECT pg_advisory_unlock_all()")
    assert len(got) == 1
    disk_has_room(led, "settings")
    assert deliver(d, led).sent == 3                                 # sent again: at least once, never lost
    ids = [[e["id"] for e in httpx.Response(200, content=r.content).json()["events"]] for r in got]
    assert len(ids) == 2 and ids[0] == ids[1]                        # the duplicate carries the same event IDs
    assert got[0].headers["webhook-id"] == got[1].headers["webhook-id"]  # and the same message ID
    assert deliver(d, led).outcome == "idle"


# ---- a webhook receiver down for hours -----------------------------------------------------------------------

def test_a_receiver_down_for_hours_gets_everything_in_order_once_it_answers(led):
    """Three simulated hours of a receiver answering 503: the endpoint keeps being retried (backoff capped at five
    minutes, never giving up, nothing dead-lettered), the position never moves, and everything arrives in order,
    with no gap, once the receiver is back."""
    from tests.helpers import deliver, webhook
    events = 250
    srcs = [led.put_source(f"doc {i}", f"doc://{i}", LABELS) for i in range(events)]
    for s in srcs:
        led.retract_ids([s], "withdrawn")
    clock = {"t": 0.0}
    down_until = 3 * 3600.0
    got: list[int] = []

    def receiver(request):
        if clock["t"] < down_until:
            return httpx.Response(503)
        got.extend(e["id"] for e in httpx.Response(200, content=request.content).json()["events"])
        return httpx.Response(204)

    d = webhook(led, httpx.Client(transport=httpx.MockTransport(receiver)), batch=100, from_start=True)
    waits: list[float] = []
    while len(got) < events and clock["t"] <= down_until + 3600:  # each round when the endpoint's state says it's due
        result = deliver(d, led)
        wait = result.next_in or 0.0
        if result.outcome == "failed":
            waits.append(wait)
        clock["t"] += wait
    assert got == sorted(got) and len(got) == events and len(set(got)) == events   # all, in order, once
    assert not led.conn.execute("SELECT 1 FROM webhook_dead_letters").fetchone()   # an outage dead-letters nothing
    backoff = [1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 300.0]
    assert any(waits[i:i + len(backoff)] == backoff for i in range(len(waits)))  # doubling, up to the cap
    assert max(waits) == 300.0 and waits.count(300.0) > 30            # and kept trying for the three hours


# ---- clocks that disagree ------------------------------------------------------------------------------------

def test_receipts_and_validity_follow_the_database_clock_not_the_replica(led, monkeypatch):
    """A replica whose clock is a day ahead writes the same receipts and serves the same records as one whose
    clock is right: every timestamp and every window is the database's."""
    from receiptdb import ledger as ledger_mod

    class Skewed(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.now(tz) + timedelta(days=1)

    monkeypatch.setattr(ledger_mod, "datetime", Skewed)
    monkeypatch.setattr(ledger_mod.time, "time", lambda: time.monotonic() + 86_400 + 1.7e9)
    db_now = led.now()
    src = led.put_source("valid for an hour", "doc://window",
                         {**LABELS, "valid_to": (db_now + timedelta(hours=1)).isoformat()})
    chunk = led.derive("chunk", "valid for an hour", [src], "split@1")
    answer = led.record_answer("q?", "a", [chunk], "agent@1", asked_by="dana")
    row = led.conn.execute("SELECT created_at, meta FROM records WHERE id = %s", (answer,)).fetchone()
    answered = datetime.fromisoformat(row["meta"]["answered_at"])
    assert answered == row["created_at"]                              # the database's instant, not the replica's
    assert abs(answered - datetime.now(timezone.utc)) < timedelta(minutes=5)
    assert [r["id"] for r in led.list_records(kind="chunk", policy=Policy())] == [chunk]  # still valid


def test_a_sender_with_a_skewed_clock_is_refused_then_delivers_once_it_is_fixed(led, monkeypatch):
    """Signatures carry the sender's time and receivers allow five minutes: a replica an hour off is refused
    (fail closed), keeps its position, and delivers everything once its clock is fixed."""
    from receiptdb import webhooks
    from receiptdb.webhooks import verify
    from tests.helpers import WEBHOOK_SECRET, deliver, webhook
    led.retract_ids([led.put_source("doc", "doc://x", LABELS)], "withdrawn")

    real = time.time

    def receiver(request):  # another machine, with the right time
        ok = verify(WEBHOOK_SECRET, request.content, request.headers, now=real())
        return httpx.Response(204 if ok else 401)

    d = webhook(led, httpx.Client(transport=httpx.MockTransport(receiver)), from_start=True)
    monkeypatch.setattr(webhooks.time, "time", lambda: real() + 3600)
    assert deliver(d, led).outcome == "failed"                       # 401: an outage, never a refusal of content
    assert "HTTP 401" in webhooks.status(led, d._target)["last_error"]
    monkeypatch.setattr(webhooks.time, "time", real)
    assert deliver(d, led).sent == 1


# ---- the API ------------------------------------------------------------------------------------------------

@pytest.fixture
def api(led, monkeypatch):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    monkeypatch.setenv("RECEIPTDB_POOL_SIZE", "2")
    app = create_app(dsn=f"{DSN}?application_name={APP}", schema=SCHEMA, api_key="k")
    with TestClient(app) as c:
        c.headers["Authorization"] = "Bearer k"
        yield c


def test_a_cancelled_request_answers_503_and_the_next_one_works(led, api):
    document(led)
    before = snapshot(led)
    locker = Ledger.connect(schema=SCHEMA)
    result = {}
    with locker.conn.transaction():
        locker.conn.execute("SELECT 1 FROM records WHERE kind = 'chunk' ORDER BY id DESC LIMIT 1 FOR SHARE")
        t = threading.Thread(target=lambda: result.update(r=api.post("/v1/retract", json={"uri": "doc://big",
                                                                                            "reason": "withdrawn"})))
        t.start()
        deadline, pid = time.time() + 10, None
        while time.time() < deadline and pid is None:
            row = led.conn.execute("SELECT pid FROM pg_stat_activity WHERE application_name = %s "
                                   "AND wait_event_type = 'Lock'", (APP,)).fetchone()
            pid = row and row["pid"]
            time.sleep(0.02)
        admin("SELECT pg_cancel_backend(%s)", pid)
        t.join(timeout=15)
    locker.close()
    r = result["r"]
    assert r.status_code == 503 and r.json()["error"] == "Cancelled" and r.headers["Retry-After"], r.text
    assert snapshot(led) == before
    assert api.post("/v1/retract", json={"uri": "doc://big", "reason": "withdrawn"}).status_code == 200
