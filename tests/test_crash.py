"""A real Postgres crash in the middle of a retraction (roadmap M2-19). One backend is killed with SIGKILL, so the
postmaster treats it as a crash: it ends every connection, replays the write-ahead log and empties unlogged
tables, as after a power cut. The retraction must be all or nothing, the server must recover on its own, and
the change feed and webhooks must carry on from where they were.

It restarts the whole database, so it runs only when asked: RECEIPTDB_CRASH_TESTS=1, with Postgres in a local
Docker container (found by its published port, or named by RECEIPTDB_CRASH_CONTAINER). `make test-crash`."""

import os
import shutil
import subprocess
import threading
import time

import httpx
import psycopg
import pytest

from receiptdb import Ledger
from tests.helpers import DSN
from tests.helpers import deliver

SCHEMA = "receipt_test_crash"
LABELS = {"trust": "verified", "license": "internal"}
APP = "receiptdb-crash-test"

pytestmark = pytest.mark.skipif(os.environ.get("RECEIPTDB_CRASH_TESTS") != "1",
                                reason="restarts the database: RECEIPTDB_CRASH_TESTS=1 (make test-crash)")


def container() -> str:
    if os.environ.get("RECEIPTDB_CRASH_CONTAINER"):
        return os.environ["RECEIPTDB_CRASH_CONTAINER"]
    if not shutil.which("docker"):
        pytest.skip("docker isn't available")
    port = psycopg.conninfo.conninfo_to_dict(DSN).get("port", "5432")
    for line in subprocess.run(["docker", "ps", "--format", "{{.Names}}\t{{.Ports}}"], capture_output=True,
                               text=True, check=True).stdout.splitlines():
        name, _, ports = line.partition("\t")
        if f":{port}->5432" in ports:
            return name
    pytest.skip(f"no container publishes port {port}")


def crash(pid: int) -> None:
    """SIGKILL one backend: Postgres's crash path, for the whole cluster."""
    subprocess.run(["docker", "exec", container(), "sh", "-c", f"kill -9 {int(pid)}"], check=True)
    deadline = time.time() + 60
    while time.time() < deadline:  # crash recovery: connections refused until the WAL is replayed
        try:
            with psycopg.connect(DSN, connect_timeout=2) as c:
                c.execute("SELECT 1")
            return
        except psycopg.OperationalError:
            time.sleep(0.5)
    raise AssertionError("Postgres didn't come back within 60 s")


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    try:
        led.close()
    except Exception:  # noqa: BLE001 - the crash ended this connection
        pass


@pytest.mark.parametrize("batch", [None, 500])
def test_a_crash_mid_retract_leaves_all_or_nothing_and_everything_recovers(led, monkeypatch, batch):
    """At the default batch, the small path (2,001 records); at 500, the large one, killed in a batch's update with its
    temporary tables written (M5-45): they go with the crash, catalogue and files."""
    from fastapi.testclient import TestClient

    from receiptdb import ledger as ledger_mod
    if batch:
        monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", batch)

    from receiptdb.server import create_app
    from tests.helpers import webhook

    src = led.put_source("the document", "doc://big", LABELS)
    led.derive_many([{"kind": "chunk", "payload": f"passage {i}", "inputs": [src], "transform": "split@1"}
                     for i in range(2000)])
    led.retract_ids([led.put_source("earlier", "doc://earlier", LABELS)], "before the crash")
    got: list[int] = []
    deliverer = webhook(led, httpx.Client(
        transport=httpx.MockTransport(lambda r: got.extend(e["id"] for e in httpx.Response(200, content=r.content)
                                                           .json()["events"]) or httpx.Response(204))), from_start=True)
    assert deliver(deliverer, led).sent == 1                               # the position is saved before the crash

    victim = Ledger.connect(f"{DSN}?application_name={APP}", SCHEMA)
    locker = Ledger.connect(schema=SCHEMA)
    error: list = []
    app = create_app(dsn=DSN, schema=SCHEMA, api_key="k")
    try:
        _crash_and_recover(app, TestClient, led, victim, locker, deliverer, got, error)
    finally:
        for conn in (victim, locker):
            try:
                conn.close()
            except Exception:  # noqa: BLE001
                pass


def _crash_and_recover(app, TestClient, led, victim, locker, deliverer, got, error):
    from receiptdb import ledger as ledger_mod
    with TestClient(app) as api:
        api.headers["Authorization"] = "Bearer k"
        assert api.get("/v1/status").status_code == 200                    # the server's pool is open
        locker.conn.execute("BEGIN")
        locker.conn.execute("SELECT 1 FROM records WHERE kind = 'chunk' ORDER BY id DESC LIMIT 1 FOR SHARE")
        t = threading.Thread(target=lambda: error.append(_try(lambda: victim.retract("doc://big", "withdrawn"))),
                             daemon=True)
        t.start()
        pid = victim.conn.info.backend_pid
        deadline = time.time() + 10
        while time.time() < deadline and not led.conn.execute(
                "SELECT 1 FROM pg_stat_activity WHERE pid = %s AND wait_event_type = 'Lock'", (pid,)).fetchone():
            time.sleep(0.02)
        # The large path took a large-cascade slot (M5-49): a transaction-scoped advisory lock, held while it waits.
        slots = """SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND objsubid = 2 AND granted
                     AND classid = (hashtext('receiptdb:cascade_slot')::bigint & 4294967295)"""
        holding = [r["pid"] for r in led.conn.execute(slots)]
        assert holding == ([pid] if ledger_mod.CASCADE_BATCH < 2001 else []), holding
        crash(pid)
        t.join(timeout=15)
        assert isinstance(error[0], psycopg.OperationalError)

        after = Ledger.connect(schema=SCHEMA)
        assert not after.conn.execute(slots).fetchall()                   # the crash freed the slot (M5-49)
        statuses = {r["status"]: r["n"] for r in after.conn.execute(
            "SELECT status, count(*) AS n FROM records WHERE uri IS NULL OR uri <> 'doc://earlier' GROUP BY status")}
        assert statuses == {"active": 2001}                                # nothing of the retraction survived
        assert not after.conn.execute("SELECT 1 FROM events WHERE op = 'retract' AND detail->>'uri' = 'doc://big'").fetchone()
        assert not after.conn.execute("SELECT 1 FROM pg_class WHERE relname LIKE '\\_stage\\_cascade\\_%'").fetchone()
        files = subprocess.run(["docker", "exec", container(), "sh", "-c",
                                'ls "$PGDATA"/base/*/ | grep -c "^t[0-9]*_" || true'], capture_output=True, text=True)
        assert files.stdout.strip() == "0", files                         # no temporary relation's file left

        r = None
        for _ in range(10):                                                # the server's pool replaces dead connections
            r = api.get("/v1/status")
            if r.status_code == 200:
                break
            time.sleep(0.5)
        assert r is not None and r.status_code == 200
        assert api.post("/v1/retract", json={"uri": "doc://big", "reason": "withdrawn"}).status_code == 200
        # From the saved position, nothing repeated: the crash made a new incarnation, so the feed forked, and the fork's
        # event is in the default feed (FZ-12) ahead of the retraction's
        assert deliver(deliverer, after).sent == 2
        ops = {r["id"]: r["op"] for r in after.conn.execute("SELECT id, op FROM events WHERE id = ANY(%s)", (got,))}
        assert [ops[i] for i in got] == ["retract_ids", "feed_fork", "retract"] and len(set(got)) == 3, (got, ops)
        after.close()


def _try(fn):
    try:
        fn()
    except Exception as e:  # noqa: BLE001
        return e
    return None
