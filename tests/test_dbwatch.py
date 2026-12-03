"""The server's database watch (receiptdb/dbwatch.py) and the admission gate's share for reads (FZ-4, FZ-5, FZ-8).

The watch's rules on hand-made readings (no database): commits waiting for a synchronous standby logged as such and
again while they last, a fall from synchronous replication logged until it is back, replication warnings repeated, the
direct DSN compared with the pool's database. Then against the suite's database: a server whose RECEIPTDB_DIRECT_DSN
reaches another database is refused at start, one whose direct DSN matches reports 1. The standby actually going away
is `tests/test_failover_pair.py`'s (RECEIPTDB_HA_TESTS=1)."""

import asyncio
import logging

import psycopg
import pytest

from receiptdb import dbwatch, replication
from receiptdb.server import ConcurrencyGate
from tests import isolation
from tests.helpers import DIRECT_DSN, DSN

SYNC = {"synchronous_commit": "on", "standby_names_set": True, "standbys": 1, "synchronous": 1, "unknown": 0}
GONE = {"synchronous_commit": "on", "standby_names_set": True, "standbys": 0, "synchronous": 0, "unknown": 0}
PATRONI_ASYNC = {"synchronous_commit": "on", "standby_names_set": False, "standbys": 0, "synchronous": 0,
                 "unknown": 0}  # Patroni outside strict mode, its standby away: the names emptied, nothing to warn of


class Fake:
    """A database as the watch reads it: its replication, its SyncRep waits, its incarnation; `fail` raises."""

    def __init__(self):
        self.replication, self.waits, self.incarnation, self.fail, self.closed = dict(SYNC), (0, 0.0), "A", None, False

    def execute(self, statement, *args):
        if self.fail:
            raise psycopg.OperationalError(self.fail)
        self.row = (self.replication if statement == replication.QUERY else
                    {"waiting": self.waits[0], "oldest": self.waits[1]})
        return self

    def fetchone(self):
        return self.row

    def close(self):
        self.closed = True


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def watch(db, pooled=None, clock=None, seen=None):
    return dbwatch.DatabaseWatch(lambda: db, lambda conn: db.incarnation, pooled,
                                 (seen.append if seen is not None else None), clock=clock or Clock())


def lines(caplog, level=logging.INFO):
    out = [r.getMessage() for r in caplog.records if r.name == "receiptdb.database" and r.levelno >= level]
    caplog.clear()
    return out


def test_commits_waiting_for_a_gone_standby_are_named_and_said_again_while_they_wait(caplog):
    caplog.set_level(logging.INFO, "receiptdb.database")
    db, clock, seen = Fake(), Clock(), []
    w = watch(db, clock=clock, seen=seen)
    w.tick()
    assert not lines(caplog) and seen[-1]["waiting"] == 0 and seen[-1]["synchronous"] == replication.SYNCHRONOUS
    db.replication, db.waits = dict(GONE), (10, 12.0)  # ten commits waiting SYNC_WAIT_WARN or more
    w.tick()
    (error,) = lines(caplog, logging.ERROR)
    assert "commits are waiting for a synchronous standby to confirm them (10, " in error
    assert "every write blocks at COMMIT" in error
    assert "reads are still served" in error and seen[-1]["waiting"] == 10
    clock.t += 30
    w.tick()
    assert not lines(caplog, logging.ERROR)  # not again within the minute
    clock.t += dbwatch.REPEAT_SECONDS
    w.tick()
    assert len(lines(caplog, logging.ERROR)) == 1  # again while it lasts
    db.replication, db.waits = dict(SYNC), (0, 0.0)
    w.tick()
    assert any("no commit waits for a synchronous standby any more" in m for m in lines(caplog))
    db.replication, db.waits = dict(GONE), (1, 11.0)  # one commit: the line the pages quote, in the same words
    w.tick()
    assert "commits are waiting for a synchronous standby to confirm them (1, " in lines(caplog, logging.ERROR)[0]


def test_a_fall_to_asynchronous_is_logged_while_it_lasts_and_its_end_too(caplog):
    """FZ-8: Patroni outside strict mode empties synchronous_standby_names while its standby is away, so the start's
    warnings say nothing; the fall from synchronous does, at once and every DEGRADED_REPEAT_SECONDS."""
    caplog.set_level(logging.INFO, "receiptdb.database")
    db, clock = Fake(), Clock()
    w = watch(db, clock=clock)
    w.tick()
    db.replication = dict(PATRONI_ASYNC)
    assert not replication.assess(PATRONI_ASYNC)
    w.tick()
    (warning,) = lines(caplog, logging.WARNING)
    assert warning.startswith("synchronous replication stopped") and "database-failover.md" in warning
    clock.t += dbwatch.DEGRADED_REPEAT_SECONDS - 1
    w.tick()
    assert not lines(caplog, logging.WARNING)
    clock.t += 1
    w.tick()
    assert len(lines(caplog, logging.WARNING)) == 1
    db.replication = dict(SYNC)
    w.tick()
    assert any("synchronous replication is back" in m for m in lines(caplog))


def test_a_single_node_never_hears_of_a_fall_and_replication_warnings_repeat(caplog):
    caplog.set_level(logging.INFO, "receiptdb.database")
    db, clock = Fake(), Clock()
    db.replication = dict(PATRONI_ASYNC)  # a single node: never synchronous, nothing to say
    w = watch(db, clock=clock)
    w.tick()
    assert not lines(caplog, logging.WARNING)
    db.replication = {**SYNC, "standby_names_set": False, "synchronous": 0}  # a standby streaming asynchronously
    w.tick()
    (warning,) = lines(caplog, logging.WARNING)
    assert "none synchronous" in warning
    clock.t += dbwatch.DEGRADED_REPEAT_SECONDS
    w.tick()
    assert len(lines(caplog, logging.WARNING)) == 1


def test_the_direct_dsn_is_compared_with_the_pools_database(caplog):
    """FZ-5: the same incarnation is 1; another (the direct DSN left on the old primary, or the database a restore
    replaced), or the direct connection failing while the pool answers, is an error and 0; the pool busy is -1."""
    caplog.set_level(logging.INFO, "receiptdb.database")
    db, clock, seen = Fake(), Clock(), []
    pooled = {"value": "A"}

    def through_pool():
        if isinstance(pooled["value"], Exception):
            raise pooled["value"]
        return pooled["value"]
    w = watch(db, through_pool, clock, seen)
    assert w.tick()["direct"] == dbwatch.SAME and not lines(caplog, logging.ERROR)
    pooled["value"] = "B"
    assert w.tick()["direct"] == dbwatch.DIFFERENT
    (error,) = lines(caplog, logging.ERROR)
    assert "RECEIPTDB_DIRECT_DSN reaches a different database from RECEIPTDB_DSN" in error and "repointed" in error
    pooled["value"], clock.t = "A", clock.t + dbwatch.REPEAT_SECONDS
    db.fail = "connection refused: target_session_attrs=read-write"
    assert w.tick()["direct"] == dbwatch.DIFFERENT
    assert any("RECEIPTDB_DIRECT_DSN fails while RECEIPTDB_DSN answers" in m for m in lines(caplog, logging.ERROR))
    pooled["value"] = psycopg.OperationalError("pool timeout")
    assert w.tick()["direct"] == dbwatch.UNCHECKED
    db.fail, pooled["value"] = None, "A"
    assert w.tick()["direct"] == dbwatch.SAME
    assert any("same database as RECEIPTDB_DSN again" in m for m in lines(caplog))
    assert [s["direct"] for s in seen] == [1, 0, 0, -1, 1]
    with pytest.raises(dbwatch.DirectDsnMismatch, match="different database"):
        dbwatch.compare_at_start("A", "B")
    dbwatch.compare_at_start("A", "A")
    dbwatch.compare_at_start(None, "B")  # before migration 0032: nothing to compare


def test_the_gate_keeps_a_share_of_its_slots_for_reads():
    """FZ-4: writes hold at most `writes(limit)` slots, so with every write stuck (a commit waiting for a standby that
    is gone) a search and a GET are still admitted; a write past its share waits, and is shed after the timeout."""
    assert [ConcurrencyGate.writes(n) for n in (1, 2, 4, 5, 10, 20)] == [1, 1, 3, 4, 8, 16]

    async def run():
        stuck = asyncio.Event()
        held: list[str] = []

        async def app(scope, receive, send):
            held.append(scope["path"])
            if scope["method"] == "POST" and scope["path"] == "/v1/retract":
                await stuck.wait()  # a commit that never returns
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": b"ok"})

        gate = ConcurrencyGate(app, limit=10, timeout=0.5)
        sent: dict[int, list] = {}

        def call(i, method, path):
            scope = {"type": "http", "method": method, "path": path, "root_path": ""}
            out = sent.setdefault(i, [])

            async def receive():
                await asyncio.sleep(3600)

            async def send(message):
                out.append(message)
            return asyncio.ensure_future(gate(scope, receive, send))

        writers = [call(i, "POST", "/v1/retract") for i in range(8)]
        await asyncio.sleep(0.05)
        assert held.count("/v1/retract") == 8
        ninth = call(8, "POST", "/v1/retract")  # past the writes' share: waits, then 503
        poll = call(9, "GET", "/v1/events")  # the feed read commits (it stamps): a write to the gate, never a read's slot
        reads = [call(20, "POST", "/v1/search"), call(21, "GET", "/v1/status"), call(22, "POST", "/v1/memory/search")]
        await asyncio.wait_for(asyncio.gather(*reads), 1)
        assert all(sent[i][0]["status"] == 200 for i in (20, 21, 22))
        await asyncio.wait_for(asyncio.gather(ninth, poll), 2)
        assert sent[8][0]["status"] == 503 and held.count("/v1/retract") == 8
        assert sent[9][0]["status"] == 503 and "/v1/events" not in held
        stuck.set()
        await asyncio.wait_for(asyncio.gather(*writers), 1)
        after = call(30, "POST", "/v1/retract")  # the shares came back
        await asyncio.wait_for(after, 1)
        assert sent[30][0]["status"] == 200
    asyncio.run(run())


def test_a_server_whose_direct_dsn_reaches_another_database_is_refused_at_start(monkeypatch):
    """FZ-5 at start: RECEIPTDB_DIRECT_DSN on the server's `postgres` database while RECEIPTDB_DSN reaches the suite's.
    Before, it started, migrated the wrong database and delivered its feed."""
    from fastapi.testclient import TestClient
    from psycopg.conninfo import make_conninfo

    from receiptdb.server import create_app
    try:
        psycopg.connect(DSN).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    other = make_conninfo(DIRECT_DSN, dbname="postgres")
    schema = "receipt_test_dbwatch_mismatch"
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", other)
    try:
        with pytest.raises(dbwatch.DirectDsnMismatch, match="different database"):  # a first start: after the setup
            with TestClient(create_app(dsn=DSN, schema=schema, api_key="k")):
                pass
        from receiptdb import Ledger
        Ledger.connect(DSN, schema).init_schema()  # both databases hold the ledger now (a restore's case)
        with psycopg.connect(other) as c:
            before = c.execute(f"SELECT count(*) FROM {isolation.scoped(schema)}.events").fetchone()[0]
        with pytest.raises(dbwatch.DirectDsnMismatch, match="different database"):  # refused before any setup
            with TestClient(create_app(dsn=DSN, schema=schema, api_key="k")):
                pass
        with psycopg.connect(other) as c:
            assert c.execute(f"SELECT count(*) FROM {isolation.scoped(schema)}.events").fetchone()[0] == before
    finally:
        with psycopg.connect(other, autocommit=True) as c:  # what the setup made there
            c.execute(f"DROP SCHEMA IF EXISTS {isolation.scoped(schema)} CASCADE")
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", make_conninfo(DIRECT_DSN, application_name="direct"))
    with TestClient(create_app(dsn=DSN, schema=schema, api_key="k")) as api:
        state = api.app.state.database_watch.state
        assert state["direct"] == dbwatch.SAME and state["waiting"] == 0 and state["synchronous"] is not None
        assert api.get("/ready").status_code == 200
