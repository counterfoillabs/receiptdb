"""`pg_stat_statements` at schema-per-tenant scale (GH-6, tenant-scale design piece 2): the sizing formula, the warning's
thresholds (start, `receipt config check`, a tenant's creation crossing it), the deallocations read by the database watch as
`receiptdb_statements_deallocations_total`, and the docs' figures pinned to the module's. The suite's database doesn't
preload the library, so the settings and the deallocations are stubbed where it would have to; the real reads run
against it for the library's absence, and against a container of their own that preloads it with
RECEIPTDB_STATEMENTS_TESTS=1."""

import logging
import os
import re
from pathlib import Path

import psycopg
import pytest
from psycopg.rows import dict_row

from receiptdb import dbwatch, statements
from receiptdb.statements import BASE, ENTRIES_PER_LEDGER, crossed, needed, warning
from tests.helpers import DSN

ROOT = Path(__file__).resolve().parent.parent


def test_the_formula():
    assert needed(1) == 1.5 * (BASE + ENTRIES_PER_LEDGER) == 1_800
    assert needed(1_001, headroom=1) == 1_000 + 200 * 1_001 == 201_200
    assert needed(1_001) == 301_800                       # 1,000 tenants and the default schema, with headroom
    assert needed(11, removed=10) == needed(21)           # removed tenants' entries linger until a reset


def test_the_warning_at_the_default_with_30_tenants_not_at_10000_and_not_without_the_library():
    said = warning(5_000, 30)
    assert said and "pg_stat_statements.max is 5,000, under the 7,200 entries ReceiptDB's provisional estimate gives " \
        "the default schema and 30 tenants" in said
    assert "if their statements outgrow it, the extension deallocates" in said  # a condition, not a fact
    assert "set it to 10,800 or more" in said and "docs/ops/scaling.md" in said
    assert warning(10_000, 30) is None
    assert warning(None, 30) is None                      # the library isn't loaded: nothing to size
    assert warning(5_000, 0) is None                      # Community's one ledger: 1,200


def test_the_threshold_is_the_figure_without_the_headroom():
    assert warning(needed(21, headroom=1), 20) is None and warning(needed(21, headroom=1) - 1, 20) is not None


def test_a_tenants_creation_warns_once_when_it_crosses():
    # at 5,000: 19 tenants and the default take 5,000 exactly; the 20th is over
    assert [n for n in range(1, 40) if crossed(5_000, n)] == [20]
    assert crossed(None, 20) is None and crossed(5_000, 0) is None


def test_the_setting_and_the_evictions_read_nothing_without_the_library():
    try:
        conn = psycopg.connect(DSN, autocommit=True, row_factory=dict_row)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    with conn:
        loaded = conn.execute("SELECT current_setting('shared_preload_libraries') AS l").fetchone()["l"]
        if "pg_stat_statements" in loaded:  # a tuned database preloads it: then the reads return figures
            assert statements.setting(conn) >= 100
            return
        assert statements.setting(conn) is None
        assert statements.deallocations(conn, None) == (None, None)


class Db:
    """The watch's connection, as far as the statements' reads go: the extension's schema (None: not installed or
    not loaded) and its evictions; the watch's other reads answer as a healthy single node."""

    def __init__(self, schema="public", dealloc=0):
        self.schema, self.dealloc, self.closed, self.statements = schema, dealloc, False, []
        self.unloaded = self.broken = False

    def execute(self, statement, *args):
        self.statements.append(statement)
        if self.broken and isinstance(statement, psycopg.sql.Composable):
            raise psycopg.OperationalError("the connection dropped")
        if self.unloaded and isinstance(statement, psycopg.sql.Composable):
            raise psycopg.errors.ObjectNotInPrerequisiteState("pg_stat_statements must be loaded via "
                                                              "\"shared_preload_libraries\"")
        if statement == statements.EXTENSION:
            self.row = {"schema": self.schema} if self.schema else None
        elif isinstance(statement, psycopg.sql.Composable):
            self.row = {"dealloc": self.dealloc}
        elif "pg_stat_activity" in statement:
            self.row = {"waiting": 0, "oldest": 0.0}
        else:
            self.row = {"synchronous_commit": "on", "standby_names_set": False, "standbys": 0, "synchronous": 0,
                        "unknown": 0}
        return self

    def fetchone(self):
        return self.row

    def close(self):
        self.closed = True


def reads(db):
    return sum(1 for s in db.statements if s == statements.EXTENSION or isinstance(s, psycopg.sql.Composable))


def test_the_watch_reads_the_evictions_once_a_minute_and_none_without_the_extension():
    now = [1000.0]
    db = Db(dealloc=7)
    watch = dbwatch.DatabaseWatch(lambda: db, clock=lambda: now[0])
    assert watch.tick()["statements_deallocations"] == 7 and reads(db) == 2   # the schema, then the count
    db.dealloc = 9
    now[0] += 15
    assert watch.tick()["statements_deallocations"] == 7 and reads(db) == 2   # not due: the last reading
    now[0] += 45
    assert watch.tick()["statements_deallocations"] == 9 and reads(db) == 3   # one statement a minute once found
    none = Db(schema=None)
    watch = dbwatch.DatabaseWatch(lambda: none, clock=lambda: now[0])
    assert watch.tick()["statements_deallocations"] is None


def test_a_failing_read_is_none_and_found_again():
    now = [1000.0]
    db = Db(dealloc=3)
    watch = dbwatch.DatabaseWatch(lambda: db, clock=lambda: now[0])
    assert watch.tick()["statements_deallocations"] == 3
    db.broken = True                                      # a read that fails for once
    now[0] += 60
    assert watch.tick()["statements_deallocations"] is None
    db.broken = False
    now[0] += 60
    assert watch.tick()["statements_deallocations"] == 3 and db.statements[-2] == statements.EXTENSION  # the schema again


def test_a_setting_without_its_library_is_found_once_and_not_read_again(caplog):
    now = [1000.0]
    db = Db(dealloc=3)
    db.unloaded = True                                    # a placeholder setting: the view refuses
    watch = dbwatch.DatabaseWatch(lambda: db, clock=lambda: now[0])
    with caplog.at_level(logging.INFO, logger="receiptdb.database"):
        assert watch.tick()["statements_deallocations"] is None
    assert sum("library isn't loaded" in r.getMessage() for r in caplog.records) == 1
    before = reads(db)
    for _ in range(5):
        now[0] += 60
        assert watch.tick()["statements_deallocations"] is None
    assert reads(db) == before                            # never read again


def test_the_counter_is_the_databases_evictions_and_absent_without_them():
    from receiptdb import metrics
    try:
        metrics.observe_database_watch({"statements_deallocations": None})
        assert "receiptdb_statements_deallocations_total" not in metrics.render()[0].decode()
        metrics.observe_database_watch({"statements_deallocations": 42})
        assert re.search(r"^receiptdb_statements_deallocations_total 42\.0$", metrics.render()[0].decode(), re.M)
    finally:
        metrics.observe_database_watch({"statements_deallocations": None})


def test_the_docs_give_the_formula_and_the_estimate_as_provisional():
    """The docs give the formula, how to measure E, and the warning's figures as the provisional estimate they are."""
    for page in ("docs/ops/scaling.md", "docs/enterprise/tenants.md"):
        assert "pg_stat_statements.max" in (ROOT / page).read_text(), page
    scaling = " ".join((ROOT / "docs/ops/scaling.md").read_text().split())
    assert "`1.5 × (B + E × (tenants + 1 + tenants removed since the last reset))`" in scaling
    assert f"a provisional estimate, B = {BASE:,} and E = {ENTRIES_PER_LEDGER}" in scaling
    assert "Measure E on your own load" in scaling and "receiptdb_statements_deallocations_total" in scaling
    assert "installed in ReceiptDB's own database" in scaling


DOCKER_IMAGE = "pgvector/pgvector:pg17"


@pytest.mark.skipif(os.environ.get("RECEIPTDB_STATEMENTS_TESTS") != "1",
                    reason="starts a Postgres that preloads pg_stat_statements: RECEIPTDB_STATEMENTS_TESTS=1")
def test_the_counter_reads_a_real_preloaded_extensions_deallocations():
    """A container preloading pg_stat_statements at max=100 (the least it takes), a load of distinct statements, and
    the watch's counter is the view's dealloc, which counts passes (each about 5 of the 100), not statements."""
    import subprocess
    import time

    from receiptdb import metrics
    name = f"receiptdb-test-pgss-{os.getpid()}"
    subprocess.run(["docker", "run", "-d", "--rm", "--name", name, "-p", "127.0.0.1::5432", "-e", "POSTGRES_USER=receipt",
                    "-e", "POSTGRES_PASSWORD=receipt", "-e", "POSTGRES_DB=receipt", DOCKER_IMAGE, "postgres", "-c",
                    "shared_preload_libraries=pg_stat_statements", "-c", "pg_stat_statements.max=100"],
                   check=True, capture_output=True)
    try:
        port = subprocess.run(["docker", "port", name, "5432/tcp"], check=True, capture_output=True,
                              text=True).stdout.split(":")[-1].strip()
        dsn = f"postgresql://receipt:receipt@127.0.0.1:{port}/receipt"
        deadline = time.monotonic() + 60
        while True:
            try:
                conn = psycopg.connect(dsn, autocommit=True, row_factory=dict_row)
                conn.execute("SELECT 1")
                break
            except psycopg.OperationalError:
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.5)
        with conn:
            assert statements.setting(conn) == 100
            assert statements.deallocations(conn, None) == (None, None)  # not installed in this database yet
            conn.execute("CREATE EXTENSION pg_stat_statements")
            conn.execute("SELECT pg_stat_statements_reset()")
            for i in range(400):
                conn.execute(f"CREATE TEMP TABLE IF NOT EXISTS t{i} (x int)")
                conn.execute(f"SELECT x FROM t{i}")
            dealloc = conn.execute("SELECT dealloc FROM pg_stat_statements_info").fetchone()["dealloc"]
            assert dealloc > 0
            watch = dbwatch.DatabaseWatch(lambda: psycopg.connect(dsn, autocommit=True, row_factory=dict_row),
                                          observe=metrics.observe_database_watch)
            try:
                got = watch.tick()["statements_deallocations"]
                assert dealloc <= got <= dealloc + 2                # the watch's own statements may add a pass
                assert re.search(rf"^receiptdb_statements_deallocations_total {got}\.0$",
                                 metrics.render()[0].decode(), re.M)
                assert got < 800 / 2                                # passes, far fewer than the statements dropped
            finally:
                watch.stop()
                metrics.observe_database_watch({"statements_deallocations": None})
    finally:
        subprocess.run(["docker", "rm", "-f", name], capture_output=True)
