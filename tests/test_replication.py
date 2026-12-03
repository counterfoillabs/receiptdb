"""Whether the database replicates synchronously (roadmap M5-10, gap 4): `replication.assess` and the gauge's state, a
table of what `read()` returns on the configurations that matter; and `read()`'s statement on a database, against
stand-ins for the walsenders it counts (GA-10)."""

import pytest

from receiptdb import replication
from receiptdb.replication import NOT_SYNCHRONOUS, SYNCHRONOUS, UNKNOWN


def d(commit="on", names=False, standbys=0, synchronous=0, unknown=0):
    return {"synchronous_commit": commit, "standby_names_set": names, "standbys": standbys,
            "synchronous": synchronous, "unknown": unknown}


CASES = [
    # (what, read(), warnings that must appear (substrings), gauge)
    ("a single node, or storage-level managed HA (RDS Multi-AZ, Cloud SQL, Azure)", d(), [], NOT_SYNCHRONOUS),
    ("Patroni synchronous_mode with its standby", d(names=True, standbys=1, synchronous=1), [], SYNCHRONOUS),
    ("a quorum of one of two (ANY 1)", d(names=True, standbys=2, synchronous=2), [], SYNCHRONOUS),
    ("remote_apply with a synchronous standby", d("remote_apply", True, 1, 1), [], SYNCHRONOUS),
    ("remote_write with a synchronous standby", d("remote_write", True, 1, 1), [], SYNCHRONOUS),
    ("a streaming standby, asynchronous", d(standbys=1), ["1 streaming standby, none synchronous"], NOT_SYNCHRONOUS),
    ("two asynchronous standbys, state unreadable: still async, since no names", d(standbys=2, unknown=2),
     ["2 streaming standbys, none synchronous"], NOT_SYNCHRONOUS),
    ("named, but the connected one is only a candidate", d(names=True, standbys=1),
     ["none synchronous now"], NOT_SYNCHRONOUS),
    ("named, state unreadable without pg_monitor (D10): unknown, no warning", d(names=True, standbys=1, unknown=1), [],
     UNKNOWN),
    ("named and none connected (strict mode, standby away)", d(names=True), ["commits wait"], NOT_SYNCHRONOUS),
    ("synchronous_commit off, single node", d("off"), ["synchronous_commit is off"], NOT_SYNCHRONOUS),
    ("synchronous_commit local with a synchronous standby", d("local", True, 1, 1), ["synchronous_commit is local"],
     NOT_SYNCHRONOUS),
    ("off with an asynchronous standby: both", d("off", standbys=1), ["synchronous_commit is off", "none synchronous"],
     NOT_SYNCHRONOUS),
]


@pytest.mark.parametrize("what, seen, warnings, gauge", CASES, ids=[c[0] for c in CASES])
def test_assess(what, seen, warnings, gauge):
    out = replication.assess(seen)
    assert len(out) == len(warnings), out
    for want in warnings:
        assert any(want in w for w in out), (want, out)
    assert replication.state(seen) == gauge
    assert replication.describe(seen)


def test_local_or_off_with_names_and_no_standby_doesnt_say_commits_wait():
    """Commits that don't wait for a standby don't wait for a missing one either."""
    assert not any("commits wait" in w for w in replication.assess(d("local", True)))


def test_the_status_summary_is_booleans_and_counts_only():
    s = replication.summary(d(names=True, standbys=2, synchronous=1))
    assert s == {"synchronous": True, "synchronous_commit_on": True, "standby_names_set": True, "standbys": 2,
                 "synchronous_standbys": 1, "unknown_standbys": 0, "warnings": 0}
    assert replication.summary(d(names=True, standbys=1, unknown=1))["synchronous"] is None
    assert replication.summary(d("off", standbys=1))["warnings"] == 2


def test_read_is_one_statement_and_never_names_a_standby():
    statements = []

    class Conn:
        def execute(self, q):
            statements.append(q)

            class R:
                def fetchone(self_):
                    return ("on", True, 1, 1, 0)
            return R()
    assert replication.read(Conn()) == d(names=True, standbys=1, synchronous=1)
    assert len(statements) == 1
    # a walsender's name is matched (GA-10: a base backup's, a WAL archiver's), never returned; its address never read
    assert "SELECT sync_state FROM pg_stat_replication" in statements[0] and "client_addr" not in statements[0]
    assert "synchronous_standby_names') <> ''" in statements[0]  # whether it is set, never its value
    # A logical walsender (CDC on a logical slot) is no standby: the one set every count reads leaves it out (Fable S3)
    assert statements[0].count("s.slot_type = 'logical' AND s.active_pid = r.pid") == 1


# The walsenders `pg_stat_replication` may show (application name, state, sync_state, whether it reports a replay
# position; on a logical slot?), and whether each is a standby. What a standby, a base backup, pg_receivewal and one
# under Barman's name show, with `pg_monitor` and without, was read from a PostgreSQL 17 server running them.
WALSENDERS = [
    ("walreceiver", "streaming", "sync", True, False, True),
    ("standby2", "catchup", "async", True, False, True),
    ("standby3", None, None, False, False, True),  # a standby as a role without pg_monitor sees it: unknown, counted
    ("pg_receivewal", "streaming", "potential", True, False, True),  # a standby an operator named so: it replays
    ("pg_basebackup", "backup", "async", False, False, False),  # the base backup itself
    ("pg_basebackup", "streaming", "async", False, False, False),  # and its WAL stream (-X stream)
    ("pg_receivewal", "streaming", "async", False, False, False),
    ("barman_receive_wal", "streaming", "async", False, False, False),  # the same tool under another name
    ("pg_receivewal", None, None, False, False, False),  # without pg_monitor: only the name is there to tell by
    ("pg_basebackup", None, None, False, False, False),
    ("starting", "startup", "async", False, False, False),
    ("leaving", "stopping", "async", True, False, False),
    ("debezium", "streaming", "async", False, True, False),  # CDC on a logical slot
    ("pg_receivewal", "streaming", "quorum", False, False, True),  # --synchronous, named: commits wait for it
]


def test_only_standbys_that_stream_are_counted():
    """GA-10: on a database, `read()`'s statement counts the walsenders that are standbys streaming (or catching up),
    their state unreadable included, and leaves out a base backup and a WAL archiver (they replay nothing, whatever
    they are called), a walsender starting or stopping and a logical one. Stand-in views of the same names, first on the search path (the catalog's need `pg_monitor` and
    a running standby to show anything)."""
    import os

    import psycopg

    from tests.helpers import DSN
    standins = f"receipt_test_replication_standins_{os.environ.get('RECEIPTDB_TEST_RUN', 'x')}"  # per run
    try:
        conn = psycopg.connect(DSN, autocommit=True, connect_timeout=5)  # a session's search path: direct or pooled
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    try:
        conn.execute(f"DROP SCHEMA IF EXISTS {standins} CASCADE")
        conn.execute(f"CREATE SCHEMA {standins}")
        conn.execute(f"SET search_path TO {standins}, pg_catalog")
        conn.execute("CREATE TABLE w (pid int, application_name text, state text, sync_state text, replays bool, "
                     "logical bool)")
        with conn.cursor() as cur:
            cur.executemany("INSERT INTO w VALUES (%s, %s, %s, %s, %s, %s)",
                            [(i, *row[:5]) for i, row in enumerate(WALSENDERS)])
        conn.execute("CREATE VIEW pg_stat_replication AS SELECT pid, application_name, state, sync_state, "
                     "CASE WHEN replays THEN '0/3000060'::pg_lsn END AS replay_lsn FROM w")
        conn.execute("CREATE VIEW pg_replication_slots AS "
                     "SELECT 'logical'::text AS slot_type, pid AS active_pid FROM w WHERE logical")
        seen = replication.read(conn)
    finally:
        conn.execute(f"DROP SCHEMA IF EXISTS {standins} CASCADE")
        conn.close()
    standbys = [row for row in WALSENDERS if row[5]]
    assert seen["standbys"] == len(standbys) == 5
    assert seen["synchronous"] == 2 and seen["unknown"] == 1


def test_an_asynchronous_standby_warning_says_it_matters_only_as_the_failover_target():
    """Fable S3: a read replica beside storage-level HA (RDS Multi-AZ with a read replica) is no fault."""
    (warning,) = replication.assess(d(standbys=1))
    assert "if one is your failover target" in warning and "a read replica beside storage-level HA is fine" in warning
