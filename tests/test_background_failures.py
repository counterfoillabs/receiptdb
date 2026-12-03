"""A background task's failure in the log (`pooling.log_failure`, `pooling.gone`): the database going away under it
(a failover, a restart, `pg_ctl stop`: every session gets 57P01, or its connection just ends) is routine and retried,
so it is one WARNING line without a traceback, repeated at most every `GONE_REPEAT` seconds; any other error is the
task's own, at ERROR with its traceback. Before, the chainer logged `ERROR chaining events failed` with an
`AdminShutdown` traceback once a second for as long as a stopped primary stayed away
(`bench/results/2026-12-01-ccx53-left-on-db/session-m509-1m-matrix.out`). No database."""

import logging

import psycopg
import pytest
from psycopg import errors

from receiptdb import pooling
from receiptdb.incarnation import IncarnationWatch
from tests.helpers import wait_for

log = logging.getLogger("receiptdb.test_background")


class Closed:
    closed = True


class Open:
    closed = False


@pytest.fixture(autouse=True)
def fresh(monkeypatch):
    monkeypatch.setattr(pooling, "_gone_logged", {})


@pytest.mark.parametrize("error", [
    psycopg.OperationalError("server closed the connection unexpectedly"),   # no SQLSTATE: reset, refused, closed
    errors.AdminShutdown("terminating connection due to administrator command"),
    errors.CrashShutdown("terminating connection because of crash of another server process"),
    errors.CannotConnectNow("the database system is starting up"),
    errors.ConnectionFailure("connection failure"),
    errors.ProtocolViolation("server conn crashed?"),                        # PgBouncer's, when its server goes
])
def test_the_database_going_away_is_told_apart(error):
    assert pooling.gone(error)
    wrapped = RuntimeError("the key store's read failed")
    wrapped.__cause__ = error
    assert pooling.gone(wrapped)


@pytest.mark.parametrize("error", [
    errors.DeadlockDetected("deadlock detected"), errors.QueryCanceled("canceling statement due to user request"),
    errors.LockNotAvailable("lock timeout"), errors.UndefinedTable("relation does not exist"),
    errors.ReadOnlySqlTransaction("cannot execute INSERT in a read-only transaction"),
    ValueError("a bug"), RuntimeError("the queue failed")])
def test_an_error_of_the_tasks_own_is_not_the_database_going_away(error):
    assert not pooling.gone(error) and not pooling.gone(error, Open())
    assert pooling.gone(error, Closed())  # whatever it was, the connection is closed (a FATAL leaves it so)


def test_the_database_going_away_is_one_warning_line_and_no_traceback(caplog, monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(pooling, "_monotonic", lambda: now[0])
    e = errors.AdminShutdown("terminating connection due to administrator command\nCONTEXT: more")
    with caplog.at_level("DEBUG", logger=log.name):
        for _ in range(5):                                   # a loop retrying once a second while the primary is away
            assert pooling.log_failure(log, e, "chaining events failed") is True
            now[0] += 1
        assert pooling.log_failure(log, e, "preparing the ledger in schema %s failed", "t1") is True  # another task
        now[0] += pooling.GONE_REPEAT
        assert pooling.log_failure(log, e, "chaining events failed") is True                         # still away
    assert [(r.levelname, r.getMessage(), r.exc_info) for r in caplog.records] == [
        ("WARNING", "chaining events failed: the database went away (terminating connection due to administrator "
                    "command); retrying", None),
        ("WARNING", "preparing the ledger in schema t1 failed: the database went away (terminating connection due to "
                    "administrator command); retrying", None),
        ("WARNING", "chaining events failed: the database went away (terminating connection due to administrator "
                    "command); retrying", None)]


def test_a_real_error_is_an_error_with_its_traceback_every_time(caplog):
    with caplog.at_level("DEBUG", logger=log.name):
        for _ in range(2):
            try:
                raise ValueError("a bug in the round")
            except ValueError as e:
                assert pooling.log_failure(log, e, "chaining events in %s failed", "t1") is False
    assert [(r.levelname, r.getMessage()) for r in caplog.records] == [("ERROR", "chaining events in t1 failed")] * 2
    assert all(r.exc_info and r.exc_info[0] is ValueError for r in caplog.records)
    assert "a bug in the round" in caplog.text and "Traceback" in caplog.text


def test_the_incarnation_watch_warns_once_when_the_database_goes_away_under_a_tick(caplog):
    """The watch's loop: a tick that meets the shutdown (here from the queue it calls) is a warning and the next tick
    runs; a tick that raises anything else keeps its ERROR and traceback."""
    seen, ticks, raised = iter("ABCDEFGH"), [], []

    def check():
        ticks.append(1)
        return next(seen, "H")

    def prepare(schema):
        raised.append(errors.AdminShutdown("terminating connection due to administrator command")
                      if len(raised) < 3 else RuntimeError("the queue failed"))
        raise raised[-1]
    watch = IncarnationWatch(check, lambda now: [("receipt", 1.0)], prepare, interval=0.01)
    with caplog.at_level("WARNING", logger="receiptdb.incarnation"):
        watch.start()
        try:
            wait_for(lambda: len(raised) >= 5, "ticks after the database went away")
        finally:
            watch.stop()
    mine = [r for r in caplog.records if "the incarnation watch's check failed" in r.getMessage()]
    away = [r for r in mine if r.levelname == "WARNING"]
    assert len(away) == 1 and away[0].exc_info is None and "the database went away" in away[0].getMessage()
    real = [r for r in mine if r.levelname == "ERROR"]
    assert len(real) >= 2 and all(r.exc_info[0] is RuntimeError for r in real)
