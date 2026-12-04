"""The server's watch on the database it runs against (FZ-4, FZ-5, FZ-8): what the request path can't see for itself.

One thread per server process reads, every DATABASE_CHECK_SECONDS on a direct connection of its own (never a pooled
one: the pool is what runs out when commits wait), three things, and logs what an operator has to act on:

- **Commits waiting for a synchronous standby** (FZ-4). With `synchronous_standby_names` set and no standby left to
  confirm (Patroni's strict mode, CloudNativePG's `dataDurability: required`, after a node drain), every write waits at
  COMMIT without a bound: `statement_timeout` doesn't cover that wait. The request path sees only a busy pool. The watch
  counts this database's sessions that have waited on `SyncRep` for SYNC_WAIT_WARN seconds or more and logs an error
  naming the cause, again every REPEAT_SECONDS while it lasts, and once when it ends. The gauge
  `receiptdb_database_commits_waiting_for_standby` follows it. (The server's admission gate keeps a share of the pool
  for reads, so searches and `/ready` go on answering meanwhile: `ConcurrencyGate`.) Other roles' sessions show no
  wait event without `pg_monitor`; the server's own always do.
- **Synchronous replication** (FZ-8). `replication.read()`: its warnings (`replication.assess`) are logged when they
  change and every DEGRADED_REPEAT_SECONDS while they last, not only at start; a fall from synchronous to not (Patroni
  outside strict mode dropping to asynchronous, which empties `synchronous_standby_names` and so warns of nothing) is
  logged as a warning, and again while it lasts, until synchronous replication is back (logged too). The gauge
  `receiptdb_database_synchronous_replication` is set from it, without a scrape or a pooled connection.
- **The direct DSN's database** (FZ-5). Behind a transaction pooler `RECEIPTDB_DIRECT_DSN` names the database a second
  way, and nothing made it follow a failover or a restore. The watch compares the database's incarnation (migration
  0032's marker: one per physical database and per crash, failover or restore) read through the pool with the one read
  on the direct connection: different, or the direct connection failing or read-only while the pool answers, is an
  error, logged again every REPEAT_SECONDS until it is fixed, and the gauge `receiptdb_database_direct_dsn_matches`
  reads 0 (1 when they match; -1 when not checked: no direct DSN of its own, or the pool busy). The server's start
  refuses a mismatch outright (`compare_at_start`).

- **`pg_stat_statements`' deallocations** (GH-6). Where the extension is installed in this database, once every
  STATEMENTS_SECONDS: `pg_stat_statements_info.dealloc`, the server's deallocation passes since the extension's last
  reset (each drops about 5% of `pg_stat_statements.max`), as the counter `receiptdb_statements_deallocations_total`
  (absent without the extension). Rising, `pg_stat_statements.max` is too small (`statements`: each tenant's copy of
  a statement is an entry of its own). A setting with no library behind it (a placeholder) is found at the first read
  and not read again.

Every read failing is logged at most every REPEAT_SECONDS and never stops the thread; the API never waits for it.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable

import psycopg

from . import pooling, replication, statements
from .ledger import ReceiptError

log = logging.getLogger("receiptdb.database")

DATABASE_CHECK_SECONDS = 15.0   # between the watch's reads
SYNC_WAIT_WARN = 10.0           # a commit waiting this long for a synchronous standby is logged
REPEAT_SECONDS = 60.0           # an error that lasts is logged again this often
DEGRADED_REPEAT_SECONDS = 600.0  # replication warnings that last are logged again this often
STATEMENTS_SECONDS = 60.0       # between reads of pg_stat_statements' deallocations

# This database's sessions whose commit has waited SYNC_WAIT_WARN seconds or more for a synchronous standby (every
# synchronous commit waits a moment: only a long wait says none confirms), and the oldest wait in seconds (from
# `query_start`: of a COMMIT, or of the autocommit statement whose commit waits).
SYNC_WAITS = """SELECT count(*) AS waiting,
                       coalesce(extract(epoch FROM max(clock_timestamp() - query_start)), 0)::float8 AS oldest
                  FROM pg_stat_activity
                 WHERE wait_event_type = 'IPC' AND wait_event = 'SyncRep' AND datname = current_database()
                   AND clock_timestamp() - query_start >= make_interval(secs => %s)"""

SAME, DIFFERENT, UNCHECKED = 1, 0, -1  # receiptdb_database_direct_dsn_matches


class DirectDsnMismatch(ReceiptError):
    """RECEIPTDB_DIRECT_DSN reaches another database than RECEIPTDB_DSN (FZ-5)."""


def mismatch_message(pooled: str | None, direct: str | None) -> str:
    return (f"RECEIPTDB_DIRECT_DSN reaches a different database from RECEIPTDB_DSN (incarnation {direct} through it, "
            f"{pooled} through RECEIPTDB_DSN): after a failover or a restore it must be repointed with the pooler, or "
            "webhook delivery, the exports, index builds and schema setup run against the wrong database. Name the "
            "primary the way the pooler follows it: the HA manager's primary service, or every node with "
            "target_session_attrs=read-write (docs/ops/postgres.md#connection-poolers)")


def compare_at_start(pooled: str | None, direct: str | None) -> None:
    """The start's check (FZ-5): raise DirectDsnMismatch when the two incarnations differ. None on either side (a
    database before migration 0032) is not a mismatch."""
    if pooled is not None and direct is not None and pooled != direct:
        raise DirectDsnMismatch(mismatch_message(pooled, direct))


def incarnation_if_any(conn, schema: str, home: str) -> str | None:
    """The database's incarnation through `conn`, or None where the schema's function isn't there yet (a first start,
    or a database before migration 0032): one lookup, then `incarnation.current`."""
    from . import incarnation
    row = conn.execute("SELECT to_regprocedure(quote_ident(%s) || '.receiptdb_incarnation(text)') IS NOT NULL",
                       (schema,)).fetchone()
    found = row[0] if not isinstance(row, dict) else next(iter(row.values()))
    return incarnation.current(conn, schema, home) if found else None


class DatabaseWatch:
    """The thread (module docstring). `connect()` opens the watch's direct connection (autocommit, a dict or tuple
    row factory); `direct_incarnation(conn)` reads the incarnation on it; `pooled_incarnation()` reads it through the
    server's pool, or is None when the direct DSN is the pool's own (nothing to compare). `observe(state)` gets each
    tick's result (the gauges). `tick()` runs one read now (the tests call it)."""

    def __init__(self, connect: Callable, direct_incarnation: Callable | None = None,
                 pooled_incarnation: Callable[[], str | None] | None = None,
                 observe: Callable[[dict], None] | None = None, interval: float = DATABASE_CHECK_SECONDS,
                 clock: Callable[[], float] = time.monotonic):
        self.connect, self.direct_incarnation, self.pooled_incarnation = connect, direct_incarnation, pooled_incarnation
        self.observe = observe or (lambda state: None)
        self.interval, self.clock = interval, clock
        self.state: dict = {}
        self._conn = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._said: dict[str, float] = {}   # what was logged, and when: the repeats
        self._warnings: tuple[str, ...] = ()
        self._was_synchronous = False
        self._waiting = False
        self._direct_bad = False
        self._statements_schema: str | None = None  # the extension's, once found
        self._statements_at: float | None = None
        self._deallocations: int | None = None
        self._statements_unloaded = False  # the setting without its library: never read again

    # ------------------------------------------------------------------ the reads

    def _due(self, key: str, every: float) -> bool:
        """Whether `key`'s line is due: not said yet, or last said `every` seconds ago or more. The caller then logs
        it itself, so each line's template is a constant at its own call, its values arguments (ADR-0034)."""
        now = self.clock()
        if key in self._said and now - self._said[key] < every:
            return False
        self._said[key] = now
        return True

    def _forget(self, key: str) -> None:
        self._said.pop(key, None)

    def _connection(self):
        if self._conn is not None and not self._conn.closed:
            return self._conn
        self._conn = self.connect()
        return self._conn

    def _close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001 - it is gone either way
                pass
        self._conn = None

    @staticmethod
    def _row(row, names: tuple[str, ...]) -> dict:
        return row if isinstance(row, dict) else dict(zip(names, row))

    def tick(self) -> dict:
        state: dict = {"replication": None, "synchronous": None, "waiting": None, "oldest_wait": None,
                       "direct": UNCHECKED}
        try:
            conn = self._connection()
            seen = replication.read(conn)
            state["replication"], state["synchronous"] = seen, replication.state(seen)
            waits = self._row(conn.execute(SYNC_WAITS, (SYNC_WAIT_WARN,)).fetchone(), ("waiting", "oldest"))
            state["waiting"], state["oldest_wait"] = int(waits["waiting"]), float(waits["oldest"])
            self._forget("read")
            self._statements(conn)
        except Exception as e:  # noqa: BLE001 - never a reason to stop watching
            self._close()
            if self._due("read", REPEAT_SECONDS):
                log.warning("the database watch couldn't read the database on its direct connection "
                            "(RECEIPTDB_DIRECT_DSN, or RECEIPTDB_DSN): %s", _first_line(e))
            state["direct_error"] = _first_line(e)
        if state["replication"] is not None:
            self._replication(state["replication"], state["synchronous"])
            self._sync_waits(state["waiting"], state["oldest_wait"])
        if self.pooled_incarnation is not None:
            state["direct"] = self._direct(state)
        state["statements_deallocations"] = self._deallocations
        self.state = state
        try:
            self.observe(state)
        except Exception:  # noqa: BLE001 - a gauge never stops the watch
            log.exception("recording the database watch's reading failed")
        return state

    def _statements(self, conn) -> None:
        """`pg_stat_statements`' deallocation passes, when due: one statement a minute once the extension is found (one
        more while it isn't); None without it or when the read fails (said at debug). A setting whose library isn't
        loaded (a placeholder in the configuration) is said once and not read again."""
        now = self.clock()
        if self._statements_unloaded or (self._statements_at is not None
                                         and now - self._statements_at < STATEMENTS_SECONDS):
            return
        self._statements_at = now
        try:
            self._statements_schema, self._deallocations = statements.deallocations(conn, self._statements_schema)
        except psycopg.errors.ObjectNotInPrerequisiteState as e:
            self._statements_schema, self._deallocations, self._statements_unloaded = None, None, True
            log.info("pg_stat_statements is installed and its setting is there, but its library isn't loaded "
                     "(shared_preload_libraries): its deallocations aren't read until this process starts again: %s",
                     _first_line(e))
        except Exception as e:  # noqa: BLE001 - a counter never stops the watch
            self._statements_schema, self._deallocations = None, None
            log.debug("the database watch couldn't read pg_stat_statements' deallocations: %s", _first_line(e))

    def _replication(self, seen: dict, synchronous: int) -> None:
        warnings = tuple(replication.assess(seen))
        for gone in set(self._warnings) - set(warnings):  # one that comes back is said at once, not after its repeat
            self._forget(f"replication:{gone}")
        self._warnings = warnings
        if warnings:
            for w in warnings:
                if self._due(f"replication:{w}", DEGRADED_REPEAT_SECONDS):
                    log.warning("%s", w)
        if synchronous == replication.SYNCHRONOUS:
            if self._was_synchronous is None:
                log.info("synchronous replication is back: a synchronous standby confirms each commit again")
                self._forget("fallen")
            self._was_synchronous = True
        elif synchronous == replication.NOT_SYNCHRONOUS and self._was_synchronous is not False:
            self._was_synchronous = None  # fell from synchronous, and not back yet
            if self._due("fallen", DEGRADED_REPEAT_SECONDS):
                log.warning("synchronous replication stopped: no standby confirms commits now (%s), so a failover can "
                            "lose writes that returned, retractions and erasures included, until one does again "
                            "(docs/runbooks/database-failover.md)", replication.describe(seen))

    def _sync_waits(self, waiting: int, oldest: float) -> None:
        if waiting:
            self._waiting = True
            # One wording whatever the count: the pages quote this line, and the first reading of an outage often
            # sees one commit (said again only after REPEAT_SECONDS)
            if self._due("waiting", REPEAT_SECONDS):
                log.error("commits are waiting for a synchronous standby to confirm them (%d, the oldest for %.0f s): "
                          "synchronous_standby_names is set and no standby confirms, so every write blocks at COMMIT "
                          "until one does (reads are still served). Bring a standby back, or let the HA manager drop "
                          "to asynchronous (docs/runbooks/database-failover.md)", waiting, oldest)
        elif self._waiting and not waiting:
            self._waiting = False
            self._forget("waiting")
            log.info("no commit waits for a synchronous standby any more: writes go through again")

    def _direct(self, state: dict) -> int:
        try:
            pooled = self.pooled_incarnation()
        except Exception as e:  # noqa: BLE001 - the pool busy or the database away: nothing to compare this time
            log.debug("the database watch couldn't read through the pool: %s", e)
            return UNCHECKED
        if "direct_error" in state:
            problem = f"RECEIPTDB_DIRECT_DSN fails while RECEIPTDB_DSN answers: {state['direct_error']}"
        else:
            try:
                direct = self.direct_incarnation(self._connection())
            except Exception as e:  # noqa: BLE001 - a standby (read-only), or a database without the schema
                self._close()
                direct, problem = None, (f"RECEIPTDB_DIRECT_DSN fails while RECEIPTDB_DSN answers (a standby, or "
                                         f"another database): {_first_line(e)}")
            else:
                if pooled is None or direct is None or pooled == direct:
                    if self._direct_bad:
                        log.info("RECEIPTDB_DIRECT_DSN reaches the same database as RECEIPTDB_DSN again")
                    self._direct_bad = False
                    self._forget("direct")
                    return SAME
                problem = mismatch_message(pooled, direct)
        self._direct_bad = True
        if self._due("direct", REPEAT_SECONDS):
            log.error("%s: webhook delivery, the exports, index builds and sealed-vector rebuilds use it "
                      "(docs/runbooks/database-failover.md)", problem)
        return DIFFERENT

    # ------------------------------------------------------------------ the thread

    def _loop(self) -> None:
        while not self._stop.wait(self.interval):
            try:
                self.tick()
            except Exception as e:  # noqa: BLE001 - logged, and the next tick tries again
                pooling.log_failure(log, e, "the database watch failed")

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="receiptdb-database-watch", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(5)
        self._close()


def _first_line(e: BaseException) -> str:
    return (str(e).strip().splitlines() or [type(e).__name__])[0]
