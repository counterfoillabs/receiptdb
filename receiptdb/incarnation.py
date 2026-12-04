"""The database's incarnation, and the eager rebuild of sealed vectors after a new one (roadmap M5-10, gap 5).

A crash restart, a promotion and a physical restore empty every unlogged table: a sealed ledger's search copy
(`vectors`, `vectors_ready`) and the incarnation marker of migration 0032, one row in the deployment's home schema (the
default ledger's, or Enterprise's control schema). `IncarnationWatch` reads that row through the server's pool every
`RECEIPTDB_INCARNATION_CHECK_SECONDS` (one statement; `receiptdb_incarnation()` claims a new row when it finds none),
and when it changes logs a warning, counts it and queues every sealed ledger whose recorded incarnation differs,
smallest search copy first, so each is rebuilt without waiting for a search. A search's 503 moves its ledger to the
front (`PrepareQueue.ask(urgent=True)`) and wakes the watch. Nothing here runs on a request's path: the watch and the
rebuilds are threads, and the only logged writes (a ledger's `settings` row saying which incarnation it was prepared
for, and the fork of its change feed, migration 0033: `fork_feeds`) commit with `synchronous_commit = local`, so they
never wait for a standby that may not be there yet after a failover (one lost with a later failover is written again
at the next incarnation). Nothing on a request's path claims the marker either: the change feed's fork has a
non-transactional marker of its own in each ledger (0033's `feed_floor`), so a writer's open transaction holds neither
the watch's read nor another request (the RC1 gate's GA-3).

The watch's read also says when PostgreSQL started (`current_and_start`): a file copy of a cleanly stopped database
keeps its unlogged tables, so restoring one taken in the incarnation a server last saw changes no marker, but it takes
a PostgreSQL start. On one, the server forgets its key-store watermark checks (M5-55) and prepares each sealed ledger
again, so a search copy from before erasures the key store has made since is rebuilt (findings GC-4). Such a copy
keeps `feed_floor` too while its events go back to the copy's moment, so each ledger's feed also forks at a PostgreSQL
start (migration 0036's `feed_start`, the start time its feed last jumped under): the watch forks them first, and a
write that comes before it jumps by its own trigger, the rebuild's `rebuild_vectors` event included.
"""

import logging
import threading
import time
from collections import deque
from collections.abc import Callable, Iterable

from psycopg import errors, sql

from . import pooling

log = logging.getLogger("receiptdb.incarnation")

# A ledger whose schema or tables went away between the tenant list and its survey; anything else (the pool busy, the
# database away) reaches the watch, which keeps what it has seen and surveys again at its next tick (Fable S1).
GONE = (errors.UndefinedTable, errors.InvalidSchemaName)
# A batch of forks read again one ledger at a time: a ledger gone, or before migration 0033 (no function, and no
# `feed_floor`: GONE's UndefinedTable), or one statement of the batch stopped by a lock, a cancel (a statement timeout)
# or a deadlock, so the other ledgers of the batch aren't given up with it (GA-4). A batch also stops with XX000
# ("cache lookup failed") where a ledger is dropped after the statement is planned (`_fork_skipped`): read alone, that
# ledger answers InvalidSchemaName. Anything else (a pool timeout, the database away) reaches the watch, which logs it
# (Fable S1's rule, applied to the fork); so does a ledger read alone that fails with neither (a warning).
FORK_SKIPPED = (*GONE, errors.UndefinedFunction, errors.LockNotAvailable, errors.QueryCanceled,
                errors.DeadlockDetected)
# What 0036's fork answers `skipped` with where the ledger is only locked or going away (`state`, the SQLSTATE): logged
# at INFO. Any other state is an error nobody expects of a fork, and a warning (Fable's read of GG-6).
FORK_SKIPPED_STATES = frozenset(e.sqlstate for e in FORK_SKIPPED) - {errors.QueryCanceled.sqlstate}
BUSY = "busy"  # `PrepareQueue.run`'s third answer: another process holds the ledger's lock (Fable S4)
POKE_GAP = 1.0  # seconds after a tick within which a poke does nothing: a burst of 503s is one extra read (Fable S2)
SURVEY_BATCH = 50  # ledgers read per statement on a change: each touches two relations, far below the lock table
# Ledgers whose feed is forked per statement on a change: each fork locks and writes a few relations, in a
# subtransaction of its own (0036, GG-6). Keep it at 64 or below: past 64 subtransactions that wrote, a backend's
# snapshot entry overflows and every session's visibility checks read pg_subtrans while the statement runs.
FORK_BATCH = 20
FORK_LOCK_MS = 250  # the longest the watch's fork waits for any lock, in milliseconds (`_fork`)
FEED_ID_WARN = 2 ** 52  # event IDs at or past this warn: JavaScript stops being exact at 2^53 (the clock floor: ~2112)


def current(conn, function_schema: str, home: str) -> str | None:
    """The incarnation of the database, claimed when the marker is empty: one statement, one round trip. Its commit is
    `synchronous_commit = local` (transaction-local, the statement's own transaction on an autocommit connection; the
    claim writes only an unlogged table, so it writes no WAL to wait for anyway). None before migration 0032."""
    row = conn.execute(sql.SQL("SELECT set_config('synchronous_commit', 'local', true) AS _, "
                               "{}.receiptdb_incarnation(%s)::text AS id").format(sql.Identifier(function_schema)),
                       (home,)).fetchone()
    return row["id"] if isinstance(row, dict) else row[1]


def current_and_start(conn, function_schema: str, home: str) -> tuple[str | None, str | None]:
    """`current`, and when PostgreSQL started (`pg_postmaster_start_time()`), in the same statement: the watch's read.
    A file copy of a cleanly stopped database keeps its unlogged tables, the marker among them, so restoring one taken
    in the incarnation a server last saw shows no new incarnation; putting it in place takes a PostgreSQL start, and
    that shows here (GC-4)."""
    row = conn.execute(sql.SQL("SELECT set_config('synchronous_commit', 'local', true) AS _, "
                               "{}.receiptdb_incarnation(%s)::text AS id, pg_postmaster_start_time()::text AS up"
                               ).format(sql.Identifier(function_schema)), (home,)).fetchone()
    return (row["id"], row["up"]) if isinstance(row, dict) else (row[1], row[2])


def recorded(conn) -> str | None:
    """The incarnation the connection's ledger (its search_path) was last prepared for."""
    row = conn.execute("SELECT value FROM settings WHERE key = 'incarnation'").fetchone()
    return None if row is None else (row["value"] if isinstance(row, dict) else row[0])


def record(conn, incarnation: str) -> None:
    """Say in the connection's ledger that it was prepared for `incarnation`: one statement on an autocommit connection,
    committed with `synchronous_commit = local` (never waits for a standby)."""
    conn.execute("INSERT INTO settings (key, value) SELECT 'incarnation', %s "
                 "FROM (SELECT set_config('synchronous_commit', 'local', true)) AS s "
                 "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", (incarnation,))


def survey(connect: Callable, schemas: list[str], incarnation: str,
           batch: int = SURVEY_BATCH) -> list[tuple[str, float]]:
    """The ledgers among `schemas` not prepared for `incarnation` that are sealed or being converted to sealed vectors
    (`vectors_sealing`, not yet `vectors_sealed`), as (schema, estimated rows of `vector_store`). A conversion the
    event cut short has nothing else to bring it back before its retry: without it, a ledger whose conversion died in
    a crash waited PREPARE_RETRY_SECONDS to resume, its searches answering 503 (Fable on the sealed-rebuild fix). One
    statement per `batch` ledgers, each on `connect()` (a context manager yielding a connection: the server's is a
    pooled connection in a transaction of its own behind a transaction pooler), so no transaction holds more than a
    batch's locks. A ledger whose schema is gone (a tenant removed meanwhile) is skipped: its batch is read again one
    ledger at a time."""
    found: list[tuple[str, float]] = []
    for i in range(0, len(schemas), batch):
        part = schemas[i:i + batch]
        try:
            with connect() as conn:
                found += _survey(conn, part, incarnation)
        except GONE:  # one ledger's schema or tables gone: read the rest one at a time
            for schema in part:
                try:
                    with connect() as conn:
                        found += _survey(conn, [schema], incarnation)
                except GONE as e:
                    log.info("ledger in schema %s skipped after a new database incarnation: %s", schema, e)
    return found


def _survey(conn, schemas: list[str], incarnation: str) -> list[tuple[str, float]]:
    parts = [sql.SQL("SELECT {name} AS schema, "
                     # sealed, or being sealed (`Ledger._vectors_kept`): a conversion cut short resumes now
                     "EXISTS (SELECT 1 FROM {settings} WHERE key IN ('vectors_sealed', 'vectors_sealing')) AS kept, "
                     "(SELECT value FROM {settings} WHERE key = 'incarnation') AS seen, "
                     # reltuples is -1 for a table never vacuumed or analysed: its pages stand in
                     "(SELECT CASE WHEN reltuples >= 0 THEN reltuples ELSE relpages * 100 END FROM pg_class "
                     "WHERE oid = to_regclass(format('%I.vector_store', {name}))) AS size").format(
        name=sql.Literal(s), settings=sql.Identifier(s, "settings")) for s in schemas]  # run with no parameters
    rows = conn.execute(sql.SQL(" UNION ALL ").join(parts)).fetchall()
    rows = [r if isinstance(r, dict) else dict(zip(("schema", "kept", "seen", "size"), r)) for r in rows]
    return [(r["schema"], float(r["size"] or 0)) for r in rows if r["kept"] and r["seen"] != incarnation]


def _fork_skipped(e: Exception) -> bool:
    """FORK_SKIPPED, or a ledger dropped between the batch's plan and its call: a statement resolves each
    `receiptdb_feed_fork` when it is planned and takes no lock on a function, so a DROP SCHEMA that commits while the
    statement runs (its earlier forks, or a lock wait) leaves a call to a function that is gone, which PostgreSQL
    answers with an internal error (XX000, "cache lookup failed for function"), not UndefinedFunction. Read alone,
    that ledger is gone (InvalidSchemaName) and the batch's others are forked (met in CI: seed 157432254)."""
    return isinstance(e, FORK_SKIPPED) or (isinstance(e, errors.InternalError_) and "cache lookup failed" in str(e))


def fork_feeds(connect: Callable, schemas: list[str], batch: int = FORK_BATCH) -> int:
    """Fork the change feed (migration 0033) of every ledger among `schemas` not yet forked for the database's
    incarnation or for this PostgreSQL start (0036), `batch` per statement on `connect()` (as `survey`), each statement committed with
    `synchronous_commit = local`: a writer or feed reader that arrives first forks its own ledger anyway (a writer's
    trigger the jump, a reader's stamp the record), so this only takes that work off requests. It never waits on a
    ledger: one whose feed lock another session holds is left to that session, a feed reader, which records the fork
    itself (`receiptdb_feed_fork(false, false)`), and the jump's own lock is held only while a jump computes (GA-4). A
    ledger before 0033, or gone, is skipped (its batch read again one ledger at a time, as one stopped by a lock or a
    timeout is). Returns how many forks it made: a writer's jump that it only recorded isn't counted. Each fork it
    made is logged: a warning after a new incarnation, one INFO line a ledger at a PostgreSQL start that kept the
    unlogged state (`_fork`'s rule); a warning when a fork's IDs pass FEED_ID_WARN. A ledger at 0036 that can't be
    forked now answers `skipped` and leaves its batch whole (logged at INFO where it is locked or going away, a
    warning for any other error); a statement that does end part way (a ledger before
    0036 stopped by a lock, a cancel) undoes the records of the forks before it, whose jumps stay: read again, they
    are recorded with no line here and uncounted, and PostgreSQL's own log has each jump (GG-6)."""
    forked = 0
    for i in range(0, len(schemas), batch):
        part = schemas[i:i + batch]
        try:
            with connect() as conn:
                forked += _fork(conn, part)
        except Exception as e:  # noqa: BLE001 - one ledger behind or gone (`_fork_skipped`): the rest one at a time
            if not _fork_skipped(e):  # a pool timeout, the database away: this batch waits, the next is tried
                log.info("the change feeds of %d ledgers weren't forked by the watch (each one's first write or read "
                         "will): %s", len(part), e)
                continue
            for schema in part:
                try:
                    with connect() as conn:
                        forked += _fork(conn, [schema])
                except Exception as alone:  # noqa: BLE001 - logged; its first write or feed read forks it
                    # Alone, a dropped ledger answers InvalidSchemaName: XX000 here, or any error FORK_SKIPPED doesn't
                    # name, is one nobody expects of a fork (a genuine internal error), and a warning.
                    level = logging.INFO if isinstance(alone, FORK_SKIPPED) else logging.WARNING
                    log.log(level, "the change feed of schema %s wasn't forked by the watch (its first write or read "
                            "will): %s", schema, alone)
    return forked


def _fork(conn, schemas: list[str]) -> int:
    calls = [sql.SQL("{}.receiptdb_feed_fork(false, false)").format(sql.Identifier(s)) for s in schemas]
    # The settings first (the CTE's row is what the forks are computed for), and nothing in this statement names a
    # relation, so every lock it takes is taken by the forks, after `lock_timeout` is set: a quarter of a second, or
    # half of `deadlock_timeout` where that is less. The watch never waits on a ledger (GA-4), and no order a fork
    # could take its locks in is the order DROP SCHEMA takes them in (`pg_depend`'s: the order the relations were made
    # in only where the catalog never reused a row's place, GG-6): without the timeout a tenant's removal racing the
    # watch could be the deadlock's victim (GG-5). With it the watch gives way before any deadlock check runs. 0036's
    # function then answers `skipped` for that ledger alone, its locks released, and the statement goes on to the
    # next; 0033's raises (LockNotAvailable: `fork_feeds` reads the batch again one ledger at a time). Either way the
    # ledger is left to its next write or read.
    row = conn.execute(sql.SQL(
        "WITH quiet AS MATERIALIZED (SELECT set_config('synchronous_commit', 'local', true) AS a, "
        "set_config('lock_timeout', least({}, greatest(1, (SELECT setting::int FROM pg_settings "
        "WHERE name = 'deadlock_timeout') / 2))::text, true) AS b) "
        "SELECT quiet.a AS _, ARRAY[{}] AS forks FROM quiet").format(
            sql.Literal(FORK_LOCK_MS), sql.SQL(", ").join(calls))).fetchone()
    forks = row["forks"] if isinstance(row, dict) else row[1]
    for schema, fork in zip(schemas, forks):
        if fork is None or "skipped" not in fork:
            continue
        if fork.get("state") in FORK_SKIPPED_STATES:  # 0036: this ledger locked or going away, the others unaffected
            log.info("the change feed of schema %s wasn't forked by the watch (its first write or read will): %s",
                     schema, fork["skipped"])
        else:  # not a lock and not a removal: the ledger's next write or read forks it, or meets the same error
            log.warning("the change feed of schema %s wasn't forked by the watch, which met an error it doesn't "
                        "expect (SQLSTATE %s); the ledger's first write or read forks it or fails the same way: %s",
                        schema, fork.get("state"), fork["skipped"])
    # `reset` (0036's fork says why its jump was due): true where `feed_floor` was found never-called, false at a
    # PostgreSQL start that kept it. Absent (a ledger before 0036), a warning.
    done = [(s, f, f.get("reset", True)) for s, f in zip(schemas, forks) if f is not None and "skipped" not in f]
    for schema, fork, lost in done:
        # The level's rule. WARNING where PostgreSQL reset the ledger's unlogged state (a crash restart, a failover,
        # a base backup or snapshot restored): the database may hold less than consumers saw. INFO where the state
        # was kept and only PostgreSQL's start differs: a planned restart, which loses nothing, one line a ledger.
        # A copy of a cleanly stopped data directory put in place reads the same as that restart, here and anywhere
        # in the database (migration 0036), so its forks are INFO too: what says it once, at WARNING, is the watch's
        # "PostgreSQL has started again" line, which names that restore.
        if lost:
            log.warning("the change feed of schema %s forked after a new database incarnation (a crash restart, a "
                        "failover or a physical restore): event IDs continue from %d, and a cursor naming an event "
                        "the database lost resumes from position %d, the last one shared",
                        schema, fork["floor"] + 1, fork["before_seq"])
        else:
            log.info("the change feed of schema %s forked at a PostgreSQL start (a restart loses nothing; after a "
                     "copy of a cleanly stopped data directory was put in place, a cursor naming an event it lacks "
                     "resumes from position %d, the last one shared): event IDs continue from %d",
                     schema, fork["before_seq"], fork["floor"] + 1)
        if fork.get("clock_behind"):
            log.warning("the database clock is behind the event IDs schema %s holds: its fork continues past them, but a "
                        "later restore of the same backup can reuse IDs; restore and promote onto hosts with "
                        "synchronised clocks", schema)
        if fork["floor"] >= FEED_ID_WARN:
            log.warning("event IDs in schema %s are at or past 2^52 (%d): JavaScript and other JSON parsers that read "
                        "numbers as doubles stop being exact at 2^53", schema, fork["floor"])
    return len(done)


class PrepareQueue:
    """Ledgers waiting to be prepared (`run(schema)`: True done; False not done, tried again after `retry_seconds` and
    listed by `not_ready()`; BUSY, another process holds its lock, tried again after `retry_seconds` but not listed, so
    every failover doesn't report the other replicas' ledgers as not ready; an exception counts as False), `workers` at
    a time, each on a daemon thread that exits when nothing waits. A schema queued or running is asked
    for once; an urgent ask (a search's 503) puts it at the front, or moves it there if it is waiting. A schema whose
    run failed waits for its retry: an ask meanwhile doesn't bring it forward, or a poller would repeat a failing
    conversion at its own interval (review AC-2). A new event asks with `again` (the watch: a new database incarnation
    or a PostgreSQL start, each once): it brings a waiting retry forward, and a schema running meanwhile runs once more
    when it ends, whatever its run answers, since that run read the database before the event (a crash restart ends
    its connection, and a run that read the old incarnation records it). Without it a ledger whose preparation died
    in the crash waited for its retry, its searches answering 503, and one whose run outlived the change was never
    rebuilt (the nightly of 2026-12-01). The run it brings on is an ordinary one: failing, it waits `retry_seconds`
    like any other, so a ledger runs at most once more per event however its runs end. Each wait has one timer, and a
    timer whose wait was brought forward does nothing when it fires (`retries`): otherwise every event would leave a
    failing ledger one more timer, each a run per `retry_seconds` (Fable on the nightly's fix)."""

    def __init__(self, run: Callable[[str], bool], workers: int = 2, retry_seconds: float = 60.0,
                 start: Callable[[Callable[[], None]], None] | None = None):
        self.run = run
        self.workers = max(1, workers)
        self.retry_seconds = retry_seconds
        self.lock = threading.Lock()
        self.preparing: set[str] = set()  # queued or running
        self.retrying: set[str] = set()  # failed: listed by not_ready()
        self.elsewhere: set[str] = set()  # another process's: retried as a failure is, not listed
        self.again: set[str] = set()  # running, and asked `again` meanwhile: run once more when it ends
        self.retries: dict[str, object] = {}  # each waiting retry's token: its timer's ask counts only while it's here
        self.waiting: deque[str] = deque()
        self.running = 0
        self.stopping = threading.Event()
        self._start = start or (lambda target: threading.Thread(target=target, name="prepare-ledger",
                                                                 daemon=True).start())

    def ask(self, schema: str, retry: bool = False, urgent: bool = False, again: bool = False,
            token: object = None) -> None:
        with self.lock:
            if token is not None and self.retries.get(schema) is not token:
                return  # a retry's timer whose wait an `again` ask ended: that ask's run has its own retry
            if retry or again:
                self.retries.pop(schema, None)
                self.retrying.discard(schema)
                self.elsewhere.discard(schema)
            elif schema in self.retrying or schema in self.elsewhere:
                return
            if self.stopping.is_set():
                return
            if schema in self.preparing:
                if again and schema not in self.waiting:  # running: it read the database before the event
                    self.again.add(schema)
                if urgent and schema in self.waiting:
                    self.waiting.remove(schema)
                    self.waiting.appendleft(schema)
                return
            self.preparing.add(schema)
            (self.waiting.appendleft if urgent else self.waiting.append)(schema)
            if self.running >= self.workers:
                return
            self.running += 1
        self._start(self.drain)

    def drain(self) -> None:
        while True:
            with self.lock:
                if not self.waiting:
                    self.running -= 1
                    return
                schema = self.waiting.popleft()
            try:
                done = self.run(schema)
            except Exception as e:  # noqa: BLE001 - not done: the worker lives on and the retry is set (Fable S3)
                pooling.log_failure(log, e, "preparing the ledger in schema %s failed", schema)
                done = False
            with self.lock:  # one step: an ask between the discard and the retry mark would start it at once
                rerun = schema in self.again and not self.stopping.is_set()
                self.again.discard(schema)
                if rerun:  # asked `again` while it ran: queued again at once (still `preparing`), no retry waits
                    self.waiting.append(schema)
                    continue
                self.preparing.discard(schema)
                later = done is not True and not self.stopping.is_set()
                if later:
                    (self.elsewhere if done == BUSY else self.retrying).add(schema)
                    token = self.retries[schema] = object()
            if later:
                log.info("the ledger in schema %s will be prepared again in %.0f s", schema, self.retry_seconds)
                timer = threading.Timer(self.retry_seconds, self.ask, [schema, True, False, False, token])
                timer.daemon = True
                timer.start()

    def not_ready(self) -> list[str]:
        with self.lock:
            return list(self.retrying)

    def queued(self) -> int:
        """Ledgers waiting for a worker (`receiptdb_prepare_queue_ledgers`)."""
        with self.lock:
            return len(self.waiting)

    def stop(self) -> None:
        """What hasn't started won't, nor will a retry; what has runs on, on its own connection."""
        with self.lock:
            self.stopping.set()
            self.again.clear()
            self.retries.clear()
            self.preparing.difference_update(self.waiting)
            self.waiting.clear()


class IncarnationWatch:
    """Every `interval` seconds (or at once after `poke()`), `check()` the database's incarnation; on a change from the
    one seen before, log a warning, call `changed()`, `fork()` the ledgers' change feeds, and `prepare` every ledger
    `survey(incarnation)` names, smallest first. The first check forks and surveys too, quietly: the server's start
    has queued every ledger already (a queued one isn't queued twice), and a crash between the start and the first
    check would otherwise go unseen. A check that fails (the
    database away) is tried at the next tick; a survey that fails leaves the change to be seen again.
    `check()` may answer a pair instead, the incarnation and when PostgreSQL started (`current_and_start`): a start
    since the last read calls `fork()` and then `restarted()`, whatever the incarnation (a restore of a cleanly
    stopped copy taken in this incarnation carries the same marker, GC-4, and the feed's `feed_floor`: each feed forks
    because its `feed_start` names another start, migration 0036). Nothing is rebuilt unless a check says so: the
    server forgets its key-store watermark checks and queues each sealed ledger's check again."""

    def __init__(self, check: Callable[[], "str | None | tuple[str | None, str | None]"],
                 survey: Callable[[str], Iterable[tuple[str, float]]],
                 prepare: Callable[[str], None], interval: float = 5.0, changed: Callable[[], None] | None = None,
                 fork: Callable[[], object] | None = None, restarted: Callable[[], None] | None = None):
        self.check, self.survey, self.prepare = check, survey, prepare
        self.interval = interval
        self.changed = changed
        self.fork = fork
        self.restarted = restarted
        self.seen: str | None = None
        self.started: str | None = None  # when PostgreSQL started, as last read
        self._wake = threading.Event()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._failing = False
        self._missing = False
        self._ticked = float("-inf")  # monotonic time the last tick ended
        self._ticking = False

    def tick(self) -> None:
        self._ticking = True
        try:
            self._tick()
        finally:
            self._ticked = time.monotonic()
            self._ticking = False

    def _tick(self) -> None:
        try:
            now = self.check()
        except Exception as e:  # noqa: BLE001 - the database away: the pool reconnects, the next tick looks again
            if not self._failing:
                log.info("reading the database's incarnation failed (tried again every %.0f s): %s", self.interval, e)
            self._failing = True
            return
        self._failing = False
        if isinstance(now, tuple):
            now, started = now
            if started is not None:
                again, self.started = self.started not in (None, started), started
                if again:
                    log.warning("PostgreSQL has started again since the last check (a restart, or a restore of a "
                                "cleanly stopped copy, which keeps its unlogged tables): each ledger's change feed "
                                "forks, and each sealed ledger's search copy is checked against its key store again")
                    # The feeds first: the copy's events and their sequence are back at its moment, and a rebuild
                    # logs an event. (A write that comes first jumps by its own trigger; this takes it off requests.)
                    if self.fork is not None and now is not None and now == self.seen:  # a new incarnation forks below
                        try:
                            self.fork()
                        except Exception as e:  # noqa: BLE001 - each ledger's first write or feed read forks it anyway
                            pooling.log_failure(log, e, "forking the ledgers' change feeds after a PostgreSQL start "
                                                "failed")
                    if self.restarted is not None:
                        try:
                            self.restarted()
                        except Exception as e:  # noqa: BLE001 - the forget comes first in it: each search still checks
                            pooling.log_failure(log, e, "queueing the ledgers' checks after a PostgreSQL start "
                                                "failed; each ledger is checked at its next search")
        if now is None:  # the marker's migration not run yet in this database
            if not self._missing:
                log.info("the database has no incarnation marker yet (migration 0032): a crash or failover is noticed "
                         "only by a search's 503 until it has")
            self._missing = True
            return
        self._missing = False
        if now == self.seen:
            return
        if self.seen is not None:
            log.warning("the database is a new incarnation (a crash restart, failover or physical restore emptied its "
                        "unlogged tables): rebuilding every sealed ledger's search copy, smallest first; until its "
                        "own rebuild ends, a ledger's searches answer 503 with Retry-After")
            if self.changed is not None:
                self.changed()
        if self.fork is not None:  # each ledger's change feed (migration 0033), before the rebuilds; quietly at the first
            try:
                self.fork()
            except Exception as e:  # noqa: BLE001 - each ledger's first write or feed read forks it anyway
                pooling.log_failure(log, e, "forking the ledgers' change feeds after a new database incarnation "
                                    "failed")
        try:
            todo = sorted(self.survey(now), key=lambda pair: (pair[1], pair[0]))
        except Exception as e:  # noqa: BLE001 - seen stays: the next tick surveys again (the pool busy, the database away)
            pooling.log_failure(log, e, "listing the ledgers to rebuild after a new database incarnation failed")
            return
        self.seen = now
        for schema, _ in todo:
            self.prepare(schema)
        if todo:
            log.info("%d sealed or converting ledger(s) queued for their rebuild", len(todo))

    def poke(self) -> None:
        """Check now (a search met an empty search copy): the incarnation is the likely reason. Within POKE_GAP of the
        last tick, or while one runs, it does nothing: that tick reads the marker anyway, and a burst of 503s is one read."""
        if not self._ticking and time.monotonic() - self._ticked >= POKE_GAP:
            self._wake.set()

    def _loop(self) -> None:
        while not self._stop.is_set():
            try:
                self.tick()
            except Exception as e:  # noqa: BLE001 - the watch outlives one bad tick (Fable S3)
                pooling.log_failure(log, e, "the incarnation watch's check failed; trying again in %.0f s",
                                    self.interval)
            self._wake.wait(self.interval)
            self._wake.clear()

    def start(self) -> None:
        self._thread = threading.Thread(target=self._loop, name="incarnation-watch", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
