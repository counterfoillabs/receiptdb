"""Schema versioning and safe upgrades.

Each component's schema has an idempotent baseline (``schema.sql``: ``CREATE ... IF NOT EXISTS``,
``ADD COLUMN IF NOT EXISTS``), frozen at its 0.4 shape, plus numbered migrations
(``migrations/NNNN_name.sql``) for every change since (ADR-0003). Migrations run once, in order, after
the baseline, and the version reached is recorded per schema in ``schema_versions`` with a fingerprint
of the DDL that produced it.

A start compares that fingerprint with this code's in one query and does nothing else when they match
(``skip_if_current``, the default from ``Ledger.init_schema``): no DDL, no locks. When they differ, the
baseline and then each pending migration run in a transaction of their own, each recording the version it
reached, under an advisory lock held for the whole run, so replicas starting at the same time take turns
instead of racing on DDL (the one waiting says whose lock it waits for). A migration's locks are held for
that migration alone, and a failure or a killed process keeps the migrations before it: the next run
starts at the first one not recorded (roadmap M4-12, finding AY-7). A step waits at most LOCK_TRY for a lock,
then gives way to the traffic queued behind it and tries again. Each step is logged on
``receiptdb.migrate`` with its duration; ``receipt migrate`` prints them. A database whose recorded version
is newer than this code supports is refused, so an older ReceiptDB never runs against a schema it doesn't
understand.
"""

import functools
import hashlib
import logging
import re
import time
from importlib import resources

import psycopg
from psycopg.pq import TransactionStatus

from ._version import __version__

log = logging.getLogger("receiptdb.migrate")
WAIT_REPORT = 30.0  # seconds between "still waiting" lines while another process holds the lock
LOCK_TRY = 2.0  # the longest a step waits for any lock (a table's or a row's) before it gives way and starts again
RETRY_MAX = 10.0  # the longest pause between a step's tries

_NAME = re.compile(r"^(\d{4})_[a-z0-9_]+\.sql$")


class SchemaTooNewError(RuntimeError):
    pass


def _too_new(component: str, current: int, target: int) -> str:
    return (f"this database's {component} schema is version {current}, newer than this ReceiptDB "
            f"({__version__}) supports (version {target}); upgrade ReceiptDB instead of downgrading")


def _lock(conn: psycopg.Connection, component: str) -> None:
    # One lock per component across all schemas: extension and type creation are database-wide.
    conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"receiptdb:{component}",))


def _value(row):
    return next(iter(row.values())) if isinstance(row, dict) else row[0]


def _holder(conn: psycopg.Connection, key: str) -> str:
    """Who holds the session advisory lock `key`, as pg_stat_activity tells it (a role without pg_read_all_stats
    sees another role's sessions without their detail)."""
    row = conn.execute(
        """SELECT a.pid, a.application_name, a.client_addr::text AS addr,
                  date_trunc('second', now() - a.backend_start)::text AS age
           FROM pg_locks l JOIN pg_stat_activity a USING (pid)
           WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 1
             AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
             AND l.classid = ((hashtext(%s)::bigint >> 32) & 4294967295)::oid
             AND l.objid = (hashtext(%s)::bigint & 4294967295)::oid
           LIMIT 1""", (key, key)).fetchone()
    if row is None:
        return "a process that has just let it go"
    r = row if isinstance(row, dict) else dict(zip(("pid", "application_name", "addr", "age"), row))
    detail = [d for d in (r["application_name"] and f"application {r['application_name']!r}",
                          r["addr"] and f"from {r['addr']}", r["age"] and f"connected {r['age']} ago") if d]
    return f"backend pid {r['pid']}" + (f" ({', '.join(detail)})" if detail else "")


def _session_lock(conn: psycopg.Connection, key: str, what: str) -> None:
    """Take the session advisory lock `key`, saying whose it is while waiting. Polled rather than blocked on, so the
    session's lock_timeout doesn't end the wait, and the log says every WAIT_REPORT seconds that it goes on."""
    started = reported = None
    while True:
        with conn.transaction():
            if _value(conn.execute("SELECT pg_try_advisory_lock(hashtext(%s))", (key,)).fetchone()):
                break
            now = time.monotonic()
            started = started or now
            if reported is None or now - reported >= WAIT_REPORT:
                log.warning("%s: waiting for the migration lock, held by %s, for %.0f s so far: another process is "
                            "upgrading this database", what, _holder(conn, key), now - started)
                reported = now
        time.sleep(0.5)
    if started is not None:
        log.info("%s: the migration lock is ours after %.0f s", what, time.monotonic() - started)


def locked_ddl(conn: psycopg.Connection, component: str, ddl: str) -> None:
    """Run idempotent DDL in a transaction under the component's advisory lock."""
    with conn.transaction():
        _lock(conn, component)
        conn.execute(ddl)


def migrations(package: str = "receiptdb", folder: str = "migrations") -> list[tuple[int, str, str]]:
    """(version, filename, sql) for the package's numbered migrations, in order. `folder` is the directory
    inside the package: Enterprise components each keep theirs in `migrations/<component>/`. Read from the package
    once per process (`_read`): the files ship with the code, and the background workers ask for `latest_version` on
    every round (a webhook round read all of them each time, about an eighth of its time)."""
    return list(_read(package, folder))


@functools.cache
def _read(package: str, folder: str) -> tuple[tuple[int, str, str], ...]:
    path = resources.files(package).joinpath(folder)
    found = []
    if path.is_dir():
        for f in path.iterdir():
            m = _NAME.match(f.name)
            if m:
                found.append((int(m.group(1)), f.name, f.read_text()))
    found.sort()
    versions = [v for v, _, _ in found]
    if len(set(versions)) != len(versions):
        raise RuntimeError(f"duplicate migration numbers in {package}/{folder}")
    return tuple(found)


def latest_version(package: str = "receiptdb", folder: str = "migrations") -> int:
    """Version 1 is the baseline schema; each migration adds one."""
    return max([1] + [v for v, _, _ in migrations(package, folder)])


def _fingerprint(baseline: str, steps) -> str:
    return hashlib.sha256("\x00".join([baseline, *(sql for _, _, sql in steps)]).encode()).hexdigest()


def recorded(conn: psycopg.Connection, component: str) -> tuple[int, str | None] | None:
    """(version, fingerprint) recorded for `component` in the current schema, in one query; None if the
    schema was never versioned."""
    try:
        with conn.transaction():
            row = conn.execute("SELECT version, ddl_hash FROM schema_versions WHERE component = %s",
                               (component,)).fetchone()
    except psycopg.errors.UndefinedTable:
        return None
    except psycopg.errors.UndefinedColumn:  # schema_versions from before fingerprints
        return None
    if not row:
        return None
    return (row["version"], row["ddl_hash"]) if isinstance(row, dict) else (row[0], row[1])


def fingerprint(baseline: str, package: str = "receiptdb", folder: str = "migrations") -> str:
    """The fingerprint `apply` records for a component whose DDL is exactly this release's."""
    return _fingerprint(baseline, migrations(package, folder))


def component_state(conn: psycopg.Connection, component: str, expected: int, current: str) -> dict:
    """What the current schema records of `component` beside what this release expects (the support bundle,
    ADR-0034's decided point 10): `version` (None when nothing is recorded), `expected`, `current` (the recorded
    fingerprint is `current`: this release's DDL exactly), `applied_by` (the release that applied it) and
    `applied_at`. No table lists the migrations applied one by one."""
    out = {"version": None, "expected": expected, "current": False, "applied_by": None, "applied_at": None}
    try:
        with conn.transaction():
            row = conn.execute("SELECT version, ddl_hash, applied_by, applied_at FROM schema_versions WHERE component = %s",
                               (component,)).fetchone()
    except (psycopg.errors.UndefinedTable, psycopg.errors.UndefinedColumn):  # never versioned, or from before
        return out
    if row:
        row = row if isinstance(row, dict) else dict(zip(("version", "ddl_hash", "applied_by", "applied_at"), row))
        out.update(version=row["version"], current=row["ddl_hash"] == current, applied_by=row["applied_by"],
                   applied_at=row["applied_at"].isoformat() if row["applied_at"] else None)
    return out


def up_to_date(conn: psycopg.Connection, component: str, fingerprint: str) -> bool:
    """True if this schema already has exactly this component's DDL (same fingerprint)."""
    found = recorded(conn, component)
    return found is not None and found[1] == fingerprint


def apply(conn: psycopg.Connection, component: str, baseline: str, package: str = "receiptdb",
          skip_if_current: bool = False, folder: str = "migrations") -> int:
    """Bring the current schema up to date for `component`. Returns the version reached.

    `skip_if_current=True` returns at once (one query, no lock) when the schema already has exactly this
    DDL. Otherwise the idempotent baseline is re-applied (which also repairs anything dropped by hand)
    and the migrations the schema hasn't seen run after it, each in its own transaction that records the
    version it reached. Called inside a transaction of the caller's (the control schema's components), the
    steps are savepoints of it and the lock is that transaction's: one transaction, as before.
    """
    steps = migrations(package, folder)
    target = latest_version(package, folder)
    fingerprint = _fingerprint(baseline, steps)
    if skip_if_current:
        found = recorded(conn, component)
        if found is not None:
            if found[0] > target:
                raise SchemaTooNewError(_too_new(component, found[0], target))
            if found[0] == target and found[1] == fingerprint:
                return target
    key = f"receiptdb:{component}"
    outer = conn.info.transaction_status != TransactionStatus.IDLE
    with conn.transaction():  # (not left open on a connection without autocommit: the steps must commit)
        what = f"{component} in {_value(conn.execute('SELECT current_schema()').fetchone())}"
    if outer:
        _lock(conn, component)
    else:
        _session_lock(conn, key, what)
    try:
        _apply_steps(conn, component, baseline, steps, target, fingerprint, what, outer)
    finally:
        if not outer and not conn.closed and conn.info.transaction_status == TransactionStatus.IDLE:
            with conn.transaction():
                conn.execute("SELECT pg_advisory_unlock(hashtext(%s))", (key,))
    return target


def _record(conn: psycopg.Connection, component: str, version: int, fingerprint: str | None) -> None:
    """The version reached, and the fingerprint once the last step is done (none between steps: not current)."""
    conn.execute("""INSERT INTO schema_versions (component, version, applied_by, ddl_hash) VALUES (%s, %s, %s, %s)
                    ON CONFLICT (component) DO UPDATE SET version = EXCLUDED.version, ddl_hash = EXCLUDED.ddl_hash,
                        applied_by = CASE WHEN schema_versions.version <> EXCLUDED.version
                                          THEN EXCLUDED.applied_by ELSE schema_versions.applied_by END,
                        applied_at = CASE WHEN schema_versions.version <> EXCLUDED.version
                                          THEN now() ELSE schema_versions.applied_at END""",
                 (component, version, __version__, fingerprint))


def _step_done(what: str, component: str, step: str, version: int, seconds: float) -> dict:
    """A step's log line's `extra`: `migration` carries the step as data (a JSON log line's field, what `receipt
    migrate` prints). The line's template is the caller's constant (ADR-0034: no variable as a template)."""
    return {"migration": {"component": component, "schema": what.split(" in ", 1)[1], "step": step, "version": version,
                          "seconds": round(seconds, 3)}}


def _blocker(conn: psycopg.Connection) -> str:
    """The oldest other transaction holding a lock on a relation of this schema, named by a table it holds rather than
    by one of the table's indexes: what a step that gave way waited for. Without pg_read_all_stats, another role's
    session is shown without its state (pg_stat_activity hides it); a background process shows its type."""
    row = conn.execute(
        """SELECT a.pid, a.application_name, coalesce(a.state, a.backend_type) AS state, c.relname, l.mode,
                  date_trunc('second', now() - a.xact_start)::text AS age
           FROM pg_locks l JOIN pg_class c ON c.oid = l.relation JOIN pg_stat_activity a ON a.pid = l.pid
           WHERE l.granted AND l.pid <> pg_backend_pid() AND c.relnamespace = quote_ident(current_schema())::regnamespace
           ORDER BY a.xact_start NULLS LAST, c.relkind IN ('r', 'p') DESC LIMIT 1""").fetchone()
    if row is None:
        return "a transaction that has ended since (or an autovacuum, which gives way to the next try)"
    r = row if isinstance(row, dict) else dict(zip(("pid", "application_name", "state", "relname", "mode", "age"), row))
    state = r["state"] or "a session this role can't see"
    return (f"backend pid {r['pid']}" + (f" (application {r['application_name']!r})" if r["application_name"] else "")
            + f", {state}, holding {r['mode']} on {r['relname']}"
            + (f" in a transaction open {r['age']}" if r["age"] else ""))


def _attempt(conn: psycopg.Connection, outer: bool, what: str, label: str, body):
    """`body()` in a transaction of its own, that waits at most LOCK_TRY seconds for a lock: a step whose ALTER or
    CREATE INDEX queues behind a long transaction (or an autovacuum) would otherwise hold every later read and write
    of the table in the queue behind it, for as long as that transaction lasts. Instead it rolls back, lets them
    through, says whom it waited for, and tries again, backing off to RETRY_MAX seconds between tries. The bound is on
    every lock the step waits for, a row's too (finding BB-1: a rewrite locks its table first; migrations/README.md). Inside a
    caller's transaction (`outer`) it runs once, under the caller's settings."""
    delay, tries = 0.5, 0
    while True:
        try:
            with conn.transaction():
                conn.execute("SET LOCAL statement_timeout = 0")  # a step runs to completion
                if not outer:
                    conn.execute(f"SET LOCAL lock_timeout = '{int(LOCK_TRY * 1000)}ms'")
                return body()
        except (psycopg.errors.LockNotAvailable, psycopg.errors.DeadlockDetected) as e:
            # A deadlock is a lock wait too (GH-12's review): Postgres ended this step to break one, and the step,
            # rolled back whole, gives way and tries again as after a timeout, rather than failing the upgrade.
            if outer:
                raise
            tries += 1
            with conn.transaction():
                holder = _blocker(conn)
            if isinstance(e, psycopg.errors.DeadlockDetected):
                log.warning("%s: %s was ended by PostgreSQL to break a deadlock and rolled back (try %d); trying again "
                            "in %.1f s", what, label, tries, delay)
            else:
                log.warning("%s: %s waited %.0f s for a lock and gave way, so the reads and writes queued behind it "
                            "ran (try %d); it waited for %s; trying again in %.1f s", what, label, LOCK_TRY, tries,
                            holder, delay)
            time.sleep(delay)
            delay = min(delay * 2, RETRY_MAX)


def _apply_steps(conn: psycopg.Connection, component: str, baseline: str, steps, target: int, fingerprint: str,
                 what: str, outer: bool) -> None:
    started = time.monotonic()

    def versions():
        conn.execute("""CREATE TABLE IF NOT EXISTS schema_versions (
                            component  text PRIMARY KEY,
                            version    integer NOT NULL,
                            applied_by text NOT NULL,
                            applied_at timestamptz NOT NULL DEFAULT now())""")
        row = conn.execute("SELECT version FROM schema_versions WHERE component = %s", (component,)).fetchone()
        current = _value(row) if row else 0
        if current > target:
            raise SchemaTooNewError(_too_new(component, current, target))
        # Only when missing (schema_versions from before fingerprints): an ALTER TABLE takes an exclusive lock on
        # the table for the rest of the transaction, which a request's pooled transaction must not hold.
        conn.execute("""DO $$ BEGIN
            IF NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema()
                           AND table_name = 'schema_versions' AND column_name = 'ddl_hash') THEN
                ALTER TABLE schema_versions ADD COLUMN ddl_hash text;
            END IF; END $$""")
        return current

    current = _attempt(conn, outer, what, "reading the recorded version", versions)
    pending = [s for s in steps if s[0] > current]
    report = bool(pending) or not current  # an upgrade, or a first install
    if report:
        if current:
            from .ledger import plural  # the ledger imports this module
            log.info("%s: upgrading from version %d to %d, %s", what, current, target, plural(len(pending), "migration"))
        else:
            log.info("%s: installing version %d", what, target)
    t = time.monotonic()

    def confirm_baseline():
        # The baseline's ALTER TABLE ... IF NOT EXISTS takes each table's exclusive lock even when there is nothing to
        # add: brief, but a queue behind it while it waits (hence the attempts).
        conn.execute(baseline)
        # Version 1 is the baseline. With migrations to go the fingerprint stays unset, so nothing takes the schema
        # for current until the last of them is recorded.
        _record(conn, component, max(current, 1) if pending else target, None if pending else fingerprint)
    _attempt(conn, outer, what, "the baseline", confirm_baseline)
    if report:
        seconds = time.monotonic() - t
        log.info("%s: baseline confirmed in %.2f s", what, seconds,
                 extra=_step_done(what, component, "baseline", max(current, 1), seconds))
    reached = max(current, 1)
    for version, name, sql in pending:
        t = time.monotonic()

        def migration(version=version, sql=sql):
            conn.execute(sql)
            _record(conn, component, version, fingerprint if version == target else None)
        try:
            _attempt(conn, outer, what, name, migration)
        except Exception as e:
            first = str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__
            log.error("%s: %s failed after %.2f s and was rolled back; the schema stays at version %d, the "
                      "migrations before it kept: %s", what, name, time.monotonic() - t, reached, first)
            raise
        reached = version
        seconds = time.monotonic() - t
        log.info("%s: %s applied in %.2f s (version %d of %d)", what, name, seconds, version, target,
                 extra=_step_done(what, component, name, version, seconds))
    if report:
        log.info("%s: at version %d, %.2f s in all", what, target, time.monotonic() - started)


def version(conn: psycopg.Connection, component: str = "core") -> int | None:
    """The recorded schema version in the current schema, or None if never versioned."""
    exists = conn.execute("SELECT to_regclass('schema_versions') IS NOT NULL AS e").fetchone()
    if not (exists["e"] if isinstance(exists, dict) else exists[0]):
        return None
    row = conn.execute("SELECT version FROM schema_versions WHERE component = %s", (component,)).fetchone()
    return (row["version"] if isinstance(row, dict) else row[0]) if row else None
