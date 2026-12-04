"""How the server selects a ledger's schema on a pooled connection (roadmap M1-01, ADR-0002).

Two modes, chosen by ``RECEIPTDB_POOLER``:

- ``session`` (the default, also ``none``): the pool's connections keep a session-level ``search_path``,
  and a request for another tenant sets it for the request and restores it after. Safe on direct
  connections and behind a session-mode pooler (PgBouncer ``pool_mode = session``).
- ``transaction``: each request runs in one transaction that begins with ``SET LOCAL search_path``,
  so every statement of the request reaches the same backend with the same schema, whatever a
  transaction-mode pooler (PgBouncer ``pool_mode = transaction``, RDS Proxy) does between
  transactions. A search route opens none (M6-34): each of its statements is sent with the request's
  prelude before it, in one transaction of its own (`scoped`'s ``implicit``, the guard cursor below).
  psycopg's automatic prepared statements are off (a pooler may route the EXECUTE to a
  backend that never saw the PREPARE), and the work that needs a session of its own (the schema setup,
  webhook delivery, index builds, vector rebuilds: advisory locks and statements that can't run in a
  transaction) goes through ``RECEIPTDB_DIRECT_DSN``, a connection that bypasses the pooler.

The library (``Ledger.connect``: the CLI, the MCP server over stdio, the LangChain and LlamaIndex
stores) runs statements outside transactions and holds session locks, so it needs a direct connection
or session pooling; ``Ledger.connect`` checks and refuses a transaction-mode pooler (issue hunt H-003).
"""

import functools
import logging
import random
import threading
import time
import weakref
from contextlib import contextmanager
from dataclasses import dataclass

from psycopg import sql

from . import config

SESSION = "session"
TRANSACTION = "transaction"


@dataclass(frozen=True)
class Timeouts:
    """Postgres timeouts, in seconds; 0 or None means no limit (roadmap M1-06).

    `statement` bounds one statement (57014 → 503 with Retry-After); `lock` bounds the wait for a lock
    held by another request (55P03 → 503); `idle` ends a session that sits idle inside a transaction,
    such as a request stuck between statements (25P03). `cascade` is the separate ceiling for the
    operations that walk the derivation graph (retract, supersede, quarantine, mark_stale, erase,
    relabel), which may legitimately outlast an ordinary statement: `Ledger.cascade_timeout`."""

    statement: float | None = None
    lock: float | None = None
    idle: float | None = None
    cascade: float | None = None

    def settings(self) -> list[tuple[str, str]]:
        """(GUC, value) pairs for the three session settings that are set."""
        out = []
        for name, value in (("statement_timeout", self.statement), ("lock_timeout", self.lock),
                            ("idle_in_transaction_session_timeout", self.idle)):
            if value is not None:
                out.append((name, _ms(value)))
        return out


def _ms(seconds: float) -> str:
    return f"{int(round(seconds * 1000))}ms" if seconds else "0"


SERVER_DEFAULTS = Timeouts(statement=30.0, lock=5.0, idle=60.0, cascade=600.0)


def timeouts_from_env(defaults: Timeouts | None = None) -> Timeouts:
    """RECEIPTDB_STATEMENT_TIMEOUT, RECEIPTDB_LOCK_TIMEOUT, RECEIPTDB_IDLE_IN_TRANSACTION_TIMEOUT and
    RECEIPTDB_CASCADE_TIMEOUT, in seconds (0 = none). The server starts from SERVER_DEFAULTS; the library
    (`Ledger.connect`: the CLI, scripts, the server's own session work) from no limits, so a long import
    or index build is never cut short unless an operator says so."""
    base = defaults or Timeouts()

    def read(var: str, fallback: float | None) -> float | None:
        value = config.get(var)  # seconds, 0 for no limit; a negative value is refused
        return fallback if value is None else value

    return Timeouts(statement=read("RECEIPTDB_STATEMENT_TIMEOUT", base.statement),
                    lock=read("RECEIPTDB_LOCK_TIMEOUT", base.lock),
                    idle=read("RECEIPTDB_IDLE_IN_TRANSACTION_TIMEOUT", base.idle),
                    cascade=read("RECEIPTDB_CASCADE_TIMEOUT", base.cascade))


def apply_session_timeouts(conn, timeouts: Timeouts) -> None:
    """Set the timeouts for the connection's session (direct connections and session pooling)."""
    settings = timeouts.settings()
    if settings:
        conn.execute("SELECT " + ", ".join("set_config(%s, %s, false)" for _ in settings),
                     [v for pair in settings for v in pair])


def lost(e: BaseException, conn=None) -> bool:
    """Whether `e` means the connection is gone: psycopg's `OperationalError` with no SQLSTATE (refused, reset, closed
    under the client), or `conn` closed (a `FATAL`, 57P01, has a SQLSTATE and leaves it closed). Every other
    `OperationalError` is the statement's, the connection still usable: a deadlock, a serialisation failure, a cancel,
    a lock timeout (EA-3)."""
    import psycopg
    return (isinstance(e, psycopg.OperationalError) and e.sqlstate is None) or (conn is not None and conn.closed)


GONE_STATES = ("08", "57P0")  # connection exceptions; the server's shutdowns (57P01 admin, 57P02 crash, 57P03 starting)
GONE_REPEAT = 60.0            # seconds between one background task's "the database went away" lines while it stays away
_gone_logged: dict[str, float] = {}


def gone(e: BaseException, conn=None) -> bool:
    """Whether `e` means the database went away under a background task: the connection lost (`lost`), or PostgreSQL
    said so with a SQLSTATE (class 08; 57P01 to 57P03: stopped by an administrator, as a failover's or `pg_ctl stop`'s
    shutdown does to every session, crashed, or still starting). The error itself or the one it was raised from. Any
    other error is the task's own."""
    import psycopg
    seen = 0
    while e is not None and seen < 8:
        if lost(e, conn) or (isinstance(e, psycopg.Error) and (e.sqlstate or "").startswith(GONE_STATES)):
            return True
        e, conn, seen = e.__cause__, None, seen + 1
    return False


def log_failure(log: logging.Logger, e: BaseException, message: str, *args) -> bool:
    """A background task's failure, logged (every loop that tries again by itself: the chainer, the webhooks, the
    ledgers' preparation, the watches, the pollers). The database gone away (`gone`: a failover, a restart, a stop) is
    routine and the task retries, so it is one WARNING line with the error's first line and no traceback, and the same
    line at most every GONE_REPEAT seconds while it lasts; anything else is the task's own error, at ERROR with its
    traceback, every time (the error decides, never a connection found closed afterwards: a bug that also lost its
    connection keeps its traceback). Returns whether it was the database going away."""
    if not gone(e):
        log.error(message, *args, exc_info=e)
        return False
    line = message % args if args else message
    now = _monotonic()
    if now - _gone_logged.get(line, float("-inf")) >= GONE_REPEAT:
        _gone_logged[line] = now
        said = (str(e).strip().splitlines() or [type(e).__name__])[0]
        log.warning("%s: the database went away (%s); retrying", line, said)
    return True


# The server pool's checkout check (M5-37's companion, M5-39): a connection returned less than this many seconds ago
# isn't pinged, unless its socket has something to read. A constant, which the tests patch.
POOL_CHECK_IDLE = 1.0
# The longest a checkout's ping waits for its answer (`check_idle`): behind PgBouncer with its PostgreSQL down, the
# pooler holds a statement until its query_wait_timeout (120 s by default) and drops a cancel for a waiting client.
POOL_CHECK_DEADLINE = 2.0


def stamp_return(conn) -> None:
    """When the connection came back to the server's pool (`ReconnectingPool.putconn`, in the returning
    thread; not a `reset` callback, which would send every return through the pool's worker). No statement."""
    conn._receiptdb_returned = time.monotonic()


def check_idle(conn) -> None:
    """The pool's `check` callback, run on every checkout: raise if the connection is unusable (the pool discards it and
    takes another). An idle connection has nothing to read, so a readable socket means the server sent something (a
    FATAL from a restart, a failover's shutdown or `pg_terminate_backend`, a NOTICE): then the full check runs, reads it
    and raises if it was fatal. Otherwise the ping runs only after POOL_CHECK_IDLE seconds idle, or for a connection
    never returned (the pool's warm-up connections, once): a hot connection costs no round trip. A connection used under
    a second ago whose server end closed after this check fails at its first statement instead: a 503 with
    Retry-After, and the pool replaces it."""
    from psycopg_pool import ConnectionPool
    returned = getattr(conn, "_receiptdb_returned", None)
    if returned is None or time.monotonic() - returned >= POOL_CHECK_IDLE or _readable(conn.fileno()):
        with socket_deadline(conn, POOL_CHECK_DEADLINE):  # unanswered: discarded as any failed check is
            ConnectionPool.check_connection(conn)


class Unanswered(Exception):
    """Raised by `socket_deadline` (as an OperationalError, below) when the database didn't answer in time."""


class Deadline:
    """A client-side ceiling, started now, on the database work of the connections `attach`ed to it: past `seconds`
    each one's socket is shut down, so a statement waiting on it fails at once (an OperationalError: the connection is
    broken, and a pool discards it). For what nothing on the server bounds: PgBouncer up with its PostgreSQL down holds
    a statement for its query_wait_timeout and drops a cancel for a client still waiting for a server; libpq has no
    read timeout. Each socket is duplicated when attached, and only the duplicate is touched from the timer's thread,
    never libpq's state; `close` (always) stops the timer and lets the duplicates go."""

    def __init__(self, seconds: float):
        self.seconds = seconds
        self.fired = threading.Event()
        self._lock = threading.Lock()
        self._socks: list = []
        self._timer = threading.Timer(seconds, self._fire)
        self._timer.daemon = True
        self._timer.start()

    def attach(self, conn) -> None:
        import os
        import socket
        try:
            dup = socket.socket(fileno=os.dup(conn.fileno()))
        except Exception:  # noqa: BLE001 - a connection closed already: nothing to bound
            return
        with self._lock:
            self._socks.append(dup)
            if self.fired.is_set():  # attached after the deadline passed: no wait for it at all
                self._shut(dup)

    @staticmethod
    def _shut(dup) -> None:
        import socket
        try:
            dup.shutdown(socket.SHUT_RDWR)  # the shared socket: the waiting read sees EOF
        except OSError:
            pass

    def _fire(self) -> None:
        with self._lock:
            self.fired.set()
            for dup in self._socks:
                self._shut(dup)

    def close(self) -> None:
        self._timer.cancel()
        with self._lock:
            socks, self._socks = self._socks, []
        for dup in socks:
            dup.close()

    def unanswered(self, e: BaseException) -> BaseException:
        """`e` as DatabaseUnanswered when the deadline passed (the error is what shutting the socket caused)."""
        if self.fired.is_set():
            err = DatabaseUnanswered(f"the database didn't answer within {self.seconds:g} s")
            err.__cause__ = e
            return err
        return e


@contextmanager
def socket_deadline(conn, seconds: float):
    """The block's database work on `conn` bounded by a `Deadline` of `seconds`; past it, DatabaseUnanswered."""
    import psycopg

    deadline = Deadline(seconds)
    deadline.attach(conn)
    try:
        yield deadline
    except psycopg.Error as e:
        raised = deadline.unanswered(e)
        if raised is e:
            raise
        raise raised from e
    finally:
        deadline.close()


def _readable(fd: int) -> bool:
    import select
    if hasattr(select, "poll"):  # no FD_SETSIZE limit: a server with over 1,024 descriptors open still works
        poller = select.poll()
        poller.register(fd, select.POLLIN | select.POLLPRI | select.POLLERR | select.POLLHUP)
        return bool(poller.poll(0))
    return bool(select.select([fd], [], [], 0)[0])


def mode() -> str:
    """The configured pooler mode: ``session`` (the default; ``none`` means the same) or ``transaction``."""
    return config.get("RECEIPTDB_POOLER")


def transaction_mode() -> bool:
    return mode() == TRANSACTION


def direct_dsn(dsn: config.Dsn) -> config.Dsn:
    """The DSN for work that needs a session of its own: ``RECEIPTDB_DIRECT_DSN`` when set, else `dsn`."""
    return config.conninfo("RECEIPTDB_DIRECT_DSN") or dsn


# The PgBouncer CI runs the transaction-mode suite through (`.github/workflows/ci.yml`), where the search routes' pipelined
# statements (RECEIPTDB_SEARCH_IMPLICIT, on by default) are tested; an older one isn't (FZ-15).
TESTED_PGBOUNCER = (1, 24, 1)


def pooler_version(dsn: config.Dsn) -> tuple[str | None, str | None]:
    """The version of the PgBouncer `dsn` reaches, read from its console (`SHOW VERSION` in its `pgbouncer` database,
    which needs the DSN's role in PgBouncer's `stats_users` or `admin_users`), as (version, None), or (None, why) when
    it can't be read: another pooler, or a role the console refuses. One connection, never retried; a pooler reports
    its version nowhere else (a client connection sees the server's)."""
    import psycopg
    from psycopg.conninfo import make_conninfo
    try:
        console = make_conninfo(config.resolve(dsn), dbname="pgbouncer", connect_timeout="3", target_session_attrs="any")
        with psycopg.connect(console, autocommit=True) as conn:
            row = conn.execute("SHOW VERSION").fetchone()
    except Exception as e:  # noqa: BLE001 - a version we can't read is reported, never a failure
        return None, (str(e).strip().splitlines() or [type(e).__name__])[0]
    text = str(row[0]) if row else ""
    return (text.removeprefix("PgBouncer").strip() or None), (None if text else "SHOW VERSION returned nothing")


def pooler_warning(version: str | None) -> str | None:
    """A warning for a PgBouncer older than TESTED_PGBOUNCER (`pooler_version`'s version); None when it is as new or
    can't be parsed."""
    import re
    m = re.match(r"(\d+)\.(\d+)(?:\.(\d+))?", version or "")
    if not m or tuple(int(g or 0) for g in m.groups()) >= TESTED_PGBOUNCER:
        return None
    tested = ".".join(map(str, TESTED_PGBOUNCER))
    return (f"PgBouncer {version} is older than {tested}, the version searches behind a transaction pooler are tested "
            "with (each search's statements are sent pipelined): if searches fail behind it, set "
            "RECEIPTDB_SEARCH_IMPLICIT=off and RECEIPTDB_SEARCH_FEWER_MESSAGES=off (docs/ops/postgres.md#connection-poolers)")


# What libpq says when a password is refused: psycopg doesn't carry the SQLSTATE of a failed connection attempt.
_AUTH_FAILED = ("password authentication failed", "28P01", "28000")
AUTH_RETRY_SECONDS = 1.0


# TCP keepalives on the connections `connect` makes, the ones behind session advisory locks (AY-9): a host lost while
# its backend sits idle holding one (a webhook round waiting on its receiver, a tenant conversion between batches, an
# index build) frees it when the server notices, which without keepalives is the OS default, two hours. Probing after
# 60 s idle, every 10 s, 6 times notices a lost peer within two minutes, on both sides: the server's settings (a
# server configured lower keeps its own) and libpq's (unless the DSN sets them). Behind PgBouncer the server's probes
# reach PgBouncer, and a lost client is PgBouncer's to notice (its `tcp_keepalive` settings, docs/ops/postgres.md).
KEEPALIVES = (("idle", 60), ("interval", 10), ("count", 6))
_KEEPALIVES_SQL = ("SELECT set_config(name, value, false) FROM (VALUES "
                   + ", ".join(f"('tcp_keepalives_{n}', '{v}')" for n, v in KEEPALIVES)
                   + ") v(name, value) WHERE current_setting(name)::int NOT BETWEEN 1 AND value::int")
# `connect(..., synchronous=True)`: the same statement also raises `synchronous_commit` to `on` when the session has it
# `off` or `local`, so a commit returns only once a synchronous standby has acknowledged it: the webhook scheduler's
# fence (roadmap M5-10 PR-A), at no extra round trip. `remote_write` is left alone: weaker than `on` (the standby has
# written the commit, not flushed it), it still waits for the standby's acknowledgement, which is what the fence needs;
# `remote_apply` is stronger. It also lowers `client_min_messages` to `warning` from `error` (the only level above it),
# so the WARNING of a cancelled synchronous wait reaches the fence whoever cancelled it.
_SYNCHRONOUS_SQL = (_KEEPALIVES_SQL + " UNION ALL SELECT set_config('synchronous_commit', 'on', false)"
                    " WHERE current_setting('synchronous_commit') IN ('off', 'local')"
                    " UNION ALL SELECT set_config('client_min_messages', 'warning', false)"
                    " WHERE current_setting('client_min_messages') = 'error'")


def connect(dsn: config.Dsn, *, synchronous: bool = False, **kwargs):
    """`psycopg.connect` for a DSN that may be file-backed (``config.conninfo``): the file is read now, and on an
    authentication failure read again once, after AUTH_RETRY_SECONDS, since a password Vault's database engine
    rotated reaches the file a moment after the database (ADR-0029). A fixed string is tried once. The pools need
    none of this: they retry a failed connection with backoff and read the DSN at each attempt. The connection
    probes its peer when idle (KEEPALIVES), and reaches only a primary within CONNECT_TIMEOUT (`with_connect_defaults`;
    a keyword argument wins: the support bundle passes ``target_session_attrs="any"`` to read a standby too).
    `synchronous` raises the session's `synchronous_commit` from `off` or `local` to `on` (and `client_min_messages` to
    `warning` from `error`) in the same statement."""
    import psycopg
    try:
        conn = _connect(config.resolve(dsn), kwargs)
    except psycopg.OperationalError as e:
        if not callable(dsn) or not (e.sqlstate in _AUTH_FAILED or any(m in str(e) for m in _AUTH_FAILED)):
            raise
        time.sleep(AUTH_RETRY_SECONDS)
        conn = _connect(config.resolve(dsn), kwargs)
    setup = _SYNCHRONOUS_SQL if synchronous else _KEEPALIVES_SQL
    try:
        if conn.autocommit:
            conn.execute(setup)
        else:
            with conn.transaction():
                conn.execute(setup)
    except BaseException:
        conn.close()
        raise
    return conn


def _connect(conninfo: str, kwargs: dict):
    import psycopg
    from psycopg.conninfo import conninfo_to_dict
    kwargs = {"cursor_factory": replan_cursor_class(), **kwargs}  # GK-1
    return psycopg.connect(conninfo, **connect_defaults({**conninfo_to_dict(conninfo), **kwargs}), **kwargs)


class WriteOnSearchConnection(RuntimeError):
    """A write on an armed search connection (`scoped(..., implicit=True)`): its prelude's `transaction_read_only`
    refused it (25006). Always a bug, never a standby, so not the 503 a read-only database answers: a 500."""


@contextmanager
def scoped(conn, schema: str, transaction: bool, default: str | None = None, timeouts: Timeouts | None = None,
           implicit: bool = False):
    """Run the block's statements against `schema` on a pooled connection.

    In transaction mode the block is one transaction beginning with a transaction-local ``search_path``
    (and the `timeouts`, since a pooler keeps no session settings), committed when the block ends and
    rolled back if it raises: one statement, whatever is set. Otherwise the session's ``search_path`` is
    set when `schema` differs from `default` (the pool's configured schema) and restored afterwards; the
    session's timeouts were set when the pool made the connection.

    `implicit` (a search route's own ledger, M6-34): in transaction mode, on a connection the guard can arm
    (`can_arm`), no transaction is opened. The connection is armed with the request's prelude instead (`arm`): every
    statement on it is sent with the prelude before it, in one transaction (an implicit one, or the explicit one it
    is inside), read-only. Disarmed when the block ends, however it ends. A write on it (25006) is raised as
    `WriteOnSearchConnection`, a 500, not a read-only database's 503. Elsewhere it changes nothing.
    """
    if armed(conn) is not None:  # a block inside a search route's: the guard would send the outer prelude anyway
        import psycopg
        raise psycopg.ProgrammingError("pooling.scoped on a connection a search route holds armed (M6-34)")
    if transaction and implicit and can_arm(conn):
        import psycopg
        arm(conn, schema, timeouts)
        try:
            yield conn
        except psycopg.errors.ReadOnlySqlTransaction as e:  # not a standby's (a 503 to retry): a route's bug, a 500
            # This connection's, as the guard marked it (`_marked`): another connection's is a standby's, as anywhere
            # else. psycopg's `Error.pgconn` is set only by a connection attempt, never by a statement, so it can't say.
            if getattr(e, _WRITE_ON, None) is not conn:
                raise
            raise WriteOnSearchConnection("a write on a search route's read-only connection (M6-34)") from e
        finally:
            disarm(conn)
        return
    if transaction:
        with conn.transaction():
            settings = [("search_path", sql.Identifier(schema).as_string(conn) + ", public")]
            settings += timeouts.settings() if timeouts else []
            conn.execute("SELECT " + ", ".join("set_config(%s, %s, true)" for _ in settings),
                         [v for pair in settings for v in pair])
            yield conn
        return
    switch = schema != default
    if switch:
        conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
    try:
        yield conn
    finally:
        if switch and default is not None:
            conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(default)))


# M6-34 (a): a pooled search request in implicit transactions, each carrying the request's settings. Behind a
# transaction pooler a statement sent outside a transaction can reach any backend, with whatever session settings it
# has, so on an armed connection no statement is sent without the request's prelude in the same transaction: the
# guard cursor (the pool's `cursor_factory`, under tracing's when tracing is on) sends it in one pipeline with each
# `execute` and `executemany`, before one Sync (one round trip, as the statement alone). Every time, in a pipeline,
# in an explicit transaction or neither: a transaction-local `set_config` is idempotent, and nothing is tracked, so
# no mark can go stale across a COMMIT and the next BEGIN, which bypass cursors (`Transaction` sends them itself; they
# read no data). `copy` and `stream` can't run in a pipeline: on an armed connection they take a transaction of their
# own (or the one they're in) and the prelude first. A server-side cursor is refused. `transaction_read_only` is the
# fail-closed line for writes: a route opted in by mistake errors (25006) on its first write instead of writing
# outside the request's transaction.
_ARMED = "_receiptdb_prelude"


def prelude(conn, schema: str, timeouts: Timeouts | None) -> tuple[str, list[str]]:
    """The request's prelude: its ``search_path``, timeouts and ``transaction_read_only``, all transaction-local."""
    settings = [("search_path", sql.Identifier(schema).as_string(conn) + ", public")]
    settings += timeouts.settings() if timeouts else []
    settings.append(("transaction_read_only", "on"))
    return ("SELECT " + ", ".join("set_config(%s, %s, true)" for _ in settings),
            [v for pair in settings for v in pair])


def can_arm(conn) -> bool:
    """Whether `conn` runs every statement through the guard: an autocommit connection outside any transaction, made
    with the guard's cursor factories, and a libpq with pipeline mode. Otherwise `scoped` opens the request's explicit
    transaction, as without `implicit`."""
    import psycopg
    return (psycopg.Pipeline.is_supported() and conn.autocommit and getattr(conn, _ARMED, None) is None
            and conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
            and getattr(conn.cursor_factory, "_receiptdb_guard", False)
            and getattr(conn.server_cursor_factory, "_receiptdb_guard", False))


def arm(conn, schema: str, timeouts: Timeouts | None) -> None:
    setattr(conn, _ARMED, prelude(conn, schema, timeouts))


def disarm(conn) -> None:
    """No prelude on `conn`: `scoped`'s end, and again whenever a connection goes back to the server's pool."""
    if getattr(conn, _ARMED, None) is not None:
        setattr(conn, _ARMED, None)


def armed(conn) -> tuple[str, list[str]] | None:
    """`conn`'s prelude while a search route holds it, else None."""
    return getattr(conn, _ARMED, None)


_WRITE_ON = "_receiptdb_armed_conn"  # on a 25006 an armed connection's statement raised: that connection (`scoped`)


@contextmanager
def _marked(conn):
    """A 25006 the block raises marked as this armed connection's, which `scoped` turns into `WriteOnSearchConnection`.
    A 25006 raised by a pipeline the block joined (the caller's) is raised at the caller's Sync, outside this block,
    unmarked: a read-only database's 503, the answer that is retried."""
    import psycopg
    try:
        yield
    except psycopg.errors.ReadOnlySqlTransaction as e:
        setattr(e, _WRITE_ON, conn)
        raise


def _send_prelude(conn, armed_with) -> None:
    """The prelude on a plain cursor (the guard's own would send it again), never prepared, in the caller's pipeline
    or as a statement of its own."""
    import psycopg
    psycopg.Cursor(conn).execute(armed_with[0], armed_with[1], prepare=False)


@contextmanager
def _pipelined(conn):
    """A pipeline, ending with one Sync, unless `conn` is in one already: then the statements join it (a nested
    pipeline would send a Sync on entering and another on leaving, ending the caller's implicit transaction early)."""
    import psycopg
    if conn.info.pipeline_status != psycopg.pq.PipelineStatus.OFF:
        yield
        return
    with conn.pipeline():
        yield


@contextmanager
def _own_transaction(conn, armed_with):
    """For what can't run in a pipeline (`copy`, `stream`) on an armed connection: a transaction of its own unless it's
    in one, with the prelude first."""
    import psycopg
    if conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE:
        with conn.transaction():
            _send_prelude(conn, armed_with)
            yield
    else:
        _send_prelude(conn, armed_with)
        yield


def savepoint(conn):
    """For a read that may fail on a missing table without aborting the caller's transaction: a savepoint inside one;
    nothing on an autocommit connection outside one, where a failed statement aborts nothing and a savepoint would be a
    BEGIN and a COMMIT, two round trips more on every pooled search (M6-34)."""
    import contextlib

    import psycopg
    if conn.autocommit and conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE:
        return contextlib.nullcontext()
    return conn.transaction()


# M6-34 (b): psycopg's prepared statements kept behind a transaction pooler that tracks them (PgBouncer 1.22 or later
# with `max_prepared_statements` above 0; RECEIPTDB_POOLER_PREPARED=on). A pooler that doesn't fails an EXECUTE with
# 26000 (the backend never saw the PREPARE) or a PREPARE with 42P05 (a name another client used on that backend):
# then prepares go off for the process, logged once, on each connection as the pool hands it out, takes it back or
# opens it; a statement on an armed connection (read-only by construction, outside a transaction) is sent again once,
# unprepared; any other request that hit it fails, once per connection at most.
#
# psycopg names a connection's statements `_pg3_0`, `_pg3_1`... from zero, so on a pooler that doesn't rename them
# every connection's `_pg3_3` is a different statement, and a Bind that lands on another client's backend can run that
# client's statement with this one's parameters, no error raised (Fable's read of #246). Each connection of the
# server's pool under RECEIPTDB_POOLER=transaction with RECEIPTDB_POOLER_PREPARED=on starts its names at a random 63-bit
# offset instead (`unique_names`, `ReconnectingPool(unique_names=True)`): a misrouted name is then one the backend never
# saw, 26000, which the fallback above catches. A tracking PgBouncer renames them anyway (`PGBOUNCER_n`). Only there: a
# direct or session-pooled connection owns its backend, so its names can't meet another client's, and the default
# path never touches psycopg's private counter.
#
# Only a statement that asks is prepared there (`prepare=True`: the indexed search's, `Ledger._ann_rows`). psycopg's
# own rule, any statement from its fifth run on a connection, is switched off by a threshold no count reaches
# (`PREPARE_ON_REQUEST`; None would refuse `prepare=True` as well). PgBouncer 1.24.1 sends a named statement's Bind
# to the backend in a write of its own (`handle_bind_command` queues the renamed header apart from what it forwards,
# src/prepare.c), so each prepared statement costs its one thread a system call more, and that thread is what caps
# writes through it. Measured 2026-12-01: a one-chunk write prepared three statements and PgBouncer made 17.4 sends
# per transaction against 14.3 (strace), and three CCX53s served 4,377 write requests/s against 4,610 with nothing
# prepared, while the database saved nothing it noticed (2.5 core-ms a request either way). The search pays the same
# send for one statement and is repaid by its planning (1.15 ms a search).
PREPARE_ON_REQUEST = 2**31 - 1
PREPARE_ERRORS = frozenset({"26000", "42P05"})
_prepares_off = threading.Event()
_prepares_off_lock = threading.Lock()


def unique_names(conn) -> None:
    """Start `conn`'s prepared-statement names at a random offset (psycopg's `PrepareManager._prepared_idx`, private:
    `tests/test_pooled_prepared.py` pins it)."""
    import secrets
    conn._prepared._prepared_idx = secrets.randbits(63)


def prepares_off() -> bool:
    return _prepares_off.is_set()


def prepare_failed(conn, exc: BaseException) -> bool:
    """Whether `exc` is the pooler losing a prepared statement: if so, prepares go off for the process and on `conn`."""
    if getattr(getattr(exc, "diag", None), "sqlstate", None) not in PREPARE_ERRORS \
            and getattr(exc, "sqlstate", None) not in PREPARE_ERRORS:
        return False
    with _prepares_off_lock:
        first = not _prepares_off.is_set()
        _prepares_off.set()
    if first:
        log.warning("the connection pooler lost a prepared statement (%s): prepared statements are off in this process; "
                    "set max_prepared_statements above 0 on PgBouncer 1.22 or later, or RECEIPTDB_POOLER_PREPARED=off "
                    "(docs/ops/postgres.md)", getattr(exc, "sqlstate", None))
    conn.prepare_threshold = None
    return True


# GK-1: a statement psycopg has prepared on a connection (any statement from its sixth run on a direct or session-pooled
# connection) keeps its result type. When a migration adds a column to a table a prepared statement reads with `*`, every
# later run of it fails with 0A000 "cached plan must not change result type", and psycopg keeps the statement, so it
# fails on that connection for as long as the connection lives: an old replica in a rolling upgrade answered 500 to most
# requests. The statements name their columns (`receiptdb.columns`); for anything else, that error (only that one: the
# other 0A000s are features Postgres doesn't have, and fail again) drops the connection's prepared statements (psycopg's
# cache now, the server's DEALLOCATE ALL with its next statement), logged once per connection, and a statement that hit
# it outside a transaction and a pipeline is sent again, once: the error is raised when the statement is bound, before
# it runs, so a write is as safe to send again as a read. Inside a transaction the error has aborted it and the caller's
# error stands. psycopg raises every 0A000 as FeatureNotSupported, so this one is told apart by the function that
# raised it, which `lc_messages` doesn't translate (plancache.c's RevalidateCachedQuery: German servers say "gecachter
# Plan darf den Ergebnistyp nicht ändern"), and by its English text where a server doesn't report the function.
STALE_PLAN = "0A000"
STALE_PLAN_SOURCE = "RevalidateCachedQuery"
STALE_PLAN_TEXT = "cached plan must not change result type"
_stale_logged: "weakref.WeakSet" = weakref.WeakSet()


def is_stale_plan(exc: BaseException) -> bool:
    """Whether `exc` is Postgres refusing a prepared statement whose result type changed under it (GK-1)."""
    if getattr(exc, "_receiptdb_stale_plan", False):
        return True
    diag = getattr(exc, "diag", None)
    state = getattr(diag, "sqlstate", None) or getattr(exc, "sqlstate", None)
    return state == STALE_PLAN and (getattr(diag, "source_function", None) == STALE_PLAN_SOURCE
                                    or STALE_PLAN_TEXT in str(exc))


def stale_plan(conn, exc: BaseException, retried: bool | None) -> bool:
    """Whether `exc` is a stale prepared plan (`is_stale_plan`): if so, `conn`'s prepared statements are dropped, and
    the first one on the connection is logged, saying whether the statement is `retried` (sent again here) or not (the
    caller's transaction must be). `retried=None` drops and logs nothing: a pipeline's owner decides (the guard,
    `Ledger._ann_rows`), and calls this again with the same exception."""
    if not is_stale_plan(exc):
        return False
    if not getattr(exc, "_receiptdb_stale_plan", False):
        exc._receiptdb_stale_plan = True
        prepared = getattr(conn, "_prepared", None)
        if prepared is not None:
            prepared.clear()  # psycopg's cache, and DEALLOCATE ALL queued for the connection's next statement
    if retried is not None and conn not in _stale_logged:
        _stale_logged.add(conn)
        log.warning("a prepared statement's result type changed under it (a migration altered a table it reads): this "
                    "connection's prepared statements are %s (%s %s)",
                    "dropped and the statement sent again" if retried
                    else "cleared; the transaction must be retried", STALE_PLAN, str(exc).strip().splitlines()[0] if str(exc).strip() else STALE_PLAN_TEXT)
    return True


def _idle(conn) -> bool:
    import psycopg
    return (conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
            and conn.info.pipeline_status == psycopg.pq.PipelineStatus.OFF)


@functools.cache
def replan_cursor_class():
    """The cursor of every connection `connect`, `ReconnectingPool` and `Ledger.connect` make (the guard and tracing's
    cursors sit over it): a statement that meets a stale prepared plan outside a transaction and a pipeline is sent
    again, once, after the connection's prepared statements are dropped (GK-1, `stale_plan`). In a pipeline the
    statements are dropped and the pipeline's owner decides."""
    import psycopg

    class ReplanCursor(psycopg.Cursor):
        _receiptdb_replan = True

        def execute(self, query, params=None, **kw):
            idle = _idle(self._conn)
            pipelined = self._conn.info.pipeline_status != psycopg.pq.PipelineStatus.OFF
            try:
                return super().execute(query, params, **kw)
            except psycopg.Error as exc:
                retry = idle and _idle(self._conn)
                if not stale_plan(self._conn, exc, None if pipelined else retry) or not retry:
                    raise
            return super().execute(query, params, **kw)

        def executemany(self, query, params_seq, **kw):  # dropped, not sent again: some of the batch may have run
            try:
                return super().executemany(query, params_seq, **kw)
            except psycopg.Error as exc:
                stale_plan(self._conn, exc, False)
                raise

    return ReplanCursor


def guard_cursor_class(base=None):
    """The guard under RECEIPTDB_POOLER=transaction: `base` (psycopg's Cursor; tracing's sits over the guard,
    `pool_cursor_class`) that sends an armed connection's prelude with every statement. On a connection not armed it
    is `base` (`replan_cursor_class` unless given)."""
    import psycopg
    base = base or replan_cursor_class()

    class GuardCursor(base):
        _receiptdb_guard = True

        def execute(self, query, params=None, **kw):
            armed_with = armed(self._conn)
            if armed_with is None:
                try:
                    return super().execute(query, params, **kw)
                except psycopg.Error as exc:  # any route's statement: prepares off from now (M6-34 (b)); it fails
                    prepare_failed(self._conn, exc)
                    raise
            # Sent again only from outside a transaction and a caller's pipeline: inside one, the error aborted it.
            nested = (self._conn.info.pipeline_status != psycopg.pq.PipelineStatus.OFF
                      or self._conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE)
            try:
                with _marked(self._conn), _pipelined(self._conn):
                    _send_prelude(self._conn, armed_with)
                    super().execute(query, params, **kw)
            except psycopg.Error as exc:  # the pooler lost a prepare (M6-34 (b)), or a plan went stale (GK-1): once more, unprepared
                # Tested first, nested or not, so prepares go off (or are dropped) here too: the error has aborted the
                # caller's transaction or pipeline, and this connection must not fail the same way again.
                lost = prepare_failed(self._conn, exc)
                stale = stale_plan(self._conn, exc, retried=not nested)
                if nested or not (lost or stale):
                    raise
                with _marked(self._conn), _pipelined(self._conn):
                    _send_prelude(self._conn, armed_with)
                    super().execute(query, params, **{**kw, "prepare": False})
            return self

        def executemany(self, query, params_seq, **kw):
            armed_with = armed(self._conn)
            if armed_with is None:
                return super().executemany(query, params_seq, **kw)
            with _marked(self._conn), _pipelined(self._conn):  # psycopg's executemany rides the pipeline it finds
                _send_prelude(self._conn, armed_with)
                return super().executemany(query, params_seq, **kw)

        def stream(self, query, params=None, **kw):
            armed_with = armed(self._conn)
            if armed_with is None:
                yield from super().stream(query, params, **kw)
                return
            with _marked(self._conn), _own_transaction(self._conn, armed_with):
                yield from super().stream(query, params, **kw)

        @contextmanager
        def copy(self, statement, params=None, **kw):
            armed_with = armed(self._conn)
            if armed_with is None:
                with super().copy(statement, params, **kw) as copy:
                    yield copy
                return
            with _marked(self._conn), _own_transaction(self._conn, armed_with), \
                    super().copy(statement, params, **kw) as copy:
                yield copy

    GuardCursor.__name__ = GuardCursor.__qualname__ = "Guard" + base.__name__
    return GuardCursor


def pool_cursor_class(traced: bool):
    """The server pool's `cursor_factory` under RECEIPTDB_POOLER=transaction: the guard, with tracing's cursor over it
    when tracing is on (the span then holds the pipeline's round trip; the prelude has no span of its own)."""
    if not traced:
        return guard_cursor_class()
    from . import tracing
    return tracing.traced_cursor_class(guard_cursor_class())


@functools.cache
def _guard_server_cursor_class():
    import psycopg

    class GuardServerCursor(psycopg.ServerCursor):
        """A named (server-side) cursor, refused on an armed connection: its DECLARE and each FETCH would be statements
        of their own, and a cursor outlives the statement that declared it."""
        _receiptdb_guard = True

        def execute(self, query, params=None, **kw):
            if armed(self._conn) is not None:
                raise psycopg.ProgrammingError("a server-side cursor can't be used on a search route's connection "
                                               "under RECEIPTDB_POOLER=transaction (M6-34)")
            return super().execute(query, params, **kw)

    return GuardServerCursor


def install_guard(conn) -> None:
    """The pool's `configure`, under RECEIPTDB_POOLER=transaction: the guard's server-side cursor (psycopg's `connect`
    takes no `server_cursor_factory`); the client cursor comes with the pool's kwargs."""
    conn.server_cursor_factory = _guard_server_cursor_class()


# The pools (the server's and Enterprise's key store, M5-50). psycopg_pool is the `server` extra's, so these are defined
# only where it is installed.
CONNECT_TIMEOUT = 5  # seconds a connection attempt waits, unless the DSN says otherwise (_CONNECT_DEFAULTS)
CONNECT_ERRORS_EVERY = 60.0  # seconds between psycopg_pool's "error connecting" lines while the database stays away

log = logging.getLogger("receiptdb.pooling")
# Bound at import, as psycopg_pool binds its own: the deadline a checkout gets is psycopg_pool's, and a test that patches
# `time.monotonic` (ee/tests/test_sso.py moves the clock a minute on) mustn't move it.
_monotonic = time.monotonic


# What every connection gets unless its DSN (or, for `connect`, a keyword argument) says otherwise (M5-10):
# - connect_timeout: without it libpq waits for the operating system's TCP timeout (about two minutes) on an address that
#   drops packets (an old primary after a failover, a VIP not yet moved).
# - target_session_attrs=read-write: libpq refuses a server in recovery or read-only (a standby, a demoted primary that a
#   stale VIP or DNS name still points at) and, given several hosts (`host=a,b`), tries the next. A refused connection is
#   a failed attempt the pools retry on ReconnectBackoff, so the API opens no connection to a standby and serves again
#   once the name reaches the new primary. Behind a pooler a client connection outlives its backends, so a pooler that
#   reconnects to a demoted node goes unseen until a write fails (25006) or `/ready` sees it; both then drain the pool
#   (server.py, `read_only`), and the new connections are refused here. libpq's connect-time check runs under
#   connect_timeout: behind PgBouncer it is a query, which waits for a server connection like any other. libpq reads
#   the server's `in_hot_standby` and `default_transaction_read_only` at startup, or (a server before 14, or PgBouncer,
#   which doesn't pass them on) asks `SHOW transaction_read_only`: one round trip per new connection, none per request.
# - keepalives (KEEPALIVES): on every connection, the pools' too, so a host that dies while a request waits on a
#   statement it acknowledged (nothing in flight) is noticed in 2 minutes, not the OS's 2 hours.
# - tcp_user_timeout: keepalives notice a lost peer while nothing is in flight; a statement sent to a host that stopped
#   answering (an old primary cut off mid-request) waits on TCP retransmission instead, about 15 minutes on Linux. With
#   TCP_USER_TIMEOUT set, Linux also ends an idle connection by it rather than by the keepalive count, so it is the
#   keepalives' own span, from the values in effect (a DSN's own `keepalives_*` included; 60 + 10 x 6 s = 2 minutes by
#   default): idle connections are noticed as the keepalives say, and data in flight is bounded by the same span. A slow query with nothing in flight is unaffected; a stalled receiver counts (a COPY
#   whose backend stops reading for 2 minutes is cut: every COPY today feeds a session's own staging table). libpq
#   ignores it where the OS lacks TCP_USER_TIMEOUT (macOS) and on Unix sockets. Behind PgBouncer it covers the leg to
#   PgBouncer only.
_CONNECT_DEFAULTS = (("connect_timeout", str(CONNECT_TIMEOUT)), ("target_session_attrs", "read-write"),
                     *((f"keepalives_{n}", str(v)) for n, v in KEEPALIVES))


def connect_defaults(given: dict) -> dict:
    """The connection parameters `given` (a conninfo's, with any keyword arguments over it) doesn't set: _CONNECT_DEFAULTS
    and ``tcp_user_timeout``, the span of the keepalives in effect."""
    missing = {k: v for k, v in _CONNECT_DEFAULTS if k not in given}
    if "tcp_user_timeout" not in given:
        k = {n: int(given.get(f"keepalives_{n}", v)) for n, v in KEEPALIVES}
        missing["tcp_user_timeout"] = str(1000 * (k["idle"] + k["interval"] * k["count"]))
    return missing


def with_connect_defaults(conninfo: str) -> str:
    """`conninfo` with `connect_defaults` for each parameter it doesn't set."""
    from psycopg.conninfo import conninfo_to_dict, make_conninfo
    missing = connect_defaults(conninfo_to_dict(conninfo))
    return make_conninfo(conninfo, **missing) if missing else conninfo


def refuses_standby(conninfo: str) -> bool:
    """Whether connections made with `conninfo` (after `with_connect_defaults`) refuse a standby: draining a pool whose
    new connections would reach the same read-only server only churns it."""
    from psycopg.conninfo import conninfo_to_dict
    return conninfo_to_dict(with_connect_defaults(conninfo)).get("target_session_attrs") in ("read-write", "primary")


class ConnectErrorThrottle(logging.Filter):
    """On the ``psycopg.pool`` logger: its "error connecting in" WARNING, one for each failed attempt (about one a
    second per pool slot during an outage, with ReconnectBackoff), passes once, then once every CONNECT_ERRORS_EVERY
    seconds with the count it held back; the first after a connection succeeds passes again. Other lines untouched."""

    PREFIX = "error connecting in"

    def __init__(self):
        super().__init__()
        self._lock = threading.Lock()
        self._last: float | None = None
        self._held = 0

    def filter(self, record: logging.LogRecord) -> bool:
        if not str(record.msg).startswith(self.PREFIX):
            return True
        now = _monotonic()
        with self._lock:
            if self._last is not None and now - self._last < CONNECT_ERRORS_EVERY:
                self._held += 1
                return False
            held, since, self._held, self._last = self._held, self._last, 0, now
        if held:
            record.msg = f"{record.msg} (and {held} more like it in the last {now - since:.0f} s)"
        return True

    def connected(self) -> None:
        with self._lock:
            held, self._held, self._last = self._held, 0, None
        if held:
            log.warning("a pool connected again (%d more connection errors held back since the last logged)", held)


CONNECT_ERRORS = ConnectErrorThrottle()

try:
    from psycopg_pool import ConnectionPool as _ConnectionPool
    from psycopg_pool.base import AttemptWithBackoff as _AttemptWithBackoff
except ImportError:  # the core package without the server extra: no pools
    _ConnectionPool = None

if _ConnectionPool is not None:
    class ReconnectBackoff(_AttemptWithBackoff):
        """How long a pool waits between attempts to reach the database: 0.1 s, doubling, then about 1 s (each within
        10%), never past the give-up time, so it serves again within about a second of the database accepting
        connections (M5-50). psycopg_pool's own waits 1 s doubling to minutes and has no setting: after a 20 s outage a
        replica answered 503 for another 6 to 12 s. A second between attempts costs a down database one refused
        connection a second per pool slot (RECEIPTDB_POOL_SIZE, 10 by default) per replica; the jitter keeps the slots
        and replicas from arriving together when it comes back."""

        INITIAL_DELAY = 0.1
        MAX_DELAY = 1.0

        def update_delay(self, now: float) -> None:
            if self.delay == 0.0:
                self.give_up_at = now + self.timeout
                self.delay = self._jittered(self.INITIAL_DELAY)
            else:
                self.delay *= self.DELAY_BACKOFF
            if self.delay > self.MAX_DELAY:  # the ceiling first, jittered, then never past the give-up time
                self.delay = self._jittered(self.MAX_DELAY)
            self.delay = min(self.delay, max(0.0, self.give_up_at - now))

        def _jittered(self, value: float) -> float:
            return value * random.uniform(1 - self.DELAY_JITTER, 1 + self.DELAY_JITTER)

    class ReconnectingPool(_ConnectionPool):
        """The pool the server and the key store use (M5-50): each connection stamped with the time it came back
        (`check_idle` reads it, M5-39), connection attempts on ReconnectBackoff, with _CONNECT_DEFAULTS (a primary, within CONNECT_TIMEOUT), and a slot
        psycopg_pool gives up logged and reopened.

        Stamped in `putconn`, not by a `reset` callback: with one, psycopg_pool hands every return to its worker thread
        (`_putconn` queues a `ReturnConnection` task), so a connection the request has finished with isn't back in the
        pool until a worker gets to it, behind any connection being opened, and a waiting request can't have it (FB-11's
        test saw one of two connections still out during the model call).

        psycopg_pool takes its backoff from a module-level class and has no setting, so the two private methods that
        start one (a connection attempt; a checkout retrying after a failed check) are replaced here, written against
        psycopg_pool 3.3.3: `tests/test_reconnect.py` pins their source by hash, so an upgrade that changes them fails
        there. A slot psycopg_pool gives up after `reconnect_timeout` (300 s) of failed attempts is logged at WARNING
        and, while the pool is below its minimum, opened again at once, so it never sits empty waiting for a request."""

        def __init__(self, *args, unique_names: bool = False, **kwargs):
            # unique_names: each connection's prepared-statement names from a random offset (M6-34 (b): only behind a
            # transaction pooler with RECEIPTDB_POOLER_PREPARED=on; `unique_names` above)
            self._unique_names = unique_names
            kwargs.setdefault("reconnect_failed", _reconnect_failed)
            kwargs["kwargs"] = {"cursor_factory": replan_cursor_class(), **(kwargs.get("kwargs") or {})}  # GK-1
            super().__init__(*args, **kwargs)
            _install_throttle()

        def putconn(self, conn) -> None:
            if _prepares_off.is_set():  # M6-34 (b): the pooler lost a prepare; none on this connection from now
                conn.prepare_threshold = None
            disarm(conn)  # `scoped` disarms it; a connection returned some other way never goes back armed (M6-34)
            stamp_return(conn)
            super().putconn(conn)

        def _resolve_conninfo(self) -> str:
            return with_connect_defaults(super()._resolve_conninfo())

        def _connect(self, timeout: float | None = None):
            conn = super()._connect(timeout)
            if _prepares_off.is_set():
                conn.prepare_threshold = None
            elif self._unique_names and conn.prepare_threshold is not None:
                unique_names(conn)
            CONNECT_ERRORS.connected()
            return conn

        def _add_connection(self, attempt, growing: bool = False) -> None:
            super()._add_connection(attempt or ReconnectBackoff(timeout=self.reconnect_timeout), growing=growing)

        def _getconn_with_check_loop(self, deadline: float):
            # Adapted from psycopg_pool 3.3.3's loop. A connection that fails its check is discarded (and replaced in
            # the background); while the pool holds others, the next is tried at once, up to max_size in a row: after an
            # outage every idle one fails, and waiting between them made recovery grow with the pool (FW-1's review: 10
            # dead idle connections cost about 6.5 s). Only an empty pool waits, on ReconnectBackoff, from the first
            # failure (upstream's first retry has no wait, then 1 s, 2 s, 4 s).
            from psycopg_pool import PoolTimeout
            attempt, tried = None, 0
            while True:
                conn = self._getconn_unchecked(deadline - _monotonic())
                try:
                    self._check_connection(conn)
                except Exception:
                    self._putconn(conn, from_getconn=True)
                except BaseException:
                    self._putconn(conn, from_getconn=True)
                    raise
                else:
                    if _prepares_off.is_set():  # M6-34 (b): an idle connection when it tripped, handed out now
                        conn.prepare_threshold = None
                    return conn
                tried += 1
                if self._pool and tried < self.max_size:  # unlocked: a hint; the next checkout takes the lock
                    continue
                now = _monotonic()
                if attempt is None:
                    attempt = ReconnectBackoff(timeout=deadline - now)
                attempt.update_delay(now)
                if attempt.time_to_give_up(now):
                    raise PoolTimeout()
                time.sleep(attempt.delay)

    def _reconnect_failed(pool) -> None:
        """psycopg_pool's `reconnect_failed`: a slot's attempts have failed for `reconnect_timeout` and it has given the
        slot up, which it doesn't log. Say so, and open the slot again while the pool is below its minimum."""
        from psycopg_pool.pool import AddConnection
        with pool._lock:
            reopen = pool._nconns < pool.min_size
            if reopen:
                pool._nconns += 1
        log.warning("the database has been unreachable for %.0f s: the pool gave up a connection attempt; %s",
                    pool.reconnect_timeout, "it keeps trying" if reopen else "it reconnects on the next request")
        if reopen:
            pool.run_task(AddConnection(pool))


def _install_throttle() -> None:
    logger = logging.getLogger("psycopg.pool")
    if CONNECT_ERRORS not in logger.filters:
        logger.addFilter(CONNECT_ERRORS)


def _unanswered_class():
    import psycopg

    class DatabaseUnanswered(psycopg.OperationalError, Unanswered):
        """The database didn't answer within a `socket_deadline`: an OperationalError with no SQLSTATE, so the API's
        handler answers 503 (unavailable) and a pool discards the connection."""
    return DatabaseUnanswered


DatabaseUnanswered = _unanswered_class()
