"""Shared test helpers, so a test named for a guarantee checks all of it (audit F-29)."""

import itertools
import os
import re
import time

import psycopg
from psycopg import sql
from psycopg._queries import PostgresQuery
from psycopg.adapt import Transformer

from receiptdb.ledger import DEFAULT_DSN

# The database the suite runs against: the configured one, not the registry's default (FJ-7: a fixture on the default
# put its tenants in another database than the app under test read, whenever the two differed).
DSN = os.environ.get("RECEIPTDB_DSN") or DEFAULT_DSN
# Its direct connection, for session state and for whatever sits behind the suite's PgBouncer: the same database
DIRECT_DSN = os.environ.get("RECEIPTDB_DIRECT_DSN") or DSN



def new_incarnation(conn) -> None:
    """What a crash restart, a promotion or a physical restore does to a ledger's unlogged state, for the parts that
    tell a new incarnation: the deployment's marker emptied (`incarnation`, migration 0032: the rebuild of sealed
    vectors) and the change feed's `feed_floor` and `feed_start` back to never-called (0033, 0036: the feed's fork).
    `conn` is a connection or a Ledger, on the ledger's schema."""
    conn = getattr(conn, "conn", conn)
    conn.execute("TRUNCATE incarnation")
    conn.execute("SELECT setval('feed_floor', 0, false), setval('feed_start', 0, false)")


def lose_events(conn, where: str, params: tuple = ()) -> None:
    """The events a physical restore takes back, deleted as the restore leaves the feed: `feed_top` (migration 0037, the
    highest position ever deleted, which a DELETE's trigger writes) as it was before, since a restore takes `settings`
    back with `events`. `where` is the DELETE's condition. `conn` as `new_incarnation`'s."""
    conn = getattr(conn, "conn", conn)
    with conn.transaction():
        top = conn.execute("SELECT value FROM settings WHERE key = 'feed_top'").fetchone()
        conn.execute(f"DELETE FROM events WHERE {where}", params)
        conn.execute("DELETE FROM settings WHERE key = 'feed_top'")
        if top is not None:
            conn.execute("INSERT INTO settings (key, value) VALUES ('feed_top', %s)", (top["value"],))


def postgres_started(conn) -> None:
    """What a PostgreSQL start with the unlogged state kept does to a ledger's feed (a clean restart, or a copy of a
    cleanly stopped data directory put in place): the incarnation marker and `feed_floor` as they were, and `feed_start`
    (migration 0036) naming a start that isn't this server's. `conn` as `new_incarnation`'s."""
    conn = getattr(conn, "conn", conn)
    conn.execute("SELECT setval('feed_start', (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint - 1)")


def days_ago(led, days: int) -> str:
    """The UTC date `days` before the database's now(), as 'YYYY-MM-DD': a cutoff that keeps its place among rows aged
    with `now() - interval '...'`, whatever today is. A fixed date doesn't: the archive tests aged their events 400 days
    and cut at fixed dates, which the clock overtook (2025-10-01 on 2026-11-05). Truncation to the date moves it at
    most a day earlier, so keep a margin of more than a day either side."""
    return led.conn.execute("SELECT to_char((now() - make_interval(days => %s)) AT TIME ZONE 'UTC', 'YYYY-MM-DD') AS d",
                            (days,)).fetchone()["d"]

def schema_text(led) -> dict[str, str]:
    """Every row of every table in the ledger's schema, as text: for checking what erasure leaves."""
    schema = led.conn.execute("SELECT current_schema() AS s").fetchone()["s"]
    tables = [r["t"] for r in led.conn.execute(
        "SELECT table_name AS t FROM information_schema.tables WHERE table_schema = %s AND table_type = 'BASE TABLE'",
        (schema,))]
    return {t: " ".join(str(r) for r in led.conn.execute(sql.SQL("SELECT * FROM {}").format(sql.Identifier(t))))
            for t in tables}


def tables_containing(led, *needles: str) -> dict[str, list[str]]:
    """Which tables still contain any of `needles` (case-insensitive): {} when none do."""
    found = {}
    for table, text in schema_text(led).items():
        hits = [n for n in needles if n.lower() in text.lower()]
        if hits:
            found[table] = hits
    return found


def table_contents(led) -> dict[str, list[str]]:
    """Every table's rows, sorted: compare before and after to show an operation changed nothing."""
    schema = led.conn.execute("SELECT current_schema() AS s").fetchone()["s"]
    tables = [r["t"] for r in led.conn.execute(
        "SELECT table_name AS t FROM information_schema.tables WHERE table_schema = %s AND table_type = 'BASE TABLE'",
        (schema,))]
    return {t: sorted(str(r) for r in led.conn.execute(sql.SQL("SELECT * FROM {}").format(sql.Identifier(t)))) for t in tables}


def gin_pending_pages(led, index: str = "records_acl_principals_idx") -> int:
    """Pages in a GIN index's pending list, read without changing it (`pgstattuple`'s `pgstatginindex`;
    `gin_clean_pending_list` would merge the list, and a rollback doesn't undo index pages). Skips the test
    when the extension can't be created."""
    import psycopg
    import pytest
    try:
        with led.conn.transaction():
            led.conn.execute("CREATE EXTENSION IF NOT EXISTS pgstattuple SCHEMA public")
    except psycopg.Error as e:
        pytest.skip(f"pgstattuple unavailable: {e}")
    return led.conn.execute("SELECT pending_pages FROM public.pgstatginindex(%s::regclass)", (index,)).fetchone()["pending_pages"]


def settle(led, timeout: float = 10.0) -> None:
    """Wait until the change feed can show every event written so far.

    The feed holds an event back while any transaction that could still write an earlier one is open,
    including another test's. Call this before reading `events()` so a test sees what it wrote.
    """
    last = led.conn.execute("SELECT max(txid)::text AS t FROM events").fetchone()["t"]
    if last is None:
        return
    deadline = time.monotonic() + timeout
    while not led.conn.execute("SELECT pg_snapshot_xmin(pg_current_snapshot()) > %s::xid8 AS ok", (last,)).fetchone()["ok"]:
        if time.monotonic() > deadline:
            raise TimeoutError(f"the change feed didn't catch up within {timeout}s: a transaction is still open")
        time.sleep(0.02)


_LEAK = re.compile(r'traceback \(most recent call last\)|file "/[^"]+\.py"|psycopg\.(errors|operationalerror|'
                                 r'programmingerror|dataerror|integrityerror|databaseerror|interfaceerror)', re.I)


def unavailable(row: dict) -> str | None:
    """Which marker `Ledger._open` gave for a read's record that can't be opened now, by its `unavailable` reason,
    asserting the read kept the row with `payload` None (M5-56); None when it was opened."""
    from receiptdb.ledger import UNOPENED_REASONS
    if "unavailable" not in row:
        return None
    assert row["payload"] is None, row["payload"]
    return {why: marker for marker, why in UNOPENED_REASONS.items()}[row["unavailable"]]


def leaks_internals(text: str) -> bool:
    """Whether an error response exposes internals: a traceback, a source path or a database error class.
    Matching the bare word "psycopg" isn't enough: a fuzzer can send it as an ID, and it comes back
    echoed in "not found" errors, which is correct."""
    return bool(_LEAK.search(text))


class RoundTrips:
    """Counts database round trips made through psycopg while `on`: cursor executes, COPY blocks and
    transaction begin/end (each a round trip), except that every execute inside one pipeline block counts
    as a single round trip (one Sync). Also records the SQL texts, to flag statements repeated per item. The server's
    incarnation watch (M5-10) is a background read every few seconds, not a request's: its thread isn't counted, nor
    the Enterprise chainer's (its pass, every second, on its own connection: GH-1), nor the metrics sampler's (GH-4 4a),
    on its timer for two hours after a start."""

    IGNORED_THREADS = ("incarnation-watch", "audit-chainer", "receiptdb-metrics-sampler")

    def __init__(self):
        import collections
        self.on = False
        self.sql = collections.Counter()
        self.tx = self.copy = self.pipelines = 0
        self._in_pipeline = 0

    def counting(self) -> bool:
        import threading
        return self.on and threading.current_thread().name not in self.IGNORED_THREADS

    def install(self):
        import re

        import psycopg
        c = self
        orig_exec, orig_copy = psycopg.Cursor.execute, psycopg.Cursor.copy
        orig_enter = psycopg.Transaction.__enter__
        orig_pipeline = psycopg.Connection.pipeline

        def execute(self, query, params=None, **kw):
            if c.counting():
                text = query.as_string(self.connection) if hasattr(query, "as_string") else str(query)
                key = re.sub(r"\s+", " ", text).strip()[:100]
                c.sql[key] += 0 if c._in_pipeline else 1
            return orig_exec(self, query, params, **kw)

        def copy(self, statement, *a, **kw):
            if c.counting():
                c.copy += 1
            return orig_copy(self, statement, *a, **kw)

        def enter(self):
            if c.counting():
                c.tx += 1
            return orig_enter(self)

        def pipeline(self):
            import contextlib

            @contextlib.contextmanager
            def counted():
                if c.counting():
                    c.pipelines += 1
                c._in_pipeline += 1
                try:
                    with orig_pipeline(self) as p:
                        yield p
                finally:
                    c._in_pipeline -= 1
            return counted()

        psycopg.Cursor.execute, psycopg.Cursor.copy = execute, copy
        psycopg.Transaction.__enter__, psycopg.Connection.pipeline = enter, pipeline
        return self

    def measure(self, fn):
        """Run `fn`: its result, its round trips, and the statements it ran more than 3 times (N+1)."""
        self.sql.clear()
        self.tx = self.copy = self.pipelines = 0
        self.on = True
        try:
            r = fn()
        finally:
            self.on = False
        return r, sum(self.sql.values()) + self.copy + self.pipelines + 2 * self.tx, \
            [(n, s) for s, n in self.sql.items() if n > 3]


def wait_for(check, what: str = "the condition", timeout: float = 10.0, interval: float = 0.05):
    """Poll `check()` until it returns something truthy (returned), or fail after `timeout` seconds naming `what`.

    The one way a test reads what a thread, a poller or a pooler produced after the test acted: a one-shot read
    after a background thread passes where the thread is quick and fails on a slow runner (M4-22, the process audit's
    five cases). A deadline belongs to the wait, never to a `sleep` that hopes."""
    deadline = time.monotonic() + timeout
    while True:
        got = check()
        if got:
            return got
        assert time.monotonic() < deadline, f"timed out after {timeout} s waiting for {what}"
        time.sleep(interval)


def stop_incarnation_watch(app) -> None:
    """Stop the server's incarnation watch (M5-10), the tick in progress let finish: it reads through the server's pool
    at the start and every RECEIPTDB_INCARNATION_CHECK_SECONDS, so a test that counts the pool's checked-out
    connections would count the watch's beside its own whenever a tick lands in the window (a slow runner's start)."""
    watch = app.state.incarnation_watch
    watch.stop()
    watch._thread.join(timeout=60)  # stop() waits 5 s; a tick on a slow runner (each borrow waits up to 2 s) gets longer
    assert not watch._thread.is_alive(), "the incarnation watch's tick still running after 65 s"


def wait_until_blocked(observer, timeout: float = 10.0) -> None:
    """Wait until some backend in this database waits on a lock: an explicit barrier for a race test, instead of a
    sleep that hopes the other thread got there (roadmap M2-07). By the database, not by a backend's PID, which a
    transaction-mode pooler changes between transactions; the suite runs one test at a time. `observer` is a
    ledger whose connection is outside any transaction."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if observer.conn.execute("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
                                 "AND datname = current_database()) AS w").fetchone()["w"]:
            return
        time.sleep(0.01)
    raise AssertionError(f"no backend waited on a lock within {timeout} s")


# A fixed webhook signing secret in Standard Webhooks' form, for tests that verify what they receive.
WEBHOOK_SECRET = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"


def webhook(led, client=None, from_start: bool = False, url: str = "http://hooks.test/", secrets=(WEBHOOK_SECRET,), **kw):
    """The default schema's webhook endpoint for `led`'s schema, its cursor written as a server's start writes it
    (the feed's end, or its start), with no pause between the tries of a refused batch."""
    from receiptdb import webhooks
    webhooks.start_cursor(led, from_start=from_start)
    kw.setdefault("retry_pause", 0)
    return webhooks.Webhook(led.schema(), webhooks.Target(url, tuple(secrets), **({"ops": kw.pop("ops")} if "ops" in kw else {})),
                            client=client, **kw)


def deliver(hook, led):
    """One round now, whatever the endpoint's due time; the round's Result."""
    return hook.round(led.conn, force=True)


def drain(hook, led) -> int:
    """Rounds until one sends nothing; the events sent."""
    settle(led)
    sent = 0
    while (r := deliver(hook, led)).outcome == "sent":
        sent += r.sent
    return sent


class WireRelay:
    """A TCP relay in front of the database that counts wire round trips: client-to-server bursts that the server
    answered (M5-37, Fable's `wire.py`). A count of statements can't tell a pipeline's one flush from four; this
    can. `dsn()` is `DSN` pointed at the relay; read `trips` after a short settle, or use `measure`. The server's bytes
    are held `delay` seconds, so a pipeline's writes (psycopg flushes after each `execute`) always reach the relay before
    the first reply and count as one burst, however fast the server answers (Fable's diff read 2)."""

    CONNECT_TIMEOUT = 10  # seconds: the relay's own connect to the database, and the client's through it (`dsn`)

    def __init__(self, dsn: str = DSN, delay: float = 0.002):
        import socket
        import threading
        from psycopg.conninfo import conninfo_to_dict, make_conninfo
        self._parts = conninfo_to_dict(dsn)
        self._upstream = (self._parts.get("host") or "localhost", int(self._parts.get("port") or 5432))
        self.trips, self._last, self._delay = 0, None, delay
        self._lock = threading.Lock()
        self._srv = socket.socket()
        self._srv.bind(("127.0.0.1", 0))
        self._srv.listen(16)
        self._make = make_conninfo
        threading.Thread(target=self._accept, daemon=True).start()

    def dsn(self) -> str:
        return self._make(**{"connect_timeout": str(self.CONNECT_TIMEOUT), **self._parts, "host": "127.0.0.1",
                             "port": str(self._srv.getsockname()[1])})

    def _accept(self):
        import threading
        while True:
            try:
                client, _ = self._srv.accept()
            except OSError:
                return
            server = self._connect_upstream(client)
            if server is None:
                continue
            threading.Thread(target=self._pump, args=(client, server, "c2s"), daemon=True).start()
            threading.Thread(target=self._pump, args=(server, client, "s2c"), daemon=True).start()

    def _connect_upstream(self, client):
        """The relay's connection to the database for `client`, or None with `client` closed when there is no database
        to reach (the suite without services): the client then fails at once with an OperationalError, as it would
        against the database's own port. Left open, it waited for a reply for ever, since the relay had accepted it and
        libpq has no timeout of its own (the Community export's run, 2026-12-01). The connect is bounded; the sockets
        block again after, as a pump's `recv` must."""
        import socket
        try:
            server = socket.create_connection(self._upstream, timeout=self.CONNECT_TIMEOUT)
        except OSError:
            client.close()
            return None
        server.settimeout(None)
        return server

    def _pump(self, src, dst, direction):
        while True:
            try:
                data = src.recv(65536)
            except OSError:
                break
            if not data:
                break
            if direction == "s2c" and self._delay:
                time.sleep(self._delay)
            with self._lock:
                if direction == "c2s" and self._last != "c2s":
                    self.trips += 1
                self._last = direction
            try:
                dst.sendall(data)
            except OSError:
                break
        for s in (src, dst):
            try:
                s.close()
            except OSError:
                pass

    def measure(self, fn, n: int = 10) -> float:
        """Wire round trips per call of `fn`, over `n` calls after six to warm: psycopg prepares a statement on its
        fifth execution (`prepare_threshold`), a round trip of its own once."""
        for _ in range(6):
            fn()
        time.sleep(0.05)
        with self._lock:
            self.trips, self._last = 0, None
        for _ in range(n):
            fn()
        time.sleep(0.05)
        return self.trips / n

    def close(self):
        self._srv.close()


class StatementLog(WireRelay):
    """A relay that reads the protocol both ways (M6-34): each connection's statements as the server received them (the
    text and the parameters bound), cut where a Sync or a simple query ends a batch, and the transaction status the
    server answered each batch with (ReadyForQuery). `statements()` replays the transaction-local settings each
    connection's statements set, so a test asserts what every data statement ran with, from the wire, without
    trusting the client's account of it. No TLS or GSS (`dsn()` turns them off), no delay: it counts nothing."""

    SESSION = re.compile(r"^\s*(SET|RESET|SHOW)\b|^\s*$", re.I)
    SETTINGS = re.compile(r"^SELECT set_config\(\$\d+, \$\d+, true\)(, set_config\(\$\d+, \$\d+, true\))*$")

    def __init__(self, dsn: str = DSN):
        import threading
        self.conns: list[dict] = []
        self._seq = 0
        self._seq_lock = threading.Lock()
        super().__init__(dsn, delay=0)

    def dsn(self) -> str:
        return self._make(**{"connect_timeout": str(self.CONNECT_TIMEOUT), **self._parts, "host": "127.0.0.1",
                             "port": str(self._srv.getsockname()[1]), "sslmode": "disable", "gssencmode": "disable"})

    def stamp(self) -> int:
        """A point in time: `statements(since=...)` keeps what was sent after it."""
        with self._seq_lock:
            self._seq += 1
            return self._seq

    def _accept(self):
        import threading
        while True:
            try:
                client, _ = self._srv.accept()
            except OSError:
                return
            server = self._connect_upstream(client)
            if server is None:
                continue
            log = {"batches": [], "ready": [], "names": {}, "portals": {}, "current": []}
            self.conns.append(log)
            threading.Thread(target=self._read, args=(client, server, log, True), daemon=True).start()
            threading.Thread(target=self._read, args=(server, client, log, False), daemon=True).start()

    def _read(self, src, dst, log, frontend):
        import struct
        buf, started = b"", not frontend
        while True:
            try:
                data = src.recv(65536)
            except OSError:
                break
            if not data:
                break
            buf += data
            while True:
                if not started:
                    if len(buf) < 8:
                        break
                    n, code = struct.unpack("!ii", buf[:8])
                    assert code == 196608, f"not a v3 startup message ({code}): TLS or GSS slipped through"
                    if len(buf) < n:
                        break
                    buf, started = buf[n:], True
                    continue
                if len(buf) < 5:
                    break
                kind, n = buf[:1], struct.unpack("!i", buf[1:5])[0]
                if len(buf) < 1 + n:
                    break
                body, buf = buf[5:1 + n], buf[1 + n:]
                (self._frontend if frontend else self._backend)(log, kind, body)
            try:
                dst.sendall(data)
            except OSError:
                break
        for s in (src, dst):
            try:
                s.close()
            except OSError:
                pass

    @staticmethod
    def _cstr(body: bytes, at: int) -> tuple[str, int]:
        end = body.index(b"\0", at)
        return body[at:end].decode(), end + 1

    def _frontend(self, log, kind, body):
        import struct
        if kind == b"Q":
            text, _ = self._cstr(body, 0)
            log["batches"].append((self.stamp(), [(t.strip(), []) for t in text.split(";") if t.strip()] or [("", [])]))
        elif kind == b"P":
            name, at = self._cstr(body, 0)
            log["names"][name], _ = self._cstr(body, at)
        elif kind == b"B":
            portal, at = self._cstr(body, 0)
            name, at = self._cstr(body, at)
            (nf,) = struct.unpack("!h", body[at:at + 2]); at += 2
            formats = struct.unpack(f"!{nf}h", body[at:at + 2 * nf]); at += 2 * nf
            (np,) = struct.unpack("!h", body[at:at + 2]); at += 2
            params = []
            for i in range(np):
                (ln,) = struct.unpack("!i", body[at:at + 4]); at += 4
                raw = None if ln < 0 else body[at:at + ln]
                at += max(ln, 0)
                fmt = formats[0] if nf == 1 else formats[i] if nf else 0
                params.append(raw.decode() if raw is not None and fmt == 0 else raw)
            log["portals"][portal] = (log["names"].get(name, "?"), params)
        elif kind == b"E":
            portal, _ = self._cstr(body, 0)
            log["current"].append(log["portals"][portal])
        elif kind == b"S":
            log["batches"].append((self.stamp(), log["current"]))
            log["current"] = []

    def _backend(self, log, kind, body):
        if kind == b"Z":
            log["ready"].append(body[:1].decode())
        elif kind == b"E":
            fields = dict((f[:1], f[1:]) for f in body.split(b"\0") if f)
            log.setdefault("errors", []).append(fields.get(b"C", b"").decode())

    def statements(self, since: int = 0, settle: float = 2.0) -> list[dict]:
        """Every data statement sent after `since`, on every connection: {"sql", "params", "settings" (the
        transaction-local settings in force when it ran, replayed from the wire), "explicit" (inside BEGIN ... COMMIT)}.
        Not data: BEGIN, COMMIT, ROLLBACK, savepoints, session SET/RESET/SHOW, the pool's empty ping, and a statement of
        `set_config(name, value, true)` calls alone with every name and value bound (the guard's prelude, `scoped`'s
        settings), which is replayed instead."""
        deadline = time.monotonic() + settle
        # every batch answered; a connection that never got ready and sent nothing (refused at its start: the server's
        # read of PgBouncer's console, FZ-15) has none to wait for
        while any(len(c["ready"]) < len(c["batches"]) + 1 for c in self.conns if c["batches"] or c["ready"]):
            assert time.monotonic() < deadline, "the relay never saw the server answer every batch"
            time.sleep(0.01)
        out = []
        for log in self.conns:
            local: dict = {}
            saved: list = []
            explicit = False
            for (stamp, batch), ready in zip(log["batches"], log["ready"][1:]):
                for text, params in batch:
                    word = " ".join(text.split()[:3]).upper()
                    if word.startswith(("BEGIN", "START TRANSACTION")):
                        explicit = True
                    elif word.startswith("SAVEPOINT"):
                        saved.append((text.split()[-1], dict(local)))
                    elif word.startswith("ROLLBACK TO"):
                        name = text.split()[-1]
                        while saved and saved[-1][0] != name:
                            saved.pop()
                        local = dict(saved[-1][1]) if saved else local
                    elif word.startswith("RELEASE"):
                        name = text.split()[-1]
                        while saved and saved.pop()[0] != name:
                            pass
                    elif word.startswith(("COMMIT", "ROLLBACK", "END", "ABORT")) or self.SESSION.match(text):
                        pass
                    elif self.SETTINGS.match(" ".join(text.split())) and all(isinstance(p, str) for p in params):
                        local.update(zip(params[0::2], params[1::2]))
                    elif stamp > since:
                        out.append({"sql": " ".join(text.split()), "params": params, "settings": dict(local),
                                    "explicit": explicit})
                if ready == "I":  # the transaction, implicit or explicit, is over: its local settings with it
                    local, saved, explicit = {}, [], False
        return out


# A statement cancelled as a statement_timeout cancels one (QueryCanceled), on every run: the backend cancels itself,
# then sleeps, and the sleep takes the cancel. A short statement_timeout set around the search instead governed the
# test's own statements too (the one resetting it, the savepoint's rollback): on a loaded runner one of those outlasted
# it and was cancelled in place of the search (main's run 46520567576, the 1 ms timeout's reset, on pg16).
SELF_CANCELLED = "WITH c AS MATERIALIZED (SELECT pg_cancel_backend(pg_backend_pid())) SELECT pg_sleep(5) FROM c"


_PROBES = itertools.count()


def explain(conn, query: str, params, *, generic: bool, execute=None) -> dict:
    """EXPLAIN ANALYZE of one statement, in the caller's transaction: as Postgres runs it prepared, under a generic
    plan (`plan_cache_mode = force_generic_plan`, which the caller sets locally), or planned for its values.

    The generic form prepares the statement as psycopg does (the same `$n` text and parameter types) and explains an
    EXECUTE of it. An `EXPLAIN` of the statement itself, prepared, is planned with its parameters' values whatever the
    plan cache mode (a utility statement's parameters reach the planner as values): that form explained a custom plan
    in both arms, and missed the keyword candidates' generic plan reading every posting of a common term (2026-12)."""
    execute = execute or conn.execute
    if not generic:
        return execute("EXPLAIN (ANALYZE, FORMAT JSON) " + query, params, prepare=False).fetchone()["QUERY PLAN"][0]["Plan"]
    pgq = PostgresQuery(Transformer.from_context(conn))
    pgq.convert(query, params)
    values = pgq.validate_and_reorder_params(pgq._parts, params, pgq._order) if params is not None else ()
    name = f"receipt_plan_probe_{next(_PROBES)}"
    res = conn.pgconn.prepare(name.encode(), pgq.query, pgq.types)
    assert res.status == psycopg.pq.ExecStatus.COMMAND_OK, res.error_message.decode()
    try:
        # EXECUTE's arguments as literals cast to the types Postgres gave the parameters: an EXPLAIN takes no `$n` of
        # its own for them
        types = execute("SELECT parameter_types::text[] AS t FROM pg_prepared_statements WHERE name = %s",
                             (name,), prepare=False).fetchone()["t"]
        args = sql.SQL(", ").join(sql.SQL("CAST({} AS {})").format(sql.Literal(v), sql.SQL(t)) for v, t in zip(values, types))
        statement = sql.SQL("EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE {}").format(sql.Identifier(name))
        if values:
            statement += sql.SQL("({})").format(args)
        plan = execute(statement, prepare=False).fetchone()["QUERY PLAN"][0]["Plan"]
        # Postgres's own count of what it ran: a caller that forgot `force_generic_plan` would explain a custom plan
        ran = execute("SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE name = %s",
                      (name,), prepare=False).fetchone()
        assert (ran["generic_plans"], ran["custom_plans"]) == (1, 0), f"not a generic plan: {ran} ({query[:80]!r})"
        return plan
    finally:
        if conn.info.transaction_status != psycopg.pq.TransactionStatus.INERROR:
            conn.pgconn.exec_(f"DEALLOCATE {name}".encode())


def dt_unknown(monkeypatch, name, stat_fails: bool = True):
    """A filesystem whose listing gives no entry types (`DT_UNKNOWN`: some network and FUSE ones), on which the entry
    `name` is listed by name but can't be looked at (`stat` and `lstat` fail with EIO): `os.walk`'s `is_dir()` stats
    it, fails, and takes it for a file. `stat_fails=False`: only the listing's look fails (the entry changed, or the
    filesystem answered once), and a later `lstat` finds a directory."""
    import errno
    real_scandir, real_stat, real_lstat = os.scandir, os.stat, os.lstat

    def refuse(path):
        if os.path.basename(os.fspath(path)) == name:
            raise OSError(errno.EIO, os.strerror(errno.EIO), os.fspath(path))

    class Entry:
        def __init__(self, entry):
            self._entry = entry
            self.name, self.path = entry.name, entry.path

        def is_dir(self, *, follow_symlinks=True):
            refuse(self.path)
            return self._entry.is_dir(follow_symlinks=follow_symlinks)

        def __getattr__(self, attr):
            return getattr(self._entry, attr)

    class Listing:
        def __init__(self, path=None):
            self._it = real_scandir(path) if path is not None else real_scandir()

        def __iter__(self):
            return self

        def __next__(self):
            return Entry(next(self._it))

        def close(self):
            self._it.close()

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            self.close()

    def stat_(path, *a, **k):
        if stat_fails:
            refuse(path)
        return real_stat(path, *a, **k)

    def lstat_(path, *a, **k):
        if stat_fails:
            refuse(path)
        return real_lstat(path, *a, **k)

    monkeypatch.setattr(os, "scandir", Listing)
    monkeypatch.setattr(os, "stat", stat_)
    monkeypatch.setattr(os, "lstat", lstat_)

