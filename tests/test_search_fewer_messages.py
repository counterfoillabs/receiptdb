"""RECEIPTDB_SEARCH_FEWER_MESSAGES (on by default since 2026-11-05): an indexed search sends two statements in one round
trip instead of five in five. Its settings are cached per (database, schema, model) for a second, so each property the
settings carry is checked here against a change made by "another process" (a separate connection, which clears no
cache in this one): a seal, an ANALYZE, an operator's breadth from the CLI, a tenant's own settings, a cutover. And the
transaction-local search settings never outlive the search, through a transaction pooler included."""

import contextlib
import os
import subprocess
import sys

import psycopg
import pytest

import receiptdb.ledger as ledger_mod
from receiptdb import HashEmbedder, Ledger, ModelMismatchError, Policy, VectorsUnavailableError
from tests.helpers import DIRECT_DSN, DSN, SELF_CANCELLED, WireRelay
from tests.isolation import scoped

EMB = HashEmbedder("hash-bow@v1", dim=256)
SCHEMA = "receipt_test_fewer_messages"
L = {"trust": "verified", "license": "internal"}
GUCS = ("enable_sort", "hnsw.iterative_scan", "hnsw.ef_search")


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t

    def advance(self, seconds: float):
        self.t += seconds


def switch(monkeypatch, on: bool):
    monkeypatch.setenv("RECEIPTDB_SEARCH_FEWER_MESSAGES", "on" if on else "off")
    ledger_mod._fewer_messages.cache_clear()
    ledger_mod._forget_search_cfg()


@pytest.fixture
def clock(monkeypatch):
    c = Clock()
    monkeypatch.setattr(ledger_mod, "_clock", c)
    switch(monkeypatch, True)
    yield c
    ledger_mod._fewer_messages.cache_clear()
    ledger_mod._forget_search_cfg()


def corpus(led, n=200, readers=None):
    led.init_schema(reset=True)
    labels = {**L, **({"readers": readers} if readers else {})}
    src = led.put_source("corpus", f"doc://{led.schema()}", labels)
    led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"topic{i % 20} item {i}", "inputs": [src],
                                     "transform": "split@1"} for i in range(n)]), EMB)


@pytest.fixture
def led(monkeypatch):
    try:
        ledger = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    corpus(ledger)
    ledger.create_ann_index(EMB.model, EMB.dim)
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)  # 200 embeddings count as "many": the index path
    ledger_mod._SELECTIVE_CACHE.clear()
    yield ledger
    ledger_mod._SELECTIVE_CACHE.clear()
    ledger.close()


def other(schema=SCHEMA):
    """Another process's connection: its changes clear no cache here."""
    conn = psycopg.connect(DIRECT_DSN, autocommit=True)
    conn.execute(f'SET search_path TO "{scoped(schema)}", public')
    return conn


def breadths(monkeypatch):
    seen = []
    orig = Ledger._ann_rows

    def spy(self, statement, params, ef, **kw):
        seen.append(ef)
        return orig(self, statement, params, ef, **kw)
    monkeypatch.setattr(Ledger, "_ann_rows", spy)
    return seen


def search(led, text="topic 7", k=5, policy=None):
    return led.search_vector(EMB.embed(text), EMB.model, policy or Policy(), k)


def test_a_seal_bites_within_the_ttl(led, clock):
    """A seal by another process, then a crash (the unlogged vectors emptied, `vectors_ready` with them): searches here
    refuse within _SEARCH_CFG_TTL (a second), not later. The readiness itself is read live on every search of a sealed
    ledger, so once the seal is seen a crash bites at once."""
    assert search(led)
    with other() as conn:
        conn.execute("INSERT INTO settings (key, value) VALUES ('vectors_sealed', now()::text)")
        conn.execute("DELETE FROM vectors_ready")
    assert search(led)  # the cached "unsealed", inside the bound (the clock stands still)
    clock.advance(ledger_mod._SEARCH_CFG_TTL)
    with pytest.raises(VectorsUnavailableError):
        search(led)
    with other() as conn:  # rebuilt: searches resume; emptied again: they refuse at once, the cache notwithstanding
        conn.execute("INSERT INTO vectors_ready (ok) VALUES (true)")
        assert search(led)
        conn.execute("DELETE FROM vectors_ready")
    with pytest.raises(VectorsUnavailableError):
        search(led)


def test_the_breadth_follows_an_analyze_within_the_ttl(led, clock, monkeypatch):
    """`ann_rows` (the index's reltuples) drives the corpus breadth (100 below ANN_LARGE_ROWS, 400 from it): an ANALYZE
    elsewhere that moves it reaches this process's searches within the TTL."""
    monkeypatch.setattr(ledger_mod, "ANN_LARGE_ROWS", 300)
    seen = breadths(monkeypatch)
    search(led)
    writer = Ledger.connect(schema=SCHEMA)
    try:
        src = writer.put_source("more", "doc://more", L)
        writer.embed_many(writer.derive_many([{"kind": "chunk", "payload": f"more {i}", "inputs": [src],
                                               "transform": "split@1"} for i in range(200)]), EMB)
    finally:
        writer.close()
    with other() as conn:
        conn.execute("ANALYZE vectors")
    search(led)
    clock.advance(ledger_mod._SEARCH_CFG_TTL)
    search(led)
    assert seen == [100, 100, 400]


def test_an_operators_breadth_from_the_cli_takes_effect(led, clock, monkeypatch):
    """`receipt index build --rebuild --ef-search 40` (the documented way to fix a breadth) in its own process: this
    one's searches use 40 within the TTL; this process's own change, at once."""
    seen = breadths(monkeypatch)
    search(led)
    env = {k: v for k, v in os.environ.items() if k != "RECEIPTDB_SEARCH_FEWER_MESSAGES"}
    done = subprocess.run([sys.executable, "-m", "receiptdb", "--dsn", DIRECT_DSN, "--schema", scoped(SCHEMA), "index", "build",
                           "--rebuild", "--ef-search", "40"], env=env, capture_output=True, text=True, timeout=120)
    assert done.returncode == 0, done.stderr[-2000:]
    clock.advance(ledger_mod._SEARCH_CFG_TTL)
    search(led)
    led.create_ann_index(EMB.model, EMB.dim, ef_search=60)  # this process's own: at once
    search(led)
    assert seen == [100, 40, 60]


def test_tenants_never_share_cached_settings(led, clock, monkeypatch):
    """Two schemas, one of them with an operator's breadth: each search uses its own schema's, alternately, from the
    cache, and the cache holds one entry per schema."""
    try:
        tenant = Ledger.connect(schema=SCHEMA + "_tenant")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running")
    try:
        corpus(tenant, n=60)
        tenant.create_ann_index(EMB.model, EMB.dim, ef_search=40)
        seen = breadths(monkeypatch)
        for _ in range(3):
            assert search(tenant) and search(led)
        assert seen == [40, 100] * 3
        cached = {k[1] for k in ledger_mod._SEARCH_CFG}
        assert {led.schema(), tenant.schema()} <= cached
        payloads = {h.payload for h in search(tenant, k=50)}
        assert payloads and all(p.startswith("topic") and int(p.split()[-1]) < 60 for p in payloads)
    finally:
        tenant.close()


def test_a_cutover_raises_within_the_ttl(led, clock):
    """A cutover by another process: a search with the old model raises ModelMismatchError within the TTL, and one
    with the new model never does (a model other than the cached active one is read live)."""
    assert search(led)
    with other() as conn:
        conn.execute("UPDATE settings SET value = 'hash-new@v1' WHERE key = 'active_embedding_model'")
    led.search_vector(EMB.embed("topic 7"), "hash-new@v1", Policy(), 5)  # no ModelMismatchError: read live
    clock.advance(ledger_mod._SEARCH_CFG_TTL)
    with pytest.raises(ModelMismatchError):
        search(led)


def test_results_are_the_same_with_the_switch_on_and_off(led, monkeypatch):
    """Same hits, same order, same distances, on an autocommit connection and inside a caller's transaction, across
    psycopg's prepare threshold, with a reader's policy and with none."""
    queries = [EMB.embed(f"topic{i % 20} item {i}") for i in range(30)]
    policies = [Policy(), Policy(min_trust="verified", principals=("group:nobody",))]

    def run():
        out = []
        for p in policies:
            for q in queries:
                out.append([(h.record_id, h.distance) for h in led.search_vector(q, EMB.model, p, 5)])
            with led.conn.transaction():
                for q in queries[:8]:
                    out.append([(h.record_id, h.distance) for h in led.search_vector(q, EMB.model, p, 5)])
        return out
    try:
        switch(monkeypatch, False)
        off = run()
        switch(monkeypatch, True)
        on = run()
    finally:
        ledger_mod._fewer_messages.cache_clear()
        ledger_mod._forget_search_cfg()
    assert on == off and any(off)


def test_messages_per_indexed_search(led, clock, monkeypatch):
    """The counts the A/B is about: statements sent and wire round trips per indexed search. Off: five statements
    (the settings, BEGIN, the search settings, the search, ROLLBACK) in five round trips. On: two (the search settings
    and the search) in one. Inside a transaction (a transaction pooler's request), off: six in six (SAVEPOINT,
    ROLLBACK TO and RELEASE for psycopg's block); on: five in two.

    The statements counted are the searching connection's own, as the round trips are (the relay carries nothing
    else). psycopg's methods are replaced on the class, so a statement of any connection in the process ran through
    the count, on any thread. CI's run 46556291353 read seven for five in one of the four counts, a different one on
    each of two legs, with every round-trip count right, and nothing since has repeated it: a statement another
    connection sends meanwhile is now named in a warning, not counted, and two more on the searching connection
    itself still fail the count."""
    import threading
    import warnings
    sent, others = [], []
    orig_exec, orig_command = psycopg.Cursor.execute, psycopg.Connection._exec_command

    def execute(self, query, params=None, **kw):
        text = query.as_string(self.connection) if hasattr(query, "as_string") else str(query)
        statements = [" ".join(s.split()) for s in text.split(";") if s.strip()]
        if self.connection is wired.conn:
            sent.extend(s.split()[0] for s in statements)
        else:
            others.extend(f"{threading.current_thread().name}: {s[:120]}" for s in statements)
        return orig_exec(self, query, params, **kw)

    def command(self, cmd, *a, **kw):  # a transaction block's BEGIN, SAVEPOINT, ROLLBACK, RELEASE, COMMIT
        word = bytes(cmd).decode() if isinstance(cmd, bytes) else str(cmd)
        if self is wired.conn:
            sent.append(word.split()[0])
        else:
            others.append(f"{threading.current_thread().name}: {word[:120]}")
        return orig_command(self, cmd, *a, **kw)
    relay = WireRelay(DSN, delay=0.05)  # a pipeline's writes, however slowly Python makes them, count as one burst
    counts = {}
    try:
        wired = Ledger.connect(relay.dsn(), schema=SCHEMA)
        for on in (False, True):
            switch(monkeypatch, on)
            for in_tx in (False, True):
                with wired.conn.transaction() if in_tx else contextlib.nullcontext():
                    search(wired)  # the count of readable embeddings, cached after the first search; the settings
                    psycopg.Cursor.execute, psycopg.Connection._exec_command = execute, command
                    try:
                        sent.clear()
                        search(wired)
                        n = len(sent)
                    finally:
                        psycopg.Cursor.execute, psycopg.Connection._exec_command = orig_exec, orig_command
                    counts[(on, in_tx)] = (n, relay.measure(lambda: search(wired)))
        wired.close()
    finally:
        relay.close()
        ledger_mod._fewer_messages.cache_clear()
        ledger_mod._forget_search_cfg()
    if others:  # not this search's, so not counted; named, since nothing else should be using the database here
        warnings.warn(f"{len(others)} statements of other connections while a search was counted: {others[:10]}", stacklevel=1)
    # The relay counts bursts: a pipeline's writes split by a pause of Python's longer than its delay would count twice
    assert {k: (n, round(trips)) for k, (n, trips) in counts.items()} == {
        (False, False): (5, 5), (True, False): (2, 1), (False, True): (6, 6), (True, True): (5, 2)}, counts


def test_the_pipeline_lets_the_search_be_prepared(led, monkeypatch):
    """Off, every search's ROLLBACK empties psycopg's prepared-statement cache, so the search statement is parsed and
    planned from its text each time; on, nothing rolls back and it is prepared after psycopg's threshold (5)."""
    def prepared():
        return led.conn.execute("SELECT count(*) AS n FROM pg_prepared_statements WHERE statement LIKE "
                                "'%%JOIN edges ed ON ed.child = e.id%%'").fetchone()["n"]
    try:
        switch(monkeypatch, False)
        for i in range(8):
            search(led, f"topic {i}")
        assert prepared() == 0
        switch(monkeypatch, True)
        for i in range(8):
            search(led, f"topic {i}")
        assert prepared() == 1
    finally:
        ledger_mod._fewer_messages.cache_clear()
        ledger_mod._forget_search_cfg()


@pytest.mark.parametrize("through", ["one backend", "pgbouncer"])
def test_nothing_leaks_between_requests_in_transaction_pooling(monkeypatch, through):
    """RECEIPTDB_POOLER=transaction, one server connection for two callers with different principals: each indexed
    search returns its caller's records only, and the connection keeps no search setting afterwards. `one backend`:
    the pool's one connection is direct, so every request meets the same backend and its settings are read there
    after each request (deterministic); `pgbouncer`: through a real PgBouncer in transaction mode, its backends read
    afterwards."""
    pooled = os.environ.get("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
    if through == "pgbouncer":
        if not pooled:
            pytest.skip("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN not set")
        from tests.test_pooling import same_database
        same_database(pooled, DIRECT_DSN)
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    switch(monkeypatch, True)
    monkeypatch.setenv("RECEIPTDB_POOLER", "transaction")
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DIRECT_DSN)
    monkeypatch.setenv("RECEIPTDB_POOL_SIZE", "1")
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)
    ledger_mod._SELECTIVE_CACHE.clear()
    schema = SCHEMA + "_pooler"
    try:
        led = Ledger.connect(DIRECT_DSN, schema=schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    try:
        led.init_schema(reset=True)
        for group in ("a", "b"):
            src = led.put_source(group, f"doc://{group}", {**L, "readers": [f"group:{group}"]})
            led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"{group} topic{i % 20} item {i}",
                                             "inputs": [src], "transform": "split@1"} for i in range(60)]), EMB)
        led.create_ann_index(EMB.model, EMB.dim)
    finally:
        led.close()
    seen = breadths(monkeypatch)

    def settings(conn):  # the search's settings, and M6-34's transaction_read_only, none of them kept
        row = conn.execute("SELECT " + ", ".join(f"current_setting('{g}', true) AS s{i}" for i, g in enumerate(GUCS))
                           + ", current_setting('transaction_read_only') AS ro, pg_backend_pid() AS pid").fetchone()
        row = list(row.values()) if isinstance(row, dict) else list(row)
        assert row[0] == "on" and row[1] in (None, "", "off") and row[2] in (None, "", "40") and row[3] == "off", row
        return row[4]
    try:
        with TestClient(create_app(dsn=DIRECT_DSN if through == "one backend" else pooled, schema=schema,
                                   api_key="k", embedder=EMB)) as api:
            api.headers["Authorization"] = "Bearer k"
            pids = set()
            for i in range(12):
                group = "ab"[i % 2]
                r = api.post("/v1/search", json={"vector": EMB.embed(f"topic{i}"), "model": EMB.model, "k": 10,
                                                 "policy": {"principals": [f"group:{group}"]}})
                assert r.status_code == 200, r.text[:300]
                hits = r.json()["hits"]
                assert len(hits) == 10 and all(h["payload"].startswith(f"{group} ") for h in hits), (group, hits)
                if through == "one backend":
                    with api.app.state.pool.connection() as conn:
                        assert conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
                        pids.add(settings(conn))
            if through == "one backend":
                assert len(pids) == 1  # the same backend every time: what one request set, the next would see
        assert len(seen) == 12  # every search took the index path (M6-34: in implicit transactions, no request's)
        if through == "pgbouncer":
            for _ in range(8):  # the pooler's backends, one connection each time: none kept a search setting
                with psycopg.connect(pooled, autocommit=True, prepare_threshold=None) as conn:
                    settings(conn)
    finally:
        ledger_mod._fewer_messages.cache_clear()
        ledger_mod._forget_search_cfg()
        ledger_mod._SELECTIVE_CACHE.clear()


def _gucs(led):
    return {g: led.conn.execute("SELECT current_setting(%s, true) AS v", (g,)).fetchone()["v"] for g in GUCS}


@pytest.mark.parametrize("failure", ["cancel", "error"])
def test_a_failed_search_inside_a_transaction_leaves_it_usable(led, clock, failure):
    """The savepoint path (switch on, a transaction open): a statement cancelled (QueryCanceled, as a statement_timeout
    cancels one; `helpers.SELF_CANCELLED`, deterministic where a short timeout also cancelled the test's own statements
    on a loaded runner), or one that fails, raises; the transaction stays open and usable, the search settings are
    back to the defaults and the savepoint is gone."""
    search(led)  # loads the extension, so its settings read back
    before = _gucs(led)
    with led.conn.transaction():
        led.conn.execute("SELECT 1")
        if failure == "cancel":
            with pytest.raises(psycopg.errors.QueryCanceled):
                led._ann_rows(SELF_CANCELLED, {}, 77)
        else:
            with pytest.raises(psycopg.errors.DivisionByZero):
                led._ann_rows("SELECT 1 / 0", {}, 77)
        assert led.conn.info.transaction_status == psycopg.pq.TransactionStatus.INTRANS
        assert _gucs(led) == before
        with pytest.raises(psycopg.errors.InvalidSavepointSpecification):  # released: no savepoint left to roll to
            with led.conn.transaction():
                led.conn.execute("ROLLBACK TO SAVEPOINT receiptdb_ann")
        assert search(led)
    assert _gucs(led) == before and led.conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE


@pytest.mark.parametrize("in_transaction", [False, True])
def test_the_search_settings_reach_the_statement_in_both_pipelines(led, clock, in_transaction):
    """The settings apply to the statement they travel with, in the autocommit pipeline and in the savepoint one,
    and end with it."""
    search(led)
    before = _gucs(led)
    with led.conn.transaction() if in_transaction else contextlib.nullcontext():
        [row] = led._ann_rows("SELECT current_setting('enable_sort') AS s, current_setting('hnsw.ef_search') AS ef, "
                              "current_setting('hnsw.iterative_scan') AS it", {}, 77)
        assert row == {"s": "off", "ef": "77", "it": "strict_order"}
        assert _gucs(led) == before
    assert _gucs(led) == before


def test_an_empty_ledger_is_never_cached(clock):
    """Nothing embedded yet: the search reads its settings each time (none kept), so the first embedding is
    searchable at once, whatever the TTL."""
    try:
        empty = Ledger.connect(schema=SCHEMA + "_empty")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running")
    try:
        empty.init_schema(reset=True)
        assert search(empty) == [] and search(empty) == []
        assert not [k for k in ledger_mod._SEARCH_CFG if k[1] == empty.schema()]
        src = empty.put_source("first", "doc://first", L)
        empty.embed_many(empty.derive_many([{"kind": "chunk", "payload": "topic7 first", "inputs": [src],
                                             "transform": "split@1"}]), EMB)
        assert search(empty)  # the clock stood still: nothing cached to wait out
        assert [k for k in ledger_mod._SEARCH_CFG if k[1] == empty.schema()]
    finally:
        empty.close()


def test_a_read_that_overlapped_a_forget_is_not_kept(led, clock, monkeypatch):
    """A change in this process (its forget) while a search reads the settings: that read's settings may predate the
    change, so they serve that search and are not kept; the next read is."""
    real = ledger_mod._ann_cfg_sql

    def overlapped(model):
        ledger_mod._forget_search_cfg(led.schema())  # another thread's change commits mid-read
        return real(model)
    monkeypatch.setattr(ledger_mod, "_ann_cfg_sql", overlapped)
    assert search(led)
    assert led._search_cfg_key(EMB.model) not in ledger_mod._SEARCH_CFG
    monkeypatch.setattr(ledger_mod, "_ann_cfg_sql", real)
    assert search(led)
    assert led._search_cfg_key(EMB.model) in ledger_mod._SEARCH_CFG


def test_a_wrong_model_search_drops_only_its_own_entry(led, clock):
    """A client sending another model's searches can't keep the schema's cache empty: only that model's entry goes."""
    assert search(led)
    key = led._search_cfg_key(EMB.model)
    assert key in ledger_mod._SEARCH_CFG
    for _ in range(3):
        with pytest.raises(ModelMismatchError):
            led.search_vector(EMB.embed("topic 7"), "hash-other@v1", Policy(), 5)
    assert key in ledger_mod._SEARCH_CFG


def test_both_search_switches_are_on_by_default(monkeypatch):
    """The default since 2026-11-05 (the server A/Bs in bench/results/2026-11-05-ccx33-levers and -ccx53-levers): an
    install that sets neither switch, or sets it empty, searches with both on; `off` still turns each off."""
    from receiptdb import config
    for name, cached in (("RECEIPTDB_SEARCH_FEWER_MESSAGES", ledger_mod._fewer_messages),
                         ("RECEIPTDB_SEARCH_GENERIC_PLAN", ledger_mod._generic_plan)):
        assert config.default(name) is True
        for value in (None, ""):
            if value is None:
                monkeypatch.delenv(name, raising=False)
            else:
                monkeypatch.setenv(name, value)
            cached.cache_clear()
            assert cached() is True, (name, value)
        monkeypatch.setenv(name, "off")
        cached.cache_clear()
        assert cached() is False, name
        cached.cache_clear()


@pytest.fixture
def switches_off(monkeypatch):
    """Both search switches off, as on the levers-off leg, whatever this leg says: `_with_settings` then sends an
    unprepared statement on an idle autocommit connection as one simple-query message (the filter-first search)."""
    switch(monkeypatch, False)
    monkeypatch.setenv("RECEIPTDB_SEARCH_GENERIC_PLAN", "off")
    ledger_mod._generic_plan.cache_clear()
    yield
    ledger_mod._generic_plan.cache_clear()
    ledger_mod._fewer_messages.cache_clear()
    ledger_mod._forget_search_cfg()


def exact(led, statement, params=None):
    """`statement`'s rows under the filter-first search's settings (jit off), unprepared, as `_filter_first` sends it."""
    return led._with_settings(statement, params or {}, lambda generic: ledger_mod._EXACT_SETTINGS, {}, prepared=False)


def _jit(conn):
    return conn.execute("SELECT current_setting('jit') AS v").fetchone()["v"]


def test_the_one_message_settings_reach_the_statement_and_end_with_it(led, switches_off):
    """jit off inside the statement, bound parameters included, and back to the session's value after."""
    before = _jit(led.conn)
    assert before == "on"
    [row] = exact(led, "SELECT current_setting('jit') AS jit, %(n)s::int AS n, %(s)s AS s", {"n": 7, "s": "it's; ok"})
    assert row == {"jit": "off", "n": 7, "s": "it's; ok"}
    assert _jit(led.conn) == before and led.conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE


def test_a_failed_one_message_search_leaves_the_connection_idle(led, switches_off):
    """An error in the statement ends the message's implicit transaction: the connection is idle and usable, the
    settings gone with it."""
    with pytest.raises(psycopg.errors.DivisionByZero):
        exact(led, "SELECT 1 / 0")
    assert led.conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
    assert _jit(led.conn) == "on" and exact(led, "SELECT 1 AS one") == [{"one": 1}]


def test_the_one_message_search_is_one_round_trip(led, switches_off):
    """The settings and the statement in one message: one wire round trip, where the block took four (BEGIN, the
    settings, the statement, ROLLBACK)."""
    relay = WireRelay(DSN, delay=0.05)
    try:
        wired = Ledger.connect(relay.dsn(), schema=SCHEMA)
        try:
            assert round(relay.measure(lambda: exact(wired, "SELECT current_setting('jit') AS jit"))) == 1
        finally:
            wired.close()
    finally:
        relay.close()


def test_inside_a_callers_pipeline_the_settings_take_the_block(led, switches_off):
    """In a pipeline every statement is sent extended, one command each, so the one message would be refused
    ("cannot insert multiple commands into a prepared statement"): the block runs there, as before."""
    with led.conn.pipeline():
        [row] = exact(led, "SELECT current_setting('jit') AS jit")
    assert row == {"jit": "off"}
    assert _jit(led.conn) == "on" and led.conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
