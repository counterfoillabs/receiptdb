"""RECEIPTDB_SEARCH_GENERIC_PLAN (on by default since 2026-11-05): with RECEIPTDB_SEARCH_FEWER_MESSAGES on, the indexed
search is prepared, yet Postgres planned it again on every execution (0.81 ms of a search's 1.9 ms of database CPU on
2026-11-04). With this switch the search runs prepared under `plan_cache_mode = force_generic_plan`, set
transaction-locally with the search's other settings, and its `k` in the text.

The plan each caller shape executed is read from `auto_explain` (reported to the session as a notice), so what is
checked is the plan the prepared statement ran, not a fresh EXPLAIN of the text: the HNSW index, in order, no sort, for
a caller who reads everything, one who reads a share (the iterative scan, a breadth below k's share), the trust and
licence filters, `as_of`, kinds and `meta` filters, and a second tenant's schema on the same connection. A caller who
reads only a few embeddings searches exactly, filter first, as before (no index, never prepared through the switch).
Results are the same with the switch on and off, directly, through the server in session and in transaction pooling,
where nothing is prepared and the switch sends nothing."""

import contextlib
import logging
import re

import psycopg
import pytest

import receiptdb.ledger as ledger_mod
from receiptdb import HashEmbedder, Ledger, Policy
from tests.helpers import DIRECT_DSN
from tests.isolation import scoped

EMB = HashEmbedder("hash-bow@v1", dim=64)
SCHEMA = "receipt_test_generic_plan"
OK = {"trust": "verified", "license": "internal"}
SEARCH = "JOIN edges ed ON ed.child = e.id"  # every search statement's plan (the exact path's too)
INDEXED = "%JOIN edges ed ON ed.child = e.id%NOT v.retired%"  # the indexed search's text alone
QUERIES = [f"topic{i % 50} item {i * 7}" for i in range(12)]

# name -> (policy, the path it takes: "index" through `_ann_rows`, or "exact" filter first)
SHAPES = {
    "reads everything": (Policy(bypass_acl=True), "index"),
    "reads most": (Policy(principals=("group:all",)), "index"),
    "reads a share": (Policy(principals=("group:share",)), "index"),
    "reads a few": (Policy(principals=("group:few",)), "exact"),
    "trust and licence": (Policy(principals=("group:all",), min_trust="verified", commercial_use=True), "index"),
    "as_of": (Policy(principals=("group:all",), as_of="2099-01-01T00:00:00+00:00"), "index"),
    "kinds and meta": (Policy(principals=("group:all",), kinds=("chunk",)), "index"),
}
META = {"lang": "en"}


def switches(monkeypatch, fewer: bool, generic: bool):
    monkeypatch.setenv("RECEIPTDB_SEARCH_FEWER_MESSAGES", "on" if fewer else "off")
    monkeypatch.setenv("RECEIPTDB_SEARCH_GENERIC_PLAN", "on" if generic else "off")
    ledger_mod._fewer_messages.cache_clear()
    ledger_mod._generic_plan.cache_clear()
    ledger_mod._forget_search_cfg()


@pytest.fixture(autouse=True)
def reset_switches():
    yield
    ledger_mod._fewer_messages.cache_clear()
    ledger_mod._generic_plan.cache_clear()
    ledger_mod._forget_search_cfg()
    ledger_mod._SELECTIVE_CACHE.clear()


def chunks(led, name, n, labels, kind="chunk", meta=None):
    src = led.put_source(name, f"doc://{led.schema()}/{name}", labels)
    for start in range(0, n, 1000):
        led.embed_many(led.derive_many([{"kind": kind, "payload": f"{name} topic{i % 50} item {i}", "inputs": [src],
                                         "transform": "split@1", **({"meta": meta} if meta else {})}
                                        for i in range(start, min(n, start + 1000))]), EMB)


def corpus(led):
    """4,000 embeddings: most readable by group:all (some of them low trust, some non-commercial, some summaries, half
    with `meta`), a tenth by group:share (the iterative scan's caller), twenty by group:few (the exact path's)."""
    led.init_schema(reset=True)
    chunks(led, "all", 2000, {**OK, "readers": ["group:all"]}, meta=META)
    chunks(led, "all-plain", 800, {**OK, "readers": ["group:all"]})
    chunks(led, "low", 300, {"trust": "low", "license": "internal", "readers": ["group:all"]})
    chunks(led, "nc", 300, {"trust": "verified", "license": "cc-by-nc", "readers": ["group:all"]})
    chunks(led, "summaries", 200, {**OK, "readers": ["group:all"]}, kind="summary")
    chunks(led, "share", 380, {**OK, "readers": ["group:share"]})
    chunks(led, "few", 20, {**OK, "readers": ["group:few"]})
    led.create_ann_index(EMB.model, EMB.dim, ef_search=40)  # below a tenth's k: the share's scan must iterate
    led.conn.execute("ANALYZE")


@pytest.fixture(scope="module")
def built():
    try:
        led = Ledger.connect(DIRECT_DSN, schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    try:
        corpus(led)
    finally:
        led.close()
    return SCHEMA


@pytest.fixture
def led(built, monkeypatch):
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 100)  # a share (380) takes the index; a few (20) don't
    ledger_mod._SELECTIVE_CACHE.clear()
    ledger = Ledger.connect(DIRECT_DSN, schema=built)
    yield ledger
    ledger.close()


def search(led, shape, text, k=10):
    policy, _ = SHAPES[shape]
    return led.search_vector(EMB.embed(text), EMB.model, policy, k, META if shape == "kinds and meta" else None)


def hits(led, shape, k=10):
    return [[(h.record_id, h.distance) for h in search(led, shape, q, k)] for q in QUERIES]


@contextlib.contextmanager
def explained(led):
    """The plans of the statements run inside, as `auto_explain` reports them to this session."""
    notices: list[str] = []

    def keep(d):
        notices.append(d.message_primary or "")
    led.conn.execute("LOAD 'auto_explain'")
    for name, value in (("log_min_duration", "0"), ("log_analyze", "on"), ("log_buffers", "on"),
                        ("log_level", "notice"), ("log_nested_statements", "off")):
        led.conn.execute(f"SET auto_explain.{name} = '{value}'")
    led.conn.add_notice_handler(keep)
    try:
        yield notices
    finally:
        led.conn.remove_notice_handler(keep)
        led.conn.execute("SET auto_explain.log_min_duration = -1")


def search_plans(notices):
    return [n for n in notices if SEARCH in n or "readable AS MATERIALIZED" in n]  # the exact path joins its valid rows


def prepared(led):
    """The search statements prepared on this connection: (generic plans, custom plans) each."""
    return [(r["generic_plans"], r["custom_plans"]) for r in led.conn.execute(
        "SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE statement LIKE %s",
        (INDEXED,)).fetchall()]


@pytest.mark.parametrize("shape", list(SHAPES))
def test_the_generic_plan_keeps_each_shapes_path(led, monkeypatch, shape):
    """Each caller shape's search, run prepared under a generic plan: an indexed shape's plan is the HNSW index in
    distance order (`Order By` against the parameter, `$n`: the plan was built without the query's values), with no
    sort and no sequential scan of the vectors, and the statement shows generic plans only. A caller who reads a few
    embeddings searches exactly, as with the switch off: no index, nothing prepared through the switch."""
    switches(monkeypatch, fewer=True, generic=True)
    _, path = SHAPES[shape]
    with explained(led) as notices:
        for q in QUERIES[:8]:
            assert search(led, shape, q)
    plans = search_plans(notices)
    assert plans, notices[-3:]
    last = plans[-1]
    if path == "index":
        assert "Index Scan using ann_" in last and "Order By: ((embedding)::halfvec(64) <=> ($" in last, last
        if shape == "reads everything":
            # k's bucket in the text, k a parameter outside it, the outer order an SQL guarantee that costs no sort
            assert "LIMIT 10) s ORDER BY s.distance LIMIT $" in last, last
        else:
            # Relaxed order for a caller whose access or filters leave rows out: the bucket's rows materialized, then
            # re-ranked by exact distance, a real Sort over the CTE's few rows and nothing else (10M profile 2)
            assert "LIMIT 10) SELECT * FROM s ORDER BY s.distance + 0" in last, last
            head, sep, rerank = last.partition("\n  ->  Sort")
            assert sep and "CTE Scan on s" in rerank and "Sort Key: ((s.distance + " in rerank, last
            last = head
        assert "Seq Scan on vectors" not in last and "Sort Key" not in last and "Hash Join" not in last, last
        assert not re.search(r"(^|->  )(Incremental )?Sort ", last, re.M), last  # no Sort node, inner or outer
        # the plan is costed by the inner literal: at most ten rows (fewer where the filters are estimated to pass
        # fewer, `meta`), not a tenth of the table; the outer LIMIT's parameter is costed within those
        limits = [int(n) for n in re.findall(r"Limit  \(cost=[0-9.]+ rows=(\d+) width=", last)]
        assert len(limits) == 2 and all(0 < n <= 10 for n in limits), last
        generic = [g for g, c in prepared(led) if g]
        assert generic and all(c == 0 for g, c in prepared(led) if g), prepared(led)
    else:
        assert "ann_" not in last and "readable" in last, last
        assert not [g for g, _ in prepared(led) if g]


def test_the_share_iterates_past_the_breadth_under_a_generic_plan(led, monkeypatch):
    """A share of a tenth with a breadth of 40 and k = 30: the first 40 candidates hold about four of its rows, so the
    scan must go on (hnsw.iterative_scan, set with the plan's mode in the same pipeline) to return all thirty, in
    distance order, under the generic plan as under the custom one."""
    switches(monkeypatch, fewer=True, generic=False)
    custom = hits(led, "reads a share", k=30)
    switches(monkeypatch, fewer=True, generic=True)
    generic = hits(led, "reads a share", k=30)
    assert generic == custom
    assert all(len(h) == 30 and [d for _, d in h] == sorted(d for _, d in h) for h in generic)
    assert any(g for g, _ in prepared(led))


@pytest.mark.parametrize("fewer", [True, False])
def test_results_are_the_same_with_the_switch_on_and_off(led, monkeypatch, fewer):
    """Every shape, twelve queries each, k = 10 and 3: the same hits, order and distances with the switch on and off;
    with fewer messages on (prepared, generic) and off (the transaction block: nothing prepared, the switch idle)."""
    out = {}
    for generic in (False, True):
        switches(monkeypatch, fewer=fewer, generic=generic)
        out[generic] = {(shape, k): hits(led, shape, k) for shape in SHAPES for k in (10, 3)}
    assert out[True] == out[False]
    assert all(any(h) for h in out[True].values())
    if not fewer:
        assert not prepared(led)


def test_tenants_on_one_connection_each_get_their_own_rows(led, monkeypatch):
    """Two schemas on one connection, alternately (the session pool's tenants, `pooling.scoped`): one prepared
    statement text serves both, and Postgres replans it when the search path changes, so each search reads its own
    schema's rows, the same as with the switch off."""
    tenant_schema = SCHEMA + "_tenant"
    other = Ledger.connect(DIRECT_DSN, schema=tenant_schema)
    try:
        other.init_schema(reset=True)
        chunks(other, "tenant", 300, {**OK, "readers": ["group:all"]})
        other.create_ann_index(EMB.model, EMB.dim, ef_search=40)
    finally:
        other.close()
    main, tenant = scoped(SCHEMA), scoped(tenant_schema)

    def alternate():
        out = []
        for q in QUERIES[:8]:
            for schema in (main, tenant):  # as the server does: the session's search path, a ledger on the connection
                led.conn.execute(f'SET search_path TO "{schema}", public')
                one = Ledger(led.conn, schema)
                out.append((schema, [(h.record_id, h.payload.split()[0]) for h in
                                     one.search_vector(EMB.embed(q), EMB.model, Policy(bypass_acl=True), 10)]))
        led.conn.execute(f'SET search_path TO "{main}", public')
        return out
    switches(monkeypatch, fewer=True, generic=False)
    off = alternate()
    switches(monkeypatch, fewer=True, generic=True)
    on = alternate()
    assert on == off
    for schema, rows in on:
        assert rows and ({name for _, name in rows} == {"tenant"}) is (schema == tenant), (schema, rows)
    assert any(g for g, _ in prepared(led))


def test_the_mode_never_outlives_the_search(led, monkeypatch):
    """`plan_cache_mode` is set transaction-locally with the search's settings: after the search, on the same
    connection, it is back to `auto`, and an unrelated prepared statement there is planned as before (custom first)."""
    switches(monkeypatch, fewer=True, generic=True)
    for q in QUERIES[:6]:
        assert search(led, "reads everything", q)
    assert led.conn.execute("SELECT current_setting('plan_cache_mode') AS m").fetchone()["m"] == "auto"
    led.conn.execute("SELECT count(*) FROM records WHERE kind = %s", ("chunk",), prepare=True)
    [row] = led.conn.execute("SELECT generic_plans, custom_plans FROM pg_prepared_statements "
                             "WHERE statement LIKE 'SELECT count(*) FROM records WHERE kind%%'").fetchall()
    assert (row["generic_plans"], row["custom_plans"]) == (0, 1)


def test_inside_a_transaction_the_switch_sends_nothing(led, monkeypatch):
    """The savepoint path (a caller's transaction; a transaction pooler's request before M6-34): its `ROLLBACK TO` empties psycopg's
    prepared-statement cache, so the search is never prepared there, and a generic plan would only mean planning
    without the query's values each time: the switch sends no mode there (k is in the text, the plan the same)."""
    switches(monkeypatch, fewer=True, generic=True)
    sent = []
    orig = psycopg.Cursor.execute

    def spy(self, query, params=None, **kw):
        sent.append(str(query) if not hasattr(query, "as_string") else query.as_string(self.connection))
        return orig(self, query, params, **kw)
    monkeypatch.setattr(psycopg.Cursor, "execute", spy)
    with led.conn.transaction():
        for q in QUERIES[:6]:
            assert search(led, "reads everything", q)
        assert led.conn.execute("SELECT current_setting('plan_cache_mode') AS m").fetchone()["m"] == "auto"
    assert not [s for s in sent if "force_generic_plan" in s]
    assert not prepared(led)


@pytest.mark.parametrize("pooler", ["session", "transaction"])
def test_through_the_server_in_both_pooler_modes(built, monkeypatch, pooler):
    """The server's pool, RECEIPTDB_POOLER=session and =transaction, one connection: the same hits with the switch
    on and off. In session pooling the search is prepared with generic plans; in transaction pooling the pool
    prepares nothing (`prepare_threshold=None`), so the switch is a no-op there: no mode sent, nothing prepared."""
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    monkeypatch.setenv("RECEIPTDB_POOLER", pooler)
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DIRECT_DSN)
    monkeypatch.setenv("RECEIPTDB_POOL_SIZE", "1")
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 100)
    sent = []
    orig = psycopg.Cursor.execute

    def spy(self, query, params=None, **kw):
        sent.append(str(query) if not hasattr(query, "as_string") else query.as_string(self.connection))
        return orig(self, query, params, **kw)
    monkeypatch.setattr(psycopg.Cursor, "execute", spy)

    def run():
        ledger_mod._SELECTIVE_CACHE.clear()
        out = []
        with TestClient(create_app(dsn=DIRECT_DSN, schema=built, api_key="k", embedder=EMB)) as api:
            api.headers["Authorization"] = "Bearer k"
            for i, q in enumerate(QUERIES):
                group = ("all", "share")[i % 2]
                r = api.post("/v1/search", json={"vector": EMB.embed(q), "model": EMB.model, "k": 10,
                                                 "policy": {"principals": [f"group:{group}"]}})
                assert r.status_code == 200, r.text[:300]
                out.append([(h["id"], h["distance"]) for h in r.json()["hits"]])
            with api.app.state.pool.connection() as conn:
                plans = conn.execute("SELECT generic_plans, custom_plans FROM pg_prepared_statements "
                                     "WHERE statement LIKE %s", (INDEXED,), prepare=False).fetchall()
        return out, plans
    switches(monkeypatch, fewer=True, generic=False)
    off, _ = run()
    sent.clear()
    switches(monkeypatch, fewer=True, generic=True)
    on, plans = run()
    assert on == off and all(len(h) == 10 for h in on)
    moded = [s for s in sent if "force_generic_plan" in s]
    if pooler == "session":
        counts = [(row["generic_plans"], row["custom_plans"]) for row in plans]
        assert moded and counts and all(g > 0 and c == 0 for g, c in counts), counts
    else:
        assert not moded and not plans


@pytest.mark.parametrize(("fewer", "pooler", "explicit", "warned"), [
    (True, "session", True, False), (False, "session", True, True), (True, "transaction", True, True),
    (True, "transaction", False, False), (False, "session", False, False)])
def test_the_server_warns_where_the_switch_does_nothing(monkeypatch, caplog, fewer, pooler, explicit, warned):
    """At start: without a pipeline that prepares the search (fewer messages, or the ANN pipeline), or behind a
    transaction pooler, the switch can't act, and the log says so when it was set `on` explicitly. On by default
    (2026-11-05), unset says nothing: a transaction pooler's install didn't ask for it."""
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    switches(monkeypatch, fewer=fewer, generic=True)
    if not explicit:
        monkeypatch.delenv("RECEIPTDB_SEARCH_GENERIC_PLAN")
    monkeypatch.setenv("RECEIPTDB_ANN_PIPELINE", "off")
    monkeypatch.setenv("RECEIPTDB_POOLER", pooler)
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DIRECT_DSN)
    try:
        psycopg.connect(DIRECT_DSN).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running")
    with caplog.at_level(logging.WARNING, logger="receiptdb.server"):
        with TestClient(create_app(dsn=DIRECT_DSN, schema=SCHEMA + "_warn", api_key="k", embedder=EMB)):
            pass
    assert any("RECEIPTDB_SEARCH_GENERIC_PLAN does nothing here" in r.getMessage() for r in caplog.records) is warned


def test_the_bench_capture_saves_the_plan_it_ran(led, monkeypatch):
    """bench/explain_search.py (`bench.api_load --explain-search`): the plan of a search under the arm's settings,
    with ANALYZE's and BUFFERS' detail; generic (`$n`) with the switch on, the query's values with it off."""
    from bench import explain_search
    vectors = [EMB.embed(q) for q in QUERIES[:explain_search.WARM + 1]]
    for generic in (False, True):
        switches(monkeypatch, fewer=True, generic=generic)
        monkeypatch.setenv("RECEIPTDB_DSN", DIRECT_DSN)
        out = explain_search.capture(scoped(SCHEMA), EMB.model, vectors, Policy(bypass_acl=True))
        assert "failed" not in out, out
        plan = out["plan"]
        assert "Index Scan using ann_" in plan and "Buffers: shared" in plan and "actual time=" in plan, plan
        assert out["switches"]["RECEIPTDB_SEARCH_GENERIC_PLAN"] is generic
        assert ("<=> ($" in plan) is generic, plan
        assert "Settings: " in plan and ("plan_cache_mode = 'force_generic_plan'" in plan) is generic, plan
        assert out["breadth"]["ef_search"] == 40 and out["breadth"]["source"] == "setting", out["breadth"]
        assert out["breadth"]["vectors"] == 4000 and out["breadth"]["index_reltuples"] > 0, out["breadth"]
        assert any(g for g, _ in ((r["generic_plans"], r["custom_plans"]) for r in out["prepared"])) is generic, out



def test_the_round_trips_stay_one(built, monkeypatch):
    """The prepare travels in the search's pipeline (Parse with the Bind and Execute): an indexed search on an idle
    connection is still one round trip with the switch on, as tests/test_round_trips.py's budget says."""
    import itertools
    from tests.helpers import WireRelay
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 100)
    relay = WireRelay(DIRECT_DSN, delay=0.05)
    trips = {}
    try:
        for generic in (False, True):
            switches(monkeypatch, fewer=True, generic=generic)
            ledger_mod._SELECTIVE_CACHE.clear()
            wired = Ledger.connect(relay.dsn(), schema=built)
            try:
                search(wired, "reads most", QUERIES[0])  # the readable count and the settings, cached after this
                queries = itertools.cycle(QUERIES[1:])
                # rounded: the settings' one-second cache lapses once or so over the relay's slow calls (1.1)
                trips[generic] = round(relay.measure(lambda: search(wired, "reads most", next(queries))))
            finally:
                wired.close()
    finally:
        relay.close()
    assert trips == {False: 1, True: 1}, trips


def test_the_limit_buckets():
    """k rounded up to the next of a fixed set; past the last, to a power of two."""
    assert [ledger_mod._ann_limit(k) for k in (1, 5, 6, 10, 11, 20, 21, 50, 51, 100, 101, 200, 201, 400, 401, 800)] \
        == [5, 5, 10, 10, 20, 20, 50, 50, 100, 100, 200, 200, 400, 400, 800, 800]
    assert [ledger_mod._ann_limit(k) for k in (801, 1024, 1025)] == [1024, 1024, 2048]


KS = sorted({1, 2, 5, 6, 9, 10, 11, 19, 20, 21, 37, 49, 50, 51, 99, 100, 101, 150, 199, 200, 201, 260, 300,
             *range(3, 300, 13)})


def _ann_limit_above(k):
    return ledger_mod._ann_limit(k) > k


def test_many_ks_keep_the_prepared_statements_bounded_and_the_rows_the_same(led, monkeypatch):
    """Forty-odd distinct k, a caller who reads most and one who reads a share (the iterative scan, breadth 40): the
    statement returns k rows, not its bucket's (the outer LIMIT k on the server: no over-read on the wire), the
    same rows, order and distances as with the switch off for every k (ties among them: the hash embedder's many equal
    distances), and at most one prepared statement per bucket the ks reach, the two callers sharing them (their
    principals are a parameter): seven here, not one per k. Each is planned once (generic), never again."""
    queries = QUERIES[:3]
    fetched = []  # (k, rows the search statement returned to the client)
    orig = Ledger._ann_rows

    def spy(self, statement, params, ef, **kw):
        rows = orig(self, statement, params, ef, **kw)
        fetched.append((params["k"], len(rows)))
        return rows
    monkeypatch.setattr(Ledger, "_ann_rows", spy)

    def run():
        return {(shape, k, q): [(h.record_id, h.distance) for h in search(led, shape, q, k)]
                for shape in ("reads most", "reads a share") for k in KS for q in queries}
    switches(monkeypatch, fewer=True, generic=False)
    off = run()
    led.conn.execute("DEALLOCATE ALL")  # the off run's (custom) statements; psycopg forgets its own on this command
    switches(monkeypatch, fewer=True, generic=True)
    fetched.clear()
    on = run()
    assert on == off
    # the bucket's extra rows never cross the wire: the outer LIMIT k cuts them on the server
    assert fetched and all(n <= k for k, n in fetched), [(k, n) for k, n in fetched if n > k][:5]
    assert any(_ann_limit_above(k) and n == k for k, n in fetched)
    assert all(len(v) == min(k, 380 if shape == "reads a share" else 4000) for (shape, k, _), v in on.items())
    assert any(len({d for _, d in v}) < len(v) for v in on.values())  # ties were there to keep in order
    buckets = {ledger_mod._ann_limit(k) for k in KS}
    counts = prepared(led)
    assert len(buckets) == 7 and 0 < len(counts) <= len(buckets), counts
    assert all(c == 0 for _, c in counts) and sum(g for g, _ in counts) == len(on), counts


def test_hybrid_search_is_the_same_under_the_switch(led, monkeypatch):
    """Hybrid search asks the vector search for max(4k, 20) rows (up to 800 for k = 200): the same fused hits with
    the switch on and off."""
    def run():
        return [[(h.record_id, h.distance) for h in led.search_hybrid(q, EMB.embed(q), EMB.model,
                                                                      Policy(principals=("group:all",)), k)]
                for q in QUERIES[:4] for k in (3, 10, 60, 200)]
    switches(monkeypatch, fewer=True, generic=False)
    off = run()
    switches(monkeypatch, fewer=True, generic=True)
    assert run() == off and all(off)


def test_k_zero_and_negative_behave_as_with_the_switch_off(led, monkeypatch):
    """Bucketing cuts the rows to k in Python, where a negative k would slice from the end: a negative k keeps the
    LIMIT a parameter, so Postgres refuses it as it does with the switch off; k = 0 returns nothing either way."""
    for generic in (False, True):
        switches(monkeypatch, fewer=True, generic=generic)
        assert search(led, "reads most", QUERIES[0], k=0) == []
        with pytest.raises(psycopg.errors.InvalidRowCountInLimitClause):
            search(led, "reads most", QUERIES[0], k=-3)


@pytest.mark.parametrize("generic", [False, True])
def test_the_pipeline_searches_at_the_breadth_the_corpus_picks(monkeypatch, generic):
    """The breadth `_ann_breadth` picks from the corpus (ef_search 400 at ANN_LARGE_ROWS and above, 100 below) is the
    one the search runs at, inside the same pipeline, under the generic plan as under the custom one: `SHOW
    hnsw.ef_search` and `current_setting` sent right after the search statement, in its implicit transaction, read it
    there. A graph built while the corpus was small (m 16) and searched once it is past ANN_LARGE_ROWS (patched down,
    as the bench's corpus grows past its build) searches at 400. After the pipeline the setting is gone.
    (2026-11-05: the server A/B's explains read 2,594-2,681 HNSW buffers in some arms and 349-625 in others, the
    control's second arm among the narrow ones; the explain had searched a corpus grown from 100,000 to about 1.4M
    vectors, and the breadth follows the index's `reltuples`, which an ANALYZE moves: not the switch.)"""
    schema = SCHEMA + "_breadth"
    try:
        led = Ledger.connect(DIRECT_DSN, schema=schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    try:
        led.init_schema(reset=True)
        chunks(led, "all", 1200, {**OK, "readers": ["group:all"]})
        led.create_ann_index(EMB.model, EMB.dim)  # no breadth chosen: the corpus picks it
        led.conn.execute("ANALYZE vectors")
        monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 100)
        for large, expected in ((1000, 400), (5000, 100)):
            monkeypatch.setattr(ledger_mod, "ANN_LARGE_ROWS", large)
            switches(monkeypatch, fewer=True, generic=generic)
            ledger_mod._SELECTIVE_CACHE.clear()
            cfg = led._search_cfg(EMB.model)
            assert led._ann_breadth(cfg, EMB.model) == (expected, "corpus")
            seen = []
            conn = led.conn
            orig = conn.execute

            def execute(query, params=None, **kw):
                cur = orig(query, params, **kw)
                if isinstance(query, str) and "NOT v.retired" in query:  # in the pipeline, after the search
                    assert conn._pipeline is not None
                    seen.append((orig("SHOW hnsw.ef_search"), orig(
                        "SELECT current_setting('hnsw.ef_search') AS ef, current_setting('plan_cache_mode') AS mode")))
                return cur
            monkeypatch.setattr(conn, "execute", execute)
            for q in QUERIES[:7]:  # past psycopg's prepare threshold: the custom path prepares too
                assert len(led.search_vector(EMB.embed(q), EMB.model, Policy(bypass_acl=True), 10)) == 10
            monkeypatch.setattr(conn, "execute", orig)
            got = [(show.fetchone()["hnsw.ef_search"], cur.fetchone()) for show, cur in seen]
            assert len(got) == 7
            assert all(show == str(expected) and row["ef"] == str(expected) for show, row in got), got
            assert all(row["mode"] == ("force_generic_plan" if generic else "auto") for _, row in got), got
            assert orig("SELECT current_setting('hnsw.ef_search') AS ef").fetchone()["ef"] == "40"  # pgvector's default
            if generic:
                assert any(g for g, _ in prepared(led))
    finally:
        led.close()


def test_the_outer_order_costs_no_sort_with_enable_sort_on(led, monkeypatch):
    """The outer `ORDER BY s.distance` is satisfied by the subquery's order: with the search's `enable_sort = off`
    turned back on, the generic plan still has no Sort node, and the rows are the same as with the switch off."""
    switches(monkeypatch, fewer=True, generic=False)
    off = hits(led, "reads everything", k=7)  # strict order: a restricted caller's relaxed form re-ranks with a Sort
    monkeypatch.setattr(ledger_mod, "ANN_SETTINGS_GENERIC",
                        ledger_mod.ANN_SETTINGS_GENERIC.replace("'enable_sort', 'off'", "'enable_sort', 'on'"))
    switches(monkeypatch, fewer=True, generic=True)
    with explained(led) as notices:
        on = hits(led, "reads everything", k=7)
    last = search_plans(notices)[-1]
    assert "Index Scan using ann_" in last and "ORDER BY s.distance LIMIT $" in last, last
    assert not re.search(r"(^|->  )(Incremental )?Sort ", last, re.M), last
    assert on == off
