"""HNSW (approximate) search path: same results as exact search, and filters never starve results."""

import json
import re
import time

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy
from receiptdb.annbuild import unknown_build
from tests.helpers import SELF_CANCELLED

EMB = HashEmbedder("hash-bow@v1", dim=256)


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_ann")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    for s in range(20):
        labels = {"trust": "low" if s % 4 == 0 else "verified", "license": "cc-by-nc" if s % 5 == 0 else "internal"}
        src = ledger.put_source(f"source {s}", f"doc://{s}", labels)
        for c in range(10):
            ledger.embed(ledger.derive("chunk", f"topic{s} item{c} words about subject {s * 10 + c}", [src], "split@1"), EMB)
    yield ledger
    ledger.close()


def test_ann_matches_exact_and_respects_filters(led):
    queries = ["topic3 item4", "subject 150", "topic17 words"]
    strict = Policy(min_trust="verified", commercial_use=True)
    # Compare distance sequences, not IDs: the test embedder produces many exact ties, which the two
    # search paths may order differently.
    dists = lambda hits: [round(h.distance, 5) for h in hits]  # noqa: E731
    exact = {(q, p is strict): dists(led.search(q, EMB, p, k=10)) for q in queries for p in (None, strict)}
    led.create_ann_index(EMB.model, EMB.dim)
    led.ann_ef_search = 400  # small corpus: search the whole graph, so results must equal exact
    for q in queries:
        for p in (None, strict):
            got = led.search(q, EMB, p, k=10)
            assert dists(got) == exact[(q, p is strict)]
            if p is strict:
                assert len(got) == 10 and all(h.labels.trust_name == "verified" and h.labels.license == "internal" for h in got)


def test_status_changes_are_respected_by_ann(led):
    led.create_ann_index(EMB.model, EMB.dim)
    top = led.search("topic3 item4", EMB, k=1)[0]
    led.retract("doc://3", "withdrawn")
    assert all("topic3 " not in h.payload for h in led.search("topic3 item4", EMB, k=10))
    assert top.record_id not in {h.record_id for h in led.search("topic3 item4", EMB, k=10)}


def test_index_parameters_are_chosen_from_corpus_size(led):
    params = led.create_ann_index(EMB.model, EMB.dim)
    assert (params["m"], params["ef_construction"], params["ef_search"]) == (16, 128, 100)  # small corpus (GH-20)
    assert led.ann_index_state()["ef_search"] == 100
    led.ann_ef_search = 250                                                                # explicit override wins
    assert led.ann_index_state()["ef_search"] == 250


def test_a_selective_filter_still_returns_k_results(led, monkeypatch):
    """pgvector stops an index scan after hnsw.max_scan_tuples candidates; a caller who can read only
    a few records must still get every one of them, not a silently short list."""
    led.relabel("doc://3", {"readers": ["group:rare"]}, reason="restricted")
    for s in range(20):
        if s != 3:
            led.relabel(f"doc://{s}", {"readers": ["group:other"]}, reason="restricted")
    led.create_ann_index(EMB.model, 256)
    import receiptdb.ledger as ledger_mod
    monkeypatch.setattr(ledger_mod, "ANN_MAX_SCAN_TUPLES", 20)  # make the index give up early, like a big corpus would
    led.conn.execute("SET enable_seqscan = off")        # and use it at all, on this small table
    led.ann_ef_search = 10                              # (the limit is checked between batches of ef)
    hits = led.search("topic17 words", EMB, Policy(principals=("group:rare",)), k=10)
    assert len(hits) == 10 and all(h.payload.startswith("topic3 ") for h in hits)
    assert [round(h.distance, 6) for h in hits] == sorted(round(h.distance, 6) for h in hits)


def test_ann_search_uses_the_index_even_with_stale_statistics(led, monkeypatch):
    """Right after a large ingest, before autovacuum analyzes, the planner thought few records were
    public and computed every distance instead of walking the index (20x slower). The ANN search's
    settings make the index the only way to get rows in distance order."""
    import receiptdb.ledger as ledger_mod
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 1000)  # 3,000 public embeddings count as "many": the index path
    ledger_mod._SELECTIVE_CACHE.clear()
    for t in ("records", "vectors", "edges"):
        led.conn.execute(f"ALTER TABLE {t} SET (autovacuum_enabled = false)")  # keep the statistics stale
    src = led.put_source("corpus", "wiki://corpus", {"trust": "verified", "license": "internal"})
    ids = led.derive_many([{"kind": "chunk", "payload": f"passage {i} about topic {i % 50}", "inputs": [src],
                            "transform": "split@1"} for i in range(3000)])
    led.embed_many(ids, EMB)
    led.create_ann_index(EMB.model, 256)
    captured = []
    orig = psycopg.Cursor.execute

    def capture(self, query, params=None, **kw):
        if "ORDER BY distance" in str(query):
            captured.append((str(query), params))
        return orig(self, query, params, **kw)
    psycopg.Cursor.execute = capture
    try:
        assert len(led.search_vector(EMB.embed("topic 7"), EMB.model, Policy(), 10)) == 10
    finally:
        psycopg.Cursor.execute = orig
    query, params = captured[0]
    # Through the search's own helper (M5-37): the settings reach the EXPLAIN the way they reach the search.
    plan = "\n".join(r["QUERY PLAN"] for r in led._ann_rows("EXPLAIN " + query, params, 100))
    assert "Index Scan using ann_" in plan, plan
    # No sort of the vectors: the only Sort is the relaxed form's re-rank of the k rows (an anonymous caller's
    # access leaves rows out), over the materialized CTE, never under the index scan.
    sorts = re.findall(r"(?:Incremental )?Sort  ", plan)
    assert len(sorts) <= 1 and (not sorts or ("Sort Key: ((s.distance + " in plan and "CTE Scan on s" in plan)), plan


def test_ann_settings_end_with_the_search_even_inside_the_callers_transaction(led):
    """Issue hunt H-001: inside a caller's transaction the search's own block is only a savepoint, and
    transaction-local settings outlive a savepoint's release. enable_sort = off and the hnsw settings
    must not stay in force for the rest of the caller's transaction."""
    src = led.put_source("corpus", "wiki://corpus", {"trust": "verified", "license": "internal"})
    ids = led.derive_many([{"kind": "chunk", "payload": f"passage {i} about topic {i % 20}", "inputs": [src],
                            "transform": "split@1"} for i in range(300)])
    led.embed_many(ids, EMB)
    led.create_ann_index(EMB.model, 256)
    before = {s: led.conn.execute("SELECT current_setting(%s) AS v", (s,)).fetchone()["v"]
              for s in ("enable_sort", "hnsw.iterative_scan", "hnsw.ef_search")}
    with led.conn.transaction():
        assert led.search_vector(EMB.embed("topic 7"), EMB.model, Policy(), 5)
        after = {s: led.conn.execute("SELECT current_setting(%s) AS v", (s,)).fetchone()["v"] for s in before}
    assert after == before, f"settings changed by the search: {before} -> {after}"


SETTINGS = ("enable_sort", "hnsw.iterative_scan", "hnsw.ef_search")


def _settings(led):
    return {s: led.conn.execute("SELECT current_setting(%s, true) AS v", (s,)).fetchone()["v"] for s in SETTINGS}


@pytest.fixture
def indexed(led, monkeypatch):
    import receiptdb.ledger as ledger_mod
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)  # the fixture's 200 embeddings count as "many": the index path
    ledger_mod._SELECTIVE_CACHE.clear()
    led.create_ann_index(EMB.model, 256)
    return led


@pytest.mark.parametrize("in_transaction", [False, True])
def test_a_failed_ann_search_leaves_no_setting_behind(indexed, in_transaction, monkeypatch):
    """M5-37: whether the settings went in a pipeline (autocommit, RECEIPTDB_ANN_PIPELINE=on) or a savepoint (a caller's
    transaction), a search that fails leaves none of them in force and the connection usable."""
    monkeypatch.setenv("RECEIPTDB_ANN_PIPELINE", "on")
    led = indexed
    led.search_vector(EMB.embed("topic 7"), EMB.model, Policy(), 5)  # loads the extension, so its settings read back
    before = _settings(led)
    import contextlib
    outer = led.conn.transaction() if in_transaction else contextlib.nullcontext()
    with outer:
        with pytest.raises(psycopg.errors.QueryCanceled):
            led._ann_rows(SELF_CANCELLED, {}, 77)
        if in_transaction:
            assert _settings(led) == before
    assert _settings(led) == before
    assert led.conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
    assert led.search_vector(EMB.embed("topic 7"), EMB.model, Policy(), 5)


def test_pipelined_search_matches_the_block(indexed, monkeypatch):
    """M5-37: the pipeline (RECEIPTDB_ANN_PIPELINE=on) and the transaction block (the default) give the same hits, in
    the same order, at the same distances, across the prepared-statement threshold."""
    led = indexed
    queries = [EMB.embed(f"topic{i % 20} subject {i}") for i in range(50)]
    monkeypatch.setenv("RECEIPTDB_ANN_PIPELINE", "on")
    piped = [[(h.record_id, h.distance) for h in led.search_vector(q, EMB.model, Policy(), 5)] for q in queries]
    monkeypatch.setenv("RECEIPTDB_ANN_PIPELINE", "off")
    blocked = [[(h.record_id, h.distance) for h in led.search_vector(q, EMB.model, Policy(), 5)] for q in queries]
    assert piped == blocked and all(piped)


def test_the_ann_settings_reach_the_statement_through_the_pipeline(indexed, monkeypatch):
    monkeypatch.setenv("RECEIPTDB_ANN_PIPELINE", "on")
    led = indexed
    [row] = led._ann_rows("SELECT current_setting('enable_sort') AS s, current_setting('hnsw.ef_search') AS ef, "
                          "current_setting('hnsw.iterative_scan') AS it", {}, 77)
    assert row == {"s": "off", "ef": "77", "it": "strict_order"}
    assert _settings(led)["enable_sort"] == "on"


def test_a_tenants_ann_ef_reaches_its_search(indexed, monkeypatch):
    """M5-37: ef_search is read per search from the request's schema, so a tenant's own setting reaches its searches
    and the default schema's reaches its own, on the same kind of connection."""
    try:
        tenant = Ledger.connect(schema="receipt_test_ann_tenant")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running")
    try:
        tenant.init_schema(reset=True)
        src = tenant.put_source("t", "doc://t", {"trust": "verified", "license": "internal"})
        tenant.embed_many(tenant.derive_many([{"kind": "chunk", "payload": f"topic{i} t", "inputs": [src],
                                               "transform": "split@1"} for i in range(30)]), EMB)
        tenant.create_ann_index(EMB.model, 256, ef_search=40)
        seen = []
        orig = Ledger._ann_rows

        def spy(self, statement, params, ef, **kw):
            [row] = orig(self, "SELECT current_setting('hnsw.ef_search') AS ef", {}, ef)
            seen.append((self.schema(), row["ef"]))
            return orig(self, statement, params, ef, **kw)
        monkeypatch.setattr(Ledger, "_ann_rows", spy)
        assert tenant.search_vector(EMB.embed("topic 3"), EMB.model, Policy(), 5)
        assert indexed.search_vector(EMB.embed("topic 3"), EMB.model, Policy(), 5)
        assert seen == [(tenant.schema(), "40"), (indexed.schema(), "100")]
    finally:
        tenant.close()


# ---------------------------------------------------------------- lifecycle (M1-24: H-005, FB2-1 to FB2-4)

def ann_name(model: str) -> str:
    from receiptdb.ledger import _ann_name
    return _ann_name(model)


def bulk_vectors(led, n: int, model: str = EMB.model, dim: int = EMB.dim) -> None:
    """`n` embedding records with random vectors, straight into the tables: only the index build matters."""
    led.conn.execute(
        """WITH ids AS (SELECT 'bulk' || g AS id, g FROM generate_series(1, %(n)s) g),
             rec AS (INSERT INTO records (id, kind, payload, transform, trust, license, license_rank, ai_generated, pii,
                                          origins, embedding_model)
                     SELECT id, 'embedding', '', 'embed:' || %(model)s, 3, 'internal', 0, false, false, '{}', %(model)s
                     FROM ids RETURNING id)
           INSERT INTO vectors (id, model, embedding)
           SELECT id, %(model)s, (SELECT array_agg(random()) FROM generate_series(1, %(dim)s))::halfvec FROM rec""",
        {"n": n, "model": model, "dim": dim})


def test_index_state_is_reported_and_needed_above_the_threshold(led, monkeypatch):
    import receiptdb.ledger as ledger_mod
    state = led.ann_index_state()
    assert state["model"] == EMB.model and state["state"] == "missing" and not state["needed"]  # 200 vectors
    assert state["dim"] == EMB.dim and state["threshold"] == ledger_mod.INDEX_NEEDED_ROWS
    monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 100)
    assert led.ann_index_state()["needed"]
    assert led.ann_index_state(count=True)["vectors"] == 200
    result = led.create_ann_index(EMB.model)                     # dim comes from the model's recorded dimension
    assert result["state"] == "ready" and result["dim"] == EMB.dim and result["vectors"] == 200
    state = led.ann_index_state()
    assert state["state"] == "ready" and not state["needed"]
    assert led.create_ann_index(EMB.model)["state"] == "ready"   # idempotent
    led.drop_ann_index(EMB.model)
    assert led.ann_index_state()["state"] == "missing"


def test_state_before_anything_is_embedded(led):
    from receiptdb.ledger import INDEX_NEEDED_ROWS
    led.init_schema(reset=True)
    assert led.ann_index_state() == {"model": None, "state": "none", "needed": False, "threshold": INDEX_NEEDED_ROWS,
                                     "leftover": False, "building": False}
    with pytest.raises(Exception, match="no .* vectors to index"):
        led.create_ann_index("nothing-yet")
    with pytest.raises(Exception, match="no .* vectors to index"):
        led.create_ann_index("nothing-yet", 10)  # a dimension doesn't make a model with no vectors indexable


def test_a_dimension_other_than_the_models_is_refused(led):
    with pytest.raises(Exception, match="dimension 256, not 10"):
        led.create_ann_index(EMB.model, 10)
    assert led.ann_index_state(EMB.model)["state"] == "missing"


def test_a_build_runs_concurrently_so_writes_keep_working(led):
    """FB2-3: the build takes ShareUpdateExclusiveLock (CONCURRENTLY), never ShareLock, so an insert into
    `vectors` during the build doesn't wait for it."""
    import threading

    bulk_vectors(led, 20_000)
    builder = Ledger.connect(schema="receipt_test_ann")
    errors: list = []

    def build():
        try:
            builder.create_ann_index(EMB.model)
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    t = threading.Thread(target=build)
    t.start()
    modes: set[str] = set()
    states: set[str] = set()
    writes = 0
    led.conn.execute("SET lock_timeout = '2s'")
    try:
        while t.is_alive():
            for r in led.conn.execute(
                    "SELECT mode FROM pg_locks l JOIN pg_class c ON c.oid = l.relation WHERE c.relname = 'vectors' "
                    "AND l.pid = %s", (builder.conn.info.backend_pid,)):
                modes.add(r["mode"])
            states.add(led.ann_index_state()["state"])
            led.conn.execute(  # a write during the build: with a locking build this would wait and time out
                "WITH r AS (INSERT INTO records (id, kind, payload, transform, trust, license, license_rank, ai_generated, pii, "
                "origins, embedding_model) VALUES (%(id)s, 'embedding', '', 'embed:m', 3, 'internal', 0, false, false, '{}', %(m)s) "
                "RETURNING id) INSERT INTO vectors (id, model, embedding) SELECT id, %(m)s, %(v)s::halfvec FROM r",
                {"id": f"during{writes}", "m": EMB.model, "v": str([0.5] * EMB.dim)})
            writes += 1
    finally:
        led.conn.execute("RESET lock_timeout")
        t.join()
        builder.close()
    assert not errors, errors
    assert "ShareLock" not in modes and "ShareUpdateExclusiveLock" in modes, modes
    assert "building" in states and writes > 0
    assert led.ann_index_state()["state"] == "ready"
    assert len(led.search("topic3 item4", EMB, k=10)) == 10


@pytest.mark.timing
def test_a_second_builder_finds_it_building(led):
    """One build per model across processes: the second returns `building` instead of building twice."""
    other = Ledger.connect(schema="receipt_test_ann")
    try:
        assert other.conn.execute("SELECT pg_try_advisory_lock(hashtext('receiptdb:ann'), "
                                  "hashtext(current_schema() || ':' || %s)) AS ok", (EMB.model,)).fetchone()["ok"]
        assert led.ann_index_state()["state"] == "building"
        assert led.create_ann_index(EMB.model)["state"] == "building"
        assert led._ann_index_valid(EMB.model) is None                       # nothing was built
    finally:
        other.close()  # releases the lock
    for _ in range(100):  # the server ends the closed connection's backend, and drops its lock, a moment later
        if led.ann_index_state()["state"] == "missing":
            break
        time.sleep(0.05)
    assert led.ann_index_state()["state"] == "missing"
    assert led.create_ann_index(EMB.model)["state"] == "ready"


def test_an_invalid_index_is_reported_and_replaced(led):
    """A failed CONCURRENTLY build leaves an invalid index (unusable, and `IF NOT EXISTS` would keep it)."""
    name = ann_name(EMB.model)
    with pytest.raises(psycopg.DataError):  # a build that fails half-way: here, on a wrong dimension
        led.conn.execute(f"CREATE INDEX CONCURRENTLY {name} ON vectors USING hnsw ((embedding::halfvec(999)) "
                         f"halfvec_cosine_ops) WHERE model = '{EMB.model}'")
    assert led._ann_index_valid(EMB.model) is False
    assert led.ann_index_state()["state"] == "invalid"
    assert len(led.search("topic3 item4", EMB, k=10)) == 10                 # search still works (exactly)
    assert led.create_ann_index(EMB.model)["state"] == "ready"
    assert led.ann_index_state()["state"] == "ready"
    assert led.conn.execute("SELECT indisvalid FROM pg_index WHERE indexrelid = %s::regclass", (name,)).fetchone()["indisvalid"]


def test_a_build_inside_a_transaction_falls_back_to_a_locking_build(led):
    with led.conn.transaction():
        assert led.create_ann_index(EMB.model)["state"] == "ready"      # CONCURRENTLY is impossible here
    assert led.ann_index_state()["state"] == "ready"


def test_a_restricted_caller_is_searched_filter_first_without_an_index(led):
    """FB2-1: a caller who can read little used to get the plain exact scan when there was no index."""
    import receiptdb.ledger as ledger_mod
    src = led.put_source("private", "doc://private", {"trust": "verified", "license": "internal", "readers": [["group:few"]]})
    ids = [led.derive("chunk", f"secret item {i}", [src], "split@1") for i in range(3)]
    for c in ids:
        led.embed(c, EMB)
    ledger_mod._SELECTIVE_CACHE.clear()
    policy = Policy(principals=("group:few",))
    assert led._few_readable(policy, EMB.model)
    hits = led.search("secret item", EMB, policy, k=3)
    assert {h.record_id for h in hits} == set(ids)                      # the nearest, found through the filter
    other = led.search("secret item", EMB, Policy(principals=("group:other",)), k=10)
    assert not {h.record_id for h in other} & set(ids)                  # and only for who may read them


def test_a_slow_exact_search_is_logged_and_reported(led, caplog, monkeypatch):
    import logging

    import receiptdb.ledger as ledger_mod
    monkeypatch.setattr(ledger_mod, "SLOW_EXACT_SEARCH", 0.0)
    ledger_mod._SLOW_LOGGED.clear()
    needed: list[str] = []
    led.on_index_needed = needed.append
    everything = Policy(bypass_acl=True)  # no filter at all: the whole corpus is scanned exactly
    with caplog.at_level(logging.WARNING, logger="receiptdb.ledger"):
        led.search("topic3 item4", EMB, everything, k=3)
        led.search("topic3 item4", EMB, everything, k=3)
    assert needed == [EMB.model, EMB.model]
    assert sum("no search index" in r.message for r in caplog.records) == 1   # rate-limited per schema
    led.create_ann_index(EMB.model)
    needed.clear()
    led.search("topic3 item4", EMB, everything, k=3)
    assert needed == []                                                      # indexed: nothing to report


def test_a_build_gets_the_memory_its_graph_needs_up_to_the_setting(led, monkeypatch):
    """Issue P-3: every build path left maintenance_work_mem at the server's (64 MB on stock Postgres), where
    a 1M-vector graph doesn't fit: 26 min against 4-6 min at 2 GB. GH-7: the need is pgvector's own allocation (1,738
    bytes a vector at 384 dimensions and m=24 on one core), plus 5% and 64 MB, and the ask is
    min(need, max(cap, server's)): never more than the need, never less than the server's where the graph needs it."""
    server_mb = int(led.conn.execute("SELECT setting FROM pg_settings WHERE name = 'maintenance_work_mem'").fetchone()["setting"]) // 1024
    monkeypatch.setenv("RECEIPTDB_INDEX_BUILD_MEMORY_MB", "2048")
    assert led._build_memory(2_000_000, 384, 24) == {"memory": "2048MB", "needed_mb": 3544, "cap": "setting",
                                                     "server_mb": server_mb}       # capped by the setting
    assert led._build_memory(1_000_000, 384, 24)["memory"] == "1804MB"           # the need (1,496 before GH-7: 13.5% short)
    led.conn.execute("SET maintenance_work_mem = '512MB'")                       # a server setting above the need...
    assert led._build_memory(200_000, 384, 16)["memory"] == "360MB"              # ...asks the need, not the setting
    monkeypatch.setenv("RECEIPTDB_INDEX_BUILD_MEMORY_MB", "256")                 # above the cap, below the need:
    assert led._build_memory(1_000_000, 384, 24) == {"memory": "512MB", "needed_mb": 1804, "cap": "server",
                                                     "server_mb": 512}             # the server's own
    monkeypatch.setenv("RECEIPTDB_INDEX_BUILD_MEMORY_MB", "0")
    assert led._build_memory(1_000_000, 384, 24)["memory"] is None               # 0: leave the server's
    assert led._build_memory(10, 384, 16, "1GB")["cap"] == "caller"
    led.conn.execute("RESET maintenance_work_mem")
    monkeypatch.setenv("RECEIPTDB_INDEX_BUILD_MEMORY_MB", "2048")
    out = led.create_ann_index(EMB.model, EMB.dim)
    assert out["state"] == "ready" and out["maintenance_work_mem"] == led._build_memory(200, EMB.dim, 16)["memory"]
    assert out["build"]["in_memory"] is True and out["build"]["cap"] == "setting" and not out["build"]["serial_retry"]
    assert led.conn.execute("SHOW maintenance_work_mem").fetchone()["maintenance_work_mem"] == f"{server_mb}MB"  # put back after


@pytest.mark.parametrize("concurrently", [True, False])
def test_a_build_short_of_shared_memory_is_retried_without_parallel_workers(led, monkeypatch, concurrently):
    """A larger build memory makes parallel builds use dynamic shared memory, which a container's 64 MB /dev/shm
    may not have: such a build is retried once, in local memory, without parallel workers."""
    monkeypatch.setenv("RECEIPTDB_INDEX_BUILD_MEMORY_MB", "2048")
    led.conn.execute("SET maintenance_work_mem = '1MB'")  # below what even this small graph gets, so the build raises it
    execute, seen = led.conn.execute, []

    def short_once(query, params=None, **kw):
        text = query if isinstance(query, str) else query.as_string(led.conn)
        seen.append(text)
        if "CREATE INDEX" in text and sum("CREATE INDEX" in s for s in seen) == 1:
            raise psycopg.errors.DiskFull('could not resize shared memory segment "/PostgreSQL.1" to 2144374272 bytes: '
                                          "No space left on device")
        return execute(query, params, **kw)

    monkeypatch.setattr(led.conn, "execute", short_once)
    assert led.create_ann_index(EMB.model, EMB.dim, concurrently=concurrently)["state"] == "ready"
    assert sum("CREATE INDEX" in s for s in seen) == 2
    assert any("max_parallel_maintenance_workers = 0" in s for s in seen)
    monkeypatch.undo()
    assert led.ann_index_state(EMB.model)["state"] == "ready"


def test_a_build_the_caller_configured_is_not_retried(led, monkeypatch):
    execute = led.conn.execute

    def short(query, params=None, **kw):
        if "CREATE INDEX" in (query if isinstance(query, str) else query.as_string(led.conn)):
            raise psycopg.errors.DiskFull("could not resize shared memory segment: No space left on device")
        return execute(query, params, **kw)

    monkeypatch.setattr(led.conn, "execute", short)
    with pytest.raises(psycopg.errors.DiskFull):
        led.create_ann_index(EMB.model, EMB.dim, maintenance_work_mem="1GB")


# ---------------------------------------------------------------- M5-42: an index built small, as the corpus grows
# The breadth (ef_search, a query-time setting) follows the index's own size estimate unless someone set it; the graph
# (m, ef_construction) is reported as outgrown and never rebuilt unasked. The 500k threshold is patched down to 300.

OTHER = "other-model@v1"


@pytest.fixture
def grown(led, monkeypatch):
    import receiptdb.ledger as ledger_mod
    monkeypatch.setattr(ledger_mod, "ANN_LARGE_ROWS", 300)
    monkeypatch.setattr(ledger_mod, "_BREADTH_LOGGED", set())
    monkeypatch.setattr(ledger_mod, "_OUTGROWN_LOGGED", set())
    # Autoanalyze must not run in the middle of a test: it moves the estimate the tests are about.
    led.conn.execute("ALTER TABLE vectors SET (autovacuum_enabled = false)")
    return led


def _setting(led, key: str):
    row = led.conn.execute("SELECT value FROM settings WHERE key = %s", (key,)).fetchone()
    return row["value"] if row else None


def _index_oid(led, model: str = EMB.model) -> int:
    return led.conn.execute("SELECT to_regclass(quote_ident(current_schema()) || '.' || %s)::oid AS o",
                            (ann_name(model),)).fetchone()["o"]


def _searched_ef(led, monkeypatch, model: str = EMB.model) -> list[int]:
    """The breadths a search hands `_ann_rows`, the statement's `hnsw.ef_search`."""
    import receiptdb.ledger as ledger_mod
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)  # the index path, not filter-first
    seen: list[int] = []
    orig = Ledger._ann_rows

    def spy(self, statement, params, ef, **kw):
        seen.append(ef)
        return orig(self, statement, params, ef, **kw)
    monkeypatch.setattr(Ledger, "_ann_rows", spy)
    led.search_vector([0.5] * EMB.dim, model, Policy(), 5, side_index=model != EMB.model)
    monkeypatch.setattr(Ledger, "_ann_rows", orig)
    return seen


def test_the_breadth_follows_the_corpus_at_analyze_without_a_rebuild(grown, monkeypatch, caplog):
    led = grown
    built = led.create_ann_index(EMB.model)                                      # 200 vectors: the small pick
    assert (built["m"], built["ef_construction"], built["ef_search"]) == (16, 128, 100)
    assert _setting(led, f"ann_ef:{EMB.model}") is None                           # the pick is not stored as a setting
    assert json.loads(_setting(led, f"ann_built:{EMB.model}"))["vectors"] == 200
    oid = _index_oid(led)
    state = led.ann_index_state()
    assert (state["ef_search"], state["ef_source"], state["outgrown"]) == (100, "corpus", False)
    bulk_vectors(led, 300)
    led.conn.execute("ANALYZE vectors")
    with caplog.at_level("INFO", logger="receiptdb.ledger"):
        assert _searched_ef(led, monkeypatch) == [400]
        assert _searched_ef(led, monkeypatch) == [400]
        state = led.ann_index_state()
    assert (state["ef_search"], state["ef_source"]) == (400, "corpus")
    assert state["outgrown"] and state["built_vectors"] == 200 and state["vectors_estimate"] == 500
    assert (state["m"], state["ef_construction"]) == (16, 128)
    assert _index_oid(led) == oid                                                 # nothing rebuilt
    changed = [r for r in caplog.records if "search breadth" in r.getMessage()]
    assert len(changed) == 1 and "400" in changed[0].getMessage()                 # once per change, not per search
    assert len([r for r in caplog.records if "outgrown" in r.getMessage()]) == 1


def test_an_insert_only_vacuum_leaves_the_estimate(grown, monkeypatch):
    """pgvector's hnswvacuumcleanup returns no statistics when nothing was deleted, so an insert-only VACUUM leaves the
    index's reltuples where the build put it (pgvector 0.8, Fable's probe 2026-11-01): the breadth moves at ANALYZE."""
    led = grown
    led.create_ann_index(EMB.model)
    bulk_vectors(led, 300)
    led.conn.execute("VACUUM vectors")
    assert led.ann_index_state()["ef_search"] == 100 and _searched_ef(led, monkeypatch) == [100]
    led.conn.execute("ANALYZE vectors")
    assert led.ann_index_state()["ef_search"] == 400


def test_a_breadth_or_graph_someone_chose_wins(grown, monkeypatch):
    led = grown
    led.create_ann_index(EMB.model, ef_search=150)
    assert _setting(led, f"ann_ef:{EMB.model}") == "150"
    assert json.loads(_setting(led, f"ann_built:{EMB.model}"))["ef_search_chosen"] is True
    bulk_vectors(led, 300)
    led.conn.execute("ANALYZE vectors")
    state = led.ann_index_state()
    assert (state["ef_search"], state["ef_source"]) == (150, "setting") and _searched_ef(led, monkeypatch) == [150]
    led.ann_ef_search = 77
    assert led.ann_index_state()["ef_source"] == "connection" and _searched_ef(led, monkeypatch) == [77]
    led.ann_ef_search = None
    led.create_ann_index(EMB.model, m=16, ef_construction=64, rebuild=True)       # the operator's own graph
    state = led.ann_index_state()
    assert not state["outgrown"] and state["ef_search"] == 150                    # and the chosen breadth kept


def test_the_estimate_falls_back_to_the_builds_count():
    from receiptdb.ledger import _corpus_rows
    built = json.dumps({"vectors": 1234})
    assert _corpus_rows({"ann_rows": "-1", "ann_built:m": built}, "m") == 1234
    assert _corpus_rows({"ann_rows": "5000", "ann_built:m": built}, "m") == 5000
    assert _corpus_rows({}, "m") == 0


def test_a_prune_rebuild_keeps_an_operators_breadth(grown):
    led = grown
    led.create_ann_index(EMB.model, ef_search=150)
    for s in (1, 2, 3):
        led.retract(f"doc://{s}", "withdrawn")                                    # 30 of 200: past the 10% share
    assert led.prune_index(EMB.model)[EMB.model]["rebuilt"]
    assert _setting(led, f"ann_ef:{EMB.model}") == "150"
    assert json.loads(_setting(led, f"ann_built:{EMB.model}"))["ef_search_chosen"] is True
    led.create_ann_index(EMB.model, rebuild=True, ef_search=None)                 # still chosen: nothing says otherwise
    assert _setting(led, f"ann_ef:{EMB.model}") == "150"


def test_a_breadth_given_to_a_kept_index_is_kept_by_its_rebuild(grown):
    led = grown
    led.create_ann_index(EMB.model)
    led.create_ann_index(EMB.model, ef_search=150)                                # the index kept, the breadth stored
    led.create_ann_index(EMB.model, rebuild=True)
    assert _setting(led, f"ann_ef:{EMB.model}") == "150"


def test_a_prune_rebuild_of_a_picked_breadth_stores_none(grown):
    led = grown
    led.create_ann_index(EMB.model)
    for s in (1, 2, 3):
        led.retract(f"doc://{s}", "withdrawn")
    assert led.prune_index(EMB.model)[EMB.model]["rebuilt"]
    assert _setting(led, f"ann_ef:{EMB.model}") is None


def test_an_old_auto_pick_is_honoured_until_the_next_build_clears_it(grown):
    """Before M5-42 every build stored its picked ef_search, indistinguishable from an operator's: such a row (one with
    no ann_built beside it) is kept as it is until the next build, which clears it."""
    led = grown
    led.create_ann_index(EMB.model)
    led.conn.execute("DELETE FROM settings WHERE key = %s", (f"ann_built:{EMB.model}",))
    led.conn.execute("INSERT INTO settings (key, value) VALUES (%s, '100')", (f"ann_ef:{EMB.model}",))
    bulk_vectors(led, 300)
    led.conn.execute("ANALYZE vectors")
    assert (led.ann_index_state()["ef_search"], led.ann_index_state()["ef_source"]) == (100, "setting")
    built = led.create_ann_index(EMB.model, rebuild=True)
    assert (built["m"], built["ef_search"]) == (24, 400)
    assert _setting(led, f"ann_ef:{EMB.model}") is None
    state = led.ann_index_state()
    assert (state["ef_search"], state["ef_source"], state["outgrown"]) == (400, "corpus", False)


def test_each_model_and_schema_reads_its_own_indexs_estimate(grown, monkeypatch):
    led = grown
    bulk_vectors(led, 400, model=OTHER)
    led.conn.execute("INSERT INTO settings (key, value) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                     (f"embedding_dim:{OTHER}", str(EMB.dim)))
    led.create_ann_index(EMB.model)
    led.create_ann_index(OTHER)
    led.conn.execute("ANALYZE vectors")
    assert led.ann_index_state(EMB.model)["ef_search"] == 100                     # 200 vectors
    assert led.ann_index_state(OTHER)["ef_search"] == 400                         # 400, past the patched 300
    try:
        tenant = Ledger.connect(schema="receipt_test_ann_tenant")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running")
    try:
        tenant.init_schema(reset=True)
        bulk_vectors(tenant, 30, model=OTHER)                                     # the same index name, another schema
        tenant.conn.execute("INSERT INTO settings (key, value) VALUES (%s, %s) ON CONFLICT DO NOTHING",
                            (f"embedding_dim:{OTHER}", str(EMB.dim)))
        tenant.create_ann_index(OTHER)
        tenant.conn.execute("ANALYZE vectors")
        assert tenant.ann_index_state(OTHER)["vectors_estimate"] == 30
        assert led.ann_index_state(OTHER)["vectors_estimate"] == 400
    finally:
        tenant.close()


def test_index_build_leaves_an_outgrown_index_and_names_the_rebuild(grown, capsys):
    from receiptdb import cli
    led = grown
    led.create_ann_index(EMB.model)
    oid = _index_oid(led)
    bulk_vectors(led, 300)
    led.conn.execute("ANALYZE vectors")
    cli.main(["--schema", led.schema(), "index", "build"])
    out = capsys.readouterr().out
    assert "is ready" in out and "--rebuild" in out and _index_oid(led) == oid
    cli.main(["--schema", led.schema(), "index", "status"])
    out = capsys.readouterr().out
    assert "built at 200 vectors with m=16" in out and "--rebuild" in out
    cli.main(["--schema", led.schema(), "index", "build", "--rebuild"])
    out = capsys.readouterr().out
    assert "rebuilt the" in out and "m=24, ef_construction=256" in out
    assert not led.ann_index_state()["outgrown"]


def test_the_large_pick():
    """The parameters the corpus's size picks either side of ANN_LARGE_ROWS (ef_construction 256 from 500k: Joel,
    2026-11-04; 128 below: GH-20, Joel, 2026-12-04)."""
    from receiptdb.ledger import ANN_LARGE_ROWS, _ann_pick
    assert ANN_LARGE_ROWS == 500_000
    assert _ann_pick(499_999) == (16, 128, 100)
    assert _ann_pick(500_000) == (24, 256, 400)
    assert _ann_pick(0) == (16, 128, 100) and _ann_pick(10_000_000) == (24, 256, 400)


@pytest.mark.parametrize("how", ["concurrently", "not_concurrently", "in_transaction"])
def test_an_index_built_at_the_earlier_small_pick_is_left_alone(grown, monkeypatch, capsys, how):
    """GH-20 changes the pick, not indexes already built: one built at the earlier small pick (16, 64), nobody's
    choice, stays as it is through a build that names nothing (concurrently, not, or inside a transaction),
    `receipt index build` and the status, which report the graph it was built with. Rebuilding it is GH-18's."""
    import receiptdb.ledger as ledger_mod
    from receiptdb import cli
    led = grown
    pick = ledger_mod._ann_pick
    monkeypatch.setattr(ledger_mod, "_ann_pick", lambda rows: (16, 64, 100) if rows < ledger_mod.ANN_LARGE_ROWS else pick(rows))
    built = led.create_ann_index(EMB.model)                                      # 200 vectors, before GH-20
    assert (built["m"], built["ef_construction"]) == (16, 64)
    monkeypatch.setattr(ledger_mod, "_ann_pick", pick)
    oid = _index_oid(led)
    if how == "in_transaction":
        with led.conn.transaction():
            again = led.create_ann_index(EMB.model)                              # names nothing: keeps it
    else:
        again = led.create_ann_index(EMB.model, concurrently=how == "concurrently")
    assert (again["state"], again["m"], again["ef_construction"]) == ("ready", 16, 64) and _index_oid(led) == oid
    assert not again["replaced"] and not again["adopted"]
    state = led.ann_index_state()
    assert (state["state"], state["m"], state["ef_construction"], state["outgrown"]) == ("ready", 16, 64, False)
    capsys.readouterr()
    cli.main(["--schema", led.schema(), "index", "build"])
    out = capsys.readouterr().out
    assert "index is ready" in out and "built the" not in out and "ef_construction=128" not in out, out
    cli.main(["--schema", led.schema(), "index", "build", "--json"])
    said = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert (said["state"], said["m"], said["ef_construction"]) == ("ready", 16, 64), said
    assert _index_oid(led) == oid
    assert json.loads(_setting(led, f"ann_built:{EMB.model}"))["ef_construction"] == 64


def test_config_check_warns_of_an_outgrown_index(grown, capsys, monkeypatch):
    from receiptdb import cli
    led = grown
    led.create_ann_index(EMB.model)
    bulk_vectors(led, 300)
    led.conn.execute("ANALYZE vectors")
    monkeypatch.setenv("RECEIPTDB_SCHEMA", led.schema())
    try:
        cli.main(["config", "check"])
    except SystemExit:
        pass
    out = capsys.readouterr().out
    assert "warning: the hash-bow@v1 search index; built at 200 vectors with m=16" in out and "--rebuild" in out


def test_a_breadth_given_to_a_pre_m5_42_index_survives_its_rebuild(grown):
    """An index built before M5-42 has no ann_built; a breadth given to it now must not read as an old auto-pick."""
    led = grown
    led.create_ann_index(EMB.model)
    led.conn.execute("DELETE FROM settings WHERE key = %s", (f"ann_built:{EMB.model}",))
    led.create_ann_index(EMB.model, ef_search=150)                                # the index kept
    assert json.loads(_setting(led, f"ann_built:{EMB.model}")) == {"vectors": None, "ef_search_chosen": True}
    assert led.ann_index_state()["ef_search"] == 150
    led.create_ann_index(EMB.model, rebuild=True)
    assert _setting(led, f"ann_ef:{EMB.model}") == "150"


def test_index_build_taking_over_a_failed_build_keeps_the_operators_flags(grown, capsys, monkeypatch):
    """When another process's build was running and then failed, ours replaces its leftover with the same flags."""
    from receiptdb import cli
    led = grown
    missing = {"model": EMB.model, "state": "missing", "needed": True, "leftover": False, "building": False}
    invalid = {**missing, "state": "invalid"}
    # read at the start, again once the build turn is the command's (GH-14), after the other build ended, and again
    # in the turn before the build that takes over
    states = iter([missing, missing, invalid, invalid])
    calls: list[dict] = []

    def fake_create(self, model, dim=None, **kw):
        calls.append(kw)
        return {"model": model, "state": "building" if len(calls) == 1 else "ready", "vectors": 200, "m": kw.get("m"),
                "ef_construction": kw.get("ef_construction")}
    monkeypatch.setattr(Ledger, "ann_index_state", lambda self, model=None, count=False: next(states))
    monkeypatch.setattr(Ledger, "create_ann_index", fake_create)
    monkeypatch.setattr("time.sleep", lambda s: None)
    cli.main(["--schema", led.schema(), "index", "build", "--m", "20", "--ef-construction", "90", "--ef-search", "150",
              "--maintenance-work-mem", "512MB", "--parallel-workers", "2"])
    assert len(calls) == 2
    want = {"m": 20, "ef_construction": 90, "ef_search": 150, "maintenance_work_mem": "512MB", "parallel_workers": 2}
    assert all({k: c.get(k) for k in want} == want for c in calls)
    assert "built the" in capsys.readouterr().out


def test_an_outgrown_pre_m5_42_index_reads_naturally(grown, caplog):
    led = grown
    led.create_ann_index(EMB.model)
    led.conn.execute("DELETE FROM settings WHERE key = %s", (f"ann_built:{EMB.model}",))
    led.create_ann_index(EMB.model, ef_search=150)                                # ann_built with vectors: null
    bulk_vectors(led, 300)
    led.conn.execute("ANALYZE vectors")
    with caplog.at_level("WARNING", logger="receiptdb.ledger"):
        assert led.ann_index_state()["outgrown"]
    [msg] = [r.getMessage() for r in caplog.records if "outgrown" in r.getMessage()]
    assert "built at a size not recorded (before M5-42) with m=16" in msg and "None" not in msg


# ---------------------------------------------------- an index no build recorded (FZ: a build's client died at its end)

def _hand_made(led, predicate: str = "AND NOT retired", options: str = "WITH (m = 8, ef_construction = 40)") -> int:
    """The index a build leaves when its client dies after PostgreSQL finished it: valid, and no `ann_dim` recorded."""
    led.conn.execute(f"CREATE INDEX CONCURRENTLY {ann_name(EMB.model)} ON vectors USING hnsw ((embedding::halfvec({EMB.dim})) "
                     f"halfvec_cosine_ops) {options} WHERE model = '{EMB.model}' {predicate}")
    assert led._ann_index_valid(EMB.model) is True and _setting(led, f"ann_dim:{EMB.model}") is None
    return _index_oid(led)


@pytest.mark.parametrize("in_transaction", [False, True])
def test_a_valid_index_no_build_recorded_is_not_ready_and_the_next_build_adopts_it(led, monkeypatch, in_transaction):
    oid = _hand_made(led)
    state = led.ann_index_state()
    assert state["state"] == "invalid" and "m" not in state                  # not `ready`: search doesn't use it
    assert _searched_ef(led, monkeypatch) == []                                # exact
    if in_transaction:
        with led.conn.transaction():
            result = led.create_ann_index(EMB.model)
    else:
        result = led.create_ann_index(EMB.model)
    assert result["state"] == "ready" and result["adopted"] and not result["replaced"]
    assert (result["m"], result["ef_construction"]) == (8, 40)                 # its own graph, as built
    assert _index_oid(led) == oid                                              # kept, not built again
    assert _setting(led, f"ann_dim:{EMB.model}") == str(EMB.dim)
    assert json.loads(_setting(led, f"ann_built:{EMB.model}")) == {
        "vectors": 200, "m": 8, "ef_construction": 40, "m_chosen": False, "ef_search_chosen": False,
        "build": unknown_build()}                                   # nobody saw that build end: in_memory null (GH-7)
    state = led.ann_index_state()
    assert state["state"] == "ready" and (state["m"], state["ef_construction"]) == (8, 40)
    assert len(_searched_ef(led, monkeypatch)) == 1                            # the index
    assert len(led.search("topic3 item4", EMB, k=10)) == 10
    again = led.create_ann_index(EMB.model)                                    # recorded now: kept as any ready index
    assert again["state"] == "ready" and not again["adopted"] and _index_oid(led) == oid


def test_an_adopted_index_keeps_a_breadth_given_now(led):
    _hand_made(led, options="")
    result = led.create_ann_index(EMB.model, ef_search=150)
    assert result["adopted"] and (result["m"], result["ef_construction"]) == (16, 64)  # pgvector's defaults
    assert _setting(led, f"ann_ef:{EMB.model}") == "150"
    assert json.loads(_setting(led, f"ann_built:{EMB.model}"))["ef_search_chosen"] is True
    assert led.ann_index_state()["ef_search"] == 150


@pytest.mark.parametrize("in_transaction", [False, True])
def test_an_unrecorded_index_search_could_not_use_is_replaced(led, in_transaction):
    """Under the model's index name but not the index a build makes (here, retired vectors left in): built again."""
    oid = _hand_made(led, predicate="")
    assert led.ann_index_state()["state"] == "invalid"
    if in_transaction:
        with led.conn.transaction():
            result = led.create_ann_index(EMB.model)
    else:
        result = led.create_ann_index(EMB.model)
    assert result["state"] == "ready" and not result["adopted"]
    assert _index_oid(led) != oid and led.ann_index_state()["state"] == "ready"
    pred = led.conn.execute("SELECT pg_get_expr(indpred, indrelid) AS p FROM pg_index WHERE indexrelid = %s",
                            (_index_oid(led),)).fetchone()["p"]
    assert "NOT retired" in pred


def test_index_build_adopts_an_unrecorded_index_and_rebuild_replaces_it(led, capsys):
    from receiptdb import cli
    oid = _hand_made(led)
    cli.main(["--schema", led.schema(), "index", "status"])
    assert "the hash-bow@v1 index is invalid" in capsys.readouterr().out
    cli.main(["--schema", led.schema(), "index", "build"])
    assert "adopted the hash-bow@v1 index over 200 vectors" in capsys.readouterr().out
    assert _index_oid(led) == oid and led.ann_index_state()["state"] == "ready"
    led.conn.execute("DELETE FROM settings WHERE key LIKE 'ann_%%'")             # unrecorded again
    cli.main(["--schema", led.schema(), "index", "build", "--rebuild", "--m", "12"])
    assert "rebuilt the hash-bow@v1 index" in capsys.readouterr().out
    assert _index_oid(led) != oid and led.ann_index_state()["m"] == 12


def test_a_build_whose_client_is_killed_is_adopted_by_the_next(led):
    """The real thing: the builder's process is killed mid-build (a Job's deadline, an OOM kill, a node drain).
    PostgreSQL finishes the CONCURRENTLY build anyway; nothing recorded it, so it isn't `ready` until the next build
    adopts it."""
    import os
    import signal
    import subprocess
    import sys

    bulk_vectors(led, 20_000)
    script = ("import sys; from receiptdb import Ledger; "
              "Ledger.connect(schema=sys.argv[1]).create_ann_index(sys.argv[2], maintenance_work_mem='64MB')")
    proc = subprocess.Popen([sys.executable, "-c", script, led.schema(), EMB.model], env=os.environ.copy())
    pid = None
    try:
        deadline = time.monotonic() + 60
        while pid is None and time.monotonic() < deadline:  # the build has started: its index is in the catalog
            assert proc.poll() is None, "the build ended before it could be killed"
            row = led.conn.execute(
                "SELECT a.pid FROM pg_stat_activity a WHERE a.query LIKE 'CREATE INDEX CONCURRENTLY%%' "
                "AND a.datname = current_database() AND a.pid <> pg_backend_pid()").fetchone()
            if row is not None and led._ann_index_valid(EMB.model) is False:
                pid = row["pid"]
            time.sleep(0.01)
        assert pid is not None, "the build never started"
    finally:
        proc.send_signal(signal.SIGKILL)
        proc.wait()
    assert led.ann_index_state()["state"] in ("building", "invalid")           # its backend builds on, holding the lock
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline and led.conn.execute(
            "SELECT 1 FROM pg_stat_activity WHERE pid = %s", (pid,)).fetchone() is not None:
        time.sleep(0.05)
    assert led._ann_index_valid(EMB.model) is True                             # PostgreSQL finished it
    assert _setting(led, f"ann_dim:{EMB.model}") is None                       # and nothing recorded it
    assert led.ann_index_state()["state"] == "invalid"
    oid = _index_oid(led)
    result = led.create_ann_index(EMB.model)
    assert result["adopted"] and _index_oid(led) == oid
    assert led.ann_index_state()["state"] == "ready"


def test_an_orphan_of_another_graph_than_the_one_asked_for_is_replaced(led):
    """A build given a graph isn't answered with another: the unrecorded index is adopted only when it is that graph,
    and then as the operator's choice."""
    oid = _hand_made(led)                                                      # m=8, ef_construction=40
    result = led.create_ann_index(EMB.model, m=12)
    assert not result["adopted"] and result["m"] == 12 and _index_oid(led) != oid
    led.drop_ann_index(EMB.model)
    oid = _hand_made(led)
    result = led.create_ann_index(EMB.model, m=8)
    assert result["adopted"] and _index_oid(led) == oid
    assert json.loads(_setting(led, f"ann_built:{EMB.model}"))["m_chosen"] is True


def test_a_models_name_with_a_quote_or_a_backslash_is_still_adopted(led):
    """The predicate is compared as PostgreSQL prints it: a quote doubled, a backslash as it is."""
    model = "it's a\\model@v1"
    bulk_vectors(led, 50, model=model, dim=8)
    led.conn.execute(f"CREATE INDEX CONCURRENTLY {ann_name(model)} ON vectors USING hnsw ((embedding::halfvec(8)) "
                     "halfvec_cosine_ops) WHERE model = 'it''s a\\model@v1' AND NOT retired")
    oid = _index_oid(led, model)
    assert led.ann_index_state(model)["state"] == "invalid"
    assert led.create_ann_index(model)["adopted"] and _index_oid(led, model) == oid


def test_the_state_reads_only_this_databases_build_lock(led):
    """Advisory locks are per database: the same schema and model being built in another database of the cluster
    isn't this one's build."""
    name = "fableann_other_db"
    led.conn.execute(f"DROP DATABASE IF EXISTS {name}")
    led.conn.execute(f"CREATE DATABASE {name}")
    other = psycopg.connect(psycopg.conninfo.make_conninfo(led.conn.info.dsn, dbname=name,
                                                           password=led.conn.info.password), autocommit=True)
    try:
        other.execute("SELECT pg_advisory_lock(hashtext('receiptdb:ann'), hashtext(%s || ':' || %s))",
                      (led.schema(), EMB.model))
        assert led.ann_index_state()["state"] == "missing"
        assert led.create_ann_index(EMB.model)["state"] == "ready"
    finally:
        other.close()
        for _ in range(100):
            try:
                led.conn.execute(f"DROP DATABASE IF EXISTS {name}")
                break
            except psycopg.errors.ObjectInUse:
                time.sleep(0.05)


def test_a_locking_build_leaves_a_running_build_alone(led):
    """Inside a transaction too, one build per model: with another process building, nothing is dropped or adopted."""
    other = Ledger.connect(schema="receipt_test_ann")
    try:
        assert other.conn.execute("SELECT pg_try_advisory_lock(hashtext('receiptdb:ann'), "
                                  "hashtext(current_schema() || ':' || %s)) AS ok", (EMB.model,)).fetchone()["ok"]
        oid = _hand_made(led)                                                  # as the builder's last moment reads
        with led.conn.transaction():
            result = led.create_ann_index(EMB.model)
        assert result["state"] == "building" and not result["adopted"]
        assert _index_oid(led) == oid and _setting(led, f"ann_dim:{EMB.model}") is None
        assert led.ann_index_state()["state"] == "building"
    finally:
        other.close()


# ------------------------------------------- what a rebuild that died leaves beside the index (`_next`, `_old`)

def _beside(led, suffix: str, predicate: str = "AND NOT retired", options: str = "WITH (m = 8, ef_construction = 40)",
            dim: int = EMB.dim) -> int:
    """An index beside the model's, as a rebuild that died leaves one: its replacement (`_next`) or the old (`_old`)."""
    name = ann_name(EMB.model) + suffix
    led.conn.execute(f"CREATE INDEX CONCURRENTLY {name} ON vectors USING hnsw ((embedding::halfvec({dim})) "
                     f"halfvec_cosine_ops) {options} WHERE model = '{EMB.model}' {predicate}")
    return _named_oid(led, name)


def _named_oid(led, name: str) -> int | None:
    return led.conn.execute("SELECT to_regclass(quote_ident(current_schema()) || '.' || %s)::oid AS o",
                            (name,)).fetchone()["o"]


def _ann_indexes(led) -> list[str]:
    return [r["indexname"] for r in led.conn.execute(
        "SELECT indexname FROM pg_indexes WHERE schemaname = current_schema() AND indexname LIKE 'ann\\_%%' "
        "ORDER BY 1").fetchall()]


@pytest.mark.parametrize("in_transaction", [False, True])
def test_a_finished_replacement_left_by_a_dead_rebuild_takes_the_name(led, monkeypatch, in_transaction):
    led.create_ann_index(EMB.model)                                            # m=16, ef_construction=128
    old = _index_oid(led)
    left = _beside(led, "_next")
    state = led.ann_index_state()
    assert state["state"] == "ready" and state["leftover"] and state["m"] == 16
    assert len(_searched_ef(led, monkeypatch)) == 1                            # the old index serves meanwhile
    if in_transaction:
        with led.conn.transaction():
            result = led.create_ann_index(EMB.model)
    else:
        result = led.create_ann_index(EMB.model)                               # any build, not only --rebuild
    assert result["state"] == "ready" and result["adopted"] and result["replaced"] and result["cleared"] == []
    assert (result["m"], result["ef_construction"]) == (8, 40)
    assert _index_oid(led) == left and _named_oid(led, ann_name(EMB.model) + "_next") is None
    assert _ann_indexes(led) == [ann_name(EMB.model)]                          # the old one is gone
    assert led.conn.execute("SELECT 1 FROM pg_class WHERE oid = %s", (old,)).fetchone() is None
    assert json.loads(_setting(led, f"ann_built:{EMB.model}")) == {
        "vectors": 200, "m": 8, "ef_construction": 40, "m_chosen": False, "ef_search_chosen": False,
        "build": unknown_build()}                                   # nobody saw that build end: in_memory null (GH-7)
    state = led.ann_index_state()
    assert state["state"] == "ready" and not state["leftover"] and state["m"] == 8
    assert len(_searched_ef(led, monkeypatch)) == 1 and len(led.search("topic3 item4", EMB, k=10)) == 10


@pytest.mark.parametrize("in_transaction", [False, True])
@pytest.mark.parametrize("what", ["shape", "invalid", "graph"])
def test_a_replacement_no_build_would_make_is_dropped(led, in_transaction, what):
    """Not the index a build makes (retired vectors left in), never finished, or not the graph asked for now."""
    led.create_ann_index(EMB.model)
    oid, next_name = _index_oid(led), ann_name(EMB.model) + "_next"
    if what == "invalid":
        with pytest.raises(psycopg.DataError):
            _beside(led, "_next", dim=999)
        assert led._ann_indexes(EMB.model)[next_name]["valid"] is False
    else:
        _beside(led, "_next", predicate="" if what == "shape" else "AND NOT retired")
    assert led.ann_index_state()["leftover"]
    kw = {"m": 16} if what == "graph" else {}
    if in_transaction:
        with led.conn.transaction():
            result = led.create_ann_index(EMB.model, **kw)
    else:
        result = led.create_ann_index(EMB.model, **kw)
    assert result["state"] == "ready" and not result["adopted"] and not result["replaced"]
    assert result["cleared"] == [next_name]
    assert _index_oid(led) == oid and _ann_indexes(led) == [ann_name(EMB.model)]
    state = led.ann_index_state()
    assert state["state"] == "ready" and not state["leftover"] and state["m"] == 16


@pytest.mark.parametrize("in_transaction", [False, True])
def test_the_old_index_left_after_the_names_changed_is_dropped(led, in_transaction):
    led.create_ann_index(EMB.model)
    oid = _index_oid(led)
    _beside(led, "_old")
    assert led.ann_index_state()["leftover"]
    if in_transaction:
        with led.conn.transaction():
            result = led.create_ann_index(EMB.model)
    else:
        result = led.create_ann_index(EMB.model)
    assert result["cleared"] == [ann_name(EMB.model) + "_old"] and not result["adopted"] and not result["replaced"]
    assert _index_oid(led) == oid and _ann_indexes(led) == [ann_name(EMB.model)]
    assert not led.ann_index_state()["leftover"]


def test_a_rebuild_builds_anew_whatever_was_left(led):
    led.create_ann_index(EMB.model)
    old, left = _index_oid(led), _beside(led, "_next")
    _beside(led, "_old")
    result = led.create_ann_index(EMB.model, rebuild=True)
    assert result["replaced"] and not result["adopted"] and result["m"] == 16
    assert sorted(result["cleared"]) == [ann_name(EMB.model) + "_next", ann_name(EMB.model) + "_old"]
    assert _index_oid(led) not in (old, left) and _ann_indexes(led) == [ann_name(EMB.model)]


def test_a_rebuild_that_dies_after_the_names_changed_leaves_the_new_index_in_use(led, monkeypatch):
    """The replacement takes the name and its record in one transaction; only the old index's drop is left to the
    next build."""
    led.create_ann_index(EMB.model)
    old, execute = _index_oid(led), led.conn.execute

    def die_at_the_drop(query, params=None, **kw):
        text = query if isinstance(query, str) else query.as_string(led.conn)
        if text.startswith("DROP INDEX") and text.rstrip('"').endswith("_old"):
            raise psycopg.OperationalError("the connection is lost")
        return execute(query, params, **kw)

    monkeypatch.setattr(led.conn, "execute", die_at_the_drop)
    with pytest.raises(psycopg.OperationalError):
        led.create_ann_index(EMB.model, m=12, rebuild=True)
    monkeypatch.undo()
    state = led.ann_index_state()
    assert state["state"] == "ready" and state["m"] == 12 and state["leftover"]  # recorded with the rename
    assert _index_oid(led) != old and _named_oid(led, ann_name(EMB.model) + "_old") == old
    assert json.loads(_setting(led, f"ann_built:{EMB.model}"))["m"] == 12
    new = _index_oid(led)
    assert led.create_ann_index(EMB.model)["cleared"] == [ann_name(EMB.model) + "_old"]
    assert _index_oid(led) == new and _ann_indexes(led) == [ann_name(EMB.model)]


def test_the_names_change_while_a_transaction_holds_the_index(led):
    """ALTER INDEX ... RENAME waits for no reader or writer, so the swap needs no lock that stops searches."""
    led.create_ann_index(EMB.model)
    left = _beside(led, "_next")
    other = Ledger.connect(schema="receipt_test_ann")
    try:
        other.conn.execute("BEGIN")
        other.conn.execute("SET LOCAL enable_seqscan = off")
        other.conn.execute(f"SELECT id FROM vectors WHERE model = '{EMB.model}' AND NOT retired ORDER BY "
                           f"embedding::halfvec({EMB.dim}) <=> (SELECT embedding::halfvec({EMB.dim}) FROM vectors LIMIT 1) "
                           "LIMIT 3").fetchall()
        held = other.conn.execute(
            "SELECT count(*) AS n FROM pg_locks WHERE pid = pg_backend_pid() AND relation = %s", (_index_oid(led),)
        ).fetchone()["n"]
        assert held                                                            # the search's lock on the index
        led.conn.execute("SET lock_timeout = '2s'")
        with led.conn.transaction():                                           # the swap's own statements
            led.conn.execute(f"ALTER INDEX {ann_name(EMB.model)} RENAME TO {ann_name(EMB.model)}_old")
            led.conn.execute(f"ALTER INDEX {ann_name(EMB.model)}_next RENAME TO {ann_name(EMB.model)}")
        assert _index_oid(led) == left
    finally:
        other.conn.execute("ROLLBACK")
        other.close()
        led.conn.execute("RESET lock_timeout")


def test_a_running_rebuild_is_not_a_leftover(led):
    led.create_ann_index(EMB.model)
    _beside(led, "_next")
    other = Ledger.connect(schema="receipt_test_ann")
    try:
        assert other.conn.execute("SELECT pg_try_advisory_lock(hashtext('receiptdb:ann'), "
                                  "hashtext(current_schema() || ':' || %s)) AS ok", (EMB.model,)).fetchone()["ok"]
        state = led.ann_index_state()
        assert state["state"] == "ready" and not state["leftover"]             # that build's own, while it runs
        assert state["building"]
    finally:
        other.close()


def _hold_build_lock(schema: str, model: str = EMB.model) -> Ledger:
    """A second session holding `model`'s build lock in `schema`, as a build elsewhere does (`create_ann_index`)."""
    other = Ledger.connect(schema=schema)
    assert other.conn.execute("SELECT pg_try_advisory_lock(hashtext('receiptdb:ann'), "
                              "hashtext(current_schema() || ':' || %s)) AS ok", (model,)).fetchone()["ok"]
    return other


def _release_build_lock(other: Ledger, model: str = EMB.model) -> None:
    """Released at once (a closed session's lock goes a moment later), then the session closed."""
    assert other.conn.execute("SELECT pg_advisory_unlock(hashtext('receiptdb:ann'), "
                              "hashtext(current_schema() || ':' || %s)) AS ok", (model,)).fetchone()["ok"]
    other.close()


@pytest.mark.parametrize("beside", [None, "_next", "_old"])
def test_a_build_beside_a_ready_index_is_reported_as_building(led, capsys, beside):
    """A rebuild, or a build clearing what an interrupted one left, holds the build lock while the index at the name
    serves searches: `state` stays `ready`, `building` says one is under way, and `receipt index status` says so, in
    text and JSON. Released, every reader says done: a client polling for the end of a rebuild doesn't see it early.
    `beside` is the catalog at that moment: the lock alone (a build that hasn't touched it yet, or a clearing that has
    dropped what it cleared), the replacement being built, or the old index a rebuild's swap left."""
    from receiptdb import cli
    led.create_ann_index(EMB.model)
    assert led.ann_index_state()["building"] is False
    if beside:
        _beside(led, beside)
    other = _hold_build_lock(led.schema())
    try:
        state = led.ann_index_state(count=True)
        assert state["state"] == "ready" and state["building"] is True and state["leftover"] is False, state
        cli.main(["--schema", led.schema(), "index", "status"])
        out = capsys.readouterr().out
        assert "index is ready (a rebuild, or the clearing of what an interrupted one left, is running" in out, out
        assert "interrupted rebuild left an index beside it" not in out
        cli.main(["--schema", led.schema(), "index", "status", "--json"])
        got = json.loads(capsys.readouterr().out)
        assert (got["state"], got["building"], got["leftover"]) == ("ready", True, False)
    finally:
        _release_build_lock(other)
    state = led.ann_index_state()
    assert state["state"] == "ready" and state["building"] is False and state["leftover"] is bool(beside), state
    cli.main(["--schema", led.schema(), "index", "status", "--json"])
    assert json.loads(capsys.readouterr().out)["building"] is False
    cli.main(["--schema", led.schema(), "index", "status"])
    assert "is running" not in capsys.readouterr().out


def test_the_building_state_reports_building_too(led):
    """No index yet and a build under way elsewhere: `state` `building`, and `building` with it."""
    other = _hold_build_lock(led.schema())
    try:
        state = led.ann_index_state()
        assert (state["state"], state["building"], state["leftover"]) == ("building", True, False)
    finally:
        _release_build_lock(other)
    assert (led.ann_index_state()["state"], led.ann_index_state()["building"]) == ("missing", False)


def test_index_build_waits_for_a_rebuild_elsewhere(led, capsys, monkeypatch):
    """`receipt index build` against a ready index whose rebuild runs elsewhere waits for that rebuild, rather than
    answering `ready` while it runs; once the lock is free it says ready, having built nothing itself. The wait's
    sleep releases the lock (the other build ending), so no time is spent and none is assumed."""
    from receiptdb import cli
    led.create_ann_index(EMB.model)
    oid = _index_oid(led)
    other = _hold_build_lock(led.schema())
    waits = []

    def sleep(seconds):
        waits.append(seconds)
        if len(waits) == 1:
            assert led.ann_index_state()["building"]  # still under way when the CLI first waits
            _release_build_lock(other)

    monkeypatch.setattr(time, "sleep", sleep)
    try:
        cli.main(["--schema", led.schema(), "index", "build"])
    finally:
        if not waits:
            _release_build_lock(other)
    captured = capsys.readouterr()
    assert waits == [5], waits
    assert "the hash-bow@v1 index is being rebuilt by another process; waiting" in captured.err
    assert "the hash-bow@v1 index is ready" in captured.out and _index_oid(led) == oid


def test_index_build_asks_for_nothing_while_the_rebuild_elsewhere_runs(led, capsys, monkeypatch):
    """While the other build holds its lock the wait reads the state and nothing else: no build is tried at each
    turn (each try counts the model's vectors, a scan every 5 s beside a rebuild), and the waiting line is said once,
    not at every turn. With `--rebuild` the end is said as it is: the other process's build ended, nothing rebuilt
    here."""
    from receiptdb import cli
    led.create_ann_index(EMB.model)
    oid = _index_oid(led)
    other = _hold_build_lock(led.schema())
    waits, builds = [], []
    create = Ledger.create_ann_index

    def counted(self, *args, **kwargs):
        builds.append(kwargs)
        return create(self, *args, **kwargs)

    def sleep(seconds):
        waits.append(seconds)
        if len(waits) == 3:
            _release_build_lock(other)

    monkeypatch.setattr(Ledger, "create_ann_index", counted)
    monkeypatch.setattr(time, "sleep", sleep)
    try:
        cli.main(["--schema", led.schema(), "index", "build", "--rebuild"])
    finally:
        if len(waits) < 3:
            _release_build_lock(other)
    captured = capsys.readouterr()
    assert waits == [5, 5, 5] and len(builds) == 1, (waits, builds)  # the one try that found the lock held
    assert captured.err.count("is being rebuilt by another process; waiting") == 1, captured.err
    assert "the hash-bow@v1 index is ready" in captured.out and "nothing was rebuilt here" in captured.out, captured.out
    assert "built the" not in captured.out and _index_oid(led) == oid


def test_dropping_the_index_drops_what_a_rebuild_left(led):
    led.create_ann_index(EMB.model)
    _beside(led, "_next")
    _beside(led, "_old")
    led.drop_ann_index(EMB.model)
    assert _ann_indexes(led) == [] and led.ann_index_state()["state"] == "missing"


def test_index_build_finishes_or_clears_what_a_rebuild_left(led, capsys):
    from receiptdb import cli
    led.create_ann_index(EMB.model)
    left = _beside(led, "_next")
    cli.main(["--schema", led.schema(), "index", "status"])
    assert "is ready (an interrupted rebuild left an index beside it" in capsys.readouterr().out
    cli.main(["--schema", led.schema(), "index", "build"])
    assert "finished the interrupted rebuild of the hash-bow@v1 index over 200 vectors" in capsys.readouterr().out
    assert _index_oid(led) == left and _ann_indexes(led) == [ann_name(EMB.model)]
    _beside(led, "_old")
    cli.main(["--schema", led.schema(), "index", "build"])
    out = capsys.readouterr().out
    assert "the hash-bow@v1 index is ready" in out and f"dropped {ann_name(EMB.model)}_old, left by an interrupted rebuild" in out
    assert _index_oid(led) == left and _ann_indexes(led) == [ann_name(EMB.model)]
    cli.main(["--schema", led.schema(), "index", "status"])
    assert "interrupted" not in capsys.readouterr().out


def test_a_rebuild_whose_client_is_killed_is_finished_by_the_next_build(led, monkeypatch):
    """The real thing: `--rebuild`'s process is killed while its replacement is being built. PostgreSQL finishes the
    replacement beside the index; search keeps using the old one, every write pays for both, and the next build (no
    `rebuild` needed) gives the replacement the name."""
    import os
    import signal
    import subprocess
    import sys

    bulk_vectors(led, 20_000)
    led.create_ann_index(EMB.model)
    old, next_name = _index_oid(led), ann_name(EMB.model) + "_next"
    script = ("import sys; from receiptdb import Ledger; "
              "Ledger.connect(schema=sys.argv[1]).create_ann_index(sys.argv[2], m=12, rebuild=True, maintenance_work_mem='64MB')")
    proc = subprocess.Popen([sys.executable, "-c", script, led.schema(), EMB.model], env=os.environ.copy())
    pid = None
    try:
        deadline = time.monotonic() + 60
        while pid is None and time.monotonic() < deadline:  # the rebuild has started: its replacement is in the catalog
            assert proc.poll() is None, "the rebuild ended before it could be killed"
            row = led.conn.execute(
                "SELECT a.pid FROM pg_stat_activity a WHERE a.query LIKE 'CREATE INDEX CONCURRENTLY%%' "
                "AND a.datname = current_database() AND a.pid <> pg_backend_pid()").fetchone()
            if row is not None and next_name in led._ann_indexes(EMB.model):
                pid = row["pid"]
            time.sleep(0.01)
        assert pid is not None, "the rebuild never started"
    finally:
        proc.send_signal(signal.SIGKILL)
        proc.wait()
    state = led.ann_index_state()
    assert state["state"] == "ready" and _index_oid(led) == old               # the old index serves throughout
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline and led.conn.execute(
            "SELECT 1 FROM pg_stat_activity WHERE pid = %s", (pid,)).fetchone() is not None:
        time.sleep(0.05)
    left = led._ann_indexes(EMB.model, EMB.dim)[next_name]
    assert left["valid"] and left["fits"] and left["options"]["m"] == "12"    # PostgreSQL finished the replacement
    state = led.ann_index_state()
    assert state["state"] == "ready" and state["leftover"] and state["m"] == 16 and _index_oid(led) == old
    new = _named_oid(led, next_name)
    result = led.create_ann_index(EMB.model)
    assert result["adopted"] and result["replaced"] and result["m"] == 12
    assert _index_oid(led) == new and _ann_indexes(led) == [ann_name(EMB.model)]
    state = led.ann_index_state()
    assert state["state"] == "ready" and not state["leftover"] and state["m"] == 12
    assert len(_searched_ef(led, monkeypatch)) == 1
