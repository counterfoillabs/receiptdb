"""Vector search under the ANN settings (ledger.py ANN_SETTINGS): the index path is taken, the settings
don't outlive the search, and very selective filters still return every readable match up to k, with
stale and fresh statistics. From the issue hunt's 0.3.1 blocker pass.
The transaction-leak case (H-001) is tests/test_ann.py."""

import dataclasses
import json
import uuid
import time

import psycopg
import pytest

import receiptdb.ledger as ledger_mod
from receiptdb import HashEmbedder, Ledger, Policy
from receiptdb.ledger import SELECTIVE_ROWS, _search_where, _selectivity_count

EMB = HashEmbedder("hash-bow@v1", dim=256)
K = 10
BIG = ("group:big",)
# Buckets of chunks readable by group:big, told apart by metadata (the meta filter isn't part of the
# "few readable" count, so the search takes the ANN path with a very selective filter).
BUCKETS = {"b1": 1, "b9": K - 1, "b10": K, "b8": 8, "b80": 80}  # b8 ≈ 0.1%, b80 ≈ 1% of the corpus
BULK = 7_900
PUBLIC = 3  # readable by everyone: an anonymous caller always takes the ANN path


@pytest.fixture(scope="module")
def corpus():
    try:
        led = Ledger.connect(schema="receipt_test_hunt_ann")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    for t in ("records", "vectors", "edges"):  # keep statistics stale until a test analyzes
        led.conn.execute(f"ALTER TABLE {t} SET (autovacuum_enabled = false)")
    big = {"trust": "verified", "license": "internal", "readers": list(BIG)}
    groups = [("bulk", BULK, big)] + [(b, n, big) for b, n in BUCKETS.items()] + \
             [("pub", PUBLIC, {"trust": "verified", "license": "internal"})]
    for bucket, n, labels in groups:
        src = led.put_source(f"source {bucket}", f"doc://{bucket}", labels)
        for start in range(0, n, 1000):
            ids = led.derive_many([{"kind": "chunk", "payload": f"topic{i % 97} item{i} bucket {bucket}",
                                    "inputs": [src], "transform": "split@1", "meta": {"bucket": bucket}}
                                   for i in range(start, min(n, start + 1000))])
            led.embed_many(ids, EMB)
    led.create_ann_index(EMB.model, 256)
    yield led
    led.close()


def setting(led, name):
    return led.conn.execute("SELECT current_setting(%s, true) AS v", (name,)).fetchone()["v"]


# ---- check 1: the settings must not outlive the search ---------------------------------------------

def test_the_ann_search_takes_the_index_path_for_this_caller(corpus):
    n = corpus.conn.execute("SELECT count(*) AS n FROM records WHERE kind = 'embedding'").fetchone()["n"]
    assert n > SELECTIVE_ROWS and not corpus._few_readable(Policy(principals=BIG), EMB.model)


@pytest.mark.parametrize("pipeline", ["off", "on"])
def test_settings_do_not_outlive_the_search_on_an_autocommit_connection(corpus, pipeline, monkeypatch):
    monkeypatch.setenv("RECEIPTDB_ANN_PIPELINE", pipeline)  # the block (the default) and the pipeline (M5-37)
    before = {s: setting(corpus, s) for s in ("enable_sort", "hnsw.ef_search", "hnsw.iterative_scan")}
    assert len(corpus.search_vector(EMB.embed("topic3"), EMB.model, Policy(principals=BIG), K)) == K
    assert {s: setting(corpus, s) for s in before} == before




# ---- check 2: very selective filters ---------------------------------------------------------------

CASES = [  # (name, policy, meta, readable matches)
    ("a principal with no grants reads only public records", Policy(principals=("group:none",)), None, PUBLIC),
    ("meta matches nothing", Policy(principals=BIG), {"bucket": "none"}, 0),
    ("1 readable", Policy(principals=BIG), {"bucket": "b1"}, 1),
    ("k-1 readable", Policy(principals=BIG), {"bucket": "b9"}, K - 1),
    ("k readable", Policy(principals=BIG), {"bucket": "b10"}, K),
    ("0.1% readable", Policy(principals=BIG), {"bucket": "b8"}, 8),
    ("1% readable", Policy(principals=BIG), {"bucket": "b80"}, 80),
    ("anonymous, 3 public", Policy(), None, PUBLIC),
]


@pytest.mark.parametrize("name, policy, meta, readable", CASES, ids=[c[0] for c in CASES])
@pytest.mark.parametrize("stats", ["stale statistics", "after ANALYZE"])  # outer loop: every stale case first
def test_selective_filters_return_every_readable_match_up_to_k(corpus, stats, name, policy, meta, readable):
    tuples = corpus.conn.execute("SELECT reltuples FROM pg_class WHERE oid = 'records'::regclass").fetchone()["reltuples"]
    if stats == "after ANALYZE":
        corpus.conn.execute("ANALYZE records; ANALYZE vectors; ANALYZE edges")
    else:
        assert tuples < 1000, f"statistics aren't stale (reltuples {tuples})"
    hits = corpus.search_vector(EMB.embed("topic3 bucket"), EMB.model, policy, K, meta)
    assert len(hits) == min(K, readable), f"{name}: {len(hits)} results, expected {min(K, readable)}"
    if meta:
        assert all(h.meta.get("bucket") == meta["bucket"] for h in hits)
    if not policy.principals or policy.principals == ("group:none",):
        assert all(not h.labels.acl for h in hits)  # only public records


# ---- the selectivity count (M5-32) ----------------------------------------------------------------

def joined_count(led, policy, meta=None) -> int:
    """The count as it was before M5-32, every embedding joined to its edge and passage: the reference the
    count over the embeddings alone is held to."""
    estimate = dataclasses.replace(policy, include_expired=True, point_in_time=False, as_of=None)
    params: dict = {"model": EMB.model, "cap": ledger_mod.SELECTIVE_ROWS}
    where = _search_where(estimate, meta, params, prefilter=True)
    return led.conn.execute(
        f"""SELECT count(*) AS n FROM (
                SELECT 1 FROM records e JOIN edges ed ON ed.child = e.id JOIN records p ON p.id = ed.parent
                WHERE e.kind = 'embedding' AND e.embedding_model = %(model)s AND {' AND '.join(where)}
                LIMIT %(cap)s) s""", params).fetchone()["n"]


def count(led, policy, meta=None) -> int:
    query, params = _selectivity_count(policy, EMB.model, meta)
    return led.conn.execute(query, params).fetchone()["n"]


VERDICT_CASES = [(name, policy, meta) for name, policy, meta, _ in CASES] + [
    ("the big group, no filter", Policy(principals=BIG), None),
    ("the big group, a label filter", Policy(principals=BIG, allow_pii=False, min_trust="verified"), None),
]


@pytest.mark.parametrize("index", ["with the index", "without"])
def test_the_selectivity_verdict_matches_the_joined_count(corpus, index):
    """M5-32 scenario 2: with nothing on the passage the count reads the embeddings alone; on a corpus with no
    cascade in flight it counts what the joined statement counted, so every verdict is the same."""
    with corpus.conn.transaction(force_rollback=True):
        if index == "without":
            corpus.drop_ann_index(EMB.model)
        for name, policy, meta in VERDICT_CASES:
            ledger_mod._SELECTIVE_CACHE.clear()
            reference = joined_count(corpus, policy, meta)
            assert count(corpus, policy, meta) == reference, name
            assert corpus._few_readable(policy, EMB.model, meta) == (reference < SELECTIVE_ROWS), name


def test_an_embedding_left_active_under_a_retracted_passage_is_overcounted_never_served(corpus, monkeypatch):
    """M5-32 scenario 3: the count over the embeddings alone drops the passage's status, so an embedding whose
    passage's retraction hasn't reached it (here undone by hand: in the product a cascade in flight) counts in
    the new form and not in the joined one, the error towards the index path. Neither search path serves it:
    every search statement keeps the passage's status. An embedding retracted in its own right (its passage's
    retraction reached it) counts in neither: the new form keeps the embedding's status."""
    src = corpus.put_source("cascading", "doc://cascading", {"trust": "verified", "license": "internal",
                                                             "readers": ["group:cascade"]})
    ids = corpus.derive_many([{"kind": "chunk", "payload": f"topic3 cascading {i}", "inputs": [src],
                               "transform": "split@1"} for i in range(4)])
    corpus.embed_many(ids, EMB)
    corpus.retract_ids([ids[3]], reason="scenario 3, the cascade complete")
    assert corpus.conn.execute("""SELECT e.status FROM records e JOIN edges ed ON ed.child = e.id
                                  WHERE ed.parent = %s AND e.kind = 'embedding'""", (ids[3],)).fetchone()["status"] != "active"
    corpus.retract_ids([ids[0]], reason="scenario 3")
    corpus.conn.execute("""UPDATE records SET status = 'active' WHERE kind = 'embedding'
                           AND id IN (SELECT child FROM edges WHERE parent = %s)""", (ids[0],))
    policy = Policy(principals=("group:cascade",))
    assert (count(corpus, policy), joined_count(corpus, policy)) == (PUBLIC + 3, PUBLIC + 2)
    for selective in (True, False):  # filter-first, then the HNSW scan (short here, so the exact fallback too)
        with monkeypatch.context() as m:
            m.setattr(Ledger, "_few_readable", lambda self, *a, **kw: selective)
            hits = corpus.search_vector(EMB.embed("topic3 cascading"), EMB.model, policy, K)
        found = {h.record_id for h in hits}
        assert len(hits) == PUBLIC + 2 and set(ids[1:3]) <= found and not {ids[0], ids[3]} & found, selective


def test_a_not_selective_verdict_lasts_longer(corpus, monkeypatch):
    """M5-32 scenario 5: a "selective" verdict is counted again after _SELECTIVE_TTL (60 s), a "not selective"
    one not before _SELECTIVE_TTL_UNSELECTIVE (600 s); a revocation inside those 600 s leaves the stale verdict
    sending the caller to the HNSW scan once: the exact fallback after its short scan returns every readable
    match, and the short scan turns the verdict to "selective"."""
    real, offset = time.monotonic, [0.0]
    readers = {"readers": ["group:ttl"], "trust": "verified", "license": "internal"}
    kept = corpus.derive_many([{"kind": "chunk", "payload": f"topic5 kept {i}", "transform": "split@1",
                                "inputs": [corpus.put_source("ttl kept", "doc://ttl-kept", readers)]} for i in range(2)])
    gone = corpus.derive_many([{"kind": "chunk", "payload": f"topic5 gone {i}", "transform": "split@1",
                                "inputs": [corpus.put_source("ttl gone", "doc://ttl-gone", readers)]} for i in range(3)])
    corpus.embed_many(kept + gone, EMB)
    counts = []

    def counted(policy, k=None):
        statements, execute = [], corpus.conn.execute

        def record(query, params=None, **kw):
            statements.append(query)
            return execute(query, params, **kw)
        corpus.conn.execute = record
        try:
            verdict = corpus._few_readable(policy, EMB.model, k=k)
        finally:
            corpus.conn.execute = execute
        counts.append(sum("LIMIT %(cap)s" in q for q in statements))
        return verdict

    with monkeypatch.context() as m:
        m.setattr(ledger_mod.time, "monotonic", lambda: real() + offset[0])
        m.setattr(ledger_mod, "SELECTIVE_ROWS", 6)  # with the public three: eight readable, not selective; five, selective
        m.setattr(ledger_mod, "_selective_share", lambda: 0.0)  # the threshold is SELECTIVE_ROWS whatever the corpus
        ledger_mod._SELECTIVE_CACHE.clear()
        few, many = Policy(principals=("group:none",)), Policy(principals=("group:ttl",))
        assert counted(few) and not counted(many) and counts == [1, 1]
        offset[0] = ledger_mod._SELECTIVE_TTL + 1
        assert counted(few) and not counted(many) and counts[2:] == [1, 0]  # "selective" again; the other kept
        corpus.relabel("doc://ttl-gone", {"readers": ["group:gone"]}, reason="scenario 5")
        assert count(corpus, many) == PUBLIC + 2  # selective now, but the cached verdict still says not
        offset[0] = ledger_mod._SELECTIVE_TTL_UNSELECTIVE - 1
        assert not counted(many) and counts[4:] == [0]
        hits = corpus.search_vector(EMB.embed("topic5 kept"), EMB.model, many, K)
        assert len(hits) == PUBLIC + 2 and set(kept) <= {h.record_id for h in hits}
        # The scan came back short (GH-17 review): the caller's searches for k's bucket go filter-first from then,
        # without a count, for _SELECTIVE_TTL; the verdict itself, and other buckets, wait for the count.
        assert counted(many, K) and counts[5:] == [0]
        assert not counted(many, 800) and not counted(many) and counts[6:] == [0, 0]
        offset[0] = ledger_mod._SELECTIVE_TTL_UNSELECTIVE + 1
        assert counted(many) and counted(many, K) and counts[8:] == [1, 0]
    ledger_mod._SELECTIVE_CACHE.clear()


# ---- GH-17: the filter-first threshold scales with the corpus; GH-15: no Memoize ---------------------

@pytest.fixture
def share(monkeypatch):
    """Set RECEIPTDB_SEARCH_SELECTIVE_SHARE (None: unset, the default), RECEIPTDB_SEARCH_SELECTIVE_MAX and
    RECEIPTDB_SEARCH_MEMOIZE for this test."""
    def set_(value: str | None, memoize: str | None = None, ceiling: str | None = None):
        for name, v in (("RECEIPTDB_SEARCH_SELECTIVE_SHARE", value), ("RECEIPTDB_SEARCH_MEMOIZE", memoize),
                        ("RECEIPTDB_SEARCH_SELECTIVE_MAX", ceiling)):
            if v is None:
                monkeypatch.delenv(name, raising=False)
            else:
                monkeypatch.setenv(name, v)
        ledger_mod._selective_share.cache_clear()
        ledger_mod._selective_max.cache_clear()
        ledger_mod._search_memoize.cache_clear()
        ledger_mod._SELECTIVE_CACHE.clear()
    yield set_
    monkeypatch.undo()  # the shell's own settings, read again by the next search
    ledger_mod._selective_share.cache_clear()
    ledger_mod._selective_max.cache_clear()
    ledger_mod._search_memoize.cache_clear()
    ledger_mod._SELECTIVE_CACHE.clear()


def test_the_threshold_scales_with_the_vector_count(share):
    """0.2% of the model's vectors by default, between SELECTIVE_ROWS and the ceiling (20,000), and the count stops at
    that threshold."""
    share(None)
    threshold = ledger_mod._selective_threshold
    assert [threshold(n) for n in (-1, 0, 10_000, 1_000_000, 2_500_000, 5_000_000, 7_500_000, 10_000_000, 50_000_000)] \
        == [SELECTIVE_ROWS] * 5 + [10_000, 15_000, 20_000, 20_000]
    _, params = _selectivity_count(Policy(principals=BIG), EMB.model, None, threshold(50_000_000))
    assert params["cap"] == 20_000
    share("0.01")
    assert threshold(1_000_000) == 10_000 and threshold(10_000_000) == 20_000 and threshold(100_000) == SELECTIVE_ROWS
    share("0.01", ceiling="50000")
    assert threshold(10_000_000) == 50_000
    share("0.01", ceiling="10")  # the floor wins over a ceiling under it
    assert threshold(10_000_000) == SELECTIVE_ROWS


def test_the_scan_settings():
    """pgvector's own 20,000 tuples at every size, with the memory for them whatever the dimension; strict order
    unless asked for relaxed."""
    assert ledger_mod._ann_params(400) == {"ef": "400", "order": "strict_order", "max_scan": "20000",
                                           "scan_bytes": "5120000"}
    assert ledger_mod._ann_params(100, relaxed=True)["order"] == "relaxed_order"


def test_the_settings_revert(share):
    """RECEIPTDB_SEARCH_SELECTIVE_SHARE=0 is the fixed SELECTIVE_ROWS again; RECEIPTDB_SEARCH_MEMOIZE=on sends no
    enable_memoize, so the planner may choose Memoize as before."""
    share(None)
    assert "'enable_memoize', 'off'" in ledger_mod._ann_settings() and "'enable_memoize', 'off'" in ledger_mod._ann_settings(True)
    share("0", memoize="on")
    assert ledger_mod._selective_threshold(10_000_000) == SELECTIVE_ROWS
    assert "enable_memoize" not in ledger_mod._ann_settings() and "enable_memoize" not in ledger_mod._ann_settings(True)
    share(None, ceiling=str(SELECTIVE_ROWS))  # the ceiling at the floor: the fixed SELECTIVE_ROWS too
    assert ledger_mod._selective_threshold(10_000_000) == SELECTIVE_ROWS


@pytest.mark.parametrize("memoize", ["off", "on"])
def test_the_search_settings_are_transaction_local(corpus, share, memoize):
    """enable_memoize (unless RECEIPTDB_SEARCH_MEMOIZE=on), hnsw.max_scan_tuples and hnsw.scan_mem_multiplier hold
    for the search's statement and end with it; the multiplier holds ANN_MAX_SCAN_TUPLES tuples within work_mem."""
    share(None, memoize=memoize)
    before = {s: setting(corpus, s) for s in ("enable_memoize", "hnsw.max_scan_tuples", "hnsw.scan_mem_multiplier")}
    [row] = corpus._ann_rows("SELECT current_setting('enable_memoize') AS m, current_setting('hnsw.max_scan_tuples') AS t, "
                             "current_setting('hnsw.scan_mem_multiplier')::float8 AS x, "
                             "pg_size_bytes(current_setting('work_mem')) AS w", {}, 40)
    assert row["m"] == memoize and row["t"] == "20000"
    need = 20_000 * ledger_mod._ANN_SCAN_TUPLE_BYTES
    assert row["x"] * row["w"] >= need and (row["x"] - 1) * row["w"] < need, row  # 4 MB work_mem: 2
    assert {s: setting(corpus, s) for s in before} == before


def test_a_share_under_the_threshold_searches_filter_first_with_full_recall(corpus, share, monkeypatch):
    """The recall floor at a small scale: a caller whose readable count (`b10`, 10 of ~8,000: 0.12%) passes the fixed
    floor (here 5) went to the HNSW scan; with the share (0.2%: ~16) it is searched filter-first, exactly, and gets
    the true top k."""
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 5)
    vectors = ledger_mod._corpus_rows(corpus._search_cfg(EMB.model), EMB.model)
    assert 6_000 <= vectors <= 9_000, vectors
    policy, meta, k = Policy(principals=BIG), {"bucket": "b10"}, 5
    q = EMB.embed("topic3 bucket b10")
    truth = [r["id"] for r in corpus.conn.execute(
        """SELECT p.id FROM records p JOIN edges ed ON ed.parent = p.id JOIN vectors v ON v.id = ed.child
           WHERE p.meta @> %s::jsonb ORDER BY v.embedding <=> %s::halfvec, v.id COLLATE "C" LIMIT %s""",
        (json.dumps(meta), ledger_mod._vec(q), k))]
    assert len(truth) == k
    paths = []
    real = Ledger._ann_rows
    monkeypatch.setattr(Ledger, "_ann_rows", lambda self, *a, **kw: paths.append("hnsw") or real(self, *a, **kw))
    for value, expected in (("0", ["hnsw"]), (None, [])):  # the fixed floor alone, then the default share
        share(value)
        paths.clear()
        hits = corpus.search_vector(q, EMB.model, policy, k, meta)
        assert paths == expected, value
    assert [h.record_id for h in hits] == truth  # recall@5 1.0 on the filter-first path


@pytest.fixture
def expired(corpus):
    """Thirty chunks readable by a group of their own, every one past its validity window (the embeddings inherit it)."""
    group = f"group:expired-{uuid.uuid4().hex[:8]}"
    src = corpus.put_source(f"expired {group}", f"doc://{group}", {"trust": "verified", "license": "internal",
                                                                  "readers": [group]})
    ids = corpus.derive_many([{"kind": "chunk", "payload": f"topic7 expired {group} {i}", "inputs": [src],
                               "transform": "split@1"} for i in range(30)])
    corpus.embed_many(ids, EMB)
    corpus.conn.execute("UPDATE records SET valid_to = now() - interval '1 day' WHERE acl::text LIKE %s", (f"%{group}%",))
    yield Policy(principals=(group,))
    ledger_mod._SELECTIVE_CACHE.clear()


def _paths(monkeypatch) -> list:
    paths: list = []
    real = Ledger._ann_rows
    monkeypatch.setattr(Ledger, "_ann_rows", lambda self, *a, **kw: paths.append("hnsw") or real(self, *a, **kw))
    return paths


def test_an_all_expired_caller_is_searched_filter_first_from_the_first_search(corpus, expired, monkeypatch):
    """GH-17 review: the count keeps the validity windows, so a caller whose readable rows have all expired is seen
    as reading few (the public three) and searched filter-first at once, not through an index scan that filters
    every row out and comes back short; the same caller with include_expired reads 33 and takes the index."""
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)
    monkeypatch.setattr(ledger_mod, "_selective_share", lambda: 0.0)
    ledger_mod._SELECTIVE_CACHE.clear()
    paths = _paths(monkeypatch)
    hits = corpus.search_vector(EMB.embed("topic7 expired"), EMB.model, expired, K)
    assert paths == [] and len(hits) == PUBLIC
    hits = corpus.search_vector(EMB.embed("topic7 expired"), EMB.model, dataclasses.replace(expired, include_expired=True), K)
    assert paths == ["hnsw"] and len(hits) == K and sum("expired" in h.payload for h in hits) == K


def test_a_short_scan_marks_only_its_policy_and_k(corpus, expired, monkeypatch):
    """GH-17 review: the mark a short scan leaves sends filter-first only the same caller, with the same
    include_expired and k's bucket, and never one whose readable rows reach RECEIPTDB_SEARCH_SELECTIVE_MAX."""
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)
    monkeypatch.setattr(ledger_mod, "_selective_share", lambda: 0.0)
    ledger_mod._SELECTIVE_CACHE.clear()
    wide = dataclasses.replace(expired, include_expired=True)  # 33 readable: over the threshold, under the ceiling
    assert not corpus._few_readable(wide, EMB.model, k=K)
    assert corpus._few_readable(wide, EMB.model, k=K, short=True)  # as `_vector_hits` after a short scan
    assert corpus._few_readable(wide, EMB.model, k=K) and corpus._few_readable(wide, EMB.model, k=K - 3)  # one bucket
    assert not corpus._few_readable(wide, EMB.model, k=800)                    # another bucket
    assert not corpus._few_readable(dataclasses.replace(wide, min_trust="verified"), EMB.model, k=K)  # another policy
    narrow = Policy(principals=("group:ttl-none",), include_expired=True)
    assert corpus._few_readable(narrow, EMB.model, k=K)                        # its own count: three, selective
    ledger_mod._SELECTIVE_CACHE.clear()
    monkeypatch.setattr(ledger_mod, "_selective_max", lambda: 30)              # the ceiling under the 33 readable
    corpus._few_readable(wide, EMB.model, k=K, short=True)
    assert not corpus._few_readable(wide, EMB.model, k=K)


def test_the_short_scan_mark_is_keyed_on_include_expired(corpus, expired, monkeypatch):
    """The blocker case: a mark left by the caller without include_expired doesn't reach the same principals with it."""
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)
    monkeypatch.setattr(ledger_mod, "_selective_share", lambda: 0.0)
    ledger_mod._SELECTIVE_CACHE.clear()
    corpus._few_readable(expired, EMB.model, k=K, short=True)
    assert ("short",) == tuple({key[0] for key in ledger_mod._SELECTIVE_CACHE if key[0] == "short"})
    assert not corpus._few_readable(dataclasses.replace(expired, include_expired=True), EMB.model, k=K)


def _examined(n) -> int:
    own = (n.get("Actual Rows", 0) + n.get("Rows Removed by Filter", 0)) * n.get("Actual Loops", 1) \
        if n.get("Relation Name") == "records" else 0
    return own + sum(_examined(c) for c in n.get("Plans", []))


def test_a_heavily_expired_callers_count_is_bounded(corpus, expired, monkeypatch):
    """GH-17 review 3/4: validity is a filter behind the access index, so the count stops at its cap of valid rows or
    SELECTIVE_EXAMINE x its cap examined, whichever comes first; the filter-first search settles the rest."""
    query, params = _selectivity_count(expired, EMB.model, None, 5)   # 33 match the access index: 30 expired, 3 valid
    assert params["examine"] == 20
    p = corpus.conn.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + query, params).fetchone()["QUERY PLAN"][0]["Plan"]
    assert _examined(p) <= 20, p
    monkeypatch.setattr(ledger_mod, "SELECTIVE_EXAMINE", 10)  # 50: every row examined, the three valid counted
    query, params = _selectivity_count(expired, EMB.model, None, 5)
    assert corpus.conn.execute(query, params).fetchone()["n"] == PUBLIC


def test_a_heavily_expired_caller_under_the_budget_gets_the_true_top_k(corpus, expired, monkeypatch):
    """GH-17 review 4: 33 rows match the caller's access, 5 of their own still valid and the public three: under
    SELECTIVE_EXAMINE_ROWS, filter-first, exact (recall 1.0), no index scan."""
    group = expired.principals[0]
    corpus.conn.execute("""UPDATE records SET valid_to = NULL WHERE id IN (
                               SELECT id FROM records WHERE kind = 'embedding' AND acl::text LIKE %s ORDER BY id LIMIT 5)""",
                        (f"%{group}%",))
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)
    monkeypatch.setattr(ledger_mod, "_selective_share", lambda: 0.0)
    ledger_mod._SELECTIVE_CACHE.clear()
    q = EMB.embed("topic7 expired")
    truth = [r["id"] for r in corpus.conn.execute(
        """SELECT ed.parent AS id FROM records e JOIN edges ed ON ed.child = e.id JOIN vectors v ON v.id = e.id
           WHERE e.kind = 'embedding' AND e.status = 'active' AND e.valid_to IS NULL
             AND (e.acl = '[]'::jsonb OR e.acl::text LIKE %s)
           ORDER BY v.embedding <=> %s::halfvec, e.id COLLATE "C" LIMIT 5""", (f"%{group}%", ledger_mod._vec(q)))]
    paths = _paths(monkeypatch)
    hits = corpus.search_vector(q, EMB.model, expired, 5)
    assert paths == [] and [h.record_id for h in hits] == truth and len(truth) == 5


def test_past_the_budget_a_caller_takes_the_index(corpus, expired, monkeypatch):
    """GH-17 review 4: more rows match the caller's access than SELECTIVE_EXAMINE_ROWS (here 20 of 33): the count
    can't tell (3 valid among the first 20), the filter-first search finds the bound and returns nothing, and the
    caller is searched through the index, the exact fallback after its short scan, as on main; the verdict is
    "many" from then, so the next search goes straight to the index."""
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10)
    monkeypatch.setattr(ledger_mod, "_selective_share", lambda: 0.0)
    monkeypatch.setattr(ledger_mod, "SELECTIVE_EXAMINE_ROWS", 20)
    ledger_mod._SELECTIVE_CACHE.clear()
    paths = _paths(monkeypatch)
    hits = corpus.search_vector(EMB.embed("topic7 expired"), EMB.model, expired, K)
    assert paths == ["hnsw"] and len(hits) == PUBLIC
    assert not corpus._few_readable(expired, EMB.model, k=K)  # no mark from the short scan sends it back
    # but one for the exact search alone (10M profile 3): the next searches for k's bucket skip the index scan, which
    # would come back short again, and get the same rows; another bucket takes the index as before
    first = [h.record_id for h in hits]
    hits = corpus.search_vector(EMB.embed("topic7 expired"), EMB.model, expired, K)
    assert paths == ["hnsw"] and [h.record_id for h in hits] == first
    assert len(corpus.search_vector(EMB.embed("topic7 expired"), EMB.model, expired, 800)) == PUBLIC
    assert paths == ["hnsw", "hnsw"]
    ledger_mod._SELECTIVE_CACHE.clear()  # the verdict's end ends the mark: the budgeted attempt, then the index
    corpus.search_vector(EMB.embed("topic7 expired"), EMB.model, expired, K)
    assert paths == ["hnsw", "hnsw", "hnsw"]


def test_normal_filter_first_is_unchanged(corpus, monkeypatch):
    """The budget changes nothing for a caller under it: the same hits, in the same order, as without one."""
    ledger_mod._SELECTIVE_CACHE.clear()
    for policy, meta in ((Policy(principals=BIG), {"bucket": "b80"}), (Policy(principals=("group:none",)), None),
                         (Policy(principals=BIG, min_trust="verified"), {"bucket": "b10"})):
        params = {"model": EMB.model, "q": ledger_mod._vec(EMB.embed("topic3 bucket")), "k": K}
        bounded = corpus._filter_first(policy, meta, dict(params), ledger_mod.SELECTIVE_EXAMINE_ROWS)
        assert bounded == corpus._filter_first(policy, meta, dict(params), None) and bounded, (policy, meta)


@pytest.mark.parametrize("generic", ["on", "off"])
def test_a_restricted_caller_is_scanned_relaxed_and_reranked(corpus, monkeypatch, generic):
    """10M profile 2: a caller whose access leaves rows out is scanned in relaxed_order and the k rows re-ranked by
    exact distance (a real sort over a materialized CTE), so they come back in distance order; one who reads
    everything keeps strict order and the plain statement."""
    monkeypatch.setenv("RECEIPTDB_SEARCH_GENERIC_PLAN", generic)
    ledger_mod._generic_plan.cache_clear()
    seen = []
    real = Ledger._ann_rows

    def spy(self, statement, params, ef, **kw):
        rows = real(self, statement, params, ef, **kw)
        order = real(self, "SELECT current_setting('hnsw.iterative_scan') AS o", {}, ef, **kw)[0]["o"]
        seen.append((kw.get("relaxed", False), order, "AS MATERIALIZED" in statement))
        return rows
    monkeypatch.setattr(Ledger, "_ann_rows", spy)
    try:
        ledger_mod._SELECTIVE_CACHE.clear()
        hits = corpus.search_vector(EMB.embed("topic3 bucket"), EMB.model, Policy(principals=BIG), K)
        assert [h.distance for h in hits] == sorted(h.distance for h in hits) and len(hits) == K
        corpus.search_vector(EMB.embed("topic3 bucket"), EMB.model, Policy(bypass_acl=True), K)
        assert seen == [(True, "relaxed_order", True), (False, "strict_order", False)]
    finally:
        ledger_mod._generic_plan.cache_clear()
