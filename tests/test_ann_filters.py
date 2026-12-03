"""Vector search under the ANN settings (ledger.py ANN_SETTINGS): the index path is taken, the settings
don't outlive the search, and very selective filters still return every readable match up to k, with
stale and fresh statistics. From the issue hunt's 0.3.1 blocker pass (internal/roadmap/11-findings/).
The transaction-leak case (H-001) is tests/test_ann.py."""

import dataclasses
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
    sending the caller to the HNSW scan, and the exact fallback after its short scan returns every readable
    match."""
    real, offset = time.monotonic, [0.0]
    readers = {"readers": ["group:ttl"], "trust": "verified", "license": "internal"}
    kept = corpus.derive_many([{"kind": "chunk", "payload": f"topic5 kept {i}", "transform": "split@1",
                                "inputs": [corpus.put_source("ttl kept", "doc://ttl-kept", readers)]} for i in range(2)])
    gone = corpus.derive_many([{"kind": "chunk", "payload": f"topic5 gone {i}", "transform": "split@1",
                                "inputs": [corpus.put_source("ttl gone", "doc://ttl-gone", readers)]} for i in range(3)])
    corpus.embed_many(kept + gone, EMB)
    counts = []

    def counted(policy):
        statements, execute = [], corpus.conn.execute

        def record(query, params=None, **kw):
            statements.append(query)
            return execute(query, params, **kw)
        corpus.conn.execute = record
        try:
            verdict = corpus._few_readable(policy, EMB.model)
        finally:
            corpus.conn.execute = execute
        counts.append(sum("LIMIT %(cap)s" in q for q in statements))
        return verdict

    with monkeypatch.context() as m:
        m.setattr(ledger_mod.time, "monotonic", lambda: real() + offset[0])
        m.setattr(ledger_mod, "SELECTIVE_ROWS", 6)  # with the public three: eight readable, not selective; five, selective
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
        offset[0] = ledger_mod._SELECTIVE_TTL_UNSELECTIVE + 1
        assert counted(many) and counts[5:] == [1]
    ledger_mod._SELECTIVE_CACHE.clear()
