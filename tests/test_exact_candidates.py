"""Exact search without an index, for a caller who reads plenty (ledger.py search_vector, roadmap M2-24, FB3-1):
the nearest n vectors are checked first, n growing until k pass, then the one-query form past CANDIDATES_MAX.
Whatever share of the corpus the caller reads, the hits are the one-query form's."""

import numpy as np
import psycopg
import pytest

from receiptdb import Ledger, Policy
from receiptdb import ledger as ledger_mod

MODEL = "random@64"  # random vectors: no ties in distance, so both forms' hits are the same list
RNG = np.random.default_rng(7)
K = 10
SIZES = {"big": 3000, "small": 60, "tiny": 4}  # readers group:<name>; small is 2%, so it takes several rounds
PUBLIC = 3
QUERY = RNG.standard_normal(64).tolist()


@pytest.fixture(scope="module")
def corpus():
    try:
        led = Ledger.connect(schema="receipt_test_exact_candidates")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    groups = [(g, n, {"trust": "verified", "license": "internal", "readers": [f"group:{g}"]}) for g, n in SIZES.items()]
    for name, n, labels in groups + [("pub", PUBLIC, {"trust": "verified", "license": "internal"})]:
        src = led.put_source(f"source {name}", f"doc://{name}", labels)
        for start in range(0, n, 1000):
            ids = led.derive_many([{"kind": "chunk", "payload": f"item{i} {name}", "inputs": [src],
                                    "transform": "split@1", "meta": {"group": name, "odd": i % 2}}
                                   for i in range(start, min(n, start + 1000))])
            led.derive_many([{"kind": "embedding", "payload": "", "inputs": [cid], "transform": f"embed:{MODEL}",
                              "embedding": RNG.standard_normal(64).tolist(), "embedding_model": MODEL} for cid in ids])
    yield led
    led.close()


CASES = [  # (name, policy, meta)
    ("most of the corpus", Policy(principals=("group:big",)), None),
    ("2% of it", Policy(principals=("group:small",)), None),
    ("fewer than k", Policy(principals=("group:tiny",)), None),
    ("no grants: public only", Policy(principals=("group:none",)), None),
    ("anonymous", Policy(), None),
    ("bypass", Policy(bypass_acl=True), None),
    ("a meta filter on top", Policy(principals=("group:big", "group:small")), {"odd": 1}),
]


@pytest.mark.parametrize("name, policy, meta", CASES, ids=[c[0] for c in CASES])
def test_candidates_return_the_one_query_forms_hits(corpus, monkeypatch, name, policy, meta):
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 1)  # every caller here takes the unselective path
    ledger_mod._SELECTIVE_CACHE.clear()
    statements = []
    execute = corpus.conn.execute
    monkeypatch.setattr(corpus.conn, "execute", lambda q, *a, **kw: (statements.append(str(q)), execute(q, *a, **kw))[1])

    def hits():
        found = corpus.search_vector(QUERY, MODEL, policy, K, meta)
        return [(h.record_id, round(h.distance, 9)) for h in found]

    got = hits()
    first = list(statements)
    rounds = sum("LIMIT %(n)s) v" in s for s in first)  # the candidate queries (not the count that follows a short one)
    fell_back = any("ORDER BY distance" in s and "%(n)s" not in s for s in first)  # the one-query form ran
    monkeypatch.setattr(ledger_mod, "CANDIDATES_MAX", 0)  # the one-query form only
    want = hits()
    assert got == want, name
    readable = {"most of the corpus": SIZES["big"], "2% of it": SIZES["small"], "fewer than k": SIZES["tiny"]}
    assert len(got) == min(K, PUBLIC + readable.get(name, K if policy.bypass_acl or meta else 0))
    if name == "most of the corpus":
        assert rounds == 1
    if name == "2% of it":
        assert rounds > 1
    if name in ("fewer than k", "no grants: public only"):  # the whole corpus was among the candidates: no fallback
        assert rounds <= 3 and not fell_back, first


# Ties (2026-12-02): equal distances are ordinary (the same passage in two documents embeds to the same vector), and a
# sort by distance alone leaves their order, and which of them make the cut at k, to the plan: the same search gave
# other hits once the planner chose another join (statistics that moved between two calls). Every exact form orders by
# (distance, the embedding's ID, the passage's ID).
TIE_MODEL = "ties@8"
TIE_GROUPS, TIE_COPIES = 6, 14  # six distances, fourteen embeddings at each: seven readable by group:a, seven by group:b
TIE_QUERY = [1.0, 0.5, 0.25, 0.125, 0.0625, 0.03125, 0.0, 0.0]
PLANS = {"the planner's choice": (), "no hash join": ("enable_hashjoin",), "no nested loop": ("enable_nestloop",),
         "no hash join, no materialize": ("enable_hashjoin", "enable_material"),
         "no index scan": ("enable_indexscan", "enable_bitmapscan")}
FORMS = {"candidates": {"SELECTIVE_ROWS": 1}, "the one-query form": {"SELECTIVE_ROWS": 1, "CANDIDATES_MAX": 0},
         "filter-first": {"SELECTIVE_ROWS": 10 ** 9}}


@pytest.fixture(scope="module")
def ties():
    try:
        led = Ledger.connect(schema="receipt_test_exact_ties")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    srcs = {g: led.put_source(f"source {g}", f"doc://ties/{g}", {"trust": "verified", "license": "internal",
                                                                 "readers": [f"group:{g}"]}) for g in "ab"}
    for copy in range(TIE_COPIES):
        g = "ab"[copy % 2]
        ids = led.derive_many([{"kind": "chunk", "payload": f"clause {axis} copy {copy} shared", "inputs": [srcs[g]],
                                "transform": "split@1"} for axis in range(TIE_GROUPS)])
        led.derive_many([{"kind": "embedding", "payload": "", "inputs": [cid], "transform": f"embed:{TIE_MODEL}",
                          "embedding": [float(i == axis) for i in range(8)], "embedding_model": TIE_MODEL}
                         for axis, cid in enumerate(ids)])
    yield led
    led.close()


def _tied_order(led, group: str) -> list[tuple[str, float]]:
    """Every passage of `group`'s source with its distance, in the order the search owes: (distance, embedding ID)."""
    rows = led.conn.execute(
        """SELECT p.id, v.embedding <=> %s::halfvec AS distance FROM vectors v JOIN edges ed ON ed.child = v.id
           JOIN records p ON p.id = ed.parent WHERE v.model = %s AND %s = ANY(p.origins)
           ORDER BY 2, v.id COLLATE "C" """,
        (str(TIE_QUERY), TIE_MODEL, f"doc://ties/{group}")).fetchall()
    assert len(rows) == TIE_GROUPS * TIE_COPIES // 2 and len({r["distance"] for r in rows}) == TIE_GROUPS
    return [(r["id"], round(r["distance"], 9)) for r in rows]


@pytest.mark.parametrize("form", list(FORMS))
def test_tied_distances_come_back_in_one_order_whatever_the_plan(ties, monkeypatch, form):
    """Hits at equal distances, and the ones a tie leaves out at k, are the same under every plan and in every exact
    form: ordered by (distance, embedding ID). k = 3 and 5 cut the nearest seven, 10 the next, 12 and 30 take in whole groups and
    cut the next; the candidate rounds cut a tie of fourteen (two readers' sevens) at n too."""
    for name, value in FORMS[form].items():
        monkeypatch.setattr(ledger_mod, name, value)
    policy = Policy(principals=("group:a",))
    want = _tied_order(ties, "a")
    for k in (3, 5, 10, 12, 30):
        for plan, off in PLANS.items():
            ledger_mod._SELECTIVE_CACHE.clear()
            with ties.conn.transaction(force_rollback=True):
                for setting in off:
                    ties.conn.execute(f"SET LOCAL {setting} = off")
                got = [(h.record_id, round(h.distance, 9)) for h in ties.search_vector(TIE_QUERY, TIE_MODEL, policy, k)]
            assert got == want[:k], (form, k, plan)


def test_a_hybrid_search_over_ties_is_the_same_under_every_plan(ties, monkeypatch):
    """Hybrid search merges the vector list and the keyword list: with every passage matching the words and tied in
    distance within its group, the merged hits are the same under every plan."""
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 1)
    policy = Policy(principals=("group:a",))
    seen = {}
    for plan, off in PLANS.items():
        ledger_mod._SELECTIVE_CACHE.clear()
        with ties.conn.transaction(force_rollback=True):
            for setting in off:
                ties.conn.execute(f"SET LOCAL {setting} = off")
            seen[plan] = [h.record_id for h in ties.search_hybrid("clause shared", TIE_QUERY, TIE_MODEL, policy, 5)]
    assert len(seen["the planner's choice"]) == 5 and len({tuple(v) for v in seen.values()}) == 1, seen
    # And they are the documented ones: the vector list in (distance, embedding ID) order, the keyword list (every
    # passage has both words: one rank) in (distance, passage ID) order, each 20 deep, merged by reciprocal rank,
    # an equal score settled by distance and then the passage's ID.
    semantic = _tied_order(ties, "a")[:20]
    distance = dict(_tied_order(ties, "a"))
    keyword = sorted(distance, key=lambda rid: (distance[rid], rid))[:20]
    scores: dict[str, float] = {}
    for ranked in ([rid for rid, _ in semantic], keyword):
        for rank, rid in enumerate(ranked):
            scores[rid] = scores.get(rid, 0.0) + 1.0 / (ledger_mod.RRF_K + rank + 1)
    assert seen["the planner's choice"] == sorted(scores, key=lambda rid: (-scores[rid], distance[rid], rid))[:5]


SHARED_MODEL = "shared@8"
SHARED_PARENTS = 3  # passages each embedding is derived from: a row for each in a search, at one distance and one ID


@pytest.fixture(scope="module")
def shared():
    """400 embeddings at four distances, each derived from three passages (2026-12-02, PR #300's review: ordered by
    (distance, embedding ID) alone, which of an embedding's passages came first, and which k cut, was the plan's)."""
    try:
        led = Ledger.connect(schema="receipt_test_exact_shared")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    src = led.put_source("source", "doc://shared", {"trust": "verified", "license": "internal"})
    for group in range(400):
        ids = led.derive_many([{"kind": "chunk", "payload": f"clause {group} part {part}", "inputs": [src],
                                "transform": "split@1"} for part in range(SHARED_PARENTS)])
        led.derive_many([{"kind": "embedding", "payload": "", "inputs": ids, "transform": f"embed:{SHARED_MODEL}",
                          "embedding": [float(i == group % 4) for i in range(8)], "embedding_model": SHARED_MODEL}])
    led.conn.execute("ANALYZE")  # the statistics a corpus this size has: the plans differ with the settings below
    yield led
    led.close()


@pytest.mark.parametrize("form", list(FORMS))
def test_an_embedding_of_several_passages_returns_them_in_one_order(shared, monkeypatch, form):
    """An embedding derived from several passages is a hit for each, all at one distance and one embedding ID: the
    passage's ID is the order's last key, so the passages returned, and the ones k cuts (1, 2, 4 and 5 cut inside an
    embedding's three), are the same under every plan and in every exact form."""
    for name, value in FORMS[form].items():
        monkeypatch.setattr(ledger_mod, name, value)
    rows = shared.conn.execute(
        """SELECT p.id FROM vectors v JOIN edges ed ON ed.child = v.id JOIN records p ON p.id = ed.parent
           WHERE v.model = %s ORDER BY v.embedding <=> %s::halfvec, v.id COLLATE "C", p.id COLLATE "C" """,
        (SHARED_MODEL, str(TIE_QUERY))).fetchall()
    want = [r["id"] for r in rows]
    assert len(want) == 400 * SHARED_PARENTS
    plans = {**PLANS, "no nested loop, no seq scan": ("enable_nestloop", "enable_seqscan"),
             "no hash join, no merge join": ("enable_hashjoin", "enable_mergejoin")}
    for k in (1, 2, 4, 5, 31):
        for plan, off in plans.items():
            ledger_mod._SELECTIVE_CACHE.clear()
            with shared.conn.transaction(force_rollback=True):
                for setting in off:
                    shared.conn.execute(f"SET LOCAL {setting} = off")
                got = [h.record_id for h in shared.search_vector(TIE_QUERY, SHARED_MODEL, None, k)]
            assert got == want[:k], (form, k, plan)
