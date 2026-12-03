"""Vector index hygiene (roadmap M2-12, migration 0009): once retracted and superseded embeddings are a share of
the search index's entries, `prune_index` (`receipt index prune`) marks their vectors retired and rebuilds the
index without them. The vectors stay stored, so search results don't change, point-in-time replay still
finds them, and an embedding that is active again is back in the index at once. An index built before 0.5
(no `NOT retired` in its predicate) is replaced the same way."""

import threading

import numpy as np
import psycopg
import pytest
from psycopg import sql

from receiptdb import Ledger, Policy
from receiptdb.ledger import _ann_name
from tests.helpers import DSN

MODEL = "random@32"
DIM = 32
RNG = np.random.default_rng(12)
SIZES = {"keep": 300, "drop": 300}
EVERYONE = Policy(bypass_acl=True)


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema="receipt_test_retire")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    for name, n in SIZES.items():
        src = led.put_source(f"source {name}", f"doc://{name}", {"trust": "verified", "license": "internal"})
        ids = led.derive_many([{"kind": "chunk", "payload": f"item{i} {name}", "inputs": [src], "transform": "split@1"}
                               for i in range(n)])
        led.derive_many([{"kind": "embedding", "payload": "", "inputs": [cid], "transform": f"embed:{MODEL}",
                          "embedding": RNG.standard_normal(DIM).tolist(), "embedding_model": MODEL} for cid in ids])
    led.create_ann_index(MODEL, DIM)
    yield led
    led.close()


def query(seed: int) -> list[float]:
    return np.random.default_rng(seed).standard_normal(DIM).tolist()


def hits(led, policy=EVERYONE, seed=1, k=10):
    return [h.record_id for h in led.search_vector(query(seed), MODEL, policy, k)]


def counts(led):
    return led.conn.execute(
        "SELECT count(*) FILTER (WHERE retired) AS retired, count(*) FILTER (WHERE NOT retired) AS kept FROM vectors"
    ).fetchone()


def test_new_indexes_leave_retired_vectors_out(led):
    pred = led.conn.execute("SELECT pg_get_expr(indpred, indrelid) AS p FROM pg_index WHERE indexrelid = %s::regclass",
                            (_ann_name(MODEL),)).fetchone()["p"]
    assert "NOT retired" in pred and MODEL in pred


def index_rows(led) -> int:
    """Entries in the search index, as VACUUM counts them."""
    led.conn.execute("VACUUM vectors")
    return led.conn.execute("SELECT reltuples::int AS n FROM pg_class WHERE relname = %s", (_ann_name(MODEL),)).fetchone()["n"]


def test_prune_takes_retracted_vectors_out_and_search_is_unchanged(led):
    led.retract("doc://drop", "withdrawn")
    before = [hits(led, seed=s) for s in range(5)]
    state = led.ann_index_state(MODEL, count=True)
    assert (state["to_retire"], state["retired"]) == (SIZES["drop"], 0)
    size = state["index_bytes"]
    assert led.prune_index() == {MODEL: {"dead": SIZES["drop"], "share": 0.5, "retired": SIZES["drop"], "rebuilt": True}}
    assert dict(counts(led)) == {"retired": SIZES["drop"], "kept": SIZES["keep"]}
    assert [hits(led, seed=s) for s in range(5)] == before
    state = led.ann_index_state(MODEL, count=True)
    assert (state["to_retire"], state["retired"], state["vectors"]) == (0, SIZES["drop"], sum(SIZES.values()))
    assert state["index_bytes"] < size and index_rows(led) == SIZES["keep"]
    assert led.prune_index()[MODEL] == {"dead": 0, "share": 0.0, "retired": 0, "rebuilt": False}  # idempotent


def test_below_the_share_prune_does_nothing(led):
    victim = led.conn.execute("SELECT id FROM records WHERE kind = 'embedding' LIMIT 1").fetchone()["id"]
    led.conn.execute("UPDATE records SET status = 'retracted' WHERE id = %s", (victim,))
    result = led.prune_index()[MODEL]
    assert (result["dead"], result["retired"], result["rebuilt"]) == (1, 0, False)  # 1 in 600: not worth a rebuild
    assert counts(led)["retired"] == 0
    assert led.prune_index(min_share=0)[MODEL]["retired"] == 1


def test_an_embedding_active_again_is_back_in_the_index_at_once(led):
    led.retract("doc://drop", "withdrawn")
    led.prune_index()
    emb = led.conn.execute("SELECT id FROM records WHERE kind = 'embedding' AND status = 'retracted' LIMIT 1").fetchone()["id"]
    vec = led.conn.execute("SELECT embedding::text AS v FROM vectors WHERE id = %s", (emb,)).fetchone()["v"]
    # Whatever makes it active (a restore, a release, a direct update), the trigger clears the flag with it.
    led.conn.execute("UPDATE records SET status = 'active' WHERE id IN (%s, (SELECT parent FROM edges WHERE child = %s))",
                     (emb, emb))
    assert led.conn.execute("SELECT retired FROM vectors WHERE id = %s", (emb,)).fetchone()["retired"] is False
    chunk = led.conn.execute("SELECT parent FROM edges WHERE child = %s", (emb,)).fetchone()["parent"]
    found = led.search_vector([float(x) for x in vec.strip("[]").split(",")], MODEL, EVERYONE, 1)
    assert [h.record_id for h in found] == [chunk]


def test_point_in_time_replay_still_finds_retired_vectors(led):
    then = led.conn.execute("SELECT clock_timestamp() AS t").fetchone()["t"]  # the clock the retraction is stamped by (G-30)
    replay = Policy(bypass_acl=True, point_in_time=True, as_of=then)  # exact: a replay doesn't use the index
    dropped = {r["id"] for r in led.conn.execute("SELECT id FROM records WHERE 'doc://drop' = ANY(origins)")}
    assert set(hits(led, seed=3)) & dropped             # the query reaches the document's vectors before it's withdrawn
    # What the replay finds before the retraction is the baseline: both sides exact. The approximate index's top-k
    # can hold a vector just past the exact top-k, so comparing the two failed now and then (G-6, recurred at M3-05;
    # review finding Z-7).
    found_then = set(hits(led, replay, seed=3)) & dropped
    assert found_then
    led.retract("doc://drop", "withdrawn")
    led.prune_index()
    # The replay still finds them; now they're gone.
    assert set(hits(led, replay, seed=3)) & dropped == found_then
    assert not set(hits(led, seed=3)) & dropped


def test_an_index_from_before_0_5_is_replaced_by_prune(led):
    name = _ann_name(MODEL)
    led.conn.execute(sql.SQL("DROP INDEX {}").format(sql.Identifier(name)))
    led.conn.execute(sql.SQL("CREATE INDEX {} ON vectors USING hnsw ((embedding::vector({})) vector_cosine_ops) "
                             "WHERE model = {}").format(sql.Identifier(name), sql.Literal(DIM), sql.Literal(MODEL)))
    led.retract("doc://drop", "withdrawn")
    before = hits(led, seed=4)
    assert led.prune_index()[MODEL]["rebuilt"] is True
    pred = led.conn.execute("SELECT pg_get_expr(indpred, indrelid) AS p FROM pg_index WHERE indexrelid = %s::regclass",
                            (name,)).fetchone()["p"]
    assert "NOT retired" in pred
    names = {r["n"] for r in led.conn.execute("SELECT indexname AS n FROM pg_indexes WHERE schemaname = current_schema() "
                                              "AND tablename = 'vectors'")}
    assert name + "_next" not in names
    assert hits(led, seed=4) == before


def test_rebuild_replaces_only_an_existing_index(led):
    assert led.create_ann_index(MODEL, DIM, rebuild=True)["replaced"] is True
    led.drop_ann_index(MODEL)
    assert led.create_ann_index(MODEL, DIM, rebuild=True)["replaced"] is False  # nothing to replace: a plain build
    assert led.ann_index_state(MODEL)["state"] == "ready"


def test_prune_skips_records_a_cascade_holds(led):
    led.retract("doc://drop", "withdrawn")
    held = led.conn.execute("SELECT id FROM records WHERE kind = 'embedding' AND status = 'retracted' LIMIT 1").fetchone()["id"]
    locked, release = threading.Event(), threading.Event()

    def hold():
        with psycopg.connect(DSN, autocommit=False) as other:
            other.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(led.schema())))
            other.execute("SELECT 1 FROM records WHERE id = %s FOR UPDATE", (held,))
            locked.set()
            release.wait(30)
            other.rollback()

    t = threading.Thread(target=hold)
    t.start()
    try:
        assert locked.wait(10)
        assert led.prune_index()[MODEL]["retired"] == SIZES["drop"] - 1  # no waiting on the cascade
    finally:
        release.set()
        t.join()
    assert led.prune_index(min_share=0)[MODEL]["retired"] == 1  # the next run takes it
