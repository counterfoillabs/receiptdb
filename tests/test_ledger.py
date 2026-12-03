"""Integration tests against the docker Postgres (`make up`). Skipped if it isn't reachable."""

import psycopg
import pytest

from receiptdb import (
    HashEmbedder,
    Ledger,
    ModelMismatchError,
    NotFoundError,
    Policy,
    ReceiptError,
    RetractedSourceError,
    TaintedInputError,
)
from receiptdb.ledger import counted, plural
from tests.helpers import table_contents

V1 = HashEmbedder("hash-bow@v1")
V2 = HashEmbedder("hash-bow@v2", bigrams=True)


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def test_derive_is_idempotent_and_inherits_labels(led):
    s = led.put_source("hello world", "u1", {"trust": "low", "license": "public"})
    assert led.put_source("hello world", "u1", {"trust": "low", "license": "public"}) == s
    c1 = led.derive("chunk", "hello", [s], "chunker@1")
    assert led.derive("chunk", "hello", [s], "chunker@1") == c1
    row = led.get(c1)
    assert (row["trust"], row["license"], row["origins"]) == (1, "public", ["u1"])


def test_retract_cascades_and_blocks_rederive(led):
    good = led.put_source("good", "good", {"trust": "verified", "license": "internal"})
    bad = led.put_source("bad", "bad", {"trust": "low", "license": "public"})
    cg, cb = (led.derive("chunk", t, [s], "chunker@1") for t, s in (("good", good), ("bad", bad)))
    summary = led.derive("summary", "good+bad", [cg, cb], "sum@1")

    before = table_contents(led)
    dry = led.retract("bad", "test", dry_run=True)
    assert dry.by_kind == {"source": 1, "chunk": 1, "summary": 1}
    assert table_contents(led) == before  # the dry run changed no row of any table

    led.retract("bad", "test")
    assert led.get(summary)["status"] == "retracted"
    assert led.get(cg)["status"] == "active"
    with pytest.raises(TaintedInputError):
        led.derive("memory", "x", [cb], "extract@1")
    with pytest.raises(RetractedSourceError):
        led.put_source("bad", "bad")


def test_search_policy_and_model_guard(led):
    pub = led.put_source("vpn setup guide", "pub", {"trust": "verified", "license": "internal"})
    nc = led.put_source("vpn throughput benchmark", "nc", {"trust": "medium", "license": "cc-by-nc"})
    for s in (pub, nc):
        led.embed(led.derive("chunk", led.get(s)["payload"], [s], "chunker@1"), V1)

    assert {h.labels.origins[0] for h in led.search("vpn", V1)} == {"pub", "nc"}
    assert {h.labels.origins[0] for h in led.search("vpn", V1, Policy(commercial_use=True))} == {"pub"}
    assert {h.labels.origins[0] for h in led.search("vpn", V1, Policy(min_trust="verified"))} == {"pub"}
    with pytest.raises(ModelMismatchError):
        led.search("vpn", V2)


def test_backfill_then_cutover(led):
    s = led.put_source("alpha beta", "s", {"trust": "verified", "license": "public"})
    c = led.derive("chunk", "alpha beta", [s], "chunker@1")
    led.embed(c, V1)
    with pytest.raises(ReceiptError):
        led.cutover(V2)  # nothing backfilled yet
    assert led.backfill(V2) == 1
    assert led.active_model() == V1.model  # shadow index does not change serving
    impact = led.cutover(V2)
    assert impact.by_kind == {"embedding": 1}
    assert led.active_model() == V2.model
    assert [h.record_id for h in led.search("alpha", V2)] == [c]


def test_explain_shows_ancestry(led):
    s = led.put_source("text", "doc://1", {"trust": "verified", "license": "public", "unknown_provenance": False})
    c = led.derive("chunk", "text", [s], "chunker@1")
    m = led.derive("memory", "fact", [c], "extract@1", labels={"ai_generated": True})
    tree = led.explain(m[:8])
    assert tree.splitlines()[0].startswith("memory")
    assert "doc://1" in tree and "[ai]" in tree


def test_impact_preview_is_read_only_and_limited_to_what_the_caller_reads(led):
    pub = led.put_source("public doc", "wiki://pub", {"trust": "verified", "license": "internal"})
    c = led.derive("chunk", "public text", [pub], "split@1")
    led.derive("summary", "summary with legal", [c, led.derive("chunk", "legal", [led.put_source(
        "legal doc", "wiki://legal", {"trust": "verified", "license": "internal", "readers": ["group:legal"]})],
        "split@1")], "sum@1")
    events = led.conn.execute("SELECT count(*) AS n FROM events").fetchone()["n"]
    assert led.impact_preview("wiki://pub") == {"source": 1, "chunk": 1}  # the summary is legal-only
    assert led.impact_preview("wiki://pub", Policy(principals=("group:legal",))) == {"source": 1, "chunk": 1, "summary": 1}
    assert led.impact_preview("wiki://legal") == {}                       # can't read it: nothing at all
    assert led.conn.execute("SELECT count(*) AS n FROM events").fetchone()["n"] == events  # nothing written


def test_prefix_lookups_are_literal_and_never_reveal_unreadable_records(led):
    secret = led.put_source("legal memo", "wiki://legal", {"trust": "verified", "license": "internal",
                                                           "readers": ["group:legal"]})
    anon = Policy()
    with pytest.raises(NotFoundError):
        led.get("%", anon)                          # a wildcard matches nothing
    with pytest.raises(NotFoundError):
        led.get(secret[:6], anon)                   # an unreadable record isn't found by prefix either
    assert led.get(secret[:6], Policy(principals=("group:legal",)))["id"] == secret
    assert led.get(secret[:6])["id"] == secret      # no policy: the operator sees it
    soon = "2099-01-01T00:00:00Z"
    led.relabel("wiki://legal", {"valid_to": "2098-06-01T00:00:00Z"}, reason="expires")
    assert led.expiring(soon, policy=anon).records == []
    assert [r for r, _ in led.expiring(soon).records] == [secret]


def test_explain_renders_each_ancestor_once(led):
    """Audit F-18: a lattice where every layer derives from both records of the layer below has 2^depth
    paths; `explain` must stay proportional to the number of records, not the number of paths."""
    layer = [led.put_source(f"root {i}", f"lattice://{i}", {"trust": "verified", "license": "internal"}) for i in range(2)]
    depth = 16  # 65,536 paths to the top
    for d in range(depth):
        layer = [led.derive("summary", f"layer {d} node {i}", layer, "merge@1") for i in range(2)]
    tree = led.explain(layer[0])
    assert len(tree.splitlines()) < 4 * (2 * depth + 2), f"{len(tree.splitlines())} lines for {2 * depth + 2} records"
    assert "(see above)" in tree  # shared ancestors are referenced, not re-rendered


def test_a_record_embedded_under_the_old_model_during_a_cutover_is_never_stranded(led):
    """Roadmap M2-10: cutover checked for un-backfilled records before its transaction, so a chunk embedded under the
    old model in between was left with only a stale embedding and dropped out of search. A writer holds an old-model
    embedding uncommitted while the cutover starts: the cutover waits for it, finds it, and refuses."""
    import threading
    from receiptdb import ReceiptError
    src = led.put_source("doc", "doc://cut", {"trust": "verified", "license": "internal"})
    led.embed(led.derive("chunk", "first passage", [src], "split@1"), V1)
    led.backfill(V2)
    writer = Ledger.connect(schema=led.schema())
    written, outcome = threading.Event(), {}
    try:
        with writer.conn.transaction():
            late = writer.derive("chunk", "a passage written during the cutover", [src], "split@1")
            writer.embed(late, V1)                                          # the old model, not yet committed
            t = threading.Thread(target=lambda: outcome.update(r=_try(lambda: led.cutover(V2))))
            t.start()
            from tests.helpers import wait_until_blocked
            observer = Ledger.connect(schema=led.schema())                  # `led` itself is busy in the cutover
            try:
                wait_until_blocked(observer)                                # the cutover waits for the writer's vectors
            finally:
                observer.close()
            assert t.is_alive()
            written.set()
        t.join(30)
    finally:
        writer.close()
    assert isinstance(outcome["r"], ReceiptError) and "while the cutover ran" in str(outcome["r"])
    assert led.active_model() == V1.model                                  # nothing switched
    led.backfill(V2)
    assert led.cutover(V2).op == "cutover" and led.active_model() == V2.model
    assert led.search("written during the cutover", V2, k=5)               # the late passage is searchable


def _try(fn):
    try:
        return fn()
    except Exception as e:  # noqa: BLE001
        return e


def test_cutover_builds_the_new_models_index_and_drops_the_old(led):
    """Issue hunt FB2-2: the missed step at every model migration."""
    s = led.put_source("alpha beta", "s", {"trust": "verified", "license": "public"})
    c = led.derive("chunk", "alpha beta", [s], "chunker@1")
    led.embed(c, V1)
    led.create_ann_index(V1.model)
    led.backfill(V2)
    assert led.ann_index_state(V2.model)["state"] == "missing"
    led.cutover(V2)
    assert led.ann_index_state(V2.model)["state"] == "ready"        # built before the switch
    assert led.ann_index_state(V1.model)["state"] == "missing"      # the stale model's index is gone
    assert [h.record_id for h in led.search("alpha", V2)] == [c]


def test_a_record_embedded_under_the_old_model_just_after_a_cutover_isnt_stranded(led):
    """0.5 gate, G-8: a writer that read the old model as active just before a cutover embeds under it just after; the
    cutover's lock can't wait for a write that hasn't started. backfill used to look only under the active model, so
    the record kept just the old model's embedding, unsearched. It finds it now, and the cutover runs it once itself."""
    src = led.put_source("doc", "doc://g8", {"trust": "verified", "license": "internal"})
    led.embed(led.derive("chunk", "first passage", [src], "split@1"), V1)
    led.backfill(V2)
    led.cutover(V2)
    late = led.derive("chunk", "a passage embedded under the old model after the switch", [src], "split@1")
    led.embed(late, V1)                                                    # what the late writer does
    assert late in led.pending_reembed(V2)
    assert led.backfill(V2) == 1
    assert led.search("embedded under the old model after the switch", V2, k=3)[0].record_id == late
    led.backfill(V1)                                                       # going back still works
    led.cutover(V1)
    assert led.active_model() == V1.model


def test_plural_and_counted_agree_with_their_number():
    assert [plural(1, "record"), plural(0, "record"), plural(2, "record")] == ["1 record", "0 records", "2 records"]
    assert [plural(1, "summary"), plural(2, "summary"), plural(3, "memory")] == ["1 summary", "2 summaries", "3 memories"]
    assert [plural(2, "key"), plural(2, "day"), plural(1, "key")] == ["2 keys", "2 days", "1 key"]
    assert counted({"summary": 1, "chunk": 2, "answer": 1}) == "1 answer, 2 chunks, 1 summary"
    assert counted({"summary": 1, "chunk": 2, "answer": 1}, by_count=True) == "2 chunks, 1 answer, 1 summary"
    assert counted({}) == ""
