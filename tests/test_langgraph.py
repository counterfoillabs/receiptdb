"""ReceiptStore (LangGraph's BaseStore) against the docker Postgres. Skipped without langgraph-checkpoint or Postgres."""

import asyncio

import psycopg
import pytest

pytest.importorskip("langgraph.store.base")

from langchain_core.embeddings import DeterministicFakeEmbedding  # noqa: E402
from langgraph.store.base import GetOp, PutOp  # noqa: E402
from langgraph.store.memory import InMemoryStore  # noqa: E402

from receiptdb import Ledger, Policy  # noqa: E402
from receiptdb.embedders import HashEmbedder  # noqa: E402
from receiptdb.integrations.langgraph import ReceiptStore  # noqa: E402
from receiptdb.ledger import ErasedSourceError  # noqa: E402
from receiptdb.scanners import injection_heuristics  # noqa: E402
from tests.test_quarantine import POISON  # noqa: E402


@pytest.fixture
def ledger():
    try:
        led = Ledger.connect(schema="receipt_test_lg")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def owner_labels(ns, key, value):
    """Each user's namespace is theirs: readable by them, and about them (erasable as a subject)."""
    return {"trust": "medium", "license": "internal", "readers": [f"user:{ns[1]}"], "subjects": [f"user:{ns[1]}"]}


@pytest.fixture
def store(ledger):
    return ReceiptStore(ledger, index={"embed": HashEmbedder(), "fields": ["text"]}, labels=owner_labels,
                        policy=Policy(principals=("user:alice",)))


def test_put_get_update_delete_keeps_history(store):
    ns = ("memories", "alice")
    store.put(ns, "diet", {"text": "vegetarian", "kind": "preference"})
    first = store.get(ns, "diet")
    assert first.value == {"text": "vegetarian", "kind": "preference"}
    assert (first.namespace, first.key) == (ns, "diet")
    assert first.created_at == first.updated_at

    store.put(ns, "diet", {"text": "vegetarian", "kind": "preference"})  # the same value: nothing changes
    assert store.get(ns, "diet") == first

    store.put(ns, "diet", {"text": "vegan", "kind": "preference"})
    second = store.get(ns, "diet")
    assert second.value["text"] == "vegan"
    assert second.created_at == first.created_at and second.updated_at > first.updated_at
    led = store.ledger
    versions = led.list_records(kind="source", uri=store.uri(ns, "diet"))
    assert sorted(r["status"] for r in versions) == ["active", "superseded"]  # the old value kept for history
    old_chunk = led.list_records(kind="chunk", status="superseded")
    assert [c["payload"] for c in old_chunk] == ["vegetarian"]  # its index went with it

    store.delete(ns, "diet")
    assert store.get(ns, "diet") is None
    logged = len(led.events(ops=None, limit=1000))
    store.delete(ns, "diet")  # deleted already, and a key never written: no event
    store.delete(ns, "never")
    assert len(led.events(ops=None, limit=1000)) == logged
    assert {r["status"] for r in led.list_records(kind="source", uri=store.uri(ns, "diet"))} == {"retracted", "superseded"}
    assert store.search(ns, query="vegan") == []


def test_put_after_delete_and_revert_are_new_versions(store):
    ns = ("memories", "alice")
    store.put(ns, "k", {"text": "one"})
    store.put(ns, "k", {"text": "two"})
    store.put(ns, "k", {"text": "one"})  # back to an earlier value
    assert store.get(ns, "k").value == {"text": "one"}
    store.delete(ns, "k")
    store.put(ns, "k", {"text": "one"})  # the deleted value, put back on purpose
    again = store.get(ns, "k")
    assert again.value == {"text": "one"}
    assert again.created_at == again.updated_at  # a new item since the delete
    assert [i.key for i in store.search(ns, query="one")] == ["k"]


def test_query_search_ranks_by_best_field_and_filters(ledger):
    store = ReceiptStore(ledger, index={"embed": HashEmbedder(), "fields": ["title", "notes[*]"]},
                         labels={"readers": ["*"]})
    ns = ("docs", "team")
    store.put(ns, "a", {"title": "vpn setup guide", "notes": ["routers", "firewalls"], "stars": 5})
    store.put(ns, "b", {"title": "holiday calendar", "notes": ["vpn on the road"], "stars": 2})
    store.put(ns, "c", {"title": "lunch menu", "notes": [], "stars": 4})
    store.put(ns, "d", {"title": "vpn not indexed"}, index=False)
    hits = store.search(("docs",), query="vpn setup")
    assert [h.key for h in hits] == ["a", "b", "c"]  # every indexed item, ranked (c shares no word); d isn't indexed
    assert hits[0].score > hits[1].score > hits[2].score
    assert [h.key for h in store.search(("docs",), query="vpn", filter={"stars": {"$gte": 3}})] == ["a", "c"]
    assert [h.key for h in store.search(("docs",), query="vpn setup", limit=1, offset=1)] == ["b"]
    assert store.search(("other",), query="vpn") == []


def test_listing_without_query_is_newest_first_and_filtered(ledger):
    store = ReceiptStore(ledger, labels={"readers": ["*"]})
    for i in range(7):
        store.put(("logs", "x" if i % 2 else "y"), f"k{i}", {"n": i, "tag": {"color": "red" if i < 4 else "blue"}})
    assert [i.value["n"] for i in store.search(("logs",))] == [6, 5, 4, 3, 2, 1, 0]
    assert [i.value["n"] for i in store.search(("logs", "x"))] == [5, 3, 1]
    assert [i.value["n"] for i in store.search(("logs",), filter={"tag": {"color": "red"}}, limit=2, offset=1)] == [2, 1]
    assert [i.value["n"] for i in store.search(("logs",), filter={"n": {"$ne": 6, "$lt": 5}})] == [4, 3, 2, 1, 0]
    assert all(i.score is None for i in store.search(("logs",)))
    with pytest.raises(ValueError, match="no index"):
        store.search(("logs",), query="anything")


def test_namespace_prefix_is_whole_segments(ledger):
    store = ReceiptStore(ledger, labels={"readers": ["*"]})
    store.put(("user",), "k", {"v": 1})
    store.put(("users",), "k", {"v": 2})
    store.put(("a/b", "c d"), "k%2F", {"v": 3})  # parts with slashes, spaces and escapes round-trip
    assert [i.value["v"] for i in store.search(("user",))] == [1]
    item = store.get(("a/b", "c d"), "k%2F")
    assert (item.namespace, item.key, item.value) == (("a/b", "c d"), "k%2F", {"v": 3})


def test_list_namespaces(ledger):
    store = ReceiptStore(ledger, labels={"readers": ["*"]})
    for ns in [("a", "b", "c"), ("a", "b", "d"), ("a", "e"), ("x", "b", "c")]:
        store.put(ns, "k", {"v": 1})
    store.put(("gone",), "k", {"v": 1})
    store.delete(("gone",), "k")
    assert store.list_namespaces() == [("a", "b", "c"), ("a", "b", "d"), ("a", "e"), ("x", "b", "c")]
    assert store.list_namespaces(prefix=("a",)) == [("a", "b", "c"), ("a", "b", "d"), ("a", "e")]
    assert store.list_namespaces(suffix=("c",)) == [("a", "b", "c"), ("x", "b", "c")]
    assert store.list_namespaces(prefix=("*", "b")) == [("a", "b", "c"), ("a", "b", "d"), ("x", "b", "c")]
    assert store.list_namespaces(max_depth=1) == [("a",), ("x",)]
    assert store.list_namespaces(limit=2, offset=1) == [("a", "b", "d"), ("a", "e")]


def test_same_answers_as_langgraphs_in_memory_store(ledger):
    """The reference semantics: what InMemoryStore returns for gets, filtered listings and namespaces."""
    ours, ref = ReceiptStore(ledger, labels={"readers": ["*"]}), InMemoryStore()
    ops = [(("p", "q"), "1", {"a": 1, "b": {"c": "x"}}), (("p", "r"), "2", {"a": 2, "b": {"c": "y"}}),
           (("p", "q"), "3", {"a": 3, "l": [1, 2]}), (("p", "q"), "1", {"a": 4, "b": {"c": "x"}}),
           (("s",), "4", {"a": 5})]
    for s in (ours, ref):
        for ns, key, value in ops:
            s.put(ns, key, value)
        s.delete(("p", "r"), "2")
    for flt in [None, {"a": {"$gt": 2}}, {"b": {"c": "x"}}, {"l": [1, 2]}, {"a": {"$ne": 4}}]:
        assert sorted(i.key for i in ours.search(("p",), filter=flt)) == sorted(i.key for i in ref.search(("p",), filter=flt))
    assert ref.list_namespaces() == [("p", "q"), ("p", "r"), ("s",)]  # InMemoryStore keeps a namespace emptied by a delete
    assert ours.list_namespaces() == [("p", "q"), ("s",)]  # as PostgresStore: only namespaces holding items
    assert ours.get(("p", "q"), "1").value == ref.get(("p", "q"), "1").value
    assert ours.get(("p", "r"), "2") is None and ref.get(("p", "r"), "2") is None


def test_reads_honour_readers_and_policy(store):
    store.put(("memories", "alice"), "k", {"text": "alice's"})
    store.put(("memories", "bob"), "k", {"text": "bob's"})
    assert store.get(("memories", "bob"), "k") is None  # alice can't read bob's namespace
    assert [i.namespace for i in store.search(("memories",))] == [("memories", "alice")]
    assert store.list_namespaces() == [("memories", "alice")]
    bob = store.with_policy(Policy(principals=("user:bob",)))
    assert bob.get(("memories", "bob"), "k").value == {"text": "bob's"}
    assert [i.key for i in bob.search(("memories",), query="bob's")] == ["k"]
    assert store.with_policy(Policy(principals=("user:bob",), min_trust="verified")).get(("memories", "bob"), "k") is None


def test_erasing_a_subject_erases_their_items(store):
    ns = ("memories", "alice")
    store.put(ns, "diet", {"text": "vegetarian"})
    store.put(ns, "diet", {"text": "vegan"})
    cert = store.ledger.erase(subject="user:alice", reason="request")
    assert cert.by_kind["source"] == 2 and cert.by_kind["chunk"] == 2
    assert store.get(ns, "diet") is None
    with pytest.raises(ErasedSourceError):
        store.put(ns, "diet", {"text": "vegan"})


def test_batch_reads_see_the_store_before_its_writes_and_last_write_wins(ledger):
    store = ReceiptStore(ledger, labels={"readers": ["*"]})
    store.put(("n",), "k", {"v": 0})
    before, _, _ = store.batch([GetOp(("n",), "k"), PutOp(("n",), "k", {"v": 1}), PutOp(("n",), "k", {"v": 2})])
    assert before.value == {"v": 0}
    assert store.get(("n",), "k").value == {"v": 2}
    assert len(ledger.list_records(kind="source", uri=store.uri(("n",), "k"))) == 2  # v=1 was never written


def test_quarantined_value_leaves_the_earlier_one_in_force(ledger):
    ledger.scanners = [injection_heuristics]
    store = ReceiptStore(ledger, labels={"readers": ["*"]})
    store.put(("n",), "k", {"text": "fine"})
    store.put(("n",), "k", {"text": POISON})
    assert store.get(("n",), "k").value == {"text": "fine"}


def test_a_held_put_can_raise_once_the_batch_has_committed(ledger, caplog):
    """AY-19: `put` returns nothing, so by default a held value is a warning nobody reads and LangMem believes the memory
    is saved. `on_held="raise"` says so: after the commit (the held value is kept for review, the batch's other writes
    stand, the index is written) with each item named."""
    from langgraph.store.base import PutOp

    from receiptdb.integrations.langgraph import HeldValueError
    ledger.scanners = [injection_heuristics]
    with pytest.raises(ValueError):
        ReceiptStore(ledger, on_held="ignore")
    quiet = ReceiptStore(ledger, labels={"readers": ["*"]})
    quiet.put(("n",), "k", {"text": "fine"})
    with caplog.at_level("WARNING", "receiptdb.langgraph"):
        quiet.put(("n",), "k", {"text": POISON})                       # the default: a log line, as before
    assert "was not written: its new value is quarantined" in caplog.text

    store = ReceiptStore(ledger, labels={"readers": ["*"]}, on_held="raise", index={"embed": HashEmbedder(), "fields": ["text"]})
    with pytest.raises(HeldValueError) as e:
        store.batch([PutOp(("m", "alice"), "a", {"text": "kept"}), PutOp(("m", "alice"), "b", {"text": POISON})])
    ((ns, key, rid, reason),) = e.value.items
    assert (ns, key) == (("m", "alice"), "b") and reason.startswith("quarantine: possible prompt injection")
    assert str(e.value) == "held by a scanner, not in force until released: m/alice/b (possible prompt injection " \
                           "(instruction override))"
    assert store.get(("m", "alice"), "a").value == {"text": "kept"}   # the other write stands
    assert store.get(("m", "alice"), "b") is None                       # nothing in force there yet
    assert ledger.get(rid)["status"] == "quarantined"                   # kept for review ...
    ledger.release(uri=store.uri(("m", "alice"), "b"), note="reviewed")
    assert store.get(("m", "alice"), "b").value == {"text": POISON}    # ... and in force once released
    assert store.search(("m",), query=POISON)[0].key == "b"            # its index was written while held
    store.put(("m", "alice"), "a", {"text": "kept"})                    # nothing held: nothing raised


def test_ttl_is_refused_and_async_works(ledger):
    store = ReceiptStore(ledger, labels={"readers": ["*"]})
    with pytest.raises(NotImplementedError):
        store.put(("n",), "k", {"v": 1}, ttl=5)

    async def run():
        await store.aput(("n",), "k", {"v": 1})
        return await store.aget(("n",), "k"), await store.asearch(("n",)), await store.alist_namespaces()

    item, found, namespaces = asyncio.run(run())
    assert item.value == {"v": 1} and [i.key for i in found] == ["k"] and namespaces == [("n",)]


def test_langchain_embeddings_need_a_model_name(ledger):
    with pytest.raises(ValueError, match="embedding_model"):
        ReceiptStore(ledger, index={"embed": lambda texts: [[0.0] * 4 for _ in texts]})
    store = ReceiptStore(ledger, index={"embed": DeterministicFakeEmbedding(size=16), "fields": ["$"]},
                         embedding_model="fake@1", separate_index=True, labels={"readers": ["*"]})
    store.put(("n",), "k", {"text": "hello"})
    assert [i.key for i in store.search(("n",), query="hello")] == ["k"]
    assert ledger.active_model() is None  # the side index doesn't claim the ledger's main model


def test_an_equal_value_after_a_revert_or_a_delete_is_still_a_no_op(ledger):
    """Review AS-1: the version in force after a revert (or a put after a delete) carries a version tag, and the
    same value written again must find it, not add a version (a supersede, a model call and events each time)."""
    calls = []

    class Counting(HashEmbedder):
        def embed(self, text):
            calls.append(text)
            return super().embed(text)

    store = ReceiptStore(ledger, index={"embed": Counting(), "fields": ["text"]}, labels={"readers": ["*"]})
    ns = ("n",)
    store.put(ns, "k", {"text": "one"})
    store.put(ns, "k", {"text": "two"})
    store.put(ns, "k", {"text": "one"})  # reverted: a tagged version
    reverted = store.get(ns, "k")
    tag = ledger.conn.execute("SELECT version_tag FROM records WHERE kind = 'source' AND uri = %s AND status = 'active'",
                              (store.uri(ns, "k"),)).fetchone()["version_tag"]
    assert tag.startswith("put-")  # kept with the version (M6-27), which the repeats below find it by
    logged = len(ledger.events(ops=None, limit=1000))
    for _ in range(3):
        store.put(ns, "k", {"text": "one"})
    assert store.get(ns, "k") == reverted
    assert len(ledger.events(ops=None, limit=1000)) == logged
    assert sorted(r["status"] for r in ledger.list_records(kind="source", uri=store.uri(ns, "k"))) == \
        ["active", "superseded", "superseded"]
    assert calls == ["one", "two", "one"]

    store.put(ns, "d", {"text": "x"})
    store.delete(ns, "d")
    store.put(ns, "d", {"text": "x"})  # put back after a delete: a tagged version
    store.put(ns, "d", {"text": "x"})
    assert sorted(r["status"] for r in ledger.list_records(kind="source", uri=store.uri(ns, "d"))) == ["active", "retracted"]
    store.put(ns, "d", {"text": "y"})  # and a later value still supersedes it
    assert store.get(ns, "d").value == {"text": "y"}
    assert sorted(r["status"] for r in ledger.list_records(kind="source", uri=store.uri(ns, "d"))) == \
        ["active", "retracted", "superseded"]


def test_a_released_value_is_searchable_and_listed_once(ledger, monkeypatch):
    """Review AS-2, AS-3: a held value is indexed with its quarantine, so its release makes it searchable; and the
    earlier version, active beside it until the next put, doesn't list the item twice across pages."""
    from receiptdb.integrations import langgraph as module
    ledger.scanners = [injection_heuristics]
    store = ReceiptStore(ledger, index={"embed": HashEmbedder(), "fields": ["text"]}, labels={"readers": ["*"]})
    store.put(("n",), "k", {"text": "fine value"})
    store.put(("n",), "k", {"text": POISON})
    store.put(("n",), "j", {"text": "other"})
    uri = store.uri(("n",), "k")
    assert sorted((r["kind"], r["status"]) for r in ledger.list_records(status="quarantined")) == \
        [("chunk", "quarantined"), ("embedding", "quarantined"), ("source", "quarantined")]
    held = {h.key: h for h in store.search(("n",), query=POISON)}
    assert held["k"].value["text"] == "fine value" and held["k"].score < 0.5  # held: not served, nor its index
    ledger.release(uri, "reviewed")
    assert store.get(("n",), "k").value["text"] == POISON
    hit = store.search(("n",), query=POISON, limit=1)[0]
    assert (hit.key, hit.value["text"], hit.score) == ("k", POISON, pytest.approx(1.0))
    monkeypatch.setattr(module, "PAGE", 1)
    assert [i.key for i in store.search(("n",))] == ["j", "k"]
    store.put(("n",), "k", {"text": "newer"})
    assert sorted(r["status"] for r in ledger.list_records(kind="source", uri=uri)) == ["active", "superseded", "superseded"]


def test_a_version_superseded_while_being_indexed_doesnt_fail_the_write(ledger):
    """Review AS-4: another writer's newer version between this put's commit and its index step."""
    other = ReceiptStore(Ledger.connect(schema="receipt_test_lg"), index={"embed": HashEmbedder(), "fields": ["text"]},
                         labels={"readers": ["*"]})
    store = ReceiptStore(ledger, index={"embed": HashEmbedder(), "fields": ["text"]}, labels={"readers": ["*"]})
    index = store._index

    def meanwhile(items):
        other.put(("n",), "k", {"text": "B"})
        other.put(("n",), "j", {"text": "J"})
        index(items)

    store._index = meanwhile
    store.batch([PutOp(("n",), "k", {"text": "A"}), PutOp(("n",), "i", {"text": "I"})])
    assert store.get(("n",), "k").value == {"text": "B"}
    assert [h.key for h in store.search(("n",), query="I", limit=1)] == ["i"]  # the other item was indexed
    assert sorted(c["payload"] for c in ledger.list_records(kind="chunk", status="active")) == ["B", "I", "J"]
    other.ledger.close()


def test_an_erased_key_is_closed_and_says_so(store):
    """Review AS-5: an erasure closes the key (the ledger refuses any content at an erased URI); another key works."""
    ns = ("memories", "alice")
    store.put(ns, "diet", {"text": "vegetarian"})
    store.ledger.erase(subject="user:alice", reason="request")
    with pytest.raises(ErasedSourceError, match="key was erased.*new key"):
        store.put(ns, "diet", {"text": "pescatarian"})
    store.put(ns, "music", {"text": "jazz"})
    assert store.get(ns, "music").value == {"text": "jazz"}
    with pytest.raises(ErasedSourceError, match="value was erased"):
        store.put(ns, "music", {"text": "vegetarian"})  # the erased value, at another key
