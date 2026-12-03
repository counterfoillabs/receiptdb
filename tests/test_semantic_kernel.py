"""ReceiptCollection and ReceiptStore against the docker Postgres (roadmap M4-19). Skipped without semantic-kernel or
Postgres. Semantic Kernel ships no connector test kit, so these run what its own connectors' tests run (upsert, get,
delete, search, the key types, the not-found cases) plus what ReceiptDB adds."""

import asyncio
from dataclasses import dataclass
from typing import Annotated

import psycopg
import pytest

pytest.importorskip("semantic_kernel")

from semantic_kernel.connectors.ai.embedding_generator_base import EmbeddingGeneratorBase  # noqa: E402
from semantic_kernel.data.vector import DistanceFunction, VectorStoreField, vectorstoremodel  # noqa: E402
from semantic_kernel.exceptions import VectorSearchOptionsException, VectorStoreOperationException  # noqa: E402

from receiptdb import Ledger, Policy  # noqa: E402
from receiptdb.integrations.semantic_kernel import ReceiptCollection, ReceiptStore  # noqa: E402

LABELS = {
    "wiki://handbook": {"trust": "verified", "license": "internal"},
    "partner://report": {"trust": "medium", "license": "cc-by-nc"},
}


def embed(text: str) -> list[float]:
    return [float("vpn" in text), float("holiday" in text), float("clause" in text), 0.1, 0, 0, 0, 0]


class FakeGenerator(EmbeddingGeneratorBase):
    """A deterministic, tiny model, so nothing is downloaded."""

    async def generate_embeddings(self, texts, settings=None, **kwargs):
        import numpy as np
        return np.array([embed(t) for t in texts])


@vectorstoremodel
@dataclass
class Note:
    id: Annotated[str, VectorStoreField("key")]
    text: Annotated[str, VectorStoreField("data", is_full_text_indexed=True)]
    source: Annotated[str | None, VectorStoreField("data")] = None
    topic: Annotated[str | None, VectorStoreField("data")] = None
    embedding: Annotated[list[float] | str | None,  # text to embed going in (Semantic Kernel replaces it), the vector coming out
                         VectorStoreField("vector", dimensions=8, distance_function=DistanceFunction.COSINE_DISTANCE)] = None


@vectorstoremodel
@dataclass
class Numbered:
    id: Annotated[int, VectorStoreField("key")]
    text: Annotated[str, VectorStoreField("data")]
    source: Annotated[str | None, VectorStoreField("data")] = None
    embedding: Annotated[list[float] | str | None,
                         VectorStoreField("vector", dimensions=8, distance_function=DistanceFunction.DOT_PROD)] = None


def N(id, text, source=None, topic=None, **kw):
    """A note whose vector field holds its text, which the collection's generator embeds (Semantic Kernel's way)."""
    return Note(id, text, source, topic, embedding=kw.get("embedding", text))


def run(coro):
    return asyncio.run(coro)


@pytest.fixture
def ledger():
    try:
        led = Ledger.connect(schema="receipt_test_sk")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


@pytest.fixture
def notes(ledger):
    return ReceiptCollection(Note, collection_name="notes", ledger=ledger, embedding_generator=FakeGenerator(ai_model_id="fake@1"),
                             source_labels=LABELS)


def add(notes, *records):
    return run(notes.upsert(list(records)))


async def collect(results):
    return [r async for r in results.results]


def search(notes, text, **kw):
    return run(collect(run(notes.search(text, **kw))))


# --------------------------------------------------------------- lifecycle

def test_collection_lifecycle(notes):
    assert run(notes.collection_exists())
    run(notes.ensure_collection_exists())  # a name over the ledger: nothing to create
    add(notes, N("1", "vpn setup guide", "wiki://handbook"), N("2", "holiday calendar", "wiki://handbook"))
    other = ReceiptCollection(Note, collection_name="other", ledger=notes.ledger, embedding_generator=notes.embedding_generator,
                              default_source="other://x")
    add(other, N("1", "an unrelated note"))
    assert run(notes.get("1")).text == "vpn setup guide"  # the same key in two collections: two records
    assert run(other.get("1")).text == "an unrelated note"
    run(notes.ensure_collection_deleted())  # a retraction of the collection's records, not of the other's
    assert run(notes.get("1")) is None
    assert run(other.get("1")).text == "an unrelated note"


def test_upsert_get_delete(notes):
    assert add(notes, N("a", "vpn guide", "wiki://handbook", "net")) == ["a"]
    got = run(notes.get("a"))
    assert (got.id, got.text, got.source, got.topic) == ("a", "vpn guide", "wiki://handbook", "net")
    assert run(notes.get("missing")) is None
    many = run(notes.get(["a", "missing"]))
    assert [n.id for n in many] == ["a"]
    run(notes.delete("a"))
    assert run(notes.get("a")) is None
    run(notes.delete("never-existed"))  # as the framework's connectors: no error
    assert run(notes.upsert(N("a", "vpn guide", "wiki://handbook", "net"))) == "a"  # a single record gives a single key
    assert run(notes.get("a")).text == "vpn guide"  # written again after a delete: it is back


def test_key_types(ledger):
    nums = ReceiptCollection(Numbered, collection_name="nums", ledger=ledger, embedding_model="fake@1", default_source="n://x")
    run(nums.upsert([Numbered(7, "seven"), Numbered(8, "eight")]))
    assert run(nums.get(7)).text == "seven"
    assert run(nums.get(9)) is None
    run(nums.delete(7))
    assert run(nums.get(7)) is None and run(nums.get(8)).text == "eight"


# ----------------------------------------------------------- keys, text, meta

def test_keys_text_and_meta(notes):
    add(notes, N("k", "vpn guide", "wiki://handbook", "net"))
    row = notes.ledger.list_readable("chunk", None, meta={"sk_key": "k"})[0]
    assert row["payload"] == "vpn guide"  # the text field is the chunk's payload
    assert row["meta"]["topic"] == "net" and row["meta"]["source"] == "wiki://handbook"
    assert row["meta"]["sk_collection"] == "notes" and row["origins"] == ["wiki://handbook"]
    assert notes.receipt_id("k") == row["id"] and notes.receipt_id("nope") is None
    assert (row["trust"], row["license"]) == (3, "internal")  # labels per source


def test_a_record_with_no_source_is_refused(notes, ledger):
    with pytest.raises(Exception, match="names no source"):
        add(notes, N("x", "orphan text"))
    assert run(notes.get("x")) is None
    withdefault = ReceiptCollection(Note, collection_name="d", ledger=ledger, embedding_model="fake@1", default_source="d://all")
    run(withdefault.upsert(N("x", "kept under the default", embedding=None)))
    assert run(withdefault.get("x")).text == "kept under the default"


# ------------------------------------------------------------------ vectors

def test_vector_from_the_generator(notes):
    add(notes, N("v", "vpn guide", "wiki://handbook"))
    embedding = notes.ledger.descendants(notes.receipt_id("v"), limit=10)
    assert [e["kind"] for e in embedding] == ["embedding"] and embedding[0]["embedding_model"] == "fake@1"
    supplied = ReceiptCollection(Note, collection_name="s", ledger=notes.ledger, default_source="s://x")
    with pytest.raises(Exception, match="embedding model"):
        run(supplied.upsert(N("w", "has a vector", embedding=embed("vpn"))))
    named = ReceiptCollection(Note, collection_name="s2", ledger=notes.ledger, default_source="s://x", embedding_model="fake@1")
    run(named.upsert(N("w", "has a vector", embedding=embed("vpn"))))
    assert run(named.get("w")).embedding is None  # vectors are kept, not returned


def test_upsert_supersedes_changed_text(notes):
    add(notes, N("d", "old text about vpn", "wiki://handbook"))
    old = notes.receipt_id("d")
    answer = notes.record_answer("q?", "a", ["d"], "agent:test@1", asked_by="alice")
    add(notes, N("d", "old text about vpn", "wiki://handbook"))  # unchanged: a no-op
    assert notes.receipt_id("d") == old
    add(notes, N("d", "new text about vpn", "wiki://handbook"))
    assert run(notes.get("d")).text == "new text about vpn"
    assert notes.ledger.get(old, exact=True)["status"] == "superseded"
    assert notes.ledger.get(answer, exact=True)["status"] == "superseded"  # the answer built on the old record
    newer = notes.receipt_id("d")
    add(notes, N("d", "new text about vpn", "wiki://handbook", topic="changed"))  # only the data fields: a new version
    assert run(notes.get("d")).topic == "changed"  # (refused before review BV-1)
    assert notes.ledger.get(newer, exact=True)["status"] == "superseded"


def test_a_text_in_two_collections_is_two_records(ledger):
    """Review BV-1: a (collection, key) is in its record's identity (a part per key), so a collection is a namespace:
    one text and source in two collections, or under two keys of one, is two records, and deleting one collection
    leaves the other's."""
    store = ReceiptStore(ledger, embedding_generator=FakeGenerator(ai_model_id="fake@1"), default_source="store://default")
    a, b = store.get_collection(Note, collection_name="a"), store.get_collection(Note, collection_name="b")
    run(a.upsert(N("k1", "shared text")))
    run(b.upsert(N("k2", "shared text")))
    run(b.upsert(N("k1", "shared text")))  # the same key and text in another collection
    assert run(b.get("k2")).text == "shared text" and run(b.get("k1")).text == "shared text"
    assert run(store.list_collection_names()) == ["a", "b"]
    run(a.upsert(N("k3", "shared text")))  # a second key with the same text in one collection
    assert run(a.get("k3")).text == "shared text" and run(a.get("k1")).text == "shared text"
    assert len({a.receipt_id("k1"), a.receipt_id("k3"), b.receipt_id("k1"), b.receipt_id("k2")}) == 4
    run(a.ensure_collection_deleted())
    assert run(a.get("k1")) is None and run(a.get("k3")) is None
    assert [n.id for n in run(b.get(["k1", "k2"]))] == ["k1", "k2"]
    assert run(store.list_collection_names()) == ["b"]
    run(a.upsert(N("k1", "shared text")))  # written again after the delete: it is back
    assert run(a.get("k1")).text == "shared text"


def test_an_upsert_that_fails_part_way_writes_nothing(ledger, monkeypatch):
    """Review BV-2: an upsert is one transaction (the Haystack test's twin)."""
    notes = ReceiptCollection(Note, collection_name="t", ledger=ledger, embedding_model="fake@1", default_source="t://x")
    run(notes.upsert(N("base", "eight", embedding=embed("vpn"))))
    before = ledger.stats()
    with pytest.raises(VectorStoreOperationException, match="record 'b'"):  # Semantic Kernel wraps what the adapter raises
        run(notes.upsert([N("a", "a", embedding=embed("vpn")), N("b", "b", embedding=[1.0, 0, 0, 0])]))
    with pytest.raises(VectorStoreOperationException, match="record 'c'"):
        run(notes.upsert([N("c", "c", embedding=[1.0, 0, 0, 0])]))
    assert ledger.stats() == before and run(notes.get("a")) is None
    run(notes.upsert(N("d", "old", embedding=embed("holiday"))))
    before = ledger.stats()

    def boom(*args, **kwargs):
        raise RuntimeError("the connection dropped")
    monkeypatch.setattr(ledger, "supersede_ids", boom)
    with pytest.raises(VectorStoreOperationException, match="connection dropped"):
        run(notes.upsert(N("d", "new", embedding=embed("clause"))))
    assert run(notes.get("d")).text == "old" and ledger.stats() == before
    monkeypatch.undo()
    run(notes.upsert(N("d", "new", embedding=embed("clause"))))
    assert run(notes.get("d")).text == "new"
    assert [h.record.id for h in run(collect(run(notes.search(vector=embed("clause"), top=1))))] == ["d"]


def test_a_get_of_many_keys_is_one_unordered_lookup(loaded, monkeypatch):
    """Review BV-3: `get` of N keys is one lookup, without the ORDER BY that walks the ordering index."""
    seen: list[str] = []
    execute = loaded.ledger.conn.execute

    def spy(query, *args, **kwargs):
        seen.append(str(query))
        return execute(query, *args, **kwargs)
    monkeypatch.setattr(loaded.ledger.conn, "execute", spy)
    assert [n.id for n in run(loaded.get(["g", "r", "h", "missing"]))] == ["g", "r", "h"]
    lookups = [q for q in seen if "r.meta @>" in q]
    assert len(lookups) == 1 and "ORDER BY" not in lookups[0].upper() and "r.meta <> '{}'::jsonb" in lookups[0]


# ------------------------------------------------------------------- search

@pytest.fixture
def loaded(notes):
    add(notes, N("g", "vpn setup guide", "wiki://handbook"),
        N("r", "vpn throughput benchmark clause 7.3", "partner://report"),
        N("h", "holiday calendar", "wiki://handbook"))
    return notes


def test_search_by_text_and_by_vector(loaded):
    hits = search(loaded, "how do I set up the vpn", top=2)
    assert [h.record.id for h in hits] == ["g", "r"]  # the guide is nearer than the benchmark that adds a clause
    assert all(h.score is not None and h.score >= 0 for h in hits)  # the cosine distance
    assert hits[0].score <= hits[1].score
    by_vector = run(collect(run(loaded.search(vector=embed("holiday"), top=1))))
    assert [h.record.id for h in by_vector] == ["h"] and by_vector[0].record.embedding is None
    assert len(search(loaded, "vpn", top=1, skip=1)) == 1  # skip
    hybrid = run(collect(run(loaded.hybrid_search("clause 7.3", additional_property_name="text", top=3))))
    assert hybrid[0].record.id == "r"  # an exact term finds its clause


def test_search_honours_policy(loaded):
    commercial = [h.record.id for h in search(loaded, "vpn", top=5, policy=Policy(commercial_use=True))]
    assert "r" not in commercial and "g" in commercial  # the non-commercial report is left out
    scoped = ReceiptCollection(Note, collection_name="notes", ledger=loaded.ledger, embedding_generator=loaded.embedding_generator,
                               policy=Policy(commercial_use=True))
    assert [h.record.id for h in search(scoped, "vpn", top=5)] == ["g", "h"]  # the collection's own policy
    assert run(scoped.get("r")) is None and run(scoped.get("g")).id == "g"  # and `get` is as absent as search


def test_filters_are_refused_not_ignored(loaded):
    with pytest.raises(VectorSearchOptionsException, match="filters"):
        search(loaded, "vpn", filter="lambda x: x.topic == 'net'")
    with pytest.raises(VectorStoreOperationException, match="by filter"):
        run(loaded.get(top=2))


def test_search_stays_within_its_collection(loaded):
    other = ReceiptCollection(Note, collection_name="other", ledger=loaded.ledger, embedding_generator=loaded.embedding_generator,
                              default_source="other://x")
    add(other, N("o", "vpn in the other collection"))
    assert "o" not in [h.record.id for h in search(loaded, "vpn", top=10)]
    assert [h.record.id for h in search(other, "vpn", top=10)] == ["o"]


def test_a_distance_function_it_cant_rank_is_refused(ledger):
    nums = ReceiptCollection(Numbered, collection_name="nums", ledger=ledger, embedding_generator=FakeGenerator(ai_model_id="f@1"),
                             default_source="n://x")
    run(nums.upsert(Numbered(1, "seven", embedding="seven")))
    with pytest.raises(VectorSearchOptionsException, match="cosine"):
        run(collect(run(nums.search("seven"))))


# ------------------------------------------------------- access, answers

def test_get_of_an_unreadable_key_is_none(ledger):
    private = ReceiptCollection(Note, collection_name="p", ledger=ledger, embedding_model="fake@1",
                                source_labels={"hr://file": {"readers": ["group:hr"]}})
    run(private.upsert(N("s", "salaries", "hr://file", embedding=None)))
    outsider = ReceiptCollection(Note, collection_name="p", ledger=ledger, embedding_model="fake@1",
                                 policy=Policy(principals=("user:nobody",)))
    insider = ReceiptCollection(Note, collection_name="p", ledger=ledger, embedding_model="fake@1",
                                policy=Policy(principals=("group:hr",)))
    assert run(outsider.get("s")) is None  # as if it never existed
    assert run(insider.get("s")).text == "salaries"


def test_a_get_leaves_out_a_record_it_cannot_open(notes, caplog):
    """M5-56's Semantic Kernel row in Community (FY-2): a record whose stored text is sealed and can't be opened here
    (planted by SQL; this ledger has no codec, so the read gives `payload` None and `unavailable`) is as absent from
    `get` as a missing key, with one warning per read, never a record whose text is a marker. Enterprise's row
    (`ee/tests/test_sealed_vectors.py`) runs the same with a real key store, where no CI environment has both."""
    import logging

    from receiptdb.integrations.semantic_kernel import COLLECTION, KEY
    add(notes, N("b", "Bob's vpn notes", "wiki://handbook"), N("p", "vpn setup guide", "wiki://handbook"))
    notes.ledger.conn.execute("UPDATE records SET payload = 'enc:v1:not-a-real-envelope' WHERE kind = 'chunk' "
                              "AND meta->>%s = 'notes' AND meta->>%s = 'b'", (COLLECTION, KEY))
    (row,) = [r for r in notes.ledger.list_readable("chunk", None, limit=None) if r["meta"][KEY] == "b"]
    assert row["payload"] is None and row["unavailable"]
    with caplog.at_level(logging.WARNING, "receiptdb.integrations"):
        assert [n.text for n in run(notes.get(["b", "p"]))] == ["vpn setup guide"]
        assert run(notes.get("b")) is None
    left_out = [r for r in caplog.records if "1 record left out of the read" in r.getMessage()]
    assert len(left_out) == 2   # one per read


def test_delete_retracts_with_cascade(loaded):
    answer = loaded.record_answer("vpn?", "see the guide", ["g", "r"], "agent:test@1", asked_by="alice")
    run(loaded.delete("r"))
    assert loaded.ledger.get(answer, exact=True)["status"] == "retracted"
    assert [h.record.id for h in search(loaded, "vpn", top=5)] == ["g", "h"]


def test_record_answer(loaded):
    answer = loaded.record_answer("vpn?", "see the guide", ["g"], "agent:test@1", asked_by="alice")
    impact = loaded.retract("wiki://handbook", "withdrawn")
    assert impact.by_kind["answer"] == 1 and loaded.ledger.get(answer, exact=True)["status"] == "retracted"
    with pytest.raises(ValueError, match="none of the keys"):
        loaded.record_answer("q", "a", ["nope"], "agent:test@1")


def test_the_store_gives_out_collections(ledger):
    store = ReceiptStore(ledger, embedding_generator=FakeGenerator(ai_model_id="fake@1"), source_labels=LABELS,
                         default_source="store://default")
    notes = store.get_collection(Note, collection_name="from_store")
    run(notes.upsert(N("1", "vpn guide")))
    assert run(store.list_collection_names()) == ["from_store"]
    assert [h.record.id for h in search(notes, "vpn", top=1)] == ["1"]


def test_reopen_sees_records(notes):
    add(notes, N("r", "remember me", "wiki://handbook"))
    reopened = ReceiptCollection(Note, collection_name="notes", ledger=Ledger.connect(schema=notes.ledger.schema()),
                                 embedding_model="fake@1")
    try:
        assert run(reopened.get("r")).text == "remember me"
    finally:
        reopened.ledger.close()


def test_a_record_a_scanner_holds_is_held_by_its_key(ledger, caplog):
    """Text written through the collection is screened on the record's part (M4-30, ADR-0032's amendment, D; scenario
    22): a held record is absent from `get` and `search`, the warning names its collection and key, the others stand."""
    import logging

    from receiptdb.scanners import Heuristics
    from tests.test_pii import EMAIL, detector
    from tests.test_quarantine import POISON
    ledger.scanners = [detector(), Heuristics()]
    store = ReceiptStore(ledger, embedding_generator=FakeGenerator(ai_model_id="fake@1"), source_labels=LABELS)
    coll = store.get_collection(Note, collection_name="notes")
    with caplog.at_level(logging.WARNING, "receiptdb.integrations"):
        run(coll.upsert([N("1", POISON, "wiki://handbook"), N("2", EMAIL, "wiki://handbook")]))
    assert any('"sk_key": "1"' in r.message and "notes" in r.message for r in caplog.records)
    assert run(coll.get("1")) is None and run(coll.get("2")) is not None
    held = ledger.held_documents([r["id"] for r in ledger.list_records(kind="part", status="quarantined")])
    assert len(held) == 1 and held[0]["held_by"] == "flagged" and held[0]["meta"]["sk_key"] == "1"
    two = next(r for r in ledger.list_records(kind="part") if r["status"] == "active")
    assert ledger.get(two["id"])["pii"] is True
    ledger.release(id=held[0]["id"], note="reviewed")
    assert run(coll.get("1")) is not None


def test_two_upserts_of_one_key_leave_one_version(ledger):
    """Two upserts of one key at once (BY-3): the second waits for the first's version, then supersedes it; one
    version active. Two of overlapping keys in opposite orders take the keys' locks in one order: no deadlock."""
    import threading

    from receiptdb.integrations.semantic_kernel import KEY

    def coll(w):
        return ReceiptCollection(Note, collection_name="notes", ledger=w, source_labels=LABELS,
                                 embedding_generator=FakeGenerator(ai_model_id="fake@1"), default_source="wiki://handbook")
    run(coll(ledger).upsert([N("1", "vpn setup guide")]))
    entered, go, out = threading.Event(), threading.Event(), {}

    def upsert(name, records, stop):
        w = Ledger.connect(schema="receipt_test_sk")
        try:
            if stop:
                original = w.derive_many

                def stopped(*args, **kwargs):
                    entered.set()
                    assert go.wait(20)
                    return original(*args, **kwargs)
                w.derive_many = stopped
            out[name] = run(coll(w).upsert(records))
        except Exception as e:  # noqa: BLE001
            out[name] = e
        finally:
            w.close()
    a = threading.Thread(target=upsert, args=("first", [N("1", "vpn guide, revised"), N("2", "holiday one")], True))
    a.start()
    assert entered.wait(20)
    b = threading.Thread(target=upsert, args=("second", [N("2", "holiday two"), N("1", "vpn guide, revised again")], False))
    b.start()
    b.join(1)
    waited = b.is_alive()
    go.set()
    a.join(30)
    b.join(30)
    assert out == {"first": ["1", "2"], "second": ["2", "1"]} and waited, out
    for key, text in (("1", "vpn guide, revised again"), ("2", "holiday two")):
        assert [r["payload"] for r in ledger.conn.execute(
            "SELECT payload FROM records WHERE kind = 'chunk' AND status = 'active' AND meta->>%s = %s", (KEY, key))] == [text]


def test_list_collection_names_follows_the_policy(ledger):
    """BY-8: the store's policy (a collection option) decides which collections it lists, as its collections' `get`
    and `search` apply it; with no policy, every collection with an active record, as before. One query."""
    hr_labels = {"hr://file": {**LABELS["wiki://handbook"], "readers": ["group:hr"]}, **LABELS}
    writer = ReceiptStore(ledger, embedding_generator=FakeGenerator(ai_model_id="fake@1"), source_labels=hr_labels)
    run(writer.get_collection(Note, collection_name="hr-salaries").upsert([N("1", "salaries", "hr://file")]))
    run(writer.get_collection(Note, collection_name="notes").upsert([N("1", "vpn guide", "wiki://handbook")]))
    run(writer.get_collection(Note, collection_name="reports").upsert([N("1", "benchmark", "partner://report")]))
    assert run(writer.list_collection_names()) == ["hr-salaries", "notes", "reports"]

    def store(policy):
        return ReceiptStore(ledger, embedding_generator=FakeGenerator(ai_model_id="fake@1"), policy=policy)
    assert run(store(Policy(principals=("user:nobody",))).list_collection_names()) == ["notes", "reports"]
    assert run(store(Policy(principals=("group:hr",))).list_collection_names()) == ["hr-salaries", "notes", "reports"]
    assert run(store(Policy(principals=("group:hr",), commercial_use=True)).list_collection_names()) == \
        ["hr-salaries", "notes"]  # the partner's report is non-commercial
    assert ledger.list_readable("chunk", Policy(principals=("user:nobody",)), distinct="sk_collection") == ["notes", "reports"]


def test_an_upsert_after_an_erasure_writes_the_others(ledger, caplog):
    """BZ-11: a record whose source was erased is left out of an upsert, with a warning naming its key (never the
    URI), and the others are written; the keys returned are every key given (an upsert of one record returns its
    key). An upsert of only that record writes nothing and raises nothing."""
    import logging

    labels = {"wiki://gone": LABELS["wiki://handbook"], **LABELS}
    coll = ReceiptCollection(Note, collection_name="notes", ledger=ledger, source_labels=labels,
                             embedding_generator=FakeGenerator(ai_model_id="fake@1"))
    run(coll.upsert([N("g", "vpn gone", "wiki://gone")]))
    ledger.erase(uri="wiki://gone", reason="request")
    with caplog.at_level(logging.WARNING, "receiptdb.integrations"):
        assert run(coll.upsert([N("g", "vpn gone, edited", "wiki://gone"), N("k", "vpn kept", "wiki://handbook")])) == ["g", "k"]
        assert run(coll.upsert(N("g", "vpn gone, edited again", "wiki://gone"))) == "g"
    assert run(coll.get("g")) is None and run(coll.get("k")).text == "vpn kept"
    assert caplog.text.count("1 record left out of the write") == 2 and "'g'" in caplog.text
    assert "wiki://gone" not in caplog.text
