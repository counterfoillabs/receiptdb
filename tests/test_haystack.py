"""ReceiptDocumentStore and its retrievers against the docker Postgres (roadmap M4-19). Skipped without haystack-ai or
Postgres. `TestKit` runs Haystack's own document-store test kit; the rest is what ReceiptDB adds."""

import psycopg
import pytest

pytest.importorskip("haystack")

from haystack import Document, Pipeline, component  # noqa: E402
from haystack.components.writers import DocumentWriter  # noqa: E402
from haystack.document_stores.errors import DuplicateDocumentError  # noqa: E402
from haystack.document_stores.types import DuplicatePolicy  # noqa: E402
from haystack.errors import FilterError  # noqa: E402
from haystack.testing.document_store import DocumentStoreBaseTests  # noqa: E402

from receiptdb import Ledger, Policy  # noqa: E402
from receiptdb.integrations.haystack import (ReceiptDocumentStore, ReceiptEmbeddingRetriever,  # noqa: E402
                                             ReceiptHybridRetriever)

LABELS = {
    "wiki://handbook": {"trust": "verified", "license": "internal"},
    "partner://report": {"trust": "medium", "license": "cc-by-nc"},
}
RECEIPT_KEYS = {"receipt_id", "kind", "trust", "license", "ai_generated", "pii", "unknown_provenance", "origins", "readers"}


def vec(*head: float, dim: int = 8) -> list[float]:
    return [*head, *([0.0] * (dim - len(head)))]


def make_ledger(schema: str) -> Ledger:
    try:
        led = Ledger.connect(schema=schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    return led


@pytest.fixture
def ledger():
    led = make_ledger("receipt_test_hs")
    yield led
    led.close()


@pytest.fixture
def store(ledger):
    return ReceiptDocumentStore(ledger, embedding_model="fake@1", default_source="test://default", source_labels=LABELS)


def user_meta(doc: Document) -> dict:
    return {k: v for k, v in doc.meta.items() if k not in RECEIPT_KEYS}


class TestKit(DocumentStoreBaseTests):
    """Haystack's own tests. ReceiptDB differs in three stated ways, so equality compares each document's ID, content and
    its own metadata: not the receipt keys the store adds, not the embedding (ReceiptDB keeps vectors at half
    precision and doesn't return them), not the score, and not the order (the ledger doesn't promise one)."""

    @pytest.fixture
    def document_store(self, ledger):
        return ReceiptDocumentStore(ledger, embedding_model="kit@1", default_source="kit://documents")

    @staticmethod
    def assert_documents_are_equal(received, expected):
        def key(d):
            return (d.id, d.content, sorted((k, repr(v)) for k, v in user_meta(d).items()))
        assert sorted(map(key, received)) == sorted(map(key, expected))

    def test_write_documents(self, document_store):
        docs = [Document(content="a"), Document(content="b")]
        assert document_store.write_documents(docs) == 2
        self.assert_documents_are_equal(document_store.filter_documents(), docs)


# ---------------------------------------------------------------- writing

def test_a_document_with_no_source_is_refused(ledger):
    bare = ReceiptDocumentStore(ledger, embedding_model="fake@1")
    with pytest.raises(ValueError, match="names no source"):
        bare.write_documents([Document(content="orphan")])
    assert bare.count_documents() == 0
    bare.write_documents([Document(content="by path", meta={"file_path": "wiki://handbook"})])  # Haystack's usual key
    assert bare.count_documents() == 1
    with pytest.raises(ValueError, match="no text content"):
        bare.write_documents([Document(content=None, meta={"source": "wiki://handbook"})])


def test_labels_per_source(store):
    store.write_documents([Document(content="vpn guide", meta={"source": "wiki://handbook"}),
                           Document(content="vpn report", meta={"source": "partner://report"}),
                           Document(content="vpn rumour", meta={"source": "chat://anyone"})])
    by = {d.content: d for d in store.filter_documents()}
    assert (by["vpn guide"].meta["trust"], by["vpn guide"].meta["license"]) == ("verified", "internal")
    assert by["vpn report"].meta["license"] == "cc-by-nc"
    assert by["vpn rumour"].meta["trust"] == "untrusted"  # unlabelled: the restrictive defaults
    assert by["vpn guide"].meta["origins"] == ["wiki://handbook"]
    labelled = ReceiptDocumentStore(store.ledger, embedding_model="fake@1",
                                    source_labels=lambda uri, meta: {"trust": "verified"} if meta.get("vouched") else {})
    labelled.write_documents([Document(content="by function", meta={"source": "fn://a", "vouched": True})])
    assert next(d for d in labelled.filter_documents() if d.content == "by function").meta["trust"] == "verified"


def test_ids_round_trip(store):
    doc = Document(content="one")
    store.write_documents([doc])
    got = store.filter_documents()[0]
    assert got.id == doc.id and got.meta["receipt_id"] != doc.id  # Haystack's ID returned; the record's beside it
    assert store.ledger.get(got.meta["receipt_id"], exact=True)["kind"] == "chunk"
    store.delete_documents([got.meta["receipt_id"]])  # the receipt ID works too
    assert store.count_documents() == 0


def test_duplicate_policies(store):
    a, b = Document(id="a", content="alpha"), Document(id="b", content="beta")
    assert store.write_documents([a]) == 1
    with pytest.raises(DuplicateDocumentError):
        store.write_documents([a])  # NONE is FAIL, as Haystack's own store
    assert store.write_documents([a, b], policy=DuplicatePolicy.SKIP) == 1  # only b is new
    assert store.write_documents([a, b], policy=DuplicatePolicy.OVERWRITE) == 2  # unchanged: a no-op, counted
    assert store.count_documents() == 2
    with pytest.raises(DuplicateDocumentError):
        store.write_documents([Document(id="c", content="gamma"), Document(id="c", content="again")],
                              policy=DuplicatePolicy.FAIL)  # a repeat inside one batch
    assert store.count_documents() == 2


def test_a_failed_batch_writes_nothing(store):
    store.write_documents([Document(id="a", content="alpha")])
    before = store.ledger.stats()
    with pytest.raises(DuplicateDocumentError):
        store.write_documents([Document(id="n", content="new"), Document(id="a", content="alpha")],
                              policy=DuplicatePolicy.FAIL)
    assert store.ledger.stats() == before


def test_two_documents_with_one_text_are_two_records(store):
    """Review BV-1: a document's ID is in its record's identity (a part per ID), so one text under two IDs is two
    documents, each counted, listed with its own metadata and deleted by its own ID."""
    d1, d2 = Document(content="same text", meta={"page": 1}), Document(content="same text", meta={"page": 2})
    assert d1.id != d2.id  # Haystack's default ID hashes the metadata too
    assert store.write_documents([d1, d2]) == 2
    assert store.count_documents() == 2
    assert sorted((d.id, d.meta["page"]) for d in store.filter_documents()) == sorted([(d1.id, 1), (d2.id, 2)])
    receipts = {d.meta["receipt_id"] for d in store.filter_documents()}
    assert len(receipts) == 2
    for d in store.filter_documents():  # each version is a part of the source: origins and labels come through it
        assert d.meta["origins"] == ["test://default"]
        parents = store.ledger.conn.execute("SELECT p.kind FROM edges e JOIN records p ON p.id = e.parent WHERE e.child = %s",
                                            (d.meta["receipt_id"],)).fetchall()
        assert [r["kind"] for r in parents] == ["part"]
    store.delete_documents([d2.id])
    assert [d.id for d in store.filter_documents()] == [d1.id]
    with pytest.raises(DuplicateDocumentError):
        store.write_documents([d1], policy=DuplicatePolicy.FAIL)  # its ID exists
    assert store.write_documents([d2], policy=DuplicatePolicy.FAIL) == 1  # deleted: its ID doesn't, so it comes back
    assert store.count_documents() == 2
    assert store.write_documents([Document(id="x", content="shared"), Document(id="y", content="shared")]) == 2  # explicit IDs
    assert sorted(d.id for d in store.filter_documents() if d.content == "shared") == ["x", "y"]


def test_overwrite_with_a_new_vector_stores_it(store):
    """Review BV-1: `OVERWRITE` of an ID with a changed embedding (same text and metadata) writes the new vector as a new
    version, rather than keeping the old one silently or raising the ledger's error."""
    store.write_documents([Document(id="v", content="re-embedded", embedding=vec(1.0, 0.0))])
    store.write_documents([Document(id="v", content="re-embedded", embedding=vec(0.0, 1.0))], policy=DuplicatePolicy.OVERWRITE)
    hits = store.search(vector=vec(0.0, 1.0), text=None, mode="vector", top_k=5)
    assert [d.id for d in hits] == ["v"] and hits[0].score == pytest.approx(1.0, abs=1e-3)
    assert store.count_documents() == 1
    store.write_documents([Document(id="v", content="re-embedded", embedding=vec(0.0, 1.0))], policy=DuplicatePolicy.OVERWRITE)
    assert store.ledger.stats()["superseded"]["embedding"] == 1  # the same vector again: a no-op


def test_a_write_that_fails_part_way_writes_nothing(store, monkeypatch):
    """Review BV-2: the write is one transaction. A mixed-dimension batch is refused by name before anything is
    written; a failure after the new version is derived leaves the old version alone active, and the retry writes."""
    store.write_documents([Document(id="base", content="eight dimensions", embedding=vec(1.0))])
    before, count = store.ledger.stats(), store.count_documents()
    with pytest.raises(ValueError, match="document b"):
        store.write_documents([Document(id="a", content="a", embedding=vec(1.0)),
                               Document(id="b", content="b", embedding=vec(1.0, dim=4))])
    with pytest.raises(ValueError, match="document c"):  # the batch agrees with itself, not with the ledger
        store.write_documents([Document(id="c", content="c", embedding=vec(1.0, dim=4))])
    assert store.ledger.stats() == before and store.count_documents() == count
    store.write_documents([Document(id="d", content="old", embedding=vec(0.0, 1.0))])
    before = store.ledger.stats()

    def boom(*args, **kwargs):
        raise RuntimeError("the connection dropped")
    monkeypatch.setattr(store.ledger, "supersede_ids", boom)
    with pytest.raises(RuntimeError):
        store.write_documents([Document(id="d", content="new", embedding=vec(0.0, 0.0, 1.0))], policy=DuplicatePolicy.OVERWRITE)
    assert [d.content for d in store.filter_documents() if d.id == "d"] == ["old"]
    assert store.ledger.stats() == before
    monkeypatch.undo()
    store.write_documents([Document(id="d", content="new", embedding=vec(0.0, 0.0, 1.0))], policy=DuplicatePolicy.OVERWRITE)
    assert [d.content for d in store.filter_documents() if d.id == "d"] == ["new"]
    assert [d.id for d in store.search(vector=vec(0.0, 0.0, 1.0), text=None, mode="vector", top_k=1)] == ["d"]


def test_a_document_read_back_and_written_is_unchanged(store):
    """Review BV-5: the receipt keys the store adds are not the caller's metadata, and a document read back carries
    no vector, so writing what `filter_documents` returned under `OVERWRITE` is a no-op that keeps the vector."""
    store.write_documents([Document(id="e", content="enrich me", meta={"source": "wiki://handbook", "n": 1},
                                    embedding=vec(1.0)),
                           Document(id="f", content="plain", meta={"topic": "x"})])
    before = store.ledger.stats()
    assert store.write_documents(store.filter_documents(), policy=DuplicatePolicy.OVERWRITE) == 2
    assert store.ledger.stats() == before
    assert [d.id for d in store.search(vector=vec(1.0), text=None, mode="vector", top_k=1)] == ["e"]  # the vector kept


def test_overwrite_supersedes_and_cascades(store):
    store.write_documents([Document(id="d", content="old text", meta={"source": "wiki://handbook"})])
    docs = store.filter_documents()
    answer = store.record_answer("q?", "a", docs, "agent:test@1", asked_by="alice")
    store.write_documents([Document(id="d", content="new text", meta={"source": "wiki://handbook"})],
                          policy=DuplicatePolicy.OVERWRITE)
    assert [d.content for d in store.filter_documents()] == ["new text"]
    assert store.ledger.get(docs[0].meta["receipt_id"], exact=True)["status"] == "superseded"
    assert store.ledger.get(answer, exact=True)["status"] == "superseded"  # the answer built on the old version
    # a change of only the metadata is a new version too (it was refused before review BV-1: a record's identity was
    # its source and text)
    newer = store.filter_documents()[0]
    store.write_documents([Document(id="d", content="new text", meta={"source": "wiki://handbook", "x": 1})],
                          policy=DuplicatePolicy.OVERWRITE)
    assert [(d.content, d.meta["x"]) for d in store.filter_documents()] == [("new text", 1)]
    assert store.ledger.get(newer.meta["receipt_id"], exact=True)["status"] == "superseded"


def test_embeddings_stored_and_missing_ones(ledger):
    no_model = ReceiptDocumentStore(ledger, default_source="test://default")
    with pytest.raises(ValueError, match="embedding_model"):
        no_model.write_documents([Document(content="x", embedding=vec(1.0))])
    s = ReceiptDocumentStore(ledger, embedding_model="fake@1", default_source="test://default")
    s.write_documents([Document(content="with vector", embedding=vec(1.0)), Document(content="without vector")])
    assert s.count_documents() == 2
    assert [d.content for d in s.search(vector=vec(1.0), text=None, mode="vector", top_k=5)] == ["with vector"]
    # retrieval, keyword included, ranks documents that have a vector: one without is found by filters only
    assert s.search(vector=vec(1.0), text="without", mode="keyword", top_k=5) == []
    assert [d.content for d in s.filter_documents({"field": "content", "operator": "==", "value": "without vector"})] == [
        "without vector"]
    assert all(d.embedding is None for d in s.filter_documents())  # vectors are kept, not returned


# --------------------------------------------------------------- deleting

def test_delete_cascades_and_unknown_ids_are_ignored(store):
    store.write_documents([Document(id="k", content="keep me"), Document(id="g", content="going")])
    docs = {d.id: d for d in store.filter_documents()}
    answer = store.record_answer("q?", "a", [docs["g"]], "agent:test@1")
    store.delete_documents(["nope", "g"])
    assert [d.id for d in store.filter_documents()] == ["k"]
    assert store.ledger.get(answer, exact=True)["status"] == "retracted"
    store.delete_documents(["nope"])  # nothing to delete: no error
    store.delete_documents([store.ledger.put_source("x://s", "t")])  # a source's receipt ID is not a document: ignored
    assert store.count_documents() == 1
    store.write_documents([Document(id="g", content="going")])  # writing it again brings it back
    assert store.count_documents() == 2


# --------------------------------------------------------------- policy

def test_policy_applies_to_every_read(ledger):
    docs = [Document(content="vpn guide", meta={"source": "wiki://handbook"}, embedding=vec(1.0, 0.1)),
            Document(content="vpn report", meta={"source": "partner://report"}, embedding=vec(1.0, 0.2))]
    open_store = ReceiptDocumentStore(ledger, embedding_model="fake@1", source_labels=LABELS)
    open_store.write_documents(docs)
    commercial = ReceiptDocumentStore(ledger, embedding_model="fake@1", source_labels=LABELS,
                                      policy=Policy(commercial_use=True))
    assert open_store.count_documents() == 2
    assert commercial.count_documents() == 1
    assert [d.content for d in commercial.filter_documents()] == ["vpn guide"]
    assert [d.content for d in commercial.search(vector=vec(1.0), text=None, mode="vector", top_k=5)] == ["vpn guide"]
    retriever = ReceiptEmbeddingRetriever(open_store, policy=Policy(commercial_use=True))  # a retriever's own
    assert [d.content for d in retriever.run(query_embedding=vec(1.0))["documents"]] == ["vpn guide"]
    assert len(retriever.run(query_embedding=vec(1.0), policy=Policy())["documents"]) == 2  # a run's own replaces it
    restricted = ReceiptDocumentStore(ledger, embedding_model="fake@1", policy=Policy(principals=("user:nobody",)))
    private = ReceiptDocumentStore(ledger, embedding_model="fake@1", source_labels={"hr://file": {"readers": ["group:hr"]}})
    private.write_documents([Document(content="salaries", meta={"source": "hr://file"}, embedding=vec(0.0, 1.0))])
    assert restricted.count_documents() == 2  # the HR file is not counted for someone outside the group
    allowed = ReceiptDocumentStore(ledger, embedding_model="fake@1", policy=Policy(principals=("user:x", "group:hr")))
    assert allowed.count_documents() == 3


# ------------------------------------------------------------- retrievers

@pytest.fixture
def loaded(store):
    store.write_documents([
        Document(content="vpn setup guide", meta={"source": "wiki://handbook", "kind_of": "guide"}, embedding=vec(1.0, 0.0)),
        Document(content="vpn throughput benchmark clause 7.3", meta={"source": "partner://report", "kind_of": "report"},
                 embedding=vec(0.9, 0.3)),
        Document(content="holiday calendar", meta={"source": "wiki://handbook", "kind_of": "guide"}, embedding=vec(0.0, 1.0)),
    ])
    return store


def test_embedding_retriever(loaded):
    docs = ReceiptEmbeddingRetriever(loaded, top_k=2).run(query_embedding=vec(1.0))["documents"]
    assert [d.content for d in docs] == ["vpn setup guide", "vpn throughput benchmark clause 7.3"]
    assert docs[0].score > docs[1].score and RECEIPT_KEYS <= set(docs[0].meta)
    assert docs[0].meta["kind_of"] == "guide"
    assert ReceiptEmbeddingRetriever(loaded).run(query_embedding=vec(1.0), top_k=1)["documents"][0].content == "vpn setup guide"
    assert ReceiptEmbeddingRetriever(loaded).run(query_embedding=vec(1.0), top_k=0)["documents"] == []
    with pytest.raises(ValueError):
        ReceiptEmbeddingRetriever(loaded, top_k=0)
    with pytest.raises(TypeError):
        ReceiptEmbeddingRetriever(object())


def test_hybrid_retriever(loaded):
    kw = ReceiptHybridRetriever(loaded, mode="keyword", top_k=3)
    assert [d.content for d in kw.run(query="clause 7.3", query_embedding=vec(1.0))["documents"]] == [
        "vpn throughput benchmark clause 7.3"]
    hy = ReceiptHybridRetriever(loaded, mode="hybrid", top_k=3)
    assert hy.run(query="clause 7.3", query_embedding=vec(1.0))["documents"][0].content.startswith("vpn")
    with pytest.raises(ValueError, match="embedding"):
        loaded.search(vector=None, text="clause 7.3", mode="keyword", top_k=1)
    with pytest.raises(ValueError, match="mode"):
        ReceiptHybridRetriever(loaded, mode="nonsense")


def test_a_filtered_search_returns_up_to_top_k_above_200(store):
    """Review BV-6: the filtered search's depth is never below `top_k`."""
    store.write_documents([Document(content=f"doc {i}", meta={"n": i}, embedding=vec(1.0, i / 260)) for i in range(260)])
    everyone = {"field": "meta.n", "operator": ">=", "value": 0}
    assert len(ReceiptEmbeddingRetriever(store, top_k=250).run(query_embedding=vec(1.0), filters=everyone)["documents"]) == 250


def test_filters_after_search_can_return_fewer(loaded):
    only_reports = {"field": "meta.kind_of", "operator": "==", "value": "report"}
    docs = ReceiptEmbeddingRetriever(loaded, top_k=3).run(query_embedding=vec(1.0), filters=only_reports)["documents"]
    assert [d.content for d in docs] == ["vpn throughput benchmark clause 7.3"]
    merged = ReceiptEmbeddingRetriever(loaded, filters=only_reports, top_k=3)
    assert len(merged.run(query_embedding=vec(1.0))["documents"]) == 1
    with pytest.raises(FilterError):
        loaded.filter_documents({"operator": "AND", "conditions": [{"operator": "==", "value": 1}]})
    with pytest.raises(ValueError):
        loaded.filter_documents({"nonsense": True})


def test_record_answer_and_retraction(loaded):
    docs = ReceiptEmbeddingRetriever(loaded, top_k=3).run(query_embedding=vec(1.0))["documents"]
    answer = loaded.record_answer("vpn?", "see the guide", docs, "agent:test@1", asked_by="alice")
    impact = loaded.retract("partner://report", "withdrawn")
    assert impact.by_kind["answer"] == 1 and loaded.ledger.get(answer, exact=True)["status"] == "retracted"
    assert "vpn throughput benchmark clause 7.3" not in [d.content for d in loaded.filter_documents()]
    assert "vpn throughput benchmark clause 7.3" not in [
        d.content for d in ReceiptEmbeddingRetriever(loaded).run(query_embedding=vec(1.0))["documents"]]
    with pytest.raises(ValueError, match="receipt_id"):
        loaded.record_answer("q", "a", [Document(content="made up")], "agent:test@1")


# ---------------------------------------------------------- serialisation

def test_to_dict_never_holds_the_dsn(ledger):
    s = ReceiptDocumentStore(ledger, embedding_model="fake@1", default_source="test://d", source_labels=LABELS,
                             policy=Policy(commercial_use=True, principals=("user:a",)))
    data = s.to_dict()
    flat = repr(data)
    assert "dsn" not in flat.lower() and "postgresql://" not in flat
    assert data["init_parameters"]["schema"] == ledger.schema()
    back = ReceiptDocumentStore.from_dict(data)  # connects from RECEIPTDB_DSN, as the tests' Ledger.connect does
    try:
        assert back.policy == s.policy and back.source_labels == LABELS and back.embedding_model == "fake@1"
    finally:
        back.ledger.close()
    with pytest.raises(ValueError, match="function"):
        ReceiptDocumentStore(ledger, source_labels=lambda uri, meta: {}).to_dict()


def test_a_pipeline_round_trips(loaded):
    pipe = Pipeline()
    pipe.add_component("retriever", ReceiptEmbeddingRetriever(loaded, top_k=2, policy=Policy(commercial_use=True)))
    again = Pipeline.loads(pipe.dumps(), allowed_modules=["receiptdb.integrations.haystack"])  # Haystack 3 refuses unlisted modules
    try:
        retriever = again.get_component("retriever")
        assert isinstance(retriever.document_store, ReceiptDocumentStore) and retriever.policy == Policy(commercial_use=True)
        assert [d.content for d in retriever.run(query_embedding=vec(1.0))["documents"]] == [
            "vpn setup guide", "holiday calendar"]  # the commercial policy leaves out the non-commercial report
    finally:
        again.get_component("retriever").document_store.ledger.close()


# ------------------------------------------------------------- pipeline

@component
class FakeEmbedder:
    """Two dimensions of a deterministic, tiny model, so the pipeline needs no download."""

    @component.output_types(documents=list[Document])
    def run(self, documents: list[Document]):
        return {"documents": [Document(id=d.id, content=d.content, meta=d.meta, embedding=self._vec(d.content))
                              for d in documents]}

    @staticmethod
    def _vec(text: str) -> list[float]:
        return vec(float("vpn" in text), float("holiday" in text))


@component
class FakeQueryEmbedder:
    @component.output_types(embedding=list[float])
    def run(self, text: str):
        return {"embedding": FakeEmbedder._vec(text)}


def test_pipeline_end_to_end(store):
    index = Pipeline()
    index.add_component("embed", FakeEmbedder())
    index.add_component("write", DocumentWriter(store))
    index.connect("embed.documents", "write.documents")
    index.run({"embed": {"documents": [Document(content="vpn setup guide", meta={"source": "wiki://handbook"}),
                                       Document(content="holiday calendar", meta={"source": "wiki://handbook"})]}})
    query = Pipeline()
    query.add_component("embed", FakeQueryEmbedder())
    query.add_component("retrieve", ReceiptEmbeddingRetriever(store, top_k=1))
    query.connect("embed.embedding", "retrieve.query_embedding")
    out = query.run({"embed": {"text": "how do I set up the vpn"}})
    assert [d.content for d in out["retrieve"]["documents"]] == ["vpn setup guide"]


def test_reopen_sees_documents(store):
    store.write_documents([Document(id="r", content="remember me")])
    reopened = ReceiptDocumentStore(Ledger.connect(schema=store.ledger.schema()), embedding_model="fake@1")
    try:
        assert [d.id for d in reopened.filter_documents()] == ["r"]
    finally:
        reopened.ledger.close()


def test_list_readable_pages_counts_and_applies_the_whole_policy(ledger):
    """The ledger method both adapters read through: labels and access (not access alone, as `list_records`), paged."""
    s = ReceiptDocumentStore(ledger, default_source="test://d", source_labels=LABELS)
    s.write_documents([Document(id=f"p{i}", content=f"page {i}", meta={"source": "wiki://handbook", "n": i}) for i in range(5)]
                      + [Document(id="r", content="report", meta={"source": "partner://report"})])
    commercial = Policy(commercial_use=True)
    assert ledger.list_readable("chunk", None, count=True) == 6
    assert ledger.list_readable("chunk", commercial, count=True) == 5  # the non-commercial report is not readable
    assert ledger.list_records(kind="chunk", status="active", policy=commercial, limit=10).__len__() == 6  # access alone
    seen, after = [], None
    while True:
        page = ledger.list_readable("chunk", commercial, limit=2, after=after)
        seen += [r["payload"] for r in page]
        if len(page) < 2:
            break
        after = page[-1]["id"]
    assert sorted(seen) == [f"page {i}" for i in range(5)]
    assert [r["payload"] for r in ledger.list_readable("chunk", None, meta={"n": 3})] == ["page 3"]
    ledger.retract_ids([ledger.list_readable("chunk", None, meta={"n": 3})[0]["id"]], "test")
    assert ledger.list_readable("chunk", None, count=True) == 5  # withdrawn records are not active
    memories = Policy(kinds=("memory",))  # the policy's kinds, as a search applies them (review BV-4)
    assert ledger.list_readable("chunk", memories, count=True) == 0 and ledger.list_readable("chunk", memories) == []
    assert ReceiptDocumentStore(ledger, policy=memories).count_documents() == 0
    assert ledger.list_readable("chunk", Policy(kinds=("chunk",)), count=True) == 5


def test_the_duplicate_lookup_is_unordered_and_one_per_batch(store, monkeypatch):
    """Review BV-3: a sorted lookup walks the ordering index until it meets the row, so the write's and the delete's
    lookups by Haystack ID carry no ORDER BY, and a batch makes one per kind, not one per document. (The SQL, not a
    plan: a plan assertion is G-10's trap.)"""
    store.write_documents([Document(id=f"o{i}", content=f"old {i}") for i in range(3)])
    seen: list[str] = []
    execute = store.ledger.conn.execute

    def spy(query, *args, **kwargs):
        seen.append(str(query))
        return execute(query, *args, **kwargs)
    monkeypatch.setattr(store.ledger.conn, "execute", spy)
    store.write_documents([Document(id=f"o{i}", content=f"new {i}") for i in range(3)]
                          + [Document(id=f"n{i}", content=f"fresh {i}") for i in range(3)], policy=DuplicatePolicy.OVERWRITE)
    store.delete_documents(["o0", "n1", "nope"])
    lookups = [q for q in seen if "r.meta @>" in q]
    assert lookups and all("ORDER BY" not in q.upper() for q in lookups)
    assert len(lookups) <= 4  # the write's chunks and parts, the delete's chunks and parts
    assert all("r.meta <> '{}'::jsonb" in q for q in lookups)  # the partial GIN index's predicate
