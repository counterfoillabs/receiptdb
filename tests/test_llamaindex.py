"""LlamaIndex ReceiptVectorStore against the docker Postgres. Skipped without llama-index-core or Postgres."""

import psycopg
import pytest

pytest.importorskip("llama_index.core")

from llama_index.core import Document, StorageContext, VectorStoreIndex  # noqa: E402
from llama_index.core.embeddings import MockEmbedding  # noqa: E402
from llama_index.core.node_parser import SentenceSplitter  # noqa: E402

from receiptdb import Ledger, Policy  # noqa: E402
from receiptdb.integrations.llamaindex import ReceiptVectorStore  # noqa: E402

LABELS = {
    "wiki://policy": {"trust": "verified", "license": "internal"},
    "partner://report": {"trust": "medium", "license": "cc-by-nc"},
}
EMBED = MockEmbedding(embed_dim=16)


def doc(text: str, uri: str) -> Document:
    return Document(text=text, id_=uri, metadata={"source": uri})


@pytest.fixture
def setup():
    try:
        led = Ledger.connect(schema="receipt_test_li")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    store = ReceiptVectorStore("mock@16", led, source_labels=LABELS)
    index = VectorStoreIndex.from_documents(
        [doc("Monitors may be expensed up to $300.", "wiki://policy"), doc("Throughput reached 940 Mbps.", "partner://report")],
        storage_context=StorageContext.from_defaults(vector_store=store),
        embed_model=EMBED,
        transformations=[SentenceSplitter()],
    )
    yield store, index
    led.close()


def test_retrieval_carries_receipts_and_honours_policy(setup):
    store, index = setup
    nodes = index.as_retriever(similarity_top_k=5).retrieve("anything")
    assert {n.node.metadata["license"] for n in nodes} == {"internal", "cc-by-nc"}
    assert all(n.node.metadata["unknown_provenance"] for n in nodes)  # nothing asserted their origin (M3-17)
    assert nodes[0].node.ref_doc_id in {"wiki://policy", "partner://report"}
    commercial = index.as_retriever(similarity_top_k=5, vector_store_kwargs={"policy": Policy(commercial_use=True)})
    assert [n.node.metadata["origins"] for n in commercial.retrieve("anything")] == [["wiki://policy"]]


def test_refresh_supersedes_old_version_and_its_answers(setup):
    store, index = setup
    nodes = index.as_retriever(similarity_top_k=5).retrieve("monitor")
    answer = store.record_answer("monitor?", "$300", nodes, "agent:test@1", asked_by="alice")

    index.refresh_ref_docs([doc("Monitors may be expensed up to $450.", "wiki://policy")])
    assert store.ledger.get(answer)["status"] == "superseded"  # replaced, not withdrawn
    [f] = [f for f in store.ledger.followups() if f["answer_id"] == answer]
    assert f["asked_by"] == "alice" and f["replaced"]            # the new version is linked
    assert all(i.op != "retract_parts" for i in store.take_impacts())
    texts = {n.node.get_content() for n in index.as_retriever(similarity_top_k=5).retrieve("monitor")}
    assert "Monitors may be expensed up to $450." in texts
    assert "Monitors may be expensed up to $300." not in texts


def test_delete_and_source_retraction(setup):
    store, index = setup
    index.delete_ref_doc("partner://report")
    assert all(n.node.ref_doc_id != "partner://report" for n in index.as_retriever(similarity_top_k=5).retrieve("x"))
    assert store.retract("wiki://policy", "withdrawn").by_kind["chunk"] == 1
    assert index.as_retriever(similarity_top_k=5).retrieve("x") == []


def test_remote_store_versions_documents_over_http():
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.client import ApiError, ReceiptClient
    from receiptdb.integrations.llamaindex import RemoteReceiptVectorStore
    from receiptdb.server import create_app

    try:
        Ledger.connect(schema="receipt_test_li_remote").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    with TestClient(create_app(schema="receipt_test_li_remote", api_key="k")) as http:
        client = ReceiptClient(api_key="k", http=http)
        store = RemoteReceiptVectorStore(client, "mock@16", source_labels=LABELS)
        index = VectorStoreIndex.from_documents(
            [doc("Monitors may be expensed up to $300.", "wiki://policy"), doc("Throughput reached 940 Mbps.", "partner://report")],
            storage_context=StorageContext.from_defaults(vector_store=store), embed_model=EMBED,
            transformations=[SentenceSplitter()])
        nodes = index.as_retriever(similarity_top_k=5).retrieve("monitor")
        assert {n.node.metadata["license"] for n in nodes} == {"internal", "cc-by-nc"}
        assert all(n.node.metadata["unknown_provenance"] for n in nodes)
        commercial = index.as_retriever(similarity_top_k=5, vector_store_kwargs={"policy": {"commercial_use": True}})
        assert [n.node.metadata["origins"] for n in commercial.retrieve("x")] == [["wiki://policy"]]

        answer = store.record_answer("monitor?", "$300", nodes, "agent:test@1", asked_by="alice")
        index.refresh_ref_docs([doc("Monitors may be expensed up to $450.", "wiki://policy")])
        assert client.get(answer)["status"] != "active"
        assert any(i["by_kind"].get("answer") for i in store.take_impacts())
        texts = {n.node.get_content() for n in index.as_retriever(similarity_top_k=5).retrieve("monitor")}
        assert "Monitors may be expensed up to $450." in texts and "Monitors may be expensed up to $300." not in texts

        index.delete_ref_doc("partner://report")
        assert all(n.node.metadata["origins"] != ["partner://report"]
                   for n in index.as_retriever(similarity_top_k=5).retrieve("x"))
        with pytest.raises(ApiError) as e:
            client.retract_parts("wiki://policy", reason="")
        assert e.value.status == 422


def test_an_add_writes_its_sources_in_one_batch(setup):
    """M4-08: the sources of one `add` (here the index's two documents) are one transaction and one event."""
    store, _ = setup
    ops = [r["op"] for r in store._ledger.conn.execute("SELECT op FROM events ORDER BY id")]
    assert ops.count("put_source_batch") == 1 and "put_source" not in ops
