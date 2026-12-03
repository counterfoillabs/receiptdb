"""ReceiptVectorStore against the docker Postgres. Skipped without langchain-core or Postgres."""

import psycopg
import pytest

pytest.importorskip("langchain_core")

from langchain_core.documents import Document  # noqa: E402
from langchain_core.embeddings import DeterministicFakeEmbedding  # noqa: E402

from receiptdb import Ledger, Policy  # noqa: E402
from receiptdb.integrations.langchain import ReceiptVectorStore  # noqa: E402

LABELS = {
    "wiki://handbook": {"trust": "verified", "license": "internal"},
    "partner://report": {"trust": "medium", "license": "cc-by-nc"},
}


@pytest.fixture
def store():
    try:
        led = Ledger.connect(schema="receipt_test_lc")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    s = ReceiptVectorStore(DeterministicFakeEmbedding(size=32), led, embedding_model="fake@1", source_labels=LABELS)
    s.add_documents([
        Document("vpn setup guide", metadata={"source": "wiki://handbook", "page": 1}),
        Document("vpn throughput benchmark", metadata={"source": "partner://report"}),
    ])
    yield s
    led.close()


def test_documents_carry_receipts_and_metadata(store):
    docs = store.similarity_search("vpn", k=5)
    assert len(docs) == 2
    guide = next(d for d in docs if d.page_content == "vpn setup guide")
    assert guide.metadata["page"] == 1
    assert (guide.metadata["trust"], guide.metadata["license"]) == ("verified", "internal")
    assert guide.metadata["unknown_provenance"] is True  # the handbook's labels don't assert its origin (M3-17)
    assert guide.id == guide.metadata["receipt_id"]


def test_policy_through_retriever(store):
    retriever = store.as_retriever(search_kwargs={"k": 5, "policy": Policy(commercial_use=True)})
    assert [d.metadata["origins"] for d in retriever.invoke("vpn")] == [["wiki://handbook"]]


def test_retract_cascades_to_recorded_answers(store):
    docs = store.similarity_search("vpn", k=5)
    answer = store.record_answer("vpn?", "see the guide", docs, "agent:test@1", asked_by="alice")
    impact = store.retract("partner://report", "withdrawn")
    assert impact.by_kind == {"source": 1, "chunk": 1, "embedding": 1, "answer": 1}
    assert store.ledger.get(answer)["status"] == "retracted"
    assert [d.page_content for d in store.similarity_search("vpn", k=5)] == ["vpn setup guide"]


def test_delete_retracts_by_id_and_missing_source_is_rejected(store):
    ids = store.add_texts(["loose note"], [{"source": "wiki://handbook"}])
    assert store.delete(ids)
    assert store.ledger.get(ids[0])["status"] == "retracted"
    assert store.add_texts(["loose note"], [{"source": "wiki://handbook"}]) == ids  # adding it back works
    assert store.similarity_search("loose note", k=1)[0].page_content == "loose note"
    with pytest.raises(ValueError, match="source"):
        store.add_texts(["orphan chunk"], [{}])


def test_replace_sources_supersedes_changed_versions_only(store):
    v1 = [Document("start with $1500", metadata={"source": "rules.pdf", "page": 2}),
          Document("pass go collect $200", metadata={"source": "rules.pdf", "page": 3})]
    store.add_documents(v1, replace_sources=True)
    docs = store.similarity_search("start money", k=5)
    answer = store.record_answer("start money?", "$1500", docs, "agent:test@1")
    store.record_answer("start money?", "$1500", docs, "agent:test@1")  # same answer again: a separate event

    store.add_documents(v1, replace_sources=True)  # unchanged re-run: no-op
    assert store.last_superseded == []

    v2 = [Document("start with $2000", metadata={"source": "rules.pdf", "page": 2}), v1[1]]
    store.add_documents(v2, replace_sources=True)
    (impact,) = store.last_superseded
    assert impact.by_kind["answer"] == 2 and impact.by_kind["chunk"] == 2
    assert store.ledger.get(answer)["status"] == "superseded"
    texts = {d.page_content for d in store.similarity_search("start money", k=10)}
    assert "start with $2000" in texts and "start with $1500" not in texts


def test_page_versioning_supersedes_only_what_used_the_changed_page(store):
    store.version_by = "page"
    v1 = [Document("start with $1500", metadata={"source": "rules.pdf", "page": 2}),
          Document("pass go collect $200", metadata={"source": "rules.pdf", "page": 3}),
          Document("jail after three doubles", metadata={"source": "rules.pdf", "page": 4})]
    store.add_documents(v1, replace_sources=True)
    by_text = {d.page_content: d for d in store.similarity_search("rules", k=10)}
    uses_page_2 = store.record_answer("start?", "$1500", [by_text["start with $1500"]], "agent:test@1")
    uses_page_3 = store.record_answer("go?", "$200", [by_text["pass go collect $200"]], "agent:test@1")

    # Page 2 changes; page 4 is removed from the new edition.
    v2 = [Document("start with $2000", metadata={"source": "rules.pdf", "page": 2}), v1[1]]
    store.add_documents(v2, replace_sources=True)
    (impact,) = store.last_superseded
    assert impact.by_kind == {"part": 2, "chunk": 2, "embedding": 2, "answer": 1}
    assert store.ledger.get(uses_page_2)["status"] == "superseded"
    assert store.ledger.get(uses_page_3)["status"] == "active"
    assert {d.page_content for d in store.similarity_search("rules", k=10)} >= {"start with $2000", "pass go collect $200"}

    # Retracting the file still reaches every page and the answer that survived.
    assert store.retract("rules.pdf", "withdrawn").by_kind["answer"] == 1


def test_remote_store_over_http():
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.client import ReceiptClient
    from receiptdb.integrations.langchain import RemoteReceiptVectorStore
    from receiptdb.server import create_app

    try:
        Ledger.connect(schema="receipt_test_lc_remote").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    with TestClient(create_app(schema="receipt_test_lc_remote", api_key="k")) as http:
        store = RemoteReceiptVectorStore(DeterministicFakeEmbedding(size=32), ReceiptClient(api_key="k", http=http),
                                         embedding_model="fake@1", source_labels=LABELS)
        v1 = [Document("vpn setup guide", metadata={"source": "wiki://handbook"}),
              Document("vpn throughput benchmark", metadata={"source": "partner://report"})]
        store.add_documents(v1, replace_sources=True)
        docs = store.similarity_search("vpn", k=5)
        assert {d.metadata["license"] for d in docs} == {"internal", "cc-by-nc"}
        assert all(d.metadata["unknown_provenance"] for d in docs)
        commercial = store.as_retriever(search_kwargs={"k": 5, "policy": {"commercial_use": True}}).invoke("vpn")
        assert [d.metadata["origins"] for d in commercial] == [["wiki://handbook"]]
        answer = store.record_answer("vpn?", "see guide", docs, "agent@1", asked_by="alice")
        store.add_documents([Document("vpn setup guide v2", metadata={"source": "wiki://handbook"}), v1[1]],
                            replace_sources=True)
        assert len(store.last_superseded) == 1 and store.last_superseded[0]["by_kind"]["answer"] == 1
        assert {d.page_content for d in store.similarity_search("vpn", k=5)} == {"vpn setup guide v2", "vpn throughput benchmark"}
        assert http.get(f"/v1/records/{answer}", headers={"Authorization": "Bearer k"}).json()["status"] == "superseded"


def test_remote_replace_sources_supersedes_restricted_versions_and_links_them():
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.client import ReceiptClient
    from receiptdb.integrations.langchain import RemoteReceiptVectorStore
    from receiptdb.server import create_app

    schema = "receipt_test_lc_remote_acl"
    try:
        Ledger.connect(schema=schema).init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    hr = {"wiki://bands": {"trust": "verified", "license": "internal", "readers": ["group:hr"]}}
    with TestClient(create_app(schema=schema, api_key="k")) as http:
        store = RemoteReceiptVectorStore(DeterministicFakeEmbedding(size=32), ReceiptClient(api_key="k", http=http),
                                         embedding_model="fake@1", source_labels=hr)
        store.add_documents([Document("bands v1", metadata={"source": "wiki://bands"})], replace_sources=True)
        store.add_documents([Document("bands v2", metadata={"source": "wiki://bands"})], replace_sources=True)
        assert len(store.last_superseded) == 1 and store.last_superseded[0]["by_kind"]["source"] == 1
    led = Ledger.connect(schema=schema)
    try:
        versions = led.conn.execute("SELECT id, status FROM records WHERE kind = 'source' ORDER BY created_at").fetchall()
        assert [v["status"] for v in versions] == ["superseded", "active"]
        assert led.current_versions(versions[0]["id"]) == [versions[1]["id"]]   # linked, so rebuilds use v2
    finally:
        led.close()


def test_an_add_writes_its_sources_in_one_batch_and_leaves_a_withdrawn_one_out(store, caplog):
    """M4-08: the sources of one `add_documents` are one transaction and one `put_source_batch` event. A withdrawn
    source's texts are left out, with a warning, and the others written (BZ-11; before, the whole add was refused)."""
    ops = [r["op"] for r in store.ledger.conn.execute("SELECT op FROM events ORDER BY id")]
    assert ops.count("put_source_batch") == 1 and "put_source" not in ops  # the fixture's two sources
    store.retract("partner://report", "withdrawn")
    ids = store.add_texts(["new text", "more"], [{"source": "wiki://new"}, {"source": "partner://report"}])
    assert ids[0] and ids[1] is None
    assert store.ledger.conn.execute("SELECT 1 FROM records WHERE payload = 'new text'").fetchone()
    assert not store.ledger.conn.execute("SELECT 1 FROM records WHERE payload = 'more'").fetchone()
    assert "1 text left out of the write" in caplog.text and "#1" in caplog.text


def test_a_remote_withdrawn_source_is_left_out_and_a_revert_is_the_api_error():
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.client import ApiError, ReceiptClient
    from receiptdb.integrations.langchain import RemoteReceiptVectorStore
    from receiptdb.server import create_app

    try:
        led = Ledger.connect(schema="receipt_test_lc_remote")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    led.put_source_ref("partner://report", LABELS["partner://report"])
    led.retract("partner://report", "withdrawn")
    led.close()
    with TestClient(create_app(schema="receipt_test_lc_remote", api_key="k")) as http:
        store = RemoteReceiptVectorStore(DeterministicFakeEmbedding(size=32), ReceiptClient(api_key="k", http=http),
                                         embedding_model="fake@1", source_labels=LABELS)
        # A retracted source's text is left out and the other written (BZ-11), as the local store does.
        ids = store.add_documents([Document("vpn setup guide", metadata={"source": "wiki://handbook"}),
                                   Document("benchmark", metadata={"source": "partner://report"})])
        assert ids[0] and ids[1] is None
        # A revert to a superseded version is still the refusal `put_source` answered with: not a withdrawal.
        for text in ("v1", "v2"):
            store.add_documents([Document(text, metadata={"source": "wiki://versions"})], replace_sources=True)
        with pytest.raises(ApiError) as e:
            store.add_documents([Document("v1", metadata={"source": "wiki://versions"})], replace_sources=True)
    assert (e.value.status, e.value.code) == (409, "SupersededSourceError")
