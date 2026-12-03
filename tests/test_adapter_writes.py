"""The Python stores' writes at once and after a withdrawal (roadmap M4-32): a framework's handle (a Haystack ID; a
LangChain or LlamaIndex source) is written one version at a time under its lock, the current version read under it
(BY-3); a source erased or retracted leaves its documents out of a write rather than failing it (BZ-11). The Semantic
Kernel store's are in `test_semantic_kernel.py` (CI's semantic-kernel job). Skipped without the frameworks or Postgres."""

import logging
import threading

import psycopg
import pytest

from receiptdb import Ledger

SCHEMA = "receipt_test_adapter_writes"
L = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def gate(ledger: Ledger, method: str, entered: threading.Event, go: threading.Event, after: bool = False) -> None:
    """Stop `ledger.<method>` (before its call, or `after` it) until `go` is set, saying so with `entered`; once."""
    original = getattr(ledger, method)

    def stopped(*args, **kwargs):
        if not after:
            entered.set()
            assert go.wait(20)
        out = original(*args, **kwargs)
        if after:
            entered.set()
            assert go.wait(20)
        setattr(ledger, method, original)
        return out
    setattr(ledger, method, stopped)


def race(first, second, method: str, after: bool = False) -> tuple[dict, bool]:
    """`first(ledger)` runs until it reaches `method` inside its write, then `second(ledger)` starts on a connection of
    its own and is given a second to finish before the first is let go. Returns each one's result or exception, and
    whether the second was still waiting when the first was let go (it waits for the handle's lock)."""
    entered, go, out = threading.Event(), threading.Event(), {}

    def run(name, fn, stop):
        w = Ledger.connect(schema=SCHEMA)
        try:
            if stop:
                gate(w, method, entered, go, after)
            out[name] = fn(w)
        except Exception as e:  # noqa: BLE001
            out[name] = e
        finally:
            w.close()

    a = threading.Thread(target=run, args=("first", first, True))
    a.start()
    assert entered.wait(20), out
    b = threading.Thread(target=run, args=("second", second, False))
    b.start()
    b.join(1)
    waited = b.is_alive()
    go.set()
    a.join(30)
    b.join(30)
    return out, waited


def active(led, kind, key, value):
    return [r["payload"] for r in led.conn.execute(
        "SELECT payload FROM records WHERE kind = %s AND status = 'active' AND meta->>%s = %s ORDER BY payload",
        (kind, key, value))]


# ----------------------------------------------------------------------------------------------- Haystack


def haystack(w):
    from receiptdb.integrations.haystack import ReceiptDocumentStore
    return ReceiptDocumentStore(w, embedding_model="fake@1", default_source="test://default",
                                source_labels={"test://default": L, "wiki://1": L, "wiki://2": L, "wiki://3": L})


def test_two_haystack_overwrites_of_one_id_leave_one_version(led):
    pytest.importorskip("haystack")
    from haystack import Document
    from haystack.document_stores.types import DuplicatePolicy
    from receiptdb.integrations.haystack import ID_KEY

    haystack(led).write_documents([Document(id="doc-1", content="version one")])

    def write(text):
        return lambda w: haystack(w).write_documents([Document(id="doc-1", content=text)], policy=DuplicatePolicy.OVERWRITE)
    out, waited = race(write("version two"), write("version three"), "derive_many")
    assert out == {"first": 1, "second": 1} and waited
    assert active(led, "chunk", ID_KEY, "doc-1") == ["version three"]  # the later writer's, superseding the first's
    assert len(active(led, "part", ID_KEY, "doc-1")) == 1
    assert [d.content for d in haystack(led).filter_documents() if d.id == "doc-1"] == ["version three"]


def test_haystack_writes_of_overlapping_ids_in_opposite_orders(led):
    """The IDs' locks are taken in one order, whatever the batch's: two writes of `[a, b]` and `[b, a]` don't
    deadlock, and each ID has one version."""
    pytest.importorskip("haystack")
    from haystack import Document
    from haystack.document_stores.types import DuplicatePolicy
    from receiptdb.integrations.haystack import ID_KEY

    def write(ids, text):
        return lambda w: haystack(w).write_documents([Document(id=i, content=f"{text} {i}") for i in ids],
                                                     policy=DuplicatePolicy.OVERWRITE)
    out, _ = race(write(["a", "b"], "first"), write(["b", "a"], "second"), "derive_many")
    assert out == {"first": 2, "second": 2}, out
    assert active(led, "chunk", ID_KEY, "a") == ["second a"] and active(led, "chunk", ID_KEY, "b") == ["second b"]


def test_two_fail_writes_of_one_new_id(led):
    """`FAIL`'s existence check runs under the ID's lock: of two writes of one new ID at once, one writes and the
    other is refused, never both written."""
    pytest.importorskip("haystack")
    from haystack import Document
    from haystack.document_stores.errors import DuplicateDocumentError
    from receiptdb.integrations.haystack import ID_KEY

    def write(text):
        return lambda w: haystack(w).write_documents([Document(id="new", content=text)])
    out, waited = race(write("mine"), write("theirs"), "derive_many")
    assert out["first"] == 1 and isinstance(out["second"], DuplicateDocumentError) and waited, out
    assert active(led, "chunk", ID_KEY, "new") == ["mine"]


def test_a_failed_write_releases_the_handles_lock(led):
    """A write that raises inside its transaction (two dimensions) rolls back, its lock with it: the next write of the
    ID, on another connection, doesn't wait for the first store's connection to be closed."""
    pytest.importorskip("haystack")
    from haystack import Document
    from haystack.document_stores.types import DuplicatePolicy
    from receiptdb.integrations.haystack import ID_KEY

    store = haystack(led)
    with pytest.raises(ValueError, match="dimensions"):
        store.write_documents([Document(id="x", content="one", embedding=[0.1, 0.2]),
                               Document(id="y", content="two", embedding=[0.1, 0.2, 0.3])])
    done = []

    def other():
        w = Ledger.connect(schema=SCHEMA)
        try:
            done.append(haystack(w).write_documents([Document(id="x", content="one")], policy=DuplicatePolicy.OVERWRITE))
        finally:
            w.close()
    t = threading.Thread(target=other)
    t.start()
    t.join(10)
    assert done == [1] and active(led, "chunk", ID_KEY, "x") == ["one"]


@pytest.mark.parametrize("withdraw", ["erase", "retract"])
def test_a_haystack_reindex_after_an_erasure_writes_the_others(led, caplog, withdraw):
    """BZ-11's acceptance: a pipeline that re-indexes its corpus with `OVERWRITE` after a DSR erased `wiki://1` writes
    the other documents, counts them, and says which it left out (by ID, never the URI); the same for a retraction.
    A batch of only withdrawn documents writes nothing and raises nothing."""
    pytest.importorskip("haystack")
    from haystack import Document
    from haystack.document_stores.types import DuplicatePolicy
    from receiptdb.integrations.haystack import ID_KEY

    store = haystack(led)
    docs = [Document(id=f"d{n}", content=f"page {n}", meta={"source": f"wiki://{n}"}) for n in (1, 2, 3)]
    assert store.write_documents(docs) == 3
    if withdraw == "erase":
        led.erase(uri="wiki://1", reason="request")
    else:
        led.retract("wiki://1", "withdrawn")
    edited = [Document(id=d.id, content=d.content + " edited", meta=d.meta) for d in docs]
    with caplog.at_level(logging.WARNING, "receiptdb.integrations"):
        assert store.write_documents(edited, policy=DuplicatePolicy.OVERWRITE) == 2
    assert active(led, "chunk", ID_KEY, "d2") == ["page 2 edited"] and active(led, "chunk", ID_KEY, "d3") == ["page 3 edited"]
    assert active(led, "chunk", ID_KEY, "d1") == []
    assert "1 document left out of the write" in caplog.text and "d1" in caplog.text and "wiki://1" not in caplog.text
    assert store.write_documents([edited[0]], policy=DuplicatePolicy.OVERWRITE) == 0


# ---------------------------------------------------------------------------------------------- LangChain


class GatedEmbeddings:
    """A LangChain `Embeddings` whose first `embed_documents` waits for `go`, saying so with `entered`: the store's
    model call, inside its write."""
    model = "fake@1"

    def __init__(self, entered=None, go=None):
        from langchain_core.embeddings import DeterministicFakeEmbedding
        self.inner, self.entered, self.go = DeterministicFakeEmbedding(size=32), entered, go

    def embed_documents(self, texts):
        if self.entered is not None:
            self.entered.set()
            assert self.go.wait(20)
            self.entered = None
        return self.inner.embed_documents(texts)

    def embed_query(self, text):
        return self.inner.embed_query(text)


def test_two_langchain_replacements_of_one_source(led):
    """Two `replace_sources=True` writes of one source at once: the second waits for the first's version to be
    written and superseded, then supersedes it; before, the first's chunks were derived from a part the second had
    already superseded and its write failed (`TaintedInputError`)."""
    pytest.importorskip("langchain_core")
    from receiptdb.integrations.langchain import ReceiptVectorStore

    def store(w, emb=None):
        return ReceiptVectorStore(emb or GatedEmbeddings(), w, source_labels={"wiki://bands": L})
    store(led).add_texts(["bands v1"], [{"source": "wiki://bands"}], replace_sources=True)
    entered, go, out = threading.Event(), threading.Event(), {}

    def run(name, text, stop):
        w = Ledger.connect(schema=SCHEMA)
        try:
            if stop:  # the chunks' derive, under the source's lock (the model is asked before it, CI-1)
                gate(w, "derive_many", entered, go)
            out[name] = store(w).add_texts([text], [{"source": "wiki://bands"}], replace_sources=True)
        except Exception as e:  # noqa: BLE001
            out[name] = e
        finally:
            w.close()
    a = threading.Thread(target=run, args=("first", "bands v2", True))
    a.start()
    assert entered.wait(20)
    b = threading.Thread(target=run, args=("second", "bands v3", False))
    b.start()
    b.join(1)
    waited = b.is_alive()
    go.set()
    a.join(30)
    b.join(30)
    assert all(isinstance(v, list) for v in out.values()) and waited, out
    assert led.conn.execute("SELECT array_agg(payload ORDER BY payload) AS p FROM records WHERE kind = 'chunk' "
                            "AND status = 'active'").fetchone()["p"] == ["bands v3"]


def test_a_langchain_replacement_asks_its_model_holding_no_lock(led):
    """CI-1: a `replace_sources=True` write asks its embedding model before the source's transaction, so while the model
    works the write holds no advisory lock and no open transaction, and a write of that URI isn't held up by it."""
    pytest.importorskip("langchain_core")
    from receiptdb.integrations.langchain import ReceiptVectorStore

    entered, go, out = threading.Event(), threading.Event(), {}
    w = Ledger.connect(schema=SCHEMA)
    pid = w.conn.info.backend_pid

    def run():
        try:
            out["write"] = ReceiptVectorStore(GatedEmbeddings(entered, go), w, source_labels={"wiki://bands": L}) \
                .add_texts(["bands v1"], [{"source": "wiki://bands"}], replace_sources=True)
        except Exception as e:  # noqa: BLE001
            out["write"] = e
    t = threading.Thread(target=run)
    t.start()
    try:
        assert entered.wait(20)
        locks = led.conn.execute("SELECT count(*) AS n FROM pg_locks WHERE pid = %s AND locktype = 'advisory'",
                                 (pid,)).fetchone()["n"]
        state = led.conn.execute("SELECT state FROM pg_stat_activity WHERE pid = %s", (pid,)).fetchone()["state"]
        with led.conn.transaction():
            led.conn.execute("SET LOCAL lock_timeout = '500ms'")
            led.put_source_ref("wiki://bands", L)
    finally:
        go.set()
        t.join(30)
        w.close()
    assert locks == 0 and state == "idle", (locks, state)
    assert isinstance(out["write"], list) and out["write"][0], out


def test_langchain_and_llamaindex_leave_an_erased_source_out(led, caplog):
    """BZ-11 in the LangChain store (with and without `replace_sources`) and the LlamaIndex store: the erased source's
    texts or nodes are left out, `None` at their positions, and the others written."""
    pytest.importorskip("langchain_core")
    pytest.importorskip("llama_index.core")
    from llama_index.core.schema import NodeRelationship, RelatedNodeInfo, TextNode
    from receiptdb.integrations.langchain import ReceiptVectorStore as LangChainStore
    from receiptdb.integrations.llamaindex import ReceiptVectorStore as LlamaIndexStore

    labels = {"wiki://gone": L, "wiki://kept": L}
    lc = LangChainStore(GatedEmbeddings(), led, source_labels=labels)
    lc.add_texts(["gone"], [{"source": "wiki://gone"}])
    led.erase(uri="wiki://gone", reason="request")
    with caplog.at_level(logging.WARNING, "receiptdb.integrations"):
        for replace in (False, True):
            ids = lc.add_texts([f"gone again {replace}", f"kept {replace}"],
                               [{"source": "wiki://gone"}, {"source": "wiki://kept"}], ids=["g", "k"],
                               replace_sources=replace)
            assert ids[0] is None and ids[1] is not None
            assert led.get(ids[1])["payload"] == f"kept {replace}"
    assert caplog.text.count("1 text left out of the write") == 2 and ": g" in caplog.text

    def node(text, uri):
        return TextNode(text=text, embedding=[0.1] * 16, metadata={"source": uri},
                        relationships={NodeRelationship.SOURCE: RelatedNodeInfo(node_id=uri, hash=text)})
    li = LlamaIndexStore("mock@16", led, source_labels=labels)
    nodes = [node("gone node", "wiki://gone"), node("kept node", "wiki://kept")]
    ids = li.add(nodes)
    assert ids[0] is None and led.get(ids[1])["payload"] == "kept node"
    assert f"1 node left out of the write: its source was erased or retracted and can't be re-ingested (remove it from " \
           f"the pipeline's input): {nodes[0].node_id}" in caplog.text
    assert li.add([nodes[0]]) == [None]


def test_the_remote_stores_leave_an_erased_source_out(led):
    """The remote LangChain and LlamaIndex stores read the batch route's per-item `ErasedSourceError` as the local ones
    read `put_sources`' (BZ-11)."""
    pytest.importorskip("fastapi")
    pytest.importorskip("langchain_core")
    pytest.importorskip("llama_index.core")
    from fastapi.testclient import TestClient
    from llama_index.core.schema import NodeRelationship, RelatedNodeInfo, TextNode
    from receiptdb.client import ReceiptClient
    from receiptdb.integrations.langchain import RemoteReceiptVectorStore as LangChainRemote
    from receiptdb.integrations.llamaindex import RemoteReceiptVectorStore as LlamaIndexRemote
    from receiptdb.server import create_app

    labels = {"wiki://gone": L, "wiki://kept": L}
    led.put_source_ref("wiki://gone", L)
    led.erase(uri="wiki://gone", reason="request")
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as http:
        client = ReceiptClient(api_key="k", http=http)
        ids = LangChainRemote(GatedEmbeddings(), client, source_labels=labels).add_texts(
            ["gone", "kept"], [{"source": "wiki://gone"}, {"source": "wiki://kept"}])
        assert ids[0] is None and client.get(ids[1])["payload"] == "kept"
        nodes = [TextNode(text=t, embedding=[0.1] * 16, metadata={"source": u},
                          relationships={NodeRelationship.SOURCE: RelatedNodeInfo(node_id=u, hash=t)})
                 for t, u in (("gone node", "wiki://gone"), ("kept node", "wiki://kept"))]
        ids = LlamaIndexRemote(client, "mock@16", source_labels=labels).add(nodes)
        assert ids[0] is None and client.get(ids[1])["payload"] == "kept node"


# ---------------------------------------------------------------------------------------------- LlamaIndex


def test_two_llamaindex_versions_of_one_document(led):
    """Two adds of new versions of one document at once: the second waits for the first's version to be written and
    superseded, then supersedes it; before, the first's nodes were derived from a part the second had already
    superseded and its add failed."""
    pytest.importorskip("llama_index.core")
    from llama_index.core.schema import NodeRelationship, RelatedNodeInfo, TextNode
    from receiptdb.integrations.llamaindex import ReceiptVectorStore

    def add(text):
        node = TextNode(text=text, embedding=[0.1] * 16, metadata={"source": "wiki://policy"},
                        relationships={NodeRelationship.SOURCE: RelatedNodeInfo(node_id="policy", hash=text)})
        return lambda w: ReceiptVectorStore("mock@16", w, source_labels={"wiki://policy": L}).add([node])
    add("policy v1")(led)
    out, waited = race(add("policy v2"), add("policy v3"), "derive", after=True)
    assert all(isinstance(v, list) for v in out.values()) and waited, out
    assert led.conn.execute("SELECT array_agg(payload ORDER BY payload) AS p FROM records WHERE kind = 'chunk' "
                            "AND status = 'active'").fetchone()["p"] == ["policy v3"]
