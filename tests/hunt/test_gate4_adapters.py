"""The 0.7 milestone gate (2026-10-10): the Haystack and Semantic Kernel adapters' writes at once (M4-19). A framework's
handle (a Haystack ID; a Semantic Kernel collection and key) is one record's identity, and "two versions are never
active together" (the write's docstring): each write reads the handle's current version outside its transaction,
derives the new version and supersedes the one it read, and nothing orders two writers of one handle (the source is a
repeated write, which takes no lock). Two OVERWRITE writes of one ID at once each supersede the version they saw and
both commit: two active versions under one ID afterwards. RECEIPTDB_HUNT=1 to run; the two-writer tests fail until
the write takes the handle's lock."""

import asyncio
import threading

import psycopg
import pytest

from receiptdb import Ledger

SCHEMA = "receipt_hunt_gate4_conc_adapters"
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


def at_once(*fns):
    """Each function on a connection of its own, started at a barrier; the exceptions by name."""
    barrier = threading.Barrier(len(fns))
    out = {}

    def run(name, fn):
        w = Ledger.connect(schema=SCHEMA)
        try:
            barrier.wait()
            out[name] = fn(w)
        except Exception as e:  # noqa: BLE001
            out[name] = e
        finally:
            w.close()

    ts = [threading.Thread(target=run, args=(i, f)) for i, f in enumerate(fns)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(60)
    return out


def active(led, kind, key, value):
    return led.conn.execute("SELECT id, payload FROM records WHERE kind = %s AND status = 'active' AND meta->>%s = %s "
                            "ORDER BY id", (kind, key, value)).fetchall()


# ----------------------------------------------------------------------------------------------- Haystack


def haystack_store(w):
    from receiptdb.integrations.haystack import ReceiptDocumentStore
    return ReceiptDocumentStore(w, embedding_model="fake@1", default_source="test://default",
                                source_labels={"test://default": L})


def test_two_overwrites_of_one_haystack_id_leave_two_active_versions(led):
    pytest.importorskip("haystack")
    from haystack import Document
    from haystack.document_stores.types import DuplicatePolicy
    from receiptdb.integrations.haystack import ID_KEY

    haystack_store(led).write_documents([Document(id="doc-1", content="version one")])

    def write(text):
        return lambda w: haystack_store(w).write_documents([Document(id="doc-1", content=text)],
                                                           policy=DuplicatePolicy.OVERWRITE)
    out = at_once(write("version two"), write("version three"))
    assert all(not isinstance(v, Exception) for v in out.values()), out
    chunks = active(led, "chunk", ID_KEY, "doc-1")
    parts = active(led, "part", ID_KEY, "doc-1")
    assert len(chunks) == 1 and len(parts) == 1, \
        ("two active versions of one Haystack ID", [c["payload"] for c in chunks], [p["payload"] for p in parts])
    # What the store then shows: filter_documents lists every active chunk under the ID.
    listed = [d.content for d in haystack_store(led).filter_documents() if d.id == "doc-1"]
    assert len(listed) == 1, listed


def test_an_overwrite_during_a_delete_of_the_same_id(led):
    """A delete reads the active records and retracts them; an OVERWRITE at once derives a new version and supersedes
    the one it read. Either order is fine on its own (deleted then written back: restored; written then deleted: gone);
    at once, both must still leave one state the framework can name: nothing active, or one active version."""
    pytest.importorskip("haystack")
    from haystack import Document
    from haystack.document_stores.types import DuplicatePolicy
    from receiptdb.integrations.haystack import ID_KEY

    haystack_store(led).write_documents([Document(id="doc-2", content="version one")])
    out = at_once(lambda w: haystack_store(w).delete_documents(["doc-2"]),
                  lambda w: haystack_store(w).write_documents([Document(id="doc-2", content="version two")],
                                                              policy=DuplicatePolicy.OVERWRITE))
    assert all(not isinstance(v, Exception) for v in out.values()), out
    chunks = active(led, "chunk", ID_KEY, "doc-2")
    assert len(chunks) <= 1, [c["payload"] for c in chunks]


# ---------------------------------------------------------------------------------------- Semantic Kernel


def sk_collection(w, name="notes"):
    from tests.test_semantic_kernel import LABELS, FakeGenerator, Note
    from receiptdb.integrations.semantic_kernel import ReceiptCollection
    return ReceiptCollection(Note, collection_name=name, ledger=w, embedding_generator=FakeGenerator(ai_model_id="fake@1"),
                             source_labels=LABELS, default_source="notes://x")


def test_two_upserts_of_one_semantic_kernel_key_leave_two_active_versions(led):
    pytest.importorskip("semantic_kernel")
    from tests.test_semantic_kernel import N
    from receiptdb.integrations.semantic_kernel import KEY

    asyncio.run(sk_collection(led).upsert([N("1", "vpn setup guide")]))

    def upsert(text):
        return lambda w: asyncio.run(sk_collection(w).upsert([N("1", text)]))
    out = at_once(upsert("vpn setup guide, revised"), upsert("vpn setup guide, revised again"))
    assert all(not isinstance(v, Exception) for v in out.values()), out
    chunks = active(led, "chunk", KEY, "1")
    assert len(chunks) == 1, ("two active versions of one key", [c["payload"] for c in chunks])


def test_a_collection_deleted_while_a_key_is_upserted(led):
    """`ensure_collection_deleted` lists the collection's records and retracts them; an upsert at once writes a new
    record into it. Afterwards the collection is either empty (the upsert's record retracted too) or holds exactly
    the upserted record (written after the delete): never a half-retracted one (a part active with its chunk gone,
    or the reverse)."""
    pytest.importorskip("semantic_kernel")
    from tests.test_semantic_kernel import N
    from receiptdb.integrations.semantic_kernel import COLLECTION

    asyncio.run(sk_collection(led).upsert([N("1", "vpn setup guide"), N("2", "holiday calendar")]))
    out = at_once(lambda w: asyncio.run(sk_collection(w).ensure_collection_deleted()),
                  lambda w: asyncio.run(sk_collection(w).upsert([N("3", "a clause about leave")])))
    assert all(not isinstance(v, Exception) for v in out.values()), out
    parts = active(led, "part", COLLECTION, "notes")
    chunks = active(led, "chunk", COLLECTION, "notes")
    assert len(parts) == len(chunks) <= 1, ([p["payload"] for p in parts], [c["payload"] for c in chunks])
