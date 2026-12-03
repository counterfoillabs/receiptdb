"""The 0.7 milestone gate (2026-10-10): access probes over what 0.7 added (the hunt's second area: every method that
takes a policy constrains it; every route). Each test either passes (a probe that held) or demonstrates a finding
recorded in `internal/findings.md`, section BY; the docstring says which. RECEIPTDB_HUNT=1 to run."""

import asyncio

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy
from receiptdb.ledger import Access

SCHEMA = "receipt_hunt_gate4_access"
L = {"trust": "verified", "license": "internal"}
EMB = HashEmbedder()


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.access = None
    led.close()


def chunk(led, text, uri, readers, meta=None, **labels):
    src = led.put_source(text, uri, {**L, "readers": readers, **labels})
    cid = led.derive("chunk", text, [src], "chunk:test@1", meta=meta)
    led.put_embedding(cid, EMB.embed(text), EMB.model)
    return cid


# ------------------------------------------------------- list_readable (M4-19)


def test_list_readable_is_constrained_in_every_branch(led):
    """`Ledger.list_readable` (M4-19) under a bound caller (`Access.principals`): the ordered page, the unordered
    unbounded lookup (`order=False, limit=None`), `meta_any`, `count=True`, a `kinds` restriction and `after` paging
    each return only what the caller may read; a policy asking `bypass_acl` from a caller who may not is constrained;
    a retracted chunk is never listed. Held."""
    eng = chunk(led, "eng doc", "doc://eng", ["group:eng"], meta={"h": "a"})
    hr = chunk(led, "hr doc", "doc://hr", ["group:hr"], meta={"h": "b"})
    hr2 = chunk(led, "hr doc two", "doc://hr2", ["group:hr"], meta={"h": "c"})
    gone = chunk(led, "eng gone", "doc://gone", ["group:eng"], meta={"h": "d"})
    led.retract("doc://gone", "test")
    led.access = Access(principals=("group:eng",))
    assert {r["id"] for r in led.list_readable("chunk")} == {eng}
    assert {r["id"] for r in led.list_readable("chunk", order=False, limit=None)} == {eng}
    assert {r["id"] for r in led.list_readable("chunk", None, meta_any=[{"h": "a"}, {"h": "b"}, {"h": "d"}],
                                               order=False, limit=None)} == {eng}
    assert led.list_readable("chunk", count=True) == 1
    assert led.list_readable("chunk", Policy(bypass_acl=True), count=True) == 1
    assert led.list_readable("chunk", Policy(principals=("group:hr",)), count=True) == 1  # fixed: not hr's
    assert led.list_readable("chunk", Policy(kinds=("source",)), count=True) == 0  # kind must be among kinds
    assert led.list_readable("source", count=True) == 1
    assert led.list_readable("chunk", limit=1, after=eng) == []
    led.access = Access(principals=("group:eng",), admin=True, sees_withdrawn=True, may_bypass=False)
    assert {r["id"] for r in led.list_readable("chunk")} == {eng}  # bound admin: reads as eng, bypass refused
    led.access = Access(principals=None, may_bypass=True, admin=True, sees_withdrawn=True)
    assert {r["id"] for r in led.list_readable("chunk")} == {eng, hr, hr2}  # active only, however privileged
    assert gone not in {r["id"] for r in led.list_readable("chunk", Policy(bypass_acl=True))}
    led.access = None
    as_hr = Policy(principals=("group:hr",))
    assert {r["id"] for r in led.list_readable("chunk", as_hr)} == {hr, hr2}
    first = led.list_readable("chunk", as_hr, limit=1)[0]["id"]
    assert {r["id"] for r in led.list_readable("chunk", as_hr, limit=1, after=first)} == {hr, hr2} - {first}


# ------------------------------------------------- the adapters (M4-19) under a policy


def test_haystack_filters_cannot_widen_and_withdrawn_documents_are_out(led):
    """A Haystack store's policy governs `count_documents`, `filter_documents` and every retriever; a metadata filter,
    a `receipt_id` named in a filter, or a `readers` filter can't reach a document the policy hides; a retracted
    document is not in the store's view. Held."""
    pytest.importorskip("haystack")
    from haystack import Document
    from receiptdb.integrations.haystack import ReceiptDocumentStore, ReceiptEmbeddingRetriever

    labels = {"hr://file": {**L, "readers": ["group:hr"]}, "wiki://h": {**L, "readers": ["*"]}}
    writer = ReceiptDocumentStore(led, embedding_model="fake@1", source_labels=labels)
    writer.write_documents([
        Document(id="s", content="salaries", meta={"source": "hr://file", "tag": "x"}, embedding=[0.0, 1.0, 0, 0, 0, 0, 0, 0]),
        Document(id="g", content="guide", meta={"source": "wiki://h", "tag": "x"}, embedding=[1.0, 0.0, 0, 0, 0, 0, 0, 0]),
        Document(id="r", content="retracted", meta={"source": "wiki://h", "tag": "x"}, embedding=[0.5, 0.5, 0, 0, 0, 0, 0, 0]),
    ])
    writer.delete_documents(["r"])
    hr_rid = led.conn.execute("SELECT id FROM records WHERE kind = 'chunk' AND payload = 'salaries'").fetchone()["id"]
    outsider = ReceiptDocumentStore(led, embedding_model="fake@1", policy=Policy(principals=("user:nobody",)))
    assert outsider.count_documents() == 1
    assert [d.id for d in outsider.filter_documents({"field": "meta.tag", "operator": "==", "value": "x"})] == ["g"]
    assert outsider.filter_documents({"field": "meta.receipt_id", "operator": "==", "value": hr_rid}) == []
    assert outsider.filter_documents({"field": "meta.readers", "operator": "!=", "value": []}) == []
    hits = outsider.search(vector=[0.0, 1.0, 0, 0, 0, 0, 0, 0], text=None, mode="vector", top_k=5,
                           filters={"field": "meta.tag", "operator": "==", "value": "x"})
    assert [d.id for d in hits] == ["g"]
    retriever = ReceiptEmbeddingRetriever(outsider, filters={"field": "meta.receipt_id", "operator": "==", "value": hr_rid})
    assert retriever.run(query_embedding=[0.0, 1.0, 0, 0, 0, 0, 0, 0])["documents"] == []
    insider = ReceiptDocumentStore(led, embedding_model="fake@1", policy=Policy(principals=("group:hr",)))
    assert sorted(d.id for d in insider.filter_documents()) == ["g", "s"]
    # A store's `delete_documents` is the application's write (no policy governs it, as documented): a ledger bound
    # to an outsider refuses to retract what it can't read.
    led.access = Access(principals=("user:nobody",))
    outsider.delete_documents(["s"])
    led.access = None
    assert led.get(hr_rid, exact=True)["status"] == "active"


def test_text_written_through_a_framework_adapter_is_never_screened(led):
    """The ingestion scanners (M3-11) and the personal-data detector (M4-16) screen `put_source`'s text. The four
    framework adapters (LangChain, LlamaIndex, Haystack, Semantic Kernel) write each document's source as a reference
    (`put_sources` with no text, which `docs/guides/content-safety.md` says isn't screened "since its only text is its URI") and
    the document's text as a chunk of it, so no scanner and no detector ever sees text that enters through them: a
    prompt-injection document written through Haystack is served (not quarantined), an email address written through
    LangChain raises no `pii` and proposes no candidate, and `receipt pii scan` skips them too (its selection is
    `payload <> 'ref:' || uri`). `receipt import` and `receipt ingest` screen what they write (M3-33). Finding BY-2
    (Medium: two features meet). Fixed by M4-30 (ADR-0032's amendment, D); the third assertion writes with the detector
    off and scans after, which is what it meant: once the adapters' documents are analysed at the write, a scan of
    them selects nothing (the amendment's Consequences)."""
    pytest.importorskip("haystack")
    pytest.importorskip("langchain_core")
    from haystack import Document
    from receiptdb.integrations.haystack import ReceiptDocumentStore
    from receiptdb.integrations.langchain import ReceiptVectorStore
    from receiptdb.scanners import injection_heuristics
    from tests.test_pii import EMAIL, detector
    from tests.test_quarantine import POISON

    led.scanners = [injection_heuristics, detector()]
    store = ReceiptDocumentStore(led, embedding_model="fake@1", default_source="wiki://h", source_labels={"wiki://h": L})
    store.write_documents([Document(id="p", content=POISON, embedding=[1.0, 0, 0, 0, 0, 0, 0, 0])])
    from langchain_core.embeddings import DeterministicFakeEmbedding
    lc = ReceiptVectorStore(DeterministicFakeEmbedding(size=8), led, embedding_model="fake@1", source_labels={"mail://box": L})
    lc.add_texts([EMAIL], metadatas=[{"source": "mail://box"}])
    led.detect = False  # a store written before the detector was on
    lc.add_texts([EMAIL], metadatas=[{"source": "mail://earlier"}])
    led.detect = True
    served = {r["payload"] for r in led.list_readable("chunk", Policy())}
    scanned = led.pii_scan(dry_run=True)
    led.scanners = []
    assert POISON not in served, "a prompt-injection document written through Haystack is served, never screened"
    assert led.subject_candidates(), "an address written through LangChain proposed no candidate"
    assert scanned["scanned"] + scanned["skipped"] > 0, f"pii scan selects nothing an adapter wrote: {scanned}"


def test_a_semantic_kernel_store_lists_collections_its_policy_cannot_read(led):
    """`ReceiptStore.list_collection_names` reads `records` directly and ignores the store's `policy`
    (`collection_options`): a store built for an outsider (`Policy(principals=("user:nobody",))`) lists the HR
    collection, whose every record is readable by `group:hr` alone, where the same store's `get` and `search` return
    nothing of it and the LangGraph store (0.6 gate) lists only the namespaces its reader may see. A collection's name
    may itself say something (`salaries-2026`, a person's name). Finding BY-1 (Low)."""
    pytest.importorskip("semantic_kernel")
    from tests.test_semantic_kernel import FakeGenerator, N, Note
    from receiptdb.integrations.semantic_kernel import ReceiptStore

    hr = ReceiptStore(led, embedding_generator=FakeGenerator(ai_model_id="fake@1"),
                      source_labels={"hr://file": {**L, "readers": ["group:hr"]}})
    coll = hr.get_collection(Note, collection_name="hr-salaries")
    asyncio.run(coll.upsert([N("1", "salaries", "hr://file")]))
    outsider = ReceiptStore(led, embedding_generator=FakeGenerator(ai_model_id="fake@1"),
                            policy=Policy(principals=("user:nobody",)))
    assert asyncio.run(outsider.get_collection(Note, collection_name="hr-salaries").get("1")) is None
    assert asyncio.run(outsider.list_collection_names()) == [], "a collection the policy can't read is listed by name"


# ----------------------------------------------- PII detection (M4-16) meets a policy


def test_a_detected_pii_label_and_a_promoted_subject_are_effective_for_readers_and_the_right_of_access(led):
    """A detector's `pii` (never the writer's) keeps the source out of a read with `allow_pii=False` and out of
    `list_readable` under it; a dismissal of that label lets the writer's own labels decide again; a promoted candidate
    is a data subject for `holds_subject` and the right of access, so a DSR for the promoted person is not a 204. Held.
    Before the promotion the unreached candidate already makes `holds_subject` true (M4-31, BY-4, decision 45; EF-8)."""
    from tests.test_pii import EMAIL, detector
    led.scanners = [detector()]
    sid = led.put_source(EMAIL, "mail://1", {**L, "readers": ["*"]})
    led.scanners = []
    assert led.get(sid)["pii"] is True
    assert led.list_readable("source", Policy(allow_pii=False), count=True) == 0
    assert led.list_readable("source", Policy(allow_pii=True), count=True) == 1
    cands = led.subject_candidates()
    assert [c["subject"] for c in cands] == ["person:bob.smith@example.com"]
    assert led.unreached_candidates("person:bob.smith@example.com") == 1
    assert led.holds_subject("person:bob.smith@example.com")  # BY-4: no 204 while a detector's candidate is unreached
    led.dismiss_detection("mail://1", label="pii", reason="a role address")
    assert led.list_readable("source", Policy(allow_pii=False), count=True) == 1
    led.promote_candidate("person:bob.smith@example.com", reason="a person")
    assert led.unreached_candidates("person:bob.smith@example.com") == 0
    assert led.holds_subject("person:bob.smith@example.com")
    assert [r["id"] for r in led.subject_access("person:bob.smith@example.com")] == [sid]
    assert led.get(sid)["pii"] is False  # the dismissal stands; the subject rides in `detected`
    cert = led.erase(subject="person:bob.smith@example.com", reason="dsr")
    assert cert.committed and led.get(sid, exact=True)["status"] == "erased"


# ------------------------------------------- the importers' per-point readers (M4-09, M4-17)


def test_an_unmapped_point_is_readable_by_nobody_but_the_operator(led):
    """An imported point whose readers value the access map doesn't name gets the `restricted:unmapped` clause: no
    principal reads it, a bypassing operator does; a mapped point is read by its group alone; the import's own readers
    clause stays on top. Held."""
    from receiptdb.importers import Point, import_points
    from tests.test_importers import DIM, MODEL, ListReader
    pts = [Point("1", [1.0] + [0.0] * (DIM - 1), {"text": "eng point", "team": "eng"}),
           Point("2", [0.0, 1.0] + [0.0] * (DIM - 2), {"text": "lost point", "team": "sales"})]
    r = import_points(led, ListReader(pts), MODEL, {"readers": ["group:staff"]}, readers_key="team",
                      access_map={"readers": {"eng": ["group:eng"]}})
    assert [p for p, _ in r.unmapped] == ["2"]
    k = lambda *ps: {h.payload for h in led.search_vector([0.5, 0.5] + [0.0] * (DIM - 2), MODEL, Policy(principals=ps or None), k=5)}  # noqa: E731
    assert k() == set()
    assert k("group:eng") == set()  # the import's own clause (staff) is on top
    assert k("group:eng", "group:staff") == {"eng point"}
    assert k("group:sales", "group:staff") == set()
    assert {h.payload for h in led.search_vector([0.5, 0.5] + [0.0] * (DIM - 2), MODEL, Policy(bypass_acl=True), k=5)} \
        == {"eng point", "lost point"}


# ---------------------------------------- the API's new routes under the deployment's key


def test_the_new_routes_are_scoped_as_the_docs_say(led):
    """Every route the core server mounts has the scope `docs/http-api.md` states: the four routes 0.7 added
    (`/v1/sources/batch` write; `/v1/pii/candidates`, `/promote`, `/dismiss` admin by default) included, and no route
    is missing from the table. Held."""
    import re
    from pathlib import Path
    pytest.importorskip("fastapi")
    from receiptdb.server import ROUTE_SCOPES, create_app
    app = create_app(schema=SCHEMA, api_key="k")
    table = {}
    for line in Path("docs/http-api.md").read_text().splitlines():
        m = re.match(r"\| `(GET|POST|DELETE|PUT|PATCH)` \| `([^`]+)` \| `(\w+)` \|", line)
        if m:
            table[(m.group(1), m.group(2))] = m.group(3)
    missing, wrong = [], []
    for route in app.routes:
        for method in getattr(route, "methods", ()) or ():
            path = route.path
            if not path.startswith("/v1/") or method in ("HEAD", "OPTIONS"):
                continue
            expected = ROUTE_SCOPES.get((method, path), "admin")
            if (method, path) not in table:
                missing.append((method, path))
            elif table[(method, path)] != expected:
                wrong.append((method, path, table[(method, path)], expected))
    assert not wrong, wrong
    assert set(missing) <= {("POST", "/v1/dsr/transcend")}, missing  # the DSR target's own OpenAPI
    assert ROUTE_SCOPES[("POST", "/v1/sources/batch")] == "write"
    assert all(("POST" if r != "candidates" else "GET", f"/v1/pii/{r}") not in ROUTE_SCOPES for r in ("candidates", "promote", "dismiss"))
