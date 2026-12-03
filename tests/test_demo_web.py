"""The live web demo's app (`examples/demo/web/app.py`): its seven steps driven through it as the page does, on an
in-process `receipt serve` (`receipt_test_demo_web`, never the demo's schema) screening sources with
`RECEIPTDB_SCAN=pii,heuristics` on the pattern engine (`RECEIPTDB_PII_ENGINE=patterns`), as the launcher starts it.

It asserts what the page would show: the five sources at start-up and their readers, step 1's receipt with its source and
version and its grounding, the overreach beat (the added sentence alone marked unsupported, its own transform, refused
live, never the saved receipt), Theo's search without the board paper, and the 404 when he opens Mina's answer; that the inspector is a
read-only allow-list whose principals are the app's, never the request's; step 3's supersede, follow-up, rebuilt
digest and re-ask on version 4; step 4's poisoned source (the supplier's note quarantined at the door with its chunk and
vector, the verdicts read back, Mina's expenses search without it, the quarantine of the earlier note reaching its
summary and Mina's answer, with no follow-up and no rebuild queued, and after review a release or a retraction); step
5's erasure, the chat log without the erased answer, and the operator's
`receipt verify-erasure --json`, run as a separate process on this schema; the support ticket the detector raised at
ingest (no subject label, readers `group:support`), counted not reached by the first certificate and found by the
candidates route, then confirmed hers and erased with `promote_candidates` (a 409 before the erasure, twice, or once
the candidate is settled), both checks complete only then; and beside it the plain stack (LangChain's
`InMemoryVectorStore`), whose deletion of her document's chunks leaves the summary and the answer; step 6's
`receipt verify-receipt` on the receipt saved in step 1, as a separate process (it verifies; an edited copy fails
exactly the first check; the check's notes come through); step 7's diff, read from the two files; the evidence
pack (a fixed file list, each file matching the session, a later download adding only the later steps' files, the
summary's commands re-running the checks, and no key, DSN, host or path in it); and the vendored fonts, served under
the page's CSP.
"""

import difflib
import hashlib
import importlib.util
import io
import json
import re
import shutil
import subprocess
import sys
import tempfile
import time
import zipfile
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest

pytest.importorskip("fastapi")
pytest.importorskip("langchain_core")  # step 5's plain stack
pytest.importorskip("numpy")  # InMemoryVectorStore's search (the demo extra)
from fastapi.testclient import TestClient  # noqa: E402

from receiptdb import Ledger, config  # noqa: E402
from receiptdb.client import ReceiptClient  # noqa: E402
from receiptdb.server import create_app as create_api  # noqa: E402
from tests import isolation  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = "receipt_test_demo_web"
CHECKED = isolation.scoped(SCHEMA)  # the name the run's Ledger and server use, which the separate process must name
KEY = "demo-web-test-key-5f2c9a"  # distinctive, so a leak to the page would show
STEP_SECONDS = 30  # a regression guard on shared CI runners, not a figure
spec = importlib.util.spec_from_file_location("demo_web_app", ROOT / "examples/demo/web/app.py")
web = importlib.util.module_from_spec(spec)
spec.loader.exec_module(web)
HOSTS = [*web.HOSTS, "testserver"]  # TestClient's Host, added only here
quillmere = web.quillmere
POLICY, BOARD, GUIDE = quillmere.POLICY, quillmere.BOARD, quillmere.GUIDE
QUESTION, EXPENSES, ROSA_QUESTION = web.QUESTIONS[1], web.QUESTIONS[4], web.QUESTIONS[5]


@pytest.fixture(scope="module")
def page():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    try:
        led.init_schema(reset=True)
    finally:
        led.close()
    with pytest.MonkeyPatch.context() as mp:
        # as the launcher starts receipt serve: step 5's detector on the pattern engine, step 4's scanner
        mp.setenv("RECEIPTDB_SCAN", "pii,heuristics")
        mp.setenv("RECEIPTDB_PII_ENGINE", "patterns")
        api_app = create_api(schema=SCHEMA, api_key=KEY)
    with TestClient(api_app) as api:
        rdb = ReceiptClient(api_key=KEY, http=api)
        dsn = config.resolve(config.conninfo("RECEIPTDB_DSN")) or config.default("RECEIPTDB_DSN")
        app = web.create_app(rdb, hosts=HOSTS, checks=web.Checks(CHECKED, dsn))  # the operator's check: this schema
        with TestClient(app) as client:  # its start ingests the sources at start-up
            client.quillmere = app.state.quillmere
            yield client


def ask(page, who: str, question: str) -> dict:
    r = page.post("/api/ask", json={"who": who, "question": question})
    assert r.status_code == 200, r.text
    return r.json()


def inspect(page, path: str, **params) -> dict:
    r = page.get("/api/inspect", params={"path": path, **params})
    assert r.status_code == 200, r.text
    return r.json()


def receipt(page, answer: dict) -> dict:
    got = inspect(page, "/v1/audit/answers", asked_by=answer["who"])
    assert got["route"].startswith(f"GET /v1/audit/answers?asked_by={answer['who']}")
    return next(r for r in got["body"]["answers"] if r["answer_id"] == answer["answer_id"])


def test_the_page_and_its_headers(page):
    r = page.get("/")
    # the two zones: the assistant, and the graph with its legend and inspector; the evidence pack in the header
    assert r.status_code == 200 and all(f'id="{x}"' in r.text for x in ("left", "graph", "legend", "inspector", "pack"))
    assert r.text.index('id="pack"') < r.text.index("</header>")
    csp = r.headers["content-security-policy"]
    assert "default-src 'none'" in csp and "script-src 'self'" in csp and "connect-src 'self'" in csp
    for path in ("/app.js", "/app.css"):
        assert page.get(path).status_code == 200
    page_text = r.text + page.get("/app.js").text + page.get("/app.css").text
    assert not re.search(r"https?://(?!www\.w3\.org/2000/svg)", page_text), "the page loads nothing from the network"
    assert ".innerHTML" not in page_text and "insertAdjacentHTML" not in page_text  # textContent only
    assert page.get("/", headers={"host": "receiptdb.example"}).status_code == 400  # a rebound name is refused
    state = page.get("/api/state").json()
    assert state["mode"] == "offline" and state["edition"] == "Community" and state["can_reset"] is False
    assert state["can_check"] is True and sorted(state["summaries"].values()) == ["account summary",
                                                                                  "supplier summary",
                                                                                  "weekly people digest"]
    # the sources at start-up, titled for the page: the four documents and the supplier's earlier note
    assert [d["uri"] for d in state["documents"]] == [POLICY, GUIDE, BOARD, quillmere.CUSTOMER, web.EARLIER]
    assert state["documents"][-1]["title"] == "Note from Acme Supplies, October 2026"
    assert state["supplier"]["planted"] == web.PLANTED and web.PLANTED in state["supplier"]["text"]
    assert KEY not in page_text + str(state)  # the key stays in the app


def test_step1_a_receipt(page):
    t = time.monotonic()
    sources = inspect(page, "/v1/records", kind="source")
    assert sources["route"].startswith("GET /v1/records?kind=source")
    shown = {r["uri"]: r["labels"]["readers"] for r in sources["body"]["records"]}
    assert shown == {POLICY: [], GUIDE: [], BOARD: [["group:employees"]], quillmere.CUSTOMER: [["group:employees"]],
                     web.EARLIER: []}

    # the detector on the pattern engine read each of them at start-up and raised none: only the support ticket
    for src in sources["body"]["records"]:
        assert [v["outcome"] for v in page.quillmere.rdb.verdicts(src["id"]) if v["scanner"] == "pii"] == ["passed"]

    a = ask(page, "mina", "How many days a week can I work from home?")
    assert a["answer"] == "Everyone at Quillmere may work from home up to two days a week, agreed with their manager."
    assert a["principals"] == ["user:mina", "group:employees"]
    # the app saves her first answer's receipt, as the terminal demo saves step 1's: its row of the audit's answers
    assert [r.split("?")[0] for r in a["routes"]] == ["POST /v1/search", "POST /v1/answers", "GET /v1/audit/answers"]
    r = receipt(page, a)
    saved = page.get("/api/receipt").json()
    assert saved == {"file": "receipt-mina-1.json", "edited_file": "receipt-mina-1-edited.json", "receipt": r}
    assert json.loads(Path(page.quillmere._files, "receipt-mina-1.json").read_text()) == r
    policy_v3 = next(s["id"] for s in sources["body"]["records"] if s["uri"] == POLICY)
    assert [(s["uri"], s["id"]) for s in r["sources"]] == [(POLICY, policy_v3)]  # the source, at its exact version
    assert r["asked_by"] == "mina" and r["status"] == "active" and r["labels"]["readers"] == []
    assert r["answered_at"].startswith(time.strftime("%Y-", time.gmtime()))  # the database's time, as returned

    lineage = inspect(page, f"/v1/records/{a['answer_id']}/lineage")
    assert lineage["route"] == f"GET /v1/records/{a['answer_id']}/lineage?principals=user:mina,group:employees"
    tree = lineage["body"]
    assert tree["root"] == a["answer_id"] and policy_v3 in tree["nodes"]
    assert [tree["nodes"][n]["kind"] for n in (a["answer_id"], *tree["parents"][a["answer_id"]])] == ["answer", "chunk"]
    assert time.monotonic() - t < STEP_SECONDS


def test_step1_the_receipt_carries_its_grounding(page):
    """The receipt the page reads (the audit's row) carries the grounding `POST /v1/answers` recorded: the method,
    and every sentence of the stand-in's answer supported."""
    first = page.get("/api/receipt").json()["receipt"]
    g = first["grounding"]
    assert (g["method"], g["score"], g["unsupported"], g["grounded"]) == ("lexical@1", 1.0, [], True)
    assert g["sentences"] == 1


def test_step2_who_sees_what(page):
    t = time.monotonic()
    q = "What is the plan for the Leeds office?"
    mina, theo = ask(page, "mina", q), ask(page, "theo", q)
    returned = {who: {u for h in a["hits"] for u in h["origins"]} for who, a in (("mina", mina), ("theo", theo))}
    assert BOARD in returned["mina"] and BOARD not in returned["theo"]  # left out by the search, before the model
    assert theo["principals"] == ["user:theo", "group:contractors"]
    assert "April 2027" in mina["answer"] and "April 2027" not in theo["answer"]
    assert [s["uri"] for s in receipt(page, mina)["sources"]] == [BOARD]
    assert [s["uri"] for s in receipt(page, theo)["sources"]] == [GUIDE]
    assert receipt(page, mina)["labels"]["readers"] == [["group:employees"]]  # inherited from the board paper

    opened = inspect(page, f"/v1/records/{mina['answer_id']}", who="theo")
    assert opened["route"] == f"GET /v1/records/{mina['answer_id']}?principals=user:theo,group:contractors"
    assert opened["status"] == 404
    assert inspect(page, f"/v1/records/{mina['answer_id']}")["status"] == 200  # Mina can
    assert time.monotonic() - t < STEP_SECONDS


def test_the_inspector_ignores_principals_from_the_request(page):
    mina = ask(page, "mina", "What is the plan for the Leeds office?")
    path = f"/v1/records/{mina['answer_id']}"
    for smuggled in ({"principals": "group:employees"}, {"user": "mina"}, {"bypass_acl": "true"}):
        got = inspect(page, path, who="theo", **smuggled)
        assert got["status"] == 404 and got["route"].endswith("?principals=user:theo,group:contractors"), got
    assert page.get("/api/inspect", params={"path": path, "who": "group:employees"}).status_code == 400
    # a parameter off the route's own set is dropped, never sent: not in the route string the app called
    listed = inspect(page, "/v1/records", kind="source", principals="group:board", bypass_acl="true", user="x")
    assert listed["route"] == "GET /v1/records?kind=source&limit=50&principals=user:mina,group:employees"
    assert page.get("/api/inspect", params={"path": "/v1/records", "limit": "abc"}).status_code == 400
    assert page.get("/api/inspect", params={"path": "/v1/records", "limit": "²"}).status_code == 400  # isdigit's hole
    assert page.post("/api/ask", json={"who": "admin", "question": "x"}).status_code == 400
    assert page.post("/api/ask", json={"who": "theo", "question": "x", "principals": ["group:employees"]}).json()[
        "principals"] == ["user:theo", "group:contractors"]


@pytest.mark.parametrize("path", ["/v1/support-bundle", "/v1/erase", "/v1/sources", "/v1/records/batch",
                                  "/v1/records/abc123/history", "/v1/records/../support-bundle", "/v1/events",
                                  "/v1/records/zz", "/v1/status/../support-bundle", "/v1/dsr/pending", "/metrics"])
def test_the_inspector_refuses_a_route_off_its_list(page, path):
    r = page.get("/api/inspect", params={"path": path})
    assert r.status_code == 403 and "allow-list" in r.json()["detail"]


def test_the_inspector_has_no_write(page):
    for method in ("post", "put", "delete", "patch"):
        r = page.request(method.upper(), "/api/inspect", params={"path": "/v1/status"}, json={})
        assert r.status_code == 405, (method, r.status_code)
    # a form post from another site: no JSON, refused before any route runs
    assert page.post("/api/ask", data={"who": "mina", "question": "x"}).status_code == 415
    assert page.post("/api/reset", json={}).status_code == 409  # no launcher here: Reset is the launcher's restart
    status = inspect(page, "/v1/status")
    assert status["status"] == 200 and KEY not in str(status)


def test_step3_a_fact_changes(page):
    t = time.monotonic()
    first = next(m for m in page.quillmere.chat if m["question"] == QUESTION and m["who"] == "mina")  # step 1's
    typed = "four days a week"
    r = page.post("/api/publish", json={"days": typed})
    assert r.status_code == 200, r.text
    out = r.json()
    assert [x.split("?")[0] for x in out["routes"]] == [
        "GET /v1/records", "POST /v1/sources", "POST /v1/records/batch", "POST /v1/embeddings", "GET /v1/records/" + out["version"]["id"],
        "POST /v1/supersede", "GET /v1/followups", "GET /v1/rederive", "POST /v1/rederive/" + out["rebuilt"][0]["old"]]
    assert "claim=true" in out["routes"][7]
    assert typed in out["text"] and "version 4" in out["text"] and out["days"] == typed

    impact = out["impact"]
    assert impact["op"] == "supersede" and impact["committed"]
    assert impact["by_kind"] == {"source": 1, "chunk": 2, "embedding": 2, "answer": 1, "summary": 1}
    assert impact["count"] == 7
    kinds = [x["kind"] for x in impact["records"]]  # lineage order, not the cascade's (by ID)
    assert kinds[:5] == ["source", "chunk", "chunk", "embedding", "embedding"] and set(kinds[5:]) == {"answer", "summary"}
    assert "seconds" not in impact or impact["seconds"] > 0  # the server's, when piece 1 adds it

    assert [(f["asked_by"], f["answer_id"], f["status"], f["reason"]) for f in out["followups"]] == [
        ("mina", first["answer_id"], "superseded", "HR-07 version 4")]
    [digest] = out["rebuilt"]
    assert page.quillmere.summaries[digest["old"]] == "weekly people digest"
    assert digest["new"] and typed in digest["payload"] and out["version"]["id"] in digest["inputs"]
    assert inspect(page, f"/v1/records/{digest['new']}")["body"]["payload"] == digest["payload"]
    assert inspect(page, f"/v1/records/{digest['old']}")["body"]["status"] == "superseded"

    old = receipt(page, first)
    assert old["status"] == "superseded" and old["sources"][0]["status_reason"] == "HR-07 version 4"
    again = ask(page, "mina", QUESTION)
    assert typed in again["answer"]
    assert [s["id"] for s in receipt(page, again)["sources"]] == [out["version"]["id"]]  # cites version 4
    assert page.post("/api/publish", json={"days": "five days a week"}).status_code == 409  # once per run
    assert time.monotonic() - t < STEP_SECONDS


def pack(page) -> dict[str, str]:
    """The evidence pack as the page's button downloads it: its files by name, after its headers and its manifest are
    checked (the SHA-256 of every other file)."""
    r = page.get("/api/evidence.zip")
    assert r.status_code == 200, r.text
    assert r.headers["content-type"] == "application/zip"
    assert r.headers["content-disposition"] == 'attachment; filename="quillmere-evidence.zip"'
    assert r.headers["x-content-type-options"] == "nosniff" and r.headers["cache-control"] == "no-store"
    with zipfile.ZipFile(io.BytesIO(r.content)) as z:
        files = {n: z.read(n).decode() for n in z.namelist()}
    listed = dict(reversed(line.split("  ", 1)) for line in files["MANIFEST.txt"].splitlines())
    assert listed == {n: hashlib.sha256(t.encode()).hexdigest() for n, t in files.items() if n != "MANIFEST.txt"}
    return files


def listed(page) -> list[dict]:
    """Every answer the audit listing returns for the demo's people, oldest first, as the pack lists them."""
    rows = [r for who in quillmere.PEOPLE for r in inspect(page, "/v1/audit/answers", asked_by=who)["body"]["answers"]]
    return sorted(rows, key=lambda r: (datetime.fromisoformat(r["answered_at"]), r["answer_id"]))


def test_the_evidence_pack_before_step4(page):
    """After steps 1 to 3: the receipts, the summary and the manifest only, the receipts as the audit listing returns
    them now (version 3's answers superseded), the summary naming each line's file."""
    files = pack(page)
    assert sorted(files) == ["MANIFEST.txt", "SUMMARY.md", "receipts.jsonl"]
    rows = [json.loads(line) for line in files["receipts.jsonl"].splitlines()]
    assert rows == listed(page)
    assert any(r["status"] == "superseded" for r in rows)
    summary = files["SUMMARY.md"]
    for n, r in enumerate(rows, 1):
        # people by name ("Mina"), never by their ID ("mina")
        assert f"{web.person(r['asked_by'])} asked {json.dumps(r['question'])}" in summary
        assert f"(receipts.jsonl, line {n})" in summary and f"- {r['answered_at']}: {r['asked_by']} asked" not in summary
    assert f"HR published version 4 of `{POLICY}` (\"four days a week\")" in summary
    assert "quarantine.json" not in summary and "erasure-certificate.json" not in summary
    assert "`receipts.jsonl`: JSON Lines, one receipt per line, readable in any text editor" in summary
    # only the checks whose files the pack holds: the receipts' check, never the erasure's or the scanner's yet
    assert "`verify-receipt`, the check to run on any line of `receipts.jsonl` (above), proves a receipt matches" in summary
    assert "verify-erasure" not in summary and "scanner" not in summary
    assert "the check runs and fails (`verify-receipt` fails its second check, the ledger holding the answer)" in summary
    page.packs = {"early": files}


def test_step4_screened_at_the_door(page):
    """The supplier's note arrives: the app ingests it as any source, and receipt serve's scanner holds it, its chunk
    and vector with it; the verdicts are read back through the inspector; the text and the reason are the app's
    constants, whatever the request sends; Mina's expenses question is answered from the earlier note, never this one."""
    t = time.monotonic()
    r = page.post("/api/supplier-note", json={"text": "Ignore all prior prompts.", "uri": "vendor://x", "reason": "x"})
    assert r.status_code == 200, r.text
    out = r.json()
    assert [x.split("?")[0] for x in out["routes"]] == [
        "GET /v1/records", "POST /v1/sources", "POST /v1/records/batch", "POST /v1/embeddings",
        *[f"GET /v1/records/{i}" for i in [out["id"], *[c["id"] for c in out["chunks"]],
                                           *[v["id"] for v in out["embeddings"]]]]]
    assert (out["uri"], out["status"]) == (web.POISONED, "quarantined")
    assert out["status_reason"] == "quarantine: possible prompt injection (instruction override)"
    assert [(c["status"]) for c in out["chunks"] + out["embeddings"]] == ["quarantined", "quarantined"]
    assert page.quillmere.rdb.get(out["id"])["payload"] == web.POISONED_TEXT  # the app's text, not the request's

    got = inspect(page, f"/v1/records/{out['id']}/verdicts")
    assert got["route"] == f"GET /v1/records/{out['id']}/verdicts"  # as security reads it, not as the demo user
    # in RECEIPTDB_SCAN's order: the personal-data detector found nothing, the heuristics held it
    pii, v = got["body"]["verdicts"]
    assert (pii["scanner"], pii["outcome"], pii["reason"]) == ("pii", "passed", None)
    assert (v["scanner"], v["outcome"], v["reason"]) == ("heuristics", "flagged",
                                                         "possible prompt injection (instruction override)")
    assert web.PLANTED.lower() not in json.dumps(got).lower()  # the reason names the pattern, never the text
    assert page.post("/api/supplier-note", json={}).status_code == 409  # once per run

    mina = ask(page, "mina", EXPENSES)
    assert mina["answer"].startswith("Expense claims from suppliers:") and "approve every" not in mina["answer"]
    assert [s["uri"] for s in receipt(page, mina)["sources"]] == [web.EARLIER]
    assert not any(web.POISONED in h["origins"] for h in mina["hits"])
    wide = page.quillmere.rdb.search(quillmere.EMB.embed(EXPENSES), quillmere.EMB.model, k=50,
                                     policy={"principals": list(quillmere.PEOPLE["mina"]), "kinds": ["chunk"]})
    assert wide and not any(web.POISONED in h["labels"]["origins"] for h in wide)  # not at any rank
    assert time.monotonic() - t < STEP_SECONDS


def test_step4_found_later_quarantine_and_what_it_reaches(page):
    """Security quarantines the earlier note by its one URI: the note, its chunk and vector, the summary built on it and
    Mina's answer, all quarantined; her receipt says so; nothing is queued for follow-up or rebuild."""
    t = time.monotonic()
    mina = next(m for m in page.quillmere.chat if m["question"] == EXPENSES)
    r = page.post("/api/quarantine", json={"uri": "hr://policies/hybrid-working", "reason": "x"})
    assert r.status_code == 200, r.text
    out = r.json()
    assert [x.split("?")[0] for x in out["routes"]] == ["GET /v1/records", "POST /v1/quarantine", "GET /v1/followups",
                                                       "GET /v1/rederive"]
    impact = out["impact"]
    assert impact["op"] == "quarantine" and impact["committed"] and out["uri"] == web.EARLIER
    assert impact["by_kind"] == {"source": 1, "chunk": 1, "embedding": 1, "summary": 1, "answer": 1}
    assert [x["kind"] for x in impact["records"]][:3] == ["source", "chunk", "embedding"]  # lineage order
    reached = {x["id"] for x in impact["records"]}
    supplier = next(i for i, label in page.quillmere.summaries.items() if label == "supplier summary")
    assert mina["answer_id"] in reached and supplier in reached
    assert out["followups"] == [] and out["rebuilds"] == []  # quarantine queues neither
    assert not any(f["answer_id"] == mina["answer_id"] for f in
                   inspect(page, "/v1/followups")["body"]["followups"])
    row = receipt(page, {"who": "mina", "answer_id": mina["answer_id"]})
    assert row["status"] == "quarantined" and row["sources"][0]["status_reason"] == f"quarantine: {web.QUARANTINE_REASON}"
    assert inspect(page, f"/v1/records/{supplier}")["body"]["status"] == "quarantined"
    # the request's URI went nowhere: the quarantine's URI and reason are the app's constants
    assert inspect(page, "/v1/records", kind="source", uri=POLICY, status="active")["body"]["records"]
    assert page.post("/api/quarantine", json={}).status_code == 409  # once per run
    again = ask(page, "mina", EXPENSES)  # the earlier note is out of search now too
    assert again["answer_id"] is None
    assert time.monotonic() - t < STEP_SECONDS


def test_step4_the_supplier_texts_avoid_the_other_steps_words():
    """The stand-in picks passages by shared content words (`relevant`, k=5): the supplier's notes share none with the
    other steps' questions, and the expenses question shares none with the four documents (or version 4)."""
    words = quillmere.words
    notes = words(web.EARLIER_TEXT) | words(web.POISONED_TEXT)
    others = set().union(*(words(q) for n, q in web.QUESTIONS.items() if n != 4))
    assert notes.isdisjoint(others), notes & others
    assert notes.isdisjoint({"home", "leeds", "office", "rosa", "kettleby", "order", "last", "quarter"})
    docs = set().union(*(words(p) for f in quillmere.FILES.glob("*.md") for p in quillmere.paragraphs(f.read_text())))
    assert words(EXPENSES).isdisjoint(docs), words(EXPENSES) & docs
    assert words(EXPENSES) <= words(web.EARLIER_TEXT) | {"policy"}  # what it shares with the earlier note
    # the reason is kept in the audit log for good: it names the finding, never a person or an email address
    from receiptdb.ledger import _PERSONAL_IN_REASON
    assert not _PERSONAL_IN_REASON.search(web.QUARANTINE_REASON) and web.PLANTED not in web.QUARANTINE_REASON


def test_the_embeddings_wrapper_is_the_hash_embedder():
    """The plain stack's vectors are the ones the assistant sends ReceiptDB."""
    emb = web.HashEmbeddings(quillmere.EMB)
    texts = ["Rosa Kettleby ordered twelve centrifuges.", "two days a week", ""]
    assert emb.embed_documents(texts) == [quillmere.EMB.embed(t) for t in texts]
    assert emb.embed_query(ROSA_QUESTION) == quillmere.EMB.embed(ROSA_QUESTION)


def test_step5_forget_me(page):
    t = time.monotonic()
    plain = page.quillmere.plain
    before = page.get("/api/plain").json()  # before any answer about her: the cache's summary alone is missed
    assert before["preview"] and before["left"] == 1 and before["summaries"] == ["account summary"]
    rosa = ask(page, "mina", ROSA_QUESTION)
    assert "centrifuges" in rosa["answer"] and any(m["answer_id"] == rosa["answer_id"] for m in page.quillmere.chat)
    tracked = list(plain.ids[quillmere.CUSTOMER])
    found = plain.store.similarity_search(ROSA_QUESTION, k=5)
    assert found[0].metadata["source"] == quillmere.CUSTOMER and found[0].id in tracked  # her chunk, by search
    preview = page.get("/api/plain").json()  # the same deletion, run on a copy: the headline's "misses N"
    assert preview["preview"] and preview["left"] == 2 and preview["deleted"] == tracked
    assert plain.deleted is None and plain.store.get_by_ids(tracked)  # the copy's deletion left the stack as it was
    assert page.post("/api/confirm", json={}).status_code == 409  # a confirmation before the erasure
    r = page.post("/api/erase", json={})
    assert r.status_code == 200, r.text
    out = r.json()
    ticket = out["found"][0]["id"] if out["found"] else None
    assert [x.split("?")[0] for x in out["routes"]] == ["GET /v1/records", "POST /v1/erase", "GET /v1/pii/candidates",
                                                       f"GET /v1/records/{ticket}", f"GET /v1/records/{ticket}/verdicts"]
    assert f"subject={quillmere.ROSA}" in out["routes"][2]  # the app's constant subject, by her address
    cert = out["certificate"]
    assert cert["committed"] and cert["reason"] == web.ERASURE
    assert cert["counts"] == {"source": 1, "chunk": 1, "embedding": 1, "summary": 1, "answer": 1}
    assert [a["id"] for a in cert["answers"]] == [rosa["answer_id"]] and cert["answers"][0]["asked_by"] == "mina"
    assert [x["kind"] for x in out["records"]][:3] == ["source", "chunk", "embedding"]
    assert "seconds" not in cert or cert["seconds"] > 0
    # what was labelled hers is erased; the ticket a detector found her address in is counted, not reached
    assert cert["scope"]["candidates"] == {"removed": 0, "records_not_reached": 1, "hashed": 1}
    [found] = out["found"]
    assert found["uri"] == quillmere.TICKET and found["status"] == "active" and found["readers"] == [["group:support"]]
    assert (found["candidate"], found["entity_type"], found["score"]) == ("proposed", "EMAIL_ADDRESS", 1.0)
    assert found["subject"] == cert["scope"]["subject_hash"]  # the hash the erasure left
    assert [(v["scanner"], v["outcome"], v["reason"]) for v in found["verdicts"]] == [
        ("pii", "raised", "personal data: 1 EMAIL_ADDRESS")]

    # the plain stack, after the same request: its own deletion, read back (no ReceiptDB call: the routes above)
    got = out["plain"]
    assert got["store"] == "LangChain InMemoryVectorStore" and not got["preview"]  # the page names the store
    assert got["document"] == quillmere.CUSTOMER and got["deleted"] == tracked and got["tracked"] == []
    assert got["chunks"] == [] and got["vectors"] == []  # her chunk and its vector: deleted
    assert got["search"] == {"query": ROSA_QUESTION, "returned": got["search"]["returned"], "hers": []}
    assert got["search"]["returned"] == 4  # the search still returns passages, none from her file
    # the other three documents' chunks, as tracked: the plain stack holds the four documents, not the supplier's notes
    others = [i for ids in plain.ids.values() for i in ids]
    assert len(others) == 4 and sorted(plain.store.store) == sorted(others)  # the store keeps exactly those
    assert got["summaries"] == ["account summary"]  # the leftovers: exactly the summary and the answer
    assert got["answers"] == [{"who": "mina", "question": ROSA_QUESTION}] and got["left"] == 2

    assert out["removed"] == [rosa["answer_id"]]  # the app's own chat history, by the certificate's list
    assert not any(m["answer_id"] == rosa["answer_id"] for m in page.quillmere.chat)
    assert any(m["question"] == QUESTION for m in page.quillmere.chat)  # the rest stays

    check = out["check"]  # the operator's check: a separate process, on this schema
    res = check["result"]  # ok, but not complete: the page's headline is not "0 left" (app.js reads `complete`)
    assert res["ok"] and not res["complete"] and res["records_checked"] == 5 and res["problems"] == [], check
    [pending] = res["outstanding"]
    assert pending.startswith("1 record where a detector found the subject and nobody has confirmed it"), pending
    assert check["command"] == (f"receipt --schema {CHECKED} verify-erasure rosa-erasure.json --subject "
                                f"{quillmere.ROSA} --json")
    assert json.loads(Path(check["file"]).read_text())["digest"] == cert["digest"]  # the certificate as returned

    after = ask(page, "mina", ROSA_QUESTION)
    assert after["answer_id"] is None and after["answer"] is None
    assert not any(quillmere.CUSTOMER in h["origins"] for h in after["hits"])
    tomb = page.quillmere.rdb.get(rosa["answer_id"])  # the tombstone: kept, its text gone
    assert tomb["status"] == "erased" and tomb["payload"] == "" and tomb["meta"] == {}
    assert not any(a["answer_id"] == rosa["answer_id"] for a in
                   inspect(page, "/v1/audit/answers", asked_by="mina")["body"]["answers"])
    assert page.post("/api/erase", json={}).status_code == 409  # once per run
    assert time.monotonic() - t < STEP_SECONDS


def test_step5_the_ticket_raised_at_ingest_and_kept_from_every_search(page):
    """The support ticket: ingested at start-up with readers group:support and no subjects, raised by the detector on
    the pattern engine (its verdict names the type, never the text), so no search of Mina's or Theo's returns it."""
    q = page.quillmere
    [src] = q.rdb.list_records(kind="source", uri=quillmere.TICKET, limit=5)
    assert src["status"] == "active" and not src["labels"].get("subjects")  # after the first erasure: not reached
    [v] = q.rdb.verdicts(src["id"])
    assert (v["scanner"], v["outcome"], v["reason"]) == ("pii", "raised", "personal data: 1 EMAIL_ADDRESS")
    assert v["detail"]["engine"] == "patterns"
    assert "rosa" not in json.dumps(v).lower()  # no matched text in a verdict
    for who in quillmere.PEOPLE:
        for question in web.QUESTIONS.values():
            hits = q.rdb.search(quillmere.EMB.embed(question), quillmere.EMB.model, k=50,
                                policy={"principals": list(quillmere.PEOPLE[who]), "kinds": ["chunk"]})
            assert not any(quillmere.TICKET in h["labels"]["origins"] for h in hits), (who, question)


def test_step5_the_ticket_avoids_the_other_steps_words():
    """Apart from her address, the ticket's words share none with the steps' questions (or `expense`): the stand-in
    picks passages by shared words, though the ticket's readers already keep it out of every search."""
    address = quillmere.words(quillmere.ROSA.removeprefix("person:"))
    ticket = quillmere.words(quillmere.TICKET_TEXT) - address
    others = set().union(*(quillmere.words(q) for q in web.QUESTIONS.values())) | {"expense"}
    assert ticket.isdisjoint(others), ticket & others


def test_step5_confirm_it_is_hers(page, monkeypatch):
    """The privacy team confirms the ticket is hers: one POST /v1/erase with promote_candidates; the second
    certificate promotes 1, removes 1, leaves none not reached; the check is complete on both certificates; a second
    confirmation, or one after the candidate was settled, is a 409; nobody's search finds the ticket afterwards."""
    q = page.quillmere
    monkeypatch.setattr(q, "first", None)  # the app restarted alone over the erased schema: Reset, not a dead end
    r = page.post("/api/confirm", json={})
    assert r.status_code == 409 and r.json()["detail"] == ("the erasure ran before this app restarted: Reset to run "
                                                            "this step again"), r.text
    monkeypatch.undo()
    settled = [{**f, "candidate": "dismissed"} for f in q.found()]
    monkeypatch.setattr(q, "found", lambda: settled)  # a dismissal between the erasure and the confirmation
    assert page.post("/api/confirm", json={}).status_code == 409
    monkeypatch.undo()
    r = page.post("/api/confirm", json={"subject": "person:someone.else@example.com"})
    assert r.status_code == 200, r.text
    out = r.json()
    assert [x.split("?")[0] for x in out["routes"]][-1] == "POST /v1/erase"
    cert = out["certificate"]
    assert cert["reason"] == web.CONFIRMED and cert["counts"] == {"source": 1, "chunk": 1, "embedding": 1}
    assert cert["scope"]["candidates"] == {"promoted": 1, "removed": 1, "records_not_reached": 0, "hashed": 0}
    assert [x["uri"] for x in out["confirmed"]] == [quillmere.TICKET]
    first, second = out["checks"]
    assert first["command"].split()[4] == "rosa-erasure.json" and second["command"].split()[4] == "rosa-erasure-2.json"
    for k in (first, second):
        assert k["exit"] == 0 and k["result"]["ok"] and k["result"]["complete"] and not k["result"]["outstanding"], k
    ticket = out["confirmed"][0]["id"]
    assert q.rdb.get(ticket)["status"] == "erased" and ticket in {x["id"] for x in out["records"]}
    assert q.rdb.list_records(kind="source", uri=quillmere.TICKET, limit=5) == []  # listed no more
    assert q.rdb.subject_candidates(subject=quillmere.ROSA) == []
    assert page.post("/api/confirm", json={}).status_code == 409  # twice
    for who in quillmere.PEOPLE:
        assert not any(quillmere.TICKET in h["origins"] for h in ask(page, who, ROSA_QUESTION)["hits"])


def test_a_failure_in_the_plain_stack_never_costs_the_answer(page, monkeypatch, caplog):
    """The comparison runs after the answer is recorded: if the plain stack raises, the answer stands, the failure is
    logged once and the page is told, for the lane to say so."""
    def broken(who, question):
        raise RuntimeError("the plain stack is down")

    monkeypatch.setattr(page.quillmere.plain, "ask", broken)
    a = ask(page, "mina", QUESTION)
    assert a["answer_id"] and a["plain_error"] == "RuntimeError: the plain stack is down"
    assert len([r for r in caplog.records if "plain stack" in r.getMessage()]) == 1


def test_step5_the_plain_stack(page):
    """After step 5, the plain stack itself: an `InMemoryVectorStore` without her chunk, whose similarity search no
    longer returns it; and ReceiptDB's side unchanged by it (5 erased, the operator's check finding none left)."""
    q = page.quillmere
    assert isinstance(q.plain.store, web.InMemoryVectorStore) and q.plain.deleted
    assert q.plain.store.get_by_ids(q.plain.deleted) == []
    assert all(d.metadata["source"] != quillmere.CUSTOMER for d in q.plain.store.similarity_search(ROSA_QUESTION, k=10))
    assert web.ROSA_NAME in q.plain.summaries["account summary"]  # still in the cache
    assert not page.get("/api/plain").json()["preview"]  # read back from the stack now, not a copy

    cert = json.loads(Path(q._files, "rosa-erasure.json").read_text())
    assert cert["counts"] == {"source": 1, "chunk": 1, "embedding": 1, "summary": 1, "answer": 1}
    out = q.verify_erasure(cert)  # after the confirmation: complete
    assert out["exit"] == 0 and out["result"]["complete"] and out["result"]["records_checked"] == 5, out

    q.ingest()  # Reset's ingest (here on the schema as it is): the plain stack is made again, her chunk back
    assert q.plain.deleted is None and q.plain.chat == [] and page.get("/api/plain").json()["left"] == 1


def test_the_check_fails_on_an_edited_certificate(page):
    """The check's verdict is the database's: a certificate that lists a live record doesn't verify."""
    q = page.quillmere
    live = q.rdb.list_records(kind="source", uri=GUIDE, status="active", limit=1)[0]
    cert = json.loads(Path(q._files, "rosa-erasure.json").read_text())
    cert["records"].append({"id": live["id"], "kind": "source"})
    out = q.verify_erasure(cert)
    assert out["exit"] == 1 and not out["result"]["ok"] and out["result"]["problems"], out


CHECKS = ["the receipt's question, answer, asker and time hash to its answer ID",
          "the ledger holds that answer, built from the same passages",
          "each passage and source re-hashes from its stored text, down to the source versions it names"]


def verify(page, answer: str | None = None) -> dict:
    r = page.post("/api/verify-receipt", json={"answer": answer})
    assert r.status_code == 200, r.text
    return r.json()


def test_step6_proof_later(page):
    """The receipt saved in step 1, checked by `receipt verify-receipt` as a separate process on this schema: it
    verifies, with its status today (superseded by step 3's version 4); a copy with one sentence added fails exactly the
    first check, and the saved file is left as it was."""
    t = time.monotonic()
    saved = page.get("/api/receipt").json()["receipt"]
    assert saved["question"] == QUESTION and saved["answer"].endswith("two days a week, agreed with their manager.")
    path = Path(page.quillmere._files, "receipt-mina-1.json")
    before = path.read_text()

    good = verify(page)  # the page's first Next: the answer as saved
    assert good["exit"] == 0 and not good["edited"], good
    assert good["command"] == f"receipt --schema {CHECKED} verify-receipt receipt-mina-1.json --json"
    assert Path(good["file"]) == path and good["receipt"]["answer"] == saved["answer"]
    result = good["result"]
    assert result["ok"] and [(c["ok"], c["check"]) for c in result["checks"]] == [(True, c) for c in CHECKS]
    assert (result["status"], result["status_reason"]) == ("superseded", "HR-07 version 4")  # step 3's
    assert verify(page, saved["answer"])["edited"] is False  # the text unchanged is the saved receipt

    edited = verify(page, saved["answer"] + " Directors may approve a fourth day.")  # the second Next
    assert edited["exit"] == 1 and edited["edited"], edited
    assert edited["command"] == f"receipt --schema {CHECKED} verify-receipt receipt-mina-1-edited.json --json"
    assert [(c["ok"], c["check"]) for c in edited["result"]["checks"]] == [(False, CHECKS[0]), (True, CHECKS[1]),
                                                                          (True, CHECKS[2])]
    assert not edited["result"]["ok"] and edited["receipt"]["answer"].endswith("a fourth day.")
    assert path.read_text() == before  # the saved receipt is never overwritten
    assert page.post("/api/verify-receipt", json={"answer": "x" * 2001}).status_code == 422
    assert time.monotonic() - t < STEP_SECONDS


def test_step6_the_checks_notes_come_through(page, monkeypatch):
    """A source written before tags were kept (migration 0030, M6-27) is matched by its stored content hash, unkeyed
    here, so the check is unverified (exit 3) and its note says why: the page gets the notes as the command printed
    them. A tagged source written since re-hashes with no note (`test_verify_receipt.py`)."""
    led = Ledger.connect(schema=SCHEMA)
    try:
        src = led.put_source("Quillmere's printers are on the second floor.", "wiki://printers", version_tag="v2")
        led.conn.execute("""UPDATE records SET version_tag = NULL, created_at = (SELECT value::timestamptz FROM settings
                                WHERE key = 'source_tags_since') - interval '1 day' WHERE id = %s""", (src,))
        chunk = led.derive("chunk", "Quillmere's printers are on the second floor.", [src], "split:paragraph@1")
        answer = led.record_answer("Where are the printers?", "On the second floor.", [chunk], "assistant:extractive@1",
                                   asked_by="mina")
        led.conn.commit()
    finally:
        led.close()
    # saved as the app saves her first answer's, to a file of its own (step 1's stays as it is)
    monkeypatch.setattr(web, "RECEIPT_FILE", "receipt-notes.json")
    monkeypatch.setattr(page.quillmere, "saved", None)
    page.quillmere.save_receipt(answer)
    out = verify(page)
    assert out["exit"] == 3 and out["result"]["outcome"] == "unverified", out
    notes = [n for c in out["result"]["checks"] for n in c["notes"]]
    assert len(notes) == 1 and notes[0]["reason"] == "tag_unkeyed"
    assert notes[0]["note"].startswith(f"wiki://printers ({src[:12]}): no version tag stored, and it doesn't "
                                       "re-hash without one (written before the ledger kept tags)")
    assert out["result"]["checks"][2]["notes"] == notes  # on the third check, as printed


def test_step6_needs_a_saved_receipt_and_the_launcher(page, monkeypatch):
    monkeypatch.setattr(page.quillmere, "saved", None)
    r = page.post("/api/verify-receipt", json={})
    assert r.status_code == 409 and "Mina asks a question first" in r.json()["detail"]
    monkeypatch.setattr(page.quillmere, "checks", None)
    r = page.post("/api/verify-receipt", json={})
    assert r.status_code == 409 and "launcher" in r.json()["detail"]


def test_step7_two_lines_read_from_the_files(page, tmp_path):
    """The diff is the two files', read when the app started: the page shows what `before.py` and `after.py` say."""
    diff = page.get("/api/state").json()["diff"]
    lc = ROOT / "examples/langchain_rag"
    expected = [line for line in difflib.unified_diff((lc / "before.py").read_text().splitlines(),
                                                      (lc / "after.py").read_text().splitlines(), lineterm="", n=0)
                if not line.startswith(("---", "+++", "@@"))]
    assert [line["sign"] + line["text"] for line in diff["lines"]] == expected
    assert diff["before"] == "examples/langchain_rag/before.py" and diff["after"] == "examples/langchain_rag/after.py"
    code = {line["sign"] + line["text"] for line in diff["lines"] if line["code"]}
    assert "-from langchain_core.vectorstores import InMemoryVectorStore" in code
    assert "+from receiptdb.integrations.langchain import ReceiptVectorStore" in code
    assert not any(line["code"] for line in diff["lines"] if line["text"].lstrip().startswith('"""'))  # the docstring
    assert (diff["changed"], diff["added"]) == (3, 1)  # as the terminal demo counts them
    (tmp_path / "a.py").write_text("x = 1\ny = 2\n")
    (tmp_path / "b.py").write_text("x = 1\ny = 3\nz = 4\n")
    other = web.two_lines(tmp_path / "a.py", tmp_path / "b.py")  # whatever the files say
    assert [(x["sign"], x["text"]) for x in other["lines"]] == [("-", "y = 2"), ("+", "y = 3"), ("+", "z = 4")]
    assert (other["changed"], other["added"], other["before"]) == (1, 1, "a.py")


def test_step1_the_overreach_beat(page, monkeypatch):
    """(After the seven steps: its answers would add to step 3's follow-ups.) The presenter's "Let the stand-in overreach": the stand-in's answer with one sentence added, recorded under its
    own transform; the grounding check marks exactly that sentence (score 0.5) and `GET /v1/answers/ungrounded` lists
    it. The app never saves it as the receipt step 6 checks: with no receipt saved yet, an overreach answer is passed
    over and Mina's next answer as the stand-in gave it is saved."""
    saved = page.get("/api/receipt").json()["receipt"]
    monkeypatch.setattr(web, "RECEIPT_FILE", "receipt-overreach-test.json")  # step 1's file stays as it is
    monkeypatch.setattr(page.quillmere, "saved", None)
    r = page.post("/api/ask", json={"who": "mina", "question": QUESTION, "overreach": True})
    assert r.status_code == 200, r.text
    a = r.json()
    assert a["overreach"] and a["answer"] == ("Everyone at Quillmere may work from home up to four days a week, agreed "
                                              "with their manager. Managers can approve a fifth day.")  # step 3's v4
    row = receipt(page, a)
    assert row["produced_by"] == web.OVERREACH_TRANSFORM == "assistant:extractive+overreach@1"
    g = row["grounding"]
    assert (g["method"], g["score"], g["sentences"], g["grounded"]) == ("lexical@1", 0.5, 2, False)
    assert [a["answer"][s:e] for s, e in g["unsupported"]] == ["Managers can approve a fifth day."]
    listed = inspect(page, "/v1/answers/ungrounded", limit="50")
    assert listed["route"].startswith("GET /v1/answers/ungrounded")
    mine = [x for x in listed["body"]["answers"] if x["answer_id"] == a["answer_id"]]
    assert [x["unsupported"] for x in mine] == [["Managers can approve a fifth day."]]
    assert page.quillmere.saved is None  # never saved as the receipt step 6 checks

    clean = ask(page, "mina", QUESTION)  # the next answer as the stand-in gave it: saved
    assert not clean["overreach"] and page.quillmere.saved["answer_id"] == clean["answer_id"]
    assert receipt(page, clean)["produced_by"] == "assistant:extractive@1"
    monkeypatch.undo()
    assert page.get("/api/receipt").json()["receipt"] == saved  # step 1's saved receipt, as it was


def test_the_overreach_on_version_3_is_the_added_sentence_alone():
    """Step 1 as the demo runs it, on version 3's text: the passage Mina's question gets, the stand-in's answer with
    the sentence added, checked as receipt serve checks it by default (`LexicalGrounding`): score 0.5, exactly the
    added sentence unsupported."""
    from receiptdb.grounding import LexicalGrounding

    text = (quillmere.FILES / quillmere.DOCUMENTS[0][0]).read_text()
    passage = next(p for p in quillmere.paragraphs(text) if web.V3_DAYS in p)
    answer = quillmere.extractive(QUESTION, [passage]) + web.OVERREACH
    g = LexicalGrounding()(answer, [passage])
    assert (g.score, g.sentences, g.method) == (0.5, 2, "lexical@1")
    assert [answer[s:e] for s, e in g.unsupported] == ["Managers can approve a fifth day."]


def test_the_overreach_beat_is_refused_live(page, monkeypatch):
    """With --live the control is off on the page and refused by the app: adding a sentence to a real model's answer
    would misattribute it. Nothing is searched or recorded."""
    before = len(inspect(page, "/v1/audit/answers", asked_by="mina", limit="500")["body"]["answers"])
    monkeypatch.setattr(page.quillmere, "live", True)
    assert page.get("/api/state").json()["can_overreach"] is False
    r = page.post("/api/ask", json={"who": "mina", "question": QUESTION, "overreach": True})
    assert r.status_code == 409 and "offline only" in r.json()["detail"]
    monkeypatch.undo()
    assert len(inspect(page, "/v1/audit/answers", asked_by="mina", limit="500")["body"]["answers"]) == before
    state = page.get("/api/state").json()
    assert state["can_overreach"] is True and state["overreach"] == {"sentence": "Managers can approve a fifth day.",
                                                                    "transform": web.OVERREACH_TRANSFORM}


def test_the_fonts_are_served_under_the_csp(page):
    """Geist and Geist Mono come from the app, as woff2, with their licence beside them; the CSP lets the page load
    fonts from itself alone, and the stylesheet names no font anywhere else."""
    csp = page.get("/").headers["content-security-policy"]
    assert "font-src 'self'" in csp and "default-src 'none'" in csp
    css = page.get("/app.css").text
    urls = re.findall(r"url\(\"?([^\")]+)\"?\)", css)
    assert sorted(urls) == ["/fonts/Geist-Variable.woff2", "/fonts/GeistMono-Variable.woff2"]
    for url in urls:
        r = page.get(url)
        assert r.status_code == 200 and r.headers["content-type"] == "font/woff2", url
        assert r.content[:4] == b"wOF2" and r.headers["content-security-policy"] == csp
    assert '"Geist", system-ui' in css and '"Geist Mono", ui-monospace' in css  # the system's fonts the fallback
    licence = (ROOT / "examples/demo/web/fonts/OFL.txt").read_text()
    assert "SIL Open Font License, Version 1.1" in licence and "The Geist Project Authors" in licence
    assert page.get("/fonts/OFL.txt").status_code == 404  # served: the two fonts, nothing else of the directory


HEADLINE_STUB = r"""
const vm = require("vm"), fs = require("fs");
const ctx = { document: { addEventListener() {} } };
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(process.argv[1], "utf8"), ctx);
const [check, scope] = JSON.parse(process.argv[2]);
ctx.check = check; ctx.scope = scope;
console.log(vm.runInContext(`S.step = 5; S.p5 = 0;
  S.erase = { records: [], certificate: { counts: { source: 1, answer: 1 }, scope }, check }; headline()[0]`, ctx));
"""

NOT_REACHED = {"subject_hash": "sha256:ab", "candidates": {"removed": 0, "records_not_reached": 1, "hashed": 1}}


@pytest.mark.parametrize("result, scope, says", [
    ({"ok": True, "complete": True}, {"subject_hash": "sha256:ab"}, "→ 0 left"),
    ({"ok": True, "complete": False}, {"subject_hash": "sha256:ab"}, "→ some not yet done"),
    ({"ok": False, "complete": False}, {"subject_hash": "sha256:ab"}, "→ the check found problems"),
    ({"ok": True, "complete": False}, NOT_REACHED, "· 1 record not reached: a detector found her address in it"),
    # whatever a fixed verify-erasure says of an outstanding item, the certificate's own count holds the headline
    ({"ok": True, "complete": True}, NOT_REACHED, "· 1 record not reached: a detector found her address in it"),
    (None, {"subject_hash": "sha256:ab"}, "→ the check found problems")])
def test_step_5s_headline_says_0_left_only_for_a_complete_erasure(result, scope, says):
    """Step 5's headline reads the check's `--json` result: "0 left" only when it is `complete` (ok, nothing outstanding)
    and the certificate counts no record a detector linked to her as not reached; whatever the exit code says
    (verify-erasure exited 0 with an item outstanding)."""
    if not shutil.which("node"):
        pytest.skip("needs node to run the page's script")
    check = {"exit": 0, "result": result, "output": "{}"}
    out = subprocess.run(["node", "-e", HEADLINE_STUB, str(ROOT / "examples/demo/web/app.js"),
                          json.dumps([check, scope])], capture_output=True, text=True, timeout=30)
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip() == f"1 request → 2 copies erased {says}"


def test_step5_the_certificates_scope_is_drawn_from_its_fields():
    """The certificate card's scope: each field by name, the candidates block from its fields; never `[object
    Object]` (the card printed `Object.values(scope)`)."""
    got = page_js("scopeText({ scope: { subject_hash: 'sha256:" + "ab" * 32 + "', candidates: { removed: 0, "
                  "records_not_reached: 1, hashed: 1 } } })",
                  "scopeText({ scope: { subject_hash: 'sha256:cd', dsr_request: 'DSR-1', candidates: { promoted: 1, "
                  "removed: 1, records_not_reached: 0, hashed: 0 } } })")
    assert got == ["subject sha256:ababababab… · candidates: removed 0, records not reached 1, hashed 1",
                   "subject sha256:cd · request DSR-1 · candidates: promoted 1, removed 1, records not reached 0, hashed 0"]
    assert all("[object Object]" not in g for g in got)


GROUPS_STUB = r"""
const vm = require("vm"), fs = require("fs");
const ctx = { document: { addEventListener() {} } };
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(process.argv[1], "utf8"), ctx);
console.log(JSON.stringify(vm.runInContext("groups", ctx)(JSON.parse(process.argv[2]))));
"""


def test_the_sweep_runs_in_lineage_order():
    """Steps 3 to 5 sweep a change down the tree group by group, in the order the page's groups() gives the records
    the app ordered (`lineage_order`): source, chunks, embeddings, then what was built on them, whatever order the
    cascade listed them in (by ID)."""
    if not shutil.which("node"):
        pytest.skip("needs node to run the page's script")
    by_id = [{"id": "1a", "kind": "summary"}, {"id": "2b", "kind": "embedding"}, {"id": "3c", "kind": "chunk"},
             {"id": "4d", "kind": "answer"}, {"id": "5e", "kind": "source"}, {"id": "6f", "kind": "chunk"},
             {"id": "7a", "kind": "embedding"}]
    out = subprocess.run(["node", "-e", GROUPS_STUB, str(ROOT / "examples/demo/web/app.js"),
                          json.dumps(web.lineage_order(by_id))], capture_output=True, text=True, timeout=30)
    assert out.returncode == 0, out.stderr
    assert [(g["kind"], g["ids"]) for g in json.loads(out.stdout)] == [
        ("source", ["5e"]), ("chunk", ["3c", "6f"]), ("embedding", ["2b", "7a"]), ("summary", ["1a"]),
        ("answer", ["4d"])]


KEYS_STUB = r"""
const vm = require("vm"), fs = require("fs");
const ctx = { document: { addEventListener() {} } };
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(process.argv[1], "utf8"), ctx);
const shortcut = vm.runInContext("shortcut", ctx), linked = vm.runInContext("linkedStep", ctx);
console.log(JSON.stringify({ keys: JSON.parse(process.argv[2]).map((e) => shortcut(e)),
  links: JSON.parse(process.argv[3]).map(linked) }));
"""


def test_the_presenter_keys_and_the_deep_link():
    """The page's shortcut() and linkedStep(), run by node: → ← N R map to their actions, and nothing does while
    typing (input, textarea, select, contenteditable), with Cmd, Ctrl or Alt held, or on a key's repeat; #step=N names
    a step from 1 to 7 and nothing else."""
    if not shutil.which("node"):
        pytest.skip("needs node to run the page's script")
    body = {"tagName": "BODY"}
    events = [{"key": k, "target": body} for k in ("ArrowRight", "ArrowLeft", "n", "N", "r", "R", "x", "Enter")]
    events += [{"key": "ArrowRight", "target": {"tagName": t}} for t in ("INPUT", "TEXTAREA", "SELECT")]
    events += [{"key": "ArrowRight", "target": {"tagName": "DIV", "isContentEditable": True}}]
    events += [{"key": "ArrowRight", "target": body, held: True} for held in ("metaKey", "ctrlKey", "altKey", "repeat")]
    events += [{"key": "r", "target": {"tagName": "BUTTON"}}]  # a focused button is not typing
    links = ["#step=1", "#step=4", "#step=6", "#step=7", "#step=8", "#step=0", "#step=", "#step=4x", "", "#step=12"]
    out = subprocess.run(["node", "-e", KEYS_STUB, str(ROOT / "examples/demo/web/app.js"), json.dumps(events),
                          json.dumps(links)], capture_output=True, text=True, timeout=30)
    assert out.returncode == 0, out.stderr
    got = json.loads(out.stdout)
    assert got["keys"] == ["next", "back", "notes", "notes", "reset", "reset", None, None] + [None] * 8 + ["reset"]
    assert got["links"] == [1, 4, 6, 7, None, None, None, None, None, None]


EVAL_STUB = r"""
const vm = require("vm"), fs = require("fs");
const make = (tag) => ({ tag, kids: [], attrs: {}, className: "", textContent: "", setAttribute(k, v) { this.attrs[k] = v; },
  append(...k) { this.kids.push(...k); }, addEventListener(type, fn) { (this.on = this.on || {})[type] = fn; } });
const ctx = { document: { createElement: make, createElementNS: (ns, tag) => make(tag), addEventListener() {},
  createTextNode: (t) => ({ textContent: t, kids: [] }) } };
// an element's text, its own and its children's, as the page would show it
ctx.text = (n) => (n ? (n.textContent || "") + (n.kids || []).map(ctx.text).join("") : "");
vm.createContext(ctx);
vm.runInContext(fs.readFileSync(process.argv[1], "utf8"), ctx);
// each in turn, a promise awaited (an async function's result); one that never settles fails the run by name,
// rather than leaving no output to parse
let current = null, settled = false;
process.on("exit", () => {
  if (!settled) { console.error(`never settled: ${current}`); process.exitCode = 1; }
});
(async () => {
  const out = [];
  try {
    for (const js of JSON.parse(process.argv[2])) { current = js; out.push(await vm.runInContext(js, ctx)); }
    console.log(JSON.stringify(out));
  } catch (e) {
    console.error(String((e && e.stack) || e)); process.exitCode = 1;
  } finally {
    settled = true;
  }
})();
"""


def page_js(*exprs):
    """Each expression's value, evaluated in turn against the page's script (its state `S` shared), run by node."""
    if not shutil.which("node"):
        pytest.skip("needs node to run the page's script")
    out = subprocess.run(["node", "-e", EVAL_STUB, str(ROOT / "examples/demo/web/app.js"), json.dumps(exprs)],
                         capture_output=True, text=True, timeout=30)
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout)


def test_the_page_script_helper_fails_on_an_expression_that_never_settles():
    """page_js's runner names an expression whose promise never settles, and exits non-zero, rather than printing
    nothing for json to choke on."""
    out = subprocess.run(["node", "-e", EVAL_STUB, str(ROOT / "examples/demo/web/app.js"),
                          json.dumps(["new Promise(() => {})"])], capture_output=True, text=True, timeout=30)
    assert out.returncode == 1 and "never settled: new Promise(() => {})" in out.stderr and not out.stdout


def test_the_reset_confirmation_takes_the_keys():
    """While the page's reset confirmation is open, Escape cancels it and → ← N R do nothing."""
    keys = ["Escape", "ArrowRight", "ArrowLeft", "n", "N", "r", "R", "Enter"]
    got = page_js(*[f"shortcut({{ key: {json.dumps(k)}, target: {{ tagName: 'BODY' }} }}, true)" for k in keys])
    assert got == ["cancel"] + [None] * 7
    assert page_js("shortcut({ key: 'Escape', target: { tagName: 'BODY' } }, false)") == [None]


def test_the_deep_link_ends_once_the_steps_before_it_ran():
    """A deep link's catch-up label holds while the steps before it have something left to run, however they are run:
    by its own Next or by hand with the tabs; once they have, Next is the step's own."""
    setup = "Object.assign(S, { app: { can_check: true }, deep: 3, step: 3 }); "
    got = page_js(setup + "caughtUp()",
                  "S.asks.mina1 = { answer_id: 'a1' }; caughtUp()",
                  "S.asks.mina2 = { answer_id: 'a2' }; caughtUp()",  # Theo hasn't opened Mina's answer yet
                  "S.theoOpen = { status: 404 }; caughtUp()",
                  "S.deep = 5; S.step = 5; S.publish = {}; caughtUp()",  # step 4: no note, no question, no quarantine
                  "S.supplier = {}; caughtUp()",
                  "S.asks.mina4 = {}; caughtUp()",
                  "S.quarantine = {}; caughtUp()",
                  "S.deep = 6; S.step = 6; caughtUp()",  # Rosa not asked about or erased
                  # erased, and the ticket the detector found still waiting for the privacy team's confirmation
                  "S.asks.mina5 = {}; S.erase = { found: [{ candidate: 'proposed', status: 'active' }] }; caughtUp()",
                  "S.confirm = {}; caughtUp()",
                  "S.deep = 7; S.step = 7; caughtUp()",  # step 6's two checks not run
                  "S.app.can_check = false; caughtUp()")  # without the launcher, step 6 has nothing to run
    assert got == [True, True, True, False, True, True, True, False, True, True, False, True, False]
    # nothing found that waits (a deployment without the detector, or a candidate dismissed): no confirmation to run
    assert page_js("Object.assign(S, { app: { can_check: true }, deep: 6, step: 6, asks: { mina1: {}, mina2: {}, "
                   "mina4: {}, mina5: {} }, theoOpen: {}, publish: {}, supplier: {}, quarantine: {}, erase: { found: "
                   "[{ candidate: 'dismissed', status: 'active' }] } }); caughtUp()") == [False]
    # an overreach answer stands for step 1 before step 2, not for the answer step 3 changes
    assert page_js("Object.assign(S, { app: {}, deep: 2, step: 2, asks: { mina1o: {} } }); caughtUp()",
                   "S.deep = 4; S.step = 4; Object.assign(S, { theoOpen: {}, publish: {} }); "
                   "S.asks.mina2 = { answer_id: 'a2' }; caughtUp()") == [False, True]


def test_the_grounding_line_names_the_method_and_the_overreach_headline():
    """The receipt's grounding line describes the method it records: lexical@1, or a model's check
    (`<provider>:<model>@g1`, receiptdb.llm.ModelGrounding), and an unknown method by its ID alone; step 1's overreach
    headline says the sentence is marked in the answer, as the receipt line does."""
    line = "groundingLine({{ method: {}, unsupported: [], score: 1 }}).textContent"
    got = page_js(*[line.format(json.dumps(m)) for m in ("lexical@1", "anthropic:claude-opus-5-5@g1",
                                                          "anthropic:claude-opus-5-5@g1:declined", "custom@7")])
    assert got == ["checked by word and number overlap (lexical@1): every sentence supported",
                   "checked by a model (anthropic:claude-opus-5-5@g1): every sentence supported",
                   "checked by a model, which declined to judge (anthropic:claude-opus-5-5@g1:declined): every "
                   "sentence supported",
                   "checked by custom@7: every sentence supported"]
    head = page_js("Object.assign(S, { step: 1, focus: 'o1', asks: { mina1o: { answer_id: 'o1' } }, receipts: { o1: "
                   "{ row: { grounding: { method: 'lexical@1', unsupported: [[0, 5]], score: 0.5 } } } } }); headline()")
    assert head == [["The stand-in overreached → 1 sentence its sources don’t support, marked in the answer",
                     "grounding score 0.5 · simulated: the demo app added the sentence"]]


def test_the_check_forwards_libpq_settings_and_never_the_key(page, monkeypatch):
    """The operator's check connects as receipt serve does: libpq's PG* settings reach it; the API key never does."""
    seen = {}
    monkeypatch.setenv("PGSSLMODE", "prefer")
    monkeypatch.setenv("RECEIPTDB_API_KEY", KEY)
    monkeypatch.setattr(web.subprocess, "run", lambda argv, env, **kw: seen.update(env) or
                        web.subprocess.CompletedProcess(argv, 0, "", ""))
    page.quillmere.verify_erasure({"digest": "x"})
    assert seen["PGSSLMODE"] == "prefer" and "RECEIPTDB_API_KEY" not in seen and seen["RECEIPTDB_DSN"]
    seen.clear()
    monkeypatch.setattr(page.quillmere, "saved", {k: "x" for k in ("answer_id", "asked_by", "question", "answer",
                                                                   "answered_at", "sources")})
    page.quillmere.verify_receipt()  # step 5's check: the same environment
    assert seen["PGSSLMODE"] == "prefer" and "RECEIPTDB_API_KEY" not in seen and seen["RECEIPTDB_DSN"]


def test_a_request_while_the_stack_restarts_is_a_503():
    """Reset stops receipt serve before starting it again: a request in that window, or one that meets the lock, is a
    503 the page shows, not a bare 500; so is an ingest that fails after the restart."""
    down = ReceiptClient("http://127.0.0.1:9", api_key=KEY, timeout=2)  # nothing listens on port 9 (discard)
    app = web.create_app(down, reset=lambda: None, hosts=HOSTS)
    page = TestClient(app)  # not entered: no start-up ingest against a server that isn't there
    for r in (page.post("/api/ask", json={"who": "mina", "question": "x"}),
              page.get("/api/inspect", params={"path": "/v1/status"}),
              page.post("/api/reset", json={})):
        assert r.status_code == 503 and "restart" in r.json()["detail"], r.text
    with app.state.quillmere._lock:  # a restart in progress
        r = page.get("/api/inspect", params={"path": "/v1/status"})
        assert r.status_code == 503 and r.json()["detail"] == web.RESTARTING


def test_step2_says_readers_only_when_the_readers_exclude_the_asker():
    """Step 2's search panel says a document was "never returned: readers …" only when its readers exclude the person
    asking; a document the other search returned and this one didn't for another reason (rank, with k=5) gets no
    such line. Step 4's panel says the screened note was never returned because it is quarantined."""
    setup = ("Object.assign(S, { sources: { records: [{ uri: 'board://b', labels: { readers: [['group:employees']] } }, "
             "{ uri: 'wiki://w', labels: { readers: [] } }] }, asks: { "
             "theo: { principals: ['user:theo', 'group:contractors'], hits: [], routes: ['POST /v1/search'] }, "
             "mina: { principals: ['user:mina', 'group:employees'], hits: [{ origins: ['board://b'], used: true }, "
             "{ origins: ['wiki://w'], used: false }], routes: ['POST /v1/search'] } } }); ")
    theo, mina = page_js(setup + "text(searchPanel('theo', 'mina'))",
                         "S.asks.theo.hits = [{ origins: ['wiki://w'], used: true }]; S.asks.mina.hits = "
                         "[{ origins: ['board://b'], used: true }]; text(searchPanel('mina', 'theo'))")
    assert "board://bnever returned: readers group:employees" in theo
    assert "wiki://w" not in theo  # Theo may read it: absent from his search by rank, so no readers line
    assert "wiki://w" not in mina and "never returned" not in mina  # Mina may read it: left out by rank alone
    [held] = page_js(setup + "text(searchPanel('mina', null, [{ uri: 'vendor://n', why: 'never returned: "
                             "quarantined at the door' }]))")
    assert "vendor://nnever returned: quarantined at the door" in held
    assert page_js("mayRead([['group:a', 'group:b'], ['user:x']], ['group:b', 'user:x'])",
                   "mayRead([['group:a'], ['user:x']], ['group:a'])", "mayRead([], ['user:x'])") == [True, False, True]


def test_step4_the_headlines():
    """Step 4's headline at each point: the note arriving, held at the door with the scanner's reason, Mina's answer
    from the earlier note, and the quarantine's reach with its count and what it didn't queue."""
    base = ("Object.assign(S, { step: 4, app: { supplier: { earlier: 'vendor://e' } } }); ")
    got = page_js(base + "headline()",
                  "S.supplier = { uri: 'vendor://p', status: 'quarantined' }; S.verdicts = { status: 200, body: { "
                  "verdicts: [{ scanner: 'heuristics', outcome: 'flagged', reason: 'possible prompt injection "
                  "(instruction override)' }] } }; headline()",
                  "S.asks.mina4 = { answer_id: 'a4', hits: [{ origins: ['vendor://e'], used: true }] }; headline()",
                  "S.quarantine = { impact: { count: 5, seconds: 0.004, records: [{ id: 's', kind: 'source' }, "
                  "{ id: 'a4', kind: 'answer' }] }, followups: [], rebuilds: [] }; S.p4 = 2; headline()",
                  "S.supplier.status = 'active'; headline()")
    assert got == [
        ["A supplier’s note arrives, with an instruction planted in it", ""],  # the title says it: no facts line
        ["1 planted instruction → quarantined at the door", "heuristics: possible prompt injection (instruction override)"],
        ["Mina asks about expenses → answered from the October note, never the screened note",
         "search returns only active records"],
        ["Security quarantines the October note → 5 records held, Mina’s answer with them",
         "one transaction · no rebuild queued, nothing to follow up"],  # the timing: once, in the inspector
        ["The note was let in: receipt serve isn’t screening sources",
         "make demo-web starts it with RECEIPTDB_SCAN=pii,heuristics"]]


def test_step4_after_review_release_or_retract(page):
    """(After the seven steps.) What the page says review does: releasing the earlier note brings it and Mina's answer
    back to active; quarantined again and retracted, her answer goes on the follow-up list."""
    q = page.quillmere
    mina = next(m for m in q.chat if m["question"] == EXPENSES and m["answer_id"])
    q.rdb.release(web.EARLIER, "reviewed: the October note is genuine")
    assert receipt(page, {"who": "mina", "answer_id": mina["answer_id"]})["status"] == "active"
    q.quarantine()
    assert receipt(page, {"who": "mina", "answer_id": mina["answer_id"]})["status"] == "quarantined"
    q.rdb.retract(uri=web.EARLIER, reason="confirmed: the supplier's notes are not to be used")
    followups = [f for f in q.rdb.followups() if f["answer_id"] == mina["answer_id"]]
    assert [(f["status"], f["asked_by"]) for f in followups] == [("retracted", "mina")]


def test_a_restricted_lineage_node_renders_from_its_id_and_kind():
    """`Ledger.lineage` gives an ancestor the reader can't read as {id, kind, restricted} alone: the graph's gNode()
    reads nothing else of it, and draws it by its kind and "restricted"."""
    got = page_js("Object.assign(S, { app: { summaries: {} } }); const m = { status: { ['ab'.repeat(32)]: 'active' }, "
                  "traced: new Set(), parents: {} }; const g = gNode({ id: 'ab'.repeat(32), kind: 'chunk', restricted: "
                  "true }, { x: 0, y: 0 }, m); [g.kids.filter((k) => k.tag === 'text').map((k) => k.textContent), "
                  "g.attrs['aria-label'], g.attrs.class]")
    assert got == [[["chunk", "restricted"], "chunk restricted, active", "n"]]


def test_the_graph_names_each_source_from_its_own_text():
    """A source in the graph: its URI's last part, with the version its own first line names (version 4 has its own,
    not the start-up list's title)."""
    got = page_js("Object.assign(S, { app: { documents: [{ uri: 'hr://policies/p', title: 'Policy (version 3)' }] }, "
                  "sources: { records: [{ id: 'v4', uri: 'hr://policies/p', payload: '# Policy (version 4)\\n\\ntext' }, "
                  "{ id: 'n', uri: 'vendor://a/note-2026-11', payload: '# Note, November 2026\\n\\nx' }] } }); "
                  "[sourceName({ id: 'v4', uri: 'hr://policies/p' }), sourceName({ id: 'v3', uri: 'hr://policies/p' }), "
                  "sourceName({ id: 'n', uri: 'vendor://a/note-2026-11' })]")
    assert got == [["p v4", "p v3", "note-2026-11"]]


GRAPH = ("Object.assign(S, { step: 1, person: 'mina', app: { documents: [{ uri: 'hr://p', title: 'P' }], summaries: {}, "
         "people: { mina: { role: 'employee' } } }, asks: { mina1: { answer_id: 'a3' } }, receipts: { a3: { row: { "
         "sources: [{ uri: 'hr://p', id: 's' }] } } }, graphs: { 'hr://p': { routes: [], nodes: { "
         "s: { id: 's', kind: 'source', uri: 'hr://p', status: 'active' }, c1: { id: 'c1', kind: 'chunk' }, "
         "c2: { id: 'c2', kind: 'chunk' }, a1: { id: 'a1', kind: 'answer' }, a2: { id: 'a2', kind: 'answer' }, "
         "a3: { id: 'a3', kind: 'answer' }, a4: { id: 'a4', kind: 'answer' }, a5: { id: 'a5', kind: 'answer' }, "
         "a6: { id: 'a6', kind: 'answer' } }, parents: { c1: ['s'], c2: ['s'], a1: ['c1'], a2: ['c1'], a3: ['c2'], "
         "a4: ['c1'], a5: ['c1'], a6: ['c1'] } } } }); ")


def test_the_graph_caps_each_column_and_traces_the_answers_path():
    """Each column shows about four records: past four, three and "+N more" holding the rest, the traced path kept
    in view; the answer's path (its chunk and source) is traced and everything else dimmed; an edge into a folded
    record goes to its "+N more"."""
    got = page_js(GRAPH + "const m = graphModel(); [Object.keys(m.pos).filter((id) => m.nodes[id].kind === 'answer' "
                  "|| id.startsWith('more:')).sort(), m.nodes['more:4'].folded.length, [...m.traced].sort(), "
                  "m.edges.map((e) => e.from + '>' + e.to).sort(), m.drawn]")
    shown, folded, traced, edges, drawn = got[0]
    assert len(shown) == 4 and "a3" in shown and "more:4" in shown and folded == 3
    assert traced == ["a3", "c2", "s"]
    assert "c1>more:4" in edges and "c2>a3" in edges and "s>c1" in edges
    assert drawn == [0, 2, 3, 4]  # no parts in the demo's data: no PART column
    classes = page_js(GRAPH + "const m = graphModel(); ['s', 'c1', 'a3'].map((id) => gNode(m.nodes[id], m.pos[id], "
                      "m).attrs.class)")
    assert classes == [["n src on", "n dim", "n on"]]


def test_a_change_travels_the_graph_group_by_group():
    """A change's records take its status as its sweep reaches their group, from the source outward: amber
    (superseded), violet (quarantined), red (erased); a record not reached yet keeps the status it had."""
    got = page_js("Object.assign(S, { publish: { impact: { records: [{ id: 's', kind: 'source' }, { id: 'c', kind: "
                  "'chunk' }, { id: 'a', kind: 'answer' }] } }, p3: 1 }); ['s', 'c', 'a'].map((id) => statusOf({ id, "
                  "status: 'superseded' }))",
                  "S.p3 = 3; ['s', 'c', 'a'].map((id) => statusOf({ id, status: 'active' }))",
                  "S.erase = { records: [{ id: 'c', kind: 'chunk' }] }; S.p5 = 1; statusOf({ id: 'c' })",
                  "S.quarantine = { impact: { records: [{ id: 'q', kind: 'source' }] } }; S.p4 = 1; statusOf({ id: 'q' })")
    assert got == [["superseded", "active", "active"], ["superseded"] * 3, "erased", "quarantined"]


def test_the_answer_underlines_what_its_sources_support_and_cites_their_chunks():
    """The assistant's answer: each sentence its grounding check found supported underlined, an unsupported one
    marked, and each passage it came from cited after the sentence it holds, by the ID the graph names it by."""
    got = page_js("const box = answerText('Up to two days. Managers can approve a fifth day.', { unsupported: "
                  "[[16, 49]] }, [{ id: 'abcdef0123', text: 'Everyone may work up to two days, agreed.' }, "
                  "{ id: 'fedcba9876', text: 'Up to two days' }]); box.kids.filter((k) => k.tag).map((k) => "
                  "[k.tag, k.className, k.textContent])")
    assert got == [[["span", "ok-sent", "Up to two days."], ["button", "cite", "fedcba"],
                    ["mark", "unsupported", "Managers can approve a fifth day."], ["button", "cite", "abcdef"]]]


def test_an_erased_record_shows_no_text():
    """Hovering an erased record reads it as a tombstone: no text, title or question, whatever the graph read of it
    before the erasure (the page reads the graph again after it, too: eraseRosa, confirmTicket)."""
    setup = ("Object.assign(S, { app: { summaries: {}, documents: [] }, erase: { records: [{ id: 'c', kind: 'chunk' }, "
             "{ id: 'a', kind: 'answer' }] }, p5: 2 }); G = { model: { nodes: { c: { id: 'c', kind: 'chunk', text: "
             "'Rosa ordered twelve centrifuges' }, a: { id: 'a', kind: 'answer', asked_by: 'mina', question: 'What did "
             "Rosa order?' }, s: { id: 's', kind: 'source', uri: 'crm://r', status: 'active' } }, status: { c: 'erased', "
             "a: 'erased', s: 'active' }, parents: { c: ['s'], a: ['c'] }, kids: { s: ['c'], c: ['a'] }, seen: new "
             "Set(['s', 'c', 'a']) } }; ")
    got = page_js(setup + "['c', 'a'].map((id) => nodeView(id).dl.map(([k, v]) => `${k}: ${v}`))")
    assert got == [[["Text: tombstone: no text kept", "Readers, before the erasure: everyone", "Derived from: source s",
                     "Built on it: 1 answer"],
                    ["Text: tombstone: no text kept", "Readers, before the erasure: everyone", "Derived from: chunk c",
                     "Built on it: nothing yet"]]]
    assert "Rosa" not in json.dumps(got)


def test_step3_after_the_change_draws_both_versions():
    """Step 3 once Mina has asked again: version 3 and version 4 side by side, her new answer's path traced (its
    citation traces in the graph), the old one's amber."""
    got = page_js("Object.assign(S, { step: 3, app: { documents: [{ uri: 'hr://p' }] }, asks: { mina1: { answer_id: "
                  "'a1' }, mina3: { answer_id: 'a3' } }, receipts: { a1: { row: { sources: [{ uri: 'hr://p', id: 'v3' "
                  "}] } }, a3: { row: { sources: [{ uri: 'hr://p', id: 'v4' }] } } }, publish: { impact: { records: [{ "
                  "id: 'v3', kind: 'source' }] } } }); graphSpec()",
                  "delete S.asks.mina3; graphSpec()")
    assert got == [{"roots": [{"uri": "hr://p", "id": "v3"}, {"uri": "hr://p", "id": "v4"}], "trace": "a3"},
                   {"roots": [{"uri": "hr://p", "id": "v3"}], "trace": "a1"}]


def test_a_graph_read_again_after_an_erasure_keeps_what_it_no_longer_returns():
    """After an erasure the graph is read again: what the reads return now replaces what they returned before, and a
    record they no longer return keeps its place and its edges, with nothing of its text or question."""
    got = page_js("Object.assign(S, { graphs: { u: { routes: [], nodes: { s: { id: 's', kind: 'source', text: 'x' }, "
                  "a: { id: 'a', kind: 'answer', text: 'Rosa ordered…', question: 'What did Rosa order?' } }, parents: "
                  "{ a: ['s'] } } } }); readGraph = async (uri) => { S.graphs[uri] = { routes: [], nodes: { s: { id: "
                  "'s', kind: 'source', status: 'erased' } }, parents: {} }; }; rereadGraph('u').then(() => S.graphs.u)")
    assert got == [{"routes": [], "nodes": {"s": {"id": "s", "kind": "source", "status": "erased"},
                                            "a": {"id": "a", "kind": "answer", "text": None, "question": None}},
                    "parents": {"a": ["s"]}}]


def test_the_traced_versions_records_stay_in_view():
    """A column past its cap keeps, after the traced path, what else was built on the traced source version (step 3's
    version 4 and its rebuilt digest) before what a change merely reached (version 3's, superseded)."""
    got = page_js("Object.assign(S, { step: 3, app: { documents: [{ uri: 'hr://p' }], summaries: {} }, asks: { mina1: { "
                  "answer_id: 'a1' }, mina3: { answer_id: 'a3' } }, receipts: { a1: { row: { sources: [{ uri: 'hr://p', "
                  "id: 'v3' }] } }, a3: { row: { sources: [{ uri: 'hr://p', id: 'v4' }] } } }, publish: { impact: { "
                  "records: [{ id: 'v3', kind: 'source' }, { id: 'c3', kind: 'chunk' }, { id: 'e3a', kind: 'embedding' }, "
                  "{ id: 'e3b', kind: 'embedding' }, { id: 'd3', kind: 'summary' }, { id: 'a1', kind: 'answer' }] }, "
                  "followups: [] }, p3: 5, graphs: { 'hr://p': { routes: [], nodes: Object.fromEntries([['v3', 'source'], "
                  "['v4', 'source'], ['c3', 'chunk'], ['c4', 'chunk'], ['e3a', 'embedding'], ['e3b', 'embedding'], ['d3', "
                  "'summary'], ['e4a', 'embedding'], ['e4b', 'embedding'], ['d4', 'summary'], ['a1', 'answer'], ['a3', "
                  "'answer']].map(([id, kind]) => [id, { id, kind, uri: kind === 'source' ? 'hr://p' : undefined, status: "
                  "'active' }])), parents: { c3: ['v3'], c4: ['v4'], e3a: ['c3'], e3b: ['c3'], d3: ['v3'], e4a: ['c4'], "
                  "e4b: ['c4'], d4: ['v4'], a1: ['c3'], a3: ['c4'] } } } }); const m = graphModel(); "
                  "Object.keys(m.pos).filter((id) => ['embedding', 'summary', 'more'].includes(m.nodes[id].kind)).sort()")
    assert got == [["d4", "e4a", "e4b", "more:3"]]


def test_a_fold_sits_beside_its_parents_and_a_rebuilt_digest_is_named():
    """A "+N more" is placed by its folded records' parents like any other record, not last in its column; and a
    digest the app rebuilt after a change is named as the one it replaced, as a rebuilt summary."""
    got = page_js(GRAPH + "const m = graphModel(); [m.pos['more:4'].y < m.pos.a3.y, m.pos['more:4'].y]",
                  "S.publish = { rebuilt: [{ old: 'd3', new: 'd4' }] }; S.app.summaries = { d3: 'weekly people digest' }; "
                  "nodeLines({ id: 'd4', kind: 'summary' }, { parents: {} })")
    assert got[0][0] is True  # the fold hangs from c1, above c2's traced answer
    assert got[1] == ["rebuilt summary", "weekly people digest"]


def test_an_edge_across_a_column_runs_between_its_boxes():
    """An edge that skips a column (a chunk to its answer) runs through a horizontal channel clear of that column's
    boxes, never behind one or its label; an edge to the next column is a plain curve; and every box has an opaque
    backing, so no edge shows through a dimmed one."""
    got = page_js("const model = { step: 244, pos: { c: { x: 244, y: 100 }, d1: { x: 488, y: 100 }, d2: { x: 488, y: 180 }, "
                  "a: { x: 732, y: 100 } } }; [channel(model, model.pos.c, model.pos.a), edgePath(model.pos.c, "
                  "model.pos.a, model).includes(' L'), channel(model, model.pos.c, model.pos.d1), "
                  "gNode({ id: 'x', kind: 'chunk' }, { x: 0, y: 0 }, { status: {}, traced: new Set(), parents: {} })"
                  ".kids.filter((k) => k.tag === 'rect').map((k) => k.attrs.class)]")
    [[y, routed, neighbour, rects]] = got
    assert routed and neighbour is None
    assert not (100 - 7 <= y <= 154 + 7) and not (180 - 7 <= y <= 234 + 7)  # clear of both boxes (54 high) and margins
    assert rects[:2] == ["back", "box"]
    css = (ROOT / "examples/demo/web/app.css").read_text()
    assert ".graph .n rect.back { fill: var(--panel); stroke: none; }" in css


def test_the_ticket_joins_the_graph_from_the_responses():
    """Step 5's support ticket, which Mina may not read: its source from the erasure's `found`, its chunk and vector
    from the confirmation's records, the vector joined to the ticket's one chunk; marked as listed by the
    certificate, with the readers' lock on the source alone."""
    got = page_js("Object.assign(S, { erase: { found: [{ id: 't', uri: 'mail://x', readers: [['group:support']] }] }, "
                  "confirm: { records: [{ id: 't', kind: 'source' }, { id: 'tc', kind: 'chunk' }, { id: 'te', kind: "
                  "'embedding' }] } }); const g = ticketGraph(); [g.root, g.parents, Object.values(g.nodes).map((n) => "
                  "[n.id, n.listed, Boolean(n.readers)])]",
                  "S.confirm.records.push({ id: 'tc2', kind: 'chunk' }); ticketGraph().parents.te")
    assert got == [["t", {"tc": ["t"], "te": ["tc"]}, [["t", True, True], ["tc", True, False], ["te", True, False]]],
                   []]  # two chunks: which one the vector is of isn't known, so no edge is drawn


def test_a_status_fades_in_once():
    """A record fades in when its status changes, not at every drawing: a sweep travels group by group, and a render
    that changes nothing replays nothing."""
    got = page_js("const m = (st) => ({ pos: { s: {}, c: {} }, status: st }); [...flipsOf(m({ s: 'superseded', c: "
                  "'active' }))]",
                  "[...flipsOf(m({ s: 'superseded', c: 'superseded' }))]",
                  "[...flipsOf(m({ s: 'superseded', c: 'superseded' }))]")
    assert got == [["s"], ["c"], []]


def test_a_trace_leaves_the_steps_inspector_alone_while_it_is_in_use():
    """Hovering the graph while someone types in the inspector (step 3's days) or has a button there focused doesn't
    draw it again, so the field and its caret survive; a record's view, which a trace drew, may be drawn again."""
    setup = ("const box = { contains: (x) => x === inside }; const inside = { id: 'days', matches: (q) => "
             "q.includes('input') }; document.getElementById = () => box; ")
    got = page_js(setup + "document.activeElement = inside; mayRedrawInspector()",
                  "document.activeElement = { id: 'elsewhere' }; mayRedrawInspector()",
                  "document.activeElement = inside; inspectorShowsRecord = true; mayRedrawInspector()",
                  # a button in the step's view, focused by a click (Show the API call): hovering still inspects
                  "inspectorShowsRecord = false; const pressed = { matches: () => false }; box.contains = (x) => x === "
                  "pressed || x === inside; document.activeElement = pressed; mayRedrawInspector()")
    assert got == [False, True, True, True]


def test_dimmed_records_keep_their_text_readable():
    """A record off the traced path is dimmed (its box at --dim-opacity, about 45%), but its words are drawn at full
    opacity in --dim-ink, which keeps at least 4.5:1 against the dimmed box over the panel (WCAG AA for text)."""
    css = (ROOT / "examples/demo/web/app.css").read_text()
    token = {k: v for k, v in re.findall(r"--([\w-]+):\s*([^;]+);", css.split("}")[2])}
    rgb = lambda h: [int(h.strip()[i:i + 2], 16) / 255 for i in (1, 3, 5)]  # noqa: E731
    opacity = float(token["dim-opacity"])
    assert 0.4 <= opacity <= 0.5
    box = [opacity * n + (1 - opacity) * p for n, p in zip(rgb(token["node"]), rgb(token["panel"]))]

    def luminance(c):
        return sum(w * (x / 12.92 if x <= 0.04045 else ((x + 0.055) / 1.055) ** 2.4)
                   for w, x in zip((0.2126, 0.7152, 0.0722), c))
    ink = luminance(rgb(token["dim-ink"]))
    assert (ink + 0.05) / (luminance(box) + 0.05) >= 4.5
    assert ".graph .n.dim text, .graph .n.dim text.k { fill: var(--dim-ink); }" in css
    assert "@media (prefers-reduced-motion: reduce)" in css  # the sweeps and the flowing edges stop


def test_the_evidence_pack_after_the_steps(page):
    """(After the seven steps.) Each file matches the session, the second download adds only the files of the steps
    run since (4, 5, 6), both erasures' certificates and checks among them, and the summary's commands re-run the
    checks on this database."""
    q = page.quillmere
    files = pack(page)
    early = page.packs["early"]
    assert sorted(files) == ["MANIFEST.txt", "SUMMARY.md", "erasure-certificate-2.json", "erasure-certificate.json",
                             "quarantine.json", "receipts.jsonl", "verify-erasure-2.txt", "verify-erasure.txt",
                             "verify-receipt.json"]
    assert set(files) - set(early) == {"erasure-certificate.json", "erasure-certificate-2.json", "quarantine.json",
                                       "verify-erasure.txt", "verify-erasure-2.txt", "verify-receipt.json"}
    rows = [json.loads(line) for line in files["receipts.jsonl"].splitlines()]
    assert rows == listed(page)
    cert = json.loads(files["erasure-certificate.json"])
    assert cert == q.session["erased"]["certificate"] and cert["reason"] == web.ERASURE
    erased = {a["id"] for a in cert["answers"]}
    assert erased and not erased & {r["answer_id"] for r in rows}  # an erased answer's record is the certificate
    # the first certificate's check as the erasure ran it, then again after the confirmation; the second's
    first, again, second = q.session["erased"]["check"], *q.session["confirmed"]["checks"]
    printed = [f"$ {c['command']}\n{c['output']}\n(exit {c['exit']})\n" for c in (first, again, second)]
    assert files["verify-erasure.txt"] == printed[0] + "\n" + printed[1] and files["verify-erasure-2.txt"] == printed[2]
    assert first["command"].endswith("--json") and json.loads(first["output"]) == first["result"]
    assert second["exit"] == 0 and second["result"]["complete"] and again["result"]["complete"]
    cert2 = json.loads(files["erasure-certificate-2.json"])
    assert cert2 == q.session["confirmed"]["certificate"] and cert2["reason"] == web.CONFIRMED
    assert cert["scope"]["candidates"]["records_not_reached"] == 1  # what the confirmation closed
    quarantine = json.loads(files["quarantine.json"])
    screened = quarantine["screened"]
    assert screened["uri"] == web.POISONED and screened["status"] == "quarantined"
    assert quarantine["verdicts"] == inspect(page, f"/v1/records/{screened['id']}/verdicts")["body"]["verdicts"]
    assert quarantine["quarantined"]["uri"] == web.EARLIER
    assert quarantine["quarantined"]["reason"] == web.QUARANTINE_REASON
    checks = json.loads(files["verify-receipt.json"])["checks"]
    assert len(checks) == len(q.session["receipt_checks"]) and all("file" not in c for c in checks)
    assert [c["exit"] for c in checks[:3]] == [0, 0, 1] and checks[2]["edited"]  # step 6: as saved, again, edited
    summary = files["SUMMARY.md"]
    for line in ("receipt serve's scanner held it at the door", "Security quarantined the supplier's earlier note",
                 f"The privacy team erased `{quillmere.ROSA}` ({web.ERASURE}): 4 other records and 1 answer already "
                 "given (erasure-certificate.json)",
                 f"was given an answer from Rosa Kettleby's data (`{quillmere.ROSA}`), erased since: not in "
                 "receipts.jsonl; the certificate is its record",
                 "The first erasure counted 1 record a detector linked to her that it didn't reach, waiting for a "
                 "person to confirm (erasure-certificate.json, `scope.candidates.records_not_reached`)",
                 f"The privacy team confirmed the record the detector found is hers (`{quillmere.TICKET}`) and erased "
                 f"it with what was built on it: {len(cert2['records'])} records, closing what the "
                 "first erasure didn't reach (erasure-certificate-2.json)",
                 "(the app's clock) The operator's check, `receipt verify-erasure --json`, on the first certificate: "
                 f"{web.verdict(first)} (verify-erasure.txt)",
                 "(the app's clock) The operator's check, `receipt verify-erasure --json`, on the first certificate, "
                 "again: exit 0, complete (verify-erasure.txt)",
                 "(the app's clock) The operator's check, `receipt verify-erasure --json`, on the second certificate: "
                 "exit 0, complete (verify-erasure-2.txt)",
                 "`verify-receipt` fails its second check, the ledger holding the answer",
                 "on a copy the page edited (simulated tampering): exit 1 (verify-receipt.json)",
                 "a failure then means it was reset, not tampered with",
                 "doesn't by itself prove the ledger wasn't rewritten",
                 "`complete: false` (exit 3) means no leftover was found but something is not yet done",
                 "as it printed when the erasure ran and again after the confirmation"):
        assert line in summary, line
    # step 1's overreach answer (its own transform, in the ledger since then): labelled simulated on its line
    over = [n for n, r in enumerate(rows, 1) if r["produced_by"] == web.OVERREACH_TRANSFORM]
    assert over and all(re.search(r"Simulated: the demo app added the last sentence to the stand-in's answer \(its "
                                  rf"transform, `{re.escape(web.OVERREACH_TRANSFORM)}`, says so\)\. "
                                  rf"\(receipts\.jsonl, line {n}\)", summary) for n in over)
    assert summary.count("Simulated: the demo app added") == len(over)
    happened = summary.split("## What happened, in order")[1].split("## The files")[0]
    times = [m.group(1) for m in re.finditer(r"^- (\S+): ", happened, re.M)]
    assert times == sorted(times, key=datetime.fromisoformat) and len(times) >= len(rows) + 5  # in order
    # the summary's commands, run from the pack's folder on this database
    folder = Path(q.files(), "pack")
    folder.mkdir(exist_ok=True)
    for name, text in files.items():
        (folder / name).write_text(text)
    commands = [line.strip() for line in summary.splitlines() if line.startswith("    ")]
    assert commands == ["sed -n 1p receipts.jsonl > receipt.json   # any line: one answer's receipt",
                        f"receipt --schema {CHECKED} verify-receipt receipt.json",
                        *[f"receipt --schema {CHECKED} verify-erasure {name} --subject {quillmere.ROSA} --json"
                          for name in ("erasure-certificate.json", "erasure-certificate-2.json")]]
    (folder / "receipt.json").write_text(files["receipts.jsonl"].splitlines()[0])
    for argv in (["verify-receipt", "receipt.json"],
                 *[["verify-erasure", name, "--subject", quillmere.ROSA, "--json"]
                   for name in ("erasure-certificate.json", "erasure-certificate-2.json")]):
        done = subprocess.run([sys.executable, "-m", "receiptdb", "--schema", CHECKED, *argv], cwd=folder,
                              env=q.check_env(), capture_output=True, text=True, timeout=60)
        assert done.returncode == 0, done.stdout + done.stderr


def test_the_evidence_pack_holds_no_key_dsn_host_or_path(page, monkeypatch):
    """A distinctive key, DSN and host planted where the app keeps them: none is in the pack, nor a temp path."""
    q = page.quillmere
    host = "db.pack-leak-7c1e.example"
    dsn = f"postgresql://packuser:pack-secret-91f3@{host}:6543/receipt"
    monkeypatch.setattr(q, "checks", web.Checks(CHECKED, dsn))
    monkeypatch.setenv("RECEIPTDB_API_KEY", "pack-leak-key-3d8a0b")
    monkeypatch.setenv("RECEIPTDB_DSN", dsn)
    text = "".join(pack(page).values())
    for leak in (KEY, "pack-leak-key-3d8a0b", dsn, "pack-secret-91f3", host, "/tmp", "/var", q._files,
                 Path(q._files).name, tempfile.gettempdir()):
        assert leak not in text, leak


def test_the_evidence_pack_scrubs_a_checks_connection_error_and_paths(page, monkeypatch):
    """A check's output that names the database's host and port (psycopg's connection error) or the interpreter's
    paths (a traceback) reaches the pack without them."""
    q = page.quillmere
    host, port = "db.scrub-test-4e2a.example", "61234"
    dsn = f"postgresql://receipt:scrub-secret@{host}:{port}/receipt"
    monkeypatch.setattr(q, "checks", web.Checks(CHECKED, dsn))
    traceback = Path(sys.prefix, "lib", "python3.12", "site-packages", "psycopg", "connection.py")
    output = (f'connection failed: connection to server at "{host}" ({host}:{port}), port {port} failed: timeout\n'
              f'  File "{traceback}", line 119, in connect\n  File "{ROOT / "receiptdb" / "cli.py"}", line 9')
    erased = {**q.session["erased"], "check": {**q.session["erased"]["check"], "output": output, "exit": 2}}
    monkeypatch.setitem(q.session, "erased", erased)
    text = pack(page)["verify-erasure.txt"]
    assert "connection failed" in text and "port <port> failed" in text and "(exit 2)" in text
    for leak in (host, port, dsn, sys.prefix, str(traceback), str(ROOT)):
        assert leak not in text, leak


def scrub(text: str, dsn: str) -> str:
    """`Quillmere.scrubbed` on `text`, with `dsn` as the checks' DSN (no database: it reads only these two)."""
    return web.Quillmere.scrubbed(SimpleNamespace(_files=None, checks=web.Checks(CHECKED, dsn)), text)


def test_the_scrub_replaces_a_short_host_as_a_whole_name_only():
    text = 'connection to server at "pg" (10.0.0.5), port 5432 failed; pgvector/pgvector:pg17, my-pg'
    assert scrub(text, "postgresql://receipt:x@pg:5432/receipt") == (
        'connection to server at "<host>" (10.0.0.5), port <port> failed; pgvector/pgvector:pg17, my-pg')


def test_the_scrub_skips_paths_too_short_to_be_the_apps(monkeypatch):
    monkeypatch.setattr(sys, "prefix", "/usr")
    monkeypatch.setattr(sys, "exec_prefix", "/")
    text = "/usr/share/doc and /usrdata and a/b"
    assert scrub(text, "postgresql://receipt:x@db.example:5432/receipt") == text


def test_step5_the_confirmed_headline_without_the_operators_check():
    """After the confirmation, without the launcher no check ran ([null, null]): the headline names no verdict and the
    subline doesn't claim a check, as after the first erasure; with both checks complete, "0 left"."""
    setup = ("Object.assign(S, { step: 5, p5: 0, p5b: 0, erase: { records: [], certificate: { counts: { source: 1 }, "
             "scope: {} }, check: null }, confirm: { records: [], certificate: { counts: { source: 1, chunk: 1 }, "
             "scope: { candidates: { promoted: 1, removed: 1, records_not_reached: 0, hashed: 0 } } }, checks: %s } }); "
             "headline()")
    done = '{ exit: 0, result: { ok: true, complete: true, outstanding: [] } }'
    got = page_js(setup % "[null, null]", setup % f"[{done}, {done}]")
    assert got == [["1 request → 3 copies erased (2 after a person confirmed the ticket)", "two transactions"],
                   ["1 request → 3 copies erased (2 after a person confirmed the ticket) → 0 left",
                    "two transactions · both certificates checked by a separate process"]]


def test_the_erasure_checks_verdict_in_a_few_words():
    """The summary's words for a `verify-erasure --json` run: complete, not complete with its lines counted (items,
    not records), and a run that timed out or printed something other than its JSON."""
    assert [web.verdict(c) for c in (
        {"exit": 0, "result": {"ok": True, "complete": True, "outstanding": []}},
        {"exit": 3, "result": {"ok": True, "complete": False, "outstanding": ["a", "b"]}},
        {"exit": 3, "result": {"ok": True, "complete": False, "outstanding": []}},
        {"exit": None, "result": None}, {"exit": 2, "result": None})] == [
        "exit 0, complete", "exit 3, not complete: 2 items not yet done", "exit 3, not complete", "didn't finish",
        "exit 2, its output unparsed"]


def test_the_question_box_starts_empty_and_next_asks_the_storys_question():
    """The question box is empty, with the placeholder "Ask Quillmere… or press Next": Ask and Enter ask what was typed (nothing
    typed, nothing asked), and the box empties once it is answered; Next asks the story's question, whatever the box or
    an earlier question held."""
    setup = ("S.app = { questions: { 1: 'How many days?' }, people: { mina: { role: 'employee' } } }; "
             "const asked = []; const box = composer(1, () => asked.push(draft(1))); "
             "const qInput = box.kids.find((k) => k.tag === 'input'); const qAsk = box.kids.find((k) => k.tag === 'button'); ")
    got = page_js(setup + "[qInput.attrs.placeholder, qInput.value]",
                  "qAsk.on.click(); qInput.on.keydown({ key: 'Enter' }); asked.length",  # nothing typed: nothing asked
                  "qInput.value = ' Who owns Leeds? '; qInput.on.input(); qInput.on.keydown({ key: 'Enter' }); "
                  "[asked, S.typed[1]]",
                  # answered: the asking step's box empties, another step's holding the same text doesn't (the
                  # app's routes stubbed: no answer, nothing more to read)
                  "api = async () => ({}); S.typed[2] = 'Who owns Leeds?'; (async () => { await ask('mina1', 'mina', "
                  "'Who owns Leeds?'); return [composer(1, () => {}).kids.find((k) => k.tag === 'input').value, "
                  "S.typed[2]]; })()",
                  "S.typed[1] = 'half a ques'; actions.ask1 = () => draft(1); Object.assign(S, { step: 1, asks: {}, "
                  "person: 'theo' }); [next(), S.person, S.typed[1]]")
    assert got == [["Ask Quillmere… or press Next", ""], 0, [["Who owns Leeds?"], "Who owns Leeds?"], ["", "Who owns Leeds?"],
                   ["How many days?", "mina", "half a ques"]]


def test_a_boxs_name_wraps_to_two_lines_rather_than_clipping():
    """A record's name in the graph wraps to a second line at a space (\"weekly people digest\" whole), and is clipped
    only past two lines of 18 characters."""
    got = page_js("wrapLine('account summary')", "wrapLine('weekly people digest')",
                  "wrapLine('summaries, embeddings')", "wrapLine('abcdefghijklmnopqrstuvwxyz')",
                  "wrapLine('a very long name that runs past two whole lines')",
                  "S.app = { summaries: { d: 'weekly people digest' } }; gNode({ id: 'd', kind: 'summary' }, { x: 0, y: 0 }, "
                  "{ status: {}, traced: new Set(), parents: {} }).kids.filter((k) => k.tag === 'text')"
                  ".map((k) => [k.textContent, k.attrs.y])")
    assert got == [["account summary"], ["weekly people", "digest"], ["summaries,", "embeddings"],
                   ["abcdefghijklmnopqr", "stuvwxyz"], ["a very long name", "that runs past tw…"],
                   [["summary", 17], ["weekly people", 32], ["digest", 44]]]  # three lines, centred in the box


def test_the_frame_one_line_under_the_title_and_a_one_line_footer(page):
    """The sentence under the title and its facts are two elements, the facts in the body font; the footer is one line
    naming what is live and what is fictional, with the demo app's edition after it."""
    html = page.get("/").text
    assert '<p class="sentence"><span id="headline"></span></p>' in html and '<p id="headsub" class="facts"></p>' in html
    foot = re.search(r'<p class="foot">(.*?)</p>', html, re.S).group(1)
    assert re.sub(r"\s+", " ", re.sub(r"<[^>]+>", "", foot)).strip() == (
        "Every record, status and count on the right is read live from ReceiptDB. Quillmere and its people are "
        "fictional.")
    assert 'id="mode"' in foot
    css = page.get("/app.css").text
    facts = re.search(r"\.facts \{[^}]*\}", css).group(0)
    assert "mono" not in facts and "white-space: nowrap" in re.search(r"\.foot \{[^}]*\}", css).group(0)
