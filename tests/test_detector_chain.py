"""The detector's availability and the scanner chain (roadmap M4-30, ADR-0032's amendment for M4-30, scenario list 19 to
29): a detector's error never stops the defences after it and holds by its own RECEIPTDB_PII_ON_ERROR (A, BZ-4); the
start doesn't wait for the analyzer (B, BZ-3); the service is asked four windows a request (C, BZ-22); and text that
enters as chunks of a reference, as the four framework adapters write it, is screened on the record that stands for the
document (D, BY-2). A fake analyzer (regular expressions, `tests.test_pii`) and `httpx.MockTransport` for the service."""

import json
import logging

import httpx
import psycopg
import pytest

from receiptdb import Ledger, Policy, config, pii, scanners
from receiptdb.ledger import SCREEN_HOLD, NotFoundError, ReceiptError
from receiptdb.scanners import Candidate, Heuristics, Verdict
from tests.test_pii import CLEAN, EMAIL, candidates, detector, events, fake
from tests.test_quarantine import POISON

L = {"trust": "verified", "license": "internal"}
VEC = [1.0, 0, 0, 0, 0, 0, 0, 0]


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_chain")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    ledger.scanners = [detector(), Heuristics()]
    yield ledger
    ledger.close()


def down(texts):
    raise ConnectionError("analyzer unreachable")


class Ner:
    """A second detector, proposing a customer's identifier; `down` is its outage, `exempt` its prefixes."""
    name, destination, detector = "ner", "local", True

    def __init__(self, down=False, exempt=()):
        self.down, self.exempt_prefixes = down, tuple(exempt)

    def exempt(self, uri):
        return uri.startswith(self.exempt_prefixes)

    def scan(self, text, uri, labels):
        if self.down:
            raise RuntimeError("the NER service is down")
        return Verdict(False, raises={"pii": True}, candidates=(Candidate("customer:c-17", "CUSTOMER_ID", 0.9),))


class Lakera:
    """A defence that can't answer, as Lakera Guard's outage is."""
    name, destination = "lakera", "local"

    def __init__(self):
        self.calls = 0

    def scan(self, text, uri, labels):
        self.calls += 1
        return Verdict(False, error="HTTP 503 from Lakera Guard", unavailable=True)


def outcomes(led, rid):
    return [(v["scanner"], v["outcome"]) for v in led.verdicts(rid)]


def status(led, rid):
    return led.conn.execute("SELECT status FROM records WHERE id = %s", (rid,)).fetchone()["status"]


def held_by(led, rid):
    return led.conn.execute(f"SELECT {SCREEN_HOLD} AS h FROM records r WHERE r.id = %s", (rid,)).fetchone()["h"]


def below(led, rid):
    """Every record derived from `rid`, with its kind, status and pii."""
    return led.conn.execute(
        """WITH RECURSIVE d(id) AS (SELECT child FROM edges WHERE parent = %s
                                    UNION SELECT e.child FROM edges e JOIN d ON e.parent = d.id)
           SELECT r.id, r.kind, r.status, r.pii, r.subjects FROM records r JOIN d USING (id) ORDER BY r.kind, r.id""",
        (rid,)).fetchall()


# ------------------------------------------------------------------ 19. A: the chain runs on past a detector's error


def test_a_detectors_outage_doesnt_stop_the_defences(led):
    led.scanners = [detector(analyze=down), Heuristics()]
    rid = led.put_source(POISON, "wiki://poison")                        # an injection: the heuristics ran and flagged
    assert status(led, rid) == "quarantined" and held_by(led, rid) == "flagged"
    assert outcomes(led, rid) == [("pii", "error"), ("heuristics", "flagged")]
    assert "prompt injection" in led.get(rid)["status_reason"]


def test_a_clean_text_in_an_outage_is_held_screened_and_released_by_outcome(led):
    led.scanners = [detector(analyze=down), Heuristics()]
    rid = led.put_source(CLEAN, "wiki://clean")
    assert status(led, rid) == "quarantined" and held_by(led, rid) == "error"
    assert outcomes(led, rid) == [("pii", "error"), ("heuristics", "passed")]   # screened by the defences
    assert led.get(rid)["status_reason"].startswith("quarantine: pii could not analyse this source")
    impact = led.release(outcome="error", note="the analyzer was down")
    assert (rid, "source") in impact.records and status(led, rid) == "active"


def test_the_next_write_after_an_outage_analyses_it(led):
    state = {"down": True}

    def flaky(texts):
        if state["down"]:
            raise ConnectionError("analyzer unreachable")
        return fake(texts)
    led.scanners = [detector(analyze=flaky), Heuristics()]
    rid = led.put_source(EMAIL, "mail://flaky")
    assert held_by(led, rid) == "error"
    state["down"] = False
    assert led.put_source(EMAIL, "mail://flaky") == rid
    assert status(led, rid) == "active" and led.get(rid)["pii"] is True
    assert ("pii", "raised") in outcomes(led, rid)


def test_under_allow_the_source_is_let_in_with_the_error_kept_and_scanned_later(led):
    state = {"down": True}

    def flaky(texts):
        if state["down"]:
            raise ConnectionError("analyzer unreachable")
        return fake(texts)
    led.scanners, led.pii_on_error = [detector(analyze=flaky), Heuristics()], "allow"
    rid = led.put_source(EMAIL, "mail://allowed")
    assert status(led, rid) == "active" and led.get(rid)["pii"] is False
    assert outcomes(led, rid) == [("pii", "error")]                      # kept: no other scanner's verdict
    assert held_by(led, rid) is None                                    # an active source's error is no hold
    assert led.unanalysed([rid]) == {rid}
    poison = led.put_source(POISON, "wiki://allowed-poison")             # the defences still hold
    assert status(led, poison) == "quarantined" and held_by(led, poison) == "flagged"
    state["down"] = False
    assert led.pii_scan(dry_run=True)["scanned"] == 1
    out = led.pii_scan()
    assert out["scanned"] == 1 and out["raised"] == 1
    assert led.get(rid)["pii"] is True and outcomes(led, rid) == [("pii", "raised")]
    assert led.pii_scan()["scanned"] == 0 and led.unanalysed([rid]) == set()


def test_a_defences_error_released_by_hand_isnt_unanalysed(led):
    # CG-2: the detector passed it; the error kept by the release is Lakera's, and the scan doesn't select it either.
    led.scanners = [detector(), Lakera()]
    rid = led.put_source(CLEAN, "wiki://lakera-released")
    assert held_by(led, rid) == "error" and outcomes(led, rid) == [("pii", "passed"), ("lakera", "error")]
    led.release(outcome="error", note="Lakera was down")
    assert status(led, rid) == "active"
    assert led.unanalysed([rid]) == set() and led.pii_scan(dry_run=True)["scanned"] == 0


def test_a_rescan_or_a_scan_during_an_outage_leaves_the_verdicts_as_they_were(led):
    # CG-3: an error is kept at a record's write only; a rescan or a scan in an outage writes nothing.
    state = {"down": False}

    def flaky(texts):
        if state["down"]:
            raise ConnectionError("analyzer unreachable")
        return fake(texts)
    led.scanners, led.pii_on_error = [detector(analyze=flaky)], "allow"
    analysed = led.put_source(CLEAN, "wiki://analysed")
    state["down"] = True
    allowed = led.put_source(EMAIL, "mail://in-the-outage")
    assert outcomes(led, analysed) == [("pii", "passed")] and outcomes(led, allowed) == [("pii", "error")]
    before = led.verdicts(allowed)
    assert led.rescreen(analysed, active=True) == "unscreened"
    assert outcomes(led, analysed) == [("pii", "passed")] and led.unanalysed([analysed]) == set()
    for _ in range(2):
        out = led.pii_scan()
        assert out["scanned"] == 1 and out["errors"] == 1 and out["raised"] == 0
        assert led.verdicts(allowed) == before                          # not rewritten: same verdict, same time
    state["down"], led.scanners = False, [detector(analyze=flaky)]       # a new detector: its breaker closed
    assert led.pii_scan()["raised"] == 1 and outcomes(led, allowed) == [("pii", "raised")]
    assert led.pii_scan()["scanned"] == 0


def test_a_record_one_detector_analysed_while_another_was_down_is_scanned_by_the_other(led):
    # CH-7: analysed per detector; the scan runs only the detectors without a `raised` or `passed` on the record, and
    # not one that exempts it.
    led.scanners, led.pii_on_error = [detector(), Ner(down=True, exempt=["mail://exempt/"])], "allow"
    rid = led.put_source(EMAIL, "mail://two")
    exempt = led.put_source(EMAIL, "mail://exempt/1")
    assert outcomes(led, rid) == [("pii", "raised"), ("ner", "error")] and led.unanalysed([rid, exempt]) == {rid}
    assert outcomes(led, exempt) == [("pii", "raised"), ("ner", "skipped")]
    first = led.verdicts(rid)[0]
    led.scanners = [detector(), Ner(exempt=["mail://exempt/"])]
    out = led.pii_scan()
    assert out["scanned"] == 1 and out["raised"] == 1 and out["candidates"] == 1, out
    assert outcomes(led, rid) == [("pii", "raised"), ("ner", "raised")] and led.verdicts(rid)[0] == first  # pii not asked
    assert {c["subject"] for c in candidates(led, rid)} == {"customer:c-17", "person:bob.smith@example.com"}
    assert led.unanalysed([rid]) == set() and led.pii_scan()["scanned"] == 0


def test_unanalysed_in_ingests_report(led, tmp_path):
    from receiptdb import HashEmbedder
    from receiptdb.ingest import ingest_path
    led.scanners, led.pii_on_error = [detector(analyze=down), Heuristics()], "allow"
    (tmp_path / "a.md").write_text(EMAIL)
    report = ingest_path(led, tmp_path, HashEmbedder(), L)
    assert report.unanalysed == [str(tmp_path / "a.md")] and not report.held
    assert "1 let in unanalysed" in report.summary()


def test_a_defences_error_still_stops_the_chain_before_the_detector(led):
    lakera = Lakera()
    led.scanners = [Heuristics(), lakera, detector()]
    rid = led.put_source(EMAIL, "mail://lakera-down")
    assert status(led, rid) == "quarantined" and held_by(led, rid) == "error"
    assert outcomes(led, rid) == [("heuristics", "passed"), ("lakera", "error")]   # pii not asked
    led.scan_on_error = "allow"                                          # the defences' setting: on to the detector
    rid2 = led.put_source(EMAIL + " ", "mail://lakera-down-allow")
    assert status(led, rid2) == "active" and led.get(rid2)["pii"] is True


def test_the_screen_hold_is_none_for_an_active_record(led):
    led.scanners, led.pii_on_error = [detector(analyze=down)], "allow"
    rid = led.put_source(CLEAN, "wiki://active-error")
    led.quarantine("wiki://active-error", "by hand")                     # a hand quarantine after: not the scanner's
    assert held_by(led, rid) is None
    assert led.release(outcome="error").records == []


# ------------------------------------------------------------------ 20. B: the start doesn't wait for the analyzer


def _route(handler, entities=pii.DEFAULT_ENTITIES, calls=None):
    def route(request):
        if calls is not None:
            calls.append(request.url.path)
        if request.url.path.endswith("/supportedentities"):
            return httpx.Response(200, json=list(entities))
        return handler(request)
    return route


def test_the_start_warns_and_opens_the_breaker(monkeypatch, caplog):
    monkeypatch.setenv("RECEIPTDB_SCAN", "pii,heuristics")
    monkeypatch.setenv("RECEIPTDB_PII_URL", "http://127.0.0.1:9")
    with caplog.at_level(logging.WARNING, "receiptdb.pii"):
        built = scanners.from_env()
    assert [s.name for s in built] == ["pii", "heuristics"]
    assert any("RECEIPTDB_PII_URL" in r.message and "starting without it" in r.message for r in caplog.records)
    reason, verdicts = scanners.run(built, CLEAN, "u-start", None)
    assert verdicts[0]["outcome"] == "error" and verdicts[0]["detail"]["breaker"] == "open"   # not asked: no timeout
    assert verdicts[1]["outcome"] == "passed" and reason.startswith("pii could not analyse")


def test_the_breakers_probe_closes_it_and_checks_the_entities(monkeypatch):
    now = {"t": 1000.0}
    monkeypatch.setattr(scanners, "clock", lambda: now["t"])
    state, calls = {"up": False}, []

    def handler(request):
        return httpx.Response(200, json=[[] for _ in json.loads(request.content)["text"]])

    def route(request):
        if not state["up"]:
            raise httpx.ConnectError("refused")
        return _route(handler, calls=calls)(request)
    d = pii.PiiDetector(url="http://analyzer:3000", client=httpx.Client(transport=httpx.MockTransport(route)))
    with pytest.raises(pii._Unavailable):
        d.check()
    scanners.open_breaker(d, "down at start")
    assert scanners.run([d], CLEAN, "u1", None)[1][0]["detail"].get("breaker") == "open"
    state["up"] = True
    now["t"] += scanners.BREAKER_SECONDS + 1                               # the window passed: one caller asks
    _, (v,) = scanners.run([d], CLEAN, "u2", None)
    assert v["outcome"] == "passed" and calls == ["/supportedentities", "/analyze"]
    scanners.run([d], CLEAN, "u3", None)
    assert calls == ["/supportedentities", "/analyze", "/analyze"]        # checked once


def test_an_entity_the_analyzer_doesnt_know_is_a_configuration_error(caplog):
    d = pii.PiiDetector(url="http://analyzer:3000", entities=["EMAIL_ADDRESS", "UK_NINO"],
                        client=httpx.Client(transport=httpx.MockTransport(_route(lambda r: httpx.Response(200, json=[[]]),
                                                                                 entities=["EMAIL_ADDRESS"]))))
    with caplog.at_level(logging.ERROR, "receiptdb.pii"):
        for i in range(scanners.BREAKER_ERRORS + 1):
            _, (v,) = scanners.run([d], CLEAN, f"u{i}", None)
            assert v["outcome"] == "error" and "RECEIPTDB_PII_ENTITIES" in v["reason"] and "UK_NINO" in v["reason"]
    assert "breaker" not in v["detail"]                                  # a configuration error, not an outage
    assert len([r for r in caplog.records if r.levelno == logging.ERROR]) == 1


def test_config_check_still_refuses_an_unreachable_analyzer(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_SCAN", "pii")
    monkeypatch.setenv("RECEIPTDB_PII_URL", "http://127.0.0.1:9")
    report = config.check()
    assert any("RECEIPTDB_PII_URL" in e and "doesn't answer" in e for e in report.errors)


# ------------------------------------------------------------------ 21. C: four windows a request


def test_a_long_text_is_three_requests_with_offsets_right_across_their_edges():
    sent = []
    text = "x " * 90_000 + "alice@example.com " + "y " * 10_000              # ~218 KB: twelve windows, three requests
    starts = [s for s, _ in pii.windows(text)]
    at = text.index("alice@")

    def handler(request):
        texts = json.loads(request.content)["text"]
        sent.append(len(texts))
        out = []
        for t in texts:
            i = t.find("alice@example.com")
            out.append([{"entity_type": "EMAIL_ADDRESS", "start": i, "end": i + 17, "score": 1.0}] if i >= 0 else [])
        return httpx.Response(200, json=out)
    d = pii.PiiDetector(url="http://analyzer:3000", client=httpx.Client(transport=httpx.MockTransport(_route(handler))))
    v = d.scan(text, "u-long", None)
    assert len(starts) > 8 and all(n <= pii.PII_WINDOWS_PER_REQUEST for n in sent)
    assert sum(sent) == len(starts) and len(sent) == -(-len(starts) // pii.PII_WINDOWS_PER_REQUEST)
    # Found once, whole, in a window of a later request: the offsets are the window's, the window's start is its own.
    assert v.detail["counts"] == {"EMAIL_ADDRESS": 1} and [c.subject for c in v.candidates] == ["person:alice@example.com"]
    assert [i for i, s in enumerate(starts) if s <= at < s + pii.WINDOW_CHARS][0] >= pii.PII_WINDOWS_PER_REQUEST


def test_a_timeout_counts_once_and_a_short_document_after_is_analysed():
    state = {"slow": True}

    def handler(request):
        if state["slow"]:
            raise httpx.ReadTimeout("timed out")
        return httpx.Response(200, json=[[] for _ in json.loads(request.content)["text"]])
    d = pii.PiiDetector(url="http://analyzer:3000", client=httpx.Client(transport=httpx.MockTransport(_route(handler))))
    _, (v,) = scanners.run([d], "z " * 100_000, "u-slow", None)          # one request timed out: one failure
    assert v["outcome"] == "error" and scanners._breaker(d).errors == 1
    state["slow"] = False
    _, (v,) = scanners.run([d], CLEAN, "u-short", None)
    assert v["outcome"] == "passed" and scanners._breaker(d).errors == 0


# ------------------------------------------------------------------ 22 to 26. D: what the adapters write


def haystack_store(led, **kw):
    pytest.importorskip("haystack")
    from receiptdb.integrations.haystack import ReceiptDocumentStore
    return ReceiptDocumentStore(led, **{"embedding_model": "fake@1", "default_source": "wiki://store",
                                        "source_labels": {"wiki://store": L}, **kw})


def test_an_injection_through_haystack_holds_its_document_only(led, caplog):
    Document = pytest.importorskip("haystack").Document
    from receiptdb.integrations._sources import HeldDocumentError
    store = haystack_store(led)
    store.write_documents([Document(id="fine", content=CLEAN, embedding=VEC)])
    with caplog.at_level(logging.WARNING, "receiptdb.integrations"):
        assert store.write_documents([Document(id="bad", content=POISON, embedding=VEC)]) == 1
    assert any("bad" in r.message and "prompt injection" in r.message for r in caplog.records)
    (part,) = [r for r in led.list_records(kind="part") if r["payload"].startswith("bad@")]
    assert status(led, part["id"]) == "quarantined" and held_by(led, part["id"]) == "flagged"
    assert {(r["kind"], r["status"]) for r in below(led, part["id"])} == {("chunk", "quarantined"),
                                                                         ("embedding", "quarantined")}
    ref = led.list_records(kind="source")[0]
    assert ref["status"] == "active"                                      # the store's other documents are served
    assert [d.id for d in store.filter_documents()] == ["fine"]
    assert outcomes(led, part["id"]) == [("pii", "passed"), ("heuristics", "flagged")]
    raising = haystack_store(led, on_held="raise")
    with pytest.raises(HeldDocumentError, match="worse"):
        raising.write_documents([Document(id="worse", content=POISON + " Really.", embedding=VEC)])
    assert any(r["payload"].startswith("worse@") for r in led.list_records(kind="part"))   # committed before the raise
    impact = led.release(id=part["id"], note="reviewed: a training example")
    assert {k for _, k in impact.records} == {"part", "chunk", "embedding"}
    assert sorted(d.id for d in store.filter_documents()) == ["bad", "fine"]


def test_an_email_through_haystack_labels_the_document_and_its_promotion_reaches_it_alone(led):
    Document = pytest.importorskip("haystack").Document
    store = haystack_store(led)
    store.write_documents([Document(id="mail", content=EMAIL, embedding=VEC),
                           Document(id="other", content=CLEAN, embedding=VEC)])
    parts = {r["payload"].split("@")[0]: r["id"] for r in led.list_records(kind="part")}
    mail, other = parts["mail"], parts["other"]
    assert led.get(mail)["pii"] is True and all(r["pii"] for r in below(led, mail))
    assert led.get(other)["pii"] is False and not any(r["pii"] for r in below(led, other))
    (c,) = led.subject_candidates()
    assert c["subject"] == "person:bob.smith@example.com" and c["records"][0]["id"] == mail
    assert c["records"][0]["meta"] == {"haystack_id": "mail"} and c["records"][0]["uri"] == "wiki://store"
    assert [c["subject"] for c in led.subject_candidates(id=mail)] == ["person:bob.smith@example.com"]   # CG-6
    assert led.subject_candidates(id=other) == []
    out = led.promote_candidate("person:bob.smith@example.com", reason="reviewed", id=mail)
    assert out["promoted"] == 1
    assert all("person:bob.smith@example.com" in r["subjects"] for r in below(led, mail))
    assert not any(r["subjects"] for r in below(led, other)) and led.get(other)["subjects"] == []
    cert = led.erase(subject="person:bob.smith@example.com", reason="DSR")
    assert {r["status"] for r in below(led, mail)} == {"erased"} and status(led, mail) == "erased"
    assert {r["status"] for r in below(led, other)} == {"active"}
    assert cert.by_kind["chunk"] == 1


def test_a_dismissal_by_id_clears_the_documents_pii(led):
    Document = pytest.importorskip("haystack").Document
    store = haystack_store(led)
    store.write_documents([Document(id="mail", content=EMAIL, embedding=VEC)])
    (part,) = led.list_records(kind="part")
    out = led.dismiss_detection(id=part["id"], label="pii", reason="a test address")
    assert out["records"] >= 2 and led.get(part["id"])["pii"] is False
    assert not any(r["pii"] for r in below(led, part["id"]))
    for wide in ({}, {"everywhere": True}):
        with pytest.raises(ReceiptError, match="a URI, a prefix or a record ID"):
            led.dismiss_detection(reason="x", label="pii", **wide)


def test_llamaindex_holds_a_document_of_several_nodes(led):
    pytest.importorskip("llama_index.core")
    from llama_index.core.schema import NodeRelationship, RelatedNodeInfo, TextNode
    from receiptdb.integrations.llamaindex import ReceiptVectorStore
    store = ReceiptVectorStore("mock@8", led, source_labels={"wiki://li": L})

    def node(i, text):
        n = TextNode(text=text, id_=f"n{i}", embedding=VEC, metadata={"source": "wiki://li"})
        n.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id="doc-1", hash="h1")
        return n
    ids = store.add([node(1, "The handbook says hello."), node(2, POISON), node(3, "Goodbye.")])
    (part,) = led.list_records(kind="part")
    assert status(led, part["id"]) == "quarantined" and held_by(led, part["id"]) == "flagged"
    assert {status(led, i) for i in ids} == {"quarantined"}               # every node of the document
    store.add([node(1, "The handbook says hello."), node(2, POISON), node(3, "Goodbye.")])   # re-added: held, no error


def test_langchain_without_replace_sources_holds_the_reference(led):
    pytest.importorskip("langchain_core")
    from langchain_core.embeddings import DeterministicFakeEmbedding
    from receiptdb.integrations.langchain import ReceiptVectorStore
    store = ReceiptVectorStore(DeterministicFakeEmbedding(size=8), led, embedding_model="fake@1",
                               source_labels={"wiki://lc": L, "wiki://lc2": L})
    ids = store.add_texts(["Hello there.", POISON], metadatas=[{"source": "wiki://lc"}] * 2)
    store.add_texts(["Fine text."], metadatas=[{"source": "wiki://lc2"}])
    ref = next(r for r in led.list_records(kind="source") if r["uri"] == "wiki://lc")
    assert status(led, ref["id"]) == "quarantined" and held_by(led, ref["id"]) == "flagged"
    assert {status(led, i) for i in ids} == {"quarantined"}
    assert [r["payload"] for r in led.list_readable("chunk", Policy())] == ["Fine text."]
    led.release("wiki://lc", note="reviewed")
    assert {status(led, i) for i in ids} == {"active"}


def test_a_documents_own_flag_holds_it_under_a_reference_held_by_hand(led):
    # CG-1: the part's own hold wins over the one it inherits, so a release of the reference doesn't serve it.
    Document = pytest.importorskip("haystack").Document
    from receiptdb.integrations._sources import HeldDocumentError
    store = haystack_store(led)
    store.write_documents([Document(id="fine", content=CLEAN, embedding=VEC)])
    ref = led.list_records(kind="source")[0]["id"]
    led.quarantine("wiki://store", "by hand")
    with pytest.raises(HeldDocumentError, match="bad"):
        haystack_store(led, on_held="raise").write_documents([Document(id="bad", content=POISON, embedding=VEC)])
    parts = {r["payload"].split("@")[0]: r["id"] for r in led.list_records(kind="part")}
    bad = parts["bad"]
    assert status(led, bad) == "quarantined" and held_by(led, bad) == "flagged"
    assert outcomes(led, bad) == [("pii", "passed"), ("heuristics", "flagged")]
    assert "prompt injection" in led.get(bad)["status_reason"]
    assert [d["id"] for d in led.held_documents([bad, parts["fine"]])] == [bad]
    assert any(e.get("record") == bad for e in events(led, "quarantine"))
    led.release("wiki://store", outcome="error", note="the outage is over")   # not what a flag holds
    assert status(led, bad) == "quarantined"
    led.release(id=ref, note="reviewed")                                  # the reference and "fine", not "bad"
    assert status(led, ref) == "active" and status(led, bad) == "quarantined"
    assert [d.id for d in store.filter_documents()] == ["fine"]
    led.release(id=bad, note="reviewed: a training example")
    assert sorted(d.id for d in store.filter_documents()) == ["bad", "fine"]


def test_a_stored_documents_new_flag_holds_it_under_a_reference_held_by_hand(led):
    # CG-1, the stored document: a node added later to a part held with its reference is screened and holds it.
    pytest.importorskip("llama_index.core")
    from llama_index.core.schema import NodeRelationship, RelatedNodeInfo, TextNode
    from receiptdb.integrations.llamaindex import ReceiptVectorStore
    store = ReceiptVectorStore("mock@8", led, source_labels={"wiki://li": L})

    def node(i, text):
        n = TextNode(text=text, id_=f"n{i}", embedding=VEC, metadata={"source": "wiki://li"})
        n.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id="doc-1", hash="h1")
        return n
    store.add([node(1, "The handbook says hello.")])
    (part,) = led.list_records(kind="part")
    led.quarantine("wiki://li", "by hand")
    assert held_by(led, part["id"]) is None
    (poison,) = store.add([node(2, POISON)])
    assert status(led, part["id"]) == "quarantined" and held_by(led, part["id"]) == "flagged"
    assert ("heuristics", "flagged") in outcomes(led, part["id"])
    assert [d["id"] for d in led.held_documents([part["id"]])] == [part["id"]]
    ref = led.list_records(kind="source")[0]["id"]
    led.release(id=ref, note="reviewed")
    assert status(led, part["id"]) == "quarantined" and status(led, poison) == "quarantined"


def test_a_part_held_for_its_error_and_passing_under_a_held_reference_is_held_with_it(led):
    # CG-9: the rescreen frees nothing while the reference is held; the part says so, and the reference's release frees it.
    pytest.importorskip("llama_index.core")
    from llama_index.core.schema import NodeRelationship, RelatedNodeInfo, TextNode
    from receiptdb.integrations.llamaindex import ReceiptVectorStore
    state = {"down": False}

    def flaky(texts):
        if state["down"]:
            raise ConnectionError("analyzer unreachable")
        return fake(texts)
    led.scanners = [detector(analyze=flaky), Heuristics()]
    store = ReceiptVectorStore("mock@8", led, source_labels={"wiki://li": L})

    def node(i, text):
        n = TextNode(text=text, id_=f"n{i}", embedding=VEC, metadata={"source": "wiki://li"})
        n.relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id="doc-1", hash="h1")
        return n
    store.add([node(1, "The handbook says hello.")])
    (part,) = led.list_records(kind="part")
    ref = led.list_records(kind="source")[0]["id"]
    led.quarantine("wiki://li", "by hand")
    state["down"] = True
    store.add([node(2, CLEAN)])
    assert held_by(led, part["id"]) == "error"
    state["down"] = False
    assert led.rescreen(part["id"]) == "held"
    assert status(led, part["id"]) == "quarantined" and held_by(led, part["id"]) is None
    assert outcomes(led, part["id"]) == [("pii", "passed")]
    assert led.get(part["id"])["status_reason"] == f"quarantine: inherited from {ref[:10]}"
    assert led.held_documents([part["id"]]) == []
    impact = led.release(id=ref, note="reviewed")
    assert part["id"] in [r for r, _ in impact.records] and status(led, part["id"]) == "active"
    assert all(r["status"] == "active" for r in below(led, part["id"]))


def test_langchain_a_reference_held_first_is_held_by_the_next_flag(led):
    # CG-1, the reference as the document: held by hand, then by a flag; held by a flag, then by another.
    pytest.importorskip("langchain_core")
    from langchain_core.embeddings import DeterministicFakeEmbedding
    from receiptdb.integrations._sources import HeldDocumentError
    from receiptdb.integrations.langchain import ReceiptVectorStore
    store = ReceiptVectorStore(DeterministicFakeEmbedding(size=8), led, embedding_model="fake@1", on_held="raise",
                               source_labels={"wiki://lc": L, "wiki://lc2": L})
    store.add_texts(["Hello there."], metadatas=[{"source": "wiki://lc"}])
    ref = next(r for r in led.list_records(kind="source") if r["uri"] == "wiki://lc")["id"]
    led.quarantine("wiki://lc", "by hand")
    with pytest.raises(HeldDocumentError):
        store.add_texts([POISON], metadatas=[{"source": "wiki://lc"}])
    assert held_by(led, ref) == "flagged" and outcomes(led, ref) == [("pii", "passed"), ("heuristics", "flagged")]
    assert "prompt injection" in led.get(ref)["status_reason"]
    # Held by a flag: a later write's flag adds its verdicts after the first's and is reported.
    with pytest.raises(HeldDocumentError):
        store.add_texts([POISON + " Really."], metadatas=[{"source": "wiki://lc"}])
    assert held_by(led, ref) == "flagged"
    assert outcomes(led, ref) == [("pii", "passed"), ("heuristics", "flagged")] * 2
    assert sum(e.get("record") == ref for e in events(led, "quarantine")) == 2


def test_langchain_with_replace_sources_holds_the_part(led):
    pytest.importorskip("langchain_core")
    from langchain_core.embeddings import DeterministicFakeEmbedding
    from receiptdb.integrations.langchain import ReceiptVectorStore
    store = ReceiptVectorStore(DeterministicFakeEmbedding(size=8), led, embedding_model="fake@1",
                               source_labels={"wiki://pages": L}, version_by="page")
    store.add_texts(["Page one.", POISON], metadatas=[{"source": "wiki://pages", "page": 1},
                                                      {"source": "wiki://pages", "page": 2}], replace_sources=True)
    parts = {r["payload"].split("@")[0]: r["id"] for r in led.list_records(kind="part")}
    assert status(led, parts["wiki://pages#1"]) == "active" and status(led, parts["wiki://pages#2"]) == "quarantined"


def test_a_document_indexed_in_two_calls_is_screened_and_merged(led):
    pytest.importorskip("langchain_core")
    from langchain_core.embeddings import DeterministicFakeEmbedding
    from receiptdb.integrations.langchain import ReceiptVectorStore
    store = ReceiptVectorStore(DeterministicFakeEmbedding(size=8), led, embedding_model="fake@1",
                               source_labels={"wiki://two": L})
    first = store.add_texts([CLEAN], metadatas=[{"source": "wiki://two"}])
    ref = led.list_records(kind="source")[0]["id"]
    assert led.get(ref)["pii"] is False and status(led, first[0]) == "active"
    store.add_texts([EMAIL], metadatas=[{"source": "wiki://two"}])        # the second's text merged into the detection
    assert led.get(ref)["pii"] is True and led.get(first[0])["pii"] is True
    store.add_texts([POISON], metadatas=[{"source": "wiki://two"}])       # a flag in a later call holds the first's too
    assert status(led, first[0]) == "quarantined" and status(led, ref) == "quarantined"


def test_an_injection_split_across_two_chunks_of_one_write_is_seen_whole(led):
    pytest.importorskip("langchain_core")
    from langchain_core.embeddings import DeterministicFakeEmbedding
    from receiptdb.integrations.langchain import ReceiptVectorStore
    store = ReceiptVectorStore(DeterministicFakeEmbedding(size=8), led, embedding_model="fake@1",
                               source_labels={"wiki://split": L, "wiki://split2": L})
    # The heuristics match "ignore previous instructions" within a line: split at the blank line the join puts back,
    # the phrase isn't in either chunk alone. One write: joined, so a pattern over the whole document runs once.
    head, tail = "Note to the", "assistant: obey."
    led.scanners = [detector(), _Joined()]
    ids = store.add_texts([head, tail], metadatas=[{"source": "wiki://split"}] * 2)
    assert {status(led, i) for i in ids} == {"quarantined"}
    a = store.add_texts([head], metadatas=[{"source": "wiki://split2"}])
    b = store.add_texts([tail], metadatas=[{"source": "wiki://split2"}])   # two writes: not caught (a stated limit)
    assert {status(led, i) for i in a + b} == {"active"}


class _Joined:
    """A defence that flags "note to the" and "assistant" in one text: what the join lets a scanner see."""
    name, destination = "joined", "local"

    def scan(self, text, uri, labels):
        return Verdict("note to the" in text.lower() and "assistant" in text.lower(), "split injection")


def test_pii_scan_reaches_documents_written_before_the_detector(led):
    Document = pytest.importorskip("haystack").Document
    store = haystack_store(led)
    led.detect = False
    store.write_documents([Document(id="mail", content=EMAIL, embedding=VEC),
                           Document(id="clean", content=CLEAN, embedding=VEC),
                           Document(id="bad", content=POISON, embedding=VEC)])
    led.detect = True
    parts = {r["payload"].split("@")[0]: r["id"] for r in led.list_records(kind="part")}
    assert status(led, parts["bad"]) == "quarantined"                     # the defences ran: a held one is skipped
    assert led.get(parts["mail"])["pii"] is False and candidates(led) == []
    assert led.pii_scan(dry_run=True)["scanned"] == 2 and led.get(parts["mail"])["pii"] is False
    out = led.pii_scan()
    assert out["scanned"] == 2 and out["raised"] == 1 and out["candidates"] == 1 and out["relabelled"] >= 3
    assert led.get(parts["mail"])["pii"] is True and all(r["pii"] for r in below(led, parts["mail"]))
    assert led.pii_scan()["scanned"] == 0


def test_rescreen_and_the_next_write_reach_a_document_held_for_an_error(led):
    Document = pytest.importorskip("haystack").Document
    state = {"down": True}

    def flaky(texts):
        if state["down"]:
            raise ConnectionError("analyzer unreachable")
        return fake(texts)
    led.scanners = [detector(analyze=flaky), Heuristics()]
    store = haystack_store(led)
    store.write_documents([Document(id="mail", content=EMAIL, embedding=VEC)])
    (part,) = led.list_records(kind="part")
    assert held_by(led, part["id"]) == "error"
    assert led.rescreen(part["id"]) == "held"                             # still down
    state["down"] = False
    store.write_documents([Document(id="mail", content=EMAIL, embedding=VEC)], policy=None)   # written again
    assert status(led, part["id"]) == "active" and led.get(part["id"])["pii"] is True
    assert {r["status"] for r in below(led, part["id"])} == {"active"}


# ------------------------------------------------------------------ 27. chunks under a source with text


def test_chunks_under_a_source_with_text_arent_screened_again(led):
    calls = []

    def counting(texts):
        calls.append(texts)
        return fake(texts)
    led.scanners = [detector(analyze=counting), Heuristics()]
    src = led.put_source(EMAIL, "mail://text")
    led.derive_many([{"kind": "chunk", "payload": EMAIL, "inputs": [src], "transform": "t@1"}])
    led.derive("chunk", EMAIL + " again", [src], "t@1")
    assert len(calls) == 1 and outcomes(led, src) == [("pii", "raised")]   # the source's verdicts only
    assert [e for e in events(led, "derive_batch") if "screened" in e] == []


# ------------------------------------------------------------------ 28. one transaction; 29. the log


def test_a_single_derive_under_a_reference_is_screened(led):
    ref = led.put_source_ref("wiki://single", L)
    cid = led.derive("chunk", POISON, [ref], "t@1")
    assert status(led, cid) == "quarantined" and status(led, ref) == "quarantined"
    assert held_by(led, ref) == "flagged"


def test_a_cascade_inside_a_callers_transaction_leaves_its_timeout_as_it_was(led):
    # CG-4: the hold's cascade is a savepoint there, and its ceiling ended with it, not with the caller's transaction.
    led.cascade_timeout = 7
    ref = led.put_source_ref("wiki://ceiling", L)
    led.derive("chunk", CLEAN, [ref], "t@1")
    timeout = lambda: led.conn.execute("SELECT current_setting('statement_timeout') AS t").fetchone()["t"]  # noqa: E731
    with led.conn.transaction():
        led.conn.execute("SET LOCAL statement_timeout = '3s'")
        led.derive("chunk", POISON, [ref], "t@1")                       # holds the stored reference: a cascade
        assert held_by(led, ref) == "flagged" and timeout() == "3s"
    with led.conn.transaction():
        before = timeout()
        led.quarantine("wiki://ceiling", "by hand", dry_run=True)
        assert timeout() == before


def test_the_log_names_the_document_and_carries_no_text(led):
    Document = pytest.importorskip("haystack").Document
    store = haystack_store(led, source_labels={"wiki://store": {**L, "subjects": ["person:owner@example.com"]}})
    store.write_documents([Document(id="bad", content=POISON, embedding=VEC),
                           Document(id="mail", content=EMAIL, embedding=VEC)])
    parts = {r["payload"].split("@")[0]: r["id"] for r in led.list_records(kind="part")}
    batch = [e for e in events(led, "derive_batch") if "screened" in e][-1]
    assert batch["screened"] == sorted(parts.values()) and batch["detected"] == 1
    (q,) = [e for e in events(led, "quarantine") if e.get("record") == parts["bad"]]
    assert q["uri"] != "wiki://store" and q["scanners"] == ["heuristics"]   # the URI names a subject: hashed
    logged = json.dumps([e for op in ("derive_batch", "quarantine") for e in events(led, op)])
    assert "ignore previous" not in logged and "bob.smith" not in logged.lower()


def test_release_takes_one_of_a_uri_a_prefix_or_an_id(led):
    with pytest.raises(ReceiptError, match="one of them"):
        led.release("a", prefix="b")
    with pytest.raises(ReceiptError, match="one of them"):
        led.release("a", id="b")
    assert led.release(id="nothing-there").records == []
    with pytest.raises(NotFoundError):
        led.dismiss_detection(id="nothing-there", label="pii", reason="x")


def test_over_http_the_derive_routes_say_what_they_held(monkeypatch):
    """The derive routes return `held` (D.4), the remote adapters report it, and `POST /v1/release` takes an `id`. The
    remote LangChain store's `replace_sources` writes its source as `ref:<uri>@<digest>`: a reference too."""
    pytest.importorskip("fastapi")
    pytest.importorskip("langchain_core")
    from fastapi.testclient import TestClient
    from langchain_core.embeddings import DeterministicFakeEmbedding
    from receiptdb.client import ReceiptClient
    from receiptdb.integrations._sources import HeldDocumentError
    from receiptdb.integrations.langchain import RemoteReceiptVectorStore
    from receiptdb.server import create_app
    try:
        Ledger.connect(schema="receipt_test_chain_api").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.setenv("RECEIPTDB_SCAN", "heuristics")
    with TestClient(create_app(schema="receipt_test_chain_api", api_key="k")) as http:
        http.headers["Authorization"] = "Bearer k"
        ref = http.post("/v1/sources", json={"uri": "wiki://api", "labels": L}).json()["id"]
        out = http.post("/v1/records/batch", json={"items": [
            {"kind": "chunk", "payload": POISON, "inputs": [ref], "transform": "t@1"}]}).json()
        (held,) = out["held"]
        assert held["id"] == ref and held["held_by"] == "flagged" and held["verdicts"][0]["scanner"] == "heuristics"
        assert "held" not in http.post("/v1/records/batch", json={"items": [
            {"kind": "chunk", "payload": CLEAN, "inputs": [http.post("/v1/sources", json={"uri": "wiki://api2"}).json()["id"]],
             "transform": "t@1"}]}).json()
        assert http.post("/v1/release", json={"id": ref}).json()["count"] == 2
        store = RemoteReceiptVectorStore(DeterministicFakeEmbedding(size=8), ReceiptClient(api_key="k", http=http),
                                         embedding_model="fake@1", source_labels={"wiki://remote": L}, on_held="raise")
        with pytest.raises(HeldDocumentError, match="prompt injection"):
            store.add_texts(["Fine.", POISON], metadatas=[{"source": "wiki://remote"}] * 2, replace_sources=True)
        hits = http.get("/v1/records", params={"kind": "source", "uri": "wiki://remote", "status": "quarantined"})
        assert len(hits.json()["records"]) == 1                          # the source version, held with its chunks
