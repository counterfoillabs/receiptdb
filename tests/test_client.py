"""The Python HTTP client against the real API app (in-process)."""

import time
from datetime import datetime, timezone

import psycopg
import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from receiptdb import HashEmbedder, Ledger  # noqa: E402
from receiptdb.client import ApiError, ReceiptClient  # noqa: E402
from receiptdb.server import create_app  # noqa: E402

EMB = HashEmbedder()


@pytest.fixture
def rdb():
    try:
        Ledger.connect(schema="receipt_test_pyclient").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    with TestClient(create_app(schema="receipt_test_pyclient", api_key="k")) as http:
        yield ReceiptClient(api_key="k", http=http)


def test_round_trip(rdb):
    src = rdb.put_source("wiki://policy", "Monitors up to $300.", {"trust": "verified", "license": "internal", "subjects": ["person:x"]})
    [chunk] = rdb.derive_many([{"kind": "chunk", "payload": "Monitors up to $300.", "inputs": [src], "transform": "split@1"}])
    rdb.put_embeddings(EMB.model, [(chunk, EMB.embed("Monitors up to $300."))])
    hits = rdb.search(EMB.embed("monitor"), EMB.model, policy={"min_trust": "verified"})
    assert hits[0]["id"] == chunk and hits[0]["labels"]["origins"] == ["wiki://policy"]
    answer = rdb.record_answer("monitor?", "$300", [chunk], "agent@1", asked_by="alice")
    assert rdb.retract(uri="wiki://policy", reason="preview", dry_run=True)["by_kind"]["answer"] == 1
    assert rdb.audit_answers(source="wiki://policy")[0]["asked_by"] == "alice"
    assert "wiki://policy" in rdb.explain(answer)
    assert rdb.erase(subject="person:x", reason="GDPR")["counts"]["answer"] == 1


def test_errors(rdb):
    with pytest.raises(ApiError) as e:
        rdb.get("missing")
    assert e.value.status == 404
    src = rdb.put_source("u://bad", "bad")
    rdb.retract(uri="u://bad", reason="withdrawn")
    with pytest.raises(ApiError) as e:
        rdb.derive("chunk", "x", [src], "t@1")
    assert e.value.status == 409 and e.value.code == "TaintedInputError"
    with pytest.raises(ApiError) as e:
        ReceiptClient(api_key="wrong", http=rdb.http.__class__(rdb.http.app, base_url="http://testserver")).status()
    assert e.value.status == 401


def test_legal_holds(rdb):
    src = rdb.put_source("hr://dana", "Dana's HR note", {"subjects": ["person:dana"]})
    hold = rdb.place_hold("Doe v. Acme", uri="hr://dana", reason="litigation hold", placed_by="legal")
    assert hold["records"] == 1 and hold["placed_by"] == "legal"
    cert = rdb.erase(subject="person:dana", reason="GDPR")
    assert cert["counts"] == {} and cert["held"][0]["id"] == src
    assert cert["held"][0]["holds"][0]["matter"] == "Doe v. Acme"
    assert [h["id"] for h in rdb.holds(matter="Doe v. Acme")] == [hold["id"]]
    released = rdb.release_hold(hold["id"], "settled")  # completes the erasure it held back (ADR-0018)
    assert released["released_at"] and [c["counts"] for c in released["completed_erasures"]] == [{"source": 1}]
    assert rdb.holds() == [] and len(rdb.holds(include_released=True)) == 1
    assert rdb.erase(subject="person:dana", reason="GDPR")["counts"] == {}
    with pytest.raises(ApiError) as e:
        rdb.release_hold(hold["id"], "again")
    assert e.value.status == 400


def test_approved_answers(rdb):
    src = rdb.put_source("wiki://faq", "Monitors up to $300.", {"trust": "verified", "license": "internal"})
    [chunk] = rdb.derive_many([{"kind": "chunk", "payload": "Monitors up to $300.", "inputs": [src], "transform": "split@1"}])
    q = "monitor limit?"
    cached = rdb.cache_store(q, "$300", [chunk], "agent@1", EMB.embed(q), EMB.model)
    assert rdb.cache_lookup(q, EMB.embed(q), EMB.model, approved_only=True) is None
    approval = rdb.approve_answer(cached, "compliance", note="FAQ 1")
    hit = rdb.cache_lookup(q, EMB.embed(q), EMB.model, approved_only=True)
    assert hit["cached_answer_id"] == cached and hit["approval"] == approval
    rdb.retract(uri="wiki://faq", reason="replaced")
    assert rdb.approvals() == [] and rdb.approvals(lapsed=True)[0]["lapsed_because"] == "replaced"


def test_replay_and_history(rdb):
    src = rdb.put_source("wiki://notice", "Notice is 90 days.", {"trust": "verified", "license": "internal"})
    [chunk] = rdb.derive_many([{"kind": "chunk", "payload": "Notice is 90 days.", "inputs": [src], "transform": "split@1"}])
    rdb.put_embeddings(EMB.model, [(chunk, EMB.embed("Notice is 90 days."))])
    time.sleep(0.05)  # t1 comes from this machine's clock and the database's can differ by a few ms
    t1 = datetime.now(timezone.utc).isoformat()
    time.sleep(0.05)
    rdb.retract(uri="wiki://notice", reason="withdrawn")
    q = EMB.embed("notice")
    assert rdb.search(q, EMB.model) == []
    assert [h["id"] for h in rdb.search(q, EMB.model, policy={"as_of": t1, "point_in_time": True})] == [chunk]
    assert [(h["from"], h["to"]) for h in rdb.history(chunk)] == [("active", "retracted")]


def test_iter_records_follows_next_after_not_the_page_length():
    """BQ-2: a page the live recheck at the source shortened (Enterprise) isn't the last; `next_after` null is."""
    import httpx
    pages = {None: (["a"], "a"), "a": (["b", "c"], "c"), "c": ([], None)}
    asked = []

    def handler(request):
        after = request.url.params.get("after")
        asked.append(after)
        ids, nxt = pages[after]
        return httpx.Response(200, json={"records": [{"id": i} for i in ids], "next_after": nxt})
    rdb = ReceiptClient(http=httpx.Client(transport=httpx.MockTransport(handler), base_url="http://x"))
    assert [r["id"] for r in rdb.iter_records(page=2)] == ["a", "b", "c"] and asked == [None, "a", "c"]
    assert rdb.list_records_page(limit=2)["next_after"] == "a" and rdb.list_records(limit=2) == [{"id": "a"}]


def test_the_pii_routes_bodies():
    """CH-5: one surface per route in both clients: `since` on the candidates, `prefix` and `everywhere` on a dismissal."""
    import json

    import httpx
    calls = []

    def handler(request):
        calls.append((request.method, str(request.url), json.loads(request.content) if request.content else None))
        return httpx.Response(200, json={"candidates": []})
    rdb = ReceiptClient(http=httpx.Client(transport=httpx.MockTransport(handler), base_url="http://x"))
    rdb.subject_candidates(since="2026-10-06")
    rdb.dismiss_detection(prefix="mail://", subject="person:a@example.com", reason="a role address")
    rdb.dismiss_detection(subject="person:a@example.com", everywhere=True, reason="a role address")
    assert calls == [
        ("GET", "http://x/v1/pii/candidates?status=proposed&limit=500&records=100&since=2026-10-06", None),
        ("POST", "http://x/v1/pii/dismiss", {"reason": "a role address", "prefix": "mail://",
                                              "subject": "person:a@example.com"}),
        ("POST", "http://x/v1/pii/dismiss", {"reason": "a role address", "subject": "person:a@example.com",
                                              "everywhere": True})]


def test_an_id_is_one_path_segment():
    """GB-3: every ID a method puts in a path is percent-encoded whole, `/`, `?` and `#` too, so `org/alice` is one
    user's segment; "" and an ID with `.` or `..` alone or between slashes (`a/../victim`: a proxy that decodes `%2F`
    before it resolves dots would send the victim's route) are refused before anything is sent."""
    import httpx
    paths = []

    def handler(request):
        paths.append(request.url.raw_path.decode())
        return httpx.Response(200, json={"results": [], "history": []})
    rdb = ReceiptClient(http=httpx.Client(transport=httpx.MockTransport(handler), base_url="http://x"))
    rdb.memory_forget("org/alice..")
    rdb.memory_all("victim?x=")
    rdb.history("x#y")
    rdb.memory_history("100%")
    assert paths == ["/v1/memory/users/org%2Falice../forget", "/v1/memory/users/victim%3Fx%3D",
                     "/v1/records/x%23y/history", "/v1/memory/100%25/history"]
    for bad in ("", ".", "..", "a/../victim", "../users/victim", "a/./b", "a/..", "a\\..\\victim"):
        with pytest.raises(ValueError):
            rdb.memory_forget(bad)
        with pytest.raises(ValueError):
            rdb.release_hold(bad, reason="r")
    assert len(paths) == 4


def test_a_principal_that_would_be_read_as_two_is_refused():
    """GB-28: the reads carry principals as one comma-separated parameter, which the server splits and trims, so a
    principal with a comma (an ID a user chose: `mallory,group:board`) was sent as two, and one with a space at an end
    as another name. The client refuses it before anything is sent; an empty list is sent, as nobody (GB-27). No server."""
    import httpx
    sent: list[str] = []

    def handler(request):
        sent.append(request.url.query.decode())
        return httpx.Response(200, json={"records": [], "results": [], "tree": "", "next_after": None})
    c = ReceiptClient(http=httpx.Client(base_url="http://rdb.test", transport=httpx.MockTransport(handler)))
    for bad in ("user:mallory,group:board", "", " group:board", "group:board ", ",", 7):
        for call in (lambda: c.list_records(principals=[bad]), lambda: c.get("abc", principals=["group:eng", bad]),
                     lambda: c.explain("abc", principals=[bad]), lambda: c.lineage("abc", principals=[bad]),
                     lambda: c.descendants("abc", principals=[bad]), lambda: c.memory_all("alice", principals=[bad]),
                     lambda: c.expiring("2030-01-01", principals=[bad])):
            with pytest.raises(ValueError, match="principal"):
                call()
    with pytest.raises(ValueError, match="list of principals"):
        c.list_records(principals="group:eng")
    assert sent == []
    c.list_records(principals=["user:alice", "group:eng"])
    c.list_records(principals=[])
    c.list_records()
    assert sent == ["limit=50&principals=user%3Aalice%2Cgroup%3Aeng", "limit=50&principals=", "limit=50"]
