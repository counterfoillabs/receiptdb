"""HTTP API against the docker Postgres. Skipped without fastapi or Postgres."""

import json

import psycopg
import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from receiptdb import HashEmbedder, Ledger  # noqa: E402
from receiptdb.server import create_app  # noqa: E402
from tests.helpers import DIRECT_DSN  # noqa: E402

EMB = HashEmbedder()
KEY = "test-key"


@pytest.fixture
def api():
    try:
        Ledger.connect(schema="receipt_test_api").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    with TestClient(create_app(schema="receipt_test_api", api_key=KEY)) as client:
        client.headers["Authorization"] = f"Bearer {KEY}"
        yield client


def test_auth_required():
    try:
        Ledger.connect(schema="receipt_test_api").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    with TestClient(create_app(schema="receipt_test_api", api_key=KEY)) as client:
        assert client.get("/health").status_code == 200
        assert client.get("/v1/status").status_code == 401
        assert client.get("/v1/status", headers={"Authorization": "Bearer wrong"}).status_code == 401


def test_the_api_docs_switch(monkeypatch):
    """Decision 89 (3), FJ-3: open by default; RECEIPTDB_API_DOCS=off removes /docs and /redoc and puts /openapi.json
    behind the key, in Community as beside Enterprise's explorer."""
    try:
        Ledger.connect(schema="receipt_test_api").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_API_DOCS", raising=False)
    with TestClient(create_app(schema="receipt_test_api", api_key=KEY)) as client:
        assert [client.get(p).status_code for p in ("/docs", "/redoc", "/openapi.json")] == [200, 200, 200]
    monkeypatch.setenv("RECEIPTDB_API_DOCS", "off")
    with TestClient(create_app(schema="receipt_test_api", api_key=KEY)) as client:
        assert [client.get(p).status_code for p in ("/docs", "/redoc", "/docs/oauth2-redirect")] == [404, 404, 404]
        assert client.get("/openapi.json").status_code == 401
        doc = client.get("/openapi.json", headers={"Authorization": f"Bearer {KEY}"}).json()
        assert "/v1/status" in doc["paths"]


def test_end_to_end_over_http(api):
    old = api.post("/v1/sources", json={"uri": "wiki://policy-2024", "text": "Monitors up to $300.",
                                        "labels": {"trust": "verified", "license": "internal"}}).json()["id"]
    partner = api.post("/v1/sources", json={"uri": "partner://bench", "labels": {"trust": "medium", "license": "cc-by-nc"}}).json()["id"]
    ids = api.post("/v1/records/batch", json={"items": [
        {"kind": "chunk", "payload": "Monitors up to $300.", "inputs": [old], "transform": "split@1"},
        {"kind": "chunk", "payload": "Throughput 940 Mbps.", "inputs": [partner], "transform": "split@1"},
    ]}).json()["ids"]
    r = api.post("/v1/embeddings", json={"model": EMB.model, "items": [
        {"record_id": ids[0], "vector": EMB.embed("Monitors up to $300.")},
        {"record_id": ids[1], "vector": EMB.embed("Throughput 940 Mbps.")},
    ]})
    assert r.status_code == 200

    q = {"vector": EMB.embed("monitor"), "model": EMB.model, "k": 5}
    assert len(api.post("/v1/search", json=q).json()["hits"]) == 2
    commercial = api.post("/v1/search", json={**q, "policy": {"commercial_use": True}}).json()["hits"]
    assert [h["labels"]["origins"] for h in commercial] == [["wiki://policy-2024"]]

    answer = api.post("/v1/answers", json={"question": "monitor?", "answer": "$300", "inputs": [ids[0]],
                                           "transform": "agent:ts@1", "asked_by": "alice"}).json()["id"]
    dry = api.post("/v1/retract", json={"uri": "wiki://policy-2024", "reason": "superseded", "dry_run": True}).json()
    assert dry["by_kind"] == {"source": 1, "chunk": 1, "embedding": 1, "answer": 1} and not dry["committed"]
    assert api.post("/v1/retract", json={"uri": "wiki://policy-2024", "reason": "superseded"}).json()["committed"]
    assert api.get(f"/v1/records/{answer}").json()["status"] == "retracted"
    assert "wiki://policy-2024" in api.get(f"/v1/records/{answer}/explain").json()["tree"]


def test_the_audit_listing_keeps_an_erased_answer_as_a_tombstone(api):
    """An erased answer stays in `GET /v1/audit/answers`, unfiltered, as a tombstone: its ID, time, status and lineage
    IDs, its content null; the response model types it (the contract hook validates the body; checked here too)."""
    from receiptdb import responses as R

    def answer(uri, question):
        src = api.post("/v1/sources", json={"uri": uri, "text": "Monitors up to $300.",
                                            "labels": {"trust": "verified", "license": "internal"}}).json()["id"]
        [chunk] = api.post("/v1/records/batch", json={"items": [
            {"kind": "chunk", "payload": "Monitors up to $300.", "inputs": [src], "transform": "split@1"}]}).json()["ids"]
        return src, chunk, api.post("/v1/answers", json={"question": question, "answer": "$300", "inputs": [chunk],
                                                         "transform": "agent:ts@1", "asked_by": "alice"}).json()["id"]

    _, _, kept = answer("wiki://kept", "monitor?")
    src, chunk, gone = answer("wiki://gone", "budget?")
    assert api.post("/v1/erase", json={"uri": "wiki://gone", "reason": "subject request"}).status_code == 200
    r = api.get("/v1/audit/answers")
    assert r.status_code == 200
    listed = {a["answer_id"]: a for a in R.AuditAnswersOut.model_validate_json(r.content, strict=True).model_dump()["answers"]}
    assert set(listed) == {kept, gone}  # completeness: the tombstone isn't skipped
    tomb = listed[gone]
    assert tomb["status"] == "erased" and tomb["answered_at"] and tomb["status_changed_at"]
    assert (tomb["question"], tomb["answer"], tomb["asked_by"]) == (None, None, None)
    assert [s["id"] for s in tomb["sources"]] == [src] and [i["id"] for i in tomb["inputs"]] == [chunk]
    assert listed[kept]["question"] == "monitor?"


def test_an_impact_carries_the_seconds_the_server_measured(api):
    """M6-26 gap 1: the operation's time, as the metrics have it, in the response of a supersede, a quarantine, a
    release and a retract (a dry run's too)."""
    L = {"trust": "verified", "license": "internal"}
    v3 = api.post("/v1/sources", json={"uri": "hr://policy", "text": "two days", "labels": L, "version_tag": "3"}).json()["id"]
    api.post("/v1/records/batch", json={"items": [{"kind": "chunk", "payload": "two days", "inputs": [v3],
                                                   "transform": "split@1"}]})
    v4 = api.post("/v1/sources", json={"uri": "hr://policy", "text": "three days", "labels": L, "version_tag": "4"}).json()["id"]
    sup = api.post("/v1/supersede", json={"uri": "hr://policy", "current": v4, "reason": "version 4"}).json()
    assert sup["by_kind"] == {"source": 1, "chunk": 1} and sup["seconds"] > 0
    held = api.post("/v1/quarantine", json={"uri": "hr://policy", "reason": "review"}).json()
    back = api.post("/v1/release", json={"uri": "hr://policy", "note": "reviewed"}).json()
    assert held["count"] == back["count"] == 1 and held["seconds"] > 0 and back["seconds"] > 0
    dry = api.post("/v1/retract", json={"uri": "hr://policy", "reason": "withdrawn", "dry_run": True}).json()
    gone = api.post("/v1/retract", json={"uri": "hr://policy", "reason": "withdrawn"}).json()
    assert not dry["committed"] and gone["committed"] and dry["seconds"] > 0 and gone["seconds"] > 0
    # a read, not an operation: nothing measured, and it says so
    assert api.get("/v1/expiring", params={"before": "2099-01-01T00:00:00Z"}).json()["seconds"] is None


def test_unknown_provenance_over_http(api):
    unsaid = api.post("/v1/sources", json={"uri": "wiki://unsaid", "text": "Monitors up to $300.",
                                           "labels": {"trust": "verified", "license": "internal"}}).json()["id"]
    known = api.post("/v1/sources", json={"uri": "wiki://known", "text": "Monitors up to $400.",
                                          "labels": {"trust": "verified", "license": "internal",
                                                     "unknown_provenance": False}}).json()["id"]
    ids = api.post("/v1/records/batch", json={"items": [
        {"kind": "chunk", "payload": "Monitors up to $300.", "inputs": [unsaid], "transform": "split@1"},
        {"kind": "chunk", "payload": "Monitors up to $400.", "inputs": [known], "transform": "split@1"},
    ]}).json()["ids"]
    api.post("/v1/embeddings", json={"model": EMB.model, "items": [
        {"record_id": i, "vector": EMB.embed("monitor")} for i in ids]})
    q = {"vector": EMB.embed("monitor"), "model": EMB.model, "k": 5}
    shown = {h["labels"]["origins"][0]: h["labels"]["unknown_provenance"] for h in api.post("/v1/search", json=q).json()["hits"]}
    assert shown == {"wiki://unsaid": True, "wiki://known": False}
    strict = api.post("/v1/search", json={**q, "policy": {"allow_unknown_provenance": False}}).json()["hits"]
    assert [h["labels"]["origins"] for h in strict] == [["wiki://known"]]
    assert api.get(f"/v1/records/{unsaid}").json()["labels"]["unknown_provenance"] is True
    listed = lambda flag: {r["uri"] for r in api.get("/v1/records", params={"kind": "source", "unknown_provenance": flag}).json()["records"]}  # noqa: E731
    assert listed("true") == {"wiki://unsaid"} and listed("false") == {"wiki://known"}  # the explorer's filter (M3-13)


def test_whoami_for_the_api_key_and_an_open_server(api):
    """M3-13: the explorer shows a screen only to a scope that may use it; the deployment's key has every scope."""
    me = api.get("/v1/whoami").json()
    assert me["scopes"] == ["admin", "audit", "read", "write"] and me["deployment"] and me["tenant"] is None
    assert me["features"] == []  # Community: no licence
    assert api.get("/v1/whoami", headers={"Authorization": "Bearer wrong"}).status_code == 401


def test_errors_map_to_http_statuses(api):
    src = api.post("/v1/sources", json={"uri": "u://1", "text": "x", "labels": {"trust": "low", "license": "public"}}).json()["id"]
    assert api.get("/v1/records/doesnotexist").status_code == 404
    assert api.post("/v1/sources", json={"uri": "u://2", "text": "y", "labels": {"trust": "bogus"}}).status_code == 422
    api.post("/v1/retract", json={"uri": "u://1", "reason": "bad"})
    r = api.post("/v1/records", json={"kind": "chunk", "payload": "x", "inputs": [src], "transform": "t@1"})
    assert r.status_code == 409 and r.json()["error"] == "TaintedInputError"
    (chunk,) = api.post("/v1/records/batch", json={"items": [{"kind": "chunk", "payload": "a", "inputs": [
        api.post("/v1/sources", json={"uri": "u://3", "text": "z"}).json()["id"]], "transform": "t@1"}]}).json()["ids"]
    api.post("/v1/embeddings", json={"model": EMB.model, "items": [{"record_id": chunk, "vector": EMB.embed("a")}]})
    r = api.post("/v1/search", json={"vector": [0.1] * 8, "model": "other@1"})
    assert r.status_code == 409 and r.json()["error"] == "ModelMismatchError"


def test_access_control_over_http(api):
    eng = api.post("/v1/sources", json={"uri": "wiki://eng", "text": "eng doc",
                                        "labels": {"trust": "verified", "license": "internal", "readers": ["group:eng"]}}).json()["id"]
    (chunk,) = api.post("/v1/records/batch", json={"items": [
        {"kind": "chunk", "payload": "secret roadmap", "inputs": [eng], "transform": "split@1"}]}).json()["ids"]
    api.post("/v1/embeddings", json={"model": EMB.model, "items": [{"record_id": chunk, "vector": EMB.embed("secret roadmap")}]})
    q = {"vector": EMB.embed("roadmap"), "model": EMB.model, "k": 5}
    assert api.post("/v1/search", json=q).json()["hits"] == []
    hits = api.post("/v1/search", json={**q, "policy": {"principals": ["user:erin", "group:eng"]}}).json()["hits"]
    assert [h["labels"]["readers"] for h in hits] == [[["group:eng"]]]
    impact = api.post("/v1/relabel", json={"uri": "wiki://eng", "labels": {"readers": ["group:leads"]}, "reason": "tightened"}).json()
    assert impact["by_kind"] == {"source": 1, "chunk": 1, "embedding": 1}
    assert api.post("/v1/search", json={**q, "policy": {"principals": ["group:eng"]}}).json()["hits"] == []
    # Every source under a prefix in one cascade (AY-13); a URI and a prefix together, or neither, is a 422.
    impact = api.post("/v1/relabel", json={"prefix": "wiki://", "labels": {"readers": ["group:eng"]},
                                           "reason": "reopened"}).json()
    assert impact["by_kind"] == {"source": 1, "chunk": 1, "embedding": 1}
    for body in ({"uri": "wiki://eng", "prefix": "wiki://"}, {}):
        assert api.post("/v1/relabel", json={**body, "labels": {}, "reason": "x"}).status_code == 422


def test_validity_over_http(api):
    from datetime import datetime, timedelta, timezone
    # The end and the later instant follow the clock: a fixed `valid_to` of 2030-01-01 would hide the chunk from the
    # search at now() from that date on.
    end = (datetime.now(timezone.utc) + timedelta(days=3 * 365)).replace(microsecond=0)
    after = (end + timedelta(days=365)).isoformat().replace("+00:00", "Z")
    src = api.post("/v1/sources", json={"uri": "wiki://promo", "text": "promo",
                                        "labels": {"trust": "verified", "license": "internal",
                                                   "valid_to": end.isoformat().replace("+00:00", "Z")}}).json()["id"]
    (chunk,) = api.post("/v1/records/batch", json={"items": [
        {"kind": "chunk", "payload": "promo on monitors", "inputs": [src], "transform": "split@1"}]}).json()["ids"]
    api.post("/v1/embeddings", json={"model": EMB.model, "items": [{"record_id": chunk, "vector": EMB.embed("promo on monitors")}]})
    q = {"vector": EMB.embed("monitors"), "model": EMB.model, "k": 5}
    hits = api.post("/v1/search", json=q).json()["hits"]
    assert hits[0]["labels"]["valid_to"].startswith(end.strftime("%Y-%m-%dT%H:%M:%S"))
    assert api.post("/v1/search", json={**q, "policy": {"as_of": after}}).json()["hits"] == []
    assert api.get("/v1/expiring", params={"before": after}).json()["by_kind"]["chunk"] == 1


def test_quarantine_over_http(api):
    src = api.post("/v1/sources", json={"uri": "wiki://doc", "text": "normal doc", "labels": {"trust": "verified", "license": "internal"}}).json()
    assert src["status"] == "active"
    (chunk,) = api.post("/v1/records/batch", json={"items": [{"kind": "chunk", "payload": "doc text", "inputs": [src["id"]], "transform": "t@1"}]}).json()["ids"]
    assert api.post("/v1/quarantine", json={"uri": "wiki://doc", "reason": "user report"}).json()["by_kind"] == {"source": 1, "chunk": 1}
    assert api.get(f"/v1/records/{chunk}").json()["status"] == "quarantined"
    assert api.post("/v1/release", json={"uri": "wiki://doc"}).json()["by_kind"] == {"source": 1, "chunk": 1}


def test_release_by_prefix_and_outcome_over_http(api):
    """M3-33: `POST /v1/release` takes a prefix and a scanner's outcome as `receipt release` does."""
    for i in (1, 2):
        api.post("/v1/sources", json={"uri": f"wiki://held/{i}", "text": f"doc {i}", "labels": {"trust": "verified", "license": "internal"}})
        api.post("/v1/quarantine", json={"uri": f"wiki://held/{i}", "reason": "review"})
    assert api.post("/v1/release", json={"prefix": "wiki://held/", "outcome": "error"}).json()["count"] == 0  # by hand: no outcome
    assert api.post("/v1/release", json={"prefix": "wiki://held/", "note": "reviewed"}).json()["by_kind"] == {"source": 2}
    for bad in ({}, {"uri": "wiki://held/1", "prefix": "wiki://"}, {"outcome": "passed"}, {"prefix": ""}):
        assert api.post("/v1/release", json=bad).status_code == 422, bad


def test_memory_endpoints():
    from tests.test_memory import ScriptedModel
    try:
        Ledger.connect(schema="receipt_test_api_mem").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    model = ScriptedModel()
    app = create_app(schema="receipt_test_api_mem", api_key="", embedder=EMB, memory_model=model)
    with TestClient(app) as api:
        (veg,) = api.post("/v1/memory/add", json={"messages": "Alice is vegetarian",
                                                  "user_id": "alice"}).json()["results"]
        model.script["Alice is pescatarian"] = ("UPDATE", "Alice is vegetarian")
        (upd,) = api.post("/v1/memory/add", json={"messages": "Alice is pescatarian", "user_id": "alice"}).json()["results"]
        assert upd["event"] == "UPDATE" and upd["previous"] == veg["id"]
        hits = api.post("/v1/memory/search", json={"query": "diet", "user_id": "alice"}).json()["results"]
        assert [h["memory"] for h in hits] == ["Alice is pescatarian"]
        assert [h["status"] for h in api.get(f"/v1/memory/{upd['id']}/history").json()["history"]] == ["superseded", "active"]
        cert = api.post("/v1/memory/users/alice/forget").json()
        assert cert["counts"]["memory"] == 2 and api.get("/v1/memory/users/alice").json()["results"] == []


def test_a_memory_user_whose_id_has_a_slash_is_listed_deleted_and_forgotten_by_the_user_routes():
    """GB-13: `memory/add` takes any user ID, `org/alice` too; a client sends it in the path as `org%2Falice`, which the
    server decodes before it routes, and each user route takes the whole ID up to its own suffix. A user named after a
    route's suffix stays that user; an empty ID is no user. The routes keep their templates for scopes and logs."""
    from tests.test_memory import ScriptedModel
    try:
        Ledger.connect(schema="receipt_test_api_mem").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    app = create_app(schema="receipt_test_api_mem", api_key="", embedder=EMB, memory_model=ScriptedModel())
    paths = {r.path for r in app.routes if getattr(r, "path", "").startswith("/v1/memory/users")}
    assert paths == {"/v1/memory/users/{user_id}", "/v1/memory/users/{user_id}/delete", "/v1/memory/users/{user_id}/forget"}
    with TestClient(app) as api:
        for user, text in (("org/alice", "Alice is vegetarian"), ("alice", "Alice likes tea"),
                           ("x/forget", "X likes jazz"), ("x", "X likes rock")):
            assert api.post("/v1/memory/add", json={"messages": text, "user_id": user}).status_code == 200
        mine = lambda u: [m["memory"] for m in api.get(f"/v1/memory/users/{u}").json()["results"]]  # noqa: E731
        assert mine("org%2Falice") == mine("org/alice") == ["Alice is vegetarian"] and mine("alice") == ["Alice likes tea"]
        assert mine("x%2Fforget") == ["X likes jazz"] and mine("x") == ["X likes rock"]
        assert api.post("/v1/memory/users/x%2Fforget/delete").json()["changed"]
        assert mine("x%2Fforget") == [] and mine("x") == ["X likes rock"]
        cert = api.post("/v1/memory/users/org%2Falice/forget").json()
        assert cert["counts"]["memory"] == 1 and mine("org%2Falice") == [] and mine("alice") == ["Alice likes tea"]
        for method, path in (("GET", "/v1/memory/users/"), ("POST", "/v1/memory/users//forget"),
                             ("POST", "/v1/memory/users//delete")):
            assert api.request(method, path).status_code == 404, path
        # A line break is text too: `x%0A` is its own user, never read as `x` (the converter's `.*` and `$` did), and
        # an ID with one inside reaches its routes.
        for user, text in (("x\n", "Line likes folk"), ("y\nz", "Break likes blues")):
            assert api.post("/v1/memory/add", json={"messages": text, "user_id": user}).status_code == 200
        assert mine("x%0A") == ["Line likes folk"] and mine("x") == ["X likes rock"] and mine("y%0Az") == ["Break likes blues"]
        assert api.post("/v1/memory/users/y%0Az/delete").json()["changed"] and mine("y%0Az") == []
        assert api.post("/v1/memory/users/x%0A/forget").json()["counts"]["memory"] == 1
        assert mine("x%0A") == [] and mine("x") == ["X likes rock"]
        assert api.post("/v1/memory/users/x/forget%0A").status_code in (404, 405) and mine("x") == ["X likes rock"]


def test_memory_endpoints_disabled_without_config(api):
    assert api.post("/v1/memory/search", json={"query": "x", "user_id": "u"}).status_code == 501


def test_an_embedder_alone_calls_no_model(monkeypatch, caplog):
    """RECEIPTDB_EMBED_MODEL gives /mcp and search; memory needs RECEIPTDB_MEMORY_MODEL, so nothing reaches a
    hosted model without being named (roadmap M1-14; before, the embedder switched on RECEIPTDB_MODEL)."""
    from receiptdb import llm
    from receiptdb.server import create_app

    def never(*a, **k):
        raise AssertionError("a model was constructed without RECEIPTDB_MEMORY_MODEL")

    monkeypatch.setenv("RECEIPTDB_EMBED_MODEL", "hash")
    monkeypatch.delenv("RECEIPTDB_MEMORY_MODEL", raising=False)
    monkeypatch.setattr(llm, "chat_from_spec", never)
    with caplog.at_level("INFO", logger="receiptdb.server"):
        app = create_app(schema="receipt_test_api", api_key="k")
        with TestClient(app) as c:
            assert c.post("/v1/memory/search", headers={"Authorization": "Bearer k"},
                          json={"query": "x", "user_id": "u"}).status_code == 501
    assert any(r.path == "/mcp" for r in app.routes if hasattr(r, "path"))
    assert any("RECEIPTDB_MEMORY_MODEL is not set" in r.message for r in caplog.records)


def test_the_server_starts_without_the_memory_models_sdk(monkeypatch, caplog):
    """RECEIPTDB_EMBED_MODEL set, the model's SDK absent (CI installs no provider): the server starts, search
    works, and the memory endpoints say why they're off (M1-28 made the model eager; found in CI 2026-09-30)."""
    from receiptdb import llm
    from receiptdb.server import create_app

    def no_sdk(*a, **k):
        raise llm.ModelError("the Anthropic provider needs the SDK: pip install 'receiptdb[live]'")

    monkeypatch.setenv("RECEIPTDB_EMBED_MODEL", "hash")
    monkeypatch.setenv("RECEIPTDB_MEMORY_MODEL", "anthropic:claude-opus-5-5")
    monkeypatch.setattr(llm, "chat_from_spec", no_sdk)
    with caplog.at_level("WARNING", logger="receiptdb.server"):
        with TestClient(create_app(schema="receipt_test_api", api_key="k")) as c:
            assert c.get("/health").status_code == 200
            assert c.post("/v1/memory/search", headers={"Authorization": "Bearer k"},
                          json={"query": "x", "user_id": "u"}).status_code == 501
    assert any("memory endpoints off" in r.message and "SDK" in r.message for r in caplog.records)


def test_lineage_is_the_explain_tree_as_data_with_the_same_redaction():
    from receiptdb import Ledger, Policy
    led = Ledger.connect(schema="receipt_test_lineage")
    led.init_schema(reset=True)
    public = led.put_source("public text", "wiki://public", {"trust": "verified", "license": "internal"})
    secret = led.put_source("secret text", "dms://secret", {"trust": "verified", "license": "restricted",
                                                             "readers": ["group:legal"]})
    chunk = led.derive("chunk", "public passage", [public], "t@1")
    answer = led.record_answer("q?", "a", [chunk, secret], "agent@1", asked_by="dana")
    full = led.lineage(answer)
    assert full["root"] == answer and set(full["parents"][answer]) == {chunk, secret}
    assert full["parents"][chunk] == [public] and full["nodes"][answer]["question"] == "q?"
    assert full["nodes"][secret]["uri"] == "dms://secret"
    # A caller in legal sees everything; nobody else can open this answer (it inherited group:legal).
    assert not led.lineage(answer, Policy(principals=("group:legal",)))["nodes"][secret]["restricted"]
    other = led.put_source("other", "wiki://other", {"trust": "verified", "license": "internal"})
    digest = led.derive("summary", "mixed", [other, public], "d@1")
    assert all(not n["restricted"] for n in led.lineage(digest, Policy())["nodes"].values())
    led.close()


def test_a_read_as_nobody_reads_what_everyone_may_not_everything(api):
    """GB-27: a read that says whom it reads as (`principals`, `user`) and names someone with no principals (`principals=`
    empty: a user in no group) got no policy at all, which for the deployment's key is everything. It reads what
    everyone may read, on every non-search read, as a search with no principals does; a request with neither parameter
    is still the key's own. The Python client sends an empty list as the empty parameter."""
    from receiptdb.client import ApiError, ReceiptClient
    c = ReceiptClient(api_key=KEY, http=api)
    board = c.put_source("hr://board", text="The board is selling the company.",
                         labels={"trust": "verified", "license": "internal", "readers": ["group:board"]})
    guide = c.put_source("wiki://guide", text="The office opens at eight.", labels={"trust": "verified", "license": "internal"})
    minutes = c.derive("summary", "A sale is planned.", [board], "sum@1")

    def listed(**params) -> set[str]:
        r = api.get("/v1/records", params=params)
        assert r.status_code == 200, r.text
        return {x["id"] for x in r.json()["records"]}
    assert listed() == {board, guide, minutes}  # the key's own read: nobody named
    assert listed(principals="group:board") == {board, guide, minutes}
    for nobody in ("", " ", ",", " , ,"):
        assert listed(principals=nobody) == {guide}, repr(nobody)
        for path in ("", "/explain", "/lineage", "/history", "/verdicts", "/descendants"):
            assert api.get(f"/v1/records/{board}{path}", params={"principals": nobody}).status_code == 404, (path, nobody)
            assert api.get(f"/v1/records/{guide}{path}", params={"principals": nobody}).status_code == 200, (path, nobody)
        assert [x["id"] for x in api.get(f"/v1/records/{board}/descendants").json()["records"]] == [minutes]
    assert {r["id"] for r in c.list_records(principals=[])} == {guide}
    assert {r["id"] for r in c.list_records()} == {board, guide, minutes}
    assert c.get(guide, principals=[])["id"] == guide and c.descendants(guide, principals=[]) == []
    with pytest.raises(ApiError) as e:
        c.get(board, principals=[])
    assert e.value.status == 404
    # Without Enterprise's directory a `user` can't be resolved at all: refused, never read as the key
    assert api.get("/v1/records", params={"user": "nobody@example.com"}).status_code == 400
    assert api.get("/v1/records", params={"user": ""}).status_code == 200 and listed(user="") == {guide}


def test_a_user_the_directory_resolves_to_nothing_reads_what_everyone_may(api):
    """GB-27 with a directory (Enterprise's resolver, here a stub): an unknown or deactivated user resolves to no
    principals, and reads as nobody, not as the key."""
    board = api.post("/v1/sources", json={"uri": "hr://board", "text": "The board is selling the company.", "labels": {
        "trust": "verified", "license": "internal", "readers": ["group:board"]}}).json()["id"]
    guide = api.post("/v1/sources", json={"uri": "wiki://guide", "text": "The office opens at eight.",
                                          "labels": {"trust": "verified", "license": "internal"}}).json()["id"]
    api.app.state.principal_resolver = lambda led, user: ["group:board"] if user == "chair@example.com" else []
    try:
        def listed(user: str) -> set[str]:
            return {x["id"] for x in api.get("/v1/records", params={"user": user}).json()["records"]}
        assert listed("chair@example.com") == {board, guide}
        assert listed("left-last-week@example.com") == {guide}
        assert api.get(f"/v1/records/{board}", params={"user": "left-last-week@example.com"}).status_code == 404
    finally:
        api.app.state.principal_resolver = None


def test_a_lifecycle_body_and_a_policy_refuse_a_field_they_dont_know(api):
    """GB-31: the request models dropped fields they didn't know, and for `dry_run` (default: commit) and a search
    policy's filters (default: open) a dropped field is the dangerous value: `dryRun: true` erased for good, and
    `minTrust: "verified"` searched with no floor. Those bodies refuse an unknown field, naming it; nothing is done.
    The known fields work as before, and the other bodies still take what they are sent."""
    labels = {"trust": "verified", "license": "internal", "subjects": ["person:ana@example.com"]}
    source = api.post("/v1/sources", json={"uri": "hr://ana", "text": "Ana's file.", "labels": labels}).json()["id"]
    part = api.post("/v1/records", json={"kind": "chunk", "payload": "Ana's file.", "inputs": [source], "transform": "t@1",
                                         "meta": {"doc": "d"}}).json()["id"]
    for route, body in (("/v1/erase", {"subject": "person:ana@example.com", "reason": "asked"}),
                        ("/v1/erase", {"uri": "hr://ana", "reason": "asked"}),
                        ("/v1/retract", {"uri": "hr://ana", "reason": "asked"}),
                        ("/v1/retract", {"ids": [part], "reason": "asked"}),
                        ("/v1/quarantine", {"uri": "hr://ana", "reason": "asked"}),
                        ("/v1/supersede", {"ids": [part], "reason": "asked"}),
                        ("/v1/parts/supersede", {"doc": "d", "current": [], "reason": "asked"}),
                        ("/v1/parts/retract", {"doc": "d", "reason": "asked"})):
        for unknown in ("dryRun", "dry-run", "dryrun", "DRY_RUN"):
            r = api.post(route, json={**body, unknown: True})
            assert r.status_code == 422 and unknown in r.text, (route, unknown, r.status_code, r.text[:200])
        r = api.post(route, json={**body, "dry_run": True})
        assert r.status_code == 200 and r.json()["committed"] is False, (route, r.text[:200])
    assert {api.get(f"/v1/records/{rid}").json()["status"] for rid in (source, part)} == {"active"}
    # the one lifecycle call whose dry run is a query parameter: a misspelt one is refused too, never a run that commits
    for unknown in ("dryRun", "dry-run"):
        r = api.post(f"/v1/retention/complete?{unknown}=true")
        assert r.status_code == 422 and unknown in r.text, (unknown, r.status_code, r.text[:200])
    assert api.post("/v1/retention/complete?dry_run=true").json() == {"completed_erasures": []}
    assert api.post("/v1/retention/complete").json() == {"completed_erasures": []}
    search = {"vector": [0.1] * 8, "model": "m@1"}
    for policy in ({"minTrust": "verified"}, {"allow_pi": False}, {"destination ": "openai"}, {"bypassAcl": True}):
        r = api.post("/v1/search", json={**search, "policy": policy})
        assert r.status_code == 422 and next(iter(policy)) in r.text, (policy, r.text[:200])
        r = api.post("/v1/cache/lookup", json={"question": "q", **search, "policy": policy})
        assert r.status_code == 422, (policy, r.text[:200])
    assert api.post("/v1/search", json={**search, "policy": {"min_trust": "verified", "allow_pii": False,
                                                             "destination": "openai"}}).status_code != 422
    # the other bodies are as they were: a source with a field the server doesn't know is written
    assert api.post("/v1/sources", json={"uri": "hr://b", "text": "B.", "labels": labels, "note": "x"}).status_code == 200


def test_a_body_that_holds_a_policy_refuses_a_top_level_field_it_doesnt_know():
    """The second pass's review, left open after GB-31: the bodies that hold a search policy (`SearchIn`,
    `MemorySearchIn`, `CacheLookupIn`) dropped an unknown top-level field, so a misspelt `"Policy"` or `"filters"` was
    dropped whole and the search ran with the default policy (no trust floor, personal data allowed). Each refuses it,
    a 422 naming the field; the known fields work as before."""
    from tests.test_memory import ScriptedModel
    try:
        Ledger.connect(schema="receipt_test_api_mem").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    app = create_app(schema="receipt_test_api_mem", api_key="", embedder=EMB, memory_model=ScriptedModel())
    strict = {"min_trust": "verified", "allow_pii": False}
    search = {"vector": [0.1] * 8, "model": "m@1"}
    bodies = (("/v1/search", search),
              ("/v1/memory/search", {"query": "diet", "user_id": "alice"}),
              ("/v1/cache/lookup", {"question": "q", **search}))
    with TestClient(app) as api:
        for route, body in bodies:
            for unknown in ("Policy", "filters", "policies", "minTrust"):
                r = api.post(route, json={**body, unknown: strict})
                assert r.status_code == 422 and unknown in r.text, (route, unknown, r.status_code, r.text[:200])
            r = api.post(route, json={**body, "policy": strict})
            assert r.status_code == 200, (route, r.text[:200])


def test_python_client_pages_reads_as_principals_and_uses_lineage(api):
    from receiptdb.client import ReceiptClient
    c = ReceiptClient(api_key=KEY, http=api)
    src = c.put_source("wiki://legal", text="legal memo", labels={"trust": "verified", "license": "internal",
                                                                 "readers": ["group:legal"]})
    ids = c.derive_many([{"kind": "chunk", "payload": f"p{i}", "inputs": [src], "transform": "t@1"} for i in range(7)])
    # Written in one transaction: same timestamp. Paging must still see every one exactly once.
    seen = [r["id"] for r in c.iter_records(page=3, kind="chunk")]
    assert sorted(seen) == sorted(ids) and len(seen) == 7
    assert c.get(ids[0], principals=["group:legal"])["id"] == ids[0]
    with pytest.raises(Exception) as e:
        c.get(ids[0], principals=["group:eng"])
    assert getattr(e.value, "status", None) == 404
    tree = c.lineage(ids[0])
    assert ids[0] in str(tree) and src in str(tree)


def test_generic_writes_cannot_forge_answers_memories_or_approvals(api):
    """Audit F-6/F-7: kinds and metadata the answer, memory, approval and cache features rely on are
    written only through their own routes, which enforce their rules."""
    src = api.post("/v1/sources", json={"uri": "wiki://pub", "text": "handbook",
                                        "labels": {"trust": "verified", "license": "internal"}}).json()["id"]
    for kind in ("answer", "memory", "source", "embedding"):
        r = api.post("/v1/records", json={"kind": kind, "payload": "x", "inputs": [src], "transform": "t@1"})
        assert r.status_code == 422 and kind in r.json()["detail"], kind
        r = api.post("/v1/records/batch", json={"items": [{"kind": kind, "payload": "x", "inputs": [src],
                                                           "transform": "t@1"}]})
        assert r.status_code == 422, kind
    for key in ("approval", "user_id", "asked_by", "grounding", "supersedes"):
        r = api.post("/v1/records", json={"kind": "chunk", "payload": "x", "inputs": [src], "transform": "t@1",
                                          "meta": {key: "forged"}})
        assert r.status_code == 422 and key in r.json()["detail"], key
    chunk = api.post("/v1/records", json={"kind": "chunk", "payload": "x", "inputs": [src], "transform": "t@1",
                                          "meta": {"page": 3}}).json()["id"]          # ordinary metadata is fine
    r = api.post("/v1/embeddings", json={"model": "m#answer-cache", "items": [{"record_id": chunk, "vector": [1.0, 0.0]}]})
    assert r.status_code == 422


def test_client_errors_are_not_reported_as_outages(api):
    """Audit F-25: a non-ASCII Authorization header is a 401, and an index too wide for HNSW is a 422."""
    r = api.get("/v1/status", headers={"Authorization": "Bearer caf\u00e9".encode("latin-1")})
    assert r.status_code == 401
    assert api.post("/v1/ann-index", json={"model": "m", "dim": 5000}).status_code == 422


# ------------------------------------------------------- the search index (M1-24)

def wait_for_index(api, state="ready", tries=200):
    import time
    for _ in range(tries):
        ann = api.get("/v1/status").json()["ann_index"]
        if ann["state"] == state:
            return ann
        time.sleep(0.05)
    raise AssertionError(f"index never became {state}: {ann}")


def test_status_and_ready_report_the_search_index(api):
    assert api.get("/v1/status").json()["ann_index"] == {"model": None, "state": "none", "needed": False, "threshold": 5000,
                                                         "leftover": False, "building": False}
    assert api.get("/ready").json()["ann_index"]["state"] == "none"
    assert api.post("/v1/ann-index", json={}).status_code == 409                  # nothing to index yet
    src = api.post("/v1/sources", json={"uri": "u://1", "text": "x", "labels": {"trust": "verified", "license": "public"}}).json()["id"]
    chunk = api.post("/v1/records", json={"kind": "chunk", "payload": "x", "inputs": [src], "transform": "t@1"}).json()["id"]
    assert api.post("/v1/embeddings", json={"model": "m8", "items": [{"record_id": chunk, "vector": [0.1] * 8}]}).status_code == 200
    ann = api.get("/v1/status").json()["ann_index"]
    assert ann["model"] == "m8" and ann["state"] == "missing" and ann["dim"] == 8 and ann["vectors"] == 1
    assert not ann["needed"]
    r = api.post("/v1/ann-index", json={})                                       # the active model, its dimension
    assert r.status_code == 202 and (r.json()["state"], r.json()["building"]) == ("building", True)
    assert wait_for_index(api)["dim"] == 8
    assert api.get("/ready").json()["ann_index"]["state"] == "ready"
    assert api.post("/v1/ann-index", json={"model": "m8"}).status_code == 200      # already there


def test_a_rebuild_elsewhere_is_reported_until_it_ends(api):
    """A rebuild run elsewhere (`receipt index build --rebuild`, another replica) holds the build lock while the index
    serves searches: /v1/status and /ready say `ready` with `building` true, and POST /v1/ann-index answers 202 with
    the same, starting nothing; released, all three say done (200 from the route)."""
    import threading
    src = api.post("/v1/sources", json={"uri": "u://1", "text": "x", "labels": {"trust": "verified", "license": "public"}}).json()["id"]
    chunk = api.post("/v1/records", json={"kind": "chunk", "payload": "x", "inputs": [src], "transform": "t@1"}).json()["id"]
    assert api.post("/v1/embeddings", json={"model": "m8", "items": [{"record_id": chunk, "vector": [0.1] * 8}]}).status_code == 200
    led = Ledger.connect(schema="receipt_test_api")
    other = Ledger.connect(schema="receipt_test_api")
    try:
        led.create_ann_index("m8")
        assert api.get("/v1/status").json()["ann_index"]["building"] is False
        assert other.conn.execute("SELECT pg_try_advisory_lock(hashtext('receiptdb:ann'), "
                                  "hashtext(current_schema() || ':' || 'm8')) AS ok").fetchone()["ok"]
        ann = api.get("/v1/status").json()["ann_index"]
        assert (ann["state"], ann["building"], ann["leftover"]) == ("ready", True, False), ann
        ready = api.get("/ready").json()["ann_index"]
        assert (ready["state"], ready["building"]) == ("ready", True), ready
        r = api.post("/v1/ann-index", json={})
        assert r.status_code == 202 and (r.json()["state"], r.json()["building"]) == ("ready", True), r.json()
        assert not any(t.name.startswith("ann-index-") for t in threading.enumerate())  # nothing more started
        assert other.conn.execute("SELECT pg_advisory_unlock(hashtext('receiptdb:ann'), "
                                  "hashtext(current_schema() || ':' || 'm8')) AS ok").fetchone()["ok"]
        ann = api.get("/v1/status").json()["ann_index"]
        assert (ann["state"], ann["building"], ann["leftover"]) == ("ready", False, False), ann
        assert api.get("/ready").json()["ann_index"]["building"] is False
        r = api.post("/v1/ann-index", json={})
        assert r.status_code == 200 and r.json()["building"] is False, r.json()
    finally:
        other.close()
        led.close()


def test_no_index_for_a_model_with_no_vectors_or_another_dimension(api):
    """The first ZAP scan (M5-04 piece 4): each body naming a new model built an index on `vectors`, 223 in one run,
    every one on each later write; and a `dim` other than the model's made its next write fail. Both are refused
    before a build starts, and none is created."""
    import time
    src = api.post("/v1/sources", json={"uri": "u://1", "text": "x", "labels": {"trust": "verified", "license": "public"}}).json()["id"]
    chunk = api.post("/v1/records", json={"kind": "chunk", "payload": "x", "inputs": [src], "transform": "t@1"}).json()["id"]
    assert api.post("/v1/embeddings", json={"model": "m8", "items": [{"record_id": chunk, "vector": [0.1] * 8}]}).status_code == 200
    for body, detail in [({"model": "John Doe AND 1=1 -- ", "dim": 10}, "no John Doe AND 1=1 --  vectors to index yet"),
                         ({"model": "never-embedded"}, "no never-embedded vectors to index yet"),
                         ({"model": "m8", "dim": 10}, "m8 vectors have dimension 8, not 10")]:
        r = api.post("/v1/ann-index", json=body)
        assert (r.status_code, r.json()["detail"]) == (409, detail)
    time.sleep(0.2)  # a build, had one started, runs in a thread
    led = Ledger.connect(schema="receipt_test_api")
    try:
        assert led.conn.execute("SELECT count(*) AS n FROM pg_indexes WHERE schemaname = %s AND indexname LIKE 'ann\\_%%'",
                                ("receipt_test_api",)).fetchone()["n"] == 0
    finally:
        led.close()
    again = api.post("/v1/records", json={"kind": "chunk", "payload": "y", "inputs": [src], "transform": "t@1"}).json()["id"]
    assert api.post("/v1/embeddings", json={"model": "m8", "items": [{"record_id": again, "vector": [0.2] * 8}]}).status_code == 200


@pytest.mark.parametrize("setting", [None, "on"])  # unset: on by default since GH-14 (decision 122)
def test_auto_index_builds_after_an_exact_search(monkeypatch, setting):
    import receiptdb.ledger as ledger_mod
    try:
        led = Ledger.connect(schema="receipt_test_api_auto")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    src = led.put_source("corpus", "doc://corpus", {"trust": "verified", "license": "public"})
    ids = led.derive_many([{"kind": "chunk", "payload": f"item {i}", "inputs": [src], "transform": "t@1"} for i in range(60)])
    led.embed_many(ids, EMB)
    led.close()
    monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
    if setting is None:
        monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    else:
        monkeypatch.setenv("RECEIPTDB_AUTO_INDEX", setting)
    with TestClient(create_app(schema="receipt_test_api_auto", api_key=KEY)) as api:
        api.headers["Authorization"] = f"Bearer {KEY}"
        assert wait_for_index(api)["state"] == "ready"   # needed at startup: built without anyone asking
    Ledger.connect(schema="receipt_test_api_auto").drop_ann_index(EMB.model)
    with TestClient(create_app(schema="receipt_test_api_auto", api_key=KEY)) as api:
        api.headers["Authorization"] = f"Bearer {KEY}"
        monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
        r = api.post("/v1/search", json={"vector": EMB.embed("item 7"), "model": EMB.model, "mode": "vector", "k": 3})
        assert r.status_code == 200 and len(r.json()["hits"]) == 3       # an exact search: it triggers the build
        assert wait_for_index(api)["state"] == "ready"


def test_without_auto_index_the_server_warns_at_startup(monkeypatch, caplog):
    import logging

    import receiptdb.ledger as ledger_mod
    try:
        led = Ledger.connect(schema="receipt_test_api_warn")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    src = led.put_source("corpus", "doc://corpus", {"trust": "verified", "license": "public"})
    led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"item {i}", "inputs": [src], "transform": "t@1"}
                                    for i in range(20)]), EMB)
    led.close()
    monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 10)
    monkeypatch.setenv("RECEIPTDB_AUTO_INDEX", "off")  # on by default since GH-14
    with caplog.at_level(logging.WARNING, logger="receiptdb.server"):
        with TestClient(create_app(schema="receipt_test_api_warn", api_key=KEY)) as api:
            api.headers["Authorization"] = f"Bearer {KEY}"
            ann = api.get("/v1/status").json()["ann_index"]
    assert ann["state"] == "missing" and ann["needed"]
    assert any("no search index" in r.message for r in caplog.records)


def _ledger_needing_an_index(schema: str, n: int = 60) -> None:
    """A ledger of `n` embedded chunks and no index (tests patch INDEX_NEEDED_ROWS below `n` to make it needed)."""
    led = Ledger.connect(schema=schema)
    led.init_schema(reset=True)
    src = led.put_source("corpus", "doc://corpus", {"trust": "verified", "license": "public"})
    led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"item {i}", "inputs": [src], "transform": "t@1"}
                                    for i in range(n)]), EMB)
    led.close()


def _join_index_builds():
    import threading
    for thread in threading.enumerate():
        if thread.name.startswith("ann-index-"):
            thread.join(30)
            assert not thread.is_alive(), f"{thread.name} never ended"


_HELD: list = []  # every _Builds a test made: released after it, failed or not, so a held build never outlives it


@pytest.fixture(autouse=True)
def _release_held_builds():
    """A test that fails while it holds a build (`_Builds.hold` cleared) would leave the builder thread inside it,
    holding the database's build turn, and the next test's builds would queue behind it (CI's transaction leg)."""
    yield
    while _HELD:
        _HELD.pop().hold.set()
    _join_index_builds()


class _Builds:
    """Ledger.create_ann_index watched: the schemas it was called for, how many ran at once, `fail(n)` the error the
    n-th call raises (None: it builds), and `hold` cleared to keep a build inside until it is set again."""

    def __init__(self, monkeypatch, fail=None):
        import threading
        real = Ledger.create_ann_index
        self.calls: list[str] = []
        self.active = self.most = 0
        self.fail = fail
        self.entered, self.hold = threading.Event(), threading.Event()
        self.hold.set()
        _HELD.append(self)
        lock = threading.Lock()

        def create(led, *a, **k):
            with lock:
                self.calls.append(led.schema())
                self.active += 1
                self.most = max(self.most, self.active)
                n = len(self.calls)
            try:
                self.entered.set()
                assert self.hold.wait(30)
                error = self.fail(n) if self.fail else None
                if error is not None:
                    raise error
                return real(led, *a, **k)
            finally:
                with lock:
                    self.active -= 1
        monkeypatch.setattr(Ledger, "create_ann_index", create)


class _Clock:
    """The server's backoff clocks (`_clock`, `_wall`), moved by hand."""

    def __init__(self, monkeypatch):
        import receiptdb.server as server_mod
        self.now, self.wall = 1000.0, 1_800_000_000.0
        monkeypatch.setattr(server_mod, "_clock", lambda: self.now)
        monkeypatch.setattr(server_mod, "_wall", lambda: self.wall)
        monkeypatch.setattr(server_mod, "INDEX_CHECK_SECONDS", 0.0)  # the search's once-a-minute check out of the way

    def advance(self, seconds: float) -> None:
        self.now += seconds
        self.wall += seconds


def _last_failure(api, headers=None):
    return api.get("/v1/status", headers=headers).json()["ann_index"].get("last_failure")


def _interval(f) -> float:
    from datetime import datetime
    return (datetime.fromisoformat(f["retry_at"]) - datetime.fromisoformat(f["at"])).total_seconds()


def test_a_failed_automatic_build_backs_off(monkeypatch):
    """GH-14: a schema whose automatic build failed isn't tried again until its backoff has passed, doubling at each
    failure in a row; `/v1/status` shows the failure and the next try until the index is there."""
    import receiptdb.ledger as ledger_mod
    from tests.isolation import scoped
    schema = "receipt_test_api_backoff"
    try:
        _ledger_needing_an_index(schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    clock = _Clock(monkeypatch)
    builds = _Builds(monkeypatch, fail=lambda n: RuntimeError("could not resize shared memory segment") if n <= 2 else None)

    def ask():
        api.app.state.auto_index(scoped(schema), EMB.model)
        _join_index_builds()

    with TestClient(create_app(schema=schema, api_key=KEY)) as api:
        api.headers["Authorization"] = f"Bearer {KEY}"
        _join_index_builds()                                             # the startup's build, unasked: failed
        first = _last_failure(api)
        assert (first["failures"], _interval(first), first["error"]) == (1, 60.0, "could not resize shared memory segment")
        ask()
        clock.advance(59)
        ask()
        assert len(builds.calls) == 1                                    # inside the backoff: not tried
        clock.advance(2)
        ask()                                                            # after it: tried, failed again, doubled
        second = _last_failure(api)
        assert len(builds.calls) == 2 and (second["failures"], _interval(second)) == (2, 120.0), second
        clock.advance(119)
        ask()
        assert len(builds.calls) == 2
        clock.advance(2)
        ask()
        assert len(builds.calls) == 3
        assert api.get("/v1/status").json()["ann_index"]["state"] == "ready"
        assert _last_failure(api) is None                                # the index there: nothing to report


def test_the_database_going_away_and_an_explicit_build_dont_lengthen_the_backoff(monkeypatch):
    """GH-14: a build cut off by the database going away (a failover, a restart) counts no failure and waits the first
    interval; a failed POST /v1/ann-index is reported but leaves the automatic wait as it was."""
    import receiptdb.ledger as ledger_mod
    from tests.isolation import scoped
    schema = "receipt_test_api_backoff_gone"
    try:
        _ledger_needing_an_index(schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    clock = _Clock(monkeypatch)
    errors = {1: psycopg.OperationalError("server closed the connection unexpectedly"), 2: RuntimeError("no room"),
              3: RuntimeError("asked, and no room")}
    builds = _Builds(monkeypatch, fail=errors.get)
    with TestClient(create_app(schema=schema, api_key=KEY)) as api:
        api.headers["Authorization"] = f"Bearer {KEY}"
        _join_index_builds()
        gone = _last_failure(api)
        assert (gone["failures"], _interval(gone)) == (0, 60.0), gone   # the database gone: no failure counted
        clock.advance(61)
        api.app.state.auto_index(scoped(schema), EMB.model)
        _join_index_builds()
        counted = _last_failure(api)
        assert (counted["failures"], _interval(counted)) == (1, 60.0), counted
        assert api.post("/v1/ann-index", json={}).status_code == 202     # an explicit build: not held by the backoff
        _join_index_builds()
        asked = _last_failure(api)
        assert len(builds.calls) == 3 and asked["error"] == "asked, and no room"
        assert (asked["failures"], asked["retry_at"]) == (1, counted["retry_at"]), asked   # the automatic wait as it was
        clock.advance(30)
        api.app.state.auto_index(scoped(schema), EMB.model)
        _join_index_builds()
        assert len(builds.calls) == 3                                    # still inside it


def test_last_failure_clears_when_the_index_is_built_elsewhere(monkeypatch):
    """GH-14: the failure is reported until an index is there, however it got there: `receipt index build` or
    another replica builds it, and `/v1/status` (or POST /v1/ann-index answering 200) stops reporting it."""
    import receiptdb.ledger as ledger_mod
    from tests.isolation import scoped
    schema = "receipt_test_api_built_elsewhere"
    try:
        _ledger_needing_an_index(schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    _Clock(monkeypatch)
    real = Ledger.create_ann_index
    builds = _Builds(monkeypatch, fail=lambda n: RuntimeError("no room"))

    def elsewhere():
        led = Ledger.connect(schema=schema)
        try:
            real(led, EMB.model)
        finally:
            led.close()
    with TestClient(create_app(schema=schema, api_key=KEY)) as api:
        api.headers["Authorization"] = f"Bearer {KEY}"
        _join_index_builds()
        assert _last_failure(api)["failures"] == 1
        elsewhere()
        assert _last_failure(api) is None                                # the status sees it ready: cleared
        led = Ledger.connect(schema=schema)
        led.drop_ann_index(EMB.model)
        led.close()
        api.app.state.auto_index(scoped(schema), EMB.model)              # fails again
        _join_index_builds()
        assert len(builds.calls) == 2
        elsewhere()
        assert api.post("/v1/ann-index", json={}).status_code == 200     # ready: the route's answer clears it too
        assert api.app.state.index_background(scoped(schema), {"state": "missing"}, True) == {}


def test_last_failure_text_is_the_deployments(monkeypatch):
    """GH-14: the error's text can name hosts, roles and paths, so a tenant's key sees the failure, its times and its
    SQLSTATE, and only the deployment's callers its text (as with the replication summary, GA-8)."""
    from types import SimpleNamespace

    import receiptdb.ledger as ledger_mod
    from tests.isolation import scoped
    schema = "receipt_test_api_failure_text"
    try:
        _ledger_needing_an_index(schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    _Clock(monkeypatch)
    _Builds(monkeypatch, fail=lambda n: psycopg.errors.DiskFull('could not extend file "/var/lib/pg/base/1/2"'))
    app = create_app(schema=schema, api_key=KEY)
    tenant = SimpleNamespace(id="k1", tenant="acme", schema=scoped(schema), scopes=frozenset({"read"}))
    app.state.key_authenticator = lambda request, authorization: tenant
    with TestClient(app) as api:
        _join_index_builds()
        deployment = _last_failure(api, {"Authorization": f"Bearer {KEY}"})
        assert deployment["error"].startswith("could not extend file") and deployment["sqlstate"] == "53100"
        theirs = _last_failure(api, {"Authorization": "Bearer acme"})
        assert theirs == {k: deployment[k] for k in ("failures", "at", "retry_at", "sqlstate")}, theirs


def test_background_builds_take_turns_in_a_process(monkeypatch):
    """GH-14: one background build at a time in a server process, whatever the schemas (every tenant's ledger goes
    through the one builder): the next waits `queued`, holding nothing, and both end built."""
    import receiptdb.ledger as ledger_mod
    from tests.isolation import scoped
    schemas = ["receipt_test_api_turn_a", "receipt_test_api_turn_b"]
    try:
        for name in schemas:
            _ledger_needing_an_index(name)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    builds = _Builds(monkeypatch)
    builds.hold.clear()
    with TestClient(create_app(schema=schemas[0], api_key=KEY)) as api:   # under the threshold at its start
        monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
        for name in schemas:
            api.app.state.auto_index(scoped(name), EMB.model)
        assert builds.entered.wait(30)                                   # the first inside its build
        assert api.app.state.index_background(scoped(schemas[1]), {}, True) == {"queued": True}
        assert builds.calls == [scoped(schemas[0])]
        builds.hold.set()
        _join_index_builds()
    assert builds.calls == [scoped(n) for n in schemas] and builds.most == 1
    for name in schemas:
        led = Ledger.connect(schema=name)
        try:
            assert led.ann_index_state()["state"] == "ready", name
        finally:
            led.close()


def _wait_for_log(caplog, text: str, tries: int = 600) -> None:
    import time
    for _ in range(tries):
        if any(text in r.getMessage() for r in caplog.records):
            return
        time.sleep(0.05)
    raise AssertionError(f"never logged: {text}")


def _schema_exists(name: str) -> bool:
    from tests.isolation import scoped
    with psycopg.connect(DIRECT_DSN) as conn:
        return conn.execute("SELECT to_regnamespace(%s) IS NOT NULL", (scoped(name),)).fetchone()[0]


def test_two_servers_take_turns_in_the_database(monkeypatch, caplog):
    """GH-14: the builds of two servers (two apps here, each with its own builder) on ledgers of one database run one
    at a time. The second finds the database's build turn taken and its whole queue (two ledgers) waits: one probe
    per interval for the process, not one per queued ledger, holding nothing meanwhile; then it builds both."""
    import logging

    import receiptdb.ledger as ledger_mod
    import receiptdb.server as server_mod
    from tests.isolation import scoped
    schemas = ["receipt_test_api_db_turn_a", "receipt_test_api_db_turn_b", "receipt_test_api_db_turn_c"]
    try:
        for name in schemas:
            _ledger_needing_an_index(name)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    clock = _Clock(monkeypatch)
    probes = [0]
    real_try = server_mod.try_build_turn

    def counted(conn):
        probes[0] += 1
        return real_try(conn)
    monkeypatch.setattr(server_mod, "try_build_turn", counted)
    builds = _Builds(monkeypatch)
    builds.hold.clear()
    with caplog.at_level(logging.DEBUG, logger="receiptdb.server"):
        with TestClient(create_app(schema=schemas[0], api_key=KEY)) as one, \
                TestClient(create_app(schema=schemas[1], api_key=KEY)) as two:
            monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
            one.app.state.auto_index(scoped(schemas[0]), EMB.model)
            assert builds.entered.wait(30)                               # the first server's build holds the turn
            probes[0] = 0
            for name in schemas[1:]:
                two.app.state.auto_index(scoped(name), EMB.model)
            _wait_for_log(caplog, "the database's build turn is another build's: 2 queued here wait")
            assert probes[0] == 1 and builds.calls == [scoped(schemas[0])]   # one probe; the clock stands still
            assert all(two.app.state.index_background(scoped(n), {}, True) == {"queued": True} for n in schemas[1:])
            builds.hold.set()
            import threading
            first = [t for t in threading.enumerate() if t.name == f"ann-index-builder-{scoped(schemas[0])}"]
            for thread in first:
                thread.join(30)                                          # the first server's builder ends
            clock.advance(server_mod.INDEX_TURN_RETRY_SECONDS)           # the second's next probe: the turn is free
            _join_index_builds()
    assert builds.calls == [scoped(n) for n in schemas] and builds.most == 1
    assert probes[0] == 3, probes                                        # the miss, then one a build


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")  # the thread it kills
def test_a_failure_reporting_a_failed_build_doesnt_stop_the_builder(monkeypatch):
    """GH-14 (Fable's M1): nothing a job raises, its failure's report included, ends the builder with the next schema
    left `queued`; and a builder thread that died anyway is replaced by the next build asked for."""
    import receiptdb.ledger as ledger_mod
    import receiptdb.pooling as pooling_mod
    import receiptdb.server as server_mod
    from tests.isolation import scoped
    schemas = ["receipt_test_api_builder_a", "receipt_test_api_builder_b"]
    try:
        for name in schemas:
            _ledger_needing_an_index(name)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    _Clock(monkeypatch)
    builds = _Builds(monkeypatch, fail=lambda n: RuntimeError("no room") if n in (1, 3) else None)
    builds.hold.clear()
    raising = {"log_failure": 0, "exception": 0}
    real_log_failure, real_exception = pooling_mod.log_failure, server_mod.log.exception

    def log_failure(*a, **k):
        if raising["log_failure"]:
            raising["log_failure"] -= 1
            raise RuntimeError("the log's disk is full")
        return real_log_failure(*a, **k)

    def exception(*a, **k):
        if raising["exception"]:
            raising["exception"] -= 1
            raise RuntimeError("the log's disk is full")
        return real_exception(*a, **k)
    monkeypatch.setattr(pooling_mod, "log_failure", log_failure)
    monkeypatch.setattr(server_mod.log, "exception", exception)
    with TestClient(create_app(schema=schemas[0], api_key=KEY)) as api:
        api.headers["Authorization"] = f"Bearer {KEY}"
        monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
        raising["log_failure"] = 1
        for name in schemas:
            api.app.state.auto_index(scoped(name), EMB.model)
        assert builds.entered.wait(30)
        builds.hold.set()                                                # a fails, and its report fails too
        _join_index_builds()
        assert builds.calls == [scoped(n) for n in schemas]              # b was still built
        assert api.app.state.index_background(scoped(schemas[1]), {}, True) == {}
        raising.update(log_failure=1, exception=2)                       # the report and both guards' lines fail
        assert api.post("/v1/ann-index", json={}).status_code == 202     # call 3 fails: the builder thread dies
        _join_index_builds()
        assert api.post("/v1/ann-index", json={}).status_code == 202     # a new builder takes it
        _join_index_builds()
        assert len(builds.calls) == 4 and api.get("/v1/status").json()["ann_index"]["state"] == "ready"


def test_a_queued_build_for_a_removed_ledger_creates_nothing(monkeypatch, caplog):
    """GH-14 (Fable's L2): a tenant removed while its build waits in the queue: the build is dropped, and the schema
    isn't made again, empty (`Ledger.connect` creates the schema it names)."""
    import logging

    import receiptdb.ledger as ledger_mod
    from tests.isolation import scoped
    schemas = ["receipt_test_api_removed_a", "receipt_test_api_removed_b"]
    try:
        for name in schemas:
            _ledger_needing_an_index(name)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    builds = _Builds(monkeypatch)
    builds.hold.clear()
    with caplog.at_level(logging.INFO, logger="receiptdb.server"):
        with TestClient(create_app(schema=schemas[0], api_key=KEY)) as api:
            monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
            for name in schemas:
                api.app.state.auto_index(scoped(name), EMB.model)
            assert builds.entered.wait(30)
            with psycopg.connect(DIRECT_DSN, autocommit=True) as conn:  # removed while it waits
                conn.execute(f"DROP SCHEMA {scoped(schemas[1])} CASCADE")
            builds.hold.set()
            _join_index_builds()
    assert builds.calls == [scoped(schemas[0])] and not _schema_exists(schemas[1])
    assert any(r.getMessage().startswith(f"schema {scoped(schemas[1])} has no ledger any more") for r in caplog.records)


def test_the_cli_build_waits_for_the_databases_turn(monkeypatch, capsys):
    """GH-14: `receipt index build` (and so the Helm job) takes the database's build turn too: while a server's build
    holds it, the command says it waits, and builds once the turn is free."""
    import threading
    import time

    import receiptdb.ledger as ledger_mod
    from receiptdb import cli
    from tests.isolation import scoped
    schemas = ["receipt_test_api_cli_turn_a", "receipt_test_api_cli_turn_b"]
    try:
        for name in schemas:
            _ledger_needing_an_index(name)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    monkeypatch.setattr(ledger_mod, "BUILD_TURN_POLL_SECONDS", 0.05)
    builds = _Builds(monkeypatch)
    builds.hold.clear()
    with TestClient(create_app(schema=schemas[0], api_key=KEY)) as api:
        monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
        api.app.state.auto_index(scoped(schemas[0]), EMB.model)
        assert builds.entered.wait(30)                                   # the server's build holds the turn
        command = threading.Thread(target=cli.main, args=(["--schema", scoped(schemas[1]), "index", "build"],))
        command.start()
        said = ""
        for _ in range(600):
            said += capsys.readouterr().err
            if "holds the database's build turn; waiting" in said:
                break
            time.sleep(0.05)
        else:
            raise AssertionError(f"the command never said it waits: {said!r}")
        assert builds.calls == [scoped(schemas[0])]                      # it hasn't started meanwhile
        builds.hold.set()
        command.join(60)
        assert not command.is_alive()
        _join_index_builds()
    assert builds.calls == [scoped(n) for n in schemas] and builds.most == 1
    assert f"{scoped(schemas[1])}: built the hash-bow@v1 index" in capsys.readouterr().out


def _index_failures() -> float:
    """receiptdb_background_failures_total{task="index"}, every tenant's, in this process."""
    from receiptdb import metrics
    return sum(s.value for m in metrics.BACKGROUND_FAILURES.collect() for s in m.samples
               if s.name.endswith("_total") and s.labels.get("task") == "index")


def _wait_for(check, what: str, tries: int = 600):
    import time
    for _ in range(tries):
        out = check()
        if out:
            return out
        time.sleep(0.05)
    raise AssertionError(f"never: {what}")


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")  # the thread it kills
def test_a_dead_builder_is_replaced_for_a_ledger_already_queued(monkeypatch):
    """GH-14 (Fable's final check, 1): the builder dies with a ledger still queued; the next ask for that same ledger,
    which finds it queued already, starts a new builder rather than leave it `queued` for good."""
    import receiptdb.ledger as ledger_mod
    import receiptdb.pooling as pooling_mod
    import receiptdb.server as server_mod
    from tests.isolation import scoped
    schemas = ["receipt_test_api_dead_a", "receipt_test_api_dead_b"]
    try:
        for name in schemas:
            _ledger_needing_an_index(name)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    _Clock(monkeypatch)
    builds = _Builds(monkeypatch, fail=lambda n: RuntimeError("no room") if n == 1 else None)
    builds.hold.clear()

    def broken(*a, **k):
        raise RuntimeError("the log's disk is full")
    with TestClient(create_app(schema=schemas[0], api_key=KEY)) as api:
        monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
        for name in schemas:
            api.app.state.auto_index(scoped(name), EMB.model)
        assert builds.entered.wait(30)
        monkeypatch.setattr(pooling_mod, "log_failure", broken)          # the report, and both guards' lines, fail:
        monkeypatch.setattr(server_mod.log, "exception", broken)         # the builder dies with b queued
        builds.hold.set()
        _join_index_builds()
        assert api.app.state.index_background(scoped(schemas[1]), {}, True) == {"queued": True}
        monkeypatch.undo()                                               # (the patches above, the clock's too)
        monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
        api.app.state.build_ann_index(scoped(schemas[1]), EMB.model)     # queued already: a new builder takes it
        _join_index_builds()
        assert api.app.state.index_background(scoped(schemas[1]), {}, True) == {}
    led = Ledger.connect(schema=schemas[1])
    try:
        assert led.ann_index_state()["state"] == "ready"
    finally:
        led.close()


@pytest.mark.filterwarnings("ignore::pytest.PytestUnhandledThreadExceptionWarning")  # without the guard: the thread
def test_a_round_that_fails_outside_a_build_leaves_the_builder_going(monkeypatch, caplog):
    """GH-14 (Fable's final check, 2): the builder's own round fails (here the turn's probe raises once): the guard
    around the round says so, the queue waits one interval, and the ledger is built at the next round."""
    import logging

    import receiptdb.ledger as ledger_mod
    import receiptdb.server as server_mod
    from tests.isolation import scoped
    schema = "receipt_test_api_round"
    try:
        _ledger_needing_an_index(schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    clock = _Clock(monkeypatch)
    real_try, tries = server_mod.try_build_turn, [0]

    def flaky(conn):
        tries[0] += 1
        if tries[0] == 1:
            raise psycopg.errors.QueryCanceled("canceling statement due to statement timeout")
        return real_try(conn)
    monkeypatch.setattr(server_mod, "try_build_turn", flaky)
    with caplog.at_level(logging.INFO, logger="receiptdb.server"):
        with TestClient(create_app(schema=schema, api_key=KEY)) as api:
            api.headers["Authorization"] = f"Bearer {KEY}"
            monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
            api.app.state.auto_index(scoped(schema), EMB.model)
            _wait_for_log(caplog, "the search index builder's round failed")
            clock.advance(server_mod.INDEX_TURN_RETRY_SECONDS)
            _join_index_builds()
            assert api.get("/v1/status").json()["ann_index"]["state"] == "ready"
    assert tries[0] == 2


def test_a_ledger_dropped_under_its_build_is_let_go_quietly(monkeypatch, caplog):
    """GH-14 (Fable's final check, 4): a tenant removed after the builder's check, while its build starts (its
    `records` table gone when the build's missing-relation error is looked at): no ERROR, no `last_failure`, no
    failure counted, no backoff."""
    import logging

    import receiptdb.ledger as ledger_mod
    from tests.isolation import scoped
    schema = "receipt_test_api_dropped"
    try:
        _ledger_needing_an_index(schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    _Clock(monkeypatch)

    def removed(n):
        with psycopg.connect(DIRECT_DSN, autocommit=True) as conn:  # the tenant removed, its build under way
            conn.execute(f"DROP SCHEMA {scoped(schema)} CASCADE")
        return psycopg.errors.UndefinedTable('relation "vectors" does not exist')
    builds = _Builds(monkeypatch, fail=removed)
    before = _index_failures()
    with caplog.at_level(logging.INFO, logger="receiptdb.server"):
        with TestClient(create_app(schema=schema, api_key=KEY)) as api:
            monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
            api.app.state.auto_index(scoped(schema), EMB.model)
            _join_index_builds()
            assert api.app.state.index_background(scoped(schema), {}, True) == {}   # nothing reported or backed off
    assert len(builds.calls) == 1 and _index_failures() == before
    assert not [r for r in caplog.records if r.name == "receiptdb.server" and r.levelno >= logging.ERROR]
    assert any("has no ledger any more" in r.getMessage() for r in caplog.records)


def test_a_missing_relation_with_the_ledger_there_is_a_failure(monkeypatch):
    """GH-14 (Fable's last lows, 4): a build's missing-relation error while the ledger's `records` table is there is
    the build's own failure: reported, counted and backed off, not taken for a removed tenant."""
    import receiptdb.ledger as ledger_mod
    from tests.isolation import scoped
    schema = "receipt_test_api_missing_relation"
    try:
        _ledger_needing_an_index(schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    clock = _Clock(monkeypatch)
    builds = _Builds(monkeypatch, fail=lambda n: psycopg.errors.UndefinedTable('relation "ann_x_next" does not exist')
                     if n == 1 else None)
    before = _index_failures()
    with TestClient(create_app(schema=schema, api_key=KEY)) as api:
        api.headers["Authorization"] = f"Bearer {KEY}"
        monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
        api.app.state.auto_index(scoped(schema), EMB.model)
        _join_index_builds()
        failed = _last_failure(api)
        assert (failed["failures"], failed["sqlstate"], _interval(failed)) == (1, "42P01", 60.0), failed
        clock.advance(30)
        api.app.state.auto_index(scoped(schema), EMB.model)              # inside the backoff: not tried
        _join_index_builds()
        assert len(builds.calls) == 1
    assert _index_failures() - before == 1


def test_a_tenant_key_doesnt_see_the_builders_failure(monkeypatch):
    """GH-14 (Fable's last lows, 3): the builder's connection failing is the deployment's to see (its error names the
    direct DSN's host and role); a tenant's key sees its ledger `queued`, and no `builder_failure`."""
    import threading
    from types import SimpleNamespace

    import receiptdb.ledger as ledger_mod
    import receiptdb.pooling as pooling_mod
    from tests.isolation import scoped
    schema = "receipt_test_api_builder_tenant"
    try:
        _ledger_needing_an_index(schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    _Clock(monkeypatch)
    real_connect = pooling_mod.connect
    refused = [True]

    def connect(*a, **k):
        if threading.current_thread().name.startswith("ann-index-builder") and refused[0]:
            raise psycopg.errors.InvalidPassword('password authentication failed for user "receipt"')
        return real_connect(*a, **k)
    monkeypatch.setattr(pooling_mod, "connect", connect)
    app = create_app(schema=schema, api_key=KEY)
    tenant = SimpleNamespace(id="k1", tenant="acme", schema=scoped(schema), scopes=frozenset({"read"}))
    app.state.key_authenticator = lambda request, authorization: tenant
    with TestClient(app) as api:
        monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
        api.app.state.auto_index(scoped(schema), EMB.model)
        deployment = _wait_for(lambda: api.get("/v1/status", headers={"Authorization": f"Bearer {KEY}"})
                               .json()["ann_index"].get("builder_failure"), "the builder's failure")
        assert deployment["sqlstate"] == "28P01"
        theirs = api.get("/v1/status", headers={"Authorization": "Bearer acme"}).json()["ann_index"]
        assert theirs.get("queued") and "builder_failure" not in theirs, theirs
        refused[0] = False                                               # (the app's stop ends the builder's wait)


def test_a_builder_that_cant_connect_backs_off_and_says_so(monkeypatch, caplog):
    """GH-14 (Fable's final check, 5): the builder's connection failing (a wrong RECEIPTDB_DIRECT_DSN: a password
    refused; the database away) is in `/v1/status` (`builder_failure`), counted, and backed off as a build failure
    (the database away: the first interval, nothing counted), one WARNING line a try and no ERROR traceback."""
    import logging

    import receiptdb.ledger as ledger_mod
    import receiptdb.pooling as pooling_mod
    from tests.isolation import scoped
    schema = "receipt_test_api_builder_dsn"
    try:
        _ledger_needing_an_index(schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    clock = _Clock(monkeypatch)
    real_connect = pooling_mod.connect
    errors = [psycopg.OperationalError("connection refused"),  # no SQLSTATE: the database away
              psycopg.errors.InvalidPassword('password authentication failed for user "receipt"'),
              psycopg.errors.InvalidPassword('password authentication failed for user "receipt"')]

    def connect(*a, **k):
        import threading
        if threading.current_thread().name.startswith("ann-index-builder") and errors:
            raise errors.pop(0)
        return real_connect(*a, **k)
    monkeypatch.setattr(pooling_mod, "connect", connect)

    def failure(failures, sqlstate):  # by what it says, not by the errors used up: the status is written after
        def check():
            f = api.get("/v1/status").json()["ann_index"].get("builder_failure")
            return f if f and (f["failures"], f["sqlstate"]) == (failures, sqlstate) else None
        return _wait_for(check, f"builder failure {failures}")
    before = _index_failures()
    with caplog.at_level(logging.INFO, logger="receiptdb.server"):
        with TestClient(create_app(schema=schema, api_key=KEY)) as api:
            api.headers["Authorization"] = f"Bearer {KEY}"
            monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
            api.app.state.auto_index(scoped(schema), EMB.model)
            away = failure(0, None)
            assert (away["failures"], _interval(away), away["sqlstate"]) == (0, 60.0, None), away
            assert api.get("/v1/status").json()["ann_index"]["queued"]
            clock.advance(61)
            refused = failure(1, "28P01")
            assert (refused["failures"], _interval(refused), refused["sqlstate"]) == (1, 60.0, "28P01"), refused
            clock.advance(59)                                            # inside the wait: no try
            clock.advance(2)
            doubled = failure(2, "28P01")
            assert (doubled["failures"], _interval(doubled)) == (2, 120.0), doubled
            clock.advance(121)
            _join_index_builds()
            ann = api.get("/v1/status").json()["ann_index"]
            assert ann["state"] == "ready" and "builder_failure" not in ann, ann
    assert _index_failures() - before == 2                               # the two refusals; the database away not
    said = [r for r in caplog.records if r.name == "receiptdb.server"]
    assert not [r for r in said if r.levelno >= logging.ERROR]
    assert sum("the search index builder couldn't connect" in r.getMessage() for r in said) == 3


def test_the_cli_builds_nothing_when_a_server_built_it_meanwhile(monkeypatch, capsys):
    """GH-14 (Fable's final check, 3): `receipt index build` waits for the turn while a server builds the same ledger,
    reads the state again once the turn is its own, and says the index is ready (the `ready` shape), building nothing."""
    import threading
    import time

    import receiptdb.ledger as ledger_mod
    from receiptdb import cli
    from tests.isolation import scoped
    schema = "receipt_test_api_cli_same"
    try:
        _ledger_needing_an_index(schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    monkeypatch.setattr(ledger_mod, "BUILD_TURN_POLL_SECONDS", 0.05)
    builds = _Builds(monkeypatch)
    builds.hold.clear()
    with TestClient(create_app(schema=schema, api_key=KEY)) as api:
        monkeypatch.setattr(ledger_mod, "INDEX_NEEDED_ROWS", 50)
        api.app.state.auto_index(scoped(schema), EMB.model)
        assert builds.entered.wait(30)
        command = threading.Thread(target=cli.main, args=(["--schema", scoped(schema), "index", "build", "--json"],))
        command.start()
        said = ""
        for _ in range(600):
            said += capsys.readouterr().err
            if "holds the database's build turn; waiting" in said:
                break
            time.sleep(0.05)
        else:
            raise AssertionError(f"the command never said it waits: {said!r}")
        builds.hold.set()
        command.join(60)
        assert not command.is_alive()
        _join_index_builds()
    assert builds.calls == [scoped(schema)]                              # the server's build only
    out = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith("{")]
    assert len(out) == 1 and out[0]["state"] == "ready" and out[0]["message"] == "the hash-bow@v1 index is ready", out


def test_a_prune_rebuild_waits_for_the_databases_turn(monkeypatch, caplog):
    """GH-14 (Fable's final check, 6): `receipt index prune`'s rebuild (and a cutover's build, through the same
    `Ledger._build_turn`) takes the database's build turn: it waits while another build holds it."""
    import logging
    import threading

    import receiptdb.ledger as ledger_mod
    schema = "receipt_test_api_prune_turn"
    try:
        led = Ledger.connect(schema=schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    for uri in ("doc://gone", "doc://kept"):
        rid = led.put_source(uri, uri, {"trust": "verified", "license": "public"})
        led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"{uri} {i}", "inputs": [rid], "transform": "t@1"}
                                        for i in range(10)]), EMB)
    led.create_ann_index(EMB.model)
    led.retract("doc://gone", "test")
    monkeypatch.setattr(ledger_mod, "BUILD_TURN_POLL_SECONDS", 0.05)
    holder = psycopg.connect(DIRECT_DSN, autocommit=True)
    pruning = None
    result: dict = {}
    try:
        assert ledger_mod.try_build_turn(holder)                         # another build's turn
        with caplog.at_level(logging.WARNING, logger="receiptdb.ledger"):
            pruning = threading.Thread(target=lambda: result.update(led.prune_index(EMB.model, min_share=0)))
            pruning.start()
            _wait_for_log(caplog, "waits for the database's build turn")
            assert pruning.is_alive() and not result
    finally:  # the turn never outlives the test, whatever failed
        ledger_mod.release_build_turn(holder)
        holder.close()
        if pruning is not None:
            pruning.join(60)
        led.close()
    assert result[EMB.model]["rebuilt"], result


def _left_by_a_dead_rebuild(schema: str, suffix: str = "_next") -> tuple[str, int]:
    """A ledger with a ready index and, beside it, what a rebuild that died leaves (tests/test_ann.py has the kill)."""
    import hashlib
    led = Ledger.connect(schema=schema)
    led.init_schema(reset=True)
    src = led.put_source("corpus", "doc://corpus", {"trust": "verified", "license": "public"})
    led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"item {i}", "inputs": [src], "transform": "t@1"}
                                    for i in range(20)]), EMB)
    led.create_ann_index(EMB.model)
    name = "ann_" + hashlib.sha256(EMB.model.encode()).hexdigest()[:16]
    led.conn.execute(f"CREATE INDEX CONCURRENTLY {name}{suffix} ON vectors USING hnsw ((embedding::halfvec({EMB.dim})) "
                     f"halfvec_cosine_ops) WITH (m = 8, ef_construction = 40) WHERE model = '{EMB.model}' AND NOT retired")
    oid = led.conn.execute("SELECT to_regclass(quote_ident(current_schema()) || '.' || %s)::oid AS o",
                           (name + suffix,)).fetchone()["o"]
    led.close()
    return name, oid


def _wait_for_no_leftover(api, schema: str = "receipt_test_api_left", tries=200):
    """The status once the build that clears a leftover is over, as a client polls for it: while a build holds its
    lock the status reads `ready` with no `leftover` and still shows the old index's graph, so a poll on `state`
    alone took m=16 for the result (CI's transaction leg, 2026-12-01). `building` says a build is under way, and
    `leftover` what one hasn't yet started on (the route's thread not yet at the lock): with both false nothing is
    left to do, so that status is the settled one. The catalog agrees then; the server's build thread is joined
    after, so what it logs at its end is there to assert on."""
    import threading
    import time
    for _ in range(tries):
        ann = api.get("/v1/status").json()["ann_index"]
        if ann["state"] == "ready" and not ann["leftover"] and not ann["building"]:
            break
        time.sleep(0.05)
    else:
        raise AssertionError(f"the leftover was never cleared: {ann}")
    led = Ledger.connect(schema=schema)
    try:
        beside = [n for n in led._ann_indexes(EMB.model) if n.endswith(("_next", "_old"))]
        assert not beside and not led._ann_building(EMB.model), beside
    finally:
        led.close()
    for thread in threading.enumerate():
        if thread.name.startswith("ann-index-"):
            thread.join(30)
            assert not thread.is_alive(), f"{thread.name} never ended"
    ann = api.get("/v1/status").json()["ann_index"]
    assert ann["state"] == "ready" and not ann["leftover"], ann
    return ann


def test_auto_index_finishes_what_a_dead_rebuild_left(monkeypatch, caplog):
    """At startup, and from /ready after: no exact search comes to notice an index left beside a ready one."""
    import logging
    try:
        name, left = _left_by_a_dead_rebuild("receipt_test_api_left")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.setenv("RECEIPTDB_AUTO_INDEX", "on")
    with caplog.at_level(logging.INFO, logger="receiptdb.server"):
        with TestClient(create_app(schema="receipt_test_api_left", api_key=KEY)) as api:
            api.headers["Authorization"] = f"Bearer {KEY}"
            assert _wait_for_no_leftover(api)["m"] == 8                      # the replacement took the name
            led = Ledger.connect(schema="receipt_test_api_left")
            try:
                assert [r["oid"] for r in led.conn.execute(
                    "SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = "
                    "current_schema() AND c.relname LIKE 'ann\\_%%'").fetchall()] == [left]
                led.conn.execute(f"CREATE INDEX CONCURRENTLY {name}_old ON vectors USING hnsw ((embedding::halfvec({EMB.dim})) "
                                 f"halfvec_cosine_ops) WHERE model = '{EMB.model}' AND NOT retired")
            finally:
                led.close()
            ready = api.get("/ready").json()                                 # the running server's check
            assert ready["ok"] and ready["ann_index"]["leftover"]
            _wait_for_no_leftover(api)
    said = [r.getMessage() for r in caplog.records]
    assert any("finished an interrupted rebuild of the search index for hash-bow@v1" in m for m in said), said
    assert any(f"dropped {name}_old, left in schema " in m and "by an interrupted rebuild" in m for m in said), said
    assert not any(m.startswith("built the search index") for m in said), said


def test_without_auto_index_a_leftover_is_warned_of_and_the_route_clears_it(monkeypatch, caplog):
    import logging
    try:
        name, left = _left_by_a_dead_rebuild("receipt_test_api_left", "_old")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.setenv("RECEIPTDB_AUTO_INDEX", "off")  # on by default since GH-14
    with caplog.at_level(logging.WARNING, logger="receiptdb.server"):
        with TestClient(create_app(schema="receipt_test_api_left", api_key=KEY)) as api:
            api.headers["Authorization"] = f"Bearer {KEY}"
            assert api.get("/ready").json()["ann_index"]["leftover"]
            assert api.get("/v1/status").json()["ann_index"]["leftover"]      # nothing cleared it unasked
            r = api.post("/v1/ann-index", json={})
            assert r.status_code == 202 and (r.json()["state"], r.json()["building"], r.json()["leftover"]) == (
                "ready", True, False), r.json()                                  # the index serves searches meanwhile
            assert _wait_for_no_leftover(api)["m"] == 16                     # the index itself is as it was
            assert api.post("/v1/ann-index", json={}).status_code == 200
    assert any("an interrupted rebuild left an index beside the hash-bow@v1 search index" in r.getMessage()
               for r in caplog.records)


# ---------------------------------------------- request limits and bounded reads (M1-26)

def test_request_bodies_and_batches_are_bounded(monkeypatch):
    try:
        Ledger.connect(schema="receipt_test_api_limits").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.setenv("RECEIPTDB_MAX_BODY_BYTES", "4096")
    with TestClient(create_app(schema="receipt_test_api_limits", api_key=KEY)) as api:
        api.headers["Authorization"] = f"Bearer {KEY}"
        big = {"uri": "u://big", "text": "x" * 5000, "labels": {"trust": "verified", "license": "public"}}
        r = api.post("/v1/sources", json=big)
        assert r.status_code == 413 and r.json()["error"] == "PayloadTooLarge"            # by Content-Length
        raw = json.dumps(big).encode()
        r = api.post("/v1/sources", content=iter([raw[:2000], raw[2000:]]))               # chunked: no Content-Length
        assert r.status_code == 413                                                        # caught while streaming in
        src = api.post("/v1/sources", json={"uri": "u://1", "text": "x", "labels": {"trust": "verified", "license": "public"}})
        assert src.status_code == 200                                                      # small bodies: as before
        from receiptdb.server import MAX_BATCH, MAX_VECTOR_DIM
        r = api.post("/v1/search", json={"vector": [0.1] * 60, "model": "m", "k": 1})
        assert r.status_code == 200
        r = api.post("/v1/search", json={"vector": [0.1] * (MAX_VECTOR_DIM + 1), "model": "m", "k": 1})
        assert r.status_code == 413 or r.status_code == 422                                # too many floats
        assert api.get("/v1/status").status_code == 200
        items = [{"kind": "chunk", "payload": "x", "inputs": [src.json()["id"]], "transform": "t@1"}] * (MAX_BATCH + 1)
        monkeypatch.setenv("RECEIPTDB_MAX_BODY_BYTES", str(10 ** 8))
    with TestClient(create_app(schema="receipt_test_api_limits", api_key=KEY)) as api:
        api.headers["Authorization"] = f"Bearer {KEY}"
        assert api.post("/v1/records/batch", json={"items": items}).status_code == 422       # batch cap
        from receiptdb.server import MAX_ANSWER_CHARS
        long = {"question": "q", "answer": "x" * (MAX_ANSWER_CHARS + 1), "inputs": [src.json()["id"]], "transform": "t@1"}
        assert api.post("/v1/answers", json=long).status_code == 422                          # answer cap (GB-11)
        r = api.post(f"/v1/followups/{'a' * 64}/reanswer", json={"answer": long["answer"], "transform": "t@1"})
        assert r.status_code == 422                                                            # before the 404


def test_descendants_page_and_explain_handles_deep_chains(api):
    src = api.post("/v1/sources", json={"uri": "u://deep", "text": "root", "labels": {"trust": "verified", "license": "public"}}).json()["id"]
    parent, ids = src, []
    for i in range(1200):  # one batch request can create a chain this deep (issue hunt FB-9)
        parent = api.post("/v1/records", json={"kind": "summary", "payload": f"level {i}", "inputs": [parent],
                                                "transform": "sum@1"}).json()["id"]
        ids.append(parent)
    tree = api.get(f"/v1/records/{parent}/explain").json()["tree"]
    assert tree.count("\n") >= 1200 and "source" in tree                                   # rendered, no recursion limit
    lineage = api.get(f"/v1/records/{parent}/lineage").json()
    assert len(lineage["nodes"]) == 1201 and lineage["truncated"] is False
    assert all(len(n["text"]) <= 240 for n in lineage["nodes"].values() if not n["restricted"])
    page = api.get(f"/v1/records/{src}/descendants", params={"limit": 500}).json()
    assert len(page["records"]) == 500 and page["records"][0]["depth"] == 1 and page["next_after"]
    seen = [r["id"] for r in page["records"]]
    while page["next_after"]:
        page = api.get(f"/v1/records/{src}/descendants", params={"limit": 500, "after": page["next_after"]}).json()
        seen += [r["id"] for r in page["records"]]
    assert seen == ids                                                                       # every level once, in order
    assert api.get(f"/v1/records/{src}/descendants", params={"after": "nonexistent"}).json()["records"] == []


def test_adding_memories_holds_no_connection_while_the_model_thinks(monkeypatch):
    """Audit F-21 (roadmap M2-11): /v1/memory/add held its pooled connection for the whole request, model calls
    included. With a pool of one connection and a model that takes its time, another request must still be
    served meanwhile; and the memories are written."""
    import threading

    from tests.test_memory import ScriptedModel
    try:
        Ledger.connect(schema="receipt_test_api_mem").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    thinking, release = threading.Event(), threading.Event()

    class SlowModel(ScriptedModel):
        def extract(self, text, user_id):
            thinking.set()
            release.wait(10)
            return super().extract(text, user_id)

    monkeypatch.setenv("RECEIPTDB_POOL_SIZE", "1")
    monkeypatch.setenv("RECEIPTDB_POOL_TIMEOUT", "2")
    app = create_app(schema="receipt_test_api_mem", api_key="", embedder=EMB, memory_model=SlowModel())
    with TestClient(app) as api:
        added = {}
        t = threading.Thread(target=lambda: added.update(r=api.post(
            "/v1/memory/add", json={"messages": "Alice is vegetarian", "user_id": "alice"})))
        t.start()
        assert thinking.wait(10)
        # The one connection isn't held by the add while its model thinks (a startup task may hold it a moment).
        statuses = []
        for _ in range(10):
            statuses.append(api.get("/v1/status").status_code)
            if statuses[-1] == 200:
                break
        assert statuses[-1] == 200, statuses
        release.set()
        t.join(timeout=20)
        assert added["r"].status_code == 200 and added["r"].json()["results"][0]["event"] == "ADD"
        assert [m["memory"] for m in api.get("/v1/memory/users/alice").json()["results"]] == ["Alice is vegetarian"]
        assert api.post("/v1/memory/users/alice/delete").json()["changed"] == 2


def test_status_reports_the_graph_of_an_index_built_at_the_earlier_pick(api, monkeypatch):
    """GH-20: an index built at the earlier small pick (16, 64) is kept by POST /v1/ann-index, and /v1/status reports
    the graph it was built with, not today's pick (16, 128)."""
    import receiptdb.ledger as ledger_mod
    src = api.post("/v1/sources", json={"uri": "u://1", "text": "x", "labels": {"trust": "verified", "license": "public"}}).json()["id"]
    chunk = api.post("/v1/records", json={"kind": "chunk", "payload": "x0", "inputs": [src], "transform": "t@1"}).json()["id"]
    assert api.post("/v1/embeddings", json={"model": "m8", "items": [{"record_id": chunk, "vector": [0.1] * 8}]}).status_code == 200
    pick = ledger_mod._ann_pick
    monkeypatch.setattr(ledger_mod, "_ann_pick", lambda rows: (16, 64, 100) if rows < ledger_mod.ANN_LARGE_ROWS else pick(rows))
    led = Ledger.connect(schema="receipt_test_api")
    try:
        assert led.create_ann_index("m8")["ef_construction"] == 64                # before GH-20
    finally:
        led.close()
    monkeypatch.setattr(ledger_mod, "_ann_pick", pick)
    kept = api.post("/v1/ann-index", json={})
    assert kept.status_code == 200 and (kept.json()["m"], kept.json()["ef_construction"]) == (16, 64)
    ann = api.get("/v1/status").json()["ann_index"]
    assert (ann["state"], ann["m"], ann["ef_construction"], ann["outgrown"], ann["building"]) == ("ready", 16, 64, False, False)


def test_status_and_ready_say_when_the_corpus_has_outgrown_the_index(api, monkeypatch):
    """M5-42: a ready index reports its parameters against its corpus; an outgrown one never makes a replica unready."""
    import receiptdb.ledger as ledger_mod
    monkeypatch.setattr(ledger_mod, "ANN_LARGE_ROWS", 2)
    src = api.post("/v1/sources", json={"uri": "u://1", "text": "x", "labels": {"trust": "verified", "license": "public"}}).json()["id"]
    chunks = [api.post("/v1/records", json={"kind": "chunk", "payload": f"x{i}", "inputs": [src], "transform": "t@1"}).json()["id"]
              for i in range(3)]
    assert api.post("/v1/embeddings", json={"model": "m8", "items": [{"record_id": chunks[0], "vector": [0.1] * 8}]}).status_code == 200
    assert api.post("/v1/ann-index", json={}).status_code == 202
    ann = wait_for_index(api)
    assert (ann["built_vectors"], ann["m"], ann["ef_construction"], ann["ef_search"], ann["ef_source"], ann["outgrown"]) == \
        (1, 16, 128, 100, "corpus", False)                              # the built graph (GH-20: 128 below 500k)
    assert api.post("/v1/embeddings", json={"model": "m8", "items": [{"record_id": c, "vector": [0.2] * 8}
                                                                     for c in chunks[1:]]}).status_code == 200
    led = Ledger.connect(schema="receipt_test_api")
    led.conn.execute("ANALYZE vectors")
    led.close()
    ann = api.get("/v1/status").json()["ann_index"]
    assert ann["outgrown"] and ann["vectors_estimate"] == 3 and ann["ef_search"] == 400
    ready = api.get("/ready")
    assert ready.status_code == 200 and ready.json()["ann_index"]["outgrown"]


def test_a_repeated_erase_answers_where_the_erasure_went(api):
    """M5-47: the second POST /v1/erase of a URI (a retry after a 503 whose erasure had committed) answers an empty
    certificate pointing at the erasure that happened, in the operator's form and the data subject's."""
    src = api.post("/v1/sources", json={"uri": "ticket://m547", "text": "Alice's ticket",
                                         "labels": {"trust": "verified", "license": "internal"}}).json()["id"]
    first = api.post("/v1/erase", json={"uri": "ticket://m547", "reason": "DSR-47"}).json()
    assert [r["id"] for r in first["records"]] == [src] and "already_erased" not in first
    again = api.post("/v1/erase", json={"uri": "ticket://m547", "reason": "DSR-47, retried"})
    assert again.status_code == 200
    body = again.json()
    assert body["records"] == [] and body["already_erased"]["certificate"] == first["id"]
    assert body["already_erased"]["count"] == 1 and body["already_erased"]["by_kind"] == {"source": 1}
    assert body["subject_certificate"]["already_erased"] == body["already_erased"]
    feed = api.get("/v1/events", params={"limit": 1000}).json()["events"]
    [event] = [e for e in feed if e["id"] == body["already_erased"]["event"]]
    assert event["op"] == "erase" and event["detail"]["certificate"] == first["id"]  # found in the feed by its ID
