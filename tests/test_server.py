"""HTTP API against the docker Postgres. Skipped without fastapi or Postgres."""

import json

import psycopg
import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from receiptdb import HashEmbedder, Ledger  # noqa: E402
from receiptdb.server import create_app  # noqa: E402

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


def test_auto_index_builds_after_an_exact_search(monkeypatch):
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
    monkeypatch.setenv("RECEIPTDB_AUTO_INDEX", "on")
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
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
    with caplog.at_level(logging.WARNING, logger="receiptdb.server"):
        with TestClient(create_app(schema="receipt_test_api_warn", api_key=KEY)) as api:
            api.headers["Authorization"] = f"Bearer {KEY}"
            ann = api.get("/v1/status").json()["ann_index"]
    assert ann["state"] == "missing" and ann["needed"]
    assert any("no search index" in r.message for r in caplog.records)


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
    monkeypatch.delenv("RECEIPTDB_AUTO_INDEX", raising=False)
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
    assert (ann["built_vectors"], ann["m"], ann["ef_search"], ann["ef_source"], ann["outgrown"]) == (1, 16, 100, "corpus", False)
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
