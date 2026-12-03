"""Signed-in writers can only build on records they can read, and can't tell unreadable ones apart
from missing ones."""

from types import SimpleNamespace

import psycopg
import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from receiptdb import HashEmbedder, Ledger  # noqa: E402
from receiptdb.server import create_app  # noqa: E402
from tests import isolation  # noqa: E402

SCHEMA = "receipt_test_write_access"
EMB = HashEmbedder()
HR = {"trust": "verified", "license": "internal", "readers": ["group:hr"]}


@pytest.fixture
def setup():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    secret = led.put_source("Salary bands", "hr://bands", HR)
    chunk = led.derive("chunk", "Salary bands", [secret], "split@1")
    gone = led.derive("chunk", "Old bands", [secret], "split@1")
    led.retract_ids([gone], "wrong")
    public = led.put_source("Holiday calendar", "wiki://holidays", {"trust": "verified", "license": "internal"})
    answer = led.record_answer("bands?", "see the bands", [chunk], "agent@1", asked_by="hana")  # HR-only too
    app = create_app(schema=SCHEMA, api_key="break-glass")
    users = {"Bearer bob": ("user:bob",), "Bearer hana": ("user:hana", "group:hr")}
    app.state.key_authenticator = lambda request, authorization: SimpleNamespace(
        schema=isolation.scoped(SCHEMA), scopes=frozenset({"read", "write"}), principals=users[authorization],
        user=users[authorization][0].removeprefix("user:"))
    with TestClient(app) as client:
        yield client, {"secret": secret, "chunk": chunk, "gone": gone, "public": public, "answer": answer}
    led.close()


def test_a_writer_cant_derive_answer_or_cache_from_records_they_cant_read(setup):
    api, ids = setup
    bob = {"Authorization": "Bearer bob"}
    attempts = [
        ("/v1/records", {"kind": "summary", "payload": "fake", "inputs": [ids["chunk"]], "transform": "t@1"}),
        ("/v1/records/batch", {"items": [{"kind": "summary", "payload": "fake", "inputs": [ids["chunk"]],
                                          "transform": "t@1"}]}),
        ("/v1/answers", {"question": "q", "answer": "fake", "inputs": [ids["chunk"]], "transform": "a@1"}),
        ("/v1/cache/store", {"question": "q", "answer": "fake", "inputs": [ids["chunk"]], "transform": "a@1",
                             "vector": EMB.embed("q"), "model": EMB.model}),
        ("/v1/embeddings", {"model": EMB.model, "items": [{"record_id": ids["chunk"], "vector": EMB.embed("x")}]}),
    ]
    for path, body in attempts:
        r = api.post(path, json=body, headers=bob)
        assert r.status_code == 404, (path, r.text)
        assert ids["chunk"][:10] in r.json()["detail"]
    # An unreadable retracted record looks exactly like a missing one: no status, no reason.
    unreadable = api.post("/v1/records", json={"kind": "s", "payload": "x", "inputs": [ids["gone"]], "transform": "t@1"},
                          headers=bob)
    missing = api.post("/v1/records", json={"kind": "s", "payload": "x", "inputs": ["f" * 64], "transform": "t@1"},
                       headers=bob)
    assert unreadable.status_code == missing.status_code == 404
    assert "wrong" not in unreadable.text and "retracted" not in unreadable.text


def test_writers_can_still_build_on_what_they_can_read(setup):
    api, ids = setup
    ok = api.post("/v1/records", json={"kind": "summary", "payload": "holidays", "inputs": [ids["public"]],
                                       "transform": "t@1"}, headers={"Authorization": "Bearer bob"})
    assert ok.status_code == 200
    hana = api.post("/v1/records", json={"kind": "summary", "payload": "bands", "inputs": [ids["chunk"]],
                                         "transform": "t@1"}, headers={"Authorization": "Bearer hana"})
    assert hana.status_code == 200


def unreadable_input_attempts(ids):
    """For every write route that takes existing records, a request naming one the caller can't read."""
    chunk = ids["chunk"]
    return {
        ("POST", "/v1/records"): ("/v1/records", {"kind": "summary", "payload": "fake", "inputs": [chunk], "transform": "t@1"}),
        ("POST", "/v1/records/batch"): ("/v1/records/batch", {"items": [
            {"kind": "summary", "payload": "fake", "inputs": [chunk], "transform": "t@1"}]}),
        ("POST", "/v1/answers"): ("/v1/answers", {"question": "q", "answer": "fake", "inputs": [chunk], "transform": "a@1"}),
        ("POST", "/v1/cache/store"): ("/v1/cache/store", {"question": "q", "answer": "fake", "inputs": [chunk],
                                                          "transform": "a@1", "vector": EMB.embed("q"), "model": EMB.model}),
        ("POST", "/v1/embeddings"): ("/v1/embeddings", {"model": EMB.model, "items": [
            {"record_id": chunk, "vector": EMB.embed("x")}]}),
        ("POST", "/v1/answers/{answer_id}/grounding"): (f"/v1/answers/{ids['answer']}/grounding", {}),
        ("POST", "/v1/followups/{answer_id}/reanswer"): (f"/v1/followups/{ids['answer']}/reanswer",
                                                         {"answer": "fake", "transform": "a@2"}),
    }


# Write routes that take no existing record, or only the caller's own (each with where that's tested).
NO_OTHERS_RECORDS = {
    ("POST", "/v1/sources"): "creates a source from scratch",
    ("POST", "/v1/sources/batch"): "creates sources from scratch, as /v1/sources does one",
    ("POST", "/v1/cache/lookup"): "a question and a vector; hits are filtered by the policy (test_cache.py)",
    ("POST", "/v1/memory/add"): "the caller's own conversation (test_memory.py)",
    ("POST", "/v1/memory/{memory_id}"): "the caller's own memories only (test_memory.py)",
    ("POST", "/v1/memory/users/{user_id}/forget"): "the caller's own user only (test_memory.py)",
    ("POST", "/v1/memory/delete"): "the caller's own memories only (ee/tests/test_sso.py)",
    ("POST", "/v1/memory/users/{user_id}/delete"): "the caller's own user only (ee/tests/test_sso.py)",
}


def test_every_write_route_refuses_records_the_caller_cant_read(setup):
    """Audit F-29: generated from ROUTE_SCOPES, so a new write route fails here until it's classified."""
    from receiptdb.server import ROUTE_SCOPES
    api, ids = setup
    attempts = unreadable_input_attempts(ids)
    write_routes = {route for route, scope in ROUTE_SCOPES.items() if scope == "write"}
    assert write_routes == set(attempts) | set(NO_OTHERS_RECORDS), \
        f"classify: {sorted(write_routes ^ (set(attempts) | set(NO_OTHERS_RECORDS)))}"
    for route, (path, body) in attempts.items():
        r = api.post(path, json=body, headers={"Authorization": "Bearer bob"})
        assert r.status_code == 404, (route, r.status_code, r.text)
        assert "Salary" not in r.text and "bands" not in r.text, route
