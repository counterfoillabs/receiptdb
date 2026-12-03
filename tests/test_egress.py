"""Egress labels: where content may be sent (model providers, regions), inherited and enforced like access."""

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy
from receiptdb.labels import LabelError, may_send
from tests.helpers import settle

SCHEMA = "receipt_test_egress"
EMB = HashEmbedder()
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


def passage(led, uri, text, egress=None):
    src = led.put_source(text, uri, {**L, **({"egress": egress} if egress else {})})
    c = led.derive("chunk", text, [src], "split@1")
    led.embed(c, EMB)
    return c


def test_derived_content_may_go_only_where_every_input_may(led):
    anywhere = passage(led, "wiki://travel", "travel policy economy flights")
    eu = passage(led, "hr://eu-staff", "eu staff travel allowance", egress=["local", "anthropic:eu"])
    local = passage(led, "legal://privileged", "privileged legal advice on travel", egress=["local"])
    digest = led.derive("summary", "travel digest", [anywhere, eu, local], "digest@1")
    assert led.get(digest)["egress"] == [["local"]]                       # the strictest wins
    both = led.derive("summary", "eu digest", [anywhere, eu], "digest@1")
    assert led.get(both)["egress"] == [["anthropic:eu", "local"]]
    assert may_send(((("anthropic",),)), "anthropic:eu") and not may_send(((("anthropic:eu",),)), "anthropic")


def test_search_returns_only_what_may_go_to_the_destination(led):
    passage(led, "wiki://travel", "travel policy economy flights")
    passage(led, "hr://eu-staff", "eu staff travel allowance", egress=["local", "anthropic:eu"])
    passage(led, "legal://privileged", "privileged legal advice on travel", egress=["local"])
    found = lambda dest, mode="vector": {h.labels.origins[0] for h in led.search(  # noqa: E731
        "travel", EMB, Policy(destination=dest), k=10, mode=mode)}
    assert found(None) == {"wiki://travel", "hr://eu-staff", "legal://privileged"}  # not declared: unchecked
    assert found("local") == {"wiki://travel", "hr://eu-staff", "legal://privileged"}
    assert found("anthropic:eu") == {"wiki://travel", "hr://eu-staff"}
    assert found("anthropic:us") == {"wiki://travel"}
    assert found("openai") == {"wiki://travel"}
    assert found("anthropic:us", "keyword") == found("anthropic:us", "hybrid") == {"wiki://travel"}


def test_an_answer_records_its_destination_and_a_violation_is_flagged(led):
    ok = passage(led, "wiki://travel", "travel policy")
    local = passage(led, "legal://privileged", "privileged advice", egress=["local"])
    fine = led.record_answer("q", "a", [ok], "agent@1", asked_by="dana", destination="anthropic")
    assert led.get(fine)["meta"]["destination"] == "anthropic" and "egress_violation" not in led.get(fine)["meta"]
    bad = led.record_answer("q", "a", [ok, local], "agent@1", asked_by="dana", destination="anthropic")
    assert led.get(bad)["meta"]["egress_violation"] == [local]      # recorded truthfully, and flagged
    assert led.get(bad)["egress"] == [["local"]]                     # the answer itself stays local
    settle(led)
    [event] = [e for e in led.events() if e["op"] == "egress_violation"]
    assert event["record_id"] == bad and event["detail"]["inputs"] == [local] and "dana" not in str(event)


def test_relabelling_egress_flows_down(led):
    c = passage(led, "wiki://handbook", "handbook text")
    s = led.derive("summary", "handbook summary", [c], "sum@1")
    led.relabel("wiki://handbook", {"egress": ["local"]}, reason="turns out it's confidential")
    assert led.get(s)["egress"] == [["local"]]
    assert led.search("handbook", EMB, Policy(destination="anthropic"), k=5) == []


def test_bad_egress_labels_are_refused(led):
    with pytest.raises(LabelError, match="egress"):
        led.put_source("x", "doc://x", {**L, "egress": "anthropic"})
    with pytest.raises(LabelError, match="egress"):
        led.put_source("x", "doc://y", {**L, "egress": []})


def test_the_api_takes_destinations_and_reports_egress(led):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    passage(led, "legal://privileged", "privileged legal advice", egress=["local"])
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as c:
        c.headers["Authorization"] = "Bearer k"
        vec = EMB.embed("legal advice")
        hits = c.post("/v1/search", json={"vector": vec, "model": EMB.model, "policy": {"destination": "local"}}).json()["hits"]
        assert hits and hits[0]["labels"]["egress"] == [["local"]]
        assert c.post("/v1/search", json={"vector": vec, "model": EMB.model,
                                          "policy": {"destination": "anthropic"}}).json()["hits"] == []
        r = c.post("/v1/answers", json={"question": "q", "answer": "a", "inputs": [hits[0]["id"]], "transform": "t@1",
                                        "destination": "anthropic"}).json()
        assert r["egress_violation"] == [hits[0]["id"]]
