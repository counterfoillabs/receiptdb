"""The 0.6 milestone gate (2026-10-05): access and principal-construction probes over what 0.6 added. Each test
either passes (a probe that held) or demonstrates a finding recorded in `internal/findings.md`, section AV; the
docstring says which. RECEIPTDB_HUNT=1 to run."""

import json

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy
from tests.hunt.test_gate_leftovers import DANA, L, scenario

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from receiptdb.server import create_app  # noqa: E402

SCHEMA = "receipt_hunt_gate3_paths"
KEY = "test-key"


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


@pytest.fixture
def api(led):
    with TestClient(create_app(schema=SCHEMA, api_key=KEY)) as client:
        client.headers["Authorization"] = f"Bearer {KEY}"
        yield client


# ------------------------------------------------------------------ access


def test_verdicts_are_read_as_the_record_is(api, led):
    """`GET /v1/records/{rid}/verdicts` (M3-11) answers 404 to a reader the quarantined source doesn't admit, as the
    record itself does; a reader it admits gets the verdicts. Held."""
    from receiptdb.scanners import injection_heuristics
    from tests.test_quarantine import POISON
    led.scanners = [injection_heuristics]
    rid = led.put_source(POISON, "memo://1", {**L, "readers": ["group:hr"]})
    assert led.get(rid)["status"] == "quarantined"
    assert api.get(f"/v1/records/{rid}/verdicts", params={"principals": "group:eng"}).status_code == 404
    r = api.get(f"/v1/records/{rid}/verdicts", params={"principals": "group:hr"})
    assert r.status_code == 200 and r.json()["verdicts"][0]["outcome"] == "flagged"
    assert api.get(f"/v1/records/{rid}/verdicts").status_code == 200  # the API key bypasses


def test_the_subjects_access_response_names_no_third_party(led):
    """The right of access (M3-09, `POST /v1/dsr/access`) is given to the data subject: `subject_access` says it
    carries no other subject's identifier, no reader or principal, and an answer's asker only when it is the subject.
    An approved answer about the subject carries its approval in `meta` (`approved_by`, the reviewer's `note`): the
    approver is a third party, and the note is the reviewer's, not the subject's. Finding AV-3."""
    scenario(led)
    out = led.subject_access(DANA)
    dump = json.dumps(out)
    assert "manager" not in dump, "the asker of another's question is named"
    assert "reviewer" not in dump, "the approver is named in the subject's form"


def test_a_store_lists_only_the_namespaces_its_reader_may_see(led):
    """LangGraph namespaces (M3-12) under a reader's policy: alice's store lists no namespace of bob's, whose items
    are readable by him alone; a namespace naming a person is itself about them. Held."""
    pytest.importorskip("langgraph.store.base")
    from receiptdb.integrations.langgraph import ReceiptStore
    labels = lambda ns, key, value: {**L, "readers": [f"user:{ns[1]}"], "subjects": [f"user:{ns[1]}"]}  # noqa: E731
    store = ReceiptStore(led, index={"embed": HashEmbedder(), "fields": ["text"]}, labels=labels)
    store.put(("memories", "alice"), "diet", {"text": "vegetarian"})
    store.put(("memories", "bob"), "diet", {"text": "omnivore"})
    alice = store.with_policy(Policy(principals=("user:alice",)))
    assert alice.list_namespaces() == [("memories", "alice")]
    assert [i.key for i in alice.search(("memories",))] == ["diet"]
    assert alice.get(("memories", "bob"), "diet") is None
    assert [i.namespace for i in alice.search(("memories",), query="food")] == [("memories", "alice")]
    everyone = store.with_policy(Policy(principals=()))
    assert everyone.list_namespaces() == []


# ------------------------------------------------------------------ principal construction


NASTY = ["bob", "alice/bob", "../bob", "%2F", "a%2Fb", "", "ümlaut ü", "a b", "a:b", "group:id:x", "user:alice", "/", "//", "a\\b", "a?b=c#d"]


def test_store_keys_and_namespaces_round_trip_and_never_escape(led):
    """A LangGraph key or namespace part, however spelt, names exactly the item it was written as: the URI round-trips
    and a key never lands under another namespace (M3-12). Held."""
    pytest.importorskip("langgraph.store.base")
    from receiptdb.integrations.langgraph import ReceiptStore
    store = ReceiptStore(led, labels={**L, "readers": ["*"]})
    for part in NASTY:
        # LangGraph itself refuses a namespace label holding a period or empty; the store's own mapping takes any.
        spaces = [("memories", "alice")] + ([("memories", "alice", part), (part, "alice")] if part and "." not in part else [])
        for ns in spaces:
            for key in (part, "diet"):
                uri = store.uri(ns, key)
                assert store._split(uri) == (ns, key), (ns, key, uri)
                assert uri.startswith(store._ns_prefix(ns))
                assert not uri.startswith(store._ns_prefix(("memories", "bob"))) or ns[:2] == ("memories", "bob")
    # Written and read back as themselves, under their own namespace only.
    for part in NASTY:
        store.put(("memories", "alice"), part or "empty", {"text": part})
    items = store.search(("memories", "alice"), limit=100)
    assert sorted(i.key for i in items) == sorted(p or "empty" for p in NASTY)
    assert all(i.namespace == ("memories", "alice") for i in items)
    assert store.search(("memories", "bob"), limit=100) == []
    assert store.search(("memories", "alice", "bob"), limit=100) == []
    assert store.list_namespaces() == [("memories", "alice")]


def test_a_dsr_erasure_reaches_an_identifier_spelt_in_another_case(api, led):
    """A data-subject identifier is an opaque string (`person:<id>`), compared exactly; `user:` principals lowercase an
    email, subjects don't. A DSR platform (M3-09, M3-24) sends the email as its system of record spells it, the writer
    may have spelt it otherwise, and the target answers 204 "nothing names them": the platform marks the request done
    with the data still there. Finding AV-4 (a question of design: exact identifiers were the rule before 0.6; the DSR
    target's 204 turns a miss into a completed request)."""
    led.put_source("Alice's ticket", "ticket://1", {**L, "subjects": ["person:Alice@Example.com"]})
    r = api.post("/v1/dsr/erasure", json={"subject": "person:alice@example.com", "reason": "data subject request"})
    assert r.status_code == 200, (r.status_code, "the request was answered as if nothing named the subject")
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE status <> 'erased' AND subjects <> '{}'").fetchone()["n"] == 0
