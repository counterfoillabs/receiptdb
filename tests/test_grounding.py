"""Grounding checks: an answer's sentences against the passages it was built from."""

import psycopg
import pytest

from receiptdb import Ledger
from receiptdb.grounding import LexicalGrounding, sentences

SCHEMA = "receipt_test_grounding"
L = {"trust": "verified", "license": "internal"}
CLAUSE = ("Globex MSA §14.2 (termination for convenience): either party may terminate the agreement with "
          "ninety (90) days' prior written notice.")


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def test_sentences_dont_split_on_section_numbers_or_decimals():
    text = "Under §14.2 notice is 90 days. Fees rose 3.5% in 2026! Is that final?\nYes"
    assert [text[s:e] for s, e in sentences(text)] == [
        "Under §14.2 notice is 90 days.", "Fees rose 3.5% in 2026!", "Is that final?", "Yes"]


@pytest.mark.parametrize("answer,supported", [
    ("Under §14.2 of the Globex MSA, either party can terminate for convenience with 90 days' written notice.", True),
    ("Under §14.2, either party can terminate for convenience with 60 days' written notice.", False),  # wrong number
    ("Globex owes a two million dollar penalty for early termination.", False),                  # not in the source
    ("Yes.", True),                                                                                # too short to judge
])
def test_lexical_checker(answer, supported):
    g = LexicalGrounding()(answer, [CLAUSE])
    assert (not g.unsupported) is supported


def test_answers_carry_their_grounding_and_ungrounded_ones_are_listed(led):
    src = led.put_source(CLAUSE, "dms://globex-msa", L)
    chunk = led.derive("chunk", CLAUSE, [src], "split@1")
    good = led.record_answer("notice?", "Either party may terminate with ninety days' prior written notice.",
                             [chunk], "agent@1", asked_by="dana", grounding=LexicalGrounding())
    answer = "Either party may terminate with 90 days' notice. Globex must also pay a termination fee of $2m."
    bad = led.record_answer("notice?", answer, [chunk], "agent@1", asked_by="omar", grounding=LexicalGrounding())
    g = led.get(bad)["meta"]["grounding"]
    assert g["grounded"] is False and g["sentences"] == 2 and g["method"] == "lexical@1"
    assert [answer[s:e] for s, e in g["unsupported"]] == ["Globex must also pay a termination fee of $2m."]
    assert led.get(good)["meta"]["grounding"]["grounded"] is True
    [u] = led.ungrounded_answers()
    assert u["answer_id"] == bad and u["asked_by"] == "omar" and u["unsupported"] == ["Globex must also pay a termination fee of $2m."]
    [audit] = [a for a in led.audit_answers() if a["answer_id"] == bad]
    assert audit["grounding"]["grounded"] is False
    # An answer recorded without a check can be checked later, against the same passages.
    later = led.record_answer("notice?", "Globex must pay $2m.", [chunk], "agent@1")
    assert led.check_grounding(later, LexicalGrounding())["grounded"] is False
    assert len(led.ungrounded_answers()) == 2


def test_the_server_checks_answers_and_lists_ungrounded_ones(led, monkeypatch):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    src = led.put_source(CLAUSE, "dms://globex-msa", L)
    chunk = led.derive("chunk", CLAUSE, [src], "split@1")
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as c:  # RECEIPTDB_GROUNDING defaults to lexical
        c.headers["Authorization"] = "Bearer k"
        r = c.post("/v1/answers", json={"question": "q", "answer": "The notice period is 45 days.", "inputs": [chunk],
                                        "transform": "t@1"}).json()
        assert r["grounding"]["grounded"] is False
        assert [a["answer_id"] for a in c.get("/v1/answers/ungrounded").json()["answers"]] == [r["id"]]
        assert c.post(f"/v1/answers/{r['id']}/grounding").json()["grounded"] is False
    monkeypatch.setenv("RECEIPTDB_GROUNDING", "off")
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as c:
        c.headers["Authorization"] = "Bearer k"
        r = c.post("/v1/answers", json={"question": "q", "answer": "x", "inputs": [chunk], "transform": "t@1"}).json()
        assert "grounding" not in r


class HostedChecker(LexicalGrounding):
    """A checker that would send what it checks to a hosted model (`remote`, destination `anthropic`), recording
    what it was sent."""
    remote, destination = True, "anthropic"

    def __init__(self):
        super().__init__()
        self.sent: list[tuple[str, list[str]]] = []

    def __call__(self, answer, passages):
        self.sent.append((answer, passages))
        return super().__call__(answer, passages)


def test_a_model_checker_is_sent_nothing_whose_egress_labels_dont_allow_it(led):
    """Review GB-6: `docs/configuration.md` says content sent to the model is filtered by its egress labels, and the
    grounding model was sent every passage. A passage, or the answer (which carries its inputs' labels), whose egress
    doesn't allow the checker's model is withheld: the answer is checked here, lexically, and the verdict says so."""
    kept = led.derive("chunk", CLAUSE, [led.put_source(CLAUSE, "dms://privileged", {**L, "egress": ["local"]})], "split@1")
    open_ = led.derive("chunk", CLAUSE, [led.put_source(CLAUSE, "dms://open", L)], "split@1")
    checker = HostedChecker()
    answer = "Either party may terminate with ninety days' prior written notice."
    rid = led.record_answer("notice?", answer, [kept], "agent@1", grounding=checker)
    g = led.get(rid)["meta"]["grounding"]
    assert checker.sent == [] and g["method"] == "lexical@1" and g["grounded"] is True
    assert g["withheld"] == {"destination": "anthropic", "records": [kept]}
    assert led.check_grounding(rid, checker)["withheld"]["records"] == sorted([kept, rid])  # the answer is local too
    assert checker.sent == []
    # Passages the model may see go to it as before
    other = led.record_answer("notice?", answer, [open_], "agent@1", grounding=checker)
    assert checker.sent == [(answer, [CLAUSE])] and "withheld" not in led.get(other)["meta"]["grounding"]
    # An in-process checker sends nothing: no destination, nothing withheld
    assert "withheld" not in led.check_grounding(rid, LexicalGrounding())


def test_the_servers_model_grounding_sends_no_passage_its_labels_keep_local(led, monkeypatch):
    """GB-6 through the routes that call a remote checker with no connection held: `POST /v1/answers`, the recheck,
    and a re-answer."""
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb import server
    from receiptdb.server import create_app
    checker = HostedChecker()
    monkeypatch.setattr(server, "_grounding_from_env", lambda: checker)
    kept = led.derive("chunk", CLAUSE, [led.put_source(CLAUSE, "dms://privileged", {**L, "egress": ["local"]})], "split@1")
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as c:
        c.headers["Authorization"] = "Bearer k"
        r = c.post("/v1/answers", json={"question": "q", "answer": "The notice period is ninety days' written notice.",
                                        "inputs": [kept], "transform": "t@1", "destination": "local"}).json()
        assert r["grounding"]["withheld"]["records"] == sorted([kept, r["id"]]) and "egress_violation" not in r
        assert c.post(f"/v1/answers/{r['id']}/grounding").json()["withheld"]["destination"] == "anthropic"
    assert checker.sent == []
