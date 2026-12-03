"""Re-answering follow-ups against the current sources, and telling people only when the answer changed."""

import psycopg
import pytest

from receiptdb import Ledger, ReceiptError
from tests.helpers import settle

SCHEMA = "receipt_test_reanswer"
L = {"trust": "verified", "license": "internal"}
URI = "dms://globex-msa"


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def version(led, paragraphs):
    src = led.put_source_ref(URI, L)
    parts = [led.derive("part", t, [src], "version:paragraph@1", meta={"source": URI}) for t in paragraphs]
    chunks = [led.derive("chunk", t, [p], "chunker:paragraph@1") for t, p in zip(paragraphs, parts)]
    led.supersede_parts(URI, parts, reason="amended")
    return chunks


def passage_answer(question, passages):  # an extractive stand-in for the model
    return passages[0]["payload"]


def test_follow_ups_are_re_answered_and_only_changes_count(led):
    notice, liability = version(led, ["§14.2 notice: 90 days.", "§9.1 liability: 12 months of fees."])
    a1 = led.record_answer("notice period?", "§14.2 notice: 90 days.", [notice], "agent@1", asked_by="dana")
    a2 = led.record_answer("liability cap?", "§9.1 liability: 12 months of fees.", [liability], "agent@1", asked_by="lee")
    a3 = led.record_answer("both?", "§14.2 notice: 90 days.", [notice, liability], "agent@1", asked_by="omar")
    version(led, ["§14.2 notice: 60 days.", "§9.1 liability: 12 months of fees."])
    assert {f["answer_id"] for f in led.followups()} == {a1, a3}  # lee's answer didn't depend on §14.2

    report = led.reanswer_followups(passage_answer, "agent@2")
    changed = {r["answer_id"]: r for r in report["changed"]}
    assert set(changed) == {a1, a3} and not report["unchanged"]
    dana = changed[a1]
    assert dana["asked_by"] == "dana" and dana["new_answer"] == "§14.2 notice: 60 days."
    assert {"op": "removed", "text": "90"} in dana["diff"] and {"op": "added", "text": "60"} in dana["diff"]
    new = led.get(dana["new_answer_id"])
    assert new["status"] == "active" and new["meta"]["reanswer_of"] == a1 and new["meta"]["asked_by"] == "dana"
    assert led.current_versions(a1) == [dana["new_answer_id"]]      # the old answer points to the new one
    assert led.followups() == []                                     # nothing left to follow up
    assert {f["answer_id"] for f in led.followups(include_resolved=True)} == {a1, a3}
    settle(led)
    events = [e for e in led.events() if e["op"] == "reanswer"]
    assert {e["detail"]["answer"] for e in events} == {a1, a3} and "dana" not in str(events)
    assert a2 not in {e["detail"]["answer"] for e in events}


def test_an_unchanged_answer_is_not_reported_as_changed(led):
    (notice,) = version(led, ["§14.2 notice: 90 days."])
    old = led.record_answer("notice?", "Notice is 90 days.", [notice], "agent@1", asked_by="dana")
    version(led, ["§14.2 notice: ninety days (90), unchanged."])
    result = led.reanswer(old, "notice is 90 days", "agent@2")          # same words, different case/punctuation
    assert result["changed"] is False
    (notice2,) = version(led, ["§14.2 notice: 30 days."])
    [f] = led.followups()
    result = led.reanswer(f["answer_id"], "Notice is 30 days.", "agent@2", same=lambda a, b: False)
    assert result["changed"] is True


def test_withdrawn_sources_and_failures_are_reported(led):
    (notice,) = version(led, ["§14.2 notice: 90 days."])
    old = led.record_answer("notice?", "90 days", [notice], "agent@1", asked_by="dana")
    led.retract(URI, "contract terminated")
    report = led.reanswer_followups(passage_answer, "agent@2")
    assert [f["answer_id"] for f in report["withdrawn"]] == [old] and not report["changed"]
    with pytest.raises(ReceiptError, match="withdrawn"):
        led.reanswer(old, "x", "agent@2")


def test_a_failing_handler_doesnt_stop_the_rest(led):
    (notice,) = version(led, ["§14.2 notice: 90 days."])
    a = led.record_answer("q1", "90 days", [notice], "agent@1", asked_by="dana")
    b = led.record_answer("q2", "90 days", [notice], "agent@1", asked_by="omar")
    version(led, ["§14.2 notice: 60 days."])

    def flaky(question, passages):
        if question == "q1":
            raise RuntimeError("model timed out")
        return passages[0]["payload"]
    report = led.reanswer_followups(flaky, "agent@2")
    assert [f["answer_id"] for f in report["failed"]] == [a] and [r["answer_id"] for r in report["changed"]] == [b]
    assert [f["answer_id"] for f in led.followups()] == [a]   # still to do


def test_reanswer_over_http(led):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.client import ReceiptClient
    from receiptdb.server import create_app
    (notice,) = version(led, ["§14.2 notice: 90 days."])
    old = led.record_answer("notice?", "Notice is 90 days.", [notice], "agent@1", asked_by="dana")
    version(led, ["§14.2 notice: 60 days."])
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as http:
        c = ReceiptClient(api_key="k", http=http)
        r = c.reanswer(old, "Notice is 60 days.", "agent@2")
        assert r["changed"] and r["asked_by"] == "dana" and c.get(r["new_answer_id"])["status"] == "active"
        assert c.followups() == []


def test_cli_reanswers_with_the_configured_model(led, capsys, monkeypatch):
    from receiptdb import cli
    from tests import isolation
    from tests.test_llm import ScriptedChat
    (notice,) = version(led, ["§14.2 notice: 90 days."])
    led.record_answer("notice period?", "Notice is 90 days.", [notice], "agent@1", asked_by="dana")
    version(led, ["§14.2 notice: 60 days."])
    chat = ScriptedChat({"answer": "Notice is 60 days.", "used": [1]}, {"same": False}, name="ollama:llama3.3")
    monkeypatch.setattr(cli, "_chat", lambda spec: chat)
    cli.main(["--schema", isolation.scoped(SCHEMA), "follow-up", "--reanswer"])
    out = capsys.readouterr().out
    assert "CHANGED" in out and "dana" in out and "[-90-]{+60+}" in out and "1 changed" in out


def test_cli_lists_resolved_follow_ups_on_request(led, capsys):
    from receiptdb import cli
    from tests import isolation
    (notice,) = version(led, ["§14.2 notice: 90 days."])
    old = led.record_answer("notice period?", "Notice is 90 days.", [notice], "agent@1", asked_by="dana")
    version(led, ["§14.2 notice: 60 days."])
    new = led.reanswer(old, "Notice is 60 days.", "agent@2")["new_answer_id"]
    cli.main(["--schema", isolation.scoped(SCHEMA), "follow-up"])
    assert "no answers need following up" in capsys.readouterr().out
    cli.main(["--schema", isolation.scoped(SCHEMA), "follow-up", "--include-resolved"])
    out = capsys.readouterr().out
    assert "dana" in out and f"re-answered: {new[:12]}" in out


def test_a_reanswer_keeps_the_old_answers_restrictions(led):
    """Audit F-11: the new answer repeats the old question, so it can't be more readable than the old
    answer, whatever inputs it's built on."""
    from receiptdb import Policy
    secret = led.put_source("Layoffs are planned in Q3", "fin://plan",
                            {"trust": "verified", "license": "internal", "readers": ["group:finance"]})
    old = led.record_answer("are layoffs planned?", "yes, in Q3", [secret], "agent@1", asked_by="fiona")
    public = led.put_source("The handbook", "kb://handbook", {"trust": "verified", "license": "internal"})
    new = led.reanswer(old, "see the handbook", "agent@2", inputs=[public])["new_answer_id"]
    assert led.get(new)["acl"] == [["group:finance"]]
    assert not [r for r in led.list_records(kind="answer", policy=Policy()) if r["id"] == new]


def test_a_follow_up_is_listed_once_and_only_while_its_latest_change_stands(led):
    """M2-15: follow-ups come from status_history (migration 0008). An answer retracted, restored and retracted
    again is listed once; one restored isn't listed; its listing follows its latest change."""
    src = led.put_source("The notice period is 90 days.", "dms://contract", L)
    chunk = led.derive("chunk", "The notice period is 90 days.", [src], "split@1")
    answer = led.record_answer("notice?", "90 days", [chunk], "agent@1", asked_by="dana")
    led.retract_ids([answer], "first")
    assert [f["answer_id"] for f in led.followups()] == [answer]
    led.conn.execute("UPDATE records SET status = 'active', status_reason = NULL, status_changed_at = now() WHERE id = %s",
                     (answer,))  # restored
    assert led.followups() == []
    led.retract_ids([answer], "second")
    (f,) = led.followups()
    assert f["answer_id"] == answer and f["reason"] == "second"



def test_two_changes_in_one_transaction_list_the_answer_once(led):
    """Retracted, restored and retracted again inside one transaction, the three history rows share an `at`;
    the answer is still one follow-up."""
    src = led.put_source("The notice period is 90 days.", "dms://contract2", L)
    chunk = led.derive("chunk", "The notice period is 90 days.", [src], "split@1")
    answer = led.record_answer("notice?", "90 days", [chunk], "agent@1", asked_by="dana")
    with led.conn.transaction():
        led.retract_ids([answer], "first")
        led.conn.execute("UPDATE records SET status = 'active', status_reason = NULL, status_changed_at = now() WHERE id = %s",
                         (answer,))
        led.retract_ids([answer], "second")
    assert [f["answer_id"] for f in led.followups()] == [answer]
