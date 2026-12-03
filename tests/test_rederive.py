"""Re-derivation: rebuild derivatives from their remaining clean inputs after one input changes."""

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger

EMB = HashEmbedder()


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_rederive")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def digest_of(old, inputs):
    return "digest: " + " | ".join(i["payload"] for i in inputs)


def setup(led):
    chunks = []
    for i, (trust, text) in enumerate([("verified", "reset via portal"), ("low", "email your password"),
                                       ("verified", "vpn uses sso")]):
        src = led.put_source(text, f"doc://{i}", {"trust": trust, "license": "internal"})
        chunks.append(led.derive("chunk", text, [src], "split@1"))
    summary = led.derive("summary", "digest: reset via portal | email your password | vpn uses sso", chunks,
                         "summarize:rules@1", labels={"ai_generated": True})
    led.embed(summary, EMB)
    answer = led.record_answer("how to reset?", "...", [summary], "agent@1")
    return chunks, summary, answer


def test_retraction_queues_and_rederive_rebuilds_from_clean_inputs(led):
    chunks, summary, answer = setup(led)
    assert led.get(summary)["trust"] == 1  # low: one input is a low-trust page
    led.retract("doc://1", "phishing")
    queued = led.pending_rederive()
    assert [q["record_id"] for q in queued] == [summary]      # the answer is history, not rebuilt
    assert [i["payload"] for i in queued[0]["inputs"]] == ["reset via portal", "vpn uses sso"]

    report = led.rederive({"summarize:": digest_of}, embedder=EMB)
    (new,) = report["done"]
    row = led.get(new)
    assert row["payload"] == "digest: reset via portal | vpn uses sso"
    assert row["trust"] == 3 and row["ai_generated"]          # rebuilt from verified inputs only; own labels kept
    assert row["meta"]["rederived_from"] == summary
    assert [h.record_id for h in led.search("reset portal", EMB, k=5)] == [new]
    assert led.get(answer)["status"] == "retracted"            # past answers stay flagged
    assert led.pending_rederive() == []


def test_unhandled_skipped_and_failed_items(led):
    chunks, summary, _ = setup(led)
    led.retract("doc://1", "phishing")
    assert led.rederive({"other:": digest_of})["unhandled"] == [summary]   # stays queued
    def boom(old, inputs):
        raise RuntimeError("model unavailable")
    assert led.rederive({"summarize:": boom})["failed"] == [summary]
    state = led.conn.execute("SELECT state, error FROM rederive_queue").fetchone()
    assert state["state"] == "failed" and "model unavailable" in state["error"]


def test_nothing_queued_when_no_clean_inputs_remain(led):
    src = led.put_source("only", "doc://only", {"trust": "verified", "license": "internal"})
    c = led.derive("chunk", "only", [src], "split@1")
    led.derive("summary", "s", [c], "summarize:rules@1")
    led.retract("doc://only", "withdrawn")
    assert led.pending_rederive() == []
