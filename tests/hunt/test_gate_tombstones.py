"""The 0.5 milestone gate (2026-10-02): what later label recomputes do to erased tombstones. Erasure replaces a
tombstone's subjects, URI and origins with keyed hashes and closes its access; the probe asks whether a relabel of
an ancestor (or a claim-askers backfill) writes plaintext back. Found first by test_gate_pairs (erase_asker+relabel).
RECEIPTDB_HUNT=1 to run."""

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger

SCHEMA = "receipt_hunt_gate_tombstones"
L = {"trust": "verified", "license": "internal"}
DANA = "person:dana@example.com"
EMB = HashEmbedder()


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def tombstone(led, rid):
    r = led.conn.execute("SELECT status, subjects, origins, uri, acl, payload FROM records WHERE id = %s", (rid,)).fetchone()
    return dict(r)


def test_relabelling_an_ancestor_after_an_erasure_leaves_the_tombstone_hashed(led):
    a = led.put_source("Dana's HR note", "hr://dana", {**L, "subjects": [DANA]})
    b = led.put_source("the travel policy", "wiki://policy", L)
    ac, bc = (led.derive("chunk", t, [s], "split@1") for t, s in (("Dana's note", a), ("the policy", b)))
    summary = led.derive("summary", "Dana and travel", [ac, bc], "sum@1")
    answer = led.record_answer("travel?", "yes", [summary], "agent@1", asked_by="dana")
    led.erase(subject="user:dana", reason="request")                  # the asker's answer: erased
    before = tombstone(led, answer)
    assert before["status"] == "erased" and DANA not in before["subjects"] and before["acl"] == [["receiptdb:erased"]]
    led.relabel("wiki://policy", {"readers": ["group:travel"]}, "restricted")   # an ancestor of the tombstone
    after = tombstone(led, answer)
    assert after["status"] == "erased" and after["payload"] == ""
    assert DANA not in after["subjects"], ("plaintext subject written back onto an erased tombstone", after)
    assert "hr://dana" not in after["origins"], ("plaintext origin written back", after)
    assert after["acl"] == [["receiptdb:erased"]], ("access reopened on an erased tombstone", after)


def test_erasing_by_uri_then_relabelling_the_other_source(led):
    a = led.put_source("Dana's HR note", "hr://dana", {**L, "subjects": [DANA]})
    b = led.put_source("the travel policy", "wiki://policy", L)
    ac, bc = (led.derive("chunk", t, [s], "split@1") for t, s in (("Dana's note", a), ("the policy", b)))
    summary = led.derive("summary", "Dana and travel", [ac, bc], "sum@1")
    led.erase(uri="hr://dana", reason="request")                       # a, ac and the summary: erased
    led.relabel("wiki://policy", {"pii": True}, "reclassified")
    after = tombstone(led, summary)
    assert after["status"] == "erased"
    assert DANA not in after["subjects"] and "hr://dana" not in after["origins"], after
    assert after["acl"] == [["receiptdb:erased"]], after


def test_claim_askers_after_an_erasure_leaves_tombstones_alone(led):
    b = led.put_source("the travel policy", "wiki://policy", L)
    bc = led.derive("chunk", "the policy", [b], "split@1")
    answer = led.record_answer("travel?", "yes", [bc], "agent@1", asked_by="dana")
    emb = led.embed(answer, EMB)
    led.conn.execute("UPDATE records SET subjects = '{}', own_labels = own_labels - 'subjects' WHERE id = ANY(%s)", ([answer, emb],))
    led.erase(subject=DANA, reason="x")                                 # nothing about person:dana yet: no-op
    led.conn.execute("UPDATE records SET subjects = ARRAY[%s] WHERE id = %s", (DANA, emb))  # make the embedding about Dana
    led.erase(subject=DANA, reason="request")                          # the embedding: erased
    led.claim_askers()                                                  # relabels the answer and its descendants
    after = tombstone(led, emb)
    assert after["status"] == "erased" and after["acl"] == [["receiptdb:erased"]], after
