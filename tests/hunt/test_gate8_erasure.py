"""The RC1 gate's hunt (2026-11-30, Fable), the erasure area: `receipt erase --replay` (M5-09 F3, #263) and the
statements the merge train recomposed with psycopg's `sql` (85cefeaa, a54ea0ca). RECEIPTDB_HUNT=1. A probe that passes
holds; one that fails is a finding. The database probes were written from the code and not run during the hunt (the
shared database was busy): the restore is simulated as `tests/test_erasure_replay.py` simulates it, by running the
erasure in a transaction that is rolled back and keeping its certificate."""

import json

import psycopg
import pytest
from psycopg import sql

from receiptdb import HashEmbedder, Ledger
from receiptdb.ledger import _stage
from receiptdb.replay import replay
from receiptdb.verify import verify_erasure

SCHEMA = "receipt_hunt_gate8_erasure"
L = {"trust": "verified", "license": "internal"}
DANA = "person:dana@example.com"
ERIN = "user:erin@example.com"
NOTE = "hr://dana/note"
TEXT = "Dana's HR note"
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


def restored(led, **erase):
    """The erasure's certificate, with the ledger as it was before the erasure ran: a restore to a point before it."""
    with led.conn.transaction(force_rollback=True):
        cert = led.erase(**erase)
    return cert


def pipeline(led) -> dict:
    """One document through one pipeline: the IDs are the content's, so they are the same in every ledger."""
    note = led.put_source(TEXT, NOTE, {**L, "subjects": [DANA]})
    chunk = led.derive("chunk", TEXT + " (chunk)", [note], "split@1")
    led.embed(chunk, EMB)
    return {"note": note, "chunk": chunk}


@pytest.mark.parametrize("plant", ["events", "subject_candidates"])
def test_a_replay_of_an_erasure_that_listed_no_record_redacts_what_the_original_redacted(led, plant):
    """Finding: an erasure by subject that reaches no record still redacts the subject where no record carries it: the
    events they caused (`_redact_actor`: `by` becomes `by_h`) and a detector's unpromoted candidates (hashed in place).
    Its certificate lists no record, so after a restore `replay` answers `nothing` (ok, exit 0, "nothing to replay")
    without looking at what its hash maps to, and the subject stays in plaintext in the restored events or candidates.
    `verify-erasure` on the same certificate then reports the leftover the replay called nothing."""
    other = led.put_source("the travel policy", "wiki://policy", L)
    if plant == "events":
        led.conn.execute("INSERT INTO events (op, record_id, detail) VALUES ('note', NULL, %s::jsonb)",
                         (json.dumps({"by": ERIN, "by_h": led.hasher.keyed(ERIN)}),))
        left = "SELECT count(*) AS n FROM events WHERE detail->>'by' = %s"
    else:
        led.conn.execute("INSERT INTO subject_candidates (record_id, subject, entity_type) "
                         "VALUES (%s, %s, 'EMAIL_ADDRESS')", (other, ERIN))
        left = "SELECT count(*) AS n FROM subject_candidates WHERE subject = %s"
    cert = restored(led, subject=ERIN, reason="GDPR hunt #1")
    assert not cert.records and not cert.held  # the original reached no record, and redacted the plant
    assert led.conn.execute(left, (ERIN,)).fetchone()["n"] == 1  # the restore brought the plaintext back

    done = replay(led, cert.to_dict())
    remaining = led.conn.execute(left, (ERIN,)).fetchone()["n"]
    check = verify_erasure(led.conn, cert.to_dict(), led.hasher)
    # Either the replay redacts it again, or it doesn't call the certificate done.
    assert remaining == 0 or not done.ok, (done.to_dict(), check.problems)


def test_a_certificate_of_another_tenant_with_the_same_document_and_pipeline_is_refused(led):
    """Finding: the wrong-ledger guard takes any listed record that isn't a source as proof the certificate is this
    ledger's. A derived record's ID is its content too (`record_id`: kind, payload, inputs, transform, model), so two
    tenants that ingested one document through one pipeline share the chunk's ID as they share the source's. A
    certificate of tenant A replayed in tenant B (the wrong --tenant) is then not refused: its subject hash, the same
    in every tenant of a deployment, maps to the subject in B and everything about them in B is erased."""
    pipeline(led)
    cert = restored(led, subject=DANA, reason="GDPR hunt #2")
    other = Ledger.connect(schema=SCHEMA + "_other")  # another tenant: the same subject, the same hasher
    try:
        other.init_schema(reset=True)
        shared = pipeline(other)  # the same document, the same splitter: the same IDs
        own = other.put_source("Dana's medical note, only in this tenant", "hr://dana/medical", {**L, "subjects": [DANA]})
        assert {shared["note"], shared["chunk"]} <= {rid for rid, _ in cert.records}
        done = replay(other, cert.to_dict())
        statuses = {r["id"]: r["status"] for r in other.conn.execute("SELECT id, status FROM records")}
        assert done.outcome == "refused" and statuses[own] == "active", (done.to_dict(), statuses)
    finally:
        other.conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(other.schema())))
        other.close()


def test_the_cascade_stage_is_one_plain_identifier():
    """Holds (no database): a54ea0ca composes the cascade's stage table as `sql.Identifier`. Quoting changes the name
    only if it has upper case, a dot or anything else an unquoted identifier folds or splits; it has none, so the
    statements name the table the f-strings named, and the `_level` index likewise."""
    for name in (_stage("cascade"), _stage("cascade") + "_level", _stage("labels"), _stage("vectors")):
        assert name == name.lower() and name.replace("_", "a").isalnum() and len(name) < 64, name
