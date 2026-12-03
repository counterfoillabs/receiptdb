"""Replaying erasure certificates after a restore (roadmap M5-09 F3): `receipt erase --replay <certificate>…`.

A restore to a point before an erasure is simulated by running the erasure inside a transaction that is rolled back,
keeping its certificate: the ledger is then exactly as it was before the erasure, and the operator holds a certificate
whose subject is only a keyed hash. No test gives the replay the subject in plaintext."""

import hashlib
import json

import psycopg
import pytest
from psycopg import sql

from receiptdb import HashEmbedder, Ledger
from receiptdb.cli import main
from receiptdb.hashing import Hasher
from receiptdb.ledger import ReceiptError
from receiptdb.replay import replay, subjects_for
from receiptdb.verify import verify_erasure
from tests.helpers import table_contents

SCHEMA = "receipt_test_erasure_replay"
L = {"trust": "verified", "license": "internal"}
DANA = "person:dana@example.com"
BOB = "person:bob@example.com"
NOTE = "hr://dana/note"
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


def corpus(led, text: str = "Dana's HR note") -> dict:
    note = led.put_source(text, NOTE, {**L, "subjects": [DANA]})
    other = led.put_source("the travel policy", "wiki://policy", L)
    chunk = led.derive("chunk", text + " (chunk)", [note], "split@1")
    led.embed(chunk, EMB)
    summary = led.derive("summary", "Dana and the policy", [chunk, other], "sum@1")
    led.record_answer("Dana's leave?", "May", [summary], "agent@1", asked_by="manager")
    return {"note": note, "chunk": chunk, "summary": summary, "other": other}


def restored(led, **erase):
    """The erasure's certificate, with the ledger as it was before the erasure ran: a restore to a point before it."""
    with led.conn.transaction(force_rollback=True):
        cert = led.erase(**erase)
    return cert


def live(led, subject: str = DANA) -> int:
    return led.conn.execute("SELECT count(*) AS n FROM records WHERE subjects @> ARRAY[%s]::text[] AND status <> 'erased'",
                            (subject,)).fetchone()["n"]


def save(tmp_path, cert, name: str = "cert.json", for_subject: bool = False) -> str:
    path = tmp_path / name
    path.write_text(json.dumps(cert.to_dict(for_subject=for_subject) if hasattr(cert, "to_dict") else cert))
    return str(path)


def redigest(cert: dict) -> dict:
    """A certificate edited for a test, with its digest made to match again (as a genuine one of that content would)."""
    body = {k: v for k, v in cert.items() if k != "digest"}
    return {**body, "digest": hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()}


def unnamed(cert) -> dict:
    """The certificate as one from before it named its ledger (GA-2): no `ledger`, its digest as that one's was."""
    body = cert.to_dict() if hasattr(cert, "to_dict") else cert
    return redigest({k: v for k, v in body.items() if k != "ledger"})


def test_a_replay_erases_again_what_a_restore_brought_back(led):
    ids = corpus(led)
    cert = restored(led, subject=DANA, reason="GDPR #1", request_id="dsr-1")
    assert cert.scope.get("dsr_request") == "dsr-1" and live(led) >= 2  # the restore brought Dana back
    erased = {rid for rid, _ in cert.records}
    assert {ids["note"], ids["chunk"], ids["summary"]} <= erased

    done = replay(led, cert.to_dict())
    assert done.outcome == "replayed" and done.subjects == [DANA], done.to_dict()
    assert live(led) == 0
    statuses = {r["id"]: r["status"] for r in led.conn.execute("SELECT id, status FROM records WHERE id = ANY(%s)",
                                                                (sorted(erased),))}
    assert set(statuses.values()) == {"erased"}
    again = done.erasures[0]
    assert again.reason.startswith(f"replay of certificate {cert.id}: GDPR #1")
    assert "dsr_request" not in again.scope  # the platform was told once: never again
    assert not led.conn.execute("SELECT 1 FROM dsr_requests").fetchall()
    # The original certificate verifies against the ledger now, with no subject given.
    assert verify_erasure(led.conn, cert.to_dict(), led.hasher).ok

    # A second replay finds nothing left, writes nothing, and says so.
    before = table_contents(led)
    second = replay(led, cert.to_dict())
    assert second.outcome == "already_erased" and second.ok
    assert table_contents(led) == before


def test_the_dry_run_lists_what_each_certificate_maps_to_and_erases_nothing(led, tmp_path, capsys):
    corpus(led)
    cert = restored(led, subject=DANA, reason="GDPR #2")
    path = save(tmp_path, cert)
    before = table_contents(led)
    assert main(["--schema", SCHEMA, "erase", "--replay", path, "--dry-run"]) in (None, 0)
    out = capsys.readouterr().out
    # Counted, with the hash and what it would erase by kind; no identifier in plaintext (the report may go to logs).
    assert "maps to 1 identifier" in out and cert.scope["subject_hash"] in out and "would erase" in out, out
    assert DANA not in out and "listed records here" in out
    assert main(["--schema", SCHEMA, "erase", "--replay", path, "--dry-run", "--json"]) in (None, 0)
    one = json.loads(capsys.readouterr().out)["replays"][0]
    assert one["outcome"] == "would_replay" and one["matched"] == 1 and "subjects" not in one
    assert one["hash"] == cert.scope["subject_hash"] and one["by_kind"] and one["present"] == one["listed"] > 0
    assert one["erasures"] and not one["erasures"][0]["committed"]
    # Only --show-identifiers names them.
    assert main(["--schema", SCHEMA, "erase", "--replay", path, "--dry-run", "--show-identifiers"]) in (None, 0)
    assert DANA in capsys.readouterr().out
    assert main(["--schema", SCHEMA, "erase", "--replay", path, "--dry-run", "--json", "--show-identifiers"]) in (None, 0)
    assert json.loads(capsys.readouterr().out)["replays"][0]["subjects"] == [DANA]
    assert table_contents(led) == before

    assert main(["--schema", SCHEMA, "erase", "--replay", path, "--json"]) in (None, 0)
    one = json.loads(capsys.readouterr().out)["replays"][0]
    assert one["outcome"] == "replayed" and "subjects" not in one
    assert live(led) == 0


@pytest.mark.parametrize("for_subject", [False, True], ids=["operator-form", "subject-form"])
def test_a_uri_erasure_replays_from_either_form(led, for_subject):
    ids = corpus(led)
    cert = restored(led, uri=NOTE, reason="GDPR #3")
    form = cert.to_dict(for_subject=for_subject)
    assert ("uri" in form["scope"]) is not for_subject  # the subject's form carries only the URI's keyed hash
    done = replay(led, form)
    assert done.outcome == "replayed" and done.uris == [NOTE], done.to_dict(plaintext=True)
    assert led.conn.execute("SELECT status FROM records WHERE id = %s", (ids["note"],)).fetchone()["status"] == "erased"
    assert led.conn.execute("SELECT status FROM records WHERE id = %s", (ids["other"],)).fetchone()["status"] == "active"
    assert not led.conn.execute("SELECT 1 FROM records WHERE uri = %s OR %s = ANY(origins)", (NOTE, NOTE)).fetchall()


def test_a_hold_missing_after_the_restore_refuses_the_replay_unless_forced(led, tmp_path, capsys):
    corpus(led)
    with led.conn.transaction(force_rollback=True):  # the hold and the erasure both after the backup
        hold = led.place_hold("Doe v. Acme", subject=DANA, reason="litigation")
        cert = led.erase(subject=DANA, reason="GDPR #4")
    assert cert.held, "the hold kept Dana's records"
    before = table_contents(led)
    done = replay(led, cert.to_dict())
    assert done.outcome == "refused" and hold["id"] in done.why and "--force" in done.why, done.why
    assert table_contents(led) == before

    path = save(tmp_path, cert)
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "erase", "--replay", path])
    assert e.value.code == 1 and "refused" in capsys.readouterr().out
    assert main(["--schema", SCHEMA, "erase", "--replay", path, "--force"]) in (None, 0)
    assert "--force" in capsys.readouterr().out
    assert live(led) == 0
    # The new erasure's reason records that it was forced, and why.
    reasons = [r["r"] for r in led.conn.execute("SELECT detail->>'reason' AS r FROM events WHERE op = 'erase'")]
    assert any("(forced:" in r and hold["id"] in r for r in reasons), reasons


def test_force_is_for_one_certificate_at_a_time(led, tmp_path, capsys):
    corpus(led)
    one = save(tmp_path, restored(led, subject=DANA, reason="GDPR #4b"), "one.json")
    two = save(tmp_path, restored(led, uri=NOTE, reason="GDPR #4c"), "two.json")
    for flag in ("--force", "--this-ledger"):
        with pytest.raises(SystemExit) as e:
            main(["--schema", SCHEMA, "erase", "--replay", one, two, flag])
        assert e.value.code == 2 and flag in capsys.readouterr().err
    assert live(led) > 0


def test_a_hold_placed_again_keeps_what_it_kept(led):
    corpus(led)
    with led.conn.transaction(force_rollback=True):
        led.place_hold("Doe v. Acme", subject=DANA, reason="litigation")
        cert = led.erase(subject=DANA, reason="GDPR #5")
    led.place_hold("Doe v. Acme", subject=DANA, reason="litigation, placed again after the restore")  # a new ID
    done = replay(led, cert.to_dict())
    assert done.ok and done.outcome == "replayed", done.to_dict()
    held = {h["id"] for h in cert.held}
    assert {r["status"] for r in led.conn.execute("SELECT status FROM records WHERE id = ANY(%s)", (sorted(held),))} \
        == {"held"}
    assert done.erasures[0].held


def test_a_certificate_of_another_ledger_is_refused(led):
    corpus(led)
    cert = restored(led, subject=DANA, reason="GDPR #6")
    other = Ledger.connect(schema=SCHEMA + "_other")  # another tenant: the same subject, the same hasher
    try:
        other.init_schema(reset=True)
        corpus(other, text="Dana's other note, in another tenant")
        before = live(other)
        done = replay(other, cert.to_dict())  # it names its ledger: refused before its records are read
        assert done.outcome == "refused" and "names another ledger" in done.why and SCHEMA in done.why, done.why
        # A certificate from before it named its ledger: judged by its records, as before.
        done = replay(other, unnamed(cert))
        assert done.outcome == "refused" and "none of the" in done.why and "this ledger" in done.why, done.why
        assert live(other) == before > 0
        # The same document in both: its source has one ID in each (an ID is its content), and nothing else of the
        # certificate's is here. A source alone is no evidence of the ledger.
        other.init_schema(reset=True)
        other.put_source("Dana's HR note", NOTE, {**L, "subjects": [DANA]})
        done = replay(other, unnamed(cert))
        assert done.outcome == "refused" and "only 1 source" in done.why and done.present == 1, done.to_dict()
        assert live(other) == 1
    finally:
        other.conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(other.schema())))
        other.close()


def test_a_hash_with_more_layers_than_this_process_knows_is_an_error(led, tmp_path, capsys):
    corpus(led)
    cert = restored(led, subject=DANA, reason="GDPR #7").to_dict()
    rotated = Hasher(tuple(b"s%d" % i for i in range(led.hasher.layers + 1)))  # a rotation this process wasn't told of
    cert = redigest({**cert, "scope": {**cert["scope"], "subject_hash": rotated.keyed(DANA)}})
    done = replay(led, cert)
    assert done.outcome == "refused" and "secret layer" in done.why, done.why  # an error, not "no subject here"
    assert live(led) > 0
    check = verify_erasure(led.conn, cert, led.hasher)
    assert any("can't be matched" in p for p in check.problems), check.problems
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "erase", "--replay", save(tmp_path, cert)])
    assert e.value.code == 1 and "secret layer" in capsys.readouterr().out


def test_a_certificate_from_before_a_rotation_still_maps(led):
    corpus(led)
    led.hasher = Hasher((b"s1",))
    cert = restored(led, subject=DANA, reason="GDPR #8")
    assert cert.scope["subject_hash"].startswith("hmac1:")
    led.hasher = Hasher((b"s1", b"s2"))  # rotated since
    assert subjects_for(led.conn, led.hasher, cert.scope["subject_hash"]) == [DANA]
    assert replay(led, cert.to_dict()).outcome == "replayed" and live(led) == 0


def test_a_certificate_that_maps_to_nothing_with_a_listed_record_live_is_reported(led):
    ids = corpus(led)
    cert = restored(led, subject=DANA, reason="GDPR #9")
    led.conn.execute("UPDATE records SET subjects = '{}' WHERE subjects @> ARRAY[%s]::text[]", (DANA,))
    done = replay(led, cert.to_dict())
    assert done.outcome == "live" and not done.ok and ids["note"] in done.live, done.to_dict()


@pytest.mark.parametrize("edit", [{"compacted": True}, {"scope": {"candidates": {"promoted": 2}}}],
                         ids=["compacted", "promoted"])
def test_the_replay_runs_as_the_original_ran(led, monkeypatch, edit):
    corpus(led)
    cert = restored(led, subject=DANA, reason="GDPR #10", request_id="dsr-2").to_dict()
    cert = redigest({**cert, **edit, "scope": {**cert["scope"], **edit.get("scope", {})}})
    calls, compactions, erase, compact = [], [], led.erase, led.compact_tables

    def spy(**kw):
        calls.append(kw)
        return erase(**kw)
    monkeypatch.setattr(led, "erase", spy)
    monkeypatch.setattr(led, "compact_tables", lambda: (compactions.append(1), compact()))
    done = replay(led, cert)
    assert done.outcome == "replayed", done.to_dict()
    assert len(calls) == 1 and "request_id" not in calls[0] and not calls[0].get("compact")
    assert calls[0]["promote_candidates"] is ("scope" in edit)
    assert len(compactions) == ("compacted" in edit) and done.erasures[0].compacted is ("compacted" in edit)


def test_the_command_compacts_once_after_every_erasure(led, tmp_path, monkeypatch):
    corpus(led)
    bob = led.put_source("Bob's note", "hr://bob/note", {**L, "subjects": [BOB]})
    led.derive("chunk", "Bob's note (chunk)", [bob], "split@1")  # more than a source listed: the ledger is evident
    paths = [save(tmp_path, redigest({**restored(led, subject=s, reason="GDPR #10b").to_dict(), "compacted": True}),
                  f"{i}.json") for i, s in enumerate((DANA, BOB))]
    compactions, compact = [], Ledger.compact_tables
    monkeypatch.setattr(Ledger, "compact_tables", lambda self: (compactions.append(live(self) + live(self, BOB)),
                                                                compact(self)))
    assert main(["--schema", SCHEMA, "erase", "--replay", *paths]) in (None, 0)
    assert compactions == [0]  # once, with both erased already
    assert live(led) == live(led, BOB) == 0


def test_verify_erasure_without_a_subject_finds_what_the_restore_brought_back(led, tmp_path, capsys):
    corpus(led)
    path = save(tmp_path, restored(led, subject=DANA, reason="GDPR #11"))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-erasure", path])
    out = capsys.readouterr().out
    # The subject found by its keyed hash, in the rows a tombstone check alone wouldn't read (check 2's finding).
    assert e.value.code == 1 and "an erased identifier in plaintext" in out, out
    assert main(["--schema", SCHEMA, "erase", "--replay", path]) in (None, 0)
    capsys.readouterr()
    assert main(["--schema", SCHEMA, "verify-erasure", path]) in (None, 0)
    assert "no leftovers" in capsys.readouterr().out


def test_replay_takes_none_of_the_options_it_decides_itself(led, tmp_path, capsys):
    corpus(led)
    path = save(tmp_path, restored(led, subject=DANA, reason="GDPR #12"))
    for extra in (["--compact"], ["--promote-candidates"], ["--certificate", str(tmp_path / "out.json")]):
        with pytest.raises(SystemExit) as e:
            main(["--schema", SCHEMA, "erase", "--replay", path, *extra])
        assert e.value.code == 2, extra
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "erase", "--subject", DANA])  # without --replay, --reason is still required
    assert e.value.code == 2 and "--reason" in capsys.readouterr().err
    assert live(led) > 0


def test_a_record_the_hash_no_longer_reaches_is_reported_not_counted_a_success(led, tmp_path):
    """B1: a record that named the subject only in the lost history (a relabel after the backup) was erased by the
    original, and the replay's subject doesn't reach it: `live`, exit 1, named."""
    ids = corpus(led)
    with led.conn.transaction(force_rollback=True):
        led.conn.execute("UPDATE records SET subjects = subjects || ARRAY[%s] WHERE id = %s", (DANA, ids["other"]))
        cert = led.erase(subject=DANA, reason="GDPR #13")
    assert ids["other"] in {rid for rid, _ in cert.records}
    dry = replay(led, cert.to_dict(), dry_run=True)
    assert dry.outcome == "live" and dry.live == [ids["other"]], dry.to_dict()
    done = replay(led, cert.to_dict())
    assert done.outcome == "live" and not done.ok and done.live == [ids["other"]], done.to_dict()
    assert live(led) == 0  # what it did reach is erased
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "erase", "--replay", save(tmp_path, cert)])
    assert e.value.code == 1


def test_a_certificate_older_than_the_backup_erases_nothing_written_since(led):
    """B2: the ledger holds the erasure; what the hash maps to now was written after it: refused, left alone."""
    corpus(led)
    cert = led.erase(subject=DANA, reason="GDPR #14")  # committed: the backup is after it
    led.put_source("Dana's new contract", "hr://dana/contract", {**L, "subjects": [DANA]})
    before = table_contents(led)
    done = replay(led, cert.to_dict())
    assert done.outcome == "refused" and "already holds this erasure" in done.why, done.to_dict()
    assert table_contents(led) == before and live(led) == 1


def test_an_altered_certificate_and_a_dry_runs_are_refused(led):
    corpus(led)
    altered = {**restored(led, subject=DANA, reason="GDPR #15").to_dict(), "reason": "edited"}
    dry = led.erase(subject=DANA, reason="GDPR #16", dry_run=True).to_dict()
    before = table_contents(led)
    assert replay(led, altered).outcome == "refused" and "altered" in replay(led, altered).why
    done = replay(led, dry)
    assert done.outcome == "refused" and "dry run" in done.why, done.why
    assert table_contents(led) == before


@pytest.mark.parametrize("plant", ["events", "holds", "held_erasures", "subject_candidates", "dsr_requests"])
def test_a_subject_is_found_wherever_the_ledger_keeps_it(led, plant):
    ids = corpus(led)
    erin = "user:erin@example.com"  # on no record's subjects: only where the plant puts it
    if plant == "events":
        led.conn.execute("INSERT INTO events (op, record_id, detail) VALUES ('note', NULL, %s::jsonb)",
                         (json.dumps({"by": erin, "by_h": led.hasher.keyed(erin)}),))
    elif plant == "holds":
        led.place_hold("Doe v. Acme", subject=erin, reason="litigation")
    elif plant == "held_erasures":
        led.conn.execute("INSERT INTO held_erasures (record_id, reason, subject, scope) VALUES (%s, 'r', %s, '{}')",
                         (ids["other"], erin))
    elif plant == "subject_candidates":
        led.conn.execute("INSERT INTO subject_candidates (record_id, subject, entity_type) VALUES (%s, %s, 'EMAIL_ADDRESS')",
                         (ids["other"], erin))
    else:
        led.conn.execute("INSERT INTO dsr_requests (request_id, subject) VALUES ('dsr-9', %s)", (erin,))
    assert subjects_for(led.conn, led.hasher, led.hasher.keyed(erin)) == [erin]


def test_a_certificate_that_lists_nothing_has_nothing_to_replay(led, tmp_path, capsys):
    corpus(led)
    cert = restored(led, subject="person:nobody@example.com", reason="GDPR #17")
    assert not cert.records and not cert.held
    done = replay(led, cert.to_dict())
    assert done.outcome == "nothing" and done.ok and not done.erasures
    assert main(["--schema", SCHEMA, "erase", "--replay", save(tmp_path, cert)]) in (None, 0)
    assert "nothing to replay" in capsys.readouterr().out


def test_a_refusal_from_the_ledger_is_an_outcome_and_the_report_still_comes(led, tmp_path, monkeypatch, capsys):
    corpus(led)
    path = save(tmp_path, restored(led, subject=DANA, reason="GDPR #18"))

    def refusing(self, **kw):  # (a key store that doesn't answer is retryable, exit 75: ee/tests/test_erasure_replay_keystore.py)
        raise ReceiptError("the reason names a person")
    monkeypatch.setattr(Ledger, "erase", refusing)
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "erase", "--replay", path, "--json"])
    one = json.loads(capsys.readouterr().out)["replays"][0]
    assert e.value.code == 1 and one["outcome"] == "refused" and "names a person" in one["why"], one
    assert "retry" not in one


def test_each_override_lifts_only_its_own_refusal(led):
    """`--this-ledger` (only sources found) and `--force` (held records kept by nothing) are judged together: with both
    refusals, one flag alone still refuses for the other, and nothing is erased."""
    corpus(led)
    with led.conn.transaction(force_rollback=True):
        led.place_hold("Doe v. Acme", uri=NOTE, reason="litigation")
        cert = unnamed(led.erase(subject=DANA, reason="GDPR #19"))  # one that names no ledger: the sources-only guard
    assert cert["held"]
    other = Ledger.connect(schema=SCHEMA + "_sources")
    try:
        other.init_schema(reset=True)
        other.put_source("Dana's HR note", NOTE, {**L, "subjects": [DANA]})  # the same document: the same ID, unheld
        before = table_contents(other)
        both = replay(other, cert)
        assert both.outcome == "refused" and "only 1 source" in both.why and "kept by nothing" in both.why, both.why
        alone = replay(other, cert, this_ledger=True)
        assert alone.outcome == "refused" and "kept by nothing" in alone.why and "only 1 source" not in alone.why
        assert table_contents(other) == before and live(other) == 1
        forced = replay(other, cert, force=True)
        assert forced.outcome == "refused" and "only 1 source" in forced.why and "kept by nothing" not in forced.why
        assert table_contents(other) == before
        done = replay(other, cert, this_ledger=True, force=True)
        assert done.outcome == "replayed" and done.sources_only and done.forced, done.to_dict()
        assert "(forced:" in done.erasures[0].reason and "--this-ledger" in done.erasures[0].reason
        assert live(other) == 0
    finally:
        other.conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(other.schema())))
        other.close()


def test_an_old_certificate_with_a_record_still_held_erases_nothing_written_since(led):
    """B2 with a held record: erased or held is what the erasure left, so the ledger holds it; the new record waits."""
    corpus(led)
    led.put_source("Dana's leave request", "hr://dana/leave", {**L, "subjects": [DANA]})
    led.place_hold("Doe v. Acme", uri=NOTE, reason="litigation")
    cert = led.erase(subject=DANA, reason="GDPR #20")  # committed: the backup is after it
    assert cert.held and cert.records
    led.put_source("Dana's new contract", "hr://dana/contract", {**L, "subjects": [DANA]})
    before = table_contents(led)
    done = replay(led, cert.to_dict())
    assert done.outcome == "refused" and "already holds this erasure" in done.why, done.to_dict()
    assert table_contents(led) == before


ERIN = "user:erin@example.com"


def erins_trace(led) -> str:
    """Erin, a signed-in person no record names: two events she caused (`by`) and a detector's candidate naming her.
    Returns the record the candidate sits on."""
    led.actor = ERIN
    try:
        other = led.put_source("the travel policy", "wiki://policy", L)
        led.put_source("the expenses policy", "wiki://expenses", L)
    finally:
        led.actor = None
    led.conn.execute("INSERT INTO subject_candidates (record_id, subject, entity_type) VALUES (%s, %s, 'EMAIL_ADDRESS')",
                     (other, ERIN))
    return other


def erins_plaintext(led) -> int:
    return (led.conn.execute("SELECT count(*) AS n FROM events WHERE detail->>'by' = %s", (ERIN,)).fetchone()["n"]
            + led.conn.execute("SELECT count(*) AS n FROM subject_candidates WHERE subject = %s", (ERIN,)).fetchone()["n"])


def test_a_certificate_that_lists_no_record_redacts_again_what_the_restore_brought_back(led, tmp_path, capsys):
    """FZ-1: an erasure by subject that reaches no record still redacts the subject's events and candidates; after a
    restore its certificate (no record listed) runs the erasure again, never "nothing to replay" over the plaintext."""
    erins_trace(led)
    cert = restored(led, subject=ERIN, reason="GDPR #21")
    assert not cert.records and not cert.held and erins_plaintext(led) == 3  # the restore brought her back
    dry = replay(led, cert.to_dict(), dry_run=True)
    assert dry.outcome == "would_replay" and erins_plaintext(led) == 3, dry.to_dict()
    assert main(["--schema", SCHEMA, "erase", "--replay", save(tmp_path, cert)]) in (None, 0)
    assert "replayed" in capsys.readouterr().out
    assert erins_plaintext(led) == 0
    assert verify_erasure(led.conn, cert.to_dict(), led.hasher, subjects=[ERIN]).ok
    again = replay(led, cert.to_dict())  # the second finds nothing left and writes nothing
    assert again.outcome == "nothing" and again.ok and not again.erasures, again.to_dict()


def test_a_certificate_whose_records_are_tombstones_redacts_again_what_the_restore_brought_back(led):
    """FZ-1's second branch: every record the certificate lists is already a tombstone here (erased by URI before the
    backup's point), yet the subject's events came back in plaintext: the erasure runs again."""
    erins_trace(led)
    claim = led.put_source("Erin's expense claim", "fin://erin/claim", {**L, "subjects": [ERIN]})
    led.derive("chunk", "Erin's expense claim (chunk)", [claim], "split@1")
    cert = restored(led, subject=ERIN, reason="GDPR #22")
    assert len(cert.records) == 2
    led.erase(uri="fin://erin/claim", reason="the claim withdrawn")  # its record a tombstone, Erin's events untouched
    assert erins_plaintext(led) == 3
    done = replay(led, cert.to_dict())
    assert done.outcome == "replayed" and done.subjects == [ERIN], done.why
    assert erins_plaintext(led) == 0


def test_a_ledger_that_holds_the_erasure_refuses_to_redact_what_came_after(led, tmp_path):
    """FZ-1: the erasure is in this ledger (its erase event is here), so the subject's events in plaintext were written
    after it: refused with exit 1, nothing changed, as for a live record (B2)."""
    erins_trace(led)
    cert = led.erase(subject=ERIN, reason="GDPR #23")  # committed: the backup is after it
    assert not cert.records and erins_plaintext(led) == 0
    led.actor = ERIN  # she signs in again
    try:
        led.put_source("the leave policy", "wiki://leave", L)
    finally:
        led.actor = None
    before = table_contents(led)
    done = replay(led, cert.to_dict())
    assert done.outcome == "refused" and "already holds this erasure" in done.why, done.to_dict()
    assert table_contents(led) == before
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "erase", "--replay", save(tmp_path, cert)])
    assert e.value.code == 1


def test_a_certificate_that_lists_no_record_is_refused_while_records_carry_its_subject(led):
    """A certificate that lists no record, and records here that carry its subject: they came after the erasure, or by
    a change the restore lost, or it is another ledger's: refused, never "nothing to replay"."""
    erins_trace(led)
    cert = restored(led, subject=ERIN, reason="GDPR #24")
    led.put_source("Erin's expense claim", "fin://erin/claim", {**L, "subjects": [ERIN]})
    before = table_contents(led)
    done = replay(led, cert.to_dict())
    assert done.outcome == "refused" and not done.ok and "carries its subject" in done.why, done.to_dict()
    assert table_contents(led) == before


def test_a_certificate_from_before_0_6_that_lists_no_record_is_refused_over_plaintext(led):
    """With no certificate ID there is no erase event to tell whether the ledger holds the erasure: refused."""
    erins_trace(led)
    cert = restored(led, subject=ERIN, reason="GDPR #25").to_dict()
    old = redigest({k: v for k, v in cert.items() if k != "id"})
    done = replay(led, old)
    assert done.outcome == "refused" and "before 0.6" in done.why, done.to_dict()
    assert erins_plaintext(led) == 3


def test_a_sources_only_certificate_from_before_the_backup_is_already_erased_without_this_ledger(led, tmp_path, capsys):
    """The rollback drill's case: an erasure before the backup whose certificate lists only a source. The restored
    ledger holds it already (the source a tombstone, nothing under the hash live or in plaintext): `already erased`,
    exit 0, with no --this-ledger; the sources-only refusal is for a certificate that would erase something."""
    src = led.put_source("Erin's expense claim", "fin://erin/claim", {**L, "subjects": [ERIN]})
    cert = led.erase(subject=ERIN, reason="GDPR #26")  # committed: the backup is after it
    assert cert.records == [(src, "source")]
    before = table_contents(led)
    done = replay(led, cert.to_dict())
    assert done.outcome == "already_erased" and done.ok and not done.sources_only, done.why
    assert main(["--schema", SCHEMA, "erase", "--replay", save(tmp_path, cert)]) in (None, 0)
    assert "already erased" in capsys.readouterr().out
    assert table_contents(led) == before


def test_a_sources_only_certificate_still_needs_this_ledger_to_redact_what_came_back(led):
    """The same certificate with the person's events back in plaintext and its source a tombstone: there is something
    to erase, so a certificate found here only by its sources is refused without --this-ledger, never `already erased`
    or `nothing` (FZ-1), and replays with it."""
    src = led.put_source("Erin's expense claim", "fin://erin/claim", {**L, "subjects": [ERIN]})
    erins_trace(led)
    cert = restored(led, subject=ERIN, reason="GDPR #27")
    assert cert.records == [(src, "source")]
    led.erase(uri="fin://erin/claim", reason="the claim withdrawn")  # a tombstone; Erin's events untouched
    done = replay(led, unnamed(cert))  # from before certificates named their ledger: only its records can tell
    assert done.outcome == "refused" and "--this-ledger" in done.why and erins_plaintext(led) == 3, done.to_dict()
    done = replay(led, unnamed(cert), this_ledger=True)
    assert done.outcome == "replayed" and erins_plaintext(led) == 0, done.why


def test_a_sources_only_certificate_that_names_this_ledger_needs_no_flag(led):
    """A certificate that names this ledger (its schema and ID, GA-2) is this ledger's, whatever kinds its records are:
    one found here only by a source replays without --this-ledger."""
    src = led.put_source("Erin's expense claim", "fin://erin/claim", {**L, "subjects": [ERIN]})
    erins_trace(led)
    cert = restored(led, subject=ERIN, reason="GDPR #27b")
    assert cert.records == [(src, "source")] and cert.ledger == {"schema": led.schema(), "id": led.ledger_id()}
    led.erase(uri="fin://erin/claim", reason="the claim withdrawn")
    done = replay(led, cert.to_dict())
    assert done.outcome == "replayed" and not done.sources_only and erins_plaintext(led) == 0, done.why


def signs_in_again(led, uri: str = "wiki://leave") -> None:
    led.actor = ERIN
    try:
        led.put_source(f"the policy at {uri}", uri, L)
    finally:
        led.actor = None


def archived_before(led, value: str) -> None:
    led.conn.execute("""INSERT INTO settings (key, value) VALUES ('events_archived_before', %s)
                        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""", (value,))


def test_an_erasure_archived_out_of_the_log_is_still_held_by_the_ledger(led):
    """The erase event went to the archive, so it is absent as after a restore to before it. The archive's watermark is
    later than the erasure, which only a ledger written after the erasure can carry: what holds the subject in
    plaintext came after it, and is refused, not erased with a bulk replay of every certificate kept."""
    erins_trace(led)
    cert = led.erase(subject=ERIN, reason="GDPR #28")  # committed: the backup is after it
    assert led.conn.execute("DELETE FROM events WHERE op = 'erase'").rowcount == 1  # as `receipt archive-events` leaves it
    archived_before(led, "2999-01-01T00:00:00+00:00")
    signs_in_again(led)
    assert erins_plaintext(led) == 1
    before = table_contents(led)
    done = replay(led, cert.to_dict())
    assert done.outcome == "refused" and "already holds this erasure" in done.why and "archived" in done.why, done.to_dict()
    assert table_contents(led) == before


def test_an_archive_cut_before_the_erasure_does_not_stop_a_replay(led):
    """A restore to before the erasure carries, at the latest, a watermark from before it: the erasure runs again."""
    erins_trace(led)
    cert = restored(led, subject=ERIN, reason="GDPR #29")
    archived_before(led, "2000-01-01T00:00:00")  # naive, as an early cut may be stored: read as UTC
    done = replay(led, cert.to_dict())
    assert done.outcome == "replayed" and erins_plaintext(led) == 0, done.to_dict()


def test_a_certificate_replayed_once_takes_nothing_written_after_its_replay(led):
    """After a restore and a replay the log has the replay's erase event, never the original's. A later replay of the
    same certificate (a second restore, to a point after the first replay) finds the person signed in again: the
    ledger holds the erasure by its replay, so what came after is refused."""
    erins_trace(led)
    cert = restored(led, subject=ERIN, reason="GDPR #30")
    assert replay(led, cert.to_dict(), reason="restore of the 3rd").outcome == "replayed"  # --reason keeps the prefix
    signs_in_again(led)
    assert erins_plaintext(led) == 1
    before = table_contents(led)
    done = replay(led, cert.to_dict())
    assert done.outcome == "refused" and "a replay of it is here" in done.why, done.to_dict()
    assert table_contents(led) == before


def test_a_certificate_names_its_ledger_in_both_forms_inside_its_digest(led):
    """GA-2: the certificate carries the schema and the ledger's ID (migration 0034), in both forms, inside the
    digest: edited, it is refused as altered. One from before (no `ledger`) still verifies and replays."""
    corpus(led)
    cert = restored(led, subject=DANA, reason="GDPR #31")
    lid = led.ledger_id()
    assert lid and len(lid) == 36
    for form in (cert.to_dict(), cert.to_dict(for_subject=True)):
        assert form["ledger"] == {"schema": led.schema(), "id": lid}
        edited = {**form, "ledger": {**form["ledger"], "id": "00000000-0000-0000-0000-000000000000"}}
        assert "altered" in replay(led, edited).why
    old = unnamed(cert)
    from receiptdb.verify import _digest_ok
    assert _digest_ok(old) and _digest_ok(cert.to_dict())
    done = replay(led, old)
    assert done.outcome == "replayed" and live(led) == 0, done.why


def test_another_databases_ledger_of_the_same_schema_name_is_refused(led):
    """A staging and a production database with one schema name, one subject secret and one document: the schema
    matches, the ledger's ID doesn't. Refused; --this-ledger replays it, and the erasure's reason says so."""
    corpus(led)
    cert = restored(led, subject=DANA, reason="GDPR #32")
    led.conn.execute("UPDATE settings SET value = %s WHERE key = 'ledger_id'", ("11111111-1111-1111-1111-111111111111",))
    before = table_contents(led)
    done = replay(led, cert.to_dict())
    assert done.outcome == "refused" and "ledger ID" in done.why and "names another ledger: schema" not in done.why, done.why
    assert table_contents(led) == before
    done = replay(led, cert.to_dict(), this_ledger=True)
    assert done.outcome == "replayed" and done.other_ledger and live(led) == 0, done.to_dict()
    assert "--this-ledger: it names" in done.erasures[0].reason and done.to_dict()["other_ledger"]


def test_this_ledger_under_another_schema_name_replays_by_its_id(led, tmp_path, capsys):
    """The ledger's ID matches but the schema doesn't (a restore into a schema of another name, or a rename): the ID
    identifies the ledger, so it replays without --this-ledger and the report says the schema differs. Without an ID
    on the certificate the schema alone decides, and refuses."""
    corpus(led)
    cert = restored(led, subject=DANA, reason="GDPR #33").to_dict()
    moved = redigest({**cert, "ledger": {**cert["ledger"], "schema": "receipt_before_the_move"}})
    unidentified = redigest({**cert, "ledger": {"schema": "receipt_before_the_move"}})
    before = table_contents(led)
    done = replay(led, unidentified)
    assert done.outcome == "refused" and "names another ledger: schema receipt_before_the_move" in done.why, done.why
    assert table_contents(led) == before
    path = save(tmp_path, moved)
    assert main(["--schema", SCHEMA, "erase", "--replay", path]) in (None, 0)
    out = capsys.readouterr().out
    assert "replayed" in out and "though the certificate names schema receipt_before_the_move" in out, out
    assert live(led) == 0
    assert main(["--schema", SCHEMA, "erase", "--replay", path, "--json"]) in (None, 0)
    one = json.loads(capsys.readouterr().out)["replays"][0]
    assert one["outcome"] == "already_erased" and one["renamed_from"] == "receipt_before_the_move", one


def test_a_held_back_erasure_owed_on_an_erased_record_is_replayed_not_already_erased(led):
    """A record held for Dana's erasure, then erased by Bob's once nothing kept it, keeps Dana's held-back erasure (her
    subject in plaintext): her next erasure removes it (`_settle_held_rows`). Restored to before that erasure, the row
    is back while every record its certificate lists is a tombstone: the replay completes it, never `already erased`."""
    joint = led.put_source("Dana and Bob's joint ticket", "ticket://joint", {**L, "subjects": [DANA, BOB]})
    q = led.place_retention_requirement("source", 30, authority="SEC 17a-4", reason="broker-dealer records")
    led.erase(subject=DANA, reason="GDPR #34")  # held
    led.retire_retention_requirement(q["id"], "the wrong kind", retired_by="c")
    led.erase(subject=BOB, reason="GDPR #35")  # erases the record: Dana's row stays on it
    owed = "SELECT count(*) AS n FROM held_erasures WHERE subject = %s"
    assert led.conn.execute(owed, (DANA,)).fetchone()["n"] == 1
    cert = restored(led, subject=DANA, reason="GDPR #36")  # her erasure settles the row; the restore brings it back
    assert led.conn.execute(owed, (DANA,)).fetchone()["n"] == 1
    assert {rid for rid, _ in cert.records} == {joint}
    done = replay(led, cert.to_dict())
    assert done.outcome == "replayed" and done.subjects == [DANA], done.to_dict()
    assert led.conn.execute(owed, (DANA,)).fetchone()["n"] == 0
    assert replay(led, cert.to_dict()).outcome == "already_erased"


def test_a_replay_that_only_lacked_a_cascade_slot_exits_75(led, tmp_path, monkeypatch, capsys):
    """`--no-wait` and no large-cascade slot: that certificate is refused with nothing changed, and when it is the only
    failure the command exits 75 (run it again); with another refusal beside it, 1."""
    from receiptdb.ledger import CascadeBusyError
    corpus(led)
    path = save(tmp_path, restored(led, subject=DANA, reason="GDPR #37"))
    altered = save(tmp_path, {**json.loads(open(path).read()), "reason": "edited"}, name="altered.json")

    def busy(self, **kw):
        raise CascadeBusyError(5, 1, 1)
    monkeypatch.setattr(Ledger, "erase", busy)
    before = table_contents(led)
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "erase", "--replay", path, "--no-wait", "--json"])
    out = capsys.readouterr()
    one = json.loads(out.out)["replays"][0]
    assert e.value.code == 75 and one["outcome"] == "refused" and "no cascade slot" in one["why"], one
    assert "nothing changed" in out.err and table_contents(led) == before
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "erase", "--replay", path, altered, "--no-wait"])
    assert e.value.code == 1 and table_contents(led) == before


def joint_held_for_dana(led) -> tuple[str, dict]:
    """Dana and Bob's joint record and a retention requirement that will hold it back from Dana's erasure."""
    joint = led.put_source("Dana and Bob's joint ticket", "ticket://joint", {**L, "subjects": [DANA, BOB]})
    q = led.place_retention_requirement("source", 30, authority="SEC 17a-4", reason="broker-dealer records")
    return joint, q


def test_an_owed_held_back_erasure_on_a_ledger_that_holds_the_erasure_is_completed(led, tmp_path, capsys):
    """Dana's erasure held a record back; Bob's erased it since, leaving her row (owed, her subject in plaintext). The
    backup is after both, so the ledger holds her erasure: the replay completes the owed row as `receipt retention`
    would, `owed_completed`, exit 0, never "written after it"."""
    joint, q = joint_held_for_dana(led)
    cert = led.erase(subject=DANA, reason="GDPR #38")
    assert [h["id"] for h in cert.held] == [joint]
    led.retire_retention_requirement(q["id"], "the wrong kind", retired_by="c")
    led.erase(subject=BOB, reason="GDPR #39")  # erases the record: Dana's row stays, owed
    owed = "SELECT count(*) AS n FROM held_erasures WHERE subject = %s"
    assert led.conn.execute(owed, (DANA,)).fetchone()["n"] == 1
    path = save(tmp_path, cert)
    before = table_contents(led)
    assert main(["--schema", SCHEMA, "erase", "--replay", path, "--dry-run"]) in (None, 0)
    assert "would complete what it owed" in capsys.readouterr().out and table_contents(led) == before
    assert main(["--schema", SCHEMA, "erase", "--replay", path]) in (None, 0)
    out = capsys.readouterr().out
    assert "completed what it owed: this ledger already holds this erasure (its erase event is here); 1 held-back " \
           "record it still owed was completed, as `receipt retention` completes them" in out, out
    assert led.conn.execute(owed, (DANA,)).fetchone()["n"] == 0
    assert replay(led, cert.to_dict()).outcome == "already_erased"


@pytest.mark.parametrize("key_store", [True, False])
def test_completing_what_it_owed_that_stops_at_the_key_store_is_retryable(led, tmp_path, monkeypatch, capsys, key_store):
    """GC-1 on the completion's path: an `owed_completed` replay whose completion stopped at a separate key store that
    didn't answer (`DeferredErasureError.key_store_unavailable`) is refused with `retry`, the certificates after it
    aren't tried (one wait for the command) and the command exits 75; any other failure of the completion is a refusal
    for good, exit 1, and the certificates after it still run."""
    from receiptdb.ledger import DeferredErasureError
    joint, q = joint_held_for_dana(led)
    dana = save(tmp_path, led.erase(subject=DANA, reason="GDPR #48"), name="dana.json")
    led.retire_retention_requirement(q["id"], "the wrong kind", retired_by="c")
    led.erase(subject=BOB, reason="GDPR #49")  # erases the record: Dana's row stays, owed
    later = led.put_source("Erin's ticket", "ticket://erin", {**L, "subjects": ["person:erin@example.com"]})
    erin = save(tmp_path, restored(led, subject="person:erin@example.com", reason="GDPR #50"), name="erin.json")

    def stopped(self, **kw):
        raise DeferredErasureError([], [{"reason": "GDPR #48", "scope": {}, "records": 1, "error":
                                         "the key store didn't answer" if key_store else "no master key"}],
                                   key_store_unavailable=key_store)
    monkeypatch.setattr(Ledger, "complete_deferred_erasures", stopped)
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "erase", "--replay", dana, erin, "--json"])
    first, second = json.loads(capsys.readouterr().out)["replays"]
    assert first["outcome"] == "refused" and "completing the held-back erasures it owes failed" in first["why"], first
    if key_store:
        assert e.value.code == 75 and first["retry"] is True and "run it again" in first["why"]
        assert second["outcome"] == "refused" and second["retry"] is True and "not tried" in second["why"], second
        assert led.conn.execute("SELECT status FROM records WHERE id = %s", (later,)).fetchone()["status"] == "active"
    else:
        assert e.value.code == 1 and "retry" not in first
        assert second["outcome"] == "replayed", second


@pytest.mark.parametrize("order", ["held-first", "bob-first"])
def test_a_glob_replay_gives_the_same_result_in_either_order(led, tmp_path, capsys, order):
    """The backup is after Dana's erasure (a record held back from it, its requirement retired since: due) and before
    Bob's, which erased that record. Replayed in either order the ledger ends the same: the record erased, Dana's owed
    row completed, exit 0. Dana's is `owed_completed` both ways; Bob's says what it did: `replayed` when it ran first
    (the record was held back from Dana's erasure only, so his erased it), `already_erased` after hers."""
    joint, q = joint_held_for_dana(led)
    dana = save(tmp_path, led.erase(subject=DANA, reason="GDPR #40"), name="dana.json")
    led.retire_retention_requirement(q["id"], "the wrong kind", retired_by="c")
    bob = save(tmp_path, restored(led, subject=BOB, reason="GDPR #41"), name="bob.json")
    paths = [dana, bob] if order == "held-first" else [bob, dana]
    assert main(["--schema", SCHEMA, "erase", "--replay", *paths, "--json"]) in (None, 0)
    outcomes = {r["file"]: r["outcome"] for r in json.loads(capsys.readouterr().out)["replays"]}
    assert outcomes == {dana: "owed_completed", bob: "already_erased" if order == "held-first" else "replayed"}, outcomes
    for path in (dana, bob):
        assert main(["--schema", SCHEMA, "verify-erasure", path]) in (None, 0)
    capsys.readouterr()
    assert led.conn.execute("SELECT status FROM records WHERE id = %s", (joint,)).fetchone()["status"] == "erased"
    assert led.conn.execute("SELECT count(*) AS n FROM held_erasures").fetchone()["n"] == 0


def test_a_record_held_back_from_another_erasure_only_is_not_already_erased(led, tmp_path, capsys):
    """The backup is before Bob's erasure, which erased a record then held back from Dana's (due since: its requirement
    retired). Bob's certificate replayed alone, as the runbook has it (the erasures since the backup's point), erases
    the record: held here for Dana's erasure, it isn't what his left, so never `already erased`, and verify-erasure
    agrees. Her row stays on the tombstone, hers to complete."""
    joint, q = joint_held_for_dana(led)
    dana = led.erase(subject=DANA, reason="GDPR #43")
    led.retire_retention_requirement(q["id"], "the wrong kind", retired_by="c")
    bob = restored(led, subject=BOB, reason="GDPR #44").to_dict()
    assert [r["id"] for r in bob["records"]] == [joint] and not bob["held"]
    done = replay(led, bob)
    assert done.outcome == "replayed" and done.by_kind() == {"source": 1}, (done.outcome, done.why)
    assert led.conn.execute("SELECT status FROM records WHERE id = %s", (joint,)).fetchone()["status"] == "erased"
    assert verify_erasure(led.conn, bob, led.hasher).ok
    assert replay(led, bob).outcome == "already_erased"
    assert [r["subject"] for r in led.conn.execute("SELECT subject FROM held_erasures")] == [DANA]
    assert replay(led, dana.to_dict()).outcome == "owed_completed"


def test_completing_what_one_certificate_owed_leaves_another_subjects_row(led):
    """Dana's and Bob's erasures each held the joint record back; an erasure by URI erased it since, so both rows are
    owed. Replaying Dana's certificate completes hers alone: Bob's row waits for the retention run (or his own
    certificate), and what was written about him since stays, where completing his row would erase it. What was
    written about Dana since goes with her completion, as the retention run's would take it (decision 87 (a))."""
    joint, q = joint_held_for_dana(led)
    dana = led.erase(subject=DANA, reason="GDPR #45")
    led.erase(subject=BOB, reason="GDPR #46")
    led.retire_retention_requirement(q["id"], "the wrong kind", retired_by="c")
    led.erase(uri="ticket://joint", reason="the ticket itself")
    rows = "SELECT subject FROM held_erasures ORDER BY subject"
    assert [r["subject"] for r in led.conn.execute(rows)] == [BOB, DANA]
    bobs = led.put_source("Bob's later note", "hr://bob/2", {**L, "subjects": [BOB]})
    danas = led.put_source("Dana's later note", "hr://dana/2", {**L, "subjects": [DANA]})
    done = replay(led, dana.to_dict())
    assert done.outcome == "owed_completed" and done.owed == 1 and len(done.erasures) == 1, (done.outcome, done.why)
    assert [r["subject"] for r in led.conn.execute(rows)] == [BOB]
    status = {r["id"]: r["status"] for r in led.conn.execute("SELECT id, status FROM records WHERE id = ANY(%s)",
                                                             ([bobs, danas],))}
    assert status == {bobs: "active", danas: "erased"}, status
    assert led.complete_deferred_erasures() and not led.conn.execute(rows).fetchall()  # the retention run's: Bob's


def test_a_held_record_a_hold_still_keeps_is_not_owed(led):
    """Dana's held-back record, its requirement retired but a hold on Bob covering it: nothing is due, so the replay
    of her certificate completes nothing and the record stays held."""
    joint, q = joint_held_for_dana(led)
    dana = led.erase(subject=DANA, reason="GDPR #47")
    led.retire_retention_requirement(q["id"], "the wrong kind", retired_by="c")
    led.place_hold("Bob v. Acme", subject=BOB, reason="litigation")
    before = table_contents(led)
    done = replay(led, dana.to_dict())
    assert done.outcome == "already_erased" and not done.erasures and table_contents(led) == before, done.outcome


def test_a_restore_under_a_renamed_schema_reports_settled_certificates_already_erased(led, tmp_path, capsys):
    """The ledger restored into a schema of another name (here, renamed): its settled certificates name its old schema
    and its ID. The ID matches, so each is this ledger's: `already erased`, exit 0, with the schema's difference
    noted, and no --this-ledger."""
    from tests import isolation
    corpus(led)
    path = save(tmp_path, led.erase(subject=DANA, reason="GDPR #42"))
    old, lid = led.schema(), led.ledger_id()
    moved = isolation.scoped(SCHEMA + "_moved")
    led.conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(moved)))
    led.conn.execute(sql.SQL("ALTER SCHEMA {} RENAME TO {}").format(sql.Identifier(old), sql.Identifier(moved)))
    there = Ledger.connect(schema=SCHEMA + "_moved")
    try:
        assert there.schema() == moved and there.ledger_id() == lid
        before = table_contents(there)
        assert main(["--schema", SCHEMA + "_moved", "erase", "--replay", path]) in (None, 0)
        out = capsys.readouterr().out
        assert "already erased" in out and f"though the certificate names schema {old}" in out, out
        assert main(["--schema", SCHEMA + "_moved", "erase", "--replay", path, "--json"]) in (None, 0)
        one = json.loads(capsys.readouterr().out)["replays"][0]
        assert one["outcome"] == "already_erased" and one["ok"] and one["renamed_from"] == old, one
        assert table_contents(there) == before
    finally:
        there.conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(moved)))
        there.close()


def test_an_owed_completion_without_a_cascade_slot_exits_75_with_nothing_changed(led, tmp_path, monkeypatch, capsys):
    """The owed-row completion of a ledger that holds the erasure is a cascade too: with no slot (`--no-wait`) it is
    refused with nothing changed and the command exits 75, as any replay's erasure does, not 1."""
    from receiptdb.ledger import CascadeBusyError
    joint, q = joint_held_for_dana(led)
    path = save(tmp_path, led.erase(subject=DANA, reason="GDPR #43"))
    led.retire_retention_requirement(q["id"], "the wrong kind", retired_by="c")  # the held record is due

    def busy(self, *a, **kw):
        raise CascadeBusyError(5, 1, 1)
    monkeypatch.setattr(Ledger, "_complete_held_erasures", busy)
    before = table_contents(led)
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "erase", "--replay", path, "--no-wait", "--json"])
    out = capsys.readouterr()
    one = json.loads(out.out)["replays"][0]
    assert e.value.code == 75 and one["outcome"] == "refused" and "no cascade slot" in one["why"], one
    assert "nothing changed" in out.err and table_contents(led) == before
    monkeypatch.undo()
    assert main(["--schema", SCHEMA, "erase", "--replay", path]) in (None, 0)  # run again: completed
    assert led.conn.execute("SELECT status FROM records WHERE id = %s", (joint,)).fetchone()["status"] == "erased"


def test_a_completion_cut_short_by_a_busy_slot_keeps_and_reports_its_earlier_batches(led, tmp_path, monkeypatch, capsys):
    """A completion commits batch by batch. When a later batch finds no cascade slot, the earlier ones stay erased
    and their certificates (issued once: a rerun issues only the rest's) are in the report, which doesn't say
    "nothing changed"; the command still exits 75, and a rerun completes the rest."""
    from receiptdb import ledger as ledger_module
    from receiptdb.ledger import CascadeBusyError
    q = led.place_retention_requirement("source", 30, authority="SEC 17a-4", reason="broker-dealer records")
    held = [led.put_source(f"Dana's ticket {n}", f"ticket://dana/{n}", {**L, "subjects": [DANA]}) for n in (1, 2)]
    path = save(tmp_path, led.erase(subject=DANA, reason="GDPR #45"))
    led.retire_retention_requirement(q["id"], "the wrong kind", retired_by="c")  # both held records are due
    monkeypatch.setattr(ledger_module, "COMPLETION_BATCH", 1)
    real, calls = Ledger._complete_held_erasures, []

    def second_is_busy(self, *a, **kw):
        calls.append(1)
        if len(calls) == 2:
            raise CascadeBusyError(5, 1, 1)
        return real(self, *a, **kw)
    monkeypatch.setattr(Ledger, "_complete_held_erasures", second_is_busy)
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "erase", "--replay", path, "--no-wait", "--json"])
    one = json.loads(capsys.readouterr().out)["replays"][0]
    assert e.value.code == 75 and one["outcome"] == "refused" and "nothing changed" not in one["why"], one
    assert "stays erased" in one["why"] and len(one["erasures"]) == 1, one
    first = one["erasures"][0]
    assert first["scope"].get("after_retention") and first["records"], first
    statuses = {r["id"]: r["status"] for r in led.conn.execute("SELECT id, status FROM records WHERE id = ANY(%s)",
                                                                (held,))}
    assert "erased" in statuses.values(), statuses  # the first batch is committed
    assert led.conn.execute("SELECT 1 FROM events WHERE op = 'erase' AND detail->>'certificate' = %s",
                            (first["id"],)).fetchone() is not None  # the certificate reported is the one logged
    monkeypatch.setattr(Ledger, "_complete_held_erasures", real)
    assert main(["--schema", SCHEMA, "erase", "--replay", path]) in (None, 0)  # run again: the rest
    capsys.readouterr()
    assert {r["status"] for r in led.conn.execute("SELECT status FROM records WHERE id = ANY(%s)", (held,))} == {"erased"}
    assert live(led) == 0


def test_a_replay_cut_short_between_its_identifiers_reports_the_erasure_that_ran(led, tmp_path, monkeypatch, capsys):
    """A hash that maps to two identifiers here is two erasures, each its own transaction: when the second finds no
    cascade slot the first stays, and its certificate is reported with the exit 75."""
    from receiptdb.ledger import CascadeBusyError
    from receiptdb.replay import HashIndex
    corpus(led)
    led.put_source("Bob's note", "hr://bob/note", {**L, "subjects": [BOB]})
    path = save(tmp_path, restored(led, subject=DANA, reason="GDPR #46"))
    monkeypatch.setattr(HashIndex, "subjects", lambda self, stored: [DANA, BOB])
    real, calls = Ledger.erase, []

    def second_is_busy(self, *a, **kw):
        calls.append(1)
        if len(calls) == 2:
            raise CascadeBusyError(5, 1, 1)
        return real(self, *a, **kw)
    monkeypatch.setattr(Ledger, "erase", second_is_busy)
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "erase", "--replay", path, "--no-wait", "--json"])
    one = json.loads(capsys.readouterr().out)["replays"][0]
    assert e.value.code == 75 and "stays erased" in one["why"] and len(one["erasures"]) == 1, one
    assert live(led) == 0 and live(led, BOB) == 1


def test_a_copy_gets_a_ledger_id_of_its_own(led, tmp_path, monkeypatch, capsys):
    """`receipt ledger new-id`: a copy (a staging database loaded from production's dump) carries the original's ID,
    so the original's certificates read as its own. The command gives it a new one, logged; the inherited
    certificates then name another ledger (--this-ledger replays them). It asks first (--yes), and refuses the
    deployment's own schema unless --schema names it."""
    from tests import isolation
    corpus(led)
    cert = restored(led, subject=DANA, reason="GDPR #44")
    old = led.ledger_id()
    assert main(["--schema", SCHEMA, "ledger", "id", "--json"]) in (None, 0)
    assert json.loads(capsys.readouterr().out) == {"schema": led.schema(), "id": old}
    with pytest.raises(SystemExit) as e:  # not at a terminal, no --yes
        main(["--schema", SCHEMA, "ledger", "new-id"])
    assert e.value.code == 2 and "--yes" in capsys.readouterr().err and led.ledger_id() == old
    monkeypatch.setattr("sys.stdin.isatty", lambda: True)
    monkeypatch.setattr("builtins.input", lambda prompt: "n")
    assert main(["--schema", SCHEMA, "ledger", "new-id"]) in (None, 0)
    assert "nothing changed" in capsys.readouterr().out and led.ledger_id() == old
    monkeypatch.setenv("RECEIPTDB_SCHEMA", isolation.scoped(SCHEMA))  # the deployment's own ledger, by default
    with pytest.raises(SystemExit) as e:
        main(["ledger", "new-id", "--yes"])
    assert e.value.code == 2 and "deployment's own ledger" in capsys.readouterr().err and led.ledger_id() == old
    monkeypatch.setattr("sys.argv", ["receipt", "--schema", "elsewhere"])  # what the parser read decides, not sys.argv
    with pytest.raises(SystemExit) as e:
        main(["ledger", "new-id", "--yes"])
    assert e.value.code == 2 and led.ledger_id() == old
    assert main(["--sch", isolation.scoped(SCHEMA), "ledger", "id"]) in (None, 0)  # an abbreviation names it too
    capsys.readouterr()
    monkeypatch.setattr("builtins.input", lambda prompt: "y")
    assert main(["--sch", isolation.scoped(SCHEMA), "ledger", "new-id"]) in (None, 0)
    renamed = led.ledger_id()
    assert renamed != old and renamed in capsys.readouterr().out
    first, old = old, renamed  # the certificate names the first ID
    assert main(["--schema", isolation.scoped(SCHEMA), "ledger", "new-id", "--yes", "--reason", "staging copy",
                 "--json"]) in (None, 0)
    done = json.loads(capsys.readouterr().out)
    new = led.ledger_id()
    assert done == {"schema": led.schema(), "was": old, "id": new} and new not in (None, old)
    event = led.conn.execute("SELECT detail FROM events WHERE op = 'ledger_id' ORDER BY id DESC").fetchone()["detail"]
    assert event["was"] == old and event["id"] == new and event["reason"] == "staging copy"
    refused = replay(led, cert.to_dict())
    assert refused.outcome == "refused" and f"ledger ID {first}" in refused.why, refused.why
    assert replay(led, cert.to_dict(), this_ledger=True).outcome == "replayed"
