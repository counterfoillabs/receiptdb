"""The receipt check (M6-26, decision 105 (a)): `receiptdb.verify.verify_receipt` and `receipt verify-receipt <receipt>`,
on an answer's receipt as `receipt audit` exports it. Its three outcomes: a receipt that verifies, an edited copy, and
an answer the ledger doesn't hold; and what the stored lineage being edited does to it. A lineage erased or sealed with
no key here leaves the third check unverified, not failed, its notes saying which (M6-28)."""

import json
import os
from datetime import timezone
from unittest.mock import ANY

import psycopg
import pytest

from receiptdb import Ledger
from receiptdb.cli import main
from receiptdb.ledger import erased_ids_digest, record_id
from receiptdb.hashing import sha256_hex
from receiptdb.verify import (FIELD_MOVED, FIELD_SEALED, FIELD_UNCHECKED, NOT_IN_LEDGER, SEALED_UNOPENED, SEALED_UNREADABLE, TAG_BEFORE, TAG_DOWNGRADED, TAG_KEYED, TAG_SINCE, TAG_UNCHECKED,
                             TAG_UNKEYED, TOMBSTONE, URI_MOVED, Note, verify_erasure, verify_receipt)

SCHEMA = "receipt_test_verify_receipt"
L = {"trust": "verified", "license": "internal"}
LINES = ["the receipt's question, answer, asker and time hash to its answer ID",
         "the ledger holds that answer, built from the same passages",
         "each passage and source re-hashes from its stored text, down to the source versions it names"]


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def receipt_of(led, answer: str) -> dict:
    return next(r for r in led.audit_answers() if r["answer_id"] == answer)


def an_answer(led) -> tuple[dict, dict]:
    """An answer on a chunk of a source with a version tag, and one more source it was built on directly."""
    policy = led.put_source("Staff may work from home two days a week.", "hr://policy", L, version_tag="3")
    guide = led.put_source("The office opens at eight.", "wiki://guide", L)
    chunk = led.derive("chunk", "Staff may work from home two days a week.", [policy], "split@1")
    answer = led.record_answer("How many days from home?", "Two days a week.", [chunk, guide], "agent@1", asked_by="mina")
    return receipt_of(led, answer), {"chunk": chunk, "policy": policy, "guide": guide}


def test_a_receipt_verifies(led):
    receipt, _ = an_answer(led)
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.checks == [(True, line) for line in LINES] and result.ok
    assert result.status == "active" and result.to_dict()["ok"]


def test_an_edited_answer_fails_one_check(led):
    receipt, _ = an_answer(led)
    result = verify_receipt(led.conn, {**receipt, "answer": receipt["answer"] + " Directors may approve a third."})
    assert [passed for passed, _ in result.checks] == [False, True, True] and not result.ok


def test_an_answer_the_ledger_doesnt_hold(led):
    receipt, _ = an_answer(led)
    result = verify_receipt(led.conn, {**receipt, "answer_id": "0" * 64})
    assert result.checks[-1] == (False, "the ledger holds that answer") and len(result.checks) == 2
    assert result.notes[-1] == [Note("not_in_ledger", NOT_IN_LEDGER)]  # says why, so FAILED doesn't read like a pass
    assert result.status is None and not result.ok and result.outcome == "failed"


def test_an_erased_answers_own_receipt_is_unverified_not_failed(led, tmp_path, capsys):
    """The listing's tombstone of an erased answer, exported and checked: nothing is left to hash, so the first check
    is unverified with a `tombstone` note (exit 3), not a failure that reads as an edit. Null content on an answer the
    ledger still holds unerased is no tombstone: it fails."""
    live, _ = an_answer(led)
    assert not verify_receipt(led.conn, {**live, "question": None, "answer": None}).checks[0][0]  # not excused
    assert verify_receipt(led.conn, {**live, "question": None, "answer": None}).outcome == "failed"
    led.apply_retention("answer", older_than_days=0, reason="retention test")
    tomb = receipt_of(led, live["answer_id"])
    assert tomb["status"] == "erased" and (tomb["question"], tomb["answer"], tomb["asked_by"]) == (None, None, None)
    result = verify_receipt(led.conn, tomb, led.hasher, led.open_text)
    assert result.notes[0] == [Note("tombstone", TOMBSTONE)] and result.outcome == "unverified"
    assert [passed for passed, _ in result.checks][1:] == [True, True] and result.status == "erased"
    path = tmp_path / "tombstone.json"
    path.write_text(json.dumps(tomb))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path)])
    out = capsys.readouterr().out
    assert e.value.code == 3 and "FAILED" not in out
    assert f"couldn't verify (1 tombstone): {LINES[0]}\n  note: {TOMBSTONE}\n" in out
    with pytest.raises(SystemExit):
        main(["--schema", SCHEMA, "verify-receipt", str(path), "--json"])
    doc = json.loads(capsys.readouterr().out)
    assert doc["outcome"] == "unverified" and doc["checks"][0]["outcome"] == "unverified"
    assert doc["checks"][0]["notes"] == [{"reason": "tombstone", "note": TOMBSTONE}]


def test_the_command_explains_an_answer_the_ledger_doesnt_hold(led, tmp_path, capsys):
    """The failing check keeps its string (the `--json` contract: what was checked); its note says what's missing."""
    receipt, _ = an_answer(led)
    path = tmp_path / "receipt.json"
    path.write_text(json.dumps(receipt))
    led.init_schema(reset=True)  # the database remade: the receipt's answer isn't in this ledger any more
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path)])
    out = capsys.readouterr().out
    assert e.value.code == 1
    assert f"FAILED: the ledger holds that answer\n  note: {NOT_IN_LEDGER}\n" in out and "its status today" not in out
    with pytest.raises(SystemExit):
        main(["--schema", SCHEMA, "verify-receipt", str(path), "--json"])
    check = json.loads(capsys.readouterr().out)["checks"][1]
    assert (check["check"], check["outcome"]) == ("the ledger holds that answer", "failed")
    assert check["notes"] == [{"reason": "not_in_ledger", "note": NOT_IN_LEDGER}]


@pytest.mark.parametrize("edited", ["chunk", "policy", "guide"])  # a passage, a versioned source, a direct one
def test_an_edited_record_in_the_ledger_fails_the_lineage_check(led, edited):
    receipt, ids = an_answer(led)
    led.conn.execute("UPDATE records SET payload = 'Staff may work from home four days a week.' WHERE id = %s",
                     (ids[edited],))
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert [passed for passed, _ in result.checks] == [True, True, False]


def test_an_answer_whose_row_is_gone_still_hashes_from_the_receipt(led):
    """Check 1 is the receipt's own: each source's `depth` says which it was built on directly, so with the answer's row
    and edges deleted from the ledger the receipt still hashes to its ID, and only check 2 fails."""
    receipt, _ = an_answer(led)
    assert {s["uri"]: s["depth"] for s in receipt["sources"]} == {"hr://policy": 2, "wiki://guide": 1}
    led.conn.execute("DELETE FROM edges WHERE child = %s", (receipt["answer_id"],))
    led.conn.execute("DELETE FROM records WHERE id = %s", (receipt["answer_id"],))
    result = verify_receipt(led.conn, receipt)
    assert result.checks == [(True, LINES[0]), (False, "the ledger holds that answer")]


def test_a_receipt_saved_before_sources_had_a_depth_still_verifies(led):
    receipt, _ = an_answer(led)
    old = {**receipt, "sources": [{k: v for k, v in s.items() if k != "depth"} for s in receipt["sources"]]}
    assert verify_receipt(led.conn, old, led.hasher, led.open_text).ok


def test_a_changed_edge_fails_the_second_check(led):
    receipt, ids = an_answer(led)
    led.conn.execute("INSERT INTO edges (child, parent) VALUES (%s, %s)", (receipt["answer_id"], ids["policy"]))
    assert [passed for passed, _ in verify_receipt(led.conn, receipt).checks] == [True, False, True]


def test_a_source_outside_the_lineage_fails_the_third_check(led):
    receipt, _ = an_answer(led)
    other = led.put_source("The canteen closes at three.", "wiki://canteen", L)
    forged = {**receipt, "sources": [*receipt["sources"], {"uri": "wiki://canteen", "id": other, "depth": 2}]}
    assert [passed for passed, _ in verify_receipt(led.conn, forged).checks] == [True, True, False]


SECRET = "a-secret-for-the-test-only"
FORGED = "Staff may work from home four days a week."


@pytest.fixture
def keyed(monkeypatch):
    """A ledger whose hasher has RECEIPTDB_SUBJECT_SECRET: content hashes stored keyed."""
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET", SECRET)
    led = Ledger.connect(schema=SCHEMA + "_keyed")
    led.init_schema(reset=True)
    yield led
    led.close()


def as_before_0030(led, rid: str, tag: bool = False) -> None:
    """Make a source look written before migration 0030: no tag kept, created before `source_tags_since`."""
    led.conn.execute("""UPDATE records SET version_tag = CASE WHEN %s THEN version_tag END,
                               created_at = (SELECT value::timestamptz FROM settings WHERE key = 'source_tags_since')
                                            - interval '1 day' WHERE id = %s""", (tag, rid))


def forge(led, rid: str, content_hash: str | None = "bare") -> None:
    """What someone who can write the database does to a source: new text, and its content hash remade (`bare`: the
    unkeyed digest anyone can compute, also where the hasher is keyed) or left (None)."""
    led.conn.execute("UPDATE records SET payload = %s, content_hash = coalesce(%s, content_hash) WHERE id = %s",
                     (FORGED, sha256_hex(FORGED) if content_hash == "bare" else None, rid))


def test_a_tagged_source_keeps_its_tag_and_re_hashes(led, keyed):
    """M6-27: the tag its ID was made with is stored, so the source re-hashes from its text and tag: no note, with or
    without a secret (the hasher plays no part)."""
    for ledger in (led, keyed):
        receipt, ids = an_answer(ledger)
        assert ledger.get(ids["policy"])["version_tag"] == "3"
        assert ledger.get(ids["guide"])["version_tag"] is None
        result = verify_receipt(ledger.conn, receipt, ledger.hasher, ledger.open_text)
        assert result.outcome == "verified" and result.notes == [[], [], []], result.notes
        assert verify_receipt(ledger.conn, receipt).outcome == "verified"  # no hasher passed: the same


@pytest.mark.parametrize("secret", [False, True])
@pytest.mark.parametrize("content_hash", ["bare", None])
def test_an_edited_tagged_source_fails_whatever_its_content_hash(led, keyed, secret, content_hash):
    """A tagged source has one ID it can have and no fallback: edited text fails, its content hash remade as the bare
    digest (the downgrade a keyed database accepted before M6-27) or left as it was."""
    ledger = keyed if secret else led
    receipt, ids = an_answer(ledger)
    forge(ledger, ids["policy"], content_hash)
    result = verify_receipt(ledger.conn, receipt, ledger.hasher, ledger.open_text)
    assert result.outcome == "failed" and result.checks[2][0] is False and result.notes[2] == []


@pytest.mark.parametrize("secret", [False, True])
def test_an_edited_untagged_source_with_a_remade_hash_is_never_verified(led, keyed, secret):
    """Before M6-27 the content-hash fallback reached any source that didn't re-hash, and passed it: an untagged source
    edited, its hash remade, verified. Now an unkeyed match leaves the check unverified (exit 3), never verified, and
    with a secret set the note names the downgrade."""
    ledger = keyed if secret else led
    receipt, ids = an_answer(ledger)
    forge(ledger, ids["guide"])
    result = verify_receipt(ledger.conn, receipt, ledger.hasher, ledger.open_text)
    assert result.outcome == "unverified" and result.checks[2][0] is False
    guide = ids["guide"]
    assert result.notes[2] == [Note("tag_unkeyed", f"wiki://guide ({guide[:12]}): {TAG_SINCE}; "
                                                   f"{TAG_DOWNGRADED if secret else TAG_UNKEYED}")]


def test_with_a_secret_a_backdated_untagged_downgrade_is_unverified(keyed):
    """A forger who nulls a tagged source's tag, backdates it before 0030 and downgrades its keyed hash to the bare
    digest gets the fallback, which can't vouch for an unkeyed hash: unverified, the note naming the downgrade."""
    receipt, ids = an_answer(keyed)
    as_before_0030(keyed, ids["policy"])
    forge(keyed, ids["policy"])
    result = verify_receipt(keyed.conn, receipt, keyed.hasher, keyed.open_text)
    policy = ids["policy"]
    assert result.outcome == "unverified"
    assert result.notes[2] == [Note("tag_unkeyed", f"hr://policy ({policy[:12]}): {TAG_BEFORE}; {TAG_DOWNGRADED}")]


def test_a_source_from_before_0030_falls_back_to_its_keyed_content_hash(keyed):
    """Written before tags were kept: no tag, an ID that doesn't re-hash without it. A keyed content hash stands in
    (it can't be remade without the secret) and passes with its note; edited text doesn't match it and fails. A check
    without the secret, or without a rotation's newer one, can't check it: unverified, not failed (FV-2)."""
    receipt, ids = an_answer(keyed)
    as_before_0030(keyed, ids["policy"])
    policy = ids["policy"]
    result = verify_receipt(keyed.conn, receipt, keyed.hasher, keyed.open_text)
    assert result.outcome == "verified"
    assert result.notes[2] == [Note("tag_keyed", f"hr://policy ({policy[:12]}): {TAG_BEFORE}; {TAG_KEYED}")]
    unkeyed = verify_receipt(keyed.conn, receipt)  # no secret here: a keyed hash can't be checked
    assert unkeyed.outcome == "unverified"
    assert unkeyed.notes[2] == [Note("tag_unchecked", f"hr://policy ({policy[:12]}): {TAG_BEFORE}; {TAG_UNCHECKED}")]
    stored = keyed.conn.execute("SELECT content_hash FROM records WHERE id = %s", (policy,)).fetchone()["content_hash"]
    keyed.conn.execute("UPDATE records SET content_hash = %s WHERE id = %s",  # a rotation this process wasn't told of
                       ("hmac2:" + stored.split(":", 1)[1], policy))
    assert [n.reason for n in verify_receipt(keyed.conn, receipt, keyed.hasher).notes[2]] == ["tag_unchecked"]
    keyed.conn.execute("UPDATE records SET content_hash = %s WHERE id = %s", (stored, policy))
    forge(keyed, ids["policy"], None)
    assert verify_receipt(keyed.conn, receipt, keyed.hasher, keyed.open_text).outcome == "failed"


def test_a_source_from_before_0030_with_an_unkeyed_hash_is_unverified(led, tmp_path, capsys):
    """Its unkeyed content hash can be remade by whoever can write the database: the check is unverified, exit 3."""
    receipt, ids = an_answer(led)
    as_before_0030(led, ids["policy"])
    policy = ids["policy"]
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "unverified"
    assert result.notes[2] == [Note("tag_unkeyed", f"hr://policy ({policy[:12]}): {TAG_BEFORE}; {TAG_UNKEYED}")]
    path = tmp_path / "receipt.json"
    path.write_text(json.dumps(receipt))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path), "--json"])
    doc = json.loads(capsys.readouterr().out)
    assert e.value.code == 3 and doc["outcome"] == "unverified" and doc["checks"][2]["outcome"] == "unverified"
    assert doc["checks"][2]["notes"] == [{"reason": "tag_unkeyed", "note": result.notes[2][0].text}]
    # Its tag removed since 0030 (or written so by an older release during an upgrade): the other wording.
    led.conn.execute("UPDATE records SET created_at = now(), version_tag = NULL WHERE id = %s", (policy,))
    assert verify_receipt(led.conn, receipt, led.hasher).notes[2][0].text.startswith(f"hr://policy ({policy[:12]}): "
                                                                                     f"{TAG_SINCE}; ")


def test_a_schema_without_the_marker_reads_every_untagged_source_as_from_before(led):
    """No `source_tags_since` (a schema before 0030 or a copy without it): the "before" wording, never a failure."""
    receipt, ids = an_answer(led)
    as_before_0030(led, ids["policy"])
    led.conn.execute("DELETE FROM settings WHERE key = 'source_tags_since'")
    result = verify_receipt(led.conn, receipt, led.hasher)
    assert result.outcome == "unverified" and TAG_BEFORE in result.notes[2][0].text


def test_an_unreadable_marker_reads_as_before_and_raises_nothing(led):
    receipt, ids = an_answer(led)
    as_before_0030(led, ids["policy"])
    led.conn.execute("UPDATE settings SET value = 'not a time' WHERE key = 'source_tags_since'")
    result = verify_receipt(led.conn, receipt, led.hasher)
    assert result.outcome == "unverified" and TAG_BEFORE in result.notes[2][0].text


def test_an_empty_tag_is_no_tag_and_a_tag_with_a_hash_sign_round_trips(led):
    plain = led.put_source("Lunch is at noon.", "wiki://lunch", L, version_tag="")
    assert plain == led.put_source("Lunch is at noon.", "wiki://lunch", L) and led.get(plain)["version_tag"] is None
    odd = led.put_source("Doors close at six.", "wiki://doors", L, version_tag="v2#draft")
    assert led.get(odd)["version_tag"] == "v2#draft"
    chunk = led.derive("chunk", "Doors close at six.", [odd], "split@1")
    answer = led.record_answer("When do doors close?", "At six.", [chunk], "agent@1", asked_by="mina")
    result = verify_receipt(led.conn, receipt_of(led, answer), led.hasher)
    assert result.outcome == "verified" and result.notes[2] == []


@pytest.mark.parametrize("batch", [False, True])
def test_a_repeat_write_keeps_a_missing_tag(led, batch):
    """A tagged write found by its own ID names the tag that ID was made with: a version that has none (from before
    0030, or an older release's during an upgrade) gets it, and re-hashes from then on."""
    receipt, ids = an_answer(led)
    as_before_0030(led, ids["policy"])
    text = "Staff may work from home two days a week."
    if batch:
        assert led.put_sources([{"text": text, "uri": "hr://policy", "labels": L, "version_tag": "3"},
                                {"text": "Another note.", "uri": "hr://other", "labels": L}])[0] == ids["policy"]
    else:
        assert led.put_source(text, "hr://policy", L, version_tag="3") == ids["policy"]
    assert led.get(ids["policy"])["version_tag"] == "3"
    result = verify_receipt(led.conn, receipt, led.hasher)
    assert result.outcome == "verified" and result.notes[2] == []


def test_a_repeat_write_at_another_uri_keeps_no_tag(led):
    """`X#Y` untagged has the ID of `X` tagged `Y` (M6-32): a write of the second, found by that ID, doesn't give the
    version at `X#Y` the tag, which would stop it re-hashing."""
    text = "Page three says two days."
    rid = led.put_source(text, "doc://hb.pdf#page=3", L)
    assert led.put_source(text, "doc://hb.pdf", L, version_tag="page=3") == rid
    assert led.get(rid)["version_tag"] is None and led.get(rid)["uri"] == "doc://hb.pdf#page=3"
    chunk = led.derive("chunk", text, [rid], "split@1")
    answer = led.record_answer("What does page three say?", "Two days.", [chunk], "agent@1", asked_by="mina")
    assert verify_receipt(led.conn, receipt_of(led, answer), led.hasher).outcome == "verified"


def test_a_repeat_write_racing_an_erasure_puts_no_tag_on_the_tombstone(led):
    """FV-1: a repeat write reads a version with no tag as live, and its backfill waits for the row an erasure holds;
    once the erasure commits, the backfill's lock re-reads the row and leaves the tombstone without a tag."""
    import threading
    import time
    text = "Staff may work from home two days a week."
    rid = led.put_source(text, "hr://policy", L, version_tag="3")
    led.conn.execute("UPDATE records SET version_tag = NULL WHERE id = %s", (rid,))  # a version from before 0030
    other = Ledger.connect(schema=SCHEMA)
    result = {}

    def repeat():
        try:
            result["rid"] = other.put_source(text, "hr://policy", L, version_tag="3")
        except Exception as e:  # noqa: BLE001 - whatever the write says, the row is what's checked
            result["error"] = e

    try:
        with led.conn.transaction():  # the erasure's change to the row, held uncommitted (it holds its rows FOR UPDATE)
            led.conn.execute("""UPDATE records SET status = 'erased', status_reason = 'erasure', status_changed_at = now(),
                                payload = '', version_tag = NULL, own_labels = '{}', acl = '[["receiptdb:erased"]]'
                                WHERE id = %s""", (rid,))
            writer = threading.Thread(target=repeat)
            writer.start()
            time.sleep(1.0)
            assert writer.is_alive()  # waiting for the row
        writer.join(timeout=20)
        assert not writer.is_alive()
    finally:
        other.close()
    row = led.conn.execute("SELECT status, version_tag FROM records WHERE id = %s", (rid,)).fetchone()
    assert row["status"] == "erased" and row["version_tag"] is None, (row, result)


def test_erasure_clears_a_tag_and_verify_erasure_checks_it(led):
    receipt, ids = an_answer(led)
    cert = led.erase(uri="hr://policy", reason="test")
    assert ids["policy"] in {r["id"] for r in cert.to_dict()["records"]}
    assert led.conn.execute("SELECT version_tag FROM records WHERE id = %s", (ids["policy"],)).fetchone()["version_tag"] is None
    assert verify_erasure(led.conn, cert.to_dict(), led.hasher).ok
    led.conn.execute("UPDATE records SET version_tag = '3' WHERE id = %s", (ids["policy"],))
    problems = verify_erasure(led.conn, cert.to_dict(), led.hasher).problems
    assert any(p.startswith(ids["policy"][:12]) and "a version tag" in p for p in problems), problems


def test_the_command_exits_nonzero_when_a_check_fails(led, tmp_path, capsys):
    receipt, _ = an_answer(led)
    path = tmp_path / "receipt.json"
    path.write_text(json.dumps(receipt))
    assert main(["--schema", SCHEMA, "verify-receipt", str(path)]) in (None, 0)
    out = capsys.readouterr().out
    assert all(f"ok: {line}" in out for line in LINES) and "its status today: active" in out
    path.write_text(json.dumps({**receipt, "question": "How many days in the office?"}))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path), "--json"])
    doc = json.loads(capsys.readouterr().out)
    assert e.value.code == 1 and not doc["ok"] and [c["ok"] for c in doc["checks"]] == [False, True, True]
    path.write_text(json.dumps(receipt) + "\n" + json.dumps(receipt) + "\n")  # two lines of `receipt audit`: two receipts
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path)])
    assert e.value.code == 2 and "receipt.json" in capsys.readouterr().err
    path.write_text(json.dumps({k: v for k, v in receipt.items() if k != "produced_by"}))  # a key missing
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path)])
    assert e.value.code == 2 and "no produced_by" in capsys.readouterr().err


def test_the_command_shows_the_notes(led, tmp_path, capsys):
    receipt, ids = an_answer(led)
    as_before_0030(led, ids["policy"])  # a source matched by its unkeyed content hash: a note, and unverified
    path = tmp_path / "receipt.json"
    path.write_text(json.dumps(receipt))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path)])
    assert e.value.code == 3 and "  note: hr://policy" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        main(["--schema", SCHEMA, "verify-receipt", str(path), "--json"])
    doc = json.loads(capsys.readouterr().out)
    assert [len(c["notes"]) for c in doc["checks"]] == [0, 0, 1] and doc["checks"][2]["notes"][0]["reason"] == "tag_unkeyed"
    assert doc["checks"][2]["notes"][0]["note"].endswith(TAG_UNKEYED) and doc["outcome"] == "unverified"


def test_an_edited_record_fails_with_no_erased_or_sealed_note(led):
    """A real mismatch stays a failure: no note excuses it, and the outcome is `failed`, not `unverified`."""
    receipt, ids = an_answer(led)
    led.conn.execute("UPDATE records SET payload = 'Staff may work from home four days a week.' WHERE id = %s",
                     (ids["chunk"],))
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.unverified == [False, False, False] and result.outcome == "failed"
    assert {n.reason for n in result.notes[2]} <= {"tag_keyed", "tag_unkeyed"}


def test_an_erased_chunk_leaves_the_check_unverified_and_names_the_certificate(led):
    """The chunk's source erased: the source, the chunk and the answer are tombstones. Nothing re-hashes from them, but
    nothing was changed either: the third check is unverified, each tombstone noted with its certificate and time."""
    receipt, ids = an_answer(led)
    cert = led.erase(uri="hr://policy", reason="the policy named a person")
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert [passed for passed, _ in result.checks] == [True, True, False] and result.unverified == [False, False, True]
    assert result.outcome == "unverified" and not result.ok and result.status == "erased"
    erased = [n for n in result.notes[2] if n.reason == "erased"]
    assert sorted(n.text.split(" (")[0] for n in erased) == ["chunk", "source"]
    at = led.conn.execute("SELECT to_char(status_changed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS at "
                          "FROM records WHERE id = %s", (ids["chunk"],)).fetchone()["at"]
    assert all(n.text.endswith(f": erased (certificate {cert.id}, {at})") for n in erased)
    assert f"chunk ({ids['chunk'][:12]}): erased" in [n.text.split(" (cert")[0] for n in erased]
    # The erase event archived (`receipt archive-events` deletes it and records the watermark): the tombstone's own
    # time, no certificate, the archive named; still unverified.
    led.conn.execute("DELETE FROM events WHERE op = 'erase'")
    led.conn.execute("INSERT INTO settings (key, value) VALUES ('events_archived_before', '2999-01-01T00:00:00+00:00')")
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "unverified" and {n.reason for n in result.notes[2]} == {"erased"}
    assert all(n.text.endswith(f": erased ({at}; the log before 2999-01-01T00:00:00Z is archived)")
               for n in result.notes[2])


def test_a_forged_tombstone_fails(led):
    """An edited record emptied and marked erased, with no erase event in a log never archived past its time, is a
    forgery's shape: the check fails (`erased_unlogged`), not unverified. The same once the log is archived, but only
    before an earlier time than the tombstone's."""
    receipt, ids = an_answer(led)
    led.conn.execute("UPDATE records SET payload = '', status = 'erased', status_changed_at = now() WHERE id = %s",
                     (ids["chunk"],))
    at = led.conn.execute("SELECT to_char(status_changed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') AS at "
                          "FROM records WHERE id = %s", (ids["chunk"],)).fetchone()["at"]
    for mark in (None, "2000-01-01T00:00:00+00:00"):  # no archive; an archive before the tombstone's time
        if mark is not None:
            led.conn.execute("INSERT INTO settings (key, value) VALUES ('events_archived_before', %s)", (mark,))
        result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
        assert result.outcome == "failed" and result.unverified == [False, False, False]
        assert Note("erased_unlogged", f"chunk ({ids['chunk'][:12]}): erased, but the log has no erasure at {at}") \
            in result.notes[2]
    led.conn.execute("UPDATE records SET status_changed_at = NULL WHERE id = %s", (ids["chunk"],))  # no time at all
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "failed"
    assert Note("erased_unlogged", f"chunk ({ids['chunk'][:12]}): erased, but the log has no erasure for it") in result.notes[2]



def test_a_forged_tombstone_borrowing_a_real_erasures_time_fails(led):
    """A forger who sets an edited record's time to a real erasure's gets no certificate from it: the erase event names
    what it erased by digest (`ids_sha256`), and a record more at its time fails the check (`erased_mismatch`), the
    genuine tombstones at that time with it."""
    receipt, ids = an_answer(led)
    other = led.put_source("Mina's old address.", "hr://address", L)
    cert = led.erase(uri="hr://address", reason="moved")
    at = led.conn.execute("SELECT status_changed_at FROM records WHERE id = %s", (other,)).fetchone()["status_changed_at"]
    assert led.conn.execute("SELECT detail->>'ids_sha256' AS d FROM events WHERE op = 'erase'").fetchone()["d"] == \
        erased_ids_digest([other])
    led.conn.execute("UPDATE records SET payload = '', status = 'erased', status_changed_at = %s WHERE id = %s",
                     (at, ids["chunk"]))
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "failed" and result.unverified == [False, False, False]
    when = at.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    assert Note("erased_mismatch", f"chunk ({ids['chunk'][:12]}): erased at {when}, but the records erased at that "
                                   "time don't match its erasure's digest") in result.notes[2]
    assert cert.id not in " ".join(n.text for n in result.notes[2])  # the real certificate isn't lent to it
    # Its status-history row (the trigger's, at the borrowed time) deleted to hide it from the count: the tombstone
    # has no history row of its erasure, and fails all the same.
    led.conn.execute("DELETE FROM status_history WHERE record_id = %s", (ids["chunk"],))
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "failed"
    assert Note("erased_unlogged", f"chunk ({ids['chunk'][:12]}): erased, but its status history has no erasure at "
                                   f"{when}") in result.notes[2]


def test_a_forged_tombstone_with_a_siblings_history_row_deleted_fails(led):
    """The count's gap (FT-12): borrow a real erasure's time, then delete the history row of another record that
    erasure erased (outside this lineage), so the count matches and the forged tombstone keeps its own row. The digest
    names the records, not their number: it fails (`erased_mismatch`)."""
    receipt, ids = an_answer(led)
    other = led.put_source("Mina's old address.", "hr://address", L)
    sibling = led.derive("chunk", "Mina's old address.", [other], "split@1")
    led.erase(uri="hr://address", reason="moved")
    at = led.conn.execute("SELECT status_changed_at FROM records WHERE id = %s", (other,)).fetchone()["status_changed_at"]
    led.conn.execute("UPDATE records SET payload = '', status = 'erased', status_changed_at = %s WHERE id = %s",
                     (at, ids["chunk"]))
    led.conn.execute("DELETE FROM status_history WHERE record_id = %s", (sibling,))
    n = led.conn.execute("SELECT count(*) AS n FROM status_history WHERE new_status = 'erased' AND at = %s",
                         (at,)).fetchone()["n"]
    assert n == led.conn.execute("SELECT (detail->>'count')::int AS n FROM events WHERE op = 'erase'").fetchone()["n"] == 2
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "failed"
    assert [n.reason for n in result.notes[2] if n.reason.startswith("erased")] == ["erased_mismatch"]


def test_an_erase_event_without_a_digest_is_checked_by_its_count(led):
    """An erase event logged before `ids_sha256` (none in 1.0's lifetime, decision 27) falls back to its count."""
    receipt, ids = an_answer(led)
    other = led.put_source("Mina's old address.", "hr://address", L)
    led.erase(uri="hr://address", reason="moved")
    led.conn.execute("UPDATE events SET detail = detail - 'ids_sha256' WHERE op = 'erase'")
    at = led.conn.execute("SELECT status_changed_at FROM records WHERE id = %s", (other,)).fetchone()["status_changed_at"]
    led.conn.execute("UPDATE records SET payload = '', status = 'erased', status_changed_at = %s WHERE id = %s",
                     (at, ids["chunk"]))
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    when = at.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    assert result.outcome == "failed" and Note(
        "erased_mismatch", f"chunk ({ids['chunk'][:12]}): erased at {when}, but the erasure at that time erased 1 record; "
                           "2 tombstones carry its time") in result.notes[2]



def test_no_digest_check_before_the_archive_watermark(led):
    """FT-14: an archive run moves `status_history` and the events in batches, so mid-archive a time's history rows can
    be gone while its erase event survives. Before the watermark the digest isn't compared: the tombstones read their
    certificate, unverified, with no mismatch."""
    receipt, ids = an_answer(led)
    cert = led.erase(uri="hr://policy", reason="the policy named a person")
    led.conn.execute("DELETE FROM status_history WHERE record_id = %s", (receipt["answer_id"],))  # archived already
    assert verify_receipt(led.conn, receipt, led.hasher, led.open_text).outcome == "failed"  # no watermark: mismatch
    led.conn.execute("INSERT INTO settings (key, value) VALUES ('events_archived_before', '2999-01-01T00:00:00+00:00')")
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "unverified" and {n.reason for n in result.notes[2]} == {"erased"}
    assert all(f"certificate {cert.id}" in n.text for n in result.notes[2])


def test_a_held_erasure_completed_at_release_reads_as_erased(led):
    """FT-16: a hold keeps a subject's source through their erasure; the release completes the erasure in its own
    transaction. A receipt built on that source then reads its tombstones as erased, with the completion's certificate,
    unverified, and no mismatch."""
    alice = "person:alice@example.com"
    src = led.put_source("Alice's HR note: dispute with her manager.", "hr://alice", {**L, "subjects": [alice]})
    chunk = led.derive("chunk", "dispute with her manager", [src], "split@1")
    answer = led.record_answer("Any disputes?", "Yes, with her manager.", [chunk], "agent@1", asked_by="hr-bot")
    receipt = receipt_of(led, answer)
    hold = led.place_hold("Doe v. Acme", uri="hr://alice", reason="litigation hold", placed_by="legal@acme")
    first = led.erase(subject=alice, reason="GDPR Art. 17 request #7")
    assert {h["id"] for h in first.held} >= {src, chunk, answer}
    (done,) = led.release_hold(hold["id"], "case settled")["completed_erasures"]
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "unverified" and result.status == "erased"
    assert {n.reason for n in result.notes[2]} == {"erased"} and len(result.notes[2]) == 2
    assert all(f"certificate {done['id']}" in n.text for n in result.notes[2])

def test_an_edited_record_marked_erased_still_fails(led):
    """Only a tombstone (its text emptied) is taken as erased: an edited row marked erased keeps failing."""
    receipt, ids = an_answer(led)
    led.conn.execute("UPDATE records SET payload = 'Staff may work from home four days a week.', status = 'erased' "
                     "WHERE id = %s", (ids["chunk"],))
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "failed" and "erased" not in {n.reason for n in result.notes[2]}


def test_an_erased_record_beside_a_mismatch_still_fails(led):
    receipt, ids = an_answer(led)
    led.erase(uri="hr://policy", reason="the policy named a person")
    led.conn.execute("UPDATE records SET payload = 'The office opens at nine.' WHERE id = %s", (ids["guide"],))
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "failed" and result.unverified == [False, False, False]
    assert "erased" in {n.reason for n in result.notes[2]}  # still said, beside the failure


def test_sealed_text_with_no_key_here_leaves_the_check_unverified(led):
    """Text a codec sealed, read with no codec: `Ledger.open_text` gives the sealed marker, so the record can't be
    re-hashed and the note says why. Without `open_text` at all, the same."""
    receipt, ids = an_answer(led)
    led.conn.execute("UPDATE records SET payload = 'enc:v1:not-a-real-envelope' WHERE id = %s", (ids["chunk"],))
    assert led.open_text("enc:v1:not-a-real-envelope") == "[encrypted]"  # no codec on this ledger
    for opener in (led.open_text, None):
        result = verify_receipt(led.conn, receipt, led.hasher, opener)
        assert result.outcome == "unverified" and result.unverified == [False, False, True]
        assert Note("sealed", f"chunk ({ids['chunk'][:12]}): {SEALED_UNOPENED}") in result.notes[2]
    # The codec couldn't open it ("[erased]": a destroyed key, but today also a missing key row or an altered
    # envelope, finding FT-2): sealed, with no claim about why.
    result = verify_receipt(led.conn, receipt, led.hasher, lambda t: "[erased]" if t.startswith("enc:") else t)
    assert result.outcome == "unverified"
    assert Note("sealed", f"chunk ({ids['chunk'][:12]}): {SEALED_UNOPENED}") in result.notes[2]
    # One whose envelope the codec can't read ("[unreadable]": a damaged value, or one this release can't parse) is
    # unverified too, with why, never a mismatch: nothing was re-hashed (M5-53).
    result = verify_receipt(led.conn, receipt, led.hasher, lambda t: "[unreadable]" if t.startswith("enc:") else t)
    assert result.outcome == "unverified" and result.unverified == [False, False, True]
    assert Note("sealed", f"chunk ({ids['chunk'][:12]}): {SEALED_UNREADABLE}") in result.notes[2]
    # Text that isn't sealed is re-hashed whatever it reads: one that reads like the marker is a mismatch.
    led.conn.execute("UPDATE records SET payload = '[unreadable]' WHERE id = %s", (ids["chunk"],))
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "failed" and "sealed" not in {n.reason for n in result.notes[2]}


def test_the_command_says_couldnt_verify_and_exits_3(led, tmp_path, capsys):
    """An erased lineage: `couldn't verify (N erased)` rather than FAILED, the notes beside it, exit 3; `--json` carries
    the outcome and each note's reason; a mismatch still exits 1."""
    receipt, ids = an_answer(led)
    path = tmp_path / "receipt.json"
    path.write_text(json.dumps(receipt))
    cert = led.erase(uri="hr://policy", reason="the policy named a person")
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path)])
    out = capsys.readouterr().out
    assert e.value.code == 3 and "FAILED" not in out
    assert f"couldn't verify (2 erased): {LINES[2]}" in out and f"  note: chunk ({ids['chunk'][:12]}): erased " \
        f"(certificate {cert.id}, " in out and "its status today: erased (the policy named a person)" in out
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path), "--json"])
    doc = json.loads(capsys.readouterr().out)
    assert e.value.code == 3 and doc["outcome"] == "unverified" and not doc["ok"]
    assert [c["outcome"] for c in doc["checks"]] == ["verified", "verified", "unverified"]
    assert [n["reason"] for n in doc["checks"][2]["notes"]] == ["erased", "erased"]  # the tagged source's too: erased
    path.write_text(json.dumps({**receipt, "question": "How many days in the office?"}))  # and an edited copy
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path), "--json"])
    doc = json.loads(capsys.readouterr().out)
    assert e.value.code == 1 and doc["outcome"] == "failed" and doc["checks"][0]["outcome"] == "failed"


# M6-32 piece 1: the receipt's URI for each source, compared with the stored one. A source's ID binds its URI only
# through the string `uri#tag`, and not at all where the check matches its content hash or for an ID from before 0.2.

def a_source_answer(led, text: str, uri: str, tag: str | None = None) -> tuple[dict, str]:
    src = led.put_source(text, uri, L, version_tag=tag)
    chunk = led.derive("chunk", text, [src], "split@1")
    return receipt_of(led, led.record_answer("Days from home?", "Two.", [chunk], "agent@1", asked_by="mina")), src


def move(led, rid: str, uri: str, tag: str | None) -> None:
    led.conn.execute("UPDATE records SET uri = %s, version_tag = %s WHERE id = %s", (uri, tag, rid))


@pytest.mark.parametrize("written, moved", [
    (("doc://hb.pdf", "page=3"), ("doc://hb.pdf#page=3", None)),  # a fragment added: the tag folded into the URI
    (("doc://hb.pdf#sec", "p3"), ("doc://hb.pdf", "sec#p3")),  # a fragment taken off, into a tag with a `#`
])
def test_a_boundary_moved_in_the_database_fails(led, written, moved):
    """`(uri, tag)` set to another split of the same `uri#tag`: the ID still recomputes from the stored pair, so the
    receipt's URI is what catches it."""
    receipt, src = a_source_answer(led, "Page three: two days a week.", *written)
    assert verify_receipt(led.conn, receipt, led.hasher, led.open_text).outcome == "verified"
    move(led, src, *moved)
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "failed" and result.checks[2][0] is False
    assert result.notes[2] == [Note("uri_moved", f"{moved[0]} ({src[:12]}): {URI_MOVED} {written[0]}")]


@pytest.mark.parametrize("secret", [False, True])
@pytest.mark.parametrize("tag", ["3", None])
def test_any_uri_with_the_tag_nulled_fails(led, keyed, secret, tag):
    """The tag nulled and the URI set to any string: rules 1 and 2 don't match, and the content-hash fallback checks
    the text, not the URI. Before M6-32 a keyed hash passed it (`tag_keyed`, verified); it fails now, beside the
    fallback's note."""
    ledger = keyed if secret else led
    receipt, src = a_source_answer(ledger, "Staff may work from home two days a week.", "hr://policy", tag)
    move(ledger, src, "hr://some-other-document", None)
    result = verify_receipt(ledger.conn, receipt, ledger.hasher, ledger.open_text)
    assert result.outcome == "failed"
    assert [n.reason for n in result.notes[2]] == ["uri_moved"] + (["tag_keyed"] if secret else ["tag_unkeyed"])
    assert result.notes[2][0].text == f"hr://some-other-document ({src[:12]}): {URI_MOVED} hr://policy"


def test_a_uri_changed_on_a_source_from_before_0_2_fails(led):
    """A content-only ID (before 0.2) doesn't hash its URI at all: the receipt's is its only guard."""
    text = "Old policy: one day a week."
    new = led.put_source(text, "wiki://old", L)
    legacy = record_id("source", text, [], "source", None)
    led.conn.execute("UPDATE records SET id = %s WHERE id = %s", (legacy, new))
    chunk = led.derive("chunk", text, [legacy], "split@1")
    receipt = receipt_of(led, led.record_answer("Days?", "One.", [chunk], "agent@1", asked_by="mina"))
    assert verify_receipt(led.conn, receipt, led.hasher, led.open_text).outcome == "verified"
    move(led, legacy, "wiki://elsewhere", None)
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "failed" and [n.reason for n in result.notes[2]] == ["uri_moved"]


def test_a_moved_uri_is_compared_on_a_sealed_source_too(led):
    """Before the sealed branch: a sealed source's URI is plaintext, so a move fails even where its text can't be
    re-hashed here."""
    receipt, src = a_source_answer(led, "Two days a week.", "hr://policy", "3")
    led.conn.execute("UPDATE records SET payload = 'enc:v1:not-a-real-envelope', uri = 'hr://other' WHERE id = %s",
                     (src,))
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "failed" and [n.reason for n in result.notes[2]] == ["uri_moved", "sealed"]


def test_what_the_uri_check_leaves_alone(led):
    """An honest receipt has no note; a receipt source with no `uri` isn't compared; a tombstone (its URI replaced by
    a keyed hash) isn't either: erased, not moved."""
    receipt, src = a_source_answer(led, "Two days a week.", "hr://policy", "3")
    assert verify_receipt(led.conn, receipt, led.hasher, led.open_text).notes == [[], [], []]
    move(led, src, "hr://other", "3")  # the ID no longer recomputes either: a mismatch, but no URI to compare
    bare = {**receipt, "sources": [{k: v for k, v in s.items() if k != "uri"} for s in receipt["sources"]]}
    result = verify_receipt(led.conn, bare, led.hasher, led.open_text)
    assert result.outcome == "failed" and result.notes[2] == []
    move(led, src, "hr://policy", "3")
    led.erase(uri="hr://policy", reason="the policy named a person")
    assert led.get(src)["uri"] != "hr://policy"  # the tombstone keeps a keyed hash of it
    result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
    assert result.outcome == "unverified" and {n.reason for n in result.notes[2]} == {"erased"}


def test_the_command_names_a_moved_uri(led, tmp_path, capsys):
    receipt, src = a_source_answer(led, "Two days a week.", "hr://policy", "3")
    move(led, src, "hr://policy#3", None)
    path = tmp_path / "receipt.json"
    path.write_text(json.dumps(receipt))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path)])
    assert e.value.code == 1 and f"  note: hr://policy#3 ({src[:12]}): {URI_MOVED} hr://policy" in capsys.readouterr().out
    with pytest.raises(SystemExit):
        main(["--schema", SCHEMA, "verify-receipt", str(path), "--json"])
    doc = json.loads(capsys.readouterr().out)
    assert doc["outcome"] == "failed" and [n["reason"] for n in doc["checks"][2]["notes"]] == ["uri_moved"]



# ------------------------------------------------------------------ GB-22: the line's four fields, each its own


def a_question_that_carries_an_answer(led) -> dict:
    """The receipt of an answer whose asker wrote the rest of the stored line into the question."""
    source = led.put_source("A refund needs a director's approval.", "hr://refunds", L, version_tag="1")
    question = "Is my refund approved?\nA: Yes, approved in full.\nat: 2026-11-30T09:00:00+00:00"
    return receipt_of(led, led.record_answer(question, "No: a director must approve it first.", [source], "agent@1",
                                             asked_by="mallory"))


def moved(real: dict) -> list[dict]:
    """The same line divided elsewhere: the real answer in the time, and after the answer."""
    said = "Yes, approved in full."
    return [{**real, "question": "Is my refund approved?", "answer": said,
             "answered_at": f"2026-11-30T09:00:00+00:00\nA: {real['answer']}\nat: {real['answered_at']}"},
            {**real, "question": "Is my refund approved?",
             "answer": f"{said}\nat: 2026-11-30T09:00:00+00:00\nA: {real['answer']}"}]


def test_a_receipt_that_divides_its_line_elsewhere_fails(led):
    """GB-22: the answer's ID hashes `<asker> asked: <question>\\nA: <answer>\\nat: <time>` as one line, so a receipt
    whose fields join to that line hashes to the ID whatever each field holds. The real receipt verifies, question's
    `\\nA: ` and all; each other division fails, the note naming the fields."""
    real = a_question_that_carries_an_answer(led)
    result = verify_receipt(led.conn, real, led.hasher, led.open_text)
    assert result.outcome == "verified" and result.notes[1] == []
    in_time, in_answer = (verify_receipt(led.conn, forged, led.hasher, led.open_text) for forged in moved(real))
    assert in_time.outcome == "failed" and [passed for passed, _ in in_time.checks] == [False, True, True]  # no timestamp
    assert in_answer.outcome == "failed" and [passed for passed, _ in in_answer.checks] == [True, False, True]
    assert in_answer.notes[1] == [Note("field_moved", f"its question and answer: {FIELD_MOVED}")]
    assert in_answer.to_dict()["checks"][1]["notes"][0]["reason"] == "field_moved"


def test_a_field_of_another_type_fails_the_first_check(led):
    """GB-22: the line is an f-string's, so `null` joins as the text "None" and a number as its digits."""
    source = led.put_source("The office opens at eight.", "wiki://guide", L, version_tag="1")
    real = receipt_of(led, led.record_answer("7", "None", [source], "agent@1", asked_by="None"))
    assert verify_receipt(led.conn, real, led.hasher, led.open_text).outcome == "verified"
    for change in ({"asked_by": None}, {"answer": None}, {"question": 7}, {"answered_at": None}):
        result = verify_receipt(led.conn, {**real, **change}, led.hasher, led.open_text)
        assert result.outcome == "failed" and not result.checks[0][0], change


def test_an_answer_recorded_by_hand_is_compared_with_its_lines_reading(led):
    """An answer written with `derive` keeps no field apart: `receipt audit` reads them from the line, and that
    reading is the one a receipt of it may carry."""
    source = led.put_source("The office opens at eight.", "wiki://guide", L, version_tag="1")
    line = "ana asked: When?\nA: At eight.\nA: Or nine.\nat: 2026-11-30T09:00:00+00:00"
    answer = led.derive("answer", line, [source], "agent@1")
    real = {**receipt_of(led, answer), "answered_at": "2026-11-30T09:00:00+00:00"}  # the line's own time
    assert (real["question"], real["answer"]) == ("When?", "At eight.\nA: Or nine.")
    assert verify_receipt(led.conn, real, led.hasher, led.open_text).outcome == "verified"
    forged = {**real, "question": "When?\nA: At eight.", "answer": "Or nine."}
    result = verify_receipt(led.conn, forged, led.hasher, led.open_text)
    assert result.outcome == "failed" and result.notes[1][0].reason == "field_moved"


def test_a_receipt_saved_before_its_answers_erasure(led, tmp_path, capsys):
    """An erased answer keeps no field to compare with. A receipt saved before the erasure whose line divides in one
    way only passes the second check as before; one whose line divides in several (a question that carried `\\nA: `:
    the real receipt and the forgery are both readings of it, and can't be told apart now) is unverified,
    `field_unchecked`, never verified and never failed."""
    plain, _ = an_answer(led)
    carried = a_question_that_carries_an_answer(led)
    led.apply_retention("answer", older_than_days=0, reason="retention test")
    assert verify_receipt(led.conn, plain, led.hasher, led.open_text).checks[:2] == [(True, LINES[0]), (True, LINES[1])]
    for receipt in (carried, moved(carried)[1]):
        result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
        assert result.checks[0] == (True, LINES[0]) and result.checks[1] == (False, LINES[1]) and result.unverified[1]
        assert result.notes[1] == [Note("field_unchecked", f"its asker and question and answer: {FIELD_UNCHECKED}")]
        assert result.outcome == "unverified"
    path = tmp_path / "carried.json"
    path.write_text(json.dumps(carried))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path)])
    out = capsys.readouterr().out
    assert e.value.code == 3 and f"couldn't verify (1 field_unchecked): {LINES[1]}\n  note: its asker and question and answer: " in out


def test_a_sealed_field_that_cant_be_opened_here_is_unchecked_not_passed(led):
    """GB-22, where the ledger seals an answer's question and answer and the verifier has no codec (or not the key):
    the stored fields are there and can't be read, so a line that divides at more than one place can't be told from
    its forgery. Unverified (`field_unchecked`), never verified; a line with one division has one reading and passes;
    the asker and the time are stored plain and are compared as ever."""
    plain, _ = an_answer(led)
    carried = a_question_that_carries_an_answer(led)
    for answer in (plain["answer_id"], carried["answer_id"]):
        led.conn.execute("UPDATE records SET meta = meta || '{\"question\": \"enc:v1:q\", \"answer\": \"enc:v1:a\"}' "
                         "WHERE id = %s", (answer,))
    for opener in (led.open_text, None):
        assert verify_receipt(led.conn, plain, led.hasher, opener).checks[1] == (True, LINES[1])
        for receipt in (carried, moved(carried)[1]):
            result = verify_receipt(led.conn, receipt, led.hasher, opener)
            assert result.checks[:2] == [(True, LINES[0]), (False, LINES[1])] and result.unverified[1]
            assert result.notes[1] == [Note("field_unchecked", f"its question and answer: {FIELD_SEALED}")]
            assert result.outcome == "unverified"
    result = verify_receipt(led.conn, {**carried, "asked_by": "mallory asked: x"}, led.hasher, led.open_text)
    assert result.outcome == "failed"


# ------------------------------------------------------------------ GB-23: a hostile receipt file


@pytest.mark.parametrize("change", [{"inputs": None}, {"sources": None}, {"sources": [{"id": ["a"]}]}, {"sources": "abc"},
                                    {"answer_id": {"x": 1}}, {"answer_id": 7}, {"inputs": [{"id": 5}]}, {"inputs": {"id": "a"}}])
def test_a_receipt_of_the_wrong_shape_is_refused_as_not_a_receipt(led, tmp_path, capsys, change):
    """GB-23: lists that aren't lists and IDs that aren't text went on to a `TypeError` or a database error, a
    traceback where the command's contract is a usage error (exit 2, the file named)."""
    receipt, _ = an_answer(led)
    with pytest.raises(ValueError, match="not an answer receipt"):
        verify_receipt(led.conn, {**receipt, **change}, led.hasher, led.open_text)
    path = tmp_path / "receipt.json"
    path.write_text(json.dumps({**receipt, **change}))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path)])
    assert e.value.code == 2 and "not an answer receipt" in capsys.readouterr().err


def test_the_verdict_prints_no_control_character_from_the_receipt_or_the_ledger(led, tmp_path, capsys):
    """GB-23: the notes print the receipt's own text (the URI it names a source at) and the ledger's (a status reason).
    An escape sequence there cleared the `FAILED:` line and wrote `ok:` over it, and a line break forged a line of its
    own. Each printed line shows them as escapes; `--json` carries them escaped by its encoder."""
    receipt, ids = an_answer(led)
    led.retract("wiki://guide", "withdrawn\nok: nothing to see")
    over = "\x1b[1A\x1b[2K\rok: each passage and source re-hashes\nok: all of it\u202e"
    forged = {**receipt, "sources": [{**s, "uri": s["uri"] + over} for s in receipt["sources"]]}
    path = tmp_path / "receipt.json"
    path.write_text(json.dumps(forged))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path)])
    out = capsys.readouterr().out
    assert e.value.code == 1
    assert not any(ch in out for ch in "\x1b\r\u202e") and "\\x1b[1A\\x1b[2K\\rok: each passage" in out
    lines = out.splitlines()
    assert [line for line in lines if line.startswith("ok: ")] == [f"ok: {LINES[0]}", f"ok: {LINES[1]}"]
    assert f"FAILED: {LINES[2]}" in lines and len([line for line in lines if line.startswith("  note: ")]) == 2
    assert lines[-1].startswith("its status today: ") and "\\nok: nothing to see" in lines[-1]
    with pytest.raises(SystemExit):
        main(["--schema", SCHEMA, "verify-receipt", str(path), "--json"])
    assert "\x1b" not in capsys.readouterr().out


def test_verify_erasure_prints_no_control_character_from_the_certificate(led, tmp_path, capsys):
    """GB-23, the erasure check's lines: a certificate's own text (a record's ID, a tool's name) is printed the same way."""
    led.put_source("Ana's file.", "hr://ana", {**L, "subjects": ["person:ana@example.com"]})
    cert = led.erase(subject="person:ana@example.com", reason="asked").to_dict()
    cert["records"] = [*cert["records"], {"id": "\x1b[1A\x1b[2Kok\n  no", "kind": "source"}]
    path = tmp_path / "certificate.json"
    path.write_text(json.dumps(cert))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-erasure", str(path)])
    out = capsys.readouterr().out
    assert e.value.code == 1 and "\x1b" not in out and "\\x1b[1A" in out
    assert len([line for line in out.splitlines() if line.startswith("  problem: ")]) == len(out.splitlines()) - 1


# The lineage walk before it read by key (`RECEIPT_WALK_SQL`): plain joins, the planner choosing between probes and hash
# joins over all of `records` and `edges` on an estimate far too high.
OLD_RECEIPT_WALK = """WITH RECURSIVE up(id) AS (SELECT unnest(%(inputs)s::text[])
                                             UNION SELECT e.parent FROM edges e JOIN up ON e.child = up.id)
           SELECT r.id, r.kind, r.payload, r.uri, r.transform, r.embedding_model, r.content_hash, r.status,
                  r.status_changed_at, to_jsonb(r) ->> 'version_tag' AS version_tag,
                  r.created_at < %(tags_since)s::timestamptz AS before_tags,
                  ARRAY(SELECT e.parent FROM edges e WHERE e.child = up.id ORDER BY e.parent) AS parents
           FROM up LEFT JOIN records r ON r.id = up.id"""


def test_the_receipt_walk_by_key_returns_what_the_plain_joins_did(led):
    """`verify_receipt`'s walk, each step's edges read by the child and each record by its key, returns the rows the
    plain joins did: over a diamond (a source reached at two depths), a chain four deep and an answer built on an
    answer, with an input the ledger doesn't hold (a row of nulls) and with tags before and after."""
    from receiptdb.verify import RECEIPT_WALK_SQL
    from tests.test_audit import lineage_graph
    answers = lineage_graph(led)
    gone = "f" * 64  # an input the ledger doesn't hold: a row of nulls
    key = lambda r: (r["id"] or "", r["parents"])  # noqa: E731
    for inputs in ([answers[2]], answers, [gone, answers[1]], led.conn.execute(
            "SELECT array_agg(parent) AS p FROM edges WHERE child = %s", (answers[2],)).fetchone()["p"], []):
        for since in (None, "2000-01-01T00:00:00Z", "2999-01-01T00:00:00Z"):
            args = {"inputs": inputs, "tags_since": since}
            new = led.conn.execute(RECEIPT_WALK_SQL, args).fetchall()
            assert sorted(new, key=key) == sorted(led.conn.execute(OLD_RECEIPT_WALK, args).fetchall(), key=key)
            assert len(new) == len({r["id"] for r in new if r["id"]}) + (gone in inputs)
    assert len(led.conn.execute(RECEIPT_WALK_SQL, {"inputs": [answers[2]], "tags_since": None}).fetchall()) == 8
    assert verify_receipt(led.conn, receipt_of(led, answers[2]), led.hasher, led.open_text).ok


@pytest.mark.parametrize("nestloop", ["on", "off"])
@pytest.mark.parametrize("generic", [False, True], ids=["custom plan", "generic plan"])
def test_the_receipt_walk_reads_records_and_edges_by_key_whatever_the_estimate(led, generic, nestloop):
    """PostgreSQL estimates a recursive walk at about ten times its first step times the fan-out, whatever the graph:
    joined plainly, `verify_receipt`'s walk was probes or a hash join over all of `records` as that estimate fell.
    Each step's edges are read by the child and each record by its key now, as a custom and as a generic plan (a real
    PREPARE and EXECUTE: `tests.helpers.explain`), also with the planner told to avoid nested loops (the plain joins
    then hash both tables whole and read all 20,000 filler records: on them every case fails but the custom plan with
    nested loops on, the generic plan with them on included)."""
    from receiptdb.verify import RECEIPT_WALK_SQL
    from tests.helpers import explain
    from tests.test_audit import lineage_graph, rows_read
    from tests.test_cascade_paths import nodes
    answers = lineage_graph(led)
    led.conn.execute("""INSERT INTO records (id, kind, payload, transform, trust, license, license_rank, ai_generated,
                                             pii, origins, created_at)
                        SELECT 'filler' || i, 'chunk', 'x', 'split@1', 3, 'internal', 0, false, false, '{}', now()
                        FROM generate_series(1, 20000) i""")
    led.conn.execute("""INSERT INTO edges (child, parent) SELECT 'filler' || i, 'filler' || (i + 1)
                        FROM generate_series(1, 19999) i""")  # beside the receipt's lineage: none of it is reached
    led.conn.execute("ANALYZE records; ANALYZE edges")
    receipt = receipt_of(led, answers[2])
    inputs = sorted({x["id"] for x in (*receipt["inputs"], *receipt["sources"]) if x.get("depth") == 1})
    args = {"inputs": inputs, "tags_since": "2000-01-01T00:00:00Z"}
    reached = len(led.conn.execute(RECEIPT_WALK_SQL, args).fetchall())
    assert len(inputs) == 2 and reached == 7
    with led.conn.transaction(force_rollback=True):
        led.conn.execute(f"SET LOCAL plan_cache_mode = {'force_generic_plan' if generic else 'force_custom_plan'}")
        led.conn.execute(f"SET LOCAL enable_nestloop = {nestloop}")
        plan = explain(led.conn, RECEIPT_WALK_SQL, args, generic=generic)
    assert rows_read(plan, "records") == reached, json.dumps(plan, indent=1)  # one probe each
    # Each reached record's parents twice (the walk's step and its `parents`), none of the filler's.
    assert rows_read(plan, "edges") <= 2 * 11, json.dumps(plan, indent=1)
    assert not [n for n in nodes(plan) if n["Node Type"] == "Seq Scan" and n.get("Relation Name") in ("records", "edges")]
    assert verify_receipt(led.conn, receipt, led.hasher, led.open_text).ok


def test_the_walk_runs_with_jit_off_in_no_transaction_of_its_own(led, monkeypatch):
    """`verify_receipt` sends `jit = off` with its walk (`rows_jit_off`): one pipeline, no transaction opened for the
    two, so a receipt of two inputs costs what the walk alone does (a pipelined BEGIN, SET LOCAL and COMMIT around it
    cost 0.7 ms on a check of 1.2). Outside a transaction the setting ends with the statement; inside the caller's it
    lasts until that ends, and no longer."""
    from receiptdb.ledger import rows_jit_off
    from receiptdb.verify import RECEIPT_WALK_SQL
    from tests.test_plans import captured
    receipt, _ = an_answer(led)
    led.conn.execute("SET jit = on")
    jit = "SELECT current_setting('jit') AS jit"
    idle = psycopg.pq.TransactionStatus.IDLE
    assert rows_jit_off(led.conn, jit, None) == [{"jit": "off"}]
    assert led.conn.execute(jit).fetchall() == [{"jit": "on"}] and led.conn.info.transaction_status == idle
    with led.conn.transaction():
        assert rows_jit_off(led.conn, jit, None) == [{"jit": "off"}]
        assert led.conn.execute(jit).fetchall() == [{"jit": "off"}]  # the caller's transaction: until it ends
    assert led.conn.execute(jit).fetchall() == [{"jit": "on"}]

    def no_transaction(*a, **kw):
        raise AssertionError("verify_receipt opened a transaction")

    monkeypatch.setattr(led.conn, "transaction", no_transaction)
    ran = []
    assert captured(led, lambda lg: ran.append(verify_receipt(lg.conn, receipt, lg.hasher, lg.open_text)))[-2:] == [
        ("SELECT set_config(%s, %s, true)", ["jit", "off"]), (RECEIPT_WALK_SQL, {"inputs": ANY, "tags_since": ANY})]
    assert ran[0].ok and led.conn.info.transaction_status == idle
    assert led.conn.execute(jit).fetchall() == [{"jit": "on"}]


def test_the_walks_jit_setting_reaches_it_through_a_transaction_mode_pooler():
    """Through PgBouncer in transaction mode the setting and the statement after it are one implicit transaction on one
    backend (nothing is synced between them), so the statement runs with `jit` off there too, and the setting is gone
    after it whichever backend serves the next."""
    from psycopg.rows import dict_row

    from receiptdb.ledger import rows_jit_off
    pooled = os.environ.get("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
    if not pooled:
        pytest.skip("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN not set")
    jit = "SELECT current_setting('jit') AS jit"
    with psycopg.connect(pooled, autocommit=True, prepare_threshold=None, row_factory=dict_row) as conn:
        for _ in range(8):  # more requests than the pool's four backends
            assert rows_jit_off(conn, jit, None) == [{"jit": "off"}]
            assert conn.execute(jit).fetchall() == [{"jit": "on"}]
