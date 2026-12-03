"""The independent erasure checker (roadmap M2-03): `receipt verify-erasure <certificate>`. It passes the erasures the
suite makes, and catches each kind of leftover planted after them."""

import hashlib
import json

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger
from receiptdb.cli import main
from receiptdb import verify
from receiptdb.verify import verify_erasure

SCHEMA = "receipt_test_verify_erasure"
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


def corpus(led):
    note = led.put_source("Dana's HR note", "hr://dana/note", {**L, "subjects": [DANA]})
    policy = led.put_source("the travel policy", "wiki://policy", L)
    nc, pc = (led.derive("chunk", t, [s], "split@1") for t, s in (("Dana's note text", note), ("policy text", policy)))
    for c in (nc, pc):
        led.embed(c, EMB)
    summary = led.derive("summary", "Dana and the policy", [nc, pc], "sum@1")
    led.record_answer("Dana's leave?", "May", [summary], "agent@1", asked_by="dana")
    led.retract("wiki://policy", "replaced")               # status history, a queued rebuild of the summary
    return {"note": note, "nc": nc, "summary": summary}


def check(led, cert, **kw):
    return verify_erasure(led.conn, cert.to_dict() if hasattr(cert, "to_dict") else cert, led.hasher, **kw)


def test_a_clean_erasure_by_subject_passes(led):
    corpus(led)
    cert = led.erase(subject=DANA, reason="GDPR #1")
    result = check(led, cert, subjects=[DANA])
    assert result.ok, result.problems
    assert result.records_checked == len(cert.records) >= 5


def test_a_failed_rebuild_of_an_erased_record_passes_once_the_erasure_scrubs_its_row(led):
    """GB-1: the summary's queued rebuild failed with a worker's error quoting Dana's note; the erasure leaves its row
    with a hashed reason and no error, and the check, which now reads that row whatever its state, passes."""
    ids = corpus(led)
    led.pending_rederive()
    led.complete_rederive(ids["summary"], None, error="ValueError: can't summarise \"Dana's note text\"")
    cert = led.erase(subject=DANA, reason="GDPR #1b")
    result = check(led, cert, subjects=[DANA])
    assert result.ok, result.problems
    row = led.conn.execute("SELECT state, error FROM rederive_queue WHERE record_id = %s", (ids["summary"],)).fetchone()
    assert dict(row) == {"state": "failed", "error": "erased"}


def test_a_clean_erasure_by_uri_passes_with_the_uri_from_the_certificate(led):
    corpus(led)
    cert = led.erase(uri="hr://dana/note", reason="GDPR #2")
    assert check(led, cert).ok


def test_what_a_hold_keeps_is_reported_as_kept_not_as_a_leftover(led):
    corpus(led)
    led.place_hold("Doe v. Acme", subject=DANA, reason="litigation")
    cert = led.erase(subject=DANA, reason="GDPR #3")
    result = check(led, cert, subjects=[DANA])
    assert result.ok and any(k.startswith("records") for k in result.kept), result.to_dict()


@pytest.mark.parametrize("plant, expect", [
    ("UPDATE records SET subjects = ARRAY['person:dana@example.com'] WHERE id = %(r)s", "plaintext"),
    ("UPDATE records SET acl = '[]' WHERE id = %(r)s", "access isn't closed"),
    ("UPDATE records SET payload = 'Dana''s note text' WHERE id = %(r)s", "content"),
    ("UPDATE records SET status = 'retracted' WHERE id = %(r)s", "not erased"),
    ("INSERT INTO events (op, record_id, detail) VALUES ('note', NULL, '{\"who\": \"person:dana@example.com\"}')", "events"),
    ("INSERT INTO rederive_queue (record_id, reason) VALUES (%(r)s, 'planted') ON CONFLICT (record_id) DO UPDATE SET state = 'pending'", "rebuild"),
    # GB-1: a queue row that isn't pending still keeps nothing in plaintext, its reason nor a worker's error.
    ("INSERT INTO rederive_queue (record_id, reason, state, error) VALUES (%(r)s, 'quoting the note', 'skipped', 'erased')", "rebuild queue row"),
    ("INSERT INTO rederive_queue (record_id, reason, state, error) VALUES (%(r)s, 'sha256:' || repeat('0', 64), 'failed', 'ValueError: quoting the note')", "rebuild queue row"),
    # GB-32: a reason that begins like a hash and goes on as text is no hash.
    ("INSERT INTO rederive_queue (record_id, reason, state) VALUES (%(r)s, 'sha256: quoting the note', 'skipped')", "rebuild queue row"),
])
def test_each_kind_of_leftover_is_caught(led, plant, expect):
    ids = corpus(led)
    cert = led.erase(subject=DANA, reason="GDPR #4")
    led.conn.execute(plant, {"r": ids["nc"]})
    result = check(led, cert, subjects=[DANA])
    assert not result.ok and any(expect in p for p in result.problems), result.problems
    assert DANA not in json.dumps(result.to_dict())                  # the report itself names no one


def test_a_vector_left_behind_and_an_altered_certificate_are_caught(led):
    ids = corpus(led)
    cert = led.erase(subject=DANA, reason="GDPR #5").to_dict()
    led.conn.execute("INSERT INTO vectors (id, model, embedding) SELECT %s, model, embedding FROM vectors LIMIT 1", (ids["nc"],))
    assert any("vector" in p for p in check(led, cert, subjects=[DANA]).problems)
    assert any("altered" in p for p in check(led, {**cert, "reason": "edited"}, subjects=[DANA]).problems)
    assert any("another subject" in p for p in check(led, cert, subjects=["person:eli"]).problems)


def test_the_command_exits_nonzero_on_a_leftover(led, tmp_path, capsys):
    ids = corpus(led)
    cert = led.erase(subject=DANA, reason="GDPR #6")
    path = tmp_path / "cert.json"
    path.write_text(json.dumps(cert.to_dict()))
    assert main(["--schema", SCHEMA, "verify-erasure", str(path), "--subject", DANA]) in (None, 0)
    assert "no leftovers" in capsys.readouterr().out
    led.conn.execute("UPDATE records SET acl = '[]' WHERE id = %s", (ids["nc"],))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-erasure", str(path), "--subject", DANA])
    assert e.value.code == 1 and "problem" in capsys.readouterr().out


def test_a_certificate_saved_from_the_api_verifies_with_its_seconds_in_the_digest(led, tmp_path, capsys):
    """M6-26 gap 1: `seconds` is in the digested body, so the certificate `POST /v1/erase` answers, saved as it came,
    passes `receipt verify-erasure`; the subject's form leaves it out."""
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    corpus(led)
    with TestClient(create_app(schema=SCHEMA)) as api:
        r = api.post("/v1/erase", json={"subject": DANA, "reason": "GDPR #9"})
    assert r.status_code == 200
    path = tmp_path / "from-http.json"
    path.write_bytes(r.content)
    cert = json.loads(r.content)
    assert cert["seconds"] > 0 and "seconds" not in cert["subject_certificate"]
    assert main(["--schema", SCHEMA, "verify-erasure", str(path), "--subject", DANA]) in (None, 0)
    assert "no leftovers" in capsys.readouterr().out
    path.write_text(json.dumps({**cert, "seconds": cert["seconds"] + 1}))  # the timing is covered: an edit is caught
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-erasure", str(path), "--subject", DANA])
    assert e.value.code == 1 and "altered" in capsys.readouterr().out


def test_a_certificate_from_before_seconds_still_verifies(led):
    """A certificate an earlier version saved has no `seconds` and its digest is over the body without it: it verifies
    as it did (the check digests the keys a certificate has, not a fixed list)."""
    import hashlib
    corpus(led)
    cert = led.erase(subject=DANA, reason="GDPR #10").to_dict()
    old = {k: v for k, v in cert.items() if k not in ("seconds", "digest")}
    old["digest"] = hashlib.sha256(json.dumps(old, sort_keys=True).encode()).hexdigest()
    assert check(led, old, subjects=[DANA]).ok


def test_each_subject_lookup_says_what_the_index_is_partial_on():
    """FR-6 (M5-22, build note (b)): `records_subjects_present_idx` is partial on `subjects <> '{}'`, and Postgres uses
    it only for a statement that says so; a lookup by subject without it reads the whole of `records` (30 ms a row of
    `subject_spellings` on 1M records). Every `subjects @>` in Community's and Enterprise's sources has the condition
    on the same line, so the next lookup can't forget it."""
    import re
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    missing = [f"{path.relative_to(root)}:{n}" for base in ("receiptdb", "ee/receiptdb_ee")
               for path in sorted((root / base).rglob("*")) if path.suffix in (".py", ".sql")
               for n, line in enumerate(path.read_text().splitlines(), 1)
               if re.search(r"\bsubjects @>", line) and not re.search(r"\bsubjects <> '\{\{?\}\}?'", line)]
    assert missing == []


def test_the_owed_spellings_check_reads_the_subjects_index(led):
    """FR-6: `OWED["subject_spellings"]`, evaluated per row of `subject_spellings`, through the partial index."""
    from receiptdb.verify import OWED
    with led.conn.transaction(force_rollback=True):
        led.conn.execute("SET LOCAL enable_seqscan = off")  # the plan a large table gets, on a small one
        plan = "\n".join(r["QUERY PLAN"] for r in led.conn.execute(
            f"EXPLAIN SELECT count(*) FROM subject_spellings t WHERE {OWED['subject_spellings']}"))
    assert "records_subjects_present_idx" in plan and "Seq Scan on records" not in plan, plan


@pytest.mark.parametrize("erased, live", [("customer:1", "customer:10"), ("person:jane", "person:jane.doe"),
                                         ("person:rosa", "person:rosa@example.com"), ("customer:1", "customer:1_old"),
                                         ("customer:1", "old-customer:1"), ("customer:1", "x.customer:1")])
def test_a_live_identifier_the_erased_one_begins_is_no_leftover(led, erased, live):
    """An identifier is matched as a whole: one it only begins (`customer:10`, `person:jane.doe`, `customer:1_old`) or
    ends after a joiner (`old-customer:1`, `x.customer:1`) is someone else's, in a record's subjects, its text and a
    JSON document alike."""
    led.put_source(f"{erased}'s note", "hr://erased", {**L, "subjects": [erased]})
    led.put_source(f"a note about {live}, filed by {live}.", "hr://live", {**L, "subjects": [live]})
    led.conn.execute("INSERT INTO events (op, record_id, detail) VALUES ('note', NULL, %s)",
                     (json.dumps({"who": live, "uri": f"crm://{live}/profile"}),))
    cert = led.erase(subject=erased, reason="GDPR #10")
    result = check(led, cert, subjects=[erased])
    assert result.ok and result.complete, result.problems


@pytest.mark.parametrize("text", ["{s}", "{s} wrote this", "this was written by {s}", "a note by {s}, then another",
                                  "signed, {s}.", "<{s}>", "mailto:{s}"])
def test_an_erased_identifier_left_anywhere_in_a_row_is_found(led, text):
    """The identifier alone, at the start, the end or the middle of the text, before a full stop: still a leftover."""
    corpus(led)
    cert = led.erase(subject=DANA, reason="GDPR #11")
    led.conn.execute("INSERT INTO events (op, record_id, detail) VALUES ('note', NULL, %s)",
                     (json.dumps({"text": text.format(s=DANA.upper())}),))  # in JSON, and in another case
    led.put_source(text.format(s=DANA), "wiki://left", L)
    result = check(led, cert, subjects=[DANA])
    assert {p.split(":")[0] for p in result.problems} >= {"events", "records"}, result.problems


@pytest.mark.parametrize("needle, near", [("person:a.b+c(d)", "person:aXb+c(d)"), ("person:a.b+c(d)", "person:a.b+c(d)x"),
                                          ("person:[x]*", "person:[x]y"), ("person:a|b?", "person:a"),
                                          ("person:^a$", "person:a"), ("person:a{2}", "person:aa")])
def test_an_identifier_with_regex_metacharacters_matches_only_itself(led, needle, near):
    """`.`, `+`, `(`, `[`, `*`, `|`, `?`, `^`, `$`, `{` and `}` in an identifier are its own characters, not a pattern:
    what they would match as one isn't found, the identifier itself is."""
    led.put_source("a near miss", "wiki://near", {**L, "subjects": [near]})
    led.put_source("the subject's note", "hr://it", {**L, "subjects": [needle]})
    cert = led.erase(subject=needle, reason="GDPR #12")
    assert check(led, cert, subjects=[needle]).ok
    led.put_source(f"written by {needle} itself", "wiki://left", L)
    assert any(p.startswith("records:") for p in check(led, cert, subjects=[needle]).problems)


def test_a_backslash_in_an_identifier_is_its_own_character(led):
    """`\\` is escaped as the rest are: `person:a\\d` isn't the pattern `a` and a digit. (A row's text doubles a
    backslash, so a leftover with one isn't found, before this match as after: findings FU-1.)"""
    led.put_source("a near miss", "wiki://near", {**L, "subjects": ["person:a1"]})
    led.put_source("the subject's note", "hr://it", {**L, "subjects": ["person:a\\d"]})
    cert = led.erase(subject="person:a\\d", reason="GDPR #13")
    assert check(led, cert, subjects=["person:a\\d"]).ok


def test_an_identifier_too_long_for_a_regular_expression_falls_back_to_the_substring_match(led):
    """An identifier over WHOLE_MATCH_MAX characters is matched as a substring, as before the whole-identifier match, on
    every server (where Postgres refuses the pattern as "too complex" depends on the platform), and the problem says
    so: a longer identifier it begins, which the whole-identifier match would pass, is counted."""
    uri = "https://files.example/" + "a/" * 20_000  # 40,022 characters
    led.put_source("a long-named file", uri, L)
    cert = led.erase(uri=uri, reason="GDPR #14")
    result = check(led, cert)
    assert result.ok and not result.substring_match, result.problems
    led.put_source(f"a link to {uri}x", "wiki://longer", L)  # a longer identifier: counted, the fallback ran
    result = check(led, cert)
    (line,) = result.problems
    assert line == ("records: 1 row still contains an erased identifier in plaintext, matched as a substring (the "
                    "identifier is too long to match as a whole: a longer one it begins counts too)"), line
    assert result.to_dict()["substring_match"] is True


def test_a_pattern_the_server_refuses_falls_back_too(led, monkeypatch):
    """Under the cap, a pattern the server still won't compile (here the cap lifted and 70,022 characters, past the
    limit on arm64 and x86_64 alike) is caught by the probe: the substring match, said, not a traceback."""
    monkeypatch.setattr(verify, "WHOLE_MATCH_MAX", 10**9)
    uri = "https://files.example/" + "a/" * 35_000
    led.put_source("a long-named file", uri, L)
    cert = led.erase(uri=uri, reason="GDPR #15")
    assert check(led, cert).ok
    led.put_source(f"a link to {uri}x", "wiki://longer", L)
    result = check(led, cert)
    assert result.substring_match and len(result.problems) == 1, result.problems



def _named(cert: dict, **ledger) -> dict:
    """The certificate naming another `ledger`, its digest made to match (as one issued there would)."""
    body = {k: v for k, v in cert.items() if k != "digest"}
    body["ledger"] = {**cert["ledger"], **ledger}
    return {**body, "digest": hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()}


def test_a_certificate_of_another_ledger_is_a_problem_and_a_renamed_schema_a_note(led, tmp_path, capsys):
    """GA-2: verify-erasure reads the certificate's `ledger` as the replay does. Another ledger ID (or, without IDs,
    another schema) is a problem, exit 1: another tenant with the same document has the same record IDs and subject
    hash, so the check would read someone else's data. The same ID under another schema name is this ledger restored
    or renamed: a note, and the check passes. A certificate from before the field is checked as before."""
    corpus(led)
    cert = led.erase(subject=DANA, reason="GDPR #9").to_dict()
    assert check(led, cert, subjects=[DANA]).ok and not check(led, cert, subjects=[DANA]).notes
    other = _named(cert, id="11111111-1111-1111-1111-111111111111")
    result = check(led, other, subjects=[DANA])
    assert not result.ok and any("names another ledger: ledger ID 1111" in p for p in result.problems), result.problems
    unidentified = _named(cert, schema="receipt_elsewhere")
    del unidentified["ledger"]["id"]
    unidentified = _named(unidentified)  # the digest again, over the ledger without its ID
    assert any("names another ledger: schema receipt_elsewhere" in p for p in check(led, unidentified).problems)
    renamed = _named(cert, schema="receipt_before_the_move")
    result = check(led, renamed, subjects=[DANA])
    assert result.ok and result.notes == ["the certificate names schema receipt_before_the_move: this ledger by its "
                                          "ID, restored or renamed under another name"], (result.problems, result.notes)
    old = {k: v for k, v in cert.items() if k not in ("ledger", "digest")}
    old["digest"] = hashlib.sha256(json.dumps(old, sort_keys=True).encode()).hexdigest()
    assert check(led, old, subjects=[DANA]).ok
    path = tmp_path / "other.json"
    path.write_text(json.dumps(other))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-erasure", str(path), "--subject", DANA])
    assert e.value.code == 1 and "problem: the certificate names another ledger" in capsys.readouterr().out
    # The ledger's own ID didn't come back with a restore: the operator says so, as for the replay, and it is noted.
    said = check(led, other, subjects=[DANA], this_ledger=True)
    assert said.ok and len(said.notes) == 1 and said.notes[0].startswith("--this-ledger: checked here though"), said.notes
    assert main(["--schema", SCHEMA, "verify-erasure", str(path), "--subject", DANA, "--this-ledger"]) in (None, 0)
    assert "note: --this-ledger: checked here though the certificate names ledger ID 1111" in capsys.readouterr().out
    path.write_text(json.dumps(renamed))
    assert main(["--schema", SCHEMA, "verify-erasure", str(path), "--subject", DANA]) in (None, 0)
    assert "note: the certificate names schema receipt_before_the_move" in capsys.readouterr().out
