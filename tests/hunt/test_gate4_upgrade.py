"""The 0.7 milestone gate (2026-10-10): the upgrade path from 0.6.0 (`internal/releasing.md` step 4). A database
0.6.0's own code wrote (tests/releases.py: the archive or git history), with records, events, a quarantined source, a
hold with a deferred DSR erasure and a retention requirement, under a subject secret, is upgraded by the current
`receipt migrate` (M4-12), then compared with a fresh install of this code, catalog by catalog, and used; 0.6.0's code
is then run against the upgraded schema; an upgrade that fails in 0022 keeps 0021; and the keyed-hash upgrade over the
rows 0.7 added (`subject_candidates`, `records.detected`) across a secret rotation (BT-9's notes). RECEIPTDB_HUNT=1
to run. The probes that pass document "checked and clean"; the tests marked as reproductions fail on the current
code and say in their docstrings what they demonstrate."""

import json
import os
import subprocess
import sys

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy, cli, migrate
from tests.helpers import DSN
from receiptdb.verify import verify_erasure
from tests import isolation
from tests.helpers import settle
from tests.releases import release_tree, unavailable
from tests.test_pii import EMAIL, detector
from tests.test_properties import check_invariants

SCHEMA = "receipt_hunt_gate4_upg"            # the 0.6.0 database, upgraded
FRESH = "receipt_hunt_gate4_upg_fresh"       # this code's fresh install, the shape to match
ROTATED = "receipt_hunt_gate4_upg_rotation"  # the rotation probes (current code only)
SECRET = "gate4-secret-a"
L = {"trust": "verified", "license": "internal"}
BOB = "person:bob.smith@example.com"

WRITE_WITH_0_6_0 = r"""
import json, sys
from receiptdb import HashEmbedder, Ledger, __version__
from receiptdb.scanners import Verdict
assert __version__ == "0.6.0", __version__
led = Ledger.connect(schema=sys.argv[1])
led.init_schema(reset=True)
L = {"trust": "verified", "license": "internal"}
emb = HashEmbedder()
out = {}
out["policy"] = led.put_source("Expenses up to $300 need no approval.", "wiki://expenses", L)
out["hr"] = led.put_source("Salary bands for 2027.", "hr://bands", {**L, "readers": ["group:hr"]})
out["rae"] = led.put_source("Rae's laptop ticket.", "tickets://rae", {**L, "subjects": ["person:rae@example.com"]})
out["dana"] = led.put_source("Dana's contract.", "hr://dana", {**L, "subjects": ["person:dana"]})
out["mail"] = led.put_source(sys.argv[2], "mail://bob", L)   # an address a 0.7 detector will propose as a subject
out["chunk"] = led.derive("chunk", "Expenses up to $300", [out["policy"]], "split@1")
out["hr_chunk"] = led.derive("chunk", "Salary bands", [out["hr"]], "split@1")
for c in ("chunk", "hr_chunk"):
    led.embed(out[c], emb)
out["answer"] = led.record_answer("expense limit?", "$300", [out["chunk"]], "agent@1", asked_by="dana")
class Flagger:
    name, destination = "flagger", "local"
    def scan(self, text, uri, labels):
        return Verdict(True, "flagged: " + text[:20], score=0.9, categories=("test",))
led.scanners = [Flagger()]
out["memo"] = led.put_source("A memo to quarantine.", "wiki://memo", L)   # a scan_verdicts row, outcome flagged
led.scanners = []
hold = led.place_hold("Doe v. Acme", subject="person:dana", reason="litigation")
out["hold"] = hold["id"]
cert = led.erase(subject="person:dana", reason="dsr", request_id="OT-1")  # held: held_erasures and dsr_requests rows
out["held"] = [rid for rid, _ in cert.records]
req = led.place_retention_requirement("answer", 30, authority="tax law", reason="keep answers")
out["requirement"] = req["id"]
out["last_event"] = led.conn.execute("SELECT max(id) AS m FROM events").fetchone()["m"]
out["version"] = led.conn.execute("SELECT version FROM schema_versions WHERE component = 'core'").fetchone()["version"]
print(json.dumps(out))
"""

# 0.6.0's code against the upgraded schema: a start is refused (core), and the Enterprise connectors component too.
START_WITH_0_6_0 = r"""
import sys
from receiptdb import Ledger, migrate
led = Ledger.connect(schema=sys.argv[1])
out = {}
try:
    led.init_schema()
    out["core"] = "accepted"
except migrate.SchemaTooNewError as e:
    out["core"] = "refused: " + str(e)
try:
    from receiptdb_ee import schema
    schema.apply(led.conn, "connectors")
    out["connectors"] = "accepted"
except migrate.SchemaTooNewError as e:
    out["connectors"] = "refused: " + str(e)
except Exception as e:  # noqa: BLE001
    out["connectors"] = "error: " + type(e).__name__ + ": " + str(e)[:200]
# A 0.6.0 process already running keeps working on the 0.7 schema for plain reads and writes (no window is owed
# for 0.x pairs, decision 27; reported, not asserted).
try:
    out["read"] = led.get(sys.argv[2])["payload"][:8]
    out["write"] = bool(led.put_source("Written by 0.6.0 on the 0.7 schema.", "wiki://late", {"trust": "verified", "license": "internal"}))
except Exception as e:  # noqa: BLE001
    out["write"] = "error: " + type(e).__name__ + ": " + str(e)[:200]
import json
print(json.dumps(out))
"""


def _db():
    try:
        Ledger.connect(schema=SCHEMA).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")


@pytest.fixture
def old(tmp_path, monkeypatch):
    """A database 0.6.0's code wrote under a subject secret, and the path of that code."""
    _db()
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET", SECRET)
    monkeypatch.delenv("RECEIPTDB_SUBJECT_SECRET_PREVIOUS", raising=False)
    path = release_tree("0.6.0", tmp_path)
    if path is None:
        pytest.skip(unavailable("0.6.0"))
    env = {**os.environ, "PYTHONPATH": f"{path}{os.pathsep}{path / 'ee'}",
           "RECEIPTDB_DSN": DSN}
    with psycopg.connect(env["RECEIPTDB_DSN"], autocommit=True) as conn:  # whole: 0.6.0's reset doesn't know 0.7's tables
        conn.execute(f"DROP SCHEMA IF EXISTS {isolation.scoped(SCHEMA)} CASCADE")
    run = subprocess.run([sys.executable, "-c", WRITE_WITH_0_6_0, isolation.scoped(SCHEMA), EMAIL], env=env,
                         capture_output=True, text=True, cwd=path)
    assert run.returncode == 0, run.stderr
    out = json.loads(run.stdout)
    assert out["version"] == 20, out
    return {**out, "path": path, "env": env}


def shape(conn, schema: str) -> dict:
    """A schema's catalog, with its own name blanked out so two schemas compare: tables, columns, indexes,
    constraints and triggers (the rows of schema_versions aside)."""
    def strip(s):
        return s.replace(f"{schema}.", "") if isinstance(s, str) else s
    tables = [r["table_name"] + ":" + r["table_type"] for r in conn.execute(
        "SELECT table_name, table_type FROM information_schema.tables WHERE table_schema = %s ORDER BY 1", (schema,))]
    columns = [tuple(strip(v) for v in r.values()) for r in conn.execute(
        """SELECT table_name, column_name, data_type, udt_name, is_nullable, column_default, character_maximum_length
           FROM information_schema.columns WHERE table_schema = %s ORDER BY table_name, column_name""", (schema,))]
    indexes = [(r["tablename"], r["indexname"], strip(r["indexdef"])) for r in conn.execute(
        "SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname = %s ORDER BY 1, 2", (schema,))]
    constraints = [(r["t"], r["conname"], r["contype"], strip(r["d"])) for r in conn.execute(
        """SELECT c.relname AS t, k.conname, k.contype, pg_get_constraintdef(k.oid) AS d
           FROM pg_constraint k JOIN pg_class c ON c.oid = k.conrelid JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = %s ORDER BY 1, 2""", (schema,))]
    triggers = [(r["relname"], r["tgname"], strip(r["d"])) for r in conn.execute(
        """SELECT c.relname, t.tgname, pg_get_triggerdef(t.oid) AS d FROM pg_trigger t
           JOIN pg_class c ON c.oid = t.tgrelid JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = %s AND NOT t.tgisinternal ORDER BY 1, 2""", (schema,))]
    return {"tables": tables, "columns": columns, "indexes": indexes, "constraints": constraints, "triggers": triggers}


def regclass(conn, name: str):
    return conn.execute("SELECT to_regclass(%s) AS r", (name,)).fetchone()["r"]


def test_a_0_6_0_database_upgraded_by_receipt_migrate_has_a_fresh_installs_shape_and_works(old, capsys):
    """The baseline, 0021 and every later migration (0022 on, to the head `receiptdb.migrate` names: EF-8) on a 0.6.0
    database leave what a fresh install of this code has (tables, columns, defaults, indexes, constraints, triggers),
    `receipt migrate` reports each step, and the data 0.6.0 wrote is
    read, searched, erased and verified by this code; the hold's release completes the deferred erasure."""
    cli.main(["--schema", isolation.scoped(SCHEMA), "migrate", "--json"])
    report = json.loads(capsys.readouterr().out)
    steps = [(s["step"], s["version"]) for s in report["steps"]]
    later = [(name, v) for v, name, _ in migrate.migrations() if v >= 22]  # 0022 on, to the current head
    assert later[0] == ("0022_pii_detection.sql", 22) and later[-1][1] == migrate.latest_version(), later
    assert steps == [("baseline", 20), ("0021_drop_feed_idx_again.sql", 21), *later], steps
    assert report["hashes"] == []  # 0.6.0 wrote keyed hashes under the same secret: nothing to convert
    led = Ledger.connect(schema=SCHEMA)
    fresh = Ledger.connect(schema=FRESH)
    try:
        fresh.init_schema(reset=True)
        assert migrate.version(led.conn) == migrate.latest_version()
        assert migrate.recorded(led.conn, "core") == migrate.recorded(fresh.conn, "core")
        got, want = shape(led.conn, isolation.scoped(SCHEMA)), shape(fresh.conn, isolation.scoped(FRESH))
        for part in want:
            assert got[part] == want[part], (part, sorted(set(got[part]) ^ set(want[part])))
        # What the two migrations did: the index 0.6.0's baseline built again is gone, old rows have an empty detection,
        # a verdict's outcome may be `raised`.
        assert regclass(led.conn, "events_feed_idx") is None
        assert led.get(old["policy"])["detected"] == {}
        led.conn.execute("INSERT INTO scan_verdicts (record_id, position, scanner, outcome, score, reason, categories, detail) "
                         "VALUES (%s, 9, 'pii', 'raised', 1.0, 'probe', '{}', '{}')", (old["policy"],))
        led.conn.execute("DELETE FROM scan_verdicts WHERE position = 9")
        # The data: reads, access, search, the feed, the quarantined memo's verdict, the deferred erasure's state.
        emb = HashEmbedder()
        assert led.get(old["policy"])["payload"].startswith("Expenses")
        assert "Salary bands" in [h.payload for h in led.search("salary bands", emb, Policy(principals=("group:hr",)), k=3)]
        assert "Salary bands" not in [h.payload for h in led.search("salary bands", emb, Policy(), k=3)]
        assert led.get(old["memo"])["status"] == "quarantined" and led.verdicts(old["memo"])[0]["outcome"] == "flagged"
        assert led.get(old["dana"])["status"] == "held"
        assert [r["request_id"] for r in led.dsr_requests()] == ["OT-1"]
        assert led.stale_hashes() == {}
        check_invariants(led, kept=frozenset(old["held"]))
        # 0.7's detector over the 0.6.0 rows: the address becomes a candidate, the source's labels say pii.
        led.scanners = [detector()]
        scan = led.pii_scan()
        assert scan["raised"] >= 1 and scan["candidates"] >= 1, scan
        assert led.get(old["mail"])["pii"] is True
        (cand,) = [c for c in led.subject_candidates() if c["subject"] == BOB]
        assert cand["status"] == "proposed"
        led.scanners = []
        # An erasure of a subject 0.6.0 wrote, verified; the hold released, the deferred erasure completed, verified.
        cert = led.erase(subject="person:rae@example.com", reason="GDPR")
        assert [rid for rid, _ in cert.records] == [old["rae"]]
        check = verify_erasure(led.conn, cert.to_dict(), led.hasher, subjects=["person:rae@example.com"])
        assert not check.problems, check.problems
        released = led.release_hold(old["hold"], "ended")
        if led.get(old["dana"])["status"] != "erased":  # the release completes the erasure itself when it can
            led.complete_deferred_erasures()
        print("hold released:", released)
        after = led.get(old["dana"])
        assert after["status"] == "erased" and after["payload"] == "" and after["detected"] == {}
        led.retire_retention_requirement(old["requirement"], "ended")
        settle(led)
        assert led.events(after=old["last_event"])
        check_invariants(led)
        # A restart is one query, and a full run of the baseline builds nothing 0021 dropped.
        led.init_schema()
        led.init_schema(skip_if_current=False)
        assert regclass(led.conn, "events_feed_idx") is None
        assert shape(led.conn, isolation.scoped(SCHEMA))["indexes"] == want["indexes"]
    finally:
        led.close()
        fresh.close()


def test_0_6_0s_code_refuses_the_upgraded_schema(old, capsys):
    """`docs/ops/upgrading.md`'s note: an older ReceiptDB refuses a newer database. 0.6.0's start against the 0.7 schema
    raises SchemaTooNewError for core (the head, 22 or later, > 20) and for `ee.connectors` (its head, 6 or later,
    > 2); a 0.6.0 process already running reads and writes the 0.7 schema (reported: no rolling window is owed for 0.x, decision 27)."""
    cli.main(["--schema", isolation.scoped(SCHEMA), "migrate"])
    capsys.readouterr()
    led = Ledger.connect(schema=SCHEMA)
    try:
        from receiptdb_ee import schema
        schema.apply(led.conn, "connectors")
    finally:
        led.close()
    run = subprocess.run([sys.executable, "-c", START_WITH_0_6_0, isolation.scoped(SCHEMA), old["policy"]],
                         env=old["env"], capture_output=True, text=True, cwd=old["path"])
    assert run.returncode == 0, run.stderr
    out = json.loads(run.stdout)
    head = migrate.latest_version()  # 22 at the gate; 0023 (M4-31) and later move it (EF-8)
    assert out["core"].startswith(f"refused: this database's core schema is version {head}, newer than this ReceiptDB "
                                  "(0.6.0)"), out
    connectors = migrate.latest_version("receiptdb_ee", "migrations/connectors")  # 6 at the gate, later since (EF-8)
    assert out["connectors"].startswith(f"refused: this database's ee.connectors schema is version {connectors},"), out
    print("0.6.0 against the 0.7 schema:", out)


def test_an_upgrade_that_fails_in_0022_keeps_0021_and_the_next_run_continues(old, monkeypatch):
    """M4-12: each migration commits on its own. 0022 failing leaves the schema at 21 (the feed index gone, no
    candidates table, no fingerprint, so a restart isn't fooled into 'current'); the next run applies 0022 and every
    later migration, to the head `receiptdb.migrate` names (EF-8)."""
    real = migrate.migrations

    def broken(package="receiptdb", folder="migrations"):
        return [(v, n, "SELECT 1/0;\n" + s if v == 22 else s) for v, n, s in real(package, folder)]

    monkeypatch.setattr(migrate, "migrations", broken)
    led = Ledger.connect(schema=SCHEMA)
    try:
        with pytest.raises(psycopg.errors.DivisionByZero):
            led.init_schema()
        assert migrate.version(led.conn) == 21 and migrate.recorded(led.conn, "core")[1] is None
        assert regclass(led.conn, "events_feed_idx") is None and regclass(led.conn, "subject_candidates") is None
        assert led.conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
        assert not led.conn.execute("SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()").fetchone()
        monkeypatch.setattr(migrate, "migrations", real)
        led.init_schema()
        assert migrate.version(led.conn) == migrate.latest_version() and migrate.recorded(led.conn, "core")[1]
        assert regclass(led.conn, "subject_candidates") is not None
        assert led.get(old["policy"])["detected"] == {}
    finally:
        led.close()


def test_the_enterprise_baselines_create_nothing_their_migrations_drop():
    """migrations/README.md's rule, for the Enterprise components (core's is tested in tests/test_migrate.py): a
    baseline that keeps a CREATE for what a migration dropped builds it again on every upgrade."""
    import re
    from importlib import resources

    from receiptdb_ee.schema import COMPONENTS
    for component in COMPONENTS:
        baseline = resources.files("receiptdb_ee").joinpath(f"{component}.sql").read_text()
        created = set(re.findall(r"CREATE (?:UNIQUE )?INDEX IF NOT EXISTS (\w+)", baseline))
        created |= set(re.findall(r"CREATE TABLE IF NOT EXISTS (\w+)", baseline))
        steps = migrate.migrations("receiptdb_ee", f"migrations/{component}")
        dropped = {n for _, _, s in steps for n in re.findall(r"DROP (?:INDEX|TABLE) (?:CONCURRENTLY )?IF EXISTS (\w+)", s)}
        dropped |= {n for _, _, s in steps for n in re.findall(r"DROP (?:INDEX|TABLE) (\w+)", s)}
        recreated = {n for _, _, s in steps for n in re.findall(r"CREATE (?:UNIQUE )?INDEX (?:CONCURRENTLY )?IF NOT EXISTS (\w+)", s)}
        recreated |= {n for _, _, s in steps for n in re.findall(r"CREATE TABLE IF NOT EXISTS (\w+)", s)}
        assert not created & (dropped - recreated), (component, created & (dropped - recreated))


# ------------------------------------------------------------------ the keyed-hash upgrade across a rotation (BT-9's notes)


@pytest.fixture
def rotation(monkeypatch):
    """A ledger under one secret, with a source naming an address a detector proposes as a subject."""
    _db()
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET", "secret-a")
    monkeypatch.delenv("RECEIPTDB_SUBJECT_SECRET_PREVIOUS", raising=False)
    before = Ledger.connect(schema=ROTATED)
    before.init_schema(reset=True)
    before.scanners = [detector()]
    rid = before.put_source(EMAIL, "mail://bob", L)
    assert [c["subject"] for c in before.subject_candidates()] == [BOB]
    yield before, rid, monkeypatch
    before.close()


def rotate(monkeypatch) -> Ledger:
    """The rotation: a new secret, the old one previous; a process started after it upgrades the stored hashes."""
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET", "secret-b")
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET_PREVIOUS", "secret-a")
    after = Ledger.connect(schema=ROTATED)
    after.init_schema()
    assert after.hasher.layers == 2
    return after


def candidate_rows(led, rid):
    return [r["subject"] for r in led.conn.execute(
        "SELECT subject FROM subject_candidates WHERE record_id = %s ORDER BY subject", (rid,))]


def test_a_candidate_hashed_by_a_process_behind_a_rotation_breaks_the_hash_upgrade(rotation):
    """REPRODUCTION (BT-9's first note). An erasure that doesn't reach a record keeps its candidate row as the subject's
    keyed hash (BT-2). After a rotation, a process started before it (one layer) rescreens the source, which proposes
    the address again in plaintext beside the two-layer hash, and erases the subject again: its `forms` don't know the
    two-layer row, so it hashes the new row under its own secret. The record now holds the subject twice, `hmac1:` and
    `hmac2:`, and `receipt hashes upgrade` (upgrade_hashes(force=True)) fails on the primary key (record_id, subject)
    with UniqueViolation, converting nothing in any table, every time it is run."""
    before, rid, monkeypatch = rotation
    cert = before.erase(subject=BOB, reason="GDPR")
    assert cert.scope["candidates"] == {"removed": 0, "records_not_reached": 1, "hashed": 1}
    assert candidate_rows(before, rid) == [before.hasher.keyed(BOB)]
    after = rotate(monkeypatch)
    try:
        assert candidate_rows(after, rid) == [after.hasher.keyed(BOB)] and after.hasher.keyed(BOB).startswith("hmac2:")
        # The process started before the rotation goes on: a rescreen proposes the address again, a second erasure
        # hashes it under its one secret.
        assert before.rescreen(rid, active=True) == "passed"
        assert candidate_rows(before, rid) == sorted([after.hasher.keyed(BOB), BOB])
        before.erase(subject=BOB, reason="GDPR again")
        assert candidate_rows(before, rid) == sorted([before.hasher.keyed(BOB), after.hasher.keyed(BOB)])
        # The upgrade (a start after the rotation already ran it: `receipt hashes upgrade` forces it) converts the
        # one-layer row to the two-layer value the record already holds.
        assert after.stale_hashes()["subject_candidates"] == 1  # (and the second erasure's event, under hmac1)
        converted = after.upgrade_hashes(force=True)  # UniqueViolation on the current code
        assert converted.get("subject_candidates") == 1
        assert candidate_rows(after, rid) == [after.hasher.keyed(BOB)]
    finally:
        after.close()


def test_a_dismissals_hash_is_not_brought_to_the_new_secret(rotation):
    """REPRODUCTION (Low). A dismissal records the subject on the record as its keyed hash (`records.detected.dismissed
    .subjects`, ADR-0032 point 6), and the detect/dismiss events carry the same hashes under `detected`. The hash
    upgrade (`upgrade_hashes`) and `receipt hashes status` (`stale_hashes`) know records' subjects, origins, URIs and
    content hashes, holds, status_history, subject_candidates and the events' uri/reason/by/subject keys and labels,
    not these: after a rotation they stay at the old layer, `hashes status` says nothing is stale, and the lookup
    (`forms`) matches them only while every earlier secret stays configured (which the docs require, so the dismissal
    still stands: the defect is the upgrade's and the status' coverage, not a rescreen's)."""
    before, rid, monkeypatch = rotation
    before.dismiss_detection("mail://bob", subject=BOB, reason="a work address")
    one = before.hasher.keyed(BOB)
    assert list(before.get(rid)["detected"]["dismissed"]["subjects"]) == [one]
    after = rotate(monkeypatch)
    try:
        assert after.stale_hashes() == {}  # nothing counted...
        two = after.hasher.keyed(BOB)
        assert list(after.get(rid)["detected"]["dismissed"]["subjects"]) == [two], \
            f"the dismissal keeps {one[:12]}…, the one-layer hash (the two-layer one is {two[:12]}…)"
        detail = after.conn.execute("SELECT detail FROM events WHERE op = 'relabel' ORDER BY id DESC LIMIT 1").fetchone()["detail"]
        assert one not in json.dumps(detail), "the dismiss event keeps the one-layer hash in detail.detected"
    finally:
        after.close()


def test_a_dismissal_still_stands_after_a_rotation(rotation):
    """A rescreen by a process after the rotation doesn't propose a dismissed subject again (the lookup computes every
    form); passes, and bounds the finding above to the upgrade's and the status' coverage."""
    before, rid, monkeypatch = rotation
    before.dismiss_detection("mail://bob", subject=BOB, reason="a work address")
    after = rotate(monkeypatch)
    try:
        after.scanners = [detector()]
        after.rescreen(rid, active=True)
        det = after.get(rid)["detected"]
        assert BOB not in det.get("subjects", []), det
        assert [c["status"] for c in after.subject_candidates(subject=BOB)] in ([], ["dismissed"])
    finally:
        after.close()


def test_an_erasure_certificate_still_verifies_after_a_rotation(rotation):
    """REPRODUCTION (Low; the check predates 0.7: `verify.py` line 94 is 0.6.0's line 81). A certificate's
    `subject_hash` is the subject's keyed hash when it was issued and is covered by its digest, so it can't change;
    `verify_erasure` compares it with `hasher.keyed(subject)`, the current layer only. After a rotation every earlier
    certificate is reported as "for another subject"."""
    before, rid, monkeypatch = rotation
    sub = before.put_source("Bob's own ticket.", "tickets://bob", {**L, "subjects": [BOB]})
    cert = before.erase(subject=BOB, reason="GDPR")
    assert [r for r, _ in cert.records] == [sub]
    assert not verify_erasure(before.conn, cert.to_dict(), before.hasher, subjects=[BOB]).problems
    after = rotate(monkeypatch)
    try:
        check = verify_erasure(after.conn, cert.to_dict(), after.hasher, subjects=[BOB])
        assert not check.problems, check.problems
    finally:
        after.close()
