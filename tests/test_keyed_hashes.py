"""Keyed hashes for what erasure keeps (ADR-0011, audit F-22; roadmap M1-15). With RECEIPTDB_SUBJECT_SECRET
set, no table holds a plain SHA-256 of an erased subject, URI or content, so a copy of the database can't
confirm a guessed identifier; the ledger still refuses erased content and URIs; hashes written before the
secret (0.3.x, or a process without it) are brought under it at the next start, and a rotation adds a layer."""

import hashlib

import psycopg
import pytest
from psycopg import sql

from receiptdb import ErasedSourceError, HashEmbedder, Ledger, Policy
from receiptdb.hashing import Hasher

EMB = HashEmbedder()
SCHEMA = "receipt_test_keyed"
ALICE = "person:alice@example.com"
URI = "hr://cases/alice-example"
TEXT = "Alice Example was diagnosed with condition zeta."
L = {"trust": "verified", "license": "internal"}


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def dump(led: Ledger) -> dict[str, list[str]]:
    """Every row of every table in the ledger's schema as text: what a copy of the database holds."""
    schema = led.conn.execute("SELECT current_schema() AS s").fetchone()["s"]
    out = {}
    for t in led.conn.execute("""SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                                 WHERE n.nspname = %s AND c.relkind IN ('r', 'u') ORDER BY 1""", (schema,)):
        rows = led.conn.execute(sql.SQL("SELECT row_to_json(x)::text AS j FROM {}.{} x").format(
            sql.Identifier(schema), sql.Identifier(t["relname"]))).fetchall()
        out[t["relname"]] = [r["j"] for r in rows]
    return out


def where(d: dict[str, list[str]], needle: str) -> dict[str, int]:
    hits = {t: sum(needle in row for row in rows) for t, rows in d.items()}
    return {t: n for t, n in hits.items() if n}


@pytest.fixture
def connect(monkeypatch):
    """`connect(secret, previous)`: a ledger on the test schema under that configuration (None: no secret)."""
    ledgers = []

    def _connect(secret: str | None, previous: str = "", reset: bool = False) -> Ledger:
        if secret is None:
            monkeypatch.delenv("RECEIPTDB_SUBJECT_SECRET", raising=False)
        else:
            monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET", secret)
        monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET_PREVIOUS", previous)
        try:
            led = Ledger.connect(schema=SCHEMA)
        except psycopg.OperationalError:
            pytest.skip("Postgres not running; `make up`")
        led.init_schema(reset=reset)
        ledgers.append(led)
        return led

    yield _connect
    for led in ledgers:
        led.close()


def seed(led: Ledger) -> tuple[str, str]:
    src = led.put_source(TEXT, URI, {**L, "subjects": [ALICE], "readers": ["group:hr"]})
    chunk = led.derive("chunk", TEXT, [src], "chunk@1")
    led.embed(chunk, EMB)
    led.record_answer("what is alice's diagnosis?", "condition zeta", [chunk], "agent@1", asked_by=ALICE)
    led.retract_ids([chunk], "wrong diagnosis recorded for Alice Example")
    hold = led.place_hold("m-1", subject=ALICE, reason="litigation")
    led.release_hold(hold["id"], "closed")
    return src, chunk


def assert_unlinkable(led: Ledger) -> None:
    d = dump(led)
    guessable = {"subject": where(d, sha(ALICE)), "uri": where(d, sha(URI)), "content": where(d, sha(TEXT)),
                 "unkeyed": where(d, "sha256:")}
    assert not any(guessable.values()), f"guessable hashes left behind: {guessable}"
    assert where(d, ALICE) == {} and where(d, "Alice Example") == {}


def test_erasure_keeps_only_keyed_hashes(connect):
    led = connect("s1", reset=True)
    seed(led)
    cert = led.erase(subject=ALICE, reason="data subject request")
    assert cert.committed and cert.scope == {"subject_hash": led.hasher.keyed(ALICE)}
    assert_unlinkable(led)
    src = led.conn.execute("SELECT uri, subjects, origins, content_hash FROM records WHERE kind = 'source'").fetchone()
    assert src["uri"] == led.hasher.keyed(URI) and src["subjects"] == [led.hasher.keyed(ALICE)]
    assert src["origins"] == [led.hasher.keyed(URI)] and src["content_hash"] == led.hasher.keyed(TEXT)
    reasons = [r["reason"] for r in led.conn.execute("SELECT reason FROM status_history WHERE new_status = 'retracted'")]
    assert reasons and set(reasons) == {led.hasher.keyed("wrong diagnosis recorded for Alice Example")}
    assert led.conn.execute("SELECT subject FROM holds").fetchone()["subject"] == led.hasher.keyed(ALICE)
    # The same data can't come back, at that URI or another, and the block is by the original identifier.
    with pytest.raises(ErasedSourceError):
        led.put_source(TEXT, URI, L)
    with pytest.raises(ErasedSourceError):
        led.put_source(TEXT, "hr://cases/copy", L)
    with pytest.raises(ErasedSourceError):
        led.put_source("An edited copy about the same case.", URI, L)


def test_events_carry_the_hash_the_chain_can_commit_to(connect):
    """Every event with a plaintext URI or reason also carries `uri_h` / `reason_h`; an erasure replaces the
    plaintext with exactly that value (chain format 4 hashes the detail with the replacement made)."""
    led = connect("s1", reset=True)
    src = led.put_source("Plain handbook text.", "wiki://handbook", L)
    led.retract_ids([src], "superseded by the 2027 handbook")
    def detail(op):
        return led.conn.execute("SELECT detail FROM events WHERE op = %s ORDER BY id DESC LIMIT 1", (op,)).fetchone()["detail"]
    assert detail("put_source")["uri_h"] == led.hasher.keyed("wiki://handbook")
    assert detail("retract_ids")["reason_h"] == led.hasher.keyed("superseded by the 2027 handbook")
    led.erase(uri="wiki://handbook", reason="gone")
    after = detail("put_source")
    assert after["uri"] == after["uri_h"] == led.hasher.keyed("wiki://handbook") and after["redacted"]
    assert detail("retract_ids")["reason"] == detail("retract_ids")["reason_h"]


def test_hashes_written_without_the_secret_are_converted_at_the_next_start(connect):
    """0.3.x wrote `sha256:` forms and bare content digests; a start with the secret set converts every one
    without the plaintext, and lookups by the original identifier still match."""
    old = connect(None, reset=True)
    seed(old)
    old.erase(subject=ALICE, reason="data subject request")
    assert where(dump(old), sha(ALICE))  # the 0.3.x state: guessable
    assert where(dump(old), "sha256:")
    old.close()
    led = connect("s1")  # init_schema runs upgrade_hashes
    assert_unlinkable(led)
    assert led.conn.execute("SELECT value FROM settings WHERE key = 'hash_layers'").fetchone()["value"] == "1"
    assert led.upgrade_hashes() == {}  # done once
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE content_hash ~ '^[0-9a-f]{64}$'").fetchone()["n"] == 0
    with pytest.raises(ErasedSourceError):
        led.put_source(TEXT, URI, L)
    with pytest.raises(ErasedSourceError):
        led.put_source("Something else at the erased URI.", URI, L)
    # A live source's content hash is keyed too, and re-putting it is still a no-op.
    live = led.put_source("Plain handbook text.", "wiki://handbook", L)
    assert led.conn.execute("SELECT content_hash FROM records WHERE id = %s", (live,)).fetchone()["content_hash"].startswith("hmac1:")
    assert led.put_source("Plain handbook text.", "wiki://handbook", L) == live


def test_rotation_adds_a_layer_and_a_stale_process_is_still_matched(connect):
    led = connect("s1", reset=True)
    seed(led)
    # A prefix over a source about a data subject is logged as its keyed hash (CM-4): rekeyed with the rest.
    led.relabel(None, {"readers": ["group:hr"]}, reason="hr only", prefix="hr://cases/")
    led.erase(subject=ALICE, reason="data subject request")
    led.close()
    rotated = connect("s2", previous="s1")
    assert rotated.hasher.layers == 2
    d = dump(rotated)
    assert not where(d, "hmac1:") and where(d, "hmac2:")
    assert rotated.conn.execute("SELECT detail->>'prefix' AS p FROM events WHERE detail ? 'prefix'").fetchone()["p"] \
        == rotated.hasher.keyed("hr://cases/")
    assert_unlinkable(rotated)
    with pytest.raises(ErasedSourceError):
        rotated.put_source(TEXT, "hr://cases/copy", L)
    # A process not told the secret writes unkeyed hashes; the keyed process still matches them, and the
    # next start brings them under the secret.
    stale = connect(None)
    stale.put_source("Bob's file.", "hr://cases/bob", {**L, "subjects": ["person:bob"]})
    mention = stale.put_source("A note that mentions Bob.", "hr://notes/1", L)   # a detector's candidate only (ADR-0032)
    stale.conn.execute("INSERT INTO subject_candidates (record_id, subject, entity_type) VALUES (%s, 'person:bob', "
                       "'EMAIL_ADDRESS')", (mention,))
    stale.record_import_run("hr://cases/b", {"store": "hr", "outcome": "ok"})  # its unkeyed `prefix` the only hash
    stale.erase(subject="person:bob", reason="request")
    assert where(dump(stale), "sha256:")
    stale.close()
    with pytest.raises(ErasedSourceError):
        rotated.put_source("Bob's file.", "hr://cases/bob-copy", L)
    fresh = connect("s2", previous="s1")
    assert where(dump(fresh), "sha256:")  # the marker says the pass ran: a start doesn't rescan
    assert set(fresh.stale_hashes()) == {"records", "events", "subject_candidates"}
    assert fresh.stale_hashes()["events"] == where(dump(fresh), "sha256:")["events"]  # the import run's counted too
    assert fresh.upgrade_hashes(force=True)["subject_candidates"] == 1  # `receipt hashes upgrade` does this
    assert where(dump(fresh), "sha256:") == {} and fresh.stale_hashes() == {}
    assert [c["records"][0]["uri"] for c in fresh.subject_candidates(subject="person:bob")] == ["hr://notes/1"]


def test_without_a_secret_nothing_changes(connect):
    """The 0.3.x behaviour holds when no secret is configured: sha256: forms, no conversion, no marker."""
    led = connect(None, reset=True)
    seed(led)
    led.erase(subject=ALICE, reason="request")
    assert led.upgrade_hashes() == {}
    assert led.conn.execute("SELECT value FROM settings WHERE key = 'hash_layers'").fetchone() is None
    assert led.conn.execute("SELECT uri FROM records WHERE kind = 'source'").fetchone()["uri"] == "sha256:" + sha(URI)
    assert Hasher.is_hashed(led.conn.execute("SELECT uri FROM records WHERE kind = 'source'").fetchone()["uri"])
    assert led.search("diagnosis", EMB, Policy(principals=("group:hr",))) == []


# ------------------------------------------------------------------ the 0.7 gate's rows (M4-26)

BOB = "person:bob.smith@example.com"


def candidates(led: Ledger, rid: str) -> list[tuple[str, str]]:
    return [(r["subject"], r["status"]) for r in led.conn.execute(
        "SELECT subject, status FROM subject_candidates WHERE record_id = %s ORDER BY subject", (rid,))]


def test_a_records_candidate_rows_in_two_layers_become_one(connect):
    """BY-10: a process behind a rotation rescreens and erases again, leaving a subject on a record as `hmac1:` beside
    the `hmac2:` row the upgrade made: the next upgrade collapses them into one row (the primary key is record and
    subject) instead of failing whole on it, a decision kept over a proposal, and converts the rest."""
    connect("s1", reset=True).close()
    led = connect("s2", previous="s1")
    one, two = Hasher((b"s1",)), led.hasher
    rid = led.put_source("A note about two people.", "wiki://note", L)
    led.conn.execute(
        """INSERT INTO subject_candidates (record_id, subject, entity_type, status) VALUES
               (%(r)s, %(b1)s, 'EMAIL_ADDRESS', 'proposed'), (%(r)s, %(b2)s, 'EMAIL_ADDRESS', 'proposed'),
               (%(r)s, %(c1)s, 'EMAIL_ADDRESS', 'dismissed'), (%(r)s, %(c2)s, 'EMAIL_ADDRESS', 'proposed'),
               (%(r)s, %(d0)s, 'EMAIL_ADDRESS', 'proposed')""",
        {"r": rid, "b1": one.keyed(BOB), "b2": two.keyed(BOB), "c1": one.keyed("person:carol@example.com"),
         "c2": two.keyed("person:carol@example.com"), "d0": Hasher().keyed("person:dan@example.com")})
    assert led.stale_hashes()["subject_candidates"] == 3
    assert led.upgrade_hashes(force=True)["subject_candidates"] == 3
    assert candidates(led, rid) == sorted([(two.keyed(BOB), "proposed"), (two.keyed("person:carol@example.com"), "dismissed"),
                                           (two.keyed("person:dan@example.com"), "proposed")])
    assert "subject_candidates" not in led.stale_hashes() and led.upgrade_hashes(force=True) == {}


@pytest.mark.parametrize("later", ["promoted", "dismissed"])
@pytest.mark.parametrize("later_first", [True, False])
def test_two_decisions_in_two_old_layers_collapse_to_the_later_one(connect, later, later_first):
    """CA-1: a subject promoted on a record in one old layer and dismissed in another (a `sha256:` row from a process
    without the secret, an `hmac1:` row from one behind the rotation), neither in the new form: the collapse keeps the
    later decision, whichever row the table returns first."""
    connect("s1", reset=True).close()
    led = connect("s2", previous="s1")
    one, two = Hasher((b"s1",)), led.hasher
    rid = led.put_source("A note about Bob.", "wiki://bob", L)
    earlier = "dismissed" if later == "promoted" else "promoted"
    rows = [(later, "2026-10-09"), (earlier, "2026-10-08")]  # either decision in either layer, inserted in either order
    for subject, (status, at) in zip((Hasher().keyed(BOB), one.keyed(BOB)), rows if later_first else rows[::-1]):
        led.conn.execute("""INSERT INTO subject_candidates (record_id, subject, entity_type, status, decided_by, decided_at)
                            VALUES (%s, %s, 'EMAIL_ADDRESS', %s, 'rule', %s)""", (rid, subject, status, at))
    assert led.upgrade_hashes(force=True)["subject_candidates"] == 2
    assert candidates(led, rid) == [(two.keyed(BOB), later)]


def test_a_record_both_records_passes_change_counts_once(connect):
    """CA-2: a tombstone whose `subjects` and whose `detected.dismissed.subjects` both carry an old layer is one row
    to `stale_hashes` and one row to `upgrade_hashes`, the two numbers an operator compares."""
    connect("s1", reset=True).close()
    led = connect("s2", previous="s1")
    one = Hasher((b"s1",))
    rid = led.put_source("A note about Bob.", "wiki://bob", L)
    led.conn.execute("""UPDATE records SET subjects = ARRAY[%(a)s],
                               detected = jsonb_build_object('dismissed', jsonb_build_object('subjects',
                                          jsonb_build_object(%(b)s::text, 'a work address')))
                        WHERE id = %(r)s""", {"a": one.keyed(ALICE), "b": one.keyed(BOB), "r": rid})
    assert led.stale_hashes()["records"] == 1
    assert led.upgrade_hashes(force=True)["records"] == 1


def test_a_dismissal_and_a_completed_requests_hashes_are_upgraded(connect, monkeypatch):
    """BY-11: a dismissal keeps the subject as its keyed hash (`detected.dismissed.subjects`' key, and the relabel
    event's `detail.detected.subjects`), and a completed DSR request keeps its subject as a hash: `stale_hashes`
    counts them after a rotation and `upgrade_hashes` brings them to the new layer; the dismissal still stands."""
    from tests.test_pii import EMAIL, detector
    led = connect("s1", reset=True)
    led.scanners = [detector()]
    rid = led.put_source(EMAIL, "mail://bob", L)
    led.dismiss_detection("mail://bob", subject=BOB, reason="a work address")
    led.conn.execute("INSERT INTO dsr_requests (request_id, subject, completed_at) VALUES ('OT-9', %s, now())",
                     (led.hasher.keyed("person:erin@example.com"),))
    one = led.hasher.keyed(BOB)
    led.close()
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET", "s2")
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET_PREVIOUS", "s1")
    stale = Ledger.connect(schema=SCHEMA)  # not started: the upgrade hasn't run
    try:
        assert {"records", "events", "dsr_requests"} <= set(stale.stale_hashes())
    finally:
        stale.close()
    rotated = connect("s2", previous="s1")
    two = rotated.hasher.keyed(BOB)
    assert list(rotated.get(rid)["detected"]["dismissed"]["subjects"]) == [two]
    detail = rotated.conn.execute("SELECT detail FROM events WHERE op = 'relabel' ORDER BY id DESC LIMIT 1").fetchone()["detail"]
    assert detail["detected"]["subjects"] == [two] and one not in str(detail)
    assert rotated.conn.execute("SELECT subject FROM dsr_requests").fetchone()["subject"] == \
        rotated.hasher.keyed("person:erin@example.com")
    assert rotated.stale_hashes() == {}
    rotated.scanners = [detector()]
    rotated.rescreen(rid, active=True)
    assert BOB not in rotated.get(rid)["detected"].get("subjects", [])


def test_an_erased_records_queue_reason_and_approval_note_are_upgraded(connect, monkeypatch):
    """GB-1 and GB-2: an erased record's rebuild queue row keeps its reason, and its approval's event its note, as
    keyed hashes: `stale_hashes` counts both after a rotation and `upgrade_hashes` brings them to the new layer."""
    led = connect("s1", reset=True)
    src = led.put_source(TEXT, URI, {**L, "subjects": [ALICE]})
    chunk = led.derive("chunk", TEXT, [src], "chunk@1")
    other = led.derive("chunk", "general", [led.put_source("general", "kb://general", L)], "chunk@1")
    summary = led.derive("summary", "a digest", [chunk, other], "sum@1")
    answer = led.record_answer("q?", "a", [src], "agent@1")
    led.approve_answer(answer, "reviewer", note="checked against the file")
    led.retract("kb://general", "replaced by the new handbook")
    led.erase(subject=ALICE, reason="GDPR")
    one = (led.hasher.keyed("replaced by the new handbook"), led.hasher.keyed("checked against the file"))
    queued = "SELECT reason FROM rederive_queue WHERE record_id = %s"
    noted = "SELECT detail FROM events WHERE op = 'approve'"
    assert led.conn.execute(queued, (summary,)).fetchone()["reason"] == one[0]
    assert led.conn.execute(noted).fetchone()["detail"]["note"] == one[1]
    led.close()
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET", "s2")
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET_PREVIOUS", "s1")
    stale = Ledger.connect(schema=SCHEMA)  # not started: the upgrade hasn't run
    try:
        assert stale.stale_hashes()["rederive_queue"] == 1 and "events" in stale.stale_hashes()
    finally:
        stale.close()
    rotated = connect("s2", previous="s1")
    two = (rotated.hasher.keyed("replaced by the new handbook"), rotated.hasher.keyed("checked against the file"))
    assert two != one and rotated.conn.execute(queued, (summary,)).fetchone()["reason"] == two[0]
    detail = rotated.conn.execute(noted).fetchone()["detail"]
    assert detail["note"] == detail["note_h"] == two[1]
    assert rotated.stale_hashes() == {}


def test_a_certificate_issued_before_a_rotation_still_verifies(connect):
    """BY-13: a certificate's `subject_hash` is the subject's keyed hash of its day, under its digest; `verify-erasure`
    after a rotation compares it with every form of the subject, not the current layer's alone."""
    from receiptdb.verify import verify_erasure
    led = connect("s1", reset=True)
    seed(led)
    cert = led.erase(subject=ALICE, reason="data subject request").to_dict()
    led.close()
    rotated = connect("s2", previous="s1")
    assert cert["scope"]["subject_hash"].startswith("hmac1:")
    assert not verify_erasure(rotated.conn, cert, rotated.hasher, subjects=[ALICE]).problems
    other = verify_erasure(rotated.conn, cert, rotated.hasher, subjects=["person:bob@example.com"]).problems
    assert any("for another subject" in p for p in other)


def test_the_conversion_and_an_erasure_take_holds_and_records_in_one_order(connect):
    """EA-2: an erasure takes `holds` (SHARE ROW EXCLUSIVE, `_erase_seed`) and then the records it erases; the conversion
    rewrote records and then holds, so an erasure locking a record the conversion had rewritten, while the conversion
    waited for `holds`, was a deadlock. The conversion takes `holds` first: it waits for the erasure holding nothing the
    erasure needs. Explicit lock points, no timing."""
    import threading

    from tests.helpers import wait_for
    old = connect(None, reset=True)
    src, _ = seed(old)  # a source's bare content digest and a released hold's `sha256:` subject: both rewritten
    conversion, erasure = connect(None), connect(None)
    conversion.hasher = Hasher((b"s1",))
    errors: list[BaseException] = []

    def convert():
        try:
            conversion.upgrade_hashes(force=True)
        except BaseException as e:  # noqa: BLE001 - read by the test
            errors.append(e)

    def waiting():
        return old.conn.execute("SELECT 1 FROM pg_locks WHERE pid = %s AND locktype = 'relation' AND NOT granted",
                                (conversion.conn.info.backend_pid,)).fetchone()

    worker = threading.Thread(target=convert)
    try:
        with erasure.conn.transaction():  # an erasure's first two steps (`_erase_seed`)
            erasure.conn.execute("LOCK TABLE holds IN SHARE ROW EXCLUSIVE MODE")
            worker.start()
            wait_for(waiting, "the conversion to wait for the erasure's lock on holds")
            erasure.conn.execute("SELECT id FROM records WHERE id = %s FOR UPDATE", (src,))
    except psycopg.errors.DeadlockDetected as e:
        errors.append(e)
    finally:
        worker.join(timeout=30)
    assert not worker.is_alive() and errors == [], errors
    assert conversion.conn.execute("SELECT content_hash FROM records WHERE id = %s", (src,)).fetchone()["content_hash"] \
        .startswith("hmac1:")


# ------------------------------------------------------------------ the first start at scale (GK-7, migration 0042)

def _tombstones_and_chunks(connect, chunks: int) -> tuple[Ledger, list[str]]:
    """A ledger written without the secret: `seed`'s erased source and its derivatives, live sources (bare content
    digests), a dismissal-shaped record, and `chunks` plain chunks generated in SQL, which hold no hash."""
    old = connect(None, reset=True)
    seed(old)
    old.erase(subject=ALICE, reason="data subject request")
    live = [old.put_source(f"Handbook page {i}.", f"wiki://handbook/{i}", L) for i in range(5)]
    old.conn.execute("""UPDATE records SET detected = jsonb_build_object('dismissed', jsonb_build_object('subjects',
                               jsonb_build_object(%s::text, 'a work address'))) WHERE id = %s""",
                     (Hasher().keyed(BOB), live[0]))
    old.conn.execute("""INSERT INTO records (id, kind, payload, transform, trust, license, license_rank, ai_generated, pii,
                                             origins)
                        SELECT md5(g::text) || md5((g + 1)::text), 'chunk', 'chunk ' || g, 'chunk@1', 1, 'internal', 0,
                               false, false, ARRAY['wiki://handbook/' || (g %% 5)]
                        FROM generate_series(1, %s) g""", (chunks,))
    old.conn.execute("ANALYZE records")
    return old, live


def test_the_conversion_reads_records_on_its_indexes_never_the_table(connect, monkeypatch):
    """GK-7: the first start with a secret read every row of `records` twice (27 s at 20.5M records to convert one
    tombstone). Every statement the conversion and `stale_hashes` run on `records`, explained as the planner plans it
    over 20,000 chunks with fresh statistics, reads the table through an index: `records_hashes_idx` (0042) for the
    URIs, subjects, origins and dismissals, `records_content_hash_idx` for the content hashes."""
    old, _ = _tombstones_and_chunks(connect, 20_000)
    led = connect(None)
    led.hasher = Hasher((b"s1",))
    seen: list[tuple[str, object]] = []
    execute = led.conn.execute

    def recording(query, params=None, **kw):
        text = query if isinstance(query, str) else query.as_string(led.conn)
        if " records" in text and text.lstrip().upper().startswith("SELECT"):
            seen.append((text, params))
        return execute(query, params, **kw)

    # The oracle: the conditions as they read every row before 0042 (four tombstones, five live sources' bare digests).
    stale = "({0} LIKE 'sha256:%%' OR ({0} ~ '^hmac[0-9]+:' AND substring({0} from '^hmac([0-9]+):')::int < 1))"
    expected = led.conn.execute(
        f"""SELECT count(*) AS n FROM records WHERE {stale.format('uri')}
               OR EXISTS (SELECT 1 FROM unnest(subjects || origins) s WHERE {stale.format('s')})
               OR jsonb_typeof(detected -> 'dismissed' -> 'subjects') = 'object'
               OR content_hash ~ '^[0-9a-f]{{64}}$' OR {stale.format('content_hash')}""").fetchone()["n"]
    assert expected == 9
    monkeypatch.setattr(led.conn, "execute", recording)
    assert led.stale_hashes()["records"] == expected
    assert led.upgrade_hashes()["records"] == expected
    monkeypatch.setattr(led.conn, "execute", execute)
    reads = [(q, p) for q, p in seen if "FROM records" in q]
    assert len(reads) >= 3, seen                       # stale_hashes' count, the conversion's two reads
    for q, p in reads:
        plan = "\n".join(r["QUERY PLAN"] for r in execute("EXPLAIN " + q, p))
        assert "Seq Scan on records" not in plan, plan
        assert "records_hashes_idx" in plan or "records_content_hash_idx" in plan, plan
    assert led.stale_hashes() == {} and where(dump(led), "sha256:") == {}
    old.close()


def test_concurrent_first_starts_convert_every_row_once(connect):
    """GK-7: several processes starting at once with a newly set secret, and a writer with it erasing meanwhile: one
    converts, under the advisory lock, the others find the marker; no row is left in an old form, none converted twice
    (a second layer on a converted value would no longer match its lookup)."""
    import threading
    old, live = _tombstones_and_chunks(connect, 2_000)
    starts = [connect(None) for _ in range(4)]
    writer = connect(None)
    for led in [*starts, writer]:
        led.hasher = Hasher((b"s1",))
    results: list[dict] = []
    errors: list[BaseException] = []
    go = threading.Barrier(len(starts) + 1)

    def start(led):
        try:
            go.wait()
            led.init_schema()
            results.append(led.upgrade_hashes())
        except BaseException as e:  # noqa: BLE001 - read by the test
            errors.append(e)

    def write():
        try:
            go.wait()
            writer.put_source("Carol's file.", "hr://cases/carol", {**L, "subjects": ["person:carol"]})
            writer.erase(subject="person:carol", reason="request")
        except BaseException as e:  # noqa: BLE001 - read by the test
            errors.append(e)

    threads = [threading.Thread(target=start, args=(led,)) for led in starts] + [threading.Thread(target=write)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=120)
    assert errors == [] and not any(t.is_alive() for t in threads), errors
    assert results == [{}] * len(starts)              # the init_schema of one converted; each later call finds the marker
    led = starts[0]
    assert led.stale_hashes() == {}
    assert where(dump(led), "sha256:") == {} and where(dump(led), "hmac2:") == {}
    assert led.conn.execute("SELECT value FROM settings WHERE key = 'hash_layers'").fetchone()["value"] == "1"
    for i, rid in enumerate(live):                     # converted once: a repeat still finds its record
        assert led.put_source(f"Handbook page {i}.", f"wiki://handbook/{i}", L) == rid
    with pytest.raises(ErasedSourceError):
        led.put_source(TEXT, "hr://cases/copy", L)
    with pytest.raises(ErasedSourceError):
        led.put_source("Carol's file.", "hr://cases/carol", L)
    old.close()
