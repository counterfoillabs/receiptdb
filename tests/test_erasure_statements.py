"""The statements an erasure and a retention run send (2026-12-01 profile, pg_stat_statements): each is a round trip, +0.3
to 0.5 ms on a networked database. Pinned exactly, so a statement added to the path fails here and one taken off
tightens the pin: the events' reasons and notes read in one statement, the note's UPDATE only when an event carries one
(GB-2); the ledger's ID read with the seeds' lock (GA-2); the queue's reasons with the status history's (GB-1)."""

import json
import os
import random

import psycopg
from psycopg import sql
import pytest

from receiptdb import Ledger
from receiptdb.hashing import Hasher
from tests.helpers import RoundTrips

L = {"trust": "verified", "license": "internal"}
COUNTER = RoundTrips().install()
# Round trips (statements, and a transaction's BEGIN and COMMIT), measured 2026-12-01 on rc1-train: 39 and 31 before
# (+4 each against main), 35 and 27 after. An erasure that reaches a note adds the note's UPDATE.
ERASE, RETENTION, NOTE = 35, 27, 1


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_erasure_statements")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def _tree(led, tag: str, subject: str | None = None, note: bool = False) -> None:
    """A source, a chunk, an answer (approved with a note when `note`), and a retraction's reason in the history and the
    log: what an erasure redacts."""
    src = led.put_source(f"ticket {tag}", f"ticket://{tag}", {**L, **({"subjects": [subject]} if subject else {})})
    chunk = led.derive("chunk", f"chunk {tag}", [src], "split@1")
    answer = led.record_answer(f"q {tag}", f"a {tag}", [chunk], "agent@1", asked_by="manager")
    if note:
        led.approve_answer(answer, "reviewer", note=f"checked with {tag}")
    led.retract(f"ticket://{tag}", f"withdrawn by {tag}")


def erase_one(led, note: bool = False):
    """A subject's erasure, ready to run: the callable to measure."""
    tag = os.urandom(4).hex()
    subject = f"person:{tag}@example.com"
    _tree(led, tag, subject, note)
    return lambda: led.erase(subject=subject, reason="GDPR Art. 17")


def retention_one(led):
    """A retention run over the answers, ready to run."""
    _tree(led, os.urandom(4).hex())
    return lambda: led.apply_retention("answer", 0, reason="retention")


def _count(prep) -> int:
    _, n, repeated = COUNTER.measure(prep)
    assert not repeated, repeated
    return n


def test_an_erasure_sends_its_pinned_statements(led):
    _count(erase_one(led))  # the first erasure in a schema reads what a later one has cached
    assert _count(erase_one(led)) == ERASE, COUNTER.sql


def test_an_erasure_reaching_a_note_sends_its_update(led):
    _count(erase_one(led))
    assert _count(erase_one(led, note=True)) == ERASE + NOTE, COUNTER.sql
    notes = [r["note"] for r in led.conn.execute("SELECT detail->>'note' AS note FROM events WHERE op = 'approve'")]
    assert notes and all(Hasher.is_hashed(n) for n in notes), notes  # redacted all the same


def test_a_retention_run_sends_its_pinned_statements(led):
    _count(retention_one(led))
    assert _count(retention_one(led)) == RETENTION, COUNTER.sql


# what GB-1's read in `_erase_apply` must not lose ----------------------------------------------------------------------

def _plain_history(led) -> list[str]:
    """The status history's reasons left in plaintext on erased records (the erasure's own `erased` rows aside)."""
    return [r["reason"] for r in led.conn.execute(
        "SELECT h.reason FROM status_history h JOIN records r ON r.id = h.record_id WHERE r.status = 'erased' "
        "AND h.new_status <> 'erased' AND h.reason IS NOT NULL") if not Hasher.is_hashed(r["reason"])]


def test_every_pass_of_an_erasure_has_its_history_reasons_hashed(led):
    """An erasure of several passes (a later walk finds records the first didn't erase) collects each batch's status
    reasons as it applies it: the reasons of the first pass's records and of the last's are hashed alike."""
    subject = "person:passes@example.com"
    for tag in ("one", "two", "three"):  # three trees, each retracted with a reason of its own
        _tree(led, f"passes-{tag}", subject)
    decide, passes = led._erase_decide, []

    def one_tree_a_pass(seed, params, held, plain=False):
        batch, newly_held = decide(seed, params, held, plain)
        assert all(r["origins"] for r in batch), batch
        first = min((o for r in batch for o in r["origins"]), default=None)
        batch = [r for r in batch if first in r["origins"]]  # this pass: one tree; the rest for the next walk to find
        passes.append(len(batch))
        return batch, newly_held

    led._erase_decide = one_tree_a_pass
    cert = led.erase(subject=subject, reason="GDPR Art. 17")
    assert passes == [3, 3, 3, 0], passes  # three batches applied, each a tree with its own reason
    assert len(cert.records) == 9, cert.records
    assert _plain_history(led) == []
    reasons = {r["reason"] for r in led.conn.execute("SELECT reason FROM status_history WHERE new_status = 'retracted'")}
    assert len(reasons) == 3 and all(Hasher.is_hashed(r) for r in reasons), reasons  # each tree's own reason, hashed


def test_the_steps_called_alone_hash_the_history_reasons_too(led):
    """`_erase_log` without `_erase_apply`'s reasons (the steps run one by one) reads them itself: nothing is left in
    plaintext because a caller didn't pass them on."""
    _tree(led, "steps", "person:steps@example.com")
    seed, params = "SELECT id FROM records WHERE subjects @> ARRAY[%(v)s]", {"v": "person:steps@example.com"}
    with led.conn.transaction():
        led._erase_seed(seed, params)
        batch, held = led._erase_decide(seed, params, [])
        assert led._erase_apply(batch, "request #7") == {"withdrawn by steps"}
        led._erase_log(batch, held, {"subject": "person:steps@example.com"}, "request #7")
    assert _plain_history(led) == []


@pytest.mark.parametrize("plant", ["erase_keeps_vector_store", "erase_keeps_meta"])
def test_a_plant_around_erase_apply_still_erases(led, plant):
    """The fault harness's plants that wrap `_erase_apply` (bench/faults/plants) hand its reasons on: the planted
    erasure completes with its defect, instead of failing on the reasons it dropped."""
    import subprocess
    import sys
    from pathlib import Path
    root = Path(__file__).resolve().parent.parent
    code = ("from receiptdb import Ledger; from receiptdb.hashing import Hasher\n"
            f"led = Ledger.connect(schema={led.schema()!r})\n"
            "L = {'trust': 'verified', 'license': 'internal', 'subjects': ['person:plant@example.com']}\n"
            "src = led.put_source('ticket plant', 'ticket://plant', L)\n"
            "led.derive('chunk', 'chunk plant', [src], 'split@1')\n"
            "led.retract('ticket://plant', 'withdrawn by plant')\n"
            "cert = led.erase(subject='person:plant@example.com', reason='GDPR Art. 17')\n"
            "rows = led.conn.execute(\"SELECT reason FROM status_history WHERE new_status = 'retracted'\").fetchall()\n"
            "print(len(cert.records), all(Hasher.is_hashed(r['reason']) for r in rows), len(rows))\n")
    env = {**os.environ, "RECEIPTDB_FAULTS_PLANT": plant,
           "PYTHONPATH": os.pathsep.join([str(root / "bench" / "faults" / "plants"), str(root), str(root / "ee")])}
    r = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]
    assert r.stdout.split() == ["2", "True", "2"], r.stdout


# what an erasure reads of the log and the history (2026-12-01) ---------------------------------------------------------

LOGS = ("events", "status_history")


def _broad_subject(led, tag: str, chunks: int = 300) -> str:
    """A subject over a source and `chunks` chunks, all retracted with a reason (a history row each, and the retraction's
    event listing them): an erasure that reaches some hundreds of records, where the planner left to itself read
    the whole log and history (issue hunt, `probe_soak_ops`)."""
    subject = f"person:{tag}@example.com"
    src = led.put_source(f"ticket {tag}", f"ticket://{tag}", {**L, "subjects": [subject]})
    led.derive_many([{"kind": "chunk", "payload": f"chunk {tag} {i}", "inputs": [src], "transform": "split@1"}
                     for i in range(chunks)])
    led.retract(f"ticket://{tag}", f"withdrawn by {tag}")
    return subject


def _rows_read_by_erasure(led, subject: str, generic: bool) -> dict[str, int]:
    """The rows of `events` and `status_history` the erasure's statements read, each statement explained (ANALYZE, under
    a generic plan or one for its values) in a rolled-back savepoint before it runs."""
    from tests.helpers import explain
    from tests.test_plans import rows_read
    read, execute = dict.fromkeys(LOGS, 0), led.conn.execute

    def explained(query, params=None, **kw):
        text = query if isinstance(query, str) else query.as_string(led.conn)
        head = text.lstrip().split(None, 1)[0].upper()
        if head in ("SELECT", "WITH", "UPDATE", "DELETE") and any(t in text for t in LOGS):
            with led.conn.transaction(force_rollback=True):
                execute(f"SET LOCAL plan_cache_mode = {'force_generic_plan' if generic else 'force_custom_plan'}")
                p = explain(led.conn, text, params, generic=generic, execute=execute)
            for t in LOGS:
                read[t] += rows_read(p, t)
        return execute(query, params, **kw)

    led.conn.execute = explained
    try:
        led.erase(subject=subject, reason="GDPR Art. 17")
    finally:
        led.conn.execute = execute
    return read


@pytest.mark.parametrize("generic", [False, True], ids=["custom plan", "generic plan"])
def test_what_an_erasure_reads_of_the_log_and_history_grows_with_its_reach_alone(led, generic):
    """Two erasures that reach the same: the second after 100,000 unrelated events and status changes, with current
    statistics. Each reads the events and history rows about its own records, by key, and none of the others (the
    planner read the whole log and history once the erasure reached a few hundred records: 21 to 86 to 486 ms at
    2,000, 8,000 and 32,000 documents, `tests/hunt/probe_soak_ops.py`)."""
    led.conn.execute("ANALYZE")
    small = _rows_read_by_erasure(led, _broad_subject(led, "before"), generic)
    n = 100_000
    led.conn.execute(f"""INSERT INTO events (op, record_id, detail)
                         SELECT 'retract', 'x' || i, jsonb_build_object('reason', 'r ' || i, 'uri', 'doc://x' || i,
                                                                        'ids', jsonb_build_array('x' || i, 'y' || i))
                         FROM generate_series(1, {n}) i""")
    led.conn.execute(f"""INSERT INTO status_history (record_id, old_status, new_status, reason, at)
                         SELECT 'x' || i, 'active', 'retracted', 'r ' || i, now() FROM generate_series(1, {n}) i""")
    led.conn.execute("ANALYZE events; ANALYZE status_history")
    large = _rows_read_by_erasure(led, _broad_subject(led, "after"), generic)
    for t in LOGS:
        assert 0 < large[t] <= small[t] + 20, (t, small, large)  # the same reach, read the same: not the 100,000


# the lookups by key reach what the plain match did (2026-12-01) ------------------------------------------------------

# The match as it was stated before the lookups by key (`_REDACT_EVENTS_FOUND`), the specification they are held to: an
# event about an erased record, naming an erased URI, or listing an erased record among its `ids`.
PLAIN_MATCH = """jsonb_typeof(detail->'KEY') = 'string' AND NOT (detail->>'KEY' LIKE 'sha256:%%' OR detail->>'KEY' ~ '^hmac[0-9]+:')
    AND (record_id = ANY(%(ids)s)
         OR (detail ? 'uri' AND detail->>'uri' = ANY(%(uris)s))
         OR (detail ? 'ids' AND jsonb_typeof(detail->'ids') = 'array' AND detail->'ids' ?| %(ids)s))"""
PLAIN_REASON = "reason IS NOT NULL AND NOT (reason LIKE 'sha256:%%' OR reason ~ '^hmac[0-9]+:')"
CHAIN_CONDS = ("", "AND (hash IS NULL OR chain_v >= 3)", "AND hash IS NULL")
RECORDS = [f"rec{i}" for i in range(12)]
URIS = [f"doc://{i}" for i in range(6)]
ARMS = {"record": "record_id = ANY(%(ids)s)", "uri": "detail ? 'uri' AND detail->>'uri' = ANY(%(uris)s)",
        "ids": "detail ? 'ids' AND jsonb_typeof(detail->'ids') = 'array' AND detail->'ids' ?| %(ids)s"}


def _plain_redaction(led, ids: list[str], uris: list[str]) -> None:
    """`_redact_reasons`'s statements on the history and the log, and the URIs' UPDATE that follows it, as they were
    before the lookups by key."""
    from receiptdb.ledger import CHAINED_SQL, REDACTED_TEXT_KEYS
    history = "record_id = ANY(%(ids)s) AND new_status <> 'erased'"
    reasons = {r["reason"] for r in led.conn.execute(
        f"SELECT DISTINCT reason FROM status_history WHERE {history} AND {PLAIN_REASON}", {"ids": ids})}
    if reasons:
        led.conn.execute(f"UPDATE status_history SET reason = %(m)s::jsonb->>reason WHERE {history} AND %(m)s::jsonb ? reason",
                         {"ids": ids, "m": json.dumps(led._hash_map(reasons))})
    chained = led.conn.execute(CHAINED_SQL).fetchone()["c"]
    params = {"ids": ids, "uris": uris + [f for u in uris for f in led.hasher.forms(u)]}
    for key in REDACTED_TEXT_KEYS:
        cond = (CHAIN_CONDS[1] if key == "reason" else CHAIN_CONDS[2]) if chained else ""
        match = PLAIN_MATCH.replace("KEY", key) + " " + cond
        texts = [r["t"] for r in led.conn.execute(
            f"SELECT CASE WHEN detail ? '{key}_h' THEN NULL ELSE detail->>'{key}' END AS t FROM events WHERE {match}", params)]
        led.conn.execute(
            f"""UPDATE events SET detail = jsonb_set(detail, '{{{key}}}',
                       to_jsonb(coalesce(detail->>'{key}_h', %(m)s::jsonb->>(detail->>'{key}')))) || '{{"redacted": true}}'
                WHERE (detail ? '{key}_h' OR %(m)s::jsonb ? (detail->>'{key}')) AND {match}""",
            {**params, "m": json.dumps(led._hash_map(texts))})
    if uris:
        led.conn.execute(
            """UPDATE events SET detail = jsonb_set(detail, '{uri}',
                      to_jsonb(coalesce(detail->>'uri_h', %(m)s::jsonb->>(detail->>'uri')))) || '{"redacted": true}'
               WHERE detail ? 'uri' AND detail->>'uri' = ANY(%(uris)s)""", {"m": json.dumps(led._hash_map(uris)), "uris": uris})


def _keyed_redaction(led, ids: list[str], uris: list[str]) -> None:
    """The same through the ledger's own code: `_redact_reasons`, and the URIs' UPDATE as `_erase_log` sends it."""
    from receiptdb.ledger import REDACT_URIS_SQL
    led._redact_reasons(ids, uris)
    if uris:
        led.conn.execute(REDACT_URIS_SQL, {"m": json.dumps(led._hash_map(uris)), "uris": uris})


def _varied_log(led, rnd: random.Random, events: int = 1500, changes: int = 600) -> None:
    """Events and status changes of every shape the match tells apart, written as rows: about a record or none; a reason
    and a note that are plaintext, hashed already (both forms), not a string, or absent, with and without their `_h`;
    a URI in plaintext, as its keyed hash, in the 0.3.x form, null, or a number; `ids` as an array (of records, with
    nulls, numbers and nested arrays among them, or empty), an object keyed by a record, or a string that is one; chained
    in each format or not. Many match by more than one arm, most by none."""
    led.conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS hash text, ADD COLUMN IF NOT EXISTS chain_v smallint")
    text = lambda tag: rnd.choice([None, None, f"{tag} {rnd.randrange(8)}", f"{tag} {rnd.randrange(8)}", "sha256:ab12",  # noqa: E731
                                   "hmac1:cd34", "hmac12:ef56", 7, {"quoted": f"{tag} 1"}, [f"{tag} 2"], "JSON null", ""])
    rows = []
    for _ in range(events):
        detail: dict = {}
        for key in ("reason", "note"):
            if (t := text(key)) is not None:
                detail[key] = None if t == "JSON null" else t
            if rnd.random() < 0.3:
                detail[f"{key}_h"] = f"hmac1:{key}{rnd.randrange(8)}"
        if rnd.random() < 0.5:
            u = rnd.choice(URIS)
            detail["uri"] = rnd.choice([u, u, u, led.hasher.keyed(u), *led.hasher.forms(u), None, 5, "5", u.upper()])
            if rnd.random() < 0.3:
                detail["uri_h"] = led.hasher.keyed(u)
        if rnd.random() < 0.4:
            some = rnd.sample(RECORDS, rnd.randrange(4))
            detail["ids"] = rnd.choice([some, some, [*some, None, 3, [rnd.choice(RECORDS)]], [], {rnd.choice(RECORDS): 1},
                                        rnd.choice(RECORDS), None, [r.upper() for r in some]])
        chain = rnd.choice([(None, None), (None, None), ("h", 2), ("h", 3), ("h", 4)])
        rows.append((rnd.choice(["retract", "approve", "release", "relabel"]), rnd.choice([None, *RECORDS]),
                     json.dumps(detail), *chain))
    with led.conn.cursor() as cur:
        cur.executemany("INSERT INTO events (op, record_id, detail, hash, chain_v) VALUES (%s, %s, %s, %s, %s)", rows)
        cur.executemany(
            "INSERT INTO status_history (record_id, kind, old_status, new_status, reason, at) VALUES (%s, 'chunk', 'active', %s, %s, now())",
            [(rnd.choice(RECORDS), rnd.choice(["retracted", "quarantined", "superseded", "erased", "erased", "active"]),
              rnd.choice([None, f"why {rnd.randrange(8)}", f"why {rnd.randrange(8)}", "sha256:ab12", "hmac1:cd34", ""]))
             for _ in range(changes)])


def _reaches(rnd: random.Random):
    """What an erasure can reach, as `_redact_reasons` gets it: some records and URIs, none of either, all of them,
    ones nothing mentions, the same one twice."""
    yield RECORDS[:1], []
    yield RECORDS, URIS
    yield ["nothing mentions this"], ["doc://nowhere"]
    yield [RECORDS[3], RECORDS[3]], [URIS[2], URIS[2]]
    yield RECORDS[:2], ["5"]
    for _ in range(12):
        yield (rnd.sample(RECORDS, rnd.randrange(1, 8)) + rnd.choice([[], ["unknown"]]),
               rnd.sample(URIS, rnd.randrange(0, 5)) + rnd.choice([[], ["doc://unknown"]]))


def test_the_lookups_by_key_find_exactly_the_events_and_history_the_plain_match_did(led):
    """Each of `events` the redaction reaches, for each key and each chain condition: the lookups by record, by URI and by
    listed ID find the events the plain OR over the three matched, no more and none twice, and the texts' SELECT returns
    the same. Each record's history lookup returns the rows `record_id = ANY` did, the `erased` rows left out."""
    from receiptdb.ledger import (_PLAIN_REASON_SQL, _history_by_record, _redact_events_match, _redact_events_texts,
                                  REDACTED_TEXT_KEYS)
    rnd = random.Random(20261201)
    _varied_log(led, rnd)
    ids_of = lambda q, p: sorted(r["id"] for r in led.conn.execute(q, p))  # noqa: E731
    seen = dict.fromkeys(("matched", "unmatched", "several", *ARMS), 0)
    # and a NULL among the IDs and the URIs (the erasure sends none): it matches nothing, either way
    for ids, uris in (*_reaches(rnd), ([RECORDS[0], None, RECORDS[5]], [URIS[0], None])):
        params = {"ids": ids, "uris": uris + [f for u in uris if u for f in led.hasher.forms(u)]}
        for key in REDACTED_TEXT_KEYS:
            for cond in CHAIN_CONDS:
                plain = ids_of(f"SELECT id FROM events WHERE {PLAIN_MATCH.replace('KEY', key)} {cond}", params)
                keyed = ids_of("SELECT id FROM events WHERE " + _redact_events_match(key).format(chained=cond), params)
                assert keyed == plain, (key, cond, ids, uris, sorted(set(keyed) ^ set(plain)))
                seen["matched"] += len(plain)
        for a, b in ((x, y) for x in CHAIN_CONDS for y in CHAIN_CONDS):
            texts = "UNION ".join(
                f"SELECT '{key}' AS k, CASE WHEN detail ? '{key}_h' THEN NULL ELSE detail->>'{key}' END AS t FROM events "
                f"WHERE {PLAIN_MATCH.replace('KEY', key)} {cond} " for key, cond in (("reason", a), ("note", b)))
            rows = lambda q: sorted((r["k"], r["t"] or "\0") for r in led.conn.execute(q, params))  # noqa: E731
            assert rows(_redact_events_texts({"reason": a, "note": b})) == rows(texts), (a, b, ids, uris)
        # the fixture's variety: events each arm alone reaches, events several reach, events none does
        by_arm = {arm: set(ids_of(f"SELECT id FROM events WHERE {where}", params)) for arm, where in ARMS.items()}
        for arm, found in by_arm.items():
            seen[arm] += len(found - set().union(*(o for other, o in by_arm.items() if other != arm)))
        seen["several"] += len((by_arm["record"] & by_arm["uri"]) | (by_arm["record"] & by_arm["ids"]) | (by_arm["uri"] & by_arm["ids"]))
        seen["unmatched"] += led.conn.execute("SELECT count(*) AS n FROM events").fetchone()["n"] - len(set().union(*by_arm.values()))
        # the history: each condition the erasure's statements put on it
        for cols, plain_cond, cond in (("seq, reason", PLAIN_REASON, _PLAIN_REASON_SQL), ("seq", "true", "true"),
                                       ("seq", "%(m)s::jsonb ? reason", "%(m)s::jsonb ? reason")):
            p = {"ids": ids, "m": json.dumps({"why 1": "hmac1:x", "why 5": "hmac1:y"})}
            plain = led.conn.execute(f"SELECT {cols} FROM status_history WHERE record_id = ANY(%(ids)s) "
                                     f"AND new_status <> 'erased' AND {plain_cond} ORDER BY seq", p).fetchall()
            keyed = led.conn.execute(sql.SQL("SELECT {} FROM {} ORDER BY seq").format(
                sql.SQL(", ".join(f"h.{c.strip()}" for c in cols.split(","))), _history_by_record(cols, cond)), p).fetchall()
            if len(set(ids)) < len(ids):  # an ID given twice has its rows twice: every use is a set (DISTINCT, UNION, = ANY)
                keyed = [r for i, r in enumerate(keyed) if r not in keyed[:i]]
            assert keyed == plain, (cols, cond, ids)
            seen["history"] = seen.get("history", 0) + len(plain)
    assert all(n > 50 for n in seen.values()), seen  # a comparison of empty sets proves nothing


@pytest.mark.parametrize("chained", [False, True], ids=["no chain", "chained"])
def test_the_redaction_by_key_leaves_the_log_and_history_as_the_plain_statements_did(led, chained):
    """`_redact_reasons` and the URIs' UPDATE, against the statements they replaced, each on the same varied log and
    history: every row of `events` and `status_history` is the same after, the redacted and the untouched. With the
    Enterprise chain's conditions (the chain's table present: a chained note stays, a reason chained before format 3
    stays) and without."""
    rnd = random.Random(1201 + chained)
    _varied_log(led, rnd)
    if chained:  # what CHAINED_SQL looks for; the columns its conditions read are the fixture's
        led.conn.execute("CREATE TABLE ee_event_chain (id int)")
    state = lambda: (led.conn.execute("SELECT id, record_id, detail, hash, chain_v FROM events ORDER BY id").fetchall(),  # noqa: E731
                     led.conn.execute("SELECT * FROM status_history ORDER BY seq").fetchall())
    before, changed = state(), 0
    for ids, uris in _reaches(rnd):
        after = []
        for redaction in (_plain_redaction, _keyed_redaction):
            with led.conn.transaction(force_rollback=True):
                redaction(led, ids, uris)
                after.append(state())
        for plain, keyed, was, table in zip(*after, before, ("events", "status_history")):
            diff = [(p, k) for p, k in zip(plain, keyed) if p != k]
            assert not diff, (table, ids, uris, diff[:3])
            changed += sum(a != b for a, b in zip(plain, was))
        assert state() == before
    assert changed > 500, changed  # both redacted, and the same
