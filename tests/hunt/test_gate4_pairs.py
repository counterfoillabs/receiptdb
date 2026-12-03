"""The 0.7 milestone gate (2026-10-10): 0.7's core lifecycle operations (a batch source write, M4-08; a relabel by
prefix, M4-14; a candidate's promotion and dismissal, an erasure that promotes, the stored-source scan, M4-16; the
deferred erasures completed in batches, M4-12; a listing under a policy, M4-19) run at once with every operation of
the 0.5 and 0.6 sweeps (`test_gate_pairs.py`, `test_gate3_pairs.py`) and with each other, two rounds each, then the
property suite's invariants and the detection tables' own. Each operation may fail only the way the API documents
(a ReceiptError, or a conflict Postgres reports as a deadlock or serialisation failure); anything else, or a broken
invariant afterwards, is a finding. RECEIPTDB_HUNT=1 to run. 455 pairs, two rounds each: 450 pass; the five pairs of an
erasure (`erase_dana`, `erase_uri_a`, `erase_bob_promote`, `erase_memo`) with a batch write carrying stricter labels
(`batch_put`, `batch_put_scanned`) fail on the tombstone's own labels, the relabel-during-an-erasure finding whose
deterministic reproductions are `test_gate4_races.py`; they pass once it is fixed."""

import itertools
import json
import threading

import psycopg
import pytest

from receiptdb import Ledger, Policy
from receiptdb.ledger import Hasher
from tests.hunt.test_gate_pairs import ALLOWED, DANA, L
from tests.hunt.test_gate3_pairs import build3, ops3
from tests.test_pii import detector
from tests.test_properties import EMB, Graph, check_invariants

SCHEMA = "receipt_hunt_gate4_conc_pairs"
BOB = "person:bob.smith@example.com"
MEMO = "Alice Jones asked: please forward the contract to Bob.Smith@Example.com before Friday. Dana agreed."


def race(a, b):
    """As `test_gate_pairs.race`, on this probe's schema."""
    barrier = threading.Barrier(2)
    out = {}

    def run(name, fn):
        led = Ledger.connect(schema=SCHEMA)
        try:
            barrier.wait()
            fn(led)
            out[name] = None
        except Exception as e:  # noqa: BLE001
            out[name] = e
        finally:
            led.close()

    ts = [threading.Thread(target=run, args=x) for x in (("a", a), ("b", b))]
    for t in ts:
        t.start()
    for t in ts:
        t.join(60)
    return out


def build4(led) -> dict:
    ids = build3(led)
    led.scanners = [detector()]
    ids["memo"] = led.put_source(MEMO, "mail://dana/1", {**L, "subjects": [DANA]})  # pii raised, Bob a candidate
    led.scanners = []
    ids["memo_chunk"] = led.derive("chunk", "the contract text for Bob", [ids["memo"]], "split@1")
    led.embed(ids["memo_chunk"], EMB)
    ids["memo_answer"] = led.record_answer("contract text?", "the text", [ids["memo_chunk"]], "agent@1", asked_by="dana")
    return ids


def ops4(ids):
    def batch_put(led):
        led.put_sources([
            {"uri": "hr://dana", "text": "Dana's HR note", "labels": {**L, "subjects": [DANA], "readers": ["group:hr"]}},
            {"uri": "hr://dana-2", "text": "Dana's second note text", "labels": {**L, "subjects": [DANA]}},
            {"uri": "wiki://policy", "text": "the travel policy text", "labels": L},
            {"uri": "ref://handbook", "labels": L},
        ])

    def batch_put_scanned(led):
        led.scanners = [detector()]
        led.put_sources([
            {"uri": "mail://dana/2", "text": MEMO + " (second mail)", "labels": {**L, "subjects": [DANA]}},
            {"uri": "mail://dana/1", "text": MEMO, "labels": {**L, "subjects": [DANA], "readers": ["group:legal"]}},
        ])

    def pii_scan(led):
        led.scanners = [detector()]
        led.pii_scan()

    def listing(led):
        led.list_readable("source", Policy(principals=["user:dana"]), limit=None, order=False)
        led.list_readable("source", Policy(principals=["user:dana"]), meta_any=[{"x": 1}], limit=None, order=False)

    new = {
        "batch_put": batch_put,
        "batch_put_scanned": batch_put_scanned,
        "relabel_prefix": lambda led: led.relabel(None, {"readers": ["group:legal"]}, "restricted", prefix="hr://"),
        "relabel_prefix_known": lambda led: led.relabel(None, {"unknown_provenance": False}, "verified", prefix="mail://"),
        "promote_bob": lambda led: led.promote_candidate(BOB, reason="looked at it"),
        "dismiss_bob": lambda led: led.dismiss_detection("mail://dana/1", reason="a role address", subject=BOB),
        "dismiss_pii": lambda led: led.dismiss_detection("mail://dana/1", reason="public", label="pii"),
        "erase_bob": lambda led: led.erase(subject=BOB, reason="request"),
        "erase_bob_promote": lambda led: led.erase(subject=BOB, reason="request", promote_candidates=True),
        "erase_memo": lambda led: led.erase(uri="mail://dana/1", reason="request"),
        "pii_scan": pii_scan,
        "complete_batched": lambda led: led.complete_deferred_erasures(batch=1),
        "listing": listing,
    }
    return {**ops3(ids), **new}


NEW = ("batch_put", "batch_put_scanned", "relabel_prefix", "relabel_prefix_known", "promote_bob", "dismiss_bob",
       "dismiss_pii", "erase_bob", "erase_bob_promote", "erase_memo", "pii_scan", "complete_batched", "listing")


@pytest.fixture(scope="module")
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    yield led
    led.close()


def pairs():
    names = list(ops4({}).keys())
    out = [(a, b) for a, b in itertools.combinations(names, 2) if a in NEW or b in NEW]
    return out + [(n, n) for n in NEW]


def check_detection_tables(led, pair):
    """ADR-0032's own invariants: no candidate row without its record or on a tombstone; a plaintext candidate only on
    a live record; a record's promoted candidates are among its subjects; nothing erased keeps a detection."""
    orphan = led.conn.execute("SELECT count(*) AS n FROM subject_candidates c LEFT JOIN records r ON r.id = c.record_id "
                              "WHERE r.id IS NULL OR r.status = 'erased'").fetchone()["n"]
    assert orphan == 0, (pair, "candidate rows of a missing or erased record", orphan)
    for r in led.conn.execute("""SELECT c.record_id, c.subject, c.status, r.subjects, r.detected FROM subject_candidates c
                                 JOIN records r ON r.id = c.record_id WHERE c.status = 'promoted'""").fetchall():
        assert r["subject"] in r["subjects"] or Hasher.is_hashed(r["subject"]), (pair, r["record_id"][:10], r["subject"], r["subjects"])
    for r in led.conn.execute("SELECT id, detected FROM records WHERE status = 'erased' AND detected <> '{}'").fetchall():
        raise AssertionError((pair, "an erased record keeps a detection", r["id"][:10], r["detected"]))


@pytest.mark.parametrize("pair", pairs(), ids=lambda p: f"{p[0]}+{p[1]}")
def test_pair_keeps_the_invariants(led, pair):
    led.init_schema(reset=True)
    ids = build4(led)
    o = ops4(ids)
    for rnd in range(2):
        if rnd:
            led.init_schema(reset=True)
            ids = build4(led)
            o = ops4(ids)
        out = race(o[pair[0]], o[pair[1]])
        for name, err in out.items():
            assert err is None or isinstance(err, ALLOWED), (pair, name, type(err).__name__, str(err)[:300])
        check_invariants(led)
        check_detection_tables(led, pair)
        g = Graph(led)
        for rid, r in g.rows.items():
            if r["status"] == "erased":
                assert r["payload"] == "" and r["meta"] == {} and not any(s in (DANA, BOB) for s in r["subjects"]), rid
        for v in led.conn.execute("""SELECT v.record_id, v.reason FROM scan_verdicts v JOIN records r ON r.id = v.record_id
                                     WHERE r.status = 'erased' AND v.reason IS NOT NULL""").fetchall():
            assert Hasher.is_hashed(v["reason"]), (pair, v["record_id"][:10], v["reason"][:60])
        orphan = led.conn.execute("SELECT count(*) AS n FROM scan_verdicts v LEFT JOIN records r ON r.id = v.record_id WHERE r.id IS NULL").fetchone()["n"]
        assert orphan == 0
        # Nothing about an erased subject stays active once the erasure succeeded and nothing keeps it (as gate 3).
        for who, subject in (("erase_dana", DANA), ("erase_bob", BOB), ("erase_bob_promote", BOB)):
            if who in pair and out[["a", "b"][list(pair).index(who)]] is None:
                active_holds = [h for h in led.holds() if h["released_at"] is None]
                if not active_holds and not led.retention_requirements():
                    gone = [r for r in g.rows.values() if r["kind"] == "source" and r["status"] == "erased"]
                    closed = {r["uri"] for r in gone} | {r["content_hash"] for r in gone}

                    def after(r):
                        return r["kind"] == "source" and not ({r["uri"], r["content_hash"], *led.hasher.forms(r["uri"])} & closed)
                    left = [rid for rid, r in g.rows.items() if subject in r["subjects"] and r["status"] != "erased" and not after(r)]
                    # Bob as a candidate only (not promoted) isn't a subject, so the erasure didn't owe those records;
                    # once promoted after the erasure they are a subject's active records: a second erasure's (BT-2).
                    if subject == BOB and any(n.startswith("promote") or n == "pii_scan" for n in pair):
                        continue
                    assert not left, (pair, who, left[:3])
        for q in led.retention_requirements(include_retired=True):
            assert "dana" not in json.dumps(q).lower(), q


# FV-7 (2026-11-02): a repeat tagged write of a version kept with no tag (from before migration 0030), whose backfill
# makes its transaction write and so lock what it repeats, against an erasure and a retraction of its URI.
TAGGED = "Dana's HR note, tagged"


def repeat_a_pre0030(led):
    led.put_source(TAGGED, "hr://dana", {**L, "subjects": [DANA]}, version_tag="3")


@pytest.mark.parametrize("pair", [("erase_uri_a", "repeat_a_pre0030"), ("retract_a", "repeat_a_pre0030"),
                                  ("erase_dana", "repeat_a_pre0030")], ids=lambda p: f"{p[0]}+{p[1]}")
def test_a_repeat_racing_a_lifecycle_operation_keeps_the_invariants(led, pair):
    for _ in range(2):
        led.init_schema(reset=True)
        ids = build4(led)
        rid = led.put_source(TAGGED, "hr://dana", {**L, "subjects": [DANA]}, version_tag="3")  # supersedes `a`
        led.conn.execute("UPDATE records SET version_tag = NULL WHERE id = %s", (rid,))
        o = {**ops4(ids), "repeat_a_pre0030": repeat_a_pre0030}
        out = race(o[pair[0]], o[pair[1]])
        for name, err in out.items():
            assert err is None or isinstance(err, ALLOWED), (pair, name, type(err).__name__, str(err)[:300])
        check_invariants(led)
        check_detection_tables(led, pair)
        row = led.conn.execute("SELECT status, version_tag, payload FROM records WHERE id = %s", (rid,)).fetchone()
        assert row["status"] != "erased" or (row["version_tag"] is None and row["payload"] == ""), (pair, row)
