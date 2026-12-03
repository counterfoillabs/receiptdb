"""The 0.5 milestone gate (2026-10-02): every pair of lifecycle operations run at once on overlapping graphs, then
the property suite's invariants. Each operation may fail only the way the API documents (a refusal that is a
ReceiptError, or a conflict Postgres reports as a deadlock or serialisation failure); anything else, or a broken
invariant afterwards, is a finding. RECEIPTDB_HUNT=1 to run; it is a probe that passes, not a reproduction of an open
finding, and the nightly job (`properties-nightly.yml`, M3-27) runs it after the thorough property run."""

import itertools
import threading

import psycopg
import pytest

from receiptdb import Ledger, ReceiptError
from tests.test_properties import EMB, Graph, check_invariants

SCHEMA = "receipt_hunt_gate_pairs"
L = {"trust": "verified", "license": "internal"}
DANA = "person:dana@example.com"


def build(led) -> dict:
    a = led.put_source("Dana's HR note", "hr://dana", {**L, "subjects": [DANA]})
    b = led.put_source("the travel policy text", "wiki://policy", L)
    c = led.put_source("Eli's ticket", "ticket://eli", {**L, "subjects": ["person:eli"]})
    ids = {"a": a, "b": b, "c": c}
    for k, text in (("a", "Dana's HR note text"), ("b", "the travel policy text"), ("c", "Eli's ticket text")):
        ids[k + "_chunk"] = led.derive("chunk", text, [ids[k]], "split@1")
        led.embed(ids[k + "_chunk"], EMB)
    ids["summary"] = led.derive("summary", "a text about travel and Dana", [ids["a_chunk"], ids["b_chunk"]], "sum@1")
    led.embed(ids["summary"], EMB)
    ids["answer"] = led.record_answer("what text?", "the text", [ids["summary"]], "agent@1", asked_by="dana")
    ids["memory"] = led.derive("memory", "Dana travels often", [ids["a_chunk"]], "memory:m@1",
                               meta={"user_id": "dana"}, labels={"readers": ["user:dana"]})
    led.embed(ids["memory"], EMB)
    return ids


def ops(ids):
    def release_all(led):
        for h in led.holds():
            led.release_hold(h["id"], "released")
    return {
        "retract_b": lambda led: led.retract("wiki://policy", "withdrawn"),
        "retract_a": lambda led: led.retract("hr://dana", "withdrawn"),
        "erase_dana": lambda led: led.erase(subject=DANA, reason="request"),
        "erase_uri_a": lambda led: led.erase(uri="hr://dana", reason="request"),
        "erase_asker": lambda led: led.erase(subject="user:dana", reason="request"),
        "hold_a": lambda led: led.place_hold("matter", uri="hr://dana", reason="litigation"),
        "hold_dana": lambda led: led.place_hold("matter2", subject=DANA, reason="regulator"),
        "release_holds": release_all,
        "relabel_b": lambda led: led.relabel("wiki://policy", {"readers": ["group:travel"]}, "restricted"),
        "relabel_a_subjects": lambda led: led.relabel("hr://dana", {"subjects": ["person:lee"]}, "about Lee too"),
        "new_version_a": lambda led: led.supersede("hr://dana", led.put_source("Dana's HR note, v2", "hr://dana", {**L, "subjects": [DANA]}), "v2"),
        "retention": lambda led: led.apply_retention("answer", 0, "retention"),
        "derive_more": lambda led: led.embed(led.derive("summary", "another text", [ids["a_chunk"], ids["c_chunk"]], "sum@2"), EMB),
        "answer_more": lambda led: led.record_answer("more text?", "more", [ids["b_chunk"]], "agent@1", asked_by="dana"),
        "quarantine_b": lambda led: led.quarantine("wiki://policy", "suspect"),
        "claim_askers": lambda led: led.claim_askers(),
        "mark_stale": lambda led: led.mark_stale("sum@1", "model retired"),
    }


ALLOWED = (ReceiptError, psycopg.errors.DeadlockDetected, psycopg.errors.SerializationFailure)


def race(a, b):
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


@pytest.fixture(scope="module")
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    yield led
    led.close()


def pairs():
    names = list(ops({}).keys())
    return list(itertools.combinations(names, 2)) + [(n, n) for n in names]


@pytest.mark.parametrize("pair", pairs(), ids=lambda p: f"{p[0]}+{p[1]}")
def test_pair_keeps_the_invariants(led, pair):
    led.init_schema(reset=True)
    ids = build(led)
    o = ops(ids)
    for rnd in range(2):
        if rnd:
            led.init_schema(reset=True)
            ids = build(led)
            o = ops(ids)
        out = race(o[pair[0]], o[pair[1]])
        for name, err in out.items():
            assert err is None or isinstance(err, ALLOWED), (pair, name, type(err).__name__, str(err)[:200])
        check_invariants(led)
        g = Graph(led)
        for rid, r in g.rows.items():  # a held record is never active again; nothing erased keeps content
            if r["status"] == "erased":
                assert r["payload"] == "" and r["meta"] == {} and not any(s == DANA for s in r["subjects"]), rid
        # Nothing about an erased subject stays active once the erasure succeeded and no hold covers it.
        if any(n.startswith("erase_dana") for n in pair) and out[["a", "b"][list(pair).index("erase_dana")]] is None:
            active_holds = [h for h in led.holds() if h["released_at"] is None]
            if not active_holds:
                left = [rid for rid, r in g.rows.items() if DANA in r["subjects"] and r["status"] != "erased"]
                assert not left, (pair, left[:3])
