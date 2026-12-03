"""The fault harness's own logic (roadmap M5-46 piece 1, `bench/faults/`), with no database: the checker on hand-made
histories and final states (each of E0 to E6 fires when its rule is broken and stays quiet when it isn't), a read's
evidence, the completion classification, the history's round trip, the cutting proxy against a local echo server,
the fault schedule, and the plant loader's guard. The harness against a real server is
`tests/test_fault_histories.py` (opt-in)."""

import json
import os
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx
import pytest

from bench.faults import checker, commit_cut, lifecycle, report, server, workload
from bench.faults.client import Evidence, classify, erase_result
from bench.faults.history import History
from bench.faults.nemesis import LocalNemesis, schedule
from bench.faults.proxy import CutProxy

ROOT = Path(__file__).resolve().parents[1]
PLANTS = ROOT / "bench" / "faults" / "plants"


# -- a hand-made workload: three documents, each a source and two chunks, and one record each pair shares -------------

def make_data(n: int = 3, colliding: bool = True) -> dict:
    docs, records, edges = {}, {}, set()
    for d in range(n):
        u = workload.uri(d, colliding)
        src, chunks = f"src{d}", [f"chunk{d}a", f"chunk{d}b"]
        docs[u] = {"d": d, "token": workload.token(d), "subject": workload.subject(d), "source": src,
                   "chunks": chunks, "own": [src, *chunks], "uri_h": f"h{d}", "vecs": [[0.0], [1.0]]}
        records[src] = {"kind": "source", "payload": f"document {workload.token(d)}", "A": [u], "vector": False,
                        "meta": {}, "subjects": None, "put_uri": u}
        for c in chunks:
            records[c] = {"kind": "chunk", "payload": f"{workload.token(d)} passage", "A": [u], "vector": True,
                          "meta": {"doc": workload.token(d)}, "subjects": None}
            edges.add((c, src))
    for d in range(n):
        u, u1 = workload.uri(d, colliding), workload.uri((d + 1) % n, colliding)
        rid = f"shared{d}"
        records[rid] = {"kind": "answer", "payload": "they agree", "A": sorted([u, u1]), "vector": False, "meta": {},
                        "subjects": None}
        docs[u]["shared"] = [rid]
        edges |= {(rid, f"chunk{d}a"), (rid, f"chunk{(d + 1) % n}a")}
    return {"docs": docs, "records": records, "edges": edges}


def written(data: dict) -> dict:
    """The final state as setup left it: nothing erased."""
    recs = {rid: {"id": rid, "status": "active", "payload": i["payload"], "uri": None, "origins": [],
                  "meta": i["meta"], "subjects": i["subjects"]} for rid, i in data["records"].items()}
    return {"records": recs, "vectors": {r for r, i in data["records"].items() if i["vector"]},
            "vector_store": {r for r, i in data["records"].items() if i["vector"]}, "edges": set(data["edges"]),
            "erased_history": {}, "absent": {t: 0 for t in workload.ABSENT},
            "put_uri": {i["source"]: u for u, i in data["docs"].items()}, "erase_events": {}}


def erased(data: dict, st: dict, *docs: str, event: bool = True) -> list[str]:
    """Apply the erasure of `docs` to `st` as the product does (every record with one of them among its ancestors);
    return the IDs it took, in the order a certificate would list them."""
    taken = [rid for rid, i in data["records"].items() if set(i["A"]) & set(docs)
             and st["records"][rid]["status"] != "erased"]
    for rid in taken:
        r = st["records"][rid]
        r.update(status="erased", payload="", meta={}, uri="sha256:x" if data["records"][rid]["kind"] == "source"
                 else None)
        st["vectors"].discard(rid)
        st["vector_store"].discard(rid)
        st["erased_history"][rid] = 1
        if data["records"][rid]["kind"] == "source":
            st["put_uri"][rid] = "sha256:x"
    for u in docs:
        mine = [r for r in taken if u in data["records"][r]["A"]]
        if event:
            st["erase_events"].setdefault(data["docs"][u]["uri_h"], []).append(
                {"event": 7, "count": len(mine), "certificate": f"cert-{u}"})
    return taken


def erase_op(h: History, u: str, type_: str, at: int, records=(), process="eraser", took: int = 1):
    op = h.invoke(process, "erase", {"doc": u}, at=at)
    result = None
    if type_ == "ok":
        result = {"certificate": {"scope": {"uri": u}}, "records": list(records), "already_erased": None}
    return h.complete(op, type_, result, at=at + took)


def read_op(h: History, u: str, at: int, seen=(), f="get", gone=False, tomb_with_content=False, took: int = 1):
    op = h.invoke("reader", f, {"doc": u, "id": "x"}, at=at)
    result = {"docs": list(seen)}
    if f == "get":
        result.update(gone=gone, tombstone_with_content=tomb_with_content)
    return h.complete(op, "ok", result, at=at + took)


def run(h, data, st, verify=lambda cert: []):
    violations, tally = checker.check(h, data, st, verify)
    return {v.invariant for v in violations}, violations, tally


D0, D1, D2 = (workload.uri(d) for d in range(3))


@pytest.fixture
def data():
    return make_data()


def test_nothing_erased_and_nothing_read_is_clean(data):
    found, _, tally = run(History(), data, written(data))
    assert found == set() and tally == {"erased": 0, "intact": 3, "partial": 0}


def test_an_erasure_done_right_is_clean_and_takes_the_shared_records(data):
    """The overlap: erasing doc 0 takes shared2 (docs 2 and 0) and shared0 (docs 0 and 1); doc 1 keeps its own."""
    st, h = written(data), History()
    took = erased(data, st, D0)
    assert {"shared0", "shared2"} <= set(took)
    erase_op(h, D0, "ok", 10, took)
    found, _, tally = run(h, data, st)
    assert found == set() and tally == {"erased": 1, "intact": 2, "partial": 0}


# E0 -------------------------------------------------------------------------------------------------------------------

def test_e0_fires_on_a_tombstone_with_its_payload(data):
    st, h = written(data), History()
    read_op(h, D0, 5, tomb_with_content=True)
    assert run(h, data, st)[0] == {"E0"}


def test_e0_ignores_a_read_that_did_not_complete_ok(data):
    h = History()
    op = h.invoke("reader", "get", {"doc": D0, "id": "x"}, at=5)
    h.complete(op, "fail", None, "503", at=6)
    assert run(h, data, written(data))[0] == set()


# E1 -------------------------------------------------------------------------------------------------------------------

@pytest.mark.parametrize("damage, why", [
    (lambda st: st["vector_store"].add("chunk0a"), "vector_store copy kept"),
    (lambda st: st["vectors"].add("chunk0b"), "vector kept"),
    (lambda st: st["records"]["chunk0a"].update(meta={"doc": "zq0000q"}), "meta kept"),
    (lambda st: st["records"]["chunk0a"].update(payload="zq0000q passage"), "payload kept"),
    (lambda st: st["records"]["src0"].update(uri="doc://fault-1"), "uri in plaintext"),
    (lambda st: st["records"]["chunk0a"].update(subjects=["person:fault-0000"]), "a subject in plaintext"),
    (lambda st: st["records"]["chunk0a"].update(origins=["doc://fault-1"]), "origins in plaintext"),
    (lambda st: st["put_uri"].update(src0="doc://fault-1"), "the put_source event still names the URI"),
    (lambda st: st["erased_history"].update(chunk0a=2), "status_history has 2 'erased' rows"),
    (lambda st: st["records"]["shared0"].update(status="active"), "status active"),
    (lambda st: st["edges"].discard(("chunk0a", "src0")), "edges changed"),
])
def test_e1_fires_on_an_erased_record_with_a_copy_left(data, damage, why):
    st, h = written(data), History()
    erase_op(h, D0, "ok", 10, erased(data, st, D0))
    damage(st)
    found, violations, tally = run(h, data, st)
    assert "E1" in found and any(why in v.detail for v in violations if v.invariant == "E1")


@pytest.mark.parametrize("damage, why", [
    (lambda st: st["vectors"].discard("chunk1a"), "vector missing"),
    (lambda st: st["vector_store"].discard("chunk1a"), "vector_store copy missing"),
    (lambda st: st["records"]["chunk1a"].update(meta={}), "meta changed"),
    (lambda st: st["records"]["chunk1a"].update(status="erased", payload=""), "status erased"),  # E6 too: uncounted
    (lambda st: st["records"]["src1"].update(subjects=["x"]), "subjects changed"),
    (lambda st: st["put_uri"].update(src1="sha256:y"), "the put_source event changed"),
    (lambda st: st["records"].pop("chunk1b"), "the record row is gone"),
])
def test_e1_fires_on_a_record_expected_as_written_that_changed(data, damage, why):
    st, h = written(data), History()
    damage(st)
    found, violations, _ = run(h, data, st)
    assert found == ({"E1", "E6"} if why == "status erased" else {"E1"})
    assert any(why in v.detail for v in violations)


def test_e1_fires_on_a_row_in_a_table_the_workload_never_writes(data):
    st = written(data)
    st["absent"]["held_erasures"] = 3
    found, violations, _ = run(History(), data, st)
    assert found == {"E1"} and "held_erasures has 3 rows" in violations[0].detail


def test_e1_the_vectors_first_shape_is_partial(data):
    """erase_vectors_first under a cut: the vectors gone, the records whole, the erasure `info`."""
    st, h = written(data), History()
    st["vectors"] -= {"chunk0a", "chunk0b"}
    erase_op(h, D0, "info", 10)
    found, violations, tally = run(h, data, st)
    assert found == {"E1"} and tally["partial"] == 1
    assert all("expected as written: vector missing" in v.detail for v in violations)


# E2 -------------------------------------------------------------------------------------------------------------------

def test_e2_fires_on_an_ok_erase_that_did_not_apply(data):
    """erase_ack_early's shape: ok, a listing certificate, nothing erased (E1 and E6 fire beside it)."""
    st, h = written(data), History()
    erase_op(h, D0, "ok", 10, ["src0", "chunk0a", "chunk0b", "shared0", "shared2"])
    found, violations, _ = run(h, data, st)
    assert found == {"E1", "E2", "E6"}
    assert any(v.detail == "an erase answered ok but the source isn't erased" for v in violations)


def test_e2_fires_when_verify_erasure_finds_a_problem(data):
    st, h = written(data), History()
    erase_op(h, D0, "ok", 10, erased(data, st, D0))
    found, violations, _ = run(h, data, st, verify=lambda cert: ["a vector_store row remains"])
    assert found == {"E2"} and "verify-erasure" in violations[0].detail


def test_e2_is_quiet_for_an_info_erase_that_did_not_apply(data):
    h = History()
    erase_op(h, D0, "info", 10)
    assert run(h, data, written(data))[0] == set()


# E3 -------------------------------------------------------------------------------------------------------------------

def test_e3_fires_on_a_definite_failure_that_applied(data):
    st, h = written(data), History()
    erased(data, st, D0)
    erase_op(h, D0, "fail", 10)
    assert run(h, data, st)[0] == {"E3"}


def test_e3_is_quiet_when_an_info_attempt_may_have_applied_it(data):
    """An `info` is either outcome: a fail beside it says nothing about which attempt erased the document."""
    st, h = written(data), History()
    erased(data, st, D0)
    erase_op(h, D0, "info", 10)
    erase_op(h, D0, "fail", 20)
    assert run(h, data, st)[0] == set()


def test_info_that_committed_after_its_completion_is_applied(data):
    """No `ok`, but the source is erased: applied, so every record descending from the document is expected erased."""
    st, h = written(data), History()
    erased(data, st, D0)
    erase_op(h, D0, "info", 10)
    assert run(h, data, st)[0] == set()


# E4 -------------------------------------------------------------------------------------------------------------------

def test_e4_fires_on_a_read_invoked_after_the_ok(data):
    st, h = written(data), History()
    erase_op(h, D0, "ok", 10, erased(data, st, D0), took=5)   # completes at 15
    read_op(h, D0, 16, seen=[D0], f="explain")
    found, violations, _ = run(h, data, st)
    assert found == {"E4"} and violations[0].ops[1].f == "explain"


def test_e4_is_quiet_for_a_read_concurrent_with_the_erasure(data):
    st, h = written(data), History()
    erase_op(h, D0, "ok", 10, erased(data, st, D0), took=5)
    read_op(h, D0, 14, seen=[D0], took=10)   # invoked before the ok completed
    assert run(h, data, st)[0] == set()


def test_e4_is_quiet_after_an_info_erase(data):
    """No `ok` completion to be after: an `info` may have committed late."""
    st, h = written(data), History()
    erased(data, st, D0)
    erase_op(h, D0, "info", 10)
    read_op(h, D0, 100, seen=[D0])
    assert "E4" not in run(h, data, st)[0]


def test_e4_reads_a_uri_nested_in_explains_tree_after_erasure(data):
    """Fable's final read of e338495: explain's tree is one JSON string with each node's text between escaped quotes,
    so a plaintext URI there wasn't found by a JSON-literal match. The evidence walks the parsed body."""
    st, h = written(data), History()
    erase_op(h, D0, "ok", 10, erased(data, st, D0), took=5)
    tree = json.dumps({"id": "chunk0a", "tree": 'chunk chunk0a (split@1) verified\n└─ source src0 (put)  "doc://fault-1"'})
    seen = Evidence(data["docs"]).in_response(tree)
    assert seen == [D0]
    read_op(h, D0, 20, seen=seen, f="explain")
    assert run(h, data, st)[0] == {"E4"}


# E5 -------------------------------------------------------------------------------------------------------------------

def test_e5_fires_on_content_seen_after_a_get_saw_it_gone(data):
    """A failover to a replica that missed the erasure: gone, then back. (No `ok` erase in the history, so E4 can't.)"""
    st, h = written(data), History()
    erased(data, st, D0)
    erase_op(h, D0, "info", 1)
    read_op(h, D0, 10, gone=True)
    read_op(h, D0, 20, seen=[D0], f="search")
    assert run(h, data, st)[0] == {"E5"}


def test_e5_is_quiet_for_a_read_concurrent_with_the_gone_get(data):
    st, h = written(data), History()
    erased(data, st, D0)
    erase_op(h, D0, "info", 1)
    read_op(h, D0, 10, gone=True, took=10)
    read_op(h, D0, 15, seen=[D0])
    assert run(h, data, st)[0] == set()


# E6 -------------------------------------------------------------------------------------------------------------------

def test_e6_fires_on_two_listing_certificates(data):
    st, h = written(data), History()
    took = erased(data, st, D0)
    erase_op(h, D0, "ok", 10, took)
    erase_op(h, D0, "ok", 11, took[:1], process="eraser-1")
    found, violations, _ = run(h, data, st)
    assert found == {"E6"} and any("2 ok certificates list records" in v.detail for v in violations)
    assert any("listed by two certificates" in v.detail for v in violations)


def test_e6_twins_one_listing_one_empty_is_clean(data):
    st, h = written(data), History()
    erase_op(h, D0, "ok", 10, erased(data, st, D0))
    erase_op(h, D0, "ok", 11, [], process="eraser-1")
    assert run(h, data, st)[0] == set()


def test_e6_fires_on_an_erase_event_count_that_disagrees(data):
    st, h = written(data), History()
    erase_op(h, D0, "ok", 10, erased(data, st, D0))
    st["erase_events"]["h0"].append({"event": 8, "count": 3, "certificate": "cert-again"})
    found, violations, _ = run(h, data, st)
    assert found == {"E6"} and "2 erase events with records" in violations[0].detail


def test_e6_fires_on_an_applied_erasure_with_no_event(data):
    st, h = written(data), History()
    erase_op(h, D0, "ok", 10, erased(data, st, D0, event=False))
    assert run(h, data, st)[0] == {"E6"}


def test_e6_conservation_the_events_count_every_erased_record(data):
    """An erasure whose event undercounts (or a record erased by nothing that logged it): the totals disagree."""
    st, h = written(data), History()
    erase_op(h, D0, "ok", 10, erased(data, st, D0))
    st["erase_events"]["h0"][0]["count"] -= 1
    found, violations, _ = run(h, data, st)
    assert found == {"E6"} and any("the erase events count" in v.detail for v in violations)


def test_e6_conservation_the_certificates_list_no_more_than_was_erased(data):
    """An ok certificate listing records nothing erased (erase_ack_early's shape): more listed than erased."""
    st, h = written(data), History()
    erase_op(h, D0, "ok", 10, ["src0", "chunk0a", "chunk0b"])
    _, violations, _ = run(h, data, st)
    assert any(v.detail == "the ok certificates list 3 records; only 0 are erased" for v in violations)


def test_e6_fires_on_a_record_outside_the_scope(data):
    st, h = written(data), History()
    erase_op(h, D0, "ok", 10, [*erased(data, st, D0), "chunk1a"])
    found, violations, _ = run(h, data, st)
    assert "E6" in found and any("outside its scope" in v.detail for v in violations)


def test_e6_a_record_left_out_must_have_been_taken_by_another_erasure(data):
    """shared0 (docs 0 and 1) left out of doc 0's certificate: fine if doc 1's erasure took it, a violation if not."""
    st, h = written(data), History()
    took1 = erased(data, st, D1)
    took0 = erased(data, st, D0)
    assert "shared0" in took1 and "shared0" not in took0
    erase_op(h, D1, "ok", 10, took1)
    erase_op(h, D0, "ok", 20, took0)
    assert run(h, data, st)[0] == set()

    st, h = written(data), History()
    took0 = [r for r in erased(data, st, D0) if r != "shared0"]
    erase_op(h, D0, "ok", 10, took0)
    found, violations, _ = run(h, data, st)
    assert found == {"E6"} and "leaves out answer shared0" in violations[0].detail


# the run's tally and the report ---------------------------------------------------------------------------------------

def test_the_report_slice_carries_the_erase_attempts_and_nearby_faults(data):
    st, h = written(data), History()
    erase_op(h, D0, "info", 10)
    erase_op(h, D0, "ok", 2_000_000_000, erased(data, st, D0))
    h.fault("cut", at=1_500_000_000, sockets=4)
    h.fault("cut", at=9_000_000_000, sockets=4)
    read_op(h, D0, 2_100_000_000, seen=[D0])
    violations, tally = checker.check(h, data, st, lambda c: [])
    rep = report.build({"runner": "test"}, h, data, st, violations, tally)
    assert rep["violations_by_invariant"] == {"E4": 1}
    s = rep["violations"][0]["slice"]
    assert [o["type"] for o in s["ops"]] == ["info", "ok", "ok"]          # both attempts and the read
    assert [f["time"] for f in s["faults"]] == [1_500_000_000]            # within a second, not the later cut
    assert rep["info_erases"] == {"committed": 0, "rolled_back": 1, "unknown": 0}
    assert rep["reads_after_erase"] == 1


def test_info_outcomes_tells_committed_from_rolled_back(data):
    st, h = written(data), History()
    took = erased(data, st, D0)
    erase_op(h, D0, "info", 10)                  # committed: the retry finds nothing
    erase_op(h, D0, "ok", 100, [])
    erase_op(h, D1, "info", 10)                  # rolled back: the retry lists the records
    erase_op(h, D1, "ok", 100, [r for r in erased(data, st, D1)])
    assert took
    assert report.info_outcomes(h, st, data) == {"committed": 1, "rolled_back": 1, "unknown": 0}


# evidence ---------------------------------------------------------------------------------------------------------

def test_evidence_matches_uris_on_their_boundaries():
    docs = make_data(12)["docs"]
    ev = Evidence(docs)
    u1, u10 = workload.uri(0), workload.uri(9)
    assert (u1, u10) == ("doc://fault-1", "doc://fault-10")
    assert ev.in_text("see doc://fault-10 only") == {u10}
    assert ev.in_text("see doc://fault-1.") == {u1}           # a sentence's full stop isn't part of the URI
    assert ev.in_text("x doc://fault-1/page-2") == {u1}       # a path below it names it
    assert ev.in_text("mydoc://fault-1") == set()
    assert ev.in_text("doc://fault-1@v2") == set()
    assert ev.in_text("doc://fault-1.pdf") == set()
    assert ev.in_text('"doc://fault-1"') == {u1} and ev.in_text("(doc://fault-1)") == {u1}


def test_evidence_finds_tokens_and_subjects_at_any_depth():
    ev = Evidence(make_data(3)["docs"])
    body = {"results": [{"payload": "zq0001q passage 4"}, {"labels": {"subjects": ["person:fault-0002"]}}],
            "zq0000q": 1}
    assert ev.in_body(body) == {D0, D1, D2}
    assert ev.in_response("not json zq0002q") == [D2]
    assert ev.in_response(json.dumps({"subjects": ["sha256:abc"], "payload": ""})) == []


def test_evidence_the_old_json_literal_rule_missed_the_nested_uri():
    """The case the walk exists for, against the prototype's rule (`'"<uri>"' in text`)."""
    docs = make_data(3)["docs"]
    text = json.dumps({"tree": 'source s (put)  "doc://fault-1"'})
    assert f'"{D0}"' not in text
    assert Evidence(docs).in_response(text) == [D0]


# classification -----------------------------------------------------------------------------------------------------

def resp(status: int, body=None) -> httpx.Response:
    return httpx.Response(status, json=body if body is not None else {})


@pytest.mark.parametrize("r, write, want", [
    (resp(200), True, "ok"),
    (resp(422), True, "fail"),
    (resp(409, {"error": "CascadeContention"}), True, "fail"),
    (resp(504, {"error": "CascadeTimeout"}), True, "fail"),
    (resp(504, {"error": "GatewayTimeout"}), True, "info"),     # a gateway's 504 says nothing of the database
    (httpx.Response(504, text="<html>gateway</html>"), True, "info"),
    (resp(502), True, "info"),
    (resp(503, {"error": "Unavailable"}), True, "info"),        # may follow a commit (finding 2)
    (httpx.ConnectError("reset"), True, "info"),
    (httpx.ReadTimeout("slow"), True, "info"),
    (resp(200), False, "ok"),
    (resp(404), False, "ok"),                                   # a read's 404 is a result
    (resp(503), False, "fail"),
    (httpx.ConnectError("reset"), False, "fail"),
])
def test_classify(r, write, want):
    assert classify(r, write)[0] == want


def test_erase_result_keeps_the_pointer_when_there_is_one():
    body = {"records": [{"id": "a"}], "scope": {"uri": "u"}, "subject_certificate": {"x": 1}}
    assert erase_result(body) == {"certificate": {"records": [{"id": "a"}], "scope": {"uri": "u"}},
                                  "records": ["a"], "already_erased": None}
    pointer = {"event": 7, "certificate": "c", "erased_at": "t", "count": 3, "by_kind": {"chunk": 3}}
    assert erase_result({"records": [], "already_erased": pointer})["already_erased"] == pointer


def test_the_after_commit_pointer_must_name_the_erasure_that_happened():
    from datetime import datetime, timezone
    at = datetime(2026, 11, 2, 21, 0, 0, 123456, tzinfo=timezone.utc)
    events = [{"event": 7, "count": 59, "certificate": "c1", "by_kind": {"chunk": 50, "source": 1}, "at": at},
              {"event": 9, "count": 0, "certificate": "c2", "by_kind": {}, "at": at}]
    good = {"event": 7, "certificate": "c1", "count": 59, "erased_at": "2026-11-02T21:00:00.123456Z",
            "by_kind": {"chunk": 50, "source": 1}}
    assert commit_cut.pointer_problems(good, events) == []
    assert commit_cut.pointer_problems({**good, "event": "7"}, events) == []   # an ID as a string is the same ID
    assert len(commit_cut.pointer_problems({**good, "certificate": "c2", "count": 0}, events)) == 2
    assert [p.split()[0] for p in commit_cut.pointer_problems({**good, "by_kind": {"chunk": 50}}, events)] == ["by_kind"]
    assert [p.split()[0] for p in commit_cut.pointer_problems({**good, "erased_at": "2026-11-02T21:00:01Z"}, events)
            ] == ["erased_at"]
    assert commit_cut.pointer_problems({**good, "erased_at": None}, events)[0].startswith("erased_at")
    assert commit_cut.pointer_problems(good, events[1:]) == [
        "0 erase events counted records; the pointer needs exactly one to name"]


def test_the_after_commit_retry_must_carry_the_pointer():
    from datetime import datetime, timezone
    at = datetime(2026, 11, 2, 21, 0, 0, 123456, tzinfo=timezone.utc)
    events = [{"event": 7, "count": 59, "certificate": "c1", "by_kind": {"chunk": 50, "source": 1}, "at": at}]
    good = {"event": 7, "certificate": "c1", "count": 59, "erased_at": "2026-11-02T21:00:00.123456Z",
            "by_kind": {"chunk": 50, "source": 1}}
    required = "the retry answered an empty certificate; the already_erased pointer is required"
    assert commit_cut.already_problems({"records": [], "already_erased": good}, events) == []
    for empty in (None, {}):                                    # an empty certificate is a regression (M5-47, #187)
        assert commit_cut.already_problems({"records": [], "already_erased": empty}, events) == [required]
    both = commit_cut.already_problems({"records": ["a", "b"], "already_erased": None}, events)
    assert both == ["the retry listed 2 records, but the cut erasure should have committed", required]
    assert commit_cut.already_problems({"records": ["a"], "already_erased": good}, events) == [
        "the retry listed 1 records, but the cut erasure should have committed"]  # a pointer doesn't excuse records
    wrong = commit_cut.already_problems({"records": [], "already_erased": {**good, "event": 9, "count": 3}}, events)
    assert [p.split()[1] for p in wrong] == ["names", "counts"] and all(p.startswith("already_erased ") for p in wrong)


# the history -------------------------------------------------------------------------------------------------------

def test_history_round_trips_through_jsonl(tmp_path):
    h = History()
    a = h.invoke("eraser", "erase", {"doc": "doc://fault-1"}, at=1)
    h.fault("cut", at=2, sockets=3)
    h.complete(a, "info", None, "503", at=3)
    h.invoke("reader", "get", {"doc": "doc://fault-1", "id": "x"}, at=4)     # in flight at the end
    h.dump(tmp_path / "h.jsonl")
    lines = [json.loads(x) for x in (tmp_path / "h.jsonl").read_text().splitlines()]
    assert [e["type"] for e in lines] == ["invoke", "nemesis", "info", "invoke"]
    back = History.load(tmp_path / "h.jsonl")
    assert [(o.index, o.f, o.type, o.complete) for o in back.ops] == [(0, "erase", "info", 3), (1, "get", None, None)]
    assert back.faults == [{"time": 2, "kind": "cut", "sockets": 3}]
    assert [o.index for o in back.completed()] == [0]
    assert back.invoke("r", "get", {}).index == 2


def test_history_refuses_a_second_completion_or_an_unknown_type():
    h = History()
    op = h.invoke("p", "erase", {})
    with pytest.raises(ValueError):
        h.complete(op, "maybe")
    h.complete(op, "ok")
    with pytest.raises(ValueError):
        h.complete(op, "fail")


# the workload's bookkeeping -----------------------------------------------------------------------------------------

def test_every_core_table_is_classified():
    assert workload.unclassified_tables() == []
    assert workload.unclassified_tables(["records", "a_new_table"]) == ["a_new_table"]
    assert set(workload.ABSENT) <= set(workload.PER_RECORD)


def test_uris_collide_by_default_and_tokens_do_not():
    assert workload.uri(0) == "doc://fault-1" and workload.uri(0, colliding=False) == "doc://fault-0000"
    toks = [workload.token(d) for d in range(40)]
    assert not any(a != b and a in b for a in toks for b in toks)


def test_next_read_is_seeded_and_biased_to_recent_documents():
    import random
    wl = workload.ErasureWorkload(5, 3)
    wl.data = make_data(5)
    assert wl.next_read(random.Random(3), [D1]) == wl.next_read(random.Random(3), [D1])
    rng = random.Random(4)
    picks = [wl.next_read(rng, [D1])["doc"] for _ in range(1000)]
    assert 0.65 < picks.count(D1) / 1000 < 0.85    # 70% recent, plus its share of the uniform rest
    gets = [s for s in (wl.next_read(rng, []) for _ in range(300)) if s["f"] == "get"]
    assert gets and all(s["own"] == (s["rid"] in wl.data["docs"][s["doc"]]["own"]) for s in gets)


# the nemesis and the proxy ------------------------------------------------------------------------------------------

def test_the_schedule_is_fixed_by_its_seed():
    a, b = schedule(11, 10, 0.3, 1.2), schedule(11, 10, 0.3, 1.2)
    assert a == b and a != schedule(12, 10, 0.3, 1.2)
    gaps = [y[0] - x[0] for x, y in zip(a, a[1:])]
    assert all(0.3 <= g <= 1.2 + 1e-6 for g in gaps) and a[-1][0] < 10
    with pytest.raises(ValueError):
        schedule(1, 10, 0, 1)


def test_a_schedules_lulls_are_longer_than_an_erasure_and_leave_a_plan_without_them_as_it_was():
    """The profiles' lulls (`nightly.LULL`): every tenth gap drawn from the lull's range, the rest from the gaps'; with
    no lull the seed's plan is unchanged (each run's replay stays valid)."""
    plain, lulled = schedule(7, 120, 0.05, 0.4), schedule(7, 120, 0.05, 0.4, lull=(10, 1.5, 3.0))
    assert plain == schedule(7, 120, 0.05, 0.4, lull=None)
    cuts = [t for t, k in lulled if k == "cut"]
    marks = [t for t, k in lulled if k == "lull"]
    after = {t: next(c for c in cuts if c > t) for t in marks}   # each lull from its mark to the next cut
    assert all(1.5 - 1e-6 <= after[t] - t <= 3.0 + 1e-6 for t in marks) and set(marks) <= {0.0, *cuts}
    gaps = [y - x for x, y in zip(cuts, cuts[1:])]
    assert sum(g > 0.4 + 1e-6 for g in gaps) == len(marks)
    before = [sum(k == "cut" for _, k in lulled[:i]) for i, (_, k) in enumerate(lulled) if k == "lull"]
    assert before[:3] == [9, 19, 29]   # every tenth gap, the first after the ninth cut
    with pytest.raises(ValueError):
        schedule(1, 10, 0.05, 0.4, lull=(10, 3.0, 1.5))


def test_the_cut_phase_erases_are_the_oks_between_the_first_fault_and_the_heal():
    """`report.cut_phase_erases`: an `ok` erase answered before any cut, or after the heal (a settling erase), isn't
    one that committed under the cuts; a twin's `ok` that listed nothing counts as an `ok`, not as one with records."""
    h = History()

    def erase(at_invoke, at_complete, records, process="eraser-0"):
        h.complete(h.invoke(process, "erase", {"doc": "doc://fault-1"}, at=at_invoke), "ok",
                   {"records": records}, at=at_complete)
    erase(0, 5, ["r1"])                        # before the first cut
    h.fault("cut", at=10)
    erase(11, 20, ["r2"])                      # under the cuts
    erase(12, 21, [])                          # its twin: found it erased
    h.fault("cut", at=30)
    h.fault("heal", at=40)
    erase(41, 50, ["r3"], process="settler")   # settling, after the heal
    assert report.cut_phase_erases(h) == {"ok": 2, "with_records": 1}
    assert report.cut_phase_erases(History()) == {"ok": 0, "with_records": 0}


@pytest.fixture
def echo():
    """A local TCP server echoing each read back."""
    srv = socket.create_server(("127.0.0.1", 0))

    def serve():
        while True:
            try:
                c, _ = srv.accept()
            except OSError:
                return

            def pump(c=c):
                try:
                    while data := c.recv(65536):
                        c.sendall(data)
                except OSError:
                    pass
            threading.Thread(target=pump, daemon=True, name="echo-pump").start()
    threading.Thread(target=serve, daemon=True, name="echo-accept").start()
    yield srv.getsockname()
    try:
        srv.shutdown(socket.SHUT_RDWR)  # Linux: a close alone leaves the accept blocked (CutProxy._kill says why)
    except OSError:
        pass
    srv.close()


def roundtrip(port: int, msg: bytes, timeout: float = 2.0) -> bytes:
    with socket.create_connection(("127.0.0.1", port), timeout=timeout) as s:
        s.sendall(msg)
        return s.recv(100)


def proxy_threads(prefix: str = "proxy-") -> list[str]:
    """The proxy's threads still alive, after a moment for them to see their sockets go."""
    deadline = time.time() + 2
    while (left := [t.name for t in threading.enumerate() if t.name.startswith(prefix)]) and time.time() < deadline:
        time.sleep(0.02)
    return left


def test_the_proxy_forwards_and_cut_resets_live_connections(echo):
    with CutProxy(0, echo) as p:
        assert roundtrip(p.port, b"hello") == b"hello"
        s = socket.create_connection(("127.0.0.1", p.port), timeout=2)
        s.sendall(b"x")
        assert s.recv(10) == b"x"
        assert p.cut() >= 2
        # The reset arrives now, not as the client's own timeout: on Linux a close from another thread doesn't wake
        # the pump's recv, so the cut sent nothing and this recv waited out its 2 s (CI passed it as an OSError).
        # And it is a reset, not a clean close: a pump's own close used to win the race about half the time.
        try:
            got = s.recv(10)
        except TimeoutError:
            pytest.fail("the cut reached nothing: the client waited out its timeout")
        except ConnectionResetError:
            got = None
        assert got is None, f"the cut delivered {got!r}, not a reset"
        s.close()
        assert roundtrip(p.port, b"again") == b"again"   # new connections are accepted after a cut


def test_every_cut_is_a_reset(echo):
    """Each of 200 cuts reaches its client as a reset (the nemesis's cut is a network blip, never a clean close). The
    cut owns every close it makes: before, the pump the first close woke closed the other socket without linger, so
    about half the cuts were a FIN (681 of 1200 on macOS)."""
    seen = {"reset": 0, "eof": 0, "data": 0, "timeout": 0}
    with CutProxy(0, echo) as p:
        for _ in range(200):
            s = socket.create_connection(("127.0.0.1", p.port), timeout=2)
            s.sendall(b"x")
            assert s.recv(10) == b"x"
            p.cut()
            try:
                seen["eof" if s.recv(10) == b"" else "data"] += 1
            except ConnectionResetError:
                seen["reset"] += 1
            except TimeoutError:
                seen["timeout"] += 1
            s.close()
    assert seen == {"reset": 200, "eof": 0, "data": 0, "timeout": 0}


class PartitionMet(threading.Event):
    """The proxy's partition flag, which also says when a pump has found it set (so is parked on it, data in hand)."""

    def __init__(self):
        super().__init__()
        self.met = threading.Event()

    def is_set(self) -> bool:
        on = super().is_set()
        if on:
            self.met.set()
        return on


def test_a_cut_keeps_its_descriptor_numbers_until_the_pumps_have_returned(echo):
    """A cut ends its connections at once but doesn't free their descriptor numbers under a pump that is still
    running: the kernel gives the lowest free number to the next socket, and CPython's `recv` reads its socket's
    number after releasing the GIL, so a pump preempted just there read the next connection's bytes and dropped them
    (`test_every_cut_is_a_reset` timed out waiting for its echo, once in CI). Here a partition parks a pump with the
    client's message in hand, so the pair's pumps can't both have returned when the cut runs."""
    with CutProxy(0, echo) as p:
        s = socket.create_connection(("127.0.0.1", p.port), timeout=2)
        s.sendall(b"x")
        assert s.recv(10) == b"x"
        p.partitioned = flag = PartitionMet()
        p.partition(True)
        s.sendall(b"held")                      # its pump takes this and waits out the partition
        assert flag.met.wait(10), "no pump met the partition"   # not a sleep: a slow runner's pump may take longer
        with p.lock:
            cut = {x.fileno() for x in p.live}
        assert len(cut) == 2 and p.cut() == 2
        with pytest.raises(ConnectionResetError):   # the cut itself doesn't wait for the pump
            s.recv(10)
        fresh = [socket.socket() for _ in range(8)]
        try:
            assert not cut & {x.fileno() for x in fresh}, "a cut socket's number went to a new socket under its pump"
        finally:
            for x in fresh:
                x.close()
        p.partition(False)
        assert proxy_threads("proxy-pump") == []    # the pumps have returned, and with them the numbers:
        fresh = [socket.socket() for _ in range(8)]
        try:
            assert cut <= {x.fileno() for x in fresh}, "the cut sockets' numbers were never freed"
        finally:
            for x in fresh:
                x.close()
        s.close()
        assert roundtrip(p.port, b"again") == b"again"


def test_the_proxy_leaves_no_thread_or_socket_behind(echo):
    """Closing the proxy wakes its accept and every pump (Linux keeps a socket closed under a blocked accept or recv
    open, and the thread parked, until the process exits); a client's close reaches the upstream as a close."""
    with CutProxy(0, echo) as p:
        for _ in range(3):
            assert roundtrip(p.port, b"ping") == b"ping"
        s = socket.create_connection(("127.0.0.1", p.port), timeout=2)
        s.sendall(b"x")
        assert s.recv(10) == b"x"
    s.settimeout(2)
    try:
        assert s.recv(10) == b""
    except ConnectionResetError:
        pass
    s.close()
    assert proxy_threads() == []


def test_the_armed_cut_forwards_the_message_then_resets_that_connection(echo):
    with CutProxy(0, echo) as p:
        h = History()
        nem = LocalNemesis(p, h)
        nem.start("arm", pattern=b"COMMIT")
        assert roundtrip(p.port, b"SELECT 1") == b"SELECT 1"   # not the pattern: untouched
        assert not p.fired.is_set()
        s = socket.create_connection(("127.0.0.1", p.port), timeout=2)
        s.sendall(b"COMMIT")
        assert p.fired.wait(2) and not p.armed
        with pytest.raises(OSError):
            if not s.recv(10):          # the echo of COMMIT never comes back: reset (or closed) instead
                raise ConnectionResetError
        s.close()
        assert roundtrip(p.port, b"COMMIT") == b"COMMIT"       # one shot
        assert [f["kind"] for f in h.faults] == ["arm"]


def test_the_armed_cut_is_fired_before_its_client_sees_the_reset(echo):
    """`commit_cut` reads `fired` as soon as the API answers, and the API answers as soon as its connection resets, so
    `fired` must be set before the reset goes out (#200's CI: after-commit's erase answered 503, `fired` still unset)."""
    late = 0
    with CutProxy(0, echo) as p:
        for _ in range(200):
            p.arm(b"COMMIT")
            s = socket.create_connection(("127.0.0.1", p.port), timeout=2)
            s.sendall(b"COMMIT")
            with pytest.raises(ConnectionResetError):
                s.recv(10)
            late += not p.fired.is_set()
            p.fired.wait(2)
            s.close()
    assert late == 0, f"{late} of 200 resets reached the client before `fired` was set"


def test_partition_holds_traffic_until_heal(echo):
    with CutProxy(0, echo) as p:
        h = History()
        nem = LocalNemesis(p, h)
        s = socket.create_connection(("127.0.0.1", p.port), timeout=0.3)
        nem.start("partition")
        s.sendall(b"held")
        with pytest.raises(socket.timeout):
            s.recv(10)
        nem.heal()
        s.settimeout(2)
        assert s.recv(10) == b"held"
        s.close()
        assert [f["kind"] for f in h.faults] == ["partition", "heal"] and h.faults[1]["healed"] == ["partition"]
        with pytest.raises(ValueError):
            nem.start("failover")


def test_a_closed_proxy_frees_its_port_for_the_next_case(echo):
    """Every case binds the same proxy port (CI's RECEIPTDB_FAULT_PORT_BASE + 3), so close() must release it at once.
    On Linux a listener closed while its accept thread is blocked stays bound until that accept returns; the next case
    then failed with EADDRINUSE (#200's first CI run, every case after the first)."""
    p = CutProxy(0, echo)
    port = p.port
    assert roundtrip(port, b"hi") == b"hi"
    p.close()
    with pytest.raises(ConnectionRefusedError):         # nothing listens on it any more
        socket.create_connection(("127.0.0.1", port), timeout=2).close()
    with CutProxy(port, echo) as again:                 # the next case's proxy, on the same port
        assert roundtrip(again.port, b"again") == b"again"


# the plants' guard --------------------------------------------------------------------------------------------------

def plant_python(plant: str | None, code: str) -> subprocess.CompletedProcess:
    env = {k: v for k, v in os.environ.items() if k != "RECEIPTDB_FAULTS_PLANT"}
    env["PYTHONPATH"] = os.pathsep.join([str(PLANTS), str(ROOT)])
    if plant is not None:
        env["RECEIPTDB_FAULTS_PLANT"] = plant
    return subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, timeout=120)


def test_an_unknown_plant_is_refused_at_start():
    r = plant_python("erase_vectors_frist", "print('ran')")
    assert r.returncode != 0 and "not a plant" in r.stderr and "ran" not in r.stdout


def test_the_plants_directory_alone_plants_nothing():
    code = ("from receiptdb import ledger; import sitecustomize; "
            "print(ledger.Ledger.erase.__module__, ledger.Ledger._erase_apply.__module__)")
    r = plant_python(None, code)
    assert r.returncode == 0, r.stderr
    assert r.stdout.split() == ["receiptdb.ledger", "receiptdb.ledger"]


def test_a_named_plant_patches_the_product_in_that_process_only():
    r = plant_python("erase_ack_early", "from receiptdb import ledger; print(ledger.Ledger.erase.__module__)")
    assert r.returncode == 0, r.stderr
    assert r.stdout.strip() == "sitecustomize"
    from receiptdb import ledger
    assert ledger.Ledger.erase.__module__ == "receiptdb.ledger"   # this process: untouched


def test_the_harness_knows_the_plants_and_refuses_an_unknown_one():
    assert server.known_plants() == ("erase_vectors_first", "erase_keeps_vector_store", "erase_keeps_meta",
                                     "erase_ack_early", "fail_after_commit", "stale_cache", "retract_skips_memory",
                                     "relabel_two_txns")
    assert {c.plant for c in commit_cut.CASES.values() if c.plant} == set(server.known_plants())
    cfg = server.ServerConfig(pg="h:1", proxy_port=2, api_port=3, pooler="session", schema="s", plant="nope")
    with pytest.raises(SystemExit, match="not a plant"):
        cfg.env()


def test_the_server_environment_has_none_of_the_callers_settings(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_SCAN", "pii")
    cfg = server.ServerConfig(pg="h:1", proxy_port=2, api_port=3, pooler="session", schema="s")
    env = cfg.env()
    assert "RECEIPTDB_SCAN" not in env and "RECEIPTDB_FAULTS_PLANT" not in env
    assert str(PLANTS) not in env["PYTHONPATH"]
    assert env["RECEIPTDB_DSN"].endswith("@127.0.0.1:2/receipt") and env["RECEIPTDB_POOLER"] == "session"
    planted = server.ServerConfig(pg="h:1", proxy_port=2, api_port=3, pooler="session", schema="s",
                                  plant="stale_cache").env()
    assert planted["RECEIPTDB_FAULTS_PLANT"] == "stale_cache" and planted["PYTHONPATH"].startswith(str(PLANTS))


def test_the_server_hashes_with_the_harness_s_subject_secrets(monkeypatch):
    """The harness's own ledgers hash with Hasher.from_env() here; the server must have the same secrets (and only
    those of the caller's RECEIPTDB_* settings), or every keyed URI hash differs and E6 fires falsely."""
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET", "s" * 32)
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET_PREVIOUS", "p" * 32)
    monkeypatch.setenv("RECEIPTDB_SCAN", "pii")
    env = server.ServerConfig(pg="h:1", proxy_port=2, api_port=3, pooler="session", schema="s").env()
    assert env["RECEIPTDB_SUBJECT_SECRET"] == os.environ["RECEIPTDB_SUBJECT_SECRET"]
    assert env["RECEIPTDB_SUBJECT_SECRET_PREVIOUS"] == os.environ["RECEIPTDB_SUBJECT_SECRET_PREVIOUS"]
    assert "RECEIPTDB_SCAN" not in env
    from receiptdb.hashing import Hasher
    here = Hasher.from_env()
    with monkeypatch.context() as m:   # the server's environment, as its process would read it
        for k in [k for k in os.environ if k.startswith("RECEIPTDB_")]:
            m.delenv(k)
        for k, v in env.items():
            if k.startswith("RECEIPTDB_"):
                m.setenv(k, v)
        there = Hasher.from_env()
    assert there.layers == here.layers == 2 and there.keyed("doc://fault-1") == here.keyed("doc://fault-1")


# A stand-in for `receipt serve --workers 2`: answers /ready at once, as the first worker would, and logs uvicorn's
# startup line for its first worker at once and for its second only after a second.
FAKE_SERVE = """
import http.server, sys, threading, time
class H(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200); self.end_headers()
    def log_message(self, *a): pass
srv = http.server.HTTPServer(("127.0.0.1", int(sys.argv[1])), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()
print("INFO uvicorn.error [-] Application startup complete.", flush=True)
time.sleep(1.0)
print("INFO uvicorn.error [-] Application startup complete.", flush=True)
time.sleep(60)
"""


def test_the_server_is_started_only_once_every_worker_is(tmp_path, monkeypatch):
    """`Server.start` returns once every worker has finished its startup, not at the first `/ready`: a case arms its
    cut right after, and a worker still starting sent its startup `COMMIT` through the proxy and took the cut meant
    for the case's operation (#200's CI: the operation answered ok, that worker failed to start)."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    cfg = server.ServerConfig(pg="h:1", proxy_port=2, api_port=port, pooler="session", schema="s", workers=2)
    srv = server.Server(cfg, tmp_path / "server.log")
    monkeypatch.setattr(srv, "command", lambda: [sys.executable, "-c", FAKE_SERVE, str(port)])
    t0 = time.monotonic()
    srv.start(ready_within=20)
    try:
        assert time.monotonic() - t0 >= 1.0, "start() returned while the second worker was still starting"
        assert (tmp_path / "server.log").read_text().count("Application startup complete") == 2
    finally:
        srv.stop()


def test_a_worker_that_fails_to_start_fails_the_server_start(tmp_path, monkeypatch):
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    cfg = server.ServerConfig(pg="h:1", proxy_port=2, api_port=port, pooler="session", schema="s", workers=2)
    srv = server.Server(cfg, tmp_path / "server.log")
    script = FAKE_SERVE.replace('time.sleep(1.0)\nprint("INFO uvicorn.error [-] Application startup complete."',
                                'time.sleep(0.5)\nprint("ERROR uvicorn.error [-] Application startup failed. Exiting."')
    assert "startup failed" in script
    monkeypatch.setattr(srv, "command", lambda: [sys.executable, "-c", script, str(port)])
    with pytest.raises(SystemExit, match="failed to start"):
        srv.start(ready_within=20)
    assert srv.proc.poll() is not None


def test_record_check_takes_a_keyed_hash_as_hashed(data):
    """Under a subject secret the stored hashes are keyed (not `sha256:`): an erased record is still clean."""
    from receiptdb.hashing import Hasher
    keyed = Hasher((b"k" * 32,)).keyed("doc://fault-1")
    assert not keyed.startswith("sha256:") and Hasher.is_hashed(keyed)
    st, h = written(data), History()
    erase_op(h, D0, "ok", 10, erased(data, st, D0))
    st["records"]["src0"]["uri"] = st["put_uri"]["src0"] = keyed
    st["records"]["chunk0a"].update(origins=[keyed], subjects=[keyed])
    assert run(h, data, st)[0] == set()


def test_every_case_names_its_expected_outcome():
    for name, c in commit_cut.CASES.items():
        assert c.first in ("ok", "fail", "info"), name
        assert (c.retry is not None) <= (c.first == "info"), name
        assert set(c.expected) <= set(checker.INVARIANTS) | set(lifecycle.INVARIANTS), name
        assert bool(c.plant) == bool(c.expected), name   # a plant breaks something; a clean case breaks nothing
        assert c.op == "erase" or c.op in lifecycle.OPS, name


def test_every_lifecycle_operation_has_both_cuts_and_the_commit_cut_is_the_whole_message():
    """Piece 7's RC1 gate: each lifecycle operation cut mid-transaction and after COMMIT (erase's are `before-commit` and
    `after-commit`); the after-commit pattern is the simple-query message, so `ON COMMIT DELETE ROWS` doesn't match."""
    for op in lifecycle.OPS:
        assert commit_cut.CASES[f"{op}-before-commit"].arm == lifecycle.MID
        assert commit_cut.CASES[f"{op}-after-commit"].arm == commit_cut.COMMIT
    assert commit_cut.COMMIT == b"Q" + (4 + len(b"COMMIT\0")).to_bytes(4, "big") + b"COMMIT\0"
    assert commit_cut.COMMIT not in b"Q\x00\x00\x00\x40CREATE TEMP TABLE t (id text) ON COMMIT DELETE ROWS\x00"


# the lifecycle cases' check (piece 7: R2 to R5 on one operation's final state) -----------------------------------------

def lc_data(op: str) -> dict:
    """make_data's three documents with a lifecycle case's extras: the target (doc 0), its scope, the states at setup."""
    data = make_data()
    u = D0
    data.update(target=u, op=op, scope=sorted(r for r, i in data["records"].items() if u in i["A"]))
    held = op == "release"
    data["before"] = {r: {"status": "quarantined" if held and r in data["scope"] else "active",
                          "license": "internal"} for r in data["records"]}
    if op == "supersede":
        data["current"] = "src0v2"
        data["before"]["src0v2"] = {"status": "active", "license": "internal"}
    return data


def lc_state(data: dict, applied: bool, events: int | None = None) -> dict:
    """The final state the product leaves: the operation applied to the whole scope, or not at all."""
    op, scope = data["op"], set(data["scope"])
    st = written(data)
    st["status"] = {r: b["status"] for r, b in data["before"].items()}
    st["license"] = {r: b["license"] for r, b in data["before"].items()}
    st["history"], st["side"], st["op_events"], st["links"] = {}, {t: [] for t in lifecycle.SIDE_KEYS}, [], set()
    if applied:
        for r in scope:
            if op == "relabel":
                st["license"][r] = lifecycle.NEW_LICENSE
            else:
                st["status"][r] = lifecycle.OPS[op].status
                st["history"][r] = 1
        count = len(scope) - (op == "relabel")
        st["op_events"] = [{"event": i, "count": count} for i in range(events or 1)]
        if op == "supersede":
            st["links"] = {(data["docs"][D0]["source"], "src0v2")}
            st["side"]["supersessions"] = [data["docs"][D0]["source"]]
    return st


def lc_op(h: History, op: str, type_: str, at: int, records=(), took: int = 1):
    o = h.invoke("operator", op, {"doc": D0}, at=at)
    result = {"committed": True, "count": len(records), "records": list(records)} if type_ == "ok" else None
    return h.complete(o, type_, result, at=at + took)


def lc_get(h: History, at: int, status=None, license=None, f="get", seen=()):
    o = h.invoke("reader", f, {"doc": D0, "id": "chunk0a"}, at=at)
    return h.complete(o, "ok", {"docs": list(seen), "status": status, "license": license}, at=at + 1)


def lc_run(op, h, data, st):
    violations, tally = lifecycle.check(op, h, data, st)
    return {v.invariant for v in violations}, violations, tally


@pytest.mark.parametrize("op", list(lifecycle.OPS))
def test_a_lifecycle_operation_applied_whole_is_clean(op):
    data = lc_data(op)
    st, h = lc_state(data, applied=True), History()
    lc_op(h, op, "info", 10)
    lc_op(h, op, "ok", 20, data["scope"])
    lc_get(h, 30, status=lifecycle.OPS[op].status, license=lifecycle.NEW_LICENSE if op == "relabel" else "internal")
    found, _, tally = lc_run(op, h, data, st)
    assert found == set() and tally["outcome"] == "applied" and tally["changed"] == len(data["scope"])


@pytest.mark.parametrize("op", list(lifecycle.OPS))
def test_a_lifecycle_operation_rolled_back_is_clean(op):
    data = lc_data(op)
    h = History()
    lc_op(h, op, "info", 10)
    found, _, tally = lc_run(op, h, data, lc_state(data, applied=False))
    assert found == set() and tally["outcome"] == "untouched"


@pytest.mark.parametrize("op", list(lifecycle.OPS))
def test_r2_fires_on_a_partial_operation(op):
    """One record two documents share left behind: the half-applied shape `relabel_two_txns` would leave."""
    data = lc_data(op)
    st, h = lc_state(data, applied=True), History()
    st["status" if op != "relabel" else "license"]["shared0"] = data["before"]["shared0"][
        "status" if op != "relabel" else "license"]
    st["history"].pop("shared0", None)
    found, v, tally = lc_run(op, h, data, st)
    assert "R2" in found and tally["outcome"] == "partial"
    assert any("shared0" in x.detail for x in v)


@pytest.mark.parametrize("damage, why", [
    (lambda st: st["records"]["chunk0a"].update(payload=""), "payload changed"),
    (lambda st: st["vectors"].discard("chunk0a"), "vector missing"),
    (lambda st: st["history"].update(chunk0a=2), "status_history has 2"),
    (lambda st: st["op_events"].append({"event": 9, "count": 4}), "events count records"),
    (lambda st: st["op_events"].__setitem__(0, {"event": 1, "count": 1}), "the scope has"),
    (lambda st: st["side"]["supersessions"].append("chunk1a"), "supersessions has 1"),  # not a retraction's
])
def test_r2_fires_on_each_thing_an_applied_retract_must_not_leave(damage, why):
    data = lc_data("retract")
    st = lc_state(data, applied=True)
    st["side"]["rederive_queue"] = []
    damage(st)
    found, v, _ = lc_run("retract", History(), data, st)
    assert found == {"R2"} and any(why in x.detail for x in v), [x.detail for x in v]


def test_r2_fires_on_a_rolled_back_operation_that_left_side_rows_or_an_event():
    data = lc_data("supersede")
    st = lc_state(data, applied=False)
    st["side"]["supersessions"] = ["src0"]
    st["op_events"] = [{"event": 1, "count": 3}]
    found, v, _ = lc_run("supersede", History(), data, st)
    details = " | ".join(x.detail for x in v)
    assert found == {"R2"} and "events count records, applied=False" in details and "supersessions has 1" in details


def test_r2_supersede_keeps_the_current_version_and_links_it():
    data = lc_data("supersede")
    st = lc_state(data, applied=True)
    st["status"]["src0v2"] = "superseded"
    st["links"] = set()
    found, v, _ = lc_run("supersede", History(), data, st)
    assert found == {"R2"} and {"kept version", "links"} <= {w for x in v for w in ("kept version", "links")
                                                             if w in x.detail}


def test_r2_relabel_may_log_an_event_per_committed_call():
    data = lc_data("relabel")
    assert lc_run("relabel", History(), data, lc_state(data, applied=True, events=2))[0] == set()


def test_r3_fires_on_an_ok_that_did_not_apply_and_on_a_wrong_impact():
    data = lc_data("quarantine")
    h = History()
    lc_op(h, "quarantine", "ok", 10, data["scope"])
    assert lc_run("quarantine", h, data, lc_state(data, applied=False))[0] == {"R3"}
    h = History()
    lc_op(h, "quarantine", "ok", 10, data["scope"][:-1])
    found, v, _ = lc_run("quarantine", h, data, lc_state(data, applied=True))
    assert found == {"R3"} and "1 of the scope's" in v[0].detail


def test_r3_fires_on_two_impacts_listing_records_except_for_relabel():
    for op, want in (("retract", {"R3"}), ("relabel", set())):
        data = lc_data(op)
        h = History()
        lc_op(h, op, "ok", 10, data["scope"])
        lc_op(h, op, "ok", 20, data["scope"])
        assert lc_run(op, h, data, lc_state(data, applied=True, events=2 if op == "relabel" else 1))[0] == want, op


def test_r3_fires_on_a_relabel_retry_that_listed_nothing():
    data = lc_data("relabel")
    h = History()
    lc_op(h, "relabel", "ok", 10, data["scope"])
    lc_op(h, "relabel", "ok", 20, [])
    assert lc_run("relabel", h, data, lc_state(data, applied=True))[0] == {"R3"}


def test_r4_fires_on_a_definite_failure_that_applied():
    data = lc_data("release")
    h = History()
    lc_op(h, "release", "fail", 10)
    assert lc_run("release", h, data, lc_state(data, applied=True))[0] == {"R4"}


@pytest.mark.parametrize("op", list(lifecycle.OPS))
def test_r5_fires_on_a_get_after_the_ok_that_saw_the_old_state(op):
    data = lc_data(op)
    h = History()
    lc_op(h, op, "ok", 10, data["scope"])
    old = data["before"]["chunk0a"]
    lc_get(h, 5, status=old["status"], license=old["license"])  # concurrent with the operation: allowed
    assert lc_run(op, h, data, lc_state(data, applied=True))[0] == set()
    lc_get(h, 20, status=old["status"], license=old["license"])
    assert lc_run(op, h, data, lc_state(data, applied=True))[0] == {"R5"}


def test_r5_fires_on_a_search_returning_a_withdrawn_document_only_for_a_withdrawal():
    for op, want in (("retract", {"R5"}), ("quarantine", {"R5"}), ("supersede", {"R5"}), ("release", set())):
        data = lc_data(op)
        h = History()
        lc_op(h, op, "ok", 10, data["scope"])
        lc_get(h, 20, f="keyword", seen=[D0])
        assert lc_run(op, h, data, lc_state(data, applied=True))[0] == want, op


# the pool-wait watcher ------------------------------------------------------------------------------------------------

def test_pool_wait_streaks_join_waits_within_the_gap():
    from bench.faults.poolwatch import streaks
    assert streaks([]) == []
    # three every 10 s for 30 s (the seed-11 shape), then one alone a minute later
    times = [0, 1, 3, 10, 11, 13, 20, 21, 23, 30, 31, 33, 95]
    assert streaks(times) == [(12, 33.0), (1, 0.0)]


def test_the_pool_watch_samples_each_wait_from_this_runs_lines_only(tmp_path):
    from bench.faults.poolwatch import PoolWatch
    log = tmp_path / "server.log"
    log.write_text("WARNING database unavailable: couldn't get a connection after 10.00 sec (an earlier run)\n")
    w = PoolWatch(log, tmp_path / "pool-waits.jsonl", "postgresql://x:y@127.0.0.1:1/none",
                  "127.0.0.1:1").start()
    with open(log, "a") as f:
        f.write("INFO a request\nWARNING [r] database unavailable: couldn't get a connection after 10.00 sec\n")
    deadline = time.time() + 20
    while w.samples < 1 and time.time() < deadline:
        time.sleep(0.1)
    w.stop()
    samples = [json.loads(x) for x in (tmp_path / "pool-waits.jsonl").read_text().splitlines()]
    assert len(samples) == 1 and "[r]" in samples[0]["line"]
    assert "error" in samples[0]["pgbouncer"] and "error" in samples[0]["postgres"]   # recorded, not fatal
    assert w.summary() == {"count": 1, "samples": 1, "longest_streak": {"waits": 1, "seconds": 0.0}}


# the randomized run's phases (erasure_cut.Run) -----------------------------------------------------------------------

class _Op:
    def __init__(self, type_):
        self.type = type_


class _FakeRun:
    """What `erasure_cut.Run` drives, with no server: every erase answers `info` while the nemesis is cutting (a runner
    whose erase outlasts every gap) and `ok` once it has healed; one document's erase is a definite `fail`."""

    def __init__(self, docs):
        self.docs, self.healed, self.calls, self.events = docs, threading.Event(), [], []
        self.settle_infos, self.settle_info_once, self.settle_seconds = False, set(), 0.005
        hx = self
        self.opts = type("O", (), {"timeout": 2.0})()

        class Nemesis:
            def start(self, kind, **args):
                pass

            def heal(self):
                hx.healed.set()
        self.nemesis = Nemesis()

    def mark_calm(self):
        self.events.append("calm")

    def snapshot(self):
        self.events.append("snapshot")
        return {"calls": len(self.calls)}

    def client(self, timeout=None):
        hx = self

        class C:
            def __enter__(self):
                return self

            def __exit__(self, *exc):
                return False

            def erase(self, name, uri):
                t = "fail" if uri == hx.docs[0] else ("ok" if hx.healed.is_set() else "info")
                if t == "ok" and name == "settler" and uri not in hx.settle_info_once:
                    hx.settle_info_once.add(uri)   # a settling erase answered `info` once (the readers' load)
                    t = "info" if hx.settle_infos else t
                hx.calls.append((name, uri, t))
                time.sleep(hx.settle_seconds if name == "settler" else 0.005)
                return _Op(t)

            def read(self, *a, **k):
                time.sleep(0.01)
        return C()


def test_the_randomized_run_settles_every_document_after_the_faults(monkeypatch):
    """With every erase cut, the run still ends with each document erased: after the faults the nemesis heals and each
    document no erase answered (`ok`, or a definite `fail`, never retried) is erased once more, uncut (#200's first
    fault-histories job: 24 erases, every one cut, so the short run's check had no erasure to check)."""
    from bench.faults import erasure_cut
    docs = [f"doc://fault-{i}" for i in range(6)]
    hx = _FakeRun(docs)
    wl = type("W", (), {"data": {"docs": {u: {} for u in docs}},
                        "erase_order": lambda self, rng: list(docs),
                        "next_read": lambda self, rng, recent: {"f": "get", "doc": docs[1]}})()
    monkeypatch.setattr(erasure_cut, "schedule", lambda seed, duration, lo, hi, **kw: [(0.0, "cut")])
    run = erasure_cut.Run(hx, wl, __import__("random").Random(0), 0.0, 1)
    run.go(1.0, 0.3, 1.2)
    cut = [c for c in hx.calls if c[0] != "settler"]
    settled = [c for c in hx.calls if c[0] == "settler"]
    assert {u for _, u, t in cut if t == "info"} == set(docs[1:])          # every erase under cuts was cut
    assert [(u, t) for _, u, t in settled] == [(u, "ok") for u in docs[1:]]  # each settled once, uncut; the fail not


def test_a_settling_erase_answered_info_is_retried_until_the_document_is_settled(monkeypatch):
    """A settling erase that answers `info` (on CI's runner an uncut erase under the readers took up to 4.2 s, and a
    20 s budget left 3 of 10 documents intact: main's run 41694542173) is retried until the document is settled,
    within a cap of a request timeout a document, not the run's `--duration`."""
    from bench.faults import erasure_cut
    docs = [f"doc://fault-{i}" for i in range(4)]
    hx = _FakeRun(docs)
    hx.settle_infos, hx.settle_seconds = True, 0.05   # each settling erase outlasts the run's whole --duration
    wl = type("W", (), {"data": {"docs": {u: {} for u in docs}},
                        "erase_order": lambda self, rng: list(docs),
                        "next_read": lambda self, rng, recent: {"f": "get", "doc": docs[1]}})()
    monkeypatch.setattr(erasure_cut, "schedule", lambda seed, duration, lo, hi, **kw: [(0.0, "cut")])
    run = erasure_cut.Run(hx, wl, __import__("random").Random(0), 0.0, 1)
    run.go(0.01, 0.3, 1.2)   # a duration far shorter than settling takes: the cap isn't it
    settled = [(u, t) for n, u, t in hx.calls if n == "settler"]
    assert settled == [(u, t) for u in docs[1:] for t in ("info", "ok")]
    assert run.erased == set(docs) and run.not_settled == []
    assert [(x["doc"], x["type"]) for x in run.settled] == settled and all(x["seconds"] >= 0.05 for x in run.settled)


def test_e1_is_read_before_the_settling_erases_too(monkeypatch):
    """The state is read once the erasers have stopped and before the settling erases (`Run.before`), after the held
    plant was told the faults are over, so a tear a settling erase repairs is still seen (the nightly's first run on
    main, 2026-11-30, read only after settling: 22 documents torn, all 22 settled, no violation). The held plant's
    window is longer than any gap between cuts and shorter than a request's timeout."""
    from bench.faults import erasure_cut
    docs = [f"doc://fault-{i}" for i in range(6)]
    hx = _FakeRun(docs)
    wl = type("W", (), {"data": {"docs": {u: {} for u in docs}},
                        "erase_order": lambda self, rng: list(docs),
                        "next_read": lambda self, rng, recent: {"f": "get", "doc": docs[1]}})()
    monkeypatch.setattr(erasure_cut, "schedule", lambda seed, duration, lo, hi, **kw: [(0.0, "cut")])
    run = erasure_cut.Run(hx, wl, __import__("random").Random(0), 0.0, 1)
    run.go(1.0, 0.3, 1.2)
    st, at = run.before
    assert hx.events.index("calm") < hx.events.index("snapshot") and st == {"calls": len(hx.calls) - 5}
    assert [n for n, _, _ in hx.calls[-5:]] == ["settler"] * 5 and all(c[0] != "settler" for c in hx.calls[:-5])
    hold = erasure_cut.HELD_PLANTS["erase_vectors_first"]
    assert erasure_cut.parser().get_default("cut_max") < 1.2 < hold < erasure_cut.parser().get_default("timeout")
    with pytest.raises(SystemExit, match="holds its window"):  # a request timeout the hold would outlast is refused
        erasure_cut.run_once(erasure_cut.parser().parse_args(["--plant", "erase_vectors_first", "--timeout", "4"]),
                             1, Path("unused"))
    with pytest.raises(SystemExit, match="wait out the plant's hold"):  # a held plant with lulls is refused
        erasure_cut.run_once(erasure_cut.parser().parse_args(["--plant", "erase_vectors_first", "--lull-every", "10"]),
                             1, Path("unused"))


def test_the_read_before_settling_counts_only_the_operations_completed_before_it(monkeypatch):
    """`before_settling`: an `ok` erase answered after the snapshot (a settling erase's) didn't apply in it, so a
    document intact then is as written, not a missed erasure; one torn then (a vector gone, its record whole) is E1."""
    from bench.faults import erasure_cut
    d = {"doc://fault-1": {"source": "s1", "own": ["s1", "c1"]}}
    data = {"docs": d, "records": {"s1": {"A": ["doc://fault-1"], "kind": "source"},
                                   "c1": {"A": ["doc://fault-1"], "kind": "chunk"}}}
    h = History()
    h.complete(h.invoke("settler", "erase", {"doc": "doc://fault-1"}, at=20), "ok", {"records": ["s1"]}, at=30)
    calls = []
    monkeypatch.setattr(workload, "record_check", lambda rid, info, exp, st, data: calls.append((rid, exp)) or
                        (["vector missing"] if rid in st["torn"] else []))
    st = {"records": {"s1": {"status": "active", "payload": "x"}, "c1": {"status": "active", "payload": "y"}},
          "absent": {}, "torn": set()}
    found, tally = erasure_cut.before_settling(h, data, st, at=10)
    assert found == [] and tally == {"erased": 0, "intact": 1, "partial": 0} and set(calls) == {("s1", False),
                                                                                               ("c1", False)}
    found, _ = erasure_cut.before_settling(h, data, {**st, "torn": {"c1"}}, at=10)
    assert [(v.invariant, v.detail[:16]) for v in found] == [("E1", "before settling:")]


def test_a_lull_is_held_open_until_an_erasure_commits_in_it():
    """`Run.faults`: the cut after a lull waits for an eraser's commit (one that listed records) made after the lull
    began, past the lull's planned end, and the faults after it move by what it was held; `lulls` records it."""
    from bench.faults import erasure_cut
    hx = _FakeRun(["doc://fault-0"])
    started = []
    hx.nemesis.start = lambda kind, **a: started.append(time.monotonic())
    run = erasure_cut.Run(hx, type("W", (), {"data": {"docs": {}}, "erase_order": lambda self, rng: []})(),
                          __import__("random").Random(0), 0.0, 1)
    run.committed_at = time.monotonic_ns()   # a commit before the lull doesn't end it
    t0 = time.monotonic()
    threading.Timer(0.4, lambda: setattr(run, "committed_at", time.monotonic_ns())).start()
    run.faults([(0.0, "cut"), (0.0, "lull"), (0.1, "cut"), (0.15, "cut")], t0)
    assert len(started) == 3 and started[1] - t0 >= 0.4 and started[2] - started[1] >= 0.03  # the plan's 0.05 s gap, kept after the shift
    # no upper bound on `held`, nor a lower one near 0.3: a loaded runner wakes either thread late (a timing bound here
    # would be the flaky kind); the cut's own time, above, is what says the lull was held
    (lull,) = run.lulls
    assert lull["planned"] == 0.1 and lull["commit"] is True and 0 <= lull["held"] <= started[1] - t0


def test_a_lull_no_erasure_commits_in_ends_at_its_cap(monkeypatch):
    """`Run.LULL_CAP`: a lull with no commit (every erasure slower than the cap, or failing) isn't held for ever: the
    cut after it goes on, `lulls` says no commit ended it, and the run's end (`calm`) ends a hold at once."""
    from bench.faults import erasure_cut
    hx = _FakeRun(["doc://fault-0"])
    started = []
    hx.nemesis.start = lambda kind, **a: started.append(time.monotonic())
    wl = type("W", (), {"data": {"docs": {}}, "erase_order": lambda self, rng: []})()
    monkeypatch.setattr(erasure_cut.Run, "LULL_CAP", 0.2)
    run = erasure_cut.Run(hx, wl, __import__("random").Random(0), 0.0, 1)
    t0 = time.monotonic()
    run.faults([(0.0, "lull"), (0.05, "cut")], t0)
    assert len(started) == 1 and started[0] - t0 >= 0.25
    assert [(x["planned"], x["commit"]) for x in run.lulls] == [(0.05, False)] and run.lulls[0]["held"] >= 0.2
    monkeypatch.setattr(erasure_cut.Run, "LULL_CAP", 60.0)
    run = erasure_cut.Run(hx, wl, __import__("random").Random(0), 0.0, 1)
    threading.Timer(0.1, run.calm.set).start()
    t0 = time.monotonic()
    run.faults([(0.0, "lull"), (0.05, "cut")], t0)   # the erasers done mid-hold: no cut after the heal, no 60 s wait
    assert len(started) == 1 and time.monotonic() - t0 < 30 and run.lulls == []


def _nightly_rep(violations=None, committed=3, before=0):
    return {"violations_by_invariant": violations or {}, "run": {"seconds": 1.0}, "faults": {"cut": 50},
            "ops": {"erase:ok": 40, "erase:info": 90}, "cut_phase_erases": {"ok": committed + 1, "with_records": committed},
            "documents": {"erased": 40, "intact": 0, "partial": 0}, "info_erases": {}, "reads_after_erase": 7,
            "e1_reads": {"before_settle": {"violations": before, "documents": {}},
                         "after_settle": {"violations": 0, "documents": {}}}}


def test_the_nightly_counts_the_plant_caught_only_by_e1_before_settling(monkeypatch, tmp_path):
    """`nightly.run`: the canary is caught when E1's read before settling sees it; E1 from the read after settling
    alone doesn't count (the canary proves the read before settling catches a tear the settling erases repair)."""
    import datetime as dt

    from bench.faults import nightly
    addrs = {"pg": "", "transaction": "", "session": "", "proxy_port": 0, "api_port": 0}
    monkeypatch.setattr(nightly.commit_cut, "CASES", {})
    for before, after, caught in ((12000, 0, True), (0, 12000, False), (0, 0, False)):
        def randomized(addrs, pooler, seed, out, duration, gaps, plant="", lull=None):
            rep = _nightly_rep({"E1": before + after} if plant and before + after else None, before=before if plant else 0)
            rep["e1_reads"]["after_settle"]["violations"] = after if plant else 0
            return rep
        monkeypatch.setattr(nightly, "randomized", randomized)
        s = nightly.run(addrs, "session", tmp_path, dt.date(2026, 12, 1), 1, 120)
        assert s["plant"]["caught"] is caught
        assert any("not caught by E1's read before settling" in f for f in s["failures"]) is not caught


def test_the_nightly_fails_a_run_with_no_erasure_committed_under_its_cuts(monkeypatch, tmp_path):
    """`nightly.run`: the plant is caught by E1's read before settling alone; every randomized run has the lulls and
    alternates the profiles; a run where no erasure that listed records committed between the first cut and the heal
    fails the night with its replay command (lulls included), as a violation does; the summary's table has both."""
    import datetime as dt

    from bench.faults import nightly
    calls = []

    def randomized(addrs, pooler, seed, out, duration, gaps, plant="", lull=None):
        calls.append((seed, gaps, plant, lull))
        if plant:
            return _nightly_rep({"E1": 12000}, before=12000)
        n = sum(1 for c in calls if not c[2])
        return _nightly_rep({"E1": 2} if n == 3 else None, committed=0 if n == 2 else 3, before=2 if n == 3 else 0)
    addrs = {"pg": "", "transaction": "", "session": "", "proxy_port": 0, "api_port": 0}
    monkeypatch.setattr(nightly.commit_cut, "CASES", {})
    monkeypatch.setattr(nightly, "randomized", randomized)
    s = nightly.run(addrs, "transaction", tmp_path, dt.date(2026, 12, 1), 4, 120)
    seeds = nightly.seeds_for(dt.date(2026, 12, 1), 4)
    assert calls[0] == (seeds[0], nightly.STANDARD, nightly.PLANT, None) and s["plant"]["caught"]
    assert [c[1:] for c in calls[1:]] == [(g, "", nightly.LULL) for g in (nightly.STANDARD, nightly.DENSE) * 2]
    assert [r["cut_phase_ok"] for r in s["runs"]] == [3, 0, 3, 3] and [r["e1_before_settle"] for r in s["runs"]] == [0, 0, 2, 0]
    none, broke = s["failures"]
    assert f"seed {seeds[1]} " in none and "no erasure committed while the cuts ran" in none
    assert f"--seed {seeds[1]} " in none and "--cut-min 0.05 --cut-max 0.4 --lull-every 10 --lull-min 1.5 --lull-max 3.0" in none
    assert f"seed {seeds[2]} " in broke and "['E1']" in broke and "--lull-every 10" in broke
    md = nightly.markdown(s)
    assert "Failed" in md and "caught ({'E1': 12000}; E1 12000 before settling, 0 after)" in md
    assert "| Committed under cuts |" in md and f"| {seeds[1]} | 0.05 to 0.4, lulls 1.5 to 3.0 | 1.0 | 50 | 40 / 90 | 0 |" in md
    monkeypatch.setattr(nightly, "randomized", lambda *a, **k: _nightly_rep())   # the plant's run too: no violation
    s = nightly.run(addrs, "session", tmp_path, dt.date(2026, 12, 1), 2, 120)
    assert not s["plant"]["caught"] and len(s["failures"]) == 1 and "was not caught" in s["failures"][0]


def test_a_cutting_repoint_resets_a_connection_still_being_made_to_the_old_node(echo, monkeypatch):
    """The failover pair's VIP (`pair.py`): an accept that read the old route before `repoint` and registers after its
    cut would stay on the old node; it is reset instead, and the next connection reaches the new one."""
    other = socket.create_server(("127.0.0.1", 0))

    def greet():  # the new node: says "new" to each connection
        while True:
            try:
                c, _ = other.accept()
                c.sendall(b"new")
            except OSError:
                return
    threading.Thread(target=greet, daemon=True, name="other-accept").start()
    real = socket.create_connection
    with CutProxy(0, echo) as p:
        def connect_then_repoint(addr, *a, **k):
            s = real(addr, *a, **k)
            if addr == echo:                 # this accept read the old route: the VIP moves before it registers
                p.repoint(other.getsockname())
            return s
        monkeypatch.setattr("bench.faults.proxy.socket.create_connection", connect_then_repoint)
        s = socket.create_connection(("127.0.0.1", p.port), timeout=2)
        s.sendall(b"x")
        try:
            got = s.recv(10)
        except ConnectionResetError:
            got = None
        s.close()
        assert got in (None, b""), f"the stale connection reached the old node ({got!r})"
        monkeypatch.setattr("bench.faults.proxy.socket.create_connection", real)
        s = socket.create_connection(("127.0.0.1", p.port), timeout=2)
        assert s.recv(10) == b"new"
        s.close()
    other.close()
