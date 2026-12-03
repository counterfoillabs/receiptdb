"""The deterministic cases (M5-46 piece 1): cuts placed on the wire, and every plant shown caught.

    python -m bench.faults.commit_cut --pg 127.0.0.1:56201 --bouncer 127.0.0.1:56202 --pooler transaction \
        [--cases before-commit,after-commit,...] [--out DIR]

Each case is a short scripted history on fresh documents (`workload.ErasureWorkload`, 4 documents of 50 chunks:
each family 59 records with the ones it shares), checked by the same `checker.check` as the randomized run, with the
outcome it must have (`CASES`): whether the armed cut fired, the first erase's completion, the retry's outcome, and
exactly which invariants are broken.

| case                       | plant, fault                            | first  | retry      | invariants   |
|----------------------------|-----------------------------------------|--------|------------|--------------|
| `before-commit`            | cut after `DELETE FROM vectors`         | `info` | erases     | none         |
| `after-commit`             | cut after `COMMIT` (the whole message)  | `info` | already    | none         |
| `erase_vectors_first`      | that plant, cut as before-commit        | `info` | (none)     | E1           |
| `erase_keeps_vector_store` | that plant                              | `ok`   |            | E1, E2       |
| `erase_keeps_meta`         | that plant                              | `ok`   |            | E1, E2       |
| `erase_ack_early`          | that plant                              | `ok`   |            | E1, E2, E6   |
| `fail_after_commit`        | that plant; no retry (a `fail` is final) | `fail` |            | E3           |
| `stale_cache`              | that plant; reads before and after      | `ok`   |            | E4           |
| `<op>-before-commit`       | cut after the op's event (`MID`)        | `info` | applies    | none         |
| `<op>-after-commit`        | cut after `COMMIT`                      | `info` | already    | none         |
| `relabel-after-commit`     | cut after `COMMIT`                      | `info` | reapplies  | none         |
| `retract_skips_memory`     | that plant                              | `ok`   |            | R2           |
| `relabel_two_txns`         | that plant, cut as `<op>-before-commit` | `info` | (none)     | R2           |

`<op>` is each other lifecycle operation, retract, supersede, quarantine, release and relabel (piece 7, an RC1 gate):
one operation on the first document, its precondition at setup (`lifecycle.LifecycleWorkload`), the retry's listing
and the operation's counting events read against the cut (one event: the cut rolled back and the retry applied, or
the cut committed and the retry found nothing; relabel after `COMMIT`, two: it rewrites its scope on every call), and
R2 to R5 checked (`lifecycle.py`).

**The retry after a commit** (`after-commit`, the design's finding 2 and M5-47): the cut erasure committed, so the
retry finds nothing left and answers `ok` listing no records, with `already_erased: {event, certificate, erased_at,
count, by_kind}` from the earlier erase event (M5-47, #187). The case requires the pointer, so an empty certificate
there is a regression and fails the case, and checks it names the document's one erase event that counted records
(its ID, certificate, count, `by_kind` and time, read from the final `events` table). The row's `retry` is
`already: pointer`, or `already: empty certificate` beside that failure.

No clock decides where a fault lands, so each case's history is the same on every run: this is what CI runs (the
design's D3, piece 7). Exit status 1 when any case's outcome differs from its expectation."""

from __future__ import annotations

import argparse
import json
import random
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

from bench.faults import lifecycle, report, workload
from bench.faults.runner import Harness, Options, add_stack_args

DOCS, CHUNKS = 4, 50
# The cut after `COMMIT` arms on the whole wire message, a simple query of exactly `COMMIT` (`Q`, its length, the text,
# its terminating NUL), not on the word: a relabel's cascade sends `CREATE TEMP TABLE ... ON COMMIT DELETE ROWS` inside
# its transaction, which `b"COMMIT"` matched, cutting the transaction before it committed (piece 7).
COMMIT = b"Q\x00\x00\x00\x0bCOMMIT\x00"


@dataclass(frozen=True)
class Case:
    plant: str = ""
    arm: bytes | None = None        # the wire-triggered cut's pattern
    first: str = "ok"               # the first operation's completion
    retry: str | None = None        # after an `info`: "erases"/"applies" (lists the records), "already" (lists
                                    # none; an erase's retry carries the `already_erased` pointer to the cut erasure)
                                    # or "reapplies" (relabel: lists them again; its two events show both committed)
    reads: bool = False             # gets and explains of the document before and after the erasure
    expected: frozenset = field(default_factory=frozenset)
    op: str = "erase"               # erase, or one of lifecycle.OPS


CASES: dict[str, Case] = {
    "before-commit": Case(arm=b"DELETE FROM vectors", first="info", retry="erases"),
    "after-commit": Case(arm=COMMIT, first="info", retry="already"),
    "erase_vectors_first": Case("erase_vectors_first", arm=b"DELETE FROM vectors", first="info",
                                expected=frozenset({"E1"})),
    "erase_keeps_vector_store": Case("erase_keeps_vector_store", expected=frozenset({"E1", "E2"})),
    "erase_keeps_meta": Case("erase_keeps_meta", expected=frozenset({"E1", "E2"})),
    "erase_ack_early": Case("erase_ack_early", expected=frozenset({"E1", "E2", "E6"})),
    "fail_after_commit": Case("fail_after_commit", first="fail", expected=frozenset({"E3"})),
    "stale_cache": Case("stale_cache", reads=True, expected=frozenset({"E4"})),
}
# Every other lifecycle operation's two cuts (piece 7, an RC1 gate): mid-transaction, after its event is written (the
# last statement before `COMMIT`), it rolls back and the retry applies to the whole scope; after `COMMIT` it committed
# and the retry finds nothing left to change. Checked R2 to R5 (`lifecycle.py`).
for _op in lifecycle.OPS:
    CASES[f"{_op}-before-commit"] = Case(arm=lifecycle.MID, first="info", retry="applies", op=_op)
    CASES[f"{_op}-after-commit"] = Case(arm=COMMIT, first="info",
                                        retry="reapplies" if lifecycle.OPS[_op].reapplies else "already", op=_op)
# Their plants (the design's, built here): a retraction that leaves memories active, and a relabel in two
# transactions cut in the second.
CASES["retract_skips_memory"] = Case("retract_skips_memory", op="retract", expected=frozenset({"R2"}))
CASES["relabel_two_txns"] = Case("relabel_two_txns", arm=lifecycle.MID, first="info", op="relabel",
                                 expected=frozenset({"R2"}))


def _instant(v):
    if isinstance(v, str):
        return datetime.fromisoformat(v.replace("Z", "+00:00"))
    return v


def pointer_problems(pointer: dict, events: list[dict]) -> list[str]:
    """What is wrong with an `already_erased` pointer, against the document's erase events in the final state: it
    must name the one that counted records, with its certificate, count, `by_kind` and time."""
    counted = [e for e in events if e["count"]]
    if len(counted) != 1:
        return [f"{len(counted)} erase events counted records; the pointer needs exactly one to name"]
    e, bad = counted[0], []
    if str(pointer.get("event")) != str(e["event"]):
        bad.append(f"names event {pointer.get('event')!r}, the erasure was event {e['event']!r}")
    if pointer.get("certificate") != e["certificate"]:
        bad.append(f"names certificate {pointer.get('certificate')!r}, the event's is {e['certificate']!r}")
    if pointer.get("count") != e["count"]:
        bad.append(f"counts {pointer.get('count')!r} records, the event {e['count']!r}")
    if "by_kind" in e and pointer.get("by_kind") != e["by_kind"]:
        bad.append(f"by_kind {pointer.get('by_kind')!r}, the event's {e['by_kind']!r}")
    if "at" in e:
        try:
            same = _instant(pointer.get("erased_at")) == _instant(e["at"])
        except (TypeError, ValueError):
            same = False
        if not same:
            bad.append(f"erased_at {pointer.get('erased_at')!r}, the event's {e['at']!r}")
    return bad


def already_problems(result: dict, events: list[dict]) -> list[str]:
    """What is wrong with an `ok` erasure retried after its cut erasure committed (`result` as `client.erase_result`
    keeps it), against the document's erase events in the final state: it must list no records and carry the
    `already_erased` pointer naming the erasure that happened. An empty certificate is a regression (M5-47, #187)."""
    bad = []
    if n := len(result["records"]):
        bad.append(f"the retry listed {n} records, but the cut erasure should have committed")
    pointer = result.get("already_erased")
    if not pointer:
        bad.append("the retry answered an empty certificate; the already_erased pointer is required")
    else:
        bad += [f"already_erased {p}" for p in pointer_problems(pointer, events)]
    return bad


def run_case(a, name: str, out: Path) -> dict:
    case = CASES[name]
    if case.op != "erase":
        return run_lifecycle_case(a, name, out)
    opts = Options(pg=a.pg, bouncer=a.bouncer, pooler=a.pooler, proxy_port=a.proxy_port, api_port=a.api_port,
                   timeout=30, plant=case.plant, containers=a.containers)
    wl = workload.ErasureWorkload(DOCS, a.chunks, colliding=not a.fixed_width)
    row: dict = {"case": name, "pooler": a.pooler, "plant": case.plant}
    with Harness(opts, f"m546_cut_{name.replace('-', '_')}_{a.pooler[0]}", wl, random.Random(0),
                 out / f"{name}-{a.pooler}") as hx:
        uri = next(iter(wl.data["docs"]))
        info = wl.data["docs"][uri]
        with hx.client() as c:

            def reads():
                for _ in range(6):
                    c.read("reader", "get", uri, rid=info["chunks"][0], own=True)
                    c.read("reader", "explain", uri, rid=info["chunks"][1], own=True)

            if case.reads:
                reads()
            if case.arm:
                hx.nemesis.start("arm", pattern=case.arm)
            first = c.erase("eraser", uri, reason="commit cut")
            row.update(fired=hx.proxy.fired.is_set(), first=first.type, note=first.note[:80])
            hx.proxy.disarm()
            retry = None
            if case.retry and first.type == "info":
                for _ in range(20):
                    o = c.erase("eraser", uri, reason="commit cut")
                    if o.type == "ok":
                        retry = o
                        break
                    time.sleep(0.3)
            if case.reads:
                reads()
    violations, tally, st = hx.finish()
    found = {v.invariant for v in violations}
    problems = []
    if case.arm and not row["fired"]:
        problems.append("the armed cut never fired")
    if first.type != case.first:
        problems.append(f"the first erase was {first.type}, expected {case.first}")
    if case.retry:
        if retry is None:
            problems.append("no retry completed ok")
        else:
            n = len(retry.result["records"])
            row["retry_certificate_records"] = n
            if case.retry == "erases":
                row["retry"] = "erases"
                if not n:
                    problems.append("the retry listed no records, but the cut erasure should have rolled back")
            else:
                pointer = retry.result["already_erased"]
                row["retry"] = "already: " + ("pointer" if pointer else "empty certificate")
                if pointer:
                    row["pointer"] = pointer
                problems += already_problems(retry.result, st["erase_events"].get(info["uri_h"], []))
    if found != set(case.expected):
        problems.append(f"broke {sorted(found)}, expected {sorted(case.expected)}")
    row.update(documents=tally, violations=sorted(found), expected=sorted(case.expected),
               detail=[v.detail[:160] for v in violations[:3]], problems=problems, as_expected=not problems)
    rep = report.build({"runner": "commit_cut", "case": name, "pooler": a.pooler, "plant": case.plant,
                        "docs": DOCS, "chunks": a.chunks, "commit": report.commit()},
                       hx.h, wl.data, st, violations, tally, {"case": row, "pool_waits": hx.pool_waits(),
                                                              "pooler_pool": hx.pooler_pool()})
    report.write(out / f"{name}-{a.pooler}", rep, hx.h, hx.logs())
    return row


def run_lifecycle_case(a, name: str, out: Path) -> dict:
    """One lifecycle operation on the first document, cut as `CASES[name]` says, retried until `ok` after an `info`,
    then read: gets of the document's own records and, for a withdrawal, a keyword search for its token (R5)."""
    case = CASES[name]
    spec = lifecycle.OPS[case.op]
    opts = Options(pg=a.pg, bouncer=a.bouncer, pooler=a.pooler, proxy_port=a.proxy_port, api_port=a.api_port,
                   timeout=30, plant=case.plant, containers=a.containers)
    wl = lifecycle.LifecycleWorkload(case.op, DOCS, a.chunks, colliding=not a.fixed_width)
    row: dict = {"case": name, "pooler": a.pooler, "plant": case.plant, "op": case.op}
    with Harness(opts, f"m546_cut_{name.replace('-', '_')}_{a.pooler[0]}", wl, random.Random(0),
                 out / f"{name}-{a.pooler}") as hx:
        uri = wl.data["target"]
        info = wl.data["docs"][uri]
        body = spec.body(uri, wl.data)
        with hx.client() as c:
            if case.arm:
                hx.nemesis.start("arm", pattern=case.arm)
            first = c.lifecycle("operator", case.op, spec.path, uri, body)
            row.update(fired=hx.proxy.fired.is_set(), first=first.type, note=first.note[:80])
            hx.proxy.disarm()
            retry = None
            if case.retry and first.type == "info":
                for _ in range(20):
                    o = c.lifecycle("operator", case.op, spec.path, uri, body)
                    if o.type == "ok":
                        retry = o
                        break
                    time.sleep(0.3)
            for _ in range(3):
                c.read("reader", "get", uri, rid=info["chunks"][0], own=True)
                c.read("reader", "get", uri, rid=info["source"], own=True)
                if spec.withdraws:
                    c.read("reader", "keyword", uri, chunk=0, vector=info["vecs"][0], model=workload.MODEL,
                           query=info["token"])
    violations, tally, st = hx.finish()
    found = {v.invariant for v in violations}
    problems = []
    if case.arm and not row["fired"]:
        problems.append("the armed cut never fired")
    if first.type != case.first:
        problems.append(f"the first {case.op} was {first.type}, expected {case.first}")
    if case.retry:
        if retry is None:
            problems.append("no retry completed ok")
        else:
            n = len(retry.result["records"])
            events = len(lifecycle.counted_events(st))
            row.update(retry=case.retry, retry_records=n, counting_events=events)
            if case.retry in ("applies", "reapplies") and not n:
                problems.append(f"the retry listed no records; a {case.op} lists its scope")
            if case.retry == "already" and n:
                problems.append(f"the retry listed {n} records, but the cut {case.op} should have committed")
            # Which attempts committed, from the events that count records: the cut one and the retry (relabel after
            # COMMIT), or one of them (the cut rolled back; or it committed and the retry found nothing to change).
            if events != (2 if case.retry == "reapplies" else 1):
                problems.append(f"{events} {case.op} events count records; expected "
                                f"{2 if case.retry == 'reapplies' else 1}")
    if found != set(case.expected):
        problems.append(f"broke {sorted(found)}, expected {sorted(case.expected)}")
    row.update(documents=tally, violations=sorted(found), expected=sorted(case.expected),
               detail=[v.detail[:160] for v in violations[:3]], problems=problems, as_expected=not problems)
    rep = report.build({"runner": "commit_cut", "case": name, "op": case.op, "pooler": a.pooler, "plant": case.plant,
                        "docs": DOCS, "chunks": a.chunks, "commit": report.commit()},
                       hx.h, wl.data, st, violations, tally, {"case": row, "pool_waits": hx.pool_waits(),
                                                              "pooler_pool": hx.pooler_pool()})
    report.write(out / f"{name}-{a.pooler}", rep, hx.h, hx.logs())
    return row


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    add_stack_args(ap)
    ap.add_argument("--chunks", type=int, default=CHUNKS)
    ap.add_argument("--cases", default=",".join(CASES), help="comma-separated, from: " + ", ".join(CASES))
    ap.add_argument("--fixed-width", action="store_true", help="fixed-width URIs in place of the colliding default")
    ap.add_argument("--out", default="", help="default bench/runs/faults-commit-cut-<time>")
    a = ap.parse_args(argv)
    names = [n for n in a.cases.split(",") if n]
    if unknown := [n for n in names if n not in CASES]:
        ap.error(f"no such case: {', '.join(unknown)}")
    workload.check_tables_classified()
    out = Path(a.out or f"bench/runs/faults-commit-cut-{time.strftime('%Y%m%d-%H%M%S')}")
    out.mkdir(parents=True, exist_ok=True)
    rows = []
    for name in names:
        t0 = time.time()
        row = run_case(a, name, out)
        row["seconds"] = round(time.time() - t0, 1)
        rows.append(row)
        print(json.dumps({k: row[k] for k in ("case", "pooler", "first", "violations", "as_expected", "seconds")}
                         | ({"retry": row["retry"]} if "retry" in row else {})
                         | ({"problems": row["problems"]} if row["problems"] else {})), flush=True)
    (out / f"commit-cut-{a.pooler}.json").write_text(json.dumps(rows, indent=2, default=str) + "\n")
    bad = [r["case"] for r in rows if not r["as_expected"]]
    print(f"{len(rows) - len(bad)} of {len(rows)} cases as expected ({a.pooler})" + (f"; not: {bad}" if bad else ""))
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
