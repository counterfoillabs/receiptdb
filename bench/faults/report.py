"""A run's results: `history.jsonl`, `report.json`, the logs, and each violation's slice (the design's "Minimising
and reporting a failure", 1 and 4).

`report.json` holds (`REPORT_VERSION` names the shape; a field is only ever added):

- `run`: what was run: the runner, seed, pooler, plant, workload sizes, the commit, the options;
- `ops`: operations counted by `f:type`; `faults`: the nemesis events counted by kind, and the proxy's figures;
- `documents`: erased, intact and partial (each document by its own records in every table);
- `info_erases`: what each `info` erasure did: `committed` (a later `ok` retry was already erased, or no `ok` listed
  records and the document is erased), `rolled_back` (the document isn't erased, or a later retry listed its records)
  and `unknown` (a concurrent twin listed them first);
- `reads_after_erase`: reads invoked after an `ok` erasure of the document they read (E4's denominator);
- `violations_by_invariant`, `violation_documents`, and `violations`: the first 200, each with its slice: the
  operations that show it, every erase attempt of its document, and the faults within `SLICE_NS` either side of them;
- `pool_waits`: the server's pool timeouts (`poolwatch.py`): `count`, `samples` and the `longest_streak` (`waits`,
  `seconds`), each sample in `pool-waits.jsonl` beside the report.

The runner also writes `server.log` and, when it knows the containers, `postgres.log` and `pgbouncer.log`. A text
timeline of a slice, and shrinking it, are piece 6's."""

from __future__ import annotations

import collections
import json
import subprocess
from pathlib import Path

from bench.faults.checker import Violation
from bench.faults.history import History

REPORT_VERSION = 1
SLICE_NS = 1_000_000_000
MAX_VIOLATIONS = 200


def commit() -> str:
    r = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True,
                       cwd=Path(__file__).parent)
    dirty = subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], capture_output=True, text=True,
                           cwd=Path(__file__).parent).stdout.strip()
    return r.stdout.strip() + ("+uncommitted" if dirty else "")


def slice_of(v: Violation, h: History) -> dict:
    """The operations that show `v`, every erase attempt of its document, and the faults within a second of them."""
    ops = {o.index: o for o in v.ops}
    for o in h.ops:
        if o.f == "erase" and v.doc and o.doc == v.doc:
            ops.setdefault(o.index, o)
    times = [t for o in v.ops for t in (o.invoke, o.complete) if t is not None]
    faults = []
    if times:
        lo, hi = min(times) - SLICE_NS, max(times) + SLICE_NS
        faults = [f for f in h.faults if lo <= f["time"] <= hi]
    return {"ops": [o.brief() for o in sorted(ops.values(), key=lambda o: o.invoke)], "faults": faults}


def info_outcomes(h: History, st: dict, data: dict) -> dict:
    out = {"committed": 0, "rolled_back": 0, "unknown": 0}
    erases = [o for o in h.completed() if o.f == "erase"]
    for o in erases:
        if o.type != "info":
            continue
        u = o.doc
        erased = st["records"][data["docs"][u]["source"]]["status"] == "erased"
        oks = [x for x in erases if x.doc == u and x.type == "ok"]
        later = [x for x in oks if x.invoke > o.complete]
        if not erased:
            out["rolled_back"] += 1
        elif any(x.result["records"] for x in oks):
            out["rolled_back" if later and later[0].result["records"] else "unknown"] += 1
        else:
            out["committed"] += 1
    return out


def cut_phase_erases(h: History) -> dict:
    """The erasures that committed while the nemesis was cutting: `ok` erases answered after its first fault and
    before its heal, so neither the settling erases nor the ones before any cut (`ok`, and how many of those listed
    records: a twin's erase that found the document already erased lists none). A run with none checked only
    rolled-back erasures under its cuts (the nightly's dense profile before its lulls, 2026-11-30)."""
    kinds = [f for f in h.faults if f["kind"] != "heal"]
    heals = [f["time"] for f in h.faults if f["kind"] == "heal"]
    if not kinds:
        return {"ok": 0, "with_records": 0}
    first, heal = min(f["time"] for f in kinds), min(heals) if heals else float("inf")
    oks = [o for o in h.completed() if o.f == "erase" and o.type == "ok" and first < o.complete < heal]
    return {"ok": len(oks), "with_records": sum(1 for o in oks if (o.result or {}).get("records"))}


def reads_after_erase(h: History) -> int:
    ops = h.completed()
    first: dict[str, int] = {}
    for o in ops:
        if o.f == "erase" and o.type == "ok":
            first[o.doc] = min(first.get(o.doc, o.complete), o.complete)
    return sum(1 for o in ops if o.f != "erase" and o.type == "ok" and o.doc in first and o.invoke > first[o.doc])


def build(run: dict, h: History, data: dict, st: dict, violations: list[Violation], tally: dict,
          extra: dict | None = None) -> dict:
    return {"version": REPORT_VERSION, "run": run, "records": len(data["records"]), **(extra or {}),
            "ops": h.summary(), "faults": dict(collections.Counter(f["kind"] for f in h.faults)),
            "documents": tally, "info_erases": info_outcomes(h, st, data), "reads_after_erase": reads_after_erase(h),
            "cut_phase_erases": cut_phase_erases(h),
            "violations_by_invariant": dict(sorted(collections.Counter(v.invariant for v in violations).items())),
            "violation_documents": len({v.doc for v in violations if v.doc}),
            "violations": [{"invariant": v.invariant, "doc": v.doc, "detail": v.detail, "slice": slice_of(v, h)}
                           for v in violations[:MAX_VIOLATIONS]]}


def write(out: Path, rep: dict, h: History, logs: dict[str, str] | None = None) -> None:
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    (out / "report.json").write_text(json.dumps(rep, indent=2, default=str) + "\n")
    h.dump(out / "history.jsonl")
    for name, text in (logs or {}).items():
        (out / name).write_text(text)


def headline(rep: dict) -> str:
    """One line a person reads: the run, the counts, the violations."""
    r = rep["run"]
    by = rep["violations_by_invariant"]
    return (f"{r.get('runner')} pooler={r.get('pooler')} seed={r.get('seed')} plant={r.get('plant') or '-'}: "
            f"{rep['records']} records, ops {sum(rep['ops'].values())}, faults {sum(rep['faults'].values())}, "
            f"documents {rep['documents']}, info erases {rep['info_erases']}, "
            + (f"VIOLATIONS {by}" if by else "no violation"))
