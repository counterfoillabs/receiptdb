#!/usr/bin/env python3
"""Line coverage against per-file floors (M5-12): `python scripts/check-coverage.py [coverage.json]`.

Reads a `coverage json` report of the combined legs and `tests/coverage_floors.json`, which holds two maps, each a
total and a floor per file: `full` (the private tree, both packages, from `tests` and `ee/tests`) and `community`
(`receiptdb` only, from `tests` alone, measured on the export copy). The map is `full` where `ee/` exists, else
`community` (`--map` names one). The files are `receiptdb/*.py`, `receiptdb/integrations/*.py` and
`ee/receiptdb_ee/**/*.py`; an `__init__.py` under 20 statements is exempt.

Fails on a file under its floor, a file with no floor (a new module gets one in the commit that adds it, at its
measured figure less 2), a floor naming a file that no longer exists, and the total under its floor; prints, never
fails, a file 5 points or more above its floor (raise it by hand, in a commit that says so).

`--write` sets the map's floors from the report: each file's measured figure less 2 points, rounded down (the margin
covers timing-dependent paths: a retry, a pool's backoff). Run it on the first green run of a change to the floors'
basis and on each release candidate's four-leg run; a commit lowering a floor names why.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import math
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FLOORS = ROOT / "tests" / "coverage_floors.json"
SCOPE = {"community": ("receiptdb/*.py", "receiptdb/integrations/*.py"),
         "full": ("receiptdb/*.py", "receiptdb/integrations/*.py", "ee/receiptdb_ee/*.py", "ee/receiptdb_ee/**/*.py")}
MARGIN = 2    # points below the measured figure
NOTE = 5      # points above its floor that a file is named for a raise
EXEMPT_INIT = 20  # statements: an `__init__.py` smaller than this has no floor


def in_scope(path: str, which: str) -> bool:
    return any(fnmatch.fnmatchcase(path, pattern) and _depth_ok(path, pattern) for pattern in SCOPE[which])


def _depth_ok(path: str, pattern: str) -> bool:
    # fnmatch's `*` crosses `/`: `receiptdb/*.py` means one level, `**` any number
    return "**" in pattern or path.count("/") == pattern.count("/")


def measured(report: dict, which: str) -> dict[str, tuple[int, int]]:
    """{file: (covered lines, statements)} for the map's files, the exempt `__init__`s left out."""
    out = {}
    for path, data in report["files"].items():
        path = path.replace("\\", "/")
        s = data["summary"]
        if not in_scope(path, which):
            continue
        if path.endswith("/__init__.py") and s["num_statements"] < EXEMPT_INIT:
            continue
        out[path] = (s["covered_lines"], s["num_statements"])
    return out


def percent(covered: int, statements: int) -> float:
    return 100.0 * covered / statements if statements else 100.0


def floor_of(pct: float) -> int:
    return max(0, math.floor(pct - MARGIN))


def check(report: dict, floors: dict, which: str, root: Path = ROOT) -> tuple[list[str], list[str]]:
    """(failures, notes)."""
    files = measured(report, which)
    want = floors[which]["files"]
    failures, notes = [], []
    for path, (cov, stmts) in sorted(files.items()):
        pct = percent(cov, stmts)
        if path not in want:
            failures.append(f"{path}: no floor ({pct:.1f}% measured; a new module's floor is that less {MARGIN}: "
                            f"{floor_of(pct)})")
        elif pct < want[path]:
            failures.append(f"{path}: {pct:.1f}% is under its floor of {want[path]}%")
        elif pct >= want[path] + NOTE:
            notes.append(f"{path}: {pct:.1f}% against a floor of {want[path]}% (raise it by hand)")
    for path in sorted(want):
        if not (root / path).exists():
            failures.append(f"{path}: a floor for a file that no longer exists")
    total = percent(sum(c for c, _ in files.values()), sum(s for _, s in files.values()))
    if total < floors[which]["total"]:
        failures.append(f"total: {total:.1f}% is under its floor of {floors[which]['total']}%")
    notes.append(f"total ({which}): {total:.1f}% over {len(files)} files, floor {floors[which]['total']}%")
    return failures, notes


def write(report: dict, floors: dict, which: str) -> dict:
    files = measured(report, which)
    total = percent(sum(c for c, _ in files.values()), sum(s for _, s in files.values()))
    floors[which] = {"total": floor_of(total), "files": {p: floor_of(percent(*files[p])) for p in sorted(files)}}
    return floors


def dump(floors: dict) -> str:
    # `community` first and `full` last, one entry a line: scripts/export-community.py drops the `full` block by pattern
    ordered = {k: floors[k] for k in ("community", "full") if k in floors}
    return json.dumps(ordered, indent=2) + "\n"


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("report", nargs="?", default="coverage.json", type=Path, help="a `coverage json` report")
    ap.add_argument("--floors", type=Path, default=FLOORS)
    ap.add_argument("--map", choices=("full", "community"), help="default: full where ee/ exists, else community")
    ap.add_argument("--write", action="store_true", help="set the map's floors from the report (measured less 2)")
    args = ap.parse_args(argv)
    which = args.map or ("full" if (ROOT / "ee").is_dir() else "community")
    report = json.loads(args.report.read_text())
    floors = json.loads(args.floors.read_text())
    if args.write:
        args.floors.write_text(dump(write(report, floors, which)))
        print(f"coverage: wrote {len(floors[which]['files'])} floors and a total of {floors[which]['total']}% to "
              f"{args.floors} ({which})")
        return 0
    if which not in floors:
        print(f"coverage: {args.floors} has no {which!r} map")
        return 1
    failures, notes = check(report, floors, which)
    for line in notes:
        print(f"note: {line}")
    for line in failures:
        print(f"FAIL {line}")
    print(f"coverage: {len(failures)} failure(s) against {args.floors.name} ({which})")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
