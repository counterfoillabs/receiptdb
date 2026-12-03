#!/usr/bin/env python3
"""Check that a run's shards were the whole suite, and rebalance them (tests/shard.py; ci.yml's coverage job).

    scripts/check-shards.py DIR           # the reports in DIR: shard.<leg>.<k>.json, one per shard of each leg
    scripts/check-shards.py --write DIR   # ...then write tests/shard_durations.json from their measured seconds

For each leg: shards 1 to N all reported, each saw the same collected tests (count and digest), and their own tests are
disjoint and add up to exactly that set, so sharding ran every test once; each shard was of a whole run, and the union
of the stable responses they checked covers every typed operation (the check tests/conftest.py makes on an unsharded
whole run, FC-4). Prints each shard's tests and seconds. For --write, the reports come from a run's artifacts:
`gh run download RUN -p 'coverage-leg-*' -D DIR` (the files of every leg land in DIR, as in the coverage job).
Standard library only: the coverage job installs coverage alone.
"""

import argparse
import hashlib
import json
import re
import sys
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DURATIONS = ROOT / "tests/shard_durations.json"
NAME = re.compile(r"shard\.(?P<leg>.+)\.(?P<k>\d+)\.json")


def load(d: Path) -> dict[str, dict[int, dict]]:
    legs: dict[str, dict[int, dict]] = defaultdict(dict)
    for f in sorted(d.rglob("shard.*.json")):
        if m := NAME.fullmatch(f.name):
            legs[m["leg"]][int(m["k"])] = json.loads(f.read_text())
    return dict(legs)


def problems(legs: dict[str, dict[int, dict]]) -> list[str]:
    out = []
    if not legs:
        return ["no shard reports (shard.<leg>.<k>.json)"]
    for leg, shards in sorted(legs.items()):
        ns = {r["of"] for r in shards.values()}
        if len(ns) != 1 or set(shards) != set(range(1, next(iter(ns)) + 1)):
            out.append(f"{leg}: shards {sorted(shards)} reported of {sorted(ns)}")
            continue
        if len({(r["collected"], r["digest"]) for r in shards.values()}) != 1:
            out.append(f"{leg}: the shards collected different tests")
            continue
        first = shards[1]
        mine = [i for r in shards.values() for i in r["mine"]]
        if len(mine) != len(set(mine)) or len(mine) != first["collected"] \
                or hashlib.sha256("\n".join(sorted(mine)).encode()).hexdigest() != first["digest"]:
            out.append(f"{leg}: the shards' tests ({len(mine)}, {len(set(mine))} distinct) are not the "
                       f"{first['collected']} collected, each once")
        contracts = [r["contract"] for r in shards.values()]
        if any(c is None for c in contracts):
            out.append(f"{leg}: shard(s) {[k for k, r in sorted(shards.items()) if r['contract'] is None]} not of a whole run")
            continue
        typed = {tuple(t) for t in contracts[0]["typed"]}
        if any({tuple(t) for t in c["typed"]} != typed for c in contracts):
            out.append(f"{leg}: the shards read different typed operations (docs/openapi-stable.json)")
            continue
        checked = {tuple(c) for x in contracts for c in x["checked"]}
        if missing := sorted(typed - checked):
            out.append(f"{leg}: contract: no test produced a checked response for {missing} (tests/contract.py)")
    return out


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("dir", type=Path)
    ap.add_argument("--write", action="store_true", help="write tests/shard_durations.json from the reports")
    args = ap.parse_args()
    legs = load(args.dir)
    for leg, shards in sorted(legs.items()):
        print(leg + ": " + "; ".join(f"shard {k}: {len(r['mine'])} tests, {sum(r['seconds'].values()):.0f} s"
                                     for k, r in sorted(shards.items())))
    if args.write:  # a failed run's reports too: their seconds are what a rebalance needs
        per: dict[str, list[float]] = defaultdict(list)
        for shards in legs.values():
            for r in shards.values():
                for f, s in r["seconds"].items():
                    per[f].append(s)
        DURATIONS.write_text(json.dumps({f: round(sum(v) / len(v), 1) for f, v in sorted(per.items())}, indent=0) + "\n")
        print(f"wrote {DURATIONS.relative_to(ROOT)}: {len(per)} files, the mean of {len(legs)} legs")
    if bad := problems(legs):
        print("\n".join(bad), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
