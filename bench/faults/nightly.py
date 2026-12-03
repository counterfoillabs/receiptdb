"""The fault harness's scheduled run (M5-46 piece 7; `.github/workflows/fault-histories-nightly.yml`): one pooler mode's
deterministic cases, a randomized plant run that must be caught, and ten randomized `erasure` runs whose seeds rotate
with the date, every one written to a results directory.

    python -m bench.faults.nightly --pooler transaction --out results/ [--date 2026-11-02] [--seeds 10]
        [--duration 120] [--prefix m546-nightly] [--port-base 24700]

It starts its own stack (`stack.py`, prefix and ports as given; removed after), then, in this order:

1. **Every deterministic case** (`commit_cut.CASES`: the erasure's cuts and plants, each lifecycle operation's two cuts
   and their plants), each as expected: `cases/commit-cut-<pooler>.json`.
2. **A randomized plant run**: `erase_vectors_first` at the night's first seed, which must break E1 (a plant the
   checker misses is a checker bug): `plant-erase_vectors_first-s<seed>/`. Its window is held open until a cut lands
   (`erasure_cut.HELD_PLANTS`), so every erase under the faults tears its document, which E1's read before settling
   sees (the settling erases make each whole again).
3. **The randomized runs**: `--seeds` seeds from the date (the same date gives the same seeds; each night new ones),
   40 documents of 300 chunks for at most `--duration` seconds each, alternately with the CI run's cut gaps (0.3 to
   1.2 s) and dense ones (0.05 to 0.4 s), every tenth gap of either a lull of 1.5 to 3 s (`LULL`): `s<seed>/`. Each must
   hold E0 to E6, and have erasures that committed while the cuts ran (`report.cut_phase_erases`).

`summary.json` lists every run and what it showed, and `summary.md` is the table a person reads (appended to
`$GITHUB_STEP_SUMMARY` in Actions). Exit status 1 when a case is not as expected, the plant run is not caught, a
randomized run breaks an invariant or has no erasure that committed under its cuts; the summary says which, with the seed to replay (`erasure_cut --seed N`).

What the design's nightly adds as later pieces land: the other workloads (piece 2 to 4), the other local faults
(piece 5), two API replicas (piece 4) and the local failover pair (piece 8a)."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import random
import time
from pathlib import Path

from bench.faults import commit_cut, erasure_cut, stack, workload

PLANT = "erase_vectors_first"
STANDARD, DENSE = (0.3, 1.2), (0.05, 0.4)
# Both profiles' lulls (nemesis.schedule): every tenth gap 1.5 to 3 s, longer than an erasure (0.45 to 0.97 s
# uncut on CI's runners, 2026-11-30), each held open until an erasure commits in it (erasure_cut.Run.faults), so every
# run has erasures that commit between its cuts, on a slower machine too. Without them the dense profile's gaps were
# all shorter than an erasure and no erase committed under its cuts in either mode (CI, 2026-11-30), and on a loaded
# host the standard profile's went the same way (one transaction run, 0 committed under 48 cuts): those runs checked
# only rolled-back erasures under their cuts.
LULL = (10, 1.5, 3.0)


def seeds_for(date: dt.date, n: int) -> list[int]:
    """The night's seeds: fixed by the date, different every night, never a small seed CI's run uses."""
    rng = random.Random(int(date.strftime("%Y%m%d")))
    return [rng.randrange(1_000, 1_000_000) for _ in range(n)]


def namespace(addrs: dict, pooler: str, **extra) -> argparse.Namespace:
    """A case's arguments; its report leaves out the containers' logs (each a copy of the whole night's so far)."""
    return argparse.Namespace(pg=addrs["pg"], bouncer=addrs[pooler], pooler=pooler, proxy_port=addrs["proxy_port"],
                              api_port=addrs["api_port"], containers="", fixed_width=False, **extra)


def randomized(addrs: dict, pooler: str, seed: int, out: Path, duration: float, gaps: tuple[float, float],
               plant: str = "", lull: tuple[int, float, float] | None = None) -> dict:
    argv = ["--pg", addrs["pg"], "--bouncer", addrs[pooler], "--pooler", pooler,
            "--proxy-port", str(addrs["proxy_port"]), "--api-port", str(addrs["api_port"]),
            "--seed", str(seed), "--docs", "40", "--chunks", "300", "--duration", str(duration),
            "--cut-min", str(gaps[0]), "--cut-max", str(gaps[1]), "--containers", addrs["prefix"]]
    if plant:
        argv += ["--plant", plant]
    if lull:
        argv += ["--lull-every", str(lull[0]), "--lull-min", str(lull[1]), "--lull-max", str(lull[2])]
    a = erasure_cut.parser().parse_args(argv)
    return erasure_cut.run_once(a, seed, out)


def run(addrs: dict, pooler: str, out: Path, date: dt.date, n_seeds: int, duration: float) -> dict:
    t0 = time.time()
    summary: dict = {"pooler": pooler, "date": date.isoformat(), "cases": [], "plant": None, "runs": [], "failures": []}
    cases = out / "cases"
    cases.mkdir(parents=True, exist_ok=True)
    a = namespace(addrs, pooler, chunks=commit_cut.CHUNKS)
    for name in commit_cut.CASES:
        row = commit_cut.run_case(a, name, cases)
        summary["cases"].append({k: row.get(k) for k in ("case", "op", "plant", "first", "retry", "violations",
                                                         "expected", "as_expected", "problems")})
        if not row["as_expected"]:
            summary["failures"].append(f"case {name}: {'; '.join(row['problems'])}")
        print(json.dumps({"case": name, "as_expected": row["as_expected"], "violations": row["violations"]}),
              flush=True)
    (cases / f"commit-cut-{pooler}.json").write_text(json.dumps(summary["cases"], indent=2, default=str) + "\n")

    seeds = seeds_for(date, n_seeds)
    rep = randomized(addrs, pooler, seeds[0], out / f"plant-{PLANT}-s{seeds[0]}", duration, STANDARD, plant=PLANT)
    # Caught by E1's read before settling, the read the plant's tears are for: the settling erases make each torn
    # document whole, so E1 after settling alone would mean the canary no longer proves the read before it catches one
    caught = rep["e1_reads"]["before_settle"]["violations"] > 0
    summary["plant"] = {"plant": PLANT, "seed": seeds[0], "violations": rep["violations_by_invariant"],
                        "caught": caught, "e1_reads": rep["e1_reads"]}
    if not caught:
        summary["failures"].append(f"the plant {PLANT} at seed {seeds[0]} was not caught by E1's read before settling "
                                   f"(after settling: {rep['e1_reads']['after_settle']['violations']}): a checker bug, "
                                   "or no cut landed in its window")

    for i, seed in enumerate(seeds):
        gaps, lull = STANDARD if i % 2 == 0 else DENSE, LULL
        rep = randomized(addrs, pooler, seed, out / f"s{seed}", duration, gaps, lull=lull)
        row = {"seed": seed, "cut_gaps": list(gaps), "seconds": rep["run"]["seconds"], "cuts": rep["faults"].get("cut", 0),
               "erase_ok": rep["ops"].get("erase:ok", 0), "erase_info": rep["ops"].get("erase:info", 0),
               "cut_phase_ok": rep["cut_phase_erases"]["with_records"], "lull": list(lull) if lull else None,
               "documents": rep["documents"], "info_erases": rep["info_erases"],
               "reads_after_erase": rep["reads_after_erase"], "violations": rep["violations_by_invariant"],
               "e1_before_settle": rep["e1_reads"]["before_settle"]["violations"]}
        summary["runs"].append(row)
        replay = (f"`python -m bench.faults.erasure_cut --pooler {pooler} --seed {seed} --docs 40 --chunks 300 "
                  f"--duration {duration:g} --cut-min {gaps[0]} --cut-max {gaps[1]}"
                  + (f" --lull-every {lull[0]} --lull-min {lull[1]} --lull-max {lull[2]}" if lull else "") + " --repeat 20`")
        if rep["violations_by_invariant"]:
            summary["failures"].append(f"seed {seed} ({pooler}, cuts every {gaps[0]} to {gaps[1]} s) broke "
                                       f"{sorted(rep['violations_by_invariant'])}: replay with {replay}")
        if not row["cut_phase_ok"]:  # coverage: every erase under the cuts rolled back, so E1 to E6 saw no commit there
            summary["failures"].append(f"seed {seed} ({pooler}, cuts every {gaps[0]} to {gaps[1]} s): no erasure "
                                       f"committed while the cuts ran, only rolled-back ones were checked under them "
                                       f"(an erasure slower than every gap, lulls included): replay with {replay}")
    summary["seconds"] = round(time.time() - t0, 1)
    return summary


def markdown(s: dict) -> str:
    ok = sum(1 for c in s["cases"] if c["as_expected"])
    lines = [f"## Fault histories, {s['pooler']} pooling, {s['date']}", "",
             f"{'Failed' if s['failures'] else 'Passed'} in {s['seconds']:.0f} s. Deterministic cases: {ok} of "
             f"{len(s['cases'])} as expected. Plant `{s['plant']['plant']}` at seed {s['plant']['seed']}: "
             f"{'caught' if s['plant']['caught'] else 'NOT caught'} ({s['plant']['violations'] or 'no violation'}; E1 "
             f"{s['plant']['e1_reads']['before_settle']['violations']} before settling, "
             f"{s['plant']['e1_reads']['after_settle']['violations']} after).", "",
             "| Seed | Cut gaps (s) | Seconds | Cuts | Erase ok / info | Committed under cuts | Erased / intact / partial "
             "| Violations |",
             "|---|---|---|---|---|---|---|---|"]
    for r in s["runs"]:
        d = r["documents"]
        lull = f", lulls {r['lull'][1]} to {r['lull'][2]}" if r.get("lull") else ""
        lines.append(f"| {r['seed']} | {r['cut_gaps'][0]} to {r['cut_gaps'][1]}{lull} | {r['seconds']} | {r['cuts']} | "
                     f"{r['erase_ok']} / {r['erase_info']} | {r['cut_phase_ok']} | "
                     f"{d['erased']} / {d['intact']} / {d['partial']} | "
                     f"{r['violations'] or 'none'} |")
    if s["failures"]:
        lines += ["", "**Failures**", ""] + [f"- {f}" for f in s["failures"]]
    return "\n".join(lines) + "\n"


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--pooler", choices=("transaction", "session"), required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--date", type=dt.date.fromisoformat, default=dt.date.today(), help="fixes the seeds (default today)")
    ap.add_argument("--seeds", type=int, default=10)
    ap.add_argument("--duration", type=float, default=120, help="the longest a randomized run goes on, seconds")
    ap.add_argument("--prefix", default="m546-nightly", help="stack.py's container prefix")
    ap.add_argument("--port-base", type=int, default=24700, help="Postgres, the two PgBouncers, the proxy, the API")
    a = ap.parse_args(argv)
    workload.check_tables_classified()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    b = a.port_base
    stack.down(a.prefix)
    try:
        addrs = {**stack.up(a.prefix, b, b + 1, b + 2), "proxy_port": b + 3, "api_port": b + 4, "prefix": a.prefix}
        s = run(addrs, a.pooler, out, a.date, a.seeds, a.duration)
    finally:
        stack.down(a.prefix)
    (out / "summary.json").write_text(json.dumps(s, indent=2, default=str) + "\n")
    md = markdown(s)
    (out / "summary.md").write_text(md)
    if path := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(path, "a") as fh:
            fh.write(md)
    print(md)
    return 1 if s["failures"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
