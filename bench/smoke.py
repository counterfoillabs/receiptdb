"""The benchmark smoke gate (roadmap M1-23): a reduced run that fails on a regression. Usage:
    python -m bench.smoke [--chunks 20000] [--queries 200] [--seconds 10] [--clients 16]
                          [--label <hardware>] [--baseline PATH] [--write-baseline] [--tolerance 0.2] [--recall-slack 0.01]
Measures, on the database RECEIPTDB_DSN (or RECEIPTDB_DIRECT_DSN) points at:
  ingest_chunks_per_s   derive_many batches of chunks and embeddings through the public API
  search_p50_ms         filtered ANN search (commercial use, verified trust) on a clustered corpus with an HNSW index
  recall@10             the same searches against exact search, with a 95% confidence interval
  api_searches_per_s    the HTTP API with one server process, closed loop (bench/api_load.py)
  api_search_p50_ms     its p50 latency
then compares with the baseline for `--label` (bench/baselines/smoke-<label>.json): more than
`--tolerance` worse p50 latency or throughput, or recall more than `--recall-slack` below, fails the run
(the workplan's gate). No baseline: the run reports and passes; `--write-baseline` stores one.
Nightly in CI (`.github/workflows/bench-smoke.yml`); the full harness is bench/run-all.sh.
"""

import argparse
import json
import os
import platform
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

import numpy as np

from receiptdb import Ledger, Policy

from .api_load import FILTER, measure
from .bench import MODEL, Data, bench_ingest_batch, bulk_load, pct
from .harness import RUNS, compare, preflight, recall_summary, run_lock

SCHEMA = "receipt_bench_smoke"
BASELINES = Path(__file__).parent / "baselines"


def measure_all(args, versions: dict) -> dict:
    rng = np.random.default_rng(0)
    data = Data("clustered", 384, rng)
    led = Ledger.connect(schema=SCHEMA)
    led.init_schema(reset=True)
    ingest = bench_ingest_batch(led, rng, 384, n_chunks=min(5000, args.chunks), batch=500)

    led.init_schema(reset=True)  # the corpus for search, without the ingest's rows
    t = time.perf_counter()
    bulk_load(led, data, args.chunks)
    load_s = time.perf_counter() - t
    pol = Policy(min_trust="verified", commercial_use=True)
    k = 10
    qs = [q.tolist() for q in data.sample(args.queries)]
    exact = [[h.record_id for h in led.search_vector(q, MODEL, pol, k)] for q in qs]
    t = time.perf_counter()
    index = led.create_ann_index(MODEL, 384, concurrently=False)
    build_s = time.perf_counter() - t
    led.search_vector(qs[0], MODEL, pol, k)  # warm up
    lat, rec = [], []
    for q, truth in zip(qs, exact):
        t = time.perf_counter()
        got = [h.record_id for h in led.search_vector(q, MODEL, pol, k)]
        lat.append(1000 * (time.perf_counter() - t))
        rec.append(len(set(got) & set(truth)) / k)
    recall = recall_summary(rec, k)

    src = led.put_source("smoke write target", f"bench://smoke/{uuid.uuid4()}", {"trust": "verified", "license": "internal"})
    led.close()
    bodies = [json.dumps({"vector": q.tolist(), "model": MODEL, "k": k, "policy": FILTER}).encode()
              for q in data.sample(200)]
    api = measure(1, "search", bodies, src, args, schema=SCHEMA)

    commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True).stdout.strip()
    return {
        "env": {"label": args.label, "commit": commit or None, "date": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "python": platform.python_version(), "machine": f"{platform.machine()} {platform.system()}",
                "postgres": versions["postgres"], "pgvector": versions["pgvector"],
                "chunks": args.chunks, "queries": args.queries, "seconds": args.seconds, "clients": args.clients,
                "index": {key: index.get(key) for key in ("m", "ef_construction") if key in index}},
        "metrics": {
            "ingest_chunks_per_s": ingest["chunks_per_s"],
            "search_p50_ms": round(pct(lat, 50), 2), "search_p95_ms": round(pct(lat, 95), 2),
            "recall@10": recall["recall@10"], "recall_ci95": recall["ci95"],
            "api_searches_per_s": api["ops_per_s"], "api_search_p50_ms": api["p50_ms"], "api_errors": api["errors"],
        },
        "detail": {"bulk_load_s": round(load_s, 1), "index_build_s": round(build_s, 1), "ingest": ingest, "api": api},
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--chunks", type=int, default=20_000)
    ap.add_argument("--queries", type=int, default=200)
    ap.add_argument("--seconds", type=float, default=10, help="the API load's duration")
    ap.add_argument("--clients", type=int, default=16, help="the API load's connections")
    ap.add_argument("--load-processes", type=int, default=2)
    ap.add_argument("--label", default=os.environ.get("RECEIPTDB_BENCH_LABEL") or platform.node().split(".")[0],
                    help="the hardware this runs on; picks the baseline (default: RECEIPTDB_BENCH_LABEL or the host name)")
    ap.add_argument("--baseline", default=None, help="baseline file (default: bench/baselines/smoke-<label>.json)")
    ap.add_argument("--write-baseline", action="store_true", help="store this run as the baseline instead of comparing")
    ap.add_argument("--tolerance", type=float, default=0.2, help="latency or throughput regression that fails, as a fraction")
    ap.add_argument("--recall-slack", type=float, default=0.01, help="recall below the baseline that fails")
    ap.add_argument("--out", default=None, help="where to write the run (default: bench/runs/smoke-<label>.json)")
    args = ap.parse_args()
    args.rate = None  # closed loop
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    baseline_path = Path(args.baseline) if args.baseline else BASELINES / f"smoke-{args.label}.json"
    out_path = Path(args.out) if args.out else RUNS / f"smoke-{args.label}.json"

    with run_lock():
        versions = preflight(need=("fastapi", "uvicorn"))
        result = measure_all(args, versions)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(result, indent=2))
    print(json.dumps({"env": result["env"], "metrics": result["metrics"]}, indent=2))
    if result["metrics"]["api_errors"]:
        print(f"FAIL: the API load saw {result['metrics']['api_errors']} errors")
        return 1
    if args.write_baseline:
        baseline_path.parent.mkdir(parents=True, exist_ok=True)
        baseline_path.write_text(json.dumps({"env": result["env"], "metrics": result["metrics"]}, indent=2))
        print(f"baseline written: {baseline_path}")
        return 0
    if not baseline_path.exists():
        print(f"no baseline at {baseline_path}: the gate isn't armed (store one with --write-baseline; "
              f"bench/baselines/README.md)")
        return 0
    baseline = json.loads(baseline_path.read_text())
    problems = compare(baseline["metrics"], result["metrics"], tolerance=args.tolerance, recall_slack=args.recall_slack)
    print(f"baseline: {baseline_path} ({baseline['env'].get('date')}, commit {baseline['env'].get('commit')})")
    if problems:
        print("FAIL: regressions against the baseline:\n  " + "\n  ".join(problems))
        return 1
    print("PASS: within the baseline's tolerance")
    return 0


if __name__ == "__main__":
    sys.exit(main())
