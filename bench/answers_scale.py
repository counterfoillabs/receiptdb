"""Answers at scale: exporting every answer receipt, retracting sources under many answers, and the follow-ups
(the laptop figures of 2026-09-28, re-measured on servers).

    python -m bench.answers_scale [--answers 1000000] [--passages 10000] [--passages-per-source 10] [--inputs 2]
                                  [--retract-sources 10] [--followups-limit 5000]
                                  [--parts export retract followups] [--unprepared]
                                  [--out bench/results-answers-scale.json]

Loads, with COPY, `passages` chunks under `passages / passages-per-source` sources (1,000 sources of 10 passages by
default), and `answers` answers, each built on `inputs` distinct passages drawn at random, shaped as
`Ledger.record_answer` writes them: kind `answer`, the payload "<asker> asked: <question>\\nA: <answer>\\nat: <time>",
`meta` with asked_by / question / answer / answered_at, `ai_generated`, the asker as a data subject (`user:<n>`, one of
10,000 askers), the sources' URIs as origins, an edge to each input passage, and created times spread over a year
(oldest first). The `derive` events record_answer would also write are left out: no part reads them. Then VACUUM
ANALYZE and a CHECKPOINT where the role may run one; none of that is timed.

export     `Ledger.audit_answers()` over every answer (what `receipt audit` writes, a JSON line each, lineage down to
           the sources): time, receipts and bytes (the lines are counted, not written to disk).
retract    `Ledger.retract(uri)` of `retract-sources` sources (the first ones), one call each: the total time, each
           call's, and the answers they flagged (distinct answers now retracted; about 1 - (1 - 10/1000)^2, 2% of
           the answers, at the defaults: the laptop's 10 sources flagged 18,000 of 1,000,000).
followups  `Ledger.followups(limit=followups_limit)` after the retractions (runs them untimed when `retract` isn't
           among the parts): the time and the answers returned.

`--unprepared` runs every part on a connection that prepares nothing (`prepare_threshold = None`), which is what the
API's connections do behind a transaction-mode pooler (RECEIPTDB_POOLER=transaction): every statement is parsed and
planned each time it is sent. Only that changes: the connection is still this process's direct one, with no pooler in
the path and no HTTP, so the figure is the cost of going without prepared statements, not of a pooler's hop. The
output records `"prepared": false` (true otherwise).

Pass smaller numbers for a quick run (`--answers 20000 --passages 500`). Writes `--out` (JSON) with the environment.
No Enterprise feature is used.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import psycopg

from receiptdb import Ledger
from receiptdb.labels import LICENSE_RANKS

from .harness import preflight, run_lock

SCHEMA = "receipt_bench_answers_scale"
OUT = Path(__file__).parent / "results-answers-scale.json"
PARTS = ("export", "retract", "followups")
ASKERS = 10_000
SPAN = timedelta(days=365)  # the answers' created times, oldest first


def rid(*parts) -> str:
    return hashlib.sha256(":".join(map(str, parts)).encode()).hexdigest()


def uri(s: int) -> str:
    return f"wiki://policies/{s}"


def load(led: Ledger, answers: int, passages: int, per_source: int, inputs: int, rng) -> dict:
    """COPY the corpus in: sources, passages and answers with their edges."""
    sources = -(-passages // per_source)
    start = datetime.now(timezone.utc) - SPAN - timedelta(days=1)
    step = SPAN / max(answers, 1)
    lic = LICENSE_RANKS["internal"]
    # Each answer's inputs: `inputs` distinct passages (an offset walk from a random first one).
    picks = np.empty((answers, inputs), dtype=np.int64)
    picks[:, 0] = rng.integers(0, passages, answers)
    for j in range(1, inputs):
        picks[:, j] = (picks[:, 0] + rng.choice(np.arange(1, passages), (answers,))) % passages
    for j in range(2, inputs):  # rare clashes among later picks: nudged until distinct
        clash = (picks[:, j:j + 1] == picks[:, :j]).any(axis=1)
        while clash.any():
            picks[clash, j] = (picks[clash, j] + 1) % passages
            clash = (picks[:, j:j + 1] == picks[:, :j]).any(axis=1)
    cols = ("kind, id, payload, uri, transform, subjects, origins, trust, license, license_rank, ai_generated, pii, "
            "acl, own_labels, meta, created_at")
    with led.conn.transaction(), led.conn.cursor() as cur:
        with cur.copy(f"COPY records ({cols}) FROM STDIN") as copy:
            for s in range(sources):
                copy.write_row(("source", rid("s", s), f"Policy document {s}: the full text.", uri(s), "source", [],
                                [uri(s)], 3, "internal", lic, False, False, "[]",
                                json.dumps({"trust": "verified", "license": "internal"}), "{}", start))
            for p in range(passages):
                copy.write_row(("chunk", rid("c", p), f"Passage {p % per_source} of policy {p // per_source}: "
                                f"what applies to case {p}.", None, "split@1", [], [uri(p // per_source)], 3,
                                "internal", lic, False, False, "[]", "{}", "{}", start))
        with cur.copy("COPY edges (child, parent) FROM STDIN") as copy:
            for p in range(passages):
                copy.write_row((rid("c", p), rid("s", p // per_source)))
        with cur.copy(f"COPY records ({cols}) FROM STDIN") as copy:
            for a in range(answers):
                asked_by = f"user:{a % ASKERS}"
                at = (start + timedelta(days=1) + step * a).isoformat()
                q, ans = f"What does policy {picks[a, 0] // per_source} say about case {a}?", \
                    f"Case {a} falls under passage {picks[a, 0] % per_source}; see the cited policies."
                meta = {"asked_by": asked_by, "question": q, "answer": ans, "answered_at": at}
                origins = sorted({uri(int(p) // per_source) for p in picks[a]})
                copy.write_row(("answer", rid("a", a), f"{asked_by} asked: {q}\nA: {ans}\nat: {at}", None, "llm@1",
                                [asked_by], origins, 3, "internal", lic, True, False, "[]",
                                '{"ai_generated": true}', json.dumps(meta), at))
        with cur.copy("COPY edges (child, parent) FROM STDIN") as copy:
            for a in range(answers):
                for p in picks[a]:
                    copy.write_row((rid("a", a), rid("c", int(p))))
    for t in ("records", "edges", "status_history"):
        led.conn.execute(f"VACUUM ANALYZE {t}")
    try:
        led.conn.execute("CHECKPOINT")
        checkpoint = True
    except psycopg.Error:  # not superuser nor pg_checkpoint
        checkpoint = False
    bytes_ = led.conn.execute("SELECT pg_total_relation_size('records') + pg_total_relation_size('edges') AS b"
                              ).fetchone()["b"]
    return {"answers": answers, "passages": passages, "sources": sources, "inputs_per_answer": inputs,
            "records": sources + passages + answers, "table_bytes": bytes_, "checkpoint": checkpoint}


def export(led: Ledger) -> dict:
    t, n, size = time.perf_counter(), 0, 0
    for rec in led.audit_answers():
        size += len(json.dumps(rec)) + 1  # a line of `receipt audit`
        n += 1
    s = time.perf_counter() - t
    return {"seconds": round(s, 2), "receipts": n, "bytes": size, "per_second": round(n / max(s, 1e-9))}


def retract(led: Ledger, sources: int) -> dict:
    calls, t = [], time.perf_counter()
    for s in range(sources):
        c = time.perf_counter()
        imp = led.retract(uri(s), "source withdrawn")
        calls.append({"seconds": round(time.perf_counter() - c, 2), "records": imp.count,
                      "answers": imp.by_kind.get("answer", 0)})
    s = time.perf_counter() - t
    flagged = led.conn.execute("SELECT count(*) AS n FROM records WHERE kind = 'answer' AND status = 'retracted'"
                               ).fetchone()["n"]
    return {"seconds": round(s, 2), "sources": sources, "answers_flagged": flagged, "calls": calls}


def followups(led: Ledger, limit: int) -> dict:
    t = time.perf_counter()
    got = led.followups(limit=limit)
    return {"seconds": round(time.perf_counter() - t, 3), "limit": limit, "returned": len(got)}


def settings(led: Ledger) -> dict:
    """The server settings these timings lean on (run-all's default pass has `jit` on, its tuned pass off)."""
    return {r["name"]: r["setting"] for r in led.conn.execute(
        "SELECT name, setting FROM pg_settings WHERE name = ANY(%s)",
        (["jit", "shared_buffers", "work_mem", "synchronous_commit", "max_parallel_workers_per_gather"],))}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--answers", type=int, default=1_000_000)
    ap.add_argument("--passages", type=int, default=10_000)
    ap.add_argument("--passages-per-source", type=int, default=10)
    ap.add_argument("--inputs", type=int, default=2, help="passages each answer is built on")
    ap.add_argument("--retract-sources", type=int, default=10)
    ap.add_argument("--followups-limit", type=int, default=5000)
    ap.add_argument("--parts", nargs="+", default=list(PARTS), choices=PARTS)
    ap.add_argument("--seed", type=int, default=0)
    ap.add_argument("--unprepared", action="store_true",
                    help="prepare nothing (prepare_threshold = None), as the API does behind a transaction-mode pooler; "
                         "the connection stays direct")
    ap.add_argument("--out", default=str(OUT))
    args = ap.parse_args()
    if not 1 <= args.inputs < args.passages:
        ap.error("--inputs must be at least 1 and fewer than --passages")
    with run_lock():
        env = preflight(need=("numpy",))
        led = Ledger.connect(schema=SCHEMA)
        if args.unprepared:
            led.conn.prepare_threshold = None
        led.init_schema(reset=True)
        t = time.perf_counter()
        corpus = load(led, args.answers, args.passages, args.passages_per_source, args.inputs,
                      np.random.default_rng(args.seed))
        corpus["load_s"] = round(time.perf_counter() - t, 1)
        corpus["how"] = "COPY of records and edges, then VACUUM ANALYZE"
        print(json.dumps({"corpus": corpus}), flush=True)
        out: dict = {"corpus": corpus, "prepared": led.conn.prepare_threshold is not None}
        if "export" in args.parts:
            out["export"] = export(led)
            print(json.dumps({"export": out["export"]}), flush=True)
        if "retract" in args.parts or "followups" in args.parts:
            r = retract(led, args.retract_sources)
            if "retract" in args.parts:
                out["retract"] = r
                print(json.dumps({"retract": {k: v for k, v in r.items() if k != "calls"}}), flush=True)
            else:
                out["retract_untimed"] = {"answers_flagged": r["answers_flagged"]}
        if "followups" in args.parts:
            out["followups"] = followups(led, args.followups_limit)
        out["environment"] = {**env, "cpus": os.cpu_count(), "platform": platform.platform(),
                              "python": platform.python_version(), **settings(led)}
        led.conn.execute(f"DROP SCHEMA {SCHEMA} CASCADE")
        led.close()
    print(json.dumps(out, indent=2, default=str))
    Path(args.out).write_text(json.dumps(out, indent=2, default=str))


if __name__ == "__main__":
    main()
