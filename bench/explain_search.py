"""One indexed search's plan as it ran, with `EXPLAIN (ANALYZE, BUFFERS)`'s detail, for an A/B arm's results (2026-11-05):
`bench.api_load --explain-search` runs it once after the samples, in its own process, which has the arm's settings
(run-all.sh's API_ENV reaches the step and its server alike). Usage on its own:
    python -m bench.explain_search [--schema receipt_bench_api] [--model MODEL] [--dim 384]

The plan is the one the search statement executed, prepared or not, through the same `Ledger.search_vector` the server
calls, as the bench key's caller (the single key: may bypass, the step's filter): `auto_explain` reports it to this
session as a notice (`log_level = notice`), so a generic plan (RECEIPTDB_SEARCH_GENERIC_PLAN) shows its parameters
(`$1`) where a custom plan shows the query's values. `LOAD 'auto_explain'` needs a superuser (the bench's database is
the container's); without one the result says why and the step goes on. `prepared` is the session's
`pg_prepared_statements` rows for the indexed search alone, with their generic and custom plan counts.
`auto_explain.log_settings` adds the planner settings that differ from their defaults (`plan_cache_mode`,
`enable_sort`; not pgvector's `hnsw.ef_search`, which isn't marked for EXPLAIN), so `breadth` records the search
breadth the search ran at and why (`Ledger._ann_breadth`: `corpus`, `setting` or `connection`), with the index's
`reltuples` it was picked from and the model's vectors at that moment: the api step explains after its write cells,
so its corpus is larger than `chunks`, and the breadth follows the index's `reltuples`, which the build sets and an
ANALYZE moves, not each write (2026-11-05: arms at 2,594-2,681 HNSW buffers and others at 349-625, the control among both)."""

import argparse
import json

import numpy as np

from receiptdb import Ledger, Policy
from receiptdb.ledger import Access

WARM = 6  # searches before the one explained: past psycopg's prepare threshold (5)
# The indexed search alone: its text joins the edges and matches the partial index's `NOT v.retired`, which neither
# the selectivity count, the exact fallback nor the unindexed candidates' statement has.
SEARCH_TEXT = "%JOIN edges ed ON ed.child = e.id%NOT v.retired%"


def _is_search(text: str) -> bool:
    return "JOIN edges ed ON ed.child = e.id" in text and "NOT v.retired" in text


def capture(schema: str, model: str, vectors: list, policy: Policy, k: int = 10) -> dict:
    """The plan of the last of WARM + 1 searches (each with its own vector), and the switches it ran under."""
    from receiptdb import config
    out: dict = {"switches": {name: bool(config.get(name)) for name in (
        "RECEIPTDB_SEARCH_FEWER_MESSAGES", "RECEIPTDB_SEARCH_GENERIC_PLAN", "RECEIPTDB_ANN_PIPELINE")}}
    led = Ledger.connect(schema=schema)
    try:
        led.access = Access(may_bypass=True, sees_withdrawn=True, admin=True)  # the single key's caller (server._access)
        notices: list[str] = []
        led.conn.add_notice_handler(lambda d: notices.append(d.message_primary or ""))
        try:
            led.conn.execute("LOAD 'auto_explain'")
        except Exception as e:  # noqa: BLE001 - not a superuser, or no auto_explain: recorded, the step goes on
            return {**out, "failed": f"LOAD 'auto_explain': {e}"}
        for i in range(WARM):
            led.search_vector(list(vectors[i % len(vectors)]), model, policy, k)
        cfg = led._search_cfg(model)
        ef, source = led._ann_breadth(cfg, model)
        breadth = {"ef_search": max(ef, k), "source": source, "index_reltuples": float(cfg.get("ann_rows") or -1),
                   "vectors": led.conn.execute("SELECT count(*) AS n FROM vectors WHERE model = %s",
                                               (model,)).fetchone()["n"]}
        for name, value in (("log_min_duration", "0"), ("log_analyze", "on"), ("log_buffers", "on"),
                            ("log_timing", "on"), ("log_settings", "on"), ("log_level", "notice"),
                            ("log_nested_statements", "off")):
            led.conn.execute(f"SET auto_explain.{name} = '{value}'")
        notices.clear()
        hits = led.search_vector(list(vectors[WARM % len(vectors)]), model, policy, k)
        plans = [n for n in notices if _is_search(n)]
        led.conn.execute("SET auto_explain.log_min_duration = -1")
        prepared = led.conn.execute(
            "SELECT generic_plans, custom_plans FROM pg_prepared_statements WHERE statement LIKE %s",
            (SEARCH_TEXT,)).fetchall()
        return {**out, "hits": len(hits), "breadth": breadth, "plan": plans[-1] if plans else None,
                **({} if plans else {"failed": "no search plan reported (not the indexed path?)"}),
                "prepared": [dict(r) for r in prepared]}
    finally:
        led.close()


def main() -> None:
    from .api_load import FILTER, SCHEMA
    from .bench import MODEL, Data
    ap = argparse.ArgumentParser()
    ap.add_argument("--schema", default=SCHEMA)
    ap.add_argument("--model", default=MODEL)
    ap.add_argument("--dim", type=int, default=384)
    args = ap.parse_args()
    vectors = Data("clustered", args.dim, np.random.default_rng(1)).sample(WARM + 1)
    print(json.dumps(capture(args.schema, args.model, vectors, Policy(**FILTER)), indent=2))


if __name__ == "__main__":
    main()
