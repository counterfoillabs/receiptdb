"""Blocker pass, check 3: do hot queries regress under generic plans? psycopg prepares a statement after
five executions; Postgres may then plan it generically (plan_cache_mode = auto) regardless of the
parameters. Each operation runs 12 times on a fresh connection per mode; the last 6 runs (prepared) are
timed. Flags any operation whose generic-plan median is 5x or more its custom-plan median.
    RECEIPTDB_HUNT=1 python -m tests.hunt.probe_generic_plans
Unconfirmed, laptop: ~30k chunks, local Docker Postgres."""

import itertools
import statistics
import time
import uuid

from receiptdb import HashEmbedder, Ledger, Policy
from tests import isolation

isolation.install()

EMB = HashEmbedder("hash-bow@v1", dim=256)
SCHEMA = "receipt_test_hunt_plans"
BIG, SMALL = ("group:big",), ("group:small",)
RUNS, TIMED = 12, 6
MODES = ("auto", "force_custom_plan", "force_generic_plan")


def build() -> dict:
    led = Ledger.connect(schema=SCHEMA)
    led.init_schema(reset=True)
    big = {"trust": "verified", "license": "internal", "readers": list(BIG)}
    small = {"trust": "verified", "license": "internal", "readers": list(SMALL)}
    chunks = []
    for s in range(30):  # 30 sources x 1,000 chunks, readable by group:big
        src = led.put_source(f"source {s}", f"doc://s{s}", big)
        ids = led.derive_many([{"kind": "chunk", "payload": f"topic{i % 97} item{s}-{i}", "inputs": [src],
                                "transform": "split@1"} for i in range(1000)])
        led.embed_many(ids, EMB)
        chunks += ids
    src = led.put_source("small", "doc://small", small)  # 300 chunks readable by group:small (exact path)
    led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"small {i}", "inputs": [src], "transform": "split@1"}
                                    for i in range(300)]), EMB)
    targets = []
    for i in range(len(MODES) * RUNS):  # sources to retract, 200 descendants each
        src = led.put_source(f"retract {i}", f"doc://r{i}", big)
        ids = led.derive_many([{"kind": "chunk", "payload": f"r{i} {j}", "inputs": [src], "transform": "split@1"}
                               for j in range(100)])
        led.embed_many(ids, EMB)
        targets.append(f"doc://r{i}")
    led.create_ann_index(EMB.model, 256)
    led.conn.execute("ANALYZE")
    led.close()
    return {"chunks": chunks, "targets": iter(targets)}


def ops(data):
    q = EMB.embed("topic3 item")
    chunk_ids = itertools.cycle(data["chunks"])
    batches = itertools.cycle([data["chunks"][i:i + 200] for i in range(0, 20_000, 200)])
    return {
        "search_vector, ANN path": lambda led: led.search_vector(q, EMB.model, Policy(principals=BIG), 10),
        "search_vector, exact path": lambda led: led.search_vector(q, EMB.model, Policy(principals=SMALL), 10),
        "embed_many, all existing": lambda led: led.embed_many(next(batches), EMB),
        "derive_many, input check": lambda led: led.derive_many(
            [{"kind": "summary", "payload": f"s {uuid.uuid4()}", "inputs": [next(chunk_ids), next(chunk_ids)],
              "transform": "sum@1"} for _ in range(20)]),
        "get, with a policy": lambda led: led.get(next(chunk_ids), Policy(principals=BIG), exact=True),
        "list_records, with a policy": lambda led: led.list_records(kind="chunk", limit=50, policy=Policy(principals=BIG)),
        "retract, 200 descendants": lambda led: led.retract(next(data["targets"]), "probe"),
        "events feed": lambda led: led.events(ops=None, limit=100),
    }


def main() -> None:
    data = build()
    results = {}
    for name, op in ops(data).items():
        for mode in MODES:
            led = Ledger.connect(schema=SCHEMA)  # a fresh connection: nothing prepared yet
            led.conn.execute(f"SET plan_cache_mode = {mode}")
            lat = []
            for _ in range(RUNS):
                t = time.perf_counter()
                op(led)
                lat.append((time.perf_counter() - t) * 1000)
            prepared = led.conn.execute("SELECT count(*) AS n FROM pg_prepared_statements").fetchone()["n"]
            led.close()
            results[(name, mode)] = statistics.median(lat[-TIMED:])
            print(f"{name:30} {mode:19} p50 {results[(name, mode)]:8.2f} ms  (first {lat[0]:7.2f} ms; "
                  f"{prepared} prepared statements)", flush=True)
    print()
    for name in ops(data):
        g, c, a = results[(name, 'force_generic_plan')], results[(name, 'force_custom_plan')], results[(name, 'auto')]
        flag = "FLAG" if g >= 5 * c else "ok"
        print(f"{flag:4} {name:30} generic/custom {g / c:5.2f}x   auto/custom {a / c:5.2f}x")
    isolation.drop_schemas()


if __name__ == "__main__":
    main()
