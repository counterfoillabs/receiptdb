"""Blocker pass, check 2 (timing): search latency for very selective callers on the ANN path, which
rely on the exact fallback when the index scan comes back short. Run with the hunt runner:
    RECEIPTDB_HUNT=1 python -m tests.hunt.probe_selective_latency
Unconfirmed, laptop: an 8,011-embedding corpus, local Docker Postgres."""

import statistics
import time

from tests import isolation
from tests import test_ann_filters as T

isolation.install()


def main() -> None:
    gen = T.corpus.__wrapped__()  # the module fixture, called directly
    led = next(gen)
    q = T.EMB.embed("topic3 bucket")
    for stats in ("stale statistics", "after ANALYZE"):
        if stats == "after ANALYZE":
            led.conn.execute("ANALYZE records; ANALYZE vectors; ANALYZE edges")
        for name, policy, meta, readable in T.CASES:
            led.search_vector(q, T.EMB.model, policy, T.K, meta)  # warm up (and the selective-cache entry)
            lat = []
            for _ in range(15):
                t = time.perf_counter()
                led.search_vector(q, T.EMB.model, policy, T.K, meta)
                lat.append((time.perf_counter() - t) * 1000)
            print(f"{stats:17} {name:55} readable {readable:5}  p50 {statistics.median(lat):7.2f} ms  max {max(lat):7.2f} ms")
    led.close()
    isolation.drop_schemas()


if __name__ == "__main__":
    main()
