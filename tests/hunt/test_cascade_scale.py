"""M2-05's scale check (ADR-0007): one source with a million descendants is retracted in one transaction within
the default ceiling, and the same cascade under a ceiling it can't meet fails cleanly, with nothing changed.
Minutes to run (the load is most of it), so it runs only with RECEIPTDB_HUNT=1, like the hunt's reproductions."""

import time

import psycopg
import pytest

from receiptdb import Ledger
from receiptdb.ledger import IMPACT_IDS, CascadeTimeoutError

N = 500_000  # chunks; with their embeddings, a million descendants
URI = "bench://fanout"


@pytest.fixture(scope="module")
def led():
    try:
        led = Ledger.connect(schema="receipt_hunt_cascade_scale")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    with led.conn.transaction(), led.conn.cursor() as cur:
        with cur.copy("COPY records (id, kind, payload, uri, transform, trust, license, license_rank, ai_generated, pii, "
                      "origins, embedding_model) FROM STDIN") as copy:
            copy.write_row(("s0", "source", "doc", URI, "source", 3, "internal", 0, False, False, [URI], None))
            for i in range(N):
                copy.write_row((f"c{i}", "chunk", f"chunk {i}", None, "split@1", 3, "internal", 0, False, False, [URI], None))
                copy.write_row((f"e{i}", "embedding", "", None, "embed:m", 3, "internal", 0, False, False, [URI], "m"))
        with cur.copy("COPY edges (child, parent) FROM STDIN") as copy:
            for i in range(N):
                copy.write_row((f"c{i}", "s0"))
                copy.write_row((f"e{i}", f"c{i}"))
    led.conn.execute("VACUUM ANALYZE records")
    led.conn.execute("VACUUM ANALYZE edges")
    yield led
    led.conn.execute("DROP SCHEMA receipt_hunt_cascade_scale CASCADE")
    led.close()


def active(led) -> int:
    return led.conn.execute("SELECT count(*) AS n FROM records WHERE status = 'active'").fetchone()["n"]


def test_a_million_descendants_fail_cleanly_under_a_ceiling_they_cant_meet(led):
    led.cascade_timeout = 1.0
    started = time.perf_counter()
    with pytest.raises(CascadeTimeoutError, match="nothing changed"):
        led.retract(URI, "withdrawn")
    assert time.perf_counter() - started < 10                      # the ceiling, plus the rollback
    assert active(led) == 2 * N + 1                                  # nothing changed


def test_a_million_descendants_are_retracted_within_the_default_ceiling(led):
    led.cascade_timeout = 600
    impact = led.retract(URI, "withdrawn")
    # M5-45: `count` is exact; `records` holds the first IMPACT_IDS, so a client never holds a million IDs
    assert impact.count == 2 * N + 1 and impact.passes == 1
    assert len(impact.records) == IMPACT_IDS and impact.records_truncated
    assert impact.seconds < 600 and active(led) == 0
    print(f"\nretract of {2 * N:,} descendants: {impact.seconds:.1f} s")
