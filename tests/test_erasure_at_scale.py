"""Erasure at scale, under live load (roadmap M2-18), at a size CI runs in seconds: a data subject spread over
10,100 records among 50,500, erased while writers ingest and searchers query, with the webhook delivered. The
full-size run is `python -m bench.erasure` (101,000 records among 505,000; docs/benchmarks.md).

The target, in both: the erasure and its webhook within ten minutes (GDPR allows a month), nothing about the
subject left, no erased record's vector left, and the load unharmed (no errors)."""

import psycopg
import pytest
from psycopg import sql

from receiptdb import Ledger
from tests.helpers import DSN

SCHEMA = "receipt_test_erasure_at_scale"


def test_a_subject_over_ten_thousand_records_is_erased_under_load_and_the_webhook_follows():
    try:
        psycopg.connect(DSN, connect_timeout=5).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    pytest.importorskip("numpy")  # the benchmark's corpus (CI has it through the LlamaIndex extra)
    from bench.erasure import erase_under_load
    out = erase_under_load(schema=SCHEMA, subject_docs=100, chunks_per_doc=50, background_docs=400, writers=2,
                           searchers=2, settle=2.0)
    led = Ledger.connect(schema=SCHEMA)
    led.conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(led.schema())))
    led.close()
    assert out["erase"]["records"] == out["corpus"]["subject_records"] == 10_100
    assert out["erase"]["records_left_about_the_subject"] == 0 and out["erase"]["vectors_left_of_erased_records"] == 0
    assert out["webhook"]["count_in_event"] == 10_100 and out["webhook"]["delivered_after_commit_s"] is not None
    assert out["load"]["errors"] == 0, out["load"]["first_errors"]
    assert out["load"]["during"]["write"]["per_second"] > 0          # writers kept writing while it ran
    assert out["met"] and out["erase"]["seconds"] + out["webhook"]["delivered_after_commit_s"] < 60
