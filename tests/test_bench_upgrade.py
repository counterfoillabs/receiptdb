"""The upgrade benchmark's harness (`bench/upgrade.py`, roadmap M1-05), without the release's load: `--events`' default
(event-sized migrations run with data from 1M chunks), and the probes polled through the migrations, each keeping its
longest wait and counting the polls that failed, on the 0.3.1 schema the benchmark starts from and on the current one."""

import threading

import psycopg
import pytest

from bench import upgrade


@pytest.mark.parametrize("chunks, given, expected", [
    (10_000, None, 0), (999_999, None, 0), (1_000_000, None, 100_000), (10_000_000, None, 1_000_000),
    (10_000_000, 0, 0), (10_000, 5_000, 5_000)])
def test_events_default_to_one_per_ten_chunks_from_a_million(chunks, given, expected):
    assert upgrade.default_events(chunks, given) == expected


def test_the_probes_cover_reads_and_writes_of_records_events_and_a_vector_search():
    assert set(upgrade.PROBES) == {"read_records_s", "write_records_s", "write_events_s", "search_vectors_s"}
    assert upgrade.PROBES["write_records_s"].startswith("INSERT INTO records")
    assert "FROM vectors" in upgrade.PROBES["search_vectors_s"] and "LIMIT 500" in upgrade.PROBES["search_vectors_s"]


class _Conn:
    """A connection whose statements succeed or raise in turn; the probe stops after the last."""

    def __init__(self, outcomes, stop):
        self.outcomes, self.stop = list(outcomes), stop

    def transaction(self, force_rollback=False):
        import contextlib
        return contextlib.nullcontext()

    def execute(self, _sql):
        ok = self.outcomes.pop(0)
        if not self.outcomes:
            self.stop.set()
        if ok is None:  # a poll that queues behind a lock, then fails: the table replaced under it
            import time
            time.sleep(0.2)
            ok = False
        if not ok:
            raise psycopg.errors.UndefinedTable("a table being replaced")


def test_a_failed_poll_is_counted_and_times_no_wait():
    stop, worst, errors = threading.Event(), {}, {}
    upgrade.probe("SELECT 1", stop, worst, "k", errors, conn=_Conn([False, False, False], stop))
    assert errors == {"k": 3} and "k" not in worst           # a probe that only fails reports no wait, and says so
    stop, errors = threading.Event(), {}
    upgrade.probe("SELECT 1", stop, worst, "k", errors, conn=_Conn([True, False], stop))
    assert errors == {"k": 1} and worst["k"] >= 0.0          # a poll that succeeded is timed


@pytest.fixture
def ledger_schema():
    from receiptdb import Ledger
    try:
        led = Ledger.connect(schema="receipt_test_bench_upgrade")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def test_every_probe_runs_on_the_current_schema(ledger_schema):
    """Each probe's statement runs (rolled back) on a current ledger with a vector stored: none fails at every poll."""
    from receiptdb import HashEmbedder
    led = ledger_schema
    src = led.put_source("probe text", "doc://probe", {"trust": "verified", "license": "internal"})
    led.embed(led.derive("chunk", "probe text", [src], "chunk@1"), HashEmbedder())
    for key, text in upgrade.PROBES.items():
        with led.conn.transaction(force_rollback=True):
            led.conn.execute(text)


def test_a_poll_that_waits_and_then_fails_keeps_its_wait():
    """Fable's read of GK-7's bench: a poll blocked on a migration's lock that then errors still waited; its time is kept
    in `failed`, apart from the successful polls' waits, so the longest wait doesn't vanish into an error count."""
    stop, worst, errors, failed = threading.Event(), {}, {}, {}
    upgrade.probe("SELECT 1", stop, worst, "k", errors, conn=_Conn([True, None, False], stop), failed=failed)
    assert errors == {"k": 2} and failed["k"] >= 0.2 and worst["k"] < 0.2, (worst, failed)
