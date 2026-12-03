"""The benchmark smoke gate's comparison and the harness's run lock (roadmap M1-23), without a database; and the
benchmark corpus's steady state (M5-33), with one."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

from bench import harness
from bench.harness import BenchmarkRefused, compare, recall_summary, run_lock

BASE = {"search_p50_ms": 2.0, "api_search_p50_ms": 12.0, "ingest_chunks_per_s": 4000.0, "api_searches_per_s": 800.0,
        "recall@10": 0.97}


def test_a_run_within_tolerance_passes():
    current = {**BASE, "search_p50_ms": 2.3, "api_searches_per_s": 700.0, "recall@10": 0.962}
    assert compare(BASE, current) == []


def test_each_regression_is_named():
    current = {"search_p50_ms": 2.5, "api_search_p50_ms": 12.0, "ingest_chunks_per_s": 3000.0, "api_searches_per_s": 800.0,
               "recall@10": 0.95}
    problems = compare(BASE, current)
    assert [p.split(":")[0] for p in problems] == ["search_p50_ms", "ingest_chunks_per_s", "recall@10 under the filter"]


def test_the_thresholds_are_the_workplans():
    # More than 20% worse fails; exactly 20% doesn't. Recall more than 0.01 below fails.
    assert compare(BASE, {**BASE, "search_p50_ms": 2.4}) == []
    assert compare(BASE, {**BASE, "search_p50_ms": 2.41}) != []
    assert compare(BASE, {**BASE, "api_searches_per_s": 640.0}) == []
    assert compare(BASE, {**BASE, "api_searches_per_s": 639.0}) != []
    assert compare(BASE, {**BASE, "recall@10": 0.96}) == []
    assert compare(BASE, {**BASE, "recall@10": 0.955}) != []
    assert compare(BASE, {**BASE, "recall@10": 0.955}, recall_slack=0.02) == []
    assert compare(BASE, {**BASE, "search_p50_ms": 2.9}, tolerance=0.5) == []


def test_a_metric_the_run_didnt_measure_is_a_problem():
    current = {k: v for k, v in BASE.items() if k != "recall@10"}
    assert compare(BASE, current) == ["recall@10: in the baseline but not measured by this run"]
    # But a metric the baseline lacks is simply not gated.
    assert compare({"search_p50_ms": 2.0}, BASE) == []


def test_recall_summary_carries_its_uncertainty():
    out = recall_summary([1.0] * 190 + [0.9] * 10, 10)
    assert out == {"recall@10": 0.995, "ci95": 0.003, "queries": 200}
    assert recall_summary([0.5], 10)["ci95"] == 1.0  # one query says nothing about the spread


def test_the_lock_refuses_a_second_run(tmp_path, monkeypatch):
    monkeypatch.setattr(harness, "RUNS", tmp_path)
    monkeypatch.setattr(harness, "LOCK", tmp_path / ".lock")
    monkeypatch.delenv("RECEIPTDB_BENCH_LOCK_HELD", raising=False)
    with run_lock():
        assert str(os.getpid()) in (tmp_path / ".lock").read_text()
        with pytest.raises(BenchmarkRefused, match="another benchmark holds"):
            with run_lock():
                pass
        # A step of run-all.sh, which holds the lock for the whole run, doesn't take it again.
        monkeypatch.setenv("RECEIPTDB_BENCH_LOCK_HELD", "1")
        with run_lock():
            pass
        monkeypatch.delenv("RECEIPTDB_BENCH_LOCK_HELD")
    with run_lock():  # released
        pass
    assert (tmp_path / ".lock").read_text() == ""


def test_the_lock_is_released_when_the_holder_dies(tmp_path, monkeypatch):
    monkeypatch.setattr(harness, "RUNS", tmp_path)
    monkeypatch.setattr(harness, "LOCK", tmp_path / ".lock")
    monkeypatch.delenv("RECEIPTDB_BENCH_LOCK_HELD", raising=False)
    code = (f"import pathlib, time; from bench import harness; harness.RUNS = pathlib.Path({str(tmp_path)!r}); "
            "harness.LOCK = harness.RUNS / '.lock'; cm = harness.run_lock(); cm.__enter__(); print('held', flush=True); time.sleep(60)")
    holder = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, text=True, cwd=os.getcwd())
    try:
        assert holder.stdout.readline().strip() == "held"
        with pytest.raises(BenchmarkRefused):
            with run_lock():
                pass
        holder.kill()
        holder.wait()
        with run_lock():  # the kernel released it with the process
            pass
    finally:
        holder.kill()


def test_leftover_servers_are_found_by_pid_and_only_ours_are_killed(tmp_path, monkeypatch):
    monkeypatch.setattr(harness, "PIDS", tmp_path / "pids")
    # A process of ours (its command line names receiptdb), one that is not, and one that is gone. Each says it is
    # running before the PIDs are read: just after `Popen` returns, Linux's /proc/<pid>/cmdline can read empty (about
    # one in 200; finding G-29), and an empty command line is no one's, so nothing is said of it.
    sleeper = "import time; print('up', flush=True); time.sleep(60)"
    ours = subprocess.Popen([sys.executable, "-c", sleeper + "  # receiptdb.server, as uvicorn runs it"],
                            stdout=subprocess.PIPE, text=True)
    theirs = subprocess.Popen([sys.executable, "-c", sleeper], stdout=subprocess.PIPE, text=True)
    try:
        assert ours.stdout.readline().strip() == theirs.stdout.readline().strip() == "up"
        with harness.track_pid(ours.pid, "test server"), harness.track_pid(theirs.pid, "someone else"):
            (tmp_path / "pids" / "999999").write_text("long gone")
            done = harness.kill_tracked()
            assert f"terminated {ours.pid} (test server)" in done
            assert any(line.startswith(f"left {theirs.pid} alone") for line in done)
            assert ours.wait(timeout=10) != 0 and theirs.poll() is None
            assert not list((tmp_path / "pids").glob("*"))  # every record is gone, live or not
    finally:
        theirs.kill()
        ours.kill()


def test_a_repeat_run_gets_a_name_of_its_own(tmp_path, monkeypatch):
    # M3-30: a second run on the same date, commit and topology never reuses the first's directory.
    monkeypatch.setattr(harness, "RUNS", tmp_path)
    base = "2026-10-02-359ca19-two-machines"
    assert harness.run_name(base) == base
    (tmp_path / f"{base}-progress.log").write_text("")
    assert harness.run_name(base) == f"{base}.2"
    (tmp_path / f"{base}.2-default").mkdir()
    assert harness.run_name(base) == f"{base}.3"
    # A fetched run whose name is taken here becomes the next free one, not <name>.2.2.
    assert harness.run_name(f"{base}.2") == f"{base}.3"
    # A fetched run keeps its name when that is free here, even the bare one (Y-1: it was renamed to the bare name,
    # whose results an operator may already have kept).
    assert harness.run_name(f"{base}.4") == f"{base}.4"
    assert harness.run_name("2026-10-02-359ca19-one-machine.2") == "2026-10-02-359ca19-one-machine.2"
    # Another topology, or a prefix of this name, is not a repeat.
    assert harness.run_name("2026-10-02-359ca19-one-machine") == "2026-10-02-359ca19-one-machine"


def test_a_run_not_fetched_is_named_and_the_running_one_left_alone(tmp_path, monkeypatch):
    monkeypatch.setattr(harness, "RUNS", tmp_path)
    monkeypatch.setattr(harness, "LOCK", tmp_path / ".lock")
    monkeypatch.delenv("RECEIPTDB_BENCH_LOCK_HELD", raising=False)
    assert harness.unfetched() == []
    for name in ("a", "b", "c"):
        (tmp_path / f"{name}-progress.log").write_text("")
    (tmp_path / "a.fetched").touch()
    (tmp_path / "smoke.json").write_text("{}")  # not a run-all run
    assert harness.unfetched() == ["b", "c"]
    (tmp_path / "LATEST").write_text("c\n")
    assert harness.unfetched(skip_running=True) == ["b", "c"]  # nothing holds the lock: c finished
    with run_lock():  # c still going
        assert harness.unfetched(skip_running=True) == ["b"]
        assert harness.unfetched() == ["b", "c"]


def _manifest(root, paths):
    import hashlib
    lines = [f"{hashlib.sha256((root / p).read_bytes()).hexdigest()}  ./{p}" for p in paths]
    (root / ".shipped").write_text("\n".join(lines) + "\n")


def test_a_file_changed_since_the_deploy_is_named(tmp_path):
    for p in ("bench/run-all.sh", "bench/scale.py", "receiptdb/ledger.py", "COMMIT"):
        (tmp_path / p).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / p).write_text(p)
    assert harness.shipped_changes(tmp_path) is None  # no manifest: unknown, not "none"
    _manifest(tmp_path, ["bench/run-all.sh", "bench/scale.py", "receiptdb/ledger.py", "COMMIT"])
    assert harness.shipped_changes(tmp_path) == []
    # What the run and the setup write is not a change.
    for p in ("bench/runs/x-default/results-scale.json", "bench/runs/x-progress.log", "bench/__pycache__/scale.pyc",
              "receiptdb/__pycache__/ledger.cpython-312.pyc", "receiptdb.egg-info/PKG-INFO", ".venv/bin/python",
              "bench/results-scale.json"):
        (tmp_path / p).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / p).write_text("x")
    assert harness.shipped_changes(tmp_path) == []
    # 2026-10-02: run-all.sh changed and a new step copied over by hand, under a COMMIT that named neither.
    (tmp_path / "bench/run-all.sh").write_text("changed")
    (tmp_path / "bench/events_retention.py").write_text("new")
    (tmp_path / "receiptdb/ledger.py").unlink()
    assert harness.shipped_changes(tmp_path) == ["bench/events_retention.py", "bench/run-all.sh", "receiptdb/ledger.py"]
    # 2026-10-30: a copy of the virtualenv (bench/venv-before.sh's) shipped in the manifest is not code either.
    (tmp_path / ".venv-before/bin/activate").parent.mkdir(parents=True)
    (tmp_path / ".venv-before/bin/activate").write_text("x")
    _manifest(tmp_path, ["bench/run-all.sh", "bench/scale.py", ".venv-before/bin/activate"])
    (tmp_path / ".venv-before/bin/activate").unlink()
    assert harness.shipped_changes(tmp_path) == ["bench/events_retention.py"]


def test_the_changed_files_line_names_twenty_and_counts_the_rest():
    names = [f"bench/s{i:02}.py" for i in range(25)]
    assert harness._describe_changes([]) == "changed since bench/deploy.sh: 0 files"
    assert harness._describe_changes(names[:20]) == f"changed since bench/deploy.sh: 20 files ({', '.join(names[:20])})"
    assert harness._describe_changes(names) == (
        f"changed since bench/deploy.sh: 25 files ({', '.join(names[:20])}, and 5 more)")


def test_the_harness_scripts_parse():
    root = Path(__file__).parent.parent
    for script in ("bench/run-all.sh", "bench/deploy.sh", "bench/fetch.sh"):
        subprocess.run(["bash", "-n", str(root / script)], check=True)


@pytest.mark.parametrize("flush", [True, False])
def test_bulk_load_leaves_the_acl_index_flushed(flush):
    """M5-33, M5-43: `bulk_load` merges the ACL index's pending list after the load, as a batch write does at its
    end, so `bench.restricted`, `bench.realism` and the api step measure the state a batch leaves whatever autovacuum
    did. With `fastupdate` on (migration 0027's setting) the load's entries would wait in the list; with
    `flush=False` (the state an unmerged load leaves) they do."""
    import numpy as np
    import psycopg

    from bench.bench import Data, bulk_load
    from receiptdb import Ledger
    from tests.helpers import gin_pending_pages
    try:
        led = Ledger.connect(schema="receipt_test_bench_flush")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    try:
        led.init_schema(reset=True)
        led.conn.execute("ALTER INDEX records_acl_principals_idx RESET (fastupdate)")
        bulk_load(led, Data("uniform", 8, np.random.default_rng(0)), 2_000, groups=10, flush=flush)
        pending = gin_pending_pages(led)
        assert (pending == 0) if flush else (pending > 0), pending
    finally:
        led.close()
