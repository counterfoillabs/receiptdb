"""bench/run-all.sh's environment.txt and its switch for pg_stat_statements (roadmap P21, CQ-3, M4-41): the statement
round trip and the venv's versions a pair-to-pair comparison of small statements reads beside its figures, and the
refusals that keep `STATEMENTS=0` to the default pass. From M4-50 (P28, DI-1) the write round trip and each machine's
per-call costs: what a pair's one-at-a-time figures turn on besides the code."""

import os
import re
import subprocess
import sys
from pathlib import Path

import psycopg
import pytest

from bench import harness
from bench.harness import client_environment, machine_costs
from tests.helpers import DSN

ROOT = Path(__file__).parent.parent


def test_the_round_trip_and_the_venv_are_recorded():
    dsn = DSN
    trip, write, venv = client_environment(dsn, calls=200, warmup=5, writes=50)
    m = re.fullmatch(r"statement round trip \(SELECT 1 through psycopg, autocommit, 200 calls after 5\): "
                     r"p50 (\d+\.\d{3}) ms, p95 (\d+\.\d{3}) ms", trip)
    assert m, trip
    p50, p95 = float(m[1]), float(m[2])
    assert 0 < p50 <= p95
    m = re.fullmatch(r"write round trip \(one-row INSERT, autocommit, 50 calls after 10\): "
                     r"p50 (\d+\.\d{3}) ms, p95 (\d+\.\d{3}) ms", write)
    assert m, write
    assert 0 < float(m[1]) <= float(m[2])
    with psycopg.connect(dsn) as conn:  # this run's scratch table is dropped (another run's leftover isn't ours: DS-1)
        assert conn.execute("SELECT count(*) FROM pg_class WHERE relname = %s",
                            (f"bench_write_probe_{os.getpid()}",)).fetchone()[0] == 0
    assert venv.startswith("venv: python 3.")
    for dist in ("psycopg 3.", "psycopg-binary ", "psycopg-c ", "numpy "):
        assert f"; {dist}" in venv, venv
    assert re.search(r"; psycopg's implementation (binary|c|python), libpq \d+\.\d+$", venv), venv


def test_a_failing_write_probe_is_its_error_line():
    # The scratch table can't be created (here: it exists): the write's line says why, the rest is still recorded.
    dsn = DSN
    table = f"bench_write_probe_{os.getpid()}"
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(f"CREATE TABLE {table} (n int)")
        try:
            trip, write, venv = client_environment(dsn, calls=10, warmup=1, writes=10)
            assert conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0] == 0  # nothing written into it
        finally:
            conn.execute(f"DROP TABLE {table}")
    assert trip.startswith("statement round trip (SELECT 1"), trip
    assert write.startswith("write round trip (one-row INSERT, autocommit, 10 calls after 10): failed: DuplicateTable: "), write
    assert venv.startswith("venv: python 3.")


def test_a_lost_connection_still_drops_the_scratch_table():
    # DS-1: the probe's connection closed after its first warm-up INSERT; the drop on it fails, so the table is dropped
    # on a connection of its own and the line is the lost connection's error.
    dsn = DSN

    class ClosedMidProbe:
        def __init__(self, conn):
            self.conn, self.inserts = conn, 0

        def execute(self, query, *args):
            if query.startswith("INSERT"):
                self.inserts += 1
                if self.inserts == 2:
                    self.conn.close()
            return self.conn.execute(query, *args)

    with psycopg.connect(dsn, autocommit=True) as conn:
        write = harness._write_round_trip(ClosedMidProbe(conn), dsn, writes=10)
    assert write == ("write round trip (one-row INSERT, autocommit, 10 calls after 10): "
                     "failed: OperationalError: the connection is closed"), write
    with psycopg.connect(dsn) as conn:
        assert conn.execute("SELECT count(*) FROM pg_class WHERE relname = %s",
                            (f"bench_write_probe_{os.getpid()}",)).fetchone()[0] == 0


def test_the_machine_costs_are_recorded():
    lines = machine_costs(syscalls=1000, tcp=50, pipe=50, fsyncs=5)
    number = r"\d+\.\d"
    for pattern in (r"syscall \(getpid, 1000 calls\): \d+ ns each",
                    rf"loopback TCP round trip \(1 byte, 50 calls\): p50 {number} µs, p95 {number} µs",
                    rf"pipe round trip between two threads \(1 byte, 50 calls\): p50 {number} µs, p95 {number} µs",
                    rf"fsync of 4 KB \(5 calls, a temporary file under bench/\): p50 {number}{{3}} ms, p95 {number}{{3}} ms"):
        assert any(re.fullmatch(pattern, line) for line in lines), (pattern, lines)
    linux = [line for line in lines if line.startswith(("clock source: ", "/proc/stat: ", "mitigation"))]
    if sys.platform == "linux":
        assert all(": failed: " not in line for line in linux), linux
        assert re.fullmatch(r"/proc/stat: since boot steal \d+\.\d\d%, iowait \d+\.\d\d%; "
                            r"during the probes steal \d+\.\d\d%, iowait \d+\.\d\d%", linux[1]), linux
        assert any(line.startswith("mitigation spectre_v2: ") for line in linux), linux
    else:  # the laptop: each its error, nothing raised
        assert [line.split(": failed: ")[0] for line in linux] == ["clock source", "/proc/stat", "mitigations"], linux


def test_a_failing_probe_is_its_error_line(monkeypatch):
    def refuse(fd):
        raise OSError("refused")

    with monkeypatch.context() as m:
        m.setattr(harness.os, "fsync", refuse)
        lines = machine_costs(syscalls=100, tcp=10, pipe=10, fsyncs=3)
    assert "fsync of 4 KB (3 calls, a temporary file under bench/): failed: OSError: refused" in lines
    assert lines[0].startswith("syscall (getpid, 100 calls): ")  # the others ran
    assert any(line.startswith("pipe round trip between two threads") and "failed" not in line for line in lines)


def test_a_silent_echo_is_a_timeout_not_a_stalled_run(monkeypatch):
    # DS-3: the echoing thread ends at once, so no byte comes back; each loopback probe waits its bound and is its
    # error line, and the probes after it still run.
    real = harness._ping_pong

    def silent(calls, send, receive, close, echo, bound):
        return real(calls, send, receive, close, lambda: None, bound)

    with monkeypatch.context() as m:
        m.setattr(harness, "_ping_pong", silent)
        lines = machine_costs(syscalls=100, tcp=10, pipe=10, fsyncs=3, bound=0.2)
    assert "loopback TCP round trip (1 byte, 10 calls): failed: TimeoutError: timed out" in lines, lines
    assert "pipe round trip between two threads (1 byte, 10 calls): failed: TimeoutError: timed out" in lines, lines
    assert any(line.startswith("fsync of 4 KB (3 calls") and "failed" not in line for line in lines), lines


def test_the_costs_run_as_a_script_with_the_stdlib_alone():
    # The database machine's leg (run-all.sh over DB_SSH): its system python, no venv. -I -S: no site-packages at all.
    r = subprocess.run([sys.executable, "-I", "-S", "bench/harness.py", "costs"], cwd=ROOT,
                       capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    assert r.stdout.startswith("syscall (getpid, 200000 calls): "), r.stdout
    assert "fsync of 4 KB (200 calls" in r.stdout


def test_environment_records_the_costs_for_each_machine():
    # The function's text: the database machine's costs under its heading, this machine's once in either topology.
    text = (ROOT / "bench/run-all.sh").read_text()
    body = text[text.index("environment() {"):text.index("index_usage() {")]
    remote = body[body.index('echo "--- database machine"'):body.index('echo "--- this machine"')]
    assert 'db "python3 bench/harness.py costs" ||' in remote
    assert body.count("$PY bench/harness.py costs ||") == 1
    assert body.index("$PY bench/harness.py costs") > body.index("    fi\n")


@pytest.mark.parametrize("passes, value, refusal", [
    ("", "0", "STATEMENTS=0 is for the default pass"),  # both passes, the default
    ("default tuned", "0", "STATEMENTS=0 is for the default pass"),
    ("default", "2", "STATEMENTS is 0 or 1, not '2'"),
])
def test_statements_off_is_the_default_pass_alone(passes, value, refusal):
    # Refused before the lock and the preflight: nothing runs, nothing is started.
    r = subprocess.run(["bash", str(ROOT / "bench/run-all.sh"), *([passes] if passes else [])],
                       env={**os.environ, "STATEMENTS": value}, capture_output=True, text=True, timeout=30)
    assert r.returncode == 1
    assert refusal in r.stderr, r.stderr


# The database machine before a pass's first step (2026-11-03, CCX53: docker-compose.yml's ~20 test sidecars ran there,
# inside every DB CPU figure): db_host_record from run-all.sh with compose, db and refuse stubbed; no Docker, no database.
_HOST_STUBS = r'''
refuse() { echo "benchmark refused: $*" >&2; exit 1; }
compose() { [ "$2 $3 $4" = "ps -q postgres" ] && printf '%s' "$PG_ID"; }
db() {
  case "$*" in
    "docker ps -q --no-trunc") printf '%s\n' $RUNNING ;;
    "docker ps --format"*) for id in $RUNNING; do echo "c-$id  img  Up"; done ;;
    *) echo "unexpected db call: $*" >&2; exit 3 ;;
  esac
}
'''


@pytest.mark.parametrize("pg, running, refusal", [
    ("aaa", "aaa", None),  # Postgres alone
    ("aaa", "aaa bbb", "containers besides Postgres"),
    ("", "bbb", "no Postgres container"),
])
def test_db_host_record_runs_on_postgres_alone(tmp_path, pg, running, refusal):
    text = (ROOT / "bench/run-all.sh").read_text()
    func = text[text.index("db_host_record() {"):text.index("\nrun() {")]
    (tmp_path / "run-default").mkdir()
    script = tmp_path / "record.sh"
    script.write_text(f"set -u\n{_HOST_STUBS}\n{func}\ndb_host_record default\necho recorded\n")
    env = {"PATH": os.environ["PATH"], "PG_ID": pg, "RUNNING": running, "RUN": str(tmp_path / "run"),
           "STATEMENTS": "1", "PY": "true"}  # PY: the Python leg (idle CPU, the reset) needs a database; not tested here
    r = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=30)
    record = (tmp_path / "run-default/environment.txt").read_text()
    assert "--- database machine before the first step\ncontainers running:\n" in record, record
    for id in running.split():
        assert f"  c-{id}  img  Up" in record, record
    if refusal:
        assert r.returncode == 1 and refusal in r.stderr, (r.returncode, r.stderr)
        assert "recorded" not in r.stdout
    else:
        assert r.returncode == 0, r.stderr
        assert r.stdout.rstrip().endswith("recorded"), r.stdout
