"""bench.api_load's options for M5-36 (the database's search ceiling): connections that grow with the process count,
and repeated samples with their medians (FP-4); and bench/run-all.sh handing the api step its arguments."""

import argparse
import os
import subprocess
import sys
from pathlib import Path

import pytest

pytest.importorskip("numpy")

from bench.api_load import clients_for, medians  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent


def test_the_connections_grow_with_the_processes_past_the_default():
    args = argparse.Namespace(clients=64, clients_per_process=8)
    assert [clients_for(w, args) for w in (1, 2, 4, 8, 16, 24)] == [64, 64, 64, 64, 128, 192]
    assert clients_for(24, argparse.Namespace(clients=64, clients_per_process=0)) == 64  # the default: --clients


def test_the_medians_are_per_scenario_and_count_over_every_sample():
    def run(scenario, workers, rps, p99, cpu=None):
        return {"scenario": scenario, "server_processes": workers, "clients": 64, "requests_per_s": rps,
                "ops_per_s": rps, "p50_ms": 1.0, "p95_ms": 2.0, "p99_ms": p99, "server_cpu_cores": cpu,
                "load_generator_cpu_cores": 0.5}
    rows = medians([run("search", 1, 160, 30), run("search", 1, 100, 90), run("search", 1, 170, 20),
                    run("write", 1, 57, 400, 1.2), run("write", 1, 55, 700),
                    {"scenario": "search", "server_processes": 24, "pool_size": 32, "skipped": "too many"}])
    search, write = rows                                              # the skipped count has no row
    assert (search["scenario"], search["server_processes"], search["samples"]) == ("search", 1, 3)
    assert search["requests_per_s"] == 160 and search["p99_ms"] == 30   # one slow sample doesn't move the median
    assert search["server_cpu_cores"] is None                          # no sample had it
    assert write["requests_per_s"] == 56 and write["server_cpu_cores"] == 1.2  # the samples that had it


def test_each_pool_size_is_its_own_row():
    rows = medians([{"scenario": "search", "server_processes": 4, "pool_size": p, "clients": 64, "requests_per_s": v}
                    for p, v in ((10, 1000), (20, 1300), (10, 1010), (20, 1290))])
    assert [(r["pool_size"], r["samples"], r["requests_per_s"]) for r in rows] == [(10, 2, 1005), (20, 2, 1295)]


def test_the_tuned_pass_has_room_for_the_largest_counts():
    """M5-36's largest run, 24 processes at a pool of 10 and the sweep's 8 at 32, fits the tuned pass's Postgres."""
    from bench.api_load import SPARE_CONNECTIONS
    text = (ROOT / "docker-compose.bench.yml").read_text()
    limit = int(text.split("max_connections=")[1].split()[0])
    assert max(24 * 10, 8 * 32) + SPARE_CONNECTIONS <= limit


def test_run_all_hands_the_api_step_its_arguments_and_records_the_packages():
    text = (ROOT / "bench" / "run-all.sh").read_text()
    assert 'run "$pass" api -m bench.api_load $API_PIN ${API_ARGS:-}' in text
    assert "PY=${PY:-.venv/bin/python}" in text and "pip-freeze.txt" in text
    assert subprocess.run(["bash", "-n", str(ROOT / "bench" / "run-all.sh")]).returncode == 0
    assert subprocess.run(["bash", "-n", str(ROOT / "bench" / "venv-before.sh")]).returncode == 0


def test_load_cpus_parse():
    """`--load-cpus` (M5-41's grid): a kernel CPU list."""
    from bench.api_load import _cpus
    assert _cpus("24-27,30") == {24, 25, 26, 27, 30} and _cpus(None) == set() and _cpus("") == set()


def test_run_all_pins_the_api_steps_server_and_records_it():
    """FP-1's remedy reaches the pair's figure: the api step's server pins as `receipt serve` does (M5-41), the
    run's environment.txt says so, and API_ARGS comes after, so `--pin off` there is the unpinned control."""
    text = (ROOT / "bench" / "run-all.sh").read_text()
    assert 'API_PIN="--pin auto --pin-cores 1"' in text
    assert 'echo "api step: bench.api_load $API_PIN ${API_ARGS:-}"' in text
    from bench.api_load import parser
    args = parser().parse_args("--pin auto --pin-cores 1 --pin off".split())  # the later flag wins
    assert args.pin == "off"


def test_the_pin_cores_default_is_the_servers():
    """`--pin-cores` defaults to RECEIPTDB_PIN_CORES's registered default, so the bench pins as `receipt serve`."""
    from bench.api_load import parser
    from receiptdb import config
    args = parser().parse_args(["--pin", "auto"])
    assert args.pin_cores == config.default("RECEIPTDB_PIN_CORES") == 1
    assert parser().parse_args([]).pin is None  # still none set unless asked: run-all.sh asks


# A third machine for the api steps' load (bench/load_client.py over ssh, deploy.sh's `load` role): the server listens on
# --server-host, the load machine's processes report their window and the machine's CPU, and run-all.sh hands it on.

def _search_server():
    """A stand-in for the API on 127.0.0.1: every POST answers 200 with an empty result."""
    import http.server
    import threading

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self):  # noqa: N802 (the http.server name)
            self.rfile.read(int(self.headers["Content-Length"]))
            body = b'{"results": []}'
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def _spec(port, **over):
    return {"host": "127.0.0.1", "port": port, "key": "k", "scenario": "search", "bodies": ['{"vector": [0.0]}'],
            "src": "s", "model": "m", "seconds": 0.5, "threads": 2, "processes": 2, "interval": None, **over}


def test_the_load_client_reports_each_process_its_window_and_the_machines_cpu():
    from bench.load_client import run
    server = _search_server()
    try:
        out = run(_spec(server.server_address[1]))
    finally:
        server.shutdown()
    assert len(out["results"]) == 2 and all(len(r[0]) > 0 and r[1] == 0 for r in out["results"])  # requests, no errors
    assert 0.4 < out["elapsed_s"] < 10
    if Path("/proc/stat").exists():
        assert set(out["host_cpu"]) == {"busy", "iowait", "steal", "cpus"} and out["host_cpu"]["cpus"] >= 1
    else:
        assert out["host_cpu"] is None


def test_the_load_client_is_the_standard_library_alone():
    # The load machine runs it on its system python3 with no venv: -I -S, no site-packages at all.
    r = subprocess.run([sys.executable, "-I", "-S", "-c",
                        "import sys; sys.path.insert(0, 'bench'); import load_client"], cwd=ROOT, capture_output=True,
                       text=True, timeout=30)
    assert r.returncode == 0, r.stderr


def test_the_remote_load_goes_over_ssh_with_its_spec_on_stdin(tmp_path, monkeypatch):
    # A stand-in ssh that runs the command here: `ssh -o BatchMode=yes <target> <command>`.
    from bench.api_load import parser, remote_load
    fake = tmp_path / "ssh"
    fake.write_text('#!/bin/sh\necho "$3" > "$(dirname "$0")/target"\nexec sh -c "$4"\n')
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{tmp_path}:{os.environ['PATH']}")
    args = parser().parse_args(["--load-ssh", "root@10.0.0.4", "--server-host", "127.0.0.1", "--seconds", "0.5",
                                "--load-dir", str(ROOT), "--load-python", f"{sys.executable} -I -S"])
    server = _search_server()
    try:
        out = remote_load(args.load_ssh, args, _spec(server.server_address[1], processes=1))
    finally:
        server.shutdown()
    assert (tmp_path / "target").read_text().strip() == "root@10.0.0.4"
    assert len(out["results"]) == 1 and len(out["results"][0][0]) > 0 and "elapsed_s" in out


def test_a_remote_load_needs_the_servers_address_and_no_load_cpus():
    for argv, refusal in ((["--load-ssh", "root@10.0.0.4"], "--load-ssh needs --server-host"),
                          (["--load-ssh", "root@10.0.0.4", "--server-host", "10.0.0.2", "--load-cpus", "0-3"],
                           "--load-cpus is for a load on this machine")):
        r = subprocess.run([sys.executable, "-m", "bench.api_load", *argv], cwd=ROOT, capture_output=True, text=True,
                           timeout=60)
        assert r.returncode == 1 and refusal in r.stderr, r.stderr
    from bench.api_load import parser
    args = parser().parse_args([])
    assert (args.load_ssh, args.server_host, args.load_python, args.load_dir) == (None, None, "python3", "/opt/receiptdb")


def test_run_all_hands_the_api_steps_the_load_machine():
    text = (ROOT / "bench" / "run-all.sh").read_text()
    assert 'LOAD_ARGS="--load-ssh $LOAD_SSH --server-host $APP_IP"' in text
    assert 'run "$pass" api -m bench.api_load $API_PIN ${API_ARGS:-} $LOAD_ARGS' in text
    assert '--out "$RUN-$pass/results-profile-api.json" $LOAD_ARGS' in text
    assert text.count("$LOAD_ARGS") == 3  # recorded, and the two api steps: no other step gets it
    assert text.count("PY=$API_PY run ") == 2  # API_VCPUS: the two api steps alone
    for script in ("run-all.sh", "deploy.sh", "setup-server.sh"):
        assert subprocess.run(["bash", "-n", str(ROOT / "bench" / script)]).returncode == 0
    assert "load)" in (ROOT / "bench" / "setup-server.sh").read_text()


def test_searches_per_vcpu_have_medians_and_the_server_counts_its_vcpus():
    from bench.api_load import server_vcpus
    rows = medians([{"scenario": "search", "server_processes": 8, "clients": 64, "requests_per_s": v, "ops_per_s": v,
                     "searches_per_s_per_api_vcpu": v / 8, "searches_per_s_per_db_vcpu": v / 4} for v in (800, 1000, 900)])
    assert rows[0]["searches_per_s_per_api_vcpu"] == 112.5 and rows[0]["searches_per_s_per_db_vcpu"] == 225
    assert server_vcpus(None) >= 1 and server_vcpus("0") >= 1  # less the load's CPUs, never none


def test_the_api_step_runs_a_profiled_sample_of_its_own_and_api_vcpus_narrows_both_api_steps():
    text = (ROOT / "bench" / "run-all.sh").read_text()
    assert '$LOAD_ARGS $POOLER_ARGS --profile-top "$RUN-$pass/profiles/api-step"' in text
    assert 'API_PY="taskset -c $API_CPUS $PY"' in text
    from bench.api_load import parser
    args = parser().parse_args(["--profile-top", "p"])
    assert str(args.profile_top) == "p" and args.profile_seconds == 30
    assert parser().parse_args([]).profile_top is None


def test_the_statements_between_two_snapshots_are_the_windows_own():
    from bench.dbwatch import statements_delta
    before = {(1, 10, 5): (100, 50.0, 100, "select a"), (2, 10, 5): (7, 7.0, 7, "select b")}
    after = {(1, 10, 5): (160, 80.0, 160, "select a"), (2, 10, 5): (7, 7.0, 7, "select b"),
             (3, 10, 5): (4, 40.0, 4, "select a"),   # the same text in another schema: one row
             (4, 10, 5): (2, 1.0, 2, "select c")}
    rows = statements_delta(before, after)
    assert rows == [{"calls": 64, "total_ms": 70.0, "mean_ms": 1.094, "rows": 64, "query": "select a"},
                    {"calls": 2, "total_ms": 1.0, "mean_ms": 0.5, "rows": 2, "query": "select c"}]
    assert statements_delta(None, after) is None
    reset = statements_delta({(1, 10, 5): (100, 50.0, 100, "select a")}, {(1, 10, 5): (3, 3.0, 3, "select a")})
    assert reset[0]["calls"] == 3  # reset in between: every call after it is the window's
    # With planning time (pg_stat_statements.track_planning, the tuned pass): the window's, per call too
    planned = statements_delta({(1, 10, 5): (10, 5.0, 10, "select a", 2.0)}, {(1, 10, 5): (20, 9.0, 20, "select a", 4.5)})
    assert planned == [{"calls": 10, "total_ms": 4.0, "mean_ms": 0.4, "rows": 10, "query": "select a",
                        "plan_total_ms": 2.5, "plan_mean_ms": 0.25}]


def test_the_tuned_pass_counts_planning_time_and_run_all_hands_the_api_steps_their_settings():
    """2026-11-05's A/B: the tuned pass records planning time per statement, and API_ENV reaches the two api steps'
    server alone, recorded in environment.txt (`none` for the control arm)."""
    assert "pg_stat_statements.track_planning=on" in (ROOT / "docker-compose.bench.yml").read_text()
    text = (ROOT / "bench" / "run-all.sh").read_text()
    assert '[ -z "$API_ENV" ] || API_PY="env $API_ENV $API_PY"' in text
    assert "echo \"api steps' server settings (API_ENV): ${API_ENV:-none}\"" in text
    assert "round(sum(total_plan_time))::bigint as plan_ms" in text


def test_a_load_process_that_never_reports_fails_the_sample_instead_of_hanging():
    # A server that takes the connection and never answers: the clients sit in their 30 s timeout, past the wait.
    import socket

    from bench.load_client import LoadFailed, run
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    sock.listen(16)
    try:
        with pytest.raises(LoadFailed, match="gave no results within 0.5 s"):
            run(_spec(sock.getsockname()[1], seconds=0.2, results_timeout_s=0.5))
    finally:
        sock.close()


def test_a_remote_load_past_its_timeout_kills_what_it_left_there(monkeypatch):
    import bench.api_load as api_load
    calls = []

    def fake_run(cmd, **kw):
        calls.append(cmd)
        if len(calls) == 1:
            raise subprocess.TimeoutExpired(cmd, kw.get("timeout"))
        return subprocess.CompletedProcess(cmd, 0, "", "")
    monkeypatch.setattr(api_load.subprocess, "run", fake_run)
    args = api_load.parser().parse_args(["--load-ssh", "root@10.0.0.4", "--server-host", "10.0.0.2", "--seconds", "1"])
    with pytest.raises(SystemExit, match="didn't finish"):
        api_load.remote_load(args.load_ssh, args, {})
    assert calls[1] == ["ssh", "-o", "BatchMode=yes", "root@10.0.0.4", "pkill -f load_client.py"]


def test_the_database_figures_over_a_remote_window_leave_out_the_samples_outside_it():
    from bench.dbwatch import DatabaseSampler
    s = object.__new__(DatabaseSampler)  # no connection: the summary of samples already taken
    s.interval, s.cpu_unavailable, s.error = 1.0, None, None

    def cpu(busy):
        return {"busy": busy, "iowait": 0.0, "steal": 0.0, "cpus": 32}
    s.seconds = [{"t": i, "wall": 100.0 + i, "cpu": cpu(20.0 if 4 <= i <= 6 else 1.0), "waits": {}} for i in range(1, 10)]
    whole, inside = s.summary(), s.summary((102.5, 106.5))
    assert inside["samples"] == 3 and inside["samples_all"] == 9  # walls 104, 105, 106: [103, 104] to [105, 106]
    assert inside["cpu_busy_cores_mean"] == 20.0 and whole["cpu_busy_cores_mean"] < 20
    assert "window" not in whole and inside["window"] == [102.5, 106.5]


def test_the_load_client_returns_its_wall_clock_window_and_rounded_latencies():
    from bench.load_client import run
    server = _search_server()
    try:
        out = run(_spec(server.server_address[1], processes=1))
    finally:
        server.shutdown()
    assert out["started_at"] < out["ended_at"] and out["ended_at"] - out["started_at"] >= 0.4
    assert all(round(x, 3) == x for x in out["results"][0][0])


def test_a_failed_profiled_sample_is_recorded_but_a_sigterm_still_stops_the_step(monkeypatch, tmp_path):
    import bench.api_load as api_load
    args = api_load.parser().parse_args(["--workers", "2", "8", "--profile-top", str(tmp_path)])

    def failing(code):
        def measure(*a, **kw):
            raise SystemExit(code)
        return measure
    monkeypatch.setattr(api_load, "measure", failing("py-spy failed (exit 1): x.log"))
    r = api_load.profiled_sample(args, 10, [], "src")
    assert r["failed"] == "py-spy failed (exit 1): x.log" and r["server_processes"] == 8 and "profiled" in r
    monkeypatch.setattr(api_load, "measure", failing(143))  # the SIGTERM handler's exit: run-all.sh stopping the step
    with pytest.raises(SystemExit) as e:
        api_load.profiled_sample(args, 10, [], "src")
    assert e.value.code == 143


def test_scale_args_reach_the_scale_step_and_40_workers_fit_the_tuned_pass():
    from bench.api_load import SPARE_CONNECTIONS
    text = (ROOT / "bench" / "run-all.sh").read_text()
    assert 'run "$pass" scale -m bench.scale --seconds 60 --builds 3 ${SCALE_ARGS:-}' in text
    limit = int((ROOT / "docker-compose.bench.yml").read_text().split("max_connections=")[1].split()[0])
    assert 40 * 10 + SPARE_CONNECTIONS <= limit


def test_the_k_mix_takes_its_ks_in_turn_and_refuses_bad_ones():
    """--k-mix 5,10,25,50 (the generic-plan A/B's thrash check): the bodies cycle through the ks; nothing outside the
    API's 1 to 200 is accepted. The default is k = 10 alone, as before."""
    import json

    import numpy as np

    from bench.api_load import parser, search_bodies
    args = parser().parse_args(["--k-mix", "5,10,25,50"])
    assert args.k_mix == [5, 10, 25, 50] and parser().parse_args([]).k_mix == [10]
    ks = [json.loads(b)["k"] for b in search_bodies(np.zeros((6, 3), dtype=np.float32), args.k_mix)]
    assert ks == [5, 10, 25, 50, 5, 10]
    for bad in ("0", "201", "a,b", ""):
        with pytest.raises(SystemExit):
            parser().parse_args(["--k-mix", bad])


def test_hybrid_search_bodies_carry_a_keyword_query_for_a_chunk_the_load_wrote():
    """--search-mode hybrid: each search also names a chunk by bulk_load's text (`chunk N`, N below --chunks), for the
    hybrid path's A/B (M6-34); the default stays vector-only, unchanged."""
    import json

    import numpy as np

    from bench.api_load import parser, search_bodies
    assert parser().parse_args([]).search_mode == "vector"
    vectors = np.zeros((20, 3), dtype=np.float32)
    assert all("query" not in json.loads(b) for b in search_bodies(vectors, [10]))
    bodies = [json.loads(b) for b in search_bodies(vectors, [10], "hybrid", 1000)]
    assert {b["mode"] for b in bodies} == {"hybrid"}
    assert all(b["query"].startswith("chunk ") and 0 <= int(b["query"].split()[1]) < 1000 for b in bodies)


# --pooler-dsn and run-all.sh's API_POOLER (2026-11-09): the api cell through PgBouncer in transaction mode (then the
# search's savepoint path; since M6-34 (a) that is the RECEIPTDB_SEARCH_IMPLICIT=0 arm), which the 2026-11-05 CCX33
# session couldn't measure. Proven live against a local PgBouncer in the PR.
def test_the_server_goes_through_the_pooler_only_when_asked(monkeypatch):
    from bench.api_load import server_env
    assert server_env(argparse.Namespace(pooler_dsn=None)) == {}  # the default: the step's environment, as before
    monkeypatch.delenv("RECEIPTDB_DIRECT_DSN", raising=False)
    monkeypatch.setenv("RECEIPTDB_DSN", "postgresql://receipt:receipt@10.0.0.3:5432/receipt")
    pooled = "postgresql://receipt:receipt@10.0.0.3:54330/receipt"
    assert server_env(argparse.Namespace(pooler_dsn=pooled)) == {
        "RECEIPTDB_DSN": pooled, "RECEIPTDB_POOLER": "transaction",
        "RECEIPTDB_DIRECT_DSN": "postgresql://receipt:receipt@10.0.0.3:5432/receipt"}
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", "postgresql://receipt:receipt@10.0.0.9:5432/receipt")
    assert server_env(argparse.Namespace(pooler_dsn=pooled))["RECEIPTDB_DIRECT_DSN"].endswith("10.0.0.9:5432/receipt")


def test_through_a_pooler_the_limit_is_its_client_connections():
    from bench.api_load import SPARE_CONNECTIONS, too_many
    assert too_many(40, 10, 500, None) is None
    assert "max_connections 400" in too_many(40, 10, 400, None)
    assert too_many(40, 10, 100, {"max_client_conn": 1000, "pool_size": 16}) is None  # its pool bounds the database's side
    assert "pool of 96 server connections and 10 spare exceed max_connections 100" in too_many(
        1, 10, 100, {"max_client_conn": 1000, "pool_size": 96})  # the default pass: Postgres's 100
    assert "max_client_conn 300" in too_many(40, 10, 500, {"max_client_conn": 300, "pool_size": 16})
    assert too_many(1, 490, 500, None) is None and too_many(1, 491, 500, None)  # SPARE_CONNECTIONS, as before
    assert SPARE_CONNECTIONS == 10


class _Console:
    """PgBouncer's console as psycopg returns it: SHOW CONFIG, DATABASES, VERSION and STATS."""
    def __init__(self, mode: str = "transaction", db_mode: str | None = None):
        self.rows = {"CONFIG": [{"key": "pool_mode", "value": mode}, {"key": "max_client_conn", "value": "1000"},
                                {"key": "server_reset_query", "value": "DISCARD ALL"},
                                {"key": "server_reset_query_always", "value": "0"}],
                     "DATABASES": [{"name": "receipt", "pool_mode": db_mode, "pool_size": 16},
                                   {"name": "pgbouncer", "pool_mode": "statement", "pool_size": 2}],
                     "VERSION": [{"version": "PgBouncer 1.24.1"}],
                     "STATS": [{"database": "receipt", "total_xact_count": 7, "total_query_count": 21,
                                "total_server_assignment_count": 7, "total_wait_time": 500_000,
                                "total_xact_time": 30_000_000}]}
        self.dsns: list[str] = []

    def connect(self, dsn, **kw):
        self.dsns.append(dsn)
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, sql):
        rows = self.rows[sql.removeprefix("SHOW ")]
        names = list(rows[0])
        return type("Cur", (), {"description": [type("D", (), {"name": n}) for n in names],
                                "fetchall": lambda _self: [tuple(r[n] for n in names) for r in rows]})()


def _refused(*a, **kw):
    import psycopg
    raise psycopg.OperationalError("connection refused")


@pytest.mark.parametrize("mode, db_mode, refusal", [
    ("transaction", None, None),
    ("session", "transaction", None),  # the database's own pool_mode wins over the default
    ("session", None, "in session mode"),
    ("transaction", "statement", "in statement mode"),
])
def test_the_pooler_must_say_transaction_mode_for_the_database(monkeypatch, mode, db_mode, refusal):
    from bench import api_load
    console = _Console(mode, db_mode)
    monkeypatch.setattr(api_load.psycopg, "connect", console.connect)
    dsn = "postgresql://receipt:receipt@10.0.0.3:54330/receipt"
    if refusal:
        with pytest.raises(SystemExit, match=refusal):
            api_load.pooler_check(dsn)
        return
    assert api_load.pooler_check(dsn) == {"mode": "transaction", "version": "PgBouncer 1.24.1",
                                          "address": "10.0.0.3:54330/receipt", "pool_size": 16,
                                          "max_client_conn": 1000, "server_reset_query": "DISCARD ALL",
                                          "server_reset_query_always": "0"}
    assert "dbname=pgbouncer" in console.dsns[0] and "port=54330" in console.dsns[0]  # the console, not the database
    after = api_load.pooler_stats(dsn)
    assert after == {"total_xact_count": 7, "total_query_count": 21, "total_server_assignment_count": 7,
                     "total_wait_time": 500_000, "total_xact_time": 30_000_000}
    # over a 10 s sample from zero: 0.05 clients waiting and 2.95 servers in a transaction (the wait taken out)
    delta = api_load.pooler_delta({}, after, 10)
    assert (delta["clients_waiting_mean"], delta["servers_busy_mean"]) == (0.05, 2.95)
    with pytest.raises(SystemExit, match="didn't answer within 0 s"):  # run-all.sh's --pooler-wait 0: at once
        monkeypatch.setattr(api_load.psycopg, "connect", _refused)
        api_load.pooler_check(dsn, 0)


def test_run_all_puts_the_api_steps_behind_pgbouncer_with_api_pooler():
    text = (ROOT / "bench" / "run-all.sh").read_text()
    assert 'POOLER_ADDR="${DB_IP:-127.0.0.1}:54330"' in text
    assert 'POOLER_ARGS="--pooler-dsn postgresql://receipt:receipt@$POOLER_ADDR/receipt"' in text
    # both api steps, and no other: POOLER_ARGS is set with API_POOLER alone; environment.txt names host:port only
    assert text.count("$POOLER_ARGS") == 3  # the api step, profile-api and --pooler-wait 0 after a failed start
    assert "server connections, at $POOLER_ADDR\"" in text
    assert "$LOAD_ARGS $POOLER_ARGS --profile-top" in text and '"$RUN-$pass/results-profile-api.json" $LOAD_ARGS $POOLER_ARGS' in text
    up, api, down = (text.index('pooler "$pass" up'), text.index('run "$pass" api -m'), text.index('pooler "$pass" down'))
    assert text.index("db_host_record \"$pass\"") < up < api < down < text.index('run "$pass" profile-writer')
    assert '[ -z "$API_POOLER" ] || files="$files -f docker-compose.pooler.yml"' in text
    assert "refuse \"API_POOLER is transaction or unset" in text
    # the default pool: four per database vCPU (2026-11-09's runs: 16 at 8 vCPUs queued 22-27 of 64 clients, 32 none)
    assert "API_POOLER_POOL=$((4 * db_vcpus))" in text and "2 * db_vcpus" not in text


def test_the_pooler_override_is_compose_pgbouncer_on_the_host_network():
    yaml = pytest.importorskip("yaml")

    class Loader(yaml.SafeLoader):  # compose's merge tags (`ports: !reset []`) as plain values
        pass
    Loader.add_multi_constructor("!", lambda loader, tag, node: loader.construct_sequence(node)
                                 if isinstance(node, yaml.SequenceNode) else None)
    base = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]["pgbouncer"]
    over = yaml.load((ROOT / "docker-compose.pooler.yml").read_text(), Loader=Loader)["services"]["pgbouncer"]
    assert "image" not in over and base["environment"]["POOL_MODE"] == "transaction"  # one image, one mode: the suite's
    assert over["network_mode"] == "host"
    env = over["environment"]
    published = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]["postgres"]["ports"][0]
    assert env["DB_PORT"] == published.split(":")[-2] and env["LISTEN_PORT"] == "54330"  # the suite's database's port
    assert env["DB_HOST"] == env["LISTEN_ADDR"] == "${RECEIPTDB_BIND_IP:-127.0.0.1}"
    assert "receipt" in env["ADMIN_USERS"].split(",") and "RECEIPTDB_POOLER_POOL" in env["DEFAULT_POOL_SIZE"]


_POOLER_STUBS = r"""
compose() {
  echo "compose $*" >> "$CALLS"
  case "$2 $3" in
    "ps -q") echo cid1 ;;
    "up -d") [ -z "${FAIL:-}" ] || { echo "port 54330 is taken" >&2; return 1; }; echo "Container pgbouncer Started" ;;
    "logs --no-color") echo "pgbouncer: could not bind" ;;
  esac
}
db() { echo "db $*" >> "$CALLS"; case "$*" in *cpu.stat) printf 'usage_usec 1500000\nuser_usec 1\n' ;; esac; }
"""


@pytest.mark.parametrize("api_steps, steps, starts", [
    ("transaction", "", True), ("transaction", "api", True), ("transaction", "profile-api", True),
    ("transaction", "real scale", False), ("", "", False)])
def test_the_pooler_runs_only_around_the_api_steps(tmp_path, api_steps, steps, starts):
    text = (ROOT / "bench/run-all.sh").read_text()
    func = text[text.index("pooler_cpu() {"):text.index("\nfor pass in $PASSES; do")]
    script = tmp_path / "pooler.sh"
    calls = tmp_path / "calls"
    (tmp_path / "run-tuned").mkdir()
    script.write_text(f'set -u\nPOOLER_ARGS=\n{_POOLER_STUBS}\n{func}\npooler tuned up\necho "args: $POOLER_ARGS"\n'
                      'pooler tuned down\n')
    env = {"PATH": os.environ["PATH"], "API_POOLER": api_steps, "API_POOLER_POOL": "16", "STEPS": steps,
           "PROGRESS": str(tmp_path / "progress.log"), "CALLS": str(calls), "RUN": str(tmp_path / "run"),
           "POOLER_ADDR": "10.0.0.3:54330"}
    r = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=30)
    assert r.returncode == 0, r.stderr
    if not starts:
        assert not calls.exists() and r.stdout == "args: \n"
        return
    made = [c for c in calls.read_text().splitlines() if c.startswith("compose") and "ps -q" not in c]
    assert made == ["compose tuned up -d --no-deps pgbouncer", "compose tuned logs --no-color pgbouncer",
                    "compose tuned rm -sf pgbouncer"]
    # the late-exit shape (port taken, Postgres unreachable once it runs): `up` passed, so its log is kept at down
    assert "pgbouncer: could not bind" in (tmp_path / "run-tuned/pgbouncer.log").read_text()
    assert "Container pgbouncer Started" in (tmp_path / "run-tuned/pgbouncer-up.log").read_text()
    assert "pgbouncer up (transaction mode, pool 16)" in (tmp_path / "progress.log").read_text()
    assert r.stdout == "args: --pooler-dsn postgresql://receipt:receipt@10.0.0.3:54330/receipt\n"
    cpu = (tmp_path / "run-tuned/pgbouncer-cpu.txt").read_text().splitlines()  # its CPU at up and at down, timed
    assert [line.split()[0] for line in cpu] == ["up", "down"]
    assert all(line.endswith(" usage_usec 1500000") and float(line.split()[1]) > 0 for line in cpu), cpu


def test_a_pooler_that_fails_to_start_keeps_why_and_the_api_steps_refuse_at_once(tmp_path):
    text = (ROOT / "bench/run-all.sh").read_text()
    func = text[text.index("pooler_cpu() {"):text.index("\nfor pass in $PASSES; do")]
    script = tmp_path / "pooler.sh"
    (tmp_path / "run-tuned").mkdir()
    script.write_text(f'set -u\nPOOLER_ARGS=\n{_POOLER_STUBS}\n{func}\npooler tuned up\necho "args: $POOLER_ARGS"\n')
    env = {"PATH": os.environ["PATH"], "API_POOLER": "transaction", "API_POOLER_POOL": "16", "STEPS": "",
           "PROGRESS": str(tmp_path / "progress.log"), "CALLS": str(tmp_path / "calls"), "RUN": str(tmp_path / "run"),
           "POOLER_ADDR": "127.0.0.1:54330", "FAIL": "1"}
    r = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=30)
    assert r.returncode == 0, r.stderr
    assert r.stdout.rstrip().endswith("--pooler-wait 0")
    log = (tmp_path / "run-tuned/pgbouncer-up.log").read_text()
    assert "port 54330 is taken" in log and "pgbouncer: could not bind" in log
    assert "pgbouncer failed to start" in (tmp_path / "progress.log").read_text()
    from bench.api_load import parser
    assert parser().parse_args(["--pooler-wait", "0"]).pooler_wait == 0 and parser().parse_args([]).pooler_wait == 30


@pytest.mark.parametrize("passes, pool, refusal", [
    ("default tuned", "90", None), ("default tuned", "91", "the default pass's max_connections 100"),
    ("tuned", "490", None), ("tuned", "491", "the tuned pass's max_connections 500"), ("default", "x", "a count")])
def test_the_preflight_refuses_a_pool_past_a_passs_max_connections(tmp_path, passes, pool, refusal):
    """A pool that with 10 spare exceeds a pass's max_connections would skip every api count of it: refused up front."""
    text = (ROOT / "bench/run-all.sh").read_text()
    block = text[text.index('case "$API_POOLER" in'):text.index("unfetched=$(")]
    script = tmp_path / "preflight.sh"
    script.write_text('set -u\nrefuse() { echo "benchmark refused: $*" >&2; exit 1; }\n' + block + 'echo "ok $POOLER_ADDR"\n')
    env = {"PATH": os.environ["PATH"], "API_POOLER": "transaction", "API_POOLER_POOL": pool, "PASSES": passes,
           "DB_SSH": "", "DB_IP": "10.0.0.3"}
    r = subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=30, cwd=ROOT)
    if refusal:
        assert r.returncode == 1 and refusal in r.stderr, r.stderr
    else:
        assert r.returncode == 0 and r.stdout == "ok 10.0.0.3:54330\n", r.stderr


def _preflight(tmp_path, passes="default tuned", edit=None):
    """run-all.sh's API_POOLER preflight against copies of the compose files, `edit` changing them first."""
    for name in ("docker-compose.yml", "docker-compose.statements.yml", "docker-compose.remote.yml",
                 "docker-compose.bench.yml"):
        (tmp_path / name).write_text((ROOT / name).read_text())
    if edit:
        edit(tmp_path)
    text = (ROOT / "bench/run-all.sh").read_text()
    block = text[text.index('case "$API_POOLER" in'):text.index("unfetched=$(")]
    script = tmp_path / "preflight.sh"
    script.write_text('set -u\nrefuse() { echo "benchmark refused: $*" >&2; exit 1; }\n' + block + 'echo ok\n')
    env = {"PATH": os.environ["PATH"], "API_POOLER": "transaction", "API_POOLER_POOL": "16", "PASSES": passes,
           "DB_SSH": "", "DB_IP": ""}
    return subprocess.run(["bash", str(script)], env=env, capture_output=True, text=True, timeout=30, cwd=tmp_path)


def _drop_max_connections(d):
    f = d / "docker-compose.bench.yml"
    f.write_text("".join(line for line in f.read_text().splitlines(True) if "max_connections=" not in line))


def _comment_says_more(d):  # a later "max_connections=1000" on the line must not be read
    f = d / "docker-compose.bench.yml"
    f.write_text(f.read_text().replace("- max_connections=500", "- max_connections=20  # was max_connections=1000"))


@pytest.mark.parametrize("edit, passes, refusal", [
    (None, "default tuned", None),
    (_drop_max_connections, "tuned", "couldn't read one max_connections=N from docker-compose.bench.yml (got '')"),
    (_drop_max_connections, "default", None),  # the tuned file is read for the tuned pass alone
    (_comment_says_more, "tuned", "the tuned pass's max_connections 20"),
    (lambda d: (d / "docker-compose.yml").write_text((d / "docker-compose.yml").read_text().replace(
        "POSTGRES_DB: receipt", "POSTGRES_DB: receipt\n    command: [postgres, -c, max_connections=300]", 1)),
     "default", "a default-pass compose file sets max_connections"),
])
def test_the_preflight_reads_max_connections_strictly(tmp_path, edit, passes, refusal):
    r = _preflight(tmp_path, passes, edit)
    if refusal:
        assert r.returncode == 1 and refusal in r.stderr, r.stderr
    else:
        assert r.returncode == 0 and r.stdout == "ok\n", r.stderr


def test_an_unknown_pass_is_refused_up_front():
    r = subprocess.run(["bash", str(ROOT / "bench/run-all.sh"), "tunde"], capture_output=True, text=True, timeout=30,
                       env={"PATH": os.environ["PATH"], "HOME": os.environ.get("HOME", "/tmp")})
    assert r.returncode == 1 and "a pass is default or tuned, not 'tunde'" in r.stderr, r.stderr
