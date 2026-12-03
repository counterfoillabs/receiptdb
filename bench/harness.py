"""What every benchmark run shares: one run at a time, preflight checks, cleanup by PID, and the smoke
gate's comparison (roadmap M1-23). No numpy here: `tests/test_bench_smoke.py` imports this without the
`bench` extra.

  with run_lock():            # bench/runs/.lock; a second runner or smoke run on the machine fails at once
      preflight(dsn)          # the database answers and has pgvector; disk space; no server left behind
      with track_pid(pid):    # bench/runs/pids/<pid> while a child server runs; `kill_tracked` reaps leftovers
          ...

bench/run-all.sh also names its run here (`run_name`), refuses while an earlier run hasn't been fetched
(`unfetched`, M3-30) and records whether the code is the commit it names (`describe_tree`). A bench that needs
Enterprise features issues itself a throwaway licence for them (`licensed`).
"""

from __future__ import annotations

import fcntl
import math
import os
import shutil
import statistics
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path

RUNS = Path(__file__).parent / "runs"
LOCK = RUNS / ".lock"
PIDS = RUNS / "pids"
MIN_FREE_GB = 5


class BenchmarkRefused(SystemExit):
    """A preflight check failed; the message says which."""

    def __init__(self, message: str):
        super().__init__(f"benchmark refused: {message}")


@contextmanager
def run_lock():
    """Hold bench/runs/.lock for the run (flock: released when the process dies, however it dies). The
    file holds the holder's PID and command line, so a refusal can say who is running. A step of
    bench/run-all.sh, which holds the lock for the whole run, sees RECEIPTDB_BENCH_LOCK_HELD and skips."""
    if os.environ.get("RECEIPTDB_BENCH_LOCK_HELD"):
        yield
        return
    RUNS.mkdir(parents=True, exist_ok=True)
    fd = os.open(LOCK, os.O_RDWR | os.O_CREAT, 0o600)  # it holds the PID and the command line
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        holder = os.read(fd, 4096).decode(errors="replace").strip()
        os.close(fd)
        raise BenchmarkRefused(f"another benchmark holds {LOCK}: {holder or 'unknown'}") from None
    os.ftruncate(fd, 0)
    os.write(fd, f"{os.getpid()} {' '.join(sys.argv)}\n".encode())
    try:
        yield
    finally:
        os.ftruncate(fd, 0)
        fcntl.flock(fd, fcntl.LOCK_UN)
        os.close(fd)


@contextmanager
def track_pid(pid: int, what: str):
    """Record a child process this run started, so a crashed run's leftovers can be found by PID."""
    PIDS.mkdir(parents=True, exist_ok=True)
    path = PIDS / str(pid)
    path.write_text(what)
    try:
        yield
    finally:
        path.unlink(missing_ok=True)


def _command_line(pid: int) -> str | None:
    """The process's command line, or None when it isn't running (Linux /proc; `ps` elsewhere). Empty for a zombie,
    or for a moment as a process starts (finding G-29): no one's, so `kill_tracked` neither signals it nor says so."""
    if Path("/proc/self").exists():
        try:
            return Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode(errors="replace").strip()
        except FileNotFoundError:
            return None
    out = subprocess.run(["ps", "-o", "command=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    return out or None


def kill_tracked() -> list[str]:
    """Terminate the servers a previous run left behind (bench/runs/pids/<pid>). A PID is only signalled when
    the process running under it is still ours (its command line names uvicorn, `receiptdb.server` or a
    `bench.` module), so a PID the kernel has reused for something else is left alone. A line per action."""
    done = []
    for path in sorted(PIDS.glob("*")) if PIDS.exists() else []:
        pid, what = int(path.name), path.read_text().strip()
        cmd = _command_line(pid)
        if cmd and any(mark in cmd for mark in ("uvicorn", "receiptdb.server", "bench.")):
            try:
                os.kill(pid, 15)
                done.append(f"terminated {pid} ({what})")
            except ProcessLookupError:
                pass
        elif cmd:
            done.append(f"left {pid} alone: not ours any more ({cmd[:60]})")
        path.unlink(missing_ok=True)
    return done


def run_name(name: str) -> str:
    """The name for a run under bench/runs/: `name` (`<date>-<commit>-<topology>`, or a fetched `<...>.2`) when no
    run of that name is here, else `<...>.2`, `<...>.3`, ... the first one free (a repeat on the same date, commit
    and topology, on this machine or fetched from another). A dot, not a dash, so `<run>-*` still names one run's
    files and no other's. A fetched name keeps its suffix when it is free here, and a `base.2` that collides
    becomes the next free one, never `base.2.2` or the bare `base`."""
    import glob
    import re

    taken = lambda n: bool(list(RUNS.glob(f"{glob.escape(n)}-*")))  # noqa: E731
    if not taken(name):
        return name
    base, n = re.sub(r"\.\d+$", "", name), 2
    while taken(f"{base}.{n}"):
        n += 1
    return f"{base}.{n}"


def _lock_held() -> bool:
    """Whether a run holds bench/runs/.lock now (a fetch leaves the run in progress alone)."""
    if not LOCK.exists():
        return False
    fd = os.open(LOCK, os.O_RDONLY)
    try:
        fcntl.flock(fd, fcntl.LOCK_SH | fcntl.LOCK_NB)
        return False
    except BlockingIOError:
        return True
    finally:
        os.close(fd)


def unfetched(*, skip_running: bool = False) -> list[str]:
    """The runs here (each has `<run>-progress.log`) that bench/fetch.sh hasn't copied back (no `<run>.fetched`).
    bench/run-all.sh refuses to start while there are any (M3-30: on 2026-10-02 a copy-back that followed
    `LATEST` missed the run before it). `skip_running` leaves out the run in progress, which `LATEST` names."""
    names = sorted(p.name.removesuffix("-progress.log") for p in RUNS.glob("*-progress.log"))
    names = [n for n in names if not (RUNS / f"{n}.fetched").exists()]
    if skip_running and _lock_held() and (RUNS / "LATEST").exists():
        running = (RUNS / "LATEST").read_text().strip()
        names = [n for n in names if n != running]
    return names


SHIPPED = RUNS.parent.parent / ".shipped"
_NOT_SHIPPED = ("__pycache__", ".venv", ".pytest_cache", "node_modules")
_CODE = (".py", ".sh", ".sql", ".toml", ".yml", ".yaml")
_LISTED = 20  # environment.txt names this many changed files, then counts the rest


def _not_shipped(path: str) -> bool:
    """What a setup or a run makes, never code shipped: caches, build metadata, any virtualenv (`.venv`, a copy of it
    such as `bench/venv-before.sh`'s `.venv-before`)."""
    return any(part in _NOT_SHIPPED or part.startswith(".venv") or part.endswith(".egg-info")
               for part in path.split("/"))


def shipped_changes(root: Path | None = None) -> list[str] | None:
    """The files that differ from what bench/deploy.sh shipped, by its manifest `.shipped` (`sha256sum` lines):
    changed or removed, and code added since (a file copied over by hand). None without a manifest. A server's
    tree has no git, so this is what tells a run's environment.txt that the code isn't the commit it names."""
    import hashlib

    root = root or SHIPPED.parent
    manifest = root / ".shipped"
    if not manifest.exists():
        return None
    shipped = {}
    for line in manifest.read_text().splitlines():
        if line.strip() and not _not_shipped(path := line[66:].removeprefix("./")):
            shipped[path] = line[:64]
    digest = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()  # noqa: E731
    changed = [p for p, d in shipped.items() if not (root / p).is_file() or digest(root / p) != d]
    tops = {p.split("/")[0] for p in shipped if "/" in p}
    added = []
    for top in sorted(tops):
        for path in (root / top).rglob("*"):
            rel = path.relative_to(root).as_posix()
            if (rel in shipped or not path.is_file() or path.suffix not in _CODE or rel.startswith("bench/runs/")
                    or _not_shipped(rel)):
                continue
            added.append(rel)
    return sorted(changed + added)


def describe_tree() -> str:
    """environment.txt's line on whether the code is the commit it names: git's view where there's a repository,
    bench/deploy.sh's manifest on a server."""
    try:
        git = subprocess.run(["git", "status", "--porcelain"], cwd=RUNS.parent.parent, capture_output=True, text=True)
    except FileNotFoundError:
        git = None
    if git and git.returncode == 0:
        return f"uncommitted changes: {len(git.stdout.splitlines())} files"
    changes = shipped_changes()
    if changes is None:
        return "uncommitted changes: unknown (no git, and no .shipped from bench/deploy.sh)"
    return _describe_changes(changes)


def _describe_changes(changes: list[str]) -> str:
    shown = changes[:_LISTED] + ([f"and {len(changes) - _LISTED} more"] if len(changes) > _LISTED else [])
    return f"changed since bench/deploy.sh: {len(changes)} files" + (f" ({', '.join(shown)})" if changes else "")


def _percentiles(times: list[float]) -> tuple[float, float]:
    times = sorted(times)
    return times[len(times) // 2], times[min(len(times) - 1, math.ceil(0.95 * len(times)) - 1)]


def _drop_scratch(conn, dsn: str, table: str) -> str | None:
    """Drop the write probe's table on the probe's connection or, when that connection is what failed, on one of its
    own (DS-1): a cleanup that shares the failure of what it cleans leaves the table. None when dropped."""
    import psycopg

    try:
        conn.execute(f"DROP TABLE IF EXISTS {table}")
        return None
    except psycopg.Error:
        pass
    try:
        with psycopg.connect(dsn, autocommit=True) as own:
            own.execute(f"DROP TABLE IF EXISTS {table}")
        return None
    except psycopg.Error as e:
        return f"{table} left: {type(e).__name__}: {str(e).strip()}"


def _write_round_trip(conn, dsn: str, writes: int, warmup: int = 10) -> str:
    """The per-commit cost beside `SELECT 1` (roadmap P28, DI-1): an autocommit `INSERT` of one row into a scratch
    table, so each call is one round trip and one commit (the WAL flush `synchronous_commit` asks for). The table is
    an ordinary one (a temporary table's commit flushes nothing) and is dropped after, on a connection of its own if
    the probe's was lost. A failure is its line."""
    import time

    import psycopg

    table = f"bench_write_probe_{os.getpid()}"
    label = f"write round trip (one-row INSERT, autocommit, {writes} calls after {warmup})"

    def failed(e: Exception) -> str:
        return f"{label}: failed: {type(e).__name__}: {str(e).strip()}"

    try:
        conn.execute(f"CREATE TABLE {table} (n int)")
    except psycopg.Error as e:  # not created here, so not dropped here
        return failed(e)
    error, times = None, []
    try:
        for n in range(warmup):
            conn.execute(f"INSERT INTO {table} VALUES (%s)", (n,))
        for n in range(writes):
            start = time.perf_counter_ns()
            conn.execute(f"INSERT INTO {table} VALUES (%s)", (n,))
            times.append((time.perf_counter_ns() - start) / 1e6)
    except psycopg.Error as e:
        error = e
    finally:
        left = _drop_scratch(conn, dsn, table)
    if error:
        line = failed(error)
    else:
        p50, p95 = _percentiles(times)
        line = f"{label}: p50 {p50:.3f} ms, p95 {p95:.3f} ms"
    return f"{line}; {left}" if left else line


def client_environment(dsn: str, *, calls: int = 1000, warmup: int = 50, writes: int = 300) -> list[str]:
    """environment.txt's lines on what a pair-to-pair comparison of small statements turns on besides the code
    (roadmap P21, CQ-3): the statement round trip from this machine, `SELECT 1` through psycopg (the client every
    step uses), autocommit so each call is one round trip, and the venv's Python and client versions. ping's round
    trip is the network alone; this one is the network, libpq, psycopg and the server's simplest statement. Beside
    it the write round trip (P28): the same call with a commit behind it."""
    import importlib.metadata
    import platform
    import time

    import psycopg

    with psycopg.connect(dsn, autocommit=True) as conn:
        for _ in range(warmup):
            conn.execute("SELECT 1").fetchone()
        times = []
        for _ in range(calls):
            start = time.perf_counter_ns()
            conn.execute("SELECT 1").fetchone()
            times.append((time.perf_counter_ns() - start) / 1e6)
        p50, p95 = _percentiles(times)
        lines = [f"statement round trip (SELECT 1 through psycopg, autocommit, {calls} calls after {warmup}): "
                 f"p50 {p50:.3f} ms, p95 {p95:.3f} ms"]
        lines.append(_write_round_trip(conn, dsn, writes))
    versions = [f"python {platform.python_version()}"]
    for dist in ("psycopg", "psycopg-binary", "psycopg-c", "numpy"):
        try:
            versions.append(f"{dist} {importlib.metadata.version(dist)}")
        except importlib.metadata.PackageNotFoundError:
            versions.append(f"{dist} not installed")
    libpq = psycopg.pq.version()
    versions.append(f"psycopg's implementation {psycopg.pq.__impl__}, libpq {libpq // 10000}.{libpq % 10000}")
    return lines + ["venv: " + "; ".join(versions)]


def _syscall(calls: int) -> str:
    import time

    getpid = os.getpid  # a real system call each time: glibc stopped caching it in 2.25
    start = time.perf_counter_ns()
    for _ in range(calls):
        getpid()
    return f"{(time.perf_counter_ns() - start) / calls:.0f} ns each"


def _ping_pong(calls: int, send, receive, close, echo, bound: float) -> str:
    """Time `calls` one-byte round trips to a thread that echoes them until `close`: p50 and p95 in µs. `receive`
    waits at most `bound` seconds (DS-3), so an echo that has stopped is a `TimeoutError`, not a stalled run."""
    import threading
    import time

    thread = threading.Thread(target=echo, daemon=True)
    thread.start()
    times = []
    try:
        for i in range(calls + 100):  # the first hundred warm up
            start = time.perf_counter_ns()
            send()
            receive()
            if i >= 100:
                times.append((time.perf_counter_ns() - start) / 1e3)
    finally:
        close()
        thread.join(bound)
    p50, p95 = _percentiles(times)
    return f"p50 {p50:.1f} µs, p95 {p95:.1f} µs"


def _tcp(calls: int, bound: float) -> str:
    import socket

    with socket.create_server(("127.0.0.1", 0)) as server:
        client = socket.create_connection(server.getsockname())
        peer, _ = server.accept()
    with client, peer:
        for s in (client, peer):
            s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        client.settimeout(bound)  # a wait past it raises TimeoutError ("timed out")

        def echo():
            while data := peer.recv(1):
                peer.sendall(data)

        return _ping_pong(calls, lambda: client.sendall(b"x"), lambda: client.recv(1),
                          lambda: client.shutdown(socket.SHUT_WR), echo, bound)


def _pipe(calls: int, bound: float) -> str:
    import select

    there_r, there_w = os.pipe()
    back_r, back_w = os.pipe()
    fds = [there_r, there_w, back_r, back_w]

    def echo():
        while data := os.read(there_r, 1):
            os.write(back_w, data)

    def receive():
        if not select.select([back_r], [], [], bound)[0]:
            raise TimeoutError("timed out")
        return os.read(back_r, 1)

    def close():  # the end of the file for the echoing thread; not closed again below (its number may be reused)
        fds.remove(there_w)
        os.close(there_w)

    try:
        return _ping_pong(calls, lambda: os.write(there_w, b"x"), receive, close, echo, bound)
    finally:
        for fd in fds:
            os.close(fd)


def _fsync(calls: int) -> str:
    import tempfile
    import time

    block = os.urandom(4096)
    times = []
    # Beside the code: on the database machine the same disk as Docker's volumes, where Postgres's WAL is.
    with tempfile.TemporaryFile(dir=Path(__file__).parent) as f:
        for _ in range(calls):
            os.pwrite(f.fileno(), block, 0)
            start = time.perf_counter_ns()
            os.fsync(f.fileno())
            times.append((time.perf_counter_ns() - start) / 1e6)
    p50, p95 = _percentiles(times)
    return f"p50 {p50:.3f} ms, p95 {p95:.3f} ms"


def _cpu_times() -> list[int]:
    with open("/proc/stat") as f:
        fields = f.readline().split()
    assert fields[0] == "cpu", fields[0]
    return [int(x) for x in fields[1:9]]  # user nice system idle iowait irq softirq steal


def _steal_iowait(before: list[int] | None, after: list[int]) -> str:
    def share(times: list[int]) -> str:
        total = sum(times) or 1
        return f"steal {100 * times[7] / total:.2f}%, iowait {100 * times[4] / total:.2f}%"

    during = share([a - b for a, b in zip(after, before)]) if before else "unknown"
    return f"since boot {share(after)}; during the probes {during}"


def _read(path: str) -> str:
    with open(path) as f:
        return f.read().strip()


def machine_costs(*, syscalls: int = 200_000, tcp: int = 5_000, pipe: int = 20_000, fsyncs: int = 200,
                  bound: float = 10.0) -> list[str]:
    """environment.txt's lines on the machine's own per-call cost (roadmap P28, DI-1): three pairs of the same server
    type ran the same one-at-a-time write at 3.1, 6.7 and 9.6 ms with the same ping and CPU, and the difference was in
    the kernel path. A syscall (`getpid`), a loopback TCP round trip, a pipe round trip between two threads (two
    context switches), an `fsync` of 4 KB, the clock source, steal and iowait, and the CPU vulnerabilities'
    mitigations. Standard library only: `bench/run-all.sh` runs this file as a script on the database machine, which
    has no venv. A probe that fails is its error line; the others still run. A loopback round trip waits at most
    `bound` seconds for its echo (DS-3)."""
    try:
        before = _cpu_times()
    except Exception:
        before = None
    probes = [
        (f"syscall (getpid, {syscalls} calls)", lambda: _syscall(syscalls)),
        (f"loopback TCP round trip (1 byte, {tcp} calls)", lambda: _tcp(tcp, bound)),
        (f"pipe round trip between two threads (1 byte, {pipe} calls)", lambda: _pipe(pipe, bound)),
        (f"fsync of 4 KB ({fsyncs} calls, a temporary file under bench/)", lambda: _fsync(fsyncs)),
        ("clock source", lambda: _read("/sys/devices/system/clocksource/clocksource0/current_clocksource")),
        ("/proc/stat", lambda: _steal_iowait(before, _cpu_times())),
    ]
    lines = []
    for label, probe in probes:
        try:
            lines.append(f"{label}: {probe()}")
        except Exception as e:
            lines.append(f"{label}: failed: {type(e).__name__}: {e}")
    try:
        vulnerabilities = sorted(Path("/sys/devices/system/cpu/vulnerabilities").iterdir())
        if not vulnerabilities:
            raise FileNotFoundError("no entries")
        lines += [f"mitigation {p.name}: {_read(str(p))}" for p in vulnerabilities]
    except Exception as e:
        lines.append(f"mitigations: failed: {type(e).__name__}: {e}")
    return lines


def preflight(dsn: str | None = None, *, min_free_gb: float = MIN_FREE_GB, need: tuple[str, ...] = ()) -> dict:
    """Refuse a run that couldn't complete or would measure the wrong thing: the database must answer and
    have pgvector; the disk under bench/ must have room for results and logs; modules the run imports must
    be installed. Servers a crashed run left behind are terminated first (they would compete for the
    CPU the run measures). Returns what it found, for the run's environment record."""
    import importlib.util

    missing = [m for m in need if importlib.util.find_spec(m) is None]
    if missing:
        raise BenchmarkRefused(f"missing modules {missing}: pip install -e '.[dev,server,bench]'")
    free_gb = shutil.disk_usage(RUNS.parent).free / 1e9
    if free_gb < min_free_gb:
        raise BenchmarkRefused(f"{free_gb:.1f} GB free under {RUNS.parent}; {min_free_gb} GB needed")
    import psycopg

    from receiptdb.ledger import DEFAULT_DSN, database_versions

    dsn = dsn or os.environ.get("RECEIPTDB_DIRECT_DSN") or os.environ.get("RECEIPTDB_DSN", DEFAULT_DSN)
    try:
        with psycopg.connect(dsn, connect_timeout=5, autocommit=True) as conn:
            # A fresh database (CI's service container) has pgvector available but not yet created: create
            # it as the ledger's schema setup would. Refuse only where it isn't available at all.
            try:
                conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
            except psycopg.Error:
                pass  # not available, or not ours to create: the check below says so
            versions = database_versions(conn)
    except psycopg.OperationalError as e:
        raise BenchmarkRefused(f"the database at {dsn.split('@')[-1]} doesn't answer: {e}") from None
    if not versions["pgvector"]:
        raise BenchmarkRefused("pgvector isn't installed in the database, and couldn't be created")
    return {"free_gb": round(free_gb, 1), "reaped": kill_tracked(), **versions}


def licensed(*features: str) -> str:
    """A throwaway signing key and a licence it signs for `features`, the way ee/tests/conftest.py does: the
    module's public key is replaced in this process and RECEIPTDB_LICENSE set, so no real key is involved. Needs
    ReceiptDB Enterprise installed (`make install-ee`); imported here, not at module level (this module stays
    importable without it). Returns the licence."""
    import base64
    from datetime import date, timedelta

    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    import receiptdb_ee.license as lic
    if not features:
        raise ValueError("licensed() needs at least one feature")
    unknown = sorted(set(features) - set(lic.FEATURES))
    if unknown:
        raise ValueError(f"unknown licence features {unknown}; known: {', '.join(lic.FEATURES)}")
    tools = str(Path(__file__).resolve().parents[1] / "ee" / "tools")
    if tools not in sys.path:
        sys.path.insert(0, tools)
    from issue_license import issue

    key = Ed25519PrivateKey.generate()
    lic.PUBLIC_KEY_B64 = base64.urlsafe_b64encode(key.public_key().public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw)).rstrip(b"=").decode()
    licence = issue(key, "Bench", (date.today() + timedelta(days=1)).isoformat(), list(features))
    os.environ["RECEIPTDB_LICENSE"] = licence
    return licence


def recall_summary(per_query: list[float], k: int) -> dict:
    """Mean recall@k over the queries with a 95% confidence interval (issue hunt H-017: a mean of 30
    queries reported to three decimals carried noise larger than the differences it was read for)."""
    n = len(per_query)
    mean = statistics.fmean(per_query)
    half = 1.96 * statistics.stdev(per_query) / math.sqrt(n) if n > 1 else 1.0
    return {f"recall@{k}": round(mean, 3), "ci95": round(half, 3), "queries": n}


# The smoke gate: metric name -> which direction is a regression.
LOWER_IS_BETTER = ("search_p50_ms", "api_search_p50_ms")
HIGHER_IS_BETTER = ("ingest_chunks_per_s", "api_searches_per_s")
RECALL = "recall@10"


def compare(baseline: dict, current: dict, *, tolerance: float = 0.2, recall_slack: float = 0.01) -> list[str]:
    """The regressions `current` shows against `baseline` (both a smoke run's `metrics`): a p50 latency more
    than `tolerance` worse, a throughput more than `tolerance` lower, or recall under the filter below the
    baseline's by more than `recall_slack` (the workplan's gate). Empty when the run passes. A metric one
    side lacks is skipped; a metric only the baseline has is reported, since the run measured less."""
    problems = []
    for name in LOWER_IS_BETTER:
        if name in baseline and name in current and current[name] > baseline[name] * (1 + tolerance):
            problems.append(f"{name}: {current[name]} ms, baseline {baseline[name]} ms (more than {tolerance:.0%} slower)")
    for name in HIGHER_IS_BETTER:
        if name in baseline and name in current and current[name] < baseline[name] * (1 - tolerance):
            problems.append(f"{name}: {current[name]}, baseline {baseline[name]} (more than {tolerance:.0%} lower)")
    if RECALL in baseline and RECALL in current and current[RECALL] < baseline[RECALL] - recall_slack:
        problems.append(f"{RECALL} under the filter: {current[RECALL]}, baseline {baseline[RECALL]} (slack {recall_slack})")
    for name in (*LOWER_IS_BETTER, *HIGHER_IS_BETTER, RECALL):
        if name in baseline and name not in current:
            problems.append(f"{name}: in the baseline but not measured by this run")
    return problems


if __name__ == "__main__":
    # `python3 bench/harness.py costs`: the database machine's leg of environment.txt (bench/run-all.sh, over DB_SSH).
    if sys.argv[1:] != ["costs"]:
        sys.exit("usage: python3 bench/harness.py costs")
    print("\n".join(machine_costs()))
