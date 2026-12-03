"""M5-41: `receipt serve` pins each worker to its own core, or cores. The plan from fixture topology and cgroup text (runs
anywhere); the slot claim, the thread move and the server's workers on Linux only (the CI runners)."""
import os
import subprocess
import sys
import textwrap

import pytest

from receiptdb import pinning
from receiptdb.pinning import start as real_start  # conftest makes pinning.start a no-op in the test process


def smt_adjacent(n):  # siblings 0,1 / 2,3 / ... (the CCX53's numbering)
    return {c: f"{c - c % 2}-{c - c % 2 + 1}" for c in range(n)}


def smt_split(n):  # siblings c and c + n/2 (common on bare metal)
    h = n // 2
    return {c: f"{c % h},{c % h + h}" for c in range(n)}


@pytest.mark.parametrize("workers,per,slots", [
    (1, 2, [(0, 1, 2, 3)]),
    (2, 2, [(0, 1, 2, 3), (4, 5, 6, 7)]),
    (4, 2, [(0, 1, 2, 3), (4, 5, 6, 7), (8, 9, 10, 11), (12, 13, 14, 15)]),
    (8, 2, [tuple(range(i * 4, i * 4 + 4)) for i in range(8)]),
    (16, 2, [(i * 2, i * 2 + 1) for i in range(16)]),  # shrunk to one core each
    (1, 1, [(0, 1)]),
])
def test_32_cpus_in_16_smt_pairs(workers, per, slots):
    p = pinning.plan(workers, range(32), smt_adjacent(32), per=per)
    assert p.reason is None and list(p.slots) == slots
    assert all(set(a).isdisjoint(b) for i, a in enumerate(p.slots) for b in p.slots[i + 1:])


def test_siblings_stay_together_when_numbered_apart():
    assert pinning.plan(2, range(32), smt_split(32)).slots == ((0, 16), (1, 17))
    assert pinning.plan(2, range(32), smt_split(32), per=2).slots == ((0, 1, 16, 17), (2, 3, 18, 19))


def test_eight_cpus_four_workers_one_core_each():
    assert pinning.plan(4, range(8), smt_adjacent(8)).slots == ((0, 1), (2, 3), (4, 5), (6, 7))


@pytest.mark.parametrize("workers", [1, 2, 4])
def test_a_small_set_is_left_alone(workers):
    p = pinning.plan(workers, range(2), smt_adjacent(2))  # one core, at the default of one a worker
    assert p.reason == "small" and p.slots == ()
    p = pinning.plan(workers, range(4), smt_adjacent(4), per=2)
    assert p.reason == "small" and p.slots == ()


def test_four_cpus_pin_one_core_a_worker_by_default():  # the 4-vCPU box: one core a worker paid there (M5-41's grid)
    assert pinning.plan(1, range(4), smt_adjacent(4)).slots == ((0, 1),)
    assert pinning.plan(2, range(4), smt_adjacent(4)).slots == ((0, 1), (2, 3))


def test_six_cpus_one_worker_two_cores():
    assert pinning.plan(1, range(6), smt_adjacent(6), per=2).slots == ((0, 1, 2, 3),)
    assert pinning.plan(1, range(6), smt_adjacent(6)).slots == ((0, 1),)


def test_more_workers_than_cores_share_round_robin():
    p = pinning.plan(16, range(16), smt_adjacent(16))  # 8 cores
    assert p.per == 1 and len(p.slots) == 16
    assert p.slots[:8] == p.slots[8:] == tuple((i * 2, i * 2 + 1) for i in range(8))


def test_no_topology_is_one_cpu_a_core():
    assert pinning.plan(2, range(8), {}, per=2).slots == ((0, 1), (2, 3))
    assert pinning.plan(2, range(8), {}).slots == ((0,), (1,))


def test_a_cpuset_with_gaps_uses_only_its_cpus():
    cpus = [0, 1, 2, 3, 8, 9, 10, 11]
    p = pinning.plan(2, cpus, smt_adjacent(16), per=2)
    assert p.slots == ((0, 1, 2, 3), (8, 9, 10, 11))


def test_a_cpuset_that_splits_a_core_keeps_its_half():
    p = pinning.plan(1, [1, 2, 3, 4, 5], smt_adjacent(8), per=2)
    assert p.cores == ((1,), (2, 3), (4, 5)) and p.slots == ((1, 2, 3),)


def test_a_quota_on_the_whole_machine_pins_nothing():
    p = pinning.plan(1, range(32), smt_adjacent(32), online=range(32), quota=2.0)
    assert p.reason == "quota" and p.slots == ()


def test_a_quota_inside_a_narrower_cpuset_still_pins():
    p = pinning.plan(2, range(8), smt_adjacent(32), online=range(32), quota=4.0, per=2)
    assert p.reason is None and p.slots == ((0, 1, 2, 3), (4, 5, 6, 7))


def test_off_and_platform():
    assert pinning.plan(2, range(32), {}, mode="off").reason == "off"
    assert pinning.plan(2, range(32), {}, platform_ok=False).reason == "platform"


@pytest.mark.parametrize("text,cpus", [("0-3,8-11\n", (0, 1, 2, 3, 8, 9, 10, 11)), ("5", (5,)), ("0,2", (0, 2))])
def test_parse_cpus(text, cpus):
    assert pinning.parse_cpus(text) == cpus


@pytest.mark.parametrize("args,cpus", [(("max 100000",), None), (("200000 100000",), 2.0), ((None, "-1", "100000"), None),
                                       ((None, "150000", "100000"), 1.5), ((None,), None)])
def test_quota(args, cpus):
    assert pinning.quota_cpus(*args) == cpus


def test_describe():
    assert pinning.describe(pinning.plan(2, range(32), smt_adjacent(32), per=2)) == \
        "16 cores, 2 a worker: worker 0: CPUs 0-3; worker 1: CPUs 4-7"
    assert pinning.describe(pinning.plan(2, range(32), smt_adjacent(32))) == \
        "16 cores, 1 a worker: worker 0: CPUs 0-1; worker 1: CPUs 2-3"
    assert pinning.describe(pinning.plan(1, range(4), smt_adjacent(4), per=2)) == \
        "not pinned: 2 cores, no more than RECEIPTDB_PIN_CORES (2)"
    assert pinning.describe(pinning.plan(1, range(2), smt_adjacent(2))) == "not pinned: 1 core, no more than RECEIPTDB_PIN_CORES (1)"


def test_without_receipt_serve_nothing_happens(monkeypatch):
    monkeypatch.delenv(pinning.SLOTS, raising=False)
    real_start()
    assert pinning.status()["pinned"] is False and pinning.status()["reason"] == "not under receipt serve"


def test_config_check_shows_the_plan_and_pins_nothing():
    env = {**os.environ, "RECEIPTDB_WORKERS": "2"}
    before = os.sched_getaffinity(0) if hasattr(os, "sched_getaffinity") else None
    out = subprocess.run([sys.executable, "-m", "receiptdb.cli", "config", "check", "--offline", "--json"],
                         capture_output=True, text=True, env=env)
    import json
    pin = json.loads(out.stdout)["pinning"]
    assert pin is not None, "config check found errors, so it printed no plan: " + out.stdout[-500:]
    assert {"plan", "pinned", "reason", "slots", "fits"} <= set(pin)
    if before is not None:
        assert os.sched_getaffinity(0) == before


def test_config_check_fits_one_worker_per_vcpu(monkeypatch):
    """The sizing guidance is one process per vCPU: 4 CPUs on 2 cores fit 4 workers, and a quota of 3 CPUs fits 3."""
    from receiptdb import cli
    cores = ((0, 1), (2, 3))
    plan = pinning.Plan(2, (0, 1, 2, 3), cores, ((0, 1), (2, 3)), 1, None)
    monkeypatch.setattr(pinning, "machine_plan", lambda workers: plan)
    assert cli._config_pinning()["fits"] == 4
    quota = pinning.Plan(2, (0, 1, 2, 3), cores, (), 1, "quota", 3.0)
    monkeypatch.setattr(pinning, "machine_plan", lambda workers: quota)
    assert cli._config_pinning()["fits"] == 3


linux = pytest.mark.skipif(not hasattr(os, "sched_setaffinity") or not os.path.isdir("/proc/self/task"),
                           reason="CPU affinity is Linux's")


def one_cpu_a_core(root):
    """A sysfs for `machine_plan` to read: this process's CPUs each a core of its own, and the machine's real online
    list and cgroup files (a quota still pins nothing). CI's 2-vCPU runner is one core of two SMT siblings, which the
    default of one core a worker leaves alone ("small"); as two cores, its two CPUs are two slots, so the claim, the
    move and the workers' pins run there on real CPUs. The grouping by real topology is the plan tests' above."""
    cpu = root / "devices/system/cpu"
    cpu.mkdir(parents=True)
    (root / "fs").symlink_to("/sys/fs")
    (cpu / "online").symlink_to("/sys/devices/system/cpu/online")
    for c in os.sched_getaffinity(0):
        topo = cpu / f"cpu{c}/topology"
        topo.mkdir(parents=True)
        (topo / "core_cpus_list").write_text(f"{c}\n")
    return root


CLAIM = textwrap.dedent("""
    import os, sys, time
    from pathlib import Path
    from receiptdb import pinning
    pinning._RETRY_FOR = float(sys.argv[1])
    pinning._SYS = Path(sys.argv[3])
    pinning.start()
    print(pinning.STATE.get("slot"), pinning.STATE["reason"], flush=True)
    time.sleep(float(sys.argv[2]))
    print(pinning.STATE.get("slot"), pinning.STATE["reason"], flush=True)
""")


@linux
def test_processes_claim_distinct_slots_and_a_freed_one_is_retaken(tmp_path):
    if len(os.sched_getaffinity(0)) < 2:
        pytest.skip("one CPU")
    sysfs = one_cpu_a_core(tmp_path / "sys")
    env = {**os.environ, pinning.SLOTS: "2", "RECEIPTDB_PIN_CORES": "1", "RECEIPTDB_PIN_PORT": "test:1",
           "XDG_RUNTIME_DIR": str(tmp_path)}
    run = lambda retry, hold: subprocess.Popen([sys.executable, "-c", CLAIM, str(retry), str(hold), str(sysfs)],  # noqa: E731
                                               stdout=subprocess.PIPE, text=True, env=env)
    a, b = run(0, 3), run(0, 3)
    first = sorted([a.stdout.readline().split()[:2], b.stdout.readline().split()[:2]])
    if first == [["None", "quota"], ["None", "quota"]]:
        pytest.skip("a CPU quota on the whole machine")  # refused on CI, whose runners have none
    assert first == [["0", "None"], ["1", "None"]], first
    c = run(5, 2)  # all held: starts unpinned, takes a slot when one frees
    assert c.stdout.readline().split()[0] == "None"
    a.kill()
    a.wait()
    later = c.stdout.readline().split()
    assert later[0] in ("0", "1") and later[1] == "None"
    for p in (b, c):  # each ends on its own after its hold: a killed process never writes its coverage data, and
        try:          # these two are the measured runs of the claim, the pin and the retry (the coverage job's floor)
            p.wait(timeout=30)
        finally:
            p.kill()
            p.wait()


@linux
def test_a_run_directory_that_isnt_ours_pins_nothing(tmp_path, monkeypatch):
    target = tmp_path / "elsewhere"
    target.mkdir()
    (tmp_path / f"receiptdb-pin-{os.getuid()}-test_2").symlink_to(target)
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))
    monkeypatch.setenv("RECEIPTDB_PIN_PORT", "test:2")
    assert pinning._run_dir() is None


@linux
def test_threads_started_before_the_pin_are_moved_and_later_ones_inherit():
    code = textwrap.dedent("""
        import os, threading, time
        from receiptdb import pinning
        ev = threading.Event()
        t = threading.Thread(target=ev.wait, daemon=True); t.start()
        cpu = sorted(os.sched_getaffinity(0))[0]
        pinning.pin({cpu})
        late = threading.Thread(target=ev.wait, daemon=True); late.start()
        allowed = lambda tid: open(f"/proc/self/task/{tid}/status").read().split("Cpus_allowed_list:")[1].split()[0]
        print(cpu, allowed(t.native_id), allowed(late.native_id), allowed(threading.get_native_id()))
        ev.set()
    """)
    out = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True).stdout.split()
    assert out[1] == out[2] == out[3] == out[0]


def _children(pid):
    """The pids whose parent is `pid`, from /proc."""
    out = []
    for d in os.listdir("/proc"):
        if d.isdigit():
            try:
                stat = open(f"/proc/{d}/stat").read()
            except OSError:  # gone meanwhile
                continue
            if int(stat.rsplit(")", 1)[1].split()[1]) == pid:
                out.append(int(d))
    return out


def _pinned_workers(sup, want, exclude=(), seconds=90):
    """{pid: affinity} of the supervisor's children pinned to a single CPU, once `want` of them (none in `exclude`)
    hold distinct ones and no child in `exclude` is left; read from the kernel, so not dependent on which worker
    accepts a request (CI's pg16 and pg17 session legs on 8612fc0, 2026-11-01: one pid answered /v1/status in 40 s).
    The supervisor's other child, multiprocessing's resource tracker, keeps the full set."""
    import time
    deadline, pinned = time.monotonic() + seconds, {}
    while time.monotonic() < deadline:
        kids = _children(sup.pid)
        pinned = {}
        for pid in kids:
            try:
                cpus = os.sched_getaffinity(pid)
            except OSError:
                continue
            if len(cpus) == 1:
                pinned[pid] = cpus
        fresh = {pid: c for pid, c in pinned.items() if pid not in exclude}
        if len({frozenset(c) for c in fresh.values()}) >= want and not set(kids) & set(exclude):
            return fresh
        time.sleep(0.2)
    return pinned


def _status(port, seconds=60):
    """One worker's `process` from /v1/status, once one serves: a worker pins in create_app, before it listens."""
    import json
    import time
    import urllib.request
    deadline = time.monotonic() + seconds
    while True:
        req = urllib.request.Request(f"http://127.0.0.1:{port}/v1/status", headers={"Authorization": "Bearer k"})
        try:
            with urllib.request.urlopen(req, timeout=10) as r:
                return json.load(r)["process"]
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.2)


def _report_matches(port, workers, err):
    """One /v1/status: the worker that answers is one of `workers` and reports its real affinity."""
    proc = _status(port)
    assert proc["pid"] in workers and proc["pinned"], (proc, workers, err.read_text()[-2000:])
    assert proc["cpus"] == pinning._ranges(workers[proc["pid"]]), (proc, workers)


@linux
@pytest.mark.timeout(240)  # its waits (90 s, 60 s) and the supervisor's 30 s stop, so a failure reports serve.err
def test_receipt_serve_pins_each_worker_and_not_the_supervisor(tmp_path, monkeypatch):
    """Scenario 4: two workers on one core each (RECEIPTDB_PIN_CORES=1, on `one_cpu_a_core`'s topology, so CI's
    2-vCPU runner pins), each reporting a different set, the supervisor's affinity unchanged; after SIGHUP the
    replacements take the freed slots."""
    import signal
    import socket
    import psycopg
    from receiptdb import config
    from tests import isolation
    try:
        psycopg.connect(config.get("RECEIPTDB_DSN"), connect_timeout=3).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    if len(os.sched_getaffinity(0)) < 2:
        pytest.skip("one CPU")
    sysfs = one_cpu_a_core(tmp_path / "sys")
    with monkeypatch.context() as m:
        m.setenv("RECEIPTDB_PIN_CORES", "1")  # as the server below runs
        m.setattr(pinning, "_SYS", sysfs)
        nothing = pinning.machine_plan(2).reason
    if nothing == "quota":
        pytest.skip("a CPU quota on the whole machine")  # refused on CI, whose runners have none
    assert nothing is None
    site = tmp_path / "site"  # each spawned worker reads the same topology: a sitecustomize runs before its create_app
    site.mkdir()
    (site / "sitecustomize.py").write_text(f"from pathlib import Path\nfrom receiptdb import pinning\n"
                                           f"pinning._SYS = Path({str(sysfs)!r})\n")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    env = {**os.environ, "RECEIPTDB_API_KEY": "k", "RECEIPTDB_PIN_CORES": "1", "XDG_RUNTIME_DIR": str(tmp_path),
           "RECEIPTDB_SCHEMA": isolation.scoped("receipt_test_pinning"),
           "PYTHONPATH": os.pathsep.join(filter(None, [str(site), os.environ.get("PYTHONPATH")]))}
    env.pop(pinning.SLOTS, None)
    err = open(tmp_path / "serve.err", "w")  # a file, not a pipe: a full pipe would block the workers (Fable's read 1)
    sup = subprocess.Popen([sys.executable, "-m", "receiptdb.cli", "serve", "--workers", "2", "--port", str(port)],
                           env=env, stdout=subprocess.DEVNULL, stderr=err)
    try:
        log = tmp_path / "serve.err"
        workers = _pinned_workers(sup, 2)
        assert len({frozenset(c) for c in workers.values()}) == 2, (workers, log.read_text()[-2000:])
        assert os.sched_getaffinity(sup.pid) == os.sched_getaffinity(0)  # the supervisor took no slot
        _report_matches(port, workers, log)
        sup.send_signal(signal.SIGHUP)  # the replacements take the freed slots, the old workers gone
        fresh = _pinned_workers(sup, 2, exclude=set(workers), seconds=60)
        assert len({frozenset(c) for c in fresh.values()}) == 2 and not set(fresh) & set(workers), (
            fresh, workers, log.read_text()[-2000:])
        _report_matches(port, fresh, log)
    finally:
        sup.terminate()
        try:
            sup.wait(timeout=30)
        except subprocess.TimeoutExpired:
            sup.kill()
            sup.wait()
        err.close()


V2_SELF = "0::/system.slice/receipt.service\n"


@pytest.mark.parametrize("files,cpus", [
    ({"cpu.max": "max 100000"}, None),                                              # a container, no limit
    ({"cpu.max": "200000 100000"}, 2.0),                                            # its own namespace: the root
    ({"system.slice/receipt.service/cpu.max": "150000 100000", "cpu.max": "max 100000"}, 1.5),  # CPUQuota=150%
    ({"system.slice/cpu.max": "400000 100000", "system.slice/receipt.service/cpu.max": "max 100000"}, 4.0),
    ({"system.slice/cpu.max": "400000 100000", "system.slice/receipt.service/cpu.max": "100000 100000"}, 1.0),
])
def test_the_tightest_quota_on_the_cgroup_and_its_ancestors(files, cpus):
    assert pinning.cgroup_quota(V2_SELF, files.get) == cpus


def test_a_v1_cgroup_quota():
    self_cg = "4:cpu,cpuacct:/docker/abc\n2:memory:/docker/abc\n"
    files = {"cpu,cpuacct/docker/abc/cpu.cfs_quota_us": "50000", "cpu,cpuacct/docker/abc/cpu.cfs_period_us": "100000"}
    assert pinning.cgroup_quota(self_cg, files.get) == 0.5
    assert pinning.cgroup_quota(self_cg, {}.get) is None
    hybrid = "12:cpu,cpuacct:/docker/abc\n1:name=systemd:/docker/abc\n0::/docker/abc\n"  # Ubuntu 18.04's layout
    assert pinning.cgroup_quota(hybrid, files.get) == 0.5
