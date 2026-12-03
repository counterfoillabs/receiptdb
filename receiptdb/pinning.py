"""`receipt serve` pins each worker to its own core, or cores (M5-41, perf P37).

A thread hand-off across an unpinned VM's cores costs far more than within a few (FP-1's cause, findings "The M5-36
run of 2026-10-30"), so each worker takes a slot of the CPUs the process was given, SMT siblings together, and stays
there. The plan is pure functions over the affinity set and the sysfs and cgroup texts, so it is tested without a
machine; `start` applies it in a worker. Nothing is pinned on a small set, under a CPU quota on the whole machine (a
shared host: every replica would start at CPU 0), off Linux, or without `receipt serve` (RECEIPTDB_PIN_SLOTS, internal).
"""
from __future__ import annotations

import dataclasses
import logging
import os
import stat
import tempfile
import threading
import time
from pathlib import Path

from . import config

log = logging.getLogger("receiptdb.pinning")

SLOTS = "RECEIPTDB_PIN_SLOTS"  # set by `receipt serve` just before uvicorn starts the workers; not a setting
_SYS = Path("/sys")
_RETRY_EVERY, _RETRY_FOR = 0.5, 60.0


@dataclasses.dataclass(frozen=True)
class Plan:
    """The slots for `workers` workers: each slot's CPUs, or none and why."""
    workers: int
    cpus: tuple[int, ...]           # the usable set, as the process was given it
    cores: tuple[tuple[int, ...], ...]  # that set grouped into cores, in order
    slots: tuple[tuple[int, ...], ...]  # one per worker; empty when nothing is pinned
    per: int                        # cores a slot
    reason: str | None              # why nothing is pinned (None: pinned)
    quota: float | None = None      # the cgroup's CPU quota, in CPUs


def parse_cpus(text: str) -> tuple[int, ...]:
    """A kernel CPU list ("0-3,8-11", "5") as sorted CPUs."""
    out: set[int] = set()
    for part in text.strip().split(","):
        if not part:
            continue
        lo, _, hi = part.partition("-")
        out.update(range(int(lo), int(hi or lo) + 1))
    return tuple(sorted(out))


def group_cores(cpus, siblings: dict[int, str]) -> tuple[tuple[int, ...], ...]:
    """`cpus` grouped into cores: `siblings[cpu]` is that CPU's sibling list (sysfs `core_cpus_list`); a CPU without
    one is a core of its own. Only CPUs in the set count, so a cpuset that splits a core keeps its own half."""
    usable, seen, cores = set(cpus), set(), []
    for cpu in sorted(usable):
        if cpu in seen:
            continue
        core = tuple(c for c in parse_cpus(siblings[cpu]) if c in usable) if cpu in siblings else (cpu,)
        core = core if cpu in core else (cpu,)
        seen.update(core)
        cores.append(core)
    return tuple(cores)


def quota_cpus(cpu_max: str | None, cfs_quota: str | None = None, cfs_period: str | None = None) -> float | None:
    """The cgroup's CPU quota in CPUs (v2 `cpu.max` "200000 100000"; v1 quota and period), None when unlimited."""
    if cpu_max is not None:
        q, _, p = cpu_max.strip().partition(" ")
        return None if q == "max" else int(q) / int(p or 100000)
    if cfs_quota is not None and int(cfs_quota) > 0:
        return int(cfs_quota) / int(cfs_period or 100000)
    return None


def cgroup_quota(self_cgroup: str | None, read) -> float | None:
    """The tightest CPU quota on this process's cgroup and its ancestors, in CPUs: `self_cgroup` is
    /proc/self/cgroup's text, `read(path)` a file under /sys/fs/cgroup or None. A container with its own cgroup
    namespace sees its limit at the root; a systemd unit's `CPUQuota=` or a nested cgroup sits further down."""
    v2, v1 = None, None
    for line in (self_cgroup or "").splitlines():
        hier, _, rest = line.partition(":")
        ctrls, _, path = rest.partition(":")
        if hier == "0" and ctrls == "":
            v2 = path
        elif "cpu" in ctrls.split(","):
            v1 = (ctrls, path)
    found = []
    if v2 is not None:
        parts = [x for x in v2.strip("/").split("/") if x]
        for i in range(len(parts), -1, -1):
            q = quota_cpus(read("/".join(parts[:i] + ["cpu.max"])))
            if q is not None:
                found.append(q)
    if not found and v1 is not None:  # v1, or a hybrid layout: v2's line beside v1's cpu controller
        ctrls, path = v1
        parts = [x for x in path.strip("/").split("/") if x]
        for base in (ctrls, "cpu"):
            for i in range(len(parts), -1, -1):
                d = "/".join([base] + parts[:i])
                q = quota_cpus(None, read(d + "/cpu.cfs_quota_us"), read(d + "/cpu.cfs_period_us"))
                if q is not None:
                    found.append(q)
            if found:
                break
    if v2 is None and v1 is None:  # no /proc/self/cgroup: the root files only
        q = quota_cpus(read("cpu.max"), read("cpu/cpu.cfs_quota_us"), read("cpu/cpu.cfs_period_us"))
        found += [q] if q is not None else []
    return min(found) if found else None


def plan(workers: int, cpus, siblings: dict[int, str], *, online=None, quota: float | None = None,
         mode: str = "auto", per: int = 1, platform_ok: bool = True) -> Plan:
    """Each of `workers` workers a slot of `per` cores of `cpus` (shrunk to fit, at least one; round-robin when there
    are more workers than cores), or no slots and the reason: `off`, `platform`, `small` (no more than `per` cores),
    `quota` (a CPU quota with the whole online machine in the set)."""
    cpus = tuple(sorted(cpus))
    cores = group_cores(cpus, siblings)
    none = lambda why: Plan(workers, cpus, cores, (), per, why, quota)  # noqa: E731
    if mode == "off":
        return none("off")
    if not platform_ok:
        return none("platform")
    if len(cores) <= per:
        return none("small")
    if quota is not None and online is not None and set(cpus) >= set(online):
        return none("quota")
    n = max(1, min(per, len(cores) // workers))
    count = len(cores) // n
    slots = tuple(tuple(sorted(c for core in cores[(i % count) * n:(i % count) * n + n] for c in core))
                  for i in range(workers))
    return Plan(workers, cpus, cores, slots, n, None, quota)


def _read(path: Path) -> str | None:
    try:
        return path.read_text()
    except OSError:
        return None


def machine_plan(workers: int) -> Plan:
    """The plan on this machine for `workers` workers, from the process's affinity, sysfs and its cgroup."""
    if not hasattr(os, "sched_getaffinity") or not hasattr(os, "sched_setaffinity"):
        return plan(workers, range(os.cpu_count() or 1), {}, platform_ok=False,
                    mode=config.get("RECEIPTDB_PIN_WORKERS"), per=config.get("RECEIPTDB_PIN_CORES"))
    cpus = os.sched_getaffinity(0)
    siblings = {}
    for cpu in cpus:
        topo = _SYS / f"devices/system/cpu/cpu{cpu}/topology"
        text = _read(topo / "core_cpus_list") or _read(topo / "thread_siblings_list")
        if text:
            siblings[cpu] = text
    online = _read(_SYS / "devices/system/cpu/online")
    cg = _SYS / "fs/cgroup"
    quota = cgroup_quota(_read(Path("/proc/self/cgroup")), lambda rel: _read(cg / rel))
    return plan(workers, cpus, siblings, online=parse_cpus(online) if online else None, quota=quota,
                mode=config.get("RECEIPTDB_PIN_WORKERS"), per=config.get("RECEIPTDB_PIN_CORES"))


def describe(p: Plan) -> str:
    """One line for `config check` and the log."""
    if p.reason:
        why = {"off": "RECEIPTDB_PIN_WORKERS=off", "platform": "no CPU affinity on this platform",
               "small": f"{_cores(len(p.cores))}, no more than RECEIPTDB_PIN_CORES ({p.per})",
               "quota": "a CPU quota on the whole machine (a shared host)"}[p.reason]
        return f"not pinned: {why}"
    slots = "; ".join(f"worker {i}: CPUs {_ranges(s)}" for i, s in enumerate(p.slots))
    return f"{_cores(len(p.cores))}, {p.per} a worker: {slots}"


def _cores(n: int) -> str:
    return f"{n} core" if n == 1 else f"{n} cores"


def _ranges(cpus) -> str:
    out, cpus = [], sorted(cpus)
    start = prev = cpus[0]
    for c in cpus[1:] + [None]:
        if c is not None and c == prev + 1:
            prev = c
            continue
        out.append(str(start) if start == prev else f"{start}-{prev}")
        if c is not None:
            start = prev = c
    return ",".join(out)


# ---- in a worker

STATE: dict = {"pinned": False, "reason": "not under receipt serve", "cpus": None}
_held: list = []  # the slot's open file, held for the worker's life


def _run_dir() -> Path | None:
    port = os.environ.get("RECEIPTDB_PIN_PORT", "")
    base = Path(os.environ.get("XDG_RUNTIME_DIR") or tempfile.gettempdir())
    d = base / f"receiptdb-pin-{os.getuid()}-{port.replace(':', '_')}"
    try:
        d.mkdir(mode=0o700, exist_ok=True)
        st = os.lstat(d)
    except OSError:
        return None
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode) or st.st_uid != os.getuid():
        return None
    return d


def _claim(d: Path, n: int) -> int | None:
    import fcntl  # POSIX only; start() gets here only where sched_setaffinity exists
    for i in range(n):
        fd = os.open(d / f"slot-{i}", os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            continue
        _held.append(fd)
        return i
    return None


def pin(cpus) -> None:
    """This process's threads onto `cpus`: the calling thread first, then every other one until the list is stable
    (sched_setaffinity is per thread on Linux; threads started later inherit it)."""
    os.sched_setaffinity(0, cpus)
    done: set[str] = set()
    while True:
        tids = set(os.listdir("/proc/self/task")) - done
        if not tids:
            return
        for tid in tids:
            try:
                os.sched_setaffinity(int(tid), cpus)
            except OSError:  # a thread that ended meanwhile
                pass
        done |= tids


def _set(slot, p: Plan, i: int) -> None:
    pin(slot)
    STATE.update(pinned=True, reason=None, cpus=_ranges(slot), slot=i)
    log.info("worker pinned to CPUs %s (slot %d of %d, %d of %d cores; RECEIPTDB_PIN_WORKERS=auto)",
             _ranges(slot), i, p.workers, p.per, len(p.cores))


def start() -> None:
    """In a worker under `receipt serve` (RECEIPTDB_PIN_SLOTS set): claim a slot and pin to it, or say why not. With
    every slot held (a SIGHUP restart starts the replacement before stopping the old worker), start unpinned and keep
    trying for a minute from a daemon thread."""
    n = os.environ.get(SLOTS)
    if not n or _held:
        return
    p = machine_plan(int(n))
    STATE.update(pinned=False, reason=p.reason, cpus=_ranges(p.cpus) if p.cpus else None)
    if p.reason:
        log.info("worker %s", describe(p))
        return
    d = _run_dir()
    if d is None:
        STATE["reason"] = "run directory"
        log.warning("worker not pinned: its run directory isn't this user's own")
        return
    i = _claim(d, p.workers)
    if i is not None:
        _set(p.slots[i], p, i)
        return
    STATE["reason"] = "no free slot"

    def retry():
        deadline = time.monotonic() + _RETRY_FOR
        while time.monotonic() < deadline:
            time.sleep(_RETRY_EVERY)
            j = _claim(d, p.workers)
            if j is not None:
                _set(p.slots[j], p, j)
                return
        log.warning("worker not pinned: all %d slots stayed held for %.0f s (more processes than --workers?)",
                    p.workers, _RETRY_FOR)
    threading.Thread(target=retry, name="pin-retry", daemon=True).start()


def status() -> dict:
    """What this worker got, for `/v1/status`."""
    return {"pid": os.getpid(), "pinned": STATE["pinned"], "cpus": STATE["cpus"], "reason": STATE["reason"]}
