"""One shard of the suite, chosen by file (CI's python legs run as six shards each; `.github/workflows/ci.yml`).

`RECEIPTDB_TEST_SHARD=K/N` keeps the collected tests of the files assigned to shard K of N and deselects the rest. The
assignment is deterministic and the same in every shard of a run: the collected files, heaviest first by their measured
seconds in `tests/shard_durations.json` (a file it doesn't list weighs the median), each to the lightest shard so far,
ties to the lower shard and the earlier path. A file is never split, so its module fixtures run once, in one shard.

`RECEIPTDB_TEST_SHARD_REPORT=PATH` writes what `scripts/check-shards.py` checks across a leg's shards: the collected
node ids' count and digest, the shard's own ids, its files' measured seconds (what `--write` rebalances from) and,
for a whole run, the stable responses its tests checked (tests/conftest.py's contract check runs on the union).

`RECEIPTDB_TEST_SHARD_FILES=PATH` names the file list CI's services step wrote (`scripts/ci_services.py prepare
--files`): the files it started this shard's services for, from a collection made before Postgres was up. The two
collections can differ (a file that collects no test without a database moves the others), and then the shard would
run files whose services nobody started: a different list stops the run before any test, as a usage error naming the
files (FY-3). A missing list stops it too (the guard is wired wrong); a list whose collection failed (every service
started) is nothing to compare.
"""

import hashlib
import json
import os
import statistics
import time
from pathlib import Path

import pytest

VAR, REPORT, FILES = "RECEIPTDB_TEST_SHARD", "RECEIPTDB_TEST_SHARD_REPORT", "RECEIPTDB_TEST_SHARD_FILES"
# The first line of a file list whose collection failed: the services step started every group, nothing to compare
EVERY_GROUP = "# the collection failed: every service group started"
NAME = "receiptdb-shard"
DURATIONS = Path(__file__).resolve().parent / "shard_durations.json"


def parse(value: str) -> tuple[int, int]:
    try:
        k, n = (int(x) for x in value.split("/"))
    except ValueError:
        raise pytest.UsageError(f"{VAR}={value!r}: expected K/N, for example 1/2") from None
    if not 1 <= k <= n:
        raise pytest.UsageError(f"{VAR}={value!r}: K must be 1 to N")
    return k, n


def assign(files: list[str], n: int, weights: dict[str, float]) -> dict[str, int]:
    """Each file's shard, 1 to n: longest first to the lightest shard (ties to the lower shard, then the path). `files`
    may repeat a file (one entry per collected test); the median is over the distinct files, so how many tests a file
    collects never moves another file: scripts/ci_services.py collects without a database (tests/test_fuzz_api.py
    collects 1 test, not 71) and must pick the same shards as the Test step, or a shard runs without its services."""
    files = sorted(set(files))
    known = [weights[f] for f in files if f in weights]
    default = statistics.median(known) if known else 1.0
    load = [0.0] * n
    out = {}
    for f in sorted(files, key=lambda f: (-weights.get(f, default), f)):
        i = min(range(n), key=lambda i: (load[i], i))
        out[f] = i + 1
        load[i] += weights.get(f, default)
    return out


def file_of(nodeid: str) -> str:
    return nodeid.split("::", 1)[0]


def differs(listed: str | None, mine: set[str], k: int, n: int) -> str | None:
    """Why this shard's files aren't the ones the services step listed (`listed`: the list's text, None when it is
    missing), or None when they are, or when that step's collection failed and it started every group."""
    if listed is None:
        return (f"{FILES} names no file: the services step writes the list (scripts/ci_services.py prepare --files) "
                "before this step reads it")
    lines = [line.strip() for line in listed.splitlines() if line.strip()]
    if lines[:1] == [EVERY_GROUP]:
        return None
    theirs = set(lines)
    if theirs == mine:
        return None
    return (f"shard {k}/{n}: the services step chose this shard's services for other test files than this run "
            f"collected (the two collections differ: one before Postgres was up, FY-3), so a file may run without its "
            f"services. Only here: {sorted(mine - theirs) or 'none'}; only there: {sorted(theirs - mine) or 'none'}")


class Shard:
    def __init__(self, k: int, n: int, weights: dict[str, float], report: str | None = None,
                 files: str | None = None):
        self.k, self.n, self.weights, self.report, self.files = k, n, weights, report, files
        self.all: list[str] = []
        self.mine: list[str] = []
        self.seconds: dict[str, float] = {}
        self.started: dict[str, float] = {}

    @pytest.hookimpl(trylast=True)  # after every other selection (-k, -m, --deselect): the shard splits what is left
    def pytest_collection_modifyitems(self, config, items):
        self.all = [i.nodeid for i in items]
        shard = assign([file_of(i) for i in self.all], self.n, self.weights)
        keep = [i for i in items if shard[file_of(i.nodeid)] == self.k]
        drop = [i for i in items if shard[file_of(i.nodeid)] != self.k]
        if drop:
            config.hook.pytest_deselected(items=drop)
        items[:] = keep
        self.mine = [i.nodeid for i in keep]
        if self.files:
            path = Path(self.files)
            problem = differs(path.read_text() if path.is_file() else None, {file_of(i) for i in self.mine},
                              self.k, self.n)
            if problem:
                raise pytest.UsageError(problem)

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_protocol(self, item, nextitem):
        t = time.monotonic()  # setup, call and teardown, module fixtures included: the wall time the file costs
        yield
        f = file_of(item.nodeid)
        self.seconds[f] = self.seconds.get(f, 0.0) + time.monotonic() - t

    def pytest_terminal_summary(self, terminalreporter) -> None:
        total = sum(self.seconds.values())
        terminalreporter.write_line(f"shard {self.k}/{self.n} ({VAR}): {len(self.mine)} of {len(self.all)} tests, "
                                    f"{len({file_of(i) for i in self.mine})} files, {total:.0f} s in them")

    def write(self, contract: dict | None) -> None:
        """The report `scripts/check-shards.py` reads; `contract` is None unless this shard is of a whole run that
        passed (a failed shard's report still has its seconds)."""
        path = self.report
        if not path:
            return
        digest = hashlib.sha256("\n".join(sorted(self.all)).encode()).hexdigest()
        Path(path).write_text(json.dumps({
            "shard": self.k, "of": self.n, "collected": len(self.all), "digest": digest, "mine": self.mine,
            "seconds": {f: round(s, 1) for f, s in sorted(self.seconds.items())}, "contract": contract}) + "\n")


def install(config) -> None:
    """Called from both conftests' `pytest_configure`: one plugin, by name, when RECEIPTDB_TEST_SHARD is set."""
    value = os.environ.get(VAR)
    if value and not config.pluginmanager.has_plugin(NAME):
        k, n = parse(value)
        report, files = os.environ.get(REPORT), os.environ.get(FILES)
        # this process alone: a test that runs pytest in a subprocess (the Community export's suite) runs it whole
        for name in (VAR, REPORT, FILES):
            os.environ.pop(name, None)
        weights = json.loads(DURATIONS.read_text()) if DURATIONS.exists() else {}
        config.pluginmanager.register(Shard(k, n, weights, report, files), name=NAME)


def active(config) -> Shard | None:
    return config.pluginmanager.get_plugin(NAME)
