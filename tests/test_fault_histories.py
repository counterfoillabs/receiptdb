"""The fault harness against a real server (roadmap M5-46, `bench/faults/`): every deterministic case in both pooler
modes (the erasure's cuts and plants, and each lifecycle operation, retract, supersede, quarantine, release and
relabel, cut mid-transaction and after `COMMIT`, with their plants: piece 7), each plant caught with exactly its
invariants, and one short randomized `erasure` run per mode with no violation of E0 to E6 (the design's D3: a
5-minute budget in CI's `fault-histories` job; RECEIPTDB_FAULT_LIFECYCLE_POOLERS=transaction, say, runs the lifecycle
operations' cases in that mode alone, to run fewer locally).

It starts `receipt serve` processes and cuts their connections, so it runs only when asked:
RECEIPTDB_FAULT_HISTORIES=1 (`make test-fault-histories`; CI's `fault-histories` job, `ci.yml`). It
uses the Postgres and PgBouncers named by RECEIPTDB_FAULT_PG, RECEIPTDB_FAULT_BOUNCER_TRANSACTION and
RECEIPTDB_FAULT_BOUNCER_SESSION (host:port each), or else starts its own with `bench/faults/stack.py` (Docker; prefix
RECEIPTDB_FAULT_PREFIX, default `receiptdb-faults-test`, removed after) on RECEIPTDB_FAULT_PORT_BASE (default 56201)
and the two ports after it; the proxy and the API take the next two. The default is `stack.py`'s and the runners' too,
so a stack already up on those ports (yours, or another run's) makes the containers fail to start: name its
addresses, or move the base (and the prefix, beside another run of this test). The transaction-mode pooler it starts
has `stack.POOLER_POOL` server connections (8); RECEIPTDB_FAULT_POOLER_POOL=4 is CI's services' shape. Each case's
history, report and server log go to RECEIPTDB_FAULT_OUT when it is set (CI uploads it when the step fails), else to
pytest's temporary directory. The harness's logic without a server is `tests/test_fault_checker.py`."""

import argparse
import os
import shutil
from pathlib import Path

import pytest

from bench.faults import commit_cut, erasure_cut, stack

pytestmark = pytest.mark.skipif(
    os.environ.get("RECEIPTDB_FAULT_HISTORIES") != "1",
    reason="runs the fault harness against its own containers: RECEIPTDB_FAULT_HISTORIES=1 (make test-fault-histories)")

PREFIX = os.environ.get("RECEIPTDB_FAULT_PREFIX", "receiptdb-faults-test")
SHORT = ["--seed", "11", "--docs", "10", "--chunks", "300", "--duration", "20", "--cut-min", "0.3", "--cut-max", "1.2"]


@pytest.fixture(scope="module")
def addrs():
    base = int(os.environ.get("RECEIPTDB_FAULT_PORT_BASE", "56201"))
    named = [os.environ.get(v) for v in ("RECEIPTDB_FAULT_PG", "RECEIPTDB_FAULT_BOUNCER_TRANSACTION",
                                         "RECEIPTDB_FAULT_BOUNCER_SESSION")]
    ports = {"proxy_port": base + 3, "api_port": base + 4}
    if all(named):
        yield {"pg": named[0], "transaction": named[1], "session": named[2], **ports}
        return
    assert not any(named), "name all three of RECEIPTDB_FAULT_PG and the two bouncers, or none"
    assert shutil.which("docker"), "RECEIPTDB_FAULT_HISTORIES=1 without the addresses needs Docker"
    stack.down(PREFIX)
    try:
        pool = int(os.environ.get("RECEIPTDB_FAULT_POOLER_POOL", stack.POOLER_POOL))
        yield {**stack.up(PREFIX, base, base + 1, base + 2, pool), **ports}
    finally:
        stack.down(PREFIX)


def out_dir(tmp_path, name: str) -> Path:
    keep = os.environ.get("RECEIPTDB_FAULT_OUT")
    return Path(keep) / name if keep else tmp_path


def opts(addrs, pooler: str, **extra) -> argparse.Namespace:
    return argparse.Namespace(pg=addrs["pg"], bouncer=addrs[pooler], pooler=pooler, proxy_port=addrs["proxy_port"],
                              api_port=addrs["api_port"], containers="", fixed_width=False, **extra)


# The lifecycle operations' cases (retract to relabel, `op` not `erase`) run in the modes RECEIPTDB_FAULT_LIFECYCLE_POOLERS
# names, both by default (CI and the nightly run both); naming one runs fewer locally. The erasure's cases, its plants and the short runs run in both modes always.
LIFECYCLE_POOLERS = [m for m in os.environ.get("RECEIPTDB_FAULT_LIFECYCLE_POOLERS", "transaction,session").split(",") if m]
assert set(LIFECYCLE_POOLERS) <= {"transaction", "session"} and LIFECYCLE_POOLERS, \
    "RECEIPTDB_FAULT_LIFECYCLE_POOLERS: transaction, session or both, comma-separated"
CASE_RUNS = [(case, pooler) for case, c in commit_cut.CASES.items() for pooler in ("transaction", "session")
             if c.op == "erase" or pooler in LIFECYCLE_POOLERS]


@pytest.mark.parametrize(("case", "pooler"), CASE_RUNS, ids=[f"{c}-{m}" for c, m in CASE_RUNS])
def test_each_case_has_its_outcome(addrs, pooler, case, tmp_path):
    row = commit_cut.run_case(opts(addrs, pooler, chunks=commit_cut.CHUNKS), case, out_dir(tmp_path, "cases"))
    assert row["as_expected"], row["problems"]
    if commit_cut.CASES[case].plant:
        assert row["violations"], "a plant run that passes fails the step"


@pytest.mark.parametrize("pooler", ["transaction", "session"])
def test_a_short_randomized_run_holds_e0_to_e6(addrs, pooler, tmp_path):
    a = erasure_cut.parser().parse_args(["--pg", addrs["pg"], "--bouncer", addrs[pooler], "--pooler", pooler,
                                         "--proxy-port", str(addrs["proxy_port"]),
                                         "--api-port", str(addrs["api_port"]), *SHORT])
    rep = erasure_cut.run_once(a, a.seed, out_dir(tmp_path, f"short-{pooler}"))
    assert rep["violations_by_invariant"] == {}, rep["violations"][:3]
    assert rep["faults"].get("cut", 0) > 0
    assert rep["settle"]["not_settled"] == [], rep["settle"]   # each settling erase: its outcome, seconds and note
    assert rep["documents"] == {"erased": a.docs, "intact": 0, "partial": 0}  # every document settled, none torn
