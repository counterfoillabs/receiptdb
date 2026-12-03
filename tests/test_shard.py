"""CI's shards (tests/shard.py, scripts/check-shards.py): every test runs once across a leg's shards, by file, balanced
by the measured seconds, and the coverage job refuses a set of reports that isn't the whole suite."""

import copy
import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests import shard

ROOT = Path(__file__).resolve().parents[1]


def load_check():
    spec = importlib.util.spec_from_file_location("check_shards", ROOT / "scripts/check-shards.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_files_go_heaviest_first_to_the_lightest_shard():
    weights = {"a.py": 100, "b.py": 60, "c.py": 50, "d.py": 10}
    assert shard.assign(["d.py", "c.py", "b.py", "a.py"], 2, weights) == {"a.py": 1, "b.py": 2, "c.py": 2, "d.py": 1}
    # a file the durations don't list weighs their median (55 here), and the order of collection doesn't matter
    got = shard.assign(["new.py", "a.py", "b.py", "c.py", "d.py"], 2, weights)
    assert got == shard.assign(["d.py", "c.py", "new.py", "b.py", "a.py"], 2, weights)
    assert got == {"a.py": 1, "b.py": 2, "new.py": 2, "c.py": 1, "d.py": 2}
    assert set(shard.assign(list(weights), 3, {}).values()) == {1, 2, 3}  # no durations: by path, evenly
    # one entry per collected test: a file's count of tests moves no file (the median is over files), so a collection
    # without a database (scripts/ci_services.py's, where a module collects 1 test, not 71) picks the Test step's shards
    many = ["a.py"] * 71 + ["b.py", "c.py", "d.py", "new.py"]
    assert shard.assign(many, 2, weights) == got


def test_the_measured_durations_balance_the_suite():
    """tests/shard_durations.json splits the suite into CI's six shards within a fifth of each other, and lists only files
    that exist (a file renamed or removed leaves a stale weight: `scripts/check-shards.py --write` refreshes them)."""
    weights = json.loads(shard.DURATIONS.read_text())
    assert weights and all((ROOT / f).is_file() for f in weights), [f for f in weights if not (ROOT / f).is_file()]
    got = shard.assign(list(weights), 6, weights)
    loads = [sum(w for f, w in weights.items() if got[f] == k) for k in range(1, 7)]
    # a file is the unit: one heavier than a sixth of the suite (tests/test_exports.py, about 490 s of 2,030 on
    # Ubicloud's 4-CPU runner, 2026-11-30) is a shard nearly alone, and the other five share the rest within a fifth
    heaviest = max(weights, key=weights.get)
    if weights[heaviest] > sum(weights.values()) / 6:
        alone = got[heaviest]
        assert loads[alone - 1] <= 1.1 * weights[heaviest], (heaviest, loads)
        loads = [x for k, x in enumerate(loads, 1) if k != alone]
    assert max(loads) <= 1.2 * min(loads), loads


@pytest.mark.parametrize("value", ["2", "0/2", "3/2", "a/b"])
def test_a_malformed_shard_is_a_usage_error(value):
    with pytest.raises(pytest.UsageError):
        shard.parse(value)


CONFTEST = f"""
import sys
sys.path.insert(0, {str(ROOT)!r})
from tests import shard

def pytest_configure(config):
    shard.install(config)

def pytest_sessionfinish(session, exitstatus):
    if part := shard.active(session.config):
        part.write({{"typed": [["GET", "/a"], ["GET", "/b"]], "checked": [["GET", "/a" if part.k == 1 else "/b"]]}})
"""


def run_shards(tmp_path: Path, n: int, *args: str) -> Path:
    suite, out = tmp_path / "suite", tmp_path / "reports"
    suite.mkdir()
    out.mkdir()
    (suite / "conftest.py").write_text(CONFTEST)
    for name in "abcde":
        # a pytest the test starts in a subprocess (test_exports runs the Community suite) mustn't inherit the shard
        (suite / f"test_{name}.py").write_text("import os\n" + "".join(
            f"def test_{name}{i}():\n    assert 'RECEIPTDB_TEST_SHARD' not in os.environ\n" for i in range(3)))
    env = {k: v for k, v in os.environ.items() if not k.startswith("RECEIPTDB_TEST_SHARD")}
    for k in range(1, n + 1):
        r = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", *args, "."], cwd=suite,
                           capture_output=True, text=True,
                           env={**env, "RECEIPTDB_TEST_SHARD": f"{k}/{n}",
                                "RECEIPTDB_TEST_SHARD_REPORT": str(out / f"shard.leg.{k}.json")})
        assert r.returncode == 0, r.stdout + r.stderr
        assert f"shard {k}/{n} (RECEIPTDB_TEST_SHARD):" in r.stdout and "deselected" in r.stdout
    return out


def test_two_shards_run_every_test_once_and_the_check_says_so(tmp_path, capsys):
    out = run_shards(tmp_path, 2)
    reports = [json.loads((out / f"shard.leg.{k}.json").read_text()) for k in (1, 2)]
    mine = [i for r in reports for i in r["mine"]]
    assert sorted(mine) == sorted(f"test_{n}.py::test_{n}{i}" for n in "abcde" for i in range(3))
    assert {len({i.split("::")[0] for i in r["mine"]}) for r in reports} == {2, 3}  # by file, never split
    check = load_check()
    assert check.problems(check.load(out)) == []


def test_the_check_refuses_a_missing_shard_a_repeat_and_an_unchecked_response(tmp_path):
    check = load_check()
    out = run_shards(tmp_path, 2, "-k", "not test_e")  # the shard runs after -k: it splits what is left
    legs = check.load(out)
    assert check.problems(legs) == []
    one = {"leg": {1: legs["leg"][1]}}
    assert check.problems(one) == ["leg: shards [1] reported of [2]"]
    twice = copy.deepcopy(legs)
    twice["leg"][2]["mine"] = twice["leg"][2]["mine"][:-1] + twice["leg"][1]["mine"][:1]
    assert "not the 12 collected, each once" in check.problems(twice)[0]
    unchecked = copy.deepcopy(legs)
    unchecked["leg"][2]["contract"]["checked"] = []
    assert check.problems(unchecked) == ["leg: contract: no test produced a checked response for [('GET', '/b')] "
                                         "(tests/contract.py)"]
    retyped = copy.deepcopy(legs)
    retyped["leg"][2]["contract"]["typed"] = [["GET", "/a"]]
    assert check.problems(retyped) == ["leg: the shards read different typed operations (docs/openapi-stable.json)"]
    unchecked["leg"][2]["contract"] = None
    assert check.problems(unchecked) == ["leg: shard(s) [2] not of a whole run"]
    assert check.problems({}) == ["no shard reports (shard.<leg>.<k>.json)"]
