"""`scripts/check-coverage.py` (M5-12) over synthetic `coverage json` reports, and, on CI's Test step (where
COVERAGE_PROCESS_START is set), that a `receipt` subprocess is measured and a past release's tree is not."""

import ast
import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
spec = importlib.util.spec_from_file_location("check_coverage", ROOT / "scripts/check-coverage.py")
cc = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cc)


def report(files: dict[str, tuple[int, int]]) -> dict:
    return {"files": {p: {"summary": {"covered_lines": c, "num_statements": s}} for p, (c, s) in files.items()}}


@pytest.fixture
def tree(tmp_path):
    for rel in ("receiptdb/a.py", "receiptdb/b.py", "receiptdb/integrations/c.py", "receiptdb/__init__.py",
                "ee/receiptdb_ee/e.py", "ee/receiptdb_ee/connectors/f.py"):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text("")
    return tmp_path


REPORT = report({"receiptdb/a.py": (80, 100), "receiptdb/b.py": (50, 100), "receiptdb/integrations/c.py": (90, 100),
                 "receiptdb/__init__.py": (0, 10),                        # an __init__ under 20 statements: exempt
                 "ee/receiptdb_ee/e.py": (70, 100), "ee/receiptdb_ee/connectors/f.py": (60, 100),
                 "tests/test_x.py": (1, 1)})                               # outside every map


def floors(**files) -> dict:
    full = {"receiptdb/a.py": 78, "receiptdb/b.py": 48, "receiptdb/integrations/c.py": 88, "ee/receiptdb_ee/e.py": 68,
            "ee/receiptdb_ee/connectors/f.py": 58}
    full.update(files)
    full = {k: v for k, v in full.items() if v is not None}
    return {"community": {"total": 70, "files": {k: v for k, v in full.items() if k.startswith("receiptdb/")}},
            "full": {"total": 68, "files": full}}


def test_the_floors_hold(tree):
    failures, notes = cc.check(REPORT, floors(), "full", tree)
    assert failures == []
    assert notes[-1] == "total (full): 70.0% over 5 files, floor 68%"


def test_a_file_under_its_floor_fails_naming_it(tree):
    failures, _ = cc.check(REPORT, floors(**{"receiptdb/b.py": 51}), "full", tree)
    assert failures == ["receiptdb/b.py: 50.0% is under its floor of 51%"]


def test_a_file_without_a_floor_fails(tree):
    failures, _ = cc.check(REPORT, floors(**{"ee/receiptdb_ee/connectors/f.py": None}), "full", tree)
    assert failures == ["ee/receiptdb_ee/connectors/f.py: no floor (60.0% measured; a new module's floor is that less 2: 58)"]


def test_a_floor_for_a_missing_file_fails(tree):
    failures, _ = cc.check(REPORT, floors(**{"receiptdb/gone.py": 40}), "full", tree)
    assert failures == ["receiptdb/gone.py: a floor for a file that no longer exists"]


def test_the_total_is_checked(tree):
    f = floors()
    f["full"]["total"] = 71
    failures, _ = cc.check(REPORT, f, "full", tree)
    assert failures == ["total: 70.0% is under its floor of 71%"]


def test_five_points_over_is_a_note_not_a_failure(tree):
    failures, notes = cc.check(REPORT, floors(**{"receiptdb/a.py": 75}), "full", tree)
    assert failures == [] and "receiptdb/a.py: 80.0% against a floor of 75% (raise it by hand)" in notes


def test_community_holds_receiptdb_alone(tree):
    assert sorted(cc.measured(REPORT, "community")) == ["receiptdb/a.py", "receiptdb/b.py", "receiptdb/integrations/c.py"]
    failures, notes = cc.check(REPORT, floors(), "community", tree)
    assert failures == [] and notes[-1].startswith("total (community): 73.3% over 3 files")


def test_the_map_follows_the_tree(tmp_path, monkeypatch, capsys):
    """`full` where ee/ exists, else `community` (the export's tree)."""
    (tmp_path / "r.json").write_text(json.dumps(report({"receiptdb/a.py": (80, 100)})))
    (tmp_path / "f.json").write_text(json.dumps({"community": {"total": 0, "files": {"receiptdb/a.py": 90}}}))
    monkeypatch.setattr(cc, "ROOT", tmp_path)  # no ee/ here
    (tmp_path / "receiptdb").mkdir()
    (tmp_path / "receiptdb/a.py").write_text("")
    assert cc.main([str(tmp_path / "r.json"), "--floors", str(tmp_path / "f.json")]) == 1
    assert "(community)" in capsys.readouterr().out
    (tmp_path / "ee").mkdir()
    assert cc.main([str(tmp_path / "r.json"), "--floors", str(tmp_path / "f.json")]) == 1
    assert "has no 'full' map" in capsys.readouterr().out


def test_write_sets_measured_less_two_rounded_down_and_keeps_the_other_map(tmp_path):
    (tmp_path / "r.json").write_text(json.dumps(REPORT))
    (tmp_path / "f.json").write_text(cc.dump(floors()))
    assert cc.main([str(tmp_path / "r.json"), "--floors", str(tmp_path / "f.json"), "--map", "community", "--write"]) == 0
    text = (tmp_path / "f.json").read_text()
    written = json.loads(text)
    assert written["community"] == {"total": 71, "files": {"receiptdb/a.py": 78, "receiptdb/b.py": 48,
                                                           "receiptdb/integrations/c.py": 88}}
    assert written["full"] == floors()["full"]
    assert text.index('"community"') < text.index('"full"')  # the export drops the `full` block by pattern


def test_the_committed_floors_cover_the_tree():
    """Every file of the map this tree checks has a floor and every floor a file (the check's last two rules, on the
    committed file, without a run)."""
    data = json.loads((ROOT / "tests/coverage_floors.json").read_text())
    which = "full" if (ROOT / "ee").is_dir() else "community"
    files = {str(p.relative_to(ROOT)) for d in ("receiptdb", "ee/receiptdb_ee") if (ROOT / d).is_dir()
             for p in (ROOT / d).rglob("*.py")}
    files = {f for f in files if cc.in_scope(f, which)}
    assert set(data[which]["files"]) <= files                       # every floor names a file
    assert {f for f in files if not f.endswith("__init__.py")} <= set(data[which]["files"])  # every module has one


# ------------------------------------------------------------------ subprocesses counted, and only ours (CI)

def _function_lines(path: Path, name: str) -> set[int]:
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.FunctionDef) and node.name == name:
            return set(range(node.lineno, node.end_lineno + 1))
    raise AssertionError(f"no {name} in {path}")


@pytest.mark.skipif(not os.environ.get("COVERAGE_PROCESS_START"),
                    reason="coverage is measured on CI's Test step: COVERAGE_PROCESS_START unset")
def test_a_cli_subprocess_is_measured_and_an_old_tree_is_not(tmp_path):
    import coverage
    data_dir = tmp_path / "data"
    data_dir.mkdir()
    env = {**os.environ, "COVERAGE_FILE": str(data_dir / ".coverage")}
    r = subprocess.run([sys.executable, "-m", "receiptdb", "--help"], cwd=tmp_path, env=env, capture_output=True, text=True,
                       timeout=120)
    assert r.returncode == 0, r.stderr
    old = tmp_path / "old"  # a past release's tree, as the upgrade tests extract one and run it with cwd there
    (old / "receiptdb").mkdir(parents=True)
    (old / "receiptdb/cli.py").write_text("def main():\n    return 1\n" * 3 + "\n" * 4000)
    subprocess.run([sys.executable, "-c", "import runpy; runpy.run_path('receiptdb/cli.py', run_name='m')['main']()"],
                   cwd=old, env=env, check=True, timeout=120)
    found = sorted(data_dir.glob(".coverage.*"))
    assert len(found) >= 2, found
    cli, main_lines, seen = ROOT / "receiptdb/cli.py", _function_lines(ROOT / "receiptdb/cli.py", "main"), set()
    for f in found:
        d = coverage.CoverageData(str(f))
        d.read()
        for name in d.measured_files():
            path = Path(name)
            assert path.is_absolute() and path.resolve().is_relative_to(ROOT.resolve()), f"{name}: outside the workspace"
            lines = d.lines(name) or []
            assert max(lines, default=0) <= len(path.read_text().splitlines()), f"{name}: a line past the file's end"
            if path.resolve() == cli.resolve():
                seen |= set(lines)
    assert seen & main_lines, "receiptdb/cli.py's main() wasn't measured in the subprocess"
