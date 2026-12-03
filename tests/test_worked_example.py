"""The worked example (M6-15): `examples/every_copy/walkthrough.py` and its page, `docs/worked-example.md`.

The script withdraws a source and erases a person, checking each step from the database. These tests run it as a
reader does, prove its checks fail when the erasure or the retraction does nothing, and keep the page equal to what
it prints. Each run uses `receipt_test_every_copy`, never the reader's schema name.
"""

import ast
import importlib.util
import inspect
import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path

import psycopg
import pytest

from receiptdb import Ledger
from tests import helpers

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "examples/every_copy/walkthrough.py"
PAGE = ROOT / "docs/worked-example.md"
SCHEMA = "receipt_test_every_copy"
STEPS = 6


@pytest.fixture(scope="module", autouse=True)
def postgres():
    try:
        Ledger.connect(schema=SCHEMA).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")


def run_script(cwd: Path) -> subprocess.CompletedProcess:
    env = {**os.environ, "RECEIPTDB_EXAMPLE_SCHEMA": SCHEMA, "PYTHONPATH": os.pathsep.join(
        p for p in (str(ROOT), os.environ.get("PYTHONPATH")) if p)}
    return subprocess.run([sys.executable, str(SCRIPT)], cwd=cwd, env=env, capture_output=True, text=True, timeout=120)


def normalise(text: str) -> str:
    """The output with what differs between runs as `…`: record IDs (shown as their first ten hex digits)."""
    return re.sub(r"\b[0-9a-f]{10}\b", "…", text)


def steps(out: str) -> dict[int, str]:
    return {int(m.group(1)): m.group(2) for m in re.finditer(r"^(\d)\. .*?\n(.*?)(?=^\d\. |\Z)", out, re.S | re.M)}


def load_script(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_EXAMPLE_SCHEMA", SCHEMA)
    spec = importlib.util.spec_from_file_location("every_copy_walkthrough", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_the_worked_example_runs_and_every_check_holds(tmp_path):
    first = run_script(tmp_path)
    assert first.returncode == 0, first.stdout + first.stderr
    assert "✗" not in first.stdout and first.stdout.rstrip().endswith("every check held")
    found = steps(first.stdout)
    assert sorted(found) == list(range(1, STEPS + 1))
    for n, body in found.items():
        assert "✓" in body, f"step {n} checked nothing"
    assert "checked 5 erased records: no leftovers" in found[6]
    assert (tmp_path / "jane-erasure.json").exists()
    again = run_script(tmp_path)  # repeatable: the schema is made afresh, and the output is the same
    assert again.returncode == 0, again.stdout + again.stderr
    assert normalise(again.stdout) == normalise(first.stdout)


@pytest.mark.parametrize("method, step", [("erase", 5), ("retract", 4)])
def test_a_broken_erasure_or_retraction_fails_the_example(monkeypatch, tmp_path, capsys, method, step):
    """The checks check: an erasure or a retraction that commits nothing (run as its own dry run) fails its step."""
    mod = load_script(monkeypatch)
    real = getattr(Ledger, method)

    def does_nothing(self, *a, **kw):
        return real(self, *a, **{**kw, "dry_run": True})

    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(Ledger, method, does_nothing)
    assert mod.main() == 1
    out = capsys.readouterr().out
    found = steps(out)
    assert max(found) == step and "✗" in found[step], out
    assert all("✗" not in found[n] for n in found if n != step)


def page_blocks() -> list[str]:
    return re.findall(r"^```text\n(.*?)^```$", PAGE.read_text(), re.S | re.M)


def test_the_page_shows_what_the_script_prints(tmp_path):
    out = run_script(tmp_path)
    assert out.returncode == 0, out.stdout + out.stderr
    printed = normalise(out.stdout).replace(SCHEMA, "receipt_example_every_copy")  # the page shows the default name
    # The run's first line, a block per step, the last line: each a block on the page, in order.
    assert [b.strip() for b in page_blocks()] == [p.strip() for p in printed.split("\n\n")], \
        "the page's output blocks drifted from what the script prints: update docs/worked-example.md"
    # Every command the page gives is one `receipt --help` lists.
    from receiptdb.cli import build_parser
    commands = next(a.choices for a in build_parser()._actions if getattr(a, "choices", None))
    given = re.findall(r"^\s*\$ receipt ([a-z-]+)", PAGE.read_text(), re.M)
    assert given and set(given) <= set(commands), set(given) - set(commands)
    for link in re.findall(r"\]\(([^)#\s]+)(?:#[^)]*)?\)", PAGE.read_text()):
        if not link.startswith(("http://", "https://")):
            assert (PAGE.parent / link).exists(), link


def test_the_worked_example_needs_only_the_core_package():
    deps = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["dependencies"]
    allowed = {"receiptdb"} | {re.match(r"[A-Za-z0-9_.-]+", d).group(0).replace("-", "_") for d in deps}
    imported = set()
    for node in ast.walk(ast.parse(SCRIPT.read_text())):
        if isinstance(node, ast.Import):
            imported |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom):
            imported.add(node.module.split(".")[0])
    assert imported - allowed <= set(sys.stdlib_module_names), imported - allowed - set(sys.stdlib_module_names)


def test_the_every_table_search_is_the_suites(monkeypatch):
    """The script's copy of `tables_containing` (and `schema_text`, which it reads) is the suite's, line for line:
    the search a reader runs is the one `test_erasure.py` runs."""
    mod = load_script(monkeypatch)
    for name in ("schema_text", "tables_containing"):
        assert inspect.getsource(getattr(mod, name)) == inspect.getsource(getattr(helpers, name)), name
