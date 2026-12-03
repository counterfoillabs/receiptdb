"""The command-line, HTTP and configuration references (docs/cli.md, docs/http-api.md, docs/configuration.md) are
rendered from the code by scripts/reference.py; this fails when a committed file no longer matches, so none drifts."""

import difflib
import importlib.util
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture
def reference(monkeypatch):
    pytest.importorskip("fastapi")
    spec = importlib.util.spec_from_file_location("reference", ROOT / "scripts" / "reference.py")
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setattr(sys, "path", [str(ROOT), str(ROOT / "ee"), *sys.path])
    spec.loader.exec_module(module)
    for name in list(__import__("os").environ):  # render with the defaults, as the script does
        if name.startswith("RECEIPTDB_") or name in ("USER", "ANTHROPIC_API_KEY", "OPENAI_API_KEY"):
            monkeypatch.delenv(name)
    return module


def _needs_ee_tree() -> None:
    """The Enterprise reference is rendered from, and compared with, the private tree: an export has neither, even where
    a developer's environment has Enterprise installed (G-41)."""
    if not (ROOT / "ee").exists():
        pytest.skip("no ee/ here (the Community export)")


def _same(rendered: str, path: Path) -> None:
    committed = path.read_text()
    if rendered != committed:
        diff = "".join(difflib.unified_diff(committed.splitlines(True), rendered.splitlines(True),
                                            str(path.relative_to(ROOT)), "rendered"))
        pytest.fail(f"{path.name} is out of date: run `python scripts/reference.py` and commit\n{diff}")


def test_the_cli_reference_matches_the_parsers(reference):
    pytest.importorskip("receiptdb_ee")  # the committed file has the Enterprise section
    _needs_ee_tree()
    _same(reference.render_cli(), ROOT / "docs" / "cli.md")


def test_the_http_reference_matches_the_routes(reference):
    pytest.importorskip("receiptdb_ee")
    _needs_ee_tree()
    _same(reference.render_http(), ROOT / "docs" / "http-api.md")


def test_the_http_reference_names_every_route_enterprise_registers_inline():
    """The routes `receiptdb_ee.install` adds by hand (not through a router) are listed by hand in the script."""
    import re
    pytest.importorskip("receiptdb_ee")
    _needs_ee_tree()  # reads ee/, which the Community export leaves out
    source = (ROOT / "ee" / "receiptdb_ee" / "__init__.py").read_text()
    doc = (ROOT / "docs" / "http-api.md").read_text()
    paths = set(re.findall(r'@ctx\.app\.(?:get|post|put|delete)\("([^"]+)"', source))
    assert paths, "the grep finds the inline routes"
    missing = {p for p in paths if f"`{p}`" not in doc and not p.endswith((".svg", ".ico"))}
    assert not missing, f"add to scripts/reference.py's Enterprise rows: {missing}"


def test_the_configuration_reference_matches_the_registry(reference):
    """docs/configuration.md is rendered from receiptdb.config (M6-24 piece 6): one table per area, with each setting's
    default, secret, edition and description. Compared in this repository only, with Enterprise's settings (ee/)."""
    _needs_ee_tree()
    _same(reference.render_configuration(), ROOT / "docs" / "configuration.md")


def test_the_cli_reference_is_arranged_by_task(reference):
    """Every top-level command of both CLIs is in exactly one of scripts/reference.py's tasks, and the index links each."""
    pytest.importorskip("receiptdb_ee")
    _needs_ee_tree()
    from receiptdb.cli import build_parser
    from receiptdb_ee.cli import build_parser as build_ee_parser

    named = [c for _, commands in reference.TASKS for c in commands]
    assert len(named) == len(set(named)), "a command in two tasks"
    every = {f"{prog} {name}" for prog, parser in (("receipt", build_parser()), ("receipt-ee", build_ee_parser()))
             for name in reference._subcommands(parser)}
    assert set(named) == every
    doc = (ROOT / "docs" / "cli.md").read_text()
    index = doc[doc.index("## Commands by task"):doc.index("## Scripting")]
    for command in every:
        assert f"](#{reference._slug('`' + command + '`')})" in index, command


def test_the_dsr_openapi_document_matches_the_routes(reference):
    """The DSR target's published contract (roadmap M3-09) is rendered from the server's routes, so it can't drift."""
    _same(reference.render_dsr_openapi(), ROOT / "docs" / "dsr-openapi.json")
