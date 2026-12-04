"""The public surface's tiers (ADR-0013, M6-01): every route, command, adapter, MCP tool and client method has one;
the OpenAPI document carries it; the stable routes' document is frozen; the page lists the stable surface."""
from __future__ import annotations

import argparse
import importlib.util
import inspect
import logging
import pkgutil
import re
import warnings
from pathlib import Path

import pytest
from fastapi.routing import APIRoute

from receiptdb import stability
from receiptdb.server import create_app

ROOT = Path(__file__).resolve().parent.parent
SCHEMA = "receipt_test_stability"


@pytest.fixture(scope="module")
def app():
    from receiptdb import Ledger
    Ledger.connect(schema=SCHEMA).init_schema(reset=True)
    return create_app(schema=SCHEMA, api_key="k")


@pytest.fixture(scope="module")
def check():
    spec = importlib.util.spec_from_file_location("check_openapi_stable", ROOT / "scripts" / "check-openapi-stable.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _flat(routes):
    """The route table with an included router's routes in place (FastAPI keeps `include_router` as one entry)."""
    for route in routes:
        if isinstance(route, APIRoute):
            yield route
        elif getattr(route, "original_router", None) is not None:  # fastapi >= 0.142 keeps an included router whole
            yield from _flat(route.original_router.routes)
        elif hasattr(route, "routes"):
            yield from _flat(route.routes)


def _api_routes(app):
    for route in _flat(app.routes):
        if route.path not in stability.UNTIERED_PATHS:
            for method in sorted(route.methods - {"HEAD", "OPTIONS"}):
                yield method, route.path


def test_every_route_has_a_tier(app):
    unmarked = [f"{m} {p}" for m, p in _api_routes(app) if stability.route_tier(m, p) is None]
    assert not unmarked, f"place these in receiptdb/stability.py (ADR-0013): {unmarked}"


def test_every_listed_route_exists(app):
    """A route the table names but the app no longer has is a stale entry (or a removed stable route: the policy)."""
    have = {f"{m} {p}" for m, p in _api_routes(app)}
    optional = {"POST /v1/dsr/transcend"}  # mounted only when configured
    stale = sorted(k for k in stability.ROUTES if k not in have and k not in optional)
    assert not stale, f"not in the route table any more: {stale}"


def test_the_openapi_document_marks_every_operation(app):
    document = app.openapi()
    unmarked, tiers = [], set()
    for path, operations in document["paths"].items():
        for method, operation in operations.items():
            tier = operation.get("x-stability")
            tiers.add(tier)
            if tier not in stability.TIERS:
                unmarked.append(f"{method.upper()} {path}")
    assert not unmarked
    assert stability.STABLE in tiers and stability.BETA in tiers
    assert document["paths"]["/v1/search"]["post"]["x-stability"] == stability.STABLE
    assert document["paths"]["/v1/memory/add"]["post"]["x-stability"] == stability.BETA


def test_the_frozen_stable_document_matches_the_routes(app, check):
    """docs/openapi-stable.json is the stable routes' document: regenerate it with --write when a change is meant."""
    wanted = check.render(check.stable_document(app))
    current = check.DOCUMENT.read_text()
    diffs = check.differences(current, wanted)
    assert not diffs, "docs/openapi-stable.json is behind (python scripts/check-openapi-stable.py --write):\n" + "\n".join(diffs)
    document = check.stable_document(app)
    assert all(op["x-stability"] == stability.STABLE for ops in document["paths"].values() for op in ops.values())
    assert "/v1/memory/add" not in document["paths"]
    refs = check._refs(document["paths"])
    assert refs <= set(document["components"]["schemas"]), "a stable operation references a schema the document lacks"


def test_generated_response_titles_do_not_fail_the_check(check):
    """FastAPI titles an untyped response "Response <Name> <Path> <Method>"; a rename of that convention changes nothing
    the contract holds, so the check drops those titles and keeps a declared model's (EP-1)."""
    op = {"x-stability": "stable", "responses": {"200": {"content": {"application/json": {"schema": {"title": "Response Search V1 Search Post", "type": "object"}}}},
                                                   "404": {"content": {"application/json": {"schema": {"title": "ErrorOut", "$ref": "#/components/schemas/ErrorOut"}}}}}}
    cleaned = check._without_generated_titles(op)
    assert "title" not in cleaned["responses"]["200"]["content"]["application/json"]["schema"]
    assert cleaned["responses"]["404"]["content"]["application/json"]["schema"]["title"] == "ErrorOut"
    assert op["responses"]["200"]["content"]["application/json"]["schema"]["title"].startswith("Response ")  # a copy
    assert "Response " not in check.DOCUMENT.read_text()


def test_the_differences_name_what_moved(check):
    base = {"openapi": "3.1.0", "info": {}, "paths": {"/v1/search": {"post": {"x-stability": "stable", "responses": {}}}},
            "components": {"schemas": {"A": {"type": "object"}}}}
    changed = {**base, "paths": {"/v1/search": {"post": {"x-stability": "stable", "responses": {"200": {}}}},
                                 "/v1/new": {"get": {"x-stability": "stable"}}},
               "components": {"schemas": {"A": {"type": "string"}}}}
    diffs = check.differences(check.render(base), check.render(changed))
    assert diffs == ["stable operation added: GET /v1/new", "stable operation changed: POST /v1/search", "schema changed: A"]
    assert check.differences(check.render(base), check.render(base)) == []


def test_the_stability_page_lists_every_stable_route(app):
    page = (ROOT / "docs" / "stability.md").read_text()
    missing = [f"{m} {p}" for m, p in _api_routes(app)
               if stability.route_tier(m, p) == stability.STABLE and f"`{m} {p}`" not in page]
    assert not missing, f"docs/stability.md must name every stable route: {missing}"
    beta = [k for k, t in stability.ROUTES.items() if t == stability.BETA and f"`{k}`" not in page]
    assert not beta, f"docs/stability.md must name every beta route: {beta}"


def test_the_stability_page_lists_every_command_method_adapter_and_tool():
    """The page's lists are checked against stability.py, so neither drifts (EP-5)."""
    page = (ROOT / "docs" / "stability.md").read_text()
    stable_cmds = page[page.index("## Commands"):page.index("## Settings")]
    assert all(f"`receipt {c}`" in stable_cmds for c in stability.CLI), [c for c in stability.CLI if f"`receipt {c}`" not in stable_cmds]
    ledger = page[page.index("**`Ledger`"):page.index("**Adapters")]
    missing = [m for m, t in stability.LEDGER.items() if t == stability.STABLE and f"`{m}`" not in ledger]
    assert not missing, f"docs/stability.md's stable Ledger list lacks {missing}"
    listed = set(re.findall(r"`(\w+)`", ledger[ledger.index("(`"):ledger.index("`);") + 1]))
    assert listed == {m for m, t in stability.LEDGER.items() if t == stability.STABLE}, listed ^ {m for m, t in stability.LEDGER.items() if t == stability.STABLE}
    assert all(tool in page for tool in stability.MCP_TOOLS)
    for name, tier in stability.ADAPTERS.items():
        assert name.replace("_", " ") in page.lower() or name in page.lower(), name


def test_every_command_has_a_tier_and_help_shows_it():
    from receiptdb.cli import build_parser
    ap = build_parser()
    sub = next(a for a in ap._actions if isinstance(a, argparse._SubParsersAction))
    unmarked = [c for c in sub.choices if c not in stability.CLI]
    assert not unmarked, f"place these in receiptdb/stability.py's CLI: {unmarked}"
    stale = [c for c in stability.CLI if c not in sub.choices]
    assert not stale
    helps = {a.dest: a.help for a in sub._choices_actions}
    assert helps["search"].endswith("receipt") or "[" not in helps["search"]  # stable: no suffix
    assert helps["ask"].endswith(" [beta]") and helps["mcp"].endswith(" [beta]")
    assert not helps["ingest"].endswith("]")


def test_every_adapter_has_a_tier():
    import receiptdb.integrations as integrations
    modules = [m.name for m in pkgutil.iter_modules(integrations.__path__) if not m.name.startswith("_")]
    assert set(modules) == set(stability.ADAPTERS), (modules, list(stability.ADAPTERS))
    for name, tier in stability.ADAPTERS.items():
        source = (ROOT / "receiptdb" / "integrations" / f"{name}.py").read_text()
        line = rf"^Stability tier: \*\*{tier}\*\* \(ADR-0013, docs/stability.md\)\.$"
        assert re.search(line, source, re.M), f"{name}'s docstring must state its tier on a line of its own (EP-4)"
        before = source[:re.search(line, source, re.M).start()]
        assert before.endswith("\n\n"), f"{name}'s tier line must follow a blank line, not sit inside a sentence (EP-4)"


def test_every_mcp_tool_has_a_tier():
    source = (ROOT / "receiptdb" / "mcp_server.py").read_text()
    tools = re.findall(r"@server\.tool\([^)]*\)[^\n]*\n(?:\s*[^\n]*\n)?\s*(?:async )?def (\w+)", source)
    assert tools and set(tools) == set(stability.MCP_TOOLS), (tools, list(stability.MCP_TOOLS))


def test_every_client_method_calls_a_tiered_route():
    from receiptdb.client import ReceiptClient
    untiered = []
    for name, fn in inspect.getmembers(ReceiptClient, predicate=inspect.isfunction):
        if name.startswith("_"):
            continue
        for method, path in re.findall(r'_call\(\s*"(GET|POST|PUT|DELETE)",\s*f?"([^"]+)"', inspect.getsource(fn)):
            path = re.sub(r"\{[^}]*\}", "{x}", path)
            keys = {re.sub(r"\{[^}]*\}", "{x}", k.split(" ", 1)[1]): t for k, t in stability.ROUTES.items() if k.startswith(method)}
            if keys.get(path) is None and stability.route_tier(method, path) is None:
                untiered.append(f"{name}: {method} {path}")
    assert not untiered


def test_every_ledger_tier_names_a_method():
    from receiptdb.ledger import Ledger
    missing = [m for m in stability.LEDGER if not callable(getattr(Ledger, m, None))]
    assert not missing


def test_experimental_warns_once_per_process():
    stability._warned.discard("thing")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        stability.warn_experimental("thing")
        stability.warn_experimental("thing")
    assert len(caught) == 1 and issubclass(caught[0].category, FutureWarning)
    assert "experimental" in str(caught[0].message) and "docs/stability.md" in str(caught[0].message)


# --- the deprecation mechanism (M6-02, docs/stability.md's versioning section): every mark below is a test double, nothing real is deprecated

@pytest.fixture
def clean_deprecations():
    """The registries and the once-per-process memory, emptied around a test that registers a double."""
    def wipe():
        for registry in (stability.DEPRECATIONS, stability.DEPRECATED_ROUTES, stability.DEPRECATED_CLI):
            registry.clear()
        stability._deprecation_warned.clear()
    wipe()
    yield
    wipe()


def test_nothing_real_is_deprecated():
    assert not stability.DEPRECATIONS and not stability.DEPRECATED_ROUTES and not stability.DEPRECATED_CLI


def test_deprecated_warns_once_per_name(clean_deprecations):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        for _ in range(3):
            stability.deprecated("thing", "1.2.0", "2.0.0", "other_thing")
        stability.deprecated("second", "1.2.0", "2.0.0")
    assert len(caught) == 2
    assert all(issubclass(w.category, stability.ReceiptDeprecationWarning) and issubclass(w.category, DeprecationWarning)
               for w in caught)
    first, second = str(caught[0].message), str(caught[1].message)
    assert "thing is deprecated since 1.2.0" in first and "removed in 2.0.0" in first and "use other_thing" in first
    assert "no replacement" in second and "docs/stability.md" in first


def test_an_operator_can_filter_the_projects_warning_alone(clean_deprecations):
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        warnings.filterwarnings("ignore", category=stability.ReceiptDeprecationWarning)
        stability.deprecated("quiet", "1.2.0", "2.0.0")
        warnings.warn("someone else's", DeprecationWarning)
    assert [str(w.message) for w in caught] == ["someone else's"]


def test_deprecation_logs_one_warning_line(clean_deprecations, caplog):
    with caplog.at_level("WARNING", logger="receiptdb.deprecation"), warnings.catch_warnings():
        warnings.simplefilter("ignore")
        stability.deprecated("thing", "1.2.0", "2.0.0", "other_thing")
        stability.deprecated("thing", "1.2.0", "2.0.0", "other_thing")
    lines = [r for r in caplog.records if r.name == "receiptdb.deprecation"]
    assert len(lines) == 1 and lines[0].levelname == "WARNING" and "thing is deprecated since 1.2.0" in lines[0].getMessage()


def test_the_servers_log_carries_the_line_as_text_and_json(clean_deprecations):
    import io
    import json as jsonlib
    from receiptdb import logs
    for fmt in ("text", "json"):
        stream = io.StringIO()
        handler = logs.configure(level="warning", fmt=fmt, stream=stream)
        try:
            stability._deprecation_warned.clear()
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                stability.deprecated("thing", "1.2.0", "2.0.0", "other_thing")
                stability.deprecated("thing", "1.2.0", "2.0.0", "other_thing")
        finally:
            logging.getLogger().removeHandler(handler)
        out = [line for line in stream.getvalue().splitlines() if line]
        assert len(out) == 1 and "thing is deprecated since 1.2.0" in out[0]
        if fmt == "json":
            record = jsonlib.loads(out[0])
            assert record["level"] == "warning" and record["logger"] == "receiptdb.deprecation"


def test_a_registration_refuses_a_removal_before_the_next_major(clean_deprecations):
    for since, removal in (("1.4.1", "2.0.0"),  # ES-3: a patch release doesn't announce
                           ("1.2.0", "1.9.0"), ("1.2.0", "2.1.0"), ("2.0.0", "2.0.0"), ("1.2.0", "soon"), ("1.2", "2.0.0")):
        with pytest.raises(ValueError):
            stability.register_deprecation("x", since, removal)
    assert not stability.DEPRECATIONS


def test_a_patch_since_names_the_rule(clean_deprecations):
    with pytest.raises(ValueError, match="announced in a minor"):
        stability.register_deprecation("x", "1.4.1", "2.0.0")


def test_a_name_is_registered_once(clean_deprecations):
    stability.register_deprecation("x", "1.2.0", "2.0.0", "y")
    stability.register_deprecation("x", "1.2.0", "2.0.0", "y")  # the same terms: a no-op
    with pytest.raises(ValueError):
        stability.register_deprecation("x", "1.3.0", "2.0.0", "y")
    assert stability.DEPRECATIONS == {"x": ("1.2.0", "2.0.0", "y")}


def _app_with_a_deprecated_route():
    app = create_app(schema=SCHEMA, api_key="k")
    name = stability.deprecate_route("GET", "/v1/test-deprecated", "1.2.0", "2.0.0", "GET /v1/test-new")

    @app.get("/v1/test-deprecated")
    def old():
        stability.deprecated(name, "1.2.0", "2.0.0", "GET /v1/test-new")
        return {"ok": True}

    @app.get("/v1/test-new")
    def new():
        return {"ok": True}
    return app, name


def test_openapi_carries_deprecation_marks(app, clean_deprecations):
    doc = app.openapi()
    assert not any("deprecated" in op for ops in doc["paths"].values() for op in ops.values())
    fresh, _ = _app_with_a_deprecated_route()
    paths = fresh.openapi()["paths"]
    op = paths["/v1/test-deprecated"]["get"]
    assert op["deprecated"] is True and op["x-deprecated-since"] == "1.2.0" and op["x-removal"] == "2.0.0"
    other = paths["/v1/test-new"]["get"]
    assert not {"deprecated", "x-deprecated-since", "x-removal"} & set(other)
    assert paths["/v1/search"]["post"]["x-stability"] == stability.STABLE and "deprecated" not in paths["/v1/search"]["post"]


def test_a_deprecated_route_warns_once_across_requests(clean_deprecations, caplog):
    from fastapi.testclient import TestClient
    fresh, _ = _app_with_a_deprecated_route()
    client = TestClient(fresh)
    with caplog.at_level("WARNING", logger="receiptdb.deprecation"), warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        codes = [client.get("/v1/test-deprecated", headers={"Authorization": "Bearer k"}).status_code for _ in range(4)]
    assert codes == [200] * 4
    assert len([w for w in caught if issubclass(w.category, stability.ReceiptDeprecationWarning)]) == 1
    assert len([r for r in caplog.records if r.name == "receiptdb.deprecation"]) == 1


def test_cli_help_suffix_for_a_deprecated_command(clean_deprecations):
    from receiptdb.cli import build_parser

    def helps():
        sub = next(a for a in build_parser()._actions if isinstance(a, argparse._SubParsersAction))
        return {a.dest: a.help for a in sub._choices_actions}
    before = helps()
    assert "deprecated" not in "".join(before.values())
    assert stability.deprecate_command("ask", "1.2.0", "2.0.0", "receipt search") == "receipt ask"
    stability.deprecate_command("ingest", "1.2.0", "2.0.0")
    after = helps()
    assert after["ask"] == before["ask"] + " [deprecated since 1.2.0]" and after["ask"].count("[") == 2  # [beta] then the mark
    assert after["ingest"] == before["ingest"] + " [deprecated since 1.2.0]"
    assert after["search"] == before["search"]


def test_the_check_names_a_deprecation_of_a_stable_route(app, check, clean_deprecations):
    op = {"x-stability": "stable", "responses": {}}
    base = {"openapi": "3.1.0", "info": {}, "paths": {"/v1/search": {"post": op}}, "components": {"schemas": {}}}
    marked = {**base, "paths": {"/v1/search": {"post": {**op, "deprecated": True, "x-deprecated-since": "1.2.0",
                                                         "x-removal": "2.0.0"}}}}
    assert check.differences(check.render(base), check.render(marked)) == [
        "stable operation deprecated: POST /v1/search (since 1.2.0, removal 2.0.0)"]
    assert check.differences(check.render(marked), check.render(base)) == [
        "stable operation no longer deprecated: POST /v1/search"]
    # the real app: a deprecation of POST /v1/search lands in the stable document and the check fails naming it
    stability.deprecate_route("POST", "/v1/search", "1.2.0", "2.0.0", "POST /v1/search2")
    fresh = create_app(schema=SCHEMA, api_key="k")
    diffs = check.differences(check.DOCUMENT.read_text(), check.render(check.stable_document(fresh)))
    assert diffs == ["stable operation deprecated: POST /v1/search (since 1.2.0, removal 2.0.0)"]


def test_every_deprecation_is_in_the_changelog(clean_deprecations):
    changelog = (ROOT / "CHANGELOG.md").read_text()
    assert stability.undocumented_deprecations(changelog) == []  # the real registry is empty, the heading is there
    unreleased = changelog.split("\n## [Unreleased]\n", 1)[1].split("\n## [", 1)[0]
    assert "\n### Deprecated\n" in unreleased  # the template carries the heading
    stability.register_deprecation("GET /v1/test-deprecated", "1.2.0", "2.0.0")
    assert stability.undocumented_deprecations(changelog) == ["GET /v1/test-deprecated"]
    assert stability.undocumented_deprecations(changelog + "\n### Deprecated\n- `GET /v1/test-deprecated` goes in 2.0.0\n") == []
    # a mention outside a Deprecated heading doesn't count
    assert stability.undocumented_deprecations(changelog + "\n### Added\n- `GET /v1/test-deprecated`\n") == [
        "GET /v1/test-deprecated"]


def test_the_versioning_section_is_linked_and_states_the_mechanism():
    # versioning and deprecation is a section of the stability page (merged 2026-12-04; the old URL redirects)
    page = (ROOT / "docs" / "stability.md").read_text()
    assert not (ROOT / "docs" / "versioning.md").exists() and "\n## Versioning and deprecation\n" in page
    for inbound in ("README.md", "docs/getting-started.md", "docs/building-on-the-api.md",
                    "scripts/community/CONTRIBUTING.md" if (ROOT / "scripts/community").exists() else "CONTRIBUTING.md"):  # the export's is at the root
        assert "stability.md" in (ROOT / inbound).read_text(), f"{inbound} must link docs/stability.md"
    assert "(roadmap M6-02)" not in (ROOT / "docs" / "stability.md").read_text()  # the sentence became the link
    for term in ("ReceiptDeprecationWarning", "receiptdb.deprecation", "x-deprecated-since", "x-removal",
                 "[deprecated since", "Deprecated", "SECURITY.md#supported-versions"):
        assert term in page, term
    assert "| Release |" not in page  # the support table is SECURITY.md's, not repeated


def test_the_changelog_parity_runs_both_ways(clean_deprecations):
    changelog = (ROOT / "CHANGELOG.md").read_text()
    assert stability.unregistered_deprecations(changelog) == []  # "Nothing is deprecated." names nothing
    typo = changelog.replace("### Deprecated\n- Nothing is deprecated.\n", "### Deprecated\n- `GET /v1/typo` goes in 2.0.0\n", 1)
    assert typo != changelog and stability.unregistered_deprecations(typo) == ["GET /v1/typo"]
    stability.register_deprecation("GET /v1/typo", "1.2.0", "2.0.0")
    assert stability.unregistered_deprecations(typo) == []
    # a released section's Deprecated line is history and isn't read
    old = changelog + "\n## [1.0.0] - 2027-01-01\n\n### Deprecated\n- `GET /v1/gone`\n"
    assert stability.unregistered_deprecations(old) == []


def test_the_versioning_section_states_the_notice_the_filter_and_the_security_exception():
    page = " ".join((ROOT / "docs" / "stability.md").read_text().split())
    for words in ("at least two minor releases and never less than three months",
                  "works unchanged in every later 1.x release",
                  "-W default::receiptdb.stability.ReceiptDeprecationWarning",
                  "hide a `DeprecationWarning` raised from library code",
                  "only when there is no safe fix without it"):
        assert words in page, words
    doc = " ".join((stability.deprecated.__doc__ or "").split())
    assert "-W default::receiptdb.stability. ReceiptDeprecationWarning" in doc or "-W default::receiptdb.stability.ReceiptDeprecationWarning" in doc
