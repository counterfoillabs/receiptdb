"""The public surface's stability tiers (ADR-0013, roadmap M6-01): one place that says, for every HTTP route, CLI
command, client method, adapter and MCP tool, whether it is `stable`, `beta` or `experimental`.

- **stable:** semantic versioning applies from 1.0.0; no breaking change within 1.x; a deprecation is announced one
  minor release ahead (`docs/versioning.md`, M6-02: the rules of change; `deprecated` below is the runtime mark).
- **beta:** may change in a minor release, with a CHANGELOG note.
- **experimental:** may change or disappear at any time; warned about on first use (`warn_experimental`).

Routes are keyed `"METHOD /path"` with the path as the route table declares it (`{rid}`, not a value). Everything
Enterprise is `beta` until Enterprise 1.0.0, which follows Community 1.0.0 (decisions 61 and 77). A route that is
neither listed nor matched by a prefix rule has no tier, and `tests/test_stability.py` fails on it, so a new route
has to be placed when it is added. The OpenAPI document carries each operation's tier as `x-stability`
(`server.create_app`), `receipt --help` shows a command's tier after its description, and `docs/stability.md` is the
public page; `scripts/check-openapi-stable.py` diffs the stable routes' document against `docs/openapi-stable.json`.
"""
from __future__ import annotations

import logging
import re
import warnings

STABLE, BETA, EXPERIMENTAL = "stable", "beta", "experimental"
TIERS = (STABLE, BETA, EXPERIMENTAL)

# HTTP routes (Community). The stable set is ADR-0013's list: sources, records, embeddings, search, answers, retract,
# supersede, quarantine, release, relabel, erase, holds, events and audit, plus the liveness and identity routes
# every client reads, the DSR target, whose contract is published on its own (docs/dsr-openapi.json, M3-09), and the
# index route (one tier per feature, with `receipt index`). The freeze holds the set of stable routes, their request
# shapes and their declared responses (`receiptdb/responses.py`, M6-23).
ROUTES: dict[str, str] = {
    "GET /health": STABLE, "GET /ready": STABLE, "GET /metrics": STABLE,
    "GET /v1/status": STABLE, "GET /v1/whoami": STABLE,
    "POST /v1/sources": STABLE, "POST /v1/sources/batch": STABLE,
    "POST /v1/records": STABLE, "POST /v1/records/batch": STABLE, "GET /v1/records": STABLE,
    "GET /v1/records/{rid}": STABLE, "GET /v1/records/{rid}/descendants": STABLE, "GET /v1/records/{rid}/explain": STABLE,
    "GET /v1/records/{rid}/lineage": STABLE, "GET /v1/records/{rid}/history": STABLE, "GET /v1/records/{rid}/verdicts": STABLE,
    "POST /v1/embeddings": STABLE, "POST /v1/search": STABLE,
    "POST /v1/retract": STABLE, "POST /v1/supersede": STABLE, "POST /v1/parts/retract": STABLE, "POST /v1/parts/supersede": STABLE,
    "POST /v1/quarantine": STABLE, "POST /v1/release": STABLE, "POST /v1/relabel": STABLE, "POST /v1/erase": STABLE,
    "POST /v1/holds": STABLE, "GET /v1/holds": STABLE, "GET /v1/holds/{hold_id}": STABLE, "POST /v1/holds/{hold_id}/release": STABLE,
    "GET /v1/events": STABLE,
    "POST /v1/answers": STABLE, "GET /v1/audit/answers": STABLE,
    "POST /v1/dsr/erasure": STABLE, "POST /v1/dsr/access": STABLE, "GET /v1/dsr/pending": STABLE,
    # beta: the ADR's beta list (memory, re-answer, grounding, approvals, replay), and what the ADR didn't name
    "GET /v1/followups": BETA, "POST /v1/followups/{answer_id}/reanswer": BETA,
    "GET /v1/answers/ungrounded": BETA, "POST /v1/answers/{answer_id}/grounding": BETA,
    "POST /v1/answers/{answer_id}/approve": BETA, "POST /v1/answers/{answer_id}/revoke-approval": BETA, "GET /v1/approvals": BETA,
    "POST /v1/cache/store": BETA, "POST /v1/cache/lookup": BETA,
    "GET /v1/rederive": BETA, "POST /v1/rederive/{record_id}": BETA,
    "GET /v1/expiring": BETA, "POST /v1/retention/requirements": BETA, "GET /v1/retention/requirements": BETA,
    "POST /v1/retention/requirements/{requirement_id}/retire": BETA, "POST /v1/retention/complete": BETA,
    "GET /v1/pii/candidates": BETA, "POST /v1/pii/promote": BETA, "POST /v1/pii/dismiss": BETA,
    "GET /v1/webhooks/dead-letters": BETA, "POST /v1/webhooks/dead-letters": BETA,
    "POST /v1/webhooks/dead-letters/replay": BETA, "DELETE /v1/webhooks/dead-letters": BETA,
    "POST /v1/ann-index": STABLE,  # the index feature as a whole: `receipt index` is an operator's everyday tool (EP-3)
    # a vendor-shaped webhook route, mounted only with RECEIPTDB_TRANSCEND_SOMBRA_URL and outside the OpenAPI document (EP-2)
    "POST /v1/dsr/transcend": BETA,
    "GET /v1/support-bundle": BETA,  # ADR-0034, M5-21: the deployment's credential only
}
# memory: the ADR's beta list
ROUTES.update({k: BETA for k in (
    "POST /v1/memory/add", "POST /v1/memory/search", "GET /v1/memory/users/{user_id}", "POST /v1/memory/delete",
    "POST /v1/memory/users/{user_id}/delete", "GET /v1/memory/{memory_id}/history", "POST /v1/memory/{memory_id}",
    "POST /v1/memory/users/{user_id}/forget")})

# Prefix rules for routes installed by extensions: (path prefix, tier). Enterprise's routes (tenants, identity,
# usage, SCIM, the Explorer) are beta until Enterprise 1.0.0; the MCP endpoint is beta with the MCP server.
ROUTE_PREFIXES: tuple[tuple[str, str], ...] = (
    ("/v1/tenants", BETA), ("/v1/principals", BETA), ("/v1/usage", BETA), ("/scim/", BETA), ("/ui", BETA), ("/mcp", BETA),
)
# Routes that are the framework's, not the API's: no tier
UNTIERED_PATHS = frozenset({"/openapi.json", "/docs", "/docs/oauth2-redirect", "/redoc"})


def route_tier(method: str, path: str) -> str | None:
    """The tier of a route, or None when it has none (the test that walks the route table fails on None)."""
    tier = ROUTES.get(f"{method.upper()} {path}")
    if tier is not None:
        return tier
    for prefix, t in ROUTE_PREFIXES:
        if path == prefix.rstrip("/") or path.startswith(prefix):
            return t
    return None


# `receipt` commands (receiptdb/cli.py): the ADR's stable list (ingest, search, erase, retract, audit, events, status)
# plus the operator's commands every deployment runs (serve, migrate, config, index, embed-model, hold, relabel,
# release, explain, verify-erasure, completion). The rest is beta; Enterprise's `receipt-ee` commands are all beta.
CLI: dict[str, str] = {
    "ingest": STABLE, "search": STABLE, "erase": STABLE, "retract": STABLE, "audit": STABLE, "events": STABLE,
    "status": STABLE, "serve": STABLE, "migrate": STABLE, "config": STABLE, "index": STABLE, "embed-model": STABLE,
    "hold": STABLE, "relabel": STABLE, "release": STABLE, "explain": STABLE, "verify-erasure": STABLE,
    "completion": STABLE, "impact": STABLE,
    "dsr": STABLE,  # the DSR feature as a whole: its contract is published (EP-3)
    "ask": BETA, "approve": BETA, "approvals": BETA, "follow-up": BETA, "answers": BETA, "archive-events": BETA,
    "hashes": BETA, "import": BETA, "ledger": BETA, "mcp": BETA, "pii": BETA, "retention": BETA, "webhook": BETA,
    "support-bundle": BETA,  # M5-21
    "feed": BETA,  # M5-10: `receipt feed fork`
    "verify-receipt": BETA,  # M6-26, decision 105 (a)
}
CLI_EE_TIER = BETA

# Adapters (receiptdb/integrations): the ADR's stable stores, the rest beta (Haystack and Semantic Kernel by
# decision 80; LangGraph's store and the Claude components weren't named)
ADAPTERS: dict[str, str] = {
    "langchain": STABLE, "llamaindex": STABLE,
    "haystack": BETA, "semantic_kernel": BETA, "langgraph": BETA, "anthropic": BETA,
}

# MCP tools (receiptdb/mcp_server.py): the MCP server is beta
MCP_TOOLS: dict[str, str] = {"search": BETA, "explain": BETA, "record_answer": BETA, "impact_of_retracting": BETA,
                             "retract_source": BETA}

# Webhook deliveries (receiptdb/webhooks.py): the Standard Webhooks envelope and the lifecycle operations it carries
WEBHOOKS = BETA

# `Ledger` methods: the ones behind the stable routes and named in the docs are stable; the ones behind beta routes
# are beta; every other public method is the server's and the CLI's internal API and has no tier (not public surface)
LEDGER: dict[str, str] = {
    **{m: STABLE for m in (
        "connect", "close", "init_schema", "put_source", "put_sources", "put_source_ref", "derive", "derive_many",
        "get", "list_records", "descendants", "explain", "lineage", "history", "verdicts", "embed", "embed_many",
        "put_embedding", "search", "search_vector", "search_hybrid", "retract", "retract_ids", "retract_parts",
        "supersede", "supersede_ids", "supersede_parts", "quarantine", "release", "relabel", "erase", "place_hold",
        "release_hold", "holds", "hold", "events", "record_answer", "audit_answers", "create_ann_index",
        "prune_index", "active_model", "set_active_model", "stats", "dsr_request", "dsr_requests")},
    **{m: BETA for m in (
        "followups", "reanswer", "reanswer_followups", "ungrounded_answers", "check_grounding", "run_grounding",
        "store_grounding", "approve_answer", "revoke_approval", "approval", "approvals", "cached_answer",
        "pending_rederive", "complete_rederive", "rederive", "expiring", "apply_retention",
        "place_retention_requirement", "retention_requirements", "retention_requirement",
        "retire_retention_requirement", "complete_deferred_erasures", "subject_candidates", "promote_candidate",
        "dismiss_detection", "pii_scan", "rescreen", "archive_events", "claim_askers", "seal_vectors",
        "mark_content_sealed", "backfill", "cutover", "retire_for_search")},
}


def tier_of_client_route(method: str, path: str) -> str | None:
    """A client method's tier is its route's (the Python and TypeScript clients call one route each)."""
    return route_tier(method, path)


_warned: set[str] = set()


def warn_experimental(name: str) -> None:
    """Warn once per process that `name` is experimental (the ADR's "flagged on first use"). Nothing is
    experimental before the release candidate's freeze; what is added after it calls this on first use."""
    if name in _warned:
        return
    _warned.add(name)
    warnings.warn(f"{name} is experimental: it may change or disappear in any release (docs/stability.md)",
                  FutureWarning, stacklevel=2)


class ReceiptDeprecationWarning(DeprecationWarning):
    """The project's own deprecation warning: an operator filters it by class (`-W "ignore::receiptdb.stability.
    ReceiptDeprecationWarning"` or `warnings.filterwarnings`) without silencing every library's."""


_SEMVER = re.compile(r"^(\d+)\.(\d+)\.(\d+)$")
# Every deprecation in force: name -> (since, removal, replacement). Filled by `deprecate_route`, `deprecate_command`
# and `deprecated`; nothing is deprecated before 1.0.0. `undocumented_deprecations` holds it against the CHANGELOG.
DEPRECATIONS: dict[str, tuple[str, str, str | None]] = {}
DEPRECATED_ROUTES: dict[str, str] = {}   # "METHOD /path" -> deprecation name
DEPRECATED_CLI: dict[str, str] = {}      # command -> deprecation name
_deprecation_warned: set[str] = set()
_deprecation_log = logging.getLogger("receiptdb.deprecation")


def register_deprecation(name: str, since: str, removal: str, replacement: str | None = None) -> None:
    """Record a deprecation. `since` is the minor that announces it and `removal` the major that removes it
    (`docs/versioning.md`: a stable thing leaves only in a major, one minor or more after the announcement). A name
    is registered once; the same terms again are a no-op, other terms are refused."""
    a, b = _SEMVER.match(since), _SEMVER.match(removal)
    if not a or not b:
        raise ValueError(f"{name}: since={since!r} and removal={removal!r} must be versions like 1.4.0 and 2.0.0")
    if a.group(3) != "0":
        raise ValueError(f"{name}: since {since} is a patch release; a deprecation is announced in a minor (X.Y.0)")
    if b.group(2) != "0" or b.group(3) != "0" or int(b.group(1)) <= int(a.group(1)):
        raise ValueError(f"{name}: removal {removal} must be a later major (X.0.0) than since {since}: "
                         "a stable thing is removed only in a major release")
    terms = (since, removal, replacement)
    if DEPRECATIONS.setdefault(name, terms) != terms:
        raise ValueError(f"{name} is already deprecated with other terms: {DEPRECATIONS[name]}")


def deprecate_route(method: str, path: str, since: str, removal: str, replacement: str | None = None) -> str:
    """Mark a route deprecated: `deprecated: true`, `x-deprecated-since` and `x-removal` in the OpenAPI document
    (`server._mark_stability`). The handler calls `deprecated(...)` with the same name for the runtime warning."""
    name = f"{method.upper()} {path}"
    register_deprecation(name, since, removal, replacement)
    DEPRECATED_ROUTES[name] = name
    return name


def deprecate_command(command: str, since: str, removal: str, replacement: str | None = None,
                      program: str = "receipt") -> str:
    """Mark a command of `program` (`receipt`, or `receipt-ee` for Enterprise's) deprecated: `[deprecated since X]`
    after its description in `--help`. The name and the key carry the program, so a Community and an Enterprise
    command of one name never share an entry."""
    name = f"{program} {command}"
    register_deprecation(name, since, removal, replacement)
    DEPRECATED_CLI[name] = name
    return name


def deprecated(name: str, since: str, removal: str, replacement: str | None = None) -> None:
    """Announce at runtime that `name` is deprecated: once per process per name, a `ReceiptDeprecationWarning` and one
    WARNING line on the `receiptdb.deprecation` logger (the server's log: Python hides a `DeprecationWarning` by
    default, so the line is what an operator sees). Python's default filters also hide the warning when it is raised
    from library code (shown only for `__main__`), outside a test run: `-W default::receiptdb.stability.
    ReceiptDeprecationWarning` shows it. Called where the deprecated thing is used, so a hot route warns once, not
    per request."""
    register_deprecation(name, since, removal, replacement)
    if name in _deprecation_warned:
        return
    _deprecation_warned.add(name)
    use = f"use {replacement}" if replacement else "there is no replacement"
    message = (f"{name} is deprecated since {since} and will be removed in {removal}; {use} (docs/versioning.md)")
    _deprecation_log.warning("%s", message)
    warnings.warn(message, ReceiptDeprecationWarning, stacklevel=2)


def deprecation_suffix(name: str | None) -> str:
    """What `--help` appends after the tier for a deprecated command."""
    if name is None or name not in DEPRECATIONS:
        return ""
    return f" [deprecated since {DEPRECATIONS[name][0]}]"


def undocumented_deprecations(changelog: str) -> list[str]:
    """The registered deprecations no CHANGELOG `### Deprecated` section names (`tests/test_stability.py` holds the
    real registry against the real CHANGELOG, so a mark in code needs its line in the same change)."""
    sections = re.findall(r"^### Deprecated\s*\n(.*?)(?=^#{2,3} |\Z)", changelog, flags=re.M | re.S)
    text = "\n".join(sections)
    return sorted(n for n in DEPRECATIONS if f"`{n}`" not in text)


def unregistered_deprecations(changelog: str) -> list[str]:
    """The reverse: backticked names under the Unreleased `### Deprecated` heading that no deprecation registers (a
    mistyped name, a mark removed in review). Released sections are history and aren't read."""
    unreleased = changelog.split("\n## [Unreleased]\n", 1)[-1].split("\n## [", 1)[0] if "\n## [Unreleased]\n" in changelog else ""
    sections = re.findall(r"^### Deprecated\s*\n(.*?)(?=^#{2,3} |\Z)", unreleased, flags=re.M | re.S)
    named = re.findall(r"`([^`]+)`", "\n".join(sections))
    return sorted({n for n in named if n not in DEPRECATIONS})


def tier_suffix(tier: str | None) -> str:
    """What `--help` appends to a command's description: nothing for stable, the tier in brackets otherwise."""
    return "" if tier in (STABLE, None) else f" [{tier}]"
