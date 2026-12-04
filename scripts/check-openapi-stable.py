#!/usr/bin/env python
"""The frozen stable surface (ADR-0013, roadmap M6-01): `docs/openapi-stable.json` is the OpenAPI document of the
routes `receiptdb/stability.py` marks stable, with only the schemas they reference. This script regenerates it from
the app and diffs; CI runs it through `tests/test_stability.py`, so a stable route added, removed or changed fails
until the document is regenerated on purpose (`--write`) and the change is a deliberate one under the policy.
Beta and experimental routes aren't in the document, so their changes don't fail it. The document holds the stable
operations, their request shapes and, since M6-23, their responses (`receiptdb/responses.py`): a declared response
key removed or renamed in a model fails this check, and `tests/contract.py` fails a handler that answers outside its
model in the tests.

    python scripts/check-openapi-stable.py           # exit 1 and the differences when the document is behind
    python scripts/check-openapi-stable.py --write   # regenerate docs/openapi-stable.json

Needs the database `RECEIPTDB_DSN` names (the app is built as `receipt serve` builds it, without a licence, so the
document is Community's whichever edition is installed).
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOCUMENT = ROOT / "docs" / "openapi-stable.json"
STABLE = "stable"
# The document's own introduction (the docs site's API reference opens with it): Markdown, its links the docs site's
# absolute URLs, so they work wherever the document is read; the docs site's prep puts them under its own version
DESCRIPTION = """\
The HTTP API of a ReceiptDB server. This reference covers the stable routes, whose contract holds within 1.x; every
route a server exposes, beta ones included, with the scope each needs, is in
[all routes and scopes](https://docs.receiptdb.ai/1.0/http-api/).

**Base URL.** Your server's own address: `receipt serve` listens on port 8321 (`http://localhost:8321` on your own
machine). The routes are under `/v1`, and the probes (`/health`, `/ready`) at the root. So is `/metrics`, the
Prometheus scrape, where `prometheus_client` is installed (the images and the `server` extra include it); it takes
its own token ([monitoring](https://docs.receiptdb.ai/1.0/ops/monitoring/)). Behind a proxy that strips a path
prefix, add the prefix ([behind a path prefix](https://docs.receiptdb.ai/1.0/ops/deploy/#behind-a-path-prefix)).

**Authentication.** Send the API key as a bearer token: `Authorization: Bearer <your key>`. In Community the key
(`RECEIPTDB_API_KEY`) has every scope over the default schema; in Enterprise a scoped key or an SSO token carries
`read`, `write`, `audit` or `admin`. Keep the key on a server, never in a browser page.

Start with [Building on the API](https://docs.receiptdb.ai/1.0/building-on-the-api/); what may change, and how, is
[Stability and versioning](https://docs.receiptdb.ai/1.0/stability/).
"""


def stable_document(app=None) -> dict:
    """The app's OpenAPI document reduced to its stable operations and the schemas they reach."""
    if app is None:
        from receiptdb.server import create_app

        app = create_app()
    full = app.openapi()
    paths = {}
    for path, operations in full.get("paths", {}).items():
        kept = {method: _without_generated_titles(op) for method, op in operations.items()
                if isinstance(op, dict) and op.get("x-stability") == STABLE}
        if kept:
            paths[path] = kept
    schemas = full.get("components", {}).get("schemas", {})
    wanted: set[str] = set()
    pending = sorted(_refs(paths))
    while pending:
        name = pending.pop()
        if name in wanted or name not in schemas:
            continue
        wanted.add(name)
        pending.extend(_refs(schemas[name]))
    document = {"openapi": full.get("openapi"), "info": {"title": full["info"]["title"], "description": DESCRIPTION, "stability": STABLE},
                "paths": dict(sorted(paths.items())),
                "components": {"schemas": {k: schemas[k] for k in sorted(wanted)}}}
    return document


def _without_generated_titles(operation: dict) -> dict:
    """The operation with the titles FastAPI makes up for untyped responses ("Response Search V1 Search Post") dropped,
    so the frozen document holds the response's shape as declared and not the framework's naming of it (EP-1): a
    FastAPI release that renames them can't fail the check with nothing changed. A declared response model keeps its
    title."""
    import copy

    operation = copy.deepcopy(operation)
    for response in operation.get("responses", {}).values():
        for media in response.get("content", {}).values():
            schema = media.get("schema")
            if isinstance(schema, dict) and str(schema.get("title", "")).startswith("Response "):
                del schema["title"]
    return operation


def _refs(node) -> set[str]:
    found: set[str] = set()
    for ref in re.findall(r'"\$ref": "#/components/schemas/([^"]+)"', json.dumps(node)):
        found.add(ref)
    return found


_DEPRECATION_KEYS = ("deprecated", "x-deprecated-since", "x-removal")


def _deprecation(operation: dict):
    return (operation.get("x-deprecated-since"), operation.get("x-removal")) if operation.get("deprecated") else None


def _strip(operation: dict) -> dict:
    return {k: v for k, v in operation.items() if k not in _DEPRECATION_KEYS}


def render(document: dict) -> str:
    return json.dumps(document, indent=2, sort_keys=True) + "\n"


def differences(current: str, wanted: str) -> list[str]:
    """Which stable operations are added, removed or changed between two renderings; empty when the same."""
    if current == wanted:
        return []
    a, b = json.loads(current), json.loads(wanted)
    out = []
    ops_a = {(p, m) for p, ops in a.get("paths", {}).items() for m in ops}
    ops_b = {(p, m) for p, ops in b.get("paths", {}).items() for m in ops}
    out += [f"stable operation removed: {m.upper()} {p}" for p, m in sorted(ops_a - ops_b)]
    out += [f"stable operation added: {m.upper()} {p}" for p, m in sorted(ops_b - ops_a)]
    for p, m in sorted(ops_a & ops_b):
        if a["paths"][p][m] != b["paths"][p][m]:
            da, db = _deprecation(a["paths"][p][m]), _deprecation(b["paths"][p][m])
            if da != db:  # a contract change on its own: the policy's deprecation (docs/stability.md, M6-02)
                out.append(f"stable operation {'deprecated' if db else 'no longer deprecated'}: {m.upper()} {p}"
                           + (f" (since {db[0]}, removal {db[1]})" if db else ""))
            if _strip(a["paths"][p][m]) != _strip(b["paths"][p][m]):
                out.append(f"stable operation changed: {m.upper()} {p}")
    sa, sb = a.get("components", {}).get("schemas", {}), b.get("components", {}).get("schemas", {})
    out += [f"schema changed: {k}" for k in sorted(set(sa) & set(sb)) if sa[k] != sb[k]]
    out += [f"schema added: {k}" for k in sorted(set(sb) - set(sa))]
    out += [f"schema removed: {k}" for k in sorted(set(sa) - set(sb))]
    return out or ["the documents differ outside their operations and schemas (the OpenAPI version, the title or the description)"]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--write", action="store_true", help="regenerate docs/openapi-stable.json")
    args = ap.parse_args(argv)
    wanted = render(stable_document())
    if args.write:
        DOCUMENT.write_text(wanted)
        print(f"wrote {DOCUMENT.relative_to(ROOT)}: {sum(len(v) for v in json.loads(wanted)['paths'].values())} stable operations")
        return 0
    current = DOCUMENT.read_text() if DOCUMENT.exists() else ""
    diffs = differences(current, wanted)
    if not diffs:
        print(f"{DOCUMENT.relative_to(ROOT)} matches the stable routes")
        return 0
    print(f"{DOCUMENT.relative_to(ROOT)} is behind the stable routes (a deliberate change: run with --write and note "
          "it in the CHANGELOG under the policy, docs/stability.md):", file=sys.stderr)
    for d in diffs:
        print(f"  {d}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
