"""The stable routes' response contract, checked in the tests (roadmap M6-23; `receiptdb/responses.py`).

`install()` wraps every ReceiptDB route's handler, in the test process only, so that a success response with a
declared model (the `responses=` of each stable route, and the DSR routes' certificates) is validated against it. A
handler that drops or renames a declared key, or answers a declared key with the wrong type, fails the test that hit
it, with the route and the model named. Production never runs this: the models are documentation there.
"""

import json
from pathlib import Path

try:
    from fastapi import routing
except ModuleNotFoundError as e:  # the Semantic Kernel job's environment has no server (it pins mcp<2): nothing to check
    if e.name != "fastapi":       # a FastAPI that is there and broken still fails loudly (Fable's R1)
        raise
    routing = None
from pydantic import ValidationError

FROZEN = Path(__file__).resolve().parents[1] / "docs/openapi-stable.json"
# (method, path) -> responses validated. Kept on APIRoute, so this module imported twice (as `tests.contract` here and
# as `contract` from ee/tests, whose conftest puts tests/ on the path) wraps once and counts in one place.
checked: dict[tuple[str, str], int] = (routing.APIRoute.__dict__.get("_receiptdb_contract_checked") or {}) if routing else {}
if routing:
    routing.APIRoute._receiptdb_contract_checked = checked


def typed_operations() -> set[tuple[str, str]]:
    """The frozen document's stable operations with a declared success model: what a whole run must have checked."""
    doc = json.loads(FROZEN.read_text())
    return {(m.upper(), p) for p, ops in doc["paths"].items() for m, op in ops.items()
            if any(c.startswith("2") and "$ref" in r.get("content", {}).get("application/json", {}).get("schema", {})
                   for c, r in op.get("responses", {}).items())}


def unchecked() -> list[tuple[str, str]]:
    return sorted(typed_operations() - set(checked))


def install() -> None:
    if routing is None or getattr(routing.APIRoute, "_receiptdb_contract", False):
        return
    routing.APIRoute._receiptdb_contract = True
    original = routing.APIRoute.get_route_handler

    def get_route_handler(self):
        handler = original(self)
        if not getattr(self.endpoint, "__module__", "").startswith(("receiptdb.", "receiptdb_ee.")):
            return handler  # a test's own fake server
        declared = {code: r["model"] for code, r in (self.responses or {}).items() if isinstance(r, dict) and "model" in r}
        if not declared:
            return handler
        route = self

        async def checked_handler(request):
            response = await handler(request)
            model = declared.get(response.status_code) or declared.get(str(response.status_code))
            if model is not None and response.headers.get("content-type", "").startswith("application/json"):
                try:
                    # strict: a declared key answered as another type ("yes" for a boolean) is a change a client sees
                    model.model_validate_json(bytes(response.body), strict=True)
                except ValidationError as e:
                    raise AssertionError(f"{request.method} {route.path} answered outside {model.__name__} "
                                         f"(receiptdb/responses.py):\n{e}") from None
                for method in route.methods:
                    checked[(method, route.path)] = checked.get((method, route.path), 0) + 1
            return response
        return checked_handler

    routing.APIRoute.get_route_handler = get_route_handler
