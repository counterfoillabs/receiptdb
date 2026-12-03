"""The stable routes' declared responses (roadmap M6-23): the frozen document holds them, and the suite's contract check
(`tests/contract.py`) fails a handler that answers outside its model. No database here; the check itself runs in
every API test."""

import json
from pathlib import Path

import pytest

pytest.importorskip("fastapi")
from fastapi import FastAPI  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from receiptdb import responses as R  # noqa: E402
from tests import contract  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


def test_every_stable_operation_declares_its_response():
    """docs/openapi-stable.json: no stable operation answers an untyped object any more (M6-23's acceptance)."""
    doc = json.loads((ROOT / "docs/openapi-stable.json").read_text())
    untyped = []
    for path, ops in doc["paths"].items():
        for method, op in ops.items():
            for code, r in op.get("responses", {}).items():
                if not code.startswith("2") or code == "204":
                    continue
                schema = r.get("content", {}).get("application/json", {}).get("schema", {})
                if "$ref" not in schema:
                    untyped.append(f"{method.upper()} {path} {code}")
    assert untyped == []


def test_the_frozen_document_holds_the_response_keys():
    """A declared key is in the frozen document, so renaming it in a model fails scripts/check-openapi-stable.py."""
    doc = json.loads((ROOT / "docs/openapi-stable.json").read_text())
    hit = doc["components"]["schemas"]["Hit"]
    assert {"id", "kind", "payload", "labels", "meta", "distance"} <= set(hit["required"])
    impact = doc["components"]["schemas"]["Impact"]
    assert {"op", "committed", "count", "by_kind", "records", "records_truncated", "seconds"} <= set(impact["required"])


def app_answering(body: dict) -> FastAPI:
    """A route of ReceiptDB's (by its module, as the contract check reads it) declaring R.Impact and answering `body`."""
    app = FastAPI()

    def retract() -> dict:
        return body
    retract.__module__ = "receiptdb.server"
    app.post("/v1/retract", response_model=None, responses=R.ok(R.Impact))(retract)
    return app


IMPACT = {"op": "retract", "committed": True, "count": 1, "by_kind": {"source": 1}, "records": [{"id": "a", "kind": "source"}],
          "records_truncated": False, "seconds": 0.01}


def test_the_contract_check_passes_a_response_in_its_model():
    contract.install()
    assert TestClient(app_answering(IMPACT)).post("/v1/retract").status_code == 200
    assert TestClient(app_answering({**IMPACT, "added_later": 1})).post("/v1/retract").status_code == 200  # additive


@pytest.mark.parametrize("change", [
    lambda b: {k: v for k, v in b.items() if k != "by_kind"},  # a key dropped
    lambda b: {**{k: v for k, v in b.items() if k != "count"}, "counted": 1},  # a key renamed
    lambda b: {**b, "committed": "yes"},  # a key's type changed
])
def test_the_contract_check_fails_a_response_outside_its_model(change):
    contract.install()
    with pytest.raises(AssertionError, match="answered outside Impact"):
        TestClient(app_answering(change(IMPACT))).post("/v1/retract")


def test_an_aliased_key_is_read_by_its_alias_only():
    """FC-2: `HistoryEntry.from_` is `from` in the document; a handler renaming it to `from_` fails the check."""
    entry = {"at": "2026-10-26T00:00:00+00:00", "to": "retracted", "reason": "r"}
    R.HistoryOut.model_validate_json(json.dumps({"history": [{**entry, "from": "active"}]}), strict=True)
    with pytest.raises(Exception, match="from"):
        R.HistoryOut.model_validate_json(json.dumps({"history": [{**entry, "from_": "active"}]}), strict=True)


def test_typed_routes_keep_their_serialization_path():
    """FC-1: a declared response is documentation; the route still serializes through the model FastAPI infers from
    its `-> dict` (pydantic-core), as before M6-23. `response_model=None` would send it through `jsonable_encoder`,
    measured ten times slower on a 50-hit search, with datetimes and decimals rendered differently."""
    import inspect

    from fastapi.responses import Response
    from fastapi.routing import APIRoute

    from receiptdb.server import create_app

    app = create_app("postgresql://nobody@127.0.0.1:1/none", "receipt")
    typed = [r for r in app.routes if isinstance(r, APIRoute) and r.endpoint.__module__ == "receiptdb.server"
             and (r.path == "/v1/erase"  # its certificate's model is the DSR routes', in receiptdb/server.py
                  or any(isinstance(v, dict) and v.get("model") in vars(R).values() for v in (r.responses or {}).values()))]
    assert len(typed) >= 34
    slow = [r.path for r in typed if r.response_field is None
            and not (inspect.isclass(ret := inspect.signature(r.endpoint).return_annotation) and issubclass(ret, Response))]
    assert slow == []


TS_PAIRS = {"Labels": [R.Labels], "ReceiptRecord": [R.Record], "Hit": [R.Hit], "Impact": [R.Impact],
            "Hold": [R.Hold, R.ReleaseHoldOut], "Whoami": [R.WhoamiOut]}
# Not AnnIndexState: the client's one type for POST /v1/ann-index and /v1/status's `ann_index` (with its count), the
# second a free-form part of StatusOut.


def ts_fields(interface: str) -> set[str]:
    """An interface's field names in clients/typescript/src/index.ts, snake-cased as the server writes them."""
    import re
    src = (ROOT / "clients/typescript/src/index.ts").read_text()
    body = re.search(rf"^export interface {interface} \{{\n(.*?)^\}}", src, re.S | re.M).group(1)
    names = re.findall(r"^  (\w+)\??:", body, re.M)
    return {re.sub(r"(?<!^)([A-Z])", r"_\1", n).lower() for n in names}


@pytest.mark.parametrize("interface", sorted(TS_PAIRS))
def test_the_typescript_interfaces_name_the_declared_fields(interface):
    """The entry's client parity (M6-23, FC-5): every field the TypeScript client reads is one the declared model has,
    so a key renamed in a model and not in the client fails here."""
    declared = {f.alias or name for m in TS_PAIRS[interface] for name, f in m.model_fields.items()}
    assert ts_fields(interface) - declared == set()


def test_every_key_a_record_and_a_hit_carry_is_declared_and_required():
    """FC-8: `_record` and `_hit` write exactly the keys `Record`, `Hit` and `Labels` require, so a key every record
    gains has to be declared (the contract check alone passes an undeclared key: models allow extras)."""
    from datetime import datetime, timezone

    from receiptdb.ledger import Hit
    from receiptdb.labels import Labels
    from receiptdb.server import _hit, _record

    def required(model):
        return {f.alias or name for name, f in model.model_fields.items() if f.is_required()}

    now = datetime(2026, 10, 26, tzinfo=timezone.utc)
    row = {"id": "r1", "kind": "chunk", "payload": "p", "uri": None, "transform": "split@1", "trust": 3,
           "license": "internal", "ai_generated": False, "unknown_provenance": False, "pii": False, "origins": ["s1"],
           "acl": [], "egress": [], "valid_from": None, "valid_to": None, "status": "active", "status_reason": None,
           "status_changed_at": None, "meta": {}, "embedding_model": None, "created_at": now}
    record = _record(row)
    assert set(record) == required(R.Record) and set(record["labels"]) == required(R.Labels)
    hit = _hit(Hit("r1", "chunk", "p", 0.1, Labels(trust=3, license="internal", ai_generated=False, pii=False,
                                                  origins=("s1",))))
    assert set(hit) == required(R.Hit) and set(hit["labels"]) == required(R.Labels)
    R.Hit.model_validate_json(json.dumps(hit), strict=True)
    R.Record.model_validate_json(json.dumps(record), strict=True)


@pytest.mark.parametrize("args,options,whole", [
    (["tests", "ee/tests"], {}, True),
    (["tests"], {}, True),
    (["tests"], {"lf": False}, True),  # the cache plugin present, --lf not given
    (["ee/tests"], {}, False),
    (["tests/test_responses.py"], {}, False),
    (["tests"], {"keyword": "search"}, False),
    (["tests"], {"markexpr": "timing"}, False),
    (["tests"], {"lf": True}, False),  # FC-6: --lf's dest is lf
    (["tests"], {"stepwise": True}, False),
    (["tests"], {"deselect": ["tests/test_responses.py::x"]}, False),
    (["tests"], {"ignore": ["tests/test_holds.py"]}, False),
])
def test_the_coverage_check_runs_on_whole_runs_only(args, options, whole):
    """FC-6: the whole-run check (tests/conftest.py) is armed only when nothing narrows the run, with or without
    the cache plugin (which owns --lf)."""
    from types import SimpleNamespace

    from tests import conftest
    option = SimpleNamespace(**{"keyword": "", "markexpr": "", "deselect": None, "ignore": None, "ignore_glob": None,
                                **options})
    config = SimpleNamespace(args=[str(ROOT / a) for a in args], option=option)
    assert conftest._whole_run(config) is whole
