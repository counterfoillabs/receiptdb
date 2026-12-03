"""The live OpenAPI document (`/openapi.json`, `/docs`) names no internal identifier (M6-25): the export's rule
(scripts/export_checks.py, INTERNAL_ID) over every route's summary, description and schema, beyond the frozen stable
file. Enterprise's routes: ee/tests/test_openapi_ids_ee.py."""
import importlib.util
import json
from pathlib import Path

import pytest

from receiptdb.server import create_app

ROOT = Path(__file__).resolve().parents[1]


def test_the_openapi_document_names_no_internal_id():
    path = ROOT / "scripts" / "export_checks.py"
    if not path.exists():
        pytest.skip("the export's rule isn't in this tree (the Community export runs it as it builds)")
    spec = importlib.util.spec_from_file_location("export_checks", path)
    checks = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(checks)
    document = json.dumps(create_app(schema="receipt_test_openapi_ids", api_key="k" * 32).openapi())
    found = sorted({m.group(0) for m in checks.INTERNAL_ID.finditer(document)})
    assert not found, f"the OpenAPI document names {found}: strip them from the docstrings"
