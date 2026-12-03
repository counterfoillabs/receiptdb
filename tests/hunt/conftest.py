"""Issue-hunt reproductions (internal/roadmap/11-findings/BRIEF.md). Tests here demonstrate confirmed
issues, so they fail on the current code until the issue is fixed; they run only with RECEIPTDB_HUNT=1,
so `make test` stays green. Per-run schema names come from tests/isolation.py (via tests/conftest.py)."""

import os

import pytest


def pytest_collection_modifyitems(config, items):
    if os.environ.get("RECEIPTDB_HUNT") == "1":
        return
    skip = pytest.mark.skip(reason="issue-hunt reproduction; run with RECEIPTDB_HUNT=1")
    for item in items:
        if "tests/hunt/" in str(item.fspath):
            item.add_marker(skip)
