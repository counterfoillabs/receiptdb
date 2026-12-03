import os

# Haystack sends anonymous usage events to deepset's PostHog when a Pipeline runs, unless this is off, and builds its
# client when haystack is first imported: set before any test imports it, so the suite sends nothing (M6-09)
os.environ["HAYSTACK_TELEMETRY_ENABLED"] = "False"

from pathlib import Path  # noqa: E402

import pytest  # noqa: E402

from tests import contract, dsn_guard, isolation, shard, skips  # noqa: E402

isolation.install()
dsn_guard.install()  # never the registry's default database unless the suite runs there
TESTS = Path(__file__).resolve().parent
contract.install()  # every stable response the suite produces is checked against its declared model (M6-23)


def pytest_configure(config):
    skips.install(config)  # the skip policy under RECEIPTDB_TEST_STRICT_SKIPS=1, one plugin for tests/ and ee/tests (M5-12)
    dsn_guard.register(config)
    shard.install(config)  # one shard of the suite under RECEIPTDB_TEST_SHARD=K/N (CI's legs; tests/shard.py)


def pytest_collection_finish(session):
    isolation.reset_logging()


def pytest_sessionfinish(session, exitstatus):
    isolation.drop_schemas()
    if part := shard.active(session.config):
        # one shard of a whole run checks nothing alone: scripts/check-shards.py checks the union of a leg's shards
        whole = exitstatus == 0 and _whole_run(session.config)
        part.write({"typed": sorted(map(list, contract.typed_operations())), "checked": sorted(map(list, contract.checked))}
                   if whole else None)
    elif exitstatus == 0 and contract.checked and _whole_run(session.config):
        # a whole run of tests/ with a database checked every typed stable operation at least once (FC-4)
        if missing := contract.unchecked():
            print(f"\ncontract: no test produced a checked response for {missing} (tests/contract.py)")
            session.exitstatus = 1


def _whole_run(config) -> bool:
    """tests/ itself among the arguments, nothing but it and ee/tests, and nothing deselected (FC-6: `--lf`'s dest is
    `lf`, absent under `-p no:cacheprovider`; `--sw` runs from the last failure; `--deselect` and `--ignore` drop tests)."""
    args = {Path(a).resolve() for a in config.args}
    opt = config.option
    deselected = any(getattr(opt, name, None) for name in ("keyword", "markexpr", "lf", "stepwise", "deselect", "ignore",
                                                            "ignore_glob"))
    return TESTS in args and args <= {TESTS, TESTS.parent / "ee" / "tests"} and not deselected


@pytest.fixture(autouse=True)
def _logging_restored():
    """A test's change to uvicorn's loggers doesn't reach the next test (M4-22)."""
    isolation.reset_logging()  # a module's fixture may have built an app: its INFO isn't the next test's
    restore = isolation.snapshot_logging()
    yield
    restore()


@pytest.fixture(autouse=True)
def _no_pinning(monkeypatch):
    """`receipt serve` run in the test process sets the workers' pin count, and its one worker would pin pytest
    itself (M5-41): neither outlives the test."""
    from receiptdb import pinning
    for name in (pinning.SLOTS, "RECEIPTDB_PIN_PORT"):
        monkeypatch.setenv(name, "")  # recorded as unset, so the teardown removes what the CLI sets
        monkeypatch.delenv(name)
    monkeypatch.setattr(pinning, "start", lambda: None)


@pytest.fixture(params=["inline", "staged"])
def relabel_path(request, monkeypatch):
    """A relabel test run on both paths (M5-31): as it is, and with every relabel staged (the inline bound 0)."""
    from receiptdb import ledger as ledger_mod
    with monkeypatch.context() as m:
        if request.param == "staged":
            m.setattr(ledger_mod, "_inline_bound", lambda: 0)
        yield request.param
