"""Supported PostgreSQL and pgvector versions (ADR-0004, roadmap M1-07): refused below pgvector 0.8, a
warning below 0.8.3 and outside PostgreSQL 16 and 17, and the versions in /v1/status. CI runs the suite on
PostgreSQL 16 and 17 with pgvector 0.8.2 and the latest release."""

import logging

import psycopg
import pytest
from fastapi.testclient import TestClient

import receiptdb.ledger as ledger_mod
from receiptdb import Ledger, ReceiptError
from receiptdb.ledger import MIN_PGVECTOR, SAFE_PGVECTOR, SUPPORTED_POSTGRES, _version_tuple, check_database_versions
from receiptdb.server import create_app

SCHEMA = "receipt_test_versions"


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def test_the_test_database_is_supported(led):
    v = led.database_versions()
    assert _version_tuple(v["postgres"])[0] in SUPPORTED_POSTGRES, v
    assert _version_tuple(v["pgvector"]) >= MIN_PGVECTOR, v
    assert _version_tuple("PostgreSQL 17.6 on x86") == (17, 6)


def _pretend(monkeypatch, postgres: str, pgvector: str | None):
    monkeypatch.setattr(ledger_mod, "database_versions", lambda conn: {"postgres": postgres, "pgvector": pgvector})
    monkeypatch.setattr(ledger_mod, "_VERSIONS_WARNED", set())


def test_old_pgvector_is_refused(led, monkeypatch):
    _pretend(monkeypatch, "17.6", "0.7.4")
    with pytest.raises(ReceiptError, match="pgvector 0.7.4 is too old"):
        check_database_versions(led.conn)
    with pytest.raises(ReceiptError, match="pgvector 0.7.4 is too old"):
        led.init_schema()  # every entry point runs init_schema: the CLI, the server, the integrations
    _pretend(monkeypatch, "17.6", None)
    with pytest.raises(ReceiptError, match="not installed"):
        check_database_versions(led.conn)


def test_pgvector_before_the_vacuum_fix_warns_once(led, monkeypatch, caplog):
    _pretend(monkeypatch, "16.9", "0.8.2")
    with caplog.at_level(logging.WARNING, logger="receiptdb.ledger"):
        check_database_versions(led.conn)
        check_database_versions(led.conn)
    warnings = [r for r in caplog.records if "REINDEX" in r.getMessage()]
    assert len(warnings) == 1 and ".".join(map(str, SAFE_PGVECTOR)) in warnings[0].getMessage()
    caplog.clear()
    _pretend(monkeypatch, "17.6", "0.8.3")
    with caplog.at_level(logging.WARNING, logger="receiptdb.ledger"):
        check_database_versions(led.conn)
    assert not caplog.records


def test_postgres_outside_the_supported_majors_warns(led, monkeypatch, caplog):
    for version, word in (("15.8", "unsupported"), ("18.0", "best effort")):
        _pretend(monkeypatch, version, "0.8.6")
        with caplog.at_level(logging.WARNING, logger="receiptdb.ledger"):
            check_database_versions(led.conn)
        assert any(word in r.getMessage() for r in caplog.records), (version, [r.getMessage() for r in caplog.records])
        caplog.clear()


def test_status_reports_the_database_versions(led):
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as api:
        db = api.get("/v1/status", headers={"Authorization": "Bearer k"}).json()["database"]
        assert {k: v for k, v in db.items() if k != "replication"} == led.database_versions() and db["pgvector"]
        # M5-10: whether a synchronous standby confirms commits, as booleans and counts (never a standby's name)
        assert set(db["replication"]) == {"synchronous", "synchronous_commit_on", "standby_names_set", "standbys",
                                          "synchronous_standbys", "unknown_standbys", "warnings"}
        assert all(isinstance(v, (bool, int)) or v is None for v in db["replication"].values())


def test_the_server_refuses_to_start_on_old_pgvector(led, monkeypatch):
    _pretend(monkeypatch, "17.6", "0.7.4")
    with pytest.raises(ReceiptError, match="too old"):
        with TestClient(create_app(schema=SCHEMA, api_key="k")):
            pass


def test_ready_is_503_while_the_schema_is_older_than_the_code(led):
    """Roadmap M1-12: a database restored from an older release, or one this replica hasn't upgraded."""
    from receiptdb import migrate
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as api:
        r = api.get("/ready")
        assert r.status_code == 200 and r.json()["schema_version"] == migrate.latest_version()
        led.conn.execute("UPDATE schema_versions SET version = 1 WHERE component = 'core'")
        try:
            r = api.get("/ready")
            assert r.status_code == 503 and "upgrade hasn't run" in r.json()["detail"], r.text
        finally:
            led.conn.execute("UPDATE schema_versions SET version = %s WHERE component = 'core'", (migrate.latest_version(),))
        assert api.get("/ready").status_code == 200
