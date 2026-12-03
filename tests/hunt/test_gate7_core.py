"""The 0.7 gate re-run's hunt (2026-10-22, Fable), the core area: M4-58's classing of a statement's error against the
connection's (`pooling.lost`, `guarded`) and M4-62's refusal at `Ledger.connect`. RECEIPTDB_HUNT=1. A probe that passes
holds; one that fails is a finding."""

import psycopg
import pytest

from receiptdb import Ledger, pooling
from receiptdb.cli import guarded
from receiptdb.ledger import SchemaNameError


@pytest.mark.parametrize("error", [psycopg.errors.DeadlockDetected, psycopg.errors.SerializationFailure,
                                   psycopg.errors.LockNotAvailable, psycopg.errors.QueryCanceled])
def test_a_statements_error_is_not_a_lost_connection(error):
    """EA-3: an error with a SQLSTATE on an open connection is the statement's; the transaction is rolled back and the
    connection serves the next one."""
    assert error.sqlstate is not None
    assert not pooling.lost(error("x"))
    assert pooling.lost(psycopg.OperationalError("connection refused"))


def test_a_closed_connection_is_lost_whatever_the_error():
    from tests.helpers import DSN
    try:
        conn = psycopg.connect(DSN)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    conn.close()
    assert pooling.lost(psycopg.errors.DeadlockDetected("x"), conn)


@pytest.mark.parametrize("error, said", [
    (psycopg.errors.DeadlockDetected, "conflicted with another transaction and was rolled back"),
    (psycopg.errors.SerializationFailure, "conflicted with another transaction and was rolled back"),
    (psycopg.errors.LockNotAvailable, "waited too long for a lock"),
    (psycopg.errors.QueryCanceled, "the database cancelled the command"),
])
def test_guarded_names_a_statements_error_as_the_statements_not_the_database(error, said):
    """EA-4: `receipt erase` as a deadlock's victim says "run the command again", never "can't use the database"."""
    def run():
        raise error("deadlock detected")
    with pytest.raises(SystemExit) as e:
        guarded(run)
    assert said in str(e.value.code) and "can't use the database" not in str(e.value.code), e.value.code


@pytest.mark.parametrize("name", ["Receipt_Hunt", "receipt-hunt", "r" * 64, "", "1abc", "receipt hunt"])
def test_connect_refuses_every_name_that_isnt_a_lowercase_identifier_before_connecting(name, monkeypatch):
    """M4-62 (decision 73): the library's entry point refuses the name itself, so no caller can reach a schema Postgres
    would fold or cut; nothing connects (the DSN is unreachable here and never tried)."""
    with pytest.raises(SchemaNameError):
        Ledger.connect("postgresql://nobody@127.0.0.1:1/none", name)
