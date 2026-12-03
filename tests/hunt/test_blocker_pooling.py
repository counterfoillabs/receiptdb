"""0.3.1 blocker pass, check 4 (F-5, the only High finding not fully fixed): the transaction-pooler
guard (ledger.py check_session_pooling) runs only when the HTTP server starts (server.py:379). The CLI,
the MCP server and the LangChain and LlamaIndex stores connect through Ledger.connect, which never
calls it."""

import pytest

import receiptdb.ledger as ledger_mod
from receiptdb import Ledger, ReceiptError


def test_ledger_connect_refuses_a_transaction_pooler(monkeypatch):
    """H-003. Stand-in for a transaction pooler: the guard raises. Ledger.connect should refuse too."""
    def pooler(*args, **kwargs):
        raise ReceiptError("the database connection goes through a transaction-mode pooler")
    monkeypatch.setattr(ledger_mod, "check_session_pooling", pooler)
    monkeypatch.setattr(ledger_mod, "_SESSION_CHECKED", set())  # the guard runs once per DSN and process
    with pytest.raises(ReceiptError, match="transaction-mode pooler"):
        Ledger.connect(schema="receipt_test_hunt_pooling").close()
