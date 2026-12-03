"""Area 5: the MCP server's `record_answer` (mcp_server.py:69-79) records an answer citing any passage IDs,
without checking that the agent's principals (RECEIPTDB_MCP_PRINCIPALS) can read them. The HTTP API
refuses this for signed-in users (`_check_inputs`); an agent can create a receipt claiming it relied on
documents it was never shown. Nothing is exposed (the answer inherits the restrictive labels), but the
audit trail is wrong, and a missing ID is told apart from an unreadable one."""

import asyncio

import psycopg
import pytest

pytest.importorskip("mcp")
from receiptdb import HashEmbedder, Ledger  # noqa: E402
from receiptdb.mcp_server import build_server  # noqa: E402


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_hunt_mcp")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def test_an_agent_cannot_cite_passages_it_cannot_read(led):
    """H-014."""
    src = led.put_source("Salary bands 2027", "hr://bands", {"trust": "verified", "license": "internal",
                                                             "readers": ["group:hr"]})
    chunk = led.derive("chunk", "Salary bands 2027", [src], "split@1")
    server = build_server(led, HashEmbedder(), ("group:eng",))

    async def call():
        return await server.call_tool("record_answer", {"question": "bands?", "answer": "made up",
                                                        "passage_ids": [chunk]})
    try:
        asyncio.run(call())
        recorded = True
    except Exception:  # noqa: BLE001 (a refusal is the expected outcome)
        recorded = False
    n = led.conn.execute("SELECT count(*) AS n FROM records WHERE kind = 'answer'").fetchone()["n"]
    assert not recorded and n == 0, "the agent recorded an answer citing an HR-only passage it can't read"
