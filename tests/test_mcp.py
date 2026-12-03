"""MCP server tools, called through the server's own dispatch (no transport)."""

import asyncio

import psycopg
import pytest

pytest.importorskip("mcp")

from receiptdb import HashEmbedder, Ledger  # noqa: E402
from receiptdb.mcp_server import build_server  # noqa: E402

EMB = HashEmbedder()


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_mcp")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    base = {"trust": "verified", "license": "internal"}
    for uri, text, extra in (("wiki://policy", "Monitors may be expensed up to $450.", {}),
                             ("wiki://fin", "The Q3 budget is 2 million.", {"readers": ["group:finance"]})):
        src = ledger.put_source(text, uri, {**base, **extra})
        ledger.embed(ledger.derive("chunk", text, [src], "split@1"), EMB)
    yield ledger
    ledger.close()


def call(server, name, **args):
    result = asyncio.run(server.call_tool(name, args))
    if result.is_error:
        raise RuntimeError(result.content[0].text)
    if result.structured_content is not None:  # data-returning tools are structured
        data = result.structured_content
        return data.get("result", data)
    return result.content[0].text


def test_tools_search_as_the_configured_identity_and_record_answers(led):
    server = build_server(led, EMB, ("user:sam@acme.com", "group:support"), user="support-bot")
    names = {t.name for t in asyncio.run(server.list_tools())}
    assert names == {"search", "explain", "record_answer", "impact_of_retracting"}   # no admin tool by default
    hits = call(server, "search", query="monitor budget expense", k=5)
    assert [h["sources"] for h in hits] == [["wiki://policy"]]                        # finance doc not visible
    answer_id = call(server, "record_answer", question="monitor budget?", answer="$450", passage_ids=[hits[0]["id"]])
    assert "wiki://policy" in call(server, "explain", record_id=answer_id)
    impact = call(server, "impact_of_retracting", source_uri="wiki://policy")
    assert impact["records_affected"]["answer"] == 1 and impact["answers_given"] == 1
    assert led.get(answer_id)["status"] == "active"                                   # preview changed nothing


def test_record_answer_takes_an_answer_no_longer_than_the_apis():
    """GB-11: the API's answer cap holds for the MCP tool too (it was the way round it: 16 MiB of answer, then compared
    word by word at its re-answer). Refused before a connection is taken, so no database here."""
    from unittest.mock import MagicMock

    from receiptdb.answerdiff import MAX_ANSWER_CHARS
    ledger = MagicMock()
    server = build_server(ledger, EMB, None)
    with pytest.raises(Exception, match="at most 250,000"):
        call(server, "record_answer", question="q", answer="x" * (MAX_ANSWER_CHARS + 1), passage_ids=["a" * 64])
    assert not ledger.record_answer.called


def test_admin_tool_is_opt_in(led):
    server = build_server(led, EMB, None, allow_admin=True)
    assert "retract_source" in {t.name for t in asyncio.run(server.list_tools())}
    assert call(server, "retract_source", source_uri="wiki://policy", reason="withdrawn")["records_retracted"]["chunk"] == 1



def test_the_operator_trust_floor_holds_whatever_the_agent_asks(led, monkeypatch):
    """FS-2 (M5-02's acceptance): RECEIPTDB_MCP_MIN_TRUST is a floor the tool's `min_trust` can raise, not lower."""
    src = led.put_source("Monitors may be expensed up to $9,000.", "wiki://forum", {"trust": "low", "license": "internal"})
    led.embed(led.derive("chunk", "Monitors may be expensed up to $9,000.", [src], "split@1"), EMB)
    def sources(server, **a):
        return sorted(h["sources"][0] for h in call(server, "search", query="monitor expense", k=5, **a))
    forum = led.conn.execute("SELECT id FROM records WHERE kind = 'chunk' AND payload LIKE '%%9,000%%'").fetchone()["id"]
    assert sources(build_server(led, EMB, None)) == ["wiki://forum", "wiki://policy"]     # no floor: every level
    monkeypatch.setenv("RECEIPTDB_MCP_MIN_TRUST", "medium")  # read when the server is built, like its identity
    floored = build_server(led, EMB, None)
    assert sources(floored) == ["wiki://policy"]                                           # the default can't go under it
    assert sources(floored, min_trust="untrusted") == ["wiki://policy"]                    # nor can the agent's argument
    assert sources(floored, min_trust="verified") == ["wiki://policy"]                     # it can only raise it
    with pytest.raises(Exception, match="unknown passages"):                               # nor cite a passage below it
        call(floored, "record_answer", question="monitors?", answer="$9,000", passage_ids=[forum])


# --------------------------------------------------- over HTTP, inside the API (M1-28)

def test_search_with_another_embedder_than_the_index_says_why(led):
    """RC1's stranger check: an embedder other than the active index's answered only "Error executing tool search"."""
    from receiptdb.embedders import HashEmbedder
    server = build_server(led, HashEmbedder(model="other@1"), None)
    with pytest.raises(Exception, match="ModelMismatch: query embedder is 'other@1'"):
        call(server, "search", query="monitor budget")


def test_search_with_an_embedder_that_does_not_answer_says_why(led, caplog):
    """RC1's stranger check met this one first: the kit's API couldn't reach the Ollama on its host, and the agent
    saw only "Error executing tool search". The agent is told whose it is to fix; the address stays in the log."""
    import httpx

    from receiptdb.embedders import OpenAIEmbedder

    def refuse(request):
        raise httpx.ConnectError("[Errno 111] Connection refused")

    client = httpx.Client(transport=httpx.MockTransport(refuse))
    emb = OpenAIEmbedder("nomic-embed-text", "http://host.docker.internal:11434/v1", client=client, provider="ollama")
    emb.model = EMB.model  # the index's model, so the search gets as far as embedding the query
    with pytest.raises(Exception, match=r"EmbedderUnavailable: the server's embedder \(hash-bow@v1\)") as e:
        call(build_server(led, emb, None), "search", query="monitor budget")
    assert "host.docker.internal" not in str(e.value) and "host.docker.internal:11434/v1 can't be reached" in caplog.text
    down = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(404, text="model not found")))
    emb = OpenAIEmbedder("nomic-embed-text", "http://h/v1", client=down, provider="ollama")
    emb.model = EMB.model
    with pytest.raises(Exception, match="EmbedderUnavailable"):
        call(build_server(led, emb, None), "search", query="monitor budget")
    assert "answered 404: model not found" in caplog.text


def test_record_answer_refuses_passages_the_caller_cannot_read(led):
    """H-014: an unreadable passage is reported like an unknown one."""
    fin = led.conn.execute("SELECT id FROM records WHERE kind = 'chunk' AND payload LIKE 'The Q3%%'").fetchone()["id"]
    server = build_server(led, EMB, ("group:support",))
    with pytest.raises(Exception, match="unknown passages"):
        call(server, "record_answer", question="budget?", answer="2m", passage_ids=[fin])
    with pytest.raises(Exception, match="unknown passages"):
        call(server, "record_answer", question="budget?", answer="2m", passage_ids=["nonexistent"])
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE kind = 'answer'").fetchone()["n"] == 0


@pytest.fixture
def api_server(led):
    """The HTTP API in a subprocess, with the MCP endpoint (an embedder is configured) and one API key."""
    import os
    import socket
    import subprocess
    import sys
    import time

    import httpx

    from tests import isolation
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    env = {**os.environ, "RECEIPTDB_API_KEY": "mcp-test", "RECEIPTDB_EMBED_MODEL": "hash", "RECEIPTDB_METRICS": "off",
           "RECEIPTDB_MCP_PRINCIPALS": "user:sam@acme.com,group:support", "RECEIPTDB_MCP_USER": "support-bot"}
    proc = subprocess.Popen([sys.executable, "-m", "receiptdb", "--schema", isolation.scoped("receipt_test_mcp"), "serve",
                             "--port", str(port)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    base = f"http://127.0.0.1:{port}"
    try:
        for _ in range(150):
            try:
                if httpx.get(f"{base}/health").status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(0.2)
        else:
            raise RuntimeError("the API didn't start: " + proc.stderr.read().decode()[-2000:])
        yield base
    finally:
        proc.terminate()
        proc.wait(timeout=10)


def test_mcp_over_http_acts_as_the_authenticated_caller(api_server, led):
    import httpx
    import httpx2
    from mcp import ClientSession
    from mcp.client.streamable_http import streamable_http_client

    assert httpx.post(f"{api_server}/mcp", json={}).status_code == 401                    # no key, no tools

    async def session(**kw):
        async with httpx2.AsyncClient(headers={"Authorization": "Bearer mcp-test"}) as http:
            async with streamable_http_client(f"{api_server}/mcp", http_client=http) as (read, write):
                async with ClientSession(read, write) as s:
                    await s.initialize()
                    tools = {t.name for t in (await s.list_tools()).tools}
                    hits = await s.call_tool("search", {"query": "monitor budget expense", "k": 5})
                    found = hits.structured_content["result"]
                    recorded = await s.call_tool("record_answer", {"question": "monitor budget?", "answer": "$450",
                                                                   "passage_ids": [found[0]["id"]]})
                    return tools, found, recorded

    tools, found, recorded = asyncio.run(session())
    assert tools == {"search", "explain", "record_answer", "impact_of_retracting"}
    assert [h["sources"] for h in found] == [["wiki://policy"]]                            # the finance doc stays hidden
    assert not recorded.is_error
    answer_id = recorded.content[0].text
    assert led.get(answer_id)["meta"]["asked_by"] == "support-bot"
    # The refusal is an access_denied event (M3-22), and the answer's event names the API key behind it.
    from tests.helpers import settle
    settle(led)
    events = led.events(ops=None)
    assert [e["detail"]["route"] for e in events if e["op"] == "access_denied"] == ["/mcp"]
    assert [e["detail"].get("by") for e in events if e["record_id"] == answer_id] == ["api-key"]
