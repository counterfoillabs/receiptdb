"""A server with no authentication answers only its own host names and refuses another site's state-changing requests
(GB-5): its boundary is the loopback address, and a browser on that machine is inside it. No database, but for the
start warning's test: the apps are built without their lifespan and only requests that end before a ledger is taken
are sent."""

import pytest
from fastapi.testclient import TestClient

from receiptdb.server import create_app, host_name

UNREACHABLE = "postgresql://nobody@127.0.0.1:1/none"
LOCAL = {"Host": "127.0.0.1:8321"}


def _client(monkeypatch, api_key="", **env):
    for name in ("RECEIPTDB_API_KEY", "RECEIPTDB_ALLOWED_HOSTS", "RECEIPTDB_CORS_ORIGINS", "RECEIPTDB_EMBED_MODEL",
                 "RECEIPTDB_MEMORY_MODEL", "RECEIPTDB_METRICS_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    app = create_app(dsn=UNREACHABLE, schema="receipt_test_loopback_boundary", api_key=api_key)
    return TestClient(app, raise_server_exceptions=False)


@pytest.mark.parametrize("host, name", [("localhost:8321", "localhost"), ("[::1]:8321", "::1"), ("[::1]", "::1"),
                                        ("127.0.0.1", "127.0.0.1"), ("LocalHost.", "localhost"), ("::1", "::1")])
def test_host_name(host, name):
    assert host_name(host) == name


@pytest.mark.parametrize("host", ["localhost:8321@attacker.example", "[::1]attacker.example", "localhost:x",
                                  "[::1", "127.0.0.1:8321:1", "localhost,attacker.example", ""])
def test_a_host_that_is_not_a_name_and_a_port_is_no_loopback_name(monkeypatch, host):
    """Only `name`, `name:port`, `[address]` and `[address]:port` are read for a name: anything else is answered 421,
    not matched on its start."""
    assert host_name(host) not in ("localhost", "127.0.0.1", "::1")
    assert _client(monkeypatch).get("/health", headers={"Host": host}).status_code == 421


def test_a_keyless_server_answers_loopback_names_only(monkeypatch):
    client = _client(monkeypatch)
    for host in ("127.0.0.1:8321", "localhost", "[::1]:8321"):
        assert client.get("/health", headers={"Host": host}).status_code == 200, host
    for host in ("attacker.example", "attacker.example:8321", "127.0.0.1.attacker.example", "testserver"):
        r = client.get("/v1/records", headers={"Host": host})
        assert r.status_code == 421 and r.json()["error"] == "MisdirectedRequest", host


def test_the_setting_names_the_host_names(monkeypatch):
    client = _client(monkeypatch, RECEIPTDB_ALLOWED_HOSTS="receiptdb.internal, 10.0.0.5")
    assert client.get("/health", headers={"Host": "receiptdb.internal:8321"}).status_code == 200
    assert client.get("/health", headers={"Host": "10.0.0.5"}).status_code == 200
    assert client.get("/health", headers={"Host": "localhost"}).status_code == 421  # named instead of the loopback
    assert _client(monkeypatch, RECEIPTDB_ALLOWED_HOSTS="*").get(
        "/health", headers={"Host": "anything.example"}).status_code == 200


def test_with_a_key_any_host_name_is_answered(monkeypatch):
    key = "k" * 40
    assert _client(monkeypatch, key).get("/health", headers={"Host": "receiptdb.example.com"}).status_code == 200
    client = _client(monkeypatch, key, RECEIPTDB_ALLOWED_HOSTS="localhost")  # the key is the boundary
    assert client.get("/health", headers={"Host": "receiptdb.example.com"}).status_code == 200


@pytest.mark.parametrize("route", ["/v1/memory/users/alice/forget", "/v1/memory/users/alice/delete",
                                   "/v1/retention/complete"])
@pytest.mark.parametrize("headers", [{"Origin": "https://attacker.example"}, {"Origin": "null"},
                                     {"Sec-Fetch-Site": "cross-site"}, {"Sec-Fetch-Site": "same-site"},
                                     {"Origin": "http://localhost:3000", "Content-Type": "text/plain"}])
def test_a_keyless_server_refuses_a_simple_cross_site_write(monkeypatch, route, headers):
    r = _client(monkeypatch).post(route, headers={**LOCAL, **headers})
    assert r.status_code == 403 and "another site" in r.json()["detail"], (r.status_code, r.text[:120])


def test_what_a_browser_sends_only_after_a_preflight_and_same_origin_writes_pass(monkeypatch):
    """Passing the boundary, these reach the route (a 500 here: the app has no pool)."""
    client = _client(monkeypatch)
    for headers in ({}, {"Origin": "http://127.0.0.1:8321"}, {"Sec-Fetch-Site": "same-origin"},
                    {"Sec-Fetch-Site": "none"}, {"Origin": "https://attacker.example", "Content-Type": "application/json"},
                    {"Origin": "https://attacker.example", "X-ReceiptDB-Tenant": "t"}):
        r = client.post("/v1/memory/users/alice/forget", headers={**LOCAL, **headers})
        assert r.status_code != 403, headers
    assert client.get("/health", headers={**LOCAL, "Origin": "https://attacker.example"}).status_code == 200  # reads
    listed = _client(monkeypatch, RECEIPTDB_CORS_ORIGINS="https://app.example.com")
    assert listed.post("/v1/memory/users/alice/forget",
                       headers={**LOCAL, "Origin": "https://app.example.com"}).status_code != 403


def test_behind_a_proxy_the_browsers_own_word_decides(monkeypatch):
    """A proxy that ends TLS or rewrites `Host` leaves the server an `Origin` that matches neither its scheme nor its
    `Host`: `Sec-Fetch-Site` (which a page can't set) says whose page sent the request, and with no such header the
    `Origin`'s host and port are compared with `Host`, never the scheme. An explorer page's write with no body (the
    interactive docs' "try it out") is not refused as another site's."""
    client = _client(monkeypatch)
    route = "/v1/memory/users/alice/forget"
    for headers in ({"Origin": "https://127.0.0.1:8321"},  # TLS ended in front: the scope's scheme is http
                    {"Origin": "https://dev.example", "Sec-Fetch-Site": "same-origin"},  # Host rewritten in front
                    {"Sec-Fetch-Site": "none"}):
        assert client.post(route, headers={**LOCAL, **headers}).status_code != 403, headers
    for headers in ({"Origin": "http://127.0.0.1:8321", "Sec-Fetch-Site": "cross-site"},  # the browser's word first
                    {"Origin": "http://127.0.0.1:8321", "Sec-Fetch-Site": "same-site"},
                    {"Origin": "http://127.0.0.1:9000"}, {"Origin": "http://127.0.0.1"}, {"Origin": "http://["},
                    {"Origin": "http://127.0.0.1:8321.attacker.example"}):
        assert client.post(route, headers={**LOCAL, **headers}).status_code == 403, headers
    listed = _client(monkeypatch, RECEIPTDB_CORS_ORIGINS="https://app.example.com")
    assert listed.post(route, headers={**LOCAL, "Origin": "https://app.example.com",
                                       "Sec-Fetch-Site": "cross-site"}).status_code != 403


def test_a_websocket_to_another_host_name_is_closed_not_answered_as_http(monkeypatch):
    import asyncio

    from receiptdb.server import LoopbackBoundary

    sent = []

    async def send(message):
        sent.append(message)

    async def app(scope, receive, send):
        raise AssertionError("reached the app")
    boundary = LoopbackBoundary(app, hosts=lambda: frozenset({"localhost"}), keyless=lambda: True)
    asyncio.run(boundary({"type": "websocket", "headers": [(b"host", b"attacker.example")]}, None, send))
    assert sent == [{"type": "websocket.close", "code": 1008}]


def test_the_waiver_without_host_names_is_warned_of_at_start(monkeypatch, caplog):
    """RECEIPTDB_ALLOW_UNAUTHENTICATED means callers beyond this machine; without RECEIPTDB_ALLOWED_HOSTS each of them
    gets 421, a probe too, so the start says so. Not with the names listed, nor without the waiver (a loopback server).
    The one test here with a database: the line is written in the lifespan."""
    import logging

    def warned(**env) -> bool:
        for name in ("RECEIPTDB_API_KEY", "RECEIPTDB_ALLOWED_HOSTS", "RECEIPTDB_ALLOW_UNAUTHENTICATED",
                     "RECEIPTDB_EMBED_MODEL", "RECEIPTDB_MEMORY_MODEL"):
            monkeypatch.delenv(name, raising=False)
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="receiptdb.server"), \
                TestClient(create_app(schema="receipt_test_loopback_boundary", api_key=env.get("key", ""))):
            pass
        return any("RECEIPTDB_ALLOWED_HOSTS is not" in r.getMessage() for r in caplog.records)

    assert warned(RECEIPTDB_ALLOW_UNAUTHENTICATED="1")
    assert not warned(RECEIPTDB_ALLOW_UNAUTHENTICATED="1", RECEIPTDB_ALLOWED_HOSTS="receiptdb.internal")
    assert not warned()
    assert not warned(RECEIPTDB_ALLOW_UNAUTHENTICATED="1", key="k" * 40)


def test_with_a_key_a_cross_site_write_is_left_to_the_key(monkeypatch):
    r = _client(monkeypatch, "k" * 40).post("/v1/memory/users/alice/forget",
                                            headers={**LOCAL, "Origin": "https://attacker.example"})
    assert r.status_code == 401


def test_the_mcp_transport_guard_is_on_without_authentication(monkeypatch):
    """The mounted /mcp keeps the transport's own DNS-rebinding guard on a keyless server, with the names the server
    answers for; behind a key it is off (the API's authentication, and the deployed names)."""
    pytest.importorskip("mcp")
    from receiptdb import HashEmbedder

    def guard(api_key):
        for name in ("RECEIPTDB_API_KEY", "RECEIPTDB_ALLOWED_HOSTS", "RECEIPTDB_CORS_ORIGINS"):
            monkeypatch.delenv(name, raising=False)
        app = create_app(dsn=UNREACHABLE, schema="receipt_test_loopback_boundary", api_key=api_key,
                         embedder=HashEmbedder(), memory_model=None)
        TestClient(app, raise_server_exceptions=False).post(
            "/mcp", headers={"Host": "localhost:8321", "Authorization": f"Bearer {api_key}"}, json={})
        return app.state.mcp_guard

    keyless = guard("")
    assert keyless.enable_dns_rebinding_protection
    assert {"localhost", "localhost:*", "[::1]:*", "127.0.0.1:*"} <= set(keyless.allowed_hosts)
    assert "http://localhost:*" in keyless.allowed_origins and "https://attacker.example" not in keyless.allowed_origins
    assert not guard("k" * 40).enable_dns_rebinding_protection
