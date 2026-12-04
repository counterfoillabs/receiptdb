"""The RC1 security review (2026-11-30, Fable; section GB of the findings register), the API area: authentication on
every route, the gate, the keyless loopback server, the metrics endpoint. RECEIPTDB_HUNT=1. A probe that passes holds;
one that fails is a finding. None opens a database connection: the apps are built without their lifespan (no pool) and
only requests that end before a ledger is taken are sent."""

import asyncio
import json

import pytest

KEY = "k" * 40
UNREACHABLE = "postgresql://nobody@127.0.0.1:1/none"
CLEARED = ("RECEIPTDB_RATE_LIMIT", "RECEIPTDB_RATE_BURST", "RECEIPTDB_AUTH_FAILURES_PER_MINUTE", "RECEIPTDB_API_KEY",
           "RECEIPTDB_API_KEY_PREVIOUS", "RECEIPTDB_API_KEY_PREVIOUS_UNTIL", "RECEIPTDB_CORS_ORIGINS",
           "RECEIPTDB_METRICS_TOKEN", "RECEIPTDB_METRICS_PUBLIC", "RECEIPTDB_EMBED_MODEL", "RECEIPTDB_MEMORY_MODEL")


def _app(monkeypatch, api_key: str = KEY, **env):
    from receiptdb.server import create_app
    for name in CLEARED:
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return create_app(dsn=UNREACHABLE, schema="receipt_hunt_rc1sec_api", api_key=api_key)


def _scope(method: str, path: str, headers: dict[str, str]) -> dict:
    return {"type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": method, "scheme": "http",
            "path": path, "raw_path": path.encode(), "query_string": b"", "root_path": "",
            "headers": [(k.lower().encode(), v.encode()) for k, v in headers.items()],
            "client": ("203.0.113.9", 40000), "server": ("127.0.0.1", 8000), "state": {}}


async def _answer(app, scope, receive) -> int:
    """The status the app answers `scope` with."""
    status: list[int] = []

    async def send(message):
        if message["type"] == "http.response.start":
            status.append(message["status"])
    await app(scope, receive, send)
    return status[0]


@pytest.mark.parametrize("server", ["key", "keyless", "enterprise"])
def test_a_caller_with_no_key_cannot_hold_the_gate_with_unfinished_bodies(monkeypatch, server):
    """FINDING GB-4 (the gate admits before anyone is authenticated, and FastAPI reads the body before the route's
    dependencies). RECEIPTDB_POOL_SIZE requests are admitted at a time (`ConcurrencyGate`); a POST's slot is held while
    its body arrives, and `auth` runs only after the body is whole. A client with no key that opens pool-size POSTs and
    never finishes their bodies (a byte a minute, under RECEIPTDB_MAX_BODY_BYTES) holds every slot: each request with
    the key then waits RECEIPTDB_POOL_TIMEOUT and is answered 503, for as long as the connections stay open. Here the
    pool is one: a POST whose body never ends is in flight, and a second request must still be answered promptly.
    With an API key the headers refuse the first (`HeaderAuth`); a server without one, and Enterprise, where any
    bearer passes the headers until the database checks it, rely on the body being read whole before the gate
    (`WholeBody`): RECEIPTDB_BODY_TIMEOUT is 60 s here, so a slot held until then fails the probe."""
    app = _app(monkeypatch, api_key="" if server != "key" else KEY, RECEIPTDB_POOL_SIZE="1",
               RECEIPTDB_POOL_TIMEOUT="30", RECEIPTDB_BODY_TIMEOUT="60")
    if server == "enterprise":
        from fastapi import HTTPException

        def authenticate(request, authorization):  # only the database knows the keys: any bearer reaches it
            raise HTTPException(401, "unknown key")
        app.state.key_authenticator = authenticate
    attacker = {"host": "127.0.0.1", "content-type": "application/json", "content-length": "1000",
                **({"authorization": "Bearer rdb_made_up"} if server == "enterprise" else {})}

    async def run() -> int | None:
        never = asyncio.Event()
        first_chunk = [True]

        async def trickle():  # one chunk, then nothing: the body never ends
            if first_chunk[0]:
                first_chunk[0] = False
                return {"type": "http.request", "body": b'{"uri": "', "more_body": True}
            await never.wait()

        sent = [False]

        async def whole():  # a body that can't be parsed (answered before a ledger is taken), then an open connection
            if not sent[0]:
                sent[0] = True
                return {"type": "http.request", "body": b"{not json", "more_body": False}
            await never.wait()
        slow = asyncio.ensure_future(_answer(app, _scope("POST", "/v1/sources", attacker), trickle))
        await asyncio.sleep(0.2)  # the slow request is admitted and waits for its body
        try:
            return await asyncio.wait_for(_answer(app, _scope("POST", "/v1/sources", {
                "host": "127.0.0.1", "content-type": "application/json", "content-length": "9",
                **({"authorization": "Bearer rdb_other"} if server == "enterprise" else {})}), whole), 3)
        except asyncio.TimeoutError:
            return None
        finally:
            slow.cancel()
    status = asyncio.run(run())
    expected = 401 if server == "key" else 422
    assert status == expected, ("a request waited more than 3 s behind one POST whose body never ends: a client "
                                "holds every gate slot" if status is None else f"answered {status}")


@pytest.mark.parametrize("host", ["attacker.example", "attacker.example:8000"])
def test_a_keyless_server_answers_only_its_own_host_names(monkeypatch, host):
    """FINDING GB-5 (DNS rebinding). With no RECEIPTDB_API_KEY the API is open and the boundary is the loopback
    address (`receipt serve` refuses any other without a key; "Bind to localhost only"). A browser on that machine is
    inside the boundary: a page at attacker.example whose name is re-pointed at 127.0.0.1 calls the API same-origin, no
    CORS involved, and reads every record or erases a subject. Nothing checks the `Host` a request names (the MCP
    transport's own guard is turned off for the mounted /mcp too). A keyless server should answer only for loopback
    names: any other Host is refused before a route runs."""
    from fastapi.testclient import TestClient

    app = _app(monkeypatch, api_key="")
    r = TestClient(app).get("/health", headers={"Host": host})
    assert r.status_code in (400, 403, 421), (f"a keyless server answered {r.status_code} to a request for Host "
                                              f"{host!r}: {r.text[:80]}")


def test_a_keyless_server_still_answers_loopback_names(monkeypatch):
    """Holds: the names a keyless server is for keep working (the fix for GB-5 must keep this)."""
    from fastapi.testclient import TestClient

    app = _app(monkeypatch, api_key="")
    for host in ("127.0.0.1:8000", "localhost:8000", "[::1]:8000", "localhost"):
        assert TestClient(app).get("/health", headers={"Host": host}).status_code == 200, host


def test_a_keyless_server_refuses_a_cross_site_post_with_no_body(monkeypatch):
    """FINDING GB-5, the second way in (no rebinding needed). A route that takes no body is a "simple" request to a
    browser: `fetch("http://127.0.0.1:8000/v1/memory/users/alice/forget", {method: "POST", mode: "no-cors"})` from any
    page is sent without a preflight, and on a keyless server it erases the user; `POST /v1/retention/complete` and
    `POST /v1/memory/users/{id}/delete` are reached the same way. (Routes with a JSON body are safe: FastAPI refuses a
    body without `application/json`, which a page can't send without a preflight.) A keyless server should refuse a
    state-changing request whose `Origin` (or `Sec-Fetch-Site: cross-site`) says another site's page sent it, unless
    RECEIPTDB_CORS_ORIGINS lists that origin. Let through, the request here reaches the route's ledger (a 500: this app has no
    pool)."""
    from fastapi.testclient import TestClient

    app = _app(monkeypatch, api_key="")
    r = TestClient(app, raise_server_exceptions=False).post("/v1/memory/users/alice/forget",
                             headers={"Host": "127.0.0.1:8000", "Origin": "https://attacker.example",
                                      "Sec-Fetch-Site": "cross-site"})
    assert r.status_code == 403, f"a cross-site POST reached the route on a keyless server: {r.status_code} {r.text[:120]}"


def test_every_v1_route_refuses_a_request_with_no_key(monkeypatch):
    """Holds: with an API key set, every route under /v1 (and /mcp when mounted) answers 401 to a request without one,
    whatever its method; the only open routes are /health, /ready, the API's documents and /metrics' own 401."""
    from fastapi.testclient import TestClient

    app = _app(monkeypatch)
    client = TestClient(app)
    open_routes = {"/health", "/ready", "/openapi.json", "/docs", "/redoc", "/docs/oauth2-redirect", "/metrics"}
    checked = 0
    for route in app.router.routes:
        path, methods = getattr(route, "path", None), getattr(route, "methods", None) or ()
        if path is None or path in open_routes or path == "/v1/dsr/transcend":
            continue
        for method in methods - {"HEAD", "OPTIONS"}:
            url = path.replace("{rid}", "x").replace("{hold_id}", "x").replace("{requirement_id}", "x") \
                .replace("{answer_id}", "x").replace("{record_id}", "x").replace("{memory_id}", "x").replace("{user_id}", "x")
            r = client.request(method, url, content=json.dumps({}), headers={"content-type": "application/json"})
            assert r.status_code == 401, f"{method} {path} answered {r.status_code} with no key"
            checked += 1
    assert checked > 60, checked


def test_metrics_answer_401_beside_an_api_key_with_no_token(monkeypatch):
    """Holds: /metrics is closed when the API is authenticated and no metrics token is set, and the API key is not a
    metrics credential."""
    from fastapi.testclient import TestClient

    client = TestClient(_app(monkeypatch))
    assert client.get("/metrics").status_code == 401
    assert client.get("/metrics", headers={"Authorization": f"Bearer {KEY}"}).status_code == 401


def test_wrong_metrics_tokens_are_throttled_as_wrong_keys_are(monkeypatch):
    """FINDING GB-12 (the metrics token is outside the failed-authentication throttle). With
    RECEIPTDB_AUTH_FAILURES_PER_MINUTE=2 an address gets two wrong API keys a minute; `/metrics` compares its own
    token with neither `auth_gate` nor `auth_failed`, so the same address guesses the metrics token without limit, and
    nothing warns of a short one (`key_rules` checks RECEIPTDB_API_KEY's length only). /metrics also bypasses the
    gate. Five wrong tokens from one address: at most two may be compared."""
    from fastapi.testclient import TestClient

    app = _app(monkeypatch, RECEIPTDB_AUTH_FAILURES_PER_MINUTE="2", RECEIPTDB_METRICS_TOKEN="m" * 40)
    client = TestClient(app, client=("203.0.113.7", 50000))
    statuses = [client.get("/metrics", headers={"Authorization": f"Bearer wrong-{i}"}).status_code for i in range(5)]
    assert statuses.count(401) <= 2 and 429 in statuses, f"five wrong metrics tokens from one address: {statuses}"


def test_a_memory_user_whose_id_has_a_slash_can_be_reached_by_the_user_routes(monkeypatch):
    """FINDING GB-13 (a user the forget route can't name). `POST /v1/memory/add` takes `user_id` in its body, any
    text; the routes that act on a user take it in the path (`/v1/memory/users/{user_id}`, `.../forget`,
    `.../delete`), where a segment holds no slash: the server decodes `%2F` before it routes, so `org%2Falice` is two
    segments and the answer is 404. Such a user's memories are written and searched, and can't be listed, deleted or
    forgotten by these routes (the clients' `memory_forget` gets "Not Found", which reads as "nothing to forget");
    only `POST /v1/erase` with `subject: "user:org/alice"` reaches them. With a key set, a matched route answers 401 to
    a request without one and an unmatched path 404."""
    from fastapi.testclient import TestClient

    client = TestClient(_app(monkeypatch))
    assert client.post("/v1/memory/users/alice/forget").status_code == 401  # the route, by an ordinary ID
    r = client.post("/v1/memory/users/org%2Falice/forget")
    assert r.status_code == 401, f"the forget route doesn't match a user ID with a slash: {r.status_code}"
