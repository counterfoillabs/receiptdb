"""The rate limit per caller (roadmap M5-02, ADR-0033, decision 89 (1); section FH's scenarios 4 and 13)."""

import functools
import time
from datetime import datetime, timedelta, timezone

import psycopg
import pytest
from fastapi.testclient import TestClient

from receiptdb import ratelimit
from receiptdb.server import create_app
from tests.helpers import DSN, wait_for

SCHEMA = "receipt_test_rate_limit"


@pytest.fixture(autouse=True, scope="module")
def _postgres():
    try:
        psycopg.connect(DSN, connect_timeout=5).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")

KEY, OLD = "k" * 40, "o" * 40


@pytest.fixture(autouse=True)
def _buckets_clock_stopped(monkeypatch):
    """The servers' buckets on a clock that stands still, so no token refills between a test's requests: at one a
    second, a request that stalls a second on a CI runner (997 ms on PR #100's run of 2026-10-31, 1134 ms on a
    Dependabot branch's that day) refilled one, and an expected 429 came back 200. The refill and the Retry-After's
    arithmetic are tests/test_ratelimit.py's, on a fake clock; a bucket given its own clock (denials') keeps it."""
    now = time.monotonic()
    monkeypatch.setattr(ratelimit, "KeyedBuckets", functools.partial(ratelimit.KeyedBuckets, clock=lambda: now))


def app(monkeypatch, rate="1", burst="2", api_key=KEY, **env):
    monkeypatch.setenv("RECEIPTDB_RATE_LIMIT", rate)
    if burst is None:
        monkeypatch.delenv("RECEIPTDB_RATE_BURST", raising=False)
    else:
        monkeypatch.setenv("RECEIPTDB_RATE_BURST", burst)
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    return create_app(schema=SCHEMA, api_key=api_key)


def get(c, key=KEY):
    return c.get("/v1/holds", headers={"Authorization": f"Bearer {key}"} if key else {})


def test_over_the_burst_a_caller_gets_429_with_retry_after(monkeypatch):
    with TestClient(app(monkeypatch)) as c:
        assert [get(c).status_code for _ in range(2)] == [200, 200]
        r = get(c)
        assert r.status_code == 429 and int(r.headers["Retry-After"]) >= 1 and "1 requests a second" in r.json()["detail"]
        assert c.get("/health").status_code == 200 and c.get("/ready").status_code in (200, 503)  # probes: no limit
        assert 'receiptdb_rate_limited_total{caller_kind="api-key",tenant="default"}' in c.get("/metrics").text


def test_a_429_writes_no_event(monkeypatch):
    from receiptdb import Ledger
    with TestClient(app(monkeypatch, rate="0.001", burst="1")) as c:
        led = Ledger.connect(schema=SCHEMA)
        try:
            before = led.conn.execute("SELECT count(*) AS n FROM events").fetchone()["n"]
            assert get(c).status_code == 200 and get(c).status_code == 429 and get(c).status_code == 429
            assert led.conn.execute("SELECT count(*) AS n FROM events").fetchone()["n"] == before
        finally:
            led.close()


def test_the_previous_key_shares_the_keys_bucket(monkeypatch):
    until = (datetime.now(timezone.utc) + timedelta(hours=1)).isoformat()
    with TestClient(app(monkeypatch, RECEIPTDB_API_KEY_PREVIOUS=OLD, RECEIPTDB_API_KEY_PREVIOUS_UNTIL=until)) as c:
        assert get(c, KEY).status_code == 200 and get(c, OLD).status_code == 200
        assert get(c, OLD).status_code == 429 and get(c, KEY).status_code == 429  # one caller, two forms


def test_off_at_zero(monkeypatch):
    with TestClient(app(monkeypatch, rate="0")) as c:
        assert {get(c).status_code for _ in range(50)} == {200}


def test_the_burst_defaults_to_twice_the_rate(monkeypatch):
    with TestClient(app(monkeypatch, rate="2", burst=None)) as c:
        assert [get(c).status_code for _ in range(5)].count(200) == 4


def test_an_unauthenticated_server_limits_its_one_caller(monkeypatch):
    with TestClient(app(monkeypatch, api_key="")) as c:
        assert [get(c, key=None).status_code for _ in range(3)] == [200, 200, 429]


def test_two_apps_share_no_bucket(monkeypatch):
    """Scenario 13: the buckets live on the app, not in the module (a second app in one process starts full)."""
    with TestClient(app(monkeypatch)) as one, TestClient(app(monkeypatch)) as two:
        assert [get(one).status_code for _ in range(3)][-1] == 429
        assert get(two).status_code == 200


def test_a_wrong_key_is_401_not_charged(monkeypatch):
    """Only a verified identity is charged: wrong keys don't empty the key's bucket."""
    with TestClient(app(monkeypatch)) as c:
        assert {get(c, "wrong").status_code for _ in range(5)} == {401}
        assert get(c).status_code == 200


def test_the_failed_authentication_throttle_is_off_by_default(monkeypatch):
    monkeypatch.delenv("RECEIPTDB_AUTH_FAILURES_PER_MINUTE", raising=False)
    with TestClient(app(monkeypatch, rate="0")) as c:
        assert {get(c, "wrong").status_code for _ in range(40)} == {401}
        assert get(c).status_code == 200


def test_when_on_an_address_out_of_failures_gets_429_whatever_it_sends(monkeypatch):
    """Scenario 8, the hard form (decision 89 (2)): after the failures a minute allows, the address gets 429 before its
    key is compared, the right key included, until a token refills; each 401 counted, none recorded twice."""
    with TestClient(app(monkeypatch, rate="0", RECEIPTDB_AUTH_FAILURES_PER_MINUTE="3")) as c:
        assert [get(c, "wrong").status_code for _ in range(3)] == [401, 401, 401]
        r = get(c)  # the right key, from the same address
        assert r.status_code == 429 and 1 <= int(r.headers["Retry-After"]) <= 20
        assert get(c, "wrong").status_code == 429


def held_comparisons(monkeypatch, a, keys: list[str], admitted: int, right: bool):
    """`keys` sent at once from one address, the comparison held open until `admitted` requests are inside it
    together and every request has reached the throttle: the keys compared and the statuses answered."""
    import threading

    from receiptdb import server
    compared, arrived, go = [], threading.Semaphore(0), threading.Event()
    at_the_gate, enter = [], ratelimit.FailureThrottle.enter

    def counted(self, key: str) -> float:
        at_the_gate.append(key)
        return enter(self, key)
    monkeypatch.setattr(ratelimit.FailureThrottle, "enter", counted)

    def held(given: str, expected: str) -> bool:
        compared.append(given)
        arrived.release()
        go.wait(10)
        return right and given == expected
    monkeypatch.setattr(server, "_same_secret", held)
    statuses: list[int] = []

    def one(key: str) -> None:
        statuses.append(TestClient(a).get("/v1/holds", headers={"Authorization": f"Bearer {key}"}).status_code)
    threads = [threading.Thread(target=one, args=(key,), daemon=True) for key in keys]
    for t in threads:
        t.start()
    for _ in range(admitted):  # those the throttle admits reach the comparison and wait there
        assert arrived.acquire(timeout=10)
    wait_for(lambda: len(at_the_gate) == len(keys), "every request at the throttle while the comparisons are held")
    go.set()
    for t in threads:
        t.join(10)
    return compared, statuses


def test_concurrent_wrong_keys_are_compared_no_more_often_than_the_throttle_allows(monkeypatch):
    """GA-7: the gate takes the address's token before the comparison, in one step, so six wrong keys sent together
    from one address are compared twice at two a minute: the other four wait for those two, find the tokens spent and
    are refused 429 uncompared (a gate that only read the bucket let all six through)."""
    a = app(monkeypatch, rate="0", RECEIPTDB_AUTH_FAILURES_PER_MINUTE="2")
    compared, statuses = held_comparisons(monkeypatch, a, [f"wrong-{i}" for i in range(6)], admitted=2, right=False)
    assert len(compared) == 2 and sorted(statuses) == [401, 401, 429, 429, 429, 429], (compared, statuses)


def test_concurrent_right_keys_are_never_refused_for_each_other(monkeypatch):
    """GA-7's fix took the token first and refused whoever found none: six requests with the right key sent together
    from one address (a service's workers behind one NAT, every client behind an ingress) were four 429s at two a
    minute, with no failure anywhere. A request that finds the tokens held by comparisons still under way waits for
    them: all six are answered, and the address still has both its failures."""
    a = app(monkeypatch, rate="0", RECEIPTDB_AUTH_FAILURES_PER_MINUTE="2")
    with TestClient(a) as c:  # the lifespan's pool, for the route the right key reaches
        compared, statuses = held_comparisons(monkeypatch, a, [KEY] * 6, admitted=2, right=True)
        assert len(compared) == 6 and statuses == [200] * 6, (compared, statuses)
        assert [get(c, "wrong").status_code for _ in range(3)] == [401, 401, 429]  # the comparison no longer held


def test_an_authenticated_request_costs_the_throttle_nothing(monkeypatch):
    """GA-7: the gate's token goes back when the key verifies, so any number of right keys leave an address its
    failures: at two a minute, five requests with the right key, then two wrong ones answered 401, then 429."""
    with TestClient(app(monkeypatch, rate="0", RECEIPTDB_AUTH_FAILURES_PER_MINUTE="2")) as c:
        assert [get(c).status_code for _ in range(5)] == [200] * 5
        assert [get(c, "wrong").status_code for _ in range(3)] == [401, 401, 429]


def test_the_throttle_keys_on_the_forwarded_address_only_from_a_trusted_proxy(monkeypatch):
    """Scenario 8 through a real uvicorn: with --forwarded-allow-ips the client named in X-Forwarded-For has its own
    bucket; without it, every client shares the peer's (what FH-1 found behind the chart's ingress)."""
    import socket
    import threading

    import httpx
    import uvicorn

    def serve(forwarded):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        kw = {"forwarded_allow_ips": forwarded} if forwarded else {"forwarded_allow_ips": "203.0.113.250"}
        server = uvicorn.Server(uvicorn.Config(app(monkeypatch, rate="0", RECEIPTDB_AUTH_FAILURES_PER_MINUTE="2"),
                                               host="127.0.0.1", port=port, log_level="warning", **kw))
        threading.Thread(target=server.run, daemon=True).start()
        wait_for(lambda: server.started, "the server to start")
        return server, f"http://127.0.0.1:{port}"

    def failures(base, client_ip):
        return [httpx.get(f"{base}/v1/holds", headers={"Authorization": "Bearer wrong",
                                                       "X-Forwarded-For": client_ip(i) if callable(client_ip) else client_ip
                                                       }).status_code for i in range(3)]
    trusted, base = serve("127.0.0.1")
    try:
        assert failures(base, "198.51.100.1") == [401, 401, 429]
        assert failures(base, "198.51.100.2") == [401, 401, 429]  # another client: its own bucket
        # FJ-1: behind a proxy that appends to the header the client sent, the client's own entry is the leftmost; with
        # the proxy named, the address is the entry the proxy added, whatever the client wrote before it
        assert failures(base, lambda i: f"203.0.113.{i}, 198.51.100.3") == [401, 401, 429]
        assert failures(base, lambda i: f"forged-{i}, 198.51.100.4") == [401, 401, 429]
    finally:
        trusted.should_exit = True
    # FK-1, what the docs warn of: a trusted *network* that holds the client too (a pod network) skips the client's
    # real entry, 127.0.0.2 here, and believes the forged one before it: a fresh forgery per attempt is never throttled
    shared, base = serve("127.0.0.0/8")
    try:
        assert failures(base, lambda i: f"203.0.113.{i}, 127.0.0.2") == [401, 401, 401]
    finally:
        shared.should_exit = True
    untrusted, base = serve(None)  # the proxy (here, loopback) isn't trusted: the header is ignored
    try:
        assert failures(base, "198.51.100.1") == [401, 401, 429]
        assert failures(base, "198.51.100.2") == [429, 429, 429]  # one shared bucket: the lockout the default avoids
    finally:
        untrusted.should_exit = True


def test_config_check_warns_when_the_throttle_trusts_no_proxy():
    from receiptdb import config
    env = {"RECEIPTDB_API_KEY": KEY, "RECEIPTDB_METRICS_TOKEN": "m" * 40, "RECEIPTDB_AUTH_FAILURES_PER_MINUTE": "30"}
    assert any("RECEIPTDB_FORWARDED_ALLOW_IPS is not set" in w for w in config.check(env, enterprise=False).warnings)
    env["RECEIPTDB_FORWARDED_ALLOW_IPS"] = "10.0.0.0/8"
    assert not any("FORWARDED_ALLOW_IPS" in w for w in config.check(env, enterprise=False).warnings)


def test_a_request_without_a_client_address_is_never_throttled(monkeypatch):
    """FJ-6: no address, nothing to throttle: such requests don't share one bucket that one failure empties for all."""
    import asyncio

    import httpx

    async def without_a_client(a):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=a, client=None), base_url="http://in-process") as h:
            return [(await h.get("/v1/holds", headers={"Authorization": f"Bearer {key}"})).status_code
                    for key in ("wrong", KEY, KEY, "wrong", "wrong", KEY)]
    with TestClient(app(monkeypatch, rate="0", RECEIPTDB_AUTH_FAILURES_PER_MINUTE="1")) as c:  # the lifespan's pool
        assert asyncio.run(without_a_client(c.app)) == [401, 200, 200, 401, 401, 200]
        assert [get(c, "wrong").status_code, get(c).status_code] == [401, 429]  # one with an address still is


def test_a_429_takes_no_connection_and_frees_its_gate_slot(monkeypatch):
    """Scenario 5 (FJ-5): with the pool's one connection held, a caller over its limit is answered 429 at once, three
    times: each took no connection (it would wait the pool's timeout and answer 503) and gave back its slot in the
    gate (of one, so the next would queue behind it and answer 503)."""
    with TestClient(app(monkeypatch, rate="0.001", burst="1", RECEIPTDB_POOL_SIZE="1",
                        RECEIPTDB_POOL_TIMEOUT="3")) as c:
        assert get(c).status_code == 200
        with c.app.state.pool.connection():
            started = time.monotonic()
            assert [get(c).status_code for _ in range(3)] == [429, 429, 429]
            assert time.monotonic() - started < 2.0
        assert c.get("/health").status_code == 200


def test_mcp_answers_a_429_as_a_429_with_retry_after(monkeypatch):
    """FJ-2: /mcp's refusals carry their own status's label and headers, the rate limit's and the throttle's both."""
    with TestClient(app(monkeypatch, RECEIPTDB_EMBED_MODEL="hash", RECEIPTDB_MCP="on", burst="1")) as c:
        def mcp(key):
            return c.post("/mcp", headers={"Authorization": f"Bearer {key}", "Accept": "application/json, text/event-stream"},
                          json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
        assert mcp(KEY).status_code == 200
        r = mcp(KEY)
        assert r.status_code == 429 and r.json()["error"] == "TooManyRequests" and int(r.headers["Retry-After"]) >= 1
    with TestClient(app(monkeypatch, rate="0", RECEIPTDB_EMBED_MODEL="hash", RECEIPTDB_MCP="on",
                        RECEIPTDB_AUTH_FAILURES_PER_MINUTE="2")) as c:
        codes = [c.post("/mcp", headers={"Authorization": "Bearer wrong"}, json={}) for _ in range(3)]
        assert [r.status_code for r in codes] == [401, 401, 429]  # scenario 8: /mcp's 401s charged to the address
        assert codes[0].json()["error"] == "Unauthorized"
        assert codes[2].json()["error"] == "TooManyRequests" and int(codes[2].headers["Retry-After"]) >= 1


def test_config_check_says_an_unparseable_end_once_and_warns_of_a_burst_without_a_rate():
    """FJ-4 (i)."""
    from receiptdb import config
    env = {"RECEIPTDB_API_KEY": KEY, "RECEIPTDB_METRICS_TOKEN": "m" * 40, "RECEIPTDB_API_KEY_PREVIOUS": OLD,
           "RECEIPTDB_API_KEY_PREVIOUS_UNTIL": "next tuesday"}
    errors = config.check(env, enterprise=False).errors
    assert len([e for e in errors if "UNTIL" in e]) == 1
    env = {"RECEIPTDB_API_KEY": KEY, "RECEIPTDB_METRICS_TOKEN": "m" * 40, "RECEIPTDB_RATE_BURST": "10"}
    assert any("RECEIPTDB_RATE_BURST is set without RECEIPTDB_RATE_LIMIT" in w
               for w in config.check(env, enterprise=False).warnings)
    env["RECEIPTDB_RATE_LIMIT"] = "5"
    assert not any("RATE_BURST" in w for w in config.check(env, enterprise=False).warnings)
