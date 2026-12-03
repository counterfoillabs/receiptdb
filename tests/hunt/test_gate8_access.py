"""The RC1 gate hunt (2026-11-30, Fable), the access area: the routes, limits and identities added since the 0.7 gate
re-run (`311c8fc`): the rate limit and the failed-authentication throttle (M5-02, ADR-0033), the API key's previous
form, the typed responses, the pooled search's defaults (M6-34). RECEIPTDB_HUNT=1. A probe that passes holds; one that
fails is a finding. None of these opens a database connection: the apps are built without their lifespan (no pool), and
only requests that end at authentication are sent."""

import functools
import threading
import time

import pytest

from receiptdb import ratelimit

KEY = "k" * 40
UNREACHABLE = "postgresql://nobody@127.0.0.1:1/none"


def _app(monkeypatch, **env):
    from receiptdb.server import create_app
    for name in ("RECEIPTDB_RATE_LIMIT", "RECEIPTDB_RATE_BURST", "RECEIPTDB_AUTH_FAILURES_PER_MINUTE",
                 "RECEIPTDB_API_KEY_PREVIOUS", "RECEIPTDB_API_KEY_PREVIOUS_UNTIL"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return create_app(dsn=UNREACHABLE, schema="receipt_hunt_gate8_access", api_key=KEY)


@pytest.fixture
def stopped_clock(monkeypatch):
    """The servers' buckets on a clock that stands still (as tests/test_rate_limit.py's): nothing refills in a test."""
    now = time.monotonic()
    monkeypatch.setattr(ratelimit, "KeyedBuckets", functools.partial(ratelimit.KeyedBuckets, clock=lambda: now))


def test_concurrent_wrong_keys_are_compared_no_more_often_than_the_throttle_allows(monkeypatch, stopped_clock):
    """FINDING (the throttle's check and its charge are two steps). RECEIPTDB_AUTH_FAILURES_PER_MINUTE=2: an address
    gets two failed authentications, then 429 "before its credentials are compared" (docs/ops/security.md, "Rate
    limits"). `auth_gate` only reads the bucket (`KeyedBuckets.waiting`) and the token is spent after the comparison
    failed (`auth_failed`), so every request that passes the gate before the first failure lands is compared: a scanner
    sending N wrong keys at once gets N comparisons per refilled token, not one. Here six requests are held inside the
    comparison together; with the limit at two, at most two may reach it."""
    from fastapi.testclient import TestClient

    from receiptdb import server

    app = _app(monkeypatch, RECEIPTDB_AUTH_FAILURES_PER_MINUTE="2")
    compared, arrived, go = [], threading.Semaphore(0), threading.Event()

    def held(given: str, expected: str) -> bool:  # the comparison, held open so the requests overlap
        compared.append(given)
        arrived.release()
        go.wait(10)
        return False
    monkeypatch.setattr(server, "_same_secret", held)
    statuses: list[int] = []

    def one(i: int) -> None:
        r = TestClient(app).get("/v1/holds", headers={"Authorization": f"Bearer wrong-{i}"})  # no lifespan: no pool
        statuses.append(r.status_code)
    threads = [threading.Thread(target=one, args=(i,), daemon=True) for i in range(6)]
    for t in threads:
        t.start()
    deadline = time.monotonic() + 5
    got = 0
    while got < 6 and time.monotonic() < deadline:  # every request the gate lets through reaches the comparison
        got += arrived.acquire(timeout=0.2)
    go.set()
    for t in threads:
        t.join(10)
    assert len(compared) <= 2, (f"{len(compared)} wrong keys were compared from one address in one burst with the "
                                f"throttle at 2 a minute (statuses {sorted(statuses)})")


def test_one_at_a_time_the_throttle_holds(monkeypatch, stopped_clock):
    """Holds: the same limit, the requests one after another: two 401s, then 429 whatever is sent, the right key too."""
    from fastapi.testclient import TestClient
    c = TestClient(_app(monkeypatch, RECEIPTDB_AUTH_FAILURES_PER_MINUTE="2"))

    def get(key):
        return c.get("/v1/holds", headers={"Authorization": f"Bearer {key}"}).status_code
    assert [get("wrong"), get("wrong"), get("wrong"), get(KEY)] == [401, 401, 429, 429]


@pytest.mark.parametrize("host, key", [
    ("203.0.113.9", "203.0.113.9"), ("::ffff:203.0.113.9", "203.0.113.9"), ("::ffff:203.0.113.9%1", "203.0.113.9"),
    ("2001:db8:1:2:3:4:5:6", "2001:db8:1:2::/64"), ("fe80::1%eth0", "fe80::/64"), ("fe80::1%25eth0", "fe80::/64"),
    ("[::1]", "invalid"), ("203.0.113.9:4000", "invalid"), ("forged-7", "invalid"), ("", "invalid"),
    ("group:id:x", "invalid"), ("203.0.113.9\x00", "invalid"), ("２０３.0.113.9", "invalid"),
])
def test_an_address_never_chooses_its_own_bucket_nor_fails_the_request(host, key):
    """Holds: whatever a forwarded header says the client is, the throttle's key is an address (IPv6 by its /64, a
    scope ID dropped, an IPv4-mapped address as its IPv4) or the one bucket `invalid`; `address_key` never raises (it
    runs before authentication, where an error would be a 500 for a header's text)."""
    assert ratelimit.address_key(host) == key


def test_a_burst_of_threads_spends_exactly_the_buckets_tokens():
    """Holds: `take` checks and spends under one lock, so the per-caller rate limit has no such window: 64 threads on
    a bucket of 5 get 5."""
    buckets = ratelimit.KeyedBuckets(rate=1.0, burst=5, clock=lambda: 0.0)
    start, admitted = threading.Barrier(64), []

    def one():
        start.wait(5)
        if buckets.take("api-key") == 0.0:
            admitted.append(1)
    threads = [threading.Thread(target=one) for _ in range(64)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(5)
    assert len(admitted) == 5


def test_the_previous_key_is_refused_from_its_end_and_never_alone():
    """Holds: the key being rotated out is accepted only before its end, only beside the current key, never equal to
    it, and its window is at most seven days at start (`apikeys.key_rules`, `PreviousKey.accepts`)."""
    from datetime import datetime, timedelta, timezone

    from receiptdb.apikeys import PreviousKey, key_rules
    now = datetime(2026, 12, 1, tzinfo=timezone.utc)
    old = "o" * 40
    window = PreviousKey(old, now + timedelta(hours=1), log=None, clock=lambda: now)
    assert window.accepts()
    window.clock = lambda: now + timedelta(hours=1)
    assert not window.accepts()  # at its end, not after it
    assert not PreviousKey(old, None, log=None).accepts() and not PreviousKey(None, now, log=None).accepts()
    rules = lambda **v: key_rules({"RECEIPTDB_API_KEY": KEY, **v}, now)[0]  # noqa: E731
    assert rules(RECEIPTDB_API_KEY_PREVIOUS=old, RECEIPTDB_API_KEY_PREVIOUS_UNTIL=now + timedelta(days=8))
    assert rules(RECEIPTDB_API_KEY_PREVIOUS=old)  # no end: refused
    same = KEY  # the previous key equal to the current one
    assert rules(RECEIPTDB_API_KEY_PREVIOUS=same,
                 RECEIPTDB_API_KEY_PREVIOUS_UNTIL=now + timedelta(days=1))
    assert key_rules(dict(RECEIPTDB_API_KEY=None, RECEIPTDB_API_KEY_PREVIOUS=old,
                          RECEIPTDB_API_KEY_PREVIOUS_UNTIL=now + timedelta(days=1)), now)[0]
    assert not rules(RECEIPTDB_API_KEY_PREVIOUS=old, RECEIPTDB_API_KEY_PREVIOUS_UNTIL=now + timedelta(days=7))


def test_every_v1_route_needs_the_key_and_metrics_its_token(monkeypatch, stopped_clock):
    """Holds: with an API key set, every `/v1` route, `/mcp` when mounted and `/metrics` answer 401 without a
    credential (no route added since `311c8fc` is open: `/v1/support-bundle`, `/v1/whoami`, the dead letters); only
    `/health`, `/ready`, the API docs (open in Community unless RECEIPTDB_API_DOCS=off) answer without one."""
    from fastapi.testclient import TestClient
    monkeypatch.delenv("RECEIPTDB_METRICS_TOKEN", raising=False)
    monkeypatch.delenv("RECEIPTDB_METRICS_PUBLIC", raising=False)
    monkeypatch.delenv("RECEIPTDB_API_DOCS", raising=False)
    app = _app(monkeypatch)
    c = TestClient(app)
    opened = []
    for route in app.routes:
        path, methods = getattr(route, "path", ""), getattr(route, "methods", None) or set()
        if not (path.startswith("/v1") or path in ("/metrics", "/mcp")):
            continue
        for method in sorted(methods - {"HEAD", "OPTIONS"}):
            url = path.replace("{rid}", "0" * 64).replace("{", "").replace("}", "")
            if c.request(method, url).status_code != 401:
                opened.append((method, path))
    assert not opened, opened


def test_a_support_bundle_is_refused_on_a_server_without_a_credential(monkeypatch):
    """Holds: `GET /v1/support-bundle` on an unauthenticated server (loopback) is a 403 before anything is read: the
    bundle names every tenant and the deployment's settings."""
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    for name in ("RECEIPTDB_API_KEY", "RECEIPTDB_RATE_LIMIT", "RECEIPTDB_AUTH_FAILURES_PER_MINUTE"):
        monkeypatch.delenv(name, raising=False)
    c = TestClient(create_app(dsn=UNREACHABLE, schema="receipt_hunt_gate8_access", api_key=""))
    assert c.get("/v1/support-bundle").status_code == 403
