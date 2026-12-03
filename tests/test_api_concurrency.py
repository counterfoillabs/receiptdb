"""One API server process under more concurrent requests than it has threads and connections (issue hunt H-019).

Every request takes a database connection in the synchronous `ledger` dependency (server.py, a
generator dependency around `pool.connection()`, pool size RECEIPTDB_POOL_SIZE = 10, timeout
RECEIPTDB_POOL_TIMEOUT = 10 s), and both the dependency and the synchronous route run in Starlette's
thread pool (40 threads). With more than 40 + 10 requests in flight, all 40 threads block waiting
for a connection, while the 10 requests holding connections wait for a thread to run their handler
or give the connection back. Nothing moves until the pool times out: 10 s stalls and 503s.

Measured locally (bench/api_load.py, 1 process, 5k chunks): 48 clients 664 searches/s, p95 81 ms;
52 clients 32 searches/s, p95 10.0 s, 14 errors in 8 s; with RECEIPTDB_POOL_SIZE=50, 64 clients
797 searches/s, p95 94 ms, no errors. `ConcurrencyGate` admits only as many requests as there are
connections; the rest wait in the event loop without a thread."""

import os
import statistics
import subprocess
import sys
import threading
import time

import httpx
import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger
from tests import isolation

SCHEMA = "receipt_test_api_concurrency"
PORT = 8657
EMB = HashEmbedder()
CONCURRENT = 64


@pytest.fixture
def server():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    src = led.put_source("corpus", "doc://corpus", {"trust": "verified", "license": "internal"})
    led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"item {i}", "inputs": [src], "transform": "t@1"}
                                    for i in range(500)]), EMB)
    led.close()
    env = {**os.environ, "RECEIPTDB_SCHEMA": isolation.scoped(SCHEMA), "RECEIPTDB_API_KEY": "k", "RECEIPTDB_METRICS": "off"}
    env.pop("RECEIPTDB_POOL_SIZE", None)  # the default
    proc = subprocess.Popen([sys.executable, "-m", "uvicorn", "--factory", "receiptdb.server:create_app",
                             "--port", str(PORT), "--workers", "1", "--log-level", "warning"], env=env,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(100):
        try:
            if httpx.get(f"http://127.0.0.1:{PORT}/health").status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.2)
    yield f"http://127.0.0.1:{PORT}"
    proc.terminate()
    proc.wait(10)


def test_one_process_serves_64_concurrent_searches_without_stalling(server):
    """H-019."""
    body = {"vector": EMB.embed("item"), "model": EMB.model, "k": 5}
    start = threading.Barrier(CONCURRENT)
    results = []
    lock = threading.Lock()

    def one():
        with httpx.Client(base_url=server, headers={"Authorization": "Bearer k"}, timeout=30) as c:
            start.wait()
            t = time.perf_counter()
            r = c.post("/v1/search", json=body)
            with lock:
                results.append((r.status_code, time.perf_counter() - t))
    for _ in range(3):  # a few waves, as a busy app would send
        results.clear()
        ts = [threading.Thread(target=one) for _ in range(CONCURRENT)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        failed = [s for s, _ in results if s != 200]
        slowest = max(d for _, d in results)
        assert not failed and slowest < 3, (
            f"{len(failed)} of {CONCURRENT} failed ({sorted(set(failed))}); slowest {slowest:.1f} s, "
            f"median {statistics.median(d for _, d in results):.2f} s")


def _gate_probe(path: str, root_path: str = "") -> int:
    """Hold the gate's only slot with a request that never finishes, then send `path`: the status it
    gets back within a second (0 if it's still queued)."""
    import asyncio

    from receiptdb.server import ConcurrencyGate

    release = asyncio.Event()

    async def app(scope, receive, send):
        if scope["path"].endswith("/v1/search"):
            await release.wait()
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b""})

    async def call(gate, p):
        sent = []

        async def receive():  # a connected client that has nothing more to say
            await asyncio.Event().wait()

        async def send(message):
            sent.append(message)
        await gate({"type": "http", "path": root_path + p, "root_path": root_path}, receive, send)
        return sent[0]["status"]

    async def main():
        gate = ConcurrencyGate(app, limit=1, timeout=5)
        holder = asyncio.create_task(call(gate, "/v1/search"))
        await asyncio.sleep(0.05)
        try:
            return await asyncio.wait_for(call(gate, path), 1)
        except TimeoutError:
            return 0
        finally:
            release.set()
            await holder
    return asyncio.run(main())


def test_probes_bypass_a_full_gate():
    """FB2-6: /ready used to queue behind requests, so a readiness probe failed under load while the
    database was fine, and Kubernetes took busy replicas out."""
    assert _gate_probe("/ready") == 200
    assert _gate_probe("/health") == 200
    assert _gate_probe("/v1/status") == 0  # everything else still waits its turn


def test_probe_exemptions_honour_root_path():
    """FB2-5: under `uvicorn --root-path /api`, scope["path"] is /api/health."""
    assert _gate_probe("/health", root_path="/api") == 200
    assert _gate_probe("/ready", root_path="/api") == 200
    assert _gate_probe("/v1/status", root_path="/api") == 0


# ------------------------------------------------- gate refinements (M1-25: FB2-7, FB2-8, FB2-9)

def _gate_harness(limit=1, timeout=5):
    """A gate over an app that blocks on /v1/search until released, recording what the app received."""
    import asyncio

    from receiptdb.server import ConcurrencyGate

    release = asyncio.Event()
    served: list[dict] = []
    outcomes: list[str] = []

    async def app(scope, receive, send):
        served.append({"path": scope["path"], "body": await receive()})
        if scope["path"] == "/v1/search":
            await release.wait()
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b""})

    gate = ConcurrencyGate(app, limit=limit, timeout=timeout, observe=outcomes.append)
    return gate, release, served, outcomes


async def _call(gate, path, receive=None):
    sent = []

    async def default_receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    async def send(message):
        sent.append(message)
    await gate({"type": "http", "path": path, "root_path": ""}, receive or default_receive, send)
    return sent[0]["status"] if sent else None


def test_a_waiting_request_whose_client_disconnected_is_dropped():
    """FB2-7: abandoned requests used to be served in full once a slot came free, which amplifies retry storms."""
    import asyncio

    async def main():
        gate, release, served, outcomes = _gate_harness()
        holder = asyncio.create_task(_call(gate, "/v1/search"))
        await asyncio.sleep(0.05)

        async def gone():
            await asyncio.sleep(0.05)
            return {"type": "http.disconnect"}

        assert await _call(gate, "/v1/records/x", receive=gone) == 499       # to no one: a layer outside counts it
        release.set()
        assert await holder == 200
        assert [s["path"] for s in served] == ["/v1/search"]                   # the dropped request never ran
        assert outcomes == ["admitted", "queued", "dropped"]
        assert await _call(gate, "/v1/status") == 200                         # the slot is free again
    asyncio.run(main())


def test_a_body_that_arrives_while_waiting_reaches_the_app():
    import asyncio

    async def main():
        gate, release, served, outcomes = _gate_harness()
        holder = asyncio.create_task(_call(gate, "/v1/search"))
        await asyncio.sleep(0.05)
        chunks = [{"type": "http.request", "body": b'{"x":1}', "more_body": False}]

        async def early_body():
            if chunks:
                return chunks.pop(0)
            await asyncio.sleep(10)                                            # then silence (no disconnect)
            return {"type": "http.disconnect"}

        waiter = asyncio.create_task(_call(gate, "/v1/records", receive=early_body))
        await asyncio.sleep(0.1)
        release.set()
        assert await holder == 200 and await waiter == 200
        assert served[1]["body"]["body"] == b'{"x":1}'                          # replayed to the app, not lost
        assert outcomes == ["admitted", "queued", "admitted"]
    asyncio.run(main())


def test_a_read_in_flight_when_the_slot_comes_is_handed_to_the_app():
    """The gate reads from the connection while a request queues. When the slot comes while such a read is
    in flight, that read must deliver its message to the app rather than be cancelled: a cancelled receive
    can drop the message it had just taken, and the app then waits forever for a body that already arrived
    (the audit reproductions' tenant test hung this way on 2026-09-30)."""
    import asyncio

    async def main():
        gate, release, served, outcomes = _gate_harness()
        holder = asyncio.create_task(_call(gate, "/v1/search"))
        await asyncio.sleep(0.05)
        body = asyncio.get_running_loop().create_future()
        calls = 0

        async def slow_body():  # one message, delivered once: a second call means the first read was thrown away
            nonlocal calls
            calls += 1
            assert calls == 1, "the body was asked for twice"
            return await body

        waiter = asyncio.create_task(_call(gate, "/v1/records", receive=slow_body))
        await asyncio.sleep(0.05)
        release.set()                                                          # the slot comes mid-read
        await asyncio.sleep(0.05)
        body.set_result({"type": "http.request", "body": b'{"x":1}', "more_body": False})
        assert await holder == 200 and await waiter == 200
        assert served[1]["body"]["body"] == b'{"x":1}'
        assert calls == 1
        assert outcomes == ["admitted", "queued", "admitted"]
    asyncio.run(main())


def test_shed_and_queued_requests_are_counted():
    """FB2-8: the gate's 503s used to be counted only as `route="unmatched"` requests."""
    import asyncio

    async def main():
        gate, release, served, outcomes = _gate_harness(timeout=0.2)
        holder = asyncio.create_task(_call(gate, "/v1/search"))
        await asyncio.sleep(0.05)
        assert await _call(gate, "/v1/status") == 503
        release.set()
        assert await holder == 200
        assert outcomes == ["admitted", "queued", "shed"]
        assert await _call(gate, "/v1/status") == 200
    asyncio.run(main())


def test_a_tenant_takes_at_most_its_share_of_the_gate(monkeypatch):
    """FB2-9: requests blocked on one tenant's locks used to be able to take every slot."""
    from types import SimpleNamespace

    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    try:
        Ledger.connect(schema="receipt_test_tenant_share").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.setenv("RECEIPTDB_TENANT_SHARE", "1")
    app = create_app(schema="receipt_test_tenant_share", api_key="master")
    keys = {"acme": SimpleNamespace(id="k1", tenant="acme", schema=isolation.scoped("receipt_test_tenant_share"),
                                    scopes=frozenset({"read"})),
            "globex": SimpleNamespace(id="k2", tenant="globex", schema=isolation.scoped("receipt_test_tenant_share"),
                                      scopes=frozenset({"read"}))}
    app.state.key_authenticator = lambda request, authorization: keys[(authorization or "").removeprefix("Bearer ")]
    with TestClient(app) as c:
        assert c.get("/v1/status", headers={"Authorization": "Bearer acme"}).status_code == 200
        assert app.state.tenant_share.enter("acme")                             # acme's one slot is now taken (a blocked request)
        r = c.get("/v1/status", headers={"Authorization": "Bearer acme"})
        assert r.status_code == 503 and r.headers["retry-after"] == "1" and "tenant" in r.json()["detail"]
        assert c.get("/v1/status", headers={"Authorization": "Bearer globex"}).status_code == 200   # others unaffected
        assert c.get("/v1/status", headers={"Authorization": "Bearer master"}).status_code == 200   # so is the default schema
        app.state.tenant_share.leave("acme")
        assert c.get("/v1/status", headers={"Authorization": "Bearer acme"}).status_code == 200


def _app_without_pool(monkeypatch, api_key="k" * 40, **env):
    """The whole app with no lifespan (no pool): requests that end before a ledger is taken."""
    from receiptdb.server import create_app
    for name in ("RECEIPTDB_API_KEY", "RECEIPTDB_AUTH_FAILURES_PER_MINUTE", "RECEIPTDB_RATE_LIMIT",
                 "RECEIPTDB_BODY_TIMEOUT", "RECEIPTDB_BODY_BUFFERS", "RECEIPTDB_BODY_BUFFER_BYTES",
                 "RECEIPTDB_EMBED_MODEL", "RECEIPTDB_MEMORY_MODEL"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return create_app(dsn="postgresql://nobody@127.0.0.1:1/none", schema="receipt_test_gate_auth", api_key=api_key)


def _scope(method, path, headers):
    return {"type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": method, "scheme": "http",
            "path": path, "raw_path": path.encode(), "query_string": b"", "root_path": "",
            "headers": [(k.lower().encode(), v.encode()) for k, v in headers.items()],
            "client": ("203.0.113.9", 40000), "server": ("127.0.0.1", 8000), "state": {}}


async def _status(app, scope, receive):
    got = []

    async def send(message):
        if message["type"] == "http.response.start":
            got.append(message["status"])
    await app(scope, receive, send)
    return got[0] if got else None


def _trickle(first: bytes):
    """One body chunk, then nothing: the body never ends (the connection stays open)."""
    import asyncio
    sent = [False]

    async def receive():
        if not sent[0]:
            sent[0] = True
            return {"type": "http.request", "body": first, "more_body": True}
        await asyncio.Event().wait()
    return receive


def test_a_request_without_the_key_is_refused_on_its_headers_and_holds_no_slot(monkeypatch):
    """GB-4: the gate sat outside authentication and FastAPI reads a body before `auth` runs, so a client with no key
    held a slot with a body that never ends. Now it is answered 401 at once, its body unread, and the slot is free:
    a request with the key behind it is not kept waiting."""
    import asyncio

    app = _app_without_pool(monkeypatch, RECEIPTDB_POOL_SIZE="1", RECEIPTDB_POOL_TIMEOUT="30")

    async def main():
        for authorization in ({}, {"authorization": "Bearer wrong"}):
            headers = {"host": "api.example", "content-type": "application/json", "content-length": "1000",
                       **authorization}
            slow = await asyncio.wait_for(_status(app, _scope("POST", "/v1/sources", headers), _trickle(b'{"u')), 3)
            assert slow == 401, authorization

        # the key's own request is still read whole (not given an empty body): its body's error is the route's
        async def bad_json():
            return {"type": "http.request", "body": b"{not json", "more_body": False}
        keyed = {"host": "api.example", "content-type": "application/json", "authorization": "Bearer " + "k" * 40}
        assert await asyncio.wait_for(_status(app, _scope("POST", "/v1/sources", keyed), bad_json), 3) == 422
    asyncio.run(main())


def test_every_route_that_answers_a_wrong_key_401_does_so_without_its_body(monkeypatch):
    """`HeaderAuth` found a request's route by the first route whose path matched, another method's included: a POST
    or DELETE to a path whose GET was registered first (`/v1/webhooks/dead-letters`), a GET after its POST
    (`/v1/records`, `/v1/holds`, `/v1/retention/requirements`), was taken for no route behind `auth`, and a caller
    with a wrong key had its body read (and at 29d16ab5, before `WholeBody`, held a gate slot with it: GB-4, open on
    those five). Every route and method that answers a wrong key 401 answers it while the body never arrives."""
    import asyncio
    import re

    app = _app_without_pool(monkeypatch, RECEIPTDB_POOL_SIZE="1", RECEIPTDB_POOL_TIMEOUT="30")
    wrong = {"host": "api.example", "content-type": "application/json", "authorization": "Bearer wrong"}

    async def whole():
        return {"type": "http.request", "body": b"{}", "more_body": False}

    async def main():
        checked, read = 0, []
        for route in app.router.routes:
            for method in sorted(getattr(route, "methods", None) or ()):
                path = re.sub(r"{[^}]*}", "x", route.path)
                scope = _scope(method, path, {**wrong, "content-length": "2"})
                if await asyncio.wait_for(_status(app, scope, whole), 5) != 401:
                    continue  # open, or authenticated its own way
                checked += 1
                scope = _scope(method, path, {**wrong, "content-length": "1000"})
                try:
                    assert await asyncio.wait_for(_status(app, scope, _trickle(b"{")), 2) == 401
                except asyncio.TimeoutError:
                    read.append(f"{method} {route.path}")
        assert checked > 50 and not read, f"waited for the body of a request with a wrong key: {read}"
    asyncio.run(main())


def test_a_key_is_compared_once_under_the_throttle_and_never_by_an_address_out_of_tokens(monkeypatch):
    """GA-7 beside GB-4: `HeaderAuth` compared the key on every request before the failed-authentication throttle
    was asked, and `auth` compared it again behind it. Now the header's comparison is the only one and has the
    throttle's leave: a request is compared once; a wrong key is charged once; an address out of tokens is answered
    429 with nothing compared, the right key too, and still holds no slot and has no body read."""
    import asyncio

    from receiptdb import server

    app = _app_without_pool(monkeypatch, RECEIPTDB_POOL_SIZE="1", RECEIPTDB_POOL_TIMEOUT="30",
                            RECEIPTDB_AUTH_FAILURES_PER_MINUTE="2")
    compared: list[str] = []
    same = server._same_secret

    def counted(given: str, expected: str) -> bool:
        compared.append(given)
        return same(given, expected)
    monkeypatch.setattr(server, "_same_secret", counted)

    def headers(key: str) -> dict:
        return {"host": "api.example", "content-type": "application/json", "content-length": "1000",
                "authorization": f"Bearer {key}"}

    async def bad_json():
        return {"type": "http.request", "body": b"{not json", "more_body": False}

    async def post(key: str, receive) -> int:
        return await asyncio.wait_for(_status(app, _scope("POST", "/v1/sources", headers(key)), receive), 3)

    async def main():
        assert await post("k" * 40, bad_json) == 422 and compared == ["Bearer " + "k" * 40]  # once, and served
        del compared[:]
        assert [await post(f"wrong-{i}", _trickle(b'{"u')) for i in range(2)] == [401, 401]
        assert compared == ["Bearer wrong-0", "Bearer wrong-1"]  # once each, each charged once: two were allowed
        del compared[:]
        assert await post("wrong-2", _trickle(b'{"u')) == 429 and await post("k" * 40, _trickle(b'{"u')) == 429
        assert compared == []  # out of tokens: nothing is compared, and neither body was waited for
    asyncio.run(main())


def test_with_an_authenticator_the_key_is_compared_only_behind_the_throttle(monkeypatch):
    """Enterprise's authenticator beside the deployment's key: any credential passes the headers, so `HeaderAuth`
    compares nothing; `authenticate` compares the key once, behind the throttle, and an address out of tokens is
    answered 429 with nothing compared."""
    import asyncio

    from fastapi import HTTPException

    from receiptdb import server

    app = _app_without_pool(monkeypatch, RECEIPTDB_POOL_SIZE="1", RECEIPTDB_AUTH_FAILURES_PER_MINUTE="2")

    def authenticator(request, authorization):
        raise HTTPException(401, "unknown key")
    app.state.key_authenticator = authenticator
    compared: list[str] = []
    same = server._same_secret

    def counted(given: str, expected: str) -> bool:
        compared.append(given)
        return same(given, expected)
    monkeypatch.setattr(server, "_same_secret", counted)

    async def whole():
        return {"type": "http.request", "body": b"{}", "more_body": False}

    async def post(key: str) -> int:
        headers = {"host": "api.example", "content-type": "application/json", "content-length": "2",
                   "authorization": f"Bearer {key}"}
        return await asyncio.wait_for(_status(app, _scope("POST", "/v1/sources", headers), whole), 3)

    async def main():
        assert [await post(f"rdb_made_up_{i}") for i in range(4)] == [401, 401, 429, 429]
        assert compared == ["Bearer rdb_made_up_0", "Bearer rdb_made_up_1"]
    asyncio.run(main())


def test_a_body_that_does_not_arrive_in_time_is_answered_408(monkeypatch):
    """GB-4's bound for what the headers can't refuse (here the key's own request; in Enterprise a key the database
    checks): a body still arriving RECEIPTDB_BODY_TIMEOUT after the request's arrival is answered 408, before the
    gate (tests/test_body_before_gate.py), and the next request is served."""
    import asyncio

    app = _app_without_pool(monkeypatch, RECEIPTDB_POOL_SIZE="1", RECEIPTDB_BODY_TIMEOUT="1")
    keyed = {"host": "api.example", "content-type": "application/json", "authorization": "Bearer " + "k" * 40,
             "content-length": "1000"}

    async def main():
        started = time.monotonic()
        status = await asyncio.wait_for(_status(app, _scope("POST", "/v1/sources", keyed), _trickle(b'{"u')), 5)
        assert status == 408 and 0.9 < time.monotonic() - started < 3

        async def bad_json():
            return {"type": "http.request", "body": b"{not json", "more_body": False}
        keyed["content-length"] = "9"
        assert await asyncio.wait_for(_status(app, _scope("POST", "/v1/sources", keyed), bad_json), 3) == 422
    asyncio.run(main())


def test_a_client_that_leaves_while_queued_raises_nothing_with_metrics_on(monkeypatch):
    """The gate drops a request whose client left while it waited. With metrics on, `observe` (a Starlette
    `BaseHTTPMiddleware`, outside the gate) raised "No response returned" for a request that ended with no response,
    and counted a 500. The drop is answered 499 to no one: nothing raises, and it is counted as a drop and as 499."""
    import asyncio

    from receiptdb import metrics

    monkeypatch.setenv("RECEIPTDB_METRICS", "on")
    app = _app_without_pool(monkeypatch, api_key="", RECEIPTDB_POOL_SIZE="1", RECEIPTDB_POOL_TIMEOUT="30")

    def counted(counter, *labels) -> float:
        return counter.labels(*labels)._value.get()

    async def main():
        release = asyncio.Event()

        @app.get("/v1/hold")
        async def hold():
            await release.wait()
            return {}

        async def nothing_more():
            await asyncio.Event().wait()
        local = {"host": "127.0.0.1"}
        holder = asyncio.create_task(_status(app, _scope("GET", "/v1/hold", local), nothing_more))
        await asyncio.sleep(0.2)  # it has the only slot
        dropped = counted(metrics.GATE, "dropped")
        as_499 = counted(metrics.REQUESTS, "POST", "unmatched", "499")
        as_500 = counted(metrics.REQUESTS, "POST", "unmatched", "500")
        messages = [{"type": "http.request", "body": b"{}", "more_body": False}]

        async def leaves():  # its body whole, then it waits its turn a moment and goes
            if messages:
                return messages.pop(0)
            await asyncio.sleep(0.1)
            return {"type": "http.disconnect"}
        body = {**local, "content-type": "application/json", "content-length": "2"}
        assert await asyncio.wait_for(_status(app, _scope("POST", "/v1/hold-not", body), leaves), 5) == 499
        assert counted(metrics.GATE, "dropped") == dropped + 1
        assert counted(metrics.REQUESTS, "POST", "unmatched", "499") == as_499 + 1
        assert counted(metrics.REQUESTS, "POST", "unmatched", "500") == as_500

        async def leaves_mid_body():  # and one that goes while its body arrives (`WholeBody`)
            await asyncio.sleep(0.05)
            return {"type": "http.disconnect"}
        assert await asyncio.wait_for(_status(app, _scope("POST", "/v1/hold-not", body), leaves_mid_body), 5) == 499
        assert counted(metrics.REQUESTS, "POST", "unmatched", "499") == as_499 + 2
        release.set()
        assert await asyncio.wait_for(holder, 5) == 200
    asyncio.run(main())


def test_an_open_route_keeps_its_body(monkeypatch):
    """`HeaderAuth` empties the body only of a route behind `auth`: the Transcend webhook authenticates its own token,
    from the body, and keeps it."""
    from receiptdb import server

    seen = []

    async def app(scope, receive, send):
        seen.append(await receive())
    gate = server.HeaderAuth(app, decide=lambda s: True)
    import asyncio

    async def whole():
        return {"type": "http.request", "body": b"{}", "more_body": False}
    asyncio.run(gate(_scope("POST", "/v1/dsr/transcend", {}), whole, None))
    assert seen[0]["body"] == b"{}"
