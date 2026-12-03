"""The server when its primary's synchronous standby stops confirming (FZ-4, FZ-8, FZ-10): the configuration
`docs/ops/postgres.md` recommends (one synchronous standby, no fallback: Patroni's strict mode, CloudNativePG's
`dataDurability: required`), on the failover pair, with the standby frozen as a node drain or a partition leaves it.

Every write then waits at COMMIT without a bound. Before, the writes took every pooled connection, searches got 503
"busy or unreachable" and `/ready` failed on every replica, and the log never named replication. Now:

  - the writes hold at most their share of the gate (`ConcurrencyGate.writes`), so a search, a GET and `/ready` still
    answer 200, and `/ready` answers well within the chart's 5 s probe timeout;
  - a write past the share waits in the gate and is shed with a 503 after RECEIPTDB_POOL_TIMEOUT;
  - the database watch logs the cause ("commits are waiting for a synchronous standby") and the gauge counts them;
  - once the standby is back the held writes commit and return 200, and the watch says so.

Runs only when asked: RECEIPTDB_HA_TESTS=1 (`make test-ha`), with Docker, and the RECEIPTDB_HA_* settings of
`tests/test_failover_pair.py`. The pair is removed after the case."""

import logging
import os
import shutil
import threading
import time

import pytest

from bench.faults.pair import IMAGE, PORT_BASE, PROJECT, SUBNET, Pair

pytestmark = pytest.mark.skipif(
    os.environ.get("RECEIPTDB_HA_TESTS") != "1",
    reason="starts a primary and a synchronous standby and freezes the standby: RECEIPTDB_HA_TESTS=1 (make test-ha)")

L = {"trust": "verified", "license": "internal"}


@pytest.fixture
def pair():
    assert shutil.which("docker"), "RECEIPTDB_HA_TESTS=1 needs Docker"
    p = Pair(os.environ.get("RECEIPTDB_HA_PROJECT", PROJECT), int(os.environ.get("RECEIPTDB_HA_PORT_BASE", PORT_BASE)),
             os.environ.get("RECEIPTDB_HA_IMAGE", IMAGE), os.environ.get("RECEIPTDB_HA_SUBNET", SUBNET))
    try:
        yield p
    finally:
        p.down()


def test_reads_and_ready_are_served_while_every_commit_waits_for_a_gone_standby(pair, monkeypatch, caplog):
    from fastapi.testclient import TestClient

    from receiptdb import HashEmbedder, dbwatch, metrics
    from receiptdb.server import ConcurrencyGate, create_app
    pair.up("sync")
    for k, v in {"RECEIPTDB_POOL_SIZE": "5", "RECEIPTDB_POOL_TIMEOUT": "2", "RECEIPTDB_DIRECT_DSN": "",
                 "RECEIPTDB_POOLER": "session", "RECEIPTDB_METRICS": "on", "RECEIPTDB_METRICS_TOKEN": "tok"}.items():
        monkeypatch.setenv(k, v)
    monkeypatch.setattr(dbwatch, "SYNC_WAIT_WARN", 1.0)
    emb = HashEmbedder()
    caplog.set_level(logging.INFO, "receiptdb.database")
    with TestClient(create_app(dsn=pair.dsn("primary"), schema="receipt_test_standby_loss", api_key="k",
                               embedder=emb)) as api:
        api.headers["Authorization"] = "Bearer k"
        src = api.post("/v1/sources", json={"uri": "doc://kept", "text": "the cafeteria menu", "labels": L}).json()["id"]
        share = ConcurrencyGate.writes(5)
        assert share == 4
        pair.pause("standby")
        try:
            done: list[int] = []

            def write(i):
                done.append(api.post("/v1/sources", json={"uri": f"doc://w{i}", "text": f"note {i}",
                                                          "labels": L}).status_code)
            writers = [threading.Thread(target=write, args=(i,), daemon=True) for i in range(share)]
            for t in writers:
                t.start()
            deadline = time.monotonic() + 15
            while api.app.state.database_watch.tick()["waiting"] < share:
                assert time.monotonic() < deadline, "the writes never waited in SyncRep"
                time.sleep(0.5)
            assert not done  # every write waits at COMMIT

            # Reads and readiness go on: the gate kept their slots
            t0 = time.monotonic()
            assert api.get("/ready").status_code == 200
            ready_seconds = time.monotonic() - t0
            assert ready_seconds < 5, ready_seconds  # FZ-10: inside the chart's probe timeout
            assert api.get(f"/v1/records/{src}").status_code == 200
            r = api.post("/v1/search", json={"vector": emb.embed("cafeteria"), "model": emb.model, "k": 3})
            assert r.status_code == 200
            # A refused request's `access_denied` event doesn't wait for the standby (Fable's review of FZ-4): a wrong
            # key, and a scraper's wrong token on /metrics (outside the gate), answer 401 at once, however many, and
            # hold no slot or connection afterwards
            for _ in range(6):
                t0 = time.monotonic()
                assert api.get(f"/v1/records/{src}", headers={"Authorization": "Bearer wrong"}).status_code == 401
                assert api.get("/metrics", headers={"Authorization": "Bearer wrong"}).status_code == 401
                assert time.monotonic() - t0 < 2
            assert api.get("/metrics", headers={"Authorization": "Bearer tok"}).status_code == 200  # the scrape itself
            assert api.get(f"/v1/records/{src}").status_code == 200 and api.get("/ready").status_code == 200
            # The feed's GET commits (it stamps the events it lists), so it is a write to the gate: past the share it
            # is shed like one, and never takes a slot kept for reads
            t0 = time.monotonic()
            assert api.get("/v1/events").status_code == 503
            assert 1.5 < time.monotonic() - t0 < 6
            assert api.post("/v1/search", json={"vector": emb.embed("cafeteria"), "model": emb.model, "k": 3}
                            ).status_code == 200
            # A write past the share waits in the gate, holding no connection, and is shed
            t0 = time.monotonic()
            assert api.post("/v1/sources", json={"uri": "doc://extra", "text": "one more", "labels": L}
                            ).status_code == 503
            assert 1.5 < time.monotonic() - t0 < 6

            # The cause, named, and counted
            errors = [r.getMessage() for r in caplog.records if r.name == "receiptdb.database"
                      and r.levelno >= logging.ERROR]
            assert any("commits are waiting for a synchronous standby" in m and "every write blocks at COMMIT" in m
                       for m in errors), errors
            assert f"receiptdb_database_commits_waiting_for_standby {share}.0".encode() in metrics.render()[0]
        finally:
            pair.unpause("standby")
        for t in writers:
            t.join(30)
        assert done == [200] * share  # committed and confirmed once the standby was back
        assert api.app.state.database_watch.tick()["waiting"] == 0
        assert any("no commit waits for a synchronous standby any more" in r.getMessage() for r in caplog.records)
