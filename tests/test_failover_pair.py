"""The failover pair itself (M5-46 piece 8a, backlog M5-10; `bench/faults/pair.py`): that the harness's primary and
standby replicate as their mode says, that a SIGKILL, a black hole and a promotion do what the measurement will rely
on, and that the VIP moves. These prove the harness, not the product: piece 8a's runs put the workloads on it.

  (a) synchronous: a commit waits (`SyncRep`) while the standby is paused and returns once it isn't, and every commit
      that returned on the primary is on the standby after SIGKILL of the primary and promotion of the standby, with
      a writer committing as the kill lands; the promoted standby is on timeline 2;
  (b) the VIP: with the primary black-holed (still running) and the standby promoted, the repointed VIP's connections
      reach the new primary, live ones are reset, `target_session_attrs=read-write` is refused by the standby before
      the promotion and `read-only` by it after, and a multi-host DSN finds the writable node;
  (c) a stale VIP: the standby promoted and the VIP not repointed, a commit through it on the old primary waits in
      `SyncRep` (no standby left to confirm it) while a fresh VIP's new primary takes writes; repointing resets it;
  (d) asynchronous: the standby cut off, commits still return on the primary, and after SIGKILL and promotion that
      acknowledged tail is gone. Deterministic by construction (the commits happen after the standby's link is down,
      so none of their WAL can reach it), so it is a plain assertion, not an xfail.

Each case starts its own pair (a failover leaves it unusable), so it runs only when asked: RECEIPTDB_HA_TESTS=1
(`make test-ha`), with Docker. RECEIPTDB_HA_PROJECT (default `nsha`; it must start with that) is the compose project
and RECEIPTDB_HA_PORT_BASE (default 56300) the primary's port, the standby and the VIP on the two after it and (c)'s
second VIP on the next; RECEIPTDB_HA_IMAGE the image (`pgvector/pgvector:pg17`, the suite's), RECEIPTDB_HA_SUBNET the
pair's Docker network. The pair is removed after each case."""

import os
import shutil
import threading
import time

import psycopg
import pytest

from bench.faults.history import History
from bench.faults.nemesis import FailoverNemesis
from bench.faults.pair import IMAGE, PORT_BASE, PROJECT, SUBNET, Pair

pytestmark = pytest.mark.skipif(
    os.environ.get("RECEIPTDB_HA_TESTS") != "1",
    reason="starts a primary and a standby and fails them over: RECEIPTDB_HA_TESTS=1 (make test-ha)")

# The writer's side of a dead primary: libpq gives up on a silent socket in seconds, not the kernel's minutes.
KEEPALIVES = {"keepalives_idle": 2, "keepalives_interval": 1, "keepalives_count": 3, "tcp_user_timeout": 5000}


@pytest.fixture
def pair():
    assert shutil.which("docker"), "RECEIPTDB_HA_TESTS=1 needs Docker"
    p = Pair(os.environ.get("RECEIPTDB_HA_PROJECT", PROJECT), int(os.environ.get("RECEIPTDB_HA_PORT_BASE", PORT_BASE)),
             os.environ.get("RECEIPTDB_HA_IMAGE", IMAGE), os.environ.get("RECEIPTDB_HA_SUBNET", SUBNET))
    try:
        yield p
    finally:
        p.down()


@pytest.fixture
def vip(pair):
    proxy = pair.vip()
    try:
        yield proxy
    finally:
        proxy.close()


def node_name(conn) -> str:
    return conn.execute("SHOW cluster_name").fetchone()[0]


def sync_waits(pair, node: str = "primary") -> int:
    """Backends on `node` waiting for a synchronous standby to confirm their commit."""
    with pair.connect(node) as c:
        return c.execute("SELECT count(*) FROM pg_stat_activity WHERE wait_event = 'SyncRep'").fetchone()[0]


def until(ok, seconds: float, what: str) -> None:
    deadline = time.monotonic() + seconds
    while not ok():
        assert time.monotonic() < deadline, f"waited {seconds:g} s for {what}"
        time.sleep(0.1)


def test_sync_waits_for_the_standby_and_every_acknowledged_commit_survives_sigkill_and_promotion(pair):
    pair.up("sync")
    assert [(r["state"], r["sync_state"]) for r in pair.replication()] == [("streaming", "sync")]
    assert pair.timeline("primary") == pair.timeline("standby") == 1
    with pair.connect("primary") as c:
        c.execute("CREATE TABLE ha_smoke (n int PRIMARY KEY)")

    # Synchronous, shown: with the standby frozen, a commit waits for it (no statement_timeout: a cancelled SyncRep
    # wait returns success, with a warning, so it would prove nothing), and returns once it can confirm.
    pair.pause("standby")
    try:
        done = threading.Event()

        def one_commit():
            with pair.connect("primary") as c:
                c.execute("INSERT INTO ha_smoke VALUES (-1)")
            done.set()

        t = threading.Thread(target=one_commit, daemon=True)
        t.start()
        until(lambda: sync_waits(pair) == 1, 10, "the commit to wait in SyncRep")
        assert not done.wait(2), "the commit returned with the synchronous standby paused"
    finally:
        pair.unpause("standby")
    assert done.wait(15), "the commit didn't return once the standby was back"
    t.join(5)

    acked: list[int] = []
    errors: list[Exception] = []

    def writer():
        try:
            with pair.connect("primary", **KEEPALIVES) as c:
                for n in range(1_000_000):
                    c.execute("INSERT INTO ha_smoke VALUES (%s)", (n,))  # autocommit: each row its own commit
                    acked.append(n)
        except psycopg.Error as e:
            errors.append(e)

    t = threading.Thread(target=writer, daemon=True)
    t.start()
    until(lambda: len(acked) >= 200 or errors, 30, "the writer to commit 200 rows")  # commits under way at the kill
    assert not errors, errors
    pair.kill("primary")
    t.join(30)
    assert not t.is_alive() and errors, "the writer should have lost its connection to the killed primary"
    pair.promote()
    assert not pair.in_recovery("standby") and pair.timeline("standby") == 2
    with pair.connect("standby") as c:
        got = {r[0] for r in c.execute("SELECT n FROM ha_smoke WHERE n >= 0")}
    assert set(acked) <= got, f"lost {len(set(acked) - got)} acknowledged commits"
    assert len(got - set(acked)) <= 1  # at most the one in flight: committed, its reply lost to the kill


def test_the_vip_moves_to_the_promoted_standby_and_attrs_pick_the_writable_node(pair, vip):
    pair.up("sync")
    nemesis = FailoverNemesis(pair, vip, History())
    held = pair.connect(port=vip.port, target_session_attrs="read-write")
    try:
        assert node_name(held) == "primary"
        with pytest.raises(psycopg.OperationalError):  # a hot standby is read-only
            pair.connect("standby", target_session_attrs="read-write")

        nemesis.start("isolate", node="primary")  # a black hole: the old primary keeps running, cut off
        promoted = nemesis.start("promote")
        assert promoted["vip"] == "standby" and vip.upstream == pair.addr("standby")
        with pytest.raises(psycopg.OperationalError):
            held.execute("SELECT 1")
    finally:
        held.close()

    with pair.connect(port=vip.port, target_session_attrs="read-write") as c:
        assert node_name(c) == "standby"
        assert c.execute("SELECT pg_is_in_recovery()").fetchone()[0] is False
        c.execute("CREATE TABLE ha_vip (n int)")
        c.execute("INSERT INTO ha_vip VALUES (1)")
    assert pair.timeline("standby") == 2
    with pytest.raises(psycopg.OperationalError):  # the promoted standby is no longer read-only
        pair.connect("standby", target_session_attrs="read-only")
    with pair.connect("standby", target_session_attrs="primary") as c:
        assert node_name(c) == "standby"
    # A client that lists both nodes finds the writable one: the black-holed old primary times out or refuses.
    multi = (f"host=127.0.0.1,127.0.0.1 port={pair.ports['primary']},{pair.ports['standby']} user=receipt "
             "password=receipt dbname=receipt connect_timeout=3 target_session_attrs=read-write")
    with psycopg.connect(multi) as c:
        assert node_name(c) == "standby"

    nemesis.heal()  # the old primary back on the network: still read-write, which is the split brain fencing prevents
    with pair.connect("primary") as c:
        assert node_name(c) == "primary" and c.execute("SELECT pg_is_in_recovery()").fetchone()[0] is False
    with pair.connect(port=vip.port) as c:
        assert node_name(c) == "standby"  # the VIP stays on the new primary


def test_a_stale_vip_commits_into_a_syncrep_wait_while_the_new_primary_takes_writes(pair, vip):
    pair.up("sync")
    nemesis = FailoverNemesis(pair, vip, History())
    with pair.connect("primary") as c:
        c.execute("CREATE TABLE ha_stale (n int)")
    pair.wait_replayed()
    held = pair.connect(port=vip.port)
    fresh = pair.vip(port=pair.vip_port + 1, node="standby")
    blocked = threading.Event()
    returned = threading.Event()
    try:
        assert node_name(held) == "primary"
        promoted = nemesis.start("promote", repoint=False)  # the VIP still routes to the old primary
        assert promoted["vip"] is None and vip.upstream == pair.addr("primary")

        def stale_commit():
            try:
                blocked.set()
                held.execute("INSERT INTO ha_stale VALUES (1)")
                returned.set()
            except psycopg.Error:
                pass  # terminated below

        t = threading.Thread(target=stale_commit, daemon=True)
        t.start()
        # The standby left when it was promoted: no synchronous standby is left to confirm the old primary's commit.
        until(lambda: sync_waits(pair) == 1, 10, "the stale commit to wait in SyncRep")
        with pair.connect(port=fresh.port, target_session_attrs="read-write") as c:  # meanwhile, the new primary
            assert node_name(c) == "standby"
            c.execute("INSERT INTO ha_stale VALUES (2)")
            assert [r[0] for r in c.execute("SELECT n FROM ha_stale ORDER BY n")] == [2]
        assert not returned.wait(2), "the stale VIP's commit returned with no synchronous standby"

        moved = nemesis.start("repoint", node="standby")  # the VIP moves: its live connection is reset
        assert moved["sockets"] >= 2
        with pair.connect(port=vip.port) as c:
            assert node_name(c) == "standby"
    finally:
        with pair.connect("primary") as c:  # the old primary's waiting backend, ended so nothing lingers
            c.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE wait_event = 'SyncRep'")
        held.close()
        fresh.close()
    t.join(10)
    assert blocked.is_set() and not returned.is_set()


def test_async_loses_the_tail_the_standby_never_received(pair):
    pair.up("async")
    assert [(r["state"], r["sync_state"]) for r in pair.replication()] == [("streaming", "async")]
    with pair.connect("primary") as c:
        c.execute("CREATE TABLE ha_tail (n int PRIMARY KEY)")
        for n in range(50):
            c.execute("INSERT INTO ha_tail VALUES (%s)", (n,))
    pair.wait_replayed()  # the first 50 are on the standby

    pair.isolate("standby")
    with pair.connect("primary") as c:
        for n in range(50, 100):  # each returns: an asynchronous primary waits for no standby
            c.execute("INSERT INTO ha_tail VALUES (%s)", (n,))
    pair.kill("primary")
    pair.reconnect("standby")
    pair.promote()
    assert pair.timeline("standby") == 2
    with pair.connect("standby") as c:
        got = sorted(r[0] for r in c.execute("SELECT n FROM ha_tail"))
    assert got == list(range(50)), f"expected exactly the replicated 50; the standby has {len(got)}"
