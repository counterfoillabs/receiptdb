"""A physical copy of the database forks each ledger's change feed by itself (FZ-13; `docs/ops/backup-restore.md`, "The
change feed after a restore"): the evidence for the page's physical-restore sentence, which until now rested on a
logical restore and on emptying the unlogged tables by hand.

  (a) a base backup recovered and promoted: the failover pair's standby is a `pg_basebackup` of the primary that
      replays its WAL; the primary is killed and the standby promoted, the end of a recovery from a base backup (what a
      point-in-time recovery does at its target). The first write on it forks the feed once, its new event IDs are past
      every ID the old history handed out, and nobody ran anything;
  (b) a crash restart: the primary killed with SIGKILL and started again, its crash recovery being what a
      crash-consistent volume snapshot's first start runs. The first feed read on it forks the feed, as (a).

Each case starts its own pair, so it runs only when asked: RECEIPTDB_HA_TESTS=1 (`make test-ha`), with Docker, and the
same RECEIPTDB_HA_PROJECT, RECEIPTDB_HA_PORT_BASE, RECEIPTDB_HA_IMAGE and RECEIPTDB_HA_SUBNET as
`tests/test_failover_pair.py`. The pair is removed after each case."""

import os
import shutil
import time

import psycopg
import pytest

from bench.faults.pair import IMAGE, PORT_BASE, PROJECT, SUBNET, Pair
from receiptdb import Ledger

pytestmark = pytest.mark.skipif(
    os.environ.get("RECEIPTDB_HA_TESTS") != "1",
    reason="starts a primary and a standby, kills and promotes them: RECEIPTDB_HA_TESTS=1 (make test-ha)")

SCHEMA = "receipt_test_physical_restore"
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


def history(pair, node: str) -> int:
    """A ledger with a few events on `node`; the highest event ID it handed out."""
    led = Ledger.connect(pair.dsn(node), SCHEMA)
    try:
        led.init_schema(reset=True)
        led.put_source("the cafeteria menu", "doc://physical-restore", L)
        led.retract("doc://physical-restore", "a retraction, so the lifecycle feed has an event")
        ids = [e["id"] for e in led.events(ops=None, limit=1000)]
        assert ids and not led.feed_forks()
        return max(ids)
    finally:
        led.close()


def answers(pair, node: str, seconds: float = 60) -> None:
    deadline = time.monotonic() + seconds
    while True:
        try:
            with pair.connect(node, connect_timeout=2) as c:
                c.execute("SELECT 1")
                return
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


def test_a_base_backup_recovered_and_promoted_forks_the_feed_at_its_first_write(pair):
    pair.up("async")
    last = history(pair, "primary")
    pair.wait_replayed()
    pair.kill("primary")
    pair.promote()
    led = Ledger.connect(pair.dsn("standby"), SCHEMA)
    try:
        led.put_source("written after the restore", "doc://physical-restore-after", L)  # nothing run before it
        forks = led.feed_forks()
        assert len(forks) == 1, forks
        new = [e["id"] for e in led.events(ops=None, limit=1000) if e["op"] != "feed_fork" and e["id"] > last]
        assert new and min(new) > forks[0]["floor"] >= last, (new, forks, last)
        assert any(e["op"] == "feed_fork" for e in led.events(ops=None, limit=1000))
    finally:
        led.close()


def test_a_crash_restart_forks_the_feed_at_its_first_feed_read(pair):
    pair.up("async")
    last = history(pair, "primary")
    pair.kill("primary")
    pair._compose("start", "primary")
    answers(pair, "primary")
    led = Ledger.connect(pair.dsn("primary"), SCHEMA)
    try:
        led.events(after=last)  # a consumer's read: the fork comes first
        forks = led.feed_forks()
        assert len(forks) == 1, forks
        assert forks[0]["floor"] >= last
        led.put_source("written after the crash", "doc://physical-restore-crash", L)
        new = [e["id"] for e in led.events(ops=None, limit=1000) if e["op"] not in ("feed_fork",) and e["id"] > last]
        assert new and min(new) > forks[0]["floor"], (new, forks)
    finally:
        led.close()
