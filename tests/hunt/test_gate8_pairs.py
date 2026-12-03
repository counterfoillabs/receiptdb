"""The RC1 gate's hunt (2026-11-30, Fable): 1.0's new core lifecycle operations run at once with every operation of
the earlier sweeps (`test_gate_pairs.py`, `test_gate3_pairs.py`, `test_gate4_pairs.py`) and with each other, two rounds
each, then the property suite's invariants and the change feed's own. The new operations are the feed's (M5-10,
migration 0033): a fork by hand (`fork_forced`), a new database incarnation (`new_incarnation`: the unlogged marker
emptied and the feed's unlogged `feed_floor` reset, as a crash restart, a promotion or a physical restore resets them,
so the pair's first writer or feed reader makes the feed's jump, and the first feed reader records the fork under the
feed's advisory lock, while the other operation runs) and a read of the whole feed (`feed_read`, which stamps). Each operation may fail only the way the API documents (a ReceiptError, or a
conflict Postgres reports as a deadlock or serialisation failure); anything else, or a broken invariant afterwards, is
a finding. RECEIPTDB_HUNT=1 to run; it needs a database.

Not run during the hunt (the shared database was busy, 2026-11-30): written from the code, to run with the gate's
runs half (`internal/findings.md`, section GA)."""

import itertools

import psycopg
import pytest

from receiptdb import Ledger
from tests.hunt import test_gate4_pairs as gate4
from tests.helpers import new_incarnation
from tests.hunt.test_gate_pairs import ALLOWED
from tests.test_properties import check_invariants

SCHEMA = "receipt_hunt_gate8_conc_pairs"


def ops8(ids):
    def feed_read(led):
        after = 0
        while True:
            page = led.events(after=after, limit=1000, ops=None)
            if not page:
                return
            after = page[-1]["id"]

    new = {
        "fork_forced": lambda led: led.fork_feed(force=True),
        "new_incarnation": new_incarnation,
        "feed_read": feed_read,
    }
    return {**gate4.ops4(ids), **new}


NEW = ("fork_forced", "new_incarnation", "feed_read")


@pytest.fixture(scope="module")
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    yield led
    led.close()


def pairs():
    names = list(ops8({}).keys())
    out = [(a, b) for a, b in itertools.combinations(names, 2) if a in NEW or b in NEW]
    return out + [(n, n) for n in NEW]


def check_feed(led, pair):
    """The feed's invariants after a pair: every event read once, in one order, from the start; no position handed out
    twice; each fork recorded whole, its event logged, and every event logged after a fork past that fork's floor
    unless the fork found it already there (an ID at or below the fork's own event's)."""
    seen, after = [], 0
    while True:
        page = led.events(after=after, limit=1000, ops=None)
        if not page:
            break
        seen += [e["id"] for e in page]
        after = page[-1]["id"]
    total = led.conn.execute("SELECT count(*) AS n, count(DISTINCT feed_seq) AS s, count(feed_seq) AS stamped "
                             "FROM events").fetchone()
    assert len(seen) == len(set(seen)) == total["n"], (pair, "the feed read from its start", len(seen), total)
    assert total["s"] == total["stamped"] == total["n"], (pair, "a position handed out twice, or an event unstamped", total)
    forks = led.feed_forks()
    logged = led.conn.execute("SELECT id, (detail->>'floor')::bigint AS floor FROM events WHERE op = 'feed_fork' "
                              "ORDER BY id").fetchall()
    assert [f["floor"] for f in forks] == [e["floor"] for e in logged], (pair, "forks recorded and logged", forks, logged)
    for f, e in zip(forks, logged):
        assert f["lost_from_id"] <= f["floor"] < e["id"], (pair, "a fork's own event is past its floor", f, e["id"])
    floors = sorted(f["floor"] for f in forks)
    assert floors == [f["floor"] for f in forks], (pair, "forks' floors in the order they were made", forks)
    marker = led.conn.execute("SELECT pg_sequence_last_value('feed_floor')::text AS m, "
                              "(SELECT value FROM settings WHERE key = 'feed_floor') AS s").fetchone()
    # After the reads above (which record a jump not yet recorded), the ledger has jumped and recorded the jump
    assert marker["m"] is not None and marker["m"] == marker["s"], (pair, "the feed's jump recorded", marker)


@pytest.mark.parametrize("pair", pairs(), ids=lambda p: f"{p[0]}+{p[1]}")
def test_pair_keeps_the_invariants(led, pair, monkeypatch):
    monkeypatch.setattr(gate4, "SCHEMA", SCHEMA)  # `gate4.race` connects to the module's schema
    for _ in range(2):
        led.init_schema(reset=True)
        ids = gate4.build4(led)
        o = ops8(ids)
        out = gate4.race(o[pair[0]], o[pair[1]])
        for name, err in out.items():
            assert err is None or isinstance(err, ALLOWED), (pair, name, type(err).__name__, str(err)[:300])
        check_feed(led, pair)
        check_invariants(led)
        gate4.check_detection_tables(led, pair)


def test_a_cursor_from_before_a_fork_reads_everything_after_it_once(led):
    """Holds by reading (0033's `receiptdb_feed_after`): a consumer whose cursor names an event both histories share
    pages on from it across a fork, missing nothing and seeing nothing twice; one whose cursor names an ID in the
    fork's lost range resumes from the last shared position."""
    led.init_schema(reset=True)
    gate4.build4(led)
    before = [e["id"] for e in led.events(ops=None, limit=1000)]
    cursor = before[-1]
    new_incarnation(led)
    led.put_source("after the fork", "doc://after-the-fork", gate4.L)
    after = [e["id"] for e in led.events(after=cursor, ops=None, limit=1000)]
    fork = led.feed_forks()[-1]
    assert after and all(i > fork["floor"] for i in after), (after, fork)
    assert not set(after) & set(before)
    lost = [e["id"] for e in led.events(after=fork["lost_from_id"] + 5, ops=None, limit=1000)]  # an ID the old history lost
    assert lost == after, (lost, after)
