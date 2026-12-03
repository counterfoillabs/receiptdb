"""Concurrent new versions of one document (issue hunt H-012, roadmap M2-22). Two ingests or syncs of a changed
document each write a new version and then supersede "every version but mine"; together they superseded each
other and left the document with no active version. Superseding now takes the document's lock and does nothing
when its own version has been superseded meanwhile, so exactly one version stays active, whatever the order.
tests/hunt/test_versions_race.py is the original reproduction (ten rounds)."""

import threading

import psycopg
import pytest

from receiptdb import Ledger

SCHEMA = "receipt_test_version_race"
L = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def race(write):
    """Run `write(name, barrier)` on two connections at once; the barrier lines up the moment they collide."""
    barrier = threading.Barrier(2)
    errors = []

    def run(name):
        c = Ledger.connect(schema=SCHEMA)
        try:
            write(c, name, barrier)
        except Exception as e:  # noqa: BLE001
            errors.append(e)
        finally:
            c.close()

    ts = [threading.Thread(target=run, args=(x,)) for x in "ab"]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout=30)
    assert not errors, errors


@pytest.mark.parametrize("round_", range(3))
def test_two_new_versions_at_once_leave_exactly_one_active(led, round_):
    uri = f"doc://policy-{round_}"
    first = led.put_source("version 1", uri, L)
    led.derive("chunk", "version 1", [first], "split@1")

    def new_version(c, name, barrier):
        src = c.put_source(f"version 2{name}", uri, L)
        c.derive("chunk", f"version 2{name}", [src], "split@1")
        barrier.wait()                                   # both versions committed before either supersedes
        c.supersede(uri, src, "a new version")

    race(new_version)
    sources = led.conn.execute("SELECT id, status FROM records WHERE kind = 'source' AND uri = %s", (uri,)).fetchall()
    assert sorted(r["status"] for r in sources) == ["active", "superseded", "superseded"]
    winner = next(r["id"] for r in sources if r["status"] == "active")
    chunks = led.conn.execute("""SELECT r.status FROM records r JOIN edges e ON e.child = r.id
                                 WHERE r.kind = 'chunk' AND e.parent = %s""", (winner,)).fetchall()
    assert [c["status"] for c in chunks] == ["active"]  # the winner's chunk is served; the others' aren't
    active_chunks = led.conn.execute("SELECT count(*) AS n FROM records WHERE kind = 'chunk' AND status = 'active'").fetchone()["n"]
    assert active_chunks == 1


def test_the_loser_converges_on_the_next_sync(led):
    """The version that lost the race isn't lost: syncing its content again brings it back as the current one
    (the revert path: a new version record, since the old one is superseded)."""
    uri = "doc://handbook"
    led.put_source("version 1", uri, L)
    names = {}

    def new_version(c, name, barrier):
        names[name] = c.put_source(f"handbook {name}", uri, L)
        barrier.wait()
        c.supersede(uri, names[name], "a new version")

    race(new_version)
    status = {n: led.get(rid)["status"] for n, rid in names.items()}
    loser = next(n for n, s in status.items() if s == "superseded")
    from receiptdb.ledger import SupersededSourceError
    with pytest.raises(SupersededSourceError):                      # the same content again: already superseded
        led.put_source(f"handbook {loser}", uri, L)
    again = led.put_source(f"handbook {loser}", uri, L, per_uri=True, version_tag="revert-1")
    led.supersede(uri, again, "synced again")
    active = led.conn.execute("SELECT id FROM records WHERE kind = 'source' AND uri = %s AND status = 'active'",
                              (uri,)).fetchall()
    assert [r["id"] for r in active] == [again]


def test_two_part_level_versions_at_once_leave_one_set_of_parts(led):
    """The same race for part-level versioning (supersede_parts): each version's new parts superseded the other's."""
    uri = "dms://contract"
    src = led.put_source_ref(uri, L)
    shared = led.derive("part", "clause 1", [src], "version:paragraph@1", meta={"source": uri})
    led.supersede_parts(uri, [shared], reason="first version")

    def new_version(c, name, barrier):
        new = c.derive("part", f"clause 2, as amended by {name}", [src], "version:paragraph@1", meta={"source": uri})
        barrier.wait()
        c.supersede_parts(uri, [shared, new], reason=f"amended by {name}")

    race(new_version)
    parts = {r["payload"]: r["status"] for r in led.conn.execute(
        "SELECT payload, status FROM records WHERE kind = 'part'")}
    assert parts["clause 1"] == "active"
    amended = sorted(s for p, s in parts.items() if p.startswith("clause 2"))
    assert amended == ["active", "superseded"]


@pytest.mark.parametrize("status", ["held", "retracted", "erased"])
def test_a_new_version_lands_when_an_unchanged_part_is_held_retracted_or_erased(led, status):
    """The 0.5 gate's G-9. The race guard took any current part that wasn't live as "a concurrent version won"
    and superseded nothing, so a document with one held or erased paragraph stopped taking new versions. Only a
    superseded current part means that."""
    uri = "dms://handbook"
    src = led.put_source_ref(uri, L)
    kept = led.derive("part", "clause 1", [src], "version:paragraph@1", meta={"source": uri})
    old = led.derive("part", "clause 2", [src], "version:paragraph@1", meta={"source": uri})
    led.supersede_parts(uri, [kept, old], reason="first version")
    led.conn.execute("UPDATE records SET status = %s WHERE id = %s", (status, kept))  # a hold, a retraction, an erasure
    new = led.derive("part", "clause 2, amended", [src], "version:paragraph@1", meta={"source": uri})
    impact = led.supersede_parts(uri, [kept, new], reason="second version", new=[new])
    assert [r for r, k in impact.records if k == "part"] == [old]
    assert led.get(old)["status"] == "superseded" and led.get(new)["status"] == "active"
    assert led.get(kept)["status"] == status
    assert led.current_versions(old) == [new]
