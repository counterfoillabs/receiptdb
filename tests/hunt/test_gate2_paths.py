"""The 0.5 milestone gate, second pass (2026-10-02): what landed after the first pass, under concurrency. The feed's
stamping with readers and writers at once; an archive while consumers read and writers write; a cutover against
writers who keep embedding under the old model; the erasure checker after an archive. RECEIPTDB_HUNT=1 to run."""

import threading
import time

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, ReceiptError
from receiptdb.verify import verify_erasure
from tests.helpers import days_ago

SCHEMA = "receipt_hunt_gate2"
L = {"trust": "verified", "license": "internal"}
V1, V2 = HashEmbedder("hash-bow@v1"), HashEmbedder("hash-bow@v2", bigrams=True)


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def run_threads(fns, timeout=120):
    ts = [threading.Thread(target=f) for f in fns]
    for t in ts:
        t.start()
    for t in ts:
        t.join(timeout)
    assert not any(t.is_alive() for t in ts), "a thread hung"


def test_the_feed_under_concurrent_readers_and_writers_shows_each_event_once(led):
    """Four writers and three readers at once: every reader sees every event exactly once, in a stable order, and
    the positions are unique and gapless."""
    stop, errors = threading.Event(), []
    seen = {i: [] for i in range(3)}

    def writer(n):
        c = Ledger.connect(schema=SCHEMA)
        try:
            for i in range(40):
                c.put_source(f"w{n} doc {i}", f"doc://w{n}/{i}", L)
                c.retract(f"doc://w{n}/{i}", "withdrawn")
        except Exception as e:  # noqa: BLE001
            errors.append(e)
        finally:
            c.close()

    def reader(n):
        c = Ledger.connect(schema=SCHEMA)
        try:
            after = 0
            while True:
                page = c.events(after=after, ops=None, limit=25)
                seen[n] += [e["id"] for e in page]
                if page:
                    after = page[-1]["id"]
                elif stop.is_set():
                    page = c.events(after=after, ops=None, limit=1000)   # the final drain
                    seen[n] += [e["id"] for e in page]
                    break
        except Exception as e:  # noqa: BLE001
            errors.append(e)
        finally:
            c.close()

    writers = [lambda n=n: writer(n) for n in range(4)]
    readers = [lambda n=n: reader(n) for n in range(3)]
    ts = [threading.Thread(target=f) for f in writers + readers]
    for t in ts:
        t.start()
    for t in ts[:4]:
        t.join(120)
    stop.set()
    for t in ts[4:]:
        t.join(120)
    assert not errors, errors[:2]
    every = {r["id"] for r in led.conn.execute("SELECT id FROM events")}
    for n, ids in seen.items():
        assert len(ids) == len(set(ids)), f"reader {n} saw an event twice"
        assert set(ids) == every, f"reader {n} missed {len(every - set(ids))} events"
    pos = led.conn.execute("SELECT count(*) AS n, count(DISTINCT feed_seq) AS d, max(feed_seq) AS m, "
                           "count(*) FILTER (WHERE feed_seq IS NULL) AS unstamped FROM events").fetchone()
    assert pos["n"] == pos["d"] == pos["m"] and pos["unstamped"] == 0, dict(pos)


def test_an_archive_while_consumers_read_and_writers_write_loses_nothing(led, tmp_path):
    for i in range(30):
        led.put_source(f"old {i}", f"doc://old/{i}", L)
        led.retract(f"doc://old/{i}", "old")
    led.events(ops=None, limit=1)                                  # stamped
    led.conn.execute("UPDATE events SET at = now() - interval '400 days'")
    led.conn.execute("UPDATE status_history SET at = now() - interval '400 days'")
    cutoff = days_ago(led, 300)
    consumer = Ledger.connect(schema=SCHEMA)
    cursor = consumer.events(ops=None, limit=20)[-1]["id"]         # a consumer part-way through the old events
    stop, errors, seen = threading.Event(), [], []

    def writer():
        c = Ledger.connect(schema=SCHEMA)
        try:
            for i in range(60):
                c.put_source(f"new {i}", f"doc://new/{i}", L)
                c.retract(f"doc://new/{i}", "new")
                time.sleep(0.005)
        except Exception as e:  # noqa: BLE001
            errors.append(e)
        finally:
            c.close()

    def read():
        nonlocal cursor
        try:
            while not stop.is_set():
                for e in consumer.events(after=cursor, ops=None, limit=10):
                    seen.append(e["id"]); cursor = e["id"]
            for e in consumer.events(after=cursor, ops=None, limit=1000):
                seen.append(e["id"]); cursor = e["id"]
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    def archive():
        c = Ledger.connect(schema=SCHEMA)
        try:
            time.sleep(0.05)
            c.archive_events(cutoff, tmp_path / "old.jsonl", batch=7)
        except Exception as e:  # noqa: BLE001
            errors.append(e)
        finally:
            c.close()

    w, r, a = (threading.Thread(target=f) for f in (writer, read, archive))
    r.start(); w.start(); a.start()
    w.join(120); a.join(120); stop.set(); r.join(120)
    consumer.close()
    assert not errors, errors[:2]
    new_ids = {r["id"] for r in led.conn.execute("SELECT id FROM events WHERE at > now() - interval '1 day'")}
    assert new_ids <= set(seen), f"the consumer missed {len(new_ids - set(seen))} events written during the archive"
    assert len(seen) == len(set(seen)), "an event was seen twice"
    assert led.conn.execute("SELECT count(*) AS n FROM events WHERE at < now() - interval '200 days'").fetchone()["n"] == 0


def test_a_cutover_against_writers_who_keep_embedding_under_the_old_model(led):
    src = led.put_source("doc", "doc://cut", L)
    led.embed(led.derive("chunk", "first", [src], "split@1"), V1)
    stop, errors, written = threading.Event(), [], []

    def writer(n):
        c = Ledger.connect(schema=SCHEMA)
        try:
            i = 0
            while not stop.is_set():
                model = V1 if c.active_model() == V1.model else V2   # a writer embeds under the model it sees active
                written.append(c.embed(c.derive("chunk", f"w{n} passage {i}", [src], "split@1"), model))
                i += 1
        except Exception as e:  # noqa: BLE001
            errors.append(e)
        finally:
            c.close()

    ts = [threading.Thread(target=writer, args=(n,)) for n in range(3)]
    for t in ts:
        t.start()
    switched, tries = False, 0
    deadline = time.monotonic() + 90
    while not switched and time.monotonic() < deadline:
        tries += 1
        led.backfill(V2)
        try:
            led.cutover(V2)
            switched = True
        except ReceiptError as e:
            assert "while the cutover ran" in str(e) or "run backfill() first" in str(e), str(e)
    stop.set()
    for t in ts:
        t.join(60)
    assert switched, f"the cutover never won against the writers in {tries} tries"
    assert not errors, errors[:2]
    led.backfill(V2)                                               # whatever the writers wrote last under V1
    stranded = led.conn.execute("""SELECT count(*) AS n FROM records p WHERE p.kind = 'chunk' AND p.status = 'active'
        AND NOT EXISTS (SELECT 1 FROM edges e JOIN records x ON x.id = e.child WHERE e.parent = p.id
                        AND x.kind = 'embedding' AND x.status = 'active' AND x.embedding_model = %s)""",
                                 (V2.model,)).fetchone()["n"]
    detail = led.conn.execute("""SELECT x.embedding_model AS m, x.status AS s, count(*) AS n FROM records p
        JOIN edges e ON e.parent = p.id JOIN records x ON x.id = e.child
        WHERE p.kind = 'chunk' AND p.status = 'active' AND x.kind = 'embedding' AND NOT EXISTS (
            SELECT 1 FROM edges e2 JOIN records y ON y.id = e2.child WHERE e2.parent = p.id AND y.kind = 'embedding'
            AND y.status = 'active' AND y.embedding_model = %s) GROUP BY 1, 2""", (V2.model,)).fetchall()
    assert stranded == 0 and led.active_model() == V2.model, (stranded, [dict(r) for r in detail], tries)
    assert led.search("passage", V2, k=5)


def test_the_erasure_checker_still_passes_after_the_log_is_archived(led, tmp_path):
    src = led.put_source("Dana's note", "hr://dana", {**L, "subjects": ["person:dana"]})
    led.derive("chunk", "note", [src], "split@1")
    cert = led.erase(subject="person:dana", reason="request").to_dict()
    assert verify_erasure(led.conn, cert, led.hasher, subjects=["person:dana"]).ok
    led.conn.execute("UPDATE events SET at = now() - interval '400 days'")
    led.conn.execute("UPDATE status_history SET at = now() - interval '400 days'")
    assert led.archive_events(days_ago(led, 300), tmp_path / "e.jsonl")["events"] >= 2
    result = verify_erasure(led.conn, cert, led.hasher, subjects=["person:dana"])
    assert result.ok, result.problems
    assert "person:dana" not in (tmp_path / "e.jsonl").read_text()   # the archive carries hashes, not the subject


def test_a_held_record_follows_its_live_parents_labels(led):
    """G-5's fix froze a held record with an erased input against every later recompute, its live parents' included:
    restrict the live source and the held record keeps the old readers, so it's looser than its input (the thorough
    property run, second gate pass, 2026-10-02: five failures of `no_looser`, one cause). The right rule: never looser
    than its live parents, and never looser than it is now; subjects and origins kept."""
    from receiptdb.labels import readable_by
    a = led.put_source("Dana's note", "hr://dana", {**L, "subjects": ["person:dana"]})
    c = led.put_source("Eli's ticket", "ticket://eli", {**L, "subjects": ["person:eli"]})
    b = led.put_source("the policy", "wiki://policy", L)
    ac, cc, bc = (led.derive("chunk", t, [s], "split@1") for t, s in (("note", a), ("ticket", c), ("policy", b)))
    summary = led.derive("summary", "all three", [ac, cc, bc], "sum@1")
    led.place_hold("Eli matter", subject="person:eli", reason="litigation")
    led.erase(subject="person:dana", reason="request")
    led.relabel("wiki://policy", {"readers": ["group:hr"], "egress": ["local"]}, "restricted")
    row = led.conn.execute("SELECT acl, egress, subjects FROM records WHERE id = %s", (summary,)).fetchone()
    assert not readable_by(row["acl"], {"group:eng"}), ("the held record is still readable by everyone though its "
                                                        "live source isn't", row["acl"])
    assert row["egress"] == [["local"]], row["egress"]
    assert "person:eli" in row["subjects"] and not any(s.startswith("sha256:") and s == "person:dana" for s in row["subjects"])
