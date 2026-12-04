"""The change feed forks itself after a crash, failover or restore (roadmap M5-10, gap 4; migration 0033): event IDs
continue past the old history's, to at least the database clock in microseconds since 1970 (the first form's floor,
2^32 past the highest ID, is `JUMP`: a lower bound these tests still check), so none is handed out twice, and a cursor
naming an event the restore lost resumes from the last position both histories share (duplicates, never a skip).

A restore is simulated as what it leaves: the events written after its moment gone, the positions stamped after it
gone (the events committed before it, unstamped), the sequence back at the moment's value, and the unlogged state reset
(the incarnation marker empty, the feed's `feed_floor` never-called: `tests.helpers.new_incarnation`). A copy of a
cleanly stopped data directory, restored, keeps the unlogged state and shows only as a PostgreSQL start (migration
0036's `feed_start` naming another start: `tests.helpers.postgres_started`)."""

import json

import psycopg
import pytest

from receiptdb import Ledger
from receiptdb.cli import main
from tests.helpers import DIRECT_DSN, lose_events, new_incarnation, postgres_started, settle

SCHEMA = "receipt_test_feed_fork"
L = {"trust": "verified", "license": "internal"}
JUMP = 2 ** 32


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def write(led, n: int, tag: str) -> None:
    """`n` sources, each retracted: lifecycle events and writes."""
    for i in range(n):
        led.retract_ids([led.put_source(f"{tag} {i}", f"doc://{tag}/{i}", L)], f"withdrawn {tag} {i}")
    settle(led)


def everything(led) -> list[dict]:
    return led.events(ops=None, limit=1000)


def ids(feed) -> list[int]:
    return [e["id"] for e in feed]


def clock_floor(led) -> int:
    """The database clock in microseconds since 1970: a fork's floor is at least this (0033)."""
    return led.conn.execute("SELECT (extract(epoch FROM clock_timestamp()) * 1000000)::bigint AS c").fetchone()["c"]


def snapshot(led) -> dict:
    """What a backup keeps of the feed: the events, the feed's settings rows and the sequence (all stamped first)."""
    everything(led)
    return {"top": led.conn.execute("SELECT max(id) AS m FROM events").fetchone()["m"],
            "settings": {r["key"]: r["value"] for r in led.conn.execute(
                "SELECT key, value FROM settings WHERE key IN ('feed_floor', 'feed_forks')")},
            "sequence": led.conn.execute("SELECT last_value FROM events_id_seq").fetchone()["last_value"]}


def restore_snapshot(led, snap: dict) -> None:
    """A physical restore of `snapshot`: later events gone, the feed's settings and the sequence as they were then."""
    lose_events(led, "id > %s", (snap["top"],))
    led.conn.execute("DELETE FROM settings WHERE key IN ('feed_floor', 'feed_forks')")
    for key, value in snap["settings"].items():
        led.conn.execute("INSERT INTO settings (key, value) VALUES (%s, %s)", (key, value))
    led.conn.execute("SELECT setval(pg_get_serial_sequence('events', 'id'), %s)", (snap["sequence"],))
    new_incarnation(led)


def restore(led, lost: list[int], unstamped: list[int], sequence: int) -> None:
    """What a physical restore to an earlier moment leaves behind (see the module's docstring)."""
    lose_events(led, "id = ANY(%s)", (lost,))
    led.conn.execute("UPDATE events SET feed_seq = NULL WHERE id = ANY(%s)", (unstamped,))
    led.conn.execute("SELECT setval(pg_get_serial_sequence('events', 'id'), %s)", (sequence,))
    new_incarnation(led)


def history(led):
    """Shared events (stamped before the restore's moment), R (committed before it, stamped after: the restore keeps
    them unstamped) and lost ones (written after it). A consumer read all of them before the restore."""
    write(led, 3, "shared")
    shared = ids(everything(led))
    write(led, 2, "restamped")
    restamped = [r["id"] for r in led.conn.execute("SELECT id FROM events WHERE feed_seq IS NULL ORDER BY id")]
    everything(led)  # the lost history stamps R
    write(led, 2, "lost")
    seen = everything(led)
    lost = [i for i in ids(seen) if i not in shared and i not in restamped]
    assert shared and restamped and lost and max(restamped) < min(lost)
    return shared, restamped, lost


def test_a_restore_forks_the_feed_and_lost_cursors_resume_from_the_last_shared_event(led):
    shared, restamped, lost = history(led)
    top = max(restamped)
    restore(led, lost, restamped, top)  # the sequence back where the restored history left it: lost IDs come next
    before = led.conn.execute("SELECT max(feed_seq) AS s FROM events").fetchone()["s"]
    # Nothing recorded yet (`feed_forks()` would record it: it stamps first, as every feed read does)
    assert led.conn.execute("SELECT value FROM settings WHERE key = 'feed_forks'").fetchone() is None

    # A consumer holding the last lost ID, or one in the middle: the feed forks at this read (the stamp forks first),
    # and both resume after the last shared position: R again (duplicates), nothing skipped.
    for cursor in (lost[-1], lost[len(lost) // 2]):
        feed = led.events(after=cursor, ops=None, limit=1000)
        assert ids(feed)[:len(restamped)] == restamped, (cursor, ids(feed))
    forks = led.feed_forks()
    assert len(forks) == 1
    fork = forks[0]
    # The floor: the database clock in microseconds (far past a new ledger's IDs), never below what it held
    assert fork["before_seq"] == before and fork["floor"] >= top + JUMP and fork["floor"] >= clock_floor(led) - 60_000_000
    assert fork["lost_from_id"] == max(shared) + 1
    # The fork's own event, then a write: IDs past every one the lost history handed out
    write(led, 1, "after")
    new = [e for e in everything(led) if e["id"] > top]
    assert new and new[0]["op"] == "feed_fork" and new[0]["id"] == fork["floor"] + 1  # far past every lost ID
    assert new[0]["detail"]["before_seq"] == before and new[0]["detail"]["forced"] is False
    # A cursor on an event of R resumes from its own position (it can't be told from one read after the fork); one on a
    # shared event from its position as always
    after_r = ids(led.events(after=restamped[0], ops=None, limit=1000))
    assert after_r[:len(restamped) - 1] == restamped[1:] and set(ids(new)) <= set(after_r)
    assert ids(led.events(after=shared[-1], ops=None, limit=1000))[:len(restamped)] == restamped


def test_an_archived_cursor_starts_from_the_oldest_event_and_an_unknown_one_too(led):
    shared, restamped, lost = history(led)
    restore(led, lost, restamped, max(restamped))
    everything(led)  # forks
    led.conn.execute("DELETE FROM events WHERE id = %s", (shared[0],))  # archived since (ADR-0008)
    remaining = ids(everything(led))
    assert ids(led.events(after=shared[0], ops=None, limit=1000)) == remaining  # from 0, as before the fork existed
    assert ids(led.events(after=max(remaining) + 10 * JUMP, ops=None, limit=1000)) == remaining  # an ID never handed out
    for out_of_range in (2**63, -2**63 - 1):  # beyond bigint: names no event (the API fuzz found a 500 here)
        assert ids(led.events(after=out_of_range, ops=None, limit=1000)) == remaining


def _archive_everything(led, tmp_path) -> int:
    """Every event aged past the floor and archived; the highest position the feed had handed out."""
    from tests.helpers import days_ago
    everything(led)
    top = led.conn.execute("SELECT max(feed_seq) AS s FROM events").fetchone()["s"]
    led.conn.execute("UPDATE events SET at = now() - interval '400 days'")
    done = led.archive_events(days_ago(led, 300), tmp_path / "all.jsonl")
    assert done["events"] > 0
    assert led.conn.execute("SELECT count(*) AS n FROM events WHERE op <> 'archive'").fetchone()["n"] == 0
    return top


def test_a_lost_cursor_after_an_archive_that_took_the_fork_misses_nothing(led, tmp_path):
    """Migration 0037. A fork's `before_seq` is a position the fork's record keeps. An archive whose cut is past the
    ledger's last event took every row, the stamp numbered from 1 again, and a consumer still holding a cursor the
    restore lost (a poller that hadn't read since, a webhook endpoint whose cursor stood there) resumed from
    `before_seq`, above the new events: served nothing, with no error, until the feed passed it. Now positions carry
    on above the archive's, and the fork's `before_seq` holds only while the fork's own event is present."""
    import httpx

    from tests.helpers import drain, webhook
    shared, restamped, lost = history(led)
    got: list[int] = []

    def handle(request):
        got.extend(e["id"] for e in json.loads(request.content)["events"])
        return httpx.Response(204)
    hook = webhook(led, httpx.Client(transport=httpx.MockTransport(handle)))     # its cursor: the last lost event
    assert led.conn.execute("SELECT value FROM settings WHERE key = 'webhook_cursor'").fetchone()["value"] == str(lost[-1])
    restore(led, lost, restamped, max(restamped))
    led.feed_forks()                                                             # another reader records the fork
    fork = led.feed_forks()[0]
    assert fork["before_seq"] == len(shared) and led._feed_position(lost[-1]) == fork["before_seq"]
    top = _archive_everything(led, tmp_path)
    assert top > fork["before_seq"]
    write(led, 2, "after")
    present = ids(everything(led))
    assert len(present) == 5                                                     # the archive's event and two sources retracted
    low = led.conn.execute("SELECT min(feed_seq) AS s FROM events").fetchone()["s"]
    assert low == top + 1 > fork["before_seq"]                                   # positions carried on
    for cursor in (lost[-1], lost[0], shared[0]):                                # lost ones, and one archived
        assert led._feed_position(cursor) == 0
        assert ids(led.events(after=cursor, ops=None, limit=1000)) == present
    lifecycle = [r["id"] for r in led.conn.execute("SELECT id FROM events WHERE op = 'retract_ids' ORDER BY id")]
    assert drain(hook, led) == len(lifecycle) == 2 and got == lifecycle


def test_a_ledger_whose_positions_restarted_before_0037_serves_a_lost_cursor_everything(led, tmp_path):
    """The repair: a ledger archived empty before migration 0037 has events stamped from 1 again, at or below its
    fork's `before_seq`. Nothing is rewritten: a lost cursor pages from 0 once the fork's own event is gone, so those
    events are served; and the positions after them continue above them."""
    shared, restamped, lost = history(led)
    restore(led, lost, restamped, max(restamped))
    fork = led.feed_forks()[0]
    _archive_everything(led, tmp_path)
    led.conn.execute("DELETE FROM settings WHERE key = 'feed_top'")              # as before 0037: no top kept
    write(led, 1, "after")
    present = ids(everything(led))
    seqs = [r["feed_seq"] for r in led.conn.execute("SELECT feed_seq FROM events ORDER BY feed_seq")]
    assert seqs == [1, 2, 3] and fork["before_seq"] >= 3                         # the damage: positions handed out twice
    assert led.feed_forks() == [fork]                                            # the record as it was written
    assert ids(led.events(after=lost[-1], ops=None, limit=1000)) == present
    write(led, 1, "later")
    assert ids(led.events(after=lost[-1], ops=None, limit=1000))[:3] == present
    assert ids(led.events(after=present[-1], ops=None, limit=1000)) == ids(everything(led))[3:]


def test_a_forks_before_seq_holds_while_its_event_is_present(led, tmp_path):
    """0037's rule changes nothing where the fork's event is still there: an archive of part of the old history leaves
    the lost cursor resuming from `before_seq` when that position remains, and from the oldest remaining otherwise."""
    shared, restamped, lost = history(led)
    restore(led, lost, restamped, max(restamped))
    fork = led.feed_forks()[0]
    led.conn.execute("DELETE FROM events WHERE id = %s", (shared[0],))          # a prefix archived, before the fork
    assert led._feed_position(lost[-1]) == fork["before_seq"]
    assert ids(led.events(after=lost[-1], ops=None, limit=1000))[:len(restamped)] == restamped


def test_forks_stack_and_each_lost_range_resumes_from_its_own_fork(led):
    shared, restamped, lost = history(led)
    restore(led, lost, restamped, max(restamped))
    everything(led)
    first = led.feed_forks()[0]
    write(led, 2, "second")
    second_history = [i for i in ids(everything(led)) if i > first["floor"]]
    keep, gone = second_history[:2], second_history[2:]
    assert gone
    restore(led, gone, [], max(keep) + 32)  # a later restore, the sequence 32 ahead (logged ahead of its use)
    everything(led)
    forks = led.feed_forks()
    assert len(forks) == 2
    second = forks[1]
    assert second["floor"] > max(keep) + 32 and second["floor"] > first["floor"]  # past the sequence's value
    assert second["before_seq"] > first["before_seq"]
    # The first fork's lost cursor still resumes after the first fork's shared position; the second's after the second's
    assert ids(led.events(after=lost[-1], ops=None, limit=1000))[:len(restamped)] == restamped
    resumed = ids(led.events(after=gone[-1], ops=None, limit=1000))
    position = {r["id"]: r["feed_seq"] for r in led.conn.execute("SELECT id, feed_seq FROM events")}
    assert min(position[i] for i in resumed) == second["before_seq"] + 1
    write(led, 1, "third")
    assert min(i for i in ids(everything(led)) if i > second["floor"]) == second["floor"] + 1  # the second fork's event


def test_a_writer_forks_first_through_the_statement_trigger(led):
    """The first INSERT into `events` after a restore forks before its own rows take IDs: no feed reader needed."""
    shared, restamped, lost = history(led)
    restore(led, lost, restamped, max(restamped))
    led.retract_ids([led.put_source("w", "doc://w", L)], "withdrawn")
    fork = led.feed_forks()[0]
    written = led.conn.execute("SELECT id, op FROM events WHERE id > %s ORDER BY id", (max(restamped),)).fetchall()
    assert written[0]["op"] == "feed_fork" and all(r["id"] > fork["floor"] for r in written)
    # Steady state: later writes and reads fork nothing more
    write(led, 3, "steady")
    everything(led)
    assert len(led.feed_forks()) == 1


def restore_clean_copy(led, lost: list[int], unstamped: list[int], sequence: int) -> None:
    """What a copy of a cleanly stopped data directory, restored, leaves behind: `restore`'s rows and sequence, with
    the unlogged state as the copy had it (the incarnation marker and `feed_floor` kept), under a PostgreSQL that
    started since the feed last jumped."""
    lose_events(led, "id = ANY(%s)", (lost,))
    led.conn.execute("UPDATE events SET feed_seq = NULL WHERE id = ANY(%s)", (unstamped,))
    led.conn.execute("SELECT setval(pg_get_serial_sequence('events', 'id'), %s)", (sequence,))
    postgres_started(led)


def test_a_clean_stop_copy_restored_forks_at_its_first_write_and_reuses_no_lost_id(led):
    """The restore harness's clean-stop copy cell (claims row 151): the copy keeps `feed_floor`, so nothing forked the
    feed, and the first event written after the restore took the next ID, one the lost history had handed out: the
    rebuild of the search copy that the key-store check starts as a `receipt` command connects (`rebuild_vectors`),
    before `receipt feed fork` could run, or any write of the application's. The copy is put in place with a PostgreSQL
    start, which the feed reads (0036): the first INSERT into `events` jumps before its rows take IDs."""
    shared, restamped, lost = history(led)
    top = max(restamped)
    floor_before = led.conn.execute("SELECT pg_sequence_last_value('feed_floor') AS v").fetchone()["v"]
    restore_clean_copy(led, lost, restamped, top)
    assert led.conn.execute("SELECT pg_sequence_last_value('feed_floor') AS v").fetchone()["v"] == floor_before == 0
    # Any event: one ReceiptDB logs by itself, as the rebuild does, with no feed read before it
    led.conn.execute("INSERT INTO events (op, detail) VALUES ('rebuild_vectors', '{}')")
    first = led.conn.execute("SELECT min(id) AS m FROM events WHERE id > %s", (top,)).fetchone()["m"]
    assert first > max(lost), (first, lost)  # before the fix: top + 1, the first lost event's ID
    fork = led.feed_forks()[0]
    assert first > fork["floor"] + 1 >= clock_floor(led) - 60_000_000
    assert fork["lost_from_id"] == max(shared) + 1 and fork["floor"] >= max(lost)
    feed = [e for e in everything(led) if e["id"] > top]
    assert [e["op"] for e in feed] == ["feed_fork", "rebuild_vectors"] and feed[0]["id"] == fork["floor"] + 1
    # A consumer holding a lost event's ID resumes from the last shared position: R again, nothing skipped
    assert ids(led.events(after=lost[-1], ops=None, limit=1000))[:len(restamped)] == restamped
    # Once: later writes and reads under this PostgreSQL fork nothing more
    write(led, 2, "steady")
    assert len(led.feed_forks()) == 1


def test_a_clean_stop_copy_restored_forks_at_a_feed_read_or_the_watch_too(led, caplog):
    """A feed reader that comes before any write records the fork before it stamps, and the watch's fork (the server's,
    at the PostgreSQL start it notices) does the same off the requests' path; each once."""
    from contextlib import contextmanager

    from receiptdb import incarnation, pooling
    from tests.helpers import DSN
    shared, restamped, lost = history(led)
    restore_clean_copy(led, lost, restamped, max(restamped))
    feed = led.events(after=lost[-1], ops=None, limit=1000)  # a reader first
    assert ids(feed)[:len(restamped)] == restamped and feed[len(restamped)]["op"] == "feed_fork"
    assert len(led.feed_forks()) == 1

    @contextmanager
    def connect():
        with pooling.connect(DSN, autocommit=True) as conn:
            yield conn
    assert incarnation.fork_feeds(connect, [led.schema()]) == 0  # forked for this start already
    postgres_started(led)  # another start: a planned restart, which nothing tells from a restored copy
    # One INFO line for the ledger and no warning: the unlogged state was kept, so only the start differs
    with caplog.at_level("INFO", logger="receiptdb.incarnation"):
        assert incarnation.fork_feeds(connect, [led.schema()]) == 1
    told = [r for r in caplog.records if f"schema {led.schema()} forked" in r.getMessage()]
    assert [r.levelname for r in told] == ["INFO"] and "at a PostgreSQL start" in told[0].getMessage()
    assert not [r for r in caplog.records if r.levelname == "WARNING"]
    caplog.clear()
    new_incarnation(led)  # the unlogged state reset (a crash, a failover, a physical restore): a warning, as before
    with caplog.at_level("INFO", logger="receiptdb.incarnation"):
        assert incarnation.fork_feeds(connect, [led.schema()]) == 1
    told = [r for r in caplog.records if f"schema {led.schema()} forked" in r.getMessage()]
    assert [r.levelname for r in told] == ["WARNING"] and "new database incarnation" in told[0].getMessage()
    write(led, 1, "after")
    forks = led.feed_forks()
    assert len(forks) == 3 and forks[1]["floor"] > forks[0]["floor"] and forks[2]["floor"] > forks[1]["floor"]
    assert max(ids(everything(led))) > forks[2]["floor"]


def test_two_writers_after_a_postgres_start_jump_once_and_dont_wait(led, other):
    """GA-3 holds for the start's jump as for a new incarnation's: a writer's open transaction that made it holds no
    other writer, and the second finds it made."""
    write(led, 1, "before")
    postgres_started(led)
    with led.conn.transaction():
        led.put_source("a", "doc://a", L)
        other.conn.execute("INSERT INTO events (op, detail) VALUES ('test', '{}')")
    assert len(led.feed_forks()) == 1
    floor = led.feed_forks()[0]["floor"]
    new = [r["id"] for r in led.conn.execute("SELECT id FROM events WHERE id > %s", (floor,))]
    assert len(new) == len(set(new)) >= 3  # the fork's own event and both writers'


def test_a_forced_fork_is_the_starts_fork_too(led):
    """`receipt feed fork` after a restored copy (the step this page asked for before 0036) leaves no second fork to
    make: it marks the feed forked for this PostgreSQL start."""
    write(led, 1, "before")
    postgres_started(led)
    assert led.fork_feed(force=True) is not None
    write(led, 1, "after")
    assert len(led.feed_forks()) == 1


def test_writers_through_a_transaction_pooler_after_a_postgres_start_fork_once(led, monkeypatch):
    """The start's jump through a real PgBouncer in transaction mode (its four backends shared by eight writers): the
    jump's lock is a session lock taken and released inside one statement, so it never stays with a pooled backend;
    one fork, no ID twice, every write past the floor."""
    import os
    import threading

    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    pooled = os.environ.get("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
    if not pooled:
        pytest.skip("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN not set")
    monkeypatch.setenv("RECEIPTDB_POOLER", "transaction")
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DIRECT_DSN)
    monkeypatch.setenv("RECEIPTDB_POOL_SIZE", "8")
    monkeypatch.setenv("RECEIPTDB_INCARNATION_CHECK_SECONDS", "3600")  # the writers' own triggers, not the watch
    write(led, 2, "before")
    top = led.conn.execute("SELECT max(id) AS m FROM events").fetchone()["m"]
    errors = []
    with TestClient(create_app(dsn=pooled, schema=SCHEMA, api_key="k")) as api:
        api.headers["Authorization"] = "Bearer k"
        assert api.get("/ready").status_code == 200
        postgres_started(led)
        go = threading.Barrier(8)

        def worker(w):
            go.wait()
            for i in range(4):
                r = api.post("/v1/sources", json={"uri": f"doc://start/{w}/{i}", "text": f"writer {w} {i}", "labels": L})
                if r.status_code != 200:
                    errors.append((r.status_code, r.text[:200]))
        threads = [threading.Thread(target=worker, args=(w,)) for w in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    assert not errors, errors[:3]
    forks = led.feed_forks()
    assert len(forks) == 1, forks
    new = [r["id"] for r in led.conn.execute("SELECT id FROM events WHERE id > %s", (top,))]
    assert len(new) == len(set(new)) == 33 and min(new) == forks[0]["floor"] + 1  # the fork's event and 32 writes
    assert led.conn.execute("SELECT count(*) AS n FROM pg_locks WHERE locktype = 'advisory' AND classid = "
                            "hashtext('receiptdb:feed_jump')::oid").fetchone()["n"] == 0


def test_the_webhook_schedulers_bare_ledger_forks_before_it_delivers(led):
    """A webhook round reads the feed through `Ledger(conn)` with no hook of its own: the stamp forks first, and the
    receiver gets R again (it may have had them from the lost history) and then what follows, never a reused ID."""
    import httpx

    from receiptdb import webhooks
    from tests.helpers import WEBHOOK_SECRET, deliver, webhook
    led.conn.execute("DELETE FROM settings WHERE key LIKE 'webhook_cursor%%'")
    write(led, 2, "shared")
    got: list[int] = []

    def handle(request):
        assert webhooks.verify(WEBHOOK_SECRET, request.content, request.headers)
        got.extend(e["id"] for e in json.loads(request.content)["events"])
        return httpx.Response(204)
    hook = webhook(led, httpx.Client(transport=httpx.MockTransport(handle)))  # its cursor: the feed's end now
    write(led, 2, "restamped")
    restamped = [r["id"] for r in led.conn.execute("SELECT id, op FROM events WHERE feed_seq IS NULL ORDER BY id")]
    everything(led)
    write(led, 1, "lost")
    lost = [r["id"] for r in led.conn.execute("SELECT id FROM events WHERE id > %s", (max(restamped),))]
    restore(led, lost, restamped, max(restamped))
    while deliver(hook, led).outcome == "sent":
        pass
    assert len(led.feed_forks()) == 1
    from receiptdb.ledger import LIFECYCLE_OPS
    lifecycle = [r["id"] for r in led.conn.execute("SELECT id FROM events WHERE id = ANY(%s) AND op = ANY(%s)",
                                                   (restamped, list(LIFECYCLE_OPS)))]
    assert lifecycle and got[:len(lifecycle)] == lifecycle and not set(got) & set(lost)
    # The default target (lifecycle operations) gets the fork's event too (FZ-12): the receiver learns the feed forked
    fork = next(r for r in led.conn.execute("SELECT id, op FROM events WHERE op = 'feed_fork'"))
    assert fork["id"] in got


def test_a_default_consumer_is_told_the_feed_forked(led):
    """FZ-12: `feed_fork` is in the default feed (the lifecycle operations), so a `GET /v1/events` poller and a webhook
    with no `ops` filter, holding events from a history a restore lost, see the fork's event with the IDs that history
    could have handed out, and can reconcile; `ops=retract` still leaves it out."""
    from fastapi.testclient import TestClient

    from receiptdb.ledger import LIFECYCLE_OPS
    from receiptdb.server import create_app
    assert "feed_fork" in LIFECYCLE_OPS
    shared, restamped, lost = history(led)
    restore(led, lost, restamped, max(restamped))
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as api:
        h = {"Authorization": "Bearer k"}
        body = api.get("/v1/events", params={"after": lost[-1], "limit": 1000}, headers=h).json()
        forks = [e for e in body["events"] if e["op"] == "feed_fork"]
        assert len(forks) == 1, body["events"]
        detail = forks[0]["detail"]
        assert detail["lost_from_id"] == max(shared) + 1 and detail["floor"] >= max(lost)
        assert all(e["op"] in LIFECYCLE_OPS for e in body["events"])
        only = api.get("/v1/events", params={"after": lost[-1], "ops": "retract", "limit": 1000}, headers=h).json()
        assert not any(e["op"] == "feed_fork" for e in only["events"])
    assert [e["op"] for e in led.events(after=lost[-1], limit=1000)].count("feed_fork") == 1  # the library's default


def test_the_cli_forks_before_it_writes_and_feed_fork_forks_by_hand(led, capsys):
    shared, restamped, lost = history(led)
    restore(led, lost, restamped, max(restamped))
    led.put_source("to withdraw", "doc://cli", L)  # (forks: a write)
    n = len(led.feed_forks())
    new_incarnation(led)  # a second restore, then the command line's write
    main(["--schema", SCHEMA, "retract", "doc://cli", "--reason", "withdrawn", "--no-wait"])
    capsys.readouterr()
    forks = led.feed_forks()
    assert len(forks) == n + 1
    retract = led.conn.execute("SELECT id FROM events WHERE op = 'retract' ORDER BY id DESC LIMIT 1").fetchone()["id"]
    assert retract > forks[-1]["floor"]
    # By hand (a pg_dump restore that carried the marker): a fork whatever the marker says, logged as forced
    main(["--schema", SCHEMA, "feed", "fork", "--json"])
    out = json.loads(capsys.readouterr().out)
    assert out["schema"] == led.schema() and out["floor"] > forks[-1]["floor"]
    assert len(led.feed_forks()) == n + 2
    event = led.conn.execute("SELECT detail FROM events WHERE op = 'feed_fork' ORDER BY id DESC LIMIT 1").fetchone()
    assert event["detail"]["forced"] is True and event["detail"]["floor"] == out["floor"]
    main(["--schema", SCHEMA, "feed", "fork"])
    assert "forked the change feed" in capsys.readouterr().out


def test_the_fork_commits_locally_and_the_trigger_keeps_the_writers_durability(led, monkeypatch):
    """D8: the fork's own transaction (the watch's, the CLI's) commits with synchronous_commit = local; a writer's
    statement trigger forks inside the writer's transaction without lowering its commit."""
    led.put_source("first", "doc://first", L)  # an ID handed out: a new marker forks
    new_incarnation(led)
    with led.conn.transaction():
        assert led.fork_feed() is not None
        assert led.conn.execute("SELECT current_setting('synchronous_commit') AS s").fetchone()["s"] == "local"
    assert led.fork_feed() is None  # forked for this marker already
    new_incarnation(led)
    # Outside a transaction, on the ledger's autocommit connection: the one statement, no BEGIN and COMMIT around it
    # (one round trip, not three); its local setting ends with its implicit transaction
    before = led.conn.execute("SELECT current_setting('synchronous_commit') AS s").fetchone()["s"]
    assert led.conn.autocommit and before != "local"
    with monkeypatch.context() as m:
        m.setattr(led.conn, "transaction", lambda *a, **k: pytest.fail("a transaction opened for the fork's one statement"))
        assert led.fork_feed() is not None
    assert led.conn.execute("SELECT current_setting('synchronous_commit') AS s").fetchone()["s"] == before
    new_incarnation(led)
    with led.conn.transaction():
        setting = led.conn.execute("SELECT current_setting('synchronous_commit') AS s").fetchone()["s"]
        led.put_source("durable", "doc://durable", L)
        assert led.conn.execute("SELECT current_setting('synchronous_commit') AS s").fetchone()["s"] == setting


def test_a_new_ledger_doesnt_fork_and_its_ids_start_small(led):
    led.put_source("first", "doc://first", L)
    assert not led.feed_forks()
    assert led.conn.execute("SELECT max(id) AS m FROM events").fetchone()["m"] < 100


def test_the_api_feed_and_status_after_a_fork(led):
    """`GET /v1/events?after=<a lost ID>` resumes from the shared position; `/v1/status` reports replication as
    booleans and counts."""
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    shared, restamped, lost = history(led)
    restore(led, lost, restamped, max(restamped))
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as api:
        h = {"Authorization": "Bearer k"}
        body = api.get("/v1/events", params={"after": lost[-1], "ops": "all", "limit": 1000}, headers=h).json()
        assert [e["id"] for e in body["events"]][:len(restamped)] == restamped
        assert body["next_after"] > JUMP
        status = api.get("/v1/status", headers=h).json()
        assert isinstance(status["database"]["replication"]["standbys"], int)


def test_restoring_one_backup_twice_reuses_no_id_of_the_first_restores_history(led):
    """Fable B1: the second restore of the same state knows nothing of the first's fork, so 2^32 past its own IDs is
    the first fork's floor again; the clock floor (microseconds since 1970) puts the second fork past every ID the
    first restore's history handed out. A cursor from that history resumes from the shared position."""
    write(led, 2, "shared")
    snap = snapshot(led)
    restore_snapshot(led, snap)
    write(led, 2, "first history")
    first_floor = led.feed_forks()[0]["floor"]
    first_history = [i for i in ids(everything(led)) if i > snap["top"]]
    assert min(first_history) == first_floor + 1
    restore_snapshot(led, snap)                                         # the same backup again
    write(led, 1, "second history")
    forks = led.feed_forks()
    assert len(forks) == 1                                              # the first fork isn't in this backup
    assert forks[0]["floor"] > max(first_history)
    second_history = [i for i in ids(everything(led)) if i > snap["top"]]
    assert not set(second_history) & set(first_history)
    shared_seq = led.conn.execute("SELECT max(feed_seq) AS s FROM events WHERE id <= %s", (snap["top"],)).fetchone()["s"]
    assert forks[0]["before_seq"] == shared_seq
    assert ids(led.events(after=first_history[-1], ops=None, limit=1000)) == second_history  # nothing shared missed


def test_a_restore_to_before_an_earlier_fork_reuses_no_id_and_both_lost_histories_resume(led):
    """Fable B1: fork 1 (a crash), history 1, fork 2 (another crash), history 2, then a restore to before fork 1: both
    histories are lost, neither's IDs are handed out again, and cursors from either page from the shared position."""
    write(led, 2, "shared")
    snap = snapshot(led)
    new_incarnation(led)                            # a crash: fork 1
    write(led, 2, "history one")
    one = [i for i in ids(everything(led)) if i > snap["top"]]
    new_incarnation(led)                            # another: fork 2
    write(led, 2, "history two")
    two = [i for i in ids(everything(led)) if i > max(one)]
    assert len(led.feed_forks()) == 2 and one and two
    restore_snapshot(led, snap)                                         # to before fork 1
    write(led, 1, "after the restore")
    after = [i for i in ids(everything(led)) if i > snap["top"]]
    forks = led.feed_forks()
    assert len(forks) == 1 and forks[0]["floor"] > max(two)
    assert not set(after) & (set(one) | set(two))
    for cursor in (one[0], one[-1], two[0], two[-1]):
        assert ids(led.events(after=cursor, ops=None, limit=1000)) == after, cursor


def test_a_clock_behind_the_ids_forks_past_them_and_says_so(led):
    """The floor's second term: with the sequence ahead of the clock (a host whose clock is behind, or IDs from a host
    whose clock was ahead), the fork still continues past every ID held, flags `clock_behind` and warns; never refuses."""
    write(led, 1, "before")
    ahead = clock_floor(led) + 10 ** 12  # about 11.6 days ahead
    led.conn.execute("SELECT setval(pg_get_serial_sequence('events', 'id'), %s)", (ahead,))
    notices: list[str] = []
    led.conn.add_notice_handler(lambda d: notices.append(d.message_primary or ""))
    new_incarnation(led)
    write(led, 1, "after")
    fork = led.feed_forks()[-1]
    assert fork["floor"] == ahead + 1 and fork["clock_behind"] is True
    event = led.conn.execute("SELECT id, detail FROM events WHERE op = 'feed_fork' ORDER BY id DESC LIMIT 1").fetchone()
    assert event["id"] == ahead + 2 and event["detail"]["clock_behind"] is True
    assert any("clock behind event IDs" in n for n in notices), notices


# -- the fork off the writer's transaction (the RC1 gate's GA-3 to GA-6, and their design notes) --

@pytest.fixture
def other():
    """A second session on the ledger, with a lock timeout of a second: waiting on the first one fails fast."""
    conn = Ledger.connect(schema=SCHEMA)
    conn.conn.execute("SET lock_timeout = '1s'")
    yield conn
    conn.close()


def _advisory_locks(led, pid: int) -> int:
    """The fork's advisory locks (the jump's, the feed's, the marker's claim) that session `pid` holds."""
    return led.conn.execute(
        """SELECT count(*) AS n FROM pg_locks WHERE locktype = 'advisory' AND pid = %s
             AND classid::bigint IN (SELECT hashtext(k)::bigint & 4294967295 FROM unnest(
                 ARRAY['receiptdb:feed', 'receiptdb:feed_jump', 'receiptdb:incarnation']) k)""", (pid,)).fetchone()["n"]


def test_a_writers_open_transaction_after_a_new_incarnation_holds_no_other_session(led, other):
    """GA-3: the first writer after a crash, failover or restore makes the jump in its statement and holds nothing for
    it: another writer, a feed reader and the watch's read of the marker go on while its transaction is open; the fork
    is recorded once, by the reader, and the writer's events, committed later, come after the fork's event."""
    from receiptdb import incarnation, pooling
    from tests.helpers import DSN
    write(led, 2, "before")
    top = led.conn.execute("SELECT max(id) AS m FROM events").fetchone()["m"]
    new_incarnation(led)
    pid = led.conn.execute("SELECT pg_backend_pid() AS p").fetchone()["p"]
    with led.conn.transaction():
        first = led.put_source("first writer", "doc://first", L)
        assert _advisory_locks(led, pid) == 0  # the jump's lock released, the feed's never taken
        other.put_source("second writer", "doc://second", L)  # LockNotAvailable after a second if it waited
        assert other.events(ops=None, limit=1000)  # the stamp records the writer's jump
        with pooling.connect(DSN, autocommit=True) as conn:
            conn.execute("SET lock_timeout = '1s'")
            assert incarnation.current(conn, led.schema(), led.schema()) is not None
        forks = other.feed_forks()
        assert len(forks) == 1 and forks[0]["floor"] > top
    settle(led)
    feed = everything(led)
    after = [e for e in feed if e["id"] > top]
    assert after[0]["op"] == "feed_fork" and after[0]["id"] == forks[0]["floor"] + 1
    assert all(e["id"] > forks[0]["floor"] for e in after)
    assert first in {e["record_id"] for e in after}  # the first writer's events, stamped after it committed
    assert len(led.feed_forks()) == 1


def test_two_writers_after_a_new_incarnation_dont_wait_on_each_others_jump(led, other):
    """GA-5: the jump takes no lock a writer keeps, so a second writer holding a row the first one then needs isn't
    waiting on the first (the cycle the fork's transaction lock made, 40P01)."""
    a = led.put_source("a", "doc://a", L)
    b = led.put_source("b", "doc://b", L)
    everything(led)
    new_incarnation(led)
    with led.conn.transaction():
        led.retract_ids([a], "first")  # the jump
        with other.conn.transaction():
            other.conn.execute("SELECT 1 FROM records WHERE id = %s FOR UPDATE", (b,))
            other.retract_ids([b], "second")  # would wait on the first writer's fork, holding b
        led.conn.execute("SELECT 1 FROM records WHERE id = %s FOR UPDATE", (b,))
    assert len(led.feed_forks()) == 1


def test_the_jumps_lock_is_released_when_the_jump_fails(led, other):
    """The jump's session lock is released before it returns, on an error too (a lock timeout or a cancel in the
    middle of the jump, or one while it waited for the lock): a pooled connection that failed one jump doesn't hold
    every later one."""
    led.put_source("before", "doc://before", L)
    new_incarnation(led)
    def held() -> int:  # by any session: behind a transaction pooler the jump's backend isn't this session's next one
        return led.conn.execute(
            """SELECT count(*) AS n FROM pg_locks WHERE locktype = 'advisory' AND objsubid = 2
                 AND classid = hashtext('receiptdb:feed_jump')::oid AND objid = hashtext(%s)::oid""",
            (led.schema(),)).fetchone()["n"]

    with other.conn.transaction():
        other.conn.execute("LOCK TABLE events IN ACCESS EXCLUSIVE MODE")  # the jump holds its lock and reads `events`
        for setting, error in (("lock_timeout", psycopg.errors.LockNotAvailable),
                               ("statement_timeout", psycopg.errors.QueryCanceled)):
            with pytest.raises(error), led.conn.transaction():
                led.conn.execute(f"SET LOCAL {setting} = '200ms'")
                led.conn.execute("SELECT receiptdb_feed_jump()")
            assert held() == 0
    # Another session's jump under way: the error comes while waiting for its lock. A direct connection holds it (a
    # session lock taken through a transaction pooler stays with whichever backend ran the statement).
    with psycopg.connect(DIRECT_DSN, autocommit=True) as holder:
        holder.execute("SELECT pg_advisory_lock(hashtext('receiptdb:feed_jump'), hashtext(%s))", (led.schema(),))
        with pytest.raises(psycopg.errors.QueryCanceled), led.conn.transaction():
            led.conn.execute("SET LOCAL statement_timeout = '200ms'")
            led.conn.execute("SELECT receiptdb_feed_jump()")
        assert held() == 1  # the holder's alone
        holder.execute("SELECT pg_advisory_unlock_all()")  # released now: a closed session's lock goes a moment later
    assert led.conn.execute("SELECT pg_sequence_last_value('feed_floor') AS v").fetchone()["v"] is None
    led.put_source("after", "doc://after", L)
    assert len(led.feed_forks()) == 1


def test_a_ledger_restored_to_before_its_first_event_forks_too(led):
    """A backup taken before a ledger's first event, restored after consumers read events 1, 2, 3 of the history it
    lost: the event sequence was never called, and the feed forks all the same, so those IDs aren't handed out again
    (found by a real `pg_basebackup` restore; a new ledger never reaches the jump: the migration marks it current)."""
    assert led.conn.execute("SELECT is_called AS c FROM events_id_seq").fetchone()["c"] is False
    new_incarnation(led)
    floor = clock_floor(led)
    led.put_source("first", "doc://first", L)
    feed = everything(led)
    assert feed[0]["op"] == "feed_fork" and min(ids(feed)) > floor
    forks = led.feed_forks()
    assert len(forks) == 1 and forks[0]["before_seq"] == 0 and forks[0]["lost_from_id"] == 1
    assert ids(led.events(after=2, ops=None, limit=1000)) == ids(feed)  # a lost history's cursor: from the start


def test_the_watch_leaves_a_ledger_whose_feed_lock_is_held_and_forks_the_rest(led):
    """GA-4: the watch never waits on one ledger: a feed reader's open transaction holding the feed lock (the audit
    chain's round, say) leaves that ledger to it, and the other ledgers of the batch are forked at once."""
    import time
    from contextlib import contextmanager

    from receiptdb import incarnation, pooling
    from tests.helpers import DSN
    second = Ledger.connect(schema=SCHEMA + "_b")
    try:
        second.init_schema(reset=True)
        for ledger in (led, second):
            write(ledger, 1, "before")
            new_incarnation(ledger)

        @contextmanager
        def connect():
            with pooling.connect(DSN, autocommit=True) as conn:
                conn.execute("SET lock_timeout = '5s'")
                yield conn
        with led.conn.transaction():
            led.conn.execute("SELECT pg_advisory_xact_lock(hashtext('receiptdb:feed'), hashtext(%s))", (led.schema(),))
            started = time.monotonic()
            forked = incarnation.fork_feeds(connect, [led.schema(), second.schema()])
            assert time.monotonic() - started < 2
        assert forked == 1 and len(second.feed_forks()) == 1
        assert led.conn.execute("SELECT pg_sequence_last_value('feed_floor') AS v").fetchone()["v"] is None
        assert len(led.feed_forks()) == 1  # the first reader forks it
    finally:
        second.close()


def test_a_ledger_locked_in_the_watchs_batch_costs_the_ledgers_before_it_nothing(led, caplog):
    """GG-6: one ledger of the watch's batch can't be forked now (its `settings` locked by a migration, or the ledger
    going away). The watch waits `FORK_LOCK_MS` for it, 0036's function answers `skipped` for that ledger alone, and
    the statement goes on: the ledger forked before it in the same statement keeps its record, its count and its
    line in the log, a warning after a new incarnation. (Raised, the lock's timeout undid that record with the
    statement; the jump stayed, so the ledger read again was recorded with no line and counted as nothing.) The
    locked ledger forks at its next write or read."""
    import logging
    from contextlib import contextmanager

    from receiptdb import incarnation, pooling
    from tests.helpers import DSN
    busy = Ledger.connect(schema=SCHEMA + "_busy")
    busy.init_schema(reset=True)
    write(busy, 1, "before")
    write(led, 1, "before")
    busy.events(ops=None, limit=1000)
    led.events(ops=None, limit=1000)
    new_incarnation(busy)
    new_incarnation(led)

    @contextmanager
    def connect():
        with pooling.connect(DSN, autocommit=True) as conn:
            yield conn
    holder = psycopg.connect(DSN)
    try:
        holder.execute(f"LOCK TABLE {busy.schema()}.settings IN ACCESS EXCLUSIVE MODE")
        with caplog.at_level(logging.INFO, logger="receiptdb.incarnation"):
            assert incarnation.fork_feeds(connect, [led.schema(), busy.schema()]) == 1
        said = {r.levelname: r.getMessage() for r in caplog.records}
        assert f"the change feed of schema {led.schema()} forked after a new database incarnation" in said["WARNING"]
        assert f"schema {busy.schema()} wasn't forked by the watch" in said["INFO"] and "lock timeout" in said["INFO"]
        assert len(led.feed_forks()) == 1
    finally:
        holder.rollback()
        holder.close()
    try:
        assert len(busy.feed_forks()) == 1  # its next read
    finally:
        busy.close()


def test_a_fork_skipped_after_its_jump_reuses_no_id_and_is_recorded_once_at_the_next_read(led, caplog):
    """GG-6, the subtransaction's edge (Fable's read): the watch's fork is stopped after its jump (`settings` locked
    against writes only, so the reads and the jump pass and the record waits). The answer is `skipped`; the jump stays,
    sequences being outside any transaction, and the record and the `feed_fork` event are undone with the
    subtransaction, with no advisory lock left. Nothing is lost by that (GG-1): the next write takes an ID past the
    floor, the next read records the one fork, its event at the ID the jump kept, and no ID is used twice."""
    import logging
    from contextlib import contextmanager

    from receiptdb import incarnation, pooling
    from tests.helpers import DSN
    write(led, 1, "before")
    everything(led)
    postgres_started(led)
    seq = "SELECT last_value AS v FROM events_id_seq"
    held = len(led.feed_forks())  # the first start's fork, recorded
    was = led.conn.execute(seq).fetchone()["v"]
    postgres_started(led)

    @contextmanager
    def connect():
        with pooling.connect(DSN, autocommit=True) as conn:
            yield conn
    holder = psycopg.connect(DSN)
    try:
        holder.execute(f"LOCK TABLE {led.schema()}.settings IN SHARE MODE")
        with caplog.at_level(logging.INFO, logger="receiptdb.incarnation"):
            assert incarnation.fork_feeds(connect, [led.schema()]) == 0
        assert [r.levelname for r in caplog.records] == ["INFO"] and "lock timeout" in caplog.records[0].getMessage()
        floor = led.conn.execute("SELECT last_value AS v FROM feed_floor").fetchone()["v"]
        assert led.conn.execute(seq).fetchone()["v"] == floor + 1 > was  # the jump was made, and stays
        row = led.conn.execute("SELECT value FROM settings WHERE key = 'feed_forks'").fetchone()
        assert len(json.loads(row["value"])) == held  # its record undone
        assert not led.conn.execute("SELECT 1 FROM events WHERE id > %s", (was,)).fetchone()
        assert not led.conn.execute("SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND pid <> pg_backend_pid() "
                                    "AND classid = hashtext('receiptdb:feed')::oid").fetchone()
    finally:
        holder.rollback()
        holder.close()
    write(led, 1, "after")
    forks = led.feed_forks()
    assert len(forks) == held + 1 and forks[-1]["floor"] == floor
    after = [e for e in everything(led) if e["id"] > was]
    assert after[0]["op"] == "feed_fork" and after[0]["id"] == floor + 1
    assert len(ids(after)) == len(set(ids(after))) and min(ids(after)) > floor


def test_an_error_the_watch_doesnt_expect_skips_its_ledger_alone_and_is_a_warning(led, caplog):
    """GG-6 (Fable's read): `skipped` catches every error but a cancel, so one that is neither a lock nor a removal
    (here a constraint the fork's event breaks; a corrupt index or a full disk the same way) mustn't read as "locked,
    its next write will": the answer carries the SQLSTATE and the watch logs a warning naming it. The other ledger of
    the statement is forked all the same, and the broken one forks once the error is gone."""
    import logging
    from contextlib import contextmanager

    from receiptdb import incarnation, pooling
    from tests.helpers import DSN
    broken = Ledger.connect(schema=SCHEMA + "_broken")
    broken.init_schema(reset=True)
    try:
        write(broken, 1, "before")
        write(led, 1, "before")
        postgres_started(broken)
        postgres_started(led)
        broken.conn.execute("ALTER TABLE events ADD CONSTRAINT no_fork CHECK (op <> 'feed_fork') NOT VALID")

        @contextmanager
        def connect():
            with pooling.connect(DSN, autocommit=True) as conn:
                yield conn
        with caplog.at_level(logging.INFO, logger="receiptdb.incarnation"):
            assert incarnation.fork_feeds(connect, [broken.schema(), led.schema()]) == 1
        said = [(r.levelname, r.getMessage()) for r in caplog.records]
        assert [level for level, _ in said] == ["WARNING", "INFO"], said
        assert f"schema {broken.schema()} wasn't forked by the watch" in said[0][1] and "SQLSTATE 23514" in said[0][1]
        assert f"schema {led.schema()} forked at a PostgreSQL start" in said[1][1]
        broken.conn.execute("ALTER TABLE events DROP CONSTRAINT no_fork")
        assert incarnation.fork_feeds(connect, [broken.schema(), led.schema()]) == 0  # its jump was made: recorded only
        assert len(broken.feed_forks()) == 1
    finally:
        broken.close()


def test_the_watchs_statement_takes_a_subtransaction_id_only_for_a_ledger_it_forks(led):
    """GG-6's cost (Fable's read): 0036's fork runs in a subtransaction. One that writes nothing takes no transaction
    ID, so the watch's pass over ledgers with nothing due takes none, not even the statement's own; a ledger forked
    takes one. `FORK_BATCH` a statement stays under the 64 a backend keeps before its snapshots overflow."""
    from receiptdb import incarnation
    from tests.helpers import DSN
    assert incarnation.FORK_BATCH <= 64
    other = Ledger.connect(schema=SCHEMA + "_second")
    other.init_schema(reset=True)
    count = ("SELECT s.subxact_count AS n, s.subxact_overflowed AS over, pg_current_xact_id_if_assigned() AS xid "
             "FROM pg_stat_get_backend_idset() AS b, pg_stat_get_backend_subxact(b) AS s "
             "WHERE pg_stat_get_backend_pid(b) = pg_backend_pid()")
    try:
        write(other, 1, "before")
        write(led, 1, "before")
        postgres_started(other)
        postgres_started(led)
        with psycopg.connect(DSN, row_factory=psycopg.rows.dict_row) as conn:
            if conn.info.server_version < 160000:  # pg_stat_get_backend_subxact is PostgreSQL 16's
                return
            assert incarnation._fork(conn, [led.schema(), other.schema()]) == 2
            took = conn.execute(count).fetchone()
            assert took["n"] == 2 and not took["over"]
            conn.commit()
            assert incarnation._fork(conn, [led.schema(), other.schema()]) == 0
            took = conn.execute(count).fetchone()
            assert took["n"] == 0 and took["xid"] is None
    finally:
        other.close()


def _drop_order(conn, schema: str) -> list[str]:
    """The order DROP SCHEMA CASCADE locks the relations a fork touches in: `pg_depend`'s rows for the schema as its
    index gives them (equal keys by heap position). Creation order where the catalog's free space was never reused;
    after schemas were dropped and made again it is any order (met on this suite's own database: `incarnation`,
    `feed_floor`, `feed_start` before `events_id_seq`, `events`, `settings`)."""
    return [r["relname"] for r in conn.execute(
        "SELECT c.relname FROM pg_depend d JOIN pg_class c ON d.classid = 'pg_class'::regclass AND c.oid = d.objid "
        "WHERE d.refclassid = 'pg_namespace'::regclass AND d.refobjid = %s::regnamespace "
        "AND c.relname IN ('events_id_seq', 'events', 'settings', 'feed_floor', 'feed_start') ORDER BY d.ctid",
        (schema,))]


def _recorded(led) -> int:
    """How many forks the ledger's `feed_forks` setting holds, read without `Ledger.feed_forks`, whose stamp records a
    fork due itself: what the watch recorded, not what a reader would."""
    row = led.conn.execute("SELECT value FROM settings WHERE key = 'feed_forks'").fetchone()
    return len(json.loads(row["value"])) if row else 0


def _drop_against_the_watch(led, name: str, held: str, release_after: float | None, schemas: list[str],
                            start_gap: float = 0.0) -> dict:
    """One race of `DROP SCHEMA name CASCADE` with the watch's `fork_feeds(schemas)`. Another session holds the
    schema's table `held` (ACCESS SHARE), so the drop stops half way through its locks, whatever its order. The watch
    then starts (`start_gap` seconds later), and the table is released `release_after` seconds after that, or, with
    None, the moment the watch is seen waiting for a lock in the schema: the drop goes on to ask for what the watch
    holds while the watch waits for what the drop holds, the cycle a deadlock is. Answers what each side met: every
    error on the watch's connections, the drop's, the count `fork_feeds` returned and whether the cycle was made."""
    import threading
    import time
    from contextlib import contextmanager

    from receiptdb import incarnation, pooling
    from tests.helpers import DSN
    met: dict = {"watch_errors": [], "drop_errors": [], "forked": [], "cycle": False, "leaked": []}

    @contextmanager
    def connect():
        with pooling.connect(DSN, autocommit=True) as conn:
            try:
                yield conn
            except Exception as e:  # noqa: BLE001 - recorded for the test, raised on as the watch would see it
                met["watch_errors"].append(e)
                raise
            finally:
                if not conn.broken and conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE:
                    met["leaked"].append(conn.execute("SHOW lock_timeout").fetchone()[0])  # transaction-local: gone

    pids: dict = {}

    def drop():
        try:
            with psycopg.connect(DSN, autocommit=True) as conn:
                pids["drop"] = conn.info.backend_pid
                conn.execute(f"DROP SCHEMA {name} CASCADE")
        except Exception as e:  # noqa: BLE001 - the test's subject
            met["drop_errors"].append(e)

    waiting = ("SELECT l.pid FROM pg_locks l JOIN pg_class c ON c.oid = l.relation JOIN pg_namespace n "
               "ON n.oid = c.relnamespace WHERE n.nspname = %s AND NOT l.granted AND l.locktype = 'relation'")
    holder = psycopg.connect(DSN)
    dropper = threading.Thread(target=drop)
    watch = threading.Thread(target=lambda: met["forked"].append(incarnation.fork_feeds(connect, schemas)))
    try:
        holder.execute(f"LOCK TABLE {name}.{held} IN ACCESS SHARE MODE")
        dropper.start()
        deadline = time.monotonic() + 10
        while not led.conn.execute(waiting, (name,)).fetchall():
            assert time.monotonic() < deadline, "the drop never reached the held table"
            time.sleep(0.01)
        time.sleep(start_gap)
        watch.start()
        if release_after is None:
            while watch.is_alive() and time.monotonic() < deadline:
                if any(r["pid"] != pids["drop"] for r in led.conn.execute(waiting, (name,))):
                    met["cycle"] = True  # the watch waits for the drop's lock; released, the drop asks for the watch's
                    break
                time.sleep(0.005)
        else:
            time.sleep(release_after)
    finally:
        holder.rollback()
        holder.close()
        dropper.join(30)
        if watch.ident is not None:
            watch.join(30)
    met["hung"] = dropper.is_alive() or watch.is_alive()
    return met


@pytest.mark.timing
@pytest.mark.parametrize("due", [False, True])
@pytest.mark.parametrize("held", ["events", "incarnation"])
@pytest.mark.parametrize("remade", [False, True])
def test_a_schema_dropped_while_the_watch_forks_is_dropped_and_the_watch_gives_way(led, due, held, remade):
    """GG-5: removing a tenant while the watch forks the feeds is never a deadlock, the drop's or the watch's. DROP
    SCHEMA locks a ledger's relations in `pg_depend`'s order: the order they were made in on a database whose catalog
    never reused a row's place, any order after schemas were dropped and made again (`remade` makes this one twice
    running, which on a used database puts `feed_floor` before `settings`). So no order a fork reads them in is safe
    by itself; what keeps the drop whole is that the watch waits `FORK_LOCK_MS` for a lock at most, a quarter of
    `deadlock_timeout`, and gives way.
    The drop is stopped half way (another session holds `held`), the watch starts on that ledger and another, and the
    moment it waits for a lock the drop holds the drop is let go, to ask for one the watch holds: the cycle. With
    `events` held and a fork `due` that is `events_id_seq` (or `feed_floor`) against `settings`, in either order.
    Neither side meets a deadlock, the drop is done, and the other ledger's fork is made although its batch gave way.
    (The first form read `feed_floor` in the watch's statement and waited without a limit: one of the two was the
    deadlock's victim, the drop when it was the second to wait.)"""
    from receiptdb import incarnation
    doomed = Ledger.connect(schema=SCHEMA + "_dropped")
    doomed.init_schema(reset=True)
    if remade:
        doomed.init_schema(reset=True)
    write(doomed, 1, "before")
    if due:
        postgres_started(doomed)
    name = doomed.schema()
    doomed.close()
    postgres_started(led)
    before = len(led.feed_forks())
    postgres_started(led)  # `feed_forks` stamped: due again
    met = _drop_against_the_watch(led, name, held, None, [name, led.schema()])
    assert not met["hung"] and not met["drop_errors"], met
    assert not [e for e in met["watch_errors"] if isinstance(e, psycopg.errors.DeadlockDetected)], met
    assert all(incarnation._fork_skipped(e) for e in met["watch_errors"]), met
    assert set(met["leaked"]) <= {"0"}, met  # the watch's lock_timeout ended with each statement's transaction
    assert met["forked"] and met["forked"][0] >= 1 and len(led.feed_forks()) == before + 1, met
    assert led.conn.execute("SELECT to_regnamespace(%s) IS NULL AS gone", (name,)).fetchone()["gone"]


@pytest.mark.timing
def test_drops_racing_the_watch_at_random_moments_never_deadlock(led):
    """GG-5, not one interleaving: twelve drops of a ledger against the watch's fork of it and another, each stopped at
    a table chosen at random (so the drop holds a random part of its locks), let go at a random moment within twice the
    watch's lock wait, the watch started a random moment before or after, the ledger's fork due or not, after a reset
    or a start, the ledger made once or twice (DROP's order: `_drop_order`), in either position of the watch's list.
    Every round: no deadlock on either side, the drop done, nothing hung, the other ledger forked by the watch, no
    lock_timeout left on a connection. The seed is in the failure."""
    import random

    from receiptdb import incarnation
    seed = random.randrange(2 ** 32)
    rng = random.Random(seed)
    orders = set()
    for n in range(12):
        doomed = Ledger.connect(schema=SCHEMA + "_dropped")
        doomed.init_schema(reset=True)
        if rng.random() < 0.5:
            doomed.init_schema(reset=True)
        due = rng.choice([None, postgres_started, new_incarnation])
        if due is not None:
            write(doomed, 1, "before")
            due(doomed)
        name = doomed.schema()
        orders.add(tuple(_drop_order(doomed.conn, name)))
        doomed.close()
        before = len(led.feed_forks())
        postgres_started(led)
        schemas = [name, led.schema()] if rng.random() < 0.7 else [led.schema(), name]
        held = rng.choice(["events", "settings", "incarnation", "records", "vectors_ready", "schema_versions"])
        release = rng.choice([None, rng.uniform(0, 2 * incarnation.FORK_LOCK_MS / 1000)])
        met = _drop_against_the_watch(led, name, held, release, schemas, start_gap=rng.uniform(0, 0.05))
        told = f"seed {seed}, round {n}: {held=} {release=} {schemas=} due={getattr(due, '__name__', None)} {met}"
        assert not met["hung"] and not met["drop_errors"], told
        assert not [e for e in met["watch_errors"] if isinstance(e, psycopg.errors.DeadlockDetected)], told
        assert set(met["leaked"]) <= {"0"}, told
        # A batch that ended part way (a drop committed under it, `_fork_skipped`) is read again, where a jump it made
        # is recorded and uncounted (GG-6): the record is what must be there.
        assert met["forked"] and (met["forked"][0] >= 1 or met["watch_errors"]), told
        assert _recorded(led) == len(led.feed_forks()) == before + 1, told
        assert led.conn.execute("SELECT to_regnamespace(%s) IS NULL AS gone", (name,)).fetchone()["gone"], told


def test_a_ledger_dropped_after_the_watchs_statement_is_planned_leaves_the_batchs_others_forked(led):
    """GG-5's last edge (CI, seed 157432254): a statement takes no lock on the functions it calls, so a DROP SCHEMA
    that commits while the watch's batch waits on an earlier ledger leaves a call to a function that is gone, and
    PostgreSQL stops the statement with an internal error (XX000, "cache lookup failed for function"), not
    UndefinedFunction. The batch is read again one ledger at a time, as for a ledger gone before it was planned: the
    other ledger's fork is recorded, not left with the whole batch to its next write or read."""
    import threading
    import time
    from contextlib import contextmanager

    from receiptdb import incarnation, pooling
    from tests.helpers import DSN
    doomed = Ledger.connect(schema=SCHEMA + "_dropped")
    doomed.init_schema(reset=True)
    name = doomed.schema()
    doomed.close()
    before = len(led.feed_forks())
    postgres_started(led)
    errors: list = []

    @contextmanager
    def connect():
        with pooling.connect(DSN, autocommit=True) as conn:
            try:
                yield conn
            except Exception as e:
                errors.append(e)
                raise
    forked: list = []
    holder = psycopg.connect(DSN)
    watch = threading.Thread(target=lambda: forked.append(incarnation.fork_feeds(connect, [led.schema(), name])))
    try:
        holder.execute(f"LOCK TABLE {led.schema()}.settings IN SHARE MODE")  # the fork's record waits, the plan made
        watch.start()
        deadline = time.monotonic() + 10
        waiting = ("SELECT 1 FROM pg_locks l JOIN pg_class c ON c.oid = l.relation WHERE NOT l.granted "
                   "AND c.oid = %s::regclass")
        while not led.conn.execute(waiting, (f"{led.schema()}.settings",)).fetchone():
            assert time.monotonic() < deadline and watch.is_alive(), "the watch never waited for the settings"
            time.sleep(0.005)
        with psycopg.connect(DSN, autocommit=True) as conn:
            conn.execute(f"DROP SCHEMA {name} CASCADE")  # within FORK_LOCK_MS: the watch still waits
    finally:
        holder.rollback()
        holder.close()
        watch.join(30)
    assert isinstance(errors[0], psycopg.errors.InternalError_) and "cache lookup failed" in str(errors[0]), errors
    assert all(isinstance(e, incarnation.GONE) for e in errors[1:]), errors  # read alone: the dropped ledger's
    # its jump was made in the batch's statement, which ended, so read alone it is recorded and uncounted (GG-6)
    assert forked == [0] and _recorded(led) == before + 1


@pytest.mark.parametrize("alone", [psycopg.errors.InvalidSchemaName("gone"), psycopg.errors.LockNotAvailable("held"),
                                   psycopg.errors.InternalError_("cache lookup failed for function 1"),
                                   psycopg.errors.DataCorrupted("bad page")])
def test_a_ledger_read_alone_that_fails_unexpectedly_is_a_warning(monkeypatch, caplog, alone):
    """Fable's read of the batch's XX000: read alone, a dropped ledger answers InvalidSchemaName, so a lone XX000 (or
    any error FORK_SKIPPED doesn't name) is a genuine internal error and a warning; a ledger gone or locked stays INFO.
    The batch's other ledger is forked all the same."""
    import logging
    from contextlib import contextmanager

    from receiptdb import incarnation

    def fork(conn, schemas):
        if len(schemas) > 1:
            raise psycopg.errors.InternalError_("cache lookup failed for function 1")  # a drop under the batch
        if schemas == ["bad"]:
            raise alone
        return 1

    @contextmanager
    def connect():
        yield None
    monkeypatch.setattr(incarnation, "_fork", fork)
    with caplog.at_level(logging.INFO, logger="receiptdb.incarnation"):
        assert incarnation.fork_feeds(connect, ["bad", "good"]) == 1
    expected = "INFO" if isinstance(alone, incarnation.FORK_SKIPPED) else "WARNING"
    assert [(r.levelname, "schema bad" in r.getMessage()) for r in caplog.records] == [(expected, True)]


def test_the_feed_reads_in_a_schema_before_the_fork_migration(led):
    """GA-6: `Ledger.events` in a tenant's schema the background conversion hasn't reached (no `receiptdb_feed_after`)
    pages from the cursor event's own position, as the status and the metrics already did."""
    write(led, 3, "x")
    feed = everything(led)
    led.conn.execute("DROP FUNCTION receiptdb_feed_after(bigint)")
    assert ids(led.events(ops=None, limit=1000)) == ids(feed)
    assert ids(led.events(after=feed[1]["id"], ops=None, limit=1000)) == ids(feed)[2:]
    assert ids(led.events(after=2 ** 63, ops=None, limit=1000)) == ids(feed)  # out of range: names no event


def unstamped(led) -> int:
    return led.conn.execute("SELECT count(*) AS n FROM events WHERE feed_seq IS NULL").fetchone()["n"]


def positions(led) -> list[int]:
    """Each event's feed position, in event-ID order (None: not stamped)."""
    return [r["feed_seq"] for r in led.conn.execute("SELECT feed_seq FROM events ORDER BY id")]


def test_the_pipelined_feed_reads_in_a_schema_before_the_fork_migration(led):
    """GA-6, for the read that sends the stamp and the read together (`pipelined`, the webhook worker's): with no
    `receiptdb_feed_after` the read fails, the stamp sent with it goes back, and the checked read gives what
    `events()` gives. Each event is stamped once, in ID order with no position skipped or repeated, and the connection
    is left idle: eight times over, past psycopg's prepare threshold on a connection that prepares."""
    idle = psycopg.pq.TransactionStatus.IDLE
    write(led, 3, "x")
    feed = everything(led)
    led.conn.execute("DROP FUNCTION receiptdb_feed_after(bigint)")
    assert led.conn.autocommit and led.conn.info.transaction_status == idle
    for turn in range(8):
        write(led, 1, f"y{turn}")
        waiting = unstamped(led)
        assert waiting == 2  # the source and its retraction: what this turn's stamp numbers
        # What the fallback rests on, as `events` sends it: one implicit transaction, so the failed read takes the
        # stamp back, the error is the missing function's, and nothing is left open.
        with pytest.raises(psycopg.errors.UndefinedFunction):
            with led.conn.pipeline():
                led._stamp_feed()
                led.conn.execute("SELECT id FROM events WHERE feed_seq > (SELECT receiptdb_feed_after(%(after)s))",
                                 {"after": feed[-1]["id"]})
        assert unstamped(led) == waiting and led.conn.info.transaction_status == idle
        piped = led.events(after=feed[1]["id"], ops=None, limit=1000, pipelined=True)
        assert led.conn.info.transaction_status == idle and unstamped(led) == 0
        stamped = positions(led)
        assert stamped == list(range(1, len(stamped) + 1))  # once each, in ID order
        assert piped == led.events(after=feed[1]["id"], ops=None, limit=1000) and positions(led) == stamped
        assert len(piped) == len(stamped) - 2
    assert led.events(ops=None, limit=1000, pipelined=True) == everything(led)
    assert ids(led.events(after=2 ** 63, ops=None, limit=1000, pipelined=True)) == ids(everything(led))


def test_the_pipelined_feed_in_a_transaction_reads_the_checked_way(led):
    """The pipeline's failed read would abort a transaction the caller has open (autocommit, and `conn.transaction()`;
    or a connection that isn't autocommit): there `pipelined` reads the checked way, and the caller's transaction goes
    on. Run on the code before, the read inside `conn.transaction()` raised InFailedSqlTransaction."""
    write(led, 3, "x")
    feed = everything(led)
    led.conn.execute("DROP FUNCTION receiptdb_feed_after(bigint)")
    write(led, 1, "y")
    with led.conn.transaction():
        assert ids(led.events(ops=None, limit=1000, pipelined=True))[:len(feed)] == ids(feed)
        assert led.conn.execute("SELECT 1 AS one").fetchone()["one"] == 1  # the transaction is still good
    led.conn.autocommit = False
    try:
        write(led, 1, "z")
        led.conn.commit()
        settle(led)
        led.conn.commit()
        piped = led.events(ops=None, limit=1000, pipelined=True)
        assert led.conn.info.transaction_status == psycopg.pq.TransactionStatus.INTRANS
        led.conn.commit()
    finally:
        led.conn.rollback()
        led.conn.autocommit = True
    assert piped == everything(led) and unstamped(led) == 0
    assert positions(led) == list(range(1, len(piped) + 1))


def test_the_pipelined_feed_forks_once_in_a_schema_before_the_fork_migration(led):
    """A new incarnation's first read, pipelined, in a schema whose stamp forks but which has no
    `receiptdb_feed_after`: the fork recorded in the pipeline goes back with the failed read (the jump stays: it isn't
    transactional), and the checked read records it once."""
    write(led, 2, "x")
    feed = everything(led)
    new_incarnation(led)
    led.conn.execute("DROP FUNCTION receiptdb_feed_after(bigint)")
    piped = led.events(ops=None, limit=1000, pipelined=True)
    assert len(led.feed_forks()) == 1
    assert ids(piped)[:len(feed)] == ids(feed) and [e["op"] for e in piped[len(feed):]] == ["feed_fork"]
    assert piped == everything(led) and len(led.feed_forks()) == 1
    assert positions(led) == list(range(1, len(piped) + 1))
