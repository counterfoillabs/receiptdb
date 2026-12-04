"""Retention of the event log by archive-and-delete (ADR-0008, roadmap M2-13): what's older than six months is
written to a file and deleted; the change feed carries on without a gap."""

import json

import psycopg
import pytest

from receiptdb import Ledger, ReceiptError
from receiptdb.cli import main
from tests.helpers import days_ago, drain, webhook

SCHEMA = "receipt_test_event_retention"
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


def history(led, n_old: int, n_new: int):
    """n_old sources retracted 400 days ago, n_new today: events and status history of both ages."""
    for i in range(n_old):
        led.put_source(f"old {i}", f"doc://old/{i}", L)
        led.retract(f"doc://old/{i}", "old")
    led.conn.execute("UPDATE events SET at = now() - interval '400 days'")
    led.conn.execute("UPDATE status_history SET at = now() - interval '400 days'")
    for i in range(n_new):
        led.put_source(f"new {i}", f"doc://new/{i}", L)
        led.retract(f"doc://new/{i}", "new")


def test_events_younger_than_six_months_are_kept(led):
    with pytest.raises(ReceiptError, match="183 days"):
        led.archive_events(days_ago(led, 100), "/dev/null")


def test_the_old_log_is_archived_and_deleted_and_the_feed_carries_on(led, tmp_path):
    history(led, 3, 2)
    seen = led.events(ops=None, limit=1000)
    old_ids = {e["id"] for e in seen if e["at"] < seen[-1]["at"][:4]} or {e["id"] for e in seen[:6]}
    cursor = seen[-1]["id"]                                                      # a consumer that read everything
    cutoff = days_ago(led, 300)                                                  # between the old and the new
    dry = led.archive_events(cutoff, tmp_path / "x.jsonl", dry_run=True)
    assert dry == {"events": 6, "status_history": 3, "committed": False, "webhook_dead_letters": 0} and not (tmp_path / "x.jsonl").exists()
    out = tmp_path / "events-2025.jsonl"
    done = led.archive_events(cutoff, out)
    assert done["events"] == 6 and done["status_history"] == 3
    rows = [json.loads(line) for line in out.read_text().splitlines()]
    assert sum(r["table"] == "events" for r in rows) == 6 and sum(r["table"] == "status_history" for r in rows) == 3
    left = led.conn.execute("SELECT count(*) AS n FROM events WHERE at < now() - interval '200 days'").fetchone()["n"]
    assert left == 0 and led.conn.execute("SELECT count(*) AS n FROM status_history").fetchone()["n"] == 2
    led.put_source("newest", "doc://newest", L)
    led.retract("doc://newest", "after the archive")
    assert [e["detail"]["reason"] for e in led.events(after=cursor)] == ["after the archive"]   # no gap, no repeat
    archived_cursor = min(old_ids)
    resumed = led.events(after=archived_cursor, ops=None, limit=1000)              # a cursor that was archived
    assert resumed and resumed[0]["at"] > "2026"                                   # starts at the oldest remaining
    assert led.archive_events(cutoff, out)["events"] == 0                    # nothing older left


def test_an_archive_that_takes_every_event_doesnt_restart_the_feeds_positions(led, tmp_path):
    """A ledger nobody wrote to for six months: the cut is past its last event, the archive deletes every row, and the
    stamp numbered from the highest position present, so the archive's own event was stamped 1 (migration 0037; the
    cold review of the GH-1 design, R1). The top survives the deletes: positions carry on above every one handed out, a
    reader that keeps a position (the Enterprise chain) is still below every later event, and a poller and a webhook
    endpoint whose cursors (event IDs) were archived get every later event, as they did before."""
    import httpx
    got: list[int] = []

    def handle(request):
        got.extend(e["id"] for e in json.loads(request.content)["events"])
        return httpx.Response(204)
    history(led, 3, 0)
    cursor = led.events(ops=None, limit=1000)[-1]["id"]                          # a consumer that read everything
    hook = webhook(led, httpx.Client(transport=httpx.MockTransport(handle)))     # its cursor: the feed's end
    top = led.conn.execute("SELECT max(feed_seq) AS s FROM events").fetchone()["s"]
    assert top == 6 and led.conn.execute("SELECT 1 FROM settings WHERE key = 'feed_top'").fetchone() is None
    assert led.archive_events(days_ago(led, 300), tmp_path / "all.jsonl")["events"] == 6
    assert led.conn.execute("SELECT count(*) AS n FROM events WHERE op <> 'archive'").fetchone()["n"] == 0
    assert led.conn.execute("SELECT value FROM settings WHERE key = 'feed_top'").fetchone()["value"] == str(top)
    led.put_source("newest", "doc://newest", L)
    led.retract("doc://newest", "after the archive")
    after = led.events(after=cursor, ops=None, limit=1000)
    assert [e["op"] for e in after] == ["archive", "put_source", "retract"]
    seqs = [r["feed_seq"] for r in led.conn.execute("SELECT feed_seq FROM events ORDER BY feed_seq")]
    assert seqs == [top + 1, top + 2, top + 3]                                   # never 1 again
    assert drain(hook, led) == 1 and got == [after[-1]["id"]]                    # the lifecycle event, once
    # The mark only grows: a later archive of fewer positions leaves it, and a delete of none writes nothing
    led.conn.execute("DELETE FROM events WHERE feed_seq = %s", (top + 1,))
    assert led.conn.execute("SELECT value FROM settings WHERE key = 'feed_top'").fetchone()["value"] == str(top + 1)
    led.conn.execute("UPDATE settings SET value = '100' WHERE key = 'feed_top'")
    led.conn.execute("DELETE FROM events WHERE feed_seq = %s", (top + 2,))
    led.conn.execute("DELETE FROM events WHERE id = -1")
    assert led.conn.execute("SELECT value FROM settings WHERE key = 'feed_top'").fetchone()["value"] == "100"
    led.conn.execute("TRUNCATE events CASCADE")                                  # not a path of ours; the top holds
    led.put_source("again", "doc://again", L)
    led.events(ops=None, limit=1)
    assert led.conn.execute("SELECT min(feed_seq) AS s FROM events").fetchone()["s"] == 101


def test_the_command(led, tmp_path, capsys):
    history(led, 2, 1)
    out = tmp_path / "e.jsonl"
    assert main(["--schema", SCHEMA, "archive-events", "--before", days_ago(led, 300), "--out", str(out)]) in (None, 0)
    assert "archived" in capsys.readouterr().out and out.exists()
    with pytest.raises(SystemExit):
        main(["--schema", SCHEMA, "archive-events", "--before", days_ago(led, 100), "--out", str(out)])


def test_a_chained_ledger_is_refused_here(led, tmp_path):
    led.conn.execute("CREATE TABLE ee_event_chain (id int)")                      # as Enterprise's chain leaves it
    with pytest.raises(ReceiptError, match="receipt-ee archive-log"):
        led.archive_events("2025-12-01", tmp_path / "e.jsonl")


def test_a_chain_table_elsewhere_on_the_path_is_not_this_ledgers(led, tmp_path):
    """DY-4: the check was unqualified, so a chain table in a schema later on the search path (`public`'s, as a ledger
    run there leaves it) made every ledger in the database refuse the cut as hash-chained."""
    other = led.schema() + "_path"
    led.conn.execute(f"DROP SCHEMA IF EXISTS {other} CASCADE; CREATE SCHEMA {other}; CREATE TABLE {other}.ee_event_chain (id int)")
    try:
        led.conn.execute(f"SET search_path TO {led.schema()}, {other}, public")
        assert led.archive_events("2025-12-01", tmp_path / "e.jsonl")["events"] == 0
    finally:
        led.conn.execute(f"DROP SCHEMA {other} CASCADE")


def test_an_erasure_after_an_archive_says_the_archive_is_beyond_it(led, tmp_path):
    """AY-25: an archive is a copy of the log an erasure doesn't reach. A subject who asked seven months ago is named in
    the archived events; the certificate marks the archive's cut (both forms), and verify-erasure reports it."""
    from receiptdb.verify import verify_erasure
    src = led.put_source("Dana's note", "hr://dana", {**L, "subjects": ["person:dana@example.com"]})
    led.record_answer("Dana's leave?", "May", [led.derive("chunk", "Dana's note", [src], "split@1")], "agent@1",
                      asked_by="dana@example.com")
    led.conn.execute("UPDATE events SET at = now() - interval '400 days'")
    cutoff = days_ago(led, 300)
    led.archive_events(cutoff, tmp_path / "events.jsonl")
    (event,) = led.events(ops=("archive",))
    assert event["detail"]["before"].startswith(cutoff)
    dry = led.erase(subject="person:dana@example.com", reason="DSR 12", dry_run=True)
    assert "archived_before" not in dry.scope and "traces" not in dry.scope      # nothing erased: no copy to name (BK-2)
    cert = led.erase(subject="person:dana@example.com", reason="DSR 12")
    assert cert.scope["archived_before"].startswith(cutoff)
    assert cert.to_dict(for_subject=True)["scope"]["archived_before"] == cert.scope["archived_before"]
    check = verify_erasure(led.conn, cert.to_dict(), led.hasher, ["person:dana@example.com"])
    assert check.ok and check.complete and check.elsewhere == [
        f"the event log before {cert.scope['archived_before']} was archived: an archive is a copy no erasure reaches, "
        "kept under the policy you state"]


def test_an_erasure_with_nothing_archived_marks_no_archive(led):
    led.put_source("Dana's note", "hr://dana", {**L, "subjects": ["person:dana@example.com"]})
    assert "archived_before" not in led.erase(subject="person:dana@example.com", reason="DSR 12").scope


def test_an_archive_that_dies_in_its_deletes_is_still_marked(led, tmp_path, monkeypatch):
    """BK-4: the file exists once written, so the cut is recorded before the first delete: a run that dies deleting
    still has its archive named in the next erasure's certificate."""
    led.put_source("Dana's note", "hr://dana", {**L, "subjects": ["person:dana@example.com"]})
    led.conn.execute("UPDATE events SET at = now() - interval '400 days'")

    def dies(*a):
        raise RuntimeError("the connection dropped")
    monkeypatch.setattr(led, "_delete_archived", dies)
    cutoff = days_ago(led, 300)
    with pytest.raises(RuntimeError):
        led.archive_events(cutoff, tmp_path / "events.jsonl")
    assert (tmp_path / "events.jsonl").exists() and led.events(ops=("archive",)) == []
    assert led.erase(subject="person:dana@example.com", reason="DSR 12").scope["archived_before"].startswith(cutoff)
