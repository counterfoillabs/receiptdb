"""A replay's exact passage count (finding GK-6, `Ledger._passages_at`): read-only, from the nearest checkpoint
(`passage_totals`, migration 0043) moved by the activity between, or from before the first record; bounded
(`ReplayNotReady` past `PASSAGE_WINDOW`); exact at every moment by every path. Checkpoints are written only by the
background worker's step (`Ledger.checkpoint_passages`, `receiptdb.checkpoints`), only at settled moments (no
transaction open since before them), and invalidated by an archive's cut."""

import random
import time
from datetime import datetime, timezone

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy
from receiptdb import ledger as ledger_mod
from receiptdb.checkpoints import LEASE, CheckpointWorker, Settle
from receiptdb.ledger import ReplayNotReady, _active_where

OPEN = {"trust": "verified", "license": "internal"}
SCHEMA = "receipt_test_replay_totals"


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def clock(led):
    return led.conn.execute("SELECT clock_timestamp() AS t").fetchone()["t"]


def brute(led, at) -> int:
    """The definition, by brute force: every passage written by `at` whose status then (`_active_where`, the replay's
    own predicate, read from the other end of the history) was active."""
    params: dict = {}
    alive = _active_where(Policy(point_in_time=True, as_of=at), "r", params)
    return led.conn.execute(f"SELECT count(*) AS n FROM records r WHERE r.fts IS NOT NULL AND {alive}",
                            params).fetchone()["n"]


def doc(led, name, n, subjects=()):
    src = led.put_source(f"doc {name}", f"doc://{name}", {**OPEN, "subjects": list(subjects)})
    led.derive_many([{"kind": "chunk", "payload": f"{name} clause {i} on indemnity", "inputs": [src],
                      "transform": "split@1"} for i in range(n)])
    return src


def history(led) -> list:
    """A ledger's life with every kind of change between moments: ingest, retraction, supersession, quarantine and
    release, erasure (the erased passage keeps its `fts`, empty), more ingest. Returns the moments."""
    moments = [clock(led)]
    for name in ("a", "b", "c", "d"):
        doc(led, name, 30)
    moments.append(clock(led))
    led.retract("doc://a", "withdrawn")
    moments.append(clock(led))
    new = led.put_source("doc b2", "doc://b2", OPEN)
    led.derive_many([{"kind": "chunk", "payload": f"b2 clause {i}", "inputs": [new], "transform": "split@1"}
                     for i in range(20)])
    led.supersede("doc://b", new, "a new version")
    moments.append(clock(led))
    led.quarantine("doc://c", "review")
    moments.append(clock(led))
    led.release("doc://c", "reviewed")
    moments.append(clock(led))
    doc(led, "e", 25, subjects=["person:e"])
    moments.append(clock(led))
    led.erase(subject="person:e", reason="DSR")
    moments.append(clock(led))
    doc(led, "f", 40)
    moments.append(clock(led))
    return moments


def checkpoint(led, at):
    led.conn.execute("INSERT INTO passage_totals (at, n) VALUES (%s, %s)", (at, led._passages_by_pass(at)))


def test_a_replay_counts_exactly_at_every_moment_by_every_path(led):
    """Against brute force at every moment and between: with no checkpoint (from before the first record), from
    checkpoints on either side (a random half of the moments), and from one far checkpoint at either end. Erasure needs
    no invalidation: the erased passage keeps its `fts` (empty) and its change to `erased` is a change like any other."""
    moments = history(led)
    every = moments + [m + (n - m) / 2 for m, n in zip(moments, moments[1:])]
    expected = {m: brute(led, m) for m in every}
    assert len(set(expected.values())) > 5, expected
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE status = 'erased' AND fts IS NOT NULL"
                            ).fetchone()["n"] == 25
    for m in every:
        assert led._passages_at(m) == expected[m], ("no checkpoint", m)
    for m in random.Random(4).sample(moments, len(moments) // 2):
        checkpoint(led, m)
    for m in every:
        assert led._passages_at(m) == expected[m], ("checkpoints", m)
    for far in (moments[1], moments[-1]):
        led.conn.execute("DELETE FROM passage_totals")
        checkpoint(led, far)
        for m in every:
            assert led._passages_at(m) == expected[m], (far, m)


def test_a_replay_writes_nothing(led):
    """A replay reads only: in a read-only transaction (a search route's connection behind a transaction pooler, or a
    read replica) its count and its terms' weights are read, and no checkpoint appears."""
    moments = history(led)
    with led.conn.transaction():
        led.conn.execute("SET TRANSACTION READ ONLY")
        assert led._passages_at(moments[3]) == brute(led, moments[3])
        ledger_mod._DF_CACHE.clear()
        assert led._idf(["indemn", "claus"], at=moments[3])
    assert led.conn.execute("SELECT count(*) AS n FROM passage_totals").fetchone()["n"] == 0


def test_a_window_past_the_bound_answers_replay_not_ready(led, monkeypatch):
    """Past `PASSAGE_WINDOW` rows of activity from every checkpoint (and from before the first record), a replay
    refuses (`ReplayNotReady`, 503 from the server) rather than read without a bound; a checkpoint near it answers."""
    moments = history(led)
    monkeypatch.setattr(ledger_mod, "PASSAGE_WINDOW", 5)
    with pytest.raises(ReplayNotReady, match="retry later"):
        led._passages_at(moments[3])
    checkpoint(led, moments[3])
    assert led._passages_at(moments[3]) == brute(led, moments[3])


def lease():
    from receiptdb import pooling
    from psycopg.rows import dict_row
    from tests.helpers import DIRECT_DSN
    return pooling.connect(DIRECT_DSN, autocommit=True, row_factory=dict_row)


def settled_now(led, timeout=10.0):
    at = Settle.wait(led.conn, timeout)
    assert at is not None, "a moment should settle"
    return at


def test_the_worker_keeps_a_checkpoint_at_each_settled_step(led, monkeypatch):
    """The worker's first step walks the ledger from before its first record and keeps a checkpoint at the end of every
    step (seconds here) with activity, and at the settled moment; each later step goes on from the last. Every
    checkpoint exact. One process per database steps (the lease): another's tick does nothing meanwhile."""
    monkeypatch.setattr(ledger_mod, "CHECKPOINT_STEP", 1)
    moments = history(led)
    time.sleep(1.05)
    doc(led, "h", 5)  # a step after the history's
    first = led.checkpoint_passages(settled_now(led))
    assert len(first["written"]) >= 3 and first["skipped"] is None, first
    assert first["written"][-1] > moments[-1], (first, moments)
    doc(led, "g", 15)
    led.retract("doc://d", "late")
    worker = CheckpointWorker(lambda name: Ledger.connect(schema=name), lease, lambda: [SCHEMA])
    later = worker.tick()[SCHEMA]  # the first tick notes a moment and waits for it
    assert later["written"], later
    rows = led.conn.execute("SELECT at, n FROM passage_totals ORDER BY at").fetchall()
    assert [r["n"] for r in rows] == [brute(led, r["at"]) for r in rows]
    holder = lease()
    try:
        assert holder.execute("SELECT pg_try_advisory_lock(hashtextextended(%s, 0)) AS mine",
                              (LEASE,)).fetchone()["mine"]
        assert CheckpointWorker(lambda name: Ledger.connect(schema=name), lease, lambda: [SCHEMA]).tick() is None
    finally:
        holder.close()


def test_a_heavy_step_keeps_a_checkpoint_each_sub_step(led, monkeypatch):
    """A step with more activity than a quarter of a replay's bound keeps a checkpoint at the end of each of its
    sub-steps with activity, so a moment inside it is near one: here a minute, its sub-steps seconds, the bound tiny."""
    monkeypatch.setattr(ledger_mod, "CHECKPOINT_STEP", 3600)
    monkeypatch.setattr(ledger_mod, "CHECKPOINT_SUBSTEPS", 3600)
    monkeypatch.setattr(ledger_mod, "PASSAGE_WINDOW", 40)
    moments = [clock(led)]
    for name in ("a", "b", "c"):
        doc(led, name, 30)
        moments.append(clock(led))
        time.sleep(1.05)
    led.checkpoint_passages(settled_now(led))
    rows = led.conn.execute("SELECT at, n FROM passage_totals ORDER BY at").fetchall()
    assert len(rows) >= 4, rows
    assert [r["n"] for r in rows] == [brute(led, r["at"]) for r in rows]
    for m in moments[1:]:
        assert led._passages_at(m) == brute(led, m), m  # within the bound of one


def test_a_transaction_open_since_before_a_moment_holds_its_checkpoint_back(led, monkeypatch):
    """A row is stamped with its transaction's start, so a transaction open across a moment could commit a row behind
    a checkpoint there. A moment noted while it is open isn't settled until it ends; then the checkpoints count its
    rows, and every replay stays exact (the time-lag design kept 50 where brute force counted 54)."""
    monkeypatch.setattr(ledger_mod, "CHECKPOINT_STEP", 1)
    history(led)
    settle = Settle()
    late = Ledger.connect(schema=SCHEMA)
    try:
        with late.conn.transaction():
            doc(late, "late", 4)
            time.sleep(1.1)
            assert settle.settled(led.conn) is None
            time.sleep(0.2)
            assert settle.settled(led.conn) is None  # the moment noted first is still held
        at = settle.settled(led.conn)
        assert at is not None
        led.checkpoint_passages(at)
    finally:
        late.close()
    rows = led.conn.execute("SELECT at, n FROM passage_totals ORDER BY at").fetchall()
    assert [r["n"] for r in rows] == [brute(led, r["at"]) for r in rows]
    assert rows[-1]["n"] == brute(led, clock(led))  # the late rows counted


def test_another_roles_open_transaction_holds_the_moment_back(led):
    """The settle rule sees every role's transactions (`pg_locks`), not only those `pg_stat_activity` shows this role:
    a worker role without pg_read_all_stats, a writer role's transaction open across the moment (Fable's repro: a
    checkpoint behind it, 57 against brute force's 64, nothing logged). Held back, and said why; exact after."""
    import uuid
    from psycopg.conninfo import conninfo_to_dict, make_conninfo
    from tests.helpers import DIRECT_DSN
    schema = led.schema()
    worker_role, writer_role = f"gk6_w_{uuid.uuid4().hex[:8]}", f"gk6_r_{uuid.uuid4().hex[:8]}"
    for role in (worker_role, writer_role):
        led.conn.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'gk6'")
        led.conn.execute(f"GRANT CONNECT, CREATE ON DATABASE {led.conn.info.dbname} TO {role}")
        led.conn.execute(f'GRANT USAGE ON SCHEMA "{schema}" TO {role}')
        led.conn.execute(f'GRANT ALL ON ALL TABLES IN SCHEMA "{schema}" TO {role}')
        led.conn.execute(f'GRANT ALL ON ALL SEQUENCES IN SCHEMA "{schema}" TO {role}')
    base = conninfo_to_dict(DIRECT_DSN)
    as_role = {r: make_conninfo(**{**base, "user": r, "password": "gk6"}) for r in (worker_role, writer_role)}
    history(led)
    worker = writer = None
    try:
        worker = Ledger.connect(as_role[worker_role], schema=SCHEMA)
        writer = Ledger.connect(as_role[writer_role], schema=SCHEMA)
        assert worker.conn.execute("SELECT count(*) AS n FROM pg_stat_activity WHERE usename = %s AND xact_start "
                                   "IS NOT NULL", (writer_role,)).fetchone()["n"] == 0  # hidden from it
        settle = Settle()
        with writer.conn.transaction():
            doc(writer, "late", 7)
            assert settle.settled(worker.conn) is None
            time.sleep(0.2)
            assert settle.settled(worker.conn) is None
            assert "another role's" in settle.holding(worker.conn)
        at = settle.settled(worker.conn)
        assert at is not None
        worker.checkpoint_passages(at)
        rows = worker.conn.execute("SELECT at, n FROM passage_totals ORDER BY at").fetchall()
        assert rows and [r["n"] for r in rows] == [brute(led, r["at"]) for r in rows]
        assert rows[-1]["n"] == brute(led, clock(led))
    finally:
        for connection in (worker, writer):
            if connection is not None:
                connection.close()
        for role in (worker_role, writer_role):
            led.conn.execute(f"DROP OWNED BY {role}")
            led.conn.execute(f"REVOKE CONNECT, CREATE ON DATABASE {led.conn.info.dbname} FROM {role}")
            led.conn.execute(f"DROP ROLE {role}")


def test_a_prepared_transaction_holds_every_moment_back():
    """PREPARE ends a transaction's virtual one, so one open at a moment and prepared since leaves the moment's list;
    while any prepared transaction is in the database, no moment settles, whether the mark saw one or not (Fable's
    repro: open at the mark, PREPARE, settled, checkpoint, COMMIT PREPARED: 71 against brute force's 78). (A stub: CI's
    PostgreSQL has max_prepared_transactions 0; the repro itself ran against one that allows them.)"""
    class Rows:
        def __init__(self, row):
            self.row = row

        def fetchone(self):
            return self.row

    class Conn:
        prepared = 0

        def execute(self, query, params=None):
            if "clock_timestamp()" in query:
                return Rows({"at": datetime(2026, 12, 4, tzinfo=timezone.utc), "open": ["3/7"]})
            return Rows({"open": [], "prepared": self.prepared})

    conn, settle = Conn(), Settle()
    assert settle.settled(conn) is None  # the first moment noted, with one transaction open
    conn.prepared = 1  # that transaction prepared: its virtual transaction gone
    assert settle.settled(conn) is None and Settle.still_open(conn, ["3/7"]) == ["prepared"]
    conn.prepared = 0  # committed (or rolled back)
    assert settle.settled(conn) == datetime(2026, 12, 4, tzinfo=timezone.utc)


def test_another_databases_transaction_holds_nothing_back(led):
    """A transaction in another database can't write here: the settle rule leaves it out."""
    from psycopg.conninfo import conninfo_to_dict, make_conninfo
    from tests.helpers import DIRECT_DSN
    other = psycopg.connect(make_conninfo(**{**conninfo_to_dict(DIRECT_DSN), "dbname": "postgres"}))
    try:
        other.execute("SELECT 1")  # a transaction open there
        assert Settle.wait(led.conn, 5, poll=0.1) is not None
    finally:
        other.close()


def test_the_first_step_stamps_status_changes_without_one(led):
    """A record with history and no `status_changed_at` (none ReceiptDB wrote: it has stamped every change since
    before 0.1) gets its last change's time from the worker's first step on the ledger, after its first checkpoints
    (a replay needn't wait), in batches touching only unstamped records; having stamped some, the step drops the
    checkpoints it counted without them, and the next counts again, exactly. Once per ledger; with nothing to stamp,
    one check."""
    moments = history(led)
    led.conn.execute("UPDATE records SET status_changed_at = NULL WHERE id IN (SELECT record_id FROM status_history)")
    step = led.checkpoint_passages(settled_now(led))
    assert step["written"] == [] and "stamped" in step["skipped"], step
    assert led.conn.execute("SELECT count(*) AS n FROM passage_totals").fetchone()["n"] == 0
    assert led.conn.execute("""SELECT count(*) AS n FROM records r WHERE status_changed_at IS DISTINCT FROM
                               (SELECT max(at) FROM status_history h WHERE h.record_id = r.id)
                               AND id IN (SELECT record_id FROM status_history)""").fetchone()["n"] == 0
    assert led.checkpoint_passages(settled_now(led))["written"]
    rows = led.conn.execute("SELECT at, n FROM passage_totals ORDER BY at").fetchall()
    assert [r["n"] for r in rows] == [brute(led, r["at"]) for r in rows]
    for m in moments:
        ledger_mod._DF_CACHE.clear()
        assert led._idf(["indemn", "claus"], at=m) is not None and led._passages_at(m) == brute(led, m)
    led.conn.execute("DELETE FROM settings WHERE key = 'status_stamps_checked'")
    assert led._stamp_status_changes(batch=7) == 0  # nothing to stamp: the check alone


def test_a_word_common_only_since_the_moment_is_counted_by_intersection(led, monkeypatch):
    """A word with few matches at a moment and many since (here more than REPLAY_READ, lowered) is counted by
    intersecting its matches with the records written by the moment (`receiptdb_df_at`), not read match by match;
    exact against brute force, as are a common word (stopped at the cap) and a rare one (all its matches read)."""
    monkeypatch.setattr(ledger_mod, "EARLY_RECORDS", 10)
    monkeypatch.setattr(ledger_mod, "REPLAY_READ", 30)
    src = led.put_source("early", "doc://early", OPEN)
    led.derive_many([{"kind": "chunk", "payload": f"early clause {i} on indemnity{' and zebra' if i < 3 else ''}",
                      "inputs": [src], "transform": "split@1"} for i in range(40)])
    at = clock(led)
    late = led.put_source("late", "doc://late", OPEN)
    led.derive_many([{"kind": "chunk", "payload": f"late clause {i} on indemnity and zebra", "inputs": [late],
                      "transform": "split@1"} for i in range(200)])
    calls = []
    real = led._df_intersecting
    monkeypatch.setattr(led, "_df_intersecting", lambda t, a, c: calls.append(t) or real(t, a, c))

    def counted(term):
        params: dict = {}
        alive = _active_where(Policy(point_in_time=True, as_of=at), "r", params)
        return led.conn.execute(f"SELECT count(*) AS n FROM records r WHERE r.fts @@ to_tsquery('simple', %(t)s) "
                                f"AND {alive}", {**params, "t": term}).fetchone()["n"]
    got = led._replay_df(["zebra", "indemn", "earli", "late"], at, cap=10)
    assert got == {"zebra": counted("zebra"), "indemn": 10, "earli": 10, "late": 0}, got
    assert calls == ["zebra", "late"]  # indemn: the cap within its first matches; earli: 40, more than 30 but 10 first
    assert got["zebra"] == 3


def test_receipt_index_checkpoints_writes_them(led, capsys):
    """A ledger no server runs against gets its checkpoints from the command line: what the worker's step does."""
    from receiptdb import cli
    from tests import isolation
    history(led)
    cli.main(["--schema", isolation.scoped(SCHEMA), "index", "checkpoints", "--wait", "10"])
    assert "replay checkpoint" in capsys.readouterr().out
    rows = led.conn.execute("SELECT at, n FROM passage_totals ORDER BY at").fetchall()
    assert rows and [r["n"] for r in rows] == [brute(led, r["at"]) for r in rows]


def test_a_status_change_without_its_stamp_gets_one(led):
    """`status_changed_at` says which records changed after a moment, so every status change carries it: one that
    leaves it unset (not ReceiptDB's own) gets the change's time from `records_status_stamped` (0043), the same time
    its history row has."""
    src = led.put_source("doc", "doc://stamp", OPEN)
    rid = led.derive("chunk", "a stamped passage", [src], "t@1")
    led.conn.execute("UPDATE records SET status = 'retracted' WHERE id = %s", (rid,))
    row = led.conn.execute("SELECT r.status_changed_at AS stamp, h.at FROM records r JOIN status_history h "
                           "ON h.record_id = r.id WHERE r.id = %s", (rid,)).fetchone()
    assert row["stamp"] is not None and row["stamp"] == row["at"]


def test_an_archive_takes_the_checkpoints_before_its_cut(led, monkeypatch, tmp_path):
    """The history an archive takes is what moving a checkpoint before its cut reads: those go, and those at or after
    it count exactly. A replay before the cut counts without the history the archive took (docs/ops/scaling.md); with
    no checkpoint after the cut, a replay doesn't start from before the first record either, so it waits for one, and
    the worker's next step starts again from the cut."""
    moments = history(led)
    for m in moments:
        checkpoint(led, m)
    cut = moments[4]
    monkeypatch.setattr(ledger_mod, "EVENT_RETENTION_FLOOR_DAYS", 0)
    led.archive_events(cut, str(tmp_path / "archive.jsonl"))
    assert [r["at"] for r in led.conn.execute("SELECT at FROM passage_totals ORDER BY at")] == moments[4:]
    for m in moments[4:]:
        at = m + (moments[-1] - m) / 3
        assert led._passages_at(at) == brute(led, at), m
    led.conn.execute("DELETE FROM passage_totals")
    with pytest.raises(ReplayNotReady):
        led._passages_at(moments[-1])
    led.checkpoint_passages(settled_now(led))  # the worker starts again from the cut, counted there in chunks
    rows = led.conn.execute("SELECT at, n FROM passage_totals ORDER BY at").fetchall()
    assert rows[0]["at"] == cut and [r["n"] for r in rows] == [brute(led, r["at"]) for r in rows]
    assert led._passages_at(moments[-1]) == brute(led, moments[-1])


def test_a_moment_without_an_offset_is_utc(led):
    """A point-in-time search's `as_of` without an offset is UTC, as before GK-6 (it compared in the database only):
    the same results as the moment with its offset, and no error."""
    emb = HashEmbedder()
    src = led.put_source("doc", "doc://utc", OPEN)
    led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"clause {i} on indemnity", "inputs": [src],
                                     "transform": "split@1"} for i in range(10)]), emb)
    at = clock(led).astimezone(timezone.utc)
    naive = datetime(*at.timetuple()[:6], at.microsecond)
    for mode in ("keyword", "hybrid"):
        aware_hits = led.search("indemnity", emb, Policy(point_in_time=True, as_of=at), k=5, mode=mode)
        ledger_mod._DF_CACHE.clear()
        naive_hits = led.search("indemnity", emb, Policy(point_in_time=True, as_of=naive), k=5, mode=mode)
        assert [h.record_id for h in naive_hits] == [h.record_id for h in aware_hits] and aware_hits, mode
