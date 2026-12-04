"""Search reads live rows only (finding GH-12, migrations 0038 to 0041): once `retire_for_search` has run (the server
runs it in the background after a status change), a keyword search reads the live full-text index, which holds no
retracted, superseded, stale or held passage, and an exact vector search reads the vectors not retired, through
`vectors_live_idx`. Measured by the plan's scans and buffers, never by time: on a ledger four-fifths retracted, laid out
by document or interleaved, the scans return exactly the live rows, read exactly the heap blocks that hold them and
filter nothing out. Point-in-time search still finds what was retracted since, a record active again is back at once,
and runs never deadlock nor miss a record a lock kept from them."""

import threading
import time

import psycopg
import pytest
from psycopg import sql

from receiptdb import HashEmbedder, Ledger, Policy
from receiptdb import ledger as ledger_mod
from receiptdb.search_retirement import SearchRetirement
from tests.helpers import DSN

EMB = HashEmbedder("hash-bow@v1", dim=64)
EVERYONE = Policy(bypass_acl=True)
LIVE, DROPPED, PER = "doc://live", [f"doc://gone{d}" for d in range(4)], 1500  # 1,500 live passages, 6,000 retracted
SCHEMA = "receipt_test_search_retired"
KEYWORD = "WITH candidates AS"  # the keyword candidates' statement (`Ledger._keyword_hits`)
EXACT = "FROM vectors v"  # the exact search's candidates (`Ledger._vector_hits`)


def walk(plan: dict, match) -> list[dict]:
    """Every node of `plan` for which `match(node)` holds."""
    found = [plan] if match(plan) else []
    for child in plan.get("Plans", []):
        found += walk(child, match)
    return found


def explained(led, fn, marker: str) -> list[dict]:
    """EXPLAIN (ANALYZE, BUFFERS) of each statement `fn(led)` runs whose text contains `marker` (the search's main
    statement), with its parameters, in a rolled-back transaction."""
    statements, execute = [], led.conn.execute

    def record(query, params=None, **kw):
        statements.append((query if isinstance(query, str) else query.as_string(led.conn), params))
        return execute(query, params, **kw)

    led.conn.execute = record
    try:
        fn(led)
    finally:
        led.conn.execute = execute
    plans = []
    for query, params in statements:
        if marker in query:
            with led.conn.transaction(force_rollback=True):
                plans.append(execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query, params,
                                     prepare=False).fetchone()["QUERY PLAN"][0]["Plan"])
    assert plans, f"no statement with {marker!r}"
    return plans


def scans(plans: list[dict], relation: str) -> list[dict]:
    return [n for p in plans for n in walk(p, lambda n: n.get("Relation Name") == relation and "Scan" in n["Node Type"])]


def index_scans(plans: list[dict], index: str) -> list[dict]:
    return [n for p in plans for n in walk(p, lambda n: n.get("Index Name") == index)]


def blocks(node: dict) -> int:
    return node.get("Shared Hit Blocks", 0) + node.get("Shared Read Blocks", 0)


def pages(led, table: str, where: str) -> int:
    """How many heap pages of `table` hold the rows `where` selects."""
    return led.conn.execute(f"SELECT count(DISTINCT (ctid::text::point)[0]) AS n FROM {table} WHERE {where}").fetchone()["n"]


def connect(schema=SCHEMA) -> Ledger:
    try:
        return Ledger.connect(schema=schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")


def build(led, interleaved: bool) -> None:
    """Five documents of PER passages, each embedded: written one after another (each document's rows together on
    disk), or interleaved ten passages at a time (every page holds live and retracted rows)."""
    sources = {uri: led.put_source(f"source {uri}", uri, {"trust": "verified", "license": "internal"})
               for uri in [LIVE, *DROPPED]}
    step = 10 if interleaved else PER
    for start in range(0, PER, step):
        for uri, src in sources.items():
            tag = uri.rsplit("/", 1)[1]
            led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"alpha topic{i % 20} rare{tag}x{i} {tag}",
                                             "inputs": [src], "transform": "split@1"}
                                            for i in range(start, start + step)]), EMB)


@pytest.fixture(params=["by_document", "interleaved"])
def led(request, monkeypatch):
    led = connect()
    led.init_schema(reset=True)
    # The exact top-n path is the one for a caller who reads plenty (at least SELECTIVE_ROWS embeddings); lowered here,
    # so the ledger stays small and the path is the same.
    monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 100)
    ledger_mod._SELECTIVE_CACHE.clear()
    for t in ("records", "vectors"):
        led.conn.execute(f"ALTER TABLE {t} SET (autovacuum_enabled = false)")  # the test vacuums when it means to
    build(led, request.param == "interleaved")
    yield led
    ledger_mod._SELECTIVE_CACHE.clear()
    led.close()


@pytest.fixture
def small():
    """One layout, for the tests that don't measure reads."""
    led = connect()
    led.init_schema(reset=True)
    build(led, False)
    yield led
    led.close()


def withdraw(led, uris=DROPPED) -> None:
    for uri in uris:
        led.retract(uri, "withdrawn")


def vacuum(led) -> None:
    led.conn.execute("VACUUM ANALYZE records")
    led.conn.execute("VACUUM ANALYZE vectors")


def keyword(led, query="alpha", policy=EVERYONE, k=10, mode="keyword"):
    return [h.record_id for h in led.search(query, EMB, policy, k, mode=mode)]


def vector(led, query="alpha topic3", policy=EVERYONE, k=10):
    return [h.record_id for h in led.search(query, EMB, policy, k, mode="vector")]


def retired_state(led) -> dict:
    return led.conn.execute(
        """SELECT (SELECT count(*) FROM records WHERE search_retired) AS passages,
                  (SELECT count(*) FROM vectors WHERE retired) AS vectors,
                  (SELECT count(*) FROM records WHERE search_retired AND status = 'active') AS active_retired""").fetchone()


def run_result(retired=0, vectors=0, busy=False, full=False) -> dict:
    return {"retired": retired, "vectors_retired": vectors, "busy": busy, "full": full}


def core(result: dict) -> dict:
    """A run's counts and flags, without `read` and `caught_up` (asserted where they are the point)."""
    return {k: result[k] for k in ("retired", "vectors_retired", "busy", "full")}


def test_after_retirement_search_reads_only_the_live_rows(led):
    withdraw(led)
    vacuum(led)
    before = (keyword(led), vector(led), keyword(led, "alpha topic3", mode="hybrid"))
    # Before: the live full-text index still holds every passage, as in the soak, and the exact scan reads every vector.
    plans = explained(led, keyword, KEYWORD)
    assert sum(n["Actual Rows"] for n in index_scans(plans, "records_fts_live_idx")) == PER * 5
    kw_before = sum(blocks(n) for n in scans(plans, "records") if n["Node Type"] == "Bitmap Heap Scan")
    vec_before = sum(blocks(n) for n in scans(explained(led, vector, EXACT), "vectors"))
    assert core(led.retire_for_search()) == run_result(PER * 4, PER * 4)
    vacuum(led)  # what drops the moved entries from the live index (autovacuum, in production)
    assert retired_state(led) == {"passages": PER * 4, "vectors": PER * 4, "active_retired": 0}
    # Keyword: the live index returns the live passages' entries alone, the retired index isn't read, and the heap scan
    # above it reads exactly the pages holding live passages and filters nothing out.
    plans = explained(led, keyword, KEYWORD)
    assert sum(n["Actual Rows"] for n in index_scans(plans, "records_fts_live_idx")) == PER
    assert not index_scans(plans, "records_fts_retired_idx")
    heap = [n for n in scans(plans, "records") if n["Node Type"] == "Bitmap Heap Scan"]
    assert heap and all(n.get("Rows Removed by Filter", 0) == 0 for n in heap), heap
    live_pages = pages(led, "records", "kind = 'chunk' AND status = 'active'")
    assert sum(n.get("Exact Heap Blocks", 0) + n.get("Lossy Heap Blocks", 0) for n in heap) == live_pages
    assert sum(blocks(n) for n in heap) < kw_before
    # Exact vector search (no ANN index): the live index's scan returns the live vectors alone, filters none out, and
    # reads no more than their pages and the index's.
    vs = scans(explained(led, vector, EXACT), "vectors")
    assert vs and all(n.get("Index Name") == "vectors_live_idx" for n in vs), vs
    assert all(n.get("Rows Removed by Filter", 0) == 0 for n in vs) and max(n["Actual Rows"] for n in vs) == PER
    index_pages = led.conn.execute("SELECT relpages AS n FROM pg_class WHERE oid = 'vectors_live_idx'::regclass"
                                   ).fetchone()["n"]
    assert sum(blocks(n) for n in vs) <= pages(led, "vectors", "NOT retired") + index_pages + 1
    assert sum(blocks(n) for n in vs) < vec_before
    # Hybrid: its keyword half reads the live index too.
    hybrid = explained(led, lambda led: keyword(led, "alpha topic3", mode="hybrid"), KEYWORD)
    assert index_scans(hybrid, "records_fts_live_idx") and not index_scans(hybrid, "records_fts_retired_idx")
    # And the results are the same.
    assert (keyword(led), vector(led), keyword(led, "alpha topic3", mode="hybrid")) == before


def test_a_run_reads_the_changes_since_the_last(small):
    led = small
    withdraw(led, DROPPED[:1])
    first = led.retire_for_search()
    assert core(first) == run_result(PER, PER) and not first["caught_up"]  # its watermark waits for the next run
    assert led.retire_for_search()["caught_up"]  # no transaction older than the first run's snapshot: promoted
    idle = led.retire_for_search()
    assert idle["read"] == 0 and idle["caught_up"]  # nothing since the watermark: nothing read
    # A new retraction: the next run reads its changes alone (a source, its chunks, their embeddings), not the ledger's
    # 5 + 10 x PER records.
    withdraw(led, DROPPED[1:2])
    run = led.retire_for_search()
    assert core(run) == run_result(PER, PER) and run["read"] == 1 + 2 * PER
    # `full` walks every live passage and every embedding of a model with no index.
    assert core(led.retire_for_search(full=True)) == run_result(full=True)
    # The archive takes history this ledger hasn't read: it records how far, and the next run walks in full.
    withdraw(led, DROPPED[2:3])
    led._delete_archived([], "2999-01-01", 1000)
    top = led.conn.execute("SELECT value FROM settings WHERE key = 'status_history_archived_seq'").fetchone()["value"]
    assert int(top) > int(led.conn.execute("SELECT value FROM settings WHERE key = 'search_retire_seq'").fetchone()["value"])
    assert core(led.retire_for_search()) == run_result(PER, PER, full=True)
    # Quarantined passages stay in the live index: a hold under review, usually released.
    led.quarantine(LIVE, "review")
    assert led.retire_for_search()["retired"] == 0


def test_a_change_that_commits_late_is_still_read(small):
    """GH-12's second review (M-A): B retracts first (lower seqs) and commits last, after A's later retraction and a
    run that read A's. The old guard moved the watermark past B's rows once A's were older than its horizon (`at` is a
    transaction's start); the commit-safe watermark waits for B, and the next run after B's commit reads them."""
    led = small
    assert led.retire_for_search()["read"] >= 0 and led.retire_for_search()["caught_up"]  # a watermark in place
    b_open, b_go = threading.Event(), threading.Event()

    def b():
        other = Ledger.connect(schema=led.schema())
        try:
            with other.conn.transaction():
                other.retract(DROPPED[1], "withdrawn")  # its seqs come before A's
                b_open.set()
                b_go.wait(30)
        finally:
            other.close()

    t = threading.Thread(target=b)
    t.start()
    try:
        assert b_open.wait(30)
        withdraw(led, DROPPED[:1])  # A: later seqs, committed first
        led.conn.execute("UPDATE status_history SET at = at - interval '1 day'")  # A's rows "old": the old guard moved
        run = led.retire_for_search()
        assert run["retired"] == PER and not run["caught_up"]
        assert not led.retire_for_search()["caught_up"]  # B still open: the watermark stays below its rows
    finally:
        b_go.set()
        t.join()
    led.retire_for_search()
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE fts IS NOT NULL AND status = 'retracted' "
                            "AND NOT search_retired").fetchone()["n"] == 0  # B's passages too, without --full
    assert led.retire_for_search()["caught_up"]


def _left_live(led) -> int:
    return led.conn.execute("SELECT count(*) AS n FROM records WHERE fts IS NOT NULL AND status = 'retracted' "
                            "AND NOT search_retired").fetchone()["n"]


@pytest.mark.parametrize("shape", ["one_writer", "two_writers", "savepoint", "two_phase"])
def test_an_open_writer_with_the_newest_xid_holds_the_watermark(small, shape):
    """GH-12's third check (M-A): the writer still open is the newest xid there is, so a snapshot's xmax (one past the
    newest *completed* xid) doesn't bound it, and `fcaef726` moved the watermark past its seqs: its passages stayed live
    after it committed. The run's own xid, taken after its read of the sequence, does bound it."""
    led = small
    if shape == "two_phase" and int(led.conn.execute("SHOW max_prepared_transactions").fetchone()[
            "max_prepared_transactions"]) == 0:
        pytest.skip("max_prepared_transactions is 0 on this server (two-phase commit off)")
    withdraw(led, DROPPED[3:])
    led.retire_for_search()
    assert led.retire_for_search()["caught_up"]  # a watermark in place
    older = psycopg.connect(DSN, autocommit=True) if shape == "two_writers" else None
    if older is not None:
        older.execute("BEGIN")
        older.execute("CREATE TEMP TABLE gh12_older (i int)")  # an older xid, about something else
    writer = Ledger.connect(schema=led.schema())
    gid = f"gh12_{led.schema()}"
    try:
        writer.conn.execute("BEGIN")
        if shape == "savepoint":
            writer.conn.execute("SAVEPOINT s")
        writer.retract(DROPPED[0], "withdrawn")  # its xid the newest, its seqs taken, uncommitted
        if shape == "savepoint":
            writer.conn.execute("RELEASE s")
        if shape == "two_phase":
            writer.conn.execute(sql.SQL("PREPARE TRANSACTION {}").format(sql.Literal(gid)))
        for _ in range(2):
            assert not led.retire_for_search()["caught_up"]  # the mark waits on the open writer
            if older is not None and not older.closed:
                older.execute("COMMIT")
                older.close()
        if shape == "two_phase":
            led.conn.execute(sql.SQL("COMMIT PREPARED {}").format(sql.Literal(gid)))
        else:
            writer.conn.execute("COMMIT")
    finally:
        writer.close()
        if older is not None and not older.closed:
            older.close()
        if shape == "two_phase":  # a failed assertion must not leave it holding the schema's locks
            if led.conn.execute("SELECT 1 FROM pg_prepared_xacts WHERE gid = %s", (gid,)).fetchone():
                led.conn.execute(sql.SQL("ROLLBACK PREPARED {}").format(sql.Literal(gid)))
    for _ in range(3):
        led.retire_for_search()
    assert _left_live(led) == 0  # its passages too, without --full
    assert led.retire_for_search()["caught_up"]


def _pending(led) -> list[str]:
    return led.conn.execute("SELECT value FROM settings WHERE key = 'search_retire_pending'").fetchone()["value"].split(":")


def test_a_pending_value_from_another_cluster_or_an_older_form_is_dropped(small, caplog):
    """GH-12's last check: a pending xid restored from another cluster (pg_dump, blue/green) above this one's would
    hold the mark for good; one at or above the snapshot's xmax is dropped, as is the first version's two-part form."""
    led = small
    withdraw(led, DROPPED[:1])
    led.retire_for_search()
    assert led.retire_for_search()["caught_up"]
    seq, _, at = _pending(led)
    led.conn.execute("UPDATE settings SET value = %s WHERE key = 'search_retire_pending'", (f"{seq}:{2 ** 60}:{at}",))
    with caplog.at_level("INFO", logger="receiptdb.ledger"):
        run = led.retire_for_search()
    assert run["held_seconds"] == 0 and any("another database cluster" in r.getMessage() for r in caplog.records)
    assert int(_pending(led)[1]) < 2 ** 60  # replaced by this run's own
    assert led.retire_for_search()["caught_up"]
    led.conn.execute("UPDATE settings SET value = '1:2' WHERE key = 'search_retire_pending'")  # the older form
    led.retire_for_search()
    assert len(_pending(led)) == 3 and led.retire_for_search()["caught_up"]


def test_a_held_mark_is_reported_in_the_log_the_result_and_the_gauge(small, caplog, monkeypatch):
    pytest.importorskip("fastapi")
    from receiptdb import ledger as ledger_module
    from receiptdb import metrics
    from receiptdb.server import create_app
    led = small
    led.retire_for_search()
    assert led.retire_for_search()["caught_up"]
    writer = Ledger.connect(schema=led.schema())
    try:
        writer.conn.execute("BEGIN")
        writer.retract(DROPPED[0], "withdrawn")  # open: the mark will wait on it
        led.retire_for_search()  # stores a pending xid above the writer's
        seq, xid, at = _pending(led)
        led.conn.execute("UPDATE settings SET value = %s WHERE key = 'search_retire_pending'",
                         (f"{seq}:{xid}:{float(at) - 1800}",))  # held half an hour already
        monkeypatch.setattr(ledger_module, "_RETIRE_HELD_WARNED", {})
        with caplog.at_level("WARNING", logger="receiptdb.ledger"):
            run = led.retire_for_search()
            again = led.retire_for_search()
        assert not run["caught_up"] and run["held_seconds"] >= 1800 and again["held_seconds"] >= 1800
        warned = [r for r in caplog.records if "waited" in r.getMessage() and "open transaction" in r.getMessage()]
        assert len(warned) == 1  # once an hour, not every run
        monkeypatch.setenv("RECEIPTDB_METRICS", "on")
        app = create_app(schema=led.schema(), api_key="")
        app.state.search_retirement._run(led.schema())
        held = [s.value for m in metrics.REGISTRY.collect() if m.name == "receiptdb_search_retire_held_seconds"
                for s in m.samples]
        assert held and max(held) >= 1800
    finally:
        writer.conn.execute("ROLLBACK")
        writer.close()


def test_a_full_walk_that_skipped_a_locked_row_is_not_stamped_and_backs_off(small):
    led = small
    led.retire_for_search(full_after=86400)  # the first: stamps the clock, no walk
    withdraw(led)
    first = float(led.conn.execute("SELECT value FROM settings WHERE key = 'search_retire_full_at'").fetchone()["value"])
    led.conn.execute("UPDATE settings SET value = %s WHERE key = 'search_retire_full_at'", (str(first - 90000),))
    held = led.conn.execute("SELECT id FROM records WHERE kind = 'chunk' AND status = 'retracted' "
                            "AND NOT search_retired LIMIT 1").fetchone()["id"]
    locked, release = threading.Event(), threading.Event()
    t = threading.Thread(target=hold_rows, args=(led.schema(), locked, release), kwargs={"ids": [held]})
    t.start()
    try:
        assert locked.wait(10)
        run = led.retire_for_search(full_after=86400)
        assert run["full"]
        stamp = float(led.conn.execute("SELECT value FROM settings WHERE key = 'search_retire_full_at'").fetchone()["value"])
        # not stamped as done (a day ago again would be `now`): the next try in an hour
        assert first - 90000 < stamp and abs(stamp - (first + 3600 - 86400)) < 120
        assert not led.retire_for_search(full_after=86400)["full"]  # no full walk on the retry
    finally:
        release.set()
        t.join()
    led.conn.execute("UPDATE settings SET value = %s WHERE key = 'search_retire_full_at'", (str(first - 90000),))
    assert led.retire_for_search(full_after=86400)["full"]  # complete now
    done = float(led.conn.execute("SELECT value FROM settings WHERE key = 'search_retire_full_at'").fetchone()["value"])
    assert done >= first  # stamped


def test_a_run_is_paced_and_capped_and_the_next_goes_on(small, monkeypatch):
    """GK-2: at most `max_rows` marked a run, a pause after each batch that wrote, and the next run goes on from where
    this one stopped, the watermark never past what was read."""
    led = small
    led.retire_for_search()
    assert led.retire_for_search()["caught_up"]  # a watermark and a pending value in place: a capped run may promote
    withdraw(led)

    def mark_is_below_every_unread_change():
        """The watermark, read directly: no passage still live though retracted has its retraction at or below it."""
        mark = led.conn.execute("SELECT value::bigint AS m FROM settings WHERE key = 'search_retire_seq'").fetchone()["m"]
        low = led.conn.execute(
            """SELECT min(h.seq) AS s FROM status_history h JOIN records r ON r.id = h.record_id
               WHERE r.fts IS NOT NULL AND r.status = 'retracted' AND NOT r.search_retired
                 AND h.new_status = 'retracted'""").fetchone()["s"]
        assert low is None or mark < low, (mark, low)
        return mark

    sleeps = []
    monkeypatch.setattr(ledger_mod.time, "sleep", sleeps.append)
    first = led.retire_for_search(batch=1000, max_rows=2000, pause=0.25)
    assert first["capped"] and not first["caught_up"] and 2000 <= first["retired"] + first["vectors_retired"] < 3000
    assert sleeps and set(sleeps) == {0.25}
    marks = [mark_is_below_every_unread_change()]
    total = first["retired"]
    for _ in range(20):
        led.conn.execute("SELECT 1")  # (a later run: its snapshot past the previous run's xid)
        run = led.retire_for_search(batch=1000, max_rows=2000, pause=0)
        marks.append(mark_is_below_every_unread_change())
        total += run["retired"]
        if run["caught_up"]:
            break
    assert total == PER * 4 and _left_live(led) == 0
    assert marks == sorted(marks) and marks[-1] > marks[0]  # it moved, and never back


def test_the_cli_prunes_until_done_run_after_capped_run(small, monkeypatch, capsys):
    """`receipt index prune` with the cap below what there is to retire: one command, run after capped run, retires
    every passage, and leaves the watermark at the end of the history."""
    import json

    from receiptdb import cli
    led = small
    led.retire_for_search()
    assert led.retire_for_search()["caught_up"]
    withdraw(led)
    monkeypatch.setenv("RECEIPTDB_SEARCH_RETIRE_MAX_ROWS", "1000")  # 12,000 to retire; a run stops after the batch past it
    monkeypatch.setenv("RECEIPTDB_SEARCH_RETIRE_PAUSE", "0")
    runs = []
    real = Ledger.retire_for_search
    monkeypatch.setattr(Ledger, "retire_for_search", lambda self, **kw: runs.append(1) or real(self, **kw))
    cli.main(["--schema", led.schema(), "index", "prune", "--json"])
    out = json.loads(capsys.readouterr().out.splitlines()[0])["search_retirement"]
    assert len(runs) >= 3 and out["retired"] == PER * 4 and out["vectors_retired"] == PER * 4 and not out["capped"]
    assert _left_live(led) == 0
    led.conn.execute("SELECT 1")
    led.retire_for_search()  # promotes the last run's pending value: the watermark at the end of the history
    mark = led.conn.execute("SELECT value::bigint AS m FROM settings WHERE key = 'search_retire_seq'").fetchone()["m"]
    assert mark == led.conn.execute("SELECT max(seq) AS m FROM status_history").fetchone()["m"]


def test_a_capped_full_walk_goes_on_where_it_stopped(small):
    """Fable's follow-up: a full walk a cap stops resumes from its cursor; the capped runs read each live passage about
    once in all, not once a run."""
    led = small
    withdraw(led)
    # what a full walk reads: every live passage, and every embedding of a model with no index (all of them here)
    live = led.conn.execute("SELECT count(*) FILTER (WHERE fts IS NOT NULL) + count(*) FILTER (WHERE kind = 'embedding')"
                            " AS n FROM records").fetchone()["n"]
    reads, runs = 0, 0
    run = led.retire_for_search(full=True, max_rows=1500, pause=0, batch=500)
    reads, runs = run["read"], 1
    while run["capped"]:
        run = led.retire_for_search(max_rows=1500, pause=0, batch=500)  # no --full: the cursor carries the walk on
        assert run["full"]
        reads, runs = reads + run["read"], runs + 1
    assert runs >= 3 and _left_live(led) == 0
    assert reads <= 1.3 * live, (reads, live)  # once each, with a batch's overlap
    assert led.conn.execute("SELECT 1 FROM settings WHERE key = 'search_retire_full_cursor'").fetchone() is None


def test_the_cli_waits_for_the_lock_and_says_honestly_when_it_cannot(small, monkeypatch, capsys):
    """Fable's follow-up: `receipt index prune` meeting another run's lock waits for it and then does it all; held past
    its wait, it says what it did and what is left, and exits 75."""
    import psycopg as pg

    from receiptdb import cli
    led = small
    withdraw(led)
    holder = pg.connect(DSN, autocommit=True)
    try:
        holder.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(led.schema())))
        holder.execute("SELECT pg_advisory_lock(hashtext('receiptdb:retire'), hashtext(current_schema()))")
        threading.Timer(3.0, lambda: holder.execute("SELECT pg_advisory_unlock_all()")).start()
        cli.main(["--schema", led.schema(), "index", "prune"])
        captured = capsys.readouterr()
        assert "waiting for another run" in captured.err and _left_live(led) == 0
        withdraw_more = led.put_source("again", "doc://again", {"trust": "verified", "license": "internal"})
        led.derive_many([{"kind": "chunk", "payload": f"again {i}", "inputs": [withdraw_more], "transform": "split@1"}
                         for i in range(30)])
        led.retract("doc://again", "withdrawn")
        holder.execute("SELECT pg_advisory_lock(hashtext('receiptdb:retire'), hashtext(current_schema()))")
        monkeypatch.setattr(cli, "RETIRE_LOCK_WAIT", 0.0)
        with pytest.raises(SystemExit) as e:
            cli.main(["--schema", led.schema(), "index", "prune"])
        assert e.value.code == 4  # EXIT_PARTIAL: something changed, not all (75 says nothing changed)
        assert "30 passages still to take out of what search reads" in capsys.readouterr().err
    finally:  # unlocked before closing: a closed session's lock goes a moment later, and the schema's next run is busy
        holder.execute("SELECT pg_advisory_unlock_all()")
        holder.close()


def test_a_retraction_behind_a_resumed_walks_cursor_is_still_taken_out(monkeypatch):
    """Fable's check of a7ffb2e9 (its sequence): a capped `--full` stops at its cursor; ten more documents are
    retracted, their passages behind it; the runs after it must take them out, without another --full. The walk's runs
    leave the watermark where the walk began, so the history read from there finds them."""
    led = connect(SCHEMA + "_cursor")
    try:
        led.init_schema(reset=True)
        for d in range(40):
            src = led.put_source(f"d{d}", f"doc://{d}", {"trust": "verified", "license": "internal"})
            led.derive_many([{"kind": "chunk", "payload": f"passage {d} {i}", "inputs": [src], "transform": "split@1"}
                             for i in range(100)])
        led.retire_for_search(pause=0)
        led.conn.execute("SELECT 1")
        led.retire_for_search(pause=0)
        for d in range(20):
            led.retract(f"doc://{d}", "x")
        first = led.retire_for_search(full=True, max_rows=500, batch=500, pause=0)
        assert first["full"] and first["capped"]
        cursor = led.conn.execute("SELECT value FROM settings WHERE key = 'search_retire_full_cursor'").fetchone()["value"]
        for d in range(20, 30):
            led.retract(f"doc://{d}", "x")
        assert led.conn.execute("SELECT count(*) AS n FROM records WHERE fts IS NOT NULL AND status = 'retracted' "
                                "AND NOT search_retired AND id <= %s", (cursor.split("|")[0],)).fetchone()["n"] > 0
        for _ in range(40):
            run = led.retire_for_search(max_rows=500, batch=500, pause=0)
            led.conn.execute("SELECT 1")
            if run["caught_up"]:
                break
        assert _left_live(led) == 0
    finally:
        led.close()


def _forty_documents(schema):
    led = connect(schema)
    led.init_schema(reset=True)
    for d in range(40):
        src = led.put_source(f"d{d}", f"doc://{d}", {"trust": "verified", "license": "internal"})
        led.derive_many([{"kind": "chunk", "payload": f"passage {d} {i}", "inputs": [src], "transform": "split@1"}
                         for i in range(100)])
    led.retire_for_search(pause=0)
    led.conn.execute("SELECT 1")
    led.retire_for_search(pause=0)
    return led


def _drain(led, **kw):
    for _ in range(60):
        led.conn.execute("SELECT 1")
        if led.retire_for_search(pause=0, **kw)["caught_up"]:
            return
    raise AssertionError("never caught up")


@pytest.mark.parametrize("walk", [True, False], ids=["walk", "incremental"])
def test_a_row_a_lock_skipped_in_a_capped_run_is_taken_out_later(walk):
    """Fable's check of d2158557, case A: a capped run skips a passage a lock holds; whatever later runs do (a walk's
    finishing run setting the mark it carried, or incremental runs moving it on), the mark never passes that
    passage's change, and it is taken out once the lock is gone."""
    led = _forty_documents(SCHEMA + "_skip")
    try:
        for d in range(20):
            led.retract(f"doc://{d}", "x")
        led.retire_for_search(max_rows=500, batch=500, pause=0)  # capped, incremental
        held = led.conn.execute("SELECT min(id) AS i FROM records WHERE fts IS NOT NULL AND status = 'retracted' "
                                "AND NOT search_retired").fetchone()["i"]
        locker = psycopg.connect(DSN)
        try:
            locker.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(led.schema())))
            locker.execute("SELECT 1 FROM records WHERE id = %s FOR UPDATE", (held,))
            run = led.retire_for_search(full=walk, max_rows=500, batch=500, pause=0)
            assert run["capped"] and run["full"] == walk
        finally:
            locker.rollback()
            locker.close()
        _drain(led, max_rows=500, batch=500)
        assert led.conn.execute("SELECT search_retired FROM records WHERE id = %s", (held,)).fetchone()["search_retired"]
        assert _left_live(led) == 0
    finally:
        led.close()


def test_a_first_ever_capped_walk_that_skips_a_row_sets_no_unsafe_mark():
    """Fable's check of 5f4ce68d, case 4: the ledger's first run ever is a capped --full (no mark, no pending value), a
    row is lock-skipped, and a writer is open with lower seqs. The walk carries no mark (none was commit-safe), so its
    finishing run sets none, and the writer's passages are taken out once it commits."""
    led = connect(SCHEMA + "_first")
    try:
        led.init_schema(reset=True)
        for d in range(40):
            src = led.put_source(f"d{d}", f"doc://{d}", {"trust": "verified", "license": "internal"})
            led.derive_many([{"kind": "chunk", "payload": f"passage {d} {i}", "inputs": [src], "transform": "split@1"}
                             for i in range(100)])
        writer = Ledger.connect(schema=led.schema())
        writer.conn.execute("BEGIN")
        try:
            for d in range(5):
                writer.retract(f"doc://{d}", "x")  # open, its seqs the lower ones
            for d in range(5, 25):
                led.retract(f"doc://{d}", "x")
            held = led.conn.execute("SELECT min(id) AS i FROM records WHERE fts IS NOT NULL AND status = 'retracted' "
                                    "AND NOT search_retired").fetchone()["i"]
            locker = psycopg.connect(DSN)
            try:
                locker.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(led.schema())))
                locker.execute("SELECT 1 FROM records WHERE id = %s FOR UPDATE", (held,))
                assert led.retire_for_search(full=True, max_rows=400, batch=200, pause=0)["capped"]
            finally:
                locker.rollback()
                locker.close()
            for _ in range(30):  # the walk finishes while the writer is still open
                run = led.retire_for_search(max_rows=400, batch=200, pause=0)
                if not run["full"]:
                    break
            writer.conn.execute("COMMIT")
        finally:
            writer.close()
        _drain(led, max_rows=400, batch=200)
        assert _left_live(led) == 0
    finally:
        led.close()


def test_a_mark_past_the_history_sequence_is_reset_with_a_full_walk(caplog):
    """Fable's check of 4fa271e8, case R2: a watermark ahead of the status history's sequence (a partial restore, a
    sequence reset) would skip every change until the sequence caught up. It is reported, forgotten, and every live
    passage checked: what is retracted afterwards is taken out."""
    led = _forty_documents(SCHEMA + "_ahead")
    try:
        last = led.conn.execute("SELECT pg_sequence_last_value(pg_get_serial_sequence('status_history', 'seq')) AS v"
                                ).fetchone()["v"] or 0
        led.conn.execute("UPDATE settings SET value = %s WHERE key = 'search_retire_seq'", (str(last + 400),))
        led.conn.execute("DELETE FROM settings WHERE key = 'search_retire_pending'")
        for d in range(30, 33):
            led.retract(f"doc://{d}", "x")
        with caplog.at_level("WARNING", logger="receiptdb.ledger"):
            run = led.retire_for_search(pause=0)
        assert run["full"] and any("past the status history's sequence" in r.getMessage() for r in caplog.records)
        _drain(led)
        assert _left_live(led) == 0
        for d in range(33, 35):  # and later changes are read from the history again
            led.retract(f"doc://{d}", "x")
        _drain(led)
        assert _left_live(led) == 0
    finally:
        led.close()


def test_the_models_come_from_an_index_skip_scan(small):
    """GK-3: the models `vectors` holds, without a scan of every vector."""
    led = small
    assert led._vector_models() == [EMB.model]
    statements, execute = [], led.conn.execute
    led.conn.execute = lambda q, p=None, **kw: statements.append(q) or execute(q, p, **kw)
    try:
        led._vector_models()
    finally:
        led.conn.execute = execute
    plan = " ".join(r["QUERY PLAN"] for r in execute("EXPLAIN " + statements[0]))
    assert "vectors_model_idx" in plan and "Seq Scan on vectors" not in plan, plan


def test_a_quiet_look_takes_no_xid(small):
    """GK-4: a run with nothing new since its pending value writes nothing, so it assigns no transaction ID."""
    led = small
    for _ in range(3):
        led.retire_for_search()
    other = psycopg.connect(DSN, autocommit=True)
    try:
        xmax = lambda: int(other.execute("SELECT pg_snapshot_xmax(pg_current_snapshot())::text").fetchone()[0])  # noqa: E731
        before = xmax()
        run = led.retire_for_search()
        assert run["caught_up"] and run["read"] == 0 and xmax() == before
    finally:
        other.close()


def test_point_in_time_search_still_finds_retired_passages(small):
    led = small
    then = led.conn.execute("SELECT clock_timestamp() AS t").fetchone()["t"]  # the clock the retraction is stamped by
    replay = Policy(bypass_acl=True, point_in_time=True, as_of=then)
    rare = "raregone0x7"  # in one passage, retracted below
    found_then = keyword(led, rare, replay)
    assert len(found_then) == 1
    vector_then = vector(led, policy=replay)
    withdraw(led)
    led.retire_for_search()
    vacuum(led)
    assert keyword(led, rare) == []
    assert keyword(led, rare, replay) == found_then
    assert vector(led, policy=replay) == vector_then  # exact, over every vector, retired ones included
    assert vector(led) != vector_then
    # The replay reads both full-text indexes: a BitmapOr of the live and the retired one.
    plans = explained(led, lambda led: keyword(led, rare, replay), KEYWORD)
    assert index_scans(plans, "records_fts_retired_idx") and index_scans(plans, "records_fts_live_idx")


def test_a_restored_passage_is_back_at_once(small):
    """Through the API's restore (`derive(..., restore=True)`, an identical re-derive): its passage and its embedding's
    vector come back into what search reads in the same update. (A release frees quarantined records, which are
    never retired; a released hold erases, never restores.)"""
    led = small
    rare = "raregone1x5"
    chunk = led.conn.execute("SELECT id, payload FROM records WHERE kind = 'chunk' AND payload LIKE %s",
                             (f"% {rare} %",)).fetchone()
    src = led.conn.execute("SELECT parent FROM edges WHERE child = %s", (chunk["id"],)).fetchone()["parent"]
    emb = led.conn.execute("SELECT child FROM edges WHERE parent = %s", (chunk["id"],)).fetchone()["child"]
    led.retract_ids([chunk["id"]], "withdrawn")
    assert core(led.retire_for_search()) == run_result(1, 1)
    assert led.derive("chunk", chunk["payload"], [src], "split@1", restore=True) == chunk["id"]
    row = led.conn.execute("SELECT r.status, r.search_retired, v.retired FROM records r, vectors v "
                           "WHERE r.id = %s AND v.id = %s", (chunk["id"], emb)).fetchone()
    assert row == {"status": "active", "search_retired": False, "retired": False}
    assert keyword(led, rare) == [chunk["id"]]
    assert retired_state(led)["active_retired"] == 0


def hold_rows(schema, locked, release, ids=None, restore=None):
    """In another session: lock `ids` as a cascade does, or restore a record, in an open transaction until `release`."""
    other = Ledger.connect(schema=schema)
    try:
        with other.conn.transaction():
            if restore:
                other.derive(*restore, restore=True)
            else:
                other.conn.execute("SELECT 1 FROM records WHERE id = ANY(%s) FOR UPDATE", (ids,))
            locked.set()
            release.wait(30)
    finally:
        other.close()


def test_a_run_skips_what_a_cascade_or_a_restore_holds_and_a_later_run_takes_it(small):
    led = small
    withdraw(led)
    held = led.conn.execute("SELECT id FROM records WHERE kind = 'chunk' AND status = 'retracted' ORDER BY id LIMIT 1"
                            ).fetchone()["id"]
    restored = led.conn.execute("SELECT id, payload FROM records WHERE kind = 'chunk' AND status = 'retracted' "
                                "ORDER BY id DESC LIMIT 1").fetchone()
    src = led.conn.execute("SELECT parent FROM edges WHERE child = %s", (restored["id"],)).fetchone()["parent"]
    led.conn.execute("UPDATE records SET status = 'active' WHERE id = %s", (src,))  # its source back, so it may restore
    events = [(threading.Event(), threading.Event()) for _ in range(2)]
    threads = [threading.Thread(target=hold_rows, args=(led.schema(), *events[0]), kwargs={"ids": [held]}),
               threading.Thread(target=hold_rows, args=(led.schema(), *events[1]),
                                kwargs={"restore": ("chunk", restored["payload"], [src], "split@1")})]
    for t in threads:
        t.start()
    try:
        assert all(locked.wait(10) for locked, _ in events)
        result = led.retire_for_search()  # no waiting on either
        assert result["retired"] == PER * 4 - 2 and not result["busy"]
    finally:
        for _, release in events:
            release.set()
        for t in threads:
            t.join()
    # The restore committed: active, never retired. The cascade's lock ended: the next run takes its passage, because
    # the watermark waited for both transactions (and stays below a skipped record's change).
    assert led.conn.execute("SELECT status, search_retired FROM records WHERE id = %s", (restored["id"],)).fetchone() == {
        "status": "active", "search_retired": False}
    assert led.retire_for_search()["retired"] == 1
    assert led.conn.execute("SELECT search_retired FROM records WHERE id = %s", (held,)).fetchone()["search_retired"]
    assert retired_state(led)["active_retired"] == 0


def test_runs_never_deadlock_and_one_runs_at_a_time_a_schema(small):
    led = small
    withdraw(led)
    # Two runs at once, past the advisory lock (as two releases' processes could be): row locks taken FOR NO KEY UPDATE
    # SKIP LOCKED never wait on each other, so no deadlock; together they mark each passage once.
    others = [Ledger.connect(schema=led.schema()) for _ in range(2)]
    results, errors = [], []

    def run(other):
        try:
            results.append(other._retire_for_search(run_result(), 50, False, None))
        except Exception as e:  # noqa: BLE001 - the assertion below shows it
            errors.append(e)

    threads = [threading.Thread(target=run, args=(o,)) for o in others]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors, errors
    assert sum(r["retired"] for r in results) == PER * 4 and retired_state(led)["passages"] == PER * 4
    # The lock: a second run of the same schema returns busy at once; another schema (a tenant's) runs meanwhile.
    tenant = connect(SCHEMA + "_tenant")
    tenant.init_schema(reset=True)
    try:
        src = tenant.put_source("t", "doc://t", {"trust": "verified", "license": "internal"})
        tenant.derive("chunk", "tenant passage", [src], "split@1")
        tenant.retract("doc://t", "withdrawn")
        others[0].conn.execute("SELECT pg_advisory_lock(hashtext('receiptdb:retire'), hashtext(current_schema()))")
        assert core(led.retire_for_search()) == run_result(busy=True)
        assert core(tenant.retire_for_search()) == run_result(1)
        others[0].conn.execute("SELECT pg_advisory_unlock_all()")
        assert led.retire_for_search()["busy"] is False
    finally:
        tenant.close()
        for o in others:
            o.close()


def test_the_server_retires_in_the_background(monkeypatch):
    """A retraction over the API pokes the ledger's schema; the server's one worker retires there a moment later."""
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb import search_retirement
    from receiptdb.server import create_app
    led = connect(SCHEMA + "_api")
    led.init_schema(reset=True)
    src = led.put_source("doc", "doc://api", {"trust": "verified", "license": "internal"})
    led.derive_many([{"kind": "chunk", "payload": f"passage {i}", "inputs": [src], "transform": "split@1"}
                     for i in range(20)])
    monkeypatch.setattr(search_retirement, "DELAY", 0.1)
    try:
        with TestClient(create_app(schema=SCHEMA + "_api", api_key="")) as api:
            assert api.post("/v1/retract", json={"uri": "doc://api", "reason": "withdrawn"}).json()["committed"]
            deadline = time.monotonic() + 15
            while retired_state(led)["passages"] < 20 and time.monotonic() < deadline:
                time.sleep(0.1)
        assert retired_state(led)["passages"] == 20
    finally:
        led.close()


class FakeTime:
    def __init__(self):
        self.now = 0.0

    def clock(self) -> float:
        return self.now

    def wait(self, seconds: float) -> bool:
        self.now += seconds
        return False


def test_one_worker_runs_each_poked_schema_once_an_interval():
    t, runs, spawned = FakeTime(), [], []
    retirement = SearchRetirement(300, lambda s: runs.append((s, t.now)) or {"caught_up": True}, spawn=spawned.append,
                                  clock=t.clock, wait=t.wait, delay=5)
    retirement.poke("a")
    retirement.poke("a")
    retirement.poke("b")
    assert len(spawned) == 1  # one worker a process
    spawned.pop()()
    assert runs == [("a", 5.0), ("b", 5.0)]
    retirement.poke("a")  # within its interval: at its end
    spawned.pop()()
    assert runs[-1] == ("a", 305.0)
    off = SearchRetirement(0, lambda s: runs.append(s) or {}, spawn=spawned.append)
    off.poke("a")
    assert not spawned


def test_the_worker_retries_with_a_backoff_forgets_what_is_gone_and_stops():
    t, runs, spawned = FakeTime(), [], []
    results = iter([{}, {"capped": True}, {"caught_up": False}, {"caught_up": False}, {"caught_up": False},
                    {"caught_up": True}])

    def run(schema):
        runs.append(t.now)
        result = next(results)
        if result == {}:
            raise RuntimeError("the database away")  # a failure: retried too
        return result

    retirement = SearchRetirement(30, run, spawn=spawned.append, clock=t.clock, wait=t.wait, delay=5)
    retirement.poke("a")
    spawned.pop()()
    # failed, capped, not caught up x3: 5, 10, 20, then 30 (the interval caps it), then caught up: no more
    assert [round(b - a) for a, b in zip(runs, runs[1:])] == [5, 10, 20, 30, 30]
    assert not retirement._backoff and not retirement._due
    gone = SearchRetirement(30, lambda s: {"gone": True}, spawn=spawned.append, clock=t.clock, wait=t.wait, delay=5)
    gone.poke("removed")
    spawned.pop()()
    assert not gone._last and not gone._due  # forgotten
    gone.poke("x")
    gone.poke("y")
    gone.retain({"x"})  # the tenants listed now
    assert set(gone._due) == {"x"}
    gone.stop()
    spawned.pop()()  # ends at once
    gone.poke("x")
    assert not spawned  # stopped: pokes are ignored


def test_the_worker_looks_in_on_a_quiet_ledger():
    """GH-12's third check: the daily full walk reaches a ledger no status change pokes; the worker looks in on every
    tracked ledger every `check_every` seconds (the ledger decides whether a walk is due), and stops tracking one
    the tenant refresh no longer lists."""
    t, runs, spawned = FakeTime(), [], []
    retirement = SearchRetirement(300, lambda s: runs.append((s, t.now)) or {"caught_up": True}, spawn=spawned.append,
                                  clock=t.clock, wait=lambda sec: t.wait(sec) or t.now >= 3 * 3600 + 1,
                                  delay=5, check_every=3600, jitter=lambda span: span)
    retirement.track(["quiet", "other"])
    retirement.retain({"quiet"})
    spawned.pop()()
    assert [r for r in runs if r[0] == "quiet"] == [("quiet", 3600.0), ("quiet", 7200.0), ("quiet", 10800.0)]
    assert not [r for r in runs if r[0] == "other"]


def test_busy_is_done_and_first_looks_are_spread():
    """GK-4: a run another process holds (busy) is that run's: no retry. And every process tracks every ledger at
    its start, so each first look falls at random within the interval, not all at start + interval."""
    t, runs, spawned = FakeTime(), [], []
    retirement = SearchRetirement(300, lambda s: runs.append(t.now) or {"busy": True}, spawn=spawned.append,
                                  clock=t.clock, wait=t.wait, delay=5)
    retirement.poke("a")
    spawned.pop()()
    assert runs == [5.0] and not retirement._due and not retirement._backoff
    spread = SearchRetirement(300, lambda s: {}, spawn=lambda w: None, check_every=3600)
    spread.track([f"t{i}" for i in range(50)])
    firsts = sorted(spread._due.values())
    assert firsts[-1] - firsts[0] > 1800 and all(at < time.monotonic() + 3601 for at in firsts)


def test_a_failing_run_logs_its_error_once_in_ten_minutes(monkeypatch, caplog):
    """GK-4: the run's own error (not the database going away) at ERROR with its traceback once every
    RETIRE_ERROR_REPEAT seconds a schema; the worker's retries in between log at DEBUG."""
    pytest.importorskip("fastapi")
    from receiptdb.server import create_app
    led = connect(SCHEMA + "_api")
    try:
        led.init_schema(reset=True)
        app = create_app(schema=led.schema(), api_key="")
        monkeypatch.setattr(Ledger, "retire_for_search", lambda self, **kw: 1 / 0)
        with caplog.at_level("DEBUG", logger="receiptdb.server"):
            for _ in range(3):
                assert app.state.search_retirement._run(led.schema()) == {}
        errors = [r for r in caplog.records if r.levelname == "ERROR" and "search reads" in r.getMessage()]
        assert len(errors) == 1 and errors[0].exc_info
    finally:
        led.close()


def _outage(tenants: int, hours: float = 4.0) -> tuple[int, int]:
    """retire_outage.py's shape: `tenants` tracked at start (looks hourly), the database away from the first hour for
    `hours`: the runs and probes (each a connection attempt) during the outage, and the tenants run once it is back."""
    t, runs, spawned, probes = FakeTime(), [], [], []
    end = 3600 + hours * 3600

    def run(schema):
        runs.append((t.now, schema))
        t.now += 0.01
        return {"down": True} if 3600 <= t.now < end else {"caught_up": True}

    retirement = SearchRetirement(300, run, spawn=spawned.append, clock=t.clock,
                                  wait=lambda sec: t.wait(sec) or t.now > end + 3 * 3600, delay=5, check_every=3600,
                                  probe=lambda: probes.append(t.now) or not 3600 <= t.now < end)
    retirement.track([f"t{i}" for i in range(tenants)])
    spawned.pop()()
    during = sum(1 for at, _ in runs if 3600 <= at < end) + sum(1 for at in probes if 3600 <= at < end)
    after = {schema for at, schema in runs if end <= at < end + 3600 + 600}  # held looks spread over the next hour
    return during, len(after)


def test_an_outage_pauses_the_whole_worker_on_one_probe():
    """During an outage the worker probes alone, its wait doubling to five minutes: the attempts an hour stay
    about the same however many ledgers there are (they were 12 a tenant an hour), and every ledger runs once back."""
    small_during, small_after = _outage(50)
    large_during, large_after = _outage(500)
    assert small_during <= 4 * (3600 / 300) + 10 and large_during <= small_during + 2  # ~12 an hour, not per tenant
    assert small_after == 50 and large_after == 500


def test_one_ledger_whose_runs_keep_failing_starves_no_other():
    """7851ec3a's review: the outage probe is no ledger's. A ledger whose backend keeps dying reports `down`, the probe
    answers, and that ledger backs off on its own while the others keep their hourly looks."""
    t, runs, spawned = FakeTime(), [], []
    end = 6 * 3600

    def run(schema):
        runs.append(schema)
        t.now += 0.01
        return {"down": True} if schema == "bad" else {"caught_up": True}

    retirement = SearchRetirement(300, run, spawn=spawned.append, clock=t.clock, wait=lambda sec: t.wait(sec) or
                                  t.now > end, delay=5, check_every=3600, jitter=lambda span: span / 2,
                                  probe=lambda: True)
    retirement.track(["bad", *(f"t{i}" for i in range(20))])
    spawned.pop()()
    others = [s for s in runs if s != "bad"]
    assert all(others.count(f"t{i}") >= 5 for i in range(20))  # every hour, as without the bad one
    assert runs.count("bad") <= 6 * 12 + 10  # its own backoff, capped at the interval


def test_after_an_outage_only_the_held_runs_resume_and_they_stay_spread():
    """7851ec3a's review: a probe that fails is an outage (no run meanwhile); once back, the runs due during it start
    at random within a minute, and the later looks keep their spread-out times."""
    t, runs, spawned = FakeTime(), [], []
    start, end = 1800.0, 2400.0
    away = lambda: start <= t.now < end  # noqa: E731
    retirement = SearchRetirement(300, lambda s: runs.append((t.now, s)) or ({"down": True} if away() else
                                  {"caught_up": True}), spawn=spawned.append, clock=t.clock,
                                  wait=lambda sec: t.wait(sec) or t.now > end + 120, delay=5, check_every=3600,
                                  probe=lambda: not away())
    retirement.track([f"t{i}" for i in range(200)])
    before = dict(retirement._due)
    spawned.pop()()
    assert len([at for at, _ in runs if start <= at < end]) <= 1  # the run that found it; then the probe alone
    later = {s: at for s, at in before.items() if at > end + 180}  # due after the simulation stops
    assert all(retirement._due.get(s) == at for s, at in later.items())  # untouched
    due = sorted(retirement._due.values())
    assert max(sum(1 for d in due if w <= d < w + 60) for w in due) <= 50  # no bunch of the 200 in any minute


def test_the_servers_run_maps_a_gone_database_to_down(monkeypatch):
    pytest.importorskip("fastapi")
    from receiptdb.server import create_app
    led = connect(SCHEMA + "_api")
    try:
        led.init_schema(reset=True)
        app = create_app(schema=led.schema(), api_key="")

        def gone(self, **kw):
            raise psycopg.OperationalError("server closed the connection unexpectedly")  # no SQLSTATE: the link lost

        monkeypatch.setattr(Ledger, "retire_for_search", gone)
        assert app.state.search_retirement._run(led.schema()) == {
            "down": True, "error": "server closed the connection unexpectedly"}
        assert app.state.search_retirement._probe() is True  # the database itself answers
    finally:
        led.close()


def test_a_long_outage_leaves_the_hourly_looks_spread():
    """Fable's follow-up: an hour's outage holds every ledger's look; once back, each restarts at a random moment
    across the look interval, a fresh phase, so the busiest minute an hour later is near the spread before it."""
    t, runs, spawned = FakeTime(), [], []
    start, end, stop = 1800.0, 5400.0, 5400.0 + 3 * 3600
    away = lambda: start <= t.now < end  # noqa: E731
    retirement = SearchRetirement(300, lambda s: runs.append(t.now) or ({"down": True} if away() else
                                  {"caught_up": True}), spawn=spawned.append, clock=t.clock,
                                  wait=lambda sec: t.wait(sec) or t.now > stop, delay=5, check_every=3600,
                                  probe=lambda: not away())
    retirement.track([f"t{i}" for i in range(500)])
    spawned.pop()()

    def busiest(lo, hi):
        times = sorted(at for at in runs if lo <= at < hi)
        return max(sum(1 for x in times if w <= x < w + 60) for w in times), len(times)

    before, n_before = busiest(0, start)
    after, n_after = busiest(stop - 3600, stop)
    assert n_after >= 450  # every ledger looked in on in the last hour
    assert after <= 2 * max(before, 500 * 60 / 3600) + 10, (before, after)  # not 500 in one minute


def test_a_poison_ledger_counts_as_its_own_failure_not_an_outage(caplog):
    """Fable's follow-up: a ledger whose runs lose their connection while the database answers is counted
    (`background_failed`) and logged as that ledger's failure; an outage is neither."""
    t, spawned, failures = FakeTime(), [], []
    down = {"value": False}
    retirement = SearchRetirement(300, lambda s: {"down": True, "error": "terminating connection"}, spawn=spawned.append,
                                  clock=t.clock, wait=lambda sec: t.wait(sec) or t.now > 400, delay=5,
                                  probe=lambda: not down["value"], on_failure=lambda s, why: failures.append((s, why)))
    with caplog.at_level("WARNING", logger="receiptdb.server"):
        retirement.poke("bad")
        spawned.pop()()
    assert failures and failures[0] == ("bad", "terminating connection")
    assert any("schema bad failed: terminating connection (the database itself answers)" in r.getMessage()
               for r in caplog.records)
    failures.clear()
    down["value"] = True  # an outage: the probe fails; nothing is the ledger's
    t.now = 0.0
    other = SearchRetirement(300, lambda s: {"down": True}, spawn=spawned.append, clock=t.clock,
                             wait=lambda sec: t.wait(sec) or t.now > 400, delay=5, probe=lambda: not down["value"],
                             on_failure=lambda s, why: failures.append((s, why)))
    other.poke("x")
    spawned.pop()()
    assert not failures


def test_the_server_counts_a_poison_ledger_in_background_failures(monkeypatch):
    pytest.importorskip("fastapi")
    from receiptdb import metrics
    from receiptdb.server import create_app
    led = connect(SCHEMA + "_api")
    try:
        led.init_schema(reset=True)
        app = create_app(schema=led.schema(), api_key="")

        def count():
            return sum(s.value for m in metrics.REGISTRY.collect() if m.name == "receiptdb_background_failures"
                       for s in m.samples if s.name.endswith("_total") and s.labels.get("task") == "search_retirement")

        before = count()
        app.state.search_retirement._on_failure(led.schema(), "terminating connection")
        assert count() == before + 1
    finally:
        led.close()


def test_a_poked_run_held_by_an_outage_comes_within_a_minute_of_the_return():
    """Fable's check of a7ffb2e9: a poked ledger whose run met the outage keeps its flag, so it runs within the minute
    after the database returns, not at a random point of the hour."""
    t, runs, spawned = FakeTime(), [], []
    start, end = 100.0, 1900.0
    away = lambda: start <= t.now < end  # noqa: E731
    retirement = SearchRetirement(300, lambda s: runs.append((t.now, s)) or ({"down": True} if away() else
                                  {"caught_up": True}), spawn=spawned.append, clock=t.clock,
                                  wait=lambda sec: t.wait(sec) or t.now > end + 3600, delay=5, check_every=3600,
                                  probe=lambda: not away(), jitter=lambda span: span * 0.9)
    retirement.track([f"t{i}" for i in range(20)])
    t.now = start + 1
    retirement.poke("poked")
    spawned.pop()()
    poked = [at for at, s in runs if s == "poked" and at >= end]
    assert poked and poked[0] - end < 300 + 60  # the probe (every 5 min at most), then within its minute


def test_the_servers_run_never_creates_a_schema(monkeypatch):
    """GH-12's second review (M-B): a tenant removed while its run was due is reported gone, and not created again
    (`Ledger.connect` would have)."""
    pytest.importorskip("fastapi")
    from receiptdb.server import create_app
    led = connect(SCHEMA + "_api")
    try:
        led.init_schema(reset=True)
        app = create_app(schema=SCHEMA + "_api", api_key="")
        led.conn.execute("DROP SCHEMA IF EXISTS receipt_test_search_retired_gone CASCADE")
        assert app.state.search_retirement._run("receipt_test_search_retired_gone") == {"gone": True}
        assert led.conn.execute("SELECT to_regnamespace('receipt_test_search_retired_gone') AS n").fetchone()["n"] is None
        assert app.state.search_retirement._run(led.schema())["busy"] is False
    finally:
        led.close()
