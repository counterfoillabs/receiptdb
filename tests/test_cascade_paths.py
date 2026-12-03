"""The status cascade's two paths (roadmap M5-45): a cascade of at most CASCADE_BATCH records takes today's two
statements; a larger one keeps its work in two temporary tables (`todo`, `done`) and the client holds counts, one batch
and the first IMPACT_IDS (id, kind) pairs. Every operation on the path gives what the old implementation gave
(`tests/cascade_oracle.py`, the oracle), on both paths; the client's memory doesn't grow with the cascade."""

import json
import os
import random
import re
import subprocess
import sys
import textwrap
import types
from collections import Counter

import psycopg
import pytest

from receiptdb import Ledger
from receiptdb import ledger as ledger_mod
from receiptdb.ledger import IMPACT_IDS, CascadeContentionError, CascadeTimeoutError, Impact, _stage
from tests.cascade_oracle import cascade_today
from tests.helpers import DSN, RoundTrips, explain

NEW, OLD = "receipt_test_cascade_new", "receipt_test_cascade_old"
L = {"trust": "verified", "license": "internal"}
TODO, DONE = _stage("cascade_todo"), _stage("cascade_done")
BATCH = ledger_mod.CASCADE_BATCH  # the default, before any test sets it


def ledger_at(schema: str) -> Ledger:
    try:
        led = Ledger.connect(schema=schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    return led


@pytest.fixture
def led():
    led = ledger_at(NEW)
    yield led
    led.close()


@pytest.fixture
def pair():
    new, old = ledger_at(NEW), ledger_at(OLD)
    old._cascade = types.MethodType(cascade_today, old)  # the oracle: the implementation before M5-45
    yield new, old
    new.close()
    old.close()


def fanout(led, n: int, uri: str = "doc://big", answers: int = 0) -> tuple[str, list[str]]:
    src = led.put_source(f"the document at {uri}", uri, L)
    ids = []
    for start in range(0, n, 1000):
        ids += led.derive_many([{"kind": "chunk", "payload": f"chunk {uri} {i}", "inputs": [src], "transform": "split@1"}
                                for i in range(start, min(n, start + 1000))])
    for k in range(answers):
        ids.append(led.record_answer(f"q {k}", f"a {k}", [ids[k]], "agent@1", asked_by=f"user{k % 3}"))
    return src, ids


def graph(led, seed: int) -> dict:
    """A random derivation graph from `seed`, the same in any schema (IDs are content-addressed; answers are found by
    their question): six sources, a second version of the first, four parts of the second, five levels of chunks and
    summaries from one to three records above (fan-out, diamonds, children shared across sources), answers from several
    askers, and mixed statuses set by hand (some quarantined, some retracted)."""
    rnd = random.Random(seed)
    sources = [led.put_source(f"source {seed} {i}", f"doc://g/{i}", L) for i in range(6)]
    second = led.put_source(f"source {seed} 0, second version", "doc://g/0", L)
    parts = [led.derive("part", f"part {seed} {j}", [sources[1]], "version:paragraph@1",
                        meta={"source": "doc://g/1", "doc": "d1"}) for j in range(4)]
    above, records = sources + [second] + parts, []
    for level in range(5):
        made = led.derive_many([
            {"kind": rnd.choice(["chunk", "summary"]), "payload": f"r {seed} {level} {j}",
             "inputs": sorted(set(rnd.sample(above, rnd.randint(1, 3)))), "transform": rnd.choice(["split@1", "summ@1"])}
            for j in range(rnd.randint(6, 14))])
        records += made
        above += made
    for k in range(6):
        led.record_answer(f"q {seed} {k}", f"a {seed} {k}", sorted(set(rnd.sample(records, 2))), "agent@1",
                          asked_by=f"user{k % 4}")
    hand = rnd.sample(records, 6)
    led.conn.execute("UPDATE records SET status = 'quarantined' WHERE id = ANY(%s)", (hand[:3],))
    led.conn.execute("UPDATE records SET status = 'retracted' WHERE id = ANY(%s)", (hand[3:],))
    return {"sources": sources, "second": second, "parts": parts, "records": records}


KEY = "CASE WHEN r.kind = 'answer' THEN split_part(r.payload, E'\\nat: ', 1) ELSE r.id END"


def keys(led) -> dict:
    return {r["id"]: r["k"] for r in led.conn.execute(f"SELECT r.id, {KEY} AS k FROM records r")}


def state(led) -> dict:
    """What a cascade writes, keyed so two schemas compare: statuses, the history, the queue, the links and the last
    cascade event."""
    k = keys(led)
    ev = led.conn.execute("SELECT op, detail FROM events WHERE op <> 'derive' ORDER BY id DESC LIMIT 1").fetchone()
    detail = dict(ev["detail"]) if ev else {}
    if "answers" in detail:
        if led.schema() == NEW:  # the oracle lists them in change order
            assert detail["answers"] == sorted(detail["answers"])  # by ID (M5-45's decision)
        detail["answers"] = sorted(k[a] for a in detail["answers"])
    return {
        "status": sorted((k[r["id"]], r["status"], r["status_reason"]) for r in led.conn.execute(
            "SELECT id, status, status_reason FROM records")),
        "history": sorted(Counter((k[r["record_id"]], r["old_status"], r["new_status"], r["reason"]) for r in
                                  led.conn.execute("SELECT * FROM status_history")).items()),
        "queue": sorted((k[r["record_id"]], r["reason"], r["state"]) for r in led.conn.execute("SELECT * FROM rederive_queue")),
        "links": sorted((k[r["old_id"]], k[r["new_id"]]) for r in led.conn.execute("SELECT * FROM supersessions")),
        "event": (ev["op"] if ev else None, detail),
    }


def summary(led, impact: Impact) -> dict:
    k = keys(led)
    return {"count": impact.count, "by_kind": dict(impact.by_kind), "committed": impact.committed,
            "records": sorted((k[i], kind) for i, kind in impact.records), "passes": impact.passes}


def operations(led, g: dict) -> list:
    """Every operation on the cascade's path, each as a dry run and then for real, in one order."""
    r = g["records"]
    return [
        lambda dry: led.quarantine("doc://g/2", "review", dry_run=dry),
        lambda dry: led.mark_stale("summ@1", "model changed", dry_run=dry),
        lambda dry: led.retract_ids([r[3], r[10]], "wrong", dry_run=dry),
        lambda dry: led.supersede("doc://g/0", g["second"], "new version", dry_run=dry),
        lambda dry: led.supersede_ids([r[5]], "replaced", dry_run=dry),
        lambda dry: led.supersede_parts("doc://g/1", g["parts"][:2], "amended", dry_run=dry),
        lambda dry: led.retract_parts("d1", "withdrawn", dry_run=dry),
        lambda dry: led.retract("doc://g/3", "withdrawn", dry_run=dry),
        lambda dry: led.retract("doc://g/4", "withdrawn", dry_run=dry),
    ]


@pytest.mark.parametrize("batch", [3, 7, BATCH])
@pytest.mark.parametrize("seed", [1, 2, 3])
def test_every_cascade_writes_what_the_old_implementation_wrote(pair, monkeypatch, seed, batch):
    """Test 1: random graphs at small batches (most cascades on the large path, the ones of a few records on the
    small) and at the default (all small): the same statuses, history, queue, links, event (the answers by ID) and
    Impact, for every operation and its dry run."""
    new, old = pair
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", batch)
    g_new, g_old = graph(new, seed), graph(old, seed)
    assert state(new) == state(old)
    went = []
    go_large = ledger_mod._StatusCascade._go_large
    monkeypatch.setattr(ledger_mod._StatusCascade, "_go_large", lambda self: went.append(1) or go_large(self))
    for a, b in zip(operations(new, g_new), operations(old, g_old)):
        before = state(new)
        assert summary(new, a(True)) == summary(old, b(True))
        assert state(new) == before  # a dry run changes nothing
        assert summary(new, a(False)) == summary(old, b(False))
        assert state(new) == state(old)
    assert bool(went) == (batch < BATCH)  # the small batches reached the large path
    assert not new.conn.execute("SELECT 1 FROM pg_class WHERE relname IN (%s, %s)", (TODO, DONE)).fetchone()


def catalogue_inserts(led) -> int:
    """`pg_class` rows inserted in this transaction so far (a temporary table is one, its TOAST table another)."""
    return led.conn.execute("SELECT n_tup_ins AS n FROM pg_stat_xact_sys_tables WHERE relname = 'pg_class'"
                            ).fetchone()["n"]


def test_the_paths_meet_at_cascade_batch(pair, monkeypatch):
    """Test 2: exactly CASCADE_BATCH found takes the small path (no temporary table, no catalogue row written: two
    walks), CASCADE_BATCH + 1 the large; both write what the oracle writes."""
    new, old = pair
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 30)
    for led in (new, old):
        fanout(led, 29, "doc://n")       # 30 found: the source and its 29 chunks
        fanout(led, 30, "doc://n1")      # 31
    for uri, large in (("doc://n", False), ("doc://n1", True)):
        with new.conn.transaction(force_rollback=True):
            before = catalogue_inserts(new)
            impact = new.retract(uri, "withdrawn")
            assert (catalogue_inserts(new) > before) == large
        assert summary(new, new.retract(uri, "withdrawn")) == summary(old, old.retract(uri, "withdrawn"))
        assert impact.count == (30 if uri == "doc://n" else 31)
        assert state(new) == state(old)


def test_a_small_cascade_is_still_two_walks(led):
    """The common case keeps today's round trips: the seeds' lock, the walk that changes them, the confirming walk,
    and the queue and the event; no temporary table."""
    fanout(led, 4, answers=2)
    counter = RoundTrips().install()
    try:
        impact, n, _ = counter.measure(lambda: led.retract("doc://big", "withdrawn"))
    finally:
        counter.on = False
    walks = [s for s in counter.sql if "WITH RECURSIVE downstream" in s]
    assert impact.count == 7 and sum(counter.sql[s] for s in walks) == 2
    assert not [s for s in counter.sql if "CREATE TEMP" in s or TODO in s]
    assert impact.askers == 2  # user0 and user1


def test_a_large_cascade_makes_a_few_statements_a_batch(led, monkeypatch):
    """The large path's round trips: a constant, then one statement a batch, however many records; no statement per
    record, and no array of the cascade's IDs sent back (PC-3's shape)."""
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 100)
    fanout(led, 2_000, answers=3)
    sent, execute = [], led.conn.execute

    def sizes(query, params=None, *a, **kw):
        values = params.values() if isinstance(params, dict) else (params or ())
        sent.append(max([len(v) for v in values if isinstance(v, (list, tuple))], default=0))
        return execute(query, params, *a, **kw)

    monkeypatch.setattr(led.conn, "execute", sizes)
    counter = RoundTrips().install()
    try:
        impact, n, repeated = counter.measure(lambda: led.retract("doc://big", "withdrawn"))
    finally:
        counter.on = False
    batches = sum(v for s, v in counter.sql.items() if s.startswith("WITH u AS (UPDATE records"))
    assert impact.count == 2_004 and 20 <= batches <= 30  # about 2,004 / 100, by block range
    assert n <= 25 + batches, (n, counter.sql)
    assert max(sent) <= 2  # the seeds' and the statuses' arrays: no batch of IDs, no queue of every changed ID


def test_the_queue_is_judged_after_every_update(pair, monkeypatch):
    """Test 3: a record whose only active input is retracted by the same cascade (in whichever batch) isn't queued; a
    diamond child with an active input from another source is."""
    new, old = pair
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 5)
    out = []
    for led in (new, old):
        src, chunks = fanout(led, 40)
        _, others = fanout(led, 2, "doc://other")
        only = led.derive_many([{"kind": "summary", "payload": f"only {i}", "inputs": [chunks[i]], "transform": "summ@1"}
                                for i in range(0, 40, 4)])
        diamond = led.derive_many([{"kind": "summary", "payload": f"diamond {i}", "inputs": sorted([chunks[i], others[0]]),
                                    "transform": "summ@1"} for i in range(1, 40, 8)])
        led.retract("doc://big", "withdrawn")
        queued = {r["record_id"] for r in led.conn.execute("SELECT record_id FROM rederive_queue")}
        assert queued == set(diamond) and not queued & set(only)
        out.append(state(led))
    assert out[0] == out[1]


def test_the_impact_lists_the_first_ten_thousand(pair, monkeypatch):
    """Test 4: a cascade of more than IMPACT_IDS: `records` holds IMPACT_IDS, `records_truncated`, `count` and
    `by_kind` exact, on both paths; the HTTP response keeps its shape (the oracle's, through the same `_impact`)."""
    from receiptdb.server import _impact
    new, old = pair
    for led in (new, old):
        fanout(led, IMPACT_IDS, answers=1)
    for batch in (BATCH, 1_000):
        monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", batch)
        a, b = new.retract("doc://big", "x", dry_run=True), old.retract("doc://big", "x", dry_run=True)
        if batch > IMPACT_IDS + 2:  # the small path: the first IMPACT_IDS in the walk's order, as the oracle's
            assert a.records == b.records[:IMPACT_IDS]
        assert a.count == b.count == IMPACT_IDS + 2 and a.by_kind == b.by_kind
        assert len(a.records) == IMPACT_IDS and a.records_truncated and not b.records_truncated
        assert len(set(a.records)) == IMPACT_IDS and set(a.records) <= set(b.records)
        ja, jb = _impact(a), _impact(b)
        assert ja.keys() == jb.keys() and len(ja["records"]) == len(jb["records"]) == IMPACT_IDS
        assert {k: v for k, v in ja.items() if k not in ("records", "seconds")} == \
               {k: v for k, v in jb.items() if k not in ("records", "seconds")}
        assert ja["records_truncated"] is True and ja["count"] == IMPACT_IDS + 2
    built = Impact("relabel", committed=True, records=[("a", "source"), ("b", "chunk"), ("c", "chunk")])
    assert built.count == 3 and built.by_kind == Counter({"chunk": 2, "source": 1}) and not built.records_truncated


def test_the_large_path_leaves_nothing_behind(led, monkeypatch):
    """Test 5: a large dry run, a large cascade rolled back by its caller, a nested savepoint rolled back, and two large
    cascades in one caller's transaction (each creates its tables afresh): nothing changed where it rolled back, and no
    temporary relation left after any of them."""
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 10)
    fanout(led, 40, "doc://a")
    fanout(led, 40, "doc://b")

    def left() -> list:
        return led.conn.execute("SELECT relname FROM pg_class WHERE relname IN (%s, %s)", (TODO, DONE)).fetchall()

    def active() -> int:
        return led.conn.execute("SELECT count(*) AS n FROM records WHERE status = 'active'").fetchone()["n"]

    assert led.retract("doc://a", "x", dry_run=True).count == 41 and not left() and active() == 82
    with led.conn.transaction(force_rollback=True):
        assert led.retract("doc://a", "x").count == 41 and not left()
    assert active() == 82
    with led.conn.transaction():
        try:
            with led.conn.transaction():
                led.retract("doc://a", "x")
                raise RuntimeError("the caller's own error")
        except RuntimeError:
            pass
        assert active() == 82 and not left()
        assert led.retract("doc://a", "x").count == 41 and not left()
        assert led.retract("doc://b", "x").count == 41 and not left()
    assert active() == 0 and not left()


def test_a_table_left_under_the_name_fails_loudly(led, monkeypatch):
    """Never `IF NOT EXISTS` on the large path (Fable's build note 2): a table already there under this release's
    name (it can't be, as each cascade drops its own and `ON COMMIT DROP` backs that) makes the cascade fail with
    nothing changed, rather than reuse a table without this transaction's `ON COMMIT DROP`. Another release's tables,
    named by its schema version, are no obstacle (a rolling upgrade on a pooled backend)."""
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 10)
    fanout(led, 40)
    other = f"_stage_cascade_todo_{ledger_mod.SCHEMA_VERSION - 1}"
    with led.conn.transaction(force_rollback=True):  # one backend under a transaction pooler too
        led.conn.execute(f"CREATE TEMP TABLE {other} (id text, something_else int)")
        assert led.retract("doc://big", "x", dry_run=True).count == 41
        led.conn.execute(f"CREATE TEMP TABLE {TODO} (id text)")
        with pytest.raises(psycopg.errors.DuplicateTable):
            led.retract("doc://big", "x")
        assert led.conn.execute("SELECT count(*) AS n FROM records WHERE status = 'active'").fetchone()["n"] == 41


@pytest.mark.parametrize("batch", [3, BATCH])
def test_a_child_committed_between_passes_is_found_on_both_paths(led, monkeypatch, batch):
    """Test 6: a child committed after the first walk is found by the second pass, on either path; the second pass's
    batches cover its own rows of `todo` (one new row: one batch); twenty passes of that give up, rolled back."""
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", batch)
    src, chunks = fanout(led, 5)
    other = psycopg.connect(DSN, autocommit=True)
    other.execute(psycopg.sql.SQL("SET search_path = {}").format(psycopg.sql.Identifier(led.schema())))
    added, batches, walks, parent = [], [], [], [chunks[0]]
    execute = led.conn.execute

    def add_child() -> None:
        rid = ledger_mod.record_id("chunk", f"late {len(added)}", parent, "split@1", None)
        other.execute("""INSERT INTO records (id, kind, payload, transform, trust, license, license_rank, ai_generated, pii,
                                              origins, status) VALUES (%s, 'chunk', 'late', 'split@1', 3, 'internal', 0,
                                              false, false, ARRAY['doc://big'], 'active')""", (rid,))
        other.execute("INSERT INTO edges (child, parent) VALUES (%s, %s)", (rid, parent[0]))
        added.append(rid)

    def spying(query, params=None, *a, **kw):
        result = execute(query, params, *a, **kw)
        text = query if isinstance(query, str) else query.as_string(led.conn)
        if "WITH RECURSIVE downstream" in text:
            walks.append(1)
            # After the first pass's walk: on the large path the probe, then the walk into `todo`.
            if len(walks) >= first_walk and len(added) < limit:
                add_child()
        if text.lstrip().startswith("WITH u AS (UPDATE records"):
            batches.append(len(walks))  # the walks so far: which pass this batch belongs to
        return result

    try:
        limit, first_walk = 1, (2 if batch == 3 else 1)
        monkeypatch.setattr(led.conn, "execute", spying)
        impact = led.retract("doc://big", "withdrawn")
        assert impact.count == 7 and impact.passes == 2
        if batch == 3:
            # Walks: the probe, pass 1's into `todo`, pass 2's (its one new row), pass 3's (none). Pass 2 is one batch:
            # its own row, not pass 1's again.
            assert batches.count(3) == 1 and batches.count(4) == 0
        monkeypatch.setattr(ledger_mod, "CASCADE_PASSES", 3)
        limit, first_walk = 10**6, 1
        monkeypatch.setattr(led.conn, "execute", execute)
        _, more = fanout(led, 5, "doc://more")
        parent[0] = more[0]
        monkeypatch.setattr(led.conn, "execute", spying)
        with pytest.raises(CascadeContentionError, match="3 passes"):
            led.retract("doc://more", "withdrawn")
    finally:
        monkeypatch.setattr(led.conn, "execute", execute)
        other.close()
    # Rolled back: doc://more's source and chunks, and the children committed under it meanwhile, all still active.
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE status = 'active'").fetchone()["n"] == 6 + len(added) - 1


def test_a_large_cascade_over_its_statement_timeout_fails_cleanly(led, monkeypatch):
    """Test 8, the statement ceiling on the large path (the clock between batches is test_cascade_bounds'
    `test_a_batched_cascade_stops_at_its_ceiling_between_batches`, now on this path)."""
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 500)
    fanout(led, 3_000)
    led.cascade_timeout = 0.001
    with pytest.raises(CascadeTimeoutError, match="nothing changed"):
        led.retract("doc://big", "withdrawn")
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE status = 'active'").fetchone()["n"] == 3_001
    assert not led.conn.execute("SELECT 1 FROM pg_class WHERE relname IN (%s, %s)", (TODO, DONE)).fetchone()
    led.cascade_timeout = 600
    assert led.retract("doc://big", "withdrawn").count == 3_001


def test_the_askers_line_comes_from_the_cascade(led, monkeypatch, capsys):
    """Test 11's new piece: `receipt impact` prints the askers counted in the cascade's transaction, the same on both
    paths, without sending the answers' IDs back."""
    from receiptdb.cli import impact_lines
    fanout(led, 30, answers=5)  # user0, user1, user2
    small = impact_lines(led, led.retract("doc://big", "x", dry_run=True))
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 10)
    large = impact_lines(led, led.retract("doc://big", "x", dry_run=True))
    assert small == large and any(re.search(r"answer\s+5\s+flag · 3 askers", line) for line in small)


MEMORY = textwrap.dedent("""
    import json, resource, sys, time
    from receiptdb import Ledger
    led = Ledger.connect(sys.argv[1], sys.argv[2])
    led.cascade_timeout = 0
    led.conn.execute("SELECT 1")
    base = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    t = time.perf_counter()
    impact = led.retract("doc://big", "x", dry_run=True)
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    unit = 1 if sys.platform == "darwin" else 1024  # bytes on macOS, KiB on Linux
    print(json.dumps({"rise_mb": (peak - base) * unit / 2**20, "count": impact.count, "s": time.perf_counter() - t}))
""")


def load_fanout(led, n: int, uri: str = "doc://big") -> None:
    """One source over `n` chunks and `n` embeddings (the cascade bench's shape, without vectors), by COPY, with
    64-hex IDs as `record_id` makes them."""
    import hashlib
    mk = lambda s: hashlib.sha256(f"{uri} {s}".encode()).hexdigest()  # noqa: E731
    with led.conn.transaction(), led.conn.cursor() as cur:
        with cur.copy("COPY records (id, kind, payload, uri, transform, trust, license, license_rank, ai_generated, pii, "
                      "origins, acl) FROM STDIN") as copy:
            copy.write_row((mk("s"), "source", "the document", uri, "source", 3, "internal", 0, False, False, [uri], "[]"))
            for i in range(n):
                copy.write_row((mk(f"c{i}"), "chunk", f"chunk {i}", None, "split@1", 3, "internal", 0, False, False, [uri], "[]"))
                copy.write_row((mk(f"e{i}"), "embedding", "", None, "embed:m", 3, "internal", 0, False, False, [uri], "[]"))
        with cur.copy("COPY edges (child, parent) FROM STDIN") as copy:
            for i in range(n):
                copy.write_row((mk(f"c{i}"), mk("s")))
                copy.write_row((mk(f"e{i}"), mk(f"c{i}")))
    led.conn.execute("ANALYZE records; ANALYZE edges")


def test_the_clients_memory_doesnt_grow_with_the_cascade(led):
    """Test 10: a 200,000-descendant dry run in a fresh process rises under 50 MB (the implementation before M5-45
    rose about 240 MB here: a dict a found row, another a changed one, a tuple in the Impact), so a regression to
    O(n) fails here."""
    load_fanout(led, 100_000)
    env = {**os.environ, "PYTHONPATH": os.getcwd()}
    out = subprocess.run([sys.executable, "-c", MEMORY, DSN, led.schema()], capture_output=True, text=True, env=env,
                         timeout=600)
    assert out.returncode == 0, out.stderr
    got = json.loads(out.stdout.strip().splitlines()[-1])
    assert got["count"] == 200_001
    assert got["rise_mb"] < 50, got


def nodes(node: dict):
    yield node
    for child in node.get("Plans", []):
        yield from nodes(child)


@pytest.mark.parametrize("generic", [False, True])
def test_the_large_paths_plans_stay_bounded(led, monkeypatch, generic):
    """Test 7, custom and generic plans (psycopg prepares after five runs): each statement explained where it runs,
    inside the cascade, in a savepoint rolled back. The probe stops near CASCADE_BATCH + 1 rows; a batch is a TID range
    scan of `todo` and probes of `records_pkey`, never a scan of `records` (the join form hashed `records` a batch: 710
    s at 2M against 100 s); the queue, after ANALYZE, filters `done` on its kind before anything is joined and reads
    `edges` by child. (A cascade that is a large share of `edges`, a tenth here, hashes `edges` instead, by cost: the
    server run's 10M cascade records which it takes and its `temp_bytes`.)"""
    from tests.test_plans import rows_read, uses_index
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 1_000)
    load_fanout(led, 100_000, "doc://corpus")  # beside the cascade, as in a deployment: 200,001 records
    load_fanout(led, 2_000)  # 4,001 found: a source over 2,000 chunks, each with an embedding
    led.derive_many([{"kind": "summary", "payload": f"s {i}", "inputs": [led.conn.execute(
        "SELECT child FROM edges WHERE parent = (SELECT id FROM records WHERE uri = 'doc://big') ORDER BY child "
        "LIMIT 1 OFFSET %s", (i,)).fetchone()["child"]], "transform": "summ@1"} for i in range(3)])
    plans, execute = {}, led.conn.execute
    marks = {"probe": "LIMIT %(probe)s", "batch": "WITH u AS (UPDATE records", "queue": "INSERT INTO rederive_queue"}

    def explaining(query, params=None, *a, **kw):
        text = query if isinstance(query, str) else query.as_string(led.conn)
        name = next((n for n, m in marks.items() if m in text), None)
        if name and name not in plans:
            with led.conn.transaction(force_rollback=True):
                execute(f"SET LOCAL plan_cache_mode = {'force_generic_plan' if generic else 'force_custom_plan'}")
                plans[name] = explain(led.conn, text, params, generic=generic, execute=execute)
        return execute(query, params, *a, **kw)

    monkeypatch.setattr(led.conn, "execute", explaining)
    assert led.retract("doc://big", "withdrawn", dry_run=True).count == 4_004
    monkeypatch.setattr(led.conn, "execute", execute)
    assert plans.keys() == marks.keys()
    union = next(n for n in nodes(plans["probe"]) if n["Node Type"] == "Recursive Union")
    assert union["Actual Rows"] <= 2 * 1_001, union["Actual Rows"]
    batch = list(nodes(plans["batch"]))
    assert any(n["Node Type"] == "Tid Range Scan" and n["Relation Name"] == TODO for n in batch)
    assert uses_index(plans["batch"], "records_pkey") and rows_read(plans["batch"], "records") <= 2 * 1_000
    assert not [n for n in batch if n["Node Type"] == "Seq Scan" and n.get("Relation Name") == "records"]
    queue = list(nodes(plans["queue"]))
    scan = next(n for n in queue if n.get("Relation Name") == DONE)
    assert "kind" in scan.get("Filter", "")  # on `done`'s own kind, before anything is joined
    assert uses_index(plans["queue"], "edges_pkey"), json.dumps(plans["queue"], indent=1)
    assert not [n for n in queue if n["Node Type"] == "Seq Scan" and n.get("Relation Name") in ("records", "edges")]


@pytest.mark.parametrize("generic", [False, True], ids=["custom plan", "generic plan"])
@pytest.mark.parametrize("batch", [BATCH, 10], ids=["small path", "large path"])
def test_a_cascades_walk_reads_by_key_whatever_the_estimate(led, monkeypatch, generic, batch):
    """PostgreSQL estimates a recursive walk at about ten times its first step times the fan-out, whatever the graph.
    Joined plainly, the walk's records came from a hash join over all of `records` once a cascade had a dozen seeds
    (and its children from all of `edges`, from a few thousand), and the small path's update scanned `records` again:
    at 420,000 records a cascade from 30 answers took 55 ms against 0.4, growing with the table. Now each child is read
    from `edges` by its parent and each record by its key, on both paths, as a custom and as a generic plan, with the
    planner told to avoid nested loops (the plain join then hashed both tables whole)."""
    from tests.test_plans import rows_read
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", batch)
    load_fanout(led, 20_000, "doc://corpus")  # beside the cascade: 40,001 records, 40,000 edges
    _, ids = fanout(led, 40, "doc://small", answers=40)
    led.conn.execute("ANALYZE records; ANALYZE edges")
    chunks = ids[:40]  # the seeds: 40 chunks, an answer on each (80 records found, 40 edges)
    plans, execute = {}, led.conn.execute
    marks = {"small": "LIMIT %(probe)s", "large": f"INSERT INTO \"{TODO}\""}

    def explaining(query, params=None, *a, **kw):
        text = query if isinstance(query, str) else query.as_string(led.conn)
        name = next((n for n, m in marks.items() if m in text), None)
        if name and name not in plans:
            with led.conn.transaction(force_rollback=True):
                execute(f"SET LOCAL plan_cache_mode = {'force_generic_plan' if generic else 'force_custom_plan'}")
                execute("SET LOCAL enable_nestloop = off")
                plans[name] = explain(led.conn, text, params, generic=generic, execute=execute)
        return execute(query, params, *a, **kw)

    monkeypatch.setattr(led.conn, "execute", explaining)
    assert led.retract_ids(chunks, "withdrawn", dry_run=True).count == 80
    monkeypatch.setattr(led.conn, "execute", execute)
    assert plans.keys() == ({"small"} if batch == BATCH else marks.keys())  # the large path starts from the probe
    for name, p in plans.items():
        found = min(80, batch + 1)  # the probe stops at CASCADE_BATCH + 1 (and then changes nothing)
        changed = 2 * 80 if name == "small" and batch == BATCH else 0  # the update reads each by key and returns it
        assert rows_read(p, "records") <= (found if name == "small" else 80) + changed, json.dumps(p, indent=1)
        assert rows_read(p, "edges") <= 40, json.dumps(p, indent=1)
        assert not [n for n in nodes(p) if n["Node Type"] == "Seq Scan" and n.get("Relation Name") in ("records", "edges")]


def test_a_cascade_known_to_reach_a_quarter_of_the_ledger_walks_by_plain_joins(led, monkeypatch):
    """The large path's walk is by key (it costs what it finds) until the cascade is known to reach a quarter of the
    ledger's records, by its seeds or by what it has changed so far: from there hash joins over `records` and `edges`
    are the cheaper walk (a `mark_stale` of every chunk: 0.5 s a walk against 1.6 s by key at 420,000 records), and
    the planner chooses. The small path's is always by key: it stops at CASCADE_BATCH + 1."""
    from tests.test_plans import captured
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 100)
    load_fanout(led, 2_000, "doc://corpus")  # 4,001 records
    load_fanout(led, 300)                    # 601 more, under doc://big
    large = lambda statements: ["LATERAL" not in q for q, _ in statements  # noqa: E731
                                if "WITH RECURSIVE downstream" in q and "INSERT INTO" in q]
    small = lambda statements: [q for q, _ in statements if "WITH RECURSIVE downstream" in q and "LIMIT %(probe)s" in q]  # noqa: E731
    # One seed, 601 of 4,602 records: by key on both walks.
    ran = captured(led, lambda l: l.retract("doc://big", "withdrawn", dry_run=True))
    assert large(ran) == [False, False] and all("LATERAL" in q for q in small(ran)) and small(ran)
    # One seed that turns out to reach 4,001: the first walk by key, the confirming one knows.
    ran = captured(led, lambda l: l.retract("doc://corpus", "withdrawn", dry_run=True))
    assert large(ran) == [False, True]
    # Seeds that are a quarter of the ledger themselves (every chunk): plain from the first walk, and the same result.
    ran = captured(led, lambda l: l.mark_stale("split@1", "a new splitter", dry_run=True))
    assert large(ran) == [True, True] and all("LATERAL" in q for q in small(ran))
    impact = led.mark_stale("split@1", "a new splitter")
    assert impact.count == 2 * 2_300 and dict(impact.by_kind) == {"chunk": 2_300, "embedding": 2_300}
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE status = 'stale'").fetchone()["n"] == 4_600


def test_a_later_pass_with_smaller_rows_is_changed_whole(led, monkeypatch):
    """Fable's read of #204: a later pass's `todo` rows can be placed by the free space map in the gaps of the earlier
    pass's blocks, below where that pass's batches start, and never changed; the next walk then finds them still active
    and changes nothing, and the cascade "settles" with found descendants left active. Here: pass 1 walks 120,001
    rows of 64-hex IDs, and 300 children with IDs of one to three characters are committed after its walk, under one
    chunk. `todo` is truncated before each later pass (in place: no `pg_class` row written between passes), so every
    one is changed."""
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 2_000)
    load_fanout(led, 60_000)
    parent = led.conn.execute("SELECT child FROM edges WHERE parent = (SELECT id FROM records WHERE kind = 'source') "
                              "ORDER BY child LIMIT 1").fetchone()["child"]
    other = psycopg.connect(DSN, autocommit=True)
    other.execute(psycopg.sql.SQL("SET search_path = {}").format(psycopg.sql.Identifier(led.schema())))
    execute, walks, catalogue = led.conn.execute, [], []

    def spying(query, params=None, *a, **kw):
        text = query if isinstance(query, str) else query.as_string(led.conn)
        walk = "WITH RECURSIVE downstream" in text and "INSERT INTO" in text
        if walk:
            catalogue.append(execute("SELECT n_tup_upd AS n FROM pg_stat_xact_sys_tables WHERE relname = 'pg_class'"
                                     ).fetchone()["n"])
        result = execute(query, params, *a, **kw)
        if walk:
            walks.append(1)
            if len(walks) == 1:
                with other.transaction():
                    for i in range(300):
                        rid = "z" + "0123456789abcdefghijklmnopqrstuvwxyz"[i // 36] + "0123456789abcdefghijklmnopqrstuvwxyz"[i % 36]
                        other.execute("""INSERT INTO records (id, kind, payload, transform, trust, license, license_rank,
                                             ai_generated, pii, origins, status) VALUES (%s, 'chunk', 'l', 'split@1', 3,
                                             'internal', 0, false, false, ARRAY['doc://big'], 'active')""", (rid,))
                        other.execute("INSERT INTO edges (child, parent) VALUES (%s, %s)", (rid, parent))
        return result

    monkeypatch.setattr(led.conn, "execute", spying)
    try:
        impact = led.retract("doc://big", "withdrawn")
    finally:
        monkeypatch.setattr(led.conn, "execute", execute)
        other.close()
    assert impact.count == 120_001 + 300 and impact.passes == 2
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE status = 'active'").fetchone()["n"] == 0
    assert len(catalogue) == 3 and catalogue[2] == catalogue[1]  # pass 2's truncate rewrote no pg_class row


@pytest.mark.parametrize("op", ["mark_stale", "retract"])
def test_no_statement_returns_the_seeds(led, monkeypatch, op):
    """`mark_stale` by transform seeds on every record with it (every embedding of a model: millions), and the seeds'
    lock returned them all to the client. The lock now counts what it locked, and the seeds are excluded by their own
    query where the queue needs it, so no statement of a cascade returns more rows than a probe or a batch."""
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 1_000)
    load_fanout(led, 5_000)  # 5,000 embeddings by `embed:m`, the seeds of mark_stale
    returned, execute = [], led.conn.execute

    def counting(query, params=None, *a, **kw):
        cur = execute(query, params, *a, **kw)
        returned.append(cur.pgresult.ntuples if cur.pgresult is not None else 0)
        return cur

    monkeypatch.setattr(led.conn, "execute", counting)
    impact = (led.mark_stale("embed:m", "model changed") if op == "mark_stale" else
              led.retract_ids([r["id"] for r in execute("SELECT id FROM records WHERE kind = 'embedding'")], "x"))
    monkeypatch.setattr(led.conn, "execute", execute)
    assert impact.count == 5_000
    assert max(returned) <= 1_001, max(returned)
