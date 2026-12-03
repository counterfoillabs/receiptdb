"""Bounded, observable cascades (roadmap M2-05, ADR-0007): a cascade that keeps finding new descendants gives up
and rolls back instead of stopping with some left; a long one reports progress; one over its ceiling fails
cleanly, with nothing changed."""

import logging
import re

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import dict_row

from receiptdb import Ledger
from receiptdb import ledger as ledger_mod
from receiptdb.ledger import CascadeContentionError, CascadeTimeoutError, record_id
from tests.helpers import DSN

SCHEMA = "receipt_test_cascade_bounds"


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def fanout(led, n: int, uri: str = "doc://big") -> tuple[str, list[str]]:
    src = led.put_source("the document", uri, {"trust": "verified", "license": "internal"})
    ids = []
    for start in range(0, n, 1000):
        ids += led.derive_many([{"kind": "chunk", "payload": f"chunk {i}", "inputs": [src], "transform": "split@1"}
                                for i in range(start, min(n, start + 1000))])
    return src, ids


def statuses(led) -> dict:
    return {r["status"]: r["n"] for r in led.conn.execute("SELECT status, count(*) AS n FROM records GROUP BY status")}


def test_a_cascade_that_never_settles_gives_up_and_changes_nothing(led, monkeypatch):
    """Each pass of the walk finds a child committed since the last one (here: a second connection writes one
    straight after every walk, as a derive that held the inputs FOR SHARE before the cascade reached them
    would). The old loop stopped silently after 20 passes, leaving that last child active; now it raises."""
    monkeypatch.setattr(ledger_mod, "CASCADE_PASSES", 3)
    src, chunks = fanout(led, 5)
    other = psycopg.connect(DSN, autocommit=True, row_factory=dict_row)
    other.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(led.schema())))
    added = []

    def add_child(parent: str) -> None:
        # A raw insert: an edge's foreign key takes only a KEY SHARE lock on the parent, which a status update
        # (FOR NO KEY UPDATE) doesn't block, so this commits while the cascade holds the parent.
        rid = record_id("chunk", f"late {len(added)}", [parent], "split@1", None)
        other.execute("""INSERT INTO records (id, kind, payload, transform, trust, license, license_rank, ai_generated, pii,
                                              origins, status) VALUES (%s, 'chunk', 'late', 'split@1', 3, 'internal', 0,
                                              false, false, ARRAY['doc://big'], 'active')""", (rid,))
        other.execute("INSERT INTO edges (child, parent) VALUES (%s, %s)", (rid, parent))
        added.append(rid)

    execute = led.conn.execute

    def spying(query, *args, **kwargs):
        result = execute(query, *args, **kwargs)
        if "WITH RECURSIVE downstream" in str(query):
            add_child(added[-1] if added else chunks[-1])  # a new descendant, every time the cascade walks
        return result

    monkeypatch.setattr(led.conn, "execute", spying)
    try:
        with pytest.raises(CascadeContentionError, match="3 passes"):
            led.retract("doc://big", "withdrawn")
    finally:
        other.close()
    monkeypatch.setattr(led.conn, "execute", execute)
    assert len(added) == 3
    assert statuses(led) == {"active": 1 + 5 + 3}                       # rolled back: nothing retracted
    assert not [e for e in led.events() if e["op"] == "retract"]
    assert len(led.retract("doc://big", "withdrawn").records) == 1 + 5 + 3  # settles once the writes pause


def test_a_long_cascade_reports_progress_and_the_result_is_whole(led, monkeypatch, caplog):
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 100)
    monkeypatch.setattr(ledger_mod, "CASCADE_PROGRESS_EVERY", 0.0)
    from receiptdb import metrics
    src, chunks = fanout(led, 1_050)
    with caplog.at_level(logging.INFO, logger="receiptdb.ledger"):
        impact = led.retract("doc://big", "withdrawn")
    assert impact.count == len(impact.records) == 1_051 and impact.passes == 1
    lines = [r.getMessage() for r in caplog.records if "records changed so far" in r.getMessage()]
    # Over CASCADE_BATCH: the large path (M5-45), batches by block range of its `todo` table, none over the batch,
    # the "to go" counted from what the walk put there.
    progress = [re.match(r"retract: (\d+) records changed so far(?:, at least (\d+) to go)?, pass 1", line) for line in lines]
    assert all(progress) and len(lines) >= 11
    done = [int(m[1]) for m in progress]
    assert all(0 < b - a <= 100 for a, b in zip([0] + done, done))
    assert all(int(m[2]) == 1_051 - int(m[1]) for m in progress[:-1]) and done[-1] == 1_051 and not progress[-1][2]
    assert metrics.CASCADE_IN_PROGRESS.labels("retract")._value.get() == 0  # reset when the cascade ends
    assert statuses(led) == {"retracted": 1_051}
    event = [e for e in led.events() if e["op"] == "retract"][0]
    assert event["detail"]["count"] == 1_051 and event["detail"]["passes"] == 1


def test_a_cascade_over_its_ceiling_fails_cleanly(led):
    """ADR-0007, option 1: one transaction, a ceiling, and a clear error with nothing changed when it's hit."""
    fanout(led, 3_000)
    led.cascade_timeout = 0.001
    with pytest.raises(CascadeTimeoutError, match="nothing changed"):
        led.retract("doc://big", "withdrawn")
    assert statuses(led) == {"active": 3_001}
    assert not [e for e in led.events() if e["op"] == "retract"]
    led.cascade_timeout = 600
    assert len(led.retract("doc://big", "withdrawn").records) == 3_001


def test_erase_and_relabel_give_up_the_same_way(led, monkeypatch, relabel_path):
    """The three loops that repeat a walk (cascade, erase, the relabel lock) share the pass limit and the error.
    Erase and relabel lock every descendant FOR UPDATE, so a concurrent child can't be committed under them the
    way the retract test does it; the limit is set to one pass, which a walk that found anything exceeds."""
    monkeypatch.setattr(ledger_mod, "CASCADE_PASSES", 1)
    fanout(led, 3, "doc://p")
    with pytest.raises(CascadeContentionError, match="1 passes"):
        led.erase(uri="doc://p", reason="gone")
    with pytest.raises(CascadeContentionError, match="1 passes"):
        led.relabel("doc://p", {"readers": ["group:x"]}, "tighter")
    assert statuses(led) == {"active": 4}
    assert not [e for e in led.events() if e["op"] in ("erase", "relabel")]
    monkeypatch.setattr(ledger_mod, "CASCADE_PASSES", 20)
    assert len(led.relabel("doc://p", {"readers": ["group:x"]}, "tighter").records) == 4


# ------------------------------------------------------------------ the staged relabel (M5-31)

INLINE, STAGED = "receipt_test_relabel_inline", "receipt_test_relabel_staged"
LABEL_COLUMNS = ("kind, status, trust, license, license_rank, ai_generated, pii, origins, acl, subjects, valid_from, "
                 "valid_to, egress, unknown_provenance, meta->'approval'->>'lapsed' AS lapsed")


def ledger_at(schema: str) -> Ledger:
    try:
        led = Ledger.connect(schema=schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    return led


def random_graph(led, seed: int) -> dict:
    """A derivation graph from `seed`, the same in any schema (record IDs are content-addressed; answers aren't, so
    they're found by payload): a dozen sources under one prefix with varied labels, two of them about data subjects;
    six levels of chunks, each from one to three records above it (diamonds and fan-out); answers resting on two or
    more records, two approved and one unclaimed by its asker; then an erasure that a hold leaves a record behind."""
    import random
    rnd = random.Random(seed)
    readers = [["*"], ["group:a"], ["group:a", "group:b"], ["group:c"]]
    sources = []
    for i in range(12):
        labels = {"trust": rnd.choice(["verified", "low"]), "license": rnd.choice(["internal", "public"]),
                  "readers": rnd.choice(readers)}
        if i % 5 == 1:
            labels["valid_from"] = f"2026-0{1 + i % 9}-1{i % 10}T08:30:00Z"
        if i % 4 == 2:
            labels["valid_to"] = f"2027-0{1 + i % 9}-0{1 + i % 9}T00:00:00+01:00"
        if i % 6 == 3:
            labels["egress"] = ["anthropic:eu"]
        if i == 0:
            labels["subjects"] = ["person:dana"]
        if i == 1:
            labels["subjects"] = ["person:eli"]
        sources.append(led.put_source(f"source {seed} {i}", f"doc://g/{i}", labels))
    above = list(sources[:4]) + [s for s in sources[4:] if rnd.random() < 0.7]
    records = []
    for level in range(6):
        items = []
        for j in range(rnd.randint(6, 14)):
            inputs = sorted(set(rnd.sample(above, min(len(above), rnd.randint(1, 3)))
                                + ([records[0]] if level == 1 and j == 0 else [])))  # a document record's children
            item = {"kind": "chunk", "payload": f"r {seed} {level} {j}", "inputs": inputs, "transform": "split@1"}
            if rnd.random() < 0.2:
                item["labels"] = {"trust": "low"} if rnd.random() < 0.5 else {"readers": ["group:b"]}
            items.append(item)
        made = led.derive_many(items)
        records += made
        above += made
    answers = []
    for k in range(5):
        inputs = sorted(set(rnd.sample(records, 2) + [rnd.choice(records[:8])]))
        answers.append(led.record_answer(f"q {seed} {k}", f"a {seed} {k}", inputs, "agent@1", asked_by=f"user{k}"))
    for a in answers[:2]:
        led.approve_answer(a, "compliance@acme")
    # A record from both subjects' sources, kept by the hold on Eli when Dana's source is erased (G-5).
    both = led.derive_many([{"kind": "chunk", "payload": f"both {seed}", "inputs": sorted(sources[:2]),
                             "transform": "split@1"}])[0]
    led.derive_many([{"kind": "chunk", "payload": f"under both {seed}", "inputs": [both, records[-1]],
                      "transform": "split@1"}])
    led.place_hold("Eli matter", subject="person:eli", reason="litigation")
    led.erase(uri="doc://g/0", reason="request")
    k, unclaimed = next((k, a) for k, a in enumerate(answers) if led.get(a)["status"] == "active")
    led.conn.execute("UPDATE records SET own_labels = own_labels - 'subjects', subjects = array_remove(subjects, %s) "
                     "WHERE id = %s", (f"user:user{k}", unclaimed))  # as 0.4 recorded it: claim_askers' work
    led.derive_many([{"kind": "chunk", "payload": f"from an answer {seed}", "inputs": [unclaimed],
                      "transform": "from-answer@1"}])  # so claim_askers has descendants to relabel
    return {"sources": sources, "records": records, "both": both}


def labelled(led) -> list[tuple]:
    """Every record's labels, keyed by ID (an answer's by its question and answer, its ID and time
    being per call, and the one record derived from an answer by its transform)."""
    return sorted((r.pop("key"), *r.values()) for r in led.conn.execute(
        f"""SELECT CASE WHEN kind = 'answer' THEN split_part(payload, E'\\nat: ', 1)
                        WHEN transform = 'from-answer@1' THEN transform ELSE id END AS key, {LABEL_COLUMNS} FROM records"""))


def operations(led, graph: dict) -> list:
    """A relabel by URI, by prefix (the bulk path), a source's redetection (`pii_scan`'s `_redetect`), a document
    record's, and `claim_askers`: the four callers of `_relabel_below`."""
    out = [len(led.relabel("doc://g/1", {"readers": ["group:a"]}, "tighter").records),
           len(led.relabel(None, {"trust": "low"}, "all of them", prefix="doc://g/").records)]
    out.append(led._redetect([graph["sources"][3]], lambda row: {"pii": True, "subjects": ["person:fay"], "by": "t"},
                             "detected")["records"])
    out.append(led._redetect([graph["records"][0]], lambda row: {"pii": True, "by": "t"}, "detected")["records"])
    out.append(led.relabel(None, {"readers": ["*"], "trust": "verified"}, "looser", prefix="doc://g/").records.__len__())
    out.append(led.claim_askers())
    return out


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_the_staged_relabel_writes_what_the_inline_one_writes(monkeypatch, seed):
    """Scenario 1: the same random graphs in two schemas, relabelled inline and staged (the inline bound 0, batches of
    7): every label column, the subjects and the lapsed approvals equal, and the staged path taken every time."""
    inline, staged = ledger_at(INLINE), ledger_at(STAGED)
    try:
        g1, g2 = random_graph(inline, seed), random_graph(staged, seed)
        assert labelled(inline) == labelled(staged)
        took = []
        run = Ledger._relabel_staged
        with monkeypatch.context() as m:
            m.setattr(Ledger, "_relabel_staged", lambda self, *a: took.append(1) or run(self, *a))
            counts = operations(inline, g1)
            assert not took  # the default bound: inline
            m.setattr(ledger_mod, "_inline_bound", lambda: 0)
            m.setattr(ledger_mod, "CASCADE_BATCH", 7)
            assert operations(staged, g2) == counts  # the same records written, the same approvals lapsed
        assert len(took) == 6  # every one of the six cascades
        assert labelled(inline) == labelled(staged)
        lapsed = [r for r in labelled(staged) if r[-1]]
        assert lapsed  # the tightening lapsed an approval, on both paths
    finally:
        inline.close()
        staged.close()


@pytest.mark.parametrize("shape", ["fan-out", "fan-out in corpus", "small stage", "deep DAG", "hub"])
def test_the_frontier_levels_every_shape_as_the_inline_path_labels_it(monkeypatch, shape):
    """P38's five shapes (bench/levels.py, small): the staged relabel (the inline bound 0, batches of 50) writes every
    record's labels as the inline one does, so each was levelled after all its parents inside the cascade, on the
    fan-out beside a corpus, a small stage in large `edges`, a deep DAG with diamonds and parents outside, and a hub."""
    from bench import levels
    inline, staged = ledger_at(INLINE), ledger_at(STAGED)
    try:
        levels.build(inline, shape, 0.01)
        levels.build(staged, shape, 0.01)
        took = []
        run = Ledger._relabel_staged
        with monkeypatch.context() as m:
            m.setattr(Ledger, "_relabel_staged", lambda self, *a: took.append(1) or run(self, *a))
            m.setattr(ledger_mod, "_inline_bound", lambda: 10**9)
            a = inline.relabel(levels.URI, {"readers": ["group:x"], "trust": "low"}, "tighter")
            assert not took
            m.setattr(ledger_mod, "_inline_bound", lambda: 0)
            m.setattr(ledger_mod, "CASCADE_BATCH", 50)
            b = staged.relabel(levels.URI, {"readers": ["group:x"], "trust": "low"}, "tighter")
            assert took == [1]
        assert sorted(a.records) == sorted(b.records)
        assert labelled(inline) == labelled(staged)
        assert staged.conn.execute("SELECT count(*) AS n FROM records WHERE acl::text LIKE '%group:x%'"
                                   ).fetchone()["n"] == len(b.records)
    finally:
        inline.close()
        staged.close()


def test_the_relabel_takes_the_staged_path_only_over_its_bound(led, monkeypatch):
    """The bound's edges: n descendants relabel inline, n + 1 staged; both write every one."""
    took = []
    run = Ledger._relabel_staged
    monkeypatch.setattr(Ledger, "_relabel_staged", lambda self, *a: took.append(1) or run(self, *a))
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 30)
    fanout(led, 30, "doc://n")
    fanout(led, 31, "doc://n1")
    assert len(led.relabel("doc://n", {"readers": ["group:x"]}, "tighter").records) == 31 and not took
    assert len(led.relabel("doc://n1", {"readers": ["group:x"]}, "tighter").records) == 32 and took == [1]
    acl = led.conn.execute("SELECT DISTINCT acl FROM records").fetchall()
    assert acl == [{"acl": [["group:x"]]}]


def test_a_cycle_in_the_stage_raises_and_changes_nothing(led, monkeypatch):
    """The guard (P38's frontier): a cycle inside the cascade is never levelled, since neither record's in-stage parents
    all get a level, so the level that finds nothing ready while records are left raises and rolls the relabel back
    rather than writing part of the cascade. The product's writes never make a cycle; the back-edge is inserted raw."""
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 0)
    src, chunks = fanout(led, 5)
    below = led.derive_many([{"kind": "chunk", "payload": "below", "inputs": [chunks[0]], "transform": "split@1"}])[0]
    under = led.derive_many([{"kind": "chunk", "payload": "under", "inputs": [below], "transform": "split@1"}])[0]
    led.conn.execute("INSERT INTO edges (child, parent) VALUES (%s, %s)", (below, under))  # below <-> under
    with pytest.raises(ledger_mod.ReceiptError, match="never became ready"):
        led.relabel("doc://big", {"readers": ["group:x"]}, "tighter")
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE acl = '[[\"group:x\"]]'").fetchone()["n"] == 0
    assert not [e for e in led.events() if e["op"] == "relabel"]


@pytest.mark.timing
@pytest.mark.parametrize("op", ["relabel", "retract"])
def test_a_batched_cascade_stops_at_its_ceiling_between_batches(led, monkeypatch, op):
    """The ceiling by the clock (M5-31): a cascade of many statements, none near `statement_timeout`, stops at
    `cascade_timeout` between its batches (slowed here in the client, where the server's timeout never sees it),
    rolled back with nothing changed. The relabel over the bound, so in batches."""
    import time
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 0)
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 50)
    fanout(led, 300)
    report = ledger_mod._CascadeProgress.report
    monkeypatch.setattr(ledger_mod._CascadeProgress, "report", lambda self, *a: (time.sleep(0.3), report(self, *a)))
    led.cascade_timeout = 1.0
    with pytest.raises(CascadeTimeoutError, match=f"{op} exceeded the cascade ceiling"):
        if op == "relabel":
            led.relabel("doc://big", {"readers": ["group:x"]}, "tighter")
        else:
            led.retract("doc://big", "withdrawn")
    assert statuses(led) == {"active": 301}
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE acl = '[[\"group:x\"]]'").fetchone()["n"] == 0
    assert not [e for e in led.events() if e["op"] == op]
    monkeypatch.setattr(ledger_mod._CascadeProgress, "report", report)
    led.cascade_timeout = 600
    impact = (led.relabel("doc://big", {"readers": ["group:x"]}, "tighter") if op == "relabel"
              else led.retract("doc://big", "withdrawn"))
    assert len(impact.records) == 301


def test_the_staged_relabel_counts_its_round_trips_by_batch_and_level(led, monkeypatch):
    """Scenario 5's shape (PC-3: the work counted, not only the result): a constant, then a few statements a batch
    and two a level (M5-54: the walk's statement a depth, in the pass and its confirmation), however many records; no
    statement per record, and the records' IDs never sent to lock them."""
    from tests.helpers import RoundTrips
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 0)
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 100)
    src, chunks = fanout(led, 1_000)
    led.derive_many([{"kind": "chunk", "payload": f"level 2 {i}", "inputs": [chunks[i]], "transform": "split@1"}
                     for i in range(250)])
    counter = RoundTrips().install()
    try:
        impact, n, repeated = counter.measure(lambda: led.relabel("doc://big", {"readers": ["group:x"]}, "tighter"))
    finally:
        counter.on = False
    batches, levels = 10 + 3, 2
    assert len(impact.records) == 1 + 1_000 + 250
    # 9 a batch: the level's page of IDs, `_graph`'s three reads (rows, edges, parents outside the batch), and
    # `_write_labels_many`'s five (CREATE TEMP, COPY, ANALYZE, the keyed UPDATE, TRUNCATE). 2 a level (M5-54): the walk
    # inserts each depth's rows with their level, one statement a depth in each of its two passes (the pass and the
    # one confirming it), so no levelling statement runs after it; a statement added per level fails this. 2 a
    # cascade for the walks' last depth each (the deepest level's children: none). 15 a cascade: the sources' lock,
    # the lock and stage statements around the levels and the verification of the walk's levels, among them
    # `_log_uri`'s subject check and M5-43's gin_clean_pending_list merge (Fable's trace, 2026-11-02), and M5-49's
    # admission (one slot statement: the cascade is over CASCADE_BATCH).
    # 137 on 2026-11-27 (134 on 2026-11-03 with the walk one recursive statement a pass and C2's one a level).
    assert n <= 15 + 9 * batches + 2 * levels + 2, (n, counter.sql)
    assert not [s for s in counter.sql if "SET level" in s]  # the walk's levels stood: nothing levelled after it
    assert not [s for _, s in repeated if "FOR UPDATE" in s and "= ANY" in s]


# ------------------------------------------------------------------ the levels at the walk (M5-54)

def spied(led, monkeypatch) -> list[str]:
    """The SQL texts `led.conn.execute` runs from here on, each once, and `ceiling` after each `_check_ceiling`."""
    seen: list[str] = []
    execute, check = led.conn.execute, led._check_ceiling

    def spying(query, params=None, *a, **kw):
        seen.append(" ".join((query if isinstance(query, str) else query.as_string(led.conn)).split()))
        return execute(query, params, *a, **kw)
    monkeypatch.setattr(led.conn, "execute", spying)
    monkeypatch.setattr(led, "_check_ceiling", lambda: (seen.append("ceiling"), check())[1])
    return seen


def is_walk(q: str) -> bool:
    return q.startswith('INSERT INTO "_stage_cascade') and "edges" in q


def fell_back(seen: list[str]) -> bool:
    """The walk's levels failed their verification: reset, then C2's frontier statements."""
    reset = any(q.startswith('UPDATE "_stage_cascade') and q.endswith("SET level = NULL") for q in seen)
    frontier = any("SET level = 0 FROM" in q for q in seen)
    assert reset == frontier, seen  # never one without the other
    return reset


def test_the_walks_levels_stand_where_every_record_has_one_depth(led, monkeypatch):
    """B's sound form (M5-54): a fan-out two levels deep, each record reached at one depth only, is levelled by the
    walk itself: the verification finds no in-stage edge from a parent at or below its child's level, so nothing is
    reset and no levelling statement runs; every record relabelled."""
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 0)
    src, chunks = fanout(led, 30)
    led.derive_many([{"kind": "chunk", "payload": f"below {i}", "inputs": [chunks[i]], "transform": "split@1"}
                     for i in range(10)])
    seen = spied(led, monkeypatch)
    assert len(led.relabel("doc://big", {"readers": ["group:x"]}, "tighter").records) == 1 + 30 + 10
    assert any("c.level <= p.level" in q for q in seen)  # the verification ran
    assert not fell_back(seen)
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE acl = '[[\"group:x\"]]'").fetchone()["n"] == 41


def uneven(led) -> tuple[str, list[str]]:
    """A source, chunks under it, and records each under a chunk and the source (reached at depths 0 and 1: the walk's
    BFS depth 0 is lower than a parent's), and one under those (depth 1, with a parent at 1): uneven depths."""
    src, chunks = fanout(led, 6, "doc://uneven")
    both = led.derive_many([{"kind": "chunk", "payload": f"both {i}", "inputs": [src, chunks[i]], "transform": "split@1"}
                            for i in range(3)])
    led.derive_many([{"kind": "chunk", "payload": "deep", "inputs": [both[0], chunks[5]], "transform": "split@1"}])
    return src, chunks + both


def test_uneven_depths_fall_back_to_the_frontier_and_label_as_inline(monkeypatch):
    """A record reached at two depths gets the shorter at the walk, which puts a parent at or below it: the
    verification catches it, the levels are reset and C2's frontier levels the stage as before M5-54; the labels are
    the inline path's, record for record."""
    inline, staged = ledger_at(INLINE), ledger_at(STAGED)
    try:
        uneven(inline)
        uneven(staged)
        a = inline.relabel("doc://uneven", {"readers": ["group:x"], "trust": "low"}, "tighter")
        monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 0)
        monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 2)
        seen = spied(staged, monkeypatch)
        b = staged.relabel("doc://uneven", {"readers": ["group:x"], "trust": "low"}, "tighter")
        assert fell_back(seen)
        reset = next(i for i, q in enumerate(seen) if q.endswith("SET level = NULL"))
        assert seen[reset + 1] == "ceiling" and seen[reset + 2].startswith("ANALYZE") and seen[reset + 3] == "ceiling"
        assert sorted(a.records) == sorted(b.records) and len(b.records) == 1 + 6 + 3 + 1
        assert labelled(inline) == labelled(staged)
    finally:
        inline.close()
        staged.close()


def test_seeds_under_seeds_fall_back_to_the_frontier(monkeypatch):
    """With `include_seeds` (a redetection, `claim_askers`) the seeds are level 0; a seed derived from another (an
    answer citing an answer) has a parent at its own level, so the verification fails and C2 levels them, the
    parent seed first: the same labels as inline."""
    inline, staged = ledger_at(INLINE), ledger_at(STAGED)
    try:
        for led in (inline, staged):
            src, chunks = fanout(led, 4, "doc://seeds")
            top = led.derive_many([{"kind": "chunk", "payload": "top", "inputs": [chunks[0]], "transform": "split@1"}])
            under = led.derive_many([{"kind": "chunk", "payload": "under", "inputs": [top[0], chunks[1]],
                                      "transform": "split@1"}])
            led.derive_many([{"kind": "chunk", "payload": "leaf", "inputs": [under[0]], "transform": "split@1"}])
            led.conn.execute("""UPDATE records SET own_labels = '{"readers": ["group:y"]}' WHERE id = %s""", (top[0],))
        seeds = [top[0], under[0]]  # content-addressed: the same IDs in both schemas
        with inline.conn.transaction():
            a = inline._relabel_below(seeds, include_seeds=True)
        monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 0)
        seen = spied(staged, monkeypatch)
        with staged.conn.transaction():
            b = staged._relabel_staged(seeds, True, None)
        assert fell_back(seen)
        assert sorted(a.records) == sorted(b.records) and len(b.records) == 3
        assert labelled(inline) == labelled(staged)
        assert staged.conn.execute("SELECT count(*) AS n FROM records WHERE acl = '[[\"group:y\"]]'").fetchone()["n"] == 3
    finally:
        inline.close()
        staged.close()


def test_a_cycle_fails_the_verification_and_the_frontier_raises(led, monkeypatch):
    """A cycle in the stage gets no levels that satisfy the verification (no order is strict around it), so the
    relabel falls back to C2, whose guard raises: nothing written. The back-edge is inserted raw."""
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 0)
    src, chunks = fanout(led, 4)
    below = led.derive_many([{"kind": "chunk", "payload": "below", "inputs": [chunks[0]], "transform": "split@1"}])[0]
    under = led.derive_many([{"kind": "chunk", "payload": "under", "inputs": [below], "transform": "split@1"}])[0]
    led.conn.execute("INSERT INTO edges (child, parent) VALUES (%s, %s)", (below, under))
    seen = spied(led, monkeypatch)
    with pytest.raises(ledger_mod.ReceiptError, match="never became ready"):
        led.relabel("doc://big", {"readers": ["group:x"]}, "tighter")
    assert fell_back(seen)
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE acl = '[[\"group:x\"]]'").fetchone()["n"] == 0


def test_the_staged_lock_protocol_is_unchanged(led, monkeypatch):
    """The lock protocol (M5-31, kept by M5-54): each pass is a full walk, a statement a depth, then one
    `ORDER BY r.id FOR UPDATE OF r` over that pass's rows (no IDs sent); a child committed after the first pass's walk
    and before its lock is found by the second pass, levelled at its depth and locked there; a third pass confirms.
    The ceiling is checked after every statement of the walk, after each pass's lock and each batch. A child committed
    before every lock gives up after CASCADE_PASSES with the same error, nothing written."""
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 0)
    src, chunks = fanout(led, 5)
    other = psycopg.connect(DSN, autocommit=True)
    other.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(led.schema())))
    added: list[str] = []
    limit = [1]

    def add_child() -> None:
        # A raw insert under a record not yet locked (as a derive's commit would land): a chunk, then the child added
        # before the last lock, staged by the walk since and locked by the lock about to run.
        parent = added[-1] if added else chunks[0]
        rid = record_id("chunk", f"late {len(added)}", [parent], "split@1", None)
        other.execute("""INSERT INTO records (id, kind, payload, transform, trust, license, license_rank, ai_generated, pii,
                                              origins, status) VALUES (%s, 'chunk', 'late', 'split@1', 3, 'internal', 0,
                                              false, false, ARRAY['doc://big'], 'active')""", (rid,))
        other.execute("INSERT INTO edges (child, parent) VALUES (%s, %s)", (rid, parent))
        added.append(rid)

    seen: list[str] = []
    levels: list[tuple] = []
    execute, check = led.conn.execute, led._check_ceiling

    def spying(query, params=None, *a, **kw):
        q = " ".join((query if isinstance(query, str) else query.as_string(led.conn)).split())
        if "FOR UPDATE OF r" in q and len(added) < limit[0]:
            add_child()  # after this pass's walk, before its lock
        seen.append(q if "FOR UPDATE OF r" not in q else f"lock pass {params[0]}")
        if "c.level <= p.level" in q and added:  # the walk is done: the late child's row in the stage
            levels.append(tuple(execute(f"SELECT id, level, pass FROM {ledger_mod._stage('cascade')} WHERE id = %s",
                                        (added[0],)).fetchone().values()))
        return execute(query, params, *a, **kw)

    monkeypatch.setattr(led.conn, "execute", spying)
    monkeypatch.setattr(led, "_check_ceiling", lambda: (seen.append("ceiling"), check())[1])
    try:
        impact = led.relabel("doc://big", {"readers": ["group:x"]}, "tighter")
        assert len(impact.records) == 1 + 5 + 1 and added[0] in {rid for rid, _ in impact.records}
        assert [q for q in seen if q.startswith("lock pass")] == ["lock pass 1", "lock pass 2"]
        walks = [i for i, q in enumerate(seen) if is_walk(q)]
        assert len(walks) == 2 + 3 + 3  # depths -1 and 0, then -1 to 1 in the two passes after the late child
        assert all(seen[i + 1] == "ceiling" for i in walks)
        locks = [i for i, q in enumerate(seen) if q.startswith("lock pass")]
        assert all("ceiling" in seen[i:min(w for w in walks if w > i)] for i in locks)  # before the next pass walks
        assert not fell_back(seen)
        assert levels == [(added[0], 1, 2)]  # staged by pass 2 at its depth, under a level-0 chunk
        assert led.conn.execute("SELECT acl FROM records WHERE id = %s", (added[0],)).fetchone()["acl"] == [["group:x"]]
        # Contention: a new child before every lock, more passes than allowed.
        monkeypatch.setattr(ledger_mod, "CASCADE_PASSES", 3)
        limit[0] = 10**6
        with pytest.raises(CascadeContentionError) as e:
            led.relabel("doc://big", {"readers": ["group:z"]}, "tighter")
        assert str(e.value) == ("descendants kept changing on each of 3 passes while being locked: concurrent writes "
                                "keep deriving from them. Nothing changed; retry when the ingest pauses")
    finally:
        monkeypatch.setattr(led.conn, "execute", execute)
        other.close()
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE acl::text LIKE '%group:z%'").fetchone()["n"] == 0


def test_the_labels_stage_is_emptied_in_place_between_batches(led, monkeypatch):
    """M5-54 (D): each batch's labels table is emptied by TRUNCATE, so no batch copies, analyses or joins over the
    dead rows of the batches before it; after the first batch's (a new file: one catalogue row) the truncates are in
    place and write no `pg_class` row, however many batches."""
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 0)
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 20)
    fanout(led, 200)
    execute, catalogue, sizes = led.conn.execute, [], []
    labels = ledger_mod._stage("labels")

    def spying(query, params=None, *a, **kw):
        text = query if isinstance(query, str) else query.as_string(led.conn)
        if "AND id > %s ORDER BY id LIMIT %s" in text:  # each batch's page of IDs: the batch before is written
            catalogue.append(execute("SELECT n_tup_upd AS n FROM pg_stat_xact_sys_tables WHERE relname = 'pg_class'"
                                     ).fetchone()["n"])
            if execute("SELECT to_regclass(%s) AS r", (labels,)).fetchone()["r"]:
                sizes.append(execute("SELECT pg_relation_size(%s::regclass) AS n", (labels,)).fetchone()["n"])
        return execute(query, params, *a, **kw)

    monkeypatch.setattr(led.conn, "execute", spying)
    assert len(led.relabel("doc://big", {"readers": ["group:x"]}, "tighter").records) == 201
    monkeypatch.setattr(led.conn, "execute", execute)
    assert len(catalogue) >= 10
    assert len(set(catalogue[2:])) == 1, catalogue  # after the first batch's truncate, none rewrote pg_class
    assert set(sizes[1:]) == {0}, sizes  # empty between batches: no dead rows carried into the next


def fresh(led) -> Ledger:
    """A new connection to `led`'s schema: a session with no temporary table yet."""
    other = Ledger.connect(schema=led.schema())
    assert other.conn.execute("SELECT pg_my_temp_schema() = 0 AS fresh").fetchone()["fresh"]
    return other


def temp_buffers(led) -> str:
    return led.conn.execute("SHOW temp_buffers").fetchone()["temp_buffers"]


def fixed_at(led, size: str) -> bool:
    """Whether the session's local buffers, once a temporary table has been used, are `size`: Postgres refuses any
    other `temp_buffers` from then on (tried in a rolled-back transaction, so nothing stays set)."""
    try:
        with led.conn.transaction(force_rollback=True):
            led.conn.execute("SELECT set_config('temp_buffers', %s, true)", (size,))
        return True
    except psycopg.errors.InvalidParameterValue:
        return False


@pytest.mark.parametrize("pooler", ["session", "transaction"])
def test_a_staged_relabel_sizes_a_fresh_sessions_temp_buffers(led, monkeypatch, pooler):
    """M5-54: a staged relabel in a session with no temporary table yet raises `temp_buffers` to what its stage can
    reach (`records`' rows, here made large per row) up to RECEIPTDB_RELABEL_TEMP_BUFFERS, so the stage stays in memory;
    once a session has used a temporary table Postgres has fixed it, and the relabel leaves it, with no error. The
    raise is transaction-local, so `SHOW` reads the default after it while the buffers stay that size. Never
    behind RECEIPTDB_POOLER=transaction, whose server session isn't the client's; `0` turns it off."""
    from receiptdb import pooling
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 0)
    monkeypatch.setattr(pooling, "transaction_mode", lambda: pooler == "transaction")
    monkeypatch.setattr(Ledger, "_STAGE_ROW_BYTES", 10**6)  # 31 rows: 31 MB, under the cap
    monkeypatch.setenv("RECEIPTDB_RELABEL_TEMP_BUFFERS", "24")
    fanout(led, 30)
    led.conn.execute("ANALYZE records")
    one = fresh(led)
    try:
        before = temp_buffers(one)
        assert len(one.relabel("doc://big", {"readers": ["group:x"]}, "tighter").records) == 31
        size = "24MB" if pooler == "session" else before  # capped
        assert fixed_at(one, size) and not fixed_at(one, "9MB")  # the stage's first use fixed the buffers there
        assert temp_buffers(one) == before  # transaction-local: no setting left on the session
        assert len(one.relabel("doc://big", {"readers": ["group:y"]}, "tighter").records) == 31  # fixed: kept, no error
        assert fixed_at(one, size)
    finally:
        one.close()
    if pooler == "transaction":
        return
    two = fresh(led)
    try:  # a session whose temporary tables came first: Postgres's setting stays, and the relabel works
        two.conn.execute("CREATE TEMP TABLE early (x int); INSERT INTO early VALUES (1)")
        before = temp_buffers(two)
        assert len(two.relabel("doc://big", {"readers": ["group:x"]}, "tighter").records) == 31
        assert temp_buffers(two) == before and fixed_at(two, before)
    finally:
        two.close()
    monkeypatch.setenv("RECEIPTDB_RELABEL_TEMP_BUFFERS", "0")
    three = fresh(led)
    try:
        before = temp_buffers(three)
        three.relabel("doc://big", {"readers": ["group:y"]}, "tighter")
        assert temp_buffers(three) == before and fixed_at(three, before)
    finally:
        three.close()


def test_temp_buffers_after_a_rolled_back_first_use_never_fails_the_relabel(led, monkeypatch):
    """Fable's read of #268: Postgres forgets the temporary schema when the transaction that made it rolls back, but the
    session's local buffers stay fixed at the size of that first use. A staged relabel in such a session (no temporary
    schema, `temp_buffers` already fixed) must not fail on the raise: it keeps the session's buffers and relabels."""
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 0)
    monkeypatch.setattr(Ledger, "_STAGE_ROW_BYTES", 10**6)
    monkeypatch.setenv("RECEIPTDB_RELABEL_TEMP_BUFFERS", "24")
    fanout(led, 30)
    led.conn.execute("ANALYZE records")
    one = fresh(led)
    try:
        with pytest.raises(psycopg.errors.DivisionByZero):
            with one.conn.transaction():  # the session's first temp table, rolled back
                one.conn.execute("CREATE TEMP TABLE early (x int); INSERT INTO early VALUES (1)")
                one.conn.execute("SELECT 1 / 0")
        assert one.conn.execute("SELECT pg_my_temp_schema() = 0 AS gone").fetchone()["gone"]
        before = temp_buffers(one)
        assert len(one.relabel("doc://big", {"readers": ["group:x"]}, "tighter").records) == 31
        assert temp_buffers(one) == before and fixed_at(one, before)  # the rolled-back first use's size kept
    finally:
        one.close()


def test_a_staged_relabel_retried_after_a_failure_sizes_nothing_twice(led, monkeypatch):
    """A staged relabel that fails (here a cycle, as a ceiling or contention would) rolls back its stage and so the
    temporary schema, with the buffers fixed at the size it set; a retry on the same connection after `records` grew
    (another target size) must relabel, not fail on the raise, and leave no GUC set on the session."""
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 0)
    monkeypatch.setattr(Ledger, "_STAGE_ROW_BYTES", 10**5)  # records x 100 kB: 3.1 MB, then more, under the cap
    monkeypatch.setenv("RECEIPTDB_RELABEL_TEMP_BUFFERS", "24")
    src, chunks = fanout(led, 30)
    below = led.derive_many([{"kind": "chunk", "payload": "below", "inputs": [chunks[0]], "transform": "split@1"}])[0]
    under = led.derive_many([{"kind": "chunk", "payload": "under", "inputs": [below], "transform": "split@1"}])[0]
    led.conn.execute("INSERT INTO edges (child, parent) VALUES (%s, %s)", (below, under))  # a cycle
    led.conn.execute("ANALYZE records")
    one = fresh(led)
    try:
        default = temp_buffers(one)
        with pytest.raises(ledger_mod.ReceiptError, match="never became ready"):
            one.relabel("doc://big", {"readers": ["group:x"]}, "tighter")
        led.conn.execute("DELETE FROM edges WHERE child = %s AND parent = %s", (below, under))
        fanout(led, 200, "doc://more")  # `records` grows: the next target differs
        led.conn.execute("ANALYZE records")
        assert len(one.relabel("doc://big", {"readers": ["group:x"]}, "tighter").records) == 33
        assert temp_buffers(one) == default  # transaction-local: nothing left set on the session
    finally:
        one.close()


@pytest.mark.parametrize("path", ["inline", "staged"])
def test_the_labels_stage_is_emptied_by_the_paths_own_statement(led, monkeypatch, path):
    """Fable's read of #268: only the staged relabel's batches (many a transaction) empty the labels table by TRUNCATE,
    in place after the first; a single write a transaction (the inline relabel, a prefix's sources) keeps DELETE, where
    each TRUNCATE would give the table a new file and catalogue rows."""
    monkeypatch.setattr(ledger_mod, "_inline_bound", (lambda: 0) if path == "staged" else (lambda: 10**6))
    fanout(led, 30)
    labels = ledger_mod._stage("labels")
    emptied: list[str] = []
    execute = psycopg.Cursor.execute

    def spying(cur, query, params=None, **kw):
        q = query if isinstance(query, str) else query.as_string(cur.connection)
        if labels in q and q.lstrip().split()[0] in ("DELETE", "TRUNCATE"):
            emptied.append(q.lstrip().split()[0])
        return execute(cur, query, params, **kw)

    monkeypatch.setattr(psycopg.Cursor, "execute", spying)
    assert len(led.relabel("doc://big", {"readers": ["group:x"]}, "tighter").records) == 31
    assert emptied and set(emptied) == {"TRUNCATE" if path == "staged" else "DELETE"}, emptied
