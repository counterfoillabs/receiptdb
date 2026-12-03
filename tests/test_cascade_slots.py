"""The large cascades' admission (roadmap M5-49, `internal/roadmap/m5-49-design.md`): a cascade of more than
CASCADE_BATCH records (retract, supersede, quarantine, mark_stale, erase, relabel, and their dry runs) takes one of
RECEIPTDB_CASCADE_SLOTS database-wide slots, transaction-scoped advisory locks, or is refused at once with nothing
changed (`CascadeBusyError`, 503 `CascadeBusy` with `Retry-After`); the CLI waits for one, or exits 75 with
`--no-wait`. A relabel over CASCADE_BATCH descendants and within RECEIPTDB_RELABEL_INLINE takes a per-process inline
slot without waiting, or the staged path. CASCADE_BATCH is lowered here so the cascades are small."""

import logging
import os
import threading
import time

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import dict_row

from receiptdb import CascadeBusyError, Ledger, config, dsr
from receiptdb import ledger as ledger_mod
from receiptdb.ledger import CASCADE_SLOT_SQL, record_id
from tests.helpers import DSN, table_contents

SCHEMA = "receipt_test_cascade_slots"
L = {"trust": "verified", "license": "internal"}
BATCH = 20
SLOT_LOCKS = """SELECT l.pid, l.objid::int AS slot FROM pg_locks l WHERE l.locktype = 'advisory' AND l.objsubid = 2
                  AND l.granted AND l.classid = (hashtext('receiptdb:cascade_slot')::bigint & 4294967295)"""


@pytest.fixture
def led(monkeypatch):
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", BATCH)
    monkeypatch.setenv("RECEIPTDB_CASCADE_SLOTS", "2")
    no_holders(led.conn)
    yield led
    led.close()


class Holders:
    """Other sessions holding slots, each in an open transaction, as running large cascades would."""

    def __init__(self):
        self.conns: list[psycopg.Connection] = []

    def take(self, n: int | None = None, slot: int | None = None) -> psycopg.Connection:
        conn = psycopg.connect(DSN, autocommit=True, row_factory=dict_row)
        conn.execute("BEGIN")
        if slot is not None:
            assert conn.execute("SELECT pg_try_advisory_xact_lock(hashtext('receiptdb:cascade_slot'), %s) AS ok",
                                (slot,)).fetchone()["ok"]
        else:
            assert conn.execute(CASCADE_SLOT_SQL, {"n": n or config.get("RECEIPTDB_CASCADE_SLOTS")}
                                ).fetchone()["s"] is not None
        self.conns.append(conn)
        return conn

    def fill(self) -> None:
        for _ in range(config.get("RECEIPTDB_CASCADE_SLOTS")):
            self.take()

    def end(self) -> None:
        """End the last holder's transaction. ROLLBACK answers once its locks are released; a bare close() returns
        before the server's backend has ended, so the slot could still be held for the next statement (CI 41608170636)."""
        release(self.conns.pop())

    def close(self) -> None:
        while self.conns:
            self.end()


def release(conn: psycopg.Connection) -> None:
    if not conn.closed:
        try:
            conn.execute("ROLLBACK")
        except psycopg.Error:
            pass  # its backend was terminated (the test that ends one)
        conn.close()


def no_holders(conn, timeout: float = 10.0) -> None:
    """Wait until no backend holds a slot: the slots are the database's, shared with every test schema, so a backend
    another test's teardown closed may still be ending. Bounded: a slot still held after it fails the test."""
    deadline = time.time() + timeout
    while held(conn):
        assert time.time() < deadline, f"large-cascade slots still held before the test: {held(conn)}"
        time.sleep(0.05)


@pytest.fixture
def holders():
    h = Holders()
    yield h
    h.close()


def held(conn) -> list[dict]:
    return conn.execute(SLOT_LOCKS).fetchall()


def fanout(led, n: int, uri: str = "doc://big") -> tuple[str, list[str]]:
    src = led.put_source(f"the document at {uri}", uri, L)
    return src, led.derive_many([{"kind": "chunk", "payload": f"chunk {uri} {i}", "inputs": [src],
                                  "transform": "split@1"} for i in range(n)])


REFUSAL_SECONDS = 10.0  # a per-step bound on one refusal, far over any runner's; the lock_timeout below is the check
# (a session SET: led.conn is a direct autocommit connection in both legs)


def refused_at_once(led, holders, call, match: str | None = None):
    """`call()` refused with CascadeBusyError without waiting for anyone (FX-16): under a lock_timeout of
    REFUSAL_SECONDS, a wait on a holder's slot or row would end as LockNotAvailable instead (a wait that ends on its own
    under REFUSAL_SECONDS is not detected: the check is against queuing on a holder, which never ends), and every holder
    still holds its slot, its transaction open, when the refusal returns. A wall-clock budget of a second failed on a
    loaded machine (1.13 s) with nothing waiting. Returns the error."""
    led.conn.execute(f"SET lock_timeout = '{REFUSAL_SECONDS:g}s'")
    started = time.perf_counter()
    try:
        with pytest.raises(CascadeBusyError, match=match) as e:
            call()
    finally:
        led.conn.execute("RESET lock_timeout")
    took = time.perf_counter() - started
    assert took < REFUSAL_SECONDS, f"the refusal took {took:.1f} s: it waited for something"
    assert all(c.info.transaction_status == psycopg.pq.TransactionStatus.INTRANS for c in holders.conns)
    assert sorted(r["pid"] for r in held(led.conn)) == sorted(c.info.backend_pid for c in holders.conns)
    return e


def spy_admission(monkeypatch) -> list[str]:
    calls, admit = [], Ledger._admit_large
    monkeypatch.setattr(Ledger, "_admit_large", lambda self, op: calls.append(op) or admit(self, op))
    return calls


def the_cascades(led) -> dict:
    """Each large cascade (30 chunks under a source: 31 records, over the batch of 20), by name: a callable."""
    src, chunks = fanout(led, 30)
    second = led.put_source("the document at doc://big, second version", "doc://big", L)
    for i in range(25):  # a prefix of 25 sources, no descendants: large by its sources
        led.put_source(f"point {i}", f"doc://p/{i}", L)
    return {
        "retract": lambda: led.retract("doc://big", "withdrawn"),
        "impact": lambda: led.retract("doc://big", "withdrawn", dry_run=True),
        "supersede": lambda: led.supersede("doc://big", second, "new version"),
        "quarantine": lambda: led.quarantine("doc://big", "review"),
        "mark_stale": lambda: led.mark_stale("split@1", "model changed"),
        "erase": lambda: led.erase(uri="doc://big", reason="request"),
        "erase dry run": lambda: led.erase(uri="doc://big", reason="request", dry_run=True),
        "relabel": lambda: led.relabel("doc://big", {"readers": ["group:x"]}, "tighter"),
        "prefix relabel": lambda: led.relabel(None, {"readers": ["group:x"]}, "tighter", prefix="doc://p/"),
    }


NAMES = ["retract", "impact", "supersede", "quarantine", "mark_stale", "erase", "erase dry run", "relabel",
         "prefix relabel"]


@pytest.mark.parametrize("name", NAMES)
def test_a_large_cascade_with_every_slot_held_is_refused_at_once_with_nothing_changed(led, holders, name):
    """Test 3: with the two slots held elsewhere, each large cascade (and dry run) is refused at once (waiting for no
    holder, `refused_at_once`), with nothing changed (every table's rows, the events), its seeds' locks released; once a
    holder ends, it runs."""
    run = the_cascades(led)[name]
    holders.fill()
    before = table_contents(led)
    e = refused_at_once(led, holders, run, match=r"2 large cascades are running \(RECEIPTDB_CASCADE_SLOTS=2\); "
                                                 r"nothing changed; retry after \d+ s")
    assert (e.value.slots, e.value.held) == (2, 2) and 5 <= e.value.retry_after <= 60
    assert table_contents(led) == before
    with psycopg.connect(DSN, autocommit=True) as other:  # the seeds' locks went with the rolled-back transaction
        other.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(led.schema())))
        other.execute("SELECT id FROM records WHERE uri = 'doc://big' OR uri LIKE 'doc://p/%' FOR UPDATE NOWAIT")
    holders.end()
    run()


@pytest.mark.parametrize("name", NAMES)
def test_small_cascades_take_no_slot_and_no_statement_more(led, monkeypatch, name):
    """Test 5: a cascade of at most CASCADE_BATCH records never asks for a slot (the round-trip budgets of
    tests/test_round_trips.py hold them unchanged)."""
    monkeypatch.setattr(ledger_mod, "CASCADE_BATCH", 20_000)
    calls = spy_admission(monkeypatch)
    statements, execute = [], led.conn.execute
    monkeypatch.setattr(led.conn, "execute", lambda q, *a, **kw: statements.append(str(q)) or execute(q, *a, **kw))
    the_cascades(led)[name]()
    assert not calls and not [s for s in statements if "cascade_slot" in s]


def test_a_large_cascade_is_admitted_once_and_holds_its_slot_to_the_end(led, monkeypatch):
    """Admitted, a cascade holds one slot until its transaction ends; the next finds it free."""
    calls = spy_admission(monkeypatch)
    fanout(led, 30)
    seen = []
    report = ledger_mod._CascadeProgress.report
    monkeypatch.setattr(ledger_mod._CascadeProgress, "report",
                        lambda self, *a: (seen.append([r["slot"] for r in held(led.conn)]), report(self, *a))[1])
    assert led.retract("doc://big", "withdrawn").count == 31
    assert calls == ["retract"] and seen and all(s == [0] for s in seen)
    assert held(led.conn) == []


def test_the_slot_statement_is_re_entrant_even_when_a_lower_slot_frees(led, holders, monkeypatch):
    """Fable's `coalesce_check.py` as a test: three slots, two held elsewhere (0 and 1); this transaction takes 2;
    slot 0 frees; asked again, it gets 2, with one lock, not 0 as well. Then two large cascades in one transaction
    with one slot: both run, on one slot."""
    monkeypatch.setenv("RECEIPTDB_CASCADE_SLOTS", "3")
    first = holders.take()
    holders.take()
    with led.conn.transaction(force_rollback=True):
        assert led._admit_large("retract") == 2
        first.execute("ROLLBACK")
        assert led._admit_large("retract") == 2
        mine = [r for r in held(led.conn) if r["pid"] == led.conn.info.backend_pid]
        assert [r["slot"] for r in mine] == [2]
    holders.close()
    monkeypatch.setenv("RECEIPTDB_CASCADE_SLOTS", "1")
    fanout(led, 30, "doc://a")
    fanout(led, 30, "doc://b")
    with led.conn.transaction():
        assert led.retract("doc://a", "withdrawn").count == 31
        assert led.retract("doc://b", "withdrawn").count == 31
        assert [r["slot"] for r in held(led.conn)] == [0]
    assert held(led.conn) == []


@pytest.mark.parametrize("end", ["commit", "rollback", "savepoint", "terminated backend"])
def test_a_slot_is_freed_when_its_holder_ends(led, holders, monkeypatch, end):
    """Test 3's freeing: a holder's commit, rollback, a savepoint rolled back, and a backend that dies (its session
    ends: the advisory locks go with it, as with a crashed client; a crashed server is tests/test_crash.py's)."""
    monkeypatch.setenv("RECEIPTDB_CASCADE_SLOTS", "1")
    fanout(led, 30)
    if end == "savepoint":
        h = psycopg.connect(DSN, autocommit=True, row_factory=dict_row)
        holders.conns.append(h)
        h.execute("BEGIN")
        h.execute("SAVEPOINT s")
        h.execute(CASCADE_SLOT_SQL, {"n": 1})
    else:
        h = holders.take()
    with pytest.raises(CascadeBusyError):
        led.retract("doc://big", "withdrawn", dry_run=True)
    if end == "commit":
        h.execute("COMMIT")
    elif end == "rollback":
        h.execute("ROLLBACK")
    elif end == "savepoint":
        h.execute("ROLLBACK TO SAVEPOINT s")
        assert held(led.conn) == []  # the transaction still open
    else:
        with psycopg.connect(DSN, autocommit=True) as killer:
            assert killer.execute("SELECT pg_terminate_backend(%s)", (h.info.backend_pid,)).fetchone()[0]
        deadline = time.time() + 10
        while held(led.conn) and time.time() < deadline:
            time.sleep(0.05)
    assert held(led.conn) == []
    assert led.retract("doc://big", "withdrawn").count == 31


def test_a_surge_in_a_later_pass_is_admitted_or_refused_in_that_pass(led, holders, monkeypatch):
    """Admission inside the pass loop: pass 1 finds 6 records (small: changed, no slot), and 30 children committed
    after its walk make pass 2 large. With the slots held, pass 2 is refused and pass 1's writes roll back with it;
    with one free, it is admitted there."""
    src, chunks = fanout(led, 5)
    other = psycopg.connect(DSN, autocommit=True, row_factory=dict_row)
    other.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(led.schema())))
    execute, walks, calls = led.conn.execute, [], spy_admission(monkeypatch)

    def spying(query, *args, **kwargs):
        result = execute(query, *args, **kwargs)
        if "WITH RECURSIVE downstream" in str(query) and not walks:
            walks.append(1)
            with other.transaction():  # raw: an edge's key-share lock passes a status update (see test_cascade_bounds)
                for i in range(30):
                    rid = record_id("chunk", f"late {i}", [chunks[0]], "split@1", None)
                    other.execute("""INSERT INTO records (id, kind, payload, transform, trust, license, license_rank,
                                         ai_generated, pii, origins, status) VALUES (%s, 'chunk', 'late', 'split@1', 3,
                                         'internal', 0, false, false, ARRAY['doc://big'], 'active')""", (rid,))
                    other.execute("INSERT INTO edges (child, parent) VALUES (%s, %s)", (rid, chunks[0]))
        return result

    monkeypatch.setattr(led.conn, "execute", spying)
    holders.fill()
    try:
        with pytest.raises(CascadeBusyError):
            led.retract("doc://big", "withdrawn")
        assert calls == ["retract"] and walks
        assert led.conn.execute("SELECT count(*) AS n FROM records WHERE status = 'active'").fetchone()["n"] == 36
        holders.end()
        walks.clear()
        walks.append(1)  # no more children: the next run walks them all at once
        impact = led.retract("doc://big", "withdrawn")
    finally:
        monkeypatch.setattr(led.conn, "execute", execute)
        other.close()
    assert impact.count == 36 and calls == ["retract", "retract"]


def test_two_large_cascades_sharing_descendants_never_wait_invisibly(led, holders, monkeypatch):
    """Test 4: the holder of the only slot also locks a descendant both share (as a running cascade would): the
    second cascade is refused at once (`refused_at_once`), never blocked on that row; with two slots, the second waits
    on the row lock only, which ends when the first commits (a timeout here fails the test)."""
    monkeypatch.setenv("RECEIPTDB_CASCADE_SLOTS", "1")
    a, chunks = fanout(led, 30, "doc://a")
    b = led.put_source("b", "doc://b", L)
    led.derive_many([{"kind": "chunk", "payload": f"shared {i}", "inputs": [a, b], "transform": "split@1"}
                     for i in range(25)])
    shared = led.conn.execute("SELECT id FROM records WHERE payload = 'shared 0'").fetchone()["id"]
    h = holders.take()
    h.execute(sql.SQL("SET LOCAL search_path = {}").format(sql.Identifier(led.schema())))
    h.execute("SELECT 1 FROM records WHERE id = %s FOR UPDATE", (shared,))
    before = table_contents(led)
    refused_at_once(led, holders, lambda: led.retract("doc://b", "withdrawn"))
    assert table_contents(led) == before
    monkeypatch.setenv("RECEIPTDB_CASCADE_SLOTS", "2")
    led.conn.execute("SET lock_timeout = '20s'")
    done = []
    t = threading.Thread(target=lambda: done.append(led.retract("doc://b", "withdrawn").count))
    t.start()
    time.sleep(0.5)
    assert not done  # waiting on the row, which Postgres' detector and the holder's commit can see
    h.execute("COMMIT")
    t.join(timeout=20)
    assert done == [26]


def test_the_retry_after_follows_the_youngest_holders_age():
    """Section 3.2: the youngest holder's age clamped to 5 to 60 s, ±20%, then clamped again; 30 s when hidden."""
    for age, lo, hi in ((None, 24, 36), (0.0, 5, 6), (2.0, 5, 6), (37.0, 30, 44), (500.0, 48, 60)):
        got = {ledger_mod._retry_after(age) for _ in range(200)}
        assert min(got) >= lo and max(got) <= hi, (age, sorted(got))
    assert len({ledger_mod._retry_after(37.0) for _ in range(200)}) > 3  # jittered


def test_held_counts_distinct_backends_and_a_larger_setting_held_warns(led, holders, monkeypatch, caplog):
    """`held` is the backends holding a slot (one holding two, as a process configured with an older form might, is
    one); a slot held at or over this process's setting is another process's larger setting: a warning, once a
    minute, and `mismatch` in /v1/status's `cascades`."""
    two = holders.take(slot=0)
    assert two.execute("SELECT pg_try_advisory_xact_lock(hashtext('receiptdb:cascade_slot'), 1) AS ok"
                       ).fetchone()["ok"]
    monkeypatch.setattr(ledger_mod, "_MISMATCH_WARNED", [0.0])
    assert led.cascade_slots() == {"slots": 2, "held": 1, "highest_held": 1, "mismatch": False}
    holders.take(slot=3)
    fanout(led, 30)
    with caplog.at_level(logging.WARNING, logger="receiptdb"):
        with pytest.raises(CascadeBusyError, match="2 large cascades are running"):
            led.retract("doc://big", "withdrawn")
        assert led.cascade_slots() == {"slots": 2, "held": 2, "highest_held": 3, "mismatch": True}
    warned = [r.getMessage() for r in caplog.records if "more cascade slots" in r.getMessage()]
    assert warned == ["another process is configured with more cascade slots (slot 3 held; RECEIPTDB_CASCADE_SLOTS=2 "
                      "here): the deployment's bound is the largest setting; set it the same everywhere"]


# --- the relabel's paths


def relabel_paths(monkeypatch) -> list[str]:
    took, run = [], Ledger._relabel_staged
    monkeypatch.setattr(Ledger, "_relabel_staged", lambda self, *a: took.append("staged") or run(self, *a))
    return took


def test_the_relabels_bounds_edges(led, monkeypatch):
    """Test 1, scaled (CASCADE_BATCH 20, the inline bound 40): 19 descendants and the source, small: inline with no
    slot; 20 and the source, large: admitted, inline, the inline slot left free (no more descendants than a small
    relabel holds); 21, inline with the process's inline slot; 40 inline; 41 staged. Every one written."""
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 40)
    calls, took = spy_admission(monkeypatch), relabel_paths(monkeypatch)
    inline = ledger_mod._inline_slots(1)
    seen = []
    recompute = Ledger._recompute_labels
    monkeypatch.setattr(Ledger, "_recompute_labels", lambda self, ids, **kw: (
        seen.append(inline._value), recompute(self, ids, **kw))[1])
    for n, admitted, path, slot in ((19, False, "inline", 1), (20, True, "inline", 1), (21, True, "inline", 0),
                                    (40, True, "inline", 0),
                                    (41, True, "staged", None)):
        fanout(led, n, f"doc://n{n}")
        calls.clear(), took.clear(), seen.clear()
        impact = led.relabel(f"doc://n{n}", {"readers": ["group:x"]}, "tighter")
        assert impact.count == n + 1 and len(impact.records) == n + 1
        assert calls == (["relabel"] if admitted else []), n
        assert took == ([] if path == "inline" else ["staged"]), n
        assert seen == ([] if slot is None else [slot]), n  # the inline slot held while it labels, then released
        assert inline._value == 1
    assert led.conn.execute("SELECT DISTINCT acl FROM records").fetchall() == [{"acl": [["group:x"]]}]


def test_a_relabel_large_only_by_its_sources_leaves_the_inline_slot_free(led, monkeypatch):
    """Fable's read of #211: with the inline bound above CASCADE_BATCH and one inline slot, a prefix relabel of 25
    sources with 5 descendants (large by its sources: admitted) labels them in memory without holding the slot, so
    a concurrent relabel that needs it gets it at once."""
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 40)
    slots = ledger_mod._inline_slots(1)
    for i in range(25):
        src = led.put_source(f"point {i}", f"doc://p/{i}", L)
        if i < 5:
            led.derive_many([{"kind": "chunk", "payload": f"c {i}", "inputs": [src], "transform": "split@1"}])
    calls, took, free = spy_admission(monkeypatch), relabel_paths(monkeypatch), []
    recompute = Ledger._recompute_labels

    def labelling(self, ids, **kw):
        got = slots.acquire(blocking=False)  # what a concurrent relabel in this process would find
        free.append(got)
        if got:
            slots.release()
        return recompute(self, ids, **kw)

    monkeypatch.setattr(Ledger, "_recompute_labels", labelling)
    impact = led.relabel(None, {"readers": ["group:x"]}, "tighter", prefix="doc://p/")
    assert impact.count == 30 and calls == ["relabel"] and not took and free == [True]
    assert slots._value == 1


def test_a_refusal_whose_holders_all_ended_asks_for_a_slot_again(led, holders, monkeypatch):
    """Fable's read of #211: every holder ending between the slot statement and the holders' read leaves none held:
    the admission asks once more and is admitted, rather than refusing "1 large cascade"."""
    fanout(led, 30)
    holders.fill()
    execute = led.conn.execute

    def racing(query, *args, **kwargs):
        result = execute(query, *args, **kwargs)
        if query is ledger_mod.CASCADE_SLOT_SQL and holders.conns:
            holders.close()  # the holders commit just after the refused statement
        return result

    monkeypatch.setattr(led.conn, "execute", racing)
    assert led.retract("doc://big", "withdrawn").count == 31


def test_the_inline_bound_is_a_setting_of_at_least_20000(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_RELABEL_INLINE", "19999")
    with pytest.raises(config.ConfigError, match="at least 20000"):
        config.get("RECEIPTDB_RELABEL_INLINE")
    monkeypatch.setenv("RECEIPTDB_RELABEL_INLINE", "250000")
    assert ledger_mod._inline_bound() == 250000


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_with_the_inline_slot_taken_a_relabel_takes_the_staged_path_and_writes_the_same_labels(monkeypatch, seed):
    """Test 2 (scenario 1's check, M5-31's random graphs): with the inline bound high and CASCADE_BATCH 7, the four
    callers' large relabels are inline in one schema and, with the process's inline slot held by another thread,
    staged in the other, never waiting; every label column, the subjects and the lapsed approvals equal."""
    from tests.test_cascade_bounds import INLINE, STAGED, labelled, ledger_at, operations, random_graph
    inline, staged = ledger_at(INLINE), ledger_at(STAGED)
    try:
        g1, g2 = random_graph(inline, seed), random_graph(staged, seed)
        with monkeypatch.context() as m:
            m.setattr(ledger_mod, "_inline_bound", lambda: 10**9)
            m.setattr(ledger_mod, "CASCADE_BATCH", 7)
            took = relabel_paths(m)
            counts = operations(inline, g1)
            assert not took
            slots = ledger_mod._inline_slots(config.get("RECEIPTDB_RELABEL_INLINE_SLOTS"))
            holding, release = threading.Event(), threading.Event()
            t = threading.Thread(target=lambda: (slots.acquire(), holding.set(), release.wait(30), slots.release()))
            t.start()
            holding.wait(5)
            try:
                started = time.perf_counter()
                assert operations(staged, g2) == counts
                assert time.perf_counter() - started < 30
            finally:
                release.set()
                t.join()
            assert len(took) >= 4
        assert labelled(inline) == labelled(staged)
    finally:
        inline.close()
        staged.close()


def test_a_refused_prefix_relabel_wrote_no_sources_labels(led, holders, monkeypatch):
    """Test 6: the plan comes before the sources' own label writes: a prefix of 25 sources with no descendants is
    large (the size counts the sources), and refused it ran no UPDATE at all."""
    for i in range(25):
        led.put_source(f"point {i}", f"doc://p/{i}", L)
    holders.fill()
    statements, execute = [], led.conn.execute
    monkeypatch.setattr(led.conn, "execute", lambda q, *a, **kw: statements.append(str(q)) or execute(q, *a, **kw))
    with pytest.raises(CascadeBusyError):
        led.relabel(None, {"readers": ["group:x"]}, "tighter", prefix="doc://p/")
    monkeypatch.setattr(led.conn, "execute", execute)
    assert not [s for s in statements if s.lstrip().upper().startswith(("UPDATE", "INSERT", "COPY"))]
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE acl::text LIKE '%group:x%'").fetchone()["n"] == 0


def test_a_refused_erasure_is_one_a_platform_retries(led, holders):
    """Test 6: an erasure refused for want of a slot wrote nothing, and `dsr.refusal` reads it as retryable (None),
    so a DSR platform's request stays open and is tried again."""
    fanout(led, 30)
    holders.fill()
    before = table_contents(led)
    with pytest.raises(CascadeBusyError) as e:
        led.erase(uri="doc://big", reason="request")
    assert table_contents(led) == before and dsr.refusal(e.value) is None


def test_an_erasure_over_its_own_tombstones_is_not_large(led, holders, monkeypatch):
    """Erasure's probe has `_erase_decide`'s filter: an erasure run again over 31 tombstones counts none."""
    fanout(led, 30)
    led.erase(uri="doc://big", reason="request")
    holders.fill()
    calls = spy_admission(monkeypatch)
    led.erase(uri="doc://big", reason="request again")
    assert not calls


def test_a_staged_relabels_impact_is_capped_with_its_counts_whole(led, monkeypatch):
    """Test 9: a staged relabel's Impact lists IMPACT_IDS records (50 here), the source first; `count` and `by_kind`
    are whole, `records_truncated` says so, and the event's count too."""
    monkeypatch.setattr(ledger_mod, "IMPACT_IDS", 50)
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: BATCH)  # RECEIPTDB_RELABEL_INLINE at its floor
    took = relabel_paths(monkeypatch)
    src, chunks = fanout(led, 120)
    impact = led.relabel("doc://big", {"readers": ["group:x"]}, "tighter")
    assert took == ["staged"]
    assert len(impact.records) == 50 and impact.records[0] == (src, "source") and impact.records_truncated
    assert impact.count == 121 and dict(impact.by_kind) == {"source": 1, "chunk": 120}
    event = [e for e in led.events() if e["op"] == "relabel"][-1]
    assert event["detail"]["count"] == 120 and event["detail"]["by_kind"] == {"source": 1, "chunk": 120}


# --- the HTTP API, the CLI and a transaction-mode pooler


def test_the_api_answers_503_cascade_busy_with_retry_after_and_status_shows_the_slots(led, holders):
    """Test 7: /v1/retract refused: 503 `CascadeBusy`, `Retry-After` from 5 to 60, `slots` and `held`; /v1/status's
    `cascades` (the deployment's callers)."""
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    fanout(led, 30)
    holders.fill()
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as api:
        api.headers["Authorization"] = "Bearer k"
        r = api.post("/v1/retract", json={"uri": "doc://big", "reason": "withdrawn"})
        assert r.status_code == 503, r.text
        body = r.json()
        assert body["error"] == "CascadeBusy" and (body["slots"], body["held"]) == (2, 2)
        assert body["detail"].startswith("2 large cascades are running (RECEIPTDB_CASCADE_SLOTS=2); nothing changed; "
                                         "retry after ")
        assert 5 <= int(r.headers["Retry-After"]) <= 60
        assert api.get("/v1/status").json()["cascades"] == {"slots": 2, "held": 2, "highest_held": 1,
                                                            "mismatch": False}
        holders.close()
        r = api.post("/v1/retract", json={"uri": "doc://big", "reason": "withdrawn"})
        assert r.status_code == 200 and r.json()["count"] == 31, r.text


def test_the_cli_waits_for_a_slot_and_with_no_wait_exits_75(led, holders, monkeypatch, capsys):
    """Test 7: `receipt retract` waits, saying so once, retrying at each Retry-After until a slot frees, then runs;
    `--no-wait` exits 75 at once, nothing changed."""
    from receiptdb import cli
    fanout(led, 30)
    monkeypatch.setenv("RECEIPTDB_CASCADE_SLOTS", "1")
    holders.take()
    with pytest.raises(SystemExit) as e:
        cli.main(["--schema", SCHEMA, "retract", "doc://big", "--reason", "withdrawn", "--no-wait"])
    assert e.value.code == 75
    err = capsys.readouterr().err
    assert err.startswith("receipt: error: 1 large cascade is running (RECEIPTDB_CASCADE_SLOTS=1); nothing changed; "
                          "retry after "), err
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE status = 'active'").fetchone()["n"] == 31
    slept = []

    def sleep(seconds):  # the CLI's wait: the holder ends during the second
        slept.append(seconds)
        if len(slept) == 2:
            holders.close()
    monkeypatch.setattr(time, "sleep", sleep)
    cli.main(["--schema", SCHEMA, "retract", "doc://big", "--reason", "withdrawn"])
    out = capsys.readouterr()
    assert len(slept) == 2 and all(5 <= s <= 60 for s in slept)
    assert out.err == "waiting for a cascade slot: 1 large cascade running (RECEIPTDB_CASCADE_SLOTS=1)\n"
    assert "retract: 31 records" in out.out


def test_the_cli_gives_up_at_the_cascade_timeout_with_75(led, holders, monkeypatch, capsys):
    from receiptdb import cli
    fanout(led, 30)
    holders.fill()
    monkeypatch.setenv("RECEIPTDB_CASCADE_TIMEOUT", "1")
    monkeypatch.setattr(time, "sleep", lambda s: pytest.fail("waited past RECEIPTDB_CASCADE_TIMEOUT"))
    with pytest.raises(SystemExit) as e:
        cli.main(["--schema", SCHEMA, "erase", "--uri", "doc://big", "--reason", "request"])
    assert e.value.code == 75 and "nothing changed" in capsys.readouterr().err


def test_the_slots_through_a_transaction_mode_pooler(led, holders, monkeypatch):
    """Test 8: through PgBouncer in transaction mode (4 backends, requests switching between them), the slots are
    transaction-scoped advisory locks, so each is released at its request's end whichever backend served it: with one
    slot, large retracts one after another all run; with it held elsewhere one is refused 503; and six at once from
    threads each run or are refused, none hangs, and no slot is left held."""
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    pooled = os.environ.get("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
    if not pooled:
        pytest.skip("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN not set")
    monkeypatch.setenv("RECEIPTDB_POOLER", "transaction")
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DSN)
    monkeypatch.setenv("RECEIPTDB_POOL_SIZE", "8")
    monkeypatch.setenv("RECEIPTDB_CASCADE_SLOTS", "1")
    for d in range(10):
        fanout(led, 30, f"doc://t{d}")
    with TestClient(create_app(dsn=pooled, schema=SCHEMA, api_key="k")) as api:
        api.headers["Authorization"] = "Bearer k"
        for d in range(3):
            r = api.post("/v1/retract", json={"uri": f"doc://t{d}", "reason": "withdrawn"})
            assert r.status_code == 200 and r.json()["count"] == 31, r.text
            assert held(led.conn) == []
        h = holders.take()
        r = api.post("/v1/retract", json={"uri": "doc://t3", "reason": "withdrawn"})
        assert r.status_code == 503 and r.json()["error"] == "CascadeBusy" and "Retry-After" in r.headers
        h.execute("ROLLBACK")
        codes = []
        threads = [threading.Thread(target=lambda d=d: codes.append(api.post(
            "/v1/retract", json={"uri": f"doc://t{d}", "reason": "withdrawn"}).status_code)) for d in range(4, 10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=60)
        assert len(codes) == 6 and set(codes) <= {200, 503} and 200 in codes, codes
        assert held(led.conn) == []
        r = api.post("/v1/retract", json={"uri": "doc://t3", "reason": "withdrawn"})
        assert r.status_code == 200 and r.json()["count"] == 31, r.text


def test_config_check_warns_of_slots_at_the_pool_and_the_inline_worst_case():
    """Test 10: `config check` warns when RECEIPTDB_CASCADE_SLOTS isn't below RECEIPTDB_POOL_SIZE, and states the
    inline relabels' worst case a process and a host once RECEIPTDB_RELABEL_INLINE is raised."""
    report = config.check({"RECEIPTDB_CASCADE_SLOTS": "10"}, enterprise=False)
    assert ("RECEIPTDB_CASCADE_SLOTS is not below RECEIPTDB_POOL_SIZE: large cascades can hold every connection of a "
            "worker's pool") in report.warnings
    assert not [w for w in config.check({}, enterprise=False).warnings if "CASCADE_SLOTS" in w or "INLINE" in w]
    report = config.check({"RECEIPTDB_RELABEL_INLINE": "250000", "RECEIPTDB_RELABEL_INLINE_SLOTS": "2",
                           "RECEIPTDB_WORKERS": "4"}, enterprise=False)
    assert ("RECEIPTDB_RELABEL_INLINE=250000 with RECEIPTDB_RELABEL_INLINE_SLOTS=2: inline relabels can hold up to "
            "500,000 descendants' labels in memory a process while they run, 2,000,000 a host at RECEIPTDB_WORKERS=4") in report.warnings
