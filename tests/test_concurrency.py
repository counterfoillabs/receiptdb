"""Regression tests: batch re-derivation from tainted records, and cascades racing concurrent writers."""

import threading
import time

import psycopg
import pytest

from receiptdb import Ledger, TaintedInputError
from receiptdb.ledger import ErasedSourceError, ReceiptError
from tests.helpers import wait_until_blocked

SCHEMA = "receipt_test_concurrency"
BASE = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def test_batch_cannot_launder_a_retracted_or_quarantined_record(led):
    src = led.put_source("doc", "doc://1", BASE)
    chunk = led.derive("chunk", "text", [src], "split@1")
    led.retract_ids([chunk], "bad chunk")                   # the chunk is retracted; its source stays active
    with pytest.raises(TaintedInputError):
        led.derive_many([{"kind": "chunk", "payload": "text", "inputs": [src], "transform": "split@1"},
                         {"kind": "summary", "payload": "s", "inputs": [chunk], "transform": "sum@1"}])
    src2 = led.put_source("doc2", "doc://2", BASE)
    held = led.derive("chunk", "held text", [src2], "split@1")
    led.quarantine("doc://2", "review")
    s_id = led.derive_many([{"kind": "chunk", "payload": "held text", "inputs": [src2], "transform": "split@1"},
                            {"kind": "summary", "payload": "s2", "inputs": [held], "transform": "sum@1"}])[1]
    assert led.get(s_id)["status"] == "quarantined"


def race(led, operation):
    """Writer A derives a child inside an open transaction; `operation` starts meanwhile and must wait."""
    src = led.put_source("race doc", "doc://race", {**BASE, "subjects": ["person:rae"]})
    writer = Ledger.connect(schema=SCHEMA)
    other = Ledger.connect(schema=SCHEMA)
    result = {}
    with writer.conn.transaction():
        child = writer.derive("chunk", "child written concurrently", [src], "split@1")
        t = threading.Thread(target=lambda: result.update(out=operation(other)))
        t.start()
        wait_until_blocked(led)                              # blocked on writer A's lock on the source
        assert t.is_alive()
    t.join(timeout=10)
    writer.close(), other.close()
    return child, result["out"]


def test_retract_catches_a_child_committed_concurrently(led):
    child, impact = race(led, lambda other: other.retract("doc://race", "withdrawn"))
    assert led.get(child)["status"] == "retracted" and impact.by_kind["chunk"] == 1


def test_erase_catches_a_copy_committed_concurrently(led):
    child, cert = race(led, lambda other: other.erase(subject="person:rae", reason="GDPR"))
    row = led.get(child)
    assert row["status"] == "erased" and row["payload"] == "" and cert.by_kind["chunk"] == 1


def test_erasure_scrubs_uris_origins_and_the_rederive_queue(led):
    a = led.put_source("about rae", "tickets://rae-laptop", {**BASE, "subjects": ["person:rae"]})
    b = led.put_source("general", "kb://laptops", BASE)
    ca, cb = led.derive("chunk", "rae laptop", [a], "split@1"), led.derive("chunk", "laptops", [b], "split@1")
    digest = led.derive("summary", "digest", [ca, cb], "sum@1")
    led.retract("kb://laptops", "outdated")                 # queues the digest for rebuilding from `ca`
    assert [q["record_id"] for q in led.pending_rederive()] == [digest]
    led.erase(subject="person:rae", reason="GDPR")
    assert led.pending_rederive() == []                      # nothing about Rae can be rebuilt
    dump = led.conn.execute("SELECT string_agg(r::text, ' ') AS d FROM records r").fetchone()["d"]
    assert "rae-laptop" not in dump and "person:rae" not in dump


@pytest.mark.parametrize("worker", ["failed", "pending", "done"])
def test_an_erased_records_queue_row_keeps_no_reason_or_error_in_plaintext(led, worker):
    """GB-1: every queue row of an erased record, whatever its state, keeps the cascade's reason only as its keyed
    hash and no worker's error (free text, a handler's exception quoting the content); the queue's dump names nothing."""
    a = led.put_source("Rae's laptop was stolen in Leith", "tickets://rae-laptop", {**BASE, "subjects": ["person:rae"]})
    b = led.put_source("general", "kb://laptops", BASE)
    ca, cb = led.derive("chunk", "Rae's laptop was stolen", [a], "split@1"), led.derive("chunk", "laptops", [b], "split@1")
    digest = led.derive("summary", "one theft (Leith)", [ca, cb], "sum@1")
    led.retract("kb://laptops", "superseded by the note about the theft in Leith")
    (item,) = led.pending_rederive()
    if worker == "failed":
        led.complete_rederive(digest, None, error="ValueError: can't summarise \"Rae's laptop was stolen\"")
    elif worker == "done":
        led.complete_rederive(digest, "rebuilt: one theft (Leith)")
    led.erase(subject="person:rae", reason="GDPR")
    row = led.conn.execute("SELECT * FROM rederive_queue WHERE record_id = %s", (digest,)).fetchone()
    assert row["state"] == {"failed": "failed", "pending": "skipped", "done": "done"}[worker]
    assert row["reason"] == led.hasher.keyed("superseded by the note about the theft in Leith")
    assert row["error"] in (None, "erased")
    dump = led.conn.execute("SELECT string_agg(q::text, ' ') AS d FROM rederive_queue q").fetchone()["d"]
    assert "Leith" not in dump and "Rae" not in dump


def test_a_worker_that_fails_after_the_erasure_writes_no_error_over_the_scrubbed_row(led):
    """GB-1's race: a worker claimed the rebuild, the record was erased while its handler ran, and the handler failed
    quoting the content. The item is no longer pending, so the error is refused, by `complete_rederive` and by
    `rederive`, which goes on with the rest of the queue (it raised here, ending the worker's pass)."""
    a = led.put_source("Rae's laptop was stolen in Leith", "tickets://rae-laptop", {**BASE, "subjects": ["person:rae"]})
    b = led.put_source("general", "kb://laptops", BASE)
    c = led.put_source("other", "kb://phones", BASE)
    ca, cb, cc = (led.derive("chunk", t, [s], "split@1") for t, s in (("Rae's laptop was stolen", a), ("laptops", b), ("phones", c)))
    digest = led.derive("summary", "one theft (Leith)", [ca, cb], "sum@1")
    other = led.derive("summary", "laptops and phones", [cb, cc], "sum@1")
    led.retract("kb://laptops", "superseded by the note about the theft in Leith")
    eraser = Ledger.connect(schema=SCHEMA)

    def handler(old, inputs):
        if old["record_id"] == other:
            return "phones"
        eraser.erase(subject="person:rae", reason="GDPR")  # while the handler runs
        raise ValueError(f"can't summarise {old['payload']!r}")

    try:
        report = led.rederive({"sum@": handler})
    finally:
        eraser.close()
    assert report["failed"] == [digest] and len(report["done"]) == 1
    row = led.conn.execute("SELECT state, error FROM rederive_queue WHERE record_id = %s", (digest,)).fetchone()
    assert dict(row) == {"state": "skipped", "error": "erased"}
    with pytest.raises(ReceiptError, match="already skipped"):
        led.complete_rederive(digest, None, error="ValueError: can't summarise \"one theft (Leith)\"")
    dump = led.conn.execute("SELECT q::text AS d FROM rederive_queue q WHERE record_id = %s", (digest,)).fetchone()["d"]
    assert "Leith" not in dump and "Rae" not in dump  # (the other summary's row is no erased record's: it keeps its reason)


def test_relabel_reaches_a_grandchild_derived_concurrently(led, relabel_path):
    """A record derived from a descendant while a relabel runs must end up with the new, narrower ACL."""
    src = led.put_source("relabel doc", "doc://relabel", BASE)
    chunk = led.derive("chunk", "a passage", [src], "split@1")
    writer, other = Ledger.connect(schema=SCHEMA), Ledger.connect(schema=SCHEMA)
    result = {}
    with writer.conn.transaction():
        summary = writer.derive("summary", "summary written concurrently", [chunk], "sum@1")
        t = threading.Thread(target=lambda: result.update(
            out=other.relabel("doc://relabel", {"readers": ["group:legal"]}, reason="restricted")))
        t.start()
        wait_until_blocked(led)
    t.join(timeout=10)
    writer.close(), other.close()
    assert led.get(chunk)["acl"] == [["group:legal"]]
    assert led.get(summary)["acl"] == [["group:legal"]]
    assert summary in {rid for rid, _ in result["out"].records}


def test_two_rebuild_workers_never_rebuild_the_same_item(led):
    src_a = led.put_source("doc a", "doc://a", BASE)
    src_b = led.put_source("doc b", "doc://b", BASE)
    summaries = []
    for i in range(6):
        ca = led.derive("chunk", f"a{i}", [src_a], "split@1")
        cb = led.derive("chunk", f"b{i}", [src_b], "split@1")
        summaries.append(led.derive("summary", f"s{i}", [ca, cb], "sum@1"))
    led.retract("doc://a", "withdrawn")
    calls, lock = [], threading.Lock()

    def handler(old, inputs):
        with lock:
            calls.append(old["record_id"])
        time.sleep(0.05)  # a slow model call: the other worker runs meanwhile
        return f"rebuilt {old['record_id'][:6]} {time.time()}"  # a different answer each time, like a model

    workers = [Ledger.connect(schema=SCHEMA) for _ in range(2)]
    reports = [None, None]
    threads = [threading.Thread(target=lambda i=i: reports.__setitem__(i, workers[i].rederive({"sum@": handler})))
               for i in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
    for w in workers:
        w.close()
    assert sorted(calls) == sorted(summaries)  # each item handled exactly once
    assert sorted(reports[0]["done"] + reports[1]["done"]) == sorted(
        r["result_id"] for r in led.conn.execute("SELECT result_id FROM rederive_queue"))
    for s in summaries:  # one rebuilt record each
        assert led.conn.execute("SELECT count(*) AS n FROM records WHERE meta->>'rederived_from' = %s",
                                (s,)).fetchone()["n"] == 1


def test_concurrent_erasures_all_succeed(led):
    """Audit F-17: erasures used to deadlock on the holds table; now they queue."""
    people = [f"person:{i}" for i in range(6)]
    for p in people:
        led.put_source(f"notes about {p}", f"hr://{p}", {"trust": "verified", "license": "internal", "subjects": [p]})
    errors = []

    def erase(p):
        mine = Ledger.connect(schema=SCHEMA)
        try:
            mine.erase(subject=p, reason="data subject request")
        except Exception as e:  # noqa: BLE001 - any failure is what the test reports
            errors.append(f"{p}: {type(e).__name__}")
        finally:
            mine.close()

    threads = [threading.Thread(target=erase, args=(p,)) for p in people]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    assert errors == [] and all(not t.is_alive() for t in threads)
    assert {r["status"] for r in led.conn.execute("SELECT status FROM records WHERE kind = 'source'")} == {"erased"}


def in_flight(led, first, second):
    """`first` runs in an open transaction; `second` starts meanwhile on another connection and must wait for its
    commit. Returns what `second` returned or raised."""
    a, b = Ledger.connect(schema=SCHEMA), Ledger.connect(schema=SCHEMA)
    result = {}

    def run():
        try:
            result["out"] = second(b)
        except Exception as e:  # noqa: BLE001 - the caller asserts on it
            result["out"] = e

    try:
        with a.conn.transaction():
            first(a)
            t = threading.Thread(target=run)
            t.start()
            wait_until_blocked(led)
            assert t.is_alive()
        t.join(timeout=10)
        return result["out"]
    finally:
        a.close(), b.close()


def active_about(led, subject):
    return [r["uri"] for r in led.conn.execute(
        "SELECT uri FROM records WHERE %s = ANY(subjects) AND status <> 'erased'", (subject,))]


def test_a_new_version_waits_for_an_erasure_in_flight_and_is_refused(led):
    """Finding AV-1: the write's checks passed before the erasure committed, and it landed after it, active at the
    URI the erasure had closed. It waits for the erasure now and sees its tombstones."""
    led.put_source("Rae's HR note", "hr://rae", {**BASE, "subjects": ["person:rae"]})
    out = in_flight(led, lambda a: a.erase(subject="person:rae", reason="request"),
                    lambda b: b.put_source("Rae's HR note, v2", "hr://rae", {**BASE, "subjects": ["person:rae"]}))
    assert isinstance(out, ErasedSourceError) and active_about(led, "person:rae") == []


def test_erased_content_at_another_uri_waits_for_the_erasure_and_is_refused(led):
    led.put_source("Rae's HR note", "hr://rae", {**BASE, "subjects": ["person:rae"]})
    out = in_flight(led, lambda a: a.erase(subject="person:rae", reason="request"),
                    lambda b: b.put_source("Rae's HR note", "copy://rae", BASE))
    assert isinstance(out, ErasedSourceError)
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE status <> 'erased'").fetchone()["n"] == 0


def test_an_erasure_waits_for_a_new_version_in_flight_and_erases_it(led):
    led.put_source("Rae's HR note", "hr://rae", {**BASE, "subjects": ["person:rae"]})
    cert = in_flight(led, lambda a: a.put_source("Rae's HR note, v2", "hr://rae", {**BASE, "subjects": ["person:rae"]}),
                     lambda b: b.erase(subject="person:rae", reason="request"))
    assert cert.by_kind["source"] == 2 and active_about(led, "person:rae") == []


def test_new_versions_written_and_superseded_in_one_transaction_queue(led):
    """The write's row lock beside the store's supersede in the same transaction (ReceiptStore._write): two writers
    of one document queue on its lock rather than both holding the old version and deadlocking on it."""
    old = led.put_source("v1", "doc://shared", BASE)

    def write(text):
        def go(ledger):
            with ledger.conn.transaction():
                rid = ledger.put_source(text, "doc://shared", BASE)
                ledger.supersede("doc://shared", rid, "updated")
            return rid
        return go

    second = in_flight(led, write("v2"), write("v3"))
    assert isinstance(second, str)
    statuses = {r["payload"]: r["status"] for r in led.conn.execute(
        "SELECT payload, status FROM records WHERE uri = 'doc://shared'")}
    assert statuses == {"v1": "superseded", "v2": "superseded", "v3": "active"} and led.get(old)["status"] == "superseded"


def test_derive_takes_its_inputs_before_its_row(led):
    """M5-29's scenario 2: derive reads its inputs and its own row in one statement, the inputs share-locked first.
    While an erasure holds an input, the derive waits on it holding no lock on its row; once the erasure commits,
    the derive sees the tombstone and is refused."""
    src = led.put_source("doc", "doc://order", BASE)
    chunk = led.derive("chunk", "text", [src], "split@1")  # the row exists, so the derive's own lock is a real one
    eraser, writer, third = (Ledger.connect(schema=SCHEMA) for _ in range(3))
    result = {}
    try:
        with eraser.conn.transaction():
            eraser.conn.execute("SELECT 1 FROM records WHERE id = %s FOR UPDATE", (src,))  # an erasure's lock
            t = threading.Thread(target=lambda: result.update(
                out=_outcome(lambda: writer.derive("chunk", "text", [src], "split@1"))))
            t.start()
            wait_until_blocked(led)
            with third.conn.transaction():  # the derive's row is free: NOWAIT would fail on a lock held
                assert third.conn.execute("SELECT id FROM records WHERE id = %s FOR UPDATE NOWAIT",
                                          (chunk,)).fetchone()["id"] == chunk
            eraser.conn.execute("UPDATE records SET status = 'erased', status_reason = 'erased: test' WHERE id = %s",
                                (src,))
        t.join(timeout=10)
        assert isinstance(result["out"], TaintedInputError), result
    finally:
        for c in (eraser, writer, third):
            c.close()


def _outcome(fn):
    try:
        return fn()
    except Exception as e:  # noqa: BLE001 - the test reads which
        return e
