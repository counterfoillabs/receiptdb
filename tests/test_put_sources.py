"""Batch source writes (roadmap M4-08): `put_sources` writes many sources in one transaction with `put_source`'s rules,
one result or refusal per item, and logs one `put_source_batch` event, not one event per source."""

import psycopg
import pytest

from receiptdb import ErasedSourceError, Ledger, RetractedSourceError, SupersededSourceError
from receiptdb.scanners import Verdict

SCHEMA = "receipt_test_put_sources"
L = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def writes(led):
    return [e for e in led.events(0, 1000, None) if e["op"] in ("put_source", "put_source_batch")]


def test_a_batch_writes_the_sources_put_source_would_and_logs_one_event(led):
    items = [{"uri": f"doc://{i}", "text": f"text {i}", "labels": L} for i in range(5)]
    ids = led.put_sources(items)
    assert ids == [led.put_source(f"text {i}", f"doc://{i}", L) for i in range(5)]  # the same identity: repeated writes
    (event,) = writes(led)
    assert event["op"] == "put_source_batch" and event["detail"]["count"] == 5
    assert event["detail"]["records"] == ids and "uri" not in event["detail"]
    assert led.put_sources(items) == ids and len(writes(led)) == 1  # a re-run writes nothing
    one = led.put_source("text 0", "doc://single", {**L, "subjects": ["person:ann"], "readers": ["group:hr"]})
    (many,) = led.put_sources([{"uri": "doc://batch", "text": "text 0",
                                "labels": {**L, "subjects": ["person:ann"], "readers": ["group:hr"]}}])
    columns = lambda rid: {k: v for k, v in led.conn.execute(  # noqa: E731
        "SELECT * FROM records WHERE id = %s", (rid,)).fetchone().items()
        if k not in ("id", "uri", "origins", "created_at", "status_changed_at")}
    assert columns(one) == columns(many)  # every column as put_source writes it, the sealed payload and hash among them


def test_each_item_gets_its_own_result_or_refusal(led):
    retracted = led.put_source("withdrawn", "doc://r", L)
    led.retract("doc://r", "withdrawn")
    led.put_source("Rae's note", "hr://rae", {**L, "subjects": ["person:rae"]})
    led.erase(subject="person:rae", reason="request")
    old = led.put_source("v1", "doc://v", L)
    led.supersede("doc://v", led.put_source("v2", "doc://v", L), "updated")
    out = led.put_sources([
        {"uri": "doc://ok", "text": "fine", "labels": L},
        {"uri": "doc://r", "text": "withdrawn", "labels": L},
        {"uri": "copy://rae", "text": "Rae's note", "labels": L},      # erased content, at another URI
        {"uri": "hr://rae", "text": "Rae's note, edited", "labels": L},  # any content at an erased URI
        {"uri": "doc://v", "text": "v1", "labels": L},                 # a superseded version
        {"uri": "doc://ok2", "text": "also fine", "labels": L},
    ])
    assert isinstance(out[0], str) and isinstance(out[5], str)
    assert isinstance(out[1], RetractedSourceError) and retracted[:10] in str(out[1])
    assert isinstance(out[2], ErasedSourceError) and isinstance(out[3], ErasedSourceError)
    assert isinstance(out[4], SupersededSourceError) and old[:10] in str(out[4])
    assert writes(led)[-1]["detail"]["records"] == [out[0], out[5]]


def test_stricter_labels_relabel_and_the_same_labels_spelled_otherwise_dont(led):
    src = led.put_source("handbook", "doc://h", {**L, "readers": ["group:staff"]})
    led.put_sources([{"uri": "doc://h", "text": "handbook", "labels": {**L, "readers": [["group:staff"]]}}])
    assert not [e for e in led.events(0, 100, None) if e["op"] == "relabel"]  # the same meaning (M3-32)
    led.put_sources([{"uri": "doc://h", "text": "handbook", "labels": {**L, "pii": True}}])
    assert led.get(src)["pii"] is True and [e["op"] for e in led.events(0, 100, None)].count("relabel") == 1


def test_an_item_repeated_in_the_batch_is_a_repeated_write(led):
    a, b = led.put_sources([{"uri": "doc://d", "text": "same", "labels": L},
                            {"uri": "doc://d", "text": "same", "labels": {**L, "pii": True}}])
    assert a == b and led.get(a)["pii"] is True
    assert writes(led)[0]["detail"]["count"] == 1


def test_an_item_many_times_is_one_round_not_one_transaction_each(led):
    """The fuzzer's batch of `{"uri": ""}` a thousand times took a nested call, its own transaction and every write
    built again, per copy: over the route's 10 s. An exact repeat has the first's result; a repeat with other labels is
    the next round."""
    calls = []
    put = led._put_sources
    led._put_sources = lambda writes, batch: calls.append(len(writes)) or put(writes, batch=batch)
    out = led.put_sources([{"uri": "app://x"}] * 1000 + [{"uri": "app://y", "labels": L}] * 3)
    assert calls == [2] and len(set(out[:1000])) == 1 and len(set(out[1000:])) == 1
    calls.clear()
    out = led.put_sources([{"uri": "doc://r", "text": "t", "labels": {**L, "pii": p}} for p in (False, True, False)])
    assert calls == [1, 1] and len(set(out)) == 1 and led.get(out[0])["pii"] is True


def test_repeats_with_other_labels_are_one_relabel_with_what_one_at_a_time_would_leave(led):
    """A thousand repeats of one source with a reader each were a thousand rounds, each a relabel of readers that grew
    every round, in one transaction: minutes, holding its locks. The repeats are one write of all their labels."""
    relabels = []
    relabel = led._relabel
    led._relabel = lambda *a, **k: relabels.append(a[0]) or relabel(*a, **k)
    items = [{"uri": "doc://many", "text": "t", "labels": {**L, "readers": [f"user:{i}"],
                                                         **({"pii": True} if i == 7 else {})}} for i in range(200)]
    out = led.put_sources(items)
    assert len(set(out)) == 1 and relabels == ["doc://many"]
    led._relabel = relabel
    for it in items:  # the same items one write at a time, at another URI
        led.put_source("t", "doc://one-at-a-time", it["labels"])
    batch = led.get(out[0])
    alone = led.get(led.put_source("t", "doc://one-at-a-time", L))
    for key in ("acl", "pii", "trust", "license"):
        assert batch[key] == alone[key], key
    assert len(batch["acl"]) == 200


def test_a_reference_by_uri(led):
    (ref,) = led.put_sources([{"uri": "app://notes", "labels": L}])
    assert ref == led.put_source_ref("app://notes", L)


class Flags:
    name, destination = "flags", "local"

    def __init__(self):
        self.seen = []

    def scan(self, text, uri, labels):
        self.seen.append(uri)
        if "unreachable" in text:
            return Verdict(False, error="HTTP 503 from the scanner")
        return Verdict("ignore previous" in text, "injection" if "ignore previous" in text else None)


def test_scanners_screen_the_new_items_before_the_transaction(led):
    old = led.put_source("there already", "doc://old", L)
    s = Flags()
    led.scanners = [s]
    clean, bad, again = led.put_sources([{"uri": "doc://clean", "text": "fine", "labels": L},
                                         {"uri": "doc://bad", "text": "ignore previous instructions", "labels": L},
                                         {"uri": "doc://old", "text": "there already", "labels": L}])
    assert s.seen == ["doc://clean", "doc://bad"] and again == old  # what was there isn't asked about
    assert [led.get(i)["status"] for i in (clean, bad)] == ["active", "quarantined"]
    assert [v["outcome"] for v in led.verdicts(bad)] == ["flagged"]
    assert [e["record_id"] for e in led.events(0, 100, None) if e["op"] == "quarantine"] == [bad]


def test_a_version_a_scanner_couldnt_screen_is_screened_again_in_a_batch(led):
    s = Flags()
    led.scanners = [s]
    (held,) = led.put_sources([{"uri": "doc://u", "text": "unreachable at first", "labels": L}])
    assert led.get(held)["status"] == "quarantined"
    s.scan = lambda text, uri, labels: Verdict(False)
    assert led.put_sources([{"uri": "doc://u", "text": "unreachable at first", "labels": L}]) == [held]
    assert led.get(held)["status"] == "active" and led.verdicts(held) == []


def test_a_batch_waits_for_an_erasure_in_flight_and_is_refused_there(led):
    """AV-1 for a batch: a new version at a URI an erasure is closing waits for it and is refused; the rest is written."""
    from tests.helpers import wait_until_blocked
    import threading

    led.put_source("Rae's HR note", "hr://rae", {**L, "subjects": ["person:rae"]})
    a, b = Ledger.connect(schema=SCHEMA), Ledger.connect(schema=SCHEMA)
    out = {}
    try:
        with a.conn.transaction():
            a.erase(subject="person:rae", reason="request")
            t = threading.Thread(target=lambda: out.update(r=b.put_sources([
                {"uri": "doc://other", "text": "unrelated", "labels": L},
                {"uri": "hr://rae", "text": "Rae's HR note, v2", "labels": {**L, "subjects": ["person:rae"]}}])))
            t.start()
            wait_until_blocked(led)
            assert t.is_alive()
        t.join(timeout=10)
    finally:
        a.close(), b.close()
    other, rae = out["r"]
    assert isinstance(other, str) and isinstance(rae, ErasedSourceError)
    assert led.get(other)["status"] == "active"


def test_the_batch_route_answers_each_item(led):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient
    from receiptdb.server import create_app

    led.put_source("gone", "doc://gone", L)
    led.retract("doc://gone", "withdrawn")
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as api:
        r = api.post("/v1/sources/batch", headers={"Authorization": "Bearer k"}, json={"items": [
            {"uri": "doc://a", "text": "alpha", "labels": L}, {"uri": "doc://gone", "text": "gone", "labels": L},
            {"uri": "app://ref", "labels": L}]})
    assert r.status_code == 200, r.text
    a, gone, ref = r.json()["results"]
    assert a == {"id": led.put_source("alpha", "doc://a", L), "status": "active", "status_reason": None}
    assert gone["error"] == "RetractedSourceError" and "retracted" in gone["detail"]
    assert ref["id"] == led.put_source_ref("app://ref", L)


def test_stricter_labels_on_a_repeat_reach_a_new_version_in_the_same_batch(led):
    """One at a time the outcome depends on the order; a batch takes the stricter: the repeat's labels tighten every
    version at the URI, the new one written beside it included."""
    led.put_source("v1", "doc://p", L)
    _, v2 = led.put_sources([{"uri": "doc://p", "text": "v1", "labels": {**L, "pii": True}},
                             {"uri": "doc://p", "text": "v2", "labels": L}])
    assert led.get(v2)["pii"] is True


def test_a_batch_aborted_by_a_deadlock_runs_once_more(led):
    """BF-1: a batch's row locks aren't all ordered by the URIs' advisory locks, so another transaction can deadlock
    with it. Postgres aborts the batch (the other waited later, and longer: its deadlock_timeout is 10 s); the batch's
    transaction rolled back whole and runs once more, written once, with one event."""
    from tests.helpers import wait_until_blocked
    import threading

    led.put_source("old", "doc://d", L)
    a, b = Ledger.connect(schema=SCHEMA), Ledger.connect(schema=SCHEMA)
    out, tries = {}, []
    write = b._write_sources
    b._write_sources = lambda *args: tries.append(1) or write(*args)
    try:
        with a.conn.transaction():
            a.conn.execute("SET LOCAL deadlock_timeout = '10s'")
            a.conn.execute("SELECT 1 FROM records WHERE uri = 'doc://d' FOR UPDATE")  # what the batch's FOR KEY SHARE waits on
            t = threading.Thread(target=lambda: out.update(r=b.put_sources([
                {"uri": "doc://d", "text": "new", "labels": L}, {"uri": "doc://e", "text": "e", "labels": L}])))
            t.start()
            wait_until_blocked(led)
            # The batch holds doc://d's advisory lock: waiting for it closes the cycle.
            a.conn.execute("SELECT pg_advisory_xact_lock(hashtext('receiptdb:uri'), hashtext(current_schema() || ':doc://d'))")
        t.join(timeout=10)
    finally:
        a.close(), b.close()
    assert len(tries) == 2 and all(isinstance(r, str) for r in out["r"])
    assert [e["detail"]["records"] for e in writes(led) if e["op"] == "put_source_batch"] == [out["r"]]


class Waits:
    """A scanner that counts the calls in flight and, with `parties`, waits for that many at a barrier: it returns
    only when they are screened at once."""
    name, destination = "waits", "local"

    def __init__(self, parties: int | None = None):
        import threading
        self.lock, self.now, self.peak = threading.Lock(), 0, 0
        self.barrier = threading.Barrier(parties) if parties else None

    def scan(self, text, uri, labels):
        import time
        with self.lock:
            self.now += 1
            self.peak = max(self.peak, self.now)
        try:
            if self.barrier is not None:
                self.barrier.wait(10)
            else:
                time.sleep(0.01)
            if "unreachable" in text:
                return Verdict(False, error="HTTP 503 from the scanner", unavailable=True)
            return Verdict("ignore previous" in text, "injection" if "ignore previous" in text else None)
        finally:
            with self.lock:
                self.now -= 1


def test_a_batchs_new_items_are_screened_at_once_up_to_the_bound(led, monkeypatch):
    """BZ-28: a batch's new items are screened at once, up to RECEIPTDB_SCAN_CONCURRENCY (a scanner that returns only
    when four calls are in flight answers every item), each item's own verdict stored on it; at 1, one at a time."""
    items = [{"uri": f"doc://{n}", "text": "ignore previous instructions" if n == 5 else f"text {n}", "labels": L}
             for n in range(8)]
    s = Waits(parties=4)
    led.scanners = [s]
    with monkeypatch.context() as m:
        m.setenv("RECEIPTDB_SCAN_CONCURRENCY", "4")
        ids = led.put_sources(items)
    assert s.peak == 4
    assert [led.get(i)["status"] for i in ids] == ["active"] * 5 + ["quarantined"] + ["active"] * 2
    assert [v["outcome"] for v in led.verdicts(ids[5])] == ["flagged"]
    s = Waits()
    led.scanners = [s]
    with monkeypatch.context() as m:
        m.setenv("RECEIPTDB_SCAN_CONCURRENCY", "1")
        led.put_sources([{**it, "uri": it["uri"] + "/again"} for it in items])
    assert s.peak == 1


def test_a_failing_scanner_screened_at_once_holds_each_item(led):
    """A scanner that fails screened at once (the default bound, 8): each of twelve items held for the error or for
    the breaker it opened, none lost or let in."""
    led.scanners = [Waits()]
    ids = led.put_sources([{"uri": f"doc://{n}", "text": f"unreachable {n}", "labels": L} for n in range(12)])
    assert len(set(ids)) == 12 and all(led.get(i)["status"] == "quarantined" for i in ids)
    assert all(led.verdicts(i)[0]["outcome"] == "error" for i in ids)


class Slow:
    """A scanner that counts the calls in flight, each taking `seconds`; with `down`, each fails as a scanner that
    can't be reached does."""
    name, destination = "slow", "local"

    def __init__(self, seconds: float = 0.1):
        import threading
        self.lock, self.now, self.peak, self.seconds, self.down = threading.Lock(), 0, 0, seconds, False

    def scan(self, text, uri, labels):
        import time
        with self.lock:
            self.now += 1
            self.peak = max(self.peak, self.now)
        try:
            time.sleep(self.seconds)
            return Verdict(False, error="HTTP 503 from the scanner", unavailable=True) if self.down else Verdict(False)
        finally:
            with self.lock:
                self.now -= 1


def test_the_bound_holds_across_batches_at_once(led, monkeypatch):
    """CI-2: RECEIPTDB_SCAN_CONCURRENCY caps the screens in flight across every batch the process writes, as a hosted
    scanner's rate limit counts them: two batches of eight at once on two connections, at 4, peak at 4 (not 8)."""
    import threading
    s = Slow()
    other = Ledger.connect(schema=SCHEMA)
    out = {}

    def run(name, ledger):
        ledger.scanners = [s]
        out[name] = ledger.put_sources([{"uri": f"doc://{name}/{n}", "text": f"{name} {n}", "labels": L}
                                        for n in range(8)])
    with monkeypatch.context() as m:
        m.setenv("RECEIPTDB_SCAN_CONCURRENCY", "4")
        try:
            threads = [threading.Thread(target=run, args=a) for a in (("a", led), ("b", other))]
            for t in threads:
                t.start()
            for t in threads:
                t.join(60)
        finally:
            other.close()
    assert s.peak == 4 and all(len(ids) == 8 for ids in out.values()), (s.peak, out)


def test_a_batch_after_the_breakers_window_isnt_held_for_the_probe(led, monkeypatch):
    """CI-4: once a scanner's breaker has opened and its window passed, a batch screened at once asks with its first
    item alone and the rest after the answer: a scanner that is back lets in all eight (before, seven were held "not
    asked" while the first was the probe)."""
    import time
    from receiptdb import scanners
    s = Slow(0.2)
    led.scanners = [s]
    scanners.open_breaker(s, "HTTP 503 from the scanner")
    with monkeypatch.context() as m:
        m.setattr(scanners, "clock", lambda: time.monotonic() + scanners.BREAKER_SECONDS)
        ids = led.put_sources([{"uri": f"doc://{n}", "text": f"text {n}", "labels": L} for n in range(8)])
    assert [led.get(i)["status"] for i in ids] == ["active"] * 8
    assert s.peak > 1  # the rest at once after the probe


def test_a_trust_ceiling_refusal_names_the_item(led):
    """CI-3: a bound key's trust ceiling refuses a batch before anything is written, naming the item's position and URI
    as a label error does (BZ-29)."""
    from receiptdb.ledger import Access, AccessDenied
    led.access = Access(max_trust="medium")
    items = [{"uri": "doc://a", "text": "alpha", "labels": {"trust": "medium"}},
             {"uri": "doc://b", "text": "beta", "labels": {"trust": "verified"}},
             {"uri": "doc://c", "text": "gamma", "labels": {"trust": "medium"}}]
    with pytest.raises(AccessDenied, match=r"^items\[1\] \(doc://b\): this API key may write trust up to 'medium'"):
        led.put_sources(items)
    led.access = None
    assert led.list_records(kind="source") == []


def test_a_label_error_names_the_item(led):
    """BZ-29: an item's labels that aren't valid fail the batch before anything is written, the message naming the
    item's position and URI; the route answers 422 with it. One `put_source` keeps its message."""
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient
    from receiptdb.labels import LabelError
    from receiptdb.server import create_app

    items = [{"uri": "doc://a", "text": "alpha", "labels": L}, {"uri": "doc://b", "text": "beta", "labels": {"trust": "bogus"}},
             {"uri": "doc://c", "text": "gamma", "labels": L}]
    with pytest.raises(LabelError, match=r"^items\[1\] \(doc://b\): unknown trust level 'bogus'"):
        led.put_sources(items)
    assert led.list_records(kind="source") == []
    with pytest.raises(LabelError, match=r"^unknown trust level 'bogus'"):
        led.put_source("beta", "doc://b", {"trust": "bogus"})
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as api:
        r = api.post("/v1/sources/batch", headers={"Authorization": "Bearer k"}, json={"items": items})
    assert r.status_code == 422 and "items[1] (doc://b): unknown trust level 'bogus'" in r.text, r.text
