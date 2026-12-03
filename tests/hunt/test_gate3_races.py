"""The 0.6 milestone gate (2026-10-05), finding AV-1: a write about a data subject that checks the ledger before an
erasure of them commits, and commits after it, stays active. `put_source` decides "not erased" by plain SELECTs (the
content, the URI, the row), takes no lock an erasure in flight holds, and inserts a new row the erasure's seed never
saw; the erasure, which holds the old versions FOR UPDATE, commits with a certificate that lists everything about the
person, and the new version is active at the erased URI afterwards. Sequentially the same write is refused
(`ErasedSourceError`, "was erased; delete it at the source").

Two reproductions. The LangGraph store's put (M3-12) does it on its own, every time: its write runs in one
transaction, and its `supersede` of the earlier value waits on the erasure's lock, so the put always commits after
the erasure (the docs promise "an erasure closes the key: nothing can be written there again"). The core path's
window is a few milliseconds wide; it is held open here by delaying the insert, which stands for a slow network or a
scanner run between the check and the write. RECEIPTDB_HUNT=1 to run; both fail until AV-1 is fixed."""

import threading
import time

import psycopg
import pytest

from receiptdb import Ledger
from receiptdb.ledger import ErasedSourceError

SCHEMA = "receipt_hunt_gate3_races"
L = {"trust": "verified", "license": "internal"}
DANA = "person:dana@example.com"


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def left_about(led):
    return led.conn.execute("SELECT id, uri, status FROM records WHERE %s = ANY(subjects) AND status <> 'erased'",
                            (DANA,)).fetchall()


def test_a_new_version_written_during_an_erasure_stays_active_at_the_erased_uri(led):
    led.put_source("Dana's HR note", "hr://dana", {**L, "subjects": [DANA]})
    out = {}

    def write():
        w = Ledger.connect(schema=SCHEMA)
        real = w._insert

        def slow_insert(*a, **k):  # the checks ran; the erasure commits before the row is written
            time.sleep(0.4)
            return real(*a, **k)
        w._insert = slow_insert
        try:
            out["write"] = w.put_source("Dana's HR note, v2", "hr://dana", {**L, "subjects": [DANA]})
        except Exception as e:  # noqa: BLE001
            out["write"] = e
        finally:
            w.close()

    def erase():
        time.sleep(0.15)
        e = Ledger.connect(schema=SCHEMA)
        try:
            out["erase"] = e.erase(subject=DANA, reason="request")
        finally:
            e.close()

    ts = [threading.Thread(target=write), threading.Thread(target=erase)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(30)
    assert out["erase"].committed and out["erase"].records
    # Either the write was refused as erased, or the erasure reached it: nothing about Dana may be active.
    assert isinstance(out["write"], ErasedSourceError) or not left_about(led), \
        (type(out["write"]).__name__, [(r["uri"], r["status"]) for r in left_about(led)])


def test_a_store_put_during_an_erasure_reopens_the_erased_key(led):
    pytest.importorskip("langgraph.store.base")
    from receiptdb.integrations.langgraph import ReceiptStore
    labels = lambda ns, key, value: {**L, "readers": [f"user:{ns[1]}"], "subjects": [f"user:{ns[1]}", DANA]}  # noqa: E731
    ReceiptStore(led, labels=labels).put(("memories", "dana"), "diet", {"text": "Dana is vegetarian"})
    out = {}
    barrier = threading.Barrier(2)

    def run(name, fn):
        w = Ledger.connect(schema=SCHEMA)
        try:
            barrier.wait()
            out[name] = fn(w)
        except Exception as e:  # noqa: BLE001
            out[name] = e
        finally:
            w.close()

    ts = [threading.Thread(target=run, args=("erase", lambda w: w.erase(subject=DANA, reason="request"))),
          threading.Thread(target=run, args=("put", lambda w: ReceiptStore(w, labels=labels).put(("memories", "dana"), "diet", {"text": "Dana is vegan now"})))]
    for t in ts:
        t.start()
    for t in ts:
        t.join(30)
    assert out["erase"].committed
    store = ReceiptStore(led, labels=labels)
    item = store.get(("memories", "dana"), "diet")
    assert isinstance(out["put"], ErasedSourceError) or (item is None and not left_about(led)), \
        (type(out["put"]).__name__, item and item.value, [(r["uri"], r["status"]) for r in left_about(led)])
