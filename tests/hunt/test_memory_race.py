"""Area 3: memory supersession under concurrency. `ReceiptMemory.update` (memory.py:143-156) checks the
memory is active, derives a successor, then supersedes the old one, with no lock across the steps.
Two concurrent edits of one memory both succeed, leaving two active successors: the user's memory
forks, and both versions are served."""

import threading

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger
from receiptdb.memory import ReceiptMemory

SCHEMA = "receipt_test_hunt_memory"


class NoModel:
    name = "none"


@pytest.fixture
def mem_id():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    src = led.put_source("dana: I live in Oslo", "chat://dana/1",
                         {"trust": "verified", "license": "internal", "readers": ["user:dana"], "subjects": ["user:dana"]})
    mid = led.derive("memory", "Dana lives in Oslo", [src], "memory:x@1", meta={"user_id": "dana", "event": "ADD"},
                     labels={"ai_generated": True, "readers": ["user:dana"]})
    led.close()
    return mid


def test_two_concurrent_edits_of_a_memory_leave_one_active_version(mem_id):
    """H-013. Edit A pauses between creating its successor and superseding the old memory; edit B
    runs completely in that gap."""
    a_created, b_done = threading.Event(), threading.Event()
    led_a, led_b = Ledger.connect(schema=SCHEMA), Ledger.connect(schema=SCHEMA)
    mem_a, mem_b = ReceiptMemory(led_a, HashEmbedder(), NoModel()), ReceiptMemory(led_b, HashEmbedder(), NoModel())
    real = led_a.supersede_ids

    def paused(*args, **kwargs):
        a_created.set()
        b_done.wait(10)
        return real(*args, **kwargs)
    led_a.supersede_ids = paused
    errors = []

    def edit_b():
        a_created.wait(10)
        try:
            mem_b.update(mem_id, "Dana lives in Bergen")
        except Exception as e:  # noqa: BLE001 (refusing the second edit is a correct outcome)
            errors.append(e)
        b_done.set()
    t = threading.Thread(target=edit_b)
    t.start()
    mem_a.update(mem_id, "Dana lives in Trondheim")
    t.join()
    active = led_a.conn.execute("SELECT payload FROM records WHERE kind = 'memory' AND status = 'active'").fetchall()
    led_a.close()
    led_b.close()
    assert len(active) == 1, f"active memories after two concurrent edits: {[r['payload'] for r in active]}"
