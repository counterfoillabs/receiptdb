"""The 0.5 milestone gate (2026-10-02): a bound key (fixed principals, no signed-in user) against the memory
operations added in 0.5. M2-16 constrains every read and the inputs of every derive; the question is whether a
lifecycle write that reads nothing first (delete_all retracts by user id) can reach memories the key can't read.
RECEIPTDB_HUNT=1 to run."""

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, NotFoundError
from receiptdb.ledger import Access, AccessDenied
from receiptdb.memory import ReceiptMemory

SCHEMA = "receipt_hunt_gate_access"
L = {"trust": "verified", "license": "internal"}


class NoModel:
    name = "none"


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.access = None
    led.close()


def anns_memory(led):
    src = led.put_source("ann: tea", "chat://ann", {**L, "readers": ["user:ann"], "subjects": ["user:ann"]})
    return led.derive("memory", "Ann likes tea", [src], "memory:x@1", meta={"user_id": "ann"}, labels={"readers": ["user:ann"]})


def test_a_bound_key_cannot_delete_a_users_memories_it_cannot_read(led):
    mid = anns_memory(led)
    mem = ReceiptMemory(led, HashEmbedder(), NoModel())
    led.access = Access(principals=("group:eng",))             # a bound service key, write scope, no user
    with pytest.raises((NotFoundError, AccessDenied)):
        mem.delete_many([mid])                                  # by ID: `own` reads first, so this is refused
    try:
        changed = mem.delete_all("ann")                         # by user: no read first
    except (NotFoundError, AccessDenied):
        changed = 0
    led.access = None
    assert changed == 0 and led.get(mid)["status"] == "active", "delete_all retracted memories the key can't read"


def test_a_bound_key_cannot_update_or_forget_what_it_cannot_read(led):
    mid = anns_memory(led)
    mem = ReceiptMemory(led, HashEmbedder(), NoModel())
    led.access = Access(principals=("group:eng",))
    with pytest.raises((NotFoundError, AccessDenied)):
        mem.update(mid, "Ann likes coffee")
    with pytest.raises(AccessDenied):
        mem.forget("ann")                                       # a service key needs admin
    led.access = Access(principals=("group:eng",), admin=True)  # bound and admin: acts for anyone, but reads as eng
    assert [m["id"] for m in mem.get_all("ann")] == []          # can't read Ann's memory...
    cert = mem.forget("ann")                                    # ...yet may forget her (admin): by design? recorded
    led.access = None
    assert [rid for rid, _ in cert.records]
