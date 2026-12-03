"""The 0.7 milestone gate (2026-10-10): a relabel that waits on an erasure of the same source rewrites the tombstone.

`Ledger._relabel` locks its sources with `SELECT ... FROM records WHERE id IN (<seed>) ORDER BY id FOR UPDATE`, the
seed a subquery (`kind = 'source' AND status <> 'erased' AND uri = ...`, or `starts_with(uri, ...)` for a prefix).
When the row is locked by an erasure in flight, Postgres waits, then re-evaluates the outer qualification on the row
as the erasure left it: `id IN (<seed>)` still holds, because the subquery was evaluated once, on the snapshot taken
before the erasure committed, and the erased ID is in it. The tombstone is returned, with the erasure's columns
(`own_labels` {}, the URI a hash), and the relabel writes it: its own labels become the relabel's, its effective
labels follow (readers in `acl` where the erasure wrote `receiptdb:erased`, the data subject in `subjects` in
plaintext where the erasure wrote a hash), and the `relabel` event names the URI it was asked about. The 0.5 gate's
G-1 closed the same leftover for a *later* relabel; this is the concurrent one.

Found by `test_gate4_pairs.py` (five pairs of an erasure with a batch write carrying stricter labels, M4-08, which
takes the same path: a repeated write's `_relabel(tighten_each=True)`); the plain `relabel` and the prefix relabel
(M4-14) have the same window, held open here by slowing the erasure's commit as `test_gate3_races.py` does.
`_redetect` (a promotion, a dismissal, the stored-source scan) names its IDs directly in the locking statement, so
the row's status is re-checked and it is safe. RECEIPTDB_HUNT=1 to run; the tests fail until the relabel checks the
locked rows again."""

import threading
import time

import psycopg
import pytest

from receiptdb import Ledger
from receiptdb.ledger import ErasedSourceError, Hasher, NotFoundError

SCHEMA = "receipt_hunt_gate4_conc_races"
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


def tombstone(led, rid):
    return led.conn.execute("SELECT status, own_labels, acl, subjects, uri, detected FROM records WHERE id = %s",
                            (rid,)).fetchone()


def erase_slowly(schema, delay, **what):
    """An erasure whose commit is held back `delay` seconds after its rows are locked and rewritten."""
    e = Ledger.connect(schema=schema)
    real = e._erase_log

    def slow_log(*a, **k):
        time.sleep(delay)
        return real(*a, **k)
    e._erase_log = slow_log
    try:
        return e.erase(reason="request", **what)
    finally:
        e.close()


def race(schema, erase_kwargs, write):
    """The erasure first (it holds the rows within milliseconds), the write 0.2 s later, waiting on its locks."""
    out = {}

    def erase():
        try:
            out["erase"] = erase_slowly(schema, 0.6, **erase_kwargs)
        except Exception as e:  # noqa: BLE001
            out["erase"] = e

    def writer():
        time.sleep(0.2)
        w = Ledger.connect(schema=schema)
        try:
            out["write"] = write(w)
        except Exception as e:  # noqa: BLE001
            out["write"] = e
        finally:
            w.close()

    ts = [threading.Thread(target=erase), threading.Thread(target=writer)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(30)
    return out


def check_tombstone(led, rid, out, allowed=(ErasedSourceError, NotFoundError)):
    assert out["erase"].committed and out["erase"].records, out["erase"]
    row = tombstone(led, rid)
    assert row["status"] == "erased"
    # The write was refused as erased (or found nothing), or it did nothing to the tombstone.
    assert isinstance(out["write"], allowed) or (
        row["own_labels"] == {} and row["acl"] == [["receiptdb:erased"]] and all(Hasher.is_hashed(s) for s in row["subjects"])
    ), (type(out["write"]).__name__, str(out["write"])[:120], dict(row))


def test_a_relabel_waiting_on_an_erasure_rewrites_the_tombstone(led):
    a = led.put_source("Dana's HR note", "hr://dana", {**L, "subjects": [DANA]})
    led.derive("chunk", "Dana's HR note text", [a], "split@1")
    out = race(SCHEMA, {"subject": DANA},
               lambda w: w.relabel("hr://dana", {"readers": ["group:hr"]}, "restricted"))
    check_tombstone(led, a, out)


def test_a_prefix_relabel_waiting_on_an_erasure_rewrites_the_tombstone(led):
    a = led.put_source("Dana's HR note", "hr://dana", {**L, "subjects": [DANA]})
    led.put_source("the HR handbook", "hr://handbook", L)
    out = race(SCHEMA, {"uri": "hr://dana"},
               lambda w: w.relabel(None, {"readers": ["group:hr"]}, "restricted", prefix="hr://"))
    # The handbook is relabelled either way; the tombstone must not be.
    assert out["write"] is None or not isinstance(out["write"], Exception), out["write"]
    row = tombstone(led, a)
    assert row["own_labels"] == {} and row["acl"] == [["receiptdb:erased"]] and all(Hasher.is_hashed(s) for s in row["subjects"]), dict(row)


def test_a_batch_repeated_write_with_stricter_labels_waiting_on_an_erasure_rewrites_the_tombstone(led):
    a = led.put_source("Dana's HR note", "hr://dana", {**L, "subjects": [DANA]})

    def batch(w):
        (res,) = w.put_sources([{"uri": "hr://dana", "text": "Dana's HR note",
                                 "labels": {**L, "subjects": [DANA], "readers": ["group:hr"]}}])
        if isinstance(res, Exception):
            raise res
        return res
    out = race(SCHEMA, {"subject": DANA}, batch)
    check_tombstone(led, a, out)


def test_the_rewritten_tombstone_is_held_for_good(led):
    """What the batch case leaves behind: the write reports success, `holds_subject` says the person is held (a DSR
    request after the certificate is not answered "nothing held"), and a second erasure finds nothing to erase, so
    no later operation brings the tombstone back to hashes."""
    a = led.put_source("Dana's HR note", "hr://dana", {**L, "subjects": [DANA]})

    def batch(w):
        (res,) = w.put_sources([{"uri": "hr://dana", "text": "Dana's HR note",
                                 "labels": {**L, "subjects": [DANA], "readers": ["group:hr"]}}])
        return res
    out = race(SCHEMA, {"subject": DANA}, batch)
    assert out["erase"].committed
    again = led.erase(subject=DANA, reason="again")
    row = tombstone(led, a)
    assert isinstance(out["write"], ErasedSourceError) or (
        not led.holds_subject(DANA) and all(Hasher.is_hashed(s) for s in row["subjects"])
    ), (out["write"], led.holds_subject(DANA), again.records, dict(row))
