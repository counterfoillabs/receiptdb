"""Deriving a record that already exists but is inactive: never a silent no-op."""

import psycopg
import pytest

from receiptdb import ErasedSourceError, HashEmbedder, InactiveRecordError, Ledger, Policy
from tests.helpers import settle

SCHEMA = "receipt_test_inactive"
LABELS = {"trust": "verified", "license": "internal"}
A, B = HashEmbedder("hash@a"), HashEmbedder("hash@b", bigrams=True)


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def test_re_deriving_a_deleted_record_raises_unless_restoring(led):
    src = led.put_source_ref("wiki://page", LABELS)
    chunk = led.derive("chunk", "the vpn guide", [src], "split@1")
    led.embed(chunk, A)
    led.retract_ids([chunk], "deleted")
    with pytest.raises(InactiveRecordError, match="retracted"):
        led.derive("chunk", "the vpn guide", [src], "split@1")
    with pytest.raises(InactiveRecordError):
        led.derive_many([{"kind": "chunk", "payload": "the vpn guide", "inputs": [src], "transform": "split@1"}])
    assert led.derive("chunk", "the vpn guide", [src], "split@1", restore=True) == chunk
    assert led.get(chunk)["status"] == "active"
    led.embed(chunk, A)  # its embedding comes back with it
    assert [h.payload for h in led.search("vpn guide", A, Policy())] == ["the vpn guide"]
    settle(led)
    assert led.events()[-1]["op"] == "restore"


def test_restoring_in_a_batch(led):
    src = led.put_source_ref("wiki://page", LABELS)
    [chunk] = led.derive_many([{"kind": "chunk", "payload": "text", "inputs": [src], "transform": "split@1"}])
    led.retract_ids([chunk], "deleted")
    assert led.derive_many([{"kind": "chunk", "payload": "text", "inputs": [src], "transform": "split@1"}],
                           restore=True) == [chunk]
    assert led.get(chunk)["status"] == "active"


def test_erased_records_are_never_restored(led):
    src = led.put_source("Support log", "doc://log", LABELS)
    chunk = led.derive("chunk", "Rae's laptop", [src], "split@1", labels={"subjects": ["person:rae"]})
    led.erase(subject="person:rae", reason="GDPR")
    assert led.get(src)["status"] == "active"
    with pytest.raises(ErasedSourceError):
        led.derive("chunk", "Rae's laptop", [src], "split@1", labels={"subjects": ["person:rae"]}, restore=True)
    assert led.get(chunk)["status"] == "erased"


def test_a_model_cutover_can_go_back(led):
    src = led.put_source_ref("wiki://page", LABELS)
    chunk = led.derive("chunk", "the vpn guide", [src], "split@1")
    led.embed(chunk, A)
    led.backfill(B)
    led.cutover(B)
    assert led.backfill(A) == 1  # the stale model-A embedding is brought back, not silently reused
    led.cutover(A)
    assert led.active_model() == A.model
    assert [h.payload for h in led.search("vpn guide", A, Policy())] == ["the vpn guide"]
