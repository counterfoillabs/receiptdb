"""Area 2: concurrent new versions of one source. `put_source` + `supersede(uri, new)` is how ingestion
(`receiptdb/ingest.py:181`) and connector sync (`ee/receiptdb_ee/connectors/sync.py:149`) replace a
document. supersede's seed (`ledger.py:1653`) supersedes the versions its snapshot can see; a version
committed by a concurrent writer after that snapshot survives, so both new versions stay active and
search serves both (the older one included)."""

import threading

import psycopg
import pytest

from receiptdb import Ledger

L = {"trust": "verified", "license": "internal"}
ROUNDS = 10


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_hunt_versions")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def test_two_concurrent_new_versions_leave_exactly_one_active(led):
    """H-012."""
    doubled = []
    for n in range(ROUNDS):
        uri = f"doc://policy-{n}"
        led.put_source("version 1", uri, L)
        barrier = threading.Barrier(2)

        def new_version(text):
            c = Ledger.connect(schema="receipt_test_hunt_versions")
            try:
                src = c.put_source(text, uri, L)
                barrier.wait()          # both new versions are committed before either supersedes
                c.supersede(uri, src, "a new version")
            finally:
                c.close()
        ts = [threading.Thread(target=new_version, args=(f"version 2{x} ({n})",)) for x in "ab"]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        active = led.conn.execute("SELECT count(*) AS n FROM records WHERE kind = 'source' AND uri = %s AND status = 'active'",
                                  (uri,)).fetchone()["n"]
        if active != 1:
            doubled.append((uri, active))
    assert not doubled, f"{len(doubled)} of {ROUNDS} documents ended with several (or no) active versions: {doubled[:3]}"
