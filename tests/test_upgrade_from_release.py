"""Upgrade from real releases: data written by each release's code keeps working under this version.

The release's `receiptdb` package is extracted from git history, or from the pinned archive the release
pipeline ships (tests/releases.py), and run in a subprocess, so this tests the actual old code and schema,
not a reconstruction. Skipped only when neither is available.
"""

import json
import os
import subprocess
import sys

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy, RetractedSourceError, migrate
from tests.helpers import DSN
from tests import isolation
from tests.helpers import settle
from tests.releases import RELEASES, ROOT, release_tree, unavailable  # noqa: F401 (ROOT: used by other tests)

SCHEMA = "receipt_test_upgrade"

WRITE_WITH_RELEASE = r"""
import json, sys
from receiptdb import HashEmbedder, Ledger, __version__
assert __version__ == sys.argv[2], __version__
led = Ledger.connect(schema=sys.argv[1])
led.init_schema(reset=True)
L = {"trust": "verified", "license": "internal"}
emb = HashEmbedder()
out = {}
out["policy"] = led.put_source("Expenses up to $300 need no approval.", "wiki://expenses", L)
out["hr"] = led.put_source("Salary bands for 2027.", "hr://bands", {**L, "readers": ["group:hr"]})
out["gone"] = led.put_source("An old memo.", "wiki://memo", L)
out["rae"] = led.put_source("Rae's laptop ticket.", "tickets://rae", {**L, "subjects": ["person:rae"]})
out["chunk"] = led.derive("chunk", "Expenses up to $300", [out["policy"]], "split@1")
out["hr_chunk"] = led.derive("chunk", "Salary bands", [out["hr"]], "split@1")
out["memo_chunk"] = led.derive("chunk", "old memo", [out["gone"]], "split@1")
for c in ("chunk", "hr_chunk", "memo_chunk"):
    led.embed(out[c], emb)
out["answer"] = led.record_answer("expense limit?", "$300", [out["chunk"]], "agent@1", asked_by="dana")
led.retract("wiki://memo", "withdrawn")
out["last_event"] = led.conn.execute("SELECT max(id) AS m FROM events").fetchone()["m"]
print(json.dumps(out))
"""


@pytest.fixture(scope="module", params=sorted(RELEASES))
def release(request, tmp_path_factory):
    version = request.param
    target = release_tree(version, tmp_path_factory.mktemp(f"release-{version}"))
    if target is None:
        pytest.skip(unavailable(version))
    return version, target


@pytest.fixture
def old_data(release):
    try:
        Ledger.connect(schema=SCHEMA).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    version, path = release
    env = {**os.environ, "PYTHONPATH": str(path), "RECEIPTDB_DSN": DSN}
    run = subprocess.run([sys.executable, "-c", WRITE_WITH_RELEASE, isolation.scoped(SCHEMA), version], env=env,
                         capture_output=True, text=True, cwd=path)
    assert run.returncode == 0, run.stderr
    return json.loads(run.stdout)


def test_data_written_by_the_release_upgrades_and_keeps_working(old_data, monkeypatch):
    ids = old_data
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET", "upgrade-test-secret")  # keyed hashes (M1-15): set from now on
    led = Ledger.connect(schema=SCHEMA)
    try:
        led.init_schema()  # the upgrade: the baseline, then migration 0002 once, then the hash conversion
        assert migrate.version(led.conn) == migrate.latest_version()
        # The release wrote unkeyed hashes (the ticket about a subject is logged as its URI's digest); every
        # one is now under the secret, and nothing the release wrote is a plain digest any more.
        assert led.conn.execute("SELECT value FROM settings WHERE key = 'hash_layers'").fetchone()["value"] == "1"
        assert led.stale_hashes() == {}
        assert led.conn.execute("SELECT count(*) AS n FROM events WHERE detail::text LIKE '%sha256:%'").fetchone()["n"] == 0
        emb = HashEmbedder()
        # Reads, access and search work on old rows.
        assert led.get(ids["policy"])["payload"].startswith("Expenses")
        hits = led.search("salary bands", emb, Policy(principals=("group:hr",)), k=3)
        assert "Salary bands" in [h.payload for h in hits]
        assert "Salary bands" not in [h.payload for h in led.search("salary bands", emb, Policy(), k=3)]
        # Re-putting a source written with 0.1.1's content-only IDs finds the same record.
        assert led.put_source("Expenses up to $300 need no approval.", "wiki://expenses",
                              {"trust": "verified", "license": "internal"}) == ids["policy"]
        with pytest.raises(RetractedSourceError):
            led.put_source("An old memo.", "wiki://memo", {"trust": "verified", "license": "internal"})
        # The same text at another URI is now its own source.
        assert led.put_source("Expenses up to $300 need no approval.", "wiki://copy") != ids["policy"]
        # The change feed continues after the release's last event, in order.
        led.retract("wiki://expenses", "replaced by the 2027 policy")
        settle(led)
        new = led.events(after=ids["last_event"])
        assert [e["op"] for e in new] == ["retract"] and new[0]["detail"]["answers"] == [ids["answer"]]
        assert led.get(ids["answer"])["status"] == "retracted"
        # Erasure of a subject written by the release.
        cert = led.erase(subject="person:rae", reason="GDPR")
        assert [rid for rid, _ in cert.records] == [ids["rae"]]
        # Relabel and derive on old rows.
        led.relabel("hr://bands", {"readers": ["group:hr-leads"]}, reason="tightened")
        assert led.get(ids["hr_chunk"])["acl"] == [["group:hr-leads"]]
        led.derive("summary", "bands summary", [ids["hr_chunk"]], "sum@1")
    finally:
        led.close()
