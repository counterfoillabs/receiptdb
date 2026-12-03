"""0.3.1's memory migration on data written by the real 0.3.0 release (issue hunt H-020): a memory 0.3.0
stored (as its memory API did: a conversation source with no readers, a memory derived from it) must be
readable only by its user after the upgrade. The general upgrade checks for 0.3.0 run in
tests/test_upgrade_from_release.py (RELEASES)."""

import json
import os
import subprocess
import sys

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy
from tests.helpers import DSN
from tests import isolation
from tests import test_upgrade_from_release as core
from tests.releases import release_tree, unavailable

RELEASE = "0.3.0"
WRITE_MEMORY = r"""
import json, sys
from receiptdb import HashEmbedder, Ledger, __version__
assert __version__ == "0.3.0", __version__
led = Ledger.connect(schema=sys.argv[1])
emb = HashEmbedder()
src = led.put_source("dana: my salary is 91k", "conversation://run-1",
                     {"trust": "medium", "license": "internal", "subjects": ["user:dana"]})
mid = led.derive("memory", "Dana's salary is 91k", [src], "memory:x@1", labels={"ai_generated": True},
                 meta={"user_id": "dana", "event": "ADD"})
led.embed(mid, emb)
print(json.dumps({"memory": mid}))
"""


def write_with_030(tmp_path, scripts):
    try:
        Ledger.connect(schema=core.SCHEMA).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    if release_tree(RELEASE, tmp_path) is None:
        pytest.skip(unavailable(RELEASE))
    env = {**os.environ, "PYTHONPATH": str(tmp_path), "RECEIPTDB_DSN": DSN}
    out = {}
    for script, args in scripts:
        run = subprocess.run([sys.executable, "-c", script, isolation.scoped(core.SCHEMA), *args], env=env,
                             capture_output=True, text=True, cwd=tmp_path)
        assert run.returncode == 0, run.stderr
        out.update(json.loads(run.stdout))
    return out


@pytest.fixture
def old_memory(tmp_path):
    return write_with_030(tmp_path, [(core.WRITE_WITH_RELEASE, ["0.3.0"]), (WRITE_MEMORY, [])])



def test_memories_written_by_030_become_private(old_memory):
    """H-020: the 0.3.1 memory migration on real 0.3.0 data."""
    led = Ledger.connect(schema=core.SCHEMA)
    try:
        led.init_schema()
        emb = HashEmbedder()
        anyone = [h.payload for h in led.search("salary 91k", emb, Policy(principals=("user:erin",)), k=5)]
        dana = [h.payload for h in led.search("salary 91k", emb, Policy(principals=("user:dana",)), k=5)]
        assert "Dana's salary is 91k" not in anyone, "another user can still read a memory 0.3.0 stored"
        assert "Dana's salary is 91k" in dana, "the memory's own user lost it"
    finally:
        led.close()
