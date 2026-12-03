"""The rolling-upgrade window, per release pair (roadmap M3-28): what the older release's code does against the newer
release's schema while both run, one test per statement in the upgrade notes ("The rolling-upgrade window"; the 0.4 -> 0.5 pair's are in
internal/upgrading-history.md since M6-25).

An older release refuses to *start* against a newer schema, but replicas already running when the first new one
migrates the database keep serving until they are replaced. Both sides run as the releases' own code
(tests/releases.py) in subprocesses: the newer release builds the schema and the data, the older one acts against it,
then the newer one runs the catch-up steps the section names. Each test reads its part of what they recorded.
The 0.5 -> 0.6 pair is added at the 0.6 milestone gate (internal/releasing.md, step 4).
"""

import json
import os
import re
import subprocess
import sys
from pathlib import Path

import psycopg
import pytest

from receiptdb import Ledger
from tests.helpers import DSN
from tests import isolation
from tests.releases import ROOT, release_tree, unavailable

SCHEMA = "receipt_test_rolling_upgrade"
UPGRADING = ROOT / "internal" / "upgrading-history.md"  # the 0.4 -> 0.5 window: in docs/ops/upgrading.md until M6-25

# 0.5.0 builds the ledger: for each statement its own records (and holds), so the statements don't touch each other.
SETUP_05 = r"""
import json, sys
from receiptdb import HashEmbedder, Ledger, __version__
assert __version__ == "0.5.0", __version__
led = Ledger.connect(schema=sys.argv[1])
led.init_schema(reset=True)
L = {"trust": "verified", "license": "internal"}
emb = HashEmbedder()
o = {}
for who in ("dana", "hana"):  # held through an erasure: the hold is released by 0.4, then (hana) erased by 0.4
    o[who] = led.put_source(f"{who}'s contract", f"hr://{who}/contract", {**L, "subjects": [f"person:{who}"]})
    o[who + "_chunk"] = led.derive("chunk", f"{who}'s contract terms", [o[who]], "split@1")
    o[who + "_emb"] = led.embed(o[who + "_chunk"], emb)
    o[who + "_hold"] = led.place_hold(f"Doe v. Acme ({who})", uri=f"hr://{who}/contract", reason="litigation")["id"]
    led.erase(subject=f"person:{who}", reason="request")
    assert {led.get(o[who + k], exact=True)["status"] for k in ("", "_chunk", "_emb")} == {"held"}
o["policy"] = led.put_source("The travel policy", "wiki://travel", L)
o["policy_chunk"] = led.derive("chunk", "The travel policy text", [o["policy"]], "split@1")
led.embed(o["policy_chunk"], emb)
# A feed consumer's cursor before the window opens: the last event it read.
o["cursor"] = led.events(ops=None, limit=1000)[-1]["id"]
print(json.dumps(o))
"""

# 0.4.0's code, still running after the migration.
ACT_04 = r"""
import json, sys, time
from receiptdb import HashEmbedder, Ledger, __version__
assert __version__ == "0.4.0", __version__
o = json.loads(sys.argv[2])
led = Ledger.connect(schema=sys.argv[1])
L = {"trust": "verified", "license": "internal"}
emb = HashEmbedder()
r = {}

def attempt(f):
    try:
        f()
        return "ok"
    except Exception as e:
        return type(e).__name__

def statuses(*ids):
    return [led.get(i, exact=True)["status"] for i in ids]

# The feed first, so nothing else is between the cursor and these two events. Two writers: the one whose transaction
# started writing first logs its event last (a higher event ID, a lower transaction ID).
other = Ledger.connect(schema=sys.argv[1])
with other.conn.transaction():
    other.conn.execute("SELECT pg_current_xact_id()")
    r["feed_first_id"] = led.put_source("Feed: committed first", "wiki://feed/1", L)
    r["feed_second_id"] = other.put_source("Feed: started first", "wiki://feed/2", L)
other.close()
ev = {e["record_id"]: e["id"] for e in led.conn.execute(
    "SELECT id, record_id FROM events WHERE op = 'put_source' AND record_id = ANY(%s)",
    ([r["feed_first_id"], r["feed_second_id"]],))}
r["feed_first"], r["feed_second"] = ev[r["feed_first_id"]], ev[r["feed_second_id"]]
deadline = time.time() + 10
while not (page := led.events(after=o["cursor"], ops=None, limit=1)) and time.time() < deadline:
    time.sleep(0.05)  # the 0.4 feed waits for every older transaction in the cluster to end
r["feed_04_page"] = [e["id"] for e in page]

# Reads and writes.
r["source"] = led.put_source("A memo from a 0.4 replica", "wiki://memo-04", L)
r["chunk"] = led.derive("chunk", "The memo from a 0.4 replica", [r["source"]], "split@1")
r["embedding"] = led.embed(r["chunk"], emb)
r["search_04"] = [h.record_id for h in led.search("memo", emb, k=10)]
# The search index 0.5 dropped (migration 0007), built by a 0.4 replica (RECEIPTDB_AUTO_INDEX=on does this at 5,000 vectors).
r["index_04"] = led.create_ann_index(emb.model)["state"]

# A held record.
r["embed_held"] = attempt(lambda: led.embed(o["dana_chunk"], emb))
r["restore_held"] = attempt(lambda: led.derive("chunk", "dana's contract terms", [o["dana"]], "split@1", restore=True))
r["search_held"] = [h.record_id for h in led.search("dana's contract terms", emb, k=10)]
r["retract_held"] = [i for i, _ in led.retract("hr://dana/contract", "withdrawn").records]
r["held_after_retract"] = statuses(o["dana"], o["dana_chunk"], o["dana_emb"])

# Releasing a hold.
led.release_hold(o["dana_hold"], "settled")
r["held_after_release"] = statuses(o["dana"], o["dana_chunk"], o["dana_emb"])

# An erasure under a hold.
r["eve"] = led.put_source("Eve's file", "hr://eve", {**L, "subjects": ["person:eve"]})
r["eve_hold"] = led.place_hold("Roe v. Acme", uri="hr://eve", reason="litigation")["id"]
r["eve_cert"] = led.erase(subject="person:eve", reason="request").to_dict()
r["eve_after_erase"] = statuses(r["eve"])

# An erasure of records 0.5 held, once 0.4 has released their hold.
led.release_hold(o["hana_hold"], "settled")
r["hana_cert"] = led.erase(subject="person:hana", reason="request").to_dict()
r["hana_after_erase"] = statuses(o["hana"], o["hana_chunk"], o["hana_emb"])

# An answer.
r["answer"] = led.record_answer("Where is the memo?", "In the wiki.", [r["chunk"]], "agent@1", asked_by="user:ivy")
r["answer_subjects_04"] = led.get(r["answer"])["subjects"]
led.close()
print(json.dumps(r))
"""

# 0.5.0 again, once the last 0.4 replica has stopped: what it sees, then the catch-up steps.
CATCH_UP_05 = r"""
import json, sys
from receiptdb import HashEmbedder, Ledger, __version__
from receiptdb.verify import verify_erasure
assert __version__ == "0.5.0", __version__
o, r = json.loads(sys.argv[2]), json.loads(sys.argv[3])
led = Ledger.connect(schema=sys.argv[1])
emb = HashEmbedder()
c = {}

def statuses(*ids):
    return [led.get(i, exact=True)["status"] for i in ids]

def held_erasures(*ids):
    return [x["subject"] for x in led.conn.execute(
        "SELECT subject FROM held_erasures WHERE record_id = ANY(%s) ORDER BY record_id", (list(ids),))]

c["feed_05_after_04_page"] = [e["id"] for e in led.events(after=r["feed_04_page"][-1], ops=None, limit=1000)]
c["feed_05_from_cursor"] = [e["id"] for e in led.events(after=o["cursor"], ops=None, limit=1000)]
c["search_05"] = [h.record_id for h in led.search("memo", emb, k=10)]

# The index the 0.4 replica built: what 0.5 reports, what `receipt index build` does with and without --rebuild.
def indexdef():
    row = led.conn.execute("SELECT indexdef FROM pg_indexes WHERE schemaname = current_schema() AND tablename = 'vectors' "
                           "AND indexname LIKE 'ann%'").fetchone()
    return row["indexdef"] if row else None
c["index_05_state"] = led.ann_index_state(emb.model)["state"]
c["index_05_def"] = indexdef()
c["index_05_build_replaced"] = led.create_ann_index(emb.model)["replaced"]
c["index_05_def_after_build"] = indexdef()
c["index_05_rebuild_replaced"] = led.create_ann_index(emb.model, rebuild=True)["replaced"]
c["index_05_def_after_rebuild"] = indexdef()

# The held records whose hold 0.4 released: still held until their erasure runs again.
c["dana_before"] = statuses(o["dana"], o["dana_chunk"], o["dana_emb"])
led.erase(subject="person:dana", reason="request")
c["dana_after"] = statuses(o["dana"], o["dana_chunk"], o["dana_emb"])
c["dana_held_erasures"] = held_erasures(o["dana"], o["dana_chunk"], o["dana_emb"])

# The erasure 0.4 ran under a hold: run again, it holds; released, it completes.
led.erase(subject="person:eve", reason="request")
c["eve_rerun"] = statuses(r["eve"])
led.release_hold(r["eve_hold"], "settled")
c["eve_released"] = statuses(r["eve"])

# The records 0.4 erased while 0.5 held them: erased, but their held erasures stay, naming the subject; 0.5's checker
# takes those rows for what a hold keeps, and running the erasure again doesn't remove them.
c["hana_held_erasures"] = held_erasures(o["hana"], o["hana_chunk"], o["hana_emb"])
c["hana_check"] = verify_erasure(led.conn, r["hana_cert"], led.hasher, subjects=["person:hana"],
                                 uris=["hr://hana/contract"]).to_dict()
led.erase(subject="person:hana", reason="request")
c["hana_held_erasures_rerun"] = held_erasures(o["hana"], o["hana_chunk"], o["hana_emb"])
led.conn.execute(sys.argv[4])  # the clean-up docs/ops/upgrading.md gives
c["hana_held_erasures_cleaned"] = held_erasures(o["hana"], o["hana_chunk"], o["hana_emb"])
c["hana_check_cleaned"] = verify_erasure(led.conn, r["hana_cert"], led.hasher, subjects=["person:hana"],
                                         uris=["hr://hana/contract"]).to_dict()

# The answer 0.4 recorded: the asker becomes its subject with claim-askers.
c["claim_askers"] = led.claim_askers()["answers"]
c["answer_subjects_05"] = led.get(r["answer"])["subjects"]
led.close()
print(json.dumps(c))
"""


def documented_sql(section: str) -> str:
    """The SQL block of the named window section in docs/ops/upgrading.md (one definition: the test runs what the docs say)."""
    text = UPGRADING.read_text()
    start = text.index(section)
    m = re.compile(r"```sql\n(.*?)```", re.S).search(text, start)
    assert m, f"no SQL block after {section!r} in {UPGRADING}"
    return m.group(1).strip()


def run(tree: Path, code: str, *args: str) -> dict:
    env = {**os.environ, "PYTHONPATH": str(tree), "RECEIPTDB_DSN": DSN}
    out = subprocess.run([sys.executable, "-c", code, isolation.scoped(SCHEMA), *args], env=env, cwd=tree,
                         capture_output=True, text=True)
    assert out.returncode == 0, out.stderr[-3000:]
    return json.loads(out.stdout)


@pytest.fixture(scope="module")
def window_04_05(tmp_path_factory):
    try:
        Ledger.connect(schema=SCHEMA).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    trees = {}
    if not UPGRADING.exists():
        pytest.skip("the 0.4 -> 0.5 window's notes are internal (internal/upgrading-history.md), not in this tree")
    for v in ("0.4.0", "0.5.0"):
        trees[v] = release_tree(v, tmp_path_factory.mktemp(f"release-{v}"))
        if trees[v] is None:
            pytest.skip(unavailable(v))
    o = run(trees["0.5.0"], SETUP_05)
    r = run(trees["0.4.0"], ACT_04, json.dumps(o))
    c = run(trees["0.5.0"], CATCH_UP_05, json.dumps(o), json.dumps(r),
            documented_sql("### 0.4 replicas against the 0.5 schema"))
    return o, r, c


def test_0_4_reads_and_writes_against_the_0_5_schema(window_04_05):
    o, r, c = window_04_05
    assert r["chunk"] in r["search_04"] and o["policy_chunk"] in r["search_04"]
    assert r["chunk"] in c["search_05"]  # its vectors are stored as 0.5 stores them (halfvec) and searched there


def test_a_held_record_stays_out_of_0_4s_reach(window_04_05):
    o, r, _ = window_04_05
    assert r["embed_held"] == r["restore_held"] == "TaintedInputError"
    assert not {o["dana"], o["dana_chunk"], o["dana_emb"]} & set(r["search_held"])
    assert r["retract_held"] == [] and r["held_after_retract"] == ["held"] * 3


def test_a_hold_0_4_releases_completes_no_erasure_until_it_runs_again(window_04_05):
    _, r, c = window_04_05
    assert r["held_after_release"] == c["dana_before"] == ["held"] * 3
    assert c["dana_after"] == ["erased"] * 3 and c["dana_held_erasures"] == []


def test_an_erasure_0_4_runs_under_a_hold_leaves_the_records_active_until_it_runs_again(window_04_05):
    _, r, c = window_04_05
    assert [h["id"] for h in r["eve_cert"]["held"]] == [r["eve"]] and r["eve_after_erase"] == ["active"]
    assert c["eve_rerun"] == ["held"] and c["eve_released"] == ["erased"]


def test_records_0_4_erases_while_0_5_held_them_leave_the_subject_in_held_erasures(window_04_05):
    o, r, c = window_04_05
    assert r["hana_after_erase"] == ["erased"] * 3
    assert c["hana_held_erasures"] == ["person:hana"] * 3 == c["hana_held_erasures_rerun"]
    assert c["hana_check"]["ok"] and c["hana_check"]["kept"] == ["held_erasures: 3 row(s) a legal hold keeps"]  # 0.5's verify, in the window
    assert c["hana_held_erasures_cleaned"] == []
    assert c["hana_check_cleaned"]["ok"] and c["hana_check_cleaned"]["kept"] == []


def test_an_answer_0_4_records_has_no_asker_subject_until_claim_askers(window_04_05):
    _, r, c = window_04_05
    assert r["answer_subjects_04"] == []
    assert c["claim_askers"] >= 1 and c["answer_subjects_05"] != []


def test_a_feed_cursor_moving_from_0_4_to_0_5_can_skip_an_event(window_04_05):
    o, r, c = window_04_05
    # 0.4 serves by transaction: the event of the transaction that started writing first comes first.
    assert r["feed_04_page"] == [r["feed_second"]] and r["feed_first"] < r["feed_second"]
    # 0.5 numbers the events 0.4 wrote by ID, so a cursor at that event is already past the other: skipped.
    assert r["feed_first"] not in c["feed_05_after_04_page"]
    # Re-reading from the cursor noted before the window sees both.
    assert {r["feed_first"], r["feed_second"]} <= set(c["feed_05_from_cursor"])


def test_an_index_a_0_4_replica_builds_is_of_its_own_shape_and_0_5_reports_it_ready(window_04_05):
    _, r, c = window_04_05
    assert r["index_04"] == "ready" and c["index_05_state"] == "ready"
    assert "vector_cosine_ops" in c["index_05_def"] and "halfvec" not in c["index_05_def"]  # 0.4's shape: 0.5's search can't use it
    assert c["index_05_build_replaced"] is False and c["index_05_def_after_build"] == c["index_05_def"]  # `receipt index build` leaves it
    assert c["index_05_rebuild_replaced"] is True  # `--rebuild` replaces it with 0.5's own
    assert "halfvec_cosine_ops" in c["index_05_def_after_rebuild"] and "NOT retired" in c["index_05_def_after_rebuild"]
