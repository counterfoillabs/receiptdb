"""Audit export of answer receipts, and retention."""

import json
import subprocess
import sys

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger
from tests import isolation
from tests.helpers import explain

EMB = HashEmbedder()


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_audit")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def setup(led):
    old = led.put_source("policy 2024", "wiki://policy-2024", {"trust": "verified", "license": "internal"})
    kb = led.put_source("kb", "kb://monitors", {"trust": "medium", "license": "internal"})
    c1 = led.derive("chunk", "monitors up to $300", [old], "split@1")
    c2 = led.derive("chunk", "approved monitor list", [kb], "split@1")
    m = led.derive("memory", "allowance is $300", [c1], "extract:claude-opus-5@p1", labels={"ai_generated": True})
    a1 = led.record_answer("monitor budget?", "$300", [m, c2], "agent:claude-opus-5@p1", asked_by="alice")
    a2 = led.record_answer("approved models?", "see the list", [c2], "agent:claude-opus-5@p1", asked_by="bob")
    return a1, a2


def test_audit_record_has_lineage_status_and_filters(led):
    a1, a2 = setup(led)
    led.retract("wiki://policy-2024", "superseded by 2026 policy")
    (rec,) = [r for r in led.audit_answers() if r["answer_id"] == a1]
    assert (rec["question"], rec["answer"], rec["asked_by"]) == ("monitor budget?", "$300", "alice")
    assert rec["produced_by"] == "agent:claude-opus-5@p1"
    assert rec["status"] == "retracted" and rec["status_reason"] == "superseded by 2026 policy" and rec["status_changed_at"]
    assert {s["uri"]: s["status"] for s in rec["sources"]} == {"wiki://policy-2024": "retracted", "kb://monitors": "active"}
    assert "extract:claude-opus-5@p1" in rec["transforms"]
    assert [r["answer_id"] for r in led.audit_answers(source_uri="wiki://policy-2024")] == [a1]
    assert [r["answer_id"] for r in led.audit_answers(asked_by="bob")] == [a2]
    assert list(led.audit_answers(since="2999-01-01")) == []
    assert len(list(led.audit_answers(limit=1))) == 1


def test_cli_export_and_retention(led, tmp_path):
    setup(led)
    out = tmp_path / "audit.jsonl"
    subprocess.run([sys.executable, "-m", "receiptdb", "--schema", isolation.scoped("receipt_test_audit"), "audit", "--out", str(out)],
                   check=True, capture_output=True)
    lines = [json.loads(line) for line in out.read_text().splitlines()]
    assert len(lines) == 2 and all(r["sources"] for r in lines)
    assert led.apply_retention("answer", older_than_days=1).records == []  # nothing that old yet
    cert = led.apply_retention("answer", older_than_days=0, reason="retention test")
    assert dict(cert.by_kind) == {"answer": 2}
    assert all(r["status"] == "erased" and r["answer"] is None for r in led.audit_answers())


# The lineage query before bench/answers_scale.py's fix: its plan joined a scan of all of `records` on every page.
OLD_LINEAGE = """WITH RECURSIVE up(root, id, depth) AS (
                     SELECT a.id, e.parent, 1 FROM edges e JOIN unnest(%(ids)s::text[]) a(id) ON e.child = a.id
                     UNION
                     SELECT up.root, e.parent, up.depth + 1 FROM edges e JOIN up ON e.child = up.id)
                 SELECT up.root, min(up.depth) AS depth, r.id, r.kind, r.uri, r.transform, r.status, r.status_reason,
                        r.status_changed_at, r.trust, r.license, r.own_labels
                 FROM up JOIN records r ON r.id = up.id
                 GROUP BY up.root, r.id ORDER BY up.root, 2, r.kind"""


def lineage_graph(led):
    """Answers over a diamond (a source reached at two depths), a chain four deep, an answer built on an answer, and
    shared passages: each ancestor must appear once per answer, at its least depth."""
    labels = {"trust": "verified", "license": "internal"}
    s1, s2 = led.put_source("one", "doc://one", labels), led.put_source("two", "doc://two", labels)
    c1, c2 = led.derive("chunk", "c1", [s1], "split@1"), led.derive("chunk", "c2", [s1, s2], "split@1")
    part = led.derive("part", "p", [c2], "part@1")
    deep = led.derive("memory", "m", [part, s1], "extract@1", labels={"ai_generated": True})
    a1 = led.record_answer("q1", "a1", [c1, c2], "agent@1", asked_by="x")
    a2 = led.record_answer("q2", "a2", [deep, c1], "agent@1", asked_by="y")
    a3 = led.record_answer("q3", "a3", [a1, deep], "agent@1", asked_by="z")
    led.retract("doc://two", "withdrawn")
    return [a1, a2, a3]


def test_the_lineage_query_returns_what_the_old_one_did(led):
    """bench/answers_scale.py's fix (a lateral lookup by key after grouping) returns the same rows: each ancestor once
    per answer at its least depth. Rows tied on depth and kind came in no defined order (the old plan's sort was not
    stable); now by ID, so the comparison sorts those ties."""
    from receiptdb.ledger import _AUDIT_LINEAGE_SQL
    ids = lineage_graph(led)
    new = led.conn.execute(_AUDIT_LINEAGE_SQL, {"ids": ids}).fetchall()
    old = led.conn.execute(OLD_LINEAGE, {"ids": ids}).fetchall()
    key = lambda r: (r["root"], r["depth"], r["kind"], r["id"])  # noqa: E731
    assert new == sorted(new, key=key) and new == sorted(old, key=key)
    a2 = {r["id"]: r["depth"] for r in new if r["root"] == ids[1]}
    s1 = led.conn.execute("SELECT id FROM records WHERE uri = 'doc://one'").fetchone()["id"]
    assert a2[s1] == 2 and len(a2) == 6                     # the source at its least depth (2, not 3 or 4), once
    a3 = {r["id"]: r["depth"] for r in new if r["root"] == ids[2]}
    assert a3[ids[0]] == 1 and max(a3.values()) == 3 and len(a3) == 7  # the answer on an answer, and all under both
    by_answer = {r["answer_id"]: r for r in led.audit_answers()}
    assert {s["uri"]: s["status"] for s in by_answer[ids[0]]["sources"]} == {"doc://one": "active", "doc://two": "retracted"}


def test_the_lineage_query_reads_records_by_key_whatever_the_estimate(led):
    """The estimate of a recursive walk is about ten times its first step: at 200,000 answers the old plan hashed all of
    `records` on every page (an export grew with the square of the answers), and with six inputs an answer the walk
    hashed all of `edges` at every level too. The new one reads each ancestor by key and each step's edges by the child,
    as a custom and as a generic plan, with the planner told to avoid nested loops (the plain joins then hash both
    tables whole), with no JIT compile."""
    from receiptdb.ledger import _AUDIT_LINEAGE_SQL
    ids = lineage_graph(led)
    led.conn.execute("""INSERT INTO records (id, kind, payload, transform, trust, license, license_rank, ai_generated,
                                             pii, origins, created_at)
                        SELECT 'filler' || i, 'chunk', 'x', 'split@1', 3, 'internal', 0, false, false, '{}', now()
                        FROM generate_series(1, 20000) i""")
    led.conn.execute("""INSERT INTO edges (child, parent) SELECT 'filler' || i, 'filler' || (i + 1)
                        FROM generate_series(1, 19999) i""")  # beside the answers' lineage: none of it is theirs
    led.conn.execute("ANALYZE records; ANALYZE edges")
    expected = len(led.conn.execute(_AUDIT_LINEAGE_SQL, {"ids": ids}).fetchall())
    walked = led.conn.execute("""WITH RECURSIVE up(root, id, depth) AS (
                                     SELECT a.id, e.parent, 1 FROM edges e JOIN unnest(%(ids)s::text[]) a(id) ON e.child = a.id
                                     UNION
                                     SELECT up.root, e.parent, up.depth + 1 FROM edges e JOIN up ON e.child = up.id)
                                 SELECT count(*) AS n FROM up""", {"ids": ids}).fetchone()["n"]
    for generic in (False, True):
        for nestloop in ("on", "off"):
            with led.conn.transaction(force_rollback=True):
                led.conn.execute(f"SET LOCAL plan_cache_mode = {'force_generic_plan' if generic else 'force_custom_plan'}")
                led.conn.execute(f"SET LOCAL enable_nestloop = {nestloop}")
                plan = explain(led.conn, _AUDIT_LINEAGE_SQL, {"ids": ids}, generic=generic)
            assert rows_read(plan, "records") == expected, plan
            # The edges the walk follows (one again where it reaches a record at two depths), none of the filler's.
            assert walked <= rows_read(plan, "edges") < 100, plan


def rows_read(node: dict, relation: str) -> int:
    own = (node.get("Actual Rows", 0) + node.get("Rows Removed by Filter", 0)) * node.get("Actual Loops", 1) \
        if node.get("Relation Name") == relation else 0
    return own + sum(rows_read(c, relation) for c in node.get("Plans", []))
