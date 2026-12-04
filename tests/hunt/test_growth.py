"""Named target (areas 1 and 3): operations whose cost grows with the size of the ledger rather than with
their own input, found by tests/hunt/probe_soak_ops.py. Each test builds rows directly with SQL (fast;
only the plan matters), runs the operation's query, and asserts it doesn't read the whole table."""

import json

import psycopg
import pytest

from receiptdb import Ledger

N = 20_000


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_hunt_growth")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def plan_of(led, sql, params=None):
    with led.conn.transaction(force_rollback=True):
        rows = led.conn.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + sql, params).fetchall()
    return rows[0]["QUERY PLAN"][0]


def rows_read(node, rel, total=0):
    """Rows a plan read from `rel` (scanned or fetched), summed over the tree."""
    if node.get("Relation Name") == rel:
        total += (node.get("Actual Rows", 0) + node.get("Rows Removed by Filter", 0)) * node.get("Actual Loops", 1)
    for child in node.get("Plans", []):
        total = rows_read(child, rel, total)
    return total


def test_followups_reads_only_about_as_many_answers_as_it_returns(led):
    """H-008. followups(limit=50) read every stale answer and sorted them. Since M2-15 (migration 0008) it
    reads status_history through an index of the answers' changes to superseded or retracted, newest first,
    so status changes on `records` stay HOT updates; it must still read about as many rows as it returns."""
    led.conn.execute(f"""INSERT INTO records (id, kind, payload, transform, trust, license, license_rank, ai_generated, pii,
                                               origins, status, meta)
                         SELECT 'a' || i, 'answer', 'x', 'agent@1', 3, 'internal', 0, true, false, ARRAY['u'],
                                'active', '{{}}'::jsonb
                         FROM generate_series(1, {N}) i""")
    led.conn.execute("UPDATE records SET status = 'retracted', status_changed_at = now() - make_interval(secs => "
                     "substring(id from 2)::int) WHERE kind = 'answer'")  # an update, as the ledger's: history written
    led.conn.execute("ANALYZE records; ANALYZE status_history")
    plan = plan_of(led, """SELECT r.* FROM status_history h JOIN records r ON r.id = h.record_id
               WHERE h.kind = 'answer' AND h.new_status IN ('superseded', 'retracted')
               AND r.status = h.new_status
               AND NOT EXISTS (SELECT 1 FROM status_history l WHERE l.record_id = h.record_id AND l.at > h.at OFFSET 0)
               AND (NULL::timestamptz IS NULL) AND (false OR NOT EXISTS (SELECT 1 FROM supersessions s WHERE s.old_id = r.id))
               ORDER BY h.at DESC LIMIT 50""")
    assert len(led.followups(limit=50)) == 50
    assert rows_read(plan["Plan"], "records") < 10 * 50, json.dumps(plan["Plan"])[:1500]
    assert rows_read(plan["Plan"], "status_history") < 10 * 50, json.dumps(plan["Plan"])[:1500]


def test_erasing_a_subject_doesnt_scan_the_whole_event_log(led):
    """H-007. _redact_reasons (ledger.py:2112) updates events matching record_id = ANY(...) OR a JSON
    URI OR detail->'ids' ?| ...; events has no index on record_id or ids, so every erasure reads the
    whole log, which only grows."""
    led.conn.execute(f"""INSERT INTO events (op, record_id, detail)
                         SELECT 'retract', 'r' || i, jsonb_build_object('reason', 'soak ' || i, 'uri', 'doc://' || i)
                         FROM generate_series(1, {N}) i""")
    led.conn.execute("ANALYZE events")
    from receiptdb.ledger import REDACT_EVENTS_SQL  # the statement _redact_reasons runs
    plan = plan_of(led, REDACT_EVENTS_SQL.format(chained=""), {"ids": ["r5", "r6"], "uris": ["doc://5"], "m": '{"why": "hmac1:0"}'})
    assert rows_read(plan["Plan"], "events") < 100, f"read {rows_read(plan['Plan'], 'events')} event rows for 3 matches"


def test_a_large_ledger_without_an_ann_index_says_so(led, monkeypatch):
    """H-005. Vector search is an exact scan of every vector until someone calls create_ann_index
    (/v1/ann-index); nothing builds it or says it's missing. The soak (bench/soak.py) never built one,
    so its rising latency (p95 72 -> 913 ms to 1.5M rows) was mostly exact search. Expected: above a
    threshold of embeddings with no index for the active model, /v1/status reports it (and the server
    logs it)."""
    from fastapi.testclient import TestClient

    import receiptdb.server as server
    from receiptdb import HashEmbedder
    emb = HashEmbedder()
    src = led.put_source("corpus", "doc://corpus", {"trust": "verified", "license": "internal"})
    for start in range(0, 6000, 1000):
        ids = led.derive_many([{"kind": "chunk", "payload": f"item {i}", "inputs": [src], "transform": "t@1"}
                               for i in range(start, start + 1000)])
        led.embed_many(ids, emb)
    monkeypatch.setenv("RECEIPTDB_AUTO_INDEX", "off")  # the warning's case: on by default (GH-14), the server builds it
    with TestClient(server.create_app(schema="receipt_test_hunt_growth", api_key="k")) as api:
        body = api.get("/v1/status", headers={"Authorization": "Bearer k"}).json()
    assert "ann" in json.dumps(body).lower(), f"/v1/status says nothing about the missing index: {body}"


def test_hybrid_keyword_candidates_are_bounded_for_common_terms(led):
    """H-009. The keyword stage takes at most KEYWORD_PER_TERM readable matches per query term through the
    full-text index, so a word in every passage doesn't make it read the whole table; and the IDF total is
    sampled, not counted, above _DF_SAMPLE_ROWS records."""
    from receiptdb import HashEmbedder, Policy
    from receiptdb.ledger import KEYWORD_PER_TERM, _DF_SAMPLE_ROWS
    emb = HashEmbedder()
    src = led.put_source("corpus", "doc://corpus", {"trust": "verified", "license": "internal"})
    for start in range(0, N, 1000):
        ids = led.derive_many([{"kind": "chunk", "payload": f"budget item {i} common", "inputs": [src], "transform": "t@1"}
                               for i in range(start, start + 1000)])
        led.embed_many(ids, emb)
    led.conn.execute("ANALYZE records; ANALYZE edges; ANALYZE vectors")
    statements = []
    execute = led.conn.execute

    def record(query, params=None, **kw):
        statements.append((query, params))
        return execute(query, params, **kw)

    led.conn.execute = record
    try:
        hits = led.search_hybrid("common budget", emb.embed("common budget"), emb.model, Policy(), k=5, mode="keyword")
    finally:
        led.conn.execute = execute
    assert len(hits) == 5
    query, params = next((q, p) for q, p in statements if "WITH candidates AS" in q)
    plan = plan_of(led, query, params)
    read = rows_read(plan["Plan"], "records")
    assert read <= 5 * KEYWORD_PER_TERM, f"read {read} records rows for two common terms ({N} rows)"
    assert N < _DF_SAMPLE_ROWS or all("TABLESAMPLE" in q for q, _ in statements if "count(*)" in q and "fts IS NOT NULL" in q)


def test_a_selective_filter_outside_the_access_check_is_searched_filter_first(led):
    """H-002. A caller who can read everything but filters to a few passages (`meta`) used to take the
    index path, exhaust it, and fall back to an exact search of the whole readable set."""
    from receiptdb import HashEmbedder, Policy
    from receiptdb.ledger import SELECTIVE_ROWS, _SELECTIVE_CACHE
    emb = HashEmbedder()
    src = led.put_source("corpus", "doc://corpus", {"trust": "verified", "license": "internal"})
    for start in range(0, 2 * SELECTIVE_ROWS, 1000):
        ids = led.derive_many([{"kind": "chunk", "payload": f"item {i}", "inputs": [src], "transform": "t@1",
                                "meta": {"bucket": "rare" if i % 1000 == 0 else "bulk"}}
                               for i in range(start, start + 1000)])
        led.embed_many(ids, emb)
    led.create_ann_index(emb.model)
    _SELECTIVE_CACHE.clear()
    policy = Policy(principals=("group:all",))  # readable by everyone: the access check alone says "many"
    assert not led._few_readable(policy, emb.model)
    assert led._few_readable(policy, emb.model, {"bucket": "rare"})          # the whole filter says "few"
    statements = []
    execute = led.conn.execute

    def record(query, params=None, **kw):
        statements.append(query)
        return execute(query, params, **kw)

    led.conn.execute = record
    try:
        hits = led.search_vector(emb.embed("item 3000"), emb.model, policy, k=5, meta={"bucket": "rare"})
    finally:
        led.conn.execute = execute
    assert len(hits) == 5 and all(h.meta["bucket"] == "rare" for h in hits)
    assert not any("hnsw.iterative_scan" in q for q in statements), "took the index path for a selective filter"
    assert any("readable AS MATERIALIZED" in q for q in statements)
