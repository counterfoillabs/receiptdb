"""Plan robustness (roadmap M1-21): each hot query keeps a bounded plan with stale statistics (a large
ingest before autovacuum analyzes) and under a generic plan (psycopg prepares a statement after five
runs; Postgres may then plan it without looking at the parameters). The statements are captured from the
real code paths and explained again in a rolled-back transaction."""

import json
import re

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy
import receiptdb.ledger as ledger_mod
from receiptdb.ledger import (ANN_SETTINGS, _acl_where, _ann_params, _ann_settings, KEYWORD_PER_TERM, REDACT_EVENTS_SQL, REDACTED_TEXT_KEYS,
                              SELECTIVE_ROWS, _SELECTIVE_CACHE, _redact_events_sql, _redact_events_texts)
from tests.helpers import explain

EMB = HashEmbedder("hash-bow@v1", dim=64)
N = 12_000
PUBLIC, FEW = "doc://public", "doc://few"


@pytest.fixture(scope="module")
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_plans")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    # Statistics stay as they are: stale after the load. status_history (never analyzed) and supersessions (the
    # follow-ups query's other table) too: on some CI runs autovacuum analyzed status_history alone, between the
    # load and the follow-ups plan, and that plan read 12,000+ rows of `records` and 24,000 of status_history.
    # The plan is bounded with both tables stale, both current or only `records` current, not with only
    # status_history current (G-10).
    for t in ("records", "vectors", "edges", "events", "status_history", "supersessions"):
        ledger.conn.execute(f"ALTER TABLE {t} SET (autovacuum_enabled = false)")
    ledger.conn.execute("ANALYZE records; ANALYZE vectors; ANALYZE edges; ANALYZE events")  # empty tables: "tiny"
    src = ledger.put_source("the corpus", PUBLIC, {"trust": "verified", "license": "internal", "readers": ["group:many"]})
    for start in range(0, N, 1000):
        ids = ledger.derive_many([{"kind": "chunk", "payload": f"topic{i % 97} item {i} shared", "inputs": [src],
                                   "transform": "split@1"} for i in range(start, start + 1000)])
        ledger.embed_many(ids, EMB)
    few = ledger.put_source("restricted", FEW, {"trust": "verified", "license": "internal", "readers": ["group:few"]})
    ledger.embed_many(ledger.derive_many([{"kind": "chunk", "payload": f"secret item {i}", "inputs": [few],
                                           "transform": "split@1", "meta": {"team": "few"}} for i in range(50)]), EMB)
    ledger.conn.execute(f"""INSERT INTO records (id, kind, payload, transform, trust, license, license_rank, ai_generated,
                                                 pii, origins, status, status_changed_at, meta)
                            SELECT 'a' || i, 'answer', 'x', 'agent@1', 3, 'internal', 0, true, false, ARRAY['u'],
                                   'active', NULL, '{{}}'::jsonb
                            FROM generate_series(1, {N}) i""")
    # Retracted as the ledger does, by an update, so the status trigger writes their history (follow-ups read it).
    ledger.conn.execute("UPDATE records SET status = 'retracted', status_changed_at = now() - make_interval(secs => "
                        "substring(id from 2)::int) WHERE kind = 'answer'")
    ledger.conn.execute(f"""INSERT INTO events (op, record_id, detail)
                            SELECT 'retract', 'r' || i, jsonb_build_object('reason', 'r ' || i, 'uri', 'doc://' || i)
                            FROM generate_series(1, {N}) i""")
    ledger.create_ann_index(EMB.model)
    yield ledger
    ledger.close()


def captured(led, fn) -> list[tuple[str, dict | None]]:
    """The statements `fn(led)` ran, with their parameters. A search's settings sent in one message with its statement
    (`Ledger._with_settings` with the switches off: "settings; statement" on a client-bound cursor) count as the two."""
    statements, execute, client_execute = [], led.conn.execute, psycopg.ClientCursor.execute

    def record(query, params=None, **kw):
        statements.append((query if isinstance(query, str) else query.as_string(led.conn), params))
        return execute(query, params, **kw)

    def record_client(cur, query, params=None, **kw):
        statements.extend((part, params) for part in query.split("; ", 1))
        return client_execute(cur, query, params, **kw)

    # Undone as monkeypatch undoes: the connection's and ClientCursor's own attributes removed, not left pinned to
    # the methods they inherit (a later patch of psycopg.Cursor.execute, as tests.helpers.RoundTrips makes, applies).
    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(led.conn, "execute", record)
        mp.setattr(psycopg.ClientCursor, "execute", record_client)
        fn(led)
    return statements


def plan(led, query: str, params, *, generic: bool, settings: str | None = None) -> dict:
    """EXPLAIN ANALYZE of one statement, rolled back: as a generic plan (`explain`) or a custom one."""
    with led.conn.transaction(force_rollback=True):
        led.conn.execute(f"SET LOCAL plan_cache_mode = {'force_generic_plan' if generic else 'force_custom_plan'}")
        if settings:
            led.conn.execute(settings, _ann_params(100, None))
        return explain(led.conn, query, params, generic=generic)


def rows_read(node: dict, rel: str, total: int = 0) -> int:
    if node.get("Relation Name") == rel:
        total += (node.get("Actual Rows", 0) + node.get("Rows Removed by Filter", 0)) * node.get("Actual Loops", 1)
    for child in node.get("Plans", []):
        total = rows_read(child, rel, total)
    return total


def uses_index(node: dict, prefix: str) -> bool:
    if str(node.get("Index Name", "")).startswith(prefix):
        return True
    return any(uses_index(c, prefix) for c in node.get("Plans", []))


def seq_scans(node: dict, rel: str) -> bool:
    if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == rel:
        return True
    return any(seq_scans(c, rel) for c in node.get("Plans", []))


def walk(node: dict) -> list[dict]:
    """Every node of the plan."""
    return [node] + [n for child in node.get("Plans", []) for n in walk(child)]


def nodes(node: dict, kind: str) -> list[dict]:
    """Every node of `kind` in the plan."""
    found = [node] if node.get("Node Type") == kind else []
    for child in node.get("Plans", []):
        found += nodes(child, kind)
    return found


def one(statements, marker: str):
    return next((q, p) for q, p in statements if marker in q)


@pytest.mark.parametrize("generic", [False, True], ids=["custom plan", "generic plan"])
class TestHotQueries:
    def test_ann_search_walks_the_index(self, led, generic):
        """The 2026-09-29 fix: with stale statistics the planner could compute every distance instead."""
        _SELECTIVE_CACHE.clear()
        q = EMB.embed("topic3 item")
        query, params = one(captured(led, lambda l: l.search_vector(q, EMB.model, Policy(principals=("group:many",)), 10)),
                            "ORDER BY distance")
        p = plan(led, query, params, generic=generic, settings=ANN_SETTINGS)
        assert uses_index(p, "ann_"), p
        assert rows_read(p, "vectors") < N // 10

    def test_ann_search_plans_no_memoize(self, led, generic):
        """GH-15: under the search's own settings (`_ann_settings`, RECEIPTDB_SEARCH_MEMOIZE off by default) the plan
        has no Memoize node, whose cache over the passage lookup never hit at 10M (each passage is in a result once)
        and cost a fifth of a search; each passage is read by an index scan of `records_pkey` in a nested loop."""
        _SELECTIVE_CACHE.clear()
        q = EMB.embed("topic3 item")
        query, params = one(captured(led, lambda l: l.search_vector(q, EMB.model, Policy(principals=("group:many",)), 10)),
                            "ORDER BY distance")
        assert "'enable_memoize', 'off'" in _ann_settings(generic)
        p = plan(led, query, params, generic=generic, settings=_ann_settings())
        assert uses_index(p, "ann_") and not nodes(p, "Memoize"), p
        loops = [n for n in nodes(p, "Nested Loop") if any(c.get("Index Name") == "records_pkey" and c.get("Alias") == "p"
                                                                 for c in n["Plans"])]
        assert loops, p

    def test_filter_first_search_reads_only_the_readable_set(self, led, generic):
        """A caller who can read little: the readable set first, then distances for those rows only."""
        _SELECTIVE_CACHE.clear()
        q = EMB.embed("secret item 3")
        query, params = one(captured(led, lambda l: l.search_vector(q, EMB.model, Policy(principals=("group:few",)), 10)),
                            "readable AS MATERIALIZED")
        p = plan(led, query, params, generic=generic)
        assert rows_read(p, "vectors") <= 60, p

    def test_filter_first_carries_no_payload_through_the_ordering(self, led, generic, monkeypatch):
        """GH-17 review: the readable set is materialized with IDs only and the rows read for the top k, so a caller
        with tens of thousands of readable rows doesn't spill their payloads to temp files (25.5 MB at 20,000)."""
        monkeypatch.setattr(ledger_mod, "SELECTIVE_ROWS", 10 ** 9)  # all 12,000 readable rows, filter-first
        _SELECTIVE_CACHE.clear()
        q = EMB.embed("topic3 item")
        query, params = one(captured(led, lambda l: l.search_vector(q, EMB.model, Policy(principals=("group:many",)), 10)),
                            "readable AS MATERIALIZED")
        _SELECTIVE_CACHE.clear()
        p = plan(led, query, params, generic=generic)
        assert rows_read(p, "records") <= 2 * N + 2 * 10 + 200, p
        verbose = led.conn.execute("EXPLAIN (VERBOSE, FORMAT JSON) " + query, params).fetchone()["QUERY PLAN"][0]["Plan"]
        ctes = {n["Subplan Name"]: n["Output"] for n in walk(verbose) if n.get("Subplan Name", "").startswith("CTE ")}
        assert set(ctes) == {"CTE matching", "CTE o", "CTE readable", "CTE top"}, ctes
        assert not any("payload" in c or "acl" in c for out in ctes.values() for c in out), ctes

    def test_keyword_candidates_are_bounded(self, led, generic):
        q = EMB.embed("shared topic3")
        many = Policy(principals=("group:many",))
        query, params = one(captured(led, lambda l: l.search_hybrid("shared topic3", q, EMB.model, many, 5, mode="keyword")),
                            "WITH candidates AS")
        p = plan(led, query, params, generic=generic)
        # The generic arm explains a generic plan: the terms as parameters, not values (`explain`)
        assert bool(re.search(r"to_tsquery\('simple'::regconfig, \$\d+\)", json.dumps(p))) is generic, p
        assert rows_read(p, "records") <= KEYWORD_PER_TERM * 5, p  # bounded per term, though "shared" is in every passage
        assert uses_index(p, "records_fts_live_idx"), p  # the partial index (M2-25, GH-12): fts IS NOT NULL, not retired

    def test_a_replays_term_counts_go_through_the_full_text_index(self, led, generic, monkeypatch):
        """A replay counts each term over the passages active at its moment (GK-6): led by the full-text index,
        never a scan of `records` or of the status history, which is read by key for the matches only. (After GH-12's
        split index the count must say `NOT search_retired OR search_retired`, a BitmapOr of the live and retired
        indexes: a bare `fts @@` matches neither partial index.)"""
        from receiptdb import ledger as ledger_mod
        from receiptdb.ledger import _DF_CACHE
        monkeypatch.setattr(ledger_mod, "EARLY_RECORDS", 100)  # a moment late in the ledger: by the matches
        at = led.conn.execute("SELECT now() AS t").fetchone()["t"]
        _DF_CACHE.clear()
        query, params = one(captured(led, lambda l: l._idf(["topic3", "item"], at=at)), "AS df")
        if generic:  # sent unprepared (`prepare=False`): planned for its values, never under a generic plan
            return
        p = plan(led, query, params, generic=generic)
        assert uses_index(p, "records_fts_"), p
        assert not seq_scans(p, "records") and not seq_scans(p, "status_history"), p
        assert rows_read(p, "records") <= 10_000 + 2 * N // 97 + 100, p  # "item" stops at the cap; "topic3" is 1/97

    def test_followups_read_about_what_they_return(self, led, generic):
        query, params = one(captured(led, lambda l: l.followups(limit=50)), "ORDER BY h.at DESC")
        assert len(led.followups(limit=50)) == 50
        stale = plan(led, query, params, generic=generic)
        with led.conn.transaction(force_rollback=True):  # and with current statistics (M2-15: the plans differ)
            led.conn.execute("ANALYZE records; ANALYZE status_history")
            current = plan(led, query, params, generic=generic)
        for p in (stale, current):
            assert rows_read(p, "records") < 10 * 50 and rows_read(p, "status_history") < 10 * 50, p

    def test_followups_read_about_what_they_return_among_other_records_changes(self, led, generic):
        """The soak's shape (2026-12-01, `tests/hunt/probe_soak_ops.py`): 600 stale answers in a history that is mostly
        other records' changes, with current statistics for the history alone and for both tables. The "no later
        change" is looked up for each change read, newest first, until the limit; as a join (a plain NOT EXISTS, which
        the planner turned into one) it read the whole history and every stale answer for 50."""
        query, params = one(captured(led, lambda l: l.followups(limit=50)), "ORDER BY h.at DESC")
        with led.conn.transaction(force_rollback=True):
            led.conn.execute("DELETE FROM status_history WHERE kind = 'answer' AND substring(record_id from '^a([0-9]+)$')::int > 600")
            led.conn.execute("""INSERT INTO status_history (record_id, kind, old_status, new_status, reason, at)
                                SELECT 'c' || i, 'chunk', 'active', 'retracted', 'soak', now() - make_interval(secs => i)
                                FROM generate_series(1, 11000) i""")
            for analyzed in ("status_history", "records"):
                led.conn.execute(f"ANALYZE {analyzed}")
                p = plan(led, query, params, generic=generic)
                assert p["Actual Rows"] == 50, p
                assert rows_read(p, "records") < 10 * 50 and rows_read(p, "status_history") < 10 * 50, (analyzed, p)
                assert not seq_scans(p, "status_history"), (analyzed, p)

    def test_redacting_reasons_never_scans_the_event_log(self, led, generic):
        params = {"ids": ["r5", "r6"], "uris": ["doc://5"], "m": '{"why": "hmac1:0"}'}
        p = plan(led, REDACT_EVENTS_SQL.format(chained=""), params, generic=generic)
        assert rows_read(p, "events") < 100, p
        # The SELECT that collects the texts to hash (M1-15), every key's in one statement since 2026-12-01, matches the
        # same way: each arm of its UNION reads by index, on a plain ledger and a chained one with its conditions.
        assert REDACTED_TEXT_KEYS == ("reason", "note")
        plain = {"reason": "", "note": ""}
        select = _redact_events_texts(plain).as_string(led.conn)
        assert rows_read(plan(led, select, params, generic=generic), "events") < 100
        chained = {"reason": "AND (hash IS NULL OR chain_v >= 3)", "note": "AND hash IS NULL"}
        with led.conn.transaction(force_rollback=True):
            led.conn.execute("ALTER TABLE events ADD COLUMN IF NOT EXISTS hash text, ADD COLUMN IF NOT EXISTS chain_v smallint")
            for conds in (plain, chained):
                for key in REDACTED_TEXT_KEYS:  # each key's UPDATE (GB-2 added `note`)
                    p = plan(led, _redact_events_sql(key).format(chained=conds[key]), params, generic=generic)
                    assert rows_read(p, "events") < 100, (key, conds[key], p)
                select = _redact_events_texts(conds).as_string(led.conn)
                assert rows_read(plan(led, select, params, generic=generic), "events") < 200, (conds, select)

    def test_an_erasure_reaching_hundreds_of_records_reads_the_log_and_history_by_key(self, led, generic):
        """An erasure that reaches 1,200 records, 600 of them with events (by record, by URI) and 600 with status changes,
        among 12,000 of each: every statement it sends to `events` and `status_history` reads them by key, with stale
        statistics and current ones. Left to the planner, a few hundred IDs read the whole log and history (2026-12-01,
        `tests/hunt/probe_soak_ops.py`: three scans of 120,000 events for a subject over 1,236 records)."""
        reach = 600
        ids = [f"a{i}" for i in range(1, reach + 1)] + [f"r{i}" for i in range(1, reach + 1)]
        uris = [f"doc://{i}" for i in range(1, reach + 1)]
        with led.conn.transaction(force_rollback=True):
            led.conn.execute("UPDATE status_history SET reason = 'why ' || record_id WHERE record_id = ANY(%s)", (ids,))
            batch = led.conn.execute("SELECT id, uri, subjects, origins, content_hash FROM records WHERE id = ANY(%s)",
                                     (ids,)).fetchall()
            statements = captured(led, lambda l: l._erase_apply(batch, "plan"))
            statements += captured(led, lambda l: l._redact_reasons(ids, uris))
            statements = [(q, p) for q, p in statements if "events" in q or "status_history" in q]
            assert len(statements) == 5, [q[:80] for q, _ in statements]  # the history's read and UPDATE, the events'
            for stats in ("stale", "current"):
                if stats == "current":
                    led.conn.execute("ANALYZE events; ANALYZE status_history")
                for q, p in statements:
                    node = plan(led, q, p, generic=generic)
                    for t in ("events", "status_history"):
                        assert rows_read(node, t) <= 3 * reach, (stats, t, rows_read(node, t), q[:120], node)
                        assert not seq_scans(node, t), (stats, t, q[:120], node)

    def test_embed_many_looks_children_up_by_id(self, led, generic):
        """The 2026-09-29 fix: joined the other way, the planner could read every embedding of the model."""
        ids = [r["id"] for r in led.conn.execute("SELECT id FROM records WHERE kind = 'chunk' LIMIT 200")]
        query, params = one(captured(led, lambda l: l.embed_many(ids, EMB)), "WITH kids AS MATERIALIZED")
        p = plan(led, query, params, generic=generic)
        assert rows_read(p, "records") <= 2 * len(ids) + 10, p

    def test_selectivity_estimate_is_bounded(self, led, generic):
        """The count behind the filter-first decision stops at SELECTIVE_ROWS matches."""
        _SELECTIVE_CACHE.clear()
        query, params = one(captured(led, lambda l: l._few_readable(Policy(principals=("group:x",)), EMB.model, {"a": 1})),
                            "LIMIT %(cap)s")
        p = plan(led, query, params, generic=generic)
        assert p["Actual Rows"] == 1

    def test_the_selectivity_count_reads_no_edges_without_a_passage_filter(self, led, generic):
        """M5-32: with no `kinds` or `meta` filter nothing in the count is on the passage, so it reads the
        embeddings alone, not an edge and a passage for each (most of its buffers at 200k), and stops at
        SELECTIVE_ROWS. The caller who reads 50, with these stale statistics, walks the model index to its end
        in either form (the planner believing `records` tiny), so it is held to each embedding read once."""
        for principals, bound in ((("group:many",), SELECTIVE_ROWS + 10), (("group:few",), N + 50 + 10)):
            _SELECTIVE_CACHE.clear()
            query, params = one(captured(led, lambda l: l._few_readable(Policy(principals=principals), EMB.model)),
                                "LIMIT %(cap)s")
            assert "edges" not in query, query
            p = plan(led, query, params, generic=generic)
            assert rows_read(p, "edges") == 0 and rows_read(p, "records") <= bound, (principals, rows_read(p, "records"), p)

    def test_lookups_by_uri_use_the_source_index(self, led, generic):
        """The index audit (roadmap M1-20) dropped records_uri_idx: every lookup by URI says kind = 'source'
        (only sources carry one), so records_source_uri_idx serves them all, and erasure by URI leads with
        it and the origins index (audit F-3)."""
        query, params = one(captured(led, lambda l: l.erase(uri=FEW, reason="plan", dry_run=True)), "FOR UPDATE")
        p = plan(led, query, params, generic=generic)
        assert uses_index(p, "records_source_uri_idx") and uses_index(p, "records_origins_idx"), p
        assert rows_read(p, "records") <= 2 * 101 + 10, p  # the source, its 50 chunks and their embeddings, then each locked by key

    def test_a_selective_meta_filter_reads_only_what_matches(self, led, generic):
        """M2-17 (the rest of issue hunt H-002): `meta` filters had no index, so a selective one made the
        filter-first search scan every record twice (the count, then the search), growing with the ledger.
        Checked with current statistics: with the fixture's empty-table ones the planner, believing `records`
        tiny, still scans it (until autovacuum's first analyze after a bulk load); the access filter's
        prefilter (M1-21) is what keeps that path bounded even then."""
        _SELECTIVE_CACHE.clear()
        q = EMB.embed("secret item 3")
        statements = captured(led, lambda l: l.search_vector(q, EMB.model, Policy(bypass_acl=True), 10, meta={"team": "few"}))
        for marker in ("LIMIT %(cap)s", "readable AS MATERIALIZED"):
            query, params = one(statements, marker)
            with led.conn.transaction(force_rollback=True):
                led.conn.execute("ANALYZE records")
                p = plan(led, query, params, generic=generic)
            # and the search's top 10 read again by key, embedding and passage (GH-17 review: no payloads sorted)
            bound = 2 * 50 + 10 + (2 * 10 if marker.startswith("readable") else 0)
            assert rows_read(p, "records") <= bound, (marker, rows_read(p, "records"), p)

    def test_erasure_by_subject_finds_the_subject_through_its_index(self, led, generic):
        """M2-25: the subjects index is partial (subjects <> '{}'); the erasure seed says so, so it is still used."""
        query, params = one(captured(led, lambda l: l.erase(subject="person:nobody", reason="plan", dry_run=True)),
                            "FOR UPDATE")
        p = plan(led, query, params, generic=generic)
        assert uses_index(p, "records_subjects_present_idx") and rows_read(p, "records") < 100, p

    def test_listing_pages_seek_to_their_page(self, led, generic):
        """Issue hunt FB3-4: keyset paging compares (created_at, id) as a row, which a (created_at, id) index can
        seek to; on records_created_idx (created_at alone) every page read from the start of the range."""
        middle = led.conn.execute("SELECT id FROM records WHERE kind = 'chunk' ORDER BY created_at DESC, id DESC "
                                  "OFFSET 6000 LIMIT 1").fetchone()["id"]
        query, params = one(captured(led, lambda l: l.list_records(after=middle, limit=50)), "ORDER BY created_at DESC")
        p = plan(led, query, params, generic=generic)
        assert rows_read(p, "records") < 10 * 50 and uses_index(p, "records_created_id_idx"), (rows_read(p, "records"), p)

    @pytest.mark.parametrize("newest_first", [False, True], ids=["oldest first", "newest first"])
    def test_answer_audit_pages_seek_to_their_page(self, led, generic, newest_first):
        """The same for the answer audit export, which pages oldest first over answers only, and the explorer's
        audit list, newest first from an `after` answer (DL-1). An occasional administrative read, so it's checked
        with current statistics (analyzed in the rolled-back transaction; with the fixture's empty-table statistics
        the planner sorts every later answer); the hot paths above are held to stale ones."""
        middle = led.conn.execute("SELECT created_at, id FROM records WHERE kind = 'answer' ORDER BY created_at, id "
                                  "OFFSET 6000 LIMIT 1").fetchone()
        order = "ORDER BY a.created_at DESC, a.id DESC" if newest_first else "ORDER BY a.created_at, a.id"
        query, params = one(captured(led, lambda l: next(l.audit_answers(limit=1, newest_first=newest_first,
                                                                         after=middle["id"]))), order)
        assert params["after_t"] == middle["created_at"] and params["after_id"] == middle["id"]
        with led.conn.transaction(force_rollback=True):
            led.conn.execute("ANALYZE records")
            p = plan(led, query, {**params, "page": 500}, generic=generic)
        assert rows_read(p, "records") < 2 * 500 and uses_index(p, "records_answers_created_id_idx"), (rows_read(p, "records"), p)


@pytest.fixture(scope="module")
def replay_led():
    """A ledger with history (GK-6's replay total): 12,000 passages under 120 documents; 40 documents retracted, then
    the moment `mid`, then 10 more retracted and 10 more written. Statistics stale, as in `led`."""
    try:
        ledger = Ledger.connect(schema="receipt_test_plans_replay")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    for t in ("records", "status_history"):
        ledger.conn.execute(f"ALTER TABLE {t} SET (autovacuum_enabled = false)")
    ledger.conn.execute("ANALYZE records; ANALYZE status_history")  # empty tables: "tiny"

    def write(first, count):
        srcs = ledger.put_sources([{"uri": f"doc://r/{d}", "text": f"doc {d}", "labels": {"trust": "verified",
                                    "license": "internal"}} for d in range(first, first + count)])
        for at in range(0, count, 20):
            ledger.derive_many([{"kind": "chunk", "payload": f"topic{(d * 100 + i) % 97} item {d}-{i} shared",
                                 "inputs": [s], "transform": "split@1"}
                                for d, s in enumerate(srcs[at:at + 20], first + at) for i in range(100)])

    write(0, 120)
    for d in range(40):
        ledger.retract(f"doc://r/{d}", "withdrawn")
    mid = ledger.conn.execute("SELECT clock_timestamp() AS t").fetchone()["t"]
    for d in range(40, 50):
        ledger.retract(f"doc://r/{d}", "withdrawn")
    write(120, 10)
    yield ledger, mid
    ledger.close()


def buffers(led, query: str, params) -> int:
    """The shared buffers one run of the statement touches (EXPLAIN (ANALYZE, BUFFERS), rolled back): its cost, without
    a clock."""
    with led.conn.transaction(force_rollback=True):
        p = led.conn.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query, params,
                             prepare=False).fetchone()["QUERY PLAN"][0]["Plan"]
    return p["Shared Hit Blocks"] + p["Shared Read Blocks"]


def test_a_replays_total_reads_what_changed_since(replay_led):
    """A replay's exact total (GK-6, `_passages_at`) with a checkpoint near (the worker's, at `mid`): read-only, the
    window's activity counted and moved through its indexes, so `records` and the status history are never scanned:
    the passages written since `mid` by creation time, the status changes since through status_history_at_idx (0043),
    with the statistics stale or current. In buffers the move costs a few for each row of activity, so its cost
    follows the window, not the ledger. A replay never makes a pass (`_passages_by_pass` is the worker's)."""
    led, mid = replay_led
    led.conn.execute("DELETE FROM passage_totals")
    led.conn.execute("INSERT INTO passage_totals (at, n) VALUES (%s, %s)", (mid, led._passages_by_pass(mid)))
    late = led.conn.execute("SELECT clock_timestamp() AS t").fetchone()["t"]
    statements = captured(led, lambda l: l._passages_at(late))
    assert not any("LEFT JOIN changed" in q for q, _ in statements)  # no pass
    moves = [one(statements, "AS activity"), one(statements, "AS d")]
    for analyzed in (False, True):
        with led.conn.transaction(force_rollback=True):
            if analyzed:
                led.conn.execute("ANALYZE records; ANALYZE status_history")
            for query, params in moves:
                p = plan(led, query, params, generic=False)
                assert not seq_scans(p, "records") and not seq_scans(p, "status_history"), (analyzed, p)
                # the 1,010 passages written since `mid` and the 1,010 changes since, each read once or twice
                assert rows_read(p, "records") <= 3 * 1_010 and rows_read(p, "status_history") <= 3 * 1_010, p
            assert uses_index(plan(led, *moves[1], generic=False), "status_history_at_idx")
            # a few buffers for each row of the window's activity, whatever the ledger's size (the pass reads it all)
            assert sum(buffers(led, q, p) for q, p in moves) <= 4 * 2 * 1_010, analyzed


def test_a_replays_term_counts_read_the_full_text_index_alone(replay_led, monkeypatch):
    """A replay's term counts (GK-6) are led by the full-text index and stop at the cap: never ANDed with
    `records_created_id_idx` (every record written by the moment: 14.5 million entries a term at ten million passages,
    in Fable's review), never a scan; the history is read by key only for matches changed after the moment."""
    from receiptdb import ledger as ledger_mod
    from receiptdb.ledger import _DF_CACHE
    monkeypatch.setattr(ledger_mod, "EARLY_RECORDS", 100)  # a moment late in the ledger: by the matches
    led, mid = replay_led
    _DF_CACHE.clear()
    terms, params = one(captured(led, lambda l: l._idf(["topic3", "item"], at=mid)), "AS df")
    for analyzed in (False, True):
        with led.conn.transaction(force_rollback=True):
            if analyzed:
                led.conn.execute("ANALYZE records; ANALYZE status_history")
            p = plan(led, terms, params, generic=False)
            assert uses_index(p, "records_fts_") and not uses_index(p, "records_created_id_idx"), (analyzed, p)
            assert not seq_scans(p, "records") and not seq_scans(p, "status_history"), (analyzed, p)
            # its matches, no more: "item" is in all 13,130 passages (read until 10,000 active at `mid`, the cap, with
            # those inactive then), "topic3" in 1/97; the history read for the matches changed since `mid` alone
            assert rows_read(p, "records") <= 13_130 + 13_130 // 97 + 100, p
            assert rows_read(p, "status_history") <= 2 * 1_010, p


def test_a_replays_term_counts_early_in_the_ledger_read_what_was_written_by_then(replay_led):
    """At a moment early in the ledger (fewer than EARLY_RECORDS records written by it), a term is counted over the
    records written by then, in order of writing, not over its matches, most of them written since: a common word's
    every match was minutes at ten million passages (Fable's review). The plan walks `records_created_id_idx` and
    reads at most those records a term, never the full-text index or a scan. With statistics: those of a table
    analysed empty (this fixture's stale ones) make a scan and a sort look cheapest, as they are for a table that
    small; a ledger large enough for it to matter has been analysed."""
    from receiptdb.ledger import _DF_CACHE
    led, _ = replay_led
    # the first moment: its 120 sources (the passages come 2,000 a transaction, one moment each), under 1% of the
    # table, as an early moment of a large ledger is
    early = led.conn.execute("SELECT min(created_at) AS t FROM records").fetchone()["t"]
    written = led.conn.execute("SELECT count(*) AS n FROM records WHERE created_at <= %s", (early,)).fetchone()["n"]
    _DF_CACHE.clear()
    terms, params = one(captured(led, lambda l: l._idf(["shared", "topic3"], at=early)), "AS df")
    with led.conn.transaction(force_rollback=True):
        led.conn.execute("ANALYZE records; ANALYZE status_history")
        p = plan(led, terms, params, generic=False)
    assert uses_index(p, "records_created_id_idx") and not uses_index(p, "records_fts_"), p
    assert not seq_scans(p, "records"), p
    assert rows_read(p, "records") <= 2 * written, (written, p)  # two terms, each over those written


def test_a_word_common_only_since_the_moment_is_counted_from_two_indexes(replay_led):
    """`receiptdb_df_at` (migration 0043): a word's count at a moment where its matches and the records written by it
    meet, planned with only bitmap scans, `records_created_id_idx`'s always among them (with the full-text index's, a
    bitmap AND, at scale), so the heap is read only for records written by the moment, never a scan nor every match of
    the word (two million matches since were read one by one for minutes in Fable's review). Its SET clauses, as the
    function runs them."""
    led, mid = replay_led
    with led.conn.transaction(force_rollback=True):
        led.conn.execute("ANALYZE records; ANALYZE status_history")
        led.conn.execute("SET LOCAL enable_seqscan = off; SET LOCAL enable_indexscan = off; "
                         "SET LOCAL enable_indexonlyscan = off; SET LOCAL work_mem = '32MB'")
        body = led.conn.execute("SELECT prosrc FROM pg_proc WHERE proname = 'receiptdb_df_at' AND "
                                "pronamespace = current_schema()::regnamespace").fetchone()["prosrc"]
        for name in ("term", "moment", "cap"):  # its parameters, as values
            body = re.sub(rf"\b{name}\b", f"%({name})s", body)
        p = led.conn.execute("EXPLAIN (ANALYZE, FORMAT JSON) " + body, {"term": "item", "moment": mid, "cap": 10_000},
                             prepare=False).fetchone()["QUERY PLAN"][0]["Plan"]
    # bounded by the records written by the moment, whichever bitmap leads: at this size the planner reads that one
    # alone; at six million records it ANDs the two (measured), never the word's matches alone
    assert uses_index(p, "records_created_id_idx"), p
    assert not seq_scans(p, "records") and not seq_scans(p, "status_history"), p


def test_a_replays_total_is_the_total_then(replay_led):
    """The corrected total equals a replay of every passage's status at the moment, as of `mid`, of the start and of
    now: the count `_active_where` gives, the definition the correction reads from the other end."""
    from receiptdb.ledger import _DF_CACHE, _active_where
    led, mid = replay_led
    first = led.conn.execute("SELECT min(created_at) - interval '1 second' AS t FROM records").fetchone()["t"]
    now = led.conn.execute("SELECT clock_timestamp() AS t").fetchone()["t"]
    for at in (mid, first, now):
        _DF_CACHE.clear()
        led._idf(["item"], at=at)
        params: dict = {}
        alive = _active_where(Policy(point_in_time=True, as_of=at), "r", params)
        replayed = led.conn.execute(f"SELECT count(*) AS n FROM records r WHERE r.fts IS NOT NULL AND {alive}",
                                    params).fetchone()["n"]
        assert _DF_CACHE[f"{led.schema()}\0at"][(at, ("",))][0] == replayed, at


def table_scans(led, table: str = "records") -> int:
    led.conn.execute("SELECT pg_stat_force_next_flush()")
    return led.conn.execute("SELECT seq_scan FROM pg_stat_user_tables WHERE schemaname = current_schema() AND relname = %s",
                            (table,)).fetchone()["seq_scan"]


def test_the_keyword_candidates_are_never_prepared(led):
    """The keyword candidates statement is planned for its values on every run: psycopg prepares a statement on its
    fifth run on a connection that prepares (session pooling, direct), and the generic plan Postgres may then reuse
    can't see the terms. On the 2026-12 servers (set ab) it halved hybrid searches at 32 workers. The lexeme lookup,
    the same search's other statement, is prepared: the check sees what this connection prepares.

    Both modes, the keyword searches last: with the search switches off (the PostgreSQL 16 floor leg) a hybrid search's
    vector half runs in a block whose ROLLBACK empties psycopg's cache, so nothing of a hybrid search is ever prepared
    there and the control found nothing (rc1-train's CI, 2026-12-01). A keyword search sends no block in either
    setting: six of them prepare the lookup, and would prepare the candidates statement were it left to psycopg."""
    assert led.conn.prepare_threshold is not None, "a connection that prepares"
    q = EMB.embed("shared topic3")
    many = Policy(principals=("group:many",))
    for mode in ("hybrid", "keyword"):
        for _ in range(6):
            assert led.search_hybrid("shared topic3", q, EMB.model, many, 5, mode=mode)
    prepared = [r["statement"].lstrip() for r in led.conn.execute(
        "SELECT statement FROM pg_prepared_statements WHERE name LIKE '\\_pg3\\_%'")]  # psycopg's own
    assert any(s.startswith("SELECT unnest(tsvector_to_array") for s in prepared), prepared
    assert not [s for s in prepared if s.startswith("WITH candidates")], prepared


def test_relabel_writes_labels_back_by_key(led):
    """The 2026-09-30 index audit (FB3-3): the soak's 27,000 relabels each hash-joined a full scan of `records` to
    the staged labels, because the staging temp table had no statistics. Analysed, the write-back looks each
    staged row up by key; a relabel never scans the table."""
    src = led.put_source("relabelled", "doc://relabel", {"trust": "verified", "license": "internal", "readers": ["*"]})
    led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"relabel item {i}", "inputs": [src],
                                     "transform": "split@1"} for i in range(8)]), EMB)
    before = table_scans(led)
    led.relabel("doc://relabel", {"readers": ["group:legal"]}, "plan")
    led.relabel("doc://relabel", {"readers": ["*"]}, "plan")
    assert table_scans(led) == before


def scans(node: dict, rel: str) -> int:
    """The sequential scans of `rel` in a plan."""
    own = node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == rel
    return own + sum(scans(c, rel) for c in node.get("Plans", []))


@pytest.mark.parametrize("generic", [False, True], ids=["custom plan", "generic plan"])
def test_a_staged_relabel_reads_and_writes_by_key(led, monkeypatch, generic):
    """M5-31: a relabel over the inline bound reads each batch's rows and parents by key and writes it back by key (the
    write-back names the batch's IDs: a probe saw the planner hash-join a scan of `records` to 20,000 staged rows of
    200,000), pages each level by the stage's (level, id) index, and its first walk stops at the bound. Here 24,000
    descendants (the corpus's chunks and embeddings) of about 36,000 records, in batches of 200; relabelled to the
    labels they have, so the fixture is unchanged."""
    from receiptdb import ledger as ledger_mod
    batch = 200  # 1 in 180 of the table: the batches of 20,000 in 10 million are 1 in 500
    with monkeypatch.context() as m:
        m.setattr(ledger_mod, "_inline_bound", lambda: 100)
        m.setattr(ledger_mod, "CASCADE_BATCH", batch)
        writes, cursor_execute = [], psycopg.Cursor.execute  # the write-back runs on a cursor
        m.setattr(psycopg.Cursor, "execute", lambda cur, q, p=None, **kw: (
            writes.append((str(q), p)) if str(q).lstrip().startswith("UPDATE records r SET trust") else None,
            cursor_execute(cur, q, p, **kw))[1])
        statements = captured(led, lambda l: l.relabel(PUBLIC, {"readers": ["group:many"]}, "plan"))
    walk, walk_params = one(statements, "LIMIT %(bound)s")
    assert rows_read(plan(led, walk, walk_params, generic=generic), "edges") <= 2 * 101, "the walk stops at the bound"
    page, page_params = one(statements, "AND id > %s ORDER BY id LIMIT %s")
    read, read_params = next((q, p) for q, p in statements if q.startswith("SELECT id, kind, status, own_labels, trust")
                             and len(p[0]) == batch)
    # The batch's read with current statistics (a cascade this size runs on an analysed table; with the fixture's
    # empty-table ones the planner believes `records` tiny). The parents' edges are read by `edges_pkey` the same way
    # at scale; on this fixture's small `edges` a scan is the planner's cheaper choice, so only `records` is held here.
    with led.conn.transaction(force_rollback=True):
        led.conn.execute("ANALYZE records")
        node = plan(led, read, read_params, generic=generic)
    assert not scans(node, "records") and rows_read(node, "records") <= batch + 10, node
    write, write_params = writes[0]
    assert write_params == (read_params[0],) and len(writes) >= 24_000 // batch  # each batch's, naming its IDs
    stage, labels = ledger_mod._stage("cascade"), ledger_mod._stage("labels")
    with led.conn.transaction(force_rollback=True):
        led.conn.execute(f"SET LOCAL plan_cache_mode = {'force_generic_plan' if generic else 'force_custom_plan'}")
        led.conn.execute(f"""INSERT INTO {labels} SELECT id, trust, license, license_rank, ai_generated, pii, origins, acl,
                                    subjects, valid_from, valid_to, egress, unknown_provenance
                             FROM records WHERE id = ANY(%s)""", read_params)
        led.conn.execute(f"ANALYZE {labels}")
        node = explain(led.conn, write, write_params, generic=generic)
        assert not scans(node, "records"), node
        led.conn.execute(f"INSERT INTO {stage} (id, pass, level) SELECT id, 1, 0 FROM records")
        led.conn.execute(f"ANALYZE {stage}")
        node = explain(led.conn, page, (0, "", batch), generic=generic)
        assert uses_index(node, f"{stage}_level") and rows_read(node, stage) <= batch, node


def index_buffers(node: dict, index: str, total: int = 0) -> int:
    """Shared buffers the scans of `index` read (hit or not), from EXPLAIN (ANALYZE, BUFFERS)."""
    if node.get("Index Name") == index:
        total += node.get("Shared Hit Blocks", 0) + node.get("Shared Read Blocks", 0)
    for child in node.get("Plans", []):
        total = index_buffers(child, index, total)
    return total


def test_a_restricted_search_after_a_batch_reads_no_pending_list(led):
    """M5-33, M5-43 (perf P24): with GIN's default `fastupdate = on` (migration 0027), the 2,000 restricted records
    a batch writes go to the ACL index's pending list, which every scan of the index reads whole until something
    merges it (autovacuum is off on this module's `records`): a restricted caller's filter-first search and
    selectivity count, which lead with this index's bitmap scan (the prefilter, `_acl_where`), would read it on
    every call. The batch writer merges it at its end, so the scan reads a few pages; with the merge skipped (a
    role that may not merge it), the same batch makes it read the list's pages too (the work this counts). Rolled
    back: the module's corpus is unchanged."""
    def scan_buffers() -> int:
        params: dict = {}
        where = " AND ".join(_acl_where(Policy(principals=("group:batch",)), "e", params, prefilter=True)[:1])
        with led.conn.transaction(force_rollback=True):
            led.conn.execute("SET LOCAL enable_seqscan = off")
            p = led.conn.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) SELECT count(*) FROM records e WHERE "
                                 + where, params).fetchone()["QUERY PLAN"][0]["Plan"]
        assert uses_index(p, "records_acl_principals_idx"), p
        return index_buffers(p, "records_acl_principals_idx")

    def batch(name: str) -> None:
        src = led.put_source(name, f"doc://{name}", {"trust": "verified", "license": "internal", "readers": ["group:batch"]})
        led.embed_many(led.derive_many([{"kind": "chunk", "payload": f"{name} item {i}", "inputs": [src],
                                         "transform": "split@1"} for i in range(1000)]), EMB)

    with led.conn.transaction(force_rollback=True):
        batch("batch")
        assert scan_buffers() <= 4  # the tree alone (2 here); 10, the design's bound, doesn't tell the two apart
        led._merges_acl = False  # as for a role refused `gin_clean_pending_list`
        try:
            batch("pending")
        finally:
            led._merges_acl = True
        listed = scan_buffers()  # 9 here
        led.conn.execute("SELECT gin_clean_pending_list('records_acl_principals_idx'::regclass)")
        assert listed >= scan_buffers() + 5  # the list's pages, gone once merged (3 here)


@pytest.fixture(scope="module", params=["small stage", "fan-out in corpus"])
def levels_led(request):
    """Two of P38's shapes (bench/levels.py), both analysed. The small stage at full size: a 20,500-record cascade
    beside a corpus whose `edges` is 50x it (about 1M edges), where records are reached at two depths, so the walk's
    levels fail their verification and C2 levels the stage. The fan-out in corpus at 7%: a 21,000-record cascade
    beside a corpus whose `edges` is 10x it, where the walk's levels stand, so the verification reads every in-stage
    edge and no early exit hides a scan (Fable's read of #268)."""
    from bench import levels
    try:
        ledger = Ledger.connect(schema="receipt_test_plans_levels")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    shape = request.param
    size = levels.build(ledger, shape, 1.0 if shape == "small stage" else 0.07)
    assert size["edges"] >= (49 if shape == "small stage" else 10) * size["cascade"]
    yield ledger, {**size, "shape": shape}
    ledger.close()


@pytest.mark.parametrize("generic", [False, True], ids=["custom plan", "generic plan"])
def test_the_staged_relabel_levels_by_index(levels_led, monkeypatch, generic):
    """P38 (the frontier form C2) and M5-54 (the levels at the walk): every statement of a staged relabel that joins
    the stage to `edges` reads `edges` by index and in proportion to the cascade, never a scan of `edges` (a NOT EXISTS
    over the whole analysed stage planned as an anti join reading all of it): each pass's statement a depth (the first
    pass's on the unanalysed stage, the confirming pass's with its anti join on the analysed one), the verification of
    the walk's levels, and, on the shape whose records are reached at two depths so the verification fails, the
    frontier's level 0 and each next level's; on the shape whose levels stand, the verification reads every in-stage
    edge, which pins its lateral (without the `OFFSET 0` it scanned `edges`). A 20k stage, `edges` 50x larger, both analysed; explained inside the relabel's
    transaction (the stage as it is at that statement) and rolled back to a savepoint, at Postgres's default work_mem
    (4 MB) and the tuned pass's (32 MB)."""
    from bench import levels
    from receiptdb import ledger as ledger_mod
    led, size = levels_led
    plans: list[tuple[str, str, dict]] = []
    execute = led.conn.execute

    def explaining(query, params=None, **kw):
        q = query if isinstance(query, str) else query.as_string(led.conn)
        name = ("level 0" if "SET level = 0" in q else "next level" if "SET level = %(next)s" in q
                else "walk" if q.lstrip().startswith("INSERT") and "edges" in q
                else "verification" if "SELECT EXISTS" in q and "c.level <= p.level" in q else None)
        if name:
            for work_mem in ("4MB", "32MB"):
                execute("SAVEPOINT p38_plan")
                execute(f"SET LOCAL work_mem = '{work_mem}'")
                execute(f"SET LOCAL plan_cache_mode = {'force_generic_plan' if generic else 'force_custom_plan'}")
                node = explain(led.conn, q, params, generic=generic, execute=execute)
                execute("ROLLBACK TO SAVEPOINT p38_plan")
                plans.append((name, work_mem, node))
        return execute(query, params, **kw)

    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 100)
    monkeypatch.setattr(led.conn, "execute", explaining)
    led.relabel(levels.URI, {"readers": ["group:plan"] if generic else ["group:plan2"]}, "plan")
    monkeypatch.setattr(led.conn, "execute", execute)
    assert {name for name, _, _ in plans} == ({"walk", "verification", "level 0", "next level"}
                                              if size["shape"] == "small stage" else {"walk", "verification"}), plans
    assert len([p for p in plans if p[0] == "walk"]) >= 2 * 2 * 3, plans  # two passes, each at least 3 depths
    for name, work_mem, node in plans:
        assert not scans(node, "edges"), (name, work_mem, node)
        assert rows_read(node, "edges") <= 4 * size["cascade"], (name, work_mem, rows_read(node, "edges"))
