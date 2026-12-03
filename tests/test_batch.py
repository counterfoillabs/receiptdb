"""derive_many: same rules as derive, in one transaction."""

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, ReceiptError, TaintedInputError

EMB = HashEmbedder()


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_batch")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def test_batch_matches_single_writes(led):
    src = led.put_source("doc", "doc://1", {"trust": "low", "license": "cc-by-nc"})
    single_chunk = led.derive("chunk", "alpha", [src], "split@1")
    single_emb = led.put_embedding(single_chunk, EMB.embed("alpha"), EMB.model)

    items = [{"kind": "chunk", "payload": t, "inputs": [src], "transform": "split@1"} for t in ("alpha", "beta", "gamma")]
    chunk_ids = led.derive_many(items)
    assert chunk_ids[0] == single_chunk  # same identity as derive(); existing records are skipped
    emb_ids = led.derive_many([
        {"kind": "embedding", "payload": "", "inputs": [c], "transform": f"embed:{EMB.model}",
         "embedding": EMB.embed(t), "embedding_model": EMB.model}
        for c, t in zip(chunk_ids, ("alpha", "beta", "gamma"))
    ])
    assert emb_ids[0] == single_emb
    row = led.get(chunk_ids[1])
    assert (row["trust"], row["license"]) == (1, "cc-by-nc")  # labels inherited as with derive()
    assert {h.payload for h in led.search("beta", EMB, k=3)} == {"alpha", "beta", "gamma"}
    assert led.retract("doc://1", "x").by_kind == {"source": 1, "chunk": 3, "embedding": 3}


def test_batch_items_can_depend_on_earlier_items(led):
    src = led.put_source("doc", "doc://2", {"trust": "verified", "license": "internal"})
    from receiptdb.ledger import record_id
    chunk = record_id("chunk", "text", [src], "split@1", None)
    ids = led.derive_many([
        {"kind": "chunk", "payload": "text", "inputs": [src], "transform": "split@1"},
        {"kind": "memory", "payload": "fact", "inputs": [chunk], "transform": "extract@1", "labels": {"ai_generated": True}},
    ])
    assert ids[0] == chunk and led.get(ids[1])["ai_generated"]


def test_batch_is_all_or_nothing(led):
    src = led.put_source("doc", "doc://3", {"trust": "verified", "license": "internal"})
    led.retract("doc://3", "bad")
    with pytest.raises(TaintedInputError):
        led.derive_many([{"kind": "chunk", "payload": "x", "inputs": [src], "transform": "split@1"}])
    ok = led.put_source("doc4", "doc://4", {"trust": "verified", "license": "internal"})
    with pytest.raises(ReceiptError):
        led.derive_many([
            {"kind": "chunk", "payload": "fine", "inputs": [ok], "transform": "split@1"},
            {"kind": "chunk", "payload": "broken", "inputs": ["nope"], "transform": "split@1"},
        ])
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE kind = 'chunk'").fetchone()["n"] == 0


# M5-35 (P30): derive_many combines each distinct (own labels, parents' labels) once a batch, with its ACL's and
# egress's JSON. The tests count `combine` (PC-3) and hold every row to what the per-item `combine` gives.

def _counting_combine(monkeypatch):
    from receiptdb import ledger
    calls = []
    real = ledger.combine

    def combine(own, parents):
        calls.append((own, tuple(parents)))
        return real(own, parents)
    monkeypatch.setattr(ledger, "combine", combine)
    return calls


def _recording_rows(monkeypatch):
    """The rows derive_many's COPY writes into the records stage, as the 22-tuples it builds."""
    rows = []
    real = psycopg.Copy.write_row

    def write_row(self, row):
        if len(row) == 22:
            rows.append(row)
        return real(self, row)
    monkeypatch.setattr(psycopg.Copy, "write_row", write_row)
    return rows


def _chunks_and_embeddings(src, n):
    chunks = [{"kind": "chunk", "payload": f"passage {i}", "inputs": [src], "transform": "split@1"} for i in range(n)]
    from receiptdb.ledger import record_id
    embs = [{"kind": "embedding", "payload": "", "inputs": [record_id("chunk", c["payload"], [src], "split@1", None)],
             "transform": f"embed:{EMB.model}", "embedding": EMB.embed(c["payload"]), "embedding_model": EMB.model}
            for c in chunks]
    return chunks + embs


def _assert_rows_are_per_item(led, items, ids, rows, detected=None):
    """Every written row's labels equal `combine` for that item alone, its JSON columns byte-equal to json.dumps of
    the same values; parents from the database or, within the batch, from the expectation for the earlier item."""
    import json
    from receiptdb.labels import combine
    from receiptdb.ledger import _derived_own, _labels
    detected = detected or {}
    by_id = {r[0]: r for r in rows}
    expected = {}
    for it, rid in zip(items, ids):
        if rid in expected or rid not in by_id:
            continue
        parents = []
        for i in sorted(set(it["inputs"])):
            if i in expected:
                parents.append(expected[i])
            else:
                parents.append(_labels(led.conn.execute("SELECT * FROM records WHERE id = %s", (i,)).fetchone()))
        own = led._writing(it.get("labels")) if led.access is not None else it.get("labels")
        eff = expected[rid] = combine(_derived_own(own, detected.get(rid)), parents)
        r = by_id[rid]
        assert r[4] == json.dumps(own or {}) and r[16] == json.dumps(it.get("meta") or {}), rid
        # a detection's own dict isn't the caller's to see byte for byte (the stored jsonb reorders it): its values
        assert (json.loads(r[21]) == detected[rid]) if detected.get(rid) else r[21] == "{}", rid
        assert (r[5], r[6], r[7], r[8], r[9]) == (eff.trust, eff.license, eff.license_rank, eff.ai_generated, eff.pii)
        assert (r[10], r[12], r[13], r[14], r[20]) == (list(eff.origins), list(eff.subjects), eff.valid_from,
                                                       eff.valid_to, eff.unknown_provenance)
        assert r[11] == json.dumps([list(c) for c in eff.acl]) and r[19] == json.dumps([list(c) for c in eff.egress])
    assert set(expected) == set(by_id)


def test_a_batch_combines_each_label_set_once(led, monkeypatch):
    src = led.put_source("a document", "doc://memo", {"trust": "verified", "license": "internal",
                                                      "readers": ["group:eng"]})
    calls = _counting_combine(monkeypatch)
    rows = _recording_rows(monkeypatch)
    items = _chunks_and_embeddings(src, 1000)
    ids = led.derive_many(items)
    # One: the chunks inherit the source's labels unchanged, so their embeddings' (own, parents) is the chunks' own
    # key, `Labels` compared by value. (The design counted two; one key, one combine, is the memo's whole rule.)
    assert len(rows) == 2000 and len(calls) == 1
    _assert_rows_are_per_item(led, items, ids, rows)


def test_a_batch_writes_the_labels_each_item_would_get_alone(led, monkeypatch):
    """Items whose parents differ, or whose own labels do, or which carry a detection, each get their own combine."""
    from receiptdb.pii import Finding, PiiDetector
    import re

    def analyze(texts):
        return [[Finding("EMAIL_ADDRESS", m.start(), m.end(), 1.0) for m in re.finditer(r"[\w.]+@[\w.]+", t)]
                for t in texts]
    a = led.put_source("doc a", "doc://a", {"trust": "verified", "license": "internal", "readers": ["group:a"],
                                            "egress": ["anthropic"]})
    b = led.put_source("doc b", "doc://b", {"trust": "medium", "license": "public", "readers": ["group:b"],
                                            "egress": ["local", "openai"], "subjects": ["person:carol@example.com"]})
    ref = led.put_source_ref("wiki://ref", {"trust": "verified", "license": "internal"})
    led.scanners = [PiiDetector(analyze=analyze, destination="local")]
    from receiptdb.ledger import record_id
    rid = lambda kind, payload, inputs, t="split@1": record_id(kind, payload, sorted(set(inputs)), t, None)  # noqa: E731
    part = rid("part", "", [ref], "page@1")
    a1, a2, b1 = rid("chunk", "a one", [a]), rid("chunk", "a two", [a]), rid("chunk", "b one", [b])
    items = [
        {"kind": "chunk", "payload": "a one", "inputs": [a], "transform": "split@1"},
        {"kind": "chunk", "payload": "a two", "inputs": [a], "transform": "split@1", "meta": {"page": 2}},
        {"kind": "chunk", "payload": "b one", "inputs": [b], "transform": "split@1"},
        {"kind": "chunk", "payload": "b own", "inputs": [b], "transform": "split@1", "labels": {"trust": "low"}},
        {"kind": "chunk", "payload": "b own too", "inputs": [b], "transform": "split@1", "labels": {"trust": "low"}},
        {"kind": "part", "payload": "", "inputs": [ref], "transform": "page@1"},
        {"kind": "chunk", "payload": "mail bob@example.com", "inputs": [part], "transform": "split@1"},
        # the same (own labels, parents) as the part, without a detection: it must not get the part's PII
        {"kind": "part", "payload": "", "inputs": [ref], "transform": "page@2"},
        {"kind": "summary", "payload": "a and b", "inputs": [a1, b1], "transform": "sum@1"},
        {"kind": "summary", "payload": "a alone", "inputs": [a1, a2], "transform": "sum@1"},
        {"kind": "chunk", "payload": "a one", "inputs": [a], "transform": "split@1"},  # the same item again
    ]
    calls = _counting_combine(monkeypatch)
    rows = _recording_rows(monkeypatch)
    ids = led.derive_many(items)
    detected = {part: led.get(part)["detected"]}
    assert detected[part].get("pii") is True  # the part's screen raised PII: its combine isn't memoised
    # a's two chunks share one; b's plain chunk, b's two with own trust, the part, its chunk, the other part, the two
    # summaries
    assert len(calls) == 8 and len(rows) == 10
    _assert_rows_are_per_item(led, items, ids, rows, detected)


def test_a_batch_under_a_label_floor_combines_once_per_label_set(led, monkeypatch):
    """A key with a label floor gives every item own labels (the floor, tightened in): the memo is keyed on them and
    the parents, so the batch still combines once per distinct pair, not once an item."""
    from receiptdb.ledger import Access
    led.access = Access(principals=("group:eng",), labels_floor={"readers": ["group:eng"], "egress": ["local"]})
    src = led.put_source("a document", "doc://floor", {"trust": "verified", "license": "internal"})
    other = led.put_source("another", "doc://floor/2", {"trust": "verified", "license": "internal", "pii": True})
    calls = _counting_combine(monkeypatch)
    rows = _recording_rows(monkeypatch)
    items = _chunks_and_embeddings(src, 1000) + _chunks_and_embeddings(other, 10)
    ids = led.derive_many(items)
    assert len(rows) == 2020 and len(calls) == 2  # one a source: as without the floor, the chunks' labels are its own
    assert all(own for own, _ in calls)  # the floor made them own labels
    _assert_rows_are_per_item(led, items, ids, rows)


def _one_item_writes(led):
    """Every scenario of M5-29's one-item write, in order, each a `derive_many` of one new record (or none: the
    restore), on `led`."""
    import random
    import struct
    q = {"trust": "verified", "license": "internal"}
    src = led.put_source("doc", "doc://one", {**q, "readers": ["group:eng"], "egress": ["local"]})
    personal = led.put_source("about carol", "doc://carol", {**q, "subjects": ["person:carol@example.com"]})
    held = led.put_source("held doc", "doc://held", q)
    led.quarantine("doc://held", "review")
    half = lambda bits: struct.unpack(">e", struct.pack(">H", bits))[0]  # noqa: E731
    edges = [65504.0, -65504.0, half(0x0001), -half(0x0001), half(0x03FF), half(0x0400),  # max, subnormals
             1 + 2**-11, 1 + 3 * 2**-11, 2**-25, 3 * 2**-25, -(1 + 2**-11), 0.0, -0.0]  # ties to even, half a step
    rng = random.Random(29)
    out = []
    for i in range(200):
        vec = [rng.choice(edges) if rng.random() < 0.3 else rng.uniform(-2, 2) for _ in range(16)]
        parent = (src, personal, held)[i % 3]
        chunk = led.derive_many([{"kind": "chunk", "payload": f"text {i}", "inputs": [parent], "transform": "split@1",
                                  "meta": {"n": i} if i % 2 else None,
                                  "labels": {"trust": "low"} if i % 5 == 0 else None}])[0]
        out.append(chunk)
        out.append(led.derive_many([{"kind": "embedding", "payload": "", "inputs": [chunk], "transform": "embed:r@16",
                                     "embedding": vec, "embedding_model": "r@16"}])[0])
    led.retract_ids([out[0]], "gone")  # a restore writes nothing new: the same rows either way
    out.append(led.derive_many([{"kind": "chunk", "payload": "text 0", "inputs": [src], "transform": "split@1",
                                 "labels": {"trust": "low"}}], restore=True)[0])
    return out


def _written(led):
    """Everything a write leaves, but its clocks."""
    rows = lambda sql: [tuple(r.values()) for r in led.conn.execute(sql)]  # noqa: E731
    clocks = {"created_at", "status_changed_at"}
    cols = [r["column_name"] for r in led.conn.execute(
        "SELECT column_name FROM information_schema.columns WHERE table_schema = current_schema() "
        "AND table_name = 'records' ORDER BY ordinal_position") if r["column_name"] not in clocks]
    return {"records": rows(f"SELECT {', '.join(cols)} FROM records ORDER BY id"),
            "edges": rows("SELECT * FROM edges ORDER BY child, parent"),
            "vectors": rows("SELECT id, model, embedding::text, halfvec_send(embedding), retired FROM vectors ORDER BY id"),
            "events": rows("SELECT op, record_id, detail FROM events ORDER BY id"),
            "settings": rows("SELECT key, value FROM settings WHERE key = 'active_embedding_model'")}


def test_a_one_item_batch_writes_what_the_staged_path_writes(monkeypatch):
    """M5-29's scenario 3: a batch of one new record is one statement from parameters, not staging tables; every
    column it writes, the vector's bytes and the event's detail are what the staged path writes for the same item:
    halfvec's rounding edges (ties, subnormals, ±65504), a quarantined input, own labels, meta, subjects, a restore."""
    import receiptdb.ledger as ledger_mod
    paths = []
    one, staged = ledger_mod.Ledger._write_one, ledger_mod.Ledger._write_staged
    monkeypatch.setattr(ledger_mod.Ledger, "_write_one", lambda self, *a: paths.append("one") or one(self, *a))
    monkeypatch.setattr(ledger_mod.Ledger, "_write_staged", lambda self, *a: paths.append("staged") or staged(self, *a))
    written = {}
    for schema, limit in (("receipt_test_batch_one", 1), ("receipt_test_batch_staged", 0)):
        try:
            led = Ledger.connect(schema=schema)
        except psycopg.OperationalError:
            pytest.skip("Postgres not running; `make up`")
        try:
            led.init_schema(reset=True)
            paths.clear()
            with monkeypatch.context() as m:
                m.setattr(ledger_mod, "ONE_STATEMENT_WRITES", limit)
                ids = _one_item_writes(led)
            assert paths == ["one" if limit else "staged"] * 400, schema
            written[schema] = (ids, _written(led))
        finally:
            led.close()
    (ids_one, one_rows), (ids_staged, staged_rows) = written.values()
    assert ids_one == ids_staged
    assert one_rows["records"] and any(r for r in one_rows["records"] if "quarantined" in r)
    assert one_rows["settings"]
    for table in ("records", "edges", "vectors", "events", "settings"):
        assert one_rows[table] == staged_rows[table], table


def test_a_batch_write_merges_the_acl_index_pending_list(led):
    """M5-43 (perf P24): with the ACL index's pending list on (migration 0027), each batch write merges it when it
    ends, so a restricted search right after reads the tree alone: `put_sources`, `derive_many`, `embed_many` (through
    it) and a relabel's cascade. A single write (`put_source`, `derive`, a one-item batch) leaves its entries to the
    next merge."""
    from tests.helpers import gin_pending_pages
    restricted = {"trust": "verified", "license": "internal", "readers": ["group:few"]}
    src = led.put_source("one", "doc://single", restricted)
    singles = [led.derive("chunk", f"single {i}", [src], "split@1") for i in range(100)]
    led.derive_many([{"kind": "chunk", "payload": "a batch of one", "inputs": [src], "transform": "split@1"}])
    assert gin_pending_pages(led) > 0  # single writes: not merged
    led.put_sources([{"uri": f"doc://batch/{i}", "text": f"batch source {i}", "labels": restricted} for i in range(50)])
    assert gin_pending_pages(led) == 0  # the batch merged its entries and the singles' before it
    for i in range(100):
        led.derive("chunk", f"more {i}", [src], "split@1")
    assert gin_pending_pages(led) > 0
    chunks = led.derive_many([{"kind": "chunk", "payload": f"batch {i}", "inputs": [src], "transform": "split@1"}
                              for i in range(100)])
    assert gin_pending_pages(led) == 0
    for c in singles:
        led.embed(c, EMB)
    assert gin_pending_pages(led) > 0
    led.embed_many(chunks, EMB)
    assert gin_pending_pages(led) == 0
    for i in range(100):
        led.derive("chunk", f"last {i}", [src], "split@1")
    assert gin_pending_pages(led) > 0
    led.relabel("doc://single", {"readers": ["group:fewer"]}, reason="M5-43: the cascade rewrites every ACL")
    assert gin_pending_pages(led) == 0


def test_a_role_that_may_not_merge_the_pending_list_leaves_it_to_autovacuum(led, caplog, monkeypatch):
    """M5-43: `gin_clean_pending_list` needs the index's owner. The merge's statement checks that first, so a role
    that isn't leaves the caller's transaction usable; the answer is kept for the process by database, role and
    schema, so it is logged once and not asked again, by this ledger or the next one the server builds for a request
    (counted by statement). `acl_index_owner`, which `receipt config check` reads, says the same."""
    import logging
    import uuid

    from psycopg import sql

    from receiptdb import ledger as ledger_mod
    role = f"receipt_test_plain_{uuid.uuid4().hex[:8]}"
    key = ledger_mod._acl_owned_key(led.conn, led.schema())
    try:
        with led.conn.transaction(force_rollback=True):  # the role and its grant go with it
            led.conn.execute(f"CREATE ROLE {role} NOSUPERUSER NOLOGIN")
            led.conn.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(sql.Identifier(led.schema()),
                                                                              sql.Identifier(role)))
            led.conn.execute(f"SET LOCAL ROLE {role}")
            assert ledger_mod.acl_index_owner(led.conn, led.schema())["owns"] is False
            ledger_mod._ACL_INDEX_OWNED.pop(key, None)
            with caplog.at_level(logging.WARNING, logger="receiptdb.ledger"):
                led._merge_acl_pending_list()
                again = Ledger(led.conn, led.schema())  # as the server's next request
                seen, execute = [], led.conn.execute
                monkeypatch.setattr(led.conn, "execute", lambda q, *a, **k: (seen.append(q), execute(q, *a, **k))[1])
                again._merge_acl_pending_list()
                monkeypatch.undo()
            assert seen == [], seen  # nothing asked: the process remembers
            assert led.conn.execute("SELECT 1 AS one").fetchone()["one"] == 1  # the transaction is still usable
            assert len(caplog.records) == 1, caplog.records
            assert f"role {role} doesn't own" in caplog.records[0].getMessage(), caplog.records
    finally:
        ledger_mod._ACL_INDEX_OWNED.pop(key, None)
    assert ledger_mod.acl_index_owner(led.conn, led.schema())["owns"] is True


def test_ownership_revoked_after_a_merge_is_logged_once(led, caplog):
    """M5-43: a role remembered as the owner (it merged) that stops being one is logged then too, once."""
    import logging
    import uuid

    from psycopg import sql

    from receiptdb import ledger as ledger_mod
    role = f"receipt_test_plain_{uuid.uuid4().hex[:8]}"
    key = ledger_mod._acl_owned_key(led.conn, led.schema())
    try:
        led._merge_acl_pending_list()
        assert ledger_mod._ACL_INDEX_OWNED[key] is True
        with led.conn.transaction(force_rollback=True):
            led.conn.execute(f"CREATE ROLE {role} NOSUPERUSER NOLOGIN")
            led.conn.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(sql.Identifier(led.schema()),
                                                                              sql.Identifier(role)))
            led.conn.execute(f"SET LOCAL ROLE {role}")  # as ownership revoked: the same key, no longer the owner
            with caplog.at_level(logging.WARNING, logger="receiptdb.ledger"):
                led._merge_acl_pending_list()
                led._merge_acl_pending_list()
            assert ledger_mod._ACL_INDEX_OWNED[key] is False
            assert len(caplog.records) == 1 and f"role {role} doesn't own" in caplog.records[0].getMessage()
    finally:
        ledger_mod._ACL_INDEX_OWNED.pop(key, None)
