-- ReceiptDB schema: the idempotent baseline, frozen at its 0.4 shape (ADR-0003). It is applied in full
-- on a fresh database and on an upgrade; a start against an up-to-date schema runs one query and no DDL
-- (receiptdb/migrate.py). Changes after 0.4 go in migrations/NNNN_*.sql, never here.
-- Every row in `records` is immutable except for `status`/`status_reason`.
CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public;

CREATE TABLE IF NOT EXISTS records (
    id              text PRIMARY KEY,          -- sha256 of (kind, payload, inputs, transform, model)
    kind            text NOT NULL,             -- source | chunk | memory | summary | embedding | answer | ...
    payload         text NOT NULL,
    uri             text,                      -- set for sources
    transform       text NOT NULL,             -- e.g. 'chunker:paragraph@1', 'embed:hash-bow@v1'
    own_labels      jsonb NOT NULL DEFAULT '{}',
    -- effective labels, computed by the label algebra at write time
    trust           smallint NOT NULL,
    license         text NOT NULL,
    license_rank    smallint NOT NULL,
    ai_generated    boolean NOT NULL,
    pii             boolean NOT NULL,
    origins         text[] NOT NULL,
    status          text NOT NULL DEFAULT 'active',
    status_reason   text,
    embedding_model text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    -- Allowed statuses. Databases from before 0.4 get the current list from migration 0002; a new
    -- status needs a migration that rebuilds this constraint.
    CONSTRAINT records_status_check
        CHECK (status IN ('active', 'retracted', 'stale', 'superseded', 'erased', 'quarantined'))
);

-- Data subjects the content is about (inherited by everything derived), for erasure requests.
ALTER TABLE records ADD COLUMN IF NOT EXISTS subjects text[] NOT NULL DEFAULT '{}';
-- (Lookups by subject: records_subjects_present_idx, migration 0006.)

-- Validity window (inherited as the intersection of the inputs' windows). NULL = unbounded.
ALTER TABLE records ADD COLUMN IF NOT EXISTS valid_from timestamptz;
ALTER TABLE records ADD COLUMN IF NOT EXISTS valid_to timestamptz;

-- When the status last changed (retract, supersede, stale, erase), for audit timelines.
ALTER TABLE records ADD COLUMN IF NOT EXISTS status_changed_at timestamptz;

-- A source's identity is (URI, content). The content's own hash is kept so erased text can be
-- refused at any URI (it survives erasure, like the ID it replaces). NULL for sources written by
-- versions before 0.2, whose ID was the content hash alone.
ALTER TABLE records ADD COLUMN IF NOT EXISTS content_hash text;
CREATE INDEX IF NOT EXISTS records_content_hash_idx ON records (content_hash) WHERE content_hash IS NOT NULL;
-- Only sources carry a URI, and every lookup by URI says `kind = 'source'`.
CREATE INDEX IF NOT EXISTS records_source_uri_idx ON records (uri) WHERE kind = 'source';
-- Lookups by document (list_records(uri=), audits by source, erasure by URI) and newest-first listings.
CREATE INDEX IF NOT EXISTS records_origins_idx ON records USING gin (origins);
-- (Newest-first listings: records_created_id_idx, migration 0004.)
-- Reusing a vector already computed for identical text (embed, embed_many) looks records up by payload.
CREATE INDEX IF NOT EXISTS records_payload_md5_idx ON records (md5(payload)) WHERE kind NOT IN ('source', 'embedding');
-- (Answers by period, the audit export and reports: records_answers_created_id_idx, migration 0004.)
-- (Follow-ups: status_history_followups_idx, migration 0008; no index on `records` may reference status
-- columns, so that status changes are HOT updates.)

-- Derivatives invalidated by a change to one of their inputs, waiting to be rebuilt from the rest.
CREATE TABLE IF NOT EXISTS rederive_queue (
    record_id   text PRIMARY KEY REFERENCES records (id),
    reason      text NOT NULL,
    state       text NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'done', 'skipped', 'failed')),
    result_id   text REFERENCES records (id),
    error       text,
    enqueued_at timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS rederive_pending_idx ON rederive_queue (enqueued_at) WHERE state = 'pending';
-- A worker's claim on a pending item (see Ledger.pending_rederive(claim=True)); it lapses after its lease.
ALTER TABLE rederive_queue ADD COLUMN IF NOT EXISTS claim_token text;
ALTER TABLE rederive_queue ADD COLUMN IF NOT EXISTS claimed_until timestamptz;

-- Effective access: a conjunction of clauses, each a list of principals (see labels.py). [] = everyone.
ALTER TABLE records ADD COLUMN IF NOT EXISTS acl jsonb NOT NULL DEFAULT '[]';
-- Where the content may be sent (model providers, regions), as clauses like acl. [] = anywhere.
ALTER TABLE records ADD COLUMN IF NOT EXISTS egress jsonb NOT NULL DEFAULT '[]';
-- Every principal named anywhere in a record's access, for an indexable prefilter: a caller can read
-- a restricted record only if it names at least one of their principals (the exact check follows).
CREATE OR REPLACE FUNCTION receiptdb_acl_principals(acl jsonb) RETURNS text[] AS $$
    SELECT coalesce(array_agg(DISTINCT p), '{}') FROM jsonb_array_elements(acl) c, jsonb_array_elements_text(c) p
$$ LANGUAGE sql IMMUTABLE PARALLEL SAFE;
CREATE INDEX IF NOT EXISTS records_acl_principals_idx ON records USING gin (receiptdb_acl_principals(acl))
    WHERE acl <> '[]'::jsonb;
CREATE INDEX IF NOT EXISTS records_public_idx ON records (id) WHERE acl = '[]'::jsonb;

-- Free-form metadata carried alongside a record (not part of its identity or labels).
ALTER TABLE records ADD COLUMN IF NOT EXISTS meta jsonb NOT NULL DEFAULT '{}';
-- Document parts are looked up by source and document (supersede_parts, retract_parts).
CREATE INDEX IF NOT EXISTS records_part_source_idx ON records ((meta->>'source')) WHERE kind = 'part';
CREATE INDEX IF NOT EXISTS records_part_doc_idx ON records ((meta->>'doc')) WHERE kind = 'part';
-- Memories are looked up by user (meta.user_id).
CREATE INDEX IF NOT EXISTS records_memory_meta_idx ON records USING gin (meta jsonb_path_ops) WHERE kind = 'memory';

-- (Embeddings by model: records_embedding_model_only_idx, migration 0008, without `status`.)
-- Indexes this baseline no longer creates (dropped by migration 0003 after the 2026-09-30 index audit,
-- the index audit of 2026-09-30): records_uri_idx (a copy of records_source_uri_idx) and
-- records_transform_idx (mark_stale reads the table once instead). A statement a migration drops must
-- leave the baseline too, or the baseline recreates it on the next migration.

-- Derivation DAG: child was derived from parent.
CREATE TABLE IF NOT EXISTS edges (
    child  text NOT NULL REFERENCES records (id),
    parent text NOT NULL REFERENCES records (id),
    PRIMARY KEY (child, parent)
);
CREATE INDEX IF NOT EXISTS edges_parent_idx ON edges (parent);

-- Append-only audit log.
CREATE TABLE IF NOT EXISTS events (
    id        bigserial PRIMARY KEY,
    at        timestamptz NOT NULL DEFAULT now(),
    op        text NOT NULL,
    record_id text,
    detail    jsonb NOT NULL DEFAULT '{}'
);

-- The writing transaction, so the change feed can order events safely: IDs are handed out at insert,
-- not at commit (existing rows share the upgrading transaction's ID and keep their order).
ALTER TABLE events ADD COLUMN IF NOT EXISTS txid xid8 NOT NULL DEFAULT pg_current_xact_id();
-- Erasure replaces an erased URI in earlier events with its hash, and redacts the reasons of earlier
-- events about the erased records: by record, by URI and by the IDs an event lists, each through an
-- index, so an erasure never reads the whole log (issue hunt H-007).
CREATE INDEX IF NOT EXISTS events_uri_idx ON events ((detail->>'uri')) WHERE detail ? 'uri';
CREATE INDEX IF NOT EXISTS events_record_idx ON events (record_id) WHERE record_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS events_ids_idx ON events USING gin ((detail->'ids')) WHERE detail ? 'ids';

CREATE TABLE IF NOT EXISTS settings (
    key   text PRIMARY KEY,
    value text NOT NULL
);

-- Vectors live apart from `records` so that status changes (retract, supersede, stale), which
-- update `records`, never cause HNSW index maintenance. One row per embedding record.
CREATE TABLE IF NOT EXISTS vectors (
    id        text PRIMARY KEY REFERENCES records (id),
    model     text NOT NULL,
    embedding vector NOT NULL
);

-- Keyword search (hybrid search's second signal). Only the passages search returns are indexed:
-- not whole documents (large, and never returned), document versions or embeddings. Erasure
-- empties the payload, and with it the index entry. Sealed (encrypted) payloads index as noise
-- and simply aren't found by keyword.
ALTER TABLE records ADD COLUMN IF NOT EXISTS fts tsvector GENERATED ALWAYS AS (
    CASE WHEN kind IN ('source', 'part', 'embedding') THEN NULL
         ELSE to_tsvector('english', left(payload, 200000)) END) STORED;
-- (Keyword search: records_fts_live_idx and records_fts_retired_idx, migrations 0038 and 0039.)

-- What replaced a superseded version: a source by its new version, or a document part (paragraph,
-- page) by the new version's parts. Derived records' replacements are resolved through the graph
-- (see Ledger.current_versions), so re-derivation can rebuild on the current version.
CREATE TABLE IF NOT EXISTS supersessions (
    old_id text NOT NULL,
    new_id text NOT NULL,
    at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (old_id, new_id)
);
CREATE INDEX IF NOT EXISTS supersessions_new_idx ON supersessions (new_id);

-- Legal holds: content under a hold is kept through erasure and retention until the hold is released.
-- A hold covers a source URI (every version, and everything derived from it, through `origins`) or a
-- data subject (everything about them, through `subjects`). A released hold's subject is kept only as
-- its hash.
CREATE TABLE IF NOT EXISTS holds (
    id             text PRIMARY KEY,
    matter         text NOT NULL,
    uri            text,
    subject        text,
    reason         text NOT NULL,
    placed_by      text,
    placed_at      timestamptz NOT NULL DEFAULT now(),
    released_at    timestamptz,
    release_reason text,
    CHECK ((uri IS NULL) <> (subject IS NULL))
);
CREATE INDEX IF NOT EXISTS holds_active_idx ON holds (id) WHERE released_at IS NULL;

-- Approved answers (meta.approval): listed by approvals(), served by the cache with approved_only.
CREATE INDEX IF NOT EXISTS records_approved_idx ON records (id) WHERE kind = 'answer' AND meta ? 'approval';

-- Status history, for point-in-time replay (Policy(point_in_time=True)): every status change, recorded
-- by a trigger so no code path (or older ReceiptDB) can miss one. The function names this schema's
-- table directly, so it never depends on the caller's search_path.
CREATE TABLE IF NOT EXISTS status_history (
    seq        bigserial PRIMARY KEY,  -- orders changes made in one transaction (same `at`)
    record_id  text NOT NULL,
    old_status text NOT NULL,
    new_status text NOT NULL,
    reason     text,
    at         timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS status_history_record_idx ON status_history (record_id, at);
-- (The trigger that writes status_history: receiptdb_status_history_v2, migration 0008; changes by time:
-- status_history_at_idx, migration 0043.)

-- Sealed vectors (Enterprise crypto-shredding with RECEIPTDB_SEAL_VECTORS=on; see Ledger.seal_vectors).
-- vector_store is the durable copy of every vector: sealed under its subjects' keys when it has any,
-- as text otherwise. `vectors`, which search uses, is then UNLOGGED: kept out of the WAL, physical
-- backups and streaming replicas, and rebuilt from here after a crash, failover or restore, when a
-- vector whose subject was erased (its key destroyed) can no longer be opened and stays gone.
CREATE TABLE IF NOT EXISTS vector_store (
    id    text PRIMARY KEY REFERENCES records (id),
    model text NOT NULL,
    data  text NOT NULL
);
-- One row while `vectors` is complete. Unlogged too, so a crash or failover empties both together.
CREATE UNLOGGED TABLE IF NOT EXISTS vectors_ready (ok boolean PRIMARY KEY);
