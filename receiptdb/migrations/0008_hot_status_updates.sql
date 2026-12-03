-- 0.5: status changes become HOT updates (roadmap M2-15, perf lever P3, 2026-10-01; migration 0008). Postgres updates a row in
-- place, touching no index, only when no column any index on the table references changes (partial-index
-- predicates included) and the page has room. Retract, supersede, quarantine, release and restore change
-- `status`, `status_reason` and `status_changed_at`, which two indexes referenced, so none was HOT and every
-- one rewrote an entry in each of `records`' indexes.
--
-- Follow-ups (answers whose sources changed, newest change first: issue hunt H-008) are now found through
-- status_history, which the status trigger writes anyway: it records each change's `kind`, and a partial
-- index holds the answers' changes to superseded or retracted. History written before this migration gets
-- its `kind` for answers (through the answers index, so the cost follows the number of answers).
-- Embeddings by model are indexed without `status` (the queries using it filter on status themselves, and
-- most embeddings are active). `records` keeps its fillfactor (100): a cascade updates every row of a page at
-- once, so most of a retraction is HOT only with half of each page free (fillfactor 50: -48% retraction time
-- at 200k descendants, the heap +110%, measured), which is a deployment's choice (docs/deployment.md);
-- without it, scattered status changes still become HOT in the space VACUUM frees.
ALTER TABLE status_history ADD COLUMN IF NOT EXISTS kind text;
DO $$
BEGIN
    EXECUTE format($f$
        CREATE OR REPLACE FUNCTION %1$I.receiptdb_status_history_v2() RETURNS trigger AS $body$
        BEGIN
            INSERT INTO %1$I.status_history (record_id, kind, old_status, new_status, reason, at)
            VALUES (NEW.id, NEW.kind, OLD.status, NEW.status, NEW.status_reason, coalesce(NEW.status_changed_at, now()));
            RETURN NULL;
        END $body$ LANGUAGE plpgsql$f$, current_schema());
END $$;
CREATE OR REPLACE TRIGGER records_status_history AFTER UPDATE OF status ON records FOR EACH ROW
    WHEN (OLD.status IS DISTINCT FROM NEW.status) EXECUTE FUNCTION receiptdb_status_history_v2();
DROP FUNCTION IF EXISTS receiptdb_status_history();
UPDATE status_history SET kind = 'answer' WHERE kind IS NULL AND record_id IN (SELECT id FROM records WHERE kind = 'answer');
CREATE INDEX IF NOT EXISTS status_history_followups_idx ON status_history (at DESC)
    WHERE kind = 'answer' AND new_status IN ('superseded', 'retracted');
DROP INDEX IF EXISTS records_followups_idx;
CREATE INDEX IF NOT EXISTS records_embedding_model_only_idx ON records (embedding_model) WHERE kind = 'embedding';
DROP INDEX IF EXISTS records_embedding_model_idx;
