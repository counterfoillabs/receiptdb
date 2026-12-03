-- 0.4: the one-time work that older databases need, taken out of the baseline (ADR-0003, M1-03).
-- Runs once, in the baseline's transaction, after the baseline has added every column and index.

-- Allowed statuses: databases from before 0.3 have a shorter list. The rewrite scans `records`
-- (ACCESS EXCLUSIVE), so it runs only when the constraint is not already the current one.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint
                   WHERE conrelid = 'records'::regclass AND conname = 'records_status_check'
                     AND pg_get_constraintdef(oid) LIKE '%quarantined%') THEN
        ALTER TABLE records DROP CONSTRAINT IF EXISTS records_status_check;
        ALTER TABLE records ADD CONSTRAINT records_status_check
            CHECK (status IN ('active', 'retracted', 'stale', 'superseded', 'erased', 'quarantined'));
    END IF;
END $$;

-- v0.1 layouts: vectors used to be a column on `records`, and an interim version used fillfactor 70
-- and a different index.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM information_schema.columns
               WHERE table_schema = current_schema() AND table_name = 'records' AND column_name = 'embedding') THEN
        INSERT INTO vectors (id, model, embedding)
            SELECT id, embedding_model, embedding FROM records WHERE embedding IS NOT NULL
            ON CONFLICT (id) DO NOTHING;
        ALTER TABLE records DROP COLUMN embedding;
    END IF;
END $$;
DROP INDEX IF EXISTS records_embedding_model_only_idx;
-- Replaced by records_followups_idx in 0.3.1 (issue hunt H-008).
DROP INDEX IF EXISTS records_answer_changes_idx;
DO $$
BEGIN
    IF (SELECT reloptions FROM pg_class WHERE oid = 'records'::regclass) IS NOT NULL THEN
        ALTER TABLE records RESET (fillfactor);
    END IF;
END $$;

-- Databases from before the status history (0.3): each record's last change is known (not what it was
-- before, taken as active).
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM settings WHERE key = 'status_history_since') THEN
        INSERT INTO status_history (record_id, old_status, new_status, reason, at)
            SELECT id, 'active', status, status_reason, status_changed_at FROM records
            WHERE status <> 'active' AND status_changed_at IS NOT NULL;
        INSERT INTO settings (key, value) VALUES ('status_history_since', now()::text);
    END IF;
END $$;
