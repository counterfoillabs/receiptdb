-- 0.5: records a legal hold keeps through an erasure leave retrieval (decision 12, ADR-0018, roadmap M2-26; issue
-- P-1). An erasure or retention that reaches a record a hold covers used to skip it, leaving it active and served;
-- it now sets the status `held`: kept with its content, not searched or served, readable to the audit and admin
-- scopes, as a retracted record is. `held_erasures` records which erasure each one was held back from (its
-- reason, the data subject when it was an erasure by subject, the certificate's scope), so releasing the hold
-- completes that erasure by itself, destroying the subject's key (Enterprise) when nothing of theirs is held any
-- more. Records held before this migration stay active until their erasure is run again.
--
-- The status constraint is rebuilt: an ACCESS EXCLUSIVE lock on `records` for this transaction while VALIDATE
-- reads every row's status (about a quarter of a second per million records on a laptop).
ALTER TABLE records DROP CONSTRAINT IF EXISTS records_status_check;
ALTER TABLE records ADD CONSTRAINT records_status_check
    CHECK (status IN ('active', 'retracted', 'stale', 'superseded', 'erased', 'quarantined', 'held')) NOT VALID;
ALTER TABLE records VALIDATE CONSTRAINT records_status_check;
CREATE TABLE IF NOT EXISTS held_erasures (
    record_id text PRIMARY KEY REFERENCES records (id),
    reason    text NOT NULL,
    subject   text,           -- the erased data subject, for destroying their key once nothing is held
    scope     jsonb NOT NULL, -- the erasure certificate's scope
    held_at   timestamptz NOT NULL DEFAULT now()
);
