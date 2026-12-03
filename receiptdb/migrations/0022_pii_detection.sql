-- 0.7: what a personal-data detector found on a source (roadmap M4-16, ADR-0032). The findings live beside the caller's
-- labels, not among them: `records.detected` holds what detectors raised (`{"pii": true, "subjects": [...], "by": "pii",
-- "at": ...}`, and the dismissals a person made), and a source's effective labels are its own labels tightened by it.
-- So a writer's relabel and a connector sync's label map, which compare and write `own_labels`, never clear a detection.
-- `subject_candidates` holds the data subjects a detector proposed (email addresses, `person:<address>` lowercased) until
-- a rule or a person promotes or dismisses them; an erasure deletes the rows of the records it erases and keeps the
-- other rows naming the erased subject with the subject as its keyed hash. `scan_verdicts.outcome` gains `raised`: a
-- detector's verdict, kept for active sources too.
-- Locks: the column is a catalog default (no rewrite: an instant ACCESS EXCLUSIVE lock on `records`); the new table's
-- foreign key a SHARE ROW EXCLUSIVE lock on `records` for an instant; the outcome's check rebuilt on `scan_verdicts`
-- under its ACCESS EXCLUSIVE lock, held for the scan that checks the rows (the file runs in one transaction; before
-- 0022 the table holds rows for quarantined sources only, so the scan is short).
ALTER TABLE records ADD COLUMN IF NOT EXISTS detected jsonb NOT NULL DEFAULT '{}';
CREATE TABLE IF NOT EXISTS subject_candidates (
    record_id   text NOT NULL REFERENCES records (id) ON DELETE CASCADE,
    subject     text NOT NULL,              -- the identifier an erasure would act on, in plaintext while the record is live
    entity_type text NOT NULL,              -- what the detector found it as (EMAIL_ADDRESS)
    score       real,
    status      text NOT NULL DEFAULT 'proposed' CHECK (status IN ('proposed', 'promoted', 'dismissed')),
    decided_by  text,                       -- 'rule', or the staff actor who promoted or dismissed it
    decided_at  timestamptz,
    reason      text,                       -- the person's reason (no names: `_check_reason`)
    found_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (record_id, subject)
);
CREATE INDEX IF NOT EXISTS subject_candidates_subject_idx ON subject_candidates (subject, status);
ALTER TABLE scan_verdicts DROP CONSTRAINT IF EXISTS scan_verdicts_outcome_check;
ALTER TABLE scan_verdicts ADD CONSTRAINT scan_verdicts_outcome_check
    CHECK (outcome IN ('flagged', 'passed', 'error', 'skipped', 'raised'));
