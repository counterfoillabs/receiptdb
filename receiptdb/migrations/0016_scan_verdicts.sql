-- 0.6: what the ingestion scanners said of a source they quarantined (roadmap M3-11, receiptdb.scanners). One row per
-- scanner that ran, or was skipped because the source's egress labels kept its text from it, in the order they ran;
-- written in the same transaction as the quarantine. The text itself is never copied: `reason` is the scanner's
-- (a pattern's name, a model's explanation), and erasing the record hashes it as the status history's reasons are;
-- `detail` holds what isn't the content (the destination, the time taken, a provider's request ID).
-- Locks: one new table; its foreign key takes a SHARE ROW EXCLUSIVE lock on `records` for an instant (writes wait for
-- it, reads don't).
CREATE TABLE IF NOT EXISTS scan_verdicts (
    record_id   text NOT NULL REFERENCES records (id) ON DELETE CASCADE,
    position    smallint NOT NULL,
    scanner     text NOT NULL,
    outcome     text NOT NULL CHECK (outcome IN ('flagged', 'passed', 'error', 'skipped')),
    score       real,
    reason      text,
    categories  text[] NOT NULL DEFAULT '{}',
    detail      jsonb NOT NULL DEFAULT '{}',
    scanned_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (record_id, position)
);
