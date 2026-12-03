-- 0.7: the detector's proposals awaiting a decision, read by `GET /v1/status` and the metrics on every scrape (BZ-26):
-- how many subjects and since when, an index-only scan of this partial index instead of a scan of every candidate row.
-- Locks: CREATE INDEX takes a SHARE lock on `subject_candidates` while it builds (writes of candidates wait; reads
-- don't), a pass over the table's proposed rows.
CREATE INDEX IF NOT EXISTS subject_candidates_proposed_idx ON subject_candidates (subject, found_at)
    WHERE status = 'proposed';
