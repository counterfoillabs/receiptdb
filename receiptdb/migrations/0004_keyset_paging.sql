-- 0.5: keyset paging (issue hunt FB3-4, roadmap M2-17, 2026-10-01). list_records(after=) pages newest
-- first and the answer audit export oldest first, each by comparing (created_at, id) as a row; on the
-- single-column indexes every page read from the start of the range (a 50-record page read 2,002 rows
-- of a 12,000-record fixture, a 500-answer page all 12,000). Two-column indexes let each page seek to
-- where the last one ended. They serve everything the old ones did (created_at leads): newest-first
-- listings, the retention seed, answers by period for the audit export, reports and the
-- ungrounded-answers listing. The old indexes' statements are gone from the baseline.
-- Each CREATE INDEX reads `records` once under a SHARE lock: writes wait, reads don't (seconds per
-- million records); the DROPs are instant.
CREATE INDEX IF NOT EXISTS records_created_id_idx ON records (created_at, id);
DROP INDEX IF EXISTS records_created_idx;
CREATE INDEX IF NOT EXISTS records_answers_created_id_idx ON records (created_at, id) WHERE kind = 'answer';
DROP INDEX IF EXISTS records_answers_idx;
