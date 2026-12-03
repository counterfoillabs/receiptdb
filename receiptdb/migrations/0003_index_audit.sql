-- 0.4: the index audit (roadmap M1-20, 2026-09-30). Two of the
-- nineteen indexes on `records` were never scanned by the benchmarks or the 60-minute soak, and the
-- queries that could use them are served another way:
--   records_uri_idx        a copy of records_source_uri_idx: only sources carry a URI, and every lookup
--                          by URI says kind = 'source';
--   records_transform_idx  mark_stale(transform), an administrative cascade, reads the table once.
-- The same statements are gone from the baseline. DROP INDEX takes an ACCESS EXCLUSIVE lock on
-- `records` for the instant it takes to unlink the files; no scan, no rebuild.
DROP INDEX IF EXISTS records_uri_idx;
DROP INDEX IF EXISTS records_transform_idx;
