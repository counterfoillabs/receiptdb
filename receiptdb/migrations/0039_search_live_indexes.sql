-- 1.0: keyword search reads live passages only (finding GH-12; internal/roadmap/gh-12-design.md). The full-text index
-- becomes two partial ones over `search_retired` (0038): the live index, which current search reads, and the retired
-- one, which only point-in-time search adds (`fts @@ q AND (NOT search_retired OR search_retired)`, a BitmapOr of the
-- two). Together they hold what records_fts_present_idx (0006) held, and each passage is in one of them, so ingest
-- writes no more full-text entries than before. Neither names a status column, so status changes stay HOT updates
-- (0008). 0040 drops the old index and 0041 indexes the live vectors, each in a transaction of its own.
--
-- Locks: SHARE on `records` alone, its first and only lock (the second build takes the mode it already holds): inserts,
-- updates and deletes of `records` (ingest, retractions and every other status change) wait for the builds, reads
-- don't. The live index is the old one built again (minutes on a ledger of ten million passages); the retired one
-- starts empty (a pass over the table, no entries). Safe to run again from its start.
CREATE INDEX IF NOT EXISTS records_fts_live_idx ON records USING gin (fts) WHERE fts IS NOT NULL AND NOT search_retired;
CREATE INDEX IF NOT EXISTS records_fts_retired_idx ON records USING gin (fts) WHERE fts IS NOT NULL AND search_retired;
