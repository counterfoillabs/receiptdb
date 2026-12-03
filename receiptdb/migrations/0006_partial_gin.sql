-- 0.5: GIN indexes only where there is something to find (roadmap M2-25, 2026-10-01). GIN stores an entry
-- even for an empty array or a NULL, about 170 bytes of WAL per row each, and most records have no
-- keyword text (`fts` is NULL for embeddings, sources and parts) and no data subjects. Measured with
-- bench/wal.py, these entries were a tenth of the WAL a chunk writes. Keyword search (`fts @@ ...`)
-- implies `fts IS NOT NULL`, so the planner uses the partial index unchanged; lookups by subject say
-- `subjects <> '{}'`. Each build reads `records` once under a SHARE lock (writes wait, reads don't); the
-- keyword index's is the longest (it indexes every passage's text). The old statements are gone from the
-- baseline.
CREATE INDEX IF NOT EXISTS records_fts_present_idx ON records USING gin (fts) WHERE fts IS NOT NULL;
DROP INDEX IF EXISTS records_fts_idx;
CREATE INDEX IF NOT EXISTS records_subjects_present_idx ON records USING gin (subjects) WHERE subjects <> '{}';
DROP INDEX IF EXISTS records_subjects_idx;
