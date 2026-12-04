-- 1.0: an exact vector search reads the vectors not retired (finding GH-12): retired ones (0009) are never read
-- once this index can serve the search's `NOT v.retired`. A second btree entry for each live vector, a write ingest pays.
--
-- Locks: SHARE on `vectors` alone, while it builds (a pass over the table): writes of vectors (embeddings, erasures,
-- prunes) wait, reads don't. Safe to run again from its start.
CREATE INDEX IF NOT EXISTS vectors_live_idx ON vectors (model) WHERE NOT retired;
