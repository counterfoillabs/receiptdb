-- 0.5: an index for `meta` filters (roadmap M2-17, the rest of issue hunt H-002, 2026-10-01). A search with a
-- selective `meta` filter takes the filter-first path, and both its count (`_few_readable`) and the search
-- found the matching records by reading every record: 18,000 pages, about 25 ms each, at 200k chunks,
-- growing with the ledger (`meta` in POST /v1/search, `Ledger.search(meta=...)` and hybrid search). A GIN
-- index with jsonb_path_ops serves `meta @> '{...}'`. It is partial: GIN stores an entry even for an empty
-- value (about 170 bytes of WAL per row, measured for M2-25), and most records' meta is empty; the queries
-- say `meta <> '{}'` so the planner can use it. Building it reads `records` once under a SHARE lock:
-- writes wait, reads don't.
CREATE INDEX IF NOT EXISTS records_meta_idx ON records USING gin (meta jsonb_path_ops) WHERE meta <> '{}'::jsonb;
