-- 0.5: vectors stored as 16-bit floats (`halfvec`; roadmap M2-23, perf lever P12, ADR-0023). Embeddings are
-- about three quarters of a ledger's bytes; at half the size, `vectors` and each HNSW index shrink by
-- about 44% (measured: 336 -> 187 MB at 200k vectors of 384 dimensions), with recall unchanged or better
-- (bench/vector_memory.py: 0.991 against 0.983 at 1M clustered vectors, equal on SQuAD), and the HNSW
-- limit goes from 2,000 dimensions to 4,000.
--
-- Changing the column's type would rebuild every HNSW index inside this transaction's exclusive lock
-- (58 s at 200k, many minutes at 1M), so each model's index is dropped first, with the settings that
-- describe it. The rewrite then takes about 5.5 s per million vectors on a laptop (1,678 -> 933 MB), during which search and
-- writes wait. Search is exact (slower) until the index is built again, concurrently, by the Helm job
-- that runs after an upgrade, by RECEIPTDB_AUTO_INDEX, or by `receipt index build` (docs/upgrading.md).
DO $$
DECLARE r record;
BEGIN
    FOR r IN SELECT c.relname FROM pg_index i
             JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_class t ON t.oid = i.indrelid
             WHERE t.relname = 'vectors' AND t.relnamespace = quote_ident(current_schema())::regnamespace
               AND c.relname LIKE 'ann\_%'
    LOOP
        EXECUTE format('DROP INDEX %I', r.relname);
    END LOOP;
END $$;
DELETE FROM settings WHERE key LIKE 'ann\_dim:%' OR key LIKE 'ann\_ef:%';
ALTER TABLE vectors ALTER COLUMN embedding TYPE halfvec USING embedding::halfvec;
