-- 0.5: retracted and superseded vectors leave the search index (roadmap M2-12, 2026-10-01). A retracted or
-- superseded embedding keeps its vector: point-in-time replay searches what was active then, and an
-- identical re-derive restores it. But in the HNSW index it is a dead entry every search walks past, and
-- when most entries are dead (a document re-ingested many times) recall falls: 0.82 at 99% retracted on
-- 200k vectors. `retired` marks a vector the index leaves out; indexes built from 0.5 on say
-- `WHERE model = ... AND NOT retired`. `Ledger.prune_index` (`receipt index prune`) sets it in the
-- background, never inside a cascade, and rebuilds the index without those vectors; the trigger below
-- clears it the moment the embedding is active again, whatever made it so.
--
-- Adding a column with a constant default rewrites nothing. The model index (for the per-model counts that
-- index status, builds and dimension checks run) reads `vectors` once under a SHARE lock: writes of vectors
-- wait for it, searches don't.
ALTER TABLE vectors ADD COLUMN IF NOT EXISTS retired boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS vectors_model_idx ON vectors (model);

CREATE OR REPLACE FUNCTION receiptdb_unretire_vector() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE vectors SET retired = false WHERE id = NEW.id AND retired;
    RETURN NULL;
END $$;

-- Only an embedding becoming active fires it: the WHEN clause is evaluated per row without calling the
-- function, so a cascade over chunks and sources pays nothing.
CREATE OR REPLACE TRIGGER records_unretire_vector
    AFTER UPDATE OF status ON records FOR EACH ROW
    WHEN (NEW.kind = 'embedding' AND NEW.status = 'active' AND OLD.status IS DISTINCT FROM 'active')
    EXECUTE FUNCTION receiptdb_unretire_vector();
