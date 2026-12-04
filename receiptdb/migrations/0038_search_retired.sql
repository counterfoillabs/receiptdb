-- 1.0: passages leave the full-text index once retracted (finding GH-12; internal/roadmap/gh-12-design.md). In the
-- 24-hour soak about half the full-text index's entries were retracted passages, which every keyword search read and
-- then filtered out. `search_retired` marks a passage the live full-text index leaves out (migration 0039 splits the
-- index on it), as `vectors.retired` (0009) does for the vector index: `Ledger.retire_for_search` (the server, in the
-- background, and `receipt index prune`) sets it, never inside a cascade, so status changes stay HOT updates (0008: no
-- index names a status column), and the trigger below clears it the moment the passage is active again, whatever made
-- it so. A passage with it set is never active.
--
-- Locks: adding a column with a constant default rewrites nothing; the ACCESS EXCLUSIVE lock lasts for the catalog
-- change. Kept apart from 0039's index builds, so that lock isn't held through them. Safe to run again from its start.
ALTER TABLE records ADD COLUMN IF NOT EXISTS search_retired boolean NOT NULL DEFAULT false;

CREATE OR REPLACE FUNCTION receiptdb_unretire_passage() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.search_retired := false;
    RETURN NEW;
END $$;

-- Only a retired passage becoming active fires it (the WHEN clause is evaluated per row without calling the
-- function), and it changes that row version itself: no second update.
CREATE OR REPLACE TRIGGER records_unretire_passage
    BEFORE UPDATE OF status ON records FOR EACH ROW
    WHEN (OLD.search_retired AND NEW.status = 'active')
    EXECUTE FUNCTION receiptdb_unretire_passage();
