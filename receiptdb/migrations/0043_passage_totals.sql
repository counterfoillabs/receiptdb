-- 1.0: a point-in-time search's exact passage count (finding GK-6). A replay weighs its terms over the passages active
-- at its moment, exactly, so the same moment always weighs the same (`Ledger._passages_at`). It reads the count, never
-- writing, from the nearest checkpoint, `passage_totals` (a moment and the passages active then, exact; one table per
-- schema, so per tenant), moved to its moment by the activity between: the passages written in the window, with their
-- status when written, and the window's status changes of passages. `status_history_at_idx` reads those changes by
-- time with every column the move needs (an index-only scan; `seq` orders changes made at the same time). Only the
-- server's background worker and `receipt index checkpoints` write checkpoints (`receiptdb/checkpoints.py`,
-- `Ledger.checkpoint_passages`): one an hour (a minute, in an hour heavier than a replay may read), at a moment no
-- transaction still open started at or before, so no late commit lands behind it; a ledger's first in many short
-- transactions, off the requests' path. An archive deletes the checkpoints before its cut. The table starts empty.
--
-- `status_changed_at` becomes load-bearing: a record's status at a moment is read from the history only when the
-- record changed after it, which its `status_changed_at` (the time of its last change; NULL: never changed) says.
-- Every status change ReceiptDB makes sets it, and has since before 0.1; `records_status_stamped` sets it for any other
-- (one with `status_changed_at` left NULL). A record with history and no stamp (none ReceiptDB wrote) gets its last
-- change's time from the checkpoint worker's first step on the ledger, in batches (`Ledger._stamp_status_changes`),
-- rather than here: a pass over the history under a lock on `records` held writes back minutes at ten million records.
-- On `status_history`, not `records`, for the index: an index on a status column of `records` would end its HOT status
-- updates (0008); the trigger's WHEN clause is read per row without calling the function, and changes no index.
-- Numbered after GK-7's 0042 (and GH-12's 0038 to 0041).
-- Locks: the trigger's creation takes a SHARE ROW EXCLUSIVE lock on `records` for the moment of the catalog change
-- (writes wait that long, reads don't); then CREATE INDEX takes a SHARE lock on `status_history` while it builds, a
-- pass over it (status changes, which the trigger records there, wait; reads don't; seconds per million changes).
-- `records` first, so no writer holds the history's lock while waiting for `records`. Safe to run again from its start.
CREATE OR REPLACE FUNCTION receiptdb_stamp_status() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.status_changed_at := now();
    RETURN NEW;
END $$;

-- Only a status change that leaves the stamp unset fires it, and it sets that row version itself: no second update.
CREATE OR REPLACE TRIGGER records_status_stamped
    BEFORE UPDATE OF status ON records FOR EACH ROW
    WHEN (OLD.status IS DISTINCT FROM NEW.status AND NEW.status_changed_at IS NULL)
    EXECUTE FUNCTION receiptdb_stamp_status();

CREATE INDEX IF NOT EXISTS status_history_at_idx ON status_history (at)
    INCLUDE (record_id, old_status, new_status, kind, seq);
CREATE TABLE IF NOT EXISTS passage_totals (
    at timestamptz PRIMARY KEY,  -- a settled moment
    n  bigint NOT NULL           -- the passages (`fts IS NOT NULL`) written by then and active then
);

-- A replay's count of a word that became common after its moment (`Ledger._df_intersecting`): its matches written by
-- the moment and active then, up to `cap`, planned with only bitmap scans allowed, so the planner ANDs the full-text
-- index's bitmap with `records_created_id_idx`'s and reads only the rows in both, never the word's every match (and
-- `work_mem` enough for the bitmaps to stay exact, not lossy, at ten million records). The SET clauses keep it from
-- being inlined, and hold only while it runs. Both full-text indexes (0039's live and retired: `NOT search_retired OR
-- search_retired`, a BitmapOr of the two), since a passage active then may be retired now. `records` and
-- `status_history` are the caller's schema's (its search_path), as every ledger statement's.
CREATE OR REPLACE FUNCTION receiptdb_df_at(term text, moment timestamptz, cap int) RETURNS bigint
    LANGUAGE sql STABLE
    SET enable_seqscan = off SET enable_indexscan = off SET enable_indexonlyscan = off SET work_mem = '32MB'
AS $$
    SELECT count(*) FROM (
        SELECT 1 FROM records r
        WHERE r.fts @@ to_tsquery('simple', quote_literal(term)) AND (NOT r.search_retired OR r.search_retired)
          AND r.created_at <= moment
          AND CASE WHEN r.status_changed_at IS NULL OR r.status_changed_at <= moment THEN r.status
                   ELSE coalesce((SELECT h.old_status FROM status_history h WHERE h.record_id = r.id AND h.at > moment
                                  ORDER BY h.at, h.seq LIMIT 1), r.status) END = 'active'
        LIMIT cap) m
$$;
