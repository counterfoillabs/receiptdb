-- 1.0: the change feed's positions never restart (ADR-0017; found by the cold review of the GH-1 design, R1).
-- The stamp (0012) numbered from the highest `feed_seq` among the rows present. An archive (ADR-0008) whose cut is past
-- a ledger's last event (every event older than the 183-day floor: a ledger nobody wrote to for six months) deletes
-- every row, and the next event, the archive's own, was stamped 1: positions handed out twice.
-- A consumer's cursor is an event's ID, and a cursor whose event was archived pages from position 0, so a `GET
-- /v1/events` poller and a webhook endpoint missed nothing by that. What kept an old position was a fork's record
-- (0033): `before_seq`, the position a cursor naming an event a restore lost resumes from. After such an archive it
-- was above the new events' positions, and a consumer that still held a lost cursor (one that hadn't read since before
-- the restore) was served nothing until the feed passed `before_seq` again: events skipped, with no error. And any
-- reader that keeps a position of its own (the Enterprise audit chain's `feed_seq_upto`) left those events behind.
-- Two changes, each enough for the feed's consumers by itself:
--   * the top survives deletes: `settings.feed_top` is the highest position ever deleted, written by a trigger on
--     `events` in the deleting transaction (the row is ordinary data: a dump carries it and a restore takes it back to
--     the restored moment with `events`), and the stamp numbers from the greater of it and the highest present. Nothing
--     is written on the stamp's path: one more primary-key read of `settings`, in a stamp that has events to number;
--   * a fork's `before_seq` holds only while the fork's own event (ID `floor + 1`, the first of the new history) is
--     present. Once an archive took it, it took every position up to it as well, so a lost cursor pages from 0, the
--     oldest remaining event, as any archived cursor does: the same events where positions never restarted, and the
--     repair where they did (a ledger archived empty before this migration needs no rewrite: its fork records stay as
--     they were written, and `receiptdb_feed_after` no longer reads a stale one).
-- The upgrade also raises `feed_top` to the highest `before_seq` recorded, so on a ledger whose positions did restart
-- the next ones continue above every position a record names.
--
-- Locks: two triggers on `events` (SHARE ROW EXCLUSIVE for an instant, as 0033's), two functions replaced, one new;
-- at most one settings row. No rewrite, no scan (the seed reads the forks' records). Safe to run again from its start.

-- After every DELETE statement on `events`, and before a TRUNCATE: the highest position going, kept if it is above the
-- one kept already. A DELETE's is read from the rows it deleted (the transition table), so a stamp that commits beside
-- it changes nothing; a TRUNCATE holds the table's lock, and reads the table. An archive's batch (50,000 events a
-- statement) costs a copy of the rows it deleted, kept to the statement's end (PostgreSQL keeps a transition table's
-- rows whole: in `work_mem`, then in a temporary file, about 69 MB for 50,000 events of 1.3 kB, so a `temp_file_limit`
-- below a batch's rows refuses the archive's delete, nothing deleted), one pass over them and one settings row. Not
-- a BEFORE trigger reading the table's top, which copies nothing: a stamp that commits after its read and before the
-- delete reaches the row would go unseen. Two deletes at once take turns at the settings row, each to its commit.
-- Its schema is the one it was made in.
CREATE OR REPLACE FUNCTION receiptdb_feed_top() RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    top bigint;
BEGIN
    IF TG_OP = 'TRUNCATE' THEN
        SELECT max(feed_seq) INTO top FROM events;
    ELSE
        SELECT max(feed_seq) INTO top FROM gone;
    END IF;
    IF top IS NOT NULL THEN
        INSERT INTO settings (key, value) VALUES ('feed_top', top::text)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
            WHERE settings.value::bigint < EXCLUDED.value::bigint;
    END IF;
    RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER receiptdb_feed_top AFTER DELETE ON events
    REFERENCING OLD TABLE AS gone FOR EACH STATEMENT EXECUTE FUNCTION receiptdb_feed_top();
CREATE OR REPLACE TRIGGER receiptdb_feed_top_truncate BEFORE TRUNCATE ON events
    FOR EACH STATEMENT EXECUTE FUNCTION receiptdb_feed_top();

-- The stamp (0012, 0033, 0036): numbered from the highest position ever handed out, present or deleted. One statement,
-- one snapshot: it sees a delete and the `feed_top` its transaction wrote, or neither.
CREATE OR REPLACE FUNCTION receiptdb_stamp_feed() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF pg_sequence_last_value('feed_floor')
           IS DISTINCT FROM coalesce((SELECT value::bigint FROM settings WHERE key = 'feed_floor'), 0)
       OR pg_sequence_last_value('feed_start')
           IS DISTINCT FROM (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint THEN
        PERFORM receiptdb_feed_fork();
    END IF;
    IF NOT EXISTS (SELECT 1 FROM events WHERE feed_seq IS NULL) THEN
        RETURN;
    END IF;
    PERFORM pg_advisory_xact_lock(hashtext('receiptdb:feed'), hashtext(current_schema()));
    WITH todo AS (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM events WHERE feed_seq IS NULL),
         base AS (SELECT greatest(coalesce((SELECT max(feed_seq) FROM events), 0),
                                  coalesce((SELECT value::bigint FROM settings WHERE key = 'feed_top'), 0)) AS b)
    UPDATE events e SET feed_seq = base.b + todo.rn FROM todo, base WHERE e.id = todo.id;
END $$;

-- The feed position a cursor pages from (0033). A missing event's ID within a fork's lost range: that fork's
-- `before_seq` while the fork's own event is present, 0 once it was archived (the earliest such position when forks
-- stack: more events again, never fewer). Everything else as 0033 wrote it.
CREATE OR REPLACE FUNCTION receiptdb_feed_after(after bigint) RETURNS bigint LANGUAGE plpgsql STABLE AS $$
DECLARE
    cursor_id bigint := $1;
    pos bigint;
BEGIN
    SELECT feed_seq INTO pos FROM events WHERE id = cursor_id;
    IF FOUND THEN
        RETURN coalesce(pos, 0);
    END IF;
    SELECT min(CASE WHEN EXISTS (SELECT 1 FROM events e WHERE e.id = (f->>'floor')::bigint + 1)
                    THEN (f->>'before_seq')::bigint ELSE 0 END) INTO pos
    FROM jsonb_array_elements((SELECT value FROM settings WHERE key = 'feed_forks')::jsonb) f
    WHERE cursor_id >= (f->>'lost_from_id')::bigint AND cursor_id <= (f->>'floor')::bigint;
    RETURN coalesce(pos, 0);
END $$;

-- A ledger archived before this migration: the highest position its fork records name is one it handed out.
INSERT INTO settings (key, value)
SELECT 'feed_top', max((f->>'before_seq')::bigint)::text
FROM jsonb_array_elements((SELECT value FROM settings WHERE key = 'feed_forks')::jsonb) f
HAVING max((f->>'before_seq')::bigint) > 0
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value WHERE settings.value::bigint < EXCLUDED.value::bigint;
