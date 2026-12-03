-- 1.0: the change feed forks itself after a crash, failover or restore (roadmap M5-10, gap 4;
-- internal/roadmap/m5-10-design.md, PR-C and Fable's read D6-D9; the fork off the writer's transaction:
-- internal/roadmap/ga-3-6-feed-fork-design.md, the RC1 gate's GA-3 to GA-5).
-- A physical restore (a base backup, a snapshot, point-in-time recovery) or an asynchronous failover rewinds `events`
-- and its sequence to an earlier moment, while consumers keep the event IDs they read after it (`after`, `next_after`,
-- receivers' de-duplication). Without a fork the next events reuse those IDs: a cursor naming a lost event would seek
-- from a new event with its ID and skip what came before it, and a receiver de-duplicating by ID would drop new events.
-- The same moments reset every unlogged relation: this schema's `feed_floor`, an unlogged sequence, goes back to
-- never-called. The fork is done once per such moment, in two parts:
--   * the jump (`receiptdb_feed_jump`), by the first writer, feed reader or the watch: event IDs continue from the
--     database clock in microseconds since 1970, far past the highest the rewound history could have handed out (the
--     sequence's value, which PostgreSQL logs up to 32 ahead, or the highest ID present): never one a consumer holds
--     from a lost history, a history lost by restoring to before an earlier fork included (see the floor below). It
--     sets the event sequence and then `feed_floor`, neither of them transactional, under a lock released before it
--     returns: every other session sees at once that it is done, and a writer's transaction holds nothing for it;
--   * the record (`receiptdb_feed_fork`), by the first feed reader (the stamp) or the watch, never a writer, in the
--     reader's transaction under the feed stamper's lock (0012): the fork is appended to `settings.feed_forks`
--     ({before_seq, lost_from_id, floor, at}), logged (`feed_fork`, the first ID of the new history) and
--     `settings.feed_floor` says it is recorded. The stamp records before it stamps, so no feed position is handed
--     out between the jump and the record: the record reads the feed as the jump left it;
--   * `receiptdb_feed_after(after)` maps a cursor to the position to page from: a lost event's ID (missing, at or above
--     `lost_from_id`, at most `floor`) resumes from `before_seq`, the last position both histories share, so its
--     consumer sees some events again; only an event that committed in the instant of the restore point, out of ID
--     order, can be missed. A present event's cursor pages from its own position, as before.
-- The feed doesn't read the incarnation marker (0032): claiming it inside a writer's transaction held every other writer
-- and reader of the ledger until that transaction ended (GA-3). The marker drives the rebuild of sealed vectors only.
-- A logical restore (pg_dump) carries `feed_floor`'s value and doesn't fork, nor does a copy of the data directory taken
-- while PostgreSQL was cleanly stopped (it keeps the unlogged files): `receipt feed fork` does it by hand.
--
-- Locks: a new trigger on `events` (SHARE ROW EXCLUSIVE for an instant), a new sequence, new functions, one settings row.
-- Safe to run again from its start.

CREATE UNLOGGED SEQUENCE IF NOT EXISTS feed_floor MINVALUE 0 START 0;
-- A database that ran this migration's first form (the RC1 merge train, never released) has the one-argument fork and
-- its settings row: the fork's second argument would make a call with none ambiguous.
DROP FUNCTION IF EXISTS receiptdb_feed_fork(boolean);
DELETE FROM settings WHERE key = 'feed_incarnation';

-- The jump: NULL when there was none to make (made already this incarnation), otherwise the floor (event IDs continue
-- past it; `floor + 1` is kept for the fork's own event). `force` jumps whatever `feed_floor` says (`receipt feed
-- fork`). A ledger that never handed out an event ID jumps too: a restore to before its first event lost IDs that
-- consumers hold, and nothing tells it from a crash (a new ledger never comes here: this migration's last statement
-- marks it current). The lock is a session lock released before the function returns, on an error too: a transaction
-- lock would be held to the end of a writer's transaction, and any session that arrived meanwhile would wait for it
-- (GA-3, GA-5). It is held only while the jump computes, and taken and released inside the block whose handler
-- releases it: a cancel that lands between two statements (a statement timeout) is raised inside the block too, so the
-- lock can't stay with a pooled connection, where it would stop every later jump. Its schema is the one it was made in
-- (the search path is pinned).
CREATE OR REPLACE FUNCTION receiptdb_feed_jump(force boolean DEFAULT false)
RETURNS bigint LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    here text := current_schema();
    seq regclass;  -- assigned from pg_get_serial_sequence's text, which quotes what needs quoting
    last_v bigint;
    top_id bigint;
    clock_us bigint;
    floor_id bigint;
BEGIN
    IF NOT force AND pg_sequence_last_value('feed_floor') IS NOT NULL THEN
        RETURN NULL;
    END IF;
    BEGIN
        PERFORM pg_advisory_lock(hashtext('receiptdb:feed_jump'), hashtext(here));
        IF NOT force AND pg_sequence_last_value('feed_floor') IS NOT NULL THEN
            floor_id := NULL;  -- another session jumped while this one waited
        ELSE
            seq := pg_get_serial_sequence(format('%I.events', here), 'id');
            EXECUTE format('SELECT last_value FROM %s', seq) INTO last_v;
            -- The floor: the database clock in microseconds since 1970, and past every ID the restored history
            -- holds. Every ID ever handed out stays below the clock of its moment: a ledger's IDs start far below
            -- it (2026: about 1.76e15), each fork's start at the clock, and they grow by fewer than one a
            -- microsecond. So an ID of any history a restore lost, whether it continued from the restored state or
            -- from a fork this database no longer records (a restore to before an earlier fork, or one backup
            -- restored twice), is below the clock now. Assumed: no history sustained a million sequence values a
            -- second (rolled-back inserts burn them too), and the new server's clock is not behind the old one's
            -- by more than the time between the history's last event and the fork (seconds at least). Not
            -- `greatest(last_v, top_id) + 2^32`: that runs ahead of the clock with each fork, and a restore to
            -- before forks made within 2^32 microseconds (71 minutes) would reuse their IDs. 2^52 microseconds
            -- since 1970 is about 2112.
            SELECT coalesce(max(id), 0) INTO top_id FROM events;
            clock_us := (extract(epoch FROM clock_timestamp()) * 1000000)::bigint;
            floor_id := greatest(clock_us, greatest(last_v, top_id) + 1);
            -- Not transactional, either of them, and in this order: a session that sees `feed_floor` set gets IDs
            -- past the floor. A writer's transaction rolled back leaves both: IDs are only skipped, never reused.
            PERFORM setval(seq, floor_id + 1, true);
            PERFORM setval('feed_floor', floor_id, true);
            IF clock_us <= greatest(last_v, top_id) THEN  -- never refused: the jump still moves past every ID here
                RAISE WARNING 'clock behind event IDs in schema % (clock % us, IDs %): a later restore of this '
                    'backup can reuse IDs; use synchronised clocks', here, clock_us, greatest(last_v, top_id);
            END IF;
            IF floor_id >= 4503599627370496 THEN  -- 2^52 (the clock floor reaches it about 2112)
                RAISE WARNING 'event IDs in schema % continue from %, at or past 2^52: JavaScript stops being '
                    'exact at 2^53', here, floor_id + 1;
            END IF;
            RAISE LOG 'receiptdb: the change feed of schema % forked after a new database incarnation: event IDs '
                'continue from %', here, floor_id + 1;
        END IF;
        PERFORM pg_advisory_unlock(hashtext('receiptdb:feed_jump'), hashtext(here));
    EXCEPTION WHEN query_canceled OR others THEN
        -- Held unless the error came while waiting for it, or after its release (two int4 keys: objsubid 2)
        IF EXISTS (SELECT 1 FROM pg_locks l JOIN pg_database d ON d.oid = l.database AND d.datname = current_database()
                   WHERE l.locktype = 'advisory' AND l.pid = pg_backend_pid() AND l.objsubid = 2 AND l.granted
                     AND l.classid = hashtext('receiptdb:feed_jump')::oid AND l.objid = hashtext(here)::oid) THEN
            PERFORM pg_advisory_unlock(hashtext('receiptdb:feed_jump'), hashtext(here));
        END IF;
        RAISE;
    END;
    RETURN floor_id;
END $$;

-- The fork: the jump when it is due (or always, with `force`: `receipt feed fork`), then its record, under the feed
-- stamper's lock (0012), taken first so no other reader records or stamps in between. `wait` false (the watch) tries
-- the lock and does nothing when another session holds it: that session is a feed reader, which records the fork
-- itself before it stamps. Returns the fork this call made (jumped, and recorded); NULL when it made none, though it
-- records a jump another session made (a writer's) that wasn't recorded yet. A transaction of its own (the watch's,
-- the CLI's) sets `synchronous_commit = local` in the same statement, so it never waits for a standby that hasn't
-- rejoined (a fork lost with a later failover is done again at the next incarnation); it can't be set in here, since a
-- function's own SET clause undoes a SET LOCAL made inside it. A feed reader's stamp records inside the reader's
-- transaction and leaves its commit as durable as it was.
CREATE OR REPLACE FUNCTION receiptdb_feed_fork(force boolean DEFAULT false, wait boolean DEFAULT true)
RETURNS jsonb LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    here text := current_schema();
    made bigint;
    floor_id bigint;
    shared_seq bigint;
    lost_from bigint;
    fork jsonb;
BEGIN
    IF NOT force AND pg_sequence_last_value('feed_floor')
                     = coalesce((SELECT value::bigint FROM settings WHERE key = 'feed_floor'), 0) THEN
        RETURN NULL;  -- jumped and recorded: no lock taken (the watch's survey of every ledger)
    END IF;
    IF wait THEN
        PERFORM pg_advisory_xact_lock(hashtext('receiptdb:feed'), hashtext(here));
    ELSIF NOT pg_try_advisory_xact_lock(hashtext('receiptdb:feed'), hashtext(here)) THEN
        RETURN NULL;
    END IF;
    made := receiptdb_feed_jump(force);
    floor_id := pg_sequence_last_value('feed_floor');
    -- A fresh snapshot (read committed): another reader's record, committed while this one waited for the lock
    IF floor_id IS NULL OR floor_id = coalesce((SELECT value::bigint FROM settings WHERE key = 'feed_floor'), 0) THEN
        RETURN NULL;
    END IF;
    INSERT INTO settings (key, value) VALUES ('feed_floor', floor_id::text)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;
    -- The last position both histories share, and the highest ID stamped up to it: an ID above that, missing now, can
    -- only be one handed out in the lost history (or never used); one below it, missing, was archived (ADR-0008). The
    -- highest is read from the last 10,000 positions, on the feed's index: stamps run in ID order, and an event stamped
    -- that far out of it (a transaction open across 10,000 later events) is the bound of this estimate. Events past the
    -- floor are the new history's: a stamp records before it stamps, so none of them is stamped yet, except where a
    -- forced jump met a stamp already under way (a stamp runs in ID order, so they come after every older one).
    SELECT coalesce(max(feed_seq), 0) INTO shared_seq FROM events WHERE id <= floor_id;
    SELECT coalesce(max(id), 0) + 1 INTO lost_from
    FROM (SELECT id FROM events WHERE feed_seq IS NOT NULL AND id <= floor_id ORDER BY feed_seq DESC LIMIT 10000) recent;
    fork := jsonb_build_object('before_seq', shared_seq, 'lost_from_id', lost_from, 'floor', floor_id, 'at', now());
    -- The floor ahead of the clock: the jump's floor was the IDs held, not the clock (it warned then).
    IF floor_id > (extract(epoch FROM clock_timestamp()) * 1000000)::bigint THEN
        fork := fork || jsonb_build_object('clock_behind', true);
    END IF;
    INSERT INTO settings (key, value) VALUES ('feed_forks', jsonb_build_array(fork)::text)
        ON CONFLICT (key) DO UPDATE SET value = (settings.value::jsonb || EXCLUDED.value::jsonb)::text;
    -- The fork's own event, at the ID the jump kept: the first of the new history, and stamped before any of it.
    INSERT INTO events (id, op, detail) VALUES (floor_id + 1, 'feed_fork', fork || jsonb_build_object('forced', force));
    IF made IS NULL THEN
        RETURN NULL;
    END IF;
    RETURN fork;
END $$;

-- Before every INSERT statement on `events`: the jump first, when this incarnation hasn't had it. Statement-level, so
-- a batch of a thousand events checks once; the check is one read of an unlogged sequence and writes nothing.
CREATE OR REPLACE FUNCTION receiptdb_feed_guard() RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
    IF pg_sequence_last_value('feed_floor') IS NULL THEN
        PERFORM receiptdb_feed_jump();
    END IF;
    RETURN NULL;
END $$;
CREATE OR REPLACE TRIGGER receiptdb_feed_guard BEFORE INSERT ON events
    FOR EACH STATEMENT EXECUTE FUNCTION receiptdb_feed_guard();

-- The stamp (0012) forks first too: a feed reader may be the first to arrive after a restore, or the first after a
-- writer's jump, and the positions it hands out must come after the fork's `before_seq`.
CREATE OR REPLACE FUNCTION receiptdb_stamp_feed() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF pg_sequence_last_value('feed_floor')
           IS DISTINCT FROM coalesce((SELECT value::bigint FROM settings WHERE key = 'feed_floor'), 0) THEN
        PERFORM receiptdb_feed_fork();
    END IF;
    IF NOT EXISTS (SELECT 1 FROM events WHERE feed_seq IS NULL) THEN
        RETURN;
    END IF;
    PERFORM pg_advisory_xact_lock(hashtext('receiptdb:feed'), hashtext(current_schema()));
    WITH todo AS (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM events WHERE feed_seq IS NULL),
         base AS (SELECT coalesce(max(feed_seq), 0) AS b FROM events)
    UPDATE events e SET feed_seq = base.b + todo.rn FROM todo, base WHERE e.id = todo.id;
END $$;

-- The feed position a cursor (an event ID, or 0) pages from. A present event: its own position (0 while unstamped), one
-- primary-key lookup, as before this migration. A missing one: within a fork's lost range, that fork's `before_seq`
-- (the earliest such fork's when they stack: more events again, never fewer); otherwise 0, the oldest event remaining,
-- as for a cursor whose event was archived.
CREATE OR REPLACE FUNCTION receiptdb_feed_after(after bigint) RETURNS bigint LANGUAGE plpgsql STABLE AS $$
DECLARE
    cursor_id bigint := $1;
    pos bigint;
BEGIN
    SELECT feed_seq INTO pos FROM events WHERE id = cursor_id;
    IF FOUND THEN
        RETURN coalesce(pos, 0);
    END IF;
    SELECT min((f->>'before_seq')::bigint) INTO pos
    FROM jsonb_array_elements((SELECT value FROM settings WHERE key = 'feed_forks')::jsonb) f
    WHERE cursor_id >= (f->>'lost_from_id')::bigint AND cursor_id <= (f->>'floor')::bigint;
    RETURN coalesce(pos, 0);
END $$;

-- This ledger's history is current at the migration: an upgrade isn't a fork, nor is a new ledger. Only at the first
-- run: run again after a crash, the sequence is never-called and the next writer or reader forks. (A backup from before this migration,
-- restored, isn't told apart from an upgrade: nothing is owed to 0.x installs, decision 27.)
SELECT setval('feed_floor', 0, true) WHERE NOT EXISTS (SELECT 1 FROM settings WHERE key = 'feed_floor');
INSERT INTO settings (key, value) VALUES ('feed_floor', '0') ON CONFLICT (key) DO NOTHING;
