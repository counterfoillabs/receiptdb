-- 1.0: the change feed forks at every PostgreSQL start (the restore harness's clean-stop copy cell, claims row 151;
-- internal/roadmap/ga-3-6-feed-fork-design.md, "Every PostgreSQL start").
-- 0033 forks the feed when the unlogged `feed_floor` is found reset: a crash restart, a promotion, a base backup or a
-- crash-consistent snapshot restored. A copy of the data directory taken while PostgreSQL was cleanly stopped (a file
-- copy, a snapshot of a stopped volume) keeps the unlogged files, `feed_floor` among them, while `events` and its
-- sequence go back to the copy's moment all the same: every event written after it, by the application or by ReceiptDB
-- itself (the rebuild of a sealed search copy the key store's watermark check starts as a `receipt` command connects,
-- logged as `rebuild_vectors`), took an ID the lost history had handed out, before an operator could run `receipt
-- feed fork`. Nothing in such a copy's data tells it from the same data directory started again, but putting it in
-- place takes a PostgreSQL start, and a start is what the database can see: `pg_postmaster_start_time()`.
-- So each ledger keeps a second unlogged sequence, `feed_start`: the start time (microseconds since 1970) of the
-- PostgreSQL its feed last jumped under. The jump is due when `feed_floor` is never-called, as before, or when
-- `feed_start` differs from this server's start: a restored clean copy, whichever server starts it, and a planned
-- restart too, which nothing tells from one. That fork loses nothing and costs a gap in the IDs and one `feed_fork`
-- event whose range holds no event anyone read, as the fork after a crash restart that lost nothing always has.
-- A dump that carried the unlogged data (`pg_dump` without `--no-unlogged-table-data`) carries `feed_start` too: loaded
-- into another server, or after a restart, it forks by itself; loaded into the very server process it was taken from,
-- nothing differs, and `receipt feed fork` is still the operator's step.
-- The check costs every INSERT statement into `events` one more read of an unlogged sequence.
-- This replaces what 0033's header says of a copy of the data directory taken while PostgreSQL was cleanly stopped
-- ("doesn't fork ... `receipt feed fork` does it by hand") and of a dump that carried `feed_floor`: both fork by
-- themselves at their PostgreSQL start. 0033's file is left as it was written.
-- Since the floor is the clock's at every start, a host that starts PostgreSQL with its clock far ahead moves IDs
-- ahead for good (docs/ops/backup-restore.md: keep the host on NTP).
--
-- Locks: a new sequence; four functions replaced (0033's, with the start's check). Safe to run again from its start.

CREATE UNLOGGED SEQUENCE IF NOT EXISTS feed_start MINVALUE 0 START 0;

-- The jump (0033's, and due at a PostgreSQL start too): it sets the event sequence, `feed_floor` and then `feed_start`.
CREATE OR REPLACE FUNCTION receiptdb_feed_jump(force boolean DEFAULT false)
RETURNS bigint LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    here text := current_schema();
    seq regclass;  -- assigned from pg_get_serial_sequence's text, which quotes what needs quoting
    last_v bigint;
    top_id bigint;
    clock_us bigint;
    floor_id bigint;
    start_us bigint := (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint;
BEGIN
    IF NOT force AND pg_sequence_last_value('feed_floor') IS NOT NULL
       AND pg_sequence_last_value('feed_start') IS NOT DISTINCT FROM start_us THEN
        RETURN NULL;
    END IF;
    BEGIN
        PERFORM pg_advisory_lock(hashtext('receiptdb:feed_jump'), hashtext(here));
        IF NOT force AND pg_sequence_last_value('feed_floor') IS NOT NULL
           AND pg_sequence_last_value('feed_start') IS NOT DISTINCT FROM start_us THEN
            floor_id := NULL;  -- another session jumped while this one waited
        ELSE
            seq := pg_get_serial_sequence(format('%I.events', here), 'id');
            EXECUTE format('SELECT last_value FROM %s', seq) INTO last_v;
            -- The floor: the database clock in microseconds since 1970, and past every ID the restored history
            -- holds. Every ID ever handed out stays below the clock of its moment: a ledger's IDs start far below
            -- it (2026: about 1.8e15), each fork's start at the clock, and they grow by fewer than one a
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
            -- Not transactional, any of them, and in this order: a session that sees `feed_floor` set and
            -- `feed_start` at this PostgreSQL start gets IDs past the floor. A writer's transaction rolled back
            -- leaves all three: IDs are only skipped, never reused.
            PERFORM setval(seq, floor_id + 1, true);
            PERFORM setval('feed_floor', floor_id, true);
            PERFORM setval('feed_start', start_us, true);
            IF clock_us <= greatest(last_v, top_id) THEN  -- never refused: the jump still moves past every ID here
                RAISE WARNING 'clock behind event IDs in schema % (clock % us, IDs %): a later restore of this '
                    'backup can reuse IDs; use synchronised clocks', here, clock_us, greatest(last_v, top_id);
            END IF;
            IF floor_id >= 4503599627370496 THEN  -- 2^52 (the clock floor reaches it about 2112)
                RAISE WARNING 'event IDs in schema % continue from %, at or past 2^52: JavaScript stops being '
                    'exact at 2^53', here, floor_id + 1;
            END IF;
            RAISE LOG 'receiptdb: the change feed of schema % forked (a new database incarnation, a PostgreSQL '
                'start, or by hand): event IDs continue from %', here, floor_id + 1;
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

-- The fork (0033's): nothing to do only when the jump was made for this PostgreSQL start and is recorded.
-- With `wait` false (the watch, which forks many ledgers in one statement) nothing that goes wrong in this ledger is
-- raised: the answer is `{"skipped": the error's message}` and what this call did is undone, its locks released (the
-- block's subtransaction; a jump already made stays, as after any rollback, and the next write or read records it).
-- Raised, it ended the watch's statement and undid the records of the ledgers forked before this one in it: they were
-- recorded again one at a time, with no line in the server's log and uncounted (findings GG-6). A cancel (a statement
-- timeout) is still raised: OTHERS doesn't catch it. The answer carries the error's SQLSTATE (`state`), so the watch
-- can tell a ledger locked or going away from an error nobody expects (a constraint, a corrupt index, a full disk),
-- which it logs as a warning: skipped is not hidden. The subtransaction takes a transaction ID only where the call
-- writes: none for a ledger with nothing due, one a ledger forked, 20 a statement of the watch's (PostgreSQL keeps 64 a
-- backend before its snapshots overflow).
CREATE OR REPLACE FUNCTION receiptdb_feed_fork(force boolean DEFAULT false, wait boolean DEFAULT true)
RETURNS jsonb LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
DECLARE
    here text := current_schema();
    made bigint;
    floor_id bigint;
    shared_seq bigint;
    lost_from bigint;
    fork jsonb;
    was_reset boolean;
BEGIN
    BEGIN
        IF NOT force AND pg_sequence_last_value('feed_floor')
                         = coalesce((SELECT value::bigint FROM settings WHERE key = 'feed_floor'), 0)
           AND pg_sequence_last_value('feed_start')
               IS NOT DISTINCT FROM (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint THEN
            RETURN NULL;  -- jumped for this PostgreSQL start and recorded: no lock taken (the watch's survey)
        END IF;
        IF wait THEN
            PERFORM pg_advisory_xact_lock(hashtext('receiptdb:feed'), hashtext(here));
        ELSIF NOT pg_try_advisory_xact_lock(hashtext('receiptdb:feed'), hashtext(here)) THEN
            RETURN NULL;
        END IF;
        -- Why a jump this call makes is due, for its caller's log (the answer only, never stored): `feed_floor` found
        -- never-called is a reset of the unlogged state (a crash restart, a failover, a physical restore); called, it
        -- is a PostgreSQL start alone. Read in the function, not in the watch's statement before the forks: a
        -- statement that held every ledger's `feed_floor` while its forks asked for `settings` deadlocked with a
        -- tenant's removal (findings GG-5). No order of these reads is DROP SCHEMA's, though: it locks a schema's
        -- relations in `pg_depend`'s order, the order they were made in only where the catalog never reused a row's
        -- place (GG-6). The watch's `lock_timeout` is what keeps a removal from being a deadlock's victim.
        was_reset := pg_sequence_last_value('feed_floor') IS NULL;
        made := receiptdb_feed_jump(force);
        floor_id := pg_sequence_last_value('feed_floor');
        -- A fresh snapshot (read committed): another reader's record, committed while this one waited for the lock
        IF floor_id IS NULL
           OR floor_id = coalesce((SELECT value::bigint FROM settings WHERE key = 'feed_floor'), 0) THEN
            RETURN NULL;
        END IF;
        INSERT INTO settings (key, value) VALUES ('feed_floor', floor_id::text)
            ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value;
        -- The last position both histories share, and the highest ID stamped up to it: an ID above that, missing now,
        -- can only be one handed out in the lost history (or never used); one below it, missing, was archived
        -- (ADR-0008). The highest is read from the last 10,000 positions, on the feed's index: stamps run in ID
        -- order, and an event stamped that far out of it (a transaction open across 10,000 later events) is the bound
        -- of this estimate. Events past the floor are the new history's: a stamp records before it stamps, so none of
        -- them is stamped yet, except where a forced jump met a stamp already under way (a stamp runs in ID order, so
        -- they come after every older one).
        SELECT coalesce(max(feed_seq), 0) INTO shared_seq FROM events WHERE id <= floor_id;
        SELECT coalesce(max(id), 0) + 1 INTO lost_from
        FROM (SELECT id FROM events WHERE feed_seq IS NOT NULL AND id <= floor_id
              ORDER BY feed_seq DESC LIMIT 10000) recent;
        fork := jsonb_build_object('before_seq', shared_seq, 'lost_from_id', lost_from, 'floor', floor_id,
                                   'at', now());
        -- The floor ahead of the clock: the jump's floor was the IDs held, not the clock (it warned then).
        IF floor_id > (extract(epoch FROM clock_timestamp()) * 1000000)::bigint THEN
            fork := fork || jsonb_build_object('clock_behind', true);
        END IF;
        INSERT INTO settings (key, value) VALUES ('feed_forks', jsonb_build_array(fork)::text)
            ON CONFLICT (key) DO UPDATE SET value = (settings.value::jsonb || EXCLUDED.value::jsonb)::text;
        -- The fork's own event, at the ID the jump kept: the first of the new history, and stamped before any of it.
        INSERT INTO events (id, op, detail)
        VALUES (floor_id + 1, 'feed_fork', fork || jsonb_build_object('forced', force));
        IF made IS NULL THEN
            RETURN NULL;
        END IF;
        RETURN fork || jsonb_build_object('reset', was_reset AND NOT force);
    EXCEPTION WHEN others THEN
        IF wait THEN
            RAISE;
        END IF;
        RETURN jsonb_build_object('skipped', SQLERRM, 'state', SQLSTATE);
    END;
END $$;

-- Before every INSERT statement on `events` (0033's trigger): the jump first, when this incarnation, or this PostgreSQL
-- start, hasn't had it. Two reads of unlogged sequences and the start time; writes nothing.
CREATE OR REPLACE FUNCTION receiptdb_feed_guard() RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS $$
BEGIN
    IF pg_sequence_last_value('feed_floor') IS NULL
       OR pg_sequence_last_value('feed_start')
           IS DISTINCT FROM (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint THEN
        PERFORM receiptdb_feed_jump();
    END IF;
    RETURN NULL;
END $$;

-- The stamp (0012, 0033): forks first when the jump is due or not yet recorded.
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
         base AS (SELECT coalesce(max(feed_seq), 0) AS b FROM events)
    UPDATE events e SET feed_seq = base.b + todo.rn FROM todo, base WHERE e.id = todo.id;
END $$;

-- This ledger's history is current at the migration: an upgrade isn't a fork, nor is a new ledger (0033's last
-- statement marked `feed_floor`). A ledger whose `feed_floor` is never-called is due its fork anyway and stays so.
SELECT setval('feed_start', (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint, true)
WHERE pg_sequence_last_value('feed_floor') IS NOT NULL AND pg_sequence_last_value('feed_start') IS NULL;
