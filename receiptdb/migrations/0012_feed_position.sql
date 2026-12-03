-- 0.5: the change feed ordered by a position the ledger owns (ADR-0017, decision 22, roadmap M2-14; audit F-14, F-27).
-- The feed used to order events by their transaction ID and serve only those below the cluster's oldest snapshot:
-- a logical restore into another cluster stalled it (the stored IDs were ahead of the new cluster's), and one long
-- transaction anywhere in the cluster held every tenant's feed. Now each event gets `feed_seq` once it has committed,
-- stamped by whoever reads the feed (Ledger.events, the webhook deliverer) under a per-schema lock, in event-ID
-- order; the feed pages by it. A stamper only sees committed rows, so an event that commits later gets a later
-- position: a cursor never moves past it. The position is ordinary data, so a dump carries it.
--
-- Existing events are numbered in the order the feed served them, (txid, id): every event a consumer has seen comes
-- before every one it hasn't. Events still being written now are numbered by the first read after they commit.
-- This rewrites each event row once: measure on a large ledger before upgrading (docs/upgrading.md).
ALTER TABLE events ADD COLUMN IF NOT EXISTS feed_seq bigint;
UPDATE events e SET feed_seq = o.rn
FROM (SELECT id, row_number() OVER (ORDER BY txid, id) AS rn FROM events) o
WHERE e.id = o.id AND e.feed_seq IS NULL;
CREATE UNIQUE INDEX IF NOT EXISTS events_feed_seq_idx ON events (feed_seq) WHERE feed_seq IS NOT NULL;
CREATE INDEX IF NOT EXISTS events_unstamped_idx ON events (id) WHERE feed_seq IS NULL;
DROP INDEX IF EXISTS events_feed_idx;  -- (txid, id): nothing orders by it any more
-- The stamp, in one round trip. In a PL/pgSQL function each statement takes a fresh snapshot (read committed), so
-- the numbering sees every stamp committed before the lock was granted: two readers never hand out one position.
-- The lock is per schema (tenant) and held to the end of the caller's transaction.
CREATE OR REPLACE FUNCTION receiptdb_stamp_feed() RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM events WHERE feed_seq IS NULL) THEN
        RETURN;
    END IF;
    PERFORM pg_advisory_xact_lock(hashtext('receiptdb:feed'), hashtext(current_schema()));
    WITH todo AS (SELECT id, row_number() OVER (ORDER BY id) AS rn FROM events WHERE feed_seq IS NULL),
         base AS (SELECT coalesce(max(feed_seq), 0) AS b FROM events)
    UPDATE events e SET feed_seq = base.b + todo.rn FROM todo, base WHERE e.id = todo.id;
END $$;
