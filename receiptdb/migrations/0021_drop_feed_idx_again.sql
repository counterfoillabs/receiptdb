-- 0.7: drop again the (txid, id) index on `events` that migration 0012 dropped (roadmap M4-12). The baseline kept its
-- `CREATE INDEX IF NOT EXISTS`, against the rule in README.md, and the baseline runs before the migrations of every
-- upgrade, so a ledger upgraded from version 12 or later (0.5 to 0.6) built it again, in the baseline's transaction,
-- and kept it: nothing reads it, and every insert into `events` maintains it (301 MB at 10M events). The baseline no
-- longer creates it. Locks: DROP INDEX takes an ACCESS EXCLUSIVE lock on `events` for an instant (no scan); a
-- ledger without the index does nothing.
DROP INDEX IF EXISTS events_feed_idx;
