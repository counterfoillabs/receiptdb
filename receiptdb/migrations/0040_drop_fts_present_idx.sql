-- 1.0: the full-text index 0039 replaced goes (finding GH-12). Its own migration, so its ACCESS EXCLUSIVE lock on
-- `records` is the transaction's first and only lock, never an upgrade from 0039's SHARE lock: a lock upgrade behind a
-- writer that already holds `records` and waits for something the migration holds is a deadlock, and an upgrade queued
-- behind an open reader would roll the builds back with it.
--
-- Locks: ACCESS EXCLUSIVE on `records` for the moment the drop takes: it waits for the transactions using `records` to
-- end (at most 2 s, then it gives way and tries again: docs/ops/upgrading.md), and reads and writes queue behind it
-- meanwhile. An older release still serving (the rolling-upgrade window) searches keywords without an index from here
-- until it stops: its statements match neither partial index. Safe to run again from its start.
DROP INDEX IF EXISTS records_fts_present_idx;
