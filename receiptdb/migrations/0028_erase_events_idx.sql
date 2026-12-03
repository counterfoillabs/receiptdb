-- 1.0: the erase events by time (M6-28), which `receipt verify-receipt` reads for each erased record in a receipt's
-- lineage: an erasure's tombstones change status in the transaction that logs its erase event, so the event's `at` is
-- the tombstones' `status_changed_at`, and the check names the certificate from it (or fails a tombstone the log has no
-- erasure for). Without this, each check that meets a tombstone reads the whole log; erase events are a small part of
-- it, so the index is small.
-- Locks: CREATE INDEX takes a SHARE lock on `events` while it builds, a pass over the table: every write that logs an
-- event waits (reads don't). Safe to run again from its start.
CREATE INDEX IF NOT EXISTS events_erase_at_idx ON events (at) WHERE op = 'erase';
