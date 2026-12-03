-- 1.0: a source keeps the version tag its ID was made with (M6-27), so `receipt verify-receipt` recomputes a tagged
-- source's ID from its text instead of matching its content hash. NULL for an untagged source, and for a source
-- written before this migration (its tag wasn't kept) until a repeat write of it names the tag. `source_tags_since` is
-- when tags began to be kept, which the check's note reads (wording only: the check's outcome doesn't depend on it).
-- Not indexed: nothing looks a source up by its tag, and status changes stay HOT updates (0008).
-- Locks: a column with no default is a catalogue change (no rewrite): an ACCESS EXCLUSIVE lock on `records` for an
-- instant, waited for at most LOCK_TRY behind statements already running. Safe to run again from its start.
ALTER TABLE records ADD COLUMN IF NOT EXISTS version_tag text;
INSERT INTO settings (key, value) VALUES ('source_tags_since', now()::text) ON CONFLICT (key) DO NOTHING;
