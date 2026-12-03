-- 0.6: an explicit unknown-provenance label (roadmap M3-17). `records.unknown_provenance` is true for content nothing
-- has vouched for the origin of: the default for a source written without saying where it came from (and for what an
-- importer brings), inherited by everything derived from it (one unknown input makes the result unknown), filterable
-- at read time (`allow_unknown_provenance`). Rows from before this migration take the default: nothing asserted
-- their provenance. Locks: a constant default is a catalogue change only (no table rewrite); the ACCESS EXCLUSIVE
-- lock on `records` is held for an instant.
ALTER TABLE records ADD COLUMN IF NOT EXISTS unknown_provenance boolean NOT NULL DEFAULT true;
