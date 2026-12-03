-- 0.8: a held record keeps a row per erasure by subject that a hold or a retention requirement held back from it, not
-- one per record (roadmap M5-25, decisions 86 and 87, ADR-0018's amendment of 2026-10-27). With one row, a record naming
-- two people remembered only the first person's erasure: when both were erased under a hold, the release completed
-- the first and the second person's key was never destroyed. A row is now the record of its subject's key still owed,
-- and stays until that subject's own completion runs, even once another erasure has erased the record; an erasure by
-- URI or by retention is the subject-less row, at most one per record (NULLS NOT DISTINCT, PostgreSQL 15 and later).
-- Rows made before this migration are kept as they are, one per record (decision 27: nothing owed to 0.x data).
-- Locks: ACCESS EXCLUSIVE on `held_erasures` while the constraint is swapped and its index built, a table of held
-- records' rows only; the foreign key to `records` is kept, so `records` isn't locked beyond what that needs.
ALTER TABLE held_erasures DROP CONSTRAINT IF EXISTS held_erasures_pkey;
ALTER TABLE held_erasures DROP CONSTRAINT IF EXISTS held_erasures_record_subject_key;
ALTER TABLE held_erasures ADD CONSTRAINT held_erasures_record_subject_key UNIQUE NULLS NOT DISTINCT (record_id, subject);
