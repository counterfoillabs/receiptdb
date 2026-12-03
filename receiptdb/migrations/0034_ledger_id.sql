-- 1.0: the ledger's ID (finding GA-2), a random UUID in `settings` (`ledger_id`), written once when the ledger is
-- created or upgraded and never changed. An erasure certificate names its ledger by it and by its schema, because
-- nothing else in a certificate can: a record's ID is derived from its content, so two tenants (or a staging and a
-- production database) that hold one document through one pipeline share every listed record's ID, and a subject's
-- keyed hash is the same in every tenant of one deployment. `receipt erase --replay` refuses a certificate that names
-- another ledger. A backup carries the row, so a restored ledger keeps its ID.
-- Locks: one row inserted into `settings`. Safe to run again from its start.
INSERT INTO settings (key, value) VALUES ('ledger_id', gen_random_uuid()::text) ON CONFLICT (key) DO NOTHING;
