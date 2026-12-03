-- 1.0: the database's incarnation (roadmap M5-10, gap 5; internal/roadmap/m5-10-design.md, PR-B and Fable's read D6-D8).
-- A crash restart, the promotion of a physical standby and a physical restore (a base backup, a snapshot, PITR) all
-- empty every unlogged table and nothing else: `vectors` and `vectors_ready` of a sealed ledger, and this marker. So
-- the marker's row says which incarnation of the database a process is talking to, with no privilege and no timeline:
-- a new row is a new incarnation, and every sealed ledger's search copy needs rebuilding.
--
-- One marker per database is read: in the deployment's home schema, the default ledger's (Community) or the control
-- schema (Enterprise with tenants, `ee.rbac` 5). A migration can't tell the home from the other ledgers, so every
-- ledger schema gets the table and the function; a tenant's table stays empty and is never read. Each ledger records
-- in `settings` (`incarnation`) the incarnation it was last prepared for (`receiptdb/incarnation.py`).
--
-- Locks: none on existing tables (a new table, a new function).
CREATE UNLOGGED TABLE IF NOT EXISTS incarnation (
    one boolean PRIMARY KEY DEFAULT true CHECK (one),  -- at most one row
    id  uuid NOT NULL,
    at  timestamptz NOT NULL DEFAULT now()
);
-- The marker in `home`'s schema, claimed when it is empty: one round trip. The claim is under a transaction lock, so two
-- callers never claim two; under READ COMMITTED each PL/pgSQL statement takes a fresh snapshot, so the second reads the
-- first's row. A caller in REPEATABLE READ keeps its first snapshot and gets a unique violation (23505) on the second
-- claim instead: it retries in a new transaction (PR-C's callers, if any run so).
-- It writes only an unlogged table, so its commit writes no WAL to wait on and never waits for a synchronous standby:
-- it is safe on a connection's path. NULL when `home` has no marker yet (a release before this one made it).
CREATE OR REPLACE FUNCTION receiptdb_incarnation(home text DEFAULT current_schema()) RETURNS uuid
LANGUAGE plpgsql AS $$
DECLARE
    found_id uuid;
BEGIN
    IF to_regclass(format('%I.incarnation', home)) IS NULL THEN
        RETURN NULL;
    END IF;
    EXECUTE format('SELECT id FROM %I.incarnation', home) INTO found_id;
    IF found_id IS NOT NULL THEN
        RETURN found_id;
    END IF;
    PERFORM pg_advisory_xact_lock(hashtext('receiptdb:incarnation'), hashtext(home));
    EXECUTE format('SELECT id FROM %I.incarnation', home) INTO found_id;
    IF found_id IS NULL THEN
        found_id := gen_random_uuid();
        EXECUTE format('INSERT INTO %I.incarnation (id) VALUES ($1)', home) USING found_id;
    END IF;
    RETURN found_id;
END $$;
