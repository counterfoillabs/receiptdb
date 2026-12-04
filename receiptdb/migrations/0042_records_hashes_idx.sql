-- 1.0: the first start with a secret reads only the records holding a hash (finding GK-7).
-- `Ledger.upgrade_hashes` (ADR-0011) brings every stored hash to the configured secret, once per configuration: the
-- first start after `RECEIPTDB_SUBJECT_SECRET` is set, and the first after each rotation. It looked for them in
-- `records` with two sequential scans, the URI, subjects, origins and content hash of every row and then the dismissed
-- subjects of every row's `detected`: 27 s at 20.5 million records (the 10M upgrade benchmark, 2026-12-03) to convert
-- one tombstone, and growing with the table, though the rows that can hold a hash in those places are few: tombstones
-- (an erasure keeps their URI, subjects and origins as hashes) and records a person dismissed a subject on. A partial
-- index over exactly those rows, by a test independent of the number of layers, lets the conversion read them alone;
-- `content_hash` (every source's, a keyed hash or a bare digest) is read from `records_content_hash_idx`, an
-- index-only pass over the sources. The work is then the rows to convert plus the sources, at every table size.
--
-- The test is a superset: a plaintext value that begins like a hash (`sha256:`, `hmac<n>:`) is indexed too, and the
-- conversion's own condition, the stale forms for the configured layers, decides. It reads none of the status columns,
-- so status changes stay HOT (0008). An update of `uri`, `subjects` or `origins` already wrote every index's entry
-- (each is indexed); one of `detected` alone (a rescan's, a promotion's, a dismissal's) now does too.
--
-- Locks: CREATE INDEX takes a SHARE lock on `records` while it builds, a pass over the table that tests each row: writes
-- wait, reads don't (seconds per million records). Safe to run again from its start.

-- Whether a row may hold a hash where `upgrade_hashes` converts one: its URI, a subject or an origin in a stored hash's
-- form, or subjects dismissed on it (`detected.dismissed.subjects`, keyed by the subject's hash; ADR-0032). Immutable:
-- it reads only its arguments. Every insert into `records` tests it: about 1 us a row in PL/pgSQL, where the same test
-- as an SQL function, which PostgreSQL can't inline (it holds a subquery), took about 1.7 times as long.
CREATE OR REPLACE FUNCTION receiptdb_holds_hash(uri text, subjects text[], origins text[], detected jsonb)
RETURNS boolean LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE AS $$
DECLARE
    v text;
BEGIN
    IF uri ~ '^(sha256|hmac[0-9]+):' THEN
        RETURN true;
    END IF;
    FOREACH v IN ARRAY subjects || origins LOOP
        IF v ~ '^(sha256|hmac[0-9]+):' THEN
            RETURN true;
        END IF;
    END LOOP;
    RETURN coalesce(jsonb_typeof(detected -> 'dismissed' -> 'subjects') = 'object', false);
END $$;

CREATE INDEX IF NOT EXISTS records_hashes_idx ON records (id)
    WHERE receiptdb_holds_hash(uri, subjects, origins, detected);
