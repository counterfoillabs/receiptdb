-- 1.0: no key destruction waits any more (M5-09 F2 B, decision 2). With a separate key store an erasure by subject
-- destroys the key as its transaction's last act and fails, nothing erased, when the key store can't be reached, so
-- nothing is queued in `key_destructions` (0011). A row an earlier release left is a key that still decrypts the
-- subject's sealed copies: the upgrade stops rather than drop it (decision 27 owes 0.x installs nothing, but an
-- erasure is never lost silently). Locks `key_destructions` alone (ACCESS EXCLUSIVE, before its count, so no
-- earlier release's erasure adds a row after it), for an instant.
DO $$
DECLARE
    n bigint;
BEGIN
    IF to_regclass('key_destructions') IS NULL THEN
        RETURN;
    END IF;
    EXECUTE 'LOCK TABLE key_destructions IN ACCESS EXCLUSIVE MODE';
    EXECUTE 'SELECT count(*) FROM key_destructions' INTO n;
    IF n > 0 THEN
        RAISE EXCEPTION '% key destruction(s) recorded by an earlier release were never done in the key store; run '
                        '`receipt-ee key-destructions --retry` with that release, then upgrade', n;
    END IF;
END $$;
DROP TABLE IF EXISTS key_destructions;
