-- 0.5: key destruction that survives a failure (roadmap M2-04). With crypto-shredding and a separate key store
-- (RECEIPTDB_KEYSTORE_DSN), an erasure by subject can't destroy the key in its own transaction: the key lives in
-- another database. The erasure records the destruction here, in its transaction; it is done right after the
-- commit and the row deleted. If the key store is unreachable then (or the process stops), the row stays and the
-- destruction is retried before the next erasure and at the next start; the certificate says `key_destroyed:
-- "pending"`. `key_row` is the key store's lookup value: a keyed hash, never the subject. With the keys in the
-- ledger's own database the destruction is part of the erasure's transaction and this table stays empty.
CREATE TABLE IF NOT EXISTS key_destructions (
    key_row      text PRIMARY KEY,
    requested_at timestamptz NOT NULL DEFAULT now()
);
