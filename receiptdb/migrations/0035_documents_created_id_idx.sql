-- 1.0: the records listing without the plumbing (M7-01, finding DL-2). `GET /v1/records?exclude_kind=chunk,part,embedding`
-- (the explorer's Records page) lists sources, answers, summaries and memories newest first; on `records_created_id_idx`
-- (0004) each page walks every chunk, part and embedding newer than its last row, which on a connector-fed ledger is
-- most of the table. A partial index over the other kinds lets the page seek to where the last one ended and read only
-- its own rows. The listing writes the excluded kinds as constants, so the planner proves the predicate.
-- Locks: CREATE INDEX takes a SHARE lock on `records` while it builds, a pass over the table: writes wait, reads don't
-- (seconds per million records). Safe to run again from its start.
CREATE INDEX IF NOT EXISTS records_documents_created_id_idx ON records (created_at, id)
    WHERE kind NOT IN ('chunk', 'part', 'embedding');
