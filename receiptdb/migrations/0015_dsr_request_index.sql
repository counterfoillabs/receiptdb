-- 0.6: the erase event of a DSR platform's request, by the request's ID (roadmap M3-24, review finding AJ-3). An
-- erasure asked for a subject nothing names any more (never stored, or erased by an earlier pass whose report was
-- lost) looks up the earlier erase event by `detail->>'dsr_request'` to cite it; without this index that walked the
-- whole event log for the common case, a request about someone the ledger never held. Partial: only erase events made
-- through the DSR target carry the key, so the index holds a row per such erasure.
-- Locks: `CREATE INDEX` on `events` holds a SHARE lock for one scan of the table (writes to the event log wait for it,
-- reads don't); the index is written only for the rows that have the key.
CREATE INDEX IF NOT EXISTS events_dsr_request_idx ON events ((detail->>'dsr_request')) WHERE detail ? 'dsr_request';
