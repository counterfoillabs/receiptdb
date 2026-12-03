-- 0.6: the events a signed-in user caused, by their name (decision 35, finding AV-2). An erasure of `user:<name>` as a
-- data subject (an asker, ADR-0020) replaces `detail.by` with the keyed hash written beside it (`by_h`) on every event
-- they caused; without this index that walked the whole event log for each such erasure. Partial: only events a
-- signed-in user caused carry `by_h`.
-- Locks: `CREATE INDEX` on `events` holds a SHARE lock for one scan of the table (writes to the event log wait for it,
-- reads don't); no row carries `by_h` before 0.6, so the index starts empty on an upgraded ledger.
CREATE INDEX IF NOT EXISTS events_by_user_idx ON events ((detail->>'by')) WHERE detail ? 'by_h';
