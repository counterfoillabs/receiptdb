-- 1.0: the ACL index keeps no pending list (M5-33, perf P24). With GIN's default `fastupdate = on` an insert appends
-- its entries to a list every scan of the index reads whole, until a vacuum or the writer that passes
-- `gin_pending_list_limit` (4 MB) merges it: a restricted caller's filter-first search and the selectivity count,
-- which lead with this index, read up to 4 MB more after a bulk write. With it off each
-- insert goes into the tree. The list is merged first, with writers running; then the storage parameter is set; then
-- what arrived between is merged.
-- Locks: ALTER INDEX takes an ACCESS EXCLUSIVE lock on `records_acl_principals_idx` (not on `records`) until this
-- migration commits: a catalogue update and the merge of the entries written since the first one, brief. While
-- it waits for running statements on `records` (at most LOCK_TRY), inserts into `records` and the searches that
-- would plan with the index wait behind it.
SELECT gin_clean_pending_list('records_acl_principals_idx'::regclass);
ALTER INDEX records_acl_principals_idx SET (fastupdate = off);
SELECT gin_clean_pending_list('records_acl_principals_idx'::regclass);
