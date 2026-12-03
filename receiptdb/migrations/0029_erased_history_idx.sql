-- 1.0: the status changes to erased, by time (M6-28), which `receipt verify-receipt` counts against the erase event
-- logged at that time (its `count`): more records made erased at an erasure's time than it erased fail the check. On
-- `status_history`, not `records`: an index on a status column of `records` would end its HOT status updates (0008).
-- Apart from 0028, so each migration's lock is on one table.
-- Locks: CREATE INDEX takes a SHARE lock on `status_history` while it builds, a pass over the table: status changes
-- (which the trigger records there) wait; reads don't. Safe to run again from its start.
CREATE INDEX IF NOT EXISTS status_history_erased_at_idx ON status_history (at) WHERE new_status = 'erased';
