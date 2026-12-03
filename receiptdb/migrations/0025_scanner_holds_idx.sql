-- 1.0: what the new gauges read on every sample (M5-22), `GET /v1/status` and the metrics. The verdicts that can make
-- a scanner's hold (flagged, error), for `receiptdb_scanner_held_oldest_seconds` (ReceiptDBScannerHolds): a detector
-- keeps a verdict on every source it screened, so without this the gauge reads them all: 32 ms on 1M sources against
-- 1 ms with it. The held erasures by the DSR request they were held back from and by their subject, for
-- `receiptdb_dsr_requests_due_oldest_seconds` (ReceiptDBDsrDue), `receipt dsr pending` and the erasures that settle a
-- request: each open request read every row of `held_erasures`, one per held record and erasure (FR-1).
-- Locks: CREATE INDEX takes a SHARE lock on `scan_verdicts`, then on `held_erasures`, while it builds (scanners' writes,
-- then erasures, releases and retention runs, wait; reads don't), a pass over each table.
CREATE INDEX IF NOT EXISTS scan_verdicts_holds_idx ON scan_verdicts (record_id) WHERE outcome IN ('flagged', 'error');
CREATE INDEX IF NOT EXISTS held_erasures_dsr_request_idx ON held_erasures ((scope->>'dsr_request'));
CREATE INDEX IF NOT EXISTS held_erasures_subject_idx ON held_erasures (subject) WHERE subject IS NOT NULL;
