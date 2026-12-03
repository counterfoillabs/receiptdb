# The re-derivation queue isn't draining

Alert: `ReceiptDBRederiveBacklog` (only with `prometheusRule.rederiveOldestSeconds` set).

## What it means

When a source is retracted or superseded, ReceiptDB marks what derives from it (a summary, a digest, an extraction
built from several inputs) and queues each for rebuilding from the inputs that remain. ReceiptDB doesn't rebuild them
itself: your worker does, with the transforms only it knows (`Ledger.rederive()` in Python, or `GET /v1/rederive?claim=true`
then `POST /v1/rederive/{id}` over HTTP). The alert fires when the oldest queued item has waited longer than
`rederiveOldestSeconds`; it is off by default, since a deployment with no worker would alert for ever.

## What is at risk

Until it is rebuilt, the derivative stays withdrawn with its source, so whatever it served (a summary searches find,
an extraction an agent reads) is missing from answers. Nothing wrong is served: the risk is answers that are worse
than they should be.

## Confirm

How many items wait, and how old the oldest is (seconds):

<!-- drill: confirm -->
```console
$ curl -s -H "Authorization: Bearer $RECEIPTDB_API_KEY" "$RECEIPTDB_URL/v1/status" | jq .queues.rederive_pending
1
$ curl -s -H "Authorization: Bearer $RECEIPTDB_API_KEY" "$RECEIPTDB_URL/v1/status" | jq .queues.rederive_oldest_seconds
7200.10528
```

What they are, oldest first, with the transform your worker needs a handler for:

<!-- drill: items -->
```console
$ curl -s -H "Authorization: Bearer $RECEIPTDB_API_KEY" "$RECEIPTDB_URL/v1/rederive" | jq -c '.items[] | {record_id, kind, transform, reason}'
{"record_id":"7164143767cf27d1be0a0ba92680d3585e7df695153c1896d53fbe8129dab39c","kind":"summary","transform":"summarize:rules@1","reason":"phishing"}
```

## Fix

Start the worker, or find why it stopped: its own log, its credentials (the routes need the `admin` scope), or a
transform it has no handler for (those items stay queued: a handler keyed by the transform's prefix, such as
`summarize:`, covers every version of it). Cleared when the queue is empty:

<!-- drill: cleared -->
```console
$ curl -s -H "Authorization: Bearer $RECEIPTDB_API_KEY" "$RECEIPTDB_URL/v1/status" | jq .queues.rederive_pending
0
```

## Don't

- **Don't delete rows from `rederive_queue`** to clear the alert: the derivatives then stay withdrawn for good, and
  nothing records that they weren't rebuilt.
- **Don't claim items by hand** (`?claim=true`) to look at them: a claim hides them from the worker for its lease
  (15 minutes by default). Look without `claim`.

## When to call us

When the worker completes items and they come back, or the queue grows with no retractions or supersessions to
explain it. Send `receipt support-bundle --out bundle.tar.gz` and the worker's log.

---
**Verified by** `tests/runbooks/test_drills.py::test_rederive`, walked through on 2026-10-28 at commit eaa8f82.
