# Quarantine: sources a scanner holds for review

Alert: `ReceiptDBScannerHolds`.

## What it means

An ingestion scanner (`RECEIPTDB_SCAN`: the heuristics, a classifier, the personal-data detector) flagged a new
source, so ReceiptDB quarantined it: kept, with the verdict, but out of every read until a person decides. The alert
fires when the oldest such source has waited longer than `scannerHoldsSeconds` (a day by default). A scanner that
couldn't answer quarantines too (`--outcome error`); the next write of the same source screens it again.

## What is at risk

Quarantined content is invisible to search, to answers and to every export: a document someone needs is missing from
the answers it should ground, and nobody is told. Left long enough, the review never happens.

## Confirm

How many records are quarantined, by kind:

<!-- drill: confirm -->
```console
$ receipt status
quarantined: 1 source
active embedding model: None
```

Which sources, newest first, with the scanner's reason and when it quarantined them:

<!-- drill: list -->
```console
$ curl -s -H "Authorization: Bearer $RECEIPTDB_API_KEY" "$RECEIPTDB_URL/v1/records?status=quarantined" | jq -c '.records[] | {uri, status_reason, status_changed_at}'
{"uri":"web://tips/allowance","status_reason":"quarantine: looks like an injection","status_changed_at":"2026-10-26T15:26:36.744144+00:00"}
```

## Fix

Read each source and its verdict. A source that is safe (the scanner was wrong) is released, by its URI, with a note
of who decided and why; what derives from it follows:

<!-- drill: fix -->
```console
$ receipt release web://tips/allowance --note "reviewed by the records team: a false positive"
released 1 record: 1 source
```

A source that is what the scanner said stays quarantined until you erase it (`receipt erase --uri …`). Cleared when
nothing waits (`receiptdb_scanner_held_oldest_seconds` is 0):

<!-- drill: cleared -->
```console
$ receipt status
   active: 1 source
active embedding model: None
```

## Don't

- **Don't release everything a scanner flagged** (`receipt release --outcome flagged`) to clear the alert: that
  serves every flagged source, injections included, to every reader. Release by URI after reading each.
- **Don't turn the scanner off** (`RECEIPTDB_SCAN` unset) to stop new quarantines: new sources then go unscreened,
  and the ones waiting still wait.
- **Don't edit `records.status` in SQL**: a release writes the audit event, the note and the descendants' status; an
  edit does none of that.

## When to call us

When a scanner flags most of what you ingest (a false-positive rate you can't review), or a released source is
quarantined again on its next write. Send `receipt support-bundle --out bundle.tar.gz` and, if you can share them,
the verdicts (`categories`, `score`) of a few flagged sources, never their text.

---
**Verified by** `tests/runbooks/test_drills.py::test_quarantine`, walked through on 2026-10-28 at commit eaa8f82.
