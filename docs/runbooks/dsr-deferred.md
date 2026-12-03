# Deferred DSR requests: due, or not reported

Alerts: `ReceiptDBDsrDue`, `ReceiptDBDsrUnreported`.

## What it means

A data-subject erasure request (from OneTrust, Transcend or `POST /v1/dsr/erasure`) whose records a legal hold or a
retention requirement kept is deferred: ReceiptDB erases the rest at once, keeps those records as `held`, and
records the request. That deferral is lawful and **never alerts**, however long the matter or the period lasts.

Two things can lose the request's deadline, and each has its alert:

- **Due**: no hold and no retention requirement keeps the request's records any more (a requirement ended or was
  retired), and they wait only for the next `receipt retention` run to erase them. The alert fires after
  `dsrDueSeconds` (two days, two missed runs of a daily retention job).
- **Not reported**: the platform hasn't been told the outcome: OneTrust not told the erasure was deferred, or any
  platform not told it completed. The alert fires after `dsrUnreportedSeconds` (an hour).

## What is at risk

A due request is a person's data kept past the point anything justifies keeping it, while the statutory month runs.
An unreported one looks unanswered in the platform: your privacy team chases it, or the deadline passes on a request
that was in fact handled.

## Confirm

The requests waiting, each with what keeps its records and how many the next retention run erases:

<!-- drill: confirm -->
```console
$ receipt dsr pending
OT-1001  onetrust  sha256:a52303825a8ad  deferred 2026-10-23  1 record held (nothing; 1 erased at the next `receipt retention`)
```

Completed requests too, with those whose platform hasn't been told:

<!-- drill: all -->
```console
$ receipt dsr pending --all
OT-1001  onetrust  sha256:a52303825a8ad  deferred 2026-10-23  completed 2026-10-28, not yet reported
```

## Fix

**Due.** Run the retention job's completion now; it erases the records nothing keeps and completes their requests,
each with a certificate:

<!-- drill: fix -->
```console
$ receipt retention --complete-only
completed 1 deferred erasure: 1 record
```

Then find why the scheduled run didn't: the chart's retention CronJob (`retentionJob`) off, failing, or never
scheduled. Cleared when nothing is due (`receiptdb_dsr_requests_due_oldest_seconds` is 0):

<!-- drill: cleared -->
```console
$ receipt dsr pending
no DSR requests waiting on held records
```

**Not reported.** The platform's poller or reporter tells it; fix that and it catches up on its next pass: OneTrust
([onetrust.md](onetrust.md)), or Transcend's reporter (its log says why a report failed). The alert clears when the
platform has been told (`receiptdb_dsr_requests_unreported_oldest_seconds` is 0).

## Don't

- **Don't release a legal hold or retire a retention requirement to move a request along**: a deferral by either is
  the law working, not a fault. Only counsel releases a hold ([legal-holds.md](legal-holds.md)).
- **Don't mark a request reported in the database**: the platform then never hears, and the person's request stays
  open there.

## When to call us

When `receipt retention --complete-only` runs and the request is still listed with nothing keeping it, or a platform
is reachable and its requests stay unreported. Send `receipt support-bundle --out bundle.tar.gz` and
`receipt dsr pending --all --json`.

---
**Verified by** `tests/runbooks/test_drills.py::test_dsr_deferred`, walked through on 2026-10-28 at commit eaa8f82.
