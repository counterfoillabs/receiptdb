# A stuck cascade: a retraction, an erasure or a relabel that won't finish

No alert of ours: the caller gets the error and retries. Found by its symptom: `CascadeTimeout` (504),
`CascadeContention` (409), `CascadeBusy` or `Busy` (503), `exceeded the cascade ceiling`, `waited too long for a
lock`, `waiting for a cascade slot`, or the log line `records changed so far` every 10 seconds.

## What it means

A retraction, an erasure, a supersession or a relabel changes a record and everything derived from it, in one
transaction: all of it or none. Four things stop one, and each rolls back whole, so nothing is half-changed:

- **The ceiling** (`CascadeTimeout`, 504): the cascade ran longer than `RECEIPTDB_CASCADE_TIMEOUT`. A very wide
  operation (a prefix over a large corpus, a subject named in millions of records) is the usual cause.
- **Contention** (`CascadeContention`, 409): new records kept deriving from the ones it was changing, through every
  one of its passes: an ingest is writing into the same documents.
- **No slot** (`CascadeBusy`, 503; the CLI's `waiting for a cascade slot`): it reaches more than 20,000 records and
  `RECEIPTDB_CASCADE_SLOTS` such cascades are already running against the database. It was refused before it changed
  anything; retry after its `Retry-After` (the CLI waits by itself). `/v1/status`'s `cascades` shows the slots in use,
  and `mismatch` when a process is configured with more slots than this one (set it the same everywhere).
- **A lock** (`Busy`, 503, or `waited too long for a lock`): another transaction holds a lock the cascade needs, for
  longer than `RECEIPTDB_LOCK_TIMEOUT`: a long-running transaction, a migration, a manual `LOCK`.

While a long cascade runs, the log says `… records changed so far, pass …` every 10 seconds.

## What is at risk

Until it completes, what it was withdrawing is still served: a retracted document still grounds answers, an erased
subject's records are still there. A caller that gives up after the error leaves it so.

## Confirm

The error says which of the four it is. For a lock, the sessions holding transactions open for more than a minute
(`psql` against the database):

<!-- drill: manual -->
```console
$ psql "$RECEIPTDB_DIRECT_DSN" -c "SELECT pid, now() - xact_start AS open_for, state, left(query, 60) AS query FROM pg_stat_activity WHERE datname = current_database() AND xact_start < now() - interval '1 minute' ORDER BY xact_start"
```

The command, refused while another transaction holds the lock, and a wide one past the ceiling:

<!-- drill: confirm -->
```console
$ receipt retract doc://handbook/2025 --reason "superseded by the 2026 handbook"
receipt: error: waited too long for a lock held by another transaction (canceling statement due to lock timeout): run the command again
```

<!-- drill: ceiling -->
```console
$ receipt retract doc://archive/2019 --reason "outside the retention period"
receipt: error: retract exceeded the cascade ceiling of 600 s and was rolled back; nothing changed. Narrow the operation (retract by IDs, erase one subject) or raise RECEIPTDB_CASCADE_TIMEOUT
```

## Fix

**A lock.** Wait for the holder to finish, or end it (`SELECT pg_terminate_backend(<pid>)` for a session you know is
stuck), then run the operation again:

<!-- drill: fix -->
```console
$ receipt retract doc://handbook/2025 --reason "superseded by the 2026 handbook"
retract: 1 record
  source          1   retract
✓ committed in one transaction
```

**Contention.** Pause the ingest that writes into those documents, or run the operation when it is quiet; then run
it again. **The ceiling.** Narrow the operation (retract by IDs, erase one subject at a time, a narrower prefix), or
raise `RECEIPTDB_CASCADE_TIMEOUT` (seconds) for this one command:

<!-- drill: raised -->
```console
$ RECEIPTDB_CASCADE_TIMEOUT=3600 receipt retract doc://archive/2019 --reason "outside the retention period"
retract: 3001 records
  chunk        3000   retract
  source          1   retract
✓ committed in one transaction
```

## Don't

- **Don't raise `RECEIPTDB_CASCADE_TIMEOUT` on the API servers** to get one operation through: the ceiling protects
  every other request from a cascade holding its locks. Raise it for the one command.
- **Don't retract records by hand in SQL**: the status of the descendants, the re-derivation queue, the audit event
  and the webhook all come from the cascade.

## When to call us

When a narrow operation (one URI, one subject) hits the ceiling, or contention repeats with no ingest running. Send
`receipt support-bundle --out bundle.tar.gz` and the log lines `records changed so far` for that operation.

---
**Verified by** `tests/runbooks/test_drills.py::test_cascade`, walked through on 2026-10-28 at commit eaa8f82.
