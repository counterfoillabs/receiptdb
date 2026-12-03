# Personal-data candidates nobody has decided

Alert: `ReceiptDBPiiCandidatesWaiting` (severity info).

## What it means

With the personal-data detector on (`RECEIPTDB_SCAN=pii`), ReceiptDB screens each new source and proposes the data
subjects it finds in it (an email address, a phone number, an IBAN, a name) as candidates. A candidate does nothing
until a person, or a rule (`RECEIPTDB_PII_PROMOTE`), promotes it: then the records it was found in name that subject.
The alert fires when the oldest proposal has waited longer than `piiCandidatesWaitingSeconds` (a week).

## What is at risk

Until a candidate is promoted, an erasure or a DSR by that identifier doesn't reach the records it was found in: their
text still holds it, and the certificate doesn't list them. A backlog nobody reviews is an erasure that silently
misses records.

## Confirm

The proposals waiting, each with its kind and how many records it was found in:

<!-- drill: confirm -->
```console
$ receipt pii candidates
person:bob.smith@example.com  proposed  EMAIL_ADDRESS  1 record
  0cd983a8e17f  mail://inbox/1
```

## Fix

Decide each one. A person (a customer, an employee): promote it, and the records it was found in name them from now
on:

<!-- drill: fix -->
```console
$ receipt pii promote person:bob.smith@example.com --reason "a customer: confirmed by the privacy team"
promoted on 1 record; 1 record relabelled, 0 approvals lapsed
```

Something that is never a person (a shared mailbox, a test address): dismiss it everywhere, and add it to the allow
list (`RECEIPTDB_PII_ALLOW_FILE`) so it isn't proposed again. Cleared when nothing waits:

<!-- drill: cleared -->
```console
$ receipt pii candidates
no proposed candidates
```

## Don't

- **Don't dismiss the backlog wholesale to clear the alert**: each dismissed person is one an erasure won't reach.
- **Don't promote everything by rule** (`RECEIPTDB_PII_PROMOTE`) without a cap: a rule that promotes shared addresses
  makes one person's erasure take everyone's records that mention them (`RECEIPTDB_PII_PROMOTE_MAX` bounds it).

## When to call us

When the detector proposes things that are plainly not personal data at a rate you can't review, or a promoted
subject's erasure misses a record it was found in. Send `receipt support-bundle --out bundle.tar.gz` and
`receipt pii candidates --status all` with the identifiers removed.

---
**Verified by** `tests/runbooks/test_drills.py::test_pii_candidates`, walked through on 2026-10-28 at commit eaa8f82.
