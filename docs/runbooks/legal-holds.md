# Legal holds: records kept through an erasure

No alert: a legal hold is a decision, not a fault. Found by its symptom: an erasure's certificate or `receipt erase`
saying `kept N records under legal hold`.

## What it means

A legal hold (`receipt hold place`) covers a source URI or a data subject. While it stands, an erasure or a retention
run keeps the records it covers (their status is `held`), and the certificate lists what was held back and why. When
the hold is released, the erasures it held back complete in the same step.

## What is at risk

Nothing, while the matter is open: holding is what the law asks. The risk is a hold nobody releases when the matter
closes, which keeps a person's data past every erasure they asked for, and a DSR request waiting on it
([dsr-deferred.md](dsr-deferred.md)).

## Confirm

The holds in force, each with what it covers:

<!-- drill: confirm -->
```console
$ receipt hold list
hold_d1ace76d118d7196  'Doe v. Acme'  person:rae  1 record  (litigation hold)
```

The DSR requests waiting on held records:

<!-- drill: pending -->
```console
$ receipt dsr pending
OT-1001  -  sha256:a52303825a8ad  deferred 2026-10-28  1 record held (hold_d1ace76d118d7196)
```

## Fix

When counsel says the matter is closed, release the hold, with the reason; the erasures it held back complete now,
and their certificates say so:

<!-- drill: fix -->
```console
$ receipt hold release <hold-id> --reason "matter closed: counsel's note of 28 October"
released hold_d1ace76d118d7196 (Doe v. Acme): completed 1 held-back erasure, 1 record erased
```

Cleared when the requests it held back have completed:

<!-- drill: cleared -->
```console
$ receipt dsr pending
no DSR requests waiting on held records
```

## Don't

- **Don't release a hold to clear a DSR backlog.** A hold is counsel's decision; releasing one early destroys evidence
  the matter needs, and cannot be undone.
- **Don't erase held records by hand** (SQL, or a new erasure with the hold released and placed again): the
  certificates then don't record what was kept and why.

## When to call us

When a released hold's erasures didn't complete (`receipt dsr pending` still lists its requests with no other hold or
requirement), or a hold covers far more records than its URI or subject should. Send `receipt support-bundle --out
bundle.tar.gz` and `receipt hold list --all --json`.

---
**Verified by** `tests/runbooks/test_drills.py::test_legal_holds`, walked through on 2026-10-28 at commit eaa8f82.
