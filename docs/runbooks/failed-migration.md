# A failed migration: the upgrade stopped

No alert of ours: a pod whose schema upgrade failed can't export a metric. Your cluster's alerts catch it:
`KubePodNotReady` and `KubeDeploymentRolloutStuck` (the init container, not `KubePodCrashLooping`), and at an upgrade
`helm upgrade --wait` timing out. Found by its symptom: an API pod in `Init:Error` or `Init:CrashLoopBackOff`, and
`the upgrade stopped:` in its `migrate` container's log.

## What it means

The chart runs `receipt migrate` in each API pod's `migrate` init container before the server starts. Each migration
runs in its own transaction: one that fails is rolled back whole, the ones before it stay applied, and the schema is
left at the last good version. The API container never starts, so there is no `/ready` to ask.

## What is at risk

The pods of the new release don't start; the old release's pods keep serving (a rolling upgrade waits), so nothing is
lost, but the upgrade is stuck until someone acts. Nothing is half-applied.

## Confirm

The pod and its init container's log (the error is the line after `the upgrade stopped:`):

<!-- drill: manual -->
```console
$ kubectl get pods -l app.kubernetes.io/name=receiptdb
$ kubectl logs <pod> -c migrate
```

The same from any machine with the release installed and `RECEIPTDB_DSN` set:

<!-- drill: confirm -->
```console
$ receipt migrate
core in receipt: upgrading from version 43 to 44, 1 migration
core in receipt: baseline confirmed in 0.00 s
core in receipt: 0044_example.sql failed after 0.00 s and was rolled back; the schema stays at version 43, the migrations before it kept: division by zero
receipt: error: the upgrade stopped: division by zero; the migrations before it are kept, and running `receipt migrate` again continues from there
```

## Fix

Fix what the error names. The common ones: the database's disk full; the role lacking `CREATE` on the schema or
the right to create the `vector` extension; a managed database's parameter a step needs. A lock is not
one of them: a step that waits for a lock gives way and tries again for as long as it takes, and its log says whom it
waits for (`waited … for a lock and gave way`, `waiting for the migration lock, held by …`): end that session, or
wait for it. Then run it again: it continues from the last good version.

<!-- drill: fix -->
```console
$ receipt migrate
core in receipt: upgrading from version 43 to 44, 1 migration
core in receipt: baseline confirmed in 0.00 s
core in receipt: 0044_example.sql applied in 0.00 s (version 44 of 44)
core in receipt: at version 44, 0.01 s in all
1 migration applied in 0.0 s; schema receipt is current
```

Then let the pods retry (`kubectl delete pod <pod>`, or the init container's own backoff). Cleared when it has nothing
left to do and the pods are ready:

<!-- drill: cleared -->
```console
$ receipt migrate --json
{
  "schemas": [
    "receipt"
  ],
  "steps": [],
  "hashes": [],
  "seconds": 0.008
}
```

## Don't

- **Don't edit `schema_versions`** to skip a migration: the schema then claims a version it doesn't have, and every
  later migration and the server's readiness check trust it.
- **Don't roll the release back over a partly upgraded schema** without reading [upgrading.md](../ops/upgrading.md): the
  older release refuses a newer schema, by design.
- **Don't run the failed migration's SQL by hand**: it is recorded with its hash, and a hand-run copy isn't.

## When to call us

When the error is in our SQL (a syntax error, a constraint our data breaks) rather than your database's state, or the
same migration fails after its cause is fixed. Send `receipt support-bundle --out bundle.tar.gz` and the `migrate`
container's whole log.

---
**Verified by** `tests/runbooks/test_drills.py::test_failed_migration`, walked through on 2026-10-30 at commit 6518b0f.
