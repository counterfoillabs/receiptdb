# A ledger whose preparation keeps failing

Alert: `ReceiptDBTenantNotReady`.

## What it means

After it starts, each API replica prepares each ledger (the default schema, and with Enterprise each tenant's) in the
background, on a direct connection of its own: an extension's conversion, and a rebuild of sealed vectors lost in a
crash, a failover or a restore (the server notices a new database incarnation by itself), or found older than the key
store's destroyed keys. A preparation that fails is tried again every 60 seconds, and the ledger is listed as not ready
meanwhile; one another process is running is tried again too, but not listed. The server's log says why: `preparing the
ledger in schema … failed`, with the error.

## What is at risk

Until it succeeds, the ledger's searches may answer 503, and with Enterprise the tenant's readiness check says why
(`GET /v1/tenants/{name}/ready`: its `vectors` field `rebuilding`, or `checking` while the sealed vectors wait for
their check against a separate key store). Writes are unaffected.

## Confirm

The ledgers waiting for their retry:

<!-- drill: confirm -->
```console
$ curl -s -H "Authorization: Bearer $RECEIPTDB_API_KEY" "$RECEIPTDB_URL/v1/status" | jq .tenants_not_ready
[
  "default"
]
```

Why, from the log (the line after `preparing the ledger in schema … failed` is the error; when the database was
away, a failover or a restart, the line itself says so, as a warning ending `the database went away (…); retrying`,
and the next try follows by itself):

<!-- drill: manual -->
```console
$ kubectl logs deployment/receiptdb | grep -A3 "preparing the ledger"
```

## Fix

Fix what the error names. The common one is the database refusing the direct connection (`too many clients
already`: lower `RECEIPTDB_POOL_SIZE` or the replicas, or raise the database's `max_connections`); a vector rebuild's
error names the key it couldn't use, and a connection error from the rebuild's check, with the tenant's readiness
`checking`, is the key store (`RECEIPTDB_KEYSTORE_DSN`) out of reach. The next retry, within a minute, prepares it. Cleared when nothing waits:

<!-- drill: cleared -->
```console
$ curl -s -H "Authorization: Bearer $RECEIPTDB_API_KEY" "$RECEIPTDB_URL/v1/status" | jq .tenants_not_ready
[]
```

## Don't

- **Don't restart the pods in a loop** to hurry the retry: each start prepares every ledger again, which is more work
  for the database that is already refusing it.

## When to call us

When the error is ours (a conversion that raises on your data, not a connection or a key), or a ledger stays not ready
after its error is gone. Send `receipt support-bundle --out bundle.tar.gz` (it records each ledger's readiness) and
the log lines around `preparing the ledger`.

---
**Verified by** `tests/runbooks/test_drills.py::test_tenant_not_ready`, walked through on 2026-10-28 at commit eaa8f82.
