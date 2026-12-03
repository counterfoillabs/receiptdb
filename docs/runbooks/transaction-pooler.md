# A transaction-mode pooler in the way

No alert of ours: the server refuses to start, so its pods restart; your cluster's `KubePodCrashLooping` catches it,
and at an upgrade `helm upgrade --wait` times out. Found by its symptom, the start's error: `goes through a
transaction-mode pooler`, or `RECEIPTDB_POOLER=transaction needs RECEIPTDB_DIRECT_DSN`.

## What it means

By default ReceiptDB keeps state on its connections (the schema in `search_path`, session advisory locks for the
schema setup, webhook delivery and index builds, automatic prepared statements), which a transaction-mode pooler
(PgBouncer `pool_mode = transaction`, RDS Proxy) hands to another client between transactions. So it checks: a
`RECEIPTDB_DSN` through such a pooler is refused unless `RECEIPTDB_POOLER=transaction` says so, and then
`RECEIPTDB_DIRECT_DSN`, a connection around the pooler for the work that needs a session, is required and must not
go through one too. The command line (`receipt`) always needs a direct connection or a session pooler.

## What is at risk

The API pods don't start, so the release is down (or a rolling upgrade is stuck behind the old pods). Nothing in the
database is touched: the check runs before anything is written.

## Confirm

The start's checks, run from any machine with the deployment's settings:

<!-- drill: confirm -->
```console
$ receipt config check
Server
  RECEIPTDB_DSN                            postgresql://receipt:***@pgbouncer.internal:6432/receipt
  RECEIPTDB_DIRECT_DSN                     (unset)
…
  RECEIPTDB_POOLER                         session
…
Database
  dsn                                      postgresql://receipt:***@pgbouncer.internal:6432/receipt
…
  pooling                                  failed
…
error: the RECEIPTDB_DSN connection goes through a transaction-mode pooler (PgBouncer pool_mode = transaction, RDS Proxy), which hands one client's session state to another. The API server supports one with RECEIPTDB_POOLER=transaction and RECEIPTDB_DIRECT_DSN; the library, CLI and MCP server (Ledger.connect) need a direct connection or session pooling (PgBouncer pool_mode = session); see docs/ops/postgres.md
1 error: fix it before starting the server
```

## Fix

Either point `RECEIPTDB_DSN` at the database or a session-mode pooler, or keep the transaction pooler and say so,
with a direct connection beside it; in the chart, both go in the `receiptdb` Secret:

<!-- drill: manual -->
```console
RECEIPTDB_POOLER=transaction
RECEIPTDB_DIRECT_DSN=postgresql://receipt:…@db.internal:5432/receipt
```

Name the primary the way your pooler finds it (the HA manager's read-write service, or every node with
`target_session_attrs=read-write`), so a failover moves both; the server refuses a direct DSN that reaches another
database ([database-failover](database-failover.md)).

Cleared when the check passes and the pods start:

<!-- drill: cleared -->
```console
$ receipt config check
Server
  RECEIPTDB_DSN                            postgresql://receipt:***@pgbouncer.internal:6432/receipt
  RECEIPTDB_DIRECT_DSN                     postgresql://receipt:***@db.internal:5432/receipt
…
  RECEIPTDB_POOLER                         transaction
…
Database
  dsn                                      postgresql://receipt:***@pgbouncer.internal:6432/receipt
…
  pooling                                  transaction (RECEIPTDB_DIRECT_DSN gives sessions of their own)
…
ok: every setting parses and the combinations work together
```

## Don't

- **Don't set `RECEIPTDB_POOLER=transaction` without the direct DSN**, or point the direct DSN at the same pooler:
  the start refuses both, and a session lock taken through the pooler would be someone else's.
- **Don't switch the pooler to session mode for everything to clear it** without sizing it: each API process holds
  `RECEIPTDB_POOL_SIZE` connections, and session mode gives each its own server connection.

## When to call us

When the check says a pooler is in the way and there is none between the pods and the database (a proxy you didn't
know about is the usual answer), or the direct connection is refused for a reason the error doesn't explain. Send
`receipt support-bundle --out bundle.tar.gz` (it records the pooler mode, never a connection string).

---
**Verified by** `tests/runbooks/test_drills.py::test_transaction_pooler`, walked through on 2026-10-30 at commit 6518b0f.
