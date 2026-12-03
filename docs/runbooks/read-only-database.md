# The database is read-only

No alert of ours: every replica leaves the load balancer, so your cluster's readiness alerts
(`KubeDeploymentReplicasMismatch`, a balancer with no healthy targets) catch it. Found by its symptoms: `/ready`
answering 503 `the database is read-only (a standby, a failover in progress, or set read-only)`, the log line `not
ready: the database is read-only`, writes answering 503 `Unavailable` with the same reason, the error line
`database is read-only`, or connections refused with `session is read-only`.

## What it means

ReceiptDB serves only from a primary that takes writes. `/ready` checks it, every connection asks libpq for
`target_session_attrs=read-write`, and a write that finds the database read-only closes the pool's connections and
reopens them against a primary. So the database ReceiptDB reaches is a standby (a DSN or pooler still on the old
primary after a failover, or a failover still in progress), or it was set read-only: a provider's read-only mode (a
full disk on several managed services), `default_transaction_read_only`, or a promotion that hasn't finished.

## What is at risk

Nothing is served while it lasts, reads included: a replica on a read-only database takes no traffic. Nothing is
lost: no write was accepted.

## Confirm

What the server's connection finds (here the session was made read-only through the DSN's `options`, as a
provider's read-only mode makes it; yours shows your own DSN):

<!-- drill: confirm -->
```console
$ receipt config check
…
Database
  dsn                                      postgresql://receipt:***@db.internal:5432/receipt?options=-c%20default_transaction_read_only%3Don
  error                                    connection failed: connection to server at "10.0.4.12", port 5432 failed: session is read-only
…
error: RECEIPTDB_DSN: can't connect: connection failed: connection to server at "10.0.4.12", port 5432 failed: session is read-only
1 error: fix it before starting the server
```

On the database, whether it is a standby and whether it is set read-only:

<!-- drill: manual -->
```console
$ psql "$RECEIPTDB_DIRECT_DSN" -c "SELECT pg_is_in_recovery(), current_setting('default_transaction_read_only')"
```

## Fix

- **A standby** (`pg_is_in_recovery` is `t`): point the DSN, or the pooler, at the primary. After a failover this is
  the HA manager's read-write service; check the pooler followed it
  ([database-failover](database-failover.md)). The pods reconnect by themselves within seconds.
- **Set read-only** (`default_transaction_read_only` is `on`): find out why before lifting it. On a managed service it
  is usually a full disk: grow the storage, and the service lifts it. Set by hand, turn it off
  (`ALTER SYSTEM SET default_transaction_read_only = off` and `SELECT pg_reload_conf()`, or the role's or database's
  setting).

Cleared when the check connects and `/ready` answers 200:

<!-- drill: cleared -->
```console
$ receipt config check
…
Database
  dsn                                      postgresql://receipt:***@db.internal:5432/receipt
…
ok: every setting parses and the combinations work together
```

## Don't

- **Don't add `target_session_attrs=any` to the DSN** to make the error go away: the server then serves from a standby
  that can't take writes, and stale reads after a failover.
- **Don't restart the pods to clear it**: they reconnect by themselves once the database takes writes, and a restart
  only adds a cold start.

## When to call us

When `/ready` says read-only while `pg_is_in_recovery()` is `f` and `default_transaction_read_only` is `off` on the
database the DSN names. Send `receipt support-bundle --out bundle.tar.gz`.

---
**Verified by** `tests/runbooks/test_drills.py::test_read_only_database`, walked through on 2026-11-30 at commit 526e83e9.
