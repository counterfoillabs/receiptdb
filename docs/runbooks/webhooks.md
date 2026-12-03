# Webhooks: lagging, dead letters, the delivery thread down

Alerts: `ReceiptDBWebhookLagging`, `ReceiptDBWebhookDeadLetters`, `ReceiptDBWebhookDelivererDown`.

## What it means

ReceiptDB sends each change-feed event to the webhook endpoint (`RECEIPTDB_WEBHOOK_URL`) in order, from a delivery
thread every API replica runs; one live replica delivers for all of them. **Lagging**: the oldest event not yet
delivered is older than `webhookLagSeconds` (an hour by default), because the receiver is down, is refusing, or is
slower than the events, or the primary isn't getting its standby's acknowledgement (each delivery waits for it). **Dead letters**: the receiver refused an event through every retry (a 4xx other than 401, 403,
404, 408, 410 and 429, `RECEIPTDB_WEBHOOK_MAX_ATTEMPTS` times, five by default), so it is no longer sent and the events after it went on. **The delivery thread down**: no replica's
thread is running, and the same thread carries the SIEM sinks, the answer-span sinks and the OpenLineage export.

## What is at risk

Your receiver acts on these events: a retraction, a relabel or an erasure it hasn't had is a copy elsewhere still
serving what ReceiptDB withdrew. A dead letter is never sent again unless someone replays it. With the delivery thread
down, every sink stops at once, and an erasure's deletion in an observability tool waits with it.

## Confirm

The refused events, oldest first, with the receiver's last answer:

<!-- drill: confirm -->
```console
$ receipt webhook dead-letters
4  retract_ids    dead     5 refusals, last HTTP 422: cannot parse event
```

Whether this replica's delivery thread runs (`false`: it has stopped):

<!-- drill: deliverer -->
```console
$ curl -s -H "Authorization: Bearer $RECEIPTDB_API_KEY" "$RECEIPTDB_URL/v1/status" | jq .webhooks.running
false
```

## Fix

**Dead letters.** Fix the receiver first: the last error says what it refused (an event it can't parse, a
field it rejects). Then send them again; the endpoint's next round does it, in order:

<!-- drill: fix -->
```console
$ receipt webhook dead-letters --replay
1 dead letter will be sent again by the endpoint's next round
```

Cleared when the list is empty and `receiptdb_webhook_dead_letters` is 0:

<!-- drill: cleared -->
```console
$ receipt webhook dead-letters
no refused events
```

**Lagging with no dead letters.** The receiver is down or slow: events wait, retried with a backoff, and are never
dropped. Bring the receiver back; the lag falls as the backlog drains (`receiptdb_webhook_lag_seconds`). A backlog
drains at about 12,900 feed events a second on a pair of 32-vCPU servers
([benchmarks](../benchmarks.md#a-million-events-and-a-million-answers)), every operation counted, whether or not the
endpoint takes it.

**Lagging, and the log says "the fence before a webhook POST".** Before each POST the
round records the batch in one commit, and that commit waits for a synchronous standby. The line says it blocked for 30
seconds and was cancelled, or came back with a warning ("canceling wait for synchronous replication"): the primary
isn't getting its standby's acknowledgement, so nothing was sent. Check the standby is up and streaming
(`SELECT application_name, state, sync_state FROM pg_stat_replication` on the primary) and that
`synchronous_standby_names` names it (`SHOW synchronous_standby_names`; your HA manager, such as Patroni, sets it).
Once the standby acknowledges again, delivery resumes by itself, after at most the endpoint's backoff (five minutes).
With no standby planned, clear `synchronous_standby_names`: every write on the primary waits on it, not only delivery.

**The delivery thread down.** Each API replica restarts its thread only when it starts, so restart the API pods, then
check the gauge is back at 1:

<!-- drill: manual -->
```console
$ kubectl rollout restart deployment/receiptdb
$ kubectl rollout status deployment/receiptdb
# in Prometheus: max by (namespace) (receiptdb_webhook_deliverer_up) is 1 again
```

## Don't

- **Don't discard dead letters to clear the alert** (`--discard`): the receiver never gets those events, and nothing
  sends them again. Discard only an event the receiver must never act on, and say why in your ticket.
- **Don't replay before the receiver is fixed**: each replayed event is refused through its retries again and comes back as a
  dead letter.
- **Don't point `RECEIPTDB_WEBHOOK_URL` at a new receiver to skip a backlog**: the cursor stays where it was, and the
  new receiver gets the old events.

## When to call us

When the receiver accepts the events (it answers 2xx to a test delivery) and they still dead-letter, or the delivery
thread stops again after a restart. Send `receipt support-bundle --out bundle.tar.gz` from an API pod and the
`receipt webhook dead-letters --json` output.

---
**Verified by** `tests/runbooks/test_drills.py::test_webhooks`, walked through on 2026-10-28 at commit eaa8f82.
