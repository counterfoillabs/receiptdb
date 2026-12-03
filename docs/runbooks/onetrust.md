# OneTrust polls aren't succeeding

Alert: `ReceiptDBOneTrustPollOverdue`.

## What it means

With `RECEIPTDB_ONETRUST_URL` set, one API replica at a time polls OneTrust every `RECEIPTDB_ONETRUST_POLL_SECONDS`
(300) for data-subject requests, carries out each subtask ReceiptDB is assigned (an erasure, an access export) and
reports it done. The alert fires when no poll has succeeded for `onetrustMissedIntervals` (3) of its intervals. The
last poll's outcome says why: `refused` (OneTrust refused ReceiptDB's client: a rotated secret, a missing scope),
`unavailable` (OneTrust unreachable, or answering 429 or 5xx), or `partial` (a subtask not done: the log names the
request).

## What is at risk

Requests are ageing in OneTrust toward their statutory deadline, and nothing is erased or exported for them meanwhile.

## Confirm

The last poll's outcome and its error:

<!-- drill: confirm -->
```console
$ curl -s -H "Authorization: Bearer $RECEIPTDB_API_KEY" "$RECEIPTDB_URL/v1/status" | jq .onetrust.outcome
"refused"
$ curl -s -H "Authorization: Bearer $RECEIPTDB_API_KEY" "$RECEIPTDB_URL/v1/status" | jq .onetrust.error
"OneTrust answered 401 to POST /api/access/v1/oauth/token: {\"error\": \"invalid_client\"} (check RECEIPTDB_ONETRUST_CLIENT_ID and _CLIENT_SECRET, and that the client has the DSAR_WRITE and ATTACHMENT scopes)"
```

## Fix

**`refused`.** Issue a new client secret in OneTrust (or grant the client the `DSAR_WRITE` and `ATTACHMENT` scopes),
put it in the `receiptdb` Secret as `RECEIPTDB_ONETRUST_CLIENT_SECRET`, and restart the API pods; the next poll picks
up every request that waited. **`unavailable`.** OneTrust's status, or the network path to it (a proxy, an egress
rule); the poller tries again each interval by itself. **`partial`.** The server's error log names the request and
why its subtask failed. Cleared when a poll succeeds:

<!-- drill: cleared -->
```console
$ curl -s -H "Authorization: Bearer $RECEIPTDB_API_KEY" "$RECEIPTDB_URL/v1/status" | jq .onetrust.outcome
"ok"
```

## Don't

- **Don't complete the subtasks by hand in OneTrust** to clear the queue: ReceiptDB hasn't erased or exported for
  them, and the request's record says it has.
- **Don't shorten the poll interval** to catch up: each poll takes every waiting request anyway, and a shorter interval
  only spends OneTrust's rate limit.

## When to call us

When OneTrust accepts the client's secret elsewhere (a token request by hand) and still refuses the poller, or the
outcome stays `partial` for the same request after its cause is fixed. Send `receipt support-bundle --out
bundle.tar.gz` and the server's log lines for the failing poll.

---
**Verified by** `tests/runbooks/test_drills.py::test_onetrust`, walked through on 2026-10-28 at commit eaa8f82.
