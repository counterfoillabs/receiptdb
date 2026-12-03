# Answer spans: an erasure a tool refused, or a sink behind

Alerts: `ReceiptDBErasureNotApplied`, `ReceiptDBAnswerSpansLagging`.

## What it means

With an LLM observability tool configured (Langfuse: `RECEIPTDB_LANGFUSE_*`; Phoenix: `RECEIPTDB_PHOENIX_*`), each
recorded answer is sent to it as a trace, and an erasure that erases an answer deletes its trace there too
(`RECEIPTDB_ANSWER_SPANS_ERASE`, on by default). **Not applied**: the tool refused the deletion as a matter of
rights, not of an outage (a streak of 401, 403, 404 or 410, or a refusal that dead-lettered the erase event).
**Lagging**: the oldest event the sink hasn't passed is older than `answerSpansLagSeconds` (an hour): the tool is down
or slower than the answers, and erasures wait in the same queue.

## What is at risk

An erased answer's trace, with the question and the answer's text, is still in the tool: the erasure the person asked
for is not complete, and `receipt verify-erasure` says so for every such certificate. A lag delays every erasure's
deletion there by as long.

## Confirm

The refused erase events, with the tool's answer:

<!-- drill: confirm -->
```console
$ receipt webhook dead-letters --sink langfuse
4  erase          dead     2 refusals, last HTTP 400:
```

An erasure's certificate, checked (`receipt erase --certificate` wrote it, or the API returned it):

<!-- drill: verify -->
```console
$ receipt verify-erasure certificate.json
checked 3 erased records: 1 problem
  problem: langfuse refused deleting the traces of 1 erased answer (HTTP 400, dead-lettered): they are still there; `receipt webhook dead-letters --sink langfuse` replays it
```

## Fix

Give the tool's key the right to delete (the tool's own settings name that right), or point the sink at the right project or URL, then send the refused events again:

<!-- drill: fix -->
```console
$ receipt webhook dead-letters --sink langfuse --replay
1 dead letter will be sent again by the answer-span sink langfuse's next round
```

The sink's next round deletes the traces. Cleared when the certificate verifies complete and
`receiptdb_answer_spans_erasures_refused` is 0:

<!-- drill: cleared -->
```console
$ receipt verify-erasure certificate.json
checked 3 erased records: no leftovers
```

**Lagging.** Bring the tool back, or give it the capacity; events are retried with a backoff, never dropped, and the
lag falls as the sink catches up (`GET /v1/status`, `answer_spans`, gives its state and last error).

## Don't

- **Don't discard the dead-lettered erase events** (`--discard`): the traces then stay in the tool, and the
  certificate keeps reporting it.
- **Don't turn the erasure off** (`RECEIPTDB_ANSWER_SPANS_ERASE=off`) to clear the alert: from then on no erasure
  reaches the tool at all.

## When to call us

When the tool accepts the deletion by hand with the same key and still refuses ReceiptDB's, or the certificate stays
incomplete after a replay was delivered. Send `receipt support-bundle --out bundle.tar.gz` and the
`receipt webhook dead-letters --sink <sink> --json` output.

---
**Verified by** `tests/runbooks/test_drills.py::test_answer_spans`, walked through on 2026-10-28 at commit eaa8f82.
