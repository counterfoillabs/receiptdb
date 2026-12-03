# A scheduled import that isn't ending ok

Alert: `ReceiptDBImportOverdue` (only with `prometheusRule.importSuccessAgeSeconds` set).

## What it means

`receipt import` copies points from another vector store (pgvector, Qdrant, Pinecone, Weaviate, Elasticsearch,
OpenSearch, Chroma) into ReceiptDB, and run on a schedule it keeps the copy current: changed points updated, and with
`--prune` points gone from the store retracted. The alert fires when an import's last run that ended ok is older than
`importSuccessAgeSeconds`. A run ends one of four ways: `ok`; `held` (a scanner quarantined points); `prune_refused`
(more of the imported points are gone from the store than `--prune-limit` allows, so nothing was retracted); or
`failed` (the store unreachable, a credential refused).

## What is at risk

Points changed or deleted in the store, and access-map changes, aren't reaching ReceiptDB: a document withdrawn there
still grounds answers here, and a reader removed there still reads it here.

## Confirm

Each import's last run: when, how it ended, its counts, and how long since one ended ok:

<!-- drill: confirm -->
```console
$ curl -s -H "Authorization: Bearer $RECEIPTDB_API_KEY" "$RECEIPTDB_URL/v1/status" | jq .queues.imports
{
  "pgvector://store.internal:5432/receipt/kb.articles": {
    "store": "pgvector",
    "outcome": "prune_refused",
    "at": "2026-10-28T15:29:28.571438+00:00",
    "age_seconds": 0.11965,
    "success_age_seconds": 259200.118743,
    "last_ok_at": "2026-10-25T15:29:28.572345+00:00",
    "counts": {
      "held": 0,
      "added": 0,
      "changed": 0,
      "removed": 0,
      "skipped": 0,
      "released": 0,
      "unmapped": 0,
      "unchanged": 5,
      "relabelled": 0,
      "unanalysed": 0,
      "unscreened": 0
    },
    "answers_affected": 0,
    "model": "st:all-MiniLM-L6-v2",
    "seconds": 0.004
  }
}
```

The job's own log says the same for its last run; here, a store that lost most of its points:

<!-- drill: refused -->
```console
$ receipt import pgvector --table kb.articles --model st:all-MiniLM-L6-v2 --prune
pgvector://store.internal:5432/receipt/kb.articles: 0 added, 0 changed, 5 unchanged; labelled unknown provenance; vectors under st:all-MiniLM-L6-v2; prune refused: 25 of 30 imported points are gone from the store, more than the limit, so nothing was retracted (an emptied store? a retraction can't be undone)
```

## Fix

**`prune_refused`.** Check the store first: an emptied or half-written collection (a failed reindex, the wrong
collection name) is the usual cause, and pruning then would retract everything. If the points were deleted on
purpose, run it once allowing that share (1 allows any), then let the schedule carry on with the default:

<!-- drill: fix -->
```console
$ receipt import pgvector --table kb.articles --model st:all-MiniLM-L6-v2 --prune --prune-limit 1
pgvector://store.internal:5432/receipt/kb.articles: 0 added, 0 changed, 5 unchanged, 25 removed; labelled unknown provenance; vectors under st:all-MiniLM-L6-v2
```

**`held`.** Review the quarantined points ([quarantine.md](quarantine.md)); a point a scanner couldn't screen is
screened again at the next run. **`failed`.** The error's kind is in the status, the message in the job's log: fix
the store's address or credentials (`RECEIPTDB_IMPORT_DSN`, `RECEIPTDB_IMPORT_API_KEY`). **No recent run at all.**
The job isn't running: check its schedule. Cleared when the last run ended ok:

<!-- drill: cleared -->
```console
$ curl -s -H "Authorization: Bearer $RECEIPTDB_API_KEY" "$RECEIPTDB_URL/v1/status" | jq .queues.imports
{
  "pgvector://store.internal:5432/receipt/kb.articles": {
    "store": "pgvector",
    "outcome": "ok",
    "at": "2026-10-28T15:29:28.803159+00:00",
    "age_seconds": 0.016588,
    "success_age_seconds": 0.016588,
    "last_ok_at": "2026-10-28T15:29:28.803159+00:00",
    "counts": {
      "held": 0,
      "added": 0,
      "changed": 0,
      "removed": 25,
      "skipped": 0,
      "released": 0,
      "unmapped": 0,
      "unchanged": 5,
      "relabelled": 0,
      "unanalysed": 0,
      "unscreened": 0
    },
    "answers_affected": 0,
    "model": "st:all-MiniLM-L6-v2",
    "seconds": 0.081
  }
}
```

## Don't

- **Don't set `--prune-limit 1` on the schedule**: the limit is what stops an emptied store from retracting the whole
  copy, and a retracted point is never imported again.
- **Don't drop `--prune` to get runs ending ok**: deletions in the store then never reach ReceiptDB.

## When to call us

When a run fails with the store reachable and its credentials accepted, or ends `prune_refused` while the store holds
every point. Send `receipt support-bundle --out bundle.tar.gz` and the job's log for its last run.

---
**Verified by** `tests/runbooks/test_drills.py::test_imports`, walked through on 2026-10-30 at commit 6518b0f.
