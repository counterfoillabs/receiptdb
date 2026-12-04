# The search index didn't build

No alert of ours: an index that failed to build leaves search exact, so correct but slower. Found by its symptom: the
log line `building the search index in schema … failed`, or `building the … index failed` from `receipt index build`.

## What it means

Past about 5,000 vectors of a model, ReceiptDB searches through an HNSW index (pgvector). The server builds it in
the background by itself (`RECEIPTDB_AUTO_INDEX`, on by default) and when asked (`POST /v1/ann-index`); the chart's
index Job runs `receipt index build`. Every one of them takes the database's build turn first, so one builds at a
time in the database: `receipt index build` says when it waits for another, and a server's waiting ledgers read
`ann_index.queued`; a server whose builder can't connect says so in `ann_index.builder_failure`. A build that fails leaves no index; the server tries again a minute later at the
earliest, then two, four and so on up to about an hour, and `/v1/status` shows the failure and the next try
(`ann_index.last_failure`; its `error` text to the deployment's callers). With `RECEIPTDB_AUTO_INDEX=off` it is not retried until the next start or command.

## What is at risk

Searches are exact: every query reads every vector of the model, so latency grows with the corpus and the database's
CPU with the traffic. Results are the same, never wrong.

## Confirm

The index's state for each schema:

<!-- drill: confirm -->
```console
$ receipt index status
receipt: the hash-bow@v1 index is missing and needed: at least 5000 vectors, so search is exact and grows with the corpus
```

## Fix

Read the error: the common ones are the database's disk full (an index is about the size of its vectors) and a
statement timeout on a large build (`RECEIPTDB_STATEMENT_TIMEOUT`: run the build from the command line, or the index
Job, with it unset). A build that fits in `--maintenance-work-mem` (e.g. `2GB`) is many times faster. Fix it, then
build it:

<!-- drill: fix -->
```console
$ receipt index build
receipt: built the hash-bow@v1 index over 5000 vectors in 0 s (m=16, ef_construction=128)
```

Cleared when the status says ready:

<!-- drill: cleared -->
```console
$ receipt index status
receipt: the hash-bow@v1 index is ready
```

## Don't

- **Don't `--rebuild` a ready index to fix a slow search**: search is exact while it rebuilds, which is slower still.
- **Don't build on the primary at peak** with a large `--maintenance-work-mem` and many `--parallel-workers`: the
  build takes that memory and those cores from the queries.

## When to call us

When the build fails with the disk, memory and timeouts ruled out, or a built index isn't used by searches
(`receipt index status` says ready, search latency says otherwise). Send `receipt support-bundle --out bundle.tar.gz`
and the `receipt index build` output.

---
**Verified by** `tests/runbooks/test_drills.py::test_search_index`, walked through on 2026-10-28 at commit eaa8f82.
