# ReceiptDB vs a plain vector store

A vector store (Pinecone, Qdrant, Weaviate, Chroma, or pgvector on its own) holds vectors and their metadata and
returns the nearest ones. ReceiptDB holds the same vectors on PostgreSQL with pgvector, and adds a receipt to every
record: what it was derived from, which transform made it, and the labels it inherited. The table is what that
changes. Both columns describe the Community edition unless a row says **(Enterprise)**.

| | A plain vector store | ReceiptDB |
|---|---|---|
| **Retraction** | Delete the vectors you know about. A summary, a memory or a cached answer built from the document isn't linked to it, so it stays. | `retract(uri)` withdraws the source and everything derived from it, at any depth, in one operation; the answers it supported are flagged with who was given them. |
| **Versions** | An upsert overwrites. Answers given from the old text can't be found again. | A new version supersedes the old one, which is kept in the history and never retrieved; the answers and summaries built on it are flagged, and summaries can be rebuilt on the new version (`rederive`). |
| **Erasure** | Delete by ID or, where supported, by metadata filter; whatever was derived elsewhere is yours to find. | `erase(subject=...)` removes a person's sources, chunks, vectors, summaries, memories and cached answers, in any status, and returns a certificate of what was erased and which answers had used the data. `receipt verify-erasure` checks it as a separate reader. |
| **Access** | Labels stamped on each row, filtered at query time. A summary of a restricted document carries whatever labels its writer remembered to copy. | Labels are inherited: a derived record is readable only by callers who could read every input, never more trusted or less restricted than its least favourable one. A relabel of a source reaches everything derived from it. |
| **Answers' receipts** | Not stored: the answer lives in your logs, if anywhere. | Each answer is a record: the question, who asked and when, the model, the exact passages and source versions, and its status today. Every record's ID is the SHA-256 of its kind, its text, its inputs' IDs, its transform and its embedding model, so a receipt saved outside the database can be checked later: `receipt verify-receipt` recomputes its IDs against the ledger, down to the sources it names (the demo's step 5 runs it). |
| **Audit** | Query logs, if your provider keeps them. | `receipt audit` exports every answer with its lineage as JSON Lines; "which answers used this source since this date" is one command. **(Enterprise)** a hash-chained event log with signed anchors and signed certificates. |
| **Stale and poisoned content** | Expiry and trust are metadata your queries must remember to filter. | Validity windows and trust are labels, inherited and enforced on every search; a scanner can quarantine a new source and everything later derived from it. |

## What a plain vector store does better

- **Scale and operations.** A managed vector service shards and scales for you, often serverless, to billions of
  vectors. ReceiptDB runs on one PostgreSQL primary that you operate; its benchmarks go to 1 million chunks on one
  database server, and read replicas for search aren't supported yet ([benchmarks](benchmarks.md),
  [known limitations](limitations.md#maturity)).
- **Raw speed.** The receipts cost something. Against plain pgvector on the same servers at 1 million chunks,
  ReceiptDB searches 1 to 2 ms slower unfiltered and about 7 to 8 ms slower for a caller who can read 1% of the corpus,
  and a batch write takes about 1.6 to 1.7 times as long ([benchmarks](benchmarks.md#one-million-chunks-access-data-shapes-and-the-provenance-tax)).
- **Fewer moving parts.** If nothing you store is derived from anything else, nobody asks you to remove a person,
  and nobody asks what an answer was based on, the receipts are overhead.
- **Their own features.** Hosted re-ranking, multi-region replication and the rest of what a dedicated service ships.

## Using both

You don't have to move everything. ReceiptDB can sit beside the retrieval stack you already run as its evidence
layer: `receipt import` reads an existing Pinecone, Qdrant, Weaviate, Chroma, Elasticsearch, OpenSearch or pgvector
store, labelling what it imports untrusted and restricted until you relabel it
([importing](guides/importing.md)), and the LangChain, LlamaIndex, LangGraph, Haystack and Semantic Kernel stores
swap in for the one your app uses ([frameworks and agents](guides/frameworks.md)). To see the difference in five
minutes, run the [demo](demo.md).
