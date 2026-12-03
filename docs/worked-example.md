# Worked example: withdraw a source, erase a person

One document becomes chunks, vectors, a summary and answers. When the document is withdrawn, or the person it is
about asks to be erased, every one of those copies follows, and the lineage shows why. This page runs that story end
to end with [`examples/every_copy/walkthrough.py`](../examples/every_copy/walkthrough.py), which checks every step
from the database and stops with exit 1 if any check fails.

The script works in its own schema, `receipt_example_every_copy`, which it **drops and makes again** at the start
of each run (set `RECEIPTDB_EXAMPLE_SCHEMA` for another name). It refuses a schema of that name that it didn't make.

## What you need

- Python 3.12 and the core package: `pip install receiptdb==1.0.0rc1`. No model download and no API key: the vectors come
  from `HashEmbedder`, an offline embedder for tests and examples.
- PostgreSQL 16 or 17 with pgvector:
  `docker run -d --name receiptdb-pg -p 54329:5432 -e POSTGRES_USER=receipt -e POSTGRES_PASSWORD=receipt -e POSTGRES_DB=receipt pgvector/pgvector:pg17`
- `RECEIPTDB_DSN` naming it: `export RECEIPTDB_DSN=postgresql://receipt:receipt@localhost:54329/receipt`
  ([configuration.md](configuration.md)).

## Run it

From a clone of the repository, `make example-every-copy` starts PostgreSQL in Docker and runs the script. Or run
the script yourself:

```bash
cd examples/every_copy
python walkthrough.py
```

It prints each step: what it did, the `receipt` command that does the same from the command line, and its checks,
each `✓` read back from the database. The output below is the script's, with record IDs shown as `…` (they differ
from run to run). The story's steps call only stable `Ledger` methods ([stability.md](stability.md)), so any call can
be copied into an app; the schema guard and the every-table check read the connection directly.

```text
ReceiptDB worked example: withdraw a source, erase a person (schema receipt_example_every_copy)
```

## 1. Ingest three documents

Three Markdown files in [`examples/every_copy/files`](../examples/every_copy/files): a remote-work policy anyone may
read, a contract with Globex that only `group:legal` may read under a restricted licence, and an HR note about Jane
Doe that only `group:hr` may read. Each file becomes a source with its labels (`put_source`), each paragraph a chunk
derived from it (`derive`), and each chunk a vector (`embed`). The note is labelled with its data subject,
`person:jane.doe`, at ingest: that label is what an erasure by subject finds, and it is also why the note's URI is
logged as a hash in the events rather than in plaintext. A source written without a subject would leave its URI
in the events as written, so label personal data when it comes in.

`receipt ingest` does the same for files, with their paths as the URIs and its own splitting.

```text
1. Ingest three documents, each with its labels
   policies://remote-work: 1 source, 2 chunks, 2 vectors
   contracts://globex: 1 source, 2 chunks, 2 vectors
   hr://jane-doe/review-note: 1 source, 1 chunk, 1 vector
   $ receipt ingest files/globex-contract.md --embed-model hash --trust verified --license restricted --readers group:legal
   $ receipt ingest files/hr-note-jane-doe.md --embed-model hash --trust verified --readers group:hr --subjects person:jane.doe
   ✓ dana (group:legal) finds the contract's passages
   ✓ someone outside group:legal doesn't
```

## 2. A summary inherits its inputs' labels

The app builds a weekly HR digest from the note and a paragraph of the policy: a summary derived from their chunks.
Nobody labels it. It inherits the strictest of its inputs' labels, so only `group:hr` may read it: access follows the
data into what is made from it.

```text
2. The app builds a weekly digest from the HR note and the policy
   summary … from 2 chunks of two sources
   ✓ the digest inherits readers group:hr from the note
```

## 3. Two answers, each with its receipt

Dana, in legal, asks about the Globex notice period; Priya, in HR, asks when Jane's review is. Each searches as
herself, and the app records the answer with the passage it came from (`record_answer`). Here the answer is the top
passage's text, written by the script where a real app's model would write it: ReceiptDB records answers, it doesn't
need to write them. `explain` shows the answer's lineage, down to the source.

```text
3. Two answers, recorded as an app records them
   dana asks 'What is the notice period in the Globex contract?': answer …
   priya asks "When is Jane Doe's annual review?": answer …
   explain …:
     answer … (example-app@1) trust=verified license=restricted readers=group:legal [ai]  "dana asked: What is the notice period in the Globex contrac…"
     └─ chunk … (split:paragraph@1) trust=verified license=restricted readers=group:legal  "Either party may end this agreement with ninety days' writt…"
        └─ source … (source) trust=verified license=restricted readers=group:legal  "contracts://globex"
   $ receipt explain <answer id>
   ✓ dana's answer traces to a chunk and to the contract's source
```

## 4. Withdraw a source: every copy follows

The contract ends. A preview (`retract` with `dry_run=True`, `receipt impact` on the command line) lists what the
retraction would reach and changes nothing. The retraction then takes the contract, its chunks and their vectors out
of search, and flags the answer given from it, with who asked, so the app can tell Dana. `receipt follow-up` lists
those answers (it is beta: [stability.md](stability.md)).

```text
4. The contract is withdrawn
   preview: retract: 6 records would be affected (dry run): 1 answer, 2 chunks, 2 embeddings, 1 source
   $ receipt impact contracts://globex
   ✓ the preview changed nothing: the contract is still found
   retraction: retract: 6 records affected: 1 answer, 2 chunks, 2 embeddings, 1 source
   $ receipt retract contracts://globex --reason "contract terminated"
   $ receipt follow-up    # beta: the answers to look at again, and who asked
   ✓ a search as group:legal finds no passage of the contract
   ✓ dana's answer is flagged (retracted), naming her as who asked
   ✓ priya's answer, from other sources, is untouched
```

## 5. Erase a person: prove it

Jane asks to be erased. The dry run lists everything that holds her data: her note, its chunk and vector, the digest
built partly from it, and Priya's answer. The erasure removes their content, metadata and vectors, writes the
certificate to `jane-erasure.json`, and names who was given answers built on her data. The policy, the digest's other
input, stays.

The last two checks search **every table in the schema**, the event log and status history included, with each row
read as text, for a sentence of her note, her name and her identifier; nothing is found. The same search finds the
policy's text, so it does see what stays. It is the search the test suite runs after its own erasures.

```text
5. Jane Doe asks to be erased
   dry run: 1 answer, 1 chunk, 1 embedding, 1 source, 1 summary
   $ receipt erase --subject person:jane.doe --reason "erasure request 2026-001" --dry-run
   ✓ the dry run changed nothing: her note is still found
   erased: 1 answer, 1 chunk, 1 embedding, 1 source, 1 summary
   answers built on her data: asked by priya
   certificate written to jane-erasure.json
   $ receipt erase --subject person:jane.doe --reason "erasure request 2026-001" --certificate jane-erasure.json
   ✓ a search as group:hr finds nothing about her
   ✓ the digest built partly from her note is erased with it
   ✓ the policy, the digest's other input, stays
   ✓ no table in the schema holds her text, her name or her identifier
   ✓ the same search does see what stays
```

**What stays, on purpose.** Each erased record leaves a tombstone: its ID, kind and transform; the source's keeps the hash of its content, so the erasure itself can be audited and the same content can't be ingested again. Her identifier
stays only as a hash, in the tombstones and the certificate, so a later request about her can be matched without the
identifier being stored. Set `RECEIPTDB_SUBJECT_SECRET` ([configuration.md](configuration.md)) and these hashes are
keyed, so nobody without the secret can test a guessed identifier against them.

## 6. Check it independently

`receipt verify-erasure` reads the database directly, not through the erasure code: every record the certificate
lists must be a clean tombstone, and no row of any table may hold the identifier in plaintext.

```text
6. A separate reader checks the certificate against the database
   $ receipt verify-erasure jane-erasure.json --subject person:jane.doe
   checked 5 erased records: no leftovers
   ✓ verify-erasure finds nothing left
```

```text
every check held
```

## Over HTTP

The same operations are the stable routes `POST /v1/retract` (with `"dry_run": true` for the preview) and
`POST /v1/erase` ([http-api.md](http-api.md)); an app that runs ReceiptDB as a service calls those instead.

## What this example doesn't cover

- **Backups and WAL archives.** An erasure doesn't reach copies outside the database by itself: see
  [ops/backup-restore.md](ops/backup-restore.md#backups-and-erasure) and [compliance/erasure.md](compliance/erasure.md#erasure-doesnt-reach-backups-by-itself).
- **Copies outside ReceiptDB**, such as a model provider's logs or an observability tool's traces: the certificate
  lists the ones it knows of as `outstanding` until they are deleted ([compliance/erasure.md](compliance/erasure.md#check-an-erasure-independently)).
- **Legal holds and retention requirements**, which keep records through an erasure until they are released
  ([compliance/erasure.md](compliance/erasure.md#legal-holds-and-retention)).
- **What the law asks of you.** This shows the mechanism behind a request to erase; it is not legal advice, and
  your own obligations are yours to assess.

For the rest of the product, start at [getting-started.md](getting-started.md).
