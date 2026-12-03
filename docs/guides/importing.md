# Importing from another vector store

For anyone moving an existing collection into ReceiptDB: `receipt import` from Qdrant, Weaviate, Pinecone, Chroma,
Elasticsearch, OpenSearch or a pgvector table, what each point becomes, its labels and access, and running it on a schedule.

`receipt import` brings a collection from Qdrant, Weaviate, Pinecone (a serverless index's namespace), Chroma, an
Elasticsearch or OpenSearch index, or a plain pgvector table into the ledger, vectors and all, so nothing is re-embedded:

```bash
receipt import qdrant http://qdrant:6333 --collection docs --model BAAI/bge-small-en-v1.5
receipt import weaviate http://weaviate:8080 --collection Doc --model openai:text-embedding-3-small
receipt import pinecone docs-abc123.svc.us-east-1.pinecone.io --namespace kb --model openai:text-embedding-3-small
receipt import elasticsearch https://es.internal:9200 --index kb --model BAAI/bge-small-en-v1.5
receipt import opensearch https://search.internal:9200 --index kb --model openai:text-embedding-3-small
receipt import chroma http://chroma:8000 --collection docs --model BAAI/bge-small-en-v1.5
RECEIPTDB_IMPORT_DSN=postgresql://… receipt import pgvector --table public.items --model BAAI/bge-small-en-v1.5
```

Each point becomes what an ingest makes of a file: a source holding its text at a URI naming the point
(`qdrant://<host>/<collection>/<id>`, `pinecone://<host>/<namespace>/<id>`, `weaviate://<host>/<collection>/<id>`,
`pgvector://<host>:<port>/<database>/<table>/<id>`, `elasticsearch://<host>/<index>/<id>` and `opensearch://…` alike,
`chroma://<host>/<tenant>/<database>/<collection>/<id>`; the table, index or collection as you gave it, so keep its
spelling between runs; never credentials), one chunk with the point's metadata (and
`receipt_import`, naming the store and the ID), and the point's vector as that chunk's embedding. The text is found
where LangChain and LlamaIndex put it (`text`, `page_content` with its `metadata`, LlamaIndex's serialised node,
`content`, `document`, `chunk`), or under `--text-key`; a point without text, without a vector, or of another dimension
than the model's is skipped and listed. Points with several named vectors need `--vector`. The API key goes in
`RECEIPTDB_IMPORT_API_KEY`, never on the command line or in the URL: the host names every imported source, and a
source's URI reaches the event log and every export, so a URL with credentials or a query is refused; the Python entry point is `receiptdb.importers.import_points`
with a reader (`QdrantReader`, `WeaviateReader`, `PineconeReader`, `ElasticsearchReader`, `OpenSearchReader`,
`ChromaReader`, `PgvectorReader`).

**Elasticsearch and OpenSearch.** The vector is the index's one `dense_vector` (Elasticsearch) or `knn_vector`
(OpenSearch) field, found in its mapping, or the one `--vector` names (a dotted path for one inside an object); binary
vectors aren't imported, and every vector field is left out of the metadata. The rest of each document's `_source` is
the point: its text under the keys above (LangChain's `text` and `metadata`, LlamaIndex's and Haystack's `content`),
the rest its metadata. `--index` names one index, or an alias of one: a document's ID is unique in one index only, so a
pattern or an alias over several is refused. The import reads a point in time of the index (Elasticsearch 7.12 and
OpenSearch 2.4 or later), so it sees the index as it was when it began, and a page asked again after a dropped
connection is the same page. Each page renews the point in time for an hour, so importing one page (256 points,
screened by `RECEIPTDB_SCAN`'s scanners) has an hour; an import that stops because the point in time expired says so,
and `--batch` makes the pages smaller. Its API key needs to read the index and its mapping (Elasticsearch's `read` and
`view_index_metadata` privileges). Elasticsearch 9 leaves vectors out of search results unless asked, and the import
asks; an index whose mapping leaves the vector field out of `_source` (`excludes`) has no vector to give, and each
of its points is listed as skipped for it. OpenSearch 3's faiss indexes give back a cosine index's vectors normalised to length 1, which ranks the same.

**Chroma.** A point's document is its text and its metadata the rest (a point with no document is searched for text in
its metadata, as above); `--chroma-tenant` and `--chroma-database` say where the collection is (Chroma's defaults
otherwise). Chroma lists a collection by offset, with no cursor, so a point deleted while the import reads can make it
miss another that is still there; that point is read by the next run, and `--prune` asks Chroma about every point it
didn't see before retracting it, so it never retracts one that is still in the collection.

**Distance.** Searches rank by cosine distance. A store indexed by Euclidean distance or inner product (Chroma's
default is Euclidean) ranks the same as long as the vectors have length 1, which most embedding models give; for
vectors that don't, the order of near neighbours can differ from the store's.

**Unknown provenance.** A vector store says what a point contains, not where it came from, so everything imported
carries the unknown-provenance label, and an import can't be told otherwise. A search policy with
`allow_unknown_provenance: false` leaves it out. Once you know where the points came from, relabel the import's
prefix in one cascade, with a reason the log keeps: `receipt relabel --prefix qdrant://host/collection/ --labels
'{"unknown_provenance": false}' --reason "..."` (or `POST /v1/relabel` with `prefix`, `Ledger.relabel(None, ...,
prefix=...)`; one URI for one point). It is one relabel event however many points it names (the prefix is logged as
given unless a source under it is about data subjects, when it is a keyed hash, and a later erasure doesn't rewrite
it, as for its URIs: keep people's names out of a prefix whose sources carry no `subjects`), and approvals on answers
built from them hold: an approval lapses only when an answer's labels become stricter. A later run of the import
leaves an unchanged point known; a changed point comes in as a new version, unknown until you relabel again. The other
labels are given as for an ingest
(`--trust`, `--license`, `--readers`, `--subjects`, `--egress`); they default to untrusted and restricted.

**Access and data subjects per point.** A vector store shared by several tenants, or holding each user's own
content, usually keeps the tenant, group or user on each point. `--readers-key` and `--subjects-key` name those
metadata keys, and `--access-map` a JSON file saying what each value means:

```json
{"readers":  {"acme": ["group:id:5f1c0b2e"], "globex": ["group:id:a07e91d4", "user:ops@globex.com"], "public": ["*"]},
 "subjects": {"*": ["person:{}"], "system": []}}
```

A point's readers entry is one more clause on top of `--readers` (a reader must hold one of its principals and pass
`--readers` too; `["*"]` adds nothing), and its subjects entry joins `--subjects`, so `receipt erase --subject` reaches
the point (`[]`: about nobody). A point whose value is a list gets every value's entry: any of the tenants may read
it. The `"*"` entry is a template for values the map doesn't list, each `{}` the value itself, after a literal prefix
with a colon (`user:{}`, `person:{}`); a value containing a colon or whitespace never fills it, so a point's metadata
can't name another kind of principal (`group:{}` filled with `id:…` would be another group's ID). Values are compared
as stored; a number is its decimal spelling. Name groups by their identity provider's ID (`group:id:`), as for
`--readers`. **A value the map doesn't name, or a point without one, makes the point readable by nobody**
(`restricted:unmapped`) and is listed on every run (`readable by nobody`; `unmapped` in `--json`) until the map names
it; the import still succeeds. The keys are read before `--ignore-key` leaves keys out, so a tenant ID needn't be kept
in the chunk's metadata. With a key, a point's readers and subjects are what the run says, the map's and `--readers`'
and `--subjects`' own: a point moved to another tenant, a map that now names its value, or a changed `--readers` relabels
every version of the point, stricter or looser, with a reason the log keeps (`relabelled` in `--json`; the approvals of
answers built on it lapse where their access narrowed), as a connector sync applies changed permissions; nothing is screened, embedded or stored
again, and an old version never keeps access its point lost. The other labels keep an import's usual rule: stricter
ones apply on a re-run, looser ones need a relabel. Only you and the store's writers decide these values: whoever can
write a point's metadata can give it to any tenant the map names, as they could in the store.

**The model.** `--model` names the model that made the vectors, spelled as `RECEIPTDB_EMBED_MODEL` names one
(`BAAI/bge-small-en-v1.5`, `openai:text-embedding-3-small`, `ollama:nomic-embed-text`): the store doesn't record it,
and your searches must embed their queries with the same model. The vectors are stored under the embedder's name for
it (`st:bge-small-en-v1.5` for a sentence-transformers model, the others as given), which the import prints; the
Python entry point takes that stored name. The first model a ledger sees becomes the one searches use (unless it was
named first with `receipt embed-model set`); if the ledger
already uses another, the import says so, and the imported vectors are searched only after a
[model cutover](../ops/scaling.md#the-search-index) to theirs. Vectors are kept as 16-bit floats, as every vector in the ledger is, so
two points almost equally near a query (within about 0.001 in cosine distance) may come back in the other order than
the store gave them.

**Re-running** is safe and cheap, as for an ingest: an unchanged point is left alone, a changed text, changed
metadata or a changed vector supersedes the old version (and flags answers given from it; a key your pipeline rewrites
on every sync, such as a timestamp, would make every run a new version: leave it out with `--ignore-key`; a vector
that moved by less than the ledger's 16-bit floats can tell is unchanged), and with `--prune` a point gone from
the store is retracted with everything derived from it. A retracted point is never imported again, so a prune that would retract more than half of
what was imported (an emptied store, or the wrong one read) retracts nothing and exits with status 1;
`--prune-limit 1` allows it. A rate-limited or failing store (429, 5xx, a dropped connection) is retried five times,
waiting its `Retry-After` or 1, 2, 4, 8 and 16 seconds. A store behind a private certificate authority or a proxy takes
the usual `SSL_CERT_FILE` and `HTTPS_PROXY`. A point retracted or erased in the ledger is never brought back. New
sources pass the [ingestion scanners](content-safety.md#scanning-new-sources) like any other: with a hosted scanner (Lakera Guard, your
own over HTTP) that is one call per new point (`RECEIPTDB_SCAN_CONCURRENCY` at a time), so a million-point import is a million calls against its rate limit and
bill, and if the scanner fails part-way the points it couldn't screen are held (`RECEIPTDB_SCAN_ON_ERROR`). An import
that held points says how many (`held` in `--json`, beside `added`) and exits with status 1, so a scheduled job hears
about it; the next run screens again the ones the scanner couldn't screen and lets in those nothing flags
(`released`), and `--rescan` screens the points already in as well (after adding a scanner, say). Without `--readers`
or `--readers-key`, what is imported is readable by everyone.

**A scheduled import** (a cron job running the same command) is monitored as a connector's syncs are. Each run is one
`import_run` event (the store, the prefix, the outcome, the report's counts, the model, the seconds), and the prefix's
last run is in `GET /v1/status` under `queues.imports.<prefix>`: when it ended (`at`, `age_seconds`), its outcome
(`ok`, `held`, `prune_refused`, or `failed` with its error's kind, `error`; the message is in the job's own log, since a
refused write's may name a point's URI), the counts, and how long since a run last ended ok
(`success_age_seconds`, since the first run when none has; `last_ok_at`). `/metrics` gives the success age and whether
the last run was ok per tenant and source, and the chart alerts on the age when you set
`prometheusRule.importSuccessAgeSeconds` (off by default: a one-off import has no next run). A run refused before it
reads anything (a map that doesn't parse, a flag it can't take) records nothing. A tenant's imports are in its own
`/v1/status`. A prefix's last run stays until you delete it: for an import that won't run again (a collection renamed,
a store retired), `DELETE FROM settings WHERE key = 'import_run:<prefix>'` in the ledger's schema drops it from
`/v1/status` and, at the next scrape, its two series and any alert on them; its `import_run` events stay in the log. **The report** stays small whatever the store's size, in a connector sync's shape: `--json` keeps the
first 1,000 IDs of each list, gives every list's exact size under `counts` and says `names_capped` when a list was
cut; the plain output lists at most 1,000 skipped and unmapped points, then how many more. `receipt ingest --json` has
the same shape. A map change that relabels many points is one relabel a batch for each
readers and subjects it gives (one cascade and one `relabel` event listing the batch's sources by record ID), not one
a point.

**Cost.** Each batch of 256 points is written in three transactions: its sources, its chunks
and its embeddings; a re-run finds a batch's unchanged points in one query and writes nothing for them. With
PostgreSQL on its own 8-vCPU server, about 1,100 new points a second and 17,600 to 18,800 unchanged ones (20,000 points
of 384 dimensions, `bench/import_batch.py`; `bench/results/2026-10-31-bd69c8e-two-machines-{default,tuned}`,
`results-import-batch.json`). The text is stored twice, in the source and the chunk, as an ingest stores a document and its chunks.
