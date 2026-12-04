# What is ReceiptDB

ReceiptDB is a vector store that keeps a receipt for every record. It holds your vectors on PostgreSQL with pgvector,
and adds to each record what it was derived from, which transform made it, and the labels it inherited. So when a
source changes, is withdrawn or names someone who asks to be erased, everything built from it follows, and every
answer shows what it rested on.

This page is the short case for it: how it compares with a plain vector store, the problems it solves with the public
evidence for each, what 1.0 promises, and what comes next. What each release ships is in the
[changelog](../CHANGELOG.md). This is a release candidate of 1.0.0, the first supported release; it is for evaluation.

## ReceiptDB vs a plain vector store

A vector store (Pinecone, Qdrant, Weaviate, Chroma, or pgvector on its own) holds vectors and their metadata and
returns the nearest ones. ReceiptDB holds the same vectors and adds the receipt. The table is what that changes. Both
columns describe the Community edition unless a row says **(Enterprise)**.

| | A plain vector store | ReceiptDB |
|---|---|---|
| **Retraction** | Delete the vectors you know about. A summary, a memory or a cached answer built from the document isn't linked to it, so it stays. | `retract(uri)` withdraws the source and everything derived from it, at any depth, in one operation; the answers it supported are flagged with who was given them. |
| **Versions** | An upsert overwrites. Answers given from the old text can't be found again. | A new version supersedes the old one, which is kept in the history and never retrieved; the answers and summaries built on it are flagged, and summaries can be rebuilt on the new version (`rederive`). |
| **Erasure** | Delete by ID or, where supported, by metadata filter; whatever was derived elsewhere is yours to find. | `erase(subject=...)` removes a person's sources, chunks, vectors, summaries, memories and cached answers, in any status, and returns a certificate of what was erased and which answers had used the data. `receipt verify-erasure` checks it as a separate reader. |
| **Access** | Labels stamped on each row, filtered at query time. A summary of a restricted document carries whatever labels its writer remembered to copy. | Labels are inherited: a derived record is readable only by callers who could read every input, never more trusted or less restricted than its least favourable one. A relabel of a source reaches everything derived from it. |
| **Answers' receipts** | Not stored: the answer lives in your logs, if anywhere. | Each answer is a record: the question, who asked and when, the model, the exact passages and source versions, and its status today. Every record's ID is the SHA-256 of its kind, its text, its inputs' IDs, its transform and its embedding model, so a receipt saved outside the database can be checked later: `receipt verify-receipt` recomputes its IDs against the ledger, down to the sources it names (the demo's step 5 runs it). |
| **Audit** | Query logs, if your provider keeps them. | `receipt audit` exports every answer with its lineage as JSON Lines; "which answers used this source since this date" is one command. **(Enterprise)** a hash-chained event log with signed anchors and signed certificates. |
| **Stale and poisoned content** | Expiry and trust are metadata your queries must remember to filter. | Validity windows and trust are labels, inherited and enforced on every search; a scanner can quarantine a new source and everything later derived from it. |

### What a plain vector store does better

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

### Using both

You don't have to move everything. ReceiptDB can sit beside the retrieval stack you already run as its evidence
layer: `receipt import` reads an existing Pinecone, Qdrant, Weaviate, Chroma, Elasticsearch, OpenSearch or pgvector
store, labelling what it imports untrusted and restricted until you relabel it
([importing](guides/importing.md)), and the LangChain, LlamaIndex, LangGraph, Haystack and Semantic Kernel stores
swap in for the one your app uses ([frameworks and agents](guides/frameworks.md)). To see the difference in five
minutes, run the [demo](demo.md).

## The problems it solves

Each problem below is one teams meet once AI answers rest on their documents: the public evidence for it (incidents,
regulator guidance, vendor documentation, GitHub issues and papers), what current products do, and how ReceiptDB
handles it. Each feature traces to a documented gap, and all seven are built; what comes next follows them, as themes.

### 1. Permission leakage through derived data ✅ (severity 5/5)

**The pain.** RAG systems and copilots return content a user shouldn't see. The worst cases involve *derived* artifacts: a summary, memory or cached answer built from a restricted source.
- **CW1226324.** In January–February 2026, a Microsoft bug let Copilot Chat summarize emails carrying Confidential labels, bypassing DLP, for about four weeks. The NHS logged it as an incident ([BleepingComputer](https://www.bleepingcomputer.com/news/microsoft/microsoft-says-bug-causes-copilot-to-summarize-confidential-emails/), [Office365ITPros](https://office365itpros.com/2026/02/13/dlp-policy-for-copilot-bug/)).
- **Oversharing delays rollouts.** 40% of IT leaders delayed M365 Copilot rollouts by three months or more because of oversharing ([MyWorkDrive, citing Gartner](https://www.myworkdrive.com/blog/microsoft-365-copilot-oversharing)).
- **Scope violations.** EchoLeak (CVE-2025-32711, CVSS 9.3) is a zero-click "LLM scope violation" ([The Hacker News](https://thehackernews.com/2025/06/zero-click-ai-vulnerability-exposes.html)). Slack AI had a private-channel exfiltration flaw ([PromptArmor](https://promptarmor.substack.com/p/slack-ai-data-exfiltration-from-private)).
- **Recognised risk class.** OWASP LLM08:2025, "Vector and Embedding Weaknesses", names cross-context leakage in shared vector stores ([IronCore Labs](https://ironcorelabs.com/blog/2025/owasp-llm-top10-2025-update/)).
- **Stale ACLs.** When access is revoked at the source, the old ACL persists in the index ([dev.to](https://dev.to/alaikrm/permission-aware-retrieval-the-missing-layer-in-enterprise-rag-security-199f), [Truto](https://truto.one/blog/how-to-maintain-document-level-rbac-in-enterprise-rag-pipelines/)).

**Current products.**
- Pinecone namespaces and metadata filters ([Pinecone](https://www.pinecone.io/learn/rag-access-control/)), Qdrant tenant partitioning ([Qdrant](https://qdrant.tech/documentation/manage-data/multitenancy/)) and pgvector with row-level security all filter on labels **stamped on each row**.
- None carries access forward to rows derived from several sources.
- None revokes derivatives when a source's access tightens.
- Microsoft's Copilot inherits the highest-priority sensitivity label from its sources "when supported" ([Microsoft Learn](https://learn.microsoft.com/en-us/microsoft-365/copilot/microsoft-365-copilot-architecture-data-protection-auditing)), and only inside M365.

**ReceiptDB.**
- **Access inherits by conjunction.** A source's `readers` label becomes one clause, and a derived record carries one clause per input. A summary of an engineering-only and a finance-only document is readable only by someone in both groups.
- **Revocation propagates.** `relabel(uri, {"readers": [...]})` recomputes access for every downstream record in one transaction, including summaries, memories, embeddings and answers.
- **Fail closed.** A search that doesn't say who is asking sees only unrestricted records. Bypassing access checks is explicit.
- **Filters don't starve results.** Access filters run inside the HNSW iterative scan, and a caller who can read only a little is searched filter-first through an index on who can read what, so restricted users still get their full *k* results.

### 2. Right to erasure across everything derived ✅ (severity 4/5)

**The pain.** GDPR Article 17 erasure requests can't be honoured when a person's data has spread into chunks, embeddings, summaries, agent memory and cached answers.
- **EDPB Opinion 28/2024.** Models trained on personal data aren't automatically anonymous ([EDPB](https://www.edpb.europa.eu/documents/opinion-of-the-board-art-64/opinion-282024-on-certain-data-protection-aspects-related-to_en)).
- **EDPB 2025 coordinated enforcement on erasure** (764 controllers): controllers lack erasure procedures, data classification and automated deletion ([report](https://www.edpb.europa.eu/system/files/2026-02/edpb_cef-report_2025_right-to-erasure_en.pdf)).
- **CNIL** requires erasure to be propagated to every recipient, and suggests traceability mechanisms ([CNIL](https://www.cnil.fr/en/ai-and-gdpr-cnil-publishes-new-recommendations-support-responsible-innovation)).
- **Embeddings are invertible.** Vec2Text recovers 92% of 32-token inputs ([arXiv 2310.06816](https://arxiv.org/abs/2310.06816)).
- **Soft deletes aren't enough.** "Ghost Vectors" recovered soft-deleted HNSW vectors from index files ([arXiv 2606.18497](https://arxiv.org/abs/2606.18497)).
- **Tooling fails:**
  - Mem0 `delete()` leaves graph data behind ([#3245](https://github.com/mem0ai/mem0/issues/3245)), and `delete_all()` wiped every user ([#3928](https://github.com/mem0ai/mem0/issues/3928)).
  - LangChain's incremental indexing mode doesn't remove deleted sources ([LangChain](https://blog.langchain.com/syncing-data-sources-to-vector-stores/)).

**ReceiptDB.**
- **Subject tagging.** A `subjects` label on sources (union-inherited) tags every derivative with the people it's about. Agent memory tags each memory with its user automatically.
- **`erase(subject=...)` or `erase(uri=...)`** covers derivatives in **any** status: a retracted or superseded record still holds the data.
- **Physical removal.** Vectors are deleted, and payload and metadata are emptied. A tombstone keeps the record ID, kind and transform, and the content, URI and subject IDs only as keyed hashes once `RECEIPTDB_SUBJECT_SECRET` is set ([configuration.md](configuration.md)); without it, plain digests.
- **No resurrection.** Erased content can't be re-ingested.
- **Personal data nobody labelled.** With `RECEIPTDB_SCAN=pii`, a detector flags sources holding personal data their
  writer never declared and proposes the people it names; once a person or a rule confirms one, erasing them reaches
  those records too ([guides/content-safety.md](guides/content-safety.md#personal-data-detection)).
- **Compaction.** `compact=True` rewrites the table and index files (`VACUUM FULL`), addressing the "Ghost Vectors" recovery of soft-deleted HNSW data.
- **Certificate.** An erasure certificate lists counts, record IDs and the answers that had used the data (who asked and when), with a digest of its contents.
- Available through the HTTP API (`/v1/erase`), the TypeScript client (`erase()`) and agent memory (`memory.forget(user)`). `receipt verify-erasure <certificate>` checks an erasure independently of the code that ran it: every listed record a tombstone, the identifier left nowhere.
- **Not covered:** WAL archives and backups; Enterprise crypto-shredding encrypts content per subject; with a separate key store (`RECEIPTDB_KEYSTORE_DSN`) the ledger's backups hold no keys, so erased text stays unreadable after a restore. With `RECEIPTDB_SEAL_VECTORS=on`, vectors too, in base backups and WAL archives (a disk or volume snapshot holds the search copy in plaintext).

### 3. Audit: which sources an answer used ✅ (severity 4/5)

**The pain.** Regulations require traceable AI outputs.
- **EU AI Act.** Article 12 requires automatic logging, and Article 26 requires deployers to keep logs at least 6 months ([Art. 12](https://artificialintelligenceact.eu/article/12/)). High-risk obligations apply from 2 December 2027 after the Digital Omnibus ([when the articles apply](compliance/ai-act.md#when-these-articles-apply)).
- **FINRA** says its existing rules apply to generative-AI output, supervision and communications among them ([Notice 24-09](https://www.finra.org/rules-guidance/notices/24-09)); a firm's books-and-records rules cover the same output ([what ReceiptDB records](compliance/finra.md)).
- **Observability tools** log calls, not durable, queryable lineage from an answer to sources, model versions and labels. Purview covers only M365 ([Microsoft](https://learn.microsoft.com/en-us/purview/ai-m365-copilot)).

**ReceiptDB.**
- **One receipt per answer.** `audit_answers(since, until, asked_by, source_uri)` includes the question and answer, who asked and when, the model that produced it, its current status with *when* and *why* it changed, every transform in its lineage, and every root source with its status and labels.
- **Export.** JSON Lines via `receipt audit`, `GET /v1/audit/answers`, or `auditAnswers()` in TypeScript. It's paged, so large exports don't load at once.
- **"Impact since."** `receipt audit --source <uri> --since <date>` lists every answer that used a source.
- **Retention.** `apply_retention(kind, older_than_days)` (`receipt retention`) erases old content and keeps tombstones: keep answers for the AI Act's six months, then remove them under GDPR's storage-limitation principle. `receipt archive-events --before <date>` (Enterprise: `receipt-ee archive-log`, which anchors the audit chain at the cut) writes the event log and status history older than six months to a file and deletes them.
- **Legal holds.** `place_hold(matter, uri=... | subject=...)` keeps what a hold covers through erasure and retention, out of search and answers (status `held`); certificates list what was held back and for which matter, and releasing the hold completes the erasure.
- **Retention requirements.** `place_retention_requirement(kind, keep_days, authority=...)` keeps records of a kind for a minimum period (FINRA 4511 and SEC 17a-4 for answers sent to customers; GDPR Art. 17(3)(b) lets a controller defer erasure for a legal obligation): an erasure or `apply_retention` that reaches one sooner keeps it as a hold would, the certificate names the requirement, its authority and the date, and `receipt retention` completes the erasure once the period ends or the requirement is retired.

### 4. Stale and expired content ✅ (severity 3/5)

**The pain.**
- Outdated retrieved documents flip 30–37% of otherwise-correct answers ([arXiv 2609.31342](https://arxiv.org/abs/2609.31342)).
- Standard RAG reaches 58% accuracy on versioned-document questions ([VersionRAG](https://arxiv.org/pdf/2510.08109)).
- Superseded facts are served 36% of the time in code-assistant memory ([arXiv 2608.20685](https://arxiv.org/pdf/2608.20685)).

**ReceiptDB.**
- **Windows on sources.** `valid_from` and `valid_to` labels. Derivatives are valid only where every input is: the latest start and the earliest end.
- **Search.** Expired and not-yet-valid content is excluded by default.
- **History.** `Policy(as_of=...)` reproduces retrieval at any past or future moment, for audits. With `point_in_time=True`, each record's status then (from its status history) counts too.
- **Advance warning.** `expiring(before=...)` lists what an upcoming expiry will affect.
- **Later changes propagate.** Setting an expiry afterwards with `relabel` flows to every derivative.
- Available over HTTP (`as_of` and `include_expired` in the search policy, `GET /v1/expiring`) and in the TypeScript client.

### 5. Re-deriving artifacts after a source changes ✅ (severity 3/5)

**The pain.**
- GraphRAG incremental updates were a long-standing request ([#741](https://github.com/microsoft/graphrag/issues/741)).
- LangChain's RecordManager tracks only source-to-chunk hashes, with no concept of summaries or other multi-source derivatives ([LangChain](https://blog.langchain.com/syncing-data-sources-to-vector-stores/)).

**ReceiptDB.**
- **Queue.** Retraction or supersession queues affected derivatives (summaries, digests, memories; not sources, embeddings or answers) that still have active inputs.
- **Handlers.** `rederive({"summarize:": fn}, embedder)` calls a handler per transform prefix with the old record and its remaining clean inputs. It writes the new version with `rederived_from` and embeds it. The new version's labels are recomputed from the clean inputs, so it can regain trust once a bad input is gone.
- **Failures are recorded.** A failing handler marks the item failed with the error and the rest continue. Items without a handler stay queued.
- **Workers in any language.** `GET /v1/rederive` and `POST /v1/rederive/{id}`, or `pendingRederive()` and `completeRederive()` in TypeScript.

### 6. Poisoned and injected content ✅ (severity 4/5)

**The pain.** PoisonedRAG reaches about 90% attack success with 5 injected texts in millions ([USENIX Security 2025](https://www.usenix.org/conference/usenixsecurity25/presentation/zou-poisonedrag)).

**Shipped already.** Trust labels inherited from ingestion, trust-filtered retrieval, retraction of a poisoned source with everything derived from it, and memory that lower-trust sources can't overwrite.

**ReceiptDB.**
- **Scanners at ingestion.** `ledger.scanners` runs pluggable scanners on every new source. A flagged source is *quarantined*, and so is everything later derived from it, so ingestion doesn't fail. Search excludes quarantined content.
- **Review.** `release(uri)` restores the source and every derivative none of whose other inputs is still held. `retract(uri)` rejects it. `quarantine(uri)` holds an existing source manually.
- **Scanners shipped.** `injection_heuristics` (regex) and the model-based `ModelInjectionScanner` (any configured model). In a live check on four cases, the heuristic missed a keyword-free injection and flagged a security-training page. Claude classified all four correctly. Use heuristics as a cheap first pass and the model for coverage.
- **Pluggable scanners.** A `Scanner` interface in the library (`receiptdb.scanners`) and in the server (`RECEIPTDB_SCAN`, a list run in order): Meta's Prompt Guard 2 (22M) run locally, Lakera Guard, the model, the heuristics, and any service of your own over a small HTTP contract. Each verdict (scanner, outcome, score, reason, categories) is stored on the quarantined record (`GET /v1/records/{id}/verdicts`); egress labels decide which scanners may see a source, and a scanner that fails holds the source rather than letting it through.
- Available over HTTP (`/v1/quarantine`, `/v1/release`, `RECEIPTDB_SCAN`) and in the TypeScript client.

### 7. Tenant-scoped answer cache ✅ (severity 3/5)

**The pain.** Semantic caches leak across tenants ([arXiv 2409.20002](https://arxiv.org/html/2409.20002v2)).

**ReceiptDB.**
- **Receipted cache entries.** `AnswerCache.store()` records an answer and puts its question's embedding in a side index, separate from document search. `lookup()` returns the closest cached answer above a similarity threshold, **filtered by the caller's policy**.
- **Invalidation for free.** Because a cached answer inherits access, trust, license and validity from its sources, it's a miss as soon as any source is retracted, superseded, erased, quarantined or expired, or when the caller can't read a source. A relabel re-filters: the answer is served to exactly the callers the source's new labels allow. A point-in-time replay never brings back an answer withdrawn since. With scoped keys, each tenant has its own schema, so there's no cross-tenant cache at all.
- **Hits are audited.** Each hit is recorded as an answer derived from the cached one, so it appears in audits and retraction reports.
- **Approved answers.** `lookup(approved_only=True)` serves only answers a reviewer approved; an approval lapses for good when any source changes or expires, or a relabel makes the answer's labels stricter.
- Available over HTTP (`/v1/cache/store`, `/v1/cache/lookup`) and in TypeScript (`cacheStore`, `cacheLookup`).

## What 1.0 means

What you can rely on from ReceiptDB 1.0.0, the first supported release, and what you can't yet. Each part links to
the page that holds the detail.

### What you can build on

- **A stable surface, under semantic versioning.** Every route, command, client and adapter is marked stable,
  beta or experimental where you meet it, and each setting follows the feature it configures. Nothing stable breaks within 1.x: a removal or an incompatible
  change is announced one minor release ahead, with a runtime warning, and lands in the next major. The stable
  routes' OpenAPI document is frozen and checked on every change ([stability and
  versioning](stability.md)).
- **Upgrades in place.** `receipt migrate` upgrades the database in place; the replicas already running go on
  serving through a short rolling-upgrade window, and each release says what its older code does in it
  ([upgrading](ops/upgrading.md)).
- **The guarantees the receipts give.** Labels inherited fail-closed, retraction and erasure reaching everything
  derived, answers with their receipts: each is held by tests in the repository and stated with its limits.

### How releases work

- **Release candidates first.** Before 1.0.0, at least two candidates, at least two weeks apart, each run on the
  reference deployments (the scale runs, an upgrade from the previous candidate), and the failover test passed before
  1.0.0. 1.0.0 ships
  once a candidate has run two weeks with no open severity-1 issue ([releases and support](releases.md)).
- **A steady cadence.** Minor releases roughly every 6 to 8 weeks, patches as needed; one version number covers the
  image, the Python package, the TypeScript client and the Helm chart.
- **Support windows.** Each 1.x minor gets security fixes until 6 months after the next minor ships, and the last
  1.x minor until 12 months after 2.0.0. Security reports go through [SECURITY.md](../SECURITY.md), with its response
  times.
- **Editions.** Community 1.0.0 comes first. ReceiptDB Enterprise follows; until its own 1.0.0, everything
  Enterprise is beta.

### What 1.0 doesn't mean

- **Not proven at every scale.** The benchmarks go to 1 million chunks on one PostgreSQL server with the API on its
  own; read replicas for search aren't supported yet ([benchmarks](benchmarks.md)).
- **Not every integration run live.** Several connectors, identity providers and key services are tested only
  against mocks or stand-ins; they are listed, and ship marked beta ([live validation](validation/README.md),
  [enterprise status](enterprise/README.md#status-of-each-integration)).
- **Erasure has edges.** It doesn't reach backups or text already sent to a hosted model by itself
  ([erasure](compliance/erasure.md)).

Everything not done or not proven is in [known limitations](limitations.md), so nothing in production should surprise
you.

## What comes next

Themes, not a schedule: the path to 1.0 is about running safely in production as much as about features.

- **Proven in production's shape.** Failover under load (a returned retraction or erasure survives the primary's
  failure; the change feed and webhooks skip and reorder nothing), and scale evidence: 10 million records, 1,000 tenants, read replicas
  for search with a bound on their lag, and a 24-hour soak on fixed hardware. Already in place: each API replica serves
  again within about a second of the database returning, every lifecycle operation applies whole or not at all with its
  connection cut ([ops/postgres.md](ops/postgres.md#high-availability)), and every restore path (a base backup,
  point-in-time recovery, `pg_dump`) has been run end to end at a million records with encryption, the audit chain and
  the change feed ([ops/backup-restore.md](ops/backup-restore.md#every-restore-path-run-at-a-million-records)).
- **A security review.** The threat model is published ([security.md](security.md)); a security-focused review of the release candidate and code
  scanning beside the dependency, container and API scans. Each Community release image and Helm chart is signed, and each image ships with an
  SBOM and SLSA build provenance ([verifying-releases.md](verifying-releases.md)). An external penetration test comes before the Enterprise 1.0.0 release.
- **Integrations proven live.** Connectors, SSO and KMS run against live services; those still tested only against
  mocks are listed in [enterprise/README.md](enterprise/README.md#status-of-each-integration) and ship marked beta.
- **A stable 1.0.** Reference architectures, beside what is already in place: a frozen public API with stability
  tiers ([stability.md](stability.md)) and a release and support policy ([releases.md](releases.md);
  [what 1.0 means](#what-10-means)).
- **Memory for agents.** Backing Claude's memory tool with provenance, erasure and access control, and a
  Mem0-compatible API so apps built on Mem0 can switch with few changes.
- **More from the receipts.** Source analytics (most-cited and never-used documents, answers resting on one source),
  receipts as evaluation sets (past questions replayed against current sources with a new model or prompt), a "stale
  since model X" query, consent as a label whose withdrawal flows down like a retraction, and signed receipts per
  record.
- **Search and storage at size.** Full-text search beyond English, OCR for scanned PDFs, payload offload to object
  storage for very large corpora, and batched usage counters for one tenant at very high request rates.
- **More Enterprise sources and outputs** (Enterprise): a support and CRM source, an analytics export of the lineage
  and answer log, and change notifications for a faster revocation bound.
