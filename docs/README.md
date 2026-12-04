# ReceiptDB documentation

ReceiptDB gives you accountability for whatever your AI produces.

Every page, one line each, grouped by what you're here to do: get started, build on ReceiptDB, run it, answer a
security or compliance review, use ReceiptDB Enterprise, or look something up. Start with the first group if you're
new.

## Get started

- [What is ReceiptDB](what-is-receiptdb.md): what it is, how it compares with a plain vector store (and what a vector
  store does better), the problems it solves with the public evidence for each, what 1.0 means, and what comes next.
- [Getting started](getting-started.md): the API and its database in Docker, the Python package, your own documents
  in two commands, then your own app and your agent.
- [The tour](tour.md): short scenarios using only the CLI: an edited document takes its answers with it,
  access follows the data, erasing a person, and following up on stale answers.
- [Concepts](concepts.md): the terms these pages use (receipt, record, derivation, label inheritance, and the
  Enterprise connectors' copy, marks and reconcile), one paragraph each.
- [Demo](demo.md): the AI assistant that shows its work. One command, no model or key: an answer and its receipt,
  access, a changed policy, erasing a customer with an independent check, verifying a receipt later, and the
  integration as a diff.

## Guides

- [Frameworks and agents](guides/frameworks.md): the LangChain, LlamaIndex, LangGraph, Haystack and Semantic Kernel
  stores, what changes when you switch to each, and the MCP server for agents.
- [Importing from another vector store](guides/importing.md): `receipt import` from Qdrant, Weaviate, Pinecone,
  Chroma, Elasticsearch, OpenSearch or pgvector, what each point becomes, its access, and scheduled imports.
- [Building on the API](building-on-the-api.md): the key, cross-origin access, the clients, the events cursor, for
  anything you put on top of a ReceiptDB server.
- [Content safety](guides/content-safety.md): the scanners that screen each new source, what happens to what they
  flag or can't screen, and the personal-data detector.
- Use cases, each with the problem, how ReceiptDB handles it, the demo step to run and the limits:
  - [RAG under GDPR](use-cases/rag-under-gdpr.md)
  - [Agent memory with erasure](use-cases/agent-memory.md)
  - [Copilot-style oversharing](use-cases/oversharing.md)
  - [Worked example: withdraw a source, erase a person](worked-example.md): one document's chunks, vectors, summary
    and answers followed through a withdrawal and an erasure, end to end with a script that checks every step.
  - [Case study: porting a LangChain RAG app](case-studies/rag-tutorial-v2.md): a third-party tutorial app moved onto
    ReceiptDB, the changes and the results.

## Operate

- [Deploying ReceiptDB](ops/deploy.md): the components, the supported versions, building on the images, a path
  prefix, upgrades, and Kubernetes: what the Helm chart installs, its secrets, jobs and connector watchers, and
  recipes for Argo CD, OpenShift and Terraform.
- [PostgreSQL](ops/postgres.md): what a managed service needs, high availability, connection poolers, timeouts,
  and what each failure leaves behind.
- [Sizing and the search index](ops/scaling.md): API processes, connections and Postgres settings, and building,
  pruning and watching the search index.
- [Secrets and hardening](ops/security.md): the secrets and their rotation, secrets from Vault, hardening, the
  rate limits, and what leaves your network.
- [Monitoring](ops/monitoring.md): logs, tracing, the metrics and alerts, health and readiness, the safe defaults,
  and the support bundle.
- [Integrations](ops/integrations.md): the change feed and webhooks, the audit log in a SIEM, answers in Langfuse
  and Phoenix, and lineage through OpenLineage.
- [Upgrading](ops/upgrading.md): backing up, running the migrations, and the rolling-upgrade window.
- [Backups and restore](ops/backup-restore.md): planning backups around the right to erasure, what to re-run after
  a restore, and the job that completes deferred erasures.
- [Runbooks](runbooks/README.md): one page per failure an operator can meet; the Helm chart's alerts link them.

## Security & compliance

- [Security: the threat model](security.md): the trust boundaries, the assets, STRIDE over each boundary, and the
  threats an AI knowledge store adds.
- [Verifying a release](verifying-releases.md): check that a release image is the one the release workflow built
  and signed, with one `cosign verify` command. To report a vulnerability, with response times and supported
  versions, see the [security policy](../SECURITY.md).
- [Erasure, legal holds and retention](compliance/erasure.md): what an erasure removes and leaves, what it
  doesn't reach, holds and retention requirements, and checking an erasure.
- [Data-subject requests](compliance/dsr.md): ReceiptDB as the erasure and access target of a DSR platform, and
  [the DSR contract](dsr-openapi.json), the OpenAPI document of its routes.
- [Compliance reports](compliance/reports.md) (Enterprise), with two samples: an
  [EU AI Act record-keeping report](samples/ai-act-report.md) and a
  [FINRA supervision report](samples/finra-report.md).
- Regulations, each mapped to what ReceiptDB does for it:
  - [Compliance overview](compliance/README.md): the index of these pages, and what isn't mapped.
  - [GDPR](compliance/gdpr.md): the articles a store of personal data is asked about, what ReceiptDB does for each,
    the evidence, and what stays yours.
  - [EU AI Act](compliance/ai-act.md): the record-keeping articles, what ReceiptDB records for each, and when they
    apply.
  - [FINRA Regulatory Notice 24-09](compliance/finra.md): supervision, communications and books and records for
    generative AI output.
  - [DPIA template](compliance/dpia.md): a data protection impact assessment with ReceiptDB's part filled in.
  - [Shared responsibility](compliance/shared-responsibility.md): who does what between ReceiptDB, you and
    Counterfoil Labs.
  - [Sample: EU AI Act record-keeping report](samples/ai-act-report.md): an Enterprise period report under Art. 12.
  - [Sample: FINRA supervision report](samples/finra-report.md): an Enterprise period report under RN 24-09.

## Enterprise

- [ReceiptDB Enterprise](enterprise/README.md): activation and the licence, the features, and the one table of which
  integrations have run against live services and which only against mocks or stand-ins.
- Identity & access:
  - [Identity](enterprise/identity.md): SCIM provisioning from Okta or Entra ID, single sign-on (OIDC, and SAML
    through a broker), and users' groups from SpiceDB or OpenFGA.
  - [Tenants and scoped API keys](enterprise/tenants.md): tenants as schemas, scoped and bound keys, each tenant's
    webhook and SIEM export, usage metering and quotas.
  - [A document's readers from the engine](enterprise/engine-readers.md): a document's readers from SpiceDB or
    OpenFGA, kept current by a watcher on the engine's change feed.
  - [The live recheck at the source](enterprise/live-recheck.md): a document's permissions read again at the source
    before anything built from it is returned.
- Connectors:
  - [Permission-syncing connectors](enterprise/connectors/README.md): the commands, what a sync does with each change
    at the source, and how a source's groups are matched; then a page per source:
    [Google Drive](enterprise/connectors/google-drive.md),
    [SharePoint and OneDrive](enterprise/connectors/sharepoint.md), [Slack](enterprise/connectors/slack.md),
    [Confluence Cloud](enterprise/connectors/confluence.md) and
    [object storage](enterprise/connectors/object-storage.md) (S3, GCS, Azure Blob).
  - [Change-driven syncs](enterprise/connectors/change-feeds.md): `--watch`, the change feed, the revocation bound,
    running and sizing a watcher.
  - [Running syncs safely](enterprise/connectors/operations.md): retraction limits, outcomes and exit status,
    monitoring, stuck passes, decommissioning a connector.
  - [Sensitivity labels from the source](enterprise/connectors/sensitivity-labels.md): Purview and Drive labels
    turned into ReceiptDB labels through a label map.
  - [Connector reference](enterprise/connectors/reference.md): what a SharePoint or Drive sync reads, the parse
    bounds, the status fields and the metrics.
- Evidence & keys:
  - [Signed evidence and a tamper-evident log](enterprise/audit-log.md): signed certificates and audit exports, the
    chained event log and its anchors.
  - [Crypto-shredding](enterprise/crypto-shredding.md): each data subject's content sealed under its own key,
    destroyed on erasure.
  - [Key management](enterprise/key-management.md): the master key from AWS KMS, Google Cloud KMS, Azure Key Vault
    or HashiCorp Vault.
  - [The provenance explorer](enterprise/explorer.md): the screens at `/ui`, who sees each, and how it signs in.

## Reference

- HTTP API: the stable routes' frozen OpenAPI document, [openapi-stable.json](openapi-stable.json), which the docs
  site shows as an interactive reference; and the full list:
  - [All routes and scopes](http-api.md): every route, the scope it needs and its request body (generated from the
    code).
- [Command-line reference](cli.md): every command and flag of `receipt` and `receipt-ee`, by task (generated from the
  code).
- [Configuration reference](configuration.md): every environment variable by area, its default, whether it is a
  secret and which edition reads it, and how to check a configuration (generated from the code).
- [Stability and versioning](stability.md): what is stable, beta or experimental, the frozen stable OpenAPI
  document, what a release may change, and how a stable thing is deprecated.
- [Changelog](../CHANGELOG.md): what changed in each release.
- [Releases and support](releases.md): release candidates, how often releases come, and how long each gets fixes.
- Evidence, what is measured and proven, and where the edges are:
  - [Benchmarks](benchmarks.md): search, ingest, retraction, erasure and soak runs, their setup and their caveats.
  - [Known limitations](limitations.md): what is measured and what isn't, what leaves your network, what is tested
    against mocks rather than live services, and what is out of scope.
  - [Live validation](validation/README.md): each service ReceiptDB has been run against, one line each: what was
    run, when, and the verdict.
