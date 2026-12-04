<!-- Rendered by scripts/reference.py from the code; edit the code, then re-run it. -->
# Command-line reference

Every command and flag of `receipt` (ReceiptDB) and `receipt-ee` (ReceiptDB Enterprise), from the
code. Settings both read from the environment are in [configuration.md](configuration.md); `--dsn`
and `--schema` override `RECEIPTDB_DSN` and `RECEIPTDB_SCHEMA` for one command. A default shown
here is the one with no setting set.

## Commands by task

- **[Set up and run](#set-up-and-run)**: [`receipt serve`](#receipt-serve), [`receipt migrate`](#receipt-migrate), [`receipt status`](#receipt-status), [`receipt config`](#receipt-config), [`receipt support-bundle`](#receipt-support-bundle), [`receipt mcp`](#receipt-mcp), [`receipt completion`](#receipt-completion), [`receipt-ee license`](#receipt-ee-license), [`receipt-ee completion`](#receipt-ee-completion)
- **[Load content](#load-content)**: [`receipt ingest`](#receipt-ingest), [`receipt import`](#receipt-import), [`receipt-ee sync`](#receipt-ee-sync), [`receipt-ee connectors`](#receipt-ee-connectors)
- **[Search and answer](#search-and-answer)**: [`receipt search`](#receipt-search), [`receipt ask`](#receipt-ask), [`receipt explain`](#receipt-explain), [`receipt follow-up`](#receipt-follow-up), [`receipt approve`](#receipt-approve), [`receipt approvals`](#receipt-approvals), [`receipt answers`](#receipt-answers)
- **[The embedding model and the search index](#the-embedding-model-and-the-search-index)**: [`receipt embed-model`](#receipt-embed-model), [`receipt index`](#receipt-index)
- **[Withdraw, release and relabel](#withdraw-release-and-relabel)**: [`receipt impact`](#receipt-impact), [`receipt retract`](#receipt-retract), [`receipt release`](#receipt-release), [`receipt relabel`](#receipt-relabel)
- **[Erasure, holds and personal data](#erasure-holds-and-personal-data)**: [`receipt erase`](#receipt-erase), [`receipt verify-erasure`](#receipt-verify-erasure), [`receipt hold`](#receipt-hold), [`receipt retention`](#receipt-retention), [`receipt dsr`](#receipt-dsr), [`receipt pii`](#receipt-pii), [`receipt hashes`](#receipt-hashes), [`receipt ledger`](#receipt-ledger), [`receipt-ee master-key`](#receipt-ee-master-key), [`receipt-ee keys`](#receipt-ee-keys)
- **[Audit, events and evidence](#audit-events-and-evidence)**: [`receipt audit`](#receipt-audit), [`receipt verify-receipt`](#receipt-verify-receipt), [`receipt events`](#receipt-events), [`receipt feed`](#receipt-feed), [`receipt archive-events`](#receipt-archive-events), [`receipt webhook`](#receipt-webhook), [`receipt-ee verify-log`](#receipt-ee-verify-log), [`receipt-ee anchor-log`](#receipt-ee-anchor-log), [`receipt-ee archive-log`](#receipt-ee-archive-log), [`receipt-ee export-audit`](#receipt-ee-export-audit), [`receipt-ee verify-export`](#receipt-ee-verify-export), [`receipt-ee report`](#receipt-ee-report), [`receipt-ee keygen`](#receipt-ee-keygen)
- **[Tenants, keys and directories](#tenants-keys-and-directories)**: [`receipt-ee tenant`](#receipt-ee-tenant), [`receipt-ee key`](#receipt-ee-key), [`receipt-ee scim-token`](#receipt-ee-scim-token), [`receipt-ee groups`](#receipt-ee-groups), [`receipt-ee authz`](#receipt-ee-authz), [`receipt-ee webhook`](#receipt-ee-webhook), [`receipt-ee quota`](#receipt-ee-quota), [`receipt-ee usage`](#receipt-ee-usage)

## Scripting

- **`--json`**: every command that prints a result takes it and prints that result as JSON on stdout (an
  object, an array, or for `index` and the `webhook dead-letters` list of both CLIs one
  object per line); progress and notes go to stderr. `audit` and `events` always print JSON Lines; `serve`,
  `mcp` and `completion` print no result;
  `receipt-ee anchor-log`, `quota` and the `webhook` endpoint commands always print JSON.
- **Exit status**: `0` the command did what it was asked; `1` it ran and couldn't (a check failed, such as
  `verify-erasure` (a leftover, a listed record that isn't a tombstone, or a tool that refused), `verify-receipt`,
  `receipt-ee verify-log` or `config check`; a request was refused; `prune` refused over
  its limit; an `ingest` or `import` held files or points, its report written all the same; a deferred erasure
  `retention` couldn't complete, the others completed all the same (over HTTP, `POST /v1/retention/complete`
  answers 500 with `completed_erasures` and `failed`); the database or a model couldn't be
  reached; `--schema` or `--tenant` names a schema nothing has written to, refused before anything reads or
  writes there: only `ingest`, `import`, `migrate`, `embed-model set`, `receipt-ee sync` and the server create a ledger); `2` a usage error (an unknown command or flag,
  an argument missing); `3` `verify-receipt` found nothing changed but couldn't re-hash all of the lineage (a
  record erased, one sealed that can't be opened here, or a source its content hash can't vouch for (unkeyed,
  or keyed under a secret this process doesn't have); its notes say which, an erased one with its erasure's time
  and, for a single erasure at that time while the log keeps its event, its certificate), `verify-erasure` found
  no leftovers but the erasure isn't complete (a tool's deletion of traces, a held-back completion or a record a
  detector linked and nobody has confirmed, each listed as not yet done and counted on its first line), and
  `receipt-ee sync` had retractions refused; `75` a retract, relabel or erasure of more than 20,000 records
  found no large-cascade slot (`--no-wait`, or none within `RECEIPTDB_CASCADE_TIMEOUT`, 600 s unset, while
  it waited for one), or an erasure by subject (`erase`, `hold release`, `retention`'s completions) whose
  separate key store (`RECEIPTDB_KEYSTORE_DSN`, Enterprise) didn't answer within 5 s: nothing changed, retry;
  `4` `index prune` took part of what is no longer active out of what search reads and left the rest to
  another run holding a ledger (the server's worker), after waiting 600 s for it: work is left, whether or not
  this run took any out (0 included); it says how much is left, and goes on with the indexes and the other
  schemas;
  `130` interrupted.
- **Errors**: one line on stderr, `receipt: error: <what went wrong>` (`receipt-ee: error: ...`), and no
  traceback; a traceback is a bug.
- **Completion**: `source <(receipt completion bash)` in bash, the same under `zsh` after
  `autoload -U compinit && compinit`; `receipt-ee completion` likewise. The script is generated from the
  commands below, so it is never behind them: commands, options and their fixed values are completed, and
  anywhere else (a path, `--out`) the shell completes file names.
- **Tenants**: `--tenant NAME` on `ingest`, `import`, `search`, `ask`, `embed-model` and `pii candidates`,
  `promote`, `dismiss` and `scan` is the same as `--schema` with the tenant's schema (Enterprise;
  `receipt-ee tenant list` shows both).

## `receipt`

Inspect and operate on a ReceiptDB ledger.

    receipt [-h] [--version] [--dsn DSN] [--schema SCHEMA] {status,config,migrate,support-bundle,mcp,completion,embed-model,serve,audit,retention,explain,index,hashes,ledger,answers,ingest,import,search,ask,events,feed,archive-events,follow-up,erase,verify-erasure,verify-receipt,approve,approvals,hold,dsr,pii,webhook,impact,retract,release,relabel} ...

Options before the command:

| Argument | Default | Meaning |
|---|---|---|
| `--version` |  | show program's version number and exit |
| `--dsn DSN` |  | Postgres DSN (default: $RECEIPTDB_DSN or local docker) |
| `--schema SCHEMA` | `receipt` | Postgres schema, a lowercase identifier (default: $RECEIPTDB_SCHEMA or receipt) |

## `receipt-ee`

ReceiptDB Enterprise: licence, tenants, keys, signed evidence and connector sync.

    receipt-ee [-h] [--dsn DSN] [--schema SCHEMA] {license,keygen,verify-log,anchor-log,archive-log,keys,master-key,report,tenant,key,groups,scim-token,webhook,quota,usage,export-audit,verify-export,sync,authz,connectors,completion} ...

Options before the command:

| Argument | Default | Meaning |
|---|---|---|
| `--dsn DSN` |  | Postgres DSN (default: $RECEIPTDB_DSN or local docker) |
| `--schema SCHEMA` | `receipt` | Postgres schema, a lowercase identifier (default: $RECEIPTDB_SCHEMA or receipt) |

## Set up and run

### `receipt serve`

Run the HTTP API (needs receiptdb[server]).

    receipt serve [-h] [--host HOST] [--port PORT] [--workers WORKERS] [--forwarded-allow-ips IPS] [--root-path PREFIX]

| Argument | Default | Meaning |
|---|---|---|
| `--host HOST` | `127.0.0.1` | the address to listen on; beyond localhost needs authentication |
| `--port PORT` | `8321` | the port to listen on |
| `--workers WORKERS` | `1` | server processes, one per vCPU (default $RECEIPTDB_WORKERS or 1). Each holds its own connection pool: size Postgres max_connections for workers x RECEIPTDB_POOL_SIZE x replicas |
| `--forwarded-allow-ips IPS` | empty | the proxies' own addresses or networks, comma-separated, whose X-Forwarded-For names the client; no client may be among them (docs/ops/security.md, "Rate limits"; default: loopback only) |
| `--root-path PREFIX` | empty | the path prefix a reverse proxy serves the API under and strips, e.g. /receiptdb (default $RECEIPTDB_ROOT_PATH) |

### `receipt migrate`

Upgrade the schema now, as the server's start would: each pending migration in its own transaction, each reported as it ends, and the one-time conversion to keyed hashes a new RECEIPTDB_SUBJECT_SECRET calls for; with Enterprise, every tenant's schema too. Run it before starting a release (the Helm chart does); running it again after a failure continues from the first migration not done.

    receipt migrate [-h] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--json` |  | the result as JSON, for scripts |

### `receipt status`

Record counts by status and kind, and the active embedding model.

    receipt status [-h] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--json` |  | the result as JSON, for scripts |

### `receipt config`

The configuration: every setting read from the environment (docs/configuration.md).

    receipt config [-h] {check} ...

### `receipt config check`

Validate every setting, print them with secrets redacted, and check the database the server would use (the ACL index's owner in RECEIPTDB_SCHEMA only, not tenants'); exit 1 on any error.

    receipt config check [-h] [--offline] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--offline` |  | don't connect to the database |
| `--json` |  | the same as JSON, for scripts |

### `receipt support-bundle`

Write one archive of this installation's diagnostics for a support ticket: versions, the database, the settings by their redaction class, each ledger's schema, readiness and queues, and this process's last warnings and errors, without record content or secrets (docs/ops/monitoring.md, "The support bundle"); it never contacts the server [beta].

    receipt support-bundle [-h] [--out FILE] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--out FILE` |  | where to write it (default: the archive's own name in the current directory; - writes it to stdout) |
| `--json` |  | print the manifest as JSON |

### `receipt mcp`

Run the MCP server over stdio (needs receiptdb[mcp]) [beta].

    receipt mcp [-h]

### `receipt completion`

Print the shell's completion script: source <(receipt completion bash).

    receipt completion [-h] {bash,zsh}

| Argument | Default | Meaning |
|---|---|---|
| `shell` |  | one of `bash`, `zsh` |

### `receipt-ee license`

Show the configured license [beta].

    receipt-ee license [-h] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee completion`

Print the shell's completion script: source <(receipt-ee completion bash) [beta].

    receipt-ee completion [-h] {bash,zsh}

| Argument | Default | Meaning |
|---|---|---|
| `shell` |  | one of `bash`, `zsh` |

## Load content

### `receipt ingest`

Ingest files or a folder (Word, PowerPoint, PDF, text): re-run any time; changed files supersede old versions.

    receipt ingest [-h] [--embed-model EMBED_MODEL] [--trust {untrusted,low,medium,verified}] [--license {public,internal,cc-by-nc,restricted}] [--readers PRINCIPAL [PRINCIPAL ...]] [--subjects SUBJECT [SUBJECT ...]] [--egress DESTINATION [DESTINATION ...]] [--prune] [--follow-hard-links] [--pii {on,off}] [--json] [--tenant NAME] paths [paths ...]

| Argument | Default | Meaning |
|---|---|---|
| `paths` |  | files or folders to ingest |
| `--embed-model EMBED_MODEL` |  | sentence-transformers model (default: $RECEIPTDB_EMBED_MODEL or BAAI/bge-small-en-v1.5; needs receiptdb[live]); 'hash' for an offline, low-quality embedder |
| `--trust TRUST` | `verified` | one of `untrusted`, `low`, `medium`, `verified` |
| `--license LICENSE_LABEL` | `internal` | one of `public`, `internal`, `cc-by-nc`, `restricted` |
| `--readers PRINCIPAL` |  | who may read these files, e.g. group:legal user:dana@acme.com (default: everyone) |
| `--subjects SUBJECT` |  | people the files are about, for erasure |
| `--egress DESTINATION` |  | where the content may be sent, e.g. local anthropic:eu (default: anywhere) |
| `--prune` |  | retract files that were ingested before but are now gone (a file that is there and couldn't be read is skipped, never retracted) |
| `--follow-hard-links` |  | read a file with more than one name (a hard link) too (by default it is skipped, never pruned: another of its names may be outside the folder, and whoever may write in the folder could otherwise link a file they can't read and have it ingested as you) |
| `--pii PII` | `on` | off: this run skips the personal-data detector (RECEIPTDB_SCAN=pii); the other scanners still run: one of `on`, `off` |
| `--json` |  | one JSON array, an object per path, for scripts |
| `--tenant NAME` |  | a tenant of this deployment (Enterprise): the same as --schema with the tenant's schema, which `receipt-ee tenant list` shows |

### `receipt import`

Import points and their vectors from Pinecone, Weaviate, Qdrant, Elasticsearch, OpenSearch, Chroma or a pgvector table, labelled unknown provenance: re-run any time; changed points supersede old versions [beta].

    receipt import [-h] {qdrant,weaviate,pinecone,elasticsearch,opensearch,chroma,pgvector} ...

Every `receipt import` command takes these:

| Argument | Default | Meaning |
|---|---|---|
| `--ignore-key KEY` |  | a metadata key not to keep, and not to count as a change (e.g. a sync timestamp); repeatable |
| `--model MODEL` |  | the model that made these vectors, as RECEIPTDB_EMBED_MODEL names one (BAAI/bge-small-en-v1.5, openai:text-embedding-3-small, ollama:nomic-embed-text): searches must embed queries with it (required) |
| `--trust TRUST` | `untrusted` | one of `untrusted`, `low`, `medium`, `verified` |
| `--license LICENSE_LABEL` | `restricted` | one of `public`, `internal`, `cc-by-nc`, `restricted` |
| `--readers PRINCIPAL` |  | who may read what's imported, e.g. group:legal (default: everyone) |
| `--subjects SUBJECT` |  | people the content is about, for erasure |
| `--egress DESTINATION` |  | where the content may be sent, e.g. local anthropic:eu (default: anywhere) |
| `--readers-key KEY` |  | a metadata key (a tenant, a group, a user) whose value --access-map maps to each point's readers, on top of --readers; a value the map doesn't name makes the point readable by nobody |
| `--subjects-key KEY` |  | a metadata key whose value --access-map maps to the people each point is about, for erasure; a value the map doesn't name makes the point readable by nobody |
| `--access-map FILE` |  | a JSON file: {"readers": {value: [principal, ...]}, "subjects": {value: [subject, ...]}}, with "*" as a template for other values (user:{}, person:{}) |
| `--prune` |  | retract points imported before but gone from the store now |
| `--batch N` |  | points read and imported at a time (default 256); smaller when screening a page outlasts Elasticsearch's or OpenSearch's point in time |
| `--json` |  | the report as JSON, for scripts |
| `--tenant NAME` |  | a tenant of this deployment (Enterprise): the same as --schema with the tenant's schema, which `receipt-ee tenant list` shows |
| `--prune-limit SHARE` | `0.5` | refuse to prune when more than this share of the imported points is gone (default 0.5; 1 allows any): a retracted point is never imported again |
| `--rescan` |  | screen the points already in again with RECEIPTDB_SCAN's scanners (after adding one, say): one a scanner flags now is held. A point a scanner couldn't screen is screened again on every run without it |

### `receipt import qdrant`

A Qdrant collection (its API key in RECEIPTDB_IMPORT_API_KEY).

    receipt import qdrant [-h] --collection COLLECTION [--vector VECTOR] [--text-key TEXT_KEY] [--ignore-key KEY] --model MODEL [--trust {untrusted,low,medium,verified}] [--license {public,internal,cc-by-nc,restricted}] [--readers PRINCIPAL [PRINCIPAL ...]] [--subjects SUBJECT [SUBJECT ...]] [--egress DESTINATION [DESTINATION ...]] [--readers-key KEY] [--subjects-key KEY] [--access-map FILE] [--prune] [--batch N] [--json] [--tenant NAME] [--prune-limit SHARE] [--rescan] URL

| Argument | Default | Meaning |
|---|---|---|
| `URL` |  | the API's URL |
| `--collection COLLECTION` |  | the collection to import (required) |
| `--vector VECTOR` |  | which named vector to import, when points have several |
| `--text-key TEXT_KEY` |  | the metadata key holding the text (default: the first of text, page_content, content, document, chunk; LlamaIndex's node) |

### `receipt import weaviate`

A Weaviate collection (its API key in RECEIPTDB_IMPORT_API_KEY).

    receipt import weaviate [-h] --collection COLLECTION [--vector VECTOR] [--weaviate-tenant WEAVIATE_TENANT] [--text-key TEXT_KEY] [--ignore-key KEY] --model MODEL [--trust {untrusted,low,medium,verified}] [--license {public,internal,cc-by-nc,restricted}] [--readers PRINCIPAL [PRINCIPAL ...]] [--subjects SUBJECT [SUBJECT ...]] [--egress DESTINATION [DESTINATION ...]] [--readers-key KEY] [--subjects-key KEY] [--access-map FILE] [--prune] [--batch N] [--json] [--tenant NAME] [--prune-limit SHARE] [--rescan] URL

| Argument | Default | Meaning |
|---|---|---|
| `URL` |  | the API's URL |
| `--collection COLLECTION` |  | the collection to import (required) |
| `--vector VECTOR` |  | which named vector to import, when points have several |
| `--weaviate-tenant WEAVIATE_TENANT` |  | the tenant of a multi-tenant Weaviate collection |
| `--text-key TEXT_KEY` |  | the metadata key holding the text (default: the first of text, page_content, content, document, chunk; LlamaIndex's node) |

### `receipt import pinecone`

A namespace of a Pinecone serverless index, by the index's host (its API key in RECEIPTDB_IMPORT_API_KEY).

    receipt import pinecone [-h] [--namespace NAMESPACE] [--text-key TEXT_KEY] [--ignore-key KEY] --model MODEL [--trust {untrusted,low,medium,verified}] [--license {public,internal,cc-by-nc,restricted}] [--readers PRINCIPAL [PRINCIPAL ...]] [--subjects SUBJECT [SUBJECT ...]] [--egress DESTINATION [DESTINATION ...]] [--readers-key KEY] [--subjects-key KEY] [--access-map FILE] [--prune] [--batch N] [--json] [--tenant NAME] [--prune-limit SHARE] [--rescan] HOST

| Argument | Default | Meaning |
|---|---|---|
| `HOST` |  | the index's host |
| `--namespace NAMESPACE` | empty | the namespace (default: the default namespace) |
| `--text-key TEXT_KEY` |  | the metadata key holding the text (default: the first of text, page_content, content, document, chunk; LlamaIndex's node) |

### `receipt import elasticsearch`

An Elasticsearch index with a dense_vector field (its API key in RECEIPTDB_IMPORT_API_KEY).

    receipt import elasticsearch [-h] --index INDEX [--vector VECTOR] [--text-key TEXT_KEY] [--ignore-key KEY] --model MODEL [--trust {untrusted,low,medium,verified}] [--license {public,internal,cc-by-nc,restricted}] [--readers PRINCIPAL [PRINCIPAL ...]] [--subjects SUBJECT [SUBJECT ...]] [--egress DESTINATION [DESTINATION ...]] [--readers-key KEY] [--subjects-key KEY] [--access-map FILE] [--prune] [--batch N] [--json] [--tenant NAME] [--prune-limit SHARE] [--rescan] URL

| Argument | Default | Meaning |
|---|---|---|
| `URL` |  | the API's URL |
| `--index INDEX` |  | the index to import (one index, or an alias of one) (required) |
| `--vector VECTOR` |  | which vector field to import, when the mapping has several (a dotted path for one inside an object) |
| `--text-key TEXT_KEY` |  | the metadata key holding the text (default: the first of text, page_content, content, document, chunk; LlamaIndex's node) |

### `receipt import opensearch`

An OpenSearch index with a knn_vector field (user:password in RECEIPTDB_IMPORT_API_KEY).

    receipt import opensearch [-h] --index INDEX [--vector VECTOR] [--text-key TEXT_KEY] [--ignore-key KEY] --model MODEL [--trust {untrusted,low,medium,verified}] [--license {public,internal,cc-by-nc,restricted}] [--readers PRINCIPAL [PRINCIPAL ...]] [--subjects SUBJECT [SUBJECT ...]] [--egress DESTINATION [DESTINATION ...]] [--readers-key KEY] [--subjects-key KEY] [--access-map FILE] [--prune] [--batch N] [--json] [--tenant NAME] [--prune-limit SHARE] [--rescan] URL

| Argument | Default | Meaning |
|---|---|---|
| `URL` |  | the API's URL |
| `--index INDEX` |  | the index to import (one index, or an alias of one) (required) |
| `--vector VECTOR` |  | which vector field to import, when the mapping has several (a dotted path for one inside an object) |
| `--text-key TEXT_KEY` |  | the metadata key holding the text (default: the first of text, page_content, content, document, chunk; LlamaIndex's node) |

### `receipt import chroma`

A Chroma collection (its token in RECEIPTDB_IMPORT_API_KEY).

    receipt import chroma [-h] --collection COLLECTION [--chroma-tenant CHROMA_TENANT] [--chroma-database CHROMA_DATABASE] [--text-key TEXT_KEY] [--ignore-key KEY] --model MODEL [--trust {untrusted,low,medium,verified}] [--license {public,internal,cc-by-nc,restricted}] [--readers PRINCIPAL [PRINCIPAL ...]] [--subjects SUBJECT [SUBJECT ...]] [--egress DESTINATION [DESTINATION ...]] [--readers-key KEY] [--subjects-key KEY] [--access-map FILE] [--prune] [--batch N] [--json] [--tenant NAME] [--prune-limit SHARE] [--rescan] URL

| Argument | Default | Meaning |
|---|---|---|
| `URL` |  | the API's URL |
| `--collection COLLECTION` |  | the collection to import (required) |
| `--chroma-tenant CHROMA_TENANT` | `default_tenant` | the collection's tenant (default: default_tenant) |
| `--chroma-database CHROMA_DATABASE` | `default_database` | the collection's database (default: default_database) |
| `--text-key TEXT_KEY` |  | the metadata key holding the text (default: the first of text, page_content, content, document, chunk; LlamaIndex's node) |

### `receipt import pgvector`

A table with a pgvector column, in the database RECEIPTDB_IMPORT_DSN names.

    receipt import pgvector [-h] --table TABLE [--id-column ID_COLUMN] [--vector-column VECTOR_COLUMN] [--text-column TEXT_COLUMN] [--metadata-column METADATA_COLUMN] [--ignore-key KEY] --model MODEL [--trust {untrusted,low,medium,verified}] [--license {public,internal,cc-by-nc,restricted}] [--readers PRINCIPAL [PRINCIPAL ...]] [--subjects SUBJECT [SUBJECT ...]] [--egress DESTINATION [DESTINATION ...]] [--readers-key KEY] [--subjects-key KEY] [--access-map FILE] [--prune] [--batch N] [--json] [--tenant NAME] [--prune-limit SHARE] [--rescan]

| Argument | Default | Meaning |
|---|---|---|
| `--table TABLE` |  | the table, as name or schema.name (required) |
| `--id-column ID_COLUMN` | `id` | the key column, read in its order: each row's point ID |
| `--vector-column VECTOR_COLUMN` | `embedding` | the vector or halfvec column |
| `--text-column TEXT_COLUMN` | `text` | the column holding each row's text (LangChain's langchain_pg_embedding: document) |
| `--metadata-column METADATA_COLUMN` | `metadata` | a json or jsonb column, or '' for none |

### `receipt-ee sync`

Sync a connector's documents and permissions [beta].

    receipt-ee sync [-h] [--readers-map FILE] [--prefix PREFIX] [--follow-hard-links] [--max-bytes BYTES] [--unmap-limit SHARE] [--events QUEUE] [--endpoint URL] [--account ACCOUNT] [--drive-id DRIVE_ID] [--folder-ids IDS] [--folder-id FOLDER_ID] [--watch] [--poll SECONDS] [--full-every SECONDS] [--full] [--alive-file PATH] [--pii {on,off}] [--org-domain ORG_DOMAIN] [--link-access] [--space-principal SPACE_PRINCIPAL] [--group-ids] [--source-labels FILE] [--embed-model EMBED_MODEL] [--trust {untrusted,low,medium,verified}] [--retract-limit SHARE] [--interval SECONDS] [--license LICENSE_LABEL] [--name NAME] [--recheck {off,always,behind}] [--recheck-bound SECONDS] [--engine-readers TEMPLATE] [--engine-permission NAME] [--engine-readers-only] [--json] {filesystem,gdrive,sharepoint,slack,confluence,s3,gcs,azure-blob} [target]

| Argument | Default | Meaning |
|---|---|---|
| `connector` |  | one of `filesystem`, `gdrive`, `sharepoint`, `slack`, `confluence`, `s3`, `gcs`, `azure-blob` |
| `target` |  | directory (filesystem), Drive query such as "'&lt;folderId>' in parents" (gdrive: or none, with --drive-id or --folder-ids), a Graph drive ID (sharepoint), comma-separated channel IDs (slack), a space ID (confluence), a bucket (s3, gcs) or a container (azure-blob) |
| `--readers-map FILE` |  | s3/gcs/azure-blob: who may read what, a JSON object of keys to lists of principals (a key ending in / is a prefix, the longest that begins an object's key deciding; any other names one object, exactly; an object under none is readable by nobody); read again at each pass, and a changed map makes the next pass a full sync |
| `--prefix PREFIX` | empty | s3/gcs/azure-blob: sync only the objects whose keys begin with this |
| `--follow-hard-links` |  | filesystem: read a file with more than one name (a hard link) too (by default it is skipped, never retracted: another of its names may be outside the directory, and whoever may write in the directory could otherwise link a file they can't read and have it synced) |
| `--max-bytes BYTES` |  | s3/gcs/azure-blob/sharepoint/gdrive: a file larger is skipped with a reason each sync, never retracted for it, its permissions still applied (default 26214400, 25 MiB); a Word or PowerPoint file unpacking to more than four times it is unreadable |
| `--unmap-limit SHARE` | `0.25` | s3/gcs/azure-blob: refuse a full sync whose readers map would leave more than this share of the connector's documents readable by nobody that weren't (default 0.25; 1 allows any): an emptied or mistyped map mustn't lock a bucket to nobody |
| `--events QUEUE` |  | s3/gcs/azure-blob: the queue the store's event notifications reach, the connector's change feed (an SQS queue's URL; a Pub/Sub pull subscription, projects/&lt;p>/subscriptions/&lt;s>; a Storage queue's URL, from Event Grid); one queue per connector, keeping messages longer than --full-every. Without it, every sync is a full listing |
| `--endpoint URL` |  | s3: an S3-compatible endpoint (MinIO), path-style; gcs: an emulator's; azure-blob: the account's blob endpoint (default https://&lt;--account>.blob.core.windows.net) |
| `--account ACCOUNT` |  | azure-blob: the storage account (default: from --endpoint) |
| `--drive-id DRIVE_ID` |  | gdrive: a shared drive to sync whole; with no query, it can use the change feed |
| `--folder-ids IDS` |  | gdrive: comma-separated folder IDs, each synced with its whole subtree; with no query, it can use the change feed |
| `--folder-id FOLDER_ID` | `root` | sharepoint: a folder to sync with its subtree (default the drive's root) |
| `--watch` |  | sharepoint, gdrive by drive or folders, and s3/gcs/azure-blob with --events: keep running, an incremental pass from the change feed every --poll seconds and a full sync every --full-every (a Deployment, not a CronJob) |
| `--poll SECONDS` | `60.0` | with --watch: seconds between incremental passes, from the end of one to the start of the next (default 60), recorded as the interval for /v1/status and the alert; with a change feed, any full sync also reads the feed and applies revocations this often while its listing runs |
| `--full-every SECONDS` | `86400.0` | a connector with a change feed: run a full sync when the last is older than this (default 86400), the backstop for anything a feed can't say |
| `--full` |  | a full sync now, even when an incremental pass would do |
| `--alive-file PATH` |  | with --watch: touch this file at each document listed, batch written and change applied, and every 30 s of a wait, for a liveness probe on its age (the chart's connectors: pass one) |
| `--pii PII` | `on` | off: this run skips the personal-data detector (RECEIPTDB_SCAN=pii); the other scanners still run: one of `on`, `off` |
| `--org-domain ORG_DOMAIN` |  | sharepoint: your domain, for organisation-wide sharing links |
| `--link-access` |  | gdrive/sharepoint: treat non-discoverable sharing links as access for everyone they're scoped to (default: they add no readers) |
| `--space-principal SPACE_PRINCIPAL` |  | confluence: principal for pages without restrictions |
| `--group-ids` |  | gdrive: write each group by Google's group ID, read from the Admin SDK Directory API (needs the admin.directory.group.readonly scope), for a directory provisioned with Google's IDs as externalId (default: by the group's email, resolved through the directory) |
| `--source-labels FILE` |  | gdrive/sharepoint: the label map, a JSON file mapping the source's sensitivity labels to ReceiptDB labels; a label it doesn't name makes the document readable by nobody (default: RECEIPTDB_SOURCE_LABELS; without one no labels are read) |
| `--embed-model EMBED_MODEL` | `BAAI/bge-small-en-v1.5` | sentence-transformers model name |
| `--trust TRUST` | `medium` | the trust label for synced sources (default medium: anyone with edit rights at the source can change them; verified only for content you vouch for): one of `untrusted`, `low`, `medium`, `verified` |
| `--retract-limit SHARE` | `0.25` | retract nothing when more than this share of the connector's documents is gone from the listing (default 0.25; 1 allows any): a listing cut short mustn't retract what still exists |
| `--interval SECONDS` | `3600.0` | how often this connector is scheduled to sync (default 3600), recorded for /v1/status and the alert on a connector that hasn't synced in N intervals |
| `--license LICENSE_LABEL` | `internal` | the license label for synced sources |
| `--name NAME` |  | the connector's name, which keys its sync state, lock and status (default: gdrive, slack, fs:&lt;directory>, sharepoint:&lt;drive>, confluence:&lt;space>, s3:&lt;bucket>[/&lt;prefix>], gcs:…, azure-blob:…); give each scheduled sync of one connector type with its own target its own name |
| `--recheck RECHECK` |  | the live recheck at the source (sharepoint, gdrive, confluence, filesystem): the API server re-reads a document's permissions before returning a record from it, always, or only while this connector's syncs are behind (--recheck-bound); kept until a run passes it again (default: unchanged, off for a new connector): one of `off`, `always`, `behind` |
| `--recheck-bound SECONDS` |  | with --recheck behind: recheck once the last successful sync is older than this (default: three of its intervals, as the overdue alert counts), or, with --engine-readers, once the authorization engine's watcher is (default: three of its --poll); kept until a run passes it again |
| `--engine-readers TEMPLATE` |  | each document's readers from the authorization engine too (RECEIPTDB_AUTHZ_ENGINE): the document as an engine object, '&lt;object type>:{remote_id}' ({uri} for OpenFGA only); a reader must satisfy both the source and the engine. Every run of a connector that has it must pass it; 'off' lifts the engine's readers once |
| `--engine-permission NAME` | `view` | with --engine-readers: the permission (SpiceDB) or relation (OpenFGA) a reader holds on the document (default view) |
| `--engine-readers-only` |  | with --engine-readers: the engine's readers in place of the source's, for a source whose own permissions mean nothing (the label map's still apply) |
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee connectors`

The connectors' rows the live recheck at the source reads: list them, or forget a decommissioned connector: with --retract, its documents are retracted and every row it kept deleted (stop its watcher or job first) [beta].

    receipt-ee connectors [-h] [--retract] [--tenant TENANT] [--json] {list,forget} [name]

| Argument | Default | Meaning |
|---|---|---|
| `action` |  | what to do: one of `list`, `forget` |
| `name` |  | the connector's name (forget) |
| `--retract` |  | forget: retract the connector's live documents (each flags the answers built on them; one another connector carries is left); without it, a connector with such documents isn't forgotten and their count is shown |
| `--tenant TENANT` |  | a tenant's connectors (default: the schema given by --schema) |
| `--json` |  | the result as JSON, for scripts |

## Search and answer

### `receipt search`

Search, showing each passage's receipt.

    receipt search [-h] [-k K] [--embed-model EMBED_MODEL] [--as PRINCIPAL [PRINCIPAL ...]] [--commercial] [--min-trust {untrusted,low,medium,verified}] [--destination DESTINATION] [--as-of AS_OF] [--mode {hybrid,vector,keyword}] [--json] [--tenant NAME] query

| Argument | Default | Meaning |
|---|---|---|
| `query` |  | the question or search terms |
| `-k K` | `5` | how many passages to retrieve |
| `--embed-model EMBED_MODEL` |  | sentence-transformers model (default: $RECEIPTDB_EMBED_MODEL or BAAI/bge-small-en-v1.5; needs receiptdb[live]); 'hash' for an offline, low-quality embedder |
| `--as PRINCIPAL` |  | search as these principals, e.g. user:dana@acme.com group:legal (default: anonymous, which sees only content readable by everyone) |
| `--commercial` |  | exclude content whose license forbids commercial use |
| `--min-trust MIN_TRUST` | `untrusted` | one of `untrusted`, `low`, `medium`, `verified` |
| `--destination DESTINATION` |  | where results go, e.g. 'anthropic:eu' or 'local': only content whose egress labels allow it is returned (default for ask: anthropic) |
| `--as-of AS_OF` |  | replay: search the content as it was at this ISO 8601 time (status then, nothing added since); for ask, the answer is shown but not recorded |
| `--mode MODE` | `hybrid` | hybrid (default): meaning and exact terms together: one of `hybrid`, `vector`, `keyword` |
| `--json` |  | the passages (search) or the answer, its sources and its receipt (ask) as JSON, for scripts |
| `--tenant NAME` |  | a tenant of this deployment (Enterprise): the same as --schema with the tenant's schema, which `receipt-ee tenant list` shows |

### `receipt ask`

Answer a question with a model and record its receipt (Anthropic by default; --model or RECEIPTDB_MODEL for others) [beta].

    receipt ask [-h] [-k K] [--embed-model EMBED_MODEL] [--as PRINCIPAL [PRINCIPAL ...]] [--commercial] [--min-trust {untrusted,low,medium,verified}] [--destination DESTINATION] [--as-of AS_OF] [--mode {hybrid,vector,keyword}] [--json] [--tenant NAME] [--model MODEL] [--grounding {lexical,model,claude,off}] [--asked-by ASKED_BY] query

| Argument | Default | Meaning |
|---|---|---|
| `query` |  | the question or search terms |
| `-k K` | `5` | how many passages to retrieve |
| `--embed-model EMBED_MODEL` |  | sentence-transformers model (default: $RECEIPTDB_EMBED_MODEL or BAAI/bge-small-en-v1.5; needs receiptdb[live]); 'hash' for an offline, low-quality embedder |
| `--as PRINCIPAL` |  | search as these principals, e.g. user:dana@acme.com group:legal (default: anonymous, which sees only content readable by everyone) |
| `--commercial` |  | exclude content whose license forbids commercial use |
| `--min-trust MIN_TRUST` | `untrusted` | one of `untrusted`, `low`, `medium`, `verified` |
| `--destination DESTINATION` |  | where results go, e.g. 'anthropic:eu' or 'local': only content whose egress labels allow it is returned (default for ask: anthropic) |
| `--as-of AS_OF` |  | replay: search the content as it was at this ISO 8601 time (status then, nothing added since); for ask, the answer is shown but not recorded |
| `--mode MODE` | `hybrid` | hybrid (default): meaning and exact terms together: one of `hybrid`, `vector`, `keyword` |
| `--json` |  | the passages (search) or the answer, its sources and its receipt (ask) as JSON, for scripts |
| `--tenant NAME` |  | a tenant of this deployment (Enterprise): the same as --schema with the tenant's schema, which `receipt-ee tenant list` shows |
| `--model MODEL` |  | the model, as provider:model: anthropic:claude-opus-5-5 (default; needs ANTHROPIC_API_KEY), openai:&lt;model> (any OpenAI-compatible endpoint, with RECEIPTDB_MODEL_BASE_URL), ollama:&lt;model>, bedrock:&lt;model id>; default $RECEIPTDB_MODEL |
| `--grounding GROUNDING` | `lexical` | check the answer against its sources: lexical (default, offline), model (ask the same model), or off: one of `lexical`, `model`, `claude`, `off` |
| `--asked-by ASKED_BY` | `cli` | recorded as the asker (default: $USER) |

### `receipt explain`

Show the derivation tree of a record.

    receipt explain [-h] [--json] id

| Argument | Default | Meaning |
|---|---|---|
| `id` |  | record id or unique prefix |
| `--json` |  | the tree as text inside a JSON object |

### `receipt follow-up`

Answers no longer valid, with who asked them and what changed [beta].

    receipt follow-up [-h] [--since SINCE] [--json] [--include-resolved] [--reanswer] [--model MODEL]

| Argument | Default | Meaning |
|---|---|---|
| `--since SINCE` |  | only answers whose status changed since this ISO 8601 time |
| `--json` |  | the answers as a JSON array (with --reanswer, the report) |
| `--include-resolved` |  | also list answers already re-answered, with the answer that replaced them |
| `--reanswer` |  | ask each question again with the model, from the current sources, and show only what changed |
| `--model MODEL` |  | the model, as provider:model: anthropic:claude-opus-5-5 (default; needs ANTHROPIC_API_KEY), openai:&lt;model> (any OpenAI-compatible endpoint, with RECEIPTDB_MODEL_BASE_URL), ollama:&lt;model>, bedrock:&lt;model id>; default $RECEIPTDB_MODEL |

### `receipt approve`

Approve an answer; the cache can serve only approved answers [beta].

    receipt approve [-h] [--by BY] [--note NOTE] [--revoke REASON] [--json] id

| Argument | Default | Meaning |
|---|---|---|
| `id` |  | answer id or unique prefix |
| `--by BY` |  | the reviewer (default: $USER) |
| `--note NOTE` |  | why, or where the answer is used (kept with the approval) |
| `--revoke REASON` |  | revoke the approval instead |
| `--json` |  | the result as JSON, for scripts |

### `receipt approvals`

Approved answers, or those whose approval lapsed [beta].

    receipt approvals [-h] [--lapsed] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--lapsed` |  | approvals a source change or expiry ended, for re-review |
| `--json` |  | the approvals as a JSON array |

### `receipt answers`

Answer receipts: maintenance [beta].

    receipt answers [-h] {claim-askers} ...

### `receipt answers claim-askers`

Make each earlier answer's asker one of its data subjects, so erasing them erases their questions and answers (needed once, for answers recorded before askers were made subjects).

    receipt answers claim-askers [-h] [--dry-run] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--dry-run` |  | count the answers it would change |
| `--json` |  | the result as JSON, for scripts |

## The embedding model and the search index

### `receipt embed-model`

The embedding model the ledger searches with: show it, or name it before anything is written (otherwise the first model any writer sends becomes it).

    receipt embed-model [-h] {show,set} ...

### `receipt embed-model show`

The active model, or none yet.

    receipt embed-model show [-h] [--json] [--tenant NAME]

| Argument | Default | Meaning |
|---|---|---|
| `--json` |  | the result as JSON, for scripts |
| `--tenant NAME` |  | a tenant of this deployment (Enterprise): the same as --schema with the tenant's schema, which `receipt-ee tenant list` shows |

### `receipt embed-model set`

Name the active model; another name is taken while nothing is embedded under it, and after that is a backfill and a cutover.

    receipt embed-model set [-h] [--json] [--tenant NAME] name

| Argument | Default | Meaning |
|---|---|---|
| `name` |  | as RECEIPTDB_EMBED_MODEL names one: BAAI/bge-small-en-v1.5, openai:text-embedding-3-small, ollama:nomic-embed-text, hash |
| `--json` |  | the result as JSON, for scripts |
| `--tenant NAME` |  | a tenant of this deployment (Enterprise): the same as --schema with the tenant's schema, which `receipt-ee tenant list` shows |

### `receipt index`

The search index (HNSW) of the active embedding model: part of setup, since without it search is exact and slows down as the corpus grows.

    receipt index [-h] {build,status,prune,checkpoints} ...

### `receipt index build`

Build it if it's missing; writes and searches keep working meanwhile. Waits for a build already running elsewhere. Safe to re-run.

    receipt index build [-h] [--model MODEL] [--dim DIM] [--m M] [--ef-construction EF_CONSTRUCTION] [--ef-search EF_SEARCH] [--maintenance-work-mem SIZE] [--parallel-workers PARALLEL_WORKERS] [--rebuild] [--dry-run] [--probe] [--json] [--all-tenants]

| Argument | Default | Meaning |
|---|---|---|
| `--model MODEL` |  | an embedding model (default: the active one) |
| `--dim DIM` |  | vector dimension: the model's (the default); another is refused |
| `--m M` |  | HNSW m (default: from the corpus size) |
| `--ef-construction EF_CONSTRUCTION` |  | HNSW ef_construction (default: from the corpus size) |
| `--ef-search EF_SEARCH` |  | search breadth stored for the model (default: from the corpus size) |
| `--maintenance-work-mem SIZE` |  | Postgres maintenance_work_mem for the build, e.g. 2GB: large builds are much faster when the whole graph fits in memory |
| `--parallel-workers PARALLEL_WORKERS` |  | Postgres max_parallel_maintenance_workers for the build |
| `--rebuild` |  | replace a ready index with a new build (built beside it, so search keeps its index meanwhile); `receipt index prune` does this by itself when it's worth it |
| `--dry-run` |  | build nothing: print the plan (vectors, m and ef_construction, the memory the graph needs and the memory it would get, and where from, the share built in memory, the /dev/shm a parallel build takes), from arithmetic and pg_settings only |
| `--probe` |  | with --dry-run: also ask the server for that memory with a ten-row parallel build, rolled back, and say whether it was granted. It really takes the memory for a moment: past the database's memory limit (a container's) that can end the database, so ask only knowing that |
| `--json` |  | one JSON object per schema, for scripts |
| `--all-tenants` |  | this schema and every ReceiptDB Enterprise tenant's (the Helm job uses this) |

### `receipt index status`

Whether the index exists, is being built (or rebuilt: ready, with a build running), or is missing and needed; for a ready one, the search breadth in effect and whether the corpus has outgrown its graph (outgrown: rebuild with `receipt index build --rebuild`).

    receipt index status [-h] [--model MODEL] [--json] [--all-tenants]

| Argument | Default | Meaning |
|---|---|---|
| `--model MODEL` |  | an embedding model (default: the active one) |
| `--json` |  | the state as JSON, with the vector counts: retired (out of the index) and to_retire (what prune would take out); building (a build holds the lock, ready or not); a ready index's parameters, ef_search, ef_source and outgrown |
| `--all-tenants` |  | this schema and every ReceiptDB Enterprise tenant's (the Helm job uses this) |

### `receipt index prune`

Once retracted and superseded embeddings are a share of the index's entries (RECEIPTDB_INDEX_PRUNE_SHARE), take their vectors out and rebuild it beside the old one; first, take retracted, superseded, stale and held passages out of the full-text index search reads (and such vectors, for a model with no index), as the server does in the background. The vectors and passages stay stored, for point-in-time replay and restores. Safe to run any time, e.g. daily.

    receipt index prune [-h] [--model MODEL] [--min-share MIN_SHARE] [--full] [--json] [--all-tenants]

| Argument | Default | Meaning |
|---|---|---|
| `--model MODEL` |  | an embedding model (default: every model) |
| `--min-share MIN_SHARE` |  | the share that triggers it (default: $RECEIPTDB_INDEX_PRUNE_SHARE or 0.1); 0 prunes whenever there's anything to prune |
| `--full` |  | check every live passage for one to take out of the full-text index, not only the status changes since the last run |
| `--json` |  | one JSON object per schema, for scripts |
| `--all-tenants` |  | this schema and every ReceiptDB Enterprise tenant's (the Helm job uses this) |

### `receipt index checkpoints`

Write the replay checkpoints (the exact passage count at each settled hour) that point-in-time keyword and hybrid search read, up to now: what the server does in the background, for a ledger no server runs against. Safe to run any time.

    receipt index checkpoints [-h] [--wait SECONDS] [--json] [--all-tenants]

| Argument | Default | Meaning |
|---|---|---|
| `--wait SECONDS` | `60.0` | how long to wait for the transactions open now to end, so that now is settled (default 60) |
| `--json` |  | one JSON object per schema, for scripts |
| `--all-tenants` |  | this schema and every ReceiptDB Enterprise tenant's (the Helm job uses this) |

## Withdraw, release and relabel

### `receipt impact`

Dry-run a retraction.

    receipt impact [-h] [--reason REASON] [--no-wait] [--json] uri

| Argument | Default | Meaning |
|---|---|---|
| `uri` |  | the source's URI |
| `--reason REASON` | `retracted via CLI` | the reason the retraction would carry; a dry run records nothing |
| `--no-wait` |  | exit 75 at once, nothing changed, when a cascade of more than 20,000 records finds every RECEIPTDB_CASCADE_SLOTS slot taken, instead of waiting for one |
| `--json` |  | the result as JSON, for scripts |

### `receipt retract`

Retract a source and its descendants.

    receipt retract [-h] [--reason REASON] [--no-wait] [--json] uri

| Argument | Default | Meaning |
|---|---|---|
| `uri` |  | the source's URI |
| `--reason REASON` | `retracted via CLI` | recorded with the retraction and its event for good: name no one |
| `--no-wait` |  | exit 75 at once, nothing changed, when a cascade of more than 20,000 records finds every RECEIPTDB_CASCADE_SLOTS slot taken, instead of waiting for one |
| `--json` |  | the result as JSON, for scripts |

### `receipt release`

Release quarantined sources after review, and what derives from them once none of their inputs is held: one URI, every URI under a prefix, one record, or those the ingestion scanners held with an outcome; a framework document a scanner held is released by its source's URI or its record ID.

    receipt release [-h] [--id ID] [--prefix URI] [--outcome {error,flagged}] [--note NOTE] [--json] [uri]

| Argument | Default | Meaning |
|---|---|---|
| `uri` |  | the source's URI |
| `--id ID` |  | one held record by its ID: a framework document among several at a URI (the adapter's warning names it) |
| `--prefix URI` |  | every held source whose URI starts with this (an import's qdrant://host/collection/, a folder's file:///docs/) |
| `--outcome OUTCOME` |  | only what a scanner held with this outcome: error (one couldn't screen it: a defence's leaves it unscreened, where a re-run of the import screens it; the detector's leaves it screened by the defences, unanalysed) or flagged; with no URI or prefix, anywhere. A source quarantined by hand has no outcome: one of `error`, `flagged` |
| `--note NOTE` | `reviewed via CLI` | recorded with the release and its event for good: name no one |
| `--json` |  | the result as JSON, for scripts |

### `receipt relabel`

Change the labels of the sources at a URI, or of every source under a prefix in one cascade, and of everything derived from them; an approval lapses where an answer's labels become stricter, not where they only loosen.

    receipt relabel [-h] [--prefix URI] --labels JSON --reason REASON [--no-wait] [--json] [uri]

| Argument | Default | Meaning |
|---|---|---|
| `uri` |  | the source's URI |
| `--prefix URI` |  | every source whose URI starts with this (an import's qdrant://host/collection/, a folder's file:///docs/) |
| `--labels JSON` |  | the labels to set, merged into each source's own, e.g. '{"unknown_provenance": false}' once an import's origin is confirmed, or '{"readers": ["group:legal"]}' (required) |
| `--reason REASON` |  | recorded with the relabel and its event for good: name no one (required) |
| `--no-wait` |  | exit 75 at once, nothing changed, when a cascade of more than 20,000 records finds every RECEIPTDB_CASCADE_SLOTS slot taken, instead of waiting for one |
| `--json` |  | the result as JSON, for scripts |

## Erasure, holds and personal data

### `receipt erase`

Erase a source or a data subject from everything derived from it (GDPR Art. 17).

    receipt erase [-h] (--subject SUBJECT | --uri URI | --replay CERTIFICATE [CERTIFICATE ...]) [--reason REASON] [--force] [--this-ledger] [--show-identifiers] [--dry-run] [--compact] [--promote-candidates] [--by BY] [--certificate CERTIFICATE] [--subject-certificate SUBJECT_CERTIFICATE] [--no-wait] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--subject SUBJECT` |  | a data subject given at ingest, e.g. person:jane.doe@example.com |
| `--uri URI` |  | a source URI |
| `--replay CERTIFICATE` |  | after a restore: erase again what each saved erasure certificate (either form) erased, matching its keyed hashes to this ledger's subjects and URIs, as the erasure ran then; with --dry-run, what each maps to and what it would erase or refuse |
| `--reason REASON` |  | the legal basis or ticket, kept in the certificate and the event for good: name no one (required; with --replay, optional: it replaces each certificate's own) |
| `--force` |  | with --replay of one certificate: erase records it lists as kept by a legal hold or a retention requirement though nothing keeps them here now (place the holds again first instead); the erasure's reason records it |
| `--this-ledger` |  | with --replay of one certificate: replay it though it names another ledger's ID (this one's ID didn't come back with the restore, or `receipt ledger new-id` changed it since) or, for a certificate that names none, though only its sources are found here (a record's ID is its content, so the same document in another tenant has it); the erasure's reason records it |
| `--show-identifiers` |  | with --replay: name the subjects and URIs each certificate maps to, in plaintext (by default only their count and the certificate's hash: the report may go to logs) |
| `--dry-run` |  | show what would be erased; change nothing |
| `--compact` |  | then rewrite the records, vectors and vector_store tables (VACUUM FULL: an exclusive lock for the rewrite) |
| `--promote-candidates` |  | with --subject: first promote the subject's proposed candidates (personal data a detector found; `receipt pii candidates --subject`), in the erasure's transaction, so it reaches those records too |
| `--by BY` |  | with --promote-candidates (or --replay of an erasure that promoted them): who decided the promotion (default: $USER) |
| `--certificate CERTIFICATE` |  | write the erasure certificate (JSON) to this file (default: erasure-&lt;its ID>.json in RECEIPTDB_CERTIFICATE_DIR, the current directory unless set; `off` there writes none); printed instead when the file can't be written |
| `--subject-certificate SUBJECT_CERTIFICATE` |  | write the data subject's form of the certificate (JSON) to this file: it names no one else |
| `--no-wait` |  | exit 75 at once, nothing changed, when a cascade of more than 20,000 records finds every RECEIPTDB_CASCADE_SLOTS slot taken, instead of waiting for one |
| `--json` |  | print the erasure certificate as JSON |

### `receipt verify-erasure`

Check an erasure certificate against the database: every record it lists is a tombstone, and the erased identifiers are left nowhere; a certificate of another ledger (its ID, or its schema) is a problem.

    receipt verify-erasure [-h] [--subject SUBJECT] [--uri URI] [--this-ledger] [--json] certificate

| Argument | Default | Meaning |
|---|---|---|
| `certificate` |  | the certificate (JSON), as `receipt erase --certificate` wrote it or the API returned it |
| `--subject SUBJECT` |  | the erased data subject, in plaintext (repeatable); without it, the subjects this ledger holds whose keyed hash the certificate carries |
| `--uri URI` |  | an erased URI, in plaintext (repeatable; an erasure by URI names it in the certificate already) |
| `--this-ledger` |  | check it here though it names another ledger's ID: this ledger's ID didn't come back with a restore and the certificate was replayed with --this-ledger, or `receipt ledger new-id` changed it since (noted, not a problem) |
| `--json` |  | print the result as JSON |

### `receipt hold`

Legal holds: keep content through erasure and retention.

    receipt hold [-h] {place,release,list} ...

### `receipt hold place`

Hold a source URI or a data subject, and everything derived from it.

    receipt hold place [-h] --matter MATTER (--uri URI | --subject SUBJECT) --reason REASON [--placed-by PLACED_BY] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--matter MATTER` |  | the case or inquiry, e.g. 'Doe v. Acme' (required) |
| `--uri URI` |  | a source URI (every version is held) |
| `--subject SUBJECT` |  | a data subject, e.g. person:jane.doe@example.com |
| `--reason REASON` |  | why the hold is placed (kept with it and in the log for good: name no one) (required) |
| `--placed-by PLACED_BY` |  | who placed it (default: $USER) |
| `--json` |  | the result as JSON, for scripts |

### `receipt hold release`

Release a hold, completing the erasures it held back.

    receipt hold release [-h] --reason REASON [--released-by RELEASED_BY] [--json] id

| Argument | Default | Meaning |
|---|---|---|
| `id` |  | the hold's ID (`receipt hold list`) |
| `--reason REASON` |  | why it is released (kept with the hold and in the log for good: name no one) (required) |
| `--released-by RELEASED_BY` |  | who released it (default: $USER) |
| `--json` |  | the result as JSON, for scripts |

### `receipt hold list`

Active holds and how many records each covers.

    receipt hold list [-h] [--matter MATTER] [--all] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--matter MATTER` |  | only holds for this matter |
| `--all` |  | include released holds |
| `--json` |  | the holds as a JSON array |

### `receipt retention`

Erase content of old records, keeping tombstones; first completes the erasures holds and retention requirements deferred, where nothing keeps them now [beta].

    receipt retention [-h] [--kind KIND] [--older-than-days OLDER_THAN_DAYS] [--complete-only] [--dry-run] [--json] [--all-tenants] {require,list,retire} ...

| Argument | Default | Meaning |
|---|---|---|
| `--kind KIND` | `answer` | the record kind to erase content of |
| `--older-than-days OLDER_THAN_DAYS` |  | erase records of --kind older than this (needed unless --complete-only or a subcommand) |
| `--complete-only` |  | only complete deferred erasures |
| `--dry-run` |  | show what would be erased; change nothing |
| `--json` |  | the result as JSON: `dry_run`; `completed`, the certificates of the deferred erasures completed; `failed`, those that stay deferred (`reason`, `scope`, `records`, `error`; exit status 1); and without --complete-only `erased`, the age limit's certificate |
| `--all-tenants` |  | this schema and every ReceiptDB Enterprise tenant's (the Helm retention CronJob uses this); `require` skips a schema that already holds the requirement |

### `receipt retention require`

Keep records of a kind at least this long, deferring erasure.

    receipt retention require [-h] --kind {source,part,chunk,memory,summary,answer,embedding} --keep-days KEEP_DAYS --authority AUTHORITY --reason REASON [--created-by CREATED_BY] [--all-tenants] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--kind REQ_KIND` |  | the record kind kept: one of `source`, `part`, `chunk`, `memory`, `summary`, `answer`, `embedding` (required) |
| `--keep-days KEEP_DAYS` |  | days from each record's creation (required) |
| `--authority AUTHORITY` |  | the obligation, e.g. 'FINRA 4511, SEC 17a-4(b)(4)' (required) |
| `--reason REASON` |  | kept with the requirement and in the log for good: name no one (required) |
| `--created-by CREATED_BY` |  | who placed it (default: $USER) |
| `--all-tenants` |  | in this schema and every ReceiptDB Enterprise tenant's, where not already placed |
| `--json` |  | the result as JSON, for scripts |

### `receipt retention list`

Retention requirements and how many records each keeps now.

    receipt retention list [-h] [--all] [--all-tenants] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--all` |  | include retired requirements |
| `--all-tenants` |  | this schema and every ReceiptDB Enterprise tenant's |
| `--json` |  | the requirements as a JSON array |

### `receipt retention retire`

Retire a requirement; the next run erases what it kept, unless something else keeps it.

    receipt retention retire [-h] [--json] --reason REASON [--retired-by RETIRED_BY] id

| Argument | Default | Meaning |
|---|---|---|
| `id` |  | the requirement's ID (`receipt retention list`) |
| `--json` |  | the result as JSON, for scripts |
| `--reason REASON` |  | kept with the requirement and in the log for good: name no one (required) |
| `--retired-by RETIRED_BY` |  | who retired it (default: $USER) |

### `receipt dsr`

DSR platform requests (OneTrust, Transcend, POST /v1/dsr/erasure).

    receipt dsr [-h] {pending} ...

### `receipt dsr pending`

Requests whose erasure a legal hold or a retention requirement deferred: the platform isn't told they are done until nothing is held.

    receipt dsr pending [-h] [--all] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--all` |  | include the requests completed since |
| `--json` |  | the requests as a JSON array |

### `receipt pii`

Personal data a detector found (RECEIPTDB_SCAN=pii): the data subjects it proposed, promoting or dismissing them, and analysing stored sources [beta].

    receipt pii [-h] {candidates,promote,dismiss,scan} ...

### `receipt pii candidates`

The data subjects detectors proposed, by subject, with the records that carry each (in plaintext: for the operator).

    receipt pii candidates [-h] [--subject SUBJECT] [--prefix URI] [--id ID] [--status {proposed,promoted,dismissed,all}] [--limit LIMIT] [--records RECORDS] [--since SINCE] [--json] [--tenant NAME]

| Argument | Default | Meaning |
|---|---|---|
| `--subject SUBJECT` |  | one subject, e.g. person:jane@example.com |
| `--prefix URI` |  | only records whose URI (a framework document's: its source's) starts with this |
| `--id ID` |  | only this record's (a framework document, as its adapter's warning names it) |
| `--status STATUS` | `proposed` | one of `proposed`, `promoted`, `dismissed`, `all` |
| `--limit LIMIT` | `500` | subjects listed at most |
| `--records RECORDS` | `100` | records listed per subject at most (the count is whole) |
| `--since SINCE` |  | only what the detector found since then (ISO 8601) |
| `--json` |  | the result as JSON, for scripts |
| `--tenant NAME` |  | a tenant of this deployment (Enterprise): the same as --schema with the tenant's schema, which `receipt-ee tenant list` shows |

### `receipt pii promote`

Make a proposed candidate a data subject of the records that carry it: an erasure by it then reaches them and everything derived from them.

    receipt pii promote [-h] [--uri URI | --prefix URI | --id ID] --reason REASON [--by BY] [--json] [--tenant NAME] subject

| Argument | Default | Meaning |
|---|---|---|
| `subject` |  | the candidate, e.g. person:jane@example.com |
| `--uri URI` |  | only the records at this URI (a framework document's: its source's) |
| `--prefix URI` |  | only records whose URI starts with this |
| `--id ID` |  | only this record (a framework document, as `pii candidates` lists it) |
| `--reason REASON` |  | why (kept with the candidate and in the log for good: name no one) (required) |
| `--by BY` |  | who decided (default: $USER) |
| `--json` |  | the result as JSON, for scripts |
| `--tenant NAME` |  | a tenant of this deployment (Enterprise): the same as --schema with the tenant's schema, which `receipt-ee tenant list` shows |

### `receipt pii dismiss`

Clear what a detector raised on the sources at a URI, on one record, under a prefix, or a subject everywhere: its pii label, or a subject (audited; the caller's own labels are never touched; a batch of records a transaction).

    receipt pii dismiss [-h] [--id ID] [--prefix URI] [--everywhere] (--subject SUBJECT | --label {pii}) --reason REASON [--by BY] [--json] [--tenant NAME] [uri]

| Argument | Default | Meaning |
|---|---|---|
| `uri` |  | the source's URI |
| `--id ID` |  | instead of a URI, this record (a framework document, as `pii candidates` lists it) |
| `--prefix URI` |  | instead of a URI, every record whose URI (a framework document's: its source's) starts with this |
| `--everywhere` |  | instead of a URI, every record where --subject is a candidate or a detected subject (for good on each) |
| `--subject SUBJECT` |  | a subject the detector proposed or that was promoted |
| `--label LABEL` |  | the pii label the detector raised: one of `pii` |
| `--reason REASON` |  | why (kept on the record and in the log for good: name no one) (required) |
| `--by BY` |  | who decided (default: $USER) |
| `--json` |  | the result as JSON, for scripts |
| `--tenant NAME` |  | a tenant of this deployment (Enterprise): the same as --schema with the tenant's schema, which `receipt-ee tenant list` shows |

### `receipt pii scan`

Run the detector over stored active sources it hasn't analysed, and the framework documents written under references (their chunks): how a deployment that turns it on reaches what it holds (approvals of answers built on one it raises on lapse).

    receipt pii scan [-h] [--prefix URI] [--since SINCE] [--limit LIMIT] [--batch BATCH] [--dry-run] [--rescan] [--all-tenants] [--json] [--tenant NAME]

| Argument | Default | Meaning |
|---|---|---|
| `--prefix URI` |  | only sources whose URI starts with this |
| `--since SINCE` |  | only sources written since then (ISO 8601) |
| `--limit LIMIT` |  | at most this many sources |
| `--batch BATCH` | `100` | sources read at a time (default 100) |
| `--dry-run` |  | analyse and count; change nothing |
| `--rescan` |  | analyse again the records the detector raised on, under the lists and thresholds in force now: what it no longer finds (an allow-list entry added since) is cleared, its labels and its candidates; a person's promotion or dismissal stands |
| `--all-tenants` |  | this schema and every ReceiptDB Enterprise tenant's (the Helm pii-scan Job uses this) |
| `--json` |  | the result as JSON, for scripts |
| `--tenant NAME` |  | a tenant of this deployment (Enterprise): the same as --schema with the tenant's schema, which `receipt-ee tenant list` shows |

### `receipt hashes`

The keyed hashes erasure keeps (RECEIPTDB_SUBJECT_SECRET): whether every stored hash is under the current secret, and bring them there [beta].

    receipt hashes [-h] {status,upgrade} ...

### `receipt hashes status`

The secret's layers, and how many stored hashes are behind it.

    receipt hashes status [-h] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--json` |  | the result as JSON, for scripts |

### `receipt hashes upgrade`

Bring every stored hash to the current secret (a start does this too).

    receipt hashes upgrade [-h] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--json` |  | the result as JSON, for scripts |

### `receipt ledger`

This ledger's identity: the schema and the ID its erasure certificates name [beta].

    receipt ledger [-h] {id,new-id} ...

### `receipt ledger id`

The schema and the ledger's ID.

    receipt ledger id [-h] [--tenant NAME] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--tenant NAME` |  | a tenant of this deployment (Enterprise): the same as --schema with the tenant's schema, which `receipt-ee tenant list` shows |
| `--json` |  | the result as JSON, for scripts |

### `receipt ledger new-id`

Give this ledger a new ID, for a copy that lives on as a ledger of its own (a staging database loaded from production's dump, a tenant's schema dumped into a new one), before it erases anything: a copy carries the original's ID, so each one's erasure certificates replay in the other. The certificates it issued before then name the old ID (replay and verify those with --this-ledger). Logged as a `ledger_id` event. The deployment's own schema only when --schema or --tenant names it.

    receipt ledger new-id [-h] [--yes] [--reason REASON] [--tenant NAME] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--yes` |  | don't ask for confirmation (needed when not at a terminal) |
| `--reason REASON` |  | why, kept in the event (name no one) |
| `--tenant NAME` |  | a tenant of this deployment (Enterprise): the same as --schema with the tenant's schema, which `receipt-ee tenant list` shows |
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee master-key`

The master key held by HashiCorp Vault's Transit engine; neither command touches the database [beta].

    receipt-ee master-key [-h] {rewrap,wrap-for-vault} ...

### `receipt-ee master-key rewrap`

Print RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT rewrapped under the Transit key's latest version (after `vault write -f transit/keys/<key>/rotate`); the master key is unchanged.

    receipt-ee master-key rewrap [-h] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee master-key wrap-for-vault`

Print the configured master key encrypted by the Transit key RECEIPTDB_MASTER_KEY_VAULT_KEY names, to move a deployment onto Vault; never the key itself.

    receipt-ee master-key wrap-for-vault [-h] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee keys`

Subject keys in a separate key store (crypto-shredding, RECEIPTDB_KEYSTORE_DSN) [beta].

    receipt-ee keys [-h] {accept-loss} ...

### `receipt-ee keys accept-loss`

When the key store is behind this ledger (writes refused with KeyStoreBehind) and no backup of it holds the missing subject keys: list them, and with --yes record them lost, so writes go ahead again; content sealed under them can't be opened, for good. Restore the key store instead if any backup can (docs/ops/backup-restore.md).

    receipt-ee keys accept-loss [-h] [--yes] [--expect N] [--empty-key-store] [--reason REASON] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--yes` |  | record the listed keys lost (without it, nothing changes) |
| `--expect N` |  | with --yes: how many keys the listing showed; refused unless that many are missing now |
| `--empty-key-store` |  | with --yes: go ahead although the key store holds no keys at all (by default refused: most likely the wrong one, or one still restoring) |
| `--reason REASON` |  | why, kept in the event log (name no one) |
| `--json` |  | the result as JSON, for scripts |

## Audit, events and evidence

### `receipt audit`

Export answer receipts as JSON Lines.

    receipt audit [-h] [--since SINCE] [--until UNTIL] [--asked-by ASKED_BY] [--source SOURCE] [--out OUT]

| Argument | Default | Meaning |
|---|---|---|
| `--since SINCE` |  | ISO 8601 start (inclusive) |
| `--until UNTIL` |  | ISO 8601 end (exclusive) |
| `--asked-by ASKED_BY` |  | only answers this user asked |
| `--source SOURCE` |  | only answers whose lineage includes this source URI |
| `--out OUT` |  | output file (default: stdout) |

An erased answer is listed too, as a tombstone: its ID, times, status (`erased`) and lineage IDs, its content (`question`, `answer`, `asked_by`) null; its erasure certificate is its record.

### `receipt verify-receipt`

Check a saved answer receipt against the database: its text hashes to its answer ID, and the ledger holds that answer and its lineage unchanged [beta].

    receipt verify-receipt [-h] [--json] receipt

| Argument | Default | Meaning |
|---|---|---|
| `receipt` |  | the receipt (JSON): one answer as `receipt audit` exports it (a line of its output) or `GET /v1/audit/answers` lists it |
| `--json` |  | print the result as JSON |

An erased record's note names its erasure (reason `erased`), or the check fails when the log has no erasure for it (`erased_unlogged`) or the records erased at its time aren't the ones its erase event names by digest (`erased_mismatch`). An answer ID the ledger doesn't hold fails, with a note that says so (`not_in_ledger`); an erased answer's own receipt has nothing to hash, so its first check is unverified (`tombstone`), not failed. The check is as strong as the erase event it reads, which the Enterprise audit chain fixes once chained, and as the archive's watermark it trusts for an erasure archived out of the log. A source re-hashes from its text and the version tag it was written with; one with no tag stored (written before the ledger kept tags, or by an older release during an upgrade) that doesn't re-hash without one is matched by its content hash instead: a keyed hash passes (`tag_keyed`); an unkeyed one leaves the check unverified (`tag_unkeyed`, exit 3), since whoever can write the database can remake it, and so does one keyed under a secret this process doesn't have (`tag_unchecked`). A source the ledger names at another URI than the receipt does fails the check (`uri_moved`), whichever way its ID matched: the receipt, held outside the database, is what binds the URI where the check falls back to the content hash. The answer ID hashes the asker, question, answer and time as one line, so each is also compared with the field the ledger stored: a receipt that divides the same text between its fields at other places fails (`field_moved`), and one of an answer erased since, which keeps no field, or whose question and answer are sealed and can't be opened here, is unverified when its text could be divided between them at more than one place (`field_unchecked`).

### `receipt events`

The change feed: retractions, supersessions, erasures, quarantine and the like, and its forks (feed_fork).

    receipt events [-h] [--after AFTER] [--all] [--follow]

| Argument | Default | Meaning |
|---|---|---|
| `--after AFTER` |  | only events with a greater ID |
| `--all` |  | every operation, writes included |
| `--follow` |  | keep watching for new events |

### `receipt feed`

The change feed's history: fork it by hand after a logical restore [beta].

    receipt feed [-h] {fork} ...

### `receipt feed fork`

Fork the change feed now: event IDs continue past the old history's, to at least the database clock in microseconds, and a cursor naming an event the restore lost resumes from the last shared one (after a pg_dump that carried unlogged tables, loaded into the running server it was taken from; a crash, failover, physical restore or PostgreSQL start forks by itself).

    receipt feed fork [-h] [--tenant NAME] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--tenant NAME` |  | a tenant of this deployment (Enterprise): the same as --schema with the tenant's schema, which `receipt-ee tenant list` shows |
| `--json` |  | the result as JSON, for scripts |

### `receipt archive-events`

Write the event log and status history older than a date to a file and delete them (at least six months old) [beta].

    receipt archive-events [-h] --before BEFORE --out OUT [--dry-run] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--before BEFORE` |  | an ISO 8601 date at least 183 days ago (required) |
| `--out OUT` |  | the JSON Lines file to write (keep it as long as your policy says) (required) |
| `--dry-run` |  | count what would be archived; change nothing |
| `--json` |  | the result as JSON, for scripts |

### `receipt webhook`

Webhooks: a new signing secret, and the endpoint's refused events [beta].

    receipt webhook [-h] {secret,dead-letters} ...

### `receipt webhook secret`

Print a new signing secret in Standard Webhooks' form (whsec_ and base64), for RECEIPTDB_WEBHOOK_SECRET.

    receipt webhook secret [-h] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--json` |  | the result as JSON, for scripts |

### `receipt webhook dead-letters`

The endpoint's refused events: pending while they are retried, dead once they no longer are; replay, discard, or add by hand.

    receipt webhook dead-letters [-h] [--replay [ID,ID] | --discard [ID,ID] | --add ID] [--sink {splunk,otlp,syslog,langfuse,phoenix,openlineage}] [--limit N] [--after ID] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--replay ID,ID` |  | send dead letters again (all, or these event IDs): the endpoint's next round does it |
| `--discard ID,ID` |  | drop dead letters (all, or these event IDs): they won't be sent |
| `--add ID` |  | dead-letter by hand the refused event waiting at the head of the feed, which nothing after it can prove refused for its content |
| `--sink SINK` |  | a SIEM sink's, an answer-span sink's or the OpenLineage export's refused events instead of the webhook endpoint's: one of `splunk`, `otlp`, `syslog`, `langfuse`, `phoenix`, `openlineage` |
| `--limit N` | `500` | list at most N refused events, oldest first (default 500, at most 5000) |
| `--after ID` |  | list those after this event ID: the next page |
| `--json` |  | one JSON object per line |

### `receipt-ee verify-log`

Check the tamper-evident event chain [beta].

    receipt-ee verify-log [-h] [--public-key PUBLIC_KEY] [--anchors ANCHORS] [--read-only] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--public-key PUBLIC_KEY` |  | pin the anchors' signing key (as printed by keygen); write --public-key=KEY, since a key can start with - |
| `--anchors ANCHORS` |  | JSON Lines file of anchors kept outside the database |
| `--read-only` |  | don't chain what has committed first or upgrade the chain's tables (a role that can't write): events not chained yet are counted, not checked |
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee anchor-log`

Sign the event chain's head; prints the anchor as one JSON line [beta].

    receipt-ee anchor-log [-h]

### `receipt-ee archive-log`

Archive the event log older than a date (at least six months) to a file and delete it, anchoring the chain at the cut first [beta].

    receipt-ee archive-log [-h] --before BEFORE --out OUT [--dry-run] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--before BEFORE` |  | an ISO 8601 date at least 183 days ago (required) |
| `--out OUT` |  | the JSON Lines file; a signed manifest is written beside it (required) |
| `--dry-run` |  | count what would be archived; change nothing |
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee export-audit`

Export answer receipts as JSON Lines with a signed manifest [beta].

    receipt-ee export-audit [-h] --out OUT [--since SINCE] [--until UNTIL] [--source SOURCE] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--out OUT` |  | the export file (JSON Lines); the signed manifest goes beside it (required) |
| `--since SINCE` |  | ISO 8601 start (inclusive) |
| `--until UNTIL` |  | ISO 8601 end (exclusive) |
| `--source SOURCE` |  | only answers that used this source URI |
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee verify-export`

Verify an export against its signed manifest [beta].

    receipt-ee verify-export [-h] [--public-key PUBLIC_KEY] [--json] file

| Argument | Default | Meaning |
|---|---|---|
| `file` |  | the export file; its manifest is read from beside it |
| `--public-key PUBLIC_KEY` |  | expected signer public key (recommended); write --public-key=KEY, since a key can start with - |
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee report`

Compliance report for a period (Markdown + JSON) [beta].

    receipt-ee report [-h] [--framework {ai-act,finra}] --since SINCE --until UNTIL [--system-name SYSTEM_NAME] [--provider PROVIDER] --out OUT [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--framework FRAMEWORK` | `ai-act` | which framework's sections to write: one of `ai-act`, `finra` |
| `--since SINCE` |  | the period's start (ISO 8601) (required) |
| `--until UNTIL` |  | the period's end (ISO 8601) (required) |
| `--system-name SYSTEM_NAME` | `AI system` | how the report names the AI system |
| `--provider PROVIDER` |  | the provider named in the report |
| `--out OUT` |  | Markdown path; data is written next to it as .json (required) |
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee keygen`

Create a signing key for certificates and audit exports [beta].

    receipt-ee keygen [-h] --out OUT [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--out OUT` |  | where to write the private key (PEM, mode 0600) (required) |
| `--json` |  | the result as JSON, for scripts |

## Tenants, keys and directories

### `receipt-ee tenant`

Manage tenants [beta].

    receipt-ee tenant [-h] [--reason REASON] [--yes] [--json] {create,list,rename,disable,enable,remove} [name] [new_name]

| Argument | Default | Meaning |
|---|---|---|
| `action` |  | create a tenant (its schema and control rows), list them, rename one (its schema stays), disable one (its keys, SCIM tokens and users are refused; its data stays), enable it again, or remove a disabled one (its schema, keys, tokens, quotas, usage and webhook go for good): one of `create`, `list`, `rename`, `disable`, `enable`, `remove` |
| `name` |  | the tenant's name (every action but list) |
| `new_name` |  | the tenant's new name (rename) |
| `--reason REASON` |  | why (disable, enable, remove): kept in the default schema's log for good, so name no one |
| `--yes` |  | remove: confirm that the tenant's data goes for good |
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee key`

Manage scoped API keys [beta].

    receipt-ee key [-h] [--tenant TENANT] [--scopes SCOPES [SCOPES ...]] [--name NAME] [--id ID] [--principals P,P] [--max-trust {untrusted,low,medium,verified}] [--labels-floor JSON] [--json] {create,list,revoke}

| Argument | Default | Meaning |
|---|---|---|
| `action` |  | create a key (printed once), list a tenant's keys, or revoke one: one of `create`, `list`, `revoke` |
| `--tenant TENANT` |  | the tenant the key belongs to |
| `--scopes SCOPES` | read | read, write, audit or admin (create) |
| `--name NAME` | `api key` | a label for the key (create) |
| `--id ID` |  | key id (revoke) |
| `--principals P,P` |  | bind the key to these principals (comma-separated; '' for none: only unrestricted records); requests can't widen them (create) |
| `--max-trust MAX_TRUST` |  | the highest trust the key may write (create): one of `untrusted`, `low`, `medium`, `verified` |
| `--labels-floor JSON` |  | labels applied to everything the key writes, e.g. '{"readers": ["group:hr"], "egress": ["local"]}' (create) |
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee scim-token`

Manage a tenant's SCIM tokens (its identity provider provisions the tenant's own directory) [beta].

    receipt-ee scim-token [-h] [--tenant TENANT] [--id ID] [--json] {create,list,revoke}

| Argument | Default | Meaning |
|---|---|---|
| `action` |  | create a token (printed once), list a tenant's tokens, or revoke one: one of `create`, `list`, `revoke` |
| `--tenant TENANT` |  | the tenant the token provisions |
| `--id ID` |  | token id (revoke) |
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee groups`

Directory groups: 'migrate' rewrites readers written as group names to the groups' IDs in the schema and every tenant, and reports the names it can't [beta].

    receipt-ee groups [-h] [--tenant TENANT] [--dry-run] [--json] {migrate}

| Argument | Default | Meaning |
|---|---|---|
| `action` |  | what to do: one of `migrate` |
| `--tenant TENANT` |  | one tenant (default: the schema given by --schema and every tenant) |
| `--dry-run` |  | report what would be rewritten; change nothing |
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee authz`

The authorization engine's document side (RECEIPTDB_AUTHZ_ENGINE): 'watch' reads its change feed and relabels the documents each change reaches, in every tenant's schema (one process per deployment; a Deployment, not a CronJob) [beta].

    receipt-ee authz [-h] [--poll SECONDS] [--reconcile-every SECONDS] [--json] {watch}

| Argument | Default | Meaning |
|---|---|---|
| `action` |  | what to do: one of `watch` |
| `--poll SECONDS` | `60.0` | seconds between reads of the feed (default 60): with the relabel, the bound on a change on a document's relationships, and the clock of the overdue alert and of --recheck behind |
| `--reconcile-every SECONDS` | `86400.0` | read every document's readers again this often (default 86400): the bound for what the feed can't place (an exclusion or intersection, a refused or capped lookup) |
| `--json` |  | the result as JSON, for scripts |

### `receipt-ee webhook`

A tenant's webhook endpoint: set by the deployment, signed with a secret shown once, rotated with a window where both secrets sign [beta].

    receipt-ee webhook [-h] {set,show,rotate,remove,dead-letters} ...

### `receipt-ee webhook set`

Set the tenant's URL; a new endpoint's secret is printed once, a changed URL keeps the secret and the position.

    receipt-ee webhook set [-h] --url URL [--ops OP,OP] [--from {now,start}] --tenant TENANT

| Argument | Default | Meaning |
|---|---|---|
| `--url URL` |  | where the server POSTs the tenant's events (http or https) (required) |
| `--ops OP,OP` |  | the change feed's operations to send (default: every lifecycle one, and feed_fork after a crash, failover, restore or PostgreSQL restart) |
| `--from FROM_` | `now` | a new endpoint starts at the feed's end (now) or also sends past events (start): one of `now`, `start` |
| `--tenant TENANT` |  | the tenant's name (required) |

### `receipt-ee webhook show`

The tenant's endpoint, never its secret.

    receipt-ee webhook show [-h] --tenant TENANT

| Argument | Default | Meaning |
|---|---|---|
| `--tenant TENANT` |  | the tenant's name (required) |

### `receipt-ee webhook rotate`

A new secret, printed once; the old one also signs until --keep runs out.

    receipt-ee webhook rotate [-h] [--keep HOURS] [--finish] --tenant TENANT

| Argument | Default | Meaning |
|---|---|---|
| `--keep HOURS` | `24` | how long the old secret also signs (default 24, at most 168) |
| `--finish` |  | end an open rotation now: only the new secret signs |
| `--tenant TENANT` |  | the tenant's name (required) |

### `receipt-ee webhook remove`

Remove the endpoint with its position, state and dead letters.

    receipt-ee webhook remove [-h] --tenant TENANT

| Argument | Default | Meaning |
|---|---|---|
| `--tenant TENANT` |  | the tenant's name (required) |

### `receipt-ee webhook dead-letters`

The tenant's refused events: pending while they are retried, dead once they no longer are; replay, discard, or add by hand.

    receipt-ee webhook dead-letters [-h] [--replay [ID,ID] | --discard [ID,ID] | --add ID] [--sink {splunk,otlp,syslog,langfuse,phoenix,openlineage}] [--limit N] [--after ID] [--json] --tenant TENANT

| Argument | Default | Meaning |
|---|---|---|
| `--replay ID,ID` |  | send dead letters again (all, or these event IDs): the endpoint's next round does it |
| `--discard ID,ID` |  | drop dead letters (all, or these event IDs): they won't be sent |
| `--add ID` |  | dead-letter by hand the refused event waiting at the head of the feed, which nothing after it can prove refused for its content |
| `--sink SINK` |  | a SIEM sink's, an answer-span sink's or the OpenLineage export's refused events instead of the webhook endpoint's: one of `splunk`, `otlp`, `syslog`, `langfuse`, `phoenix`, `openlineage` |
| `--limit N` | `500` | list at most N refused events, oldest first (default 500, at most 5000) |
| `--after ID` |  | list those after this event ID: the next page |
| `--json` |  | one JSON object per line |
| `--tenant TENANT` |  | the tenant's name (required) |

### `receipt-ee quota`

Show or set a tenant's quotas (omit a limit to keep it; 'none' removes it) [beta].

    receipt-ee quota [-h] [--requests-per-day REQUESTS_PER_DAY] [--max-records MAX_RECORDS] [--max-vectors MAX_VECTORS] [--max-bytes MAX_BYTES] {show,set} tenant

| Argument | Default | Meaning |
|---|---|---|
| `action` |  | show the quotas, or set the ones given: one of `show`, `set` |
| `tenant` |  | the tenant's name |
| `--requests-per-day REQUESTS_PER_DAY` |  | the new limit, or `none` to remove it (set) |
| `--max-records MAX_RECORDS` |  | the new limit, or `none` to remove it (set) |
| `--max-vectors MAX_VECTORS` |  | the new limit, or `none` to remove it (set) |
| `--max-bytes MAX_BYTES` |  | the new limit, or `none` to remove it (set) |

### `receipt-ee usage`

Per-tenant usage: daily requests by scope, stored volume, quotas [beta].

    receipt-ee usage [-h] [--tenant TENANT] [--days DAYS] [--json]

| Argument | Default | Meaning |
|---|---|---|
| `--tenant TENANT` |  | one tenant (default: every tenant) |
| `--days DAYS` | `30` | how many days back |
| `--json` |  | the report as JSON |
