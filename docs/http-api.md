<!-- Rendered by scripts/reference.py from the code; edit the code, then re-run it. -->
# HTTP API reference

Every route the server exposes, from the code, with the scope a request needs and its request
body. `/docs` on a running server is the interactive version (OpenAPI; off with `RECEIPTDB_API_DOCS=off`
and, unless it is `on`, beside the Enterprise explorer, when `/openapi.json` needs the key or `read`).
Authentication: the API
key (`RECEIPTDB_API_KEY`, full access to the default schema; `RECEIPTDB_API_KEY_PREVIOUS` too while it is
rotated out), or in Enterprise a scoped key or
an SSO token, whose scopes are `read`, `write`, `audit` and `admin`; a route not listed with a
scope needs `admin`. Errors are JSON with `error` (the type, e.g. `TaintedInputError`) and
`detail`; a 409 `Conflict` or `CascadeContention`, a 429 (`RECEIPTDB_RATE_LIMIT`,
`RECEIPTDB_AUTH_FAILURES_PER_MINUTE`) and a 503 from an API route (the readiness probes' carry none) carry
`Retry-After`; a 504 `CascadeTimeout` does not ([ops/postgres.md](ops/postgres.md#high-availability)).
A retract, supersede, quarantine, erasure or relabel of more than 20,000 records that finds every
database-wide slot taken (`RECEIPTDB_CASCADE_SLOTS`) is refused at once with nothing changed: 503
`CascadeBusy`, its `Retry-After` 5 to 60 seconds from how long the running ones have run, and `slots` and
`held` beside `detail` ([limitations.md](limitations.md#scope)).
Enterprise crypto-shredding with a separate key store adds two 503s, nothing changed by either: an erasure
whose key store didn't answer in time, `KeyStoreUnavailable` (`Retry-After` 5: send it again), and a write
that would create or use a subject key the key store lacks, restored to an earlier point than the ledger,
`KeyStoreBehind` (`Retry-After` 30; it needs an operator:
[ops/backup-restore.md](ops/backup-restore.md#a-key-store-behind-the-ledger)).
A point-in-time keyword or hybrid search (`policy.point_in_time`) whose moment has no replay checkpoint
near enough yet answers 503 `ReplayNotReady` (`Retry-After` 300, the server's next background step; a
ledger no server runs against gets them from `receipt index checkpoints`), having read nothing past its
bound ([ops/scaling.md](ops/scaling.md#point-in-time-keyword-search)).
A 503 after a lost connection may follow a commit: the server can't tell a connection lost before the
commit from one lost after it, so the operation may be done. This holds for every lifecycle write, and
retrying one is safe: a retried `POST /v1/retract`, `/v1/supersede`, `/v1/quarantine` or `/v1/release`
finds nothing left to change and lists no records; a retried `POST /v1/relabel` rewrites its scope again,
the same labels (idempotent in effect), and logs a second event; a retried `POST /v1/erase` answers a
certificate with no records and `already_erased`, the erasure that happened: its event in the change
feed, its certificate's ID, when, and what it erased, so it is found in `GET /v1/events` by that ID (the
erase event's `certificate`). Only the erasure has that pointer. A retried `POST /v1/answers` may record
the answer twice: each call is its own record.
A path parameter is percent-encoded by the caller (the clients do it). A memory user's ID is any text
`POST /v1/memory/add` took, `/` included: the user routes (`/v1/memory/users/{user_id}`, `.../delete`,
`.../forget`) take the whole ID, `org%2Falice` as `org/alice`.
The reads that take whom to read as carry `principals` as one comma-separated query parameter: the
server splits it at every comma and trims each name, so a principal can't hold a comma or begin or end
with a space (`user:a,b` is read as `user:a` and `b`; the clients refuse such a principal before anything
is sent). A search's `policy.principals` is a JSON list and isn't affected. A read that carries
`principals` (empty too) or `user` reads as what they come to, nobody included: what everyone may read;
only a read with neither is the key's own.

## Routes

| Method | Path | Scope | Body | Query | Tier |
|---|---|---|---|---|---|
| `GET` | `/metrics` | `RECEIPTDB_METRICS_TOKEN` (401 without it when the API is authenticated, unless `RECEIPTDB_METRICS_PUBLIC`) |  |  | stable |
| `GET` | `/health` | none (probes) |  |  | stable |
| `GET` | `/ready` | none (probes) |  |  | stable |
| `GET` | `/v1/whoami` | `read` |  |  | stable |
| `GET` | `/v1/support-bundle` | `admin` |  |  | beta |
| `GET` | `/v1/status` | `read` |  |  | stable |
| `POST` | `/v1/sources` | `write` | `SourceIn` |  | stable |
| `POST` | `/v1/sources/batch` | `write` | `SourcesIn` |  | stable |
| `POST` | `/v1/records` | `write` | `RecordIn` |  | stable |
| `POST` | `/v1/records/batch` | `write` | `BatchIn` |  | stable |
| `GET` | `/v1/records` | `read` |  | `kind`, `status`, `uri`, `limit`, `before`, `after`, `principals`, `user`, `unknown_provenance`, `exclude_kind` | stable |
| `GET` | `/v1/records/{rid}/descendants` | `read` |  | `principals`, `user`, `limit`, `after` | stable |
| `GET` | `/v1/records/{rid}` | `read` |  | `principals`, `user` | stable |
| `GET` | `/v1/records/{rid}/explain` | `read` |  | `principals`, `user` | stable |
| `GET` | `/v1/records/{rid}/lineage` | `read` |  | `principals`, `user` | stable |
| `GET` | `/v1/records/{rid}/history` | `read` |  | `principals`, `user` | stable |
| `GET` | `/v1/records/{rid}/verdicts` | `read` |  | `principals`, `user` | stable |
| `POST` | `/v1/embeddings` | `write` | `EmbeddingsIn` |  | stable |
| `POST` | `/v1/search` | `read` | `SearchIn` |  | stable |
| `POST` | `/v1/retract` | `admin` | `RetractIn` |  | stable |
| `POST` | `/v1/supersede` | `admin` | `SupersedeIn` |  | stable |
| `POST` | `/v1/parts/supersede` | `admin` | `PartsIn` |  | stable |
| `POST` | `/v1/parts/retract` | `admin` | `PartsIn` |  | stable |
| `GET` | `/v1/events` | `audit` |  | `after`, `limit`, `ops` | stable |
| `GET` | `/v1/webhooks/dead-letters` | `admin` |  | `limit`, `after` | beta |
| `POST` | `/v1/webhooks/dead-letters/replay` | `admin` | `ReplayIn` |  | beta |
| `DELETE` | `/v1/webhooks/dead-letters` | `admin` |  | `event_ids` | beta |
| `POST` | `/v1/webhooks/dead-letters` | `admin` | `DeadLetterIn` |  | beta |
| `GET` | `/v1/followups` | `audit` |  | `since`, `limit` | beta |
| `GET` | `/v1/audit/answers` | `audit` |  | `since`, `until`, `asked_by`, `source`, `limit`, `order`, `after` | stable |
| `GET` | `/v1/expiring` | `read` |  | `before`, `after`, `principals`, `user` | beta |
| `POST` | `/v1/erase` | `admin` | `EraseIn` |  | stable |
| `GET` | `/v1/pii/candidates` | `admin` |  | `subject`, `prefix`, `status`, `limit`, `records`, `id`, `since` | beta |
| `POST` | `/v1/pii/promote` | `admin` | `PiiPromoteIn` |  | beta |
| `POST` | `/v1/pii/dismiss` | `admin` | `PiiDismissIn` |  | beta |
| `POST` | `/v1/dsr/erasure` | `admin` | `DsrErasureIn` |  | stable |
| `POST` | `/v1/dsr/access` | `admin` | `DsrAccessIn` |  | stable |
| `GET` | `/v1/dsr/pending` | `audit` |  | `include_completed` | stable |
| `POST` | `/v1/holds` | `admin` | `HoldIn` |  | stable |
| `GET` | `/v1/holds` | `audit` |  | `include_released`, `matter` | stable |
| `GET` | `/v1/holds/{hold_id}` | `audit` |  |  | stable |
| `POST` | `/v1/holds/{hold_id}/release` | `admin` | `HoldReleaseIn` |  | stable |
| `POST` | `/v1/retention/requirements` | `admin` | `RetentionRequirementIn` |  | beta |
| `GET` | `/v1/retention/requirements` | `audit` |  | `include_retired` | beta |
| `POST` | `/v1/retention/requirements/{requirement_id}/retire` | `admin` | `RetentionRetireIn` |  | beta |
| `POST` | `/v1/retention/complete` | `admin` |  | `dry_run` | beta |
| `POST` | `/v1/relabel` | `admin` | `RelabelIn` |  | stable |
| `POST` | `/v1/answers` | `write` | `AnswerIn` |  | stable |
| `POST` | `/v1/followups/{answer_id}/reanswer` | `write` | `ReanswerIn` |  | beta |
| `GET` | `/v1/answers/ungrounded` | `audit` |  | `since`, `limit` | beta |
| `POST` | `/v1/answers/{answer_id}/grounding` | `write` |  |  | beta |
| `POST` | `/v1/quarantine` | `admin` | `QuarantineIn` |  | stable |
| `POST` | `/v1/release` | `admin` | `ReleaseIn` |  | stable |
| `POST` | `/v1/cache/store` | `write` | `CacheStoreIn` |  | beta |
| `POST` | `/v1/cache/lookup` | `write` | `CacheLookupIn` |  | beta |
| `POST` | `/v1/answers/{answer_id}/approve` | `admin` | `ApproveIn` |  | beta |
| `POST` | `/v1/answers/{answer_id}/revoke-approval` | `admin` | `RevokeApprovalIn` |  | beta |
| `GET` | `/v1/approvals` | `audit` |  | `lapsed`, `limit`, `after` | beta |
| `GET` | `/v1/rederive` | `admin` |  | `limit`, `claim`, `lease` | beta |
| `POST` | `/v1/rederive/{record_id}` | `admin` | `RederiveIn` |  | beta |
| `POST` | `/v1/memory/add` | `write` | `MemoryAddIn` |  | beta |
| `POST` | `/v1/memory/search` | `read` | `MemorySearchIn` |  | beta |
| `GET` | `/v1/memory/users/{user_id}` | `read` |  | `principals`, `user`, `include_contested` | beta |
| `POST` | `/v1/memory/delete` | `write` | `MemoryDeleteIn` |  | beta |
| `POST` | `/v1/memory/users/{user_id}/delete` | `write` |  | `reason` | beta |
| `GET` | `/v1/memory/{memory_id}/history` | `read` |  |  | beta |
| `POST` | `/v1/memory/{memory_id}` | `write` | `MemoryUpdateIn` |  | beta |
| `POST` | `/v1/memory/users/{user_id}/forget` | `write` |  |  | beta |
| `POST` | `/v1/ann-index` | `admin` | `AnnIndexIn` |  | stable |
| `POST` | `/mcp` | `read` | | | beta |
| `GET` | `/mcp` | `read` | | | beta |
| `DELETE` | `/mcp` | `read` | | | beta |
| `POST` | `/v1/dsr/transcend` | none: Sombra's signed `x-sombra-token` (only when `RECEIPTDB_TRANSCEND_SOMBRA_URL` is set) | Transcend's webhook | | beta |

The tier ([stability.md](stability.md)): `stable` routes keep their contract within 1.x, `beta` ones may change in
a minor release, `experimental` ones at any time.

`/mcp` is the MCP server over streamable HTTP (whenever `RECEIPTDB_EMBED_MODEL` is set and
`RECEIPTDB_MCP` isn't `off`): reaching it needs `read`; each tool checks its own scope.

`GET /v1/audit/answers` and `receipt audit`: an erased answer is listed too, as a tombstone: its ID, times,
status (`erased`) and lineage IDs, its content (`question`, `answer`, `asked_by`) null; its erasure
certificate is its record. The listing keeps tombstones so an export is complete, and `since`, `until` and
`limit` page over them as over any answer.

## Request bodies

### `SourceIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `uri` | `str` | yes |  |
| `text` | `str \| None` |  | Full content. Omit to register the source by URI only. |
| `labels` | `dict[str, Any] \| None` |  |  |

### `SourcesIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `items` | `list[SourceIn]` | yes |  |

### `RecordIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `kind` | `str` | yes |  |
| `payload` | `str` | yes |  |
| `inputs` | `list[str]` | yes |  |
| `transform` | `str` | yes |  |
| `labels` | `dict[str, Any] \| None` |  |  |
| `meta` | `dict[str, Any] \| None` |  |  |
| `restore` | `bool` | default `False` |  |

### `BatchIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `items` | `list[RecordIn]` | yes |  |
| `restore` | `bool` | default `False` |  |

### `EmbeddingsIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `model` | `str` | yes |  |
| `items` | `list[VectorIn]` | yes |  |

### `SearchIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `vector` | `list[float]` | yes |  |
| `model` | `str` | yes |  |
| `query` | `str \| None` |  |  |
| `mode` | `Literal['vector', 'hybrid', 'keyword']` | default `vector` |  |
| `k` | `int` | default `5` |  |
| `policy` | `PolicyIn \| None` |  |  |
| `meta` | `dict[str, Any] \| None` |  |  |

### `RetractIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `uri` | `str \| None` |  |  |
| `ids` | `list[str] \| None` |  |  |
| `reason` | `str` | yes |  |
| `dry_run` | `bool` | default `False` |  |

### `SupersedeIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `ids` | `list[str] \| None` |  |  |
| `uri` | `str \| None` |  |  |
| `current` | `str \| None` |  |  |
| `reason` | `str \| None` |  |  |
| `dry_run` | `bool` | default `False` |  |

### `PartsIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `uri` | `str \| None` |  |  |
| `doc` | `str \| None` |  |  |
| `current` | `list[str]` | default `[]` |  |
| `reason` | `str \| None` |  |  |
| `dry_run` | `bool` | default `False` |  |
| `new` | `list[str] \| None` |  |  |

### `ReplayIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `event_ids` | `list[int] \| None` |  |  |

### `DeadLetterIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `event_id` | `int` | yes |  |

### `EraseIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `uri` | `str \| None` |  |  |
| `subject` | `str \| None` |  | Data-subject identifier, e.g. 'person:alice@example.com' |
| `reason` | `str` | yes |  |
| `dry_run` | `bool` | default `False` |  |
| `compact` | `bool` | default `False` |  |
| `promote_candidates` | `bool` | default `False` | With subject: first promote the subject's proposed candidates (personal data a detector found), in the erasure's transaction |

### `PiiPromoteIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `subject` | `str` | yes | The candidate, e.g. 'person:jane@example.com' |
| `reason` | `str` | yes | Why, kept with the candidate and in the log: it may not name anyone |
| `uri` | `str \| None` |  |  |
| `prefix` | `str \| None` |  |  |
| `id` | `str \| None` |  | One record: a framework document, as the candidates list it |

### `PiiDismissIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `uri` | `str \| None` |  |  |
| `id` | `str \| None` |  |  |
| `prefix` | `str \| None` |  |  |
| `everywhere` | `bool` | default `False` |  |
| `reason` | `str` | yes | Why, kept on the record and in the log: it may not name anyone |
| `subject` | `str \| None` |  |  |
| `label` | `Literal['pii'] \| None` |  |  |

### `DsrErasureIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `subject` | `str` | yes | Data-subject identifier, e.g. 'person:alice@example.com' |
| `reason` | `str` | yes | Why, kept in the audit log for good: it may not name anyone |
| `request_id` | `str \| None` |  | The DSR platform's request ID, kept in both forms of the certificate |

### `DsrAccessIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `subject` | `str` | yes | Data-subject identifier, e.g. 'person:alice@example.com' |
| `limit` | `int` | default `500` | Records per page |
| `after` | `str \| None` |  | The last record ID of the previous page |

### `HoldIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `matter` | `str` | yes | The case or inquiry, e.g. 'Doe v. Acme' |
| `uri` | `str \| None` |  |  |
| `subject` | `str \| None` |  | Data-subject identifier, e.g. 'person:alice@example.com' |
| `reason` | `str` | yes |  |
| `placed_by` | `str \| None` |  |  |

### `HoldReleaseIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `reason` | `str` | yes |  |
| `released_by` | `str \| None` |  |  |

### `RetentionRequirementIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `kind` | `str` | yes | The record kind kept: one of source, part, chunk, memory, summary, answer, embedding |
| `keep_days` | `int` | yes | Kept at least this many days from each record's creation |
| `authority` | `str` | yes | The obligation met, e.g. 'FINRA 4511, SEC 17a-4(b)(4)' |
| `reason` | `str` | yes |  |
| `created_by` | `str \| None` |  |  |

### `RetentionRetireIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `reason` | `str` | yes |  |
| `retired_by` | `str \| None` |  |  |

### `RelabelIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `uri` | `str \| None` |  |  |
| `prefix` | `str \| None` |  |  |
| `labels` | `dict[str, Any]` | yes |  |
| `reason` | `str` | yes |  |

### `AnswerIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `question` | `str` | yes |  |
| `answer` | `str` | yes |  |
| `inputs` | `list[str]` | yes |  |
| `transform` | `str` | yes |  |
| `asked_by` | `str` | default `user` |  |
| `destination` | `str \| None` |  | Where the inputs were sent to produce the answer (e.g. 'anthropic:eu'); recorded, and flagged if their egress labels forbid it. |
| `principals` | `list[str] \| None` |  | Whom the answer was given to, e.g. ['user:alice', 'group:eng'], when a backend records it for its users: with ReceiptDB Enterprise's live recheck at the source, the inputs are rechecked for them. Ignored for a key or user with principals of its own. |
| `user` | `str \| None` |  | As `principals`, a user resolved from the directory (Enterprise). |

### `ReanswerIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `answer` | `str` | yes | The new answer, produced from the current versions of the old answer's sources. |
| `transform` | `str` | yes |  |
| `inputs` | `list[str] \| None` |  | What the new answer was built from (default: the current versions of the old answer's sources). |
| `destination` | `str \| None` |  |  |

### `QuarantineIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `uri` | `str` | yes |  |
| `reason` | `str` | yes |  |
| `dry_run` | `bool` | default `False` |  |

### `ReleaseIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `uri` | `str \| None` |  |  |
| `prefix` | `str \| None` |  |  |
| `id` | `str \| None` |  |  |
| `outcome` | `Literal['error', 'flagged'] \| None` |  |  |
| `note` | `str` | default `reviewed` |  |

### `CacheStoreIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `question` | `str` | yes |  |
| `answer` | `str` | yes |  |
| `inputs` | `list[str]` | yes |  |
| `transform` | `str` | yes |  |
| `asked_by` | `str` | default `user` |  |
| `vector` | `list[float]` | yes | Embedding of the question |
| `model` | `str` | yes |  |
| `principals` | `list[str] \| None` |  | Whom the answer was given to, e.g. ['user:alice', 'group:eng'], when a backend records it for its users: with ReceiptDB Enterprise's live recheck at the source, the inputs are rechecked for them. Ignored for a key or user with principals of its own. |
| `user` | `str \| None` |  | As `principals`, a user resolved from the directory (Enterprise). |

### `CacheLookupIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `question` | `str` | yes |  |
| `vector` | `list[float]` | yes |  |
| `model` | `str` | yes |  |
| `threshold` | `float` | default `0.9` |  |
| `policy` | `PolicyIn \| None` |  |  |
| `asked_by` | `str` | default `user` |  |
| `approved_only` | `bool` | default `False` | Serve only answers a reviewer approved, while the approval holds |

### `ApproveIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `approved_by` | `str \| None` |  |  |
| `note` | `str \| None` |  |  |

### `RevokeApprovalIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `reason` | `str` | yes |  |
| `revoked_by` | `str \| None` |  |  |

### `RederiveIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `payload` | `str \| None` |  | The rebuilt content. Omit (with no error) to skip the item. |
| `error` | `str \| None` |  |  |
| `claim` | `str \| None` |  | The claim token from GET /v1/rederive?claim=true. |

### `MemoryAddIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `messages` | `str \| list[dict[str, str]]` | yes |  |
| `user_id` | `str` | yes |  |
| `source` | `str \| None` |  |  |
| `labels` | `dict[str, Any] \| None` |  |  |
| `run_id` | `str \| None` |  |  |
| `expires_at` | `datetime.datetime \| None` |  |  |

### `MemorySearchIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `query` | `str` | yes |  |
| `user_id` | `str` | yes |  |
| `limit` | `int` | default `5` |  |
| `policy` | `PolicyIn \| None` |  |  |
| `include_contested` | `bool` | default `False` |  |

### `MemoryDeleteIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `ids` | `list[str]` | yes |  |
| `reason` | `str` | default `deleted` |  |

### `MemoryUpdateIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `text` | `str` | yes |  |
| `reason` | `str` | default `edited` |  |
| `expires_at` | `datetime.datetime \| None` |  |  |

### `AnnIndexIn`

| Field | Type | Required | Meaning |
|---|---|---|---|
| `model` | `str \| None` |  | An embedding model (default: the active one). |
| `dim` | `int \| None` |  |  |

## Enterprise routes

With a licence (`RECEIPTDB_LICENSE`) whose features include them ([enterprise/README.md](enterprise/README.md)).

| Method | Path | Scope | Body | Query | Tier |
|---|---|---|---|---|---|
| `GET` | `/v1/usage` | a tenant's key, any scope | | `days` | beta |
| `GET` | `/v1/principals/names` | `read` | | `principals` (comma-separated `group:id:…`; the names behind them) | beta |
| `GET` | `/v1/tenants/{name}/ready` | `admin` (a tenant's own; the API key or a default-schema admin for any) | | | beta |
| `PUT` | `/v1/tenants/{name}/webhook` | `admin` (the API key or a default-schema admin; a tenant's is 403) | `WebhookIn` | | beta |
| `GET` | `/v1/tenants/{name}/webhook` | `admin` (a tenant's own; the API key or a default-schema admin for any) | | | beta |
| `DELETE` | `/v1/tenants/{name}/webhook` | `admin` (the API key or a default-schema admin; a tenant's is 403) | | | beta |
| `POST` | `/v1/tenants/{name}/webhook/rotate` | `admin` (a tenant's own; the API key or a default-schema admin for any) | `RotateIn` | | beta |
| `GET` | `/v1/tenants` | `admin` (the API key or a default-schema admin: every tenant; a tenant's: its own) | | | beta |
| `POST` | `/v1/tenants/{name}/disable`, `/v1/tenants/{name}/enable` | `admin` (the API key or a default-schema admin; a tenant's is 403) | `LifecycleIn` (`reason`, optional) | | beta |
| `DELETE` | `/v1/tenants/{name}` | `admin` (the API key or a default-schema admin; a tenant's is 403): a disabled tenant without an active hold, else 409 | | `reason` | beta |
| `GET` | `/v1/tenants/{name}/keys` | `admin` (the API key or a default-schema admin; a tenant's is 403) | | | beta |
| `POST` | `/v1/tenants/{name}/keys` | `admin` (the API key or a default-schema admin; a tenant's is 403) | `KeyIn` (`name`, `scopes`, `principals`, `max_trust`, `labels_floor`; the key in the answer once) | | beta |
| `POST` | `/v1/tenants/{name}/keys/{key_id}/revoke` | `admin` (the API key or a default-schema admin; a tenant's is 403) | | | beta |
| `GET` | `/v1/tenants/{name}/scim-tokens` | `admin` (the API key or a default-schema admin; a tenant's is 403) | | | beta |
| `POST` | `/v1/tenants/{name}/scim-tokens` | `admin` (the API key or a default-schema admin; a tenant's is 403) | | | beta |
| `POST` | `/v1/tenants/{name}/scim-tokens/{token_id}/revoke` | `admin` (the API key or a default-schema admin; a tenant's is 403) | | | beta |
| `GET` | `/ui` | none (the explorer signs in with SSO) | | | beta |
| `GET` | `/ui/explorer.js`, `/ui/explorer.css`, `/ui/favicon.svg` | none (the explorer's files) | | | beta |
| `GET` | `/ui/config` | none (SSO's issuer and client, the idle timeout) | | | beta |

SCIM 2.0 (`/scim/v2`, the `scim` feature) is what an identity provider calls; its bodies are the
SCIM `User` and `Group` resources, not models of this API.
