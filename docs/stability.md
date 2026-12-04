# Stability and versioning

What you can build on and how it may change, from 1.0.0, the first supported release. Every part of ReceiptDB's
public surface is in one of three tiers, and the tier is written where you meet it: `x-stability` on every operation
in the OpenAPI document (`/openapi.json`), a `Tier` column in [http-api.md](http-api.md), `[beta]` after a command's
description in `receipt --help` and in [cli.md](cli.md), and a line in each adapter's and client's docstring. This
page says which tier each thing is in, then the rules of change: what a version number promises, what counts as a
breaking change, and how a stable thing is deprecated.

| Tier | What it means from 1.0.0 |
|---|---|
| **stable** | Semantic versioning: no breaking change within 1.x. A removal or an incompatible change is announced one minor release ahead, with a runtime warning, and lands in the next major. The stable routes' OpenAPI document is frozen in [openapi-stable.json](openapi-stable.json) and checked in CI (`scripts/check-openapi-stable.py`), so it can't drift by accident. |
| **beta** | May change in a minor release, with no deprecation period. Every change is in the CHANGELOG under that release, with the upgrade step if there is one. |
| **experimental** | May change or disappear in any release. Flagged in the reference and warned about on first use (a `FutureWarning` naming this page). Anything added after the release candidate's freeze starts here. |

Everything **Enterprise** (tenants, keys, SCIM, usage, principals, the Explorer, `receipt-ee`) is beta until
Enterprise 1.0.0, which follows Community 1.0.0; Enterprise's own list is marked there when it ships.

**What the freeze holds.** The frozen document holds the stable operations, their request shapes (paths, methods,
parameters, request bodies) and their responses: every stable operation declares its success response's keys and
types (`receiptdb/responses.py`), so removing or renaming a response key changes the document and fails the check.
A response may carry keys beyond the declared ones (adding a key is not a breaking change), and free-form parts, such
as a record's `meta`, an event's `detail` or the status page's diagnostic sections, are declared as objects. The
declarations are checked against every stable response the test suite produces, not at each request, so a route
answers exactly as it did.

## HTTP routes

**Stable** (37 routes; 36 operations in the OpenAPI document, `/metrics` being outside it):

- **Liveness and identity:** `GET /health`, `GET /ready`, `GET /metrics`, `GET /v1/status`, `GET /v1/whoami`.
- **Sources and records:** `POST /v1/sources`, `POST /v1/sources/batch`, `POST /v1/records`, `POST /v1/records/batch`, `GET /v1/records`, `GET /v1/records/{rid}`, `GET /v1/records/{rid}/descendants`, `GET /v1/records/{rid}/explain`, `GET /v1/records/{rid}/lineage`, `GET /v1/records/{rid}/history`, `GET /v1/records/{rid}/verdicts`.
- **Embeddings, search and the index:** `POST /v1/embeddings`, `POST /v1/search`, `POST /v1/ann-index`.
- **Retract, supersede, quarantine, release, relabel, erase:** `POST /v1/retract`, `POST /v1/supersede`, `POST /v1/parts/retract`, `POST /v1/parts/supersede`, `POST /v1/quarantine`, `POST /v1/release`, `POST /v1/relabel`, `POST /v1/erase`.
- **Holds:** `POST /v1/holds`, `GET /v1/holds`, `GET /v1/holds/{hold_id}`, `POST /v1/holds/{hold_id}/release`.
- **Events, answers and audit:** `GET /v1/events`, `POST /v1/answers`, `GET /v1/audit/answers`.
- **The DSR target (its own published contract, `dsr-openapi.json`):** `POST /v1/dsr/erasure`, `POST /v1/dsr/access`, `GET /v1/dsr/pending`.

**Beta** (33 routes):

- **Memory:** `POST /v1/memory/add`, `POST /v1/memory/search`, `GET /v1/memory/users/{user_id}`, `POST /v1/memory/delete`, `POST /v1/memory/users/{user_id}/delete`, `GET /v1/memory/{memory_id}/history`, `POST /v1/memory/{memory_id}`, `POST /v1/memory/users/{user_id}/forget`.
- **Re-answer, grounding, approvals and the answer cache:** `GET /v1/followups`, `POST /v1/followups/{answer_id}/reanswer`, `GET /v1/answers/ungrounded`, `POST /v1/answers/{answer_id}/grounding`, `POST /v1/answers/{answer_id}/approve`, `POST /v1/answers/{answer_id}/revoke-approval`, `GET /v1/approvals`, `POST /v1/cache/store`, `POST /v1/cache/lookup`.
- **Replay:** `GET /v1/rederive`, `POST /v1/rederive/{record_id}`.
- **Retention and PII detection:** `GET /v1/expiring`, `POST /v1/retention/requirements`, `GET /v1/retention/requirements`, `POST /v1/retention/requirements/{requirement_id}/retire`, `POST /v1/retention/complete`, `GET /v1/pii/candidates`, `POST /v1/pii/promote`, `POST /v1/pii/dismiss`.
- **Webhook dead letters:** `GET /v1/webhooks/dead-letters`, `POST /v1/webhooks/dead-letters`, `POST /v1/webhooks/dead-letters/replay`, `DELETE /v1/webhooks/dead-letters`.
- **The Transcend webhook (a vendor-shaped route, mounted only with `RECEIPTDB_TRANSCEND_SOMBRA_URL`, outside the OpenAPI document):** `POST /v1/dsr/transcend`.
- **The support bundle (the deployment's credential only):** `GET /v1/support-bundle`.

`/mcp` (the MCP server) and every Enterprise route are beta. The routes FastAPI serves for the document itself
(`/openapi.json`, `/docs`, `/redoc`) have no tier: `/openapi.json` is always there, the two pages are an operator's
switch (`RECEIPTDB_API_DOCS`, in either edition; `off` also puts `/openapi.json` behind the API's key).

## Clients and adapters

- **Python `ReceiptClient` and the TypeScript `ReceiptClient`:** each method's tier is its route's. The methods for
  sources, records, embeddings, search, the index, retract, supersede, quarantine, release, relabel, erase, holds,
  events, answers and the DSR target are stable; memory, re-answer, grounding, approvals, the cache, replay,
  retention, PII, the webhook dead letters and the Enterprise routes are beta.
- **`Ledger` (the Python library):** the methods behind the stable routes are stable
  (`active_model`, `audit_answers`, `close`, `connect`, `create_ann_index`, `derive`, `derive_many`, `descendants`, `dsr_request`, `dsr_requests`, `embed`, `embed_many`, `erase`, `events`, `explain`, `get`, `history`, `hold`, `holds`, `init_schema`, `lineage`, `list_records`, `place_hold`, `prune_index`, `put_embedding`, `put_source`, `put_source_ref`, `put_sources`, `quarantine`, `record_answer`, `relabel`, `release`, `release_hold`, `retract`, `retract_ids`, `retract_parts`, `search`, `search_hybrid`, `search_vector`, `set_active_model`, `stats`, `supersede`, `supersede_ids`, `supersede_parts`, `verdicts`); the ones behind beta routes are beta
  (`apply_retention`, `approval`, `approvals`, `approve_answer`, `archive_events`, `backfill`, `cached_answer`, `check_grounding`, `claim_askers`, `complete_deferred_erasures`, `complete_rederive`, `cutover`, `dismiss_detection`, `expiring`, `followups`, `mark_content_sealed`, `pending_rederive`, `pii_scan`, `place_retention_requirement`, `promote_candidate`, `reanswer`, `reanswer_followups`, `rederive`, `rescreen`, `retention_requirement`, `retention_requirements`, `retire_for_search`, `retire_retention_requirement`, `revoke_approval`, `run_grounding`, `seal_vectors`, `store_grounding`, `subject_candidates`, `ungrounded_answers`); its other public methods are the server's and the command line's
  internal API, not a contract.
- **Adapters:** the LangChain and LlamaIndex vector stores are stable; the Haystack document store and retrievers,
  the Semantic Kernel vector-store connector, the LangGraph store and the Claude components
  (`receiptdb.integrations.anthropic`) are beta.
- **MCP tools** (`search`, `explain`, `record_answer`, `impact_of_retracting`, `retract_source`): beta, with the
  MCP server.
- **Webhook deliveries** (the Standard Webhooks envelope and the lifecycle operations it carries): beta, because the
  event payload's fields still grow with the operations.

## Commands

- **Stable:** `receipt audit`, `receipt completion`, `receipt config`, `receipt dsr`, `receipt embed-model`, `receipt erase`, `receipt events`, `receipt explain`, `receipt hold`, `receipt impact`, `receipt index`, `receipt ingest`, `receipt migrate`, `receipt relabel`, `receipt release`, `receipt retract`, `receipt search`, `receipt serve`, `receipt status`, `receipt verify-erasure`.
- **Beta:** `receipt answers`, `receipt approvals`, `receipt approve`, `receipt archive-events`, `receipt ask`, `receipt feed`, `receipt follow-up`, `receipt hashes`, `receipt import`, `receipt ledger`, `receipt mcp`, `receipt pii`, `receipt retention`, `receipt support-bundle`, `receipt verify-receipt`, `receipt webhook`; every `receipt-ee` command.

One tier per feature: a route, its command and its `Ledger` methods share one (the index and the DSR target are
stable as wholes; memory, approvals and retention beta as wholes).

## Settings

Settings aren't tiered one by one: a setting follows the feature it configures ([configuration.md](configuration.md)
marks the Enterprise ones), and renaming or removing a setting a stable feature reads is a breaking change under
the policy.

## Versioning and deprecation

How ReceiptDB's version numbers promise what they promise, and how a stable thing leaves.

### Semantic versioning

Releases are numbered `MAJOR.MINOR.PATCH` ([semver.org](https://semver.org/)).

- **A patch release** (1.4.1) fixes bugs. Nothing stable changes shape.
- **A minor release** (1.5.0) adds. Everything stable that worked in 1.4 works the same in 1.5. A minor may change
  beta things, with a note in the CHANGELOG, and may deprecate stable ones (below).
- **A major release** (2.0.0) is the only one that removes or incompatibly changes a stable thing, and only what a
  minor release had already deprecated.

A security fix may change a stable behaviour within a minor only when there is no safe fix without it; the release
is then a patch, its **Security** entry in the CHANGELOG names the behaviour that changed and why, and so does the
advisory ([SECURITY.md](../SECURITY.md)).

When releases come, what a release candidate promises and how long each release gets fixes is
[releases.md](releases.md); the security windows are [SECURITY.md](../SECURITY.md#supported-versions)'s. This page
repeats neither.

### What counts as a breaking change to a stable thing

A change is breaking when code or an operation that worked against the last release can stop working or change its
meaning without the caller changing anything. For each part of the stable surface:

| Surface | Breaking (only in a major) | Allowed in a minor |
|---|---|---|
| **HTTP route** | Removing a route; removing or renaming a request field or query parameter; making an optional one required or adding a required one; narrowing the values accepted; removing or renaming a response field, or changing its type or meaning; a different status code for an outcome that already had one; a key needing a scope it didn't need | A new route; a new optional request field or query parameter; a new field in a response; a new value in a response field the reference documents as open |
| **Client method** (Python and TypeScript) | Removing or renaming a method or parameter; reordering positional parameters; a default that changes what an existing call does; a different exception or error class for a case that had one | A new method; a new optional (keyword) parameter |
| **CLI command** | Removing a command or flag; changing what a flag means; a different exit code for a case that had one; changing or removing a field of the JSON a command prints with `--json` | A new command or flag; a new field in `--json`; a change to the wording of the human-readable output |
| **Setting** | Removing or renaming a setting a stable feature reads; a changed default that makes an existing deployment behave differently | A new setting whose default keeps today's behaviour |
| **Webhook payload** | Today deliveries are [beta](#clients-and-adapters), so they may change in a minor with a CHANGELOG note; once stable, the route rules above apply to the envelope and each event's fields | (as for a route's response) |

Callers must tolerate what a minor adds: ignore response fields you don't know, and don't depend on the order of
fields or on the text of an error message. The server is strict the other way where a dropped field would be
dangerous: the lifecycle requests (retract, supersede, quarantine, erase and the parts routes), a search `policy` and
the bodies that carry one (search, memory search and the cache lookup) refuse a field they don't know with a 422 that
names it, so a misspelt `dry_run` never commits and a misspelt filter, or a misspelt `policy`, never searches
unfiltered. The stable routes' OpenAPI document is frozen in
[openapi-stable.json](openapi-stable.json) and checked in CI, so a change to one of them can't be made by accident.

### How a stable thing is deprecated

Nothing is deprecated today. When something is, the release that announces it (a minor, say 1.6.0), at least one
minor release before the major that removes it (2.0.0):

1. **Keeps it working, unchanged.** A deprecated route, method, command or setting behaves as before until the major.
2. **Warns at runtime, once per process.** The Python package raises a `ReceiptDeprecationWarning` (a
   `DeprecationWarning` of the project's own, `receiptdb.stability.ReceiptDeprecationWarning`) naming what is
   deprecated, since when, when it goes and what replaces it, and the server writes the same message once to its log
   at `WARNING`, on the `receiptdb.deprecation` logger, which `RECEIPTDB_LOG_LEVEL=info` (the default) shows. A hot
   route warns once, not per request. The log line is the channel an operator sees by default: Python's default
   filters hide a `DeprecationWarning` raised from library code (a test run shows it), so to see the warning in your
   own program run `python -W default::receiptdb.stability.ReceiptDeprecationWarning your_app.py`.
3. **Marks it where you read the reference.** An OpenAPI operation carries `deprecated: true` with
   `x-deprecated-since` and `x-removal`; a command's description in `receipt --help` ends `[deprecated since 1.6.0]`.
4. **Lists it in the CHANGELOG** under **Deprecated**, in the announcing release, naming the thing and its
   replacement; and removal is listed under **Changed** in the major, with the upgrade step.

**The notice.** A deprecated thing works unchanged in every later 1.x release, so the notice is not one minor's
six to eight weeks: the removal is announced at least two minor releases and never less than three months before
the major that makes it, and the last 1.x minor gets security fixes until
12 months after 2.0.0 ships ([SECURITY.md](../SECURITY.md#supported-versions)), so a deployment that can't move yet
has that whole window.

Filter the warning with the standard tools, by its class and without silencing other libraries' warnings
(`warnings.filterwarnings("ignore", category=ReceiptDeprecationWarning)`), or make it fail your own test run to find
every use before the major (`python -W error::receiptdb.stability.ReceiptDeprecationWarning -m pytest`). The
TypeScript client has no runtime warning of its own: its notice is the route's OpenAPI mark and the CHANGELOG entry.

### How a change moves

A route or command enters as experimental (after the release candidate's freeze) or beta, and is promoted to
stable in a minor release by a CHANGELOG entry and, for a route, a regenerated `openapi-stable.json`. A stable thing leaves only
through the deprecation the policy describes. The tiers themselves live in one place in the source
(`receiptdb/stability.py`), and the test suite fails on a route, command, adapter or tool that has none, and on a
list on this page that disagrees with it.

### For contributors

A deprecation is declared in `receiptdb/stability.py` (`deprecate_route`, `deprecate_command`, `deprecated`) and is
announced in the same change: the test suite fails when a registered deprecation has no line naming it under a
CHANGELOG `### Deprecated` heading, and `scripts/check-openapi-stable.py` names a deprecation of a stable route as a
change to the frozen document, which has to be regenerated on purpose (`--write`).
