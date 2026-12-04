# Stability tiers

What you can build on and how it may change. Every part of ReceiptDB's public surface is in one of three tiers,
and the tier is written where you meet it: `x-stability` on every operation in the
OpenAPI document (`/openapi.json`), a `Tier` column in [http-api.md](http-api.md), `[beta]` after a command's
description in `receipt --help` and in [cli.md](cli.md), and a line in each adapter's and client's docstring. The
rules of each tier, what counts as a breaking change and what a deprecation looks like are in
[versioning.md](versioning.md); this page says which tier each thing is in.

| Tier | What it means from 1.0.0 |
|---|---|
| **stable** | Semantic versioning: no breaking change within 1.x. A removal or an incompatible change is announced one minor release ahead, with a runtime warning, and lands in the next major. The stable routes' OpenAPI document is frozen in [openapi-stable.json](openapi-stable.json) and checked in CI (`scripts/check-openapi-stable.py`), so it can't drift by accident. |
| **beta** | May change in a minor release. Every change is in the CHANGELOG under that release, with the upgrade step if there is one. |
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

## How a change moves

A route or command enters as experimental (after the release candidate's freeze) or beta, and is promoted to
stable in a minor release by a CHANGELOG entry and a regenerated `openapi-stable.json`. A stable thing leaves only
through the deprecation the policy describes. The tiers themselves live in one place in the source
(`receiptdb/stability.py`), and the test suite fails on a route, command, adapter or tool that has none, and on a
list on this page that disagrees with it.
