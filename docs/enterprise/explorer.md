# Provenance explorer

For anyone using the explorer at `/ui` (Enterprise, `ui`): its screens, who sees each, and how it signs in.


With `ui` licensed, the server serves an explorer at `/ui`. It's a single page that calls the API with the key you enter (or your SSO sign-in), so it works with scoped tenant keys, and shows each screen only to a scope that may use it (`GET /v1/whoami`). It has these views:
- **Records:** ledger totals, and records filtered by kind, status, source or provenance (unknown or known), newest first and a page at a time; chunks, parts and embeddings are left out unless asked for.
- **Record detail:** labels, access, where the content may be sent, validity, status and reason, "Replaced by" for superseded records, the upstream derivation tree, and everything downstream, a page at a time. For an answer, also where its passages were sent (with any egress violation), its grounding, with unsupported sentences highlighted, and its approval (`admin` approves it here; signed in with a key rather than SSO, the approver gives their name).
- **Answers** (`audit`): the audit view, newest first and a page at a time. Invalidated answers show their reason and the status of each source.
- **Impact preview** (`admin`): a dry run of retracting a source, listing what would change and the answers already given, then a confirm step that requires a reason.
- **Review queue** (`read` sees it, `admin` acts): quarantined sources, each with release or reject.
- **Tenants** (`admin`, with `rbac`): each tenant's readiness, fifty tenants a page and a few checks at a time. For the deployment (its API key, or an admin of the default directory) also a tenant's scoped keys and SCIM tokens, created with the secret shown once and revoked, its webhook endpoint, set, rotated or removed, and the tenant itself, disabled, enabled again or, once disabled, removed (two clicks; see [Ending a tenant](tenants.md#ending-a-tenant)). A tenant's own admin sees its tenant's readiness and rotates its webhook secret; it can't issue keys, since a key it minted could be wider than its own binding. Tenants are created with `receipt-ee tenant create` (it runs DDL, which no request does), and a key's label floor is set with `receipt-ee key create --labels-floor`.
- **Holds** (`audit` reads, `admin` acts): legal holds, placed and released with a reason, and retention requirements, added and retired, with a button that completes the deferred erasures now due.
- **Approvals** (`audit` reads, `admin` revokes): approved answers, newest approval first and a page at a time, and those whose approval lapsed.
- **Deliveries** (`admin`): the webhook's dead letters for the caller's schema or tenant, replayed or discarded.

Stored content is rendered as text, never as HTML. A refused action says why beside the button that asked, and every row that opens a record is a link the keyboard reaches. The page's Content-Security-Policy allows scripts and styles from the server only, nothing inline (`script-src 'self'; style-src 'self'`), connections to the server and the identity provider (its issuer, and its token endpoint where that has an origin of its own), and no framing. The key or SSO token is kept in the tab (`sessionStorage`): closing the tab signs out, each tab signs in on its own, and after `RECEIPTDB_UI_IDLE_TIMEOUT` (default 30 minutes) without a click, a key press or a request the explorer forgets it. With the explorer served, `/docs` and `/redoc` are off, since they load Swagger from a CDN onto the origin whose tabs hold the token, and `/openapi.json` needs a key with `read`; [http-api.md](../http-api.md) is the reference, and `RECEIPTDB_API_DOCS=on` brings FastAPI's pages back. A server-side session in an `HttpOnly` cookie is a later step.

![Record detail](../images/explorer-record.png)
![Impact preview](../images/explorer-impact.png)
