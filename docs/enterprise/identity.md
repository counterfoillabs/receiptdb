# Identity: SCIM, single sign-on and groups

For whoever connects ReceiptDB Enterprise to an identity provider: provisioning users and groups over SCIM,
signing in with OIDC (and SAML through a broker), and taking users' groups from SpiceDB or OpenFGA.

## Identity sync (SCIM 2.0)

Set `RECEIPTDB_SCIM_TOKEN`, then point your identity provider's SCIM provisioning at `https://<host>/scim/v2`, using that token as the bearer token.

- **Supported operations:** list with `eq` filters and paging, create, get, PUT, PATCH (`add`, `replace`, `remove`, including `members[value eq "…"]`) and delete, for Users and Groups. Okta and Entra ID PATCH styles both work (**in Entra's attribute mappings, change the source of `externalId` from `mailNickname`, the default, to `objectId`**: sign-in matches the token's `oid` against `externalId` when `RECEIPTDB_OIDC_MATCH=oid`, and the default maps something else, so nobody would match), and nested groups resolve transitively. A PUT or PATCH is checked whole before anything is applied and applied in one transaction, so a refused request changes nothing.
- **Attributes are checked.** `userName` is unique case-insensitively (409 `uniqueness`; RFC 7643 treats it so, and sign-in matches it so). A wrong type or an attribute over 512 characters is a 400 `invalidValue`, as is `emails` beyond 20 entries; `active` may be a boolean or Entra's `"True"`/`"False"`.
- **A group's emails.** A Group may carry `emails`, like a User (not in SCIM's core Group schema: Entra sends them when the group's `mail` is mapped to them). They decide nothing about who is in the group; the connectors resolve a Google group's email by them ([Groups from the sources](connectors/README.md#groups-from-the-sources)).
- **Principals.** Users become `user:<userName>`, and every group they belong to becomes `group:id:<externalId>`: the identity provider's own ID for the group (the Entra object ID, the Okta group ID; the `id` ReceiptDB assigned when the provider sent none), never its name. Write `readers` labels by name, `["group:finance"]`: the name is looked up in the directory as the label is written and stored as the ID, so renaming the group in the identity provider changes nobody's access, and a new group given an old name inherits none. A name no group holds is kept as written and matches only a caller who asserts it; once a group with that name is provisioned, `receipt-ee groups migrate` gives the label to it (an admin's step, never automatic). A name two groups hold is refused with the IDs to choose from. `explain`, lineage and the explorer show the names (`GET /v1/principals/names` gives them for the IDs). Callers naming a group in `principals` hold its ID too. A display name beginning `id:` never stands for its group as a name, since it would read as another group's ID.
- **A group's ID is fixed.** An `externalId`, once the provider has sent it, can't change (400 `mutability`): it is the principal every label names. No two groups share one (409 `uniqueness`). A group created without one is keyed by ReceiptDB's `id` until the provider first sends one; then its labels and bound keys move to the new ID in the same transaction.
- **Searching as a user.** Pass `"policy": {"user": "alice@acme.com"}` and ReceiptDB resolves her principals from the directory at query time (her groups from the authorization engine instead, when one is configured, [below](#groups-from-spicedb-or-openfga)). So when the identity provider removes her from a group or deactivates her, her access changes on the next query, with no re-indexing.
- **Fail closed.** Deactivated and unknown users resolve to no principals, so they see only unrestricted data.
- **Names are free.** Two groups may share a display name, as they may in the identity provider, and a group may take a name a deleted group held: with IDs as principals, neither moves any access.
- **One directory per tenant.** `RECEIPTDB_SCIM_TOKEN` provisions the default schema's directory. Each tenant has its own, provisioned with its own token (`receipt-ee scim-token create --tenant acme`; in the identity provider, one SCIM app per tenant, each assigned that tenant's people and groups). A tenant resolves users only in its own directory, so two tenants' `group:finance` are different groups, and a user provisioned in one tenant is unknown in another.

## Single sign-on (OIDC)

```bash
export RECEIPTDB_OIDC_ISSUER=https://acme.okta.com/oauth2/default
export RECEIPTDB_OIDC_CLIENT_ID=<SPA client id>        # register redirect URI https://<host>/ui
export RECEIPTDB_OIDC_ADMIN_GROUPS=receiptdb-admins
export RECEIPTDB_OIDC_WRITE_GROUPS=receiptdb-writers
export RECEIPTDB_OIDC_AUDIT_GROUPS=receiptdb-auditors   # optional; everyone gets read
```

- **Tokens.** The API accepts OIDC ID tokens (or access tokens, via `RECEIPTDB_OIDC_AUDIENCE`) as bearer tokens. They're verified against the provider's published keys: signature, issuer, audience and expiry, with the key set cached and refreshed on unknown key IDs, at most once every 30 seconds. If the provider can't be reached and no keys are cached, sign-ins get a 503 with `Retry-After` until it can; cached keys are trusted for at most a day without a successful refresh.
- **Identity comes from the SCIM directory.** Principals come from the directory (or, for groups, from the authorization engine when one is configured), not the token, so groups stay authoritative. A user not provisioned, or deactivated there, is refused even with a valid token.
- **Users always search as themselves.** Client-supplied `principals`, `user` and `bypass_acl` are ignored. Only the `admin` scope may still bypass access checks explicitly.
- **Scopes.** Every user gets `read`, and directory groups grant `write`, `admin` or `audit`: name them as `id:<externalId>` (`RECEIPTDB_OIDC_ADMIN_GROUPS=id:3f2a…`), or by display name, which a group renamed to that name in the identity provider then matches, taking the scope. The server logs each scope given by name at every start with the ID form to write, and `receipt config check` warns of it. In the default directory, `admin` is the deployment's: it manages every tenant's keys, SCIM tokens and webhooks (`/v1/tenants`, the [explorer's Tenants screen](explorer.md)), so put only operators in that group.
- **Which tenant.** A signed-in user works in the tenant whose directory provisions them: with one SCIM app per tenant in the identity provider, a person assigned to tenant `acme`'s app signs in to `acme`, with `acme`'s groups, and searches `acme`'s data. Nothing to configure. Someone provisioned in several directories (the default schema's directory is called `default`) chooses with the `X-ReceiptDB-Tenant` header; without it the API answers 409 with the tenants to choose from, and the explorer asks. `RECEIPTDB_OIDC_TENANT_CLAIM` names a token claim that makes the choice instead (and is then required). Neither ever admits someone to a tenant whose directory doesn't hold them, and admin, write and audit groups count in the chosen tenant only. A tenant's signed-in users are metered and held to its quotas like its keys.
- **Side by side with keys.** Scoped `rdb_` keys keep working for services.
- **Explorer.** The explorer shows "Sign in with SSO": authorisation code with PKCE, directly against the provider, which must allow the SPA redirect URI.
- **Status.** Token verification is tested against a mock identity provider with real RS256 keys. The browser sign-in flow follows OAuth 2.1 PKCE and **has run against a live Entra tenant** (2026-10-07 and again 2026-10-09,
  [evidence](../validation/README.md)), refusals of a deactivated and an unprovisioned user included, and a fresh process fetching Entra's signing keys; SCIM provisioning from Entra has run live too, users and groups, nested groups included (2026-10-16; a removal arrives with Entra's next provisioning cycle, about 40 minutes at most); **not yet against Okta**.

### SAML-only identity providers

ReceiptDB speaks OIDC, not SAML, on purpose: SAML means XML signature validation, a long-running source of authentication bypasses (for example [CVE-2024-45409](https://nvd.nist.gov/vuln/detail/CVE-2024-45409) in ruby-saml and [CVE-2025-25291/25292](https://github.blog/security/sign-in-as-anyone-bypassing-saml-sso-authentication-with-parser-differentials/)), and it is better handled by software whose whole job it is.

- **Okta and Entra ID** already offer OIDC for the same users and groups: register ReceiptDB as an OIDC app there, even if your other apps use SAML.
- **SAML-only providers** (AD FS, Shibboleth, older PingFederate setups): put an identity broker in front and have ReceiptDB trust the broker. [Keycloak](https://www.keycloak.org/docs/latest/server_admin/#_identity_broker) (SAML identity provider → OIDC client) and [Dex](https://dexidp.io/docs/connectors/saml/) both do this. Set `RECEIPTDB_OIDC_ISSUER` to the broker's issuer.
- **Groups still come from SCIM** (or the authorization engine), not from the broker's token, so group membership stays authoritative whichever route sign-in takes.

## Groups from SpiceDB or OpenFGA

If you keep who belongs to what in an authorization engine, ReceiptDB can ask it for a user's groups instead of keeping
them in the SCIM directory:

```bash
export RECEIPTDB_AUTHZ_ENGINE=spicedb                  # or openfga
export RECEIPTDB_AUTHZ_URL=https://spicedb.internal:8443   # SpiceDB's HTTP API (serve --http-enabled)
export RECEIPTDB_AUTHZ_TOKEN=...                       # its preshared key (an OpenFGA API token for openfga)
export RECEIPTDB_AUTHZ_USER_ID=external_id             # users are the identity provider's IDs in SpiceDB
export RECEIPTDB_AUTHZ_GROUP_RELATION=member           # the relation or permission a member holds on a group
# OpenFGA also needs RECEIPTDB_AUTHZ_STORE (and optionally RECEIPTDB_AUTHZ_MODEL)
```

- **What's asked.** For a user, every object of type `group` (`RECEIPTDB_AUTHZ_GROUP_TYPE`) on which `user:<id>`
  (`RECEIPTDB_AUTHZ_USER_TYPE`) holds the relation: SpiceDB's LookupResources, OpenFGA's ListObjects, so nested groups
  and computed permissions count as the engine computes them. Each becomes the principal `group:id:<object id>`, and
  these replace the directory's groups; the user's `user:` and `domain:` principals stay. A SpiceDB result that depends
  on a caveat's context is left out, since ReceiptDB has no context to give it.
- **Who the user is still comes from the directory.** Sign-in and a policy's `user` find the user in the SCIM directory
  as before: an unknown or deactivated user resolves to no principals and the engine isn't asked, and a user signs in to
  the tenant whose directory holds them. The engine knows the user by their `userName` (an email, lowercased) or, with
  `RECEIPTDB_AUTHZ_USER_ID=external_id`, by the directory's `externalId` (the Entra object ID, the Okta user ID). A SpiceDB
  object ID holds only letters, digits and `/_|-=+`, so neither an email nor a dotted name can be one: with SpiceDB use
  `external_id` unless user names are plain. A user whose ID the engine can't hold is never asked about and holds no
  groups (counted `no_id`, warned once; `receipt config check` says so before deployment).
- **Labels name the engine's groups by ID**, `"readers": ["group:id:finance"]` for the SpiceDB object `group:finance`. A
  readers label naming a group by name is still resolved through the directory (above), so it matches an engine user only
  if your engine uses the identity provider's group IDs. A connector can also take each document's readers from the
  engine, with the engine's change feed relabelling them ([A document's readers from the engine](engine-readers.md)).
- **Revocation.** Each process keeps a user's answer for `RECEIPTDB_AUTHZ_CACHE_SECONDS` (default 10): a membership
  removed in the engine stops working within that. SpiceDB is asked fully consistent and OpenFGA at its higher
  consistency, so the cache is the only delay ReceiptDB adds.
- **Fail closed.** If the engine can't be reached, refuses (a wrong token, an unknown type or relation) or answers what
  can't be read, the user holds no groups for that request: they see unrestricted data and what names them, and the
  request doesn't fail. It is logged when it starts and when it stops, and counted in `receiptdb_authz_lookups_total`
  (`outcome="error"`); a failure isn't cached, so the next request asks again. OpenFGA caps how many objects ListObjects
  returns (1000 by default): a user in more groups holds fewer, never more.
- **Scopes and names.** SSO's `RECEIPTDB_OIDC_ADMIN_GROUPS` (and write, audit) match the engine's groups as
  `id:<object id>`; a group named by display name there matches nobody once an engine is set (`receipt config check`
  warns). `explain`, lineage and the explorer show a `group:id:` principal the directory doesn't hold as its ID marked
  as the engine's (`group:finance (SpiceDB)`), whether the engine or a connector wrote it, and by the directory's name
  where the directory holds a group with that ID.
- **Keys are unchanged.** A key bound to principals reads as them and the engine is never asked; an unbound key asserting
  principals is trusted as before.
- **One engine per deployment.** Every tenant's users are asked about in the same engine by the same IDs; a group's ID
  means something only in the tenant whose labels name it.
- **Status.** Tested against SpiceDB 1.56 and OpenFGA 1.21 (local containers, in CI): nesting, a removed membership
  within the cache's lifetime, the engine down or refusing, sign-in, scopes and keys. Not yet run against AuthZed's or
  Auth0 FGA's hosted services.
