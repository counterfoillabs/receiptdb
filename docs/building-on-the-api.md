# Building on the API

For anyone putting something of their own on top of a ReceiptDB server: a dashboard, an internal tool, a review
screen, a service, an agent. Everything ReceiptDB's own commands and integrations do goes through the same HTTP
routes you can call ([http-api.md](http-api.md) lists every one with its scope and body).

## The key lives on a server, never in a browser

Community has one API key (`RECEIPTDB_API_KEY`, [configuration.md](configuration.md)). It is a bearer key sent in the
`Authorization` header, and it has every scope (`read`, `write`, `audit`, `admin`) over the default schema
([http-api.md](http-api.md)). There are no per-user logins and no read-only keys in Community. Whoever holds the key
can write, retract and erase.

So a browser page must not hold it: anything in a page's script, storage or network tab belongs to whoever opens the
page. A user interface needs a backend of its own that holds the key, authenticates its own users (that user layer is
yours to build, since Community's key identifies a deployment, not a person) and calls ReceiptDB on their behalf,
passing on only what that user may do. Scoped keys, per-user identity (SSO) and per-tenant keys are
[Enterprise](enterprise/README.md).

## Calling from another origin

The server sets no cross-origin headers by default: a page served from `https://app.example.com` cannot read the
responses of an API on another origin, which is the right default for a key that must not be in a page. Where a page
of yours calls the API from another origin (a backend you front with a proxy needs none of this), list the origin:

```bash
RECEIPTDB_CORS_ORIGINS=https://app.example.com,https://tools.example.com
```

- The setting is a comma-separated list of origins ([configuration.md](configuration.md)), each written
  `scheme://host[:port]` with an `http` or `https` scheme and nothing after it: no path, no trailing slash, no query.
  The scheme and host are lowercased and a default port (`:443` on https, `:80` on http) is dropped; any other form is
  refused at start, and by `receipt config check`, with one line naming the item. Unset, the default, the
  server answers with no `Access-Control-*` header at all.
- A listed origin gets its preflight answered and the `Access-Control-Allow-Origin` header on its responses, including
  a 401, 413 or 503, so the browser can show the error. Another origin gets no header. Credentials (cookies) are not
  allowed: the API takes a bearer header only. The allowed request headers are `Authorization`, `Content-Type`,
  `X-Request-ID` and, in Enterprise, `X-ReceiptDB-Tenant`. The response headers a page may read are `X-Request-ID`
  (quote it in a support request) and `Retry-After` (on the 503 when the server is busy and the 409 of a cascade in
  flight).
- `*` is refused at start, with one line, when `RECEIPTDB_API_KEY` is set or Enterprise authentication is installed
  (`receipt config check` reports it too). It is accepted only on a server with neither, which `receipt serve` runs
  beyond `localhost` only with `RECEIPTDB_ALLOW_UNAUTHENTICATED=1`.
- Listing an origin lets a page there *try* to call the API; the call still needs the key. Do not hand the key to that
  page to make it work.

## The OpenAPI document and the interactive docs

A running server serves its own description of every route:

- `/openapi.json`, the OpenAPI document, to generate a client in any language;
- `/docs` (Swagger UI) and `/redoc`, interactive pages for trying a route. `/docs` loads its scripts from a CDN, so it
  needs the browser to reach one.

In Community all three answer without a key, so block them at the load balancer if the API is reachable from outside
your network ([ops/security.md](ops/security.md#security-hardening)). Enterprise with the explorer licensed turns `/docs` and `/redoc` off
unless `RECEIPTDB_API_DOCS=on`, and `/openapi.json` then needs a key with `read`.

## Clients

- **Python:** `pip install 'receiptdb[client]'`, then `from receiptdb.client import ReceiptClient`
  (`receiptdb/client.py`): the same methods as the routes, such as `put_source`, `derive_many`, `search`, `retract`,
  `erase` and `events`. Errors raise `ApiError`.
- **TypeScript:** `@receiptdb/client`, for Node 22 or later with no dependencies (`clients/typescript/README.md` in
  the repository: install, usage and its errors), on npm as `@receiptdb/client@next` while 1.0.0 is a release candidate. Server-side only, for the reason
  above; a browser build would hold the key.
- Use the client release that matches your server.

## An agent: the MCP server

`/mcp` serves ReceiptDB's tools to any MCP client over streamable HTTP, authenticated like the other routes and
active when `RECEIPTDB_EMBED_MODEL` gives the server an embedder; `receipt mcp` runs the same tools over stdio
([http-api.md](http-api.md), the `/mcp` routes; [getting-started.md](getting-started.md#5-connect-your-agent)).

## A live view: poll the events cursor

There is no push feed, no websocket and no server-sent events. To keep a screen current, poll `GET /v1/events` (scope
`audit`) with the cursor it gives you:

1. Start with `after=0`, or the last `next_after` you stored.
2. The answer is `{"events": [...], "next_after": N}`. Call again with `after=N`; with nothing new, `next_after` is
   the `after` you sent.
3. `limit` (default 100) sets the page size; `ops` is a comma-separated list of operations, or `all` for every one
   (the default is the lifecycle operations: retract, supersede, quarantine, erase and the like, and `feed_fork`,
   the change feed forking after a crash, failover, restore or PostgreSQL restart: [backup-restore.md](ops/backup-restore.md#the-change-feed-after-a-restore)).

The Python client has it as `ReceiptClient.events(after, limit, ops)`. Poll from your backend and hand your page what
it needs; to be told rather than to ask, configure a webhook endpoint (`RECEIPTDB_WEBHOOK_URL`, [configuration.md](configuration.md)), which
signs and retries deliveries to a receiver of yours.

## What is stable

Every route, command, client method, adapter and MCP tool is in one of three tiers, written where you meet it:
`x-stability` on each operation in `/openapi.json`, a `Tier` column in [http-api.md](http-api.md), `[beta]` in
`receipt --help`. [stability.md](stability.md) lists them: the core routes (sources, records, embeddings, search,
retract, supersede, quarantine, release, relabel, erase, holds, events, answers, audit and the DSR target), the two
clients' methods for them, the LangChain and LlamaIndex stores and the everyday commands are **stable** from 1.0.0,
with their OpenAPI document frozen in [openapi-stable.json](openapi-stable.json) and checked in CI (the set of stable
operations, their request shapes and their response shapes); memory, re-answer,
grounding, approvals, replay, retention, PII, the MCP server, the Haystack and Semantic Kernel adapters and everything
Enterprise are **beta**. Build on the stable list and expect the rest to move. What a release may change, and how a stable thing is
deprecated first, is in [stability.md](stability.md#versioning-and-deprecation).

## What is not in Community

The provenance explorer (`/ui`) is Enterprise ([enterprise/explorer.md](enterprise/explorer.md)); Community ships no user interface. The
API is the same one the explorer uses, and nothing in it is held back to make a user interface harder to build.
