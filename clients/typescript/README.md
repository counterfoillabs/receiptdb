# @receiptdb/client

The TypeScript client for the ReceiptDB HTTP API: typed, dependency-free, and for Node 22 or later (it uses the
built-in `fetch`). It calls every route a client uses; the server is `receipt serve` (`pip install 'receiptdb[server]'`).

## Install

```bash
npm install @receiptdb/client@next          # the release candidate; from 1.0.0, npm install @receiptdb/client
npm install ./receiptdb-client-X.Y.Z.tgz    # or the tarball attached to each GitHub release
```

Use the client release that matches your server's version.

## Usage

```ts
import { ReceiptClient } from "@receiptdb/client";

const rdb = new ReceiptClient({ baseUrl: "http://127.0.0.1:8321", apiKey: process.env.RECEIPTDB_API_KEY });
const src = await rdb.putSource({ uri: "https://wiki/policy", text, labels: { trust: "verified", license: "internal" } });
const [chunk] = await rdb.deriveMany([{ kind: "chunk", payload: text, inputs: [src], transform: "split@1" }]);
await rdb.putEmbeddings("my-model@1", [{ recordId: chunk, vector }]);
const hits = await rdb.search({ vector: q, model: "my-model@1", policy: { commercialUse: true } });
const impact = await rdb.retract({ uri: "https://wiki/policy", reason: "superseded", dryRun: true });
```

Options: `timeoutMs` (default 30000; 0 waits for ever), `fetch` (your own implementation) and, with Enterprise,
`tenant`. Every route, its scope and its body: `docs/http-api.md` in the repository.

## Errors

- `ReceiptError`: every failure. `status` is the HTTP status, `code` the server's error type (for example
  `TaintedInputError`); an answer that isn't the API's JSON (a proxy's error page) has the code `HTTP<status>` and the
  start of the body in `body`.
- `ReceiptTimeoutError` (code `Timeout`): no answer within `timeoutMs`. The request may still have been carried out.
- `ReceiptConnectionError` (code `ConnectionError`): the server couldn't be reached; the cause is in `cause`.

The last two are subclasses of `ReceiptError`, so one `catch (e) { if (e instanceof ReceiptError) … }` handles all three.

A 503 after a lost connection may follow a commit: the operation may be done though the server answered "retry
shortly" (and a `ReceiptTimeoutError` may follow one too). This holds for every lifecycle write, and retrying one is
safe: a retried `retract`, `supersede`, `quarantine` or `release` finds nothing left to change and lists no records; a
retried `relabel` rewrites its scope again, the same labels (idempotent in effect), and logs a second event; a retried
`erase` answers a certificate with no records and `alreadyErased`, the erasure that happened (its event in `events()`,
its certificate's ID, when, and what it erased). Only the erasure has that pointer. A retried `recordAnswer` may record
the answer twice: each call is its own record.

## Tests

```bash
npm ci
npm run build && node --test dist/test/offline.test.js   # the client's own behaviour, against a stub fetch
make test-ts     # from the repository root: a server on a scratch schema, then npm test (every test)
```

`npm test` runs every test, the end-to-end ones against the server at `RECEIPTDB_URL` with `RECEIPTDB_API_KEY`.
