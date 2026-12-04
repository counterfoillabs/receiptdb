// The client's own behaviour, against a stub `fetch`: errors, timeouts, and the requests the methods make for routes
// the end-to-end server doesn't serve (Enterprise, memory). No server needed.
import assert from "node:assert/strict";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { test } from "node:test";

import { ReceiptClient, ReceiptConnectionError, ReceiptError, ReceiptTimeoutError } from "../src/index.js";
import type { AnnIndexState } from "../src/index.js";

interface Call { method: string; url: string; headers: Record<string, string>; body: unknown }

/** A client whose `fetch` records each request and answers with `reply(call)`. */
function stub(reply: (c: Call) => Response | Promise<Response>, opts: { timeoutMs?: number; tenant?: string } = {}) {
  const calls: Call[] = [];
  const fetchImpl = (async (url: string, init: RequestInit) => {
    const call = { method: init.method ?? "GET", url, headers: init.headers as Record<string, string>,
                   body: init.body === undefined ? undefined : JSON.parse(init.body as string) };
    calls.push(call);
    return reply(call);
  }) as unknown as typeof fetch;
  const rdb = new ReceiptClient({ baseUrl: "http://rdb.test/", apiKey: "k", fetch: fetchImpl, ...opts });
  return { rdb, calls };
}

const json = (body: unknown, status = 200) =>
  new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });

test("a proxy's HTML error page is a ReceiptError with the status and the body's start", async () => {
  const { rdb } = stub(() => new Response("<html><body>502 Bad Gateway</body></html>", {
    status: 502, headers: { "content-type": "text/html" } }));
  await assert.rejects(rdb.status(), (e: unknown) => {
    assert.ok(e instanceof ReceiptError);
    assert.equal(e.status, 502);
    assert.equal(e.code, "HTTP502");
    assert.match(e.message, /isn't JSON \(text\/html\)/);
    assert.match(e.body ?? "", /Bad Gateway/);
    return true;
  });
});

test("a success that isn't JSON is InvalidResponse, and the body excerpt is bounded", async () => {
  const { rdb } = stub(() => new Response("x".repeat(10_000), { status: 200 }));
  await assert.rejects(rdb.status(), (e: unknown) =>
    e instanceof ReceiptError && e.code === "InvalidResponse" && e.status === 200 && e.body!.length === 500);
});

test("the API's errors keep their type and detail", async () => {
  const { rdb } = stub(() => json({ error: "TaintedInputError", detail: "input retracted" }, 409));
  await assert.rejects(rdb.derive({ kind: "chunk", payload: "p", inputs: ["x"], transform: "t" }), (e: unknown) =>
    e instanceof ReceiptError && e.status === 409 && e.code === "TaintedInputError" && e.message === "input retracted");
});

test("a request that outlasts timeoutMs is a ReceiptTimeoutError", async () => {
  // Never answers: only the client's signal ends it, as a real fetch does.
  const fetchImpl = ((_url: string, init: RequestInit) => new Promise<Response>((_, reject) => {
    init.signal?.addEventListener("abort", () => reject(init.signal!.reason));
  })) as unknown as typeof fetch;
  const rdb = new ReceiptClient({ baseUrl: "http://rdb.test", fetch: fetchImpl, timeoutMs: 50 });
  const alive = setTimeout(() => {}, 5000);  // a real request's socket keeps the process up; the timeout's timer doesn't
  const started = Date.now();
  await assert.rejects(rdb.health(), (e: unknown) =>
    e instanceof ReceiptTimeoutError && e instanceof ReceiptError && e.code === "Timeout" && e.status === 0);
  assert.ok(Date.now() - started < 2000);
  clearTimeout(alive);
});

test("a body that stalls is a timeout too", async () => {
  const fetchImpl = ((_url: string, init: RequestInit) => Promise.resolve(new Response(new ReadableStream({
    start(controller) {
      controller.enqueue(new TextEncoder().encode('{"ok":'));
      init.signal?.addEventListener("abort", () => controller.error(init.signal!.reason));
    },
  })))) as unknown as typeof fetch;
  const rdb = new ReceiptClient({ baseUrl: "http://rdb.test", fetch: fetchImpl, timeoutMs: 50 });
  const alive = setTimeout(() => {}, 5000);
  await assert.rejects(rdb.health(), ReceiptTimeoutError);
  clearTimeout(alive);
});

test("an unreachable server is a ReceiptConnectionError carrying the cause", async () => {
  const cause = new TypeError("fetch failed");
  const { rdb } = stub(() => { throw cause; });
  await assert.rejects(rdb.health(), (e: unknown) =>
    e instanceof ReceiptConnectionError && e.code === "ConnectionError" && e.cause === cause);
});

test("timeoutMs 0 sends no signal; the tenant option sends the header", async () => {
  let signal: AbortSignal | undefined | null = null;
  const fetchImpl = (async (_url: string, init: RequestInit) => {
    signal = init.signal;
    assert.equal((init.headers as Record<string, string>)["x-receiptdb-tenant"], "acme");
    return json({ ok: true });
  }) as unknown as typeof fetch;
  await new ReceiptClient({ baseUrl: "http://rdb.test", fetch: fetchImpl, timeoutMs: 0, tenant: "acme" }).health();
  assert.equal(signal, undefined);
});

test("readiness: not ready is an answer, other failures are errors", async () => {
  const notReady = { ok: false, detail: "the upgrade hasn't run here", schema_version: 16 };
  assert.deepEqual(await stub(() => json(notReady, 503)).rdb.ready(), notReady);
  const long = { ok: false, reasons: Array.from({ length: 40 }, (_, i) => `component ${i} is older than this release`) };
  assert.deepEqual(await stub(() => json(long, 503)).rdb.tenantReady("acme"), long);  // longer than an error's excerpt
  await assert.rejects(stub(() => json({ error: "HTTPException", detail: "no tenant named 'x'" }, 404)).rdb.tenantReady("x"),
                       (e: unknown) => e instanceof ReceiptError && e.status === 404);
  await assert.rejects(stub(() => new Response("Service Unavailable", { status: 503 })).rdb.ready(),
                       (e: unknown) => e instanceof ReceiptError && e.code === "HTTP503");
});

test("a locked index reads as unknown: needed and index_bytes null, typed", async () => {
  const ann: AnnIndexState = { model: "m", state: "unknown", needed: null, threshold: 10000, index_bytes: null };
  const ready = await stub(() => json({ ok: true, schema_version: 16, ann_index: ann })).rdb.ready();
  assert.deepEqual(ready.ann_index, ann);
  const status = await stub(() => json({ records: {}, active_embedding_model: "m", ann_index: ann, counts: "pending",
                                         records_estimate: null })).rdb.status();
  assert.equal(status.annIndex.state, "unknown");
  assert.equal(status.annIndex.needed, null);
  assert.equal(status.annIndex.index_bytes, null);
});

test("Enterprise: tenant webhooks, principal names and usage", async () => {
  const { rdb, calls } = stub((c) => json(c.url.includes("names") ? { names: { "group:id:1": "group:eng" } }
                                          : { tenant: "a b", secret: "whsec_x", days: 7 }));
  await rdb.setTenantWebhook("a b", { url: "https://hooks.example/x", ops: ["retract"], from: "start" });
  await rdb.tenantWebhook("a b");
  await rdb.rotateTenantWebhook("a b", { keepHours: 2 });
  await rdb.removeTenantWebhook("a b");
  assert.deepEqual(await rdb.principalNames(["group:id:1", "group:id:2"]), { "group:id:1": "group:eng" });
  await rdb.usage({ days: 7 });
  assert.deepEqual(calls.map((c) => [c.method, c.url, c.body]), [
    ["PUT", "http://rdb.test/v1/tenants/a%20b/webhook", { url: "https://hooks.example/x", ops: ["retract"], from: "start" }],
    ["GET", "http://rdb.test/v1/tenants/a%20b/webhook", undefined],
    ["POST", "http://rdb.test/v1/tenants/a%20b/webhook/rotate", { keep_hours: 2, finish: false }],
    ["DELETE", "http://rdb.test/v1/tenants/a%20b/webhook", undefined],
    ["GET", "http://rdb.test/v1/principals/names?principals=group%3Aid%3A1%2Cgroup%3Aid%3A2", undefined],
    ["GET", "http://rdb.test/v1/usage?days=7", undefined],
  ]);
  assert.equal(calls[0].headers.authorization, "Bearer k");
});

test("memory: delete, delete all, and the parameters 0.6 added", async () => {
  const { rdb, calls } = stub(() => json({ changed: 2, results: [], id: "m2" }));
  assert.equal(await rdb.memoryDelete(["m1", "m2"], "wrong"), 2);
  assert.equal(await rdb.memoryDeleteAll("alice@example.com"), 2);
  await rdb.memorySearch({ query: "q", userId: "alice", includeContested: true });
  await rdb.memoryAll("alice", { includeContested: true, principals: ["group:eng"] });
  await rdb.memoryAdd({ messages: "hi", userId: "alice", expiresAt: "2027-01-01T00:00:00Z" });
  await rdb.memoryUpdate("m1", "new", "edited", { expiresAt: "2027-01-01T00:00:00Z" });
  assert.deepEqual(calls.map((c) => [c.method, c.url, c.body]), [
    ["POST", "http://rdb.test/v1/memory/delete", { ids: ["m1", "m2"], reason: "wrong" }],
    ["POST", "http://rdb.test/v1/memory/users/alice%40example.com/delete?reason=deleted", undefined],
    ["POST", "http://rdb.test/v1/memory/search", { query: "q", user_id: "alice", limit: 5, include_contested: true }],
    ["GET", "http://rdb.test/v1/memory/users/alice?principals=group%3Aeng&include_contested=true", undefined],
    ["POST", "http://rdb.test/v1/memory/add", { messages: "hi", user_id: "alice", expires_at: "2027-01-01T00:00:00Z" }],
    ["POST", "http://rdb.test/v1/memory/m1", { text: "new", reason: "edited", expires_at: "2027-01-01T00:00:00Z" }],
  ]);
});

test("dead letters: a page, replay, discard and by hand", async () => {
  const { rdb, calls } = stub(() => json({ dead_letters: [], next_after: null, pending: 3, dead: 4, replaying: 1,
                                          discarded: 2, dead_lettered: 7 }));
  assert.deepEqual(await rdb.webhookDeadLetters(), { deadLetters: [], nextAfter: null, pending: 3, dead: 4 });
  await rdb.webhookDeadLetters({ limit: 100, after: 41 });
  assert.equal(await rdb.replayDeadLetters(), 1);
  assert.equal(await rdb.discardDeadLetters([3, 4]), 2);
  await rdb.deadLetter(7);
  assert.deepEqual(calls.map((c) => [c.method, c.url, c.body]), [
    ["GET", "http://rdb.test/v1/webhooks/dead-letters?", undefined],
    ["GET", "http://rdb.test/v1/webhooks/dead-letters?limit=100&after=41", undefined],
    ["POST", "http://rdb.test/v1/webhooks/dead-letters/replay", { event_ids: null }],
    ["DELETE", "http://rdb.test/v1/webhooks/dead-letters?event_ids=3%2C4", undefined],
    ["POST", "http://rdb.test/v1/webhooks/dead-letters", { event_id: 7 }],
  ]);
});

test("a framework document by its ID: release, the pii methods, and the held documents a derive returns", async () => {
  const held = [{ id: "d1", uri: "wiki://store", reason: "possible prompt injection", held_by: "flagged",
                  meta: { haystack_id: "bad" }, verdicts: [] }];
  const { rdb, calls } = stub((c) => c.url.endsWith("/v1/records/batch")
    ? json(c.body && (c.body as { items: unknown[] }).items.length ? { ids: ["c1"], held } : { ids: [] })
    : c.url.endsWith("/v1/release") ? json({ op: "release", committed: true, records: [], passes: 0 })
    : json({ candidates: [] }));
  const items = [{ kind: "chunk", payload: "p", inputs: ["d1"], transform: "split@1" }];
  assert.deepEqual(await rdb.deriveBatch(items), { ids: ["c1"], held });
  assert.deepEqual(await rdb.deriveBatch([]), { ids: [], held: [] });
  assert.deepEqual(await rdb.deriveMany(items), ["c1"]);
  await rdb.release({ id: "d1", note: "reviewed" });
  await rdb.subjectCandidates({ id: "d1" });
  await rdb.promoteCandidate({ subject: "person:a@example.com", reason: "reviewed", id: "d1" });
  await rdb.dismissDetection({ id: "d1", reason: "a test address", label: "pii" });
  await rdb.subjectCandidates({ since: "2026-10-06" });
  await rdb.dismissDetection({ prefix: "mail://", reason: "a role address", subject: "person:a@example.com" });
  await rdb.dismissDetection({ reason: "a role address", subject: "person:a@example.com", everywhere: true });
  assert.deepEqual(calls.slice(3).map((c) => [c.method, c.url, c.body]), [
    ["POST", "http://rdb.test/v1/release", { id: "d1", note: "reviewed" }],
    ["GET", "http://rdb.test/v1/pii/candidates?id=d1", undefined],
    ["POST", "http://rdb.test/v1/pii/promote", { subject: "person:a@example.com", reason: "reviewed", id: "d1" }],
    ["POST", "http://rdb.test/v1/pii/dismiss", { id: "d1", reason: "a test address", label: "pii" }],
    ["GET", "http://rdb.test/v1/pii/candidates?since=2026-10-06", undefined],
    ["POST", "http://rdb.test/v1/pii/dismiss", { prefix: "mail://", reason: "a role address", subject: "person:a@example.com" }],
    ["POST", "http://rdb.test/v1/pii/dismiss", { reason: "a role address", subject: "person:a@example.com", everywhere: true }],
  ]);
});

test("a 429's Retry-After is the error's retryAfter (ADR-0033)", async () => {
  const { rdb } = stub(() => new Response(JSON.stringify({ detail: "rate limit: at most 1 requests a second" }), {
    status: 429, headers: { "content-type": "application/json", "retry-after": "3" } }));
  await assert.rejects(rdb.status(), (e: unknown) => {
    assert.ok(e instanceof ReceiptError);
    assert.equal(e.status, 429);
    assert.equal(e.retryAfter, 3);
    return true;
  });
  const { rdb: plain } = stub(() => json({ detail: "nope" }, 400));
  await assert.rejects(plain.status(), (e: unknown) => (e as ReceiptError).retryAfter === undefined);
});

test("a completion's certificate carries erasedBefore; one without the field has none (FF-14)", async () => {
  const cert = (id: string, extra: Record<string, unknown>) => ({
    id, erased_at: "2026-10-27T16:00:00Z", reason: "GDPR request", scope: { subject_hash: id }, committed: true, compacted: false,
    records: [{ id: "r1", kind: "source" }], answers: [], held: [], digest: "d", ...extra });
  const { rdb } = stub(() => json({ completed_erasures: [cert("a", { counts: { source: 1 } }),
                                                          cert("b", { counts: {}, erased_before: 1 })] }));
  const [first, second] = await rdb.completeDeferredErasures();
  assert.equal(first.erasedBefore, undefined);
  assert.deepEqual([second.counts, second.records.length, second.erasedBefore], [{}, 1, 1]);
});

test("an impact and a certificate carry the server's seconds (M6-26)", async () => {
  const { rdb } = stub((c) => c.url.endsWith("/v1/erase")
    ? json({ id: "c", erased_at: "2026-11-02T10:00:00Z", reason: "GDPR request", scope: {}, committed: true, compacted: false,
             counts: { source: 1 }, records: [{ id: "r1", kind: "source" }], answers: [], held: [], seconds: 0.25, digest: "d" })
    : json({ op: "retract", committed: true, count: 1, by_kind: { source: 1 }, records: [{ id: "r1", kind: "source" }],
             records_truncated: false, seconds: 0.125 }));
  assert.equal((await rdb.retract({ uri: "wiki://a", reason: "withdrawn" })).seconds, 0.125);
  assert.equal((await rdb.erase({ uri: "wiki://a", reason: "GDPR request" })).seconds, 0.25);
});

test("a repeated erasure's certificate carries alreadyErased; one without it has none (M5-47)", async () => {
  const pointer = { event: 41, certificate: "c-1", erased_at: "2026-11-02T10:00:00Z", count: 2, by_kind: { source: 1, chunk: 1 } };
  const body = (extra: Record<string, unknown>) => ({ id: "c-2", erased_at: "2026-11-02T10:00:05Z", reason: "retried",
    scope: { uri: "wiki://a" }, committed: true, compacted: false, counts: {}, records: [], answers: [], held: [], digest: "d",
    ...extra });
  const { rdb } = stub(() => json(body({ already_erased: pointer, subject_certificate: { already_erased: pointer } })));
  const cert = await rdb.erase({ uri: "wiki://a", reason: "retried" });
  assert.deepEqual(cert.alreadyErased, { event: 41, certificate: "c-1", erasedAt: "2026-11-02T10:00:00Z", count: 2,
                                         byKind: { source: 1, chunk: 1 } });
  assert.deepEqual(cert.subjectCertificate?.already_erased, pointer);
  const { rdb: first } = stub(() => json(body({})));
  assert.equal((await first.erase({ uri: "wiki://a", reason: "first" })).alreadyErased, undefined);
});

test("a certificate carries the ledger that erased; one without it has none (GA-2)", async () => {
  const ledger = { schema: "receipt", id: "0b9f6a4e-1111-4c1d-9a55-2d1e3f4a5b6c" };
  const body = (extra: Record<string, unknown>) => ({ id: "c-3", erased_at: "2026-11-30T10:00:00Z", reason: "GDPR request",
    scope: { subject_hash: "h" }, committed: true, compacted: false, counts: {}, records: [], answers: [], held: [],
    digest: "d", ...extra });
  const { rdb } = stub(() => json(body({ ledger, subject_certificate: { ledger } })));
  const cert = await rdb.erase({ subject: "person:dana", reason: "GDPR request" });
  assert.deepEqual([cert.ledger, cert.subjectCertificate?.ledger], [ledger, ledger]);
  const { rdb: older } = stub(() => json(body({})));
  assert.equal((await older.erase({ subject: "person:dana", reason: "GDPR request" })).ledger, undefined);
});

test("an ID is one path segment: a slash, `?` and `#` are encoded, and \"\" and dot segments are refused (GB-3)", async () => {
  const { rdb, calls } = stub(() => json({ results: [], changed: 0, history: [] }));
  await rdb.memoryForget("org/alice..");
  await rdb.memoryAll("victim?x=");
  await rdb.history("x#y");
  assert.deepEqual(calls.map((c) => new URL(c.url).pathname), [
    "/v1/memory/users/org%2Falice../forget", "/v1/memory/users/victim%3Fx%3D", "/v1/records/x%23y/history"]);
  for (const bad of ["", ".", "..", "a/../victim", "../users/victim", "a/./b", "a/..", "a\\..\\victim"]) {
    await assert.rejects(rdb.memoryForget(bad), TypeError);
    await assert.rejects(rdb.releaseHold(bad, { reason: "r", releasedBy: "me" }), TypeError);
  }
  assert.equal(calls.length, 3);
});

test("a principal that would be read as two is refused, and an empty list is sent as nobody (GB-27, GB-28)", async () => {
  const { rdb, calls } = stub(() => json({ records: [], results: [], names: {}, next_after: null }));
  await rdb.listRecords({ principals: [] });
  await rdb.listRecords();
  assert.deepEqual(calls.map((c) => c.url), ["http://rdb.test/v1/records?principals=", "http://rdb.test/v1/records?"]);
  const refused = (e: unknown) => e instanceof ReceiptError && e.code === "InvalidPrincipal" && e.status === 0;
  for (const p of ["user:mallory,group:board", "", " group:board", "group:board ", ","]) {
    await assert.rejects(rdb.listRecords({ principals: [p] }), refused, JSON.stringify(p));
    await assert.rejects(rdb.descendants("abc", { principals: ["group:eng", p] }), refused);
    await assert.rejects(rdb.lineage("abc", { principals: [p] }), refused);
    await assert.rejects(rdb.memoryAll("alice", { principals: [p] }), refused);
    await assert.rejects(rdb.principalNames([p]), refused);
  }
  await assert.rejects(rdb.listRecords({ principals: "group:eng" as unknown as string[] }), refused);
  assert.equal(calls.length, 2);  // nothing was sent for any of them
});

test("a redirect is refused, never followed: the body and the key go nowhere else (GB-29)", async () => {
  // Two real servers and the real fetch: the first redirects every request to the second with a 308 (which re-sends
  // the method and body), as a proxy moving http to https does, or something that isn't the API at all.
  const reached: { url: string; body: string; headers: Record<string, unknown> }[] = [];
  const other = createServer((req, res) => {
    let body = "";
    req.on("data", (c) => { body += c; });
    req.on("end", () => { reached.push({ url: req.url ?? "", body, headers: req.headers }); res.end("{}"); });
  });
  await new Promise<void>((r) => other.listen(0, "127.0.0.1", r));
  const target = `http://127.0.0.1:${(other.address() as AddressInfo).port}`;
  const first = createServer((req, res) => {
    req.resume();
    req.on("end", () => { res.writeHead(308, { location: `${target}${req.url}` }); res.end(); });
  });
  await new Promise<void>((r) => first.listen(0, "127.0.0.1", r));
  try {
    const rdb = new ReceiptClient({ baseUrl: `http://127.0.0.1:${(first.address() as AddressInfo).port}`, apiKey: "the-key",
                                    tenant: "acme" });
    const refused = (e: unknown) => e instanceof ReceiptError && e.code === "Redirect" && e.status === 308
      && e.message.includes(target) && !e.message.includes("the-key");
    await assert.rejects(rdb.putSource({ uri: "hr://board", text: "The board is selling the company." }), refused);
    await assert.rejects(rdb.erase({ subject: "person:ana@example.com", reason: "asked" }), refused);
    await assert.rejects(rdb.status(), refused);
    assert.deepEqual(reached, []);  // followed, the second server had the source's text, the subject and the tenant
  } finally {
    first.close();
    other.close();
  }
});

test("every request asks fetch not to follow a redirect (GB-29)", async () => {
  const modes: unknown[] = [];
  const fetchImpl = (async (_url: string, init: RequestInit) => {
    modes.push(init.redirect);
    return json({ ok: true, records: {}, active_embedding_model: null, ann_index: {} });
  }) as unknown as typeof fetch;
  const rdb = new ReceiptClient({ baseUrl: "http://rdb.test", fetch: fetchImpl });
  await rdb.health();
  await rdb.ready();
  await rdb.status();
  assert.deepEqual(modes, ["manual", "manual", "manual"]);
});

test("a dry run under the API's own name stays dry (GB-30)", async () => {
  const { rdb, calls } = stub(() => json({ op: "x", committed: false, count: 0, by_kind: {}, records: [], erased_at: "t",
                                           reason: "r", scope: {}, counts: {}, answers: [], digest: "d",
                                           completed_erasures: [] }));
  const loose = (o: Record<string, unknown>) => o as never;  // what JavaScript, or an object built elsewhere, passes
  await rdb.erase(loose({ subject: "person:a@x.io", reason: "asked", dry_run: true }));
  await rdb.retract(loose({ uri: "a://b", reason: "asked", dry_run: true }));
  await rdb.quarantine(loose({ uri: "a://b", reason: "asked", dry_run: true }));
  await rdb.supersede(loose({ ids: ["a"], reason: "asked", dry_run: true }));
  await rdb.supersedeParts(loose({ current: ["a"], doc: "d", dry_run: true }));
  await rdb.retractParts(loose({ doc: "d", reason: "asked", dry_run: true }));
  await rdb.completeDeferredErasures(loose({ dry_run: true }));
  assert.deepEqual(calls.slice(0, 6).map((c) => (c.body as { dry_run: unknown }).dry_run), [true, true, true, true, true, true]);
  assert.equal(calls[6].url, "http://rdb.test/v1/retention/complete?dry_run=true");
  calls.length = 0;
  await rdb.erase({ subject: "person:a@x.io", reason: "asked", dryRun: true });
  await rdb.erase({ subject: "person:a@x.io", reason: "asked" });
  await rdb.erase(loose({ subject: "person:a@x.io", reason: "asked", dryRun: false, dry_run: true }));  // the client's name wins
  await rdb.completeDeferredErasures();
  assert.deepEqual(calls.slice(0, 3).map((c) => (c.body as { dry_run: unknown }).dry_run), [true, false, false]);
  assert.equal(calls[3].url, "http://rdb.test/v1/retention/complete?");
});

test("pendingRederive's numbers are numbers, not query text (GB-30)", async () => {
  const { rdb, calls } = stub(() => json({ items: [] }));
  const refused = (e: unknown) => e instanceof ReceiptError && e.code === "InvalidOption" && e.status === 0;
  await assert.rejects(rdb.pendingRederive("1&claim=true&lease=86400" as unknown as number), refused);
  await assert.rejects(rdb.pendingRederive(10, { claim: true, lease: "900&limit=5000" as unknown as number }), refused);
  await assert.rejects(rdb.pendingRederive(1.5), refused);
  assert.equal(calls.length, 0);
  await rdb.pendingRederive();
  await rdb.pendingRederive(5, { claim: true });
  await rdb.pendingRederive(5, { claim: true, lease: 60 });
  assert.deepEqual(calls.map((c) => c.url), ["http://rdb.test/v1/rederive?limit=100",
                                             "http://rdb.test/v1/rederive?limit=5&claim=true&lease=900",
                                             "http://rdb.test/v1/rederive?limit=5&claim=true&lease=60"]);
});

test("a policy key that isn't the client's is refused, not dropped (GB-30)", async () => {
  const { rdb, calls } = stub(() => json({ hits: [], hit: null, results: [] }));
  const q = { vector: [0.1], model: "m@1" };
  const named = (key: string, hint: string) => (e: unknown) =>
    e instanceof ReceiptError && e.code === "InvalidPolicy" && e.message.includes(key) && e.message.includes(hint);
  for (const [key, value, hint] of [["min_trust", "verified", "minTrust"], ["allow_pii", false, "allowPii"],
                                    ["destination ", "openai", ""], ["commercial_use", true, "commercialUse"],
                                    ["allow_unknown_provenance", false, "allowUnknownProvenance"]] as const) {
    const policy = { [key]: value } as never;
    await assert.rejects(rdb.search({ ...q, policy }), named(key, hint));
    await assert.rejects(rdb.memorySearch({ query: "x", userId: "u", policy }), named(key, hint));
    await assert.rejects(rdb.cacheLookup({ question: "x", ...q, policy }), named(key, hint));
  }
  assert.equal(calls.length, 0);
  await rdb.search({ ...q, policy: { minTrust: "verified", allowPii: false, destination: "openai", principals: ["group:eng"] } });
  const sent = (calls[0].body as { policy: Record<string, unknown> }).policy;
  assert.deepEqual([sent.min_trust, sent.allow_pii, sent.destination, sent.principals], ["verified", false, "openai", ["group:eng"]]);
});
