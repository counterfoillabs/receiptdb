// End-to-end tests against a running ReceiptDB server (see `make test-ts`).
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";

import { ReceiptClient, ReceiptConnectionError, ReceiptError } from "../src/index.js";
import type { DsrDeferred, ErasureCertificate } from "../src/index.js";

const rdb = new ReceiptClient({
  baseUrl: process.env.RECEIPTDB_URL ?? "http://127.0.0.1:8399",
  apiKey: process.env.RECEIPTDB_API_KEY,
});
const MODEL = "ts-hash@1";
const run = Date.now().toString(36); // unique URIs per run, so the test is repeatable

/** Tiny deterministic bag-of-words embedding, standing in for a real model. */
function embed(text: string, dim = 64): number[] {
  const v = new Array(dim).fill(0);
  for (const w of text.toLowerCase().match(/[a-z0-9$]+/g) ?? []) {
    const h = createHash("sha256").update(w).digest();
    v[h.readUInt32LE(0) % dim] += h[4] & 1 ? 1 : -1;
  }
  const n = Math.hypot(...v) || 1;
  return v.map((x) => x / n);
}

test("superseded policy: retraction reports the answers already given", async () => {
  assert.equal(await rdb.health(), true);
  const oldUri = `wiki://hardware-policy-2024/${run}`;
  const old = await rdb.putSource({ uri: oldUri, text: `Monitors up to $300. ${run}`, labels: { trust: "verified", license: "internal" } });
  const partner = await rdb.putSource({ uri: `partner://bench/${run}`, labels: { trust: "medium", license: "cc-by-nc" } });
  const texts = ["Home-office monitors may be expensed up to $300.", "Acme Connect throughput reached 940 Mbps."];
  const chunks = await rdb.deriveMany([
    { kind: "chunk", payload: `${texts[0]} ${run}`, inputs: [old], transform: "split@1" },
    { kind: "chunk", payload: `${texts[1]} ${run}`, inputs: [partner], transform: "split@1" },
  ]);
  await rdb.putEmbeddings(MODEL, chunks.map((id, i) => ({ recordId: id, vector: embed(texts[i]) })));

  const q = embed("how much can I expense for a monitor");
  const hits = await rdb.search({ vector: q, model: MODEL, k: 50 });
  const mine = hits.filter((h) => h.payload.endsWith(run));
  assert.equal(mine.length, 2);
  const commercial = (await rdb.search({ vector: q, model: MODEL, k: 50, policy: { commercialUse: true } }))
    .filter((h) => h.payload.endsWith(run));
  assert.deepEqual(commercial.map((h) => h.labels.license), ["internal"]);

  const alice = await rdb.recordAnswer({ question: "monitor?", answer: "$300", inputs: [chunks[0]], transform: "agent:ts@1", askedBy: "alice" });
  const bob = await rdb.recordAnswer({ question: "monitor?", answer: "$300", inputs: [chunks[0]], transform: "agent:ts@1", askedBy: "bob" });
  assert.notEqual(alice, bob); // answers are events

  const dry = await rdb.retract({ uri: oldUri, reason: "superseded by 2026 policy", dryRun: true });
  assert.equal(dry.committed, false);
  assert.deepEqual(dry.byKind, { source: 1, chunk: 1, embedding: 1, answer: 2 });
  const impact = await rdb.retract({ uri: oldUri, reason: "superseded by 2026 policy" });
  assert.equal(impact.committed, true);
  assert.ok(dry.seconds! > 0 && impact.seconds! > 0); // measured by the server (M6-26)
  assert.equal((await rdb.getRecord(alice)).status, "retracted");
  assert.match(await rdb.explain(bob), /hardware-policy-2024/);
});

test("errors surface as typed ReceiptError", async () => {
  const src = await rdb.putSource({ uri: `u://bad/${run}`, text: `bad ${run}`, labels: { trust: "low", license: "public" } });
  await rdb.retract({ uri: `u://bad/${run}`, reason: "withdrawn" });
  await assert.rejects(
    rdb.derive({ kind: "chunk", payload: "x", inputs: [src], transform: "t@1" }),
    (e: unknown) => e instanceof ReceiptError && e.status === 409 && e.code === "TaintedInputError",
  );
  await assert.rejects(rdb.getRecord("does-not-exist"), (e: unknown) => e instanceof ReceiptError && e.status === 404);
});

test("putSources: a result per item, a refusal among them", async () => {
  const L = { trust: "verified", license: "internal" } as const;
  await rdb.putSource({ uri: `batch://gone/${run}`, text: `gone ${run}`, labels: L });
  await rdb.retract({ uri: `batch://gone/${run}`, reason: "withdrawn" });
  const [ok, refused] = await rdb.putSources([
    { uri: `batch://ok/${run}`, text: `ok ${run}`, labels: L },
    { uri: `batch://gone/${run}`, text: `gone ${run}`, labels: L },
  ]);
  assert.ok("id" in ok && ok.status === "active");
  assert.ok("error" in refused && refused.error === "RetractedSourceError");
});

test("access control: readers inherit and relabel propagates", async () => {
  const uri = `wiki://eng/${run}`;
  const src = await rdb.putSource({ uri, text: `roadmap ${run}`, labels: { trust: "verified", license: "internal", readers: ["group:eng"] } });
  const [chunk] = await rdb.deriveMany([{ kind: "chunk", payload: `secret roadmap ${run}`, inputs: [src], transform: "split@1" }]);
  await rdb.putEmbeddings(MODEL, [{ recordId: chunk, vector: embed("secret roadmap") }]);
  const q = { vector: embed("roadmap"), model: MODEL, k: 50 };
  const mine = (hits: { payload: string }[]) => hits.filter((h) => h.payload === `secret roadmap ${run}`);
  assert.equal(mine(await rdb.search(q)).length, 0);
  assert.equal(mine(await rdb.search({ ...q, policy: { principals: ["group:eng"] } })).length, 1);
  const impact = await rdb.relabel({ uri, labels: { readers: ["group:leads"] }, reason: "tightened" });
  assert.equal(impact.byKind.chunk, 1);
  assert.equal(mine(await rdb.search({ ...q, policy: { principals: ["group:eng"] } })).length, 0);
  const reopened = await rdb.relabel({ prefix: uri, labels: { readers: ["group:eng"] }, reason: "reopened" });
  assert.equal(reopened.byKind.source, 1);
  assert.equal(mine(await rdb.search({ ...q, policy: { principals: ["group:eng"] } })).length, 1);
});

test("erasure: a data subject is removed everywhere, with a certificate", async () => {
  const subject = `person:alice-${run}@example.com`;
  const src = await rdb.putSource({ uri: `ticket://${run}`, text: `Alice's ticket ${run}`, labels: { trust: "verified", license: "internal", subjects: [subject] } });
  const [chunk] = await rdb.deriveMany([{ kind: "chunk", payload: `alice laptop ${run}`, inputs: [src], transform: "split@1" }]);
  await rdb.putEmbeddings(MODEL, [{ recordId: chunk, vector: embed("alice laptop") }]);
  await rdb.recordAnswer({ question: "q", answer: "a", inputs: [chunk], transform: "agent:ts@1", askedBy: "manager" });
  const cert = await rdb.erase({ subject, reason: "GDPR request" });
  assert.deepEqual(cert.counts, { source: 1, chunk: 1, embedding: 1, answer: 1 });
  assert.equal(cert.answers[0].asked_by, "manager");
  // The data subject's form names no one else (ADR-0019): the answers' count and dates, not who asked.
  assert.equal(cert.subjectCertificate?.answers.count, 1);
  assert.ok(!JSON.stringify(cert.subjectCertificate).includes("manager"));
  assert.equal((await rdb.getRecord(chunk)).status, "erased");
  await assert.rejects(rdb.putSource({ uri: `ticket://${run}`, text: `Alice's ticket ${run}`, labels: { subjects: [subject] } }),
    (e: unknown) => e instanceof ReceiptError && e.code === "ErasedSourceError");
  // A retry (after a 503 whose erasure had committed) points at the erasure that happened (M5-47).
  const again = await rdb.erase({ subject, reason: "GDPR request, retried" });
  assert.deepEqual([again.records, again.alreadyErased?.certificate, again.alreadyErased?.count], [[], cert.id, 4]);
});

test("legal hold: erasure keeps held records until the hold is released, which completes it", async () => {
  const subject = `person:dana-${run}@example.com`;
  const src = await rdb.putSource({ uri: `hr://dana/${run}`, text: `Dana's HR note ${run}`, labels: { subjects: [subject] } });
  const hold = await rdb.placeHold({ matter: `Doe v. Acme ${run}`, uri: `hr://dana/${run}`, reason: "litigation", placedBy: "legal" });
  assert.equal(hold.records, 1);
  const kept = await rdb.erase({ subject, reason: "GDPR request" });
  assert.deepEqual(kept.counts, {});
  assert.equal(kept.held[0].id, src);
  assert.equal(kept.held[0].holds[0].matter, `Doe v. Acme ${run}`);
  assert.deepEqual((await rdb.holds({ matter: `Doe v. Acme ${run}` })).map((h) => h.id), [hold.id]);
  const released = await rdb.releaseHold(hold.id, { reason: "settled" });
  assert.ok(released.released_at);
  assert.deepEqual(released.completed_erasures?.map((c) => c.counts), [{ source: 1 }]);
  assert.deepEqual((await rdb.erase({ subject, reason: "GDPR request" })).counts, {});
});

test("audit: answer receipts with lineage", async () => {
  const uri = `wiki://audit/${run}`;
  const src = await rdb.putSource({ uri, text: `audit doc ${run}`, labels: { trust: "verified", license: "internal" } });
  const [chunk] = await rdb.deriveMany([{ kind: "chunk", payload: `audit chunk ${run}`, inputs: [src], transform: "split@1" }]);
  const answer = await rdb.recordAnswer({ question: "q?", answer: "a.", inputs: [chunk], transform: "agent:ts@1", askedBy: "auditor" });
  const [rec] = await rdb.auditAnswers({ source: uri });
  assert.equal(rec.answer_id, answer);
  assert.equal(rec.asked_by, "auditor");
  assert.deepEqual(rec.sources.map((s) => s.uri), [uri]);
});

test("re-derivation worker: rebuild a digest from its remaining inputs", async () => {
  const ids = [];
  for (const [i, text] of ["reset via portal", "email your password", "vpn uses sso"].entries()) {
    const src = await rdb.putSource({ uri: `doc://${run}/${i}`, text: `${text} ${run}`, labels: { trust: "verified", license: "internal" } });
    ids.push((await rdb.deriveMany([{ kind: "chunk", payload: `${text} ${run}`, inputs: [src], transform: "split@1" }]))[0]);
  }
  const digest = await rdb.derive({ kind: "summary", payload: `digest ${run}`, inputs: ids, transform: "summarize:ts@1" });
  await rdb.retract({ uri: `doc://${run}/1`, reason: "phishing" });
  const item = (await rdb.pendingRederive(1000)).find((it) => it.recordId === digest);
  assert.ok(item);
  assert.equal(item.inputs.length, 2);
  const rebuilt = await rdb.completeRederive(digest, { payload: item.inputs.map((i) => i.payload).join(" | ") });
  assert.ok(rebuilt);
  assert.equal((await rdb.getRecord(rebuilt!)).meta.rederived_from, digest);
});

test("answer cache: hit while valid, miss after the source is retracted", async () => {
  const uri = `wiki://cache/${run}`;
  const src = await rdb.putSource({ uri, text: `cache doc ${run}`, labels: { trust: "verified", license: "internal" } });
  const [chunk] = await rdb.deriveMany([{ kind: "chunk", payload: `cache chunk ${run}`, inputs: [src], transform: "split@1" }]);
  const q = `how much for a monitor ${run}`;
  await rdb.cacheStore({ question: q, answer: "$300", inputs: [chunk], transform: "agent:ts@1", vector: embed(q), model: MODEL });
  const hit = await rdb.cacheLookup({ question: q, vector: embed(q), model: MODEL });
  assert.equal(hit?.answer, "$300");
  await rdb.retract({ uri, reason: "superseded" });
  assert.equal(await rdb.cacheLookup({ question: q, vector: embed(q), model: MODEL }), null);
});

test("approved answers: served only while the approval holds", async () => {
  const uri = `wiki://faq/${run}`;
  const src = await rdb.putSource({ uri, text: `faq doc ${run}`, labels: { trust: "verified", license: "internal" } });
  const [chunk] = await rdb.deriveMany([{ kind: "chunk", payload: `faq chunk ${run}`, inputs: [src], transform: "split@1" }]);
  const q = `monitor limit ${run}`;
  const cached = await rdb.cacheStore({ question: q, answer: "$300", inputs: [chunk], transform: "agent:ts@1", vector: embed(q), model: MODEL });
  assert.equal(await rdb.cacheLookup({ question: q, vector: embed(q), model: MODEL, approvedOnly: true }), null);
  const approval = await rdb.approveAnswer(cached, { approvedBy: "compliance", note: "FAQ 1" });
  const hit = await rdb.cacheLookup({ question: q, vector: embed(q), model: MODEL, approvedOnly: true });
  assert.deepEqual(hit?.approval, approval);
  await rdb.revokeApproval(cached, { reason: "under review" });
  assert.equal(await rdb.cacheLookup({ question: q, vector: embed(q), model: MODEL, approvedOnly: true }), null);
});

test("replay: search as it was, and a record's status history", async () => {
  const uri = `wiki://replay/${run}`;
  const src = await rdb.putSource({ uri, text: `replay doc ${run}`, labels: { trust: "verified", license: "internal" } });
  const [chunk] = await rdb.deriveMany([{ kind: "chunk", payload: `replay chunk ${run}`, inputs: [src], transform: "split@1" }]);
  await rdb.putEmbeddings(MODEL, [{ recordId: chunk, vector: embed(`replay ${run}`) }]);
  await rdb.retract({ uri, reason: "withdrawn" });
  const q = { vector: embed(`replay ${run}`), model: MODEL, k: 50 };
  assert.ok(!(await rdb.search(q)).some((h) => h.id === chunk));
  // Replay is judged by the database's clock (every status time comes from it), so the moment "before the
  // retraction" comes from the retraction's own stamp, not this machine's clock: a millisecond earlier, when
  // the chunk and its embedding (written a round trip or more before) were active.
  const history = await rdb.history(chunk);
  assert.deepEqual(history.map((h) => [h.from, h.to]), [["active", "retracted"]]);
  const before = new Date(Date.parse(history[0].at) - 1).toISOString();
  assert.ok((await rdb.search({ ...q, policy: { asOf: before, pointInTime: true } })).some((h) => h.id === chunk));
});

test("listing, lineage, descendants, the change feed and follow-ups", async () => {
  const uri = `wiki://lineage/${run}`;
  const src = await rdb.putSource({ uri, text: `Travel policy ${run}`, labels: { trust: "verified", license: "internal" } });
  const chunks = await rdb.deriveMany([1, 2, 3, 4, 5].map((i) => ({ kind: "chunk", payload: `p${i} ${run}`, inputs: [src], transform: "split@1" })));
  const answer = await rdb.recordAnswer({ question: `q ${run}`, answer: "a", inputs: [chunks[0]], transform: "agent@1", askedBy: "dana" });

  const seen: string[] = [];
  let after: string | undefined;
  for (;;) {  // same transaction, same timestamp: paging must still see each exactly once
    const page = await rdb.listRecords({ kind: "chunk", uri, limit: 2, after });
    seen.push(...page.records.map((r) => r.id));
    if (!page.nextAfter) break;
    after = page.nextAfter;
  }
  assert.deepEqual([...seen].sort(), [...chunks].sort());
  assert.ok(JSON.stringify(await rdb.lineage(answer)).includes(src));
  assert.ok((await rdb.descendants(src)).some((d) => d.id === answer && d.depth === 2));

  const before = (await rdb.events({ ops: "all", limit: 1000 })).events.at(-1)?.id ?? 0;
  await rdb.retract({ uri, reason: "withdrawn" });
  let feed: any[] = [];
  for (let i = 0; i < 50 && !feed.length; i++) {  // the feed can hold events back briefly
    feed = (await rdb.events({ after: before })).events;
    if (!feed.length) await new Promise((r) => setTimeout(r, 100));
  }
  assert.equal(feed[0].op, "retract");
  assert.ok(feed[0].detail.answers.includes(answer));
  const f = (await rdb.followups()).find((x: any) => x.answer_id === answer);
  assert.equal(f.asked_by, "dana");
});

test("retention requirements defer an erasure until retired; holds by ID", async () => {
  const subject = `person:erin-${run}@example.com`;
  // A kind the ledger writes (M3-36 refuses others); retired below, before the next test runs (one at a time).
  const kind = "summary";
  const req = await rdb.placeRetentionRequirement({ kind, keepDays: 30, authority: "FINRA 4511", reason: "books and records" });
  assert.equal(req.keep_days, 30);
  assert.ok((await rdb.retentionRequirements()).some((r) => r.id === req.id));
  const src = await rdb.putSource({ uri: `crm://erin/${run}`, text: `Erin's account ${run}`, labels: { subjects: [subject] } });
  const [note] = await rdb.deriveMany([{ kind, payload: `call notes ${run}`, inputs: [src], transform: "notes@1" }]);
  const kept = await rdb.erase({ subject, reason: "GDPR request" });
  assert.deepEqual(kept.held.map((h) => h.id), [note]);  // the source is erased; the retained kind is kept
  assert.equal((await rdb.getRecord(src)).status, "erased");
  assert.equal((await rdb.getRecord(note)).status, "held");
  const retired = await rdb.retireRetentionRequirement(req.id, { reason: "rule withdrawn" });
  assert.ok(retired.retired_at);
  assert.ok(!(await rdb.retentionRequirements()).some((r) => r.id === req.id));
  assert.ok((await rdb.retentionRequirements({ includeRetired: true })).some((r) => r.id === req.id));
  assert.deepEqual((await rdb.completeDeferredErasures({ dryRun: true })).every((c) => !c.committed), true);
  const done = await rdb.completeDeferredErasures();
  assert.ok(done.some((c) => c.records.some((r) => r.id === note)));
  assert.equal((await rdb.getRecord(note)).status, "erased");

  const hold = await rdb.placeHold({ matter: `Roe ${run}`, subject, reason: "inquiry" });
  assert.equal((await rdb.hold(hold.id)).matter, `Roe ${run}`);
  await assert.rejects(rdb.hold("no-such-hold"), (e: unknown) => e instanceof ReceiptError && e.status === 404);
  await rdb.releaseHold(hold.id, { reason: "closed" });
});

test("the DSR target: access a page at a time, erase with the platform's request ID, then nothing (null)", async () => {
  const subject = `person:fay-${run}@example.com`;
  await rdb.putSource({ uri: `mail://fay/${run}/1`, text: `Fay one ${run}`, labels: { subjects: [subject] } });
  await rdb.putSource({ uri: `mail://fay/${run}/2`, text: `Fay two ${run}`, labels: { subjects: [subject] } });
  const first = await rdb.dsrAccess({ subject, limit: 1 });
  assert.equal(first?.records.length, 1);
  assert.ok(first?.next);
  const second = await rdb.dsrAccess({ subject, limit: 1, after: first!.next! });
  assert.notEqual(second?.records[0].id, first?.records[0].id);
  const cert = await rdb.dsrErasure({ subject, reason: "DSR", requestId: `req-${run}` }) as ErasureCertificate;
  assert.deepEqual(cert.counts, { source: 2 });
  assert.equal(await rdb.dsrErasure({ subject, reason: "DSR" }), null);  // a retry: 204
  assert.equal(await rdb.dsrAccess({ subject }), null);
});

test("a held subject's DSR erasure waits: deferred, listed, then complete once the hold is released", async () => {
  const subject = `person:gus-${run}@example.com`;
  await rdb.putSource({ uri: `mail://gus/${run}`, text: `Gus ${run}`, labels: { subjects: [subject] } });
  const hold = await rdb.placeHold({ matter: `Gus ${run}`, subject, reason: "inquiry" });
  const requestId = `req-gus-${run}`;
  const cert = await rdb.dsrErasure({ subject, reason: "DSR", requestId }) as ErasureCertificate;
  assert.equal(cert.held.length, 1);
  const again = await rdb.dsrErasure({ subject, reason: "DSR", requestId }) as DsrDeferred;  // a retry: 202
  assert.equal(again.deferred, true);
  assert.deepEqual(again.holds, [{ id: hold.id, matter: `Gus ${run}` }]);
  const waiting = (await rdb.dsrPending()).find((r) => r.request_id === requestId);
  assert.equal(waiting?.records, 1);
  await rdb.releaseHold(hold.id, { reason: "closed" });
  assert.equal((await rdb.dsrPending()).find((r) => r.request_id === requestId), undefined);
  const done = (await rdb.dsrPending({ includeCompleted: true })).find((r) => r.request_id === requestId);
  assert.ok(done?.completed_at);
  assert.equal(done?.erasures.at(-1)?.after_hold, hold.id);
});

test("readiness and the webhook dead letters, with no endpoint configured", async () => {
  const ready = await rdb.ready();
  assert.equal(ready.ok, true);
  assert.equal(typeof ready.schema_version, "number");
  assert.deepEqual(await rdb.webhookDeadLetters(), { deadLetters: [], nextAfter: null, pending: 0, dead: 0 });
  assert.equal(await rdb.replayDeadLetters(), 0);
  assert.equal(await rdb.discardDeadLetters([1, 2]), 0);
  await assert.rejects(rdb.deadLetter(1), (e: unknown) => e instanceof ReceiptError && e.status === 409);
});

test("a server that isn't there is a ReceiptConnectionError", async () => {
  const gone = new ReceiptClient({ baseUrl: "http://127.0.0.1:9", timeoutMs: 5000 });
  await assert.rejects(gone.health(), ReceiptConnectionError);
});

test("release by prefix: every held source under it, and a URI or a prefix, not both", async () => {
  const prefix = `wiki://held-${run}/`;
  for (const i of [1, 2]) {
    await rdb.putSource({ uri: `${prefix}${i}`, text: `held ${i} ${run}`, labels: { trust: "verified", license: "internal" } });
    await rdb.quarantine({ uri: `${prefix}${i}`, reason: "review" });
  }
  assert.equal((await rdb.release({ prefix, outcome: "error" })).count, 0); // quarantined by hand: no scanner's outcome
  assert.deepEqual((await rdb.release({ prefix, note: "reviewed" })).byKind, { source: 2 });
  await assert.rejects(rdb.release({ uri: `${prefix}1`, prefix }), (e: unknown) => e instanceof ReceiptError && e.status === 422);
});
