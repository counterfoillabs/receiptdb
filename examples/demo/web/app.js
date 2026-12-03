// The live web demo's page: the demo's seven steps, in two zones: Quillmere's assistant on the left, and on the right
// the lineage graph (the site's #graph, drawn from the demo's live lineage) with its inspector, the receipt. Every value
// shown is one the app's routes returned as it happened; "Show the API call" names the routes behind it. Text from a
// response or the question box goes in with textContent only. The page talks to its own app (same origin), never to
// receipt serve.
"use strict";

const STEPS = ["A receipt", "Who sees what", "A fact changes", "A poisoned source", "Forget me", "Proof later",
  "Two lines"];
const SWEEP_MS = 550; // the pause between one group of records and the next as a change travels down the lineage
const NOTES = {
  1: "Same as any assistant so far: a question and an answer. The difference is on the right: a receipt naming the " +
    "document, its exact version, who could read it, and who may read the answer. You can hand it to an auditor.",
  2: "Your app tells ReceiptDB who is asking, from the login it already has. ReceiptDB applies each document’s " +
    "readers on every search, so Theo’s search never returns the board paper and the model never sees it. In " +
    "Community anyone holding the API key can name any group, so your app authenticates users; keys bound to fixed " +
    "principals are Enterprise. The graph on the right is read as Mina, the presenter’s view, whichever person the " +
    "pill names: Theo’s own reads are his search and the 404.",
  3: "Type the change into HR’s page yourself. Watch it travel: the old version, its chunks and vectors, the answer " +
    "Mina was given, the digest built on it. Nothing stale is served as current, and you know who was told the old " +
    "thing. ReceiptDB flags the digest and queues its rebuild; the app claims it and writes the new one.",
  4: "Someone plants an instruction in a supplier’s note. ReceiptDB’s scanner holds it at the door, with its chunk " +
    "and vector, so no search returns it and no model sees it. This scanner is one offline pattern check among " +
    "several, and scanners miss, so security can also quarantine a source later: everything built on it is held " +
    "with it, Mina’s answer included. After review the operator releases it (POST /v1/release: back into search), or " +
    "retracts it (POST /v1/retract) and the answer goes on the follow-up list.",
  5: "Her data was copied into chunks, vectors, a summary and an answer already given. Every copy goes, in one " +
    "transaction, with a certificate, and a separate process checks it against the database. Backups and text " +
    "already sent to a hosted model are outside its reach, and the docs say so. Beside it, the same app on a plain " +
    "vector store: it can delete a document’s chunks when the app tracked their IDs, but nothing in it records what " +
    "was built from them. The app could keep those links itself; that bookkeeping is what ReceiptDB does. Then the " +
    "question a privacy buyer asks next: what about the email nobody labelled? The detector found her address in a " +
    "support ticket, and the certificate counted it as not reached rather than calling the job done. A person " +
    "confirms it is hers, and one more erasure closes it. A DSR platform’s erasure never answers “done” while a " +
    "candidate is proposed.",
  6: "The question usually comes long after the answer: a complaint, an audit. The saved receipt still checks out " +
    "against the ledger, shows it was right when given and stale since the policy changed, and stops verifying if " +
    "anyone edits it. It proves the receipt matches the ledger, not that nobody with write access rewrote the database.",
  7: "Every developer asks: do I have to rebuild my app? No. This is the whole change in a LangChain app. The receipts, " +
    "the access checks and the erasure come with it.",
};
const TAMPER = " Directors may approve a fourth day."; // step 6's Next adds this sentence to the saved answer
const KEYS = "Keys: → Next · ← back a step · N presenter mode · R reset · Tab reaches every record in the graph";
// how to read the assistant's answers, said in presenter mode (the screen keeps to the mockups' few words)
const READING = "Underlined: supported by its sources. Each marker after a sentence is a passage in the graph, by its " +
  "ID: hover or focus it to trace it.";
// what each grounding method checks, as the receipt names it: lexical@1 (RECEIPTDB_GROUNDING=lexical, the default),
// or a model's check (RECEIPTDB_GROUNDING=model), recorded as `<provider>:<model>@g1` (receiptdb/llm.py
// ModelGrounding), with `:declined` when the model gave no verdict
const METHODS = { "lexical@1": "word and number overlap" };
const methodName = (m) => METHODS[m] || (/@g1$/.test(m || "") ? "a model" :
  /@g1:declined$/.test(m || "") ? "a model, which declined to judge" : null);

const S = fresh();

function fresh() {
  return { step: 1, notes: false, raw: false, calls: false, focus: null, busy: false, error: null, app: null,
    sources: null, person: "mina", graphs: {}, loading: {},
    asks: {}, receipts: {}, lineages: {}, answered: {}, theoOpen: null, drafts: {}, typed: {}, days: null,
    publish: null, p3: 0, supplier: null, verdicts: null, quarantine: null, p4: 0, erase: null, p5: 0, confirm: null, p5b: 0, plain: null, plainError: null,
    saved: null, auditText: null, check6: null, checked: null, edited6: null,
    overreach: false, ungrounded: {}, deep: null, catching: null, confirming: false };
}

// ------------------------------------------------------------------------------------------------ the app's routes

async function api(path, options) {
  const r = await fetch(path, options);
  const data = await r.json().catch(() => null);
  if (!r.ok) throw new Error((data && (typeof data.detail === "string" ? data.detail : JSON.stringify(data.detail))) ||
    `${r.status} ${r.statusText}`);
  return data;
}

const post = (path, body) => api(path, { method: "POST", headers: { "Content-Type": "application/json" },
  body: JSON.stringify(body || {}) });
// a read through the app's inspector, as the demo user `who`: {route, status, body}
const inspect = (path, params) => api("/api/inspect?" + new URLSearchParams({ path, ...(params || {}) }));

async function work(fn) {
  if (S.busy) return;
  S.busy = true; S.error = null; render();
  try { await fn(); } catch (e) { S.error = String(e.message || e); }
  S.busy = false; render();
}

async function loadSources() {
  const got = await inspect("/v1/records", { kind: "source" });
  S.sources = { route: got.route, records: got.body.records };
}

// the plain stack beside ReceiptDB, read back by the app (no ReceiptDB call): before its erasure, what deleting her
// document and its chunks would leave now (run on a copy); the erasure's own read-back replaces it
async function loadPlain() {
  if (S.erase) return;
  try { S.plain = await api("/api/plain"); } catch (e) { S.plainError = String(e.message || e); }
  if (S.plain && S.plain.error) S.plainError = S.plain.error;
}

async function ask(key, who, question, overreach) {
  const step = S.step; // the step whose box asked it, if one did
  const a = await post("/api/ask", { who, question, overreach: Boolean(overreach) });
  S.asks[key] = a;
  if (S.typed[step] === question) S.typed[step] = ""; // asked: that step's box empties
  if (a.plain_error) S.plainError = a.plain_error; // the answer above stands; the lane says the comparison failed
  await loadPlain(); // the plain app answered the same question: its chat log may name her now
  if (!a.answer_id) return;
  const [audit, lineage] = await Promise.all([inspect("/v1/audit/answers", { asked_by: who }),
    inspect(`/v1/records/${a.answer_id}/lineage`, { who })]);
  S.receipts[a.answer_id] = { route: audit.route, row: audit.body.answers.find((r) => r.answer_id === a.answer_id) };
  const row = S.receipts[a.answer_id].row;
  if (row) S.answered[a.answer_id] = row.answered_at;
  S.lineages[a.answer_id] = lineage;
  if (row && row.grounding && row.grounding.grounded === false) { // ReceiptDB flags it; the app's warning says so
    const listed = await inspect("/v1/answers/ungrounded", { limit: "50" });
    S.ungrounded[a.answer_id] = { route: listed.route,
      listed: listed.body.answers.some((x) => x.answer_id === a.answer_id) };
  }
  // the new answer joins the graph of every source it was built from
  if (row) await Promise.all([...new Set(row.sources.map((s) => s.uri))].map(loadGraph));
}

// the receipt read again after a change: its status now (an erased answer is no longer in the audit's answers)
async function reread(a) {
  if (!a || !a.answer_id) return;
  const audit = await inspect("/v1/audit/answers", { asked_by: a.who });
  S.receipts[a.answer_id] = { route: audit.route, row: audit.body.answers.find((r) => r.answer_id === a.answer_id) };
}

const reduced = () => window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches;
const pause = (ms) => new Promise((done) => setTimeout(done, reduced() ? 0 : ms));

// a change travelling down the lineage, one group of records at a time, in lineage order
async function sweep(key, n) {
  for (let i = 1; i <= n; i++) { S[key] = i; render(); await pause(SWEEP_MS); }
}

function typedDays() {
  const typed = (S.days === null ? S.app.days : S.days).trim();
  return typed && typed !== S.app.days ? typed : ""; // unchanged: the app publishes version 4's own wording
}

// the question a step asks: the last one asked by a suggestion or the box, else the story's (Next asks the story's:
// next() clears it); the box itself (S.typed) starts empty and holds what was typed, or the suggestion being asked
const draft = (step) => (S.drafts[step] !== undefined ? S.drafts[step] : S.app.questions[step]);

// step 6: the receipt the app saved for Mina's first answer (none until she has one)
async function loadSaved() {
  S.saved = await api("/api/receipt");
  if (S.saved.receipt && S.auditText === null) S.auditText = S.saved.receipt.answer;
}

// the operator's check on the saved receipt, or on a copy with the answer as edited here
async function verify(text) {
  const out = await post("/api/verify-receipt", { answer: text });
  S.check6 = out;
  if (out.edited) S.edited6 = out; else S.checked = out;
}

// step 3's change: publish, the sweep down the lineage (or straight to its end), the receipt reread, Mina asks again
async function publishV4(animate) {
  S.publish = await post("/api/publish", { days: typedDays() });
  S.days = S.publish.days;
  await loadSources(); // version 4 is a source the page reads too
  const n = groups(S.publish.impact.records).length;
  if (animate) await sweep("p3", n); else S.p3 = n;
  await reread(S.asks.mina1); // its receipt now: superseded, with the reason
  await ask("mina3", "mina", S.app.questions[1]);
}

// step 4's first half: the supplier's note arrives, the app ingests it, and the scanner's verdicts are read back
async function receiveNote() {
  S.supplier = await post("/api/supplier-note");
  S.verdicts = await inspect(`/v1/records/${S.supplier.id}/verdicts`);
  await loadSources(); // the note is a source the page lists, with its status
  await loadGraph(S.supplier.uri); // and a source in the step's graph, held with its chunk and vector
}

// step 4's second half: security quarantines the earlier note, its sweep, Mina's receipt reread
async function quarantineNote(animate) {
  S.quarantine = await post("/api/quarantine");
  const n = groups(S.quarantine.impact.records).length;
  if (animate) await sweep("p4", n); else S.p4 = n;
  await reread(S.asks.mina4); // its receipt now: quarantined, with the reason
  await loadSources();
}

// step 5's change: the erasure, its sweep, the receipt reread, Mina asks again
async function eraseRosa(animate) {
  S.erase = await post("/api/erase");
  S.plain = S.erase.plain;
  const n = groups(S.erase.records).length;
  if (animate) await sweep("p5", n); else S.p5 = n;
  await rereadGraph(S.app.customer); // her file's records, as tombstones: nothing of her text stays on the page
  await reread(S.asks.mina5);
  await ask("mina5b", "mina", draft(5));
}

// step 5's second change: the privacy team confirms the record the detector found is hers, and it is erased
async function confirmTicket(animate) {
  S.confirm = await post("/api/confirm");
  const n = groups(S.confirm.records).length;
  if (animate) await sweep("p5b", n); else S.p5b = n;
  await rereadGraph(S.app.customer);
}

// what the detector found that the first erasure didn't reach, still waiting for a person's decision
const pending = () => Boolean(S.erase && !S.confirm &&
  (S.erase.found || []).some((f) => f.candidate === "proposed" && f.status === "active"));

// step 6's first Next: the saved receipt, checked as saved
async function verifySaved() {
  if (!S.saved || !S.saved.receipt) {
    if (!S.asks.mina1) await ask("mina1", "mina", S.app.questions[1]);
    await loadSaved();
    if (!S.saved.receipt) {
      S.error = "The app has no receipt saved for Mina: go to step 1 and ask her question again (Next), then come " +
        "back to step 6.";
      return;
    }
  }
  S.auditText = S.saved.receipt.answer;
  await verify(S.auditText);
}

// the evidence pack: the app builds the zip from the session (GET /api/evidence.zip) and the browser saves it under
// the name the app gave it; a read, never a write
async function downloadPack() {
  const r = await fetch("/api/evidence.zip");
  if (!r.ok) {
    const data = await r.json().catch(() => null);
    throw new Error((data && typeof data.detail === "string" && data.detail) || `${r.status} ${r.statusText}`);
  }
  const named = /filename="([^"]+)"/.exec(r.headers.get("Content-Disposition") || "");
  const url = URL.createObjectURL(await r.blob());
  const a = el("a", null, null, { href: url, download: named ? named[1] : "evidence.zip" });
  document.body.append(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

// a deep link (#step=N) shows step N with nothing run; its first Next runs the earlier steps' actions, unanimated
// (on a failure too: the error says what went wrong, and Next is step n's own again rather than the catch-up's)
async function catchUp(n) {
  S.catching = n; render();
  try { await runUpTo(n); } finally { S.catching = null; S.deep = null; }
  if (n === 6) await readSaved(); // what go(6) reads, now that step 1 has run
}

async function runUpTo(n) {
  if (n > 1 && !S.asks.mina1 && !S.asks.mina1o) await ask("mina1", "mina", S.app.questions[1]);
  if (n > 2) {
    if (!S.asks.mina2) { await ask("mina2", "mina", S.app.questions[2]); await ask("theo2", "theo", S.app.questions[2]); }
    if (!S.theoOpen && S.asks.mina2.answer_id) {
      S.theoOpen = await inspect(`/v1/records/${S.asks.mina2.answer_id}`, { who: "theo" });
    }
  }
  if (n > 3) {
    if (!S.asks.mina1) await ask("mina1", "mina", S.app.questions[1]);
    if (!S.publish) await publishV4(false);
  }
  if (n > 4) {
    if (!S.supplier) await receiveNote();
    if (!S.asks.mina4) await ask("mina4", "mina", S.app.questions[4]);
    if (!S.quarantine) await quarantineNote(false);
  }
  if (n > 5) {
    if (!S.asks.mina5) await ask("mina5", "mina", S.app.questions[5]);
    if (!S.erase) await eraseRosa(false);
    if (pending()) await confirmTicket(false);
  }
  if (n > 6 && S.app.can_check) {
    if (!S.checked) await verifySaved();
    if (S.checked && !S.edited6) { S.auditText = S.saved.receipt.answer + TAMPER; await verify(S.auditText); }
  }
}

// whether runUpTo(n) has anything left to run: the steps before n, however they were run (by hand or a catch-up)
function behind(n) {
  if (n > 1 && !S.asks.mina1 && !S.asks.mina1o) return true;
  if (n > 2 && (!S.asks.mina2 || (!S.theoOpen && S.asks.mina2.answer_id))) return true;
  if (n > 3 && (!S.asks.mina1 || !S.publish)) return true;
  if (n > 4 && (!S.supplier || !S.asks.mina4 || !S.quarantine)) return true;
  if (n > 5 && (!S.asks.mina5 || !S.erase || pending())) return true;
  return n > 6 && S.app.can_check && (!S.checked || !S.edited6);
}

// a deep-linked step whose Next runs the earlier ones, while they have something left to run
const caughtUp = () => S.deep !== null && S.step === S.deep && behind(S.deep);

// step 1: the question of whoever the person pill names; Mina's, with the overreach control on, is the simulated
// answer, kept apart from the answer steps 3 and 6 build on
async function askOne() {
  const key = S.person !== "mina" ? `${S.person}1` : S.overreach ? "mina1o" : "mina1";
  await ask(key, S.person, draft(1), S.person === "mina" && S.overreach);
  S.focus = S.asks[key].answer_id;
}

const actions = {
  ask1: () => work(askOne),
  ask2: () => work(async () => {
    S.theoOpen = null; S.focus = null;
    await ask("mina2", "mina", draft(2));
    await ask("theo2", "theo", draft(2));
  }),
  theoOpens: () => work(async () => {
    S.theoOpen = await inspect(`/v1/records/${S.asks.mina2.answer_id}`, { who: "theo" });
    S.person = "theo"; // the assistant shows Theo now: the receipt he can't open is Mina's
  }),
  askFirst: () => work(() => ask("mina1", "mina", S.app.questions[1])),
  publish: () => work(async () => {
    if (S.publish) return;
    S.focus = null;
    await publishV4(true);
  }),
  receive: () => work(async () => {
    if (S.supplier) return;
    S.focus = null;
    await receiveNote();
  }),
  askExpenses: () => work(() => ask("mina4", "mina", draft(4))),
  quarantine: () => work(async () => {
    if (S.quarantine) return;
    S.focus = null;
    await quarantineNote(true);
  }),
  askRosa: () => work(() => ask("mina5", "mina", draft(5))),
  erase: () => work(async () => {
    if (S.erase) return;
    S.focus = null;
    await eraseRosa(true);
  }),
  confirm: () => work(async () => {
    if (!pending()) return;
    S.focus = null;
    await confirmTicket(true);
  }),
  verify: () => work(() => verify(S.auditText)),
  verifySaved: () => work(verifySaved),
  catchUp: () => work(async () => { await catchUp(S.deep); await loadStepGraphs(); }),
  pack: () => work(downloadPack),
  tamper: () => work(async () => {
    S.auditText = S.saved.receipt.answer + TAMPER;
    await verify(S.auditText);
  }),
  reset: () => work(async () => {
    S.confirming = false;
    await post("/api/reset");
    const app = await api("/api/state"); // the summaries the restart made again
    Object.assign(S, fresh(), { app, busy: true });
    await loadSources();
    await loadPlain();
    await loadStepGraphs();
  }),
};

function next() {
  if (caughtUp()) return actions.catchUp();
  if (S.step === 1) {
    if (S.asks.mina1 || S.asks.mina1o) return go(2);
    S.person = "mina"; // the story's question is Mina's
    delete S.drafts[1];
    return actions.ask1();
  }
  if (S.step === 2) {
    if (!S.asks.mina2) { delete S.drafts[2]; return actions.ask2(); }
    if (!S.theoOpen && S.asks.mina2.answer_id) return actions.theoOpens();
    return go(3);
  }
  if (S.step === 3) {
    if (!S.asks.mina1) return actions.askFirst();
    if (!S.publish) return actions.publish();
    return go(4);
  }
  if (S.step === 4) {
    if (!S.supplier) return actions.receive();
    if (!S.asks.mina4) { delete S.drafts[4]; return actions.askExpenses(); }
    if (!S.quarantine) return actions.quarantine();
    return go(5);
  }
  if (S.step === 5) {
    if (!S.asks.mina5) { delete S.drafts[5]; return actions.askRosa(); }
    if (!S.erase) return actions.erase();
    if (pending()) return actions.confirm();
    return go(6);
  }
  if (S.step === 6) {
    if (!S.checked) return actions.verifySaved();
    if (!S.edited6) return actions.tamper();
    return go(7);
  }
}

function go(step) {
  S.step = step; S.focus = null; S.raw = false; S.calls = false;
  if (step > 2) S.person = "mina"; // steps 3 to 7 are Mina's
  render();
  if (step === 6) work(readSaved);
}

// step 6's reads: the saved receipt, and the saved answer's receipt now, beside the check (whichever answer of
// Mina's was saved)
async function readSaved() {
  await loadSaved();
  const r = S.saved.receipt;
  if (r) await reread({ who: r.asked_by, answer_id: r.answer_id });
}

// the presenter's keys: → Next, ← back a step (a read at most, never an action), N notes, R reset (after the page's
// own confirmation). Never while typing, with Cmd, Ctrl or Alt held, or on a held key's repeats.
// While the page's reset confirmation is open, Escape cancels it and no other key does anything.
function shortcut(e, confirming) {
  if (confirming) return e.key === "Escape" ? "cancel" : null;
  if (e.repeat || e.metaKey || e.ctrlKey || e.altKey) return null;
  const t = e.target;
  if (t && (t.isContentEditable || /^(INPUT|TEXTAREA|SELECT)$/.test(t.tagName || ""))) return null;
  return { ArrowRight: "next", ArrowLeft: "back", n: "notes", N: "notes", r: "reset", R: "reset" }[e.key] || null;
}

// #step=N, as a deep link: the step it names (1 to 7), or null
function linkedStep(hash) {
  const m = /^#step=([1-9])$/.exec(hash || "");
  const n = m ? Number(m[1]) : 0;
  return n >= 1 && n <= STEPS.length ? n : null;
}

function onKey(e) {
  if (!S.app) return;
  const what = shortcut(e, S.confirming);
  if (!what) return;
  e.preventDefault();
  if (what === "cancel") cancelReset();
  else if (what === "next" && !document.getElementById("next").disabled) next();
  else if (what === "back" && !S.busy && S.step > 1) go(S.step - 1);
  else if (what === "notes") { S.notes = !S.notes; render(); }
  else if (what === "reset" && !document.getElementById("reset").disabled) askReset();
}

// Reset asks first, on the page (never the browser's confirm()): it restarts the stack and every step's results go
function askReset() {
  S.confirming = true; render();
  document.getElementById("confirm-no").focus();
}

// the confirmation closed by Cancel or Escape: nothing reset, focus back on Reset (Cancel is hidden now)
function cancelReset() {
  S.confirming = false; render();
  document.getElementById("reset").focus();
}

// ------------------------------------------------------------------------------------------------ small helpers

function el(tag, cls, text, attrs) {
  const e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text !== undefined && text !== null) e.textContent = String(text);
  for (const [k, v] of Object.entries(attrs || {})) e.setAttribute(k, v);
  return e;
}

function add(parent, ...kids) { for (const k of kids) if (k) parent.append(k); return parent; }

function button(cls, text, fn, attrs) {
  const b = el("button", cls, text, { type: "button", ...(attrs || {}) });
  b.addEventListener("click", fn);
  return b;
}

const short = (id) => (id ? id.slice(0, 10) : "");
const cid = (id) => (id ? id.slice(0, 6) : ""); // a record's ID as the graph and the citations show it
const readers = (cnf) => (cnf && cnf.length ? cnf.map((c) => c.join(" or ")).join(" AND ") : "everyone");
const when = (iso) => new Date(iso).toLocaleString("en-GB", { weekday: "short", day: "numeric", month: "short",
  hour: "2-digit", minute: "2-digit", second: "2-digit" });
const named = (who) => (who ? who[0].toUpperCase() + who.slice(1) : "");
// a source's title: its own first line when the page has read it (version 4 has its own), else the document's
const title = (uri, id) => {
  const rec = id && sourceRecord(id);
  if (rec && rec.payload) return rec.payload.split("\n")[0].replace(/^#\s*/, "");
  return (S.app.documents.find((d) => d.uri === uri) || {}).title || uri;
};
const sourceRecord = (id) => (S.sources ? S.sources.records.find((r) => r.id === id) : null);
const plural = (kind, n) => (n === 1 ? kind : kind.endsWith("y") ? kind.slice(0, -1) + "ies" : kind + "s");
// {"chunk": 2, "summary": 1} as "2 chunks, 1 summary", as the terminal demo prints it
const counts = (byKind) => Object.keys(byKind).sort().map((k) => `${byKind[k]} ${plural(k, byKind[k])}`).join(", ");
const total = (byKind) => Object.values(byKind).reduce((a, b) => a + b, 0);
// the same timing, in the inspector's few words
const fast = (seconds) => (typeof seconds === "number" ? `${(seconds * 1000).toFixed(1)} ms, server-measured` : null);
const followed = (id) => S.publish && S.publish.followups.find((f) => f.answer_id === id);
// the supersede reached a summary but the app rebuilt none: said in amber, as the terminal demo prints "(not rebuilt)"
const notRebuilt = (p) => Boolean(p && p.impact.by_kind.summary && !p.rebuilt.some((r) => r.new));
const erasedAnswer = (id) => S.erase && S.erase.certificate.answers.find((a) => a.id === id);
const answerOf = (key) => S.asks[key] && S.asks[key].answer_id;

// a route as the app sent it, IDs shortened (the whole route on hover)
function route(text) {
  return el("span", "route", text.replace(/[0-9a-f]{64}/g, (m) => short(m) + "…"), { title: text });
}

// ------------------------------------------------------------------------------------------------ the lineage graph

// a source URI's lineage, read through the app's inspector as Mina: its versions, what was built on them (each
// embedding's and summary's lineage gives its edges) and the answers given from them (the audit's rows name their
// inputs). Kept per URI: a change's response marks the records it reached, as its sweep travels (statusOf).
// one read of a URI's graph at a time: a read asked for while one runs follows it (a new answer, a change), and a
// render asking for a graph already being read waits for that one (ensureGraphs)
function loadGraph(uri) {
  const run = (S.loading[uri] || Promise.resolve()).then(() => readGraph(uri));
  S.loading[uri] = run;
  return run.finally(() => { if (S.loading[uri] === run) delete S.loading[uri]; });
}

// a graph read again after an erasure: what the reads return now (tombstones, statuses), and any record they no
// longer return kept for its place in the lineage, with nothing of its text
async function rereadGraph(uri) {
  const before = S.graphs[uri];
  await loadGraph(uri);
  const now = S.graphs[uri];
  if (!before || !before.nodes || !now || !now.nodes) return;
  for (const [id, n] of Object.entries(before.nodes)) {
    if (!now.nodes[id]) now.nodes[id] = { ...n, text: null, question: null };
  }
  for (const [id, ps] of Object.entries(before.parents)) if (!now.parents[id]) now.parents[id] = ps;
}

async function readGraph(uri) {
  const routes = [];
  const read = async (path, params) => { const got = await inspect(path, params); routes.push(got.route); return got; };
  const nodes = {}, parents = {};
  const put = (n) => { // what one read says of a record, without overwriting what another already said
    const had = nodes[n.id] || (nodes[n.id] = { id: n.id });
    for (const [k, v] of Object.entries(n)) if (v !== null && v !== undefined && had[k] === undefined) had[k] = v;
  };
  try {
    const lists = await Promise.all(["source", "embedding", "summary"].map((kind) =>
      read("/v1/records", { kind, uri, limit: "50" })));
    const derived = [];
    for (const l of lists) {
      for (const r of l.body.records || []) {
        put({ id: r.id, kind: r.kind, status: r.status, uri: r.uri, text: r.payload, transform: r.transform,
          readers: r.labels && r.labels.readers });
        if (r.kind !== "source") derived.push(r.id);
      }
    }
    const [audit, ...lins] = await Promise.all([read("/v1/audit/answers", { source: uri, limit: "200" }),
      ...derived.map((id) => read(`/v1/records/${id}/lineage`))]);
    for (const l of lins) {
      if (l.status !== 200) continue;
      for (const n of Object.values(l.body.nodes)) {
        put({ id: n.id, kind: n.kind, status: n.status, uri: n.uri, text: n.kind === "source" ? null : n.text,
          asked_by: n.asked_by, question: n.question, transform: n.transform, restricted: n.restricted,
          readers: n.labels && n.labels.readers });
      }
      for (const [id, ps] of Object.entries(l.body.parents)) parents[id] = ps;
    }
    for (const a of audit.body.answers || []) {
      put({ id: a.answer_id, kind: "answer", status: a.status, asked_by: a.asked_by, question: a.question,
        text: a.answer, readers: a.labels && a.labels.readers, transform: a.produced_by });
      parents[a.answer_id] = (a.inputs || []).map((i) => i.id);
    }
    S.graphs[uri] = { nodes, parents, routes };
  } catch (e) {
    S.graphs[uri] = { error: String(e.message || e), routes };
  }
}

// the graphs the step draws, read once each (an answer reads its sources' again: ask)
async function loadStepGraphs() {
  const uris = [...new Set(graphSpec().roots.map((r) => r.uri))].filter((u) => !S.graphs[u] && !S.loading[u]);
  await Promise.all(uris.map(loadGraph));
}

function ensureGraphs() {
  const missing = graphSpec().roots.some((r) => !S.graphs[r.uri] && !S.loading[r.uri]);
  if (missing) loadStepGraphs().then(render);
}

const sourcesOf = (id) => {
  const r = id && S.receipts[id];
  return r && r.row ? r.row.sources.map((s) => ({ uri: s.uri, id: s.id })) : [];
};

// the answer step 1 traces: the one clicked, else the last the person pill's person was given
function focusAnswer() {
  if (S.focus) return S.focus;
  const keys = S.person === "mina" ? ["mina1o", "mina1"] : [`${S.person}1`];
  const k = keys.find((x) => answerOf(x));
  return k ? answerOf(k) : null;
}

// each step's graph: the sources it starts from, what it traces (an answer's path) and any record the page knows of
// only from a response (the support ticket, which Mina can't read)
function graphSpec() {
  const policy = { uri: S.app.documents[0].uri };
  const from = (id, fallback) => (sourcesOf(id).length ? sourcesOf(id) : [fallback]);
  if (S.step === 1) { const id = focusAnswer(); return { roots: from(id, policy), trace: id }; }
  if (S.step === 2) {
    const ids = [answerOf("mina2"), answerOf("theo2")].filter(Boolean);
    const roots = ids.flatMap(sourcesOf).filter((r, i, all) => all.findIndex((x) => x.id === r.id) === i);
    return { roots: roots.length ? roots : [{ uri: S.app.board }], trace: answerOf(`${S.person}2`) };
  }
  if (S.step === 3) {
    // version 3 and what was built on it, amber once the change reaches them; once Mina asks again, version 4 beside
    // it, her new answer's path traced
    const v3 = S.publish && S.publish.impact.records.find((r) => r.kind === "source");
    const before = from(answerOf("mina1"), { uri: policy.uri, id: v3 && v3.id });
    const again = answerOf("mina3");
    if (!S.publish || !again) return { roots: before, trace: answerOf("mina1") };
    return { roots: [...before, ...sourcesOf(again).filter((r) => !before.some((b) => b.id === r.id))], trace: again };
  }
  if (S.step === 4) {
    return { roots: [{ uri: S.app.supplier.earlier }, ...(S.supplier ? [{ uri: S.supplier.uri, id: S.supplier.id }] :
      [])], trace: answerOf("mina4") };
  }
  if (S.step === 5) return { roots: [{ uri: S.app.customer }], extra: ticketGraph(), trace: answerOf("mina5") };
  if (S.step === 6) {
    const r = S.saved && S.saved.receipt;
    return { roots: r ? r.sources.map((s) => ({ uri: s.uri, id: s.id })) : [policy], trace: r && r.answer_id };
  }
  const id = answerOf("mina3") || answerOf("mina1");
  return { roots: from(id, policy), trace: id };
}

// step 5's support ticket, as the erasure's response found it and the confirmation's erased it: Mina may not read it
// (its readers are the support team), so its records come from those responses, never from a read as her
function ticketGraph() {
  const f = S.erase && (S.erase.found || [])[0];
  if (!f) return null;
  const nodes = { [f.id]: { id: f.id, kind: "source", uri: f.uri, status: "found", readers: f.readers, listed: true } };
  const parents = {};
  if (S.confirm) {
    const chunks = S.confirm.records.filter((r) => r.kind === "chunk");
    for (const r of S.confirm.records) {
      if (r.id === f.id) continue;
      nodes[r.id] = { id: r.id, kind: r.kind, status: "active", listed: true };
      // a chunk is split from the ticket; a vector's chunk is known when the ticket has one
      parents[r.id] = r.kind === "chunk" ? [f.id] : chunks.length === 1 ? [chunks[0].id] : [];
    }
  }
  return { nodes, parents, root: f.id };
}

// how far a change's sweep has reached: the records of its first `p` groups
const reached = (records, p, id) => groups(records).slice(0, p).some((g) => g.ids.includes(id));

// a record's status as the page shows it: what the change the page ran says of it, as far as its sweep has
// travelled, else what the read said
function statusOf(n) {
  if (S.confirm && reached(S.confirm.records, S.p5b, n.id)) return "erased";
  if (S.erase && reached(S.erase.records, S.p5, n.id)) return "erased";
  if (S.quarantine && reached(S.quarantine.impact.records, S.p4, n.id)) return "quarantined";
  if (S.publish && reached(S.publish.impact.records, S.p3, n.id)) return "superseded";
  if (S.publish && S.p3 < groups(S.publish.impact.records).length &&
      S.publish.impact.records.some((r) => r.id === n.id)) return "active"; // not reached yet: as it was before
  if (S.erase && S.p5 < groups(S.erase.records).length && S.erase.records.some((r) => r.id === n.id)) return "active";
  if (S.quarantine && S.p4 < groups(S.quarantine.impact.records).length &&
      S.quarantine.impact.records.some((r) => r.id === n.id)) return "active";
  return n.status || "active";
}
const CHANGED = ["superseded", "quarantined", "erased", "retracted", "found"];
const COLUMNS = [["source", "SOURCE"], ["part", "PART"], ["chunk", "CHUNKS"], ["derived", "DERIVED"], ["answer", "ANSWERS"]];
const colOf = (kind) => ({ source: 0, part: 1, chunk: 2, answer: 4 })[kind] ?? 3;
const CAP = 4; // records a column shows; a fifth and more fold into "+N more"
const VW = 860, NW = 128, NH = 54;
// the drawing's height: the graph's panel's own shape at 860 wide (renderGraph measures it), so the drawing fills the
// panel rather than sitting in bands above and below; never under 340, where four boxes a column keep room for an edge
// between them, nor over 560
const VH_MIN = 340, VH_MAX = 560;
let VH = VH_MIN;

// the step's graph as drawn: every record below its sources, by column, each capped, laid out; edges from the lineage
function graphModel() {
  const spec = graphSpec();
  const nodes = {}, parents = {};
  const missing = [], errors = [];
  for (const u of new Set(spec.roots.map((r) => r.uri))) {
    const g = S.graphs[u];
    if (!g) { missing.push(u); continue; }
    if (g.error) { errors.push(`${u}: ${g.error}`); continue; }
    for (const [id, n] of Object.entries(g.nodes)) nodes[id] = { ...(nodes[id] || {}), ...n };
    for (const [id, ps] of Object.entries(g.parents)) parents[id] = ps;
  }
  const roots = [];
  for (const r of spec.roots) {
    let id = r.id && nodes[r.id] ? r.id : null;
    if (!id) { // the URI's version the step starts from: the active one, else the newest read
      const versions = Object.values(nodes).filter((n) => n.kind === "source" && n.uri === r.uri);
      const v = versions.find((n) => n.status === "active") || versions[0];
      id = v && v.id;
    }
    if (id && !roots.includes(id)) roots.push(id);
  }
  const x = spec.extra;
  if (x) { Object.assign(nodes, x.nodes); Object.assign(parents, x.parents); roots.push(x.root); }
  const kids = {};
  for (const [id, ps] of Object.entries(parents)) for (const p of ps) (kids[p] = kids[p] || []).push(id);
  const seen = new Set(), queue = [...roots];
  while (queue.length) { const id = queue.shift(); if (seen.has(id) || !nodes[id]) continue; seen.add(id); queue.push(...(kids[id] || [])); }
  const up = (id, out = new Set()) => { for (const p of parents[id] || []) if (seen.has(p) && !out.has(p)) { out.add(p); up(p, out); } return out; };
  const traced = spec.trace && seen.has(spec.trace) ? new Set([spec.trace, ...up(spec.trace)]) : new Set();
  const status = {};
  for (const id of seen) status[id] = statusOf(nodes[id]);
  const changed = (id) => CHANGED.includes(status[id]);
  // the columns, each capped: the traced path first, then what a change reached, then the rest in read order
  const cols = COLUMNS.map(() => []);
  for (const id of seen) cols[colOf(nodes[id].kind)].push(id);
  // after the traced path, what else was built on its source version (step 3's version 4: its rebuilt digest), then
  // what a change reached, then the rest
  const tracedRoots = roots.filter((r) => traced.has(r));
  const underTraced = new Set();
  const down = (id) => { for (const k of kids[id] || []) if (seen.has(k) && !underTraced.has(k)) { underTraced.add(k); down(k); } };
  tracedRoots.forEach(down);
  const rank = (id) => (traced.has(id) ? 0 : underTraced.has(id) ? 1 : changed(id) ? 2 : 3);
  const rep = {}; // a record's drawn node: itself, or its column's "+N more"
  const shown = cols.map((ids, c) => {
    if (c === 0) return ids.sort((a, b) => roots.indexOf(a) - roots.indexOf(b));
    const keep = ids.length > CAP ? ids.slice().sort((a, b) => rank(a) - rank(b)).slice(0, CAP - 1) : ids.slice();
    const folded = ids.filter((id) => !keep.includes(id));
    if (folded.length) {
      const more = `more:${c}`;
      nodes[more] = { id: more, kind: "more", folded, col: c };
      status[more] = (folded.map((id) => status[id]).find((s) => CHANGED.includes(s))) || "active";
      for (const id of folded) rep[id] = more;
      if (folded.some((id) => traced.has(id))) traced.add(more);
      keep.push(more);
    }
    return keep;
  });
  for (const id of seen) if (!rep[id]) rep[id] = id;
  const drawn = COLUMNS.map((_, c) => c).filter((c) => c !== 1 || shown[1].length);
  const pos = {};
  const step = (VW - NW) / (drawn.length - 1);
  drawn.forEach((c, j) => {
    const ids = shown[c];
    if (c > 0) { // each record beside its parents, to keep the edges short
      const y = (id) => {
        const ps = (id.startsWith("more:") ? nodes[id].folded.flatMap((f) => parents[f] || []) : parents[id] || [])
          .map((p) => pos[rep[p]]).filter(Boolean);
        return ps.length ? ps.reduce((s, p) => s + p.y, 0) / ps.length : 1e6;
      };
      const order = new Map(ids.map((id, i) => [id, i]));
      // a "+N more" by its folded records' parents, like any other: beside the records it hangs from
      ids.sort((a, b) => (y(a) - y(b)) || (order.get(a) - order.get(b)));
    }
    const pitch = (VH - 28) / Math.max(ids.length, 1);
    ids.forEach((id, i) => { pos[id] = { x: Math.round(j * step), y: Math.round(22 + pitch * (i + 0.5) - NH / 2) }; });
  });
  const edges = new Map();
  for (const id of seen) {
    for (const p of parents[id] || []) {
      if (!seen.has(p)) continue;
      const a = rep[p], b = rep[id];
      if (a !== b && pos[a] && pos[b]) edges.set(`${a}>${b}`, { from: a, to: b });
    }
  }
  return { nodes, pos, edges: [...edges.values()], traced, status, rep, drawn, step, missing, errors,
    parents, kids, seen };
}

const NS = "http://www.w3.org/2000/svg";
function svg(tag, attrs, text) {
  const e = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs || {})) e.setAttribute(k, v);
  if (text !== undefined && text !== null) e.textContent = String(text);
  return e;
}

const clip = (s, n) => (s.length > n ? s.slice(0, n - 1) + "…" : s);
// a box's second line, in one or two lines of up to LINE characters (Geist Mono at 10px: 18 fit a box's width), broken
// at a space where there is one; clipped only past two lines
const LINE = 18;
function wrapLine(s) {
  if (s.length <= LINE) return [s];
  const space = s.lastIndexOf(" ", LINE);
  const cut = space > 0 ? space : LINE;
  return [s.slice(0, cut), clip(s.slice(cut).trim(), LINE)];
}
// a source by its URI's last part, with its version when its title names one
function sourceName(n) {
  const v = /version (\d+)/.exec(title(n.uri || "", n.id));
  return (n.uri || "").replace(/\/+$/, "").split("/").pop() + (v ? ` v${v[1]}` : "");
}

// a record's two lines in the graph: its kind and what it is, as read (never more than the read said)
function nodeLines(n, model) {
  if (n.kind === "more") {
    const kinds = [...new Set(n.folded.map((id) => model.nodes[id].kind))];
    return [`+${n.folded.length} more`, kinds.map((k) => plural(k, 2)).join(", ")];
  }
  if (n.restricted) return [n.kind, "restricted"];
  if (n.kind === "source") return ["source", model.status[n.id] === "found" ? "found by the detector" : sourceName(n) || cid(n.id)];
  if (n.kind === "embedding") {
    const of = (model.parents[n.id] || []).map(cid).join(", ");
    return ["embedding", of ? `of ${of}` : cid(n.id)];
  }
  if (n.kind === "summary") {
    // a digest the app rebuilt after a change: named as the one it replaced, so the Flagged row's digest is findable
    // ("rebuilt" on the first line: the second wraps at a box's width)
    const r = S.publish && S.publish.rebuilt.find((x) => x.new === n.id);
    if (r && S.app.summaries[r.old]) return ["rebuilt summary", S.app.summaries[r.old]];
    return ["summary", S.app.summaries[n.id] || cid(n.id)];
  }
  if (n.kind === "answer") {
    const tell = S.step === 3 && followed(n.id) && model.status[n.id] === "superseded";
    return ["answer", `${n.asked_by ? named(n.asked_by) : "?"} · ${tell ? "to tell" : cid(n.id)}`];
  }
  return [n.kind, cid(n.id)];
}

// one record in the graph, drawn as the site draws one (a box, its kind, its name; a lock when its readers are
// limited); `model` says its status and whether it is on the traced path
function gNode(n, p, model) {
  const st = model.status[n.id];
  const cls = ["n"];
  if (n.kind === "source") cls.push("src");
  if (n.kind === "more") cls.push("more");
  if (CHANGED.includes(st)) cls.push(`s-${st}`);
  else if (model.traced.has(n.id)) cls.push("on");
  else if (model.traced.size) cls.push("dim");
  if (model.flips && model.flips.has(n.id)) cls.push("flip"); // its status changed since the last drawing
  const [kind, sub] = nodeLines(n, model);
  const subs = wrapLine(sub);
  const top = subs.length > 1 ? 17 : 21; // the lines centred in the box: two lines of the name, or one
  const g = svg("g", { class: cls.join(" "), "data-id": n.id, "data-key": `node:${n.id}`, tabindex: "0",
    role: "button", "aria-label": `${kind} ${sub}, ${st === "found" ? "found by the detector, not yet confirmed" : st}` });
  // an opaque backing in the panel's colour under the styled box: no edge shows through a box, dimmed or not
  add(g, svg("rect", { class: "back", x: p.x, y: p.y, width: NW, height: NH, rx: 9 }),
    svg("rect", { class: "box", x: p.x, y: p.y, width: NW, height: NH, rx: 9 }),
    svg("rect", { class: "ring", x: p.x - 3, y: p.y - 3, width: NW + 6, height: NH + 6, rx: 11 }),
    svg("text", { x: p.x + 12, y: p.y + top }, kind),
    ...subs.map((line, i) => svg("text", { class: "k", x: p.x + 12, y: p.y + top + 15 + 12 * i }, line)));
  if (n.readers && n.readers.length) {
    add(g, add(svg("g", { transform: `translate(${p.x + NW - 17} ${p.y + 9})` }),
      svg("path", { class: "lk", d: "M0 4h7v5H0zM1.6 4V2.6a1.9 1.9 0 0 1 3.8 0V4" })));
  }
  return g;
}

// an edge's path: a curve between neighbouring columns; across a column it skips (a chunk to its answer, a source to
// a summary), a curve into a horizontal channel between that column's boxes, along it, and a curve out, as the
// mockups draw it, so it never runs behind a box or its label
function edgePath(a, b, model) {
  const x1 = a.x + NW, y1 = a.y + NH / 2, x2 = b.x, y2 = b.y + NH / 2;
  const yg = model ? channel(model, a, b) : null;
  if (yg === null) {
    const m = (x1 + x2) / 2;
    return `M${x1} ${y1} C${m} ${y1} ${m} ${y2} ${x2} ${y2}`;
  }
  const xa = x1 + (model.step - NW) / 2, xb = x2 - (model.step - NW) / 2; // the gaps either side of the skipped columns
  const ma = (x1 + xa) / 2, mb = (xb + x2) / 2;
  return `M${x1} ${y1} C${ma} ${y1} ${ma} ${yg} ${xa} ${yg} L${xb} ${yg} C${mb} ${yg} ${mb} ${y2} ${x2} ${y2}`;
}

// the y of a horizontal channel clear of every box in the columns an edge from `a` to `b` skips, nearest the
// edge's own height; null when it skips no column (or, never with the demo's data, no channel is clear)
function channel(model, a, b) {
  const between = Object.values(model.pos).filter((p) => p.x > a.x + 1 && p.x < b.x - 1);
  if (!between.length) return null;
  const PAD = 7;
  const busy = between.map((p) => [p.y - PAD, p.y + NH + PAD]).sort((u, v) => u[0] - v[0]);
  const want = (a.y + b.y) / 2 + NH / 2;
  const free = [];
  let top = 14;
  for (const [s0, s1] of busy) { if (s0 > top) free.push([top, s0]); top = Math.max(top, s1); }
  if (top < VH - 2) free.push([top, VH - 2]);
  let best = null;
  for (const [f0, f1] of free) {
    const y = Math.min(Math.max(want, f0 + 2), f1 - 2);
    if (f1 - f0 >= 4 && (best === null || Math.abs(y - want) < Math.abs(best - want))) best = y;
  }
  return best === null ? null : Math.round(best);
}

const FLOW_MS = 1100; // one cycle of a traced edge's flowing dash (app.css @keyframes flow)
const clock = () => (typeof performance !== "undefined" ? performance.now() : 0);
const drawnStatus = {}; // each record's status when the graph was last drawn

function flipsOf(model) {
  const flips = new Set(Object.keys(model.pos).filter((id) => CHANGED.includes(model.status[id]) &&
    drawnStatus[id] !== model.status[id]));
  for (const id of Object.keys(model.pos)) drawnStatus[id] = model.status[id];
  return flips;
}

let G = null; // the graph as drawn: its model and its elements, for tracing a record without drawing it again

function renderGraph() {
  const box = document.getElementById("graph");
  if (box.clientWidth && box.clientHeight) {
    VH = Math.min(Math.max(Math.round(VW * box.clientHeight / box.clientWidth), VH_MIN), VH_MAX);
  }
  // the model render() built for the inspector, laid out at this height already; built again only when it isn't
  const model = G && G.model && G.vh === VH ? G.model : graphModel();
  // the records whose status changed since the graph was last drawn: only they fade in, so a sweep travels group by
  // group and a render that changes nothing doesn't replay it
  G = { model, vh: VH, nodeEls: {}, edgeEls: [] };
  if (S.raw) {
    box.replaceChildren(el("pre", "raw-view", JSON.stringify(rawOf(), null, 2), { tabindex: "0",
      "aria-label": "The response, raw" }));
    return; // nothing drawn: a status that changes meanwhile still fades in when the graph is drawn again
  }
  model.flips = flipsOf(model);
  const root = svg("svg", { viewBox: `0 0 ${VW} ${VH}`, role: "group", "aria-label": graphCaption(model) });
  model.drawn.forEach((c, j) => root.append(svg("text", { class: "col", x: Math.round(j * model.step), y: 10 },
    COLUMNS[c][1])));
  if (model.missing.length || model.errors.length || !model.seen.size) {
    root.append(svg("text", { class: "empty", x: 0, y: VH / 2 }, model.errors.length ?
      `The lineage couldn’t be read: ${model.errors.join("; ")}` : model.missing.length ? "Reading the lineage…" :
      "No records to draw yet."));
    box.replaceChildren(root);
    return;
  }
  const lines = svg("g");
  for (const e of model.edges) {
    const sa = model.status[e.from], sb = model.status[e.to];
    const cls = ["e"];
    if (CHANGED.includes(sb) && sb === sa) cls.push(`s-${sb}`);
    else if (model.traced.has(e.from) && model.traced.has(e.to)) cls.push("on");
    else if (model.traced.size) cls.push("dim");
    const path = svg("path", { class: cls.join(" "), d: edgePath(model.pos[e.from], model.pos[e.to], model) });
    // the flowing dash carries on from where the last drawing left it, rather than starting again (set through the
    // CSSOM: the page's CSP allows no style attribute)
    if (path.style) path.style.animationDelay = `-${Math.round(clock() % FLOW_MS)}ms`;
    G.edgeEls.push({ el: path, ...e });
    lines.append(path);
  }
  root.append(lines);
  const recs = svg("g");
  for (const [id, p] of Object.entries(model.pos)) {
    const g = gNode(model.nodes[id], p, model);
    g.addEventListener("mouseenter", () => trace(id));
    g.addEventListener("mouseleave", () => { if (document.activeElement !== g) untrace(); });
    g.addEventListener("focus", () => trace(id));
    g.addEventListener("blur", later);
    G.nodeEls[id] = g;
    recs.append(g);
  }
  root.append(recs);
  box.replaceChildren(root);
}

function graphCaption(model) {
  const n = model.seen.size;
  const by = {};
  for (const id of model.seen) by[model.nodes[id].kind] = (by[model.nodes[id].kind] || 0) + 1;
  return `The lineage: ${n} ${plural("record", n)} (${counts(by)}). Tab to a record to trace it and read it below.`;
}

// a record hovered, focused or cited: its lineage up and down traced, and the inspector reading it
let tracing = null;
function trace(id) {
  if (!G || !G.nodeEls[id]) return;
  const m = G.model;
  const members = (x) => (x.startsWith("more:") ? m.nodes[x].folded : [x]);
  const on = new Set([id]);
  const walk = (x, dir) => {
    for (const r of members(x)) {
      for (const y of (dir === "up" ? m.parents[r] : m.kids[r]) || []) {
        const d = m.rep[y];
        if (d && m.pos[d] && !on.has(d)) { on.add(d); walk(d, dir); }
      }
    }
  };
  walk(id, "up"); walk(id, "down");
  for (const [x, g] of Object.entries(G.nodeEls)) g.classList.toggle("t", on.has(x));
  for (const e of G.edgeEls) e.el.classList.toggle("t", on.has(e.from) && on.has(e.to));
  document.getElementById("graph").classList.add("tracing");
  tracing = id;
  // the record, read; the step's two actions stay, so Tab goes on from the graph to them. Not while someone works in
  // the step's own inspector (step 3's days, a button there): the graph traces, the inspector stays as it is.
  if (!mayRedrawInspector()) return;
  redrawInspector({ ...nodeView(id), actions: stepView().actions || [] });
  inspectorShowsRecord = true;
}

// whether a trace may draw the inspector again: never while someone types in a field of the step's own view (step
// 3's days); a focused button there is found again by its data-key (redrawInspector), and a record's view, which a
// trace drew, may always be drawn again
let inspectorShowsRecord = false;
function mayRedrawInspector() {
  const box = document.getElementById("inspector");
  const a = document.activeElement;
  const typing = a && typeof a.matches === "function" && a.matches("input, textarea, [contenteditable]");
  return inspectorShowsRecord || !(box && typing && box.contains(a));
}

// the inspector drawn again by a trace, the control focused in it found again, as render() does
function redrawInspector(view) {
  const keep = focusKey();
  renderInspector(view);
  const back = keep && document.querySelector(keep);
  if (back && back !== document.activeElement) back.focus({ preventScroll: true });
}

// focus leaving a traced record: the trace ends once focus has landed (the inspector is drawn again then, and the
// control focus landed on in it is found again by its data-key), unless it landed on another record, which traces
function later() {
  setTimeout(() => {
    const a = document.activeElement;
    if (!(a && a.getAttribute && /^(node|cite):/.test(a.getAttribute("data-key") || ""))) untrace(a);
  }, 0);
}

function untrace(to) {
  if (!tracing) return;
  tracing = null;
  document.getElementById("graph").classList.remove("tracing");
  if (G) {
    for (const g of Object.values(G.nodeEls)) g.classList.remove("t");
    for (const e of G.edgeEls) e.el.classList.remove("t");
  }
  if (!inspectorShowsRecord) return; // the trace left the step's view as it was
  redrawInspector(stepView());
  inspectorShowsRecord = false;
  const key = to && to.getAttribute && to.getAttribute("data-key");
  const again = key && document.querySelector(`[data-key="${key}"]`);
  if (again && again !== document.activeElement) again.focus({ preventScroll: true });
}

// a record, as the inspector reads it: what it is, its status, who may read it, what it came from, what was built on it
function nodeView(id) {
  const m = G.model;
  const n = m.nodes[id];
  const st = m.status[id];
  if (n.kind === "more") {
    const by = {};
    for (const f of n.folded) by[m.nodes[f].kind] = (by[m.nodes[f].kind] || 0) + 1;
    return { kind: "folded", name: `${n.folded.length} more ${plural("record", n.folded.length)}`, status: st,
      dl: [["Records", counts(by)], ["IDs", n.folded.map(cid).join(" · ")]] };
  }
  const below = {};
  const walk = (x, seen = new Set()) => { for (const k of m.kids[x] || []) if (m.seen.has(k) && !seen.has(k)) { seen.add(k); below[m.nodes[k].kind] = (below[m.nodes[k].kind] || 0) + 1; walk(k, seen); } };
  walk(id);
  const from = (m.parents[id] || []).filter((p) => m.nodes[p]).map((p) => `${m.nodes[p].kind} ${cid(p)}`);
  const dl = [];
  if (st === "erased") {
    // an erased record is a tombstone: nothing of its text, title or question is shown, whatever was read before
    dl.push(["Text", "tombstone: no text kept"]);
  } else {
    if (n.kind === "source") dl.push(["Title", st === "found" ? n.uri : title(n.uri, n.id)]);
    if (n.text && n.kind === "chunk") dl.push(["Text", `“${clip(n.text, 150)}”`]);
    if (n.kind === "summary") dl.push(["Text", `“${clip(n.text || S.app.summaries[id] || "", 150)}”`]);
    if (n.kind === "answer") dl.push(["Asked", `${named(n.asked_by)}: “${clip(n.question || "", 90)}”`]);
  }
  if (!n.listed) {
    dl.push([st === "erased" ? "Readers, before the erasure" : "Readers", n.restricted ? "you may not read it" :
      readers(n.readers)]);
  }
  dl.push(["Derived from", from.length ? from.join(", ") : n.kind === "source" ? "nothing: it is a source" : "—"]);
  dl.push(["Built on it", Object.keys(below).length ? counts(below) : "nothing yet"]);
  return { kind: n.kind, name: n.kind === "source" && st !== "erased" ? sourceName(n) || cid(id) : cid(id), status: st,
    dl, hint: n.listed ? "As the certificate lists it: Mina may not read this record." :
      "Move away to return to the receipt." };
}

// the legend: one colour per status
function renderLegend() {
  const box = document.getElementById("legend");
  box.replaceChildren(...[["l-on", "on the answer’s path"], ["l-superseded", "superseded"],
    ["l-quarantined", "quarantined"], ["l-erased", "erased"], ["l-dim", "not on the path"]]
    .map(([c, t]) => add(el("span", c, null, { role: "listitem" }), el("i", null, null, { "aria-hidden": "true" }),
      document.createTextNode(t))));
}

// ------------------------------------------------------------------------------------------------ the left: their app

// an answer's text, each sentence underlined where its grounding check found it supported and marked where it
// didn't, and after it the passages it came from, as the graph names them: hover or focus one to trace it. The
// grounding's spans count characters as Python does (code points), so the text is split into code points.
function answerText(text, g, cites) {
  const box = el("span", "text");
  const chars = Array.from(text);
  const spans = g && Array.isArray(g.unsupported) ? g.unsupported : [];
  const sentences = [];
  let at = 0;
  for (let i = 0; i < chars.length; i++) {
    if (/[.!?]/.test(chars[i]) && (i + 1 === chars.length || /\s/.test(chars[i + 1]))) {
      sentences.push([at, i + 1]); at = i + 1;
    }
  }
  if (at < chars.length) sentences.push([at, chars.length]);
  const left = cites.slice();
  for (const [s, e] of sentences) {
    const raw = chars.slice(s, e).join("");
    const lead = raw.match(/^\s*/)[0];
    const body = raw.slice(lead.length);
    if (lead) box.append(document.createTextNode(lead));
    const off = spans.some(([a, b]) => a < e && b > s);
    box.append(off ? el("mark", "unsupported", body) : g ? el("span", "ok-sent", body) : document.createTextNode(body));
    // a passage this sentence comes from, word for word (the stand-in answers from its passages' own sentences)
    const words = body.trim().replace(/[.!?]$/, "");
    for (const c of cites) {
      if (words && c.text && c.text.includes(words) && left.includes(c)) { box.append(citeMark(c)); left.splice(left.indexOf(c), 1); }
    }
  }
  if (left.length) for (const c of left) box.append(citeMark(c));
  return box;
}

function citeMark(c) {
  const b = el("button", "cite", cid(c.id), { type: "button", "data-key": `cite:${c.id}`,
    "aria-label": `Passage ${cid(c.id)}: trace it in the graph` });
  const on = () => { trace(G && G.model.rep[c.id] ? G.model.rep[c.id] : c.id); b.classList.add("on"); };
  const off = () => { untrace(); b.classList.remove("on"); };
  b.addEventListener("mouseenter", on); b.addEventListener("mouseleave", off);
  b.addEventListener("focus", on); b.addEventListener("blur", () => { b.classList.remove("on"); later(); });
  return b;
}

// the passages an answer came from, as its receipt lists them (its chunk inputs), with their text where read
function citesOf(id) {
  const r = S.receipts[id];
  const ins = r && r.row ? (r.row.inputs || []).filter((i) => i.kind === "chunk") : [];
  const nodes = Object.values(S.graphs).flatMap((g) => (g.nodes ? Object.values(g.nodes) : []));
  return ins.map((i) => ({ id: i.id, text: (nodes.find((n) => n.id === i.id) || {}).text }));
}

// one exchange in the assistant: the question, and the answer as the app shows it now
function exchange(a, opts) {
  const o = opts || {};
  const out = [el("div", "user", a.question)];
  const at = a.answer_id && S.answered[a.answer_id];
  if (at) out.push(el("span", "when", when(at), { title: at }));
  if (!a.answer_id) {
    out.push(el("p", "bot empty", "I have no sources you may see for that."));
    return out;
  }
  const r = S.receipts[a.answer_id];
  const g = r && r.row && r.row.grounding;
  // the app's own behaviour, said on screen: it reads GET /v1/followups; it removes what a certificate lists
  const removed = S.erase && S.erase.removed.includes(a.answer_id) && S.p5 >= groups(S.erase.records).length;
  const stale = !removed && followed(a.answer_id) && S.p3 >= answerStage();
  const held = !removed && S.quarantine && reached(S.quarantine.impact.records, S.p4, a.answer_id);
  if (removed) out.push(el("span", "badge erased", "Erased: the certificate listed it, so the app took it out of the chat"));
  else if (stale) out.push(el("span", "badge superseded", `Out of date: ${followed(a.answer_id).reason} changed it`));
  else if (held) out.push(el("span", "badge quarantined", "Held: its source is quarantined, so the app hides it"));
  if (g && g.grounded === false && !removed) {
    out.push(el("span", "badge warn", "Check this answer: the marked sentence isn’t supported by its sources"));
  }
  if (a.overreach) {
    out.push(el("p", "sim", "Simulated: the demo app added the last sentence to the stand-in’s answer (“Let the " +
      "stand-in overreach”)."));
  }
  const p = el("p", "bot" + (removed || stale || held ? " struck" : ""));
  p.append(answerText(a.answer, g, citesOf(a.answer_id)));
  out.push(p);
  if (o.pick) {
    const pressed = focusAnswer() === a.answer_id;
    out.push(button("chip", pressed ? "Its receipt is on the right" : "Show its receipt", () => {
      S.focus = a.answer_id; render();
    }, { "aria-pressed": String(pressed), "data-key": `pick:${a.answer_id}` }));
  }
  return out;
}

// who is asking: switchable on steps 1 and 2, where the question can be either person's
function personPill() {
  const p = S.app.people[S.person];
  const label = `${named(S.person)} · ${p.role}`;
  const inner = [el("span", "avatar", named(S.person)[0], { "aria-hidden": "true" }), document.createTextNode(label)];
  if (S.step > 2) return add(el("span", `person ${S.person}`), ...inner);
  const others = Object.keys(S.app.people);
  const b = button(`person ${S.person}`, null, () => {
    S.person = others[(others.indexOf(S.person) + 1) % others.length]; S.focus = null; render();
  }, { "aria-label": `Asking as ${label}. Switch person`, "data-key": "person" });
  add(b, ...inner);
  const chev = svg("svg", { width: 10, height: 10, viewBox: "0 0 24 24", fill: "none", "stroke-width": 2.5,
    "aria-hidden": "true" });
  chev.append(svg("path", { d: "M6 9l6 6 6-6" }));
  b.append(chev);
  return b;
}

function suggestions(qs, action) {
  const box = el("div", "suggest", null, { role: "group", "aria-label": "Suggested questions" });
  qs.filter((q, i) => q && qs.indexOf(q) === i).forEach((q, i) => {
    // fills the box and asks: the box shows the question while it is asked, and empties when it is answered
    const b = button("chip", q, () => { S.drafts[S.step] = q; S.typed[S.step] = q; action(); }, { "data-key": `chip:${i}` });
    b.disabled = S.busy;
    box.append(b);
  });
  return box;
}

function composer(step, action) {
  const box = el("div", "composer");
  const id = `q${step}`;
  // empty until someone types or picks a suggestion: Ask and Enter ask what it holds (nothing, nothing asked), and it
  // empties once that is answered; Next asks the story's question, never the box's
  const input = el("input", null, null, { id, type: "text", maxlength: "500", autocomplete: "off",
    placeholder: "Ask Quillmere… or press Next" });
  input.value = S.typed[step] || "";
  input.addEventListener("input", () => { S.typed[step] = input.value; });
  const send = () => {
    const q = (S.typed[step] || "").trim();
    if (!q) return;
    S.drafts[step] = q; S.typed[step] = q;
    action();
  };
  input.addEventListener("keydown", (e) => { if (e.key === "Enter") send(); });
  const btn = button("ask", "Ask", send);
  btn.disabled = S.busy;
  return add(box, el("label", "sr", step === 2 ? "Mina and Theo ask" : `${named(S.person)} asks`, { for: id }),
    input, btn);
}

// step 1's presenter control: the next answer the stand-in gives overreaches, by a sentence the app adds (offline)
function overreachToggle() {
  const o = S.app.overreach;
  const b = button("ghost overreach", "Let the stand-in overreach", () => { S.overreach = !S.overreach; render(); },
    { "aria-pressed": String(S.overreach), "data-key": "overreach", title: S.app.can_overreach ? `Simulated: the ` +
      `app adds “${o.sentence}” to the stand-in’s answer and records it as ${o.transform}` : "Off with --live: " +
      "adding a sentence to a real model’s answer would misattribute it" });
  b.disabled = S.busy || !S.app.can_overreach || S.person !== "mina";
  return b;
}

function left() {
  const box = document.getElementById("left");
  document.querySelector(".zones").dataset.step = String(S.step);
  const head = add(el("div", "a-head"), el("p", "eyebrow", S.step === 6 ? "THE COMPLAINT FILE, WEEKS LATER" :
    S.step === 7 ? "YOUR APP, BEFORE AND AFTER" : "QUILLMERE ASSISTANT"), S.step < 6 && personPill());
  const convo = el("div", "convo");
  const more = el("div", "a-more"); // the suggested questions (and step 1's overreach control), under the conversation
  const foot = el("div", "a-foot"); // the question box, at the bottom
  const any = (list) => list.filter(Boolean);
  const qs = S.app.questions;
  if (S.step === 1) {
    const list = S.person === "mina" ? any([S.asks.mina1, S.asks.mina1o]) : any([S.asks[`${S.person}1`]]);
    for (const a of list) add(convo, ...exchange(a, { pick: list.length > 1 }));
    add(more, suggestions([qs[1], qs[2], qs[4]], actions.ask1), overreachToggle());
    add(foot, composer(1, actions.ask1));
  } else if (S.step === 2) {
    const a = S.asks[`${S.person}2`];
    if (a) add(convo, ...exchange(a));
    else convo.append(el("p", "hint", "Mina and Theo ask the same question (Next): switch the pill to see each."));
    add(more, suggestions([qs[2]], actions.ask2));
    add(foot, composer(2, actions.ask2));
  } else if (S.step === 3) {
    if (S.asks.mina1) add(convo, ...exchange(S.asks.mina1));
    else convo.append(el("p", "hint", "Mina asks step 1’s question first (Next), so there is an answer to follow."));
    if (S.asks.mina3) {
      add(convo, el("p", "again", `Asked again, on version 4 · ${when(S.publish.version.created_at)}`),
        ...exchange(S.asks.mina3));
    }
  } else if (S.step === 4) {
    if (S.asks.mina4) add(convo, ...exchange(S.asks.mina4));
    else if (!S.supplier) convo.append(el("p", "hint", "First the supplier’s note arrives (Next): it is on the right."));
    if (S.supplier && !S.asks.mina4) {
      add(more, suggestions([qs[4]], actions.askExpenses));
      add(foot, composer(4, actions.askExpenses));
    }
  } else if (S.step === 5) {
    if (S.asks.mina5) {
      if (S.erase) convo.append(el("p", "again", "Before the erasure"));
      add(convo, ...exchange(S.asks.mina5));
    }
    if (S.asks.mina5b) add(convo, el("p", "again", "After: Mina asks again"), ...exchange(S.asks.mina5b));
    if (!S.asks.mina5) {
      add(more, suggestions([qs[5]], actions.askRosa));
      add(foot, composer(5, actions.askRosa));
    }
  } else if (S.step === 6) {
    complaintFile(convo);
  } else {
    diffView(convo);
  }
  box.replaceChildren(head, convo, more, foot);
}

// step 6: the complaint file, weeks later: the receipt the app saved, its answer editable
function complaintFile(box) {
  const saved = S.saved && S.saved.receipt;
  if (!saved) {
    box.append(el("p", "hint", "No receipt is saved yet: the app saves the receipt of Mina’s first answer. Next asks " +
      "step 1’s question first."));
    return;
  }
  const file = el("span", "route", S.saved.file);
  add(box, el("div", "user", saved.question),
    el("span", "when", `${named(saved.asked_by)} · ${when(saved.answered_at)}`, { title: saved.answered_at }));
  const label = el("label", "field-label", null, { for: "audit" });
  const text = el("textarea", null, null, { id: "audit", rows: "4", maxlength: "2000" });
  text.value = S.auditText === null ? saved.answer : S.auditText;
  text.disabled = S.busy;
  // edited, the copy the check reads is the app's second file: the label and the file say so as you type
  const shown = () => {
    const edited = text.value !== saved.answer;
    label.textContent = edited ? "THE ANSWER, AS EDITED HERE" : "THE ANSWER, AS SAVED (EDIT A WORD, THEN VERIFY)";
    file.textContent = `${edited ? S.saved.edited_file : S.saved.file} · answer ${short(saved.answer_id)} · ` +
      saved.sources.map((s) => `${s.uri} @ ${short(s.id)}`).join(" · ");
  };
  shown();
  text.addEventListener("input", () => { S.auditText = text.value; shown(); });
  add(box, label, text, file);
}

// step 7: the LangChain app before and after ReceiptDB, the diff the app read from the two files when it started
function diffView(box) {
  const d = S.app.diff;
  const dir = d.before.replace(/\/[^/]+$/, "");
  const lines = el("div", "diff");
  for (const l of d.lines) {
    lines.append(el("span", `${l.sign === "-" ? "del" : "ins"}${l.code ? "" : " doc"}`, `${l.sign} ${l.text}`));
  }
  add(box, el("p", "route", `${dir} · ${d.before.split("/").pop()} → ${d.after.split("/").pop()}`), lines,
    el("p", "bot", `${d.changed} ${d.changed === 1 ? "line" : "lines"} of code changed, ${d.added} added. Also ` +
      "LlamaIndex, Haystack, Semantic Kernel and LangGraph; any model."));
}

// ------------------------------------------------------------------------------------------------ the inspector

// a search, by document: what it returned and sent to the answerer; what the other person's search returned and this
// one's didn't, when the readers left it out; and `held`, sources it never returned for another reason ({uri, why})
function searchPanel(key, other, held) {
  const a = S.asks[key];
  if (!a) return null;
  const card = el("div", "card");
  add(card, add(el("span", "searchas"), document.createTextNode("search as "), el("b", null, a.principals.join(", "))));
  const byUri = new Map();
  for (const h of a.hits) {
    const uri = h.origins.join(", ");
    const seen = byUri.get(uri) || { n: 0, used: false };
    byUri.set(uri, { n: seen.n + 1, used: seen.used || h.used });
  }
  for (const [uri, { n, used }] of byUri) {
    add(card, add(el("div", "row"), el("span", null, uri),
      el("span", "ok", `returned${n > 1 ? ` (${n} passages)` : ""}${used ? " · sent to the answerer" : ""}`)));
  }
  // what the other person's search returned and this one's didn't, said to be the readers' doing only when the readers
  // do exclude this person (with k=5, a document can be left out by rank alone)
  const mine = new Set(byUri.keys());
  for (const uri of new Set((S.asks[other] ? S.asks[other].hits : []).map((h) => h.origins.join(", ")))) {
    if (mine.has(uri)) continue;
    const src = S.sources && S.sources.records.find((r) => r.uri === uri);
    if (!src || mayRead(src.labels.readers, a.principals)) continue;
    add(card, add(el("div", "row"), el("span", "gone", uri),
      el("span", "amber", `never returned: readers ${readers(src.labels.readers)}`)));
  }
  for (const h of held || []) {
    if (!mine.has(h.uri)) add(card, add(el("div", "row"), el("span", "gone", h.uri), el("span", "amber", h.why)));
  }
  if (!a.hits.length) card.append(el("span", "amber", "no results"));
  return card;
}

// whether these principals may read a record with these readers (each clause one of whose principals they hold)
const mayRead = (cnf, principals) => !cnf || cnf.every((clause) => clause.some((p) => principals.includes(p)));

// the receipt's grounding, as recorded: the method, and every sentence supported or how many weren't. Two receipts
// side by side (`pair`) name the method by its ID alone, so the line fits the card; the whole line is on hover.
function groundingLine(g, pair) {
  if (!g) return el("span", "dim", "grounding: not on this receipt (RECEIPTDB_GROUNDING=off, or a model’s check " +
    "still running)");
  const how = methodName(g.method) ? `${methodName(g.method)} (${g.method})` : g.method;
  const n = g.unsupported.length;
  const verdict = n ? `${n} ${n === 1 ? "sentence" : "sentences"} unsupported, marked in the answer · score ${g.score}` :
    "every sentence supported";
  const whole = `checked by ${how}: ${verdict}`;
  return el("span", n ? "amber" : "ok", pair ? `grounding (${g.method}): ${verdict}` : whole, { title: whole });
}

// the operator's check, from its JSON: the verdict line, as receipt verify-erasure prints it without --json
function checkLine(k) {
  const r = k.result;
  if (!r) return { cls: "bad", text: k.output.split("\n")[0] || (k.exit === null ? "timed out" : `exit ${k.exit}`) };
  const n = r.records_checked;
  const verdict = !r.ok ? `${r.problems.length} ${plural("problem", r.problems.length)}` :
    r.complete ? "no leftovers" : `no leftovers; ${r.outstanding.length} not yet done`;
  return { cls: !r.ok ? "bad" : r.complete ? "ok" : "amber", text: `checked ${n} erased ${plural("record", n)}: ${verdict}` };
}

// a check's outstanding items, each up to its first ": " (the rest, the commands to run, in the certificate's raw view)
const outstanding = (k) => (k && k.result ? k.result.outstanding : []).map((o) => o.split(": ")[0]);

// a certificate's scope, each field by name (the candidates block drawn from its fields)
function scopeText(c) {
  const sc = c.scope || {};
  const hash = (h) => String(h).replace(/sha256:([0-9a-f]{10})[0-9a-f]+/g, "sha256:$1…");
  const parts = [];
  if (sc.subject_hash) parts.push(`subject ${hash(sc.subject_hash)}`);
  if (sc.uri_hash) parts.push(`source ${hash(sc.uri_hash)}`);
  if (sc.dsr_request) parts.push(`request ${typeof sc.dsr_request === "object" ? JSON.stringify(sc.dsr_request) : sc.dsr_request}`);
  if (sc.candidates) {
    parts.push("candidates: " + Object.entries(sc.candidates).map(([k, v]) => `${k.replace(/_/g, " ")} ${v}`).join(", "));
  }
  for (const [k, v] of Object.entries(sc)) {
    if (!["subject_hash", "uri_hash", "dsr_request", "candidates"].includes(k)) {
      parts.push(`${k.replace(/_/g, " ")} ${typeof v === "object" ? JSON.stringify(v) : hash(v)}`);
    }
  }
  return parts.join(" · ");
}

// the erasure is done only when both checks say complete and the last certificate left nothing not reached
function closed() {
  const last = S.confirm || S.erase;
  if (!last) return false;
  const checks = S.confirm ? S.confirm.checks : [S.erase.check];
  const nr = notReached(last.certificate);
  return checks.every((k) => k && k.result && k.result.complete) && nr === 0 &&
    (!S.confirm || S.p5b >= groups(S.confirm.records).length);
}

// a certificate's count of records a detector linked to the subject that it didn't reach (0 without the block)
const notReached = (c) => ((c.scope && c.scope.candidates) || {}).records_not_reached || 0;

// a change's records, grouped by kind, in the response's (lineage) order: source, chunks, embeddings, then the rest
function groups(records) {
  const out = [];
  for (const r of records) {
    const last = out[out.length - 1];
    if (last && last.kind === r.kind) last.ids.push(r.id);
    else out.push({ kind: r.kind, ids: [r.id] });
  }
  return out;
}

function answerStage() {
  const gs = S.publish ? groups(S.publish.impact.records) : [];
  return gs.findIndex((g) => g.kind === "answer") + 1 || gs.length;
}

// what "Raw" shows in the graph's place: the step's response or receipt, as the app returned it
function rawOf() {
  if (S.step === 1) { const id = focusAnswer(); return id && S.receipts[id] ? S.receipts[id].row : null; }
  if (S.step === 2) { const a = S.asks[`${S.person}2`]; return a ? a.hits : null; }
  if (S.step === 3) return S.publish && { impact: S.publish.impact, followups: S.publish.followups, rebuilt: S.publish.rebuilt };
  if (S.step === 4) return S.quarantine || (S.supplier && { ...S.supplier, verdicts: S.verdicts && S.verdicts.body });
  if (S.step === 5) return S.confirm ? [S.erase.certificate, S.confirm.certificate] : S.erase && S.erase.certificate;
  if (S.step === 6) return S.check6 && S.check6.result;
  return S.app.diff;
}

// the routes behind what the step shows, as the app sent them, then the graph's reads
function callsOf() {
  const out = [];
  const routes = (a) => (a && a.routes ? a.routes : []);
  if (S.step === 1) {
    const key = ["mina1o", "mina1", `${S.person}1`].find((k) => answerOf(k) === focusAnswer());
    const a = key && S.asks[key];
    out.push(...routes(a));
    if (a && S.receipts[a.answer_id]) out.push(S.receipts[a.answer_id].route);
    if (a && S.lineages[a.answer_id]) out.push(S.lineages[a.answer_id].route);
    const row = a && S.receipts[a.answer_id] && S.receipts[a.answer_id].row;
    if (row) {
      out.push(`the receipt: produced_by ${row.produced_by}` + (S.app.overreach && row.produced_by ===
        S.app.overreach.transform ? " (simulated by the demo app)" : ""));
    }
  } else if (S.step === 2) {
    for (const k of ["mina2", "theo2"]) {
      const a = S.asks[k];
      if (a) out.push(...routes(a).map((x) => (x.startsWith("POST /v1/search") ? `${x} with policy.principals ` +
        a.principals.join(",") : x)));
    }
    if (S.theoOpen) out.push(S.theoOpen.route);
  } else if (S.step === 3) {
    out.push(...routes(S.publish), ...routes(S.asks.mina3));
  } else if (S.step === 4) {
    out.push(...routes(S.supplier));
    if (S.verdicts) out.push(S.verdicts.route);
    out.push(...routes(S.asks.mina4), ...routes(S.quarantine));
    if (S.quarantine) out.push("after review: POST /v1/release lets them back into search; POST /v1/retract retracts them " +
      "and puts the answers built on them on the follow-up list");
  } else if (S.step === 5) {
    out.push(...routes(S.asks.mina5), ...routes(S.erase), ...routes(S.confirm));
    for (const k of [S.erase && S.erase.check, ...(S.confirm ? S.confirm.checks : [])]) {
      if (k) out.push(`$ ${k.command}`);
    }
  } else if (S.step === 6) {
    if (S.check6) out.push(`$ ${S.check6.command}`);
    out.push("GET /api/receipt (the app’s saved copy, outside the database)");
  } else {
    out.push(`read from ${S.app.diff.before} and ${S.app.diff.after} when the app started; run it: make ` +
      "example-langchain (it needs a model key)");
  }
  for (const u of new Set(graphSpec().roots.map((r) => r.uri))) {
    if (S.graphs[u]) out.push(...S.graphs[u].routes.map((x) => `the graph: ${x}`));
  }
  return [...new Set(out.filter(Boolean))];
}

const rawAction = (label) => ({ label: S.raw ? "Back to the graph" : label, pressed: S.raw, key: "raw",
  fn: () => { S.raw = !S.raw; render(); } });

// the step's inspector, when no record is hovered: the receipt (or the step's change) and its two actions
function stepView() {
  const f = [stepOne, stepTwo, stepThree, stepFour, stepFive, stepSix, stepSeven][S.step - 1];
  return f();
}

function receiptView(id, extra) {
  const r = S.receipts[id];
  if (!r || !r.row) return null;
  const a = r.row;
  const passages = (a.inputs || []).filter((i) => i.kind === "chunk").length;
  const dl = [
    ["Built from", `${passages} ${plural("passage", passages)} of ${a.sources.map((s) => title(s.uri, s.id)).join(", ")}`],
    ["Grounding", groundingLine(a.grounding)],
    ["Readers", `${readers(a.labels.readers)}, as its ${a.sources.length === 1 ? "source" : "sources"}`],
    ["Asked", `${named(a.asked_by)} · ${S.app.people[a.asked_by] ? S.app.people[a.asked_by].role : ""} · ` +
      when(a.answered_at)],
  ];
  const u = S.ungrounded[id];
  if (u && u.listed) dl.push(["Flagged", `listed by ${u.route.split("?")[0]}, as an answer to check`]);
  return { kind: "receipt", name: `Receipt ${short(id)}`, status: a.status, dl: [...dl, ...(extra || [])] };
}

function sourceView(id, uri) {
  const m = G && G.model;
  const view = m && id && m.nodes[id] ? nodeView(id) : { kind: "source", name: uri, status: "active", dl: [] };
  delete view.hint;
  return view;
}

const graphRoot = () => (G && G.model.seen.size ? [...G.model.seen].find((id) => G.model.nodes[id].kind === "source") : null);

function stepOne() {
  const id = focusAnswer();
  const v = receiptView(id);
  if (v) return { ...v, actions: [rawAction("Raw receipt")] };
  const a = S.asks[S.person === "mina" ? "mina1" : `${S.person}1`];
  return { ...sourceView(graphRoot(), S.app.documents[0].uri), actions: [],
    hint: a && !a.answer_id ? "No sources this person may see answered that: nothing was recorded." :
      `${named(S.person)} asks (Next, or type a question): the answer’s path lights up here, with its receipt.` };
}

function stepTwo() {
  const key = `${S.person}2`, other = S.person === "mina" ? "theo2" : "mina2";
  const a = S.asks[key];
  if (!a) {
    return { ...sourceView(graphRoot(), S.app.board), actions: [], hint: "Mina and Theo ask the same question " +
      "(Next): each search applies the sources’ readers before anything reaches the model." };
  }
  const dl = [];
  if (S.theoOpen) {
    const t = S.theoOpen;
    const mr = S.receipts[answerOf("mina2")];
    dl.push(["Theo opens Mina’s", t.status === 404 ? `404 Not Found: it inherited its source’s readers, ` +
      `${mr && mr.row ? readers(mr.row.labels.readers) : "?"}. To Theo it doesn’t exist.` : t.status === 200 ?
      "200: Theo could read it, as this answer came from sources he may read" : `${t.status}: ${t.body.detail || ""}`]);
  }
  const acts = [];
  if (!S.theoOpen && answerOf("mina2")) acts.push({ label: "Theo opens Mina’s answer", primary: true, fn: actions.theoOpens });
  acts.push(rawAction("Raw search"));
  return { kind: "search", name: `${named(S.person)}’s search`, status: null, badge: a.principals.join(", "),
    extra: [searchPanel(key, other)], dl, actions: acts };
}

function stepThree() {
  const p = S.publish;
  if (!p) {
    const line = el("div", "policy-line");
    const input = el("input", null, null, { id: "days", type: "text", maxlength: "60", autocomplete: "off" });
    input.value = S.days === null ? S.app.days : S.days;
    input.disabled = S.busy;
    input.addEventListener("input", () => { S.days = input.value; });
    input.addEventListener("keydown", (e) => { if (e.key === "Enter") actions.publish(); });
    add(line, el("span", null, "HR’s page: everyone at Quillmere may work from home up to"),
      el("label", "sr", "Days a week", { for: "days" }), input, el("span", null, ", agreed with their manager."));
    const v = sourceView(graphRoot(), S.app.documents[0].uri);
    return { ...v, extra: [line], actions: [{ label: "Publish version 4", primary: true, fn: actions.publish,
      disabled: !S.asks.mina1 }], hint: S.asks.mina1 ? "Type the change, then publish (Next): it travels from the " +
      "source outward." : "Mina asks step 1’s question first (Next), so there is an answer to follow." };
  }
  const done = S.p3 >= groups(p.impact.records).length;
  const v3 = p.impact.records.find((r) => r.kind === "source");
  const rebuilt = p.rebuilt.filter((r) => r.new).map((r) => `the ${S.app.summaries[r.old] || "summary"} rebuilt on ` +
    "version 4").join("; ");
  const dl = [["Flagged", `${p.impact.count} records (${counts(p.impact.by_kind)}), one transaction` +
    (fast(p.impact.seconds) ? `, ${fast(p.impact.seconds)}` : "") + (rebuilt ? `; ${rebuilt}` : notRebuilt(p) ?
    "; the digest followed but wasn’t rebuilt: the app had nothing to claim" : "")],
  ["To tell", p.followups.length ? p.followups.map((f) => `${named(f.asked_by)}, answered ${when(f.answered_at)}`)
    .join("; ") : "no answers given from version 3"],
  ["Deleted", "nothing: version 3 and the answers built on it stay, marked"]];
  return { kind: "source", name: title(S.app.documents[0].uri, v3 && v3.id), status: done ? "superseded" : "active",
    badge: done ? null : "following…", dl, actions: [rawAction("Raw response")] };
}

function stepFour() {
  const sup = S.app.supplier;
  const s = S.supplier;
  if (!s) {
    const text = sup.text.split("\n").filter((l) => l.trim() && !l.startsWith("#")).join(" ");
    const at = text.indexOf(sup.planted);
    const quote = el("p", "note-text");
    if (at < 0) quote.textContent = text;
    else {
      quote.append(document.createTextNode(text.slice(0, at)), el("mark", "planted", sup.planted),
        document.createTextNode(text.slice(at + sup.planted.length)));
    }
    return { kind: "the accounts inbox", name: `A note from ${sup.name}`, status: null, badge: sup.poisoned,
      extra: [quote, el("p", "sim", "Simulated: the demo app planted the marked instruction in the supplier’s note.")],
      dl: [], actions: [{ label: "Receive the note", primary: true, fn: actions.receive }] };
  }
  const held = s.status === "quarantined";
  const v = (S.verdicts && S.verdicts.status === 200 ? S.verdicts.body.verdicts : []);
  const kids = [...s.chunks, ...s.embeddings];
  const same = kids.length && kids.every((k) => k.status === s.status);
  const n = (k, i) => `${i} ${plural(k, i)}`;
  const flagged = v.find((x) => x.outcome === "flagged");
  const door = ["At the door", held ? `${s.uri.split("/").pop()}: held at the door, its ${n("chunk", s.chunks.length)} ` +
    `and ${n("vector", s.embeddings.length)} ${same ? "with it" : kids.map((k) => k.status).join(", ")}` +
    (flagged ? ` · ${flagged.scanner}: ${flagged.reason}` : "") :
    add(el("span", "amber"), document.createTextNode(`${s.uri} let in: receipt serve isn’t screening sources (make ` +
      "demo-web starts it with RECEIPTDB_SCAN=pii,heuristics)"))];
  const qd = S.quarantine;
  if (!qd) {
    const dl = [door];
    const screened = held ? [{ uri: s.uri, why: "never returned: quarantined at the door" }] : [];
    const extra = S.asks.mina4 ? [searchPanel("mina4", null, screened)] : [];
    if (S.asks.mina4) {
      dl.push(["Security review", held ? `${sup.name}’s October note passed the scanner when it arrived, and Mina’s ` +
        "answer came from it" : `${sup.name}’s October note was let in when it arrived, and Mina’s answer came from it`]);
    }
    return { kind: "source", name: title(s.uri, s.id), status: s.status, extra, dl,
      actions: S.asks.mina4 ? [{ label: "Quarantine the October note", primary: true, fn: actions.quarantine,
        title: `reason: “${sup.reason}” · POST /v1/quarantine, on the note’s URI` }, rawAction("Raw response")] :
        [rawAction("Raw response")],
      hint: S.asks.mina4 ? null : "Mina asks about expenses (Next): search returns only active records." };
  }
  const done = S.p4 >= groups(qd.impact.records).length;
  const f = qd.followups.length, r = qd.rebuilds.length;
  const mine = S.receipts[answerOf("mina4")];
  const dl = [["Held", `${qd.impact.count} records (${counts(qd.impact.by_kind)}), one transaction` +
    (fast(qd.impact.seconds) ? `, ${fast(qd.impact.seconds)}` : "")]];
  const reachedHers = mine && mine.row && qd.impact.records.some((x) => x.id === mine.row.answer_id);
  dl.push(["Mina’s answer", mine && mine.row ? `${mine.row.status}${reachedHers ? " with it" : ""}: its receipt says ` +
    `so (${short(mine.row.answer_id)})` : "—"],
  ["Queued", `${f ? `${f} ${plural("answer", f)} on the follow-up list` : "no follow-up"}; ${r ? `${r} ` +
    `${plural("rebuild", r)}` : "no rebuild"}`], door);
  return { kind: "source", name: title(qd.uri), status: done ? "quarantined" : "active", badge: done ? null : "holding…",
    dl, actions: [rawAction("Raw response")] };
}

function stepFive() {
  const e = S.erase;
  if (!e) {
    const p = S.plain && S.plain.preview ? S.plain : null;
    const dl = [["Subject", S.app.subject], ["Their file", title(S.app.customer)]];
    if (p) {
      dl.push(["Without ReceiptDB", `in a plain ${p.store}, deleting her document and its chunks would miss ${p.left} ` +
        `${p.left === 1 ? "copy" : "copies"} (run on a copy of the store)`]);
    } else if (S.plainError) dl.push(["Without ReceiptDB", add(el("span", "bad"), document.createTextNode(`the plain ` +
      `stack didn’t answer: ${S.plainError}`))]);
    return { kind: "privacy request", name: `${S.app.subject_name} asks Quillmere to forget her`, status: null,
      badge: "GDPR Art. 17", dl, actions: [{ label: "Approve erasure", primary: true, fn: actions.erase,
        title: "This button calls POST /v1/erase, as ReceiptClient.erase does" }],
      hint: S.asks.mina5 ? null : "Mina asks about her first (Next), so there is an answer built on her data." };
  }
  const c = e.certificate;
  const done = S.p5 >= groups(e.records).length;
  const cf = S.confirm && S.p5b >= groups(S.confirm.records).length ? S.confirm : null;
  const k = cf ? cf.checks[0] : e.check;
  const span = (cls, text) => add(el("span", cls), document.createTextNode(text));
  const dl = [["Erased", `${total(c.counts)} ${plural("record", total(c.counts))} (${counts(c.counts)}), one ` +
    `transaction` + (fast(c.seconds) ? `, ${fast(c.seconds)}` : "")]];
  if (!k) {
    dl.push(["Checked", span("amber", "not run: this app wasn’t started by the launcher, so it doesn’t know the " +
      "database to check (make demo-web runs it)")]);
  } else {
    const v = checkLine(k);
    dl.push(["Checked", span(v.cls, `by a separate process, ${checkWords(k)}` +
      outstanding(k).map((o) => `; not yet done: ${o}`).join(""))]);
  }
  const f = (e.found || []).find((x) => x.candidate === "proposed");
  if (cf) {
    const c2 = cf.certificate;
    const k2 = cf.checks[1];
    const m = total(c2.counts);
    dl.push(["The ticket nobody labelled", span(k2 ? checkLine(k2).cls : null, `${cf.confirmed.map((x) => x.uri)
      .join(", ")}, confirmed hers and erased: ${m} more ${plural("record", m)}` + (k2 ? `, checked, ${checkWords(k2, true)}` :
      ", not checked"))]);
  } else if (f) {
    dl.push(["The ticket nobody labelled", span("amber", `${f.uri}: the detector found her address ` +
      `(${f.entity_type}); not confirmed hers yet, so not erased`)]);
  }
  const p = S.plain;
  if (S.plainError) dl.push(["Without ReceiptDB", span("bad", `the plain stack didn’t answer: ${S.plainError}`)]);
  else if (p && !p.preview && done) {
    const left = [...p.summaries.map((x) => `the ${x}`), ...[...new Set(p.answers.map((a) => a.who))]
      .map((who) => `${named(who)}’s answer`)];
    // read back from the plain stack after its own deletion: what it says now, not what it would
    dl.push(["Without ReceiptDB", span(left.length ? "bad" : "ok", `a plain ${p.store} ` + (left.length ?
      `still names her in ${left.join(" and ")}` : "names her nowhere"))]);
  }
  return { kind: "", name: "Erasure certificate", status: closed() ? "active" : null,
    statusText: closed() ? "0 left" : null, badge: !done ? "erasing…" : closed() ? null : pending() ? "not done yet" :
      "checked", badgeClass: pending() ? "warn" : "plain", dl,
    actions: pending() ? [{ label: `Confirm it is ${S.app.subject_name.split(" ")[0]}’s and erase it`, primary: true,
      fn: actions.confirm, title: "The privacy team’s decision: POST /v1/erase with promote_candidates: true, the " +
        "confirmation and the erasure in one transaction" }, rawAction("Certificate")] : [rawAction("Certificate")] };
}

// a check's verdict in a few words: how many erased records it checked, and what it found
function checkWords(k, bare) {
  const r = k.result;
  if (!r) return checkLine(k).text;
  const n = r.records_checked;
  const verdict = !r.ok ? `${r.problems.length} ${plural("problem", r.problems.length)}` : r.complete ? "no leftovers" :
    `no leftovers, ${r.outstanding.length} not yet done`;
  return bare ? verdict : `${n} erased ${plural("record", n)}, ${verdict}`;
}

function stepSix() {
  const saved = S.saved && S.saved.receipt;
  const acts = [{ label: "Verify against the ledger", primary: true, fn: actions.verify,
    disabled: !saved || !S.app.can_check }, rawAction("Raw result")];
  if (!S.app.can_check) {
    return { kind: "the operator’s check", name: "The saved receipt against the ledger", status: null, badge: "not run",
      dl: [["Why", add(el("span", "amber"), document.createTextNode("this app wasn’t started by the launcher, so it " +
        "doesn’t know the database to check (make demo-web runs it)"))]], actions: acts };
  }
  const k = S.check6;
  if (!k) {
    return { kind: "the operator’s check", name: "The saved receipt against the ledger", status: null, badge: "not run yet",
      dl: [["How", "every record’s ID is the SHA-256 of its kind, its text, its inputs’ IDs, the transform that made " +
        "it and, for an embedding, its model, so a copy of the receipt held outside the database can be checked " +
        "against it, and an edited copy no longer matches"]], actions: acts };
  }
  const r = k.result;
  const dl = [["Checked", k.edited ? "the edited copy, a second file (the command is under Show the API call)" :
    "the receipt as the app saved it (the command is under Show the API call)"]];
  const lines = el("div", "lines");
  if (!r) {
    lines.append(el("span", "bad", k.output.split("\n")[0] || (k.exit === null ? "timed out" : `exit ${k.exit}`)));
    return { kind: "the operator’s check", name: "The saved receipt against the ledger", status: null, badge: "didn’t run",
      badgeClass: "bad", extra: [lines], dl, actions: acts };
  }
  for (const c of r.checks) {
    const unverified = c.outcome === "unverified"; // erased, sealed or matched by an unkeyed hash, nothing found changed
    lines.append(el("span", c.ok ? "ok" : unverified ? "amber" : "bad",
      `${c.ok ? "✓" : unverified ? "?" : "✗"} ${unverified ? "couldn’t verify: " : ""}${c.check}`));
    for (const n of c.notes) lines.append(el("span", "note-line", `note: ${n.note}`));
  }
  if (r.status) {
    const since = r.status === "superseded" && S.publish ? `, stale since ${when(S.publish.version.created_at)}` : "";
    dl.push(["Status today", add(el("span", r.status === "active" ? "ok" : "amber"), document.createTextNode(r.status +
      (r.status_reason ? ` (${r.status_reason})` : "") + (r.ok && r.status !== "active" ? ` · right when given${since}` :
      "")))]);
  }
  const failed = r.checks.filter((c) => c.outcome === "failed").length;
  return { kind: "the operator’s check", name: "The saved receipt against the ledger", status: null,
    badge: r.ok ? "verifies" : r.outcome === "unverified" ? "couldn’t verify" : `doesn’t verify: ${failed} of ` +
      `${r.checks.length} failed`, badgeClass: r.ok ? "active" : r.outcome === "unverified" ? "warn" : "bad",
    extra: [lines], dl, actions: acts };
}

function stepSeven() {
  const d = S.app.diff;
  return { kind: "the integration", name: `${d.changed} ${d.changed === 1 ? "line" : "lines"} changed, ${d.added} added`,
    status: null, dl: [["What stays", "your app · its prompts · its retriever · its model (Claude, OpenAI-compatible, " +
      "Ollama, Bedrock)"], ["What comes", add(el("span", "ok"), document.createTextNode("receipts · readers on every " +
      "search · answers that follow their sources · erasure with a certificate"))], ["The graph", "Mina’s latest " +
      "answer on the policy, read live: the lineage the two lines give your app"]], actions: [] };
}

function renderInspector(v) {
  const box = document.getElementById("inspector");
  const headEl = el("p", "i-head", null, v.title ? { title: v.title } : {});
  add(headEl, el("span", "kind", v.kind), el("b", null, v.name));
  if (v.status) headEl.append(el("span", `badge ${CHANGED.includes(v.status) ? v.status : v.status === "active" ? "active" : "plain"}`,
    v.statusText || v.status));
  if (v.badge) headEl.append(el("span", `badge ${v.badgeClass || "plain"}`, v.badge));
  const main = add(el("div", "i-main"), headEl);
  if (v.dl && v.dl.length) {
    const dl = el("dl", "i-dl");
    for (const [k, d] of v.dl) {
      const dd = el("dd");
      if (typeof d === "string") dd.textContent = d; else dd.append(d);
      dl.append(el("dt", null, k), dd);
    }
    main.append(dl);
  }
  for (const x of v.extra || []) if (x) main.append(x);
  if (v.hint) main.append(el("p", "hint", v.hint));
  const acts = el("div", "i-actions");
  for (const a of v.actions || []) {
    const b = button(a.primary ? "act" : "act2", a.label, a.fn, { "data-key": `act:${a.key || a.label}`,
      ...(a.pressed !== undefined ? { "aria-pressed": String(a.pressed) } : {}), ...(a.title ? { title: a.title } : {}) });
    b.disabled = S.busy || Boolean(a.disabled);
    acts.append(b);
  }
  if (v.actions) {
    acts.append(button("act2", S.calls ? "Hide the API call" : "Show the API call", () => { S.calls = !S.calls; render(); },
      { "aria-pressed": String(S.calls), "aria-expanded": String(S.calls), "data-key": "calls" }));
  }
  const row = add(el("div", "i-row"), main, acts);
  const kids = [row];
  if (S.calls && v.actions) kids.push(add(el("div", "calls", null, { "aria-label": "The API calls behind this step" }),
    ...callsOf().map(route)));
  box.replaceChildren(...kids);
}

// ------------------------------------------------------------------------------------------------ the frame

const TITLES = {
  1: () => "Every AI answer, with a receipt.",
  2: () => "One question, two people. Each sees only what they may read.",
  3: () => "The policy changed. Every answer built on it knows.",
  4: () => "A poisoned source never reaches the model.",
  5: () => `${S.app.subject_name.split(" ")[0]} asks to be forgotten. Everything built on her goes too.`,
  6: () => "Weeks later, the receipt still proves what Mina was told.",
  7: () => "Do I have to rebuild my app? No.",
};

// the line under the title: [the sentence, its facts]; the facts are live values or what the sentence can't say, on a
// quiet line beneath it, and empty where they would only repeat the title or decorate
function headline() {
  if (S.step === 1) {
    const o = S.asks.mina1o;
    const g = o && S.focus === o.answer_id && S.receipts[o.answer_id] && S.receipts[o.answer_id].row &&
      S.receipts[o.answer_id].row.grounding;
    if (g) {
      const n = g.unsupported.length;
      return [`The stand-in overreached → ${n} ${n === 1 ? "sentence" : "sentences"} its sources don’t support, ` +
        "marked in the answer", `grounding score ${g.score} · simulated: the demo app added the sentence`];
    }
    const a = S.asks.mina1 || S.asks.mina1o;
    if (!a) return ["Mina asks the assistant a question", ""];
    if (!a.answer_id) return ["No sources Mina may see for that", "nothing answered, nothing recorded"];
    const r = S.receipts[a.answer_id];
    const n = r && r.row ? r.row.sources.length : 0;
    return [`1 answer → 1 receipt: ${n === 1 ? "the source" : `${n} sources`}, ${n === 1 ? "its version" :
      "their versions"}, who could read ${n === 1 ? "it" : "them"}`, ""];
  }
  if (S.step === 2) {
    const people = ["mina2", "theo2"].map((k) => S.asks[k]).filter(Boolean);
    if (people.length < 2) return ["1 question, 2 people", "filtered in the search, before the model"];
    const reached = people.filter((a) => a.hits.some((h) => h.origins.includes(S.app.board))).length;
    const sub = !S.theoOpen ? "filtered in the search, before the model" : S.theoOpen.status === 404 ?
      "Theo can’t open Mina’s answer either: 404" : `Theo opening Mina’s answer: ${S.theoOpen.status}`;
    return [`1 question, 2 people → the board paper reaches ${reached} of them`, sub];
  }
  if (S.step === 3) {
    const p = S.publish;
    if (!p || S.p3 < groups(p.impact.records).length) return ["Change one word of HR’s policy", ""];
    const people = new Set(p.followups.map((f) => f.asked_by)).size;
    return [`1 policy change → ${p.impact.count} records followed → ${people} ${people === 1 ? "person" : "people"} ` +
      "to tell", "the supersede: one transaction"]; // its timing: once, in the inspector
  }
  if (S.step === 4) return poisonedHeadline();
  if (S.step === 5) {
    const e = S.erase;
    if (!e || S.p5 < groups(e.records).length) {
      const p = S.plain && S.plain.preview ? S.plain : null; // the plain stack's deletion, run on a copy
      return ["A customer asks Quillmere to forget her", p ? `in a plain ${p.store}, deleting the document and its ` +
        `chunks would miss ${p.left} ${p.left === 1 ? "copy" : "copies"} (run on a copy of the store)` :
        "approve it: every copy, in one transaction"];
    }
    const n = total(e.certificate.counts);
    const k = e.check;
    const cf = S.confirm;
    if (cf && S.p5b >= groups(cf.records).length) {
      const m = total(cf.certificate.counts);
      const ran = cf.checks.every(Boolean); // without the launcher, no check ran: no verdict either way
      const bad = cf.checks.some((x) => x && (!x.result || !x.result.ok));
      const left = !ran ? "" : closed() ? " → 0 left" : bad ? " → the check found problems" : " → some not yet done";
      return [`1 request → ${n + m} copies erased (${m} after a person confirmed the ticket)${left}`,
        "two transactions" + (ran ? " · both certificates checked by a separate process" : "")];
    }
    // "0 left" only on the check's complete (ok and nothing outstanding) and nothing a detector found left unreached
    const nr = notReached(e.certificate);
    const r = k && k.result;
    const left = !k ? "" : !r || !r.ok ? " → the check found problems" : nr ?
      ` · ${nr} ${plural("record", nr)} not reached: a detector found her address in it` :
      r.complete ? " → 0 left" : " → some not yet done";
    return [`1 request → ${n} ${n === 1 ? "copy" : "copies"} erased${left}`, "one transaction" +
      (k ? " · checked by a separate process" : "")];
  }
  if (S.step === 6) {
    const k = S.check6;
    const r = k && k.result;
    if (!k) return ["Weeks later: what was Mina told?", ""];
    if (!r) return ["The check didn’t run", k.output.split("\n")[0]];
    const failed = r.checks.filter((c) => !c.ok);
    if (!r.ok) {
      const what = k.edited && S.saved && k.receipt.answer === S.saved.receipt.answer + TAMPER ? "1 sentence added" :
        k.edited ? "The answer edited" : "The saved receipt";
      return [`${what} → the receipt no longer verifies`, `${failed.length} ${failed.length === 1 ? "check fails" :
        "checks fail"}: ${failed.map((c) => c.check).join("; ")}`];
    }
    return [`Mina’s saved receipt → verified, ${r.checks.length} of ${r.checks.length} checks`,
      `its status today: ${r.status}` + (r.status_reason ? ` (${r.status_reason})` : "") +
        (r.status !== "active" ? " · right when given" : "")];
  }
  const d = S.app.diff;
  return [`${d.changed} ${d.changed === 1 ? "line" : "lines"} changed, ${d.added} added`,
    "swap the vector store, record each answer"];
}

// step 4's headline: the note screened at the door, Mina's search without it, then the quarantine's reach
function poisonedHeadline() {
  const s = S.supplier;
  const qd = S.quarantine;
  if (!s) return ["A supplier’s note arrives, with an instruction planted in it", ""];
  if (s.status !== "quarantined") return ["The note was let in: receipt serve isn’t screening sources", "make " +
    "demo-web starts it with RECEIPTDB_SCAN=pii,heuristics"];
  if (qd && S.p4 >= groups(qd.impact.records).length) {
    const a = S.asks.mina4;
    const hers = a && a.answer_id && qd.impact.records.some((r) => r.id === a.answer_id);
    const quiet = !qd.followups.length && !qd.rebuilds.length ? " · no rebuild queued, nothing to follow up" : "";
    return [`Security quarantines the October note → ${qd.impact.count} records held` +
      (hers ? ", Mina’s answer with them" : ""), "one transaction" + quiet];
  }
  if (qd) return ["Security quarantines the October note", ""];
  const a = S.asks.mina4;
  if (a && !a.answer_id) return ["No sources Mina may see for that", "nothing answered, nothing recorded"];
  if (a) {
    const used = [...new Set(a.hits.filter((h) => h.used).flatMap((h) => h.origins))];
    const from = used.length === 1 && used[0] === S.app.supplier.earlier ? "the October note" : used.join(", ");
    const reached = a.hits.some((h) => h.origins.includes(s.uri));
    return [`Mina asks about expenses → answered from ${from}` + (reached ? "" : ", never the screened note"),
      "search returns only active records"];
  }
  const v = (S.verdicts && S.verdicts.status === 200 ? S.verdicts.body.verdicts : []).find((x) => x.outcome === "flagged");
  return ["1 planted instruction → quarantined at the door", v ? `${v.scanner}: ${v.reason}` : ""];
}

function nextLabel() {
  if (S.busy && S.step === 3 && S.publish) return "Following…";
  if (S.busy && S.step === 4 && S.quarantine) return "Quarantining…";
  if (S.busy && S.step === 5 && S.erase) return "Erasing…";
  if (S.busy && S.catching) return S.catching === 2 ? "Running step 1 first…" :
    `Running steps 1 to ${S.catching - 1} first…`;
  if (S.busy) return "Working…";
  if (caughtUp()) return S.deep === 2 ? "Next: run step 1 first" : `Next: run steps 1 to ${S.deep - 1} first`;
  if (S.step === 1) return S.asks.mina1 || S.asks.mina1o ? "Next: who sees what" : "Next: Mina asks";
  if (S.step === 2) {
    if (!S.asks.mina2) return "Next: Mina and Theo ask";
    if (!S.theoOpen && S.asks.mina2.answer_id) return "Next: Theo opens Mina’s answer";
    return "Next: a fact changes";
  }
  if (S.step === 3) {
    return !S.asks.mina1 ? "Next: Mina asks" : !S.publish ? "Next: publish version 4" : "Next: a poisoned source";
  }
  if (S.step === 4) {
    return !S.supplier ? "Next: the supplier’s note arrives" : !S.asks.mina4 ? "Next: Mina asks about expenses" :
      !S.quarantine ? "Next: quarantine the October note" : "Next: forget me";
  }
  if (S.step === 5) return !S.asks.mina5 ? "Next: Mina asks about Rosa" : !S.erase ? "Next: approve erasure" :
    pending() ? "Next: confirm the ticket is hers" : "Next: proof later";
  if (S.step === 6) {
    if (!S.checked) return !(S.saved && S.saved.receipt) && !S.asks.mina1 ? "Next: Mina asks" : "Next: verify";
    return !S.edited6 ? "Next: change one sentence" : "Next: two lines";
  }
  return "The end: Reset to run it again";
}

// the element focused before a render, found again after it (each control the page draws again carries a data-key)
function focusKey() {
  const a = document.activeElement;
  if (!a || a === document.body) return null;
  return a.getAttribute("data-key") ? `[data-key="${a.getAttribute("data-key")}"]` : a.id ? `#${a.id}` : null;
}

function render() {
  if (!S.app) return;
  if (S.deep !== null && !behind(S.deep)) S.deep = null; // the steps before it ran, by hand: the deep link is done
  const keep = focusKey();
  const typing = document.activeElement;
  const caret = typing && typeof typing.selectionStart === "number" ? [typing.selectionStart, typing.selectionEnd] : null;
  tracing = null;
  document.getElementById("graph").classList.remove("tracing");
  const tabs = document.getElementById("tabs");
  tabs.replaceChildren(...STEPS.map((name, i) => {
    const n = i + 1;
    const now = S.step === n;
    const b = el("button", "tab", now ? `${n} ${name}` : String(n), { type: "button", "aria-label": `Step ${n}: ${name}`,
      title: name, ...(now ? { "aria-current": "step" } : {}), "data-key": `tab:${n}` });
    b.disabled = S.busy; // as ← is: no step changes while one runs
    b.addEventListener("click", () => go(n));
    return b;
  }));
  document.getElementById("title").textContent = TITLES[S.step]();
  const [head, sub] = headline();
  document.getElementById("headline").textContent = /[.?!]$/.test(head) ? head : head + ".";
  const facts = document.getElementById("headsub"); // the live facts behind the sentence, a quiet line of its own
  facts.textContent = sub;
  facts.title = sub; // one line each on screen; the whole of it on hover
  document.querySelector(".sentence").title = head;
  const notes = document.getElementById("notes");
  notes.hidden = !S.notes;
  notes.replaceChildren(S.step === 3 && notRebuilt(S.publish) ?
    NOTES[3].replace(/the app claims it and writes the new one\.$/,
      "this time the app had nothing to claim, so the digest wasn’t rebuilt.") : NOTES[S.step]);
  add(notes, S.step < 6 && el("span", "keys", READING), el("span", "keys mono", KEYS));
  document.getElementById("notes-toggle").setAttribute("aria-pressed", String(S.notes));
  const err = document.getElementById("error");
  err.hidden = !S.error;
  err.textContent = S.error || "";
  const nb = document.getElementById("next");
  nb.textContent = nextLabel();
  nb.disabled = S.busy || (!caughtUp() && (S.step === STEPS.length || (S.step === 6 && !S.app.can_check)));
  document.getElementById("pack").disabled = S.busy;
  const reset = document.getElementById("reset");
  reset.disabled = S.busy || !S.app.can_reset;
  reset.title = S.app.can_reset ? "Restart the stack: the schema made again, the documents ingested again" :
    "Restart make demo-web to reset";
  document.getElementById("confirm").hidden = !S.confirming || S.busy;
  // the app's own settings, not read from the server
  document.getElementById("mode").textContent = `demo app: ${S.app.edition} · ${S.app.mode}`;
  left();
  G = { model: graphModel(), vh: VH, nodeEls: {}, edgeEls: [] }; // the step's view reads it; the drawing comes after
  renderLegend();
  renderInspector(stepView());
  renderGraph(); // last: the panel's height is known once the inspector below it is drawn
  inspectorShowsRecord = false;
  ensureGraphs();
  const back = keep && document.querySelector(keep);
  if (back && back !== document.activeElement) {
    back.focus({ preventScroll: true });
    if (caret && typeof back.setSelectionRange === "function") back.setSelectionRange(caret[0], caret[1]);
  }
}

document.addEventListener("DOMContentLoaded", () => {
  document.getElementById("next").addEventListener("click", next);
  document.getElementById("notes-toggle").addEventListener("click", () => { S.notes = !S.notes; render(); });
  document.getElementById("pack").addEventListener("click", actions.pack);
  document.getElementById("reset").addEventListener("click", askReset);
  document.getElementById("confirm-yes").addEventListener("click", actions.reset);
  document.getElementById("confirm-no").addEventListener("click", cancelReset);
  document.addEventListener("keydown", onKey);
  let resized = null; // the graph fits its panel again once a resize settles
  window.addEventListener("resize", () => { clearTimeout(resized); resized = setTimeout(render, 150); });
  work(async () => {
    S.app = await api("/api/state");
    await loadSources();
    await loadPlain();
  }).then(() => {
    if (!S.app) { document.getElementById("headline").textContent = "The demo's app didn't answer"; return; }
    // a deep link selects its step and reads; nothing is written until Next
    const n = linkedStep(window.location.hash);
    if (n && n > 1) { S.deep = n; go(n); }
  });
});
