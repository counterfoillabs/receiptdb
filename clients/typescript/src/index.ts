/**
 * TypeScript client for the ReceiptDB HTTP API.
 *
 *   const rdb = new ReceiptClient({ baseUrl: "http://127.0.0.1:8321", apiKey: process.env.RECEIPTDB_API_KEY });
 *   const src = await rdb.putSource({ uri: "https://…", text, labels: { trust: "low", license: "public" } });
 *   const [chunk] = await rdb.deriveMany([{ kind: "chunk", payload, inputs: [src], transform: "split@1" }]);
 *   await rdb.putEmbeddings("my-model@1", [{ recordId: chunk, vector }]);
 *   const hits = await rdb.search({ vector: q, model: "my-model@1", policy: { commercialUse: true } });
 *   await rdb.retract({ uri: "https://…", reason: "withdrawn" });
 *
 * Clients compute their own vectors; the service is independent of any embedding model.
 *
 * Each method's stability tier is its route's (ADR-0013; docs/stability.md): sources, records, embeddings, search,
 * retract, supersede, quarantine, release, relabel, erase, holds, events, answers and the DSR target are stable from
 * 1.0.0; memory, re-answer, grounding, approvals, the cache, replay, retention, PII, the webhook dead letters and
 * every Enterprise route (tenants, keys, SCIM tokens, usage, principals) are beta.
 */

export type Trust = "untrusted" | "low" | "medium" | "verified";
export type License = "public" | "internal" | "cc-by-nc" | "restricted";
/** `held`: kept from an erasure by a legal hold or a retention requirement, until nothing keeps it. */
export type Status = "active" | "retracted" | "stale" | "superseded" | "erased" | "quarantined" | "held";

/** Labels you can set. Derived records can only tighten what they inherit. */
export interface LabelsIn {
  trust?: Trust;
  license?: License;
  ai_generated?: boolean;
  /** Default true for a source: nothing vouches for where it came from. `false` asserts the origin is known. */
  unknown_provenance?: boolean;
  pii?: boolean;
  /**
   * Who may read it: one clause, e.g. ["group:eng", "user:alice"] (any of them), ["*"] for everyone,
   * or a list of clauses a reader must all satisfy, e.g. [["group:hr-leads"], ["group:hr"]].
   */
  readers?: string[] | string[][];
  /** Data subjects the content is about, for erasure requests, e.g. ["person:alice@example.com"]. */
  subjects?: string[];
  /** Validity window (ISO 8601). Derived records are valid only where all their inputs are. */
  valid_from?: string;
  valid_to?: string;
  /**
   * Where the content may be sent, e.g. ["local", "anthropic:eu"]; ["*"] or omitted: anywhere.
   * Derived records may go only where every input may.
   */
  egress?: string[] | string[][];
}

/** Effective labels, after inheritance from all inputs. */
export interface Labels {
  trust: Trust;
  license: License;
  ai_generated: boolean;
  pii: boolean;
  unknown_provenance: boolean;
  origins: string[];
  /** Conjunction of clauses: a caller must hold at least one principal from every clause. [] = everyone. */
  readers: string[][];
  /** Where the content may be sent (clauses, like readers); [] means anywhere. */
  egress?: string[][];
  valid_from: string | null;
  valid_to: string | null;
}

export interface RecordIn {
  kind: string;
  payload: string;
  inputs: string[];
  transform: string;
  labels?: LabelsIn;
  meta?: Record<string, unknown>;
  /** Bring the record back if it exists but was retracted (e.g. adding after a delete). */
  restore?: boolean;
}

export interface ReceiptRecord {
  id: string;
  kind: string;
  payload: string;
  uri: string | null;
  transform: string;
  labels: Labels;
  status: Status;
  statusReason: string | null;
  meta: Record<string, unknown>;
  embeddingModel: string | null;
  createdAt: string;
  /** Why the record's sealed content can't be shown now (`payload` is then empty); absent when it can. */
  unavailable?: string;
}

/** One ingestion scanner's verdict on a source it quarantined (or that ran before the one that did). */
export interface ScanVerdict {
  scanner: string;
  outcome: "flagged" | "passed" | "error" | "skipped" | "raised";
  score: number | null;
  reason: string | null;
  categories: string[];
  detail: Record<string, unknown>;
  scanned_at: string;
}

/**
 * A document record a scanner holds among those a derive's chunks stand for (ADR-0032's amendment for M4-30): the
 * `part` of a reference, else the reference. Written, not served until released (`release({ id })`).
 */
export interface HeldDocument {
  id: string;
  uri: string;
  reason: string;
  held_by: "flagged" | "error";
  meta: Record<string, unknown>;
  verdicts: ScanVerdict[];
}

/** A data subject a personal-data detector proposed (ADR-0032), with the records that carry it. */
export interface SubjectCandidate {
  subject: string;
  status: "proposed" | "promoted" | "dismissed";
  entity_type: string;
  score: number | null;
  count: number;
  records: { id: string; uri: string; record_status: string; decided_by: string | null }[];
  records_truncated: boolean;
}

export interface Policy {
  minTrust?: Trust;
  commercialUse?: boolean;
  allowPii?: boolean;
  allowAiGenerated?: boolean;
  allowUnknownProvenance?: boolean;
  kinds?: string[];
  /** Who is asking, e.g. ["user:alice", "group:eng"]. Omitted: only records readable by everyone. */
  principals?: string[];
  /** Skip access checks (administrative use). */
  bypassAcl?: boolean;
  /** Only content valid at this moment (ISO 8601; default: now). */
  asOf?: string;
  /** Replay: with asOf, each record's status as it was then, and nothing created after it. */
  pointInTime?: boolean;
  includeExpired?: boolean;
  /** Where the results will be sent (e.g. "anthropic:eu", "local"): only content allowed to go there. */
  destination?: string;
}

export interface Hit {
  id: string;
  kind: string;
  payload: string;
  distance: number;
  labels: Labels;
  meta: Record<string, unknown>;
}

export interface Impact {
  op: string;
  committed: boolean;
  count: number;
  byKind: Record<string, number>;
  records: { id: string; kind: string }[];
  /** How long the operation took, measured by the server around its transaction; null when nothing was measured. */
  seconds: number | null;
}

export interface ErasureCertificate {
  /** The certificate's ID (a UUID), the same in both forms and in the erase event; absent before 0.6. */
  id?: string;
  erasedAt: string;
  reason: string;
  scope: { uri?: string; subject_hash?: string; key_destroyed?: boolean; retention?: Record<string, unknown> };
  committed: boolean;
  compacted: boolean;
  /** Records this erasure erased, by kind. */
  counts: Record<string, number>;
  /** Each erased record; a completion of a held-back erasure also lists those an earlier erasure erased first. */
  records: { id: string; kind: string }[];
  /** How many of `records` an earlier erasure erased (a completion of a held-back erasure; absent otherwise). */
  erasedBefore?: number;
  /** When this erasure found nothing left because an earlier one erased it (for example a retry after a 503 whose
   *  erasure had committed): that erasure, from its erase event. Absent otherwise. */
  alreadyErased?: AlreadyErased;
  answers: { id: string; asked_by: string | null; answered_at: string | null }[];
  /** Records kept because a legal hold covers them, with the holds that kept them. */
  held: { id: string; kind: string; holds: { id: string; matter: string; reason: string }[] }[];
  /** How long the erasure took, measured by the server around its transaction (inside the digest); absent from a
   *  certificate an earlier server issued. */
  seconds?: number | null;
  /** The ledger that erased (inside the digest): `receipt erase --replay` refuses the certificate in another one.
   *  Absent from a certificate an earlier server issued. */
  ledger?: CertificateLedger;
  digest: string;
  /** The data subject's form (ADR-0019): names no one else. Hand this one to the person. It is kept as the
   *  server sent it (snake_case keys, its signature with Enterprise), so it still verifies. */
  subjectCertificate?: SubjectCertificate;
}

/** The ledger a certificate was issued in: its schema (a tenant's, with Enterprise) and its ID, a random UUID. */
export interface CertificateLedger {
  schema: string;
  id?: string;
}

/** The earlier erasure a certificate points at when there was nothing left to erase. */
export interface AlreadyErased {
  /** Its event's ID in the change feed (`events()`). */
  event: number;
  /** Its certificate's ID; absent for an erasure that recorded none. */
  certificate?: string;
  erasedAt: string;
  /** How many records it erased, and those by kind. */
  count: number;
  byKind: Record<string, number>;
}

/** An erasure certificate for the data subject: the answers' count and dates, the URI's hash, the holds' IDs. */
export interface SubjectCertificate {
  id?: string;
  for_subject: true;
  erased_at: string;
  reason: string;
  /** key_destroyed: true once the subject's key is destroyed (Enterprise); an erasure never commits without it. */
  scope: { uri_hash?: string; subject_hash?: string; key_destroyed?: boolean };
  committed: boolean;
  compacted: boolean;
  counts: Record<string, number>;
  records: { id: string; kind: string }[];
  answers: { count: number; answered_at: string[] };
  held: { id: string; kind: string; holds: string[] }[];
  /** As the operator's `alreadyErased`, as the server sent it. */
  already_erased?: { event: number; certificate?: string; erased_at: string; count: number; by_kind: Record<string, number> };
  /** As the operator's `ledger`. */
  ledger?: CertificateLedger;
  digest: string;
  signature?: Record<string, unknown>;
}

/** What keeps a data subject's records from erasure, as the DSR target and `dsrPending` give it (M3-34). */
export interface Deferral {
  /** Records still held. */
  records: number;
  holds: { id: string; matter: string }[];
  /** Each requirement with the latest date it keeps one of the records until. */
  retention: { id: string; authority: string; until: string }[];
  /** Records nothing keeps any more: the next `receipt retention` run erases them. */
  due: number;
}

/** `dsrErasure` when everything that names the subject is held already: nothing was erased or logged (a 202). */
export interface DsrDeferred extends Deferral {
  deferred: true;
  request_id?: string;
  subject_hash: string;
}

/** A DSR request whose erasure a hold or a retention requirement deferred: the platform waits until nothing is held. */
export interface DsrRequest extends Deferral {
  request_id: string;
  /** "onetrust", "transcend", or null (the DSR target's route). */
  platform: string | null;
  subject_hash: string;
  deferred_at: string;
  notified_at: string | null;
  completed_at: string | null;
  reported_at: string | null;
  /** The request's erase events: the first, and those that completed it (`after_hold`, `after_retention`). */
  erasures: { event: number; at: string; certificate: string | null; count: number; held: number;
              after_hold?: string; after_retention?: boolean }[];
}

export interface Approval {
  approved_by: string;
  approved_at: string;
  note: string | null;
}

export interface Hold {
  id: string;
  matter: string;
  uri: string | null;
  subject: string | null;
  reason: string;
  placed_by: string | null;
  placed_at: string;
  released_at: string | null;
  release_reason: string | null;
  /** Unerased records the hold covers now (0 once released). */
  records: number;
  /** On release: the certificates of the erasures it held back, now completed (as the server sent them). */
  completed_erasures?: { counts: Record<string, number>; records: { id: string; kind: string }[]; [k: string]: unknown }[];
}

export interface AuditRecord {
  answer_id: string;
  asked_by: string | null;
  answered_at: string;
  question: string | null;
  answer: string | null;
  produced_by: string;
  status: Status | "erased";
  status_reason: string | null;
  status_changed_at: string | null;
  labels: { trust: Trust; license: License; pii: boolean; readers: string[][]; origins: string[] };
  transforms: string[];
  /** `depth`: steps from the answer (1: built on it directly); absent from receipts an earlier server exported. */
  sources: { uri: string; id: string; status: string; status_reason: string | null; trust: Trust; license: License;
             depth?: number }[];
  inputs: { id: string; kind: string; transform: string; status: string; depth: number }[];
  /** Why the answer's sealed content can't be shown now (`question` and `answer` are then null); absent when it can. */
  unavailable?: string;
}

export interface RederiveItem {
  recordId: string;
  kind: string;
  transform: string;
  payload: string;
  reason: string;
  enqueuedAt: string;
  inputs: { id: string; kind: string; payload: string; transform: string }[];
  /** Set when listed with `{ claim: true }`: pass it to `completeRederive`. */
  claim?: string;
}

export interface RetentionRequirement {
  id: string;
  kind: string;
  keep_days: number;
  authority: string;
  reason: string;
  created_by: string | null;
  created_at: string;
  retired_at: string | null;
  retired_by: string | null;
  retire_reason: string | null;
  /** Records it keeps out of erasure now (0 once retired). */
  held: number;
}

/** A webhook event the receiver refused: `pending` while it is retried, `dead` once it no longer is (ADR-0028). */
export interface DeadLetter {
  event_id: number;
  op: string;
  at: string;
  attempts: number;
  evidence: unknown;
  first_refused_at: string;
  next_attempt_at: string | null;
  last_status: number | null;
  last_error: string | null;
  replay_requested_at: string | null;
  dead_at: string | null;
  state: "pending" | "dead";
}

/** What the ledger holds about a data subject, a page at a time (the DSR target, M3-09). */
export interface SubjectAccess {
  subject_hash: string;
  records: { id: string; kind: string; uri: string | null; content: string | null; status: Status; created_at: string;
             /** Why the record's sealed content can't be shown now (`content` is then empty); absent when it can. */
             unavailable?: string;
             [k: string]: unknown }[];
  /** Pass as `after` for the next page; null on the last. */
  next: string | null;
  /** Records where a detector found the subject and nobody has confirmed it: not in `records` until promoted. */
  candidates_not_reached?: number;
}

/** A tenant's webhook endpoint (Enterprise). `secret` only in the answer that creates the endpoint or rotates it. */
export interface TenantWebhook {
  tenant: string;
  url?: string;
  ops?: string[];
  created?: boolean;
  secret?: string | null;
  updated_at?: string;
  rotation?: { previous_valid_until: string } | null;
}

export interface Whoami {
  scopes: string[];
  tenant: string | null;
  user: string | null;
  keyId: string | null;
  bound: boolean;
  deployment: boolean;
  features: string[];
}

export interface TenantKey {
  id: string;
  name: string;
  tenant: string;
  scopes: string[];
  principals: string[] | null;
  max_trust: string | null;
  labels_floor: Record<string, unknown> | null;
  created_at: string;
  revoked_at: string | null;
  last_used_at: string | null;
}

export interface Tenant {
  name: string;
  schema: string;
  created_at: string;
  disabled_at: string | null;
}

export interface ScimToken {
  id: string;
  tenant: string;
  created_at: string;
  revoked_at: string | null;
  last_used_at: string | null;
}

export interface AnnIndexState {
  model: string | null;
  /** "unknown" when /v1/status or /ready couldn't read the index's catalog without waiting for a lock (a TRUNCATE of
   *  vectors, an index dropped or rebuilt, a migration): it never waits more than 100 ms for one. */
  state: "none" | "missing" | "building" | "invalid" | "ready" | "unknown";
  /** null when it can't be read without waiting for a lock (see `state`). */
  needed: boolean | null;
  threshold: number;
  dim?: number | null;
  /** The model's vectors, exact as of the status's `countedAt`; while its `counts` is "pending", the planner's estimate
   *  of the whole vectors table (every model's; null when unknown), with `retired` and `to_retire` absent. */
  vectors?: number | null;
  /** Vectors retired (out of the index), and those `receipt index prune` would retire: exact, as `vectors`. */
  retired?: number;
  to_retire?: number;
  /** True while the status's `counts` is "pending": `vectors` is an estimate. */
  approximate?: boolean;
  /** A ready index's size on disk in bytes (/v1/status); null while it is locked (rebuilt or dropped). */
  index_bytes?: number | null;
  /** An interrupted rebuild left an index beside the model's, and no build is running to clear it. */
  leftover?: boolean;
  /** A build holds the model's build lock: with `state` "ready", a rebuild (or the clearing of a leftover) under way. */
  building?: boolean;
}

/**
 * Every failure the client reports. `code` is the server's error type (e.g. "TaintedInputError"); for an answer that
 * isn't the API's JSON (a proxy's HTML error page, say) it is `HTTP<status>`, or "InvalidResponse" when the status
 * was a success, and `body` holds the start of what came back. `status` is 0 when no answer arrived. A redirect is
 * never followed: it is a `ReceiptError` with code "Redirect" (the request, its key and body went nowhere else).
 */
export class ReceiptError extends Error {
  /** `retryAfter`: the seconds the server asked the caller to wait (`Retry-After`, on a 429 from a rate limit or a 503
   *  from a full gate), when it said. */
  constructor(public readonly status: number, public readonly code: string, message: string,
              public readonly body?: string, public readonly retryAfter?: number) {
    super(message);
    this.name = "ReceiptError";
  }
}

/** No answer within the client's `timeoutMs` (code "Timeout"). The request may still have been carried out. */
export class ReceiptTimeoutError extends ReceiptError {
  constructor(message: string) {
    super(0, "Timeout", message);
    this.name = "ReceiptTimeoutError";
  }
}

/** The server couldn't be reached: refused, reset, a name that doesn't resolve (code "ConnectionError"). */
export class ReceiptConnectionError extends ReceiptError {
  constructor(message: string, public readonly cause?: unknown) {
    super(0, "ConnectionError", message);
    this.name = "ReceiptConnectionError";
  }
}

export interface ClientOptions {
  baseUrl: string;
  apiKey?: string;
  fetch?: typeof fetch;
  /** Abandon a request after this many milliseconds (default 30000, as the Python client; 0: never). */
  timeoutMs?: number;
  /** With Enterprise, the tenant a signed-in user provisioned in several works in (the `X-ReceiptDB-Tenant` header). */
  tenant?: string;
}

const BODY_EXCERPT = 500;

export class ReceiptClient {
  private readonly baseUrl: string;
  private readonly apiKey?: string;
  private readonly fetchImpl: typeof fetch;
  private readonly timeoutMs: number;
  private readonly tenant?: string;

  constructor(opts: ClientOptions) {
    let base = opts.baseUrl;
    while (base.endsWith("/")) base = base.slice(0, -1);  // no regex: /\/+$/ is quadratic on a long run of slashes
    this.baseUrl = base;
    this.apiKey = opts.apiKey;
    this.fetchImpl = opts.fetch ?? fetch;
    this.timeoutMs = opts.timeoutMs ?? 30_000;
    this.tenant = opts.tenant;
  }

  private async send(method: Method, path: string, body?: unknown): Promise<{ res: Response; text: string }> {
    const headers: Record<string, string> = { accept: "application/json" };
    if (body !== undefined) headers["content-type"] = "application/json";
    if (this.apiKey) headers.authorization = `Bearer ${this.apiKey}`;
    if (this.tenant) headers["x-receiptdb-tenant"] = this.tenant;
    const signal = this.timeoutMs > 0 ? AbortSignal.timeout(this.timeoutMs) : undefined;
    let res: Response;
    try {
      // No redirect is followed (GB-29): the API never sends one, so one is something else answering. Followed, an
      // `http://` baseUrl behind a proxy that redirects to `https://` works while every call sends the key in clear
      // text first, and a 307 or 308 to another origin is sent the body and the tenant header.
      res = await this.fetchImpl(`${this.baseUrl}${path}`, {
        method, headers, signal, redirect: "manual", body: body === undefined ? undefined : JSON.stringify(body),
      });
      if (res.type !== "opaqueredirect" && !(res.status >= 300 && res.status < 400)) {
        return { res, text: await res.text() };  // the timeout covers the body too
      }
    } catch (e) {
      if (signal?.aborted || (e as Error)?.name === "TimeoutError" || (e as Error)?.name === "AbortError") {
        throw new ReceiptTimeoutError(`${method} ${path}: no answer within ${this.timeoutMs} ms`);
      }
      throw new ReceiptConnectionError(`${method} ${path}: ${(e as Error)?.message ?? String(e)}`, e);
    }
    try { await res.body?.cancel(); } catch { /* the redirect's own body is nothing to us: let its connection go */ }
    const to = (res.headers.get("location") ?? "").slice(0, 200);
    throw new ReceiptError(res.status, "Redirect",
      `${method} ${path}: answered with a redirect${to ? ` to ${JSON.stringify(to)}` : ""}, which the client doesn't ` +
      "follow (the API sends none): set baseUrl to the address that answers");
  }

  private async request<T>(method: Method, path: string, body?: unknown): Promise<T> {
    const { res, text } = await this.send(method, path, body);
    return parse<T>(method, path, res, text);
  }

  /** A route that answers 503 with its own JSON when not ready (`ok: false`): that is its answer, not an error. */
  private async answerOr503<T>(method: Method, path: string): Promise<T> {
    const { res, text } = await this.send(method, path);
    if (res.status === 503) {
      let data: any;
      try { data = JSON.parse(text); } catch { /* not the route's own answer (a proxy's page): an error below */ }
      if (typeof data?.ok === "boolean") return data as T;
    }
    return parse<T>(method, path, res, text);
  }

  async health(): Promise<boolean> {
    return (await this.request<{ ok: boolean }>("GET", "/health")).ok;
  }

  /** Readiness: the database answers, takes writes (not a standby) and its schema is this release's. Not ready is an answer here (`ok: false`, a
   *  503), not an error. */
  async ready(): Promise<{ ok: boolean; schema_version?: number | null; ann_index?: AnnIndexState; detail?: string }> {
    return this.answerOr503("GET", "/ready");
  }

  /** Record counts, the active embedding model, and its search index (`annIndex.state`: "none", "missing",
   *  "building", "invalid", "ready" or "unknown" while its catalog is locked; `needed` (null while locked) when it's missing and the corpus is big enough to need it; `building`
   *  while a build or a rebuild runs, "ready" included). The counts are exact as of `countedAt` (`counts`: "exact",
   *  counted by this call, or "cached", a background count's past 16 MB of records or vectors, `countsAgeS` old);
   *  "pending" while a large ledger's first count runs: `records` empty, `recordsEstimate` the planner's estimate;
   *  `countsError` when the last background count failed. */
  async status(): Promise<{ records: Record<Status, Record<string, number>>; activeEmbeddingModel: string | null;
                            annIndex: AnnIndexState; counts: "exact" | "cached" | "pending"; countedAt: string | null;
                            countsAgeS: number | null; recordsEstimate: number | null;
                            countsError: { at: string; error?: string } | null }> {
    const r = await this.request<{ records: Record<Status, Record<string, number>>; active_embedding_model: string | null;
                                   ann_index: AnnIndexState; counts?: "exact" | "cached" | "pending";
                                   counted_at?: string | null; counts_age_s?: number | null;
                                   records_estimate?: number | null;
                                   counts_error?: { at: string; error?: string } | null }>("GET", "/v1/status");
    return { records: r.records, activeEmbeddingModel: r.active_embedding_model, annIndex: r.ann_index,
             counts: r.counts ?? "exact", countedAt: r.counted_at ?? null, countsAgeS: r.counts_age_s ?? null,
             recordsEstimate: r.records_estimate ?? null, countsError: r.counts_error ?? null };
  }

  /** Who the caller is: its scopes, its tenant (null: the default schema), a signed-in user's name, a key's ID, whether
   *  it is bound, and the licensed Enterprise features. */
  async whoami(): Promise<Whoami> {
    const r = await this.request<any>("GET", "/v1/whoami");
    return { scopes: r.scopes, tenant: r.tenant, user: r.user, keyId: r.key_id, bound: r.bound, deployment: r.deployment,
             features: r.features };
  }

  /** Register a source. Omit `text` to register it by URI only. Re-registering identical content is a no-op. */
  async putSource(src: { uri: string; text?: string; labels?: LabelsIn }): Promise<string> {
    return (await this.request<{ id: string }>("POST", "/v1/sources", src)).id;
  }

  /** Like `putSource`, but also returns the status: "quarantined" if an ingestion scanner flagged it. */
  async putSourceWithStatus(src: { uri: string; text?: string; labels?: LabelsIn }): Promise<{ id: string; status: Status; statusReason: string | null }> {
    const r = await this.request<{ id: string; status: Status; status_reason: string | null }>("POST", "/v1/sources", src);
    return { id: r.id, status: r.status, statusReason: r.status_reason };
  }

  /** Register many sources in one transaction. A result per item, in order: its ID and status, or the refusal
   *  `putSource` would have thrown (`error`, `detail`: an erased, retracted or superseded source), so one refused item
   *  doesn't stop the others. */
  async putSources(items: { uri: string; text?: string; labels?: LabelsIn }[]): Promise<
    ({ id: string; status: Status; statusReason: string | null } | { error: string; detail: string })[]
  > {
    const r = await this.request<{ results: any[] }>("POST", "/v1/sources/batch", { items });
    return r.results.map((x) => (x.error ? { error: x.error, detail: x.detail }
      : { id: x.id, status: x.status, statusReason: x.status_reason }));
  }

  /** Hold a source and everything derived from it out of retrieval, pending review. */
  async quarantine(r: { uri: string; reason: string; dryRun?: boolean }): Promise<Impact> {
    return toImpact(await this.request("POST", "/v1/quarantine", { uri: r.uri, reason: r.reason, dry_run: dry(r) }));
  }

  /**
   * Release quarantined sources after review: at `uri`, or under `prefix`, or the one record `id` (a framework
   * document a scanner held, as `HeldDocument` names it); with `outcome`, only those an ingestion scanner held with it
   * ("error": it couldn't screen them), there or, with none, anywhere. Derivatives return once none of their inputs is
   * held.
   */
  async release(r: { uri?: string; prefix?: string; id?: string; outcome?: "error" | "flagged"; note?: string }): Promise<Impact> {
    return toImpact(await this.request("POST", "/v1/release",
      { uri: r.uri, prefix: r.prefix, id: r.id, outcome: r.outcome, note: r.note ?? "reviewed" }));
  }

  /** Record one derived artifact. Throws `ReceiptError` with code "TaintedInputError" if an input isn't active. */
  async derive(rec: RecordIn): Promise<string> {
    return (await this.request<{ id: string }>("POST", "/v1/records", rec)).id;
  }

  /** Record many derived artifacts in one transaction (all or nothing). Returns IDs in order. */
  async deriveMany(items: RecordIn[], opts: { restore?: boolean } = {}): Promise<string[]> {
    return (await this.deriveBatch(items, opts)).ids;
  }

  /**
   * `deriveMany`'s whole answer: `ids`, and `held`, the document records a scanner holds among those the chunks stand
   * for (empty when none is).
   */
  async deriveBatch(items: RecordIn[], opts: { restore?: boolean } = {}): Promise<{ ids: string[]; held: HeldDocument[] }> {
    const r = await this.request<{ ids: string[]; held?: HeldDocument[] }>("POST", "/v1/records/batch",
      { items, restore: opts.restore ?? false });
    return { ids: r.ids, held: r.held ?? [] };
  }

  async getRecord(id: string): Promise<ReceiptRecord> {
    const r = await this.request<any>("GET", `/v1/records/${segment(id)}`);
    return {
      id: r.id, kind: r.kind, payload: r.payload, uri: r.uri, transform: r.transform, labels: r.labels,
      status: r.status, statusReason: r.status_reason, meta: r.meta, embeddingModel: r.embedding_model,
      createdAt: r.created_at, ...(r.unavailable !== undefined ? { unavailable: r.unavailable } : {}),
    };
  }

  /** The full derivation tree behind a record, rendered as text. */
  async explain(id: string): Promise<string> {
    return (await this.request<{ tree: string }>("GET", `/v1/records/${segment(id)}/explain`)).tree;
  }

  /** Store vectors you computed for existing records. The first model ever written becomes the active index. */
  async putEmbeddings(model: string, items: { recordId: string; vector: number[] }[]): Promise<string[]> {
    const body = { model, items: items.map((it) => ({ record_id: it.recordId, vector: it.vector })) };
    return (await this.request<{ ids: string[] }>("POST", "/v1/embeddings", body)).ids;
  }

  /** Vector search, filtered by policy on inherited labels (and optionally on record metadata). */
  /** Search. `mode: "hybrid"` (or `"keyword"`) adds full-text matching and needs the query text as `query`. */
  async search(q: { vector: number[]; model: string; k?: number; policy?: Policy; meta?: Record<string, unknown>;
                    query?: string; mode?: "vector" | "hybrid" | "keyword" }): Promise<Hit[]> {
    const p = q.policy;
    const body = {
      vector: q.vector, model: q.model, k: q.k ?? 5, meta: q.meta, query: q.query, mode: q.mode ?? "vector",
      policy: p && toPolicy(p),
    };
    return (await this.request<{ hits: Hit[] }>("POST", "/v1/search", body)).hits;
  }

  /** Retract a source (by URI) or specific records (by ID), and everything derived from them. */
  async retract(r: { uri: string; reason: string; dryRun?: boolean } | { ids: string[]; reason: string; dryRun?: boolean }): Promise<Impact> {
    return toImpact(await this.request("POST", "/v1/retract", { ...r, dry_run: dry(r), dryRun: undefined }));
  }

  /** Supersede specific records (kept for history, never retrieved) and everything derived from them. */
  async supersede(r: { ids: string[]; reason: string; dryRun?: boolean }): Promise<Impact> {
    return toImpact(await this.request("POST", "/v1/supersede", { ids: r.ids, reason: r.reason, dry_run: dry(r) }));
  }

  /** Versioned documents: supersede the parts of a source (or one document) not in `current`, and all they fed. */
  async supersedeParts(r: { current: string[]; uri?: string; doc?: string; reason?: string; dryRun?: boolean }): Promise<Impact> {
    return toImpact(await this.request("POST", "/v1/parts/supersede", {
      uri: r.uri ?? null, doc: r.doc ?? null, current: r.current, reason: r.reason ?? null, dry_run: dry(r),
    }));
  }

  /** Retract every part (version) of a document, and everything derived from them. */
  async retractParts(r: { doc: string; reason: string; dryRun?: boolean }): Promise<Impact> {
    return toImpact(await this.request("POST", "/v1/parts/retract", { doc: r.doc, reason: r.reason, dry_run: dry(r) }));
  }

  /** Answer receipts for audit: question, answer, asker, model, status history and lineage to sources. */
  async auditAnswers(q: { since?: string; until?: string; askedBy?: string; source?: string; limit?: number } = {}): Promise<AuditRecord[]> {
    const params: Record<string, string> = {};
    if (q.since) params.since = q.since;
    if (q.until) params.until = q.until;
    if (q.askedBy) params.asked_by = q.askedBy;
    if (q.source) params.source = q.source;
    if (q.limit) params.limit = String(q.limit);
    return (await this.request<{ answers: AuditRecord[] }>("GET", `/v1/audit/answers?${new URLSearchParams(params)}`)).answers;
  }

  /** Active records whose validity ends before `before` (ISO 8601): what an expiry is about to affect. */
  async expiring(before: string, after?: string): Promise<Impact> {
    const qs = new URLSearchParams({ before, ...(after ? { after } : {}) });
    return toImpact(await this.request("GET", `/v1/expiring?${qs}`));
  }

  /**
   * Erase a source (by URI) or everything about a data subject, including every derivative in any
   * status. Content, metadata and vectors are physically removed; tombstones remain for audit.
   */
  async erase(r: ({ uri: string } | { subject: string }) & { reason: string; dryRun?: boolean; compact?: boolean;
                                                              promoteCandidates?: boolean }): Promise<ErasureCertificate> {
    return toCertificate(await this.request<any>("POST", "/v1/erase", {
      ...r, dry_run: dry(r), compact: r.compact ?? false, dryRun: undefined,
      promote_candidates: r.promoteCandidates ?? false, promoteCandidates: undefined,
    }));
  }

  /** The data subjects a personal-data detector proposed (ADR-0032), by subject and status (admin scope). */
  async subjectCandidates(q: { subject?: string; prefix?: string; id?: string;
                               status?: "proposed" | "promoted" | "dismissed" | "all";
                               limit?: number; records?: number; since?: string } = {}): Promise<SubjectCandidate[]> {
    return (await this.request<{ candidates: SubjectCandidate[] }>(
      "GET", `/v1/pii/candidates?${query({ subject: q.subject, prefix: q.prefix, id: q.id, status: q.status,
                                            limit: q.limit, records: q.records, since: q.since })}`)).candidates;
  }

  /**
   * Make a proposed candidate a data subject of the records that carry it, or of those at `uri` or under `prefix`, or
   * of the one record `id` (a framework document).
   */
  async promoteCandidate(r: { subject: string; reason: string; uri?: string; prefix?: string; id?: string }): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/pii/promote", r);
  }

  /**
   * Clear what a detector raised on the sources at `uri`, on the one record `id` (a framework document), or on every
   * record under `prefix`: a `subject`, or the `pii` label; a `subject` and `everywhere: true`, every record where it
   * is a candidate or a detected subject. Audited.
   */
  async dismissDetection(r: ({ uri: string; id?: undefined; prefix?: undefined }
                              | { id: string; uri?: undefined; prefix?: undefined }
                              | { prefix: string; uri?: undefined; id?: undefined }) & { reason: string }
                         & ({ subject: string } | { label: "pii" })
                         | { subject: string; reason: string; everywhere: true; uri?: undefined; id?: undefined;
                             prefix?: undefined }
                         ): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/pii/dismiss", r);
  }

  /**
   * The DSR target (for a privacy platform): erase everything about a data subject. Null when nothing names them (a
   * 204), so a retry is harmless. `requestId` is the platform's, kept in both forms of the certificate. When a hold or
   * a retention requirement keeps records the certificate's `held` lists them and the request waits (`dsrPending`);
   * asked again while everything is held, the answer is a `DsrDeferred` (a 202) and nothing is written.
   */
  async dsrErasure(r: { subject: string; reason: string; requestId?: string }): Promise<ErasureCertificate | DsrDeferred | null> {
    const c = await this.request<any>("POST", "/v1/dsr/erasure", { subject: r.subject, reason: r.reason, request_id: r.requestId });
    return c === undefined ? null : c.deferred ? c as DsrDeferred : toCertificate(c);
  }

  /** DSR requests whose erasure a hold or a retention requirement deferred, oldest first; completed ones too on request. */
  async dsrPending(q: { includeCompleted?: boolean } = {}): Promise<DsrRequest[]> {
    return (await this.request<{ requests: DsrRequest[] }>(
      "GET", `/v1/dsr/pending?${query({ include_completed: q.includeCompleted })}`)).requests;
  }

  /** The DSR target: what is held about a data subject, oldest first, a page at a time; null when nothing (a 204). */
  async dsrAccess(r: { subject: string; limit?: number; after?: string }): Promise<SubjectAccess | null> {
    return (await this.request<SubjectAccess>("POST", "/v1/dsr/access", r)) ?? null;
  }

  /**
   * Legal hold on a source URI (every version, and everything derived from it) or a data subject.
   * Erasure and retention keep what it covers, and their certificates list it, until it's released.
   */
  async placeHold(r: ({ uri: string } | { subject: string }) & { matter: string; reason: string; placedBy?: string }): Promise<Hold> {
    return this.request("POST", "/v1/holds", { ...r, placed_by: r.placedBy, placedBy: undefined });
  }

  /** Release a hold. Erasures it held back complete: records no other hold keeps are erased (`completed_erasures`). */
  async releaseHold(id: string, r: { reason: string; releasedBy?: string }): Promise<Hold> {
    return this.request("POST", `/v1/holds/${segment(id)}/release`, { reason: r.reason, released_by: r.releasedBy });
  }

  async holds(q: { includeReleased?: boolean; matter?: string } = {}): Promise<Hold[]> {
    const qs = query({ include_released: q.includeReleased, matter: q.matter });
    return (await this.request<{ holds: Hold[] }>("GET", `/v1/holds?${qs}`)).holds;
  }

  async hold(id: string): Promise<Hold> {
    return this.request("GET", `/v1/holds/${segment(id)}`);
  }

  /**
   * Keep records of a kind for at least `keepDays` (ADR-0026): an erasure that reaches one sooner keeps it, as a legal
   * hold does, until `completeDeferredErasures` finds nothing keeping it.
   */
  async placeRetentionRequirement(r: { kind: string; keepDays: number; authority: string; reason: string; createdBy?: string }):
      Promise<RetentionRequirement> {
    return this.request("POST", "/v1/retention/requirements", {
      kind: r.kind, keep_days: r.keepDays, authority: r.authority, reason: r.reason, created_by: r.createdBy });
  }

  async retentionRequirements(q: { includeRetired?: boolean } = {}): Promise<RetentionRequirement[]> {
    return (await this.request<{ requirements: RetentionRequirement[] }>(
      "GET", `/v1/retention/requirements?${query({ include_retired: q.includeRetired })}`)).requirements;
  }

  /** Retire a requirement; what it kept is erased by the next completion, unless something else keeps it. */
  async retireRetentionRequirement(id: string, r: { reason: string; retiredBy?: string }): Promise<RetentionRequirement> {
    return this.request("POST", `/v1/retention/requirements/${segment(id)}/retire`,
                        { reason: r.reason, retired_by: r.retiredBy });
  }

  /** Complete the erasures holds and retention requirements deferred, for what nothing keeps now. Schedule it. */
  async completeDeferredErasures(opts: { dryRun?: boolean } = {}): Promise<ErasureCertificate[]> {
    const r = await this.request<{ completed_erasures: any[] }>("POST", `/v1/retention/complete?${query({ dry_run: dry(opts) || undefined })}`);
    return r.completed_erasures.map(toCertificate);
  }

  /**
   * Change the labels of the sources at `uri`, or of every source under `prefix` in one cascade (e.g.
   * `{ readers: ["group:legal"] }`), and recompute everything derived from them. An approved answer's approval lapses
   * when its labels become stricter, and holds when they only loosen.
   */
  async relabel(r: { uri?: string; prefix?: string; labels: LabelsIn; reason: string }): Promise<Impact> {
    return toImpact(await this.request("POST", "/v1/relabel",
      { uri: r.uri, prefix: r.prefix, labels: r.labels, reason: r.reason }));
  }

  /** Record an answer derived from `inputs`, so later retractions can report it. Each call is its own record. */
  async recordAnswer(a: { question: string; answer: string; inputs: string[]; transform: string; askedBy?: string;
                         destination?: string }): Promise<string> {
    const body = { question: a.question, answer: a.answer, inputs: a.inputs, transform: a.transform,
                   asked_by: a.askedBy ?? "user", destination: a.destination };
    return (await this.request<{ id: string }>("POST", "/v1/answers", body)).id;
  }

  /**
   * Derivatives invalidated by a change to one of their inputs, with their remaining active inputs.
   * Rebuild each one and call `completeRederive` (then `putEmbeddings` for the new record if it's searchable).
   */
  async pendingRederive(limit = 100, opts: { claim?: boolean; lease?: number } = {}): Promise<RederiveItem[]> {
    // Through `query`, each a whole number: written into the query as given, a value passed on from a request
    // ("1&claim=true&lease=86400") added parameters of its own, a day's claim from a call that asked to list (GB-30)
    const qs = query({ limit: whole("limit", limit), ...(opts.claim ? { claim: true, lease: whole("lease", opts.lease ?? 900) } : {}) });
    const r = await this.request<{ items: any[] }>("GET", `/v1/rederive?${qs}`);
    return r.items.map((it) => ({ recordId: it.record_id, kind: it.kind, transform: it.transform, payload: it.payload,
                                  reason: it.reason, enqueuedAt: it.enqueued_at, inputs: it.inputs, claim: it.claim }));
  }

  /**
   * Resolve a queued item with the rebuilt payload, skip it (no payload), or mark it failed (error).
   * Pass the item's `claim` if it was listed with `{ claim: true }`.
   */
  async completeRederive(recordId: string, r: { payload?: string; error?: string; claim?: string }): Promise<string | null> {
    return (await this.request<{ id: string | null }>("POST", `/v1/rederive/${segment(recordId)}`, r)).id;
  }

  /**
   * Answer cache: store an answer with the embedding of its question. It is served only while every
   * source is valid and readable by the caller; a hit is recorded as an answer of its own.
   */
  async cacheStore(a: { question: string; answer: string; inputs: string[]; transform: string; askedBy?: string; vector: number[]; model: string }): Promise<string> {
    return (await this.request<{ id: string }>("POST", "/v1/cache/store", {
      question: a.question, answer: a.answer, inputs: a.inputs, transform: a.transform, asked_by: a.askedBy ?? "user",
      vector: a.vector, model: a.model })).id;
  }

  async cacheLookup(q: { question: string; vector: number[]; model: string; threshold?: number; policy?: Policy; askedBy?: string;
                         approvedOnly?: boolean }):
    Promise<{ answer: string; cachedAnswerId: string; servedAnswerId: string; question: string; similarity: number;
              approval: Approval | null } | null> {
    const r = await this.request<{ hit: any }>("POST", "/v1/cache/lookup", {
      question: q.question, vector: q.vector, model: q.model, threshold: q.threshold ?? 0.9, asked_by: q.askedBy ?? "user",
      policy: q.policy && toPolicy(q.policy), approved_only: q.approvedOnly ?? false,
    });
    if (!r.hit) return null;
    return { answer: r.hit.answer, cachedAnswerId: r.hit.cached_answer_id, servedAnswerId: r.hit.served_answer_id,
             question: r.hit.question, similarity: r.hit.similarity, approval: r.hit.approval ?? null };
  }

  /** Every status change of a record, oldest first. */
  async history(id: string): Promise<{ from: string; to: string; reason: string | null; at: string }[]> {
    return (await this.request<{ history: any[] }>("GET", `/v1/records/${segment(id)}/history`)).history;
  }

  /** What the ingestion scanners said of a source they quarantined, in the order they ran, and what a personal-data
   *  detector said of an active one. */
  async verdicts(id: string): Promise<ScanVerdict[]> {
    return (await this.request<{ verdicts: ScanVerdict[] }>("GET", `/v1/records/${segment(id)}/verdicts`)).verdicts;
  }

  /** A reviewer approves an answer (for regulated FAQs). The approval lapses when any of its sources changes. */
  async approveAnswer(answerId: string, r: { approvedBy?: string; note?: string } = {}): Promise<Approval> {
    return this.request("POST", `/v1/answers/${segment(answerId)}/approve`,
                        { approved_by: r.approvedBy, note: r.note });
  }

  async revokeApproval(answerId: string, r: { reason: string; revokedBy?: string }): Promise<void> {
    await this.request("POST", `/v1/answers/${segment(answerId)}/revoke-approval`,
                       { reason: r.reason, revoked_by: r.revokedBy });
  }

  /** Approved answers that hold, or (`lapsed: true`) those a source change ended, for re-review: newest approval first, one
   * page; the next page is `after:` the last one's `answer_id`. */
  async approvals(q: { lapsed?: boolean; limit?: number; after?: string } = {}): Promise<any[]> {
    return (await this.request<{ approvals: any[] }>("GET", `/v1/approvals?${query(q)}`)).approvals;
  }

  /**
   * Build the search index (HNSW) for an embedding model (default: the active one), in the background:
   * resolves as soon as the build has started (or the index is already there); `status()` reports
   * `annIndex.state` ("building", then "ready") and `annIndex.building` (true while the build, or a rebuild running
   * elsewhere, holds its lock). It is done when `state` is "ready" with `building` and `leftover` both false. Writes
   * and searches keep working during the build.
   */
  async createAnnIndex(model?: string, dim?: number): Promise<void> {
    await this.request("POST", "/v1/ann-index", { model, dim });
  }

  /**
   * Answer a follow-up again, from the current versions of its sources: records the new answer, linked to
   * the old one, and says whether it changed (with a word-level diff), so you tell the person only if so.
   */
  async reanswer(answerId: string, r: { answer: string; transform: string; inputs?: string[]; destination?: string }):
      Promise<{ answer_id: string; new_answer_id: string; asked_by: string; question: string; old_answer: string;
                new_answer: string; changed: boolean; diff: { op: "same" | "removed" | "added"; text: string }[] }> {
    return this.request("POST", `/v1/followups/${segment(answerId)}/reanswer`, r);
  }

  /** Answers whose grounding check found claims their sources don't support, newest first. */
  async ungroundedAnswers(q: { since?: string; limit?: number } = {}): Promise<any[]> {
    return (await this.request<{ answers: any[] }>("GET", `/v1/answers/ungrounded?${query(q)}`)).answers;
  }

  /** Check (again) whether an answer is supported by the passages it was built from. */
  async checkGrounding(answerId: string): Promise<any> {
    return this.request("POST", `/v1/answers/${segment(answerId)}/grounding`);
  }

  /** One page of records, newest first. Pass the previous page's `nextAfter` as `after`. */
  async listRecords(q: { kind?: string; status?: Status; uri?: string; limit?: number; after?: string;
                        unknownProvenance?: boolean } & ReadAs = {}):
      Promise<{ records: ReceiptRecord[]; nextAfter: string | null }> {
    const { unknownProvenance, ...rest } = q;
    const r = await this.request<{ records: any[]; next_after: string | null }>(
      "GET", `/v1/records?${query({ ...rest, ...readAs(q), unknown_provenance: unknownProvenance })}`);
    return { records: r.records.map(toRecord), nextAfter: r.next_after };
  }

  /** Everything derived from a record, nearest first (only what the caller may read). */
  async descendants(id: string, as: ReadAs = {}): Promise<(ReceiptRecord & { depth: number })[]> {
    const r = await this.request<{ records: any[] }>("GET", `/v1/records/${segment(id)}/descendants?${query(readAs(as))}`);
    return r.records.map((x) => ({ ...toRecord(x), depth: x.depth }));
  }

  /** The derivation tree as data (what `explain` renders); ancestors the caller can't read are redacted. */
  async lineage(id: string, as: ReadAs = {}): Promise<unknown> {
    return this.request("GET", `/v1/records/${segment(id)}/lineage?${query(readAs(as))}`);
  }

  /** The change feed. Pass `nextAfter` back as `after` to continue; `ops: "all"` includes writes. */
  async events(q: { after?: number; limit?: number; ops?: string } = {}): Promise<{ events: any[]; nextAfter: number }> {
    const r = await this.request<{ events: any[]; next_after: number }>("GET", `/v1/events?${query(q)}`);
    return { events: r.events, nextAfter: r.next_after };
  }

  /** Your webhook endpoint's refused events, oldest first: those still retried (`pending`) and the dead letters
   * (ADR-0028). `limit` at a time (500 by default, at most 5,000); pass `nextAfter` back as `after` for the next page
   * (null after the last). `pending` and `dead` count them all. */
  async webhookDeadLetters(opts: { limit?: number; after?: number } = {}):
      Promise<{ deadLetters: DeadLetter[]; nextAfter: number | null; pending: number; dead: number }> {
    const r = await this.request<{ dead_letters: DeadLetter[]; next_after: number | null; pending: number; dead: number }>(
      "GET", `/v1/webhooks/dead-letters?${query({ limit: opts.limit, after: opts.after })}`);
    return { deadLetters: r.dead_letters, nextAfter: r.next_after, pending: r.pending, dead: r.dead };
  }

  /** Send dead letters again (all, or `eventIds`) in the endpoint's next round. Returns how many. */
  async replayDeadLetters(eventIds?: number[]): Promise<number> {
    return (await this.request<{ replaying: number }>("POST", "/v1/webhooks/dead-letters/replay", { event_ids: eventIds ?? null })).replaying;
  }

  /** Discard dead letters (all, or `eventIds`): they won't be sent. Pending refusals stay. Returns how many. */
  async discardDeadLetters(eventIds?: number[]): Promise<number> {
    return (await this.request<{ discarded: number }>(
      "DELETE", `/v1/webhooks/dead-letters?${query({ event_ids: eventIds?.join(",") })}`)).discarded;
  }

  /** Dead-letter by hand the refused event waiting at the head of the feed (409 for any other event). */
  async deadLetter(eventId: number): Promise<void> {
    await this.request("POST", "/v1/webhooks/dead-letters", { event_id: eventId });
  }

  /** Answers no longer valid, with who asked and the current versions of their sources. */
  async followups(q: { since?: string; limit?: number } = {}): Promise<any[]> {
    return (await this.request<{ followups: any[] }>("GET", `/v1/followups?${query(q)}`)).followups;
  }

  /** `expiresAt` (ISO 8601): the memories learned here stop being served then. Mem0's `{ results }`; a memory an
   * ingestion scanner held with the conversation has `held: true` (written, not served until released), and so does
   * the response. */
  async memoryAdd(m: { messages: string | { role: string; content: string }[]; userId: string; source?: string;
                       labels?: LabelsIn; runId?: string; expiresAt?: string }): Promise<any> {
    return this.request("POST", "/v1/memory/add", { messages: m.messages, user_id: m.userId, source: m.source,
                                                   labels: m.labels, run_id: m.runId, expires_at: m.expiresAt });
  }

  /** `includeContested`: also a less trusted source's claim against a memory it couldn't overwrite. */
  async memorySearch(q: { query: string; userId: string; limit?: number; policy?: Policy; includeContested?: boolean }): Promise<any[]> {
    return (await this.request<{ results: any[] }>("POST", "/v1/memory/search", {
      query: q.query, user_id: q.userId, limit: q.limit ?? 5, policy: q.policy ? toPolicy(q.policy) : undefined,
      include_contested: q.includeContested ?? false })).results;
  }

  async memoryAll(userId: string, as: ReadAs & { includeContested?: boolean } = {}): Promise<any[]> {
    const qs = query({ ...readAs(as), include_contested: as.includeContested });
    return (await this.request<{ results: any[] }>("GET", `/v1/memory/users/${segment(userId)}?${qs}`)).results;
  }

  async memoryHistory(memoryId: string): Promise<any[]> {
    return (await this.request<{ history: any[] }>("GET", `/v1/memory/${segment(memoryId)}/history`)).history;
  }

  /** The new version keeps the old one's expiry unless `expiresAt` sets another. */
  async memoryUpdate(memoryId: string, text: string, reason = "edited", opts: { expiresAt?: string } = {}): Promise<string> {
    return (await this.request<{ id: string }>("POST", `/v1/memory/${segment(memoryId)}`,
                                               { text, reason, expires_at: opts.expiresAt })).id;
  }

  /** Delete (retract) memories in one transaction, kept as history. Returns how many records changed. */
  async memoryDelete(ids: string[], reason = "deleted"): Promise<number> {
    return (await this.request<{ changed: number }>("POST", "/v1/memory/delete", { ids, reason })).changed;
  }

  /** Delete (retract) every active memory of a user, kept as history; `memoryForget` erases the user instead. */
  async memoryDeleteAll(userId: string, reason = "deleted"): Promise<number> {
    return (await this.request<{ changed: number }>(
      "POST", `/v1/memory/users/${segment(userId)}/delete?${query({ reason })}`)).changed;
  }

  /** Erase everything remembered about a user; returns the erasure certificate. */
  async memoryForget(userId: string): Promise<any> {
    return this.request("POST", `/v1/memory/users/${segment(userId)}/forget`);
  }

  // ------------------------------------------------------------------ Enterprise

  /** One tenant's readiness (admin scope): `ok: false` with the reasons is an answer (a 503), not an error. */
  async tenantReady(name: string): Promise<{ ok: boolean; tenant?: string; [k: string]: unknown }> {
    return this.answerOr503("GET", `/v1/tenants/${segment(name)}/ready`);
  }

  /**
   * Set a tenant's webhook endpoint (the deployment's key or a default-directory admin). A new endpoint's secret is
   * in the answer, once. `from: "start"` also sends the feed's past events.
   */
  async setTenantWebhook(name: string, w: { url: string; ops?: string[]; from?: "now" | "start" }): Promise<TenantWebhook> {
    return this.request("PUT", `/v1/tenants/${segment(name)}/webhook`, { url: w.url, ops: w.ops, from: w.from ?? "now" });
  }

  /** A tenant's webhook endpoint, without its secret or credentials in its URL. */
  async tenantWebhook(name: string): Promise<TenantWebhook> {
    return this.request("GET", `/v1/tenants/${segment(name)}/webhook`);
  }

  /** Remove a tenant's endpoint with its position, state and dead letters. */
  async removeTenantWebhook(name: string): Promise<void> {
    await this.request("DELETE", `/v1/tenants/${segment(name)}/webhook`);
  }

  /** A new secret (in the answer, once); the old one signs too for `keepHours` (default 24), or `finish` ends that now. */
  async rotateTenantWebhook(name: string, r: { keepHours?: number; finish?: boolean } = {}): Promise<TenantWebhook> {
    return this.request("POST", `/v1/tenants/${segment(name)}/webhook/rotate`,
                        { keep_hours: r.keepHours ?? 24, finish: r.finish ?? false });
  }

  /** Every tenant (the deployment); a tenant's own admin gets its tenant alone. Tenants are created with the CLI.
   * `disabled_at` is set while a tenant is disabled. */
  async tenants(): Promise<Tenant[]> {
    return (await this.request<{ tenants: Tenant[] }>("GET", "/v1/tenants")).tenants;
  }

  /** Disable a tenant (the deployment only): its keys, SCIM tokens and signed-in users are refused, and a DSR
   * platform's request is told its part isn't done; its data stays. `changed` is false when it already was. */
  async disableTenant(name: string, reason?: string): Promise<{ tenant: string; state: "disabled"; changed: boolean }> {
    return this.request("POST", `/v1/tenants/${segment(name)}/disable`, reason ? { reason } : {});
  }

  /** Enable a disabled tenant again (the deployment only). */
  async enableTenant(name: string, reason?: string): Promise<{ tenant: string; state: "enabled"; changed: boolean }> {
    return this.request("POST", `/v1/tenants/${segment(name)}/enable`, reason ? { reason } : {});
  }

  /** Remove a disabled tenant for good (the deployment only): its schema and everything in it, its keys, tokens,
   * quotas, usage and webhook. A 409 for a tenant that isn't disabled or holds a legal hold. */
  async removeTenant(name: string, reason?: string): Promise<{ tenant: string; schema: string; [k: string]: unknown }> {
    return this.request("DELETE", `/v1/tenants/${segment(name)}?${new URLSearchParams(reason ? { reason } : {})}`);
  }

  /** A tenant's scoped API keys, revoked ones included, never a secret (the deployment only). */
  async tenantKeys(name: string): Promise<TenantKey[]> {
    return (await this.request<{ keys: TenantKey[] }>("GET", `/v1/tenants/${segment(name)}/keys`)).keys;
  }

  /** A new key for the tenant (the deployment only): `key` is in the answer once. `principals` binds it. */
  async createTenantKey(name: string, k: { name?: string; scopes?: string[]; principals?: string[] | null;
                                           maxTrust?: string | null; labelsFloor?: Record<string, unknown> | null } = {}):
      Promise<TenantKey & { key: string }> {
    return this.request("POST", `/v1/tenants/${segment(name)}/keys`, {
      name: k.name ?? "api key", scopes: k.scopes ?? ["read"], principals: k.principals ?? null,
      max_trust: k.maxTrust ?? null, labels_floor: k.labelsFloor ?? null });
  }

  /** Revoke one of the tenant's keys (the deployment only). */
  async revokeTenantKey(name: string, keyId: string): Promise<void> {
    await this.request("POST", `/v1/tenants/${segment(name)}/keys/${segment(keyId)}/revoke`);
  }

  /** A tenant's SCIM tokens, revoked ones included, never a secret (the deployment only). */
  async tenantScimTokens(name: string): Promise<ScimToken[]> {
    return (await this.request<{ scim_tokens: ScimToken[] }>("GET", `/v1/tenants/${segment(name)}/scim-tokens`)).scim_tokens;
  }

  /** A new SCIM token for the tenant's directory (the deployment only): `token` is in the answer once. */
  async createTenantScimToken(name: string): Promise<ScimToken & { token: string }> {
    return this.request("POST", `/v1/tenants/${segment(name)}/scim-tokens`);
  }

  /** Revoke one of the tenant's SCIM tokens (the deployment only). */
  async revokeTenantScimToken(name: string, tokenId: string): Promise<void> {
    await this.request("POST", `/v1/tenants/${segment(name)}/scim-tokens/${segment(tokenId)}/revoke`);
  }

  /** The display names behind `group:id:…` principals, from the caller's directory; unknown IDs are left out. */
  async principalNames(principals: string[]): Promise<Record<string, string>> {
    return (await this.request<{ names: Record<string, string> }>(
      "GET", `/v1/principals/names?${query({ principals: joined(principals) })}`)).names;
  }

  /** The tenant's usage (call with a tenant's key): daily counters, totals, storage and quotas. */
  async usage(opts: { days?: number } = {}): Promise<{ tenant: string; days: number; totals: Record<string, number>;
                                                      daily: Record<string, Record<string, number>>; storage: unknown; quotas: unknown }> {
    return this.request("GET", `/v1/usage?${query({ days: opts.days })}`);
  }
}

/**
 * Read as these principals, or as this directory user (for keys that may choose). An empty `principals` reads as
 * someone who holds none (what everyone may read); leave it out for the key's own read. A principal can't hold a
 * comma, be empty or begin or end with a space: the reads carry them comma-separated, so it is refused, not sent.
 */
export interface ReadAs {
  principals?: string[];
  user?: string;
}

type Method = "GET" | "POST" | "PUT" | "DELETE";

/**
 * One path segment: an ID percent-encoded whole (`encodeURIComponent`), so a caller's ID can't name another route.
 * The empty string is refused, and so is an ID with `.` or `..` between slashes, or alone: `encodeURIComponent`
 * leaves the dots as they are and a URL resolves them (`memoryForget("..")` would be `POST /v1/memory/forget`), and
 * a proxy that decodes `%2F` before it resolves dots would do the same to `a/../victim` (GB-3).
 */
function segment(value: string): string {
  const v = String(value);
  if (v === "" || v.split(/[\/\\]/).some((part) => part === "." || part === "..")) {
    throw new TypeError(`${JSON.stringify(v)} can't be sent as an ID in a path`);
  }
  return encodeURIComponent(v);
}

function readAs(a: ReadAs): Record<string, string | undefined> {
  return { principals: a.principals === undefined ? undefined : joined(a.principals), user: a.user };
}

/**
 * Principals as the reads carry them, comma-separated. The server splits on every comma and trims each name, so a
 * principal that holds a comma (`user:mallory,group:board` would be read as two), is empty, or begins or ends with a
 * space can't be sent as itself: refused before anything is sent (GB-28). Search takes a list and has no such limit.
 */
function joined(principals: string[]): string {
  if (!Array.isArray(principals)) {
    throw new ReceiptError(0, "InvalidPrincipal", "principals is a list of principals, e.g. ['user:alice', 'group:eng']");
  }
  for (const p of principals) {
    if (typeof p !== "string" || p === "" || p.includes(",") || p !== p.trim()) {
      throw new ReceiptError(0, "InvalidPrincipal",
        `a principal can't be empty, contain a comma or begin or end with a space: ${JSON.stringify(p)}`);
    }
  }
  return principals.join(",");
}

function query(params: Record<string, unknown>): string {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null && !Array.isArray(v)) q.set(k, String(v));  // lists go through readAs
  }
  return q.toString();
}

const POLICY_KEYS = new Set(["minTrust", "commercialUse", "allowPii", "allowAiGenerated", "allowUnknownProvenance", "kinds",
                             "principals", "bypassAcl", "asOf", "pointInTime", "includeExpired", "destination"]);

/**
 * The dry-run flag of a lifecycle call, under the client's name or the API's own (`dry_run`, as the HTTP reference and
 * the Python client spell it): the body's `dry_run` is always written from it, so a caller's `dry_run: true` that
 * TypeScript didn't see (JavaScript, an object built elsewhere) was replaced by `false` and the call committed (GB-30).
 */
function dry(r: { dryRun?: boolean }): boolean {
  return r.dryRun ?? (r as { dry_run?: boolean }).dry_run ?? false;
}

function whole(name: string, value: unknown): number {
  if (typeof value !== "number" || !Number.isInteger(value) || value < 0) {
    throw new ReceiptError(0, "InvalidOption", `${name} must be a whole number, not ${JSON.stringify(value)}`);
  }
  return value;
}

/**
 * A policy as the API takes it. A key that isn't the client's is refused, not dropped (GB-30): every filter's default
 * is the open one, so `min_trust: "verified"`, `allow_pii: false` or `destination: "openai"` under the API's
 * spelling was a search with no trust floor, personal data allowed and no egress filter, and nothing said so.
 */
function toPolicy(p: Policy): Record<string, unknown> {
  for (const key of Object.keys(p)) {
    if (!POLICY_KEYS.has(key)) {
      const camel = key.replace(/_([a-z])/g, (_, c: string) => c.toUpperCase());
      throw new ReceiptError(0, "InvalidPolicy", `unknown policy key ${JSON.stringify(key)}` +
        (POLICY_KEYS.has(camel) ? `: the client's name for it is ${camel}` : ""));
    }
  }
  return {
    min_trust: p.minTrust ?? "untrusted", commercial_use: p.commercialUse ?? false,
    allow_pii: p.allowPii ?? true, allow_ai_generated: p.allowAiGenerated ?? true,
    allow_unknown_provenance: p.allowUnknownProvenance ?? true, kinds: p.kinds,
    principals: p.principals, bypass_acl: p.bypassAcl ?? false,
    as_of: p.asOf, include_expired: p.includeExpired ?? false, destination: p.destination,
    point_in_time: p.pointInTime ?? false,
  };
}

function toRecord(r: any): ReceiptRecord {
  return {
    id: r.id, kind: r.kind, payload: r.payload, uri: r.uri, transform: r.transform, labels: r.labels,
    status: r.status, statusReason: r.status_reason, meta: r.meta, embeddingModel: r.embedding_model,
    createdAt: r.created_at, ...(r.unavailable !== undefined ? { unavailable: r.unavailable } : {}),
  };
}

function toImpact(r: any): Impact {
  return { op: r.op, committed: r.committed, count: r.count, byKind: r.by_kind, records: r.records,
           seconds: r.seconds ?? null };
}

/** The API's JSON answer, or the `ReceiptError` its status or body calls for. */
function parse<T>(method: Method, path: string, res: Response, text: string): T {
  let data: any;
  try {
    data = text ? JSON.parse(text) : undefined;
  } catch {
    const kind = res.headers.get("content-type") ?? "no content type";
    throw new ReceiptError(res.status, res.ok ? "InvalidResponse" : `HTTP${res.status}`,
                           `${method} ${path}: ${res.status} with a body that isn't JSON (${kind})`, text.slice(0, BODY_EXCERPT));
  }
  if (!res.ok) {
    const detail = typeof data?.detail === "string" ? data.detail : JSON.stringify(data?.detail ?? data ?? null);
    const wait = Number(res.headers.get("retry-after") ?? NaN);
    throw new ReceiptError(res.status, typeof data?.error === "string" ? data.error : `HTTP${res.status}`, detail,
                           text.slice(0, BODY_EXCERPT), Number.isFinite(wait) ? wait : undefined);
  }
  return data as T;
}

function toCertificate(c: any): ErasureCertificate {
  return { id: c.id, erasedAt: c.erased_at, reason: c.reason, scope: c.scope, committed: c.committed, compacted: c.compacted,
           counts: c.counts, records: c.records, erasedBefore: c.erased_before,
           alreadyErased: c.already_erased == null ? undefined : { event: c.already_erased.event, certificate: c.already_erased.certificate ?? undefined,
                                                erasedAt: c.already_erased.erased_at, count: c.already_erased.count,
                                                byKind: c.already_erased.by_kind },
           answers: c.answers, held: c.held ?? [],
           seconds: c.seconds, ledger: c.ledger ?? undefined, digest: c.digest,
           subjectCertificate: c.subject_certificate };
}
