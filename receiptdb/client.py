"""Python client for the ReceiptDB HTTP API, for services that use a shared ReceiptDB deployment
(with scoped, tenant-bound API keys or SSO tokens) instead of a direct database connection.

    from receiptdb.client import ReceiptClient
    rdb = ReceiptClient("https://receiptdb.internal", api_key=os.environ["RECEIPTDB_API_KEY"])
    src = rdb.put_source(uri="https://wiki/policy", text=text, labels={"trust": "verified", "license": "internal"})
    [chunk] = rdb.derive_many([{"kind": "chunk", "payload": text, "inputs": [src], "transform": "split@1"}])
    rdb.put_embeddings("my-model@1", [(chunk, vector)])
    hits = rdb.search(vector=q, model="my-model@1", policy={"commercial_use": True})
    rdb.retract(uri="https://wiki/policy", reason="superseded", dry_run=True)

Responses are the API's JSON (dicts). Errors raise `ApiError` with the HTTP status and the
server's error type (e.g. "TaintedInputError"). Requires httpx.

A 503 after a lost connection may follow a commit: the operation may be done though the server answered "retry
shortly". This holds for every lifecycle write, and retrying one is safe: a retried `retract`, `supersede`,
`quarantine` or `release` finds nothing left to change and lists no records; a retried `relabel` rewrites its scope
again, the same labels (idempotent in effect), and logs a second event; a retried `erase` answers a certificate with no
records and `already_erased`, the erasure that happened (its event in `events()`, its certificate's ID, when, and what
it erased). Only the erasure has that pointer. A retried `record_answer` may record the answer twice: each call is its
own record.

Each method's stability tier is its route's (ADR-0013; `docs/stability.md`): the methods for sources, records,
embeddings, search, retract, supersede, quarantine, release, relabel, erase, holds, events, answers and the DSR
target are stable from 1.0.0; memory, re-answer, grounding, approvals, the cache, replay, retention, PII and the
webhook dead letters are beta.
"""

from collections.abc import Iterator
from typing import Any
from urllib.parse import quote

import httpx


def _seg(value: str) -> str:
    """One path segment: an ID percent-encoded whole (`/`, `?`, `#` and `%` too), so a caller's ID can't name another
    route (`a/b` is one segment). The empty string is refused, and so is an ID with `.` or `..` between slashes, or
    alone (`..`, `a/../victim`): they are not segments a server or a proxy keeps, and a proxy that decodes `%2F`
    before it resolves dots (nginx, where it rewrites the path) would send the victim's (GB-3)."""
    value = str(value)
    if value == "" or any(part in (".", "..") for part in value.replace("\\", "/").split("/")):
        raise ValueError(f"{value!r} can't be sent as an ID in a path")
    return quote(value, safe="")


def _as(principals: list[str] | None, user: str | None) -> dict:
    """Read as these principals, or as this directory user (keys that may choose; see the API docs). An empty list
    is sent, empty: a read as someone who holds no principal (what everyone may read), not the key's own read, which
    is `None` (GB-27). The parameter is comma-separated and the server trims each name, so a principal that holds a
    comma, is empty or begins or ends with a space can't be sent as itself (`user:mallory,group:board` would be read
    as two): refused here, before anything is sent (GB-28)."""
    if principals is not None:
        if isinstance(principals, str):
            raise ValueError("principals is a list of principals, e.g. ['user:alice', 'group:eng']")
        for p in principals:
            if not isinstance(p, str) or not p or "," in p or p != p.strip():
                raise ValueError(f"a principal can't be empty, contain a comma or begin or end with a space: {p!r} "
                                 "(the reads carry principals comma-separated; search takes a list)")
    return {"principals": ",".join(principals) if principals is not None else None, "user": user}


class ApiError(Exception):
    """An error answer. `retry_after`: the seconds the server asked the caller to wait (`Retry-After`, on a 429 from a
    rate limit or a 503 from a full gate), or None."""

    def __init__(self, status: int, code: str, detail: str, retry_after: float | None = None):
        super().__init__(f"{status} {code}: {detail}")
        self.status, self.code, self.detail, self.retry_after = status, code, detail, retry_after


class ReceiptClient:
    def __init__(self, base_url: str = "http://127.0.0.1:8321", api_key: str | None = None, *,
                 timeout: float = 30.0, http: httpx.Client | None = None):
        headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
        self.http = http or httpx.Client(base_url=base_url.rstrip("/"), timeout=timeout)
        self.http.headers.update(headers)

    def _call(self, method: str, path: str, *, json: Any = None, params: dict | None = None) -> Any:
        r = self.http.request(method, path, json=json, params={k: v for k, v in (params or {}).items() if v is not None})
        data = r.json() if r.content else None
        if r.status_code >= 400:
            detail = data.get("detail") if isinstance(data, dict) else r.text
            try:
                retry_after = float(r.headers["Retry-After"]) if "Retry-After" in r.headers else None
            except ValueError:  # the HTTP-date form, which the server never sends
                retry_after = None
            raise ApiError(r.status_code, (data or {}).get("error", f"HTTP{r.status_code}") if isinstance(data, dict)
                           else f"HTTP{r.status_code}", detail if isinstance(detail, str) else str(detail), retry_after)
        return data

    # ------------------------------------------------------------------ write
    def put_source(self, uri: str, text: str | None = None, labels: dict | None = None) -> str:
        return self._call("POST", "/v1/sources", json={"uri": uri, "text": text, "labels": labels})["id"]

    def put_sources(self, items: list[dict]) -> list[dict]:
        """Many sources in one transaction: each item a dict of `put_source`'s arguments (`uri`, `text`, `labels`).
        A result per item, in order: `{"id", "status", "status_reason"}`, or `{"error", "detail"}` for a refusal."""
        return self._call("POST", "/v1/sources/batch", json={"items": items})["results"]

    def derive(self, kind: str, payload: str, inputs: list[str], transform: str, labels: dict | None = None,
               meta: dict | None = None, restore: bool = False) -> str:
        return self._call("POST", "/v1/records", json={"kind": kind, "payload": payload, "inputs": inputs,
                                                       "transform": transform, "labels": labels, "meta": meta,
                                                       "restore": restore})["id"]

    def derive_many(self, items: list[dict], restore: bool = False) -> list[str]:
        """`restore=True` brings back records that exist but were retracted (see Ledger.derive)."""
        return self.derive_batch(items, restore)["ids"]

    def derive_batch(self, items: list[dict], restore: bool = False) -> dict:
        """`derive_many`'s whole answer: `ids`, and `held` when a scanner holds a document record the chunks stand for
        (each with its `id`, `reason`, `held_by`, `meta` and `verdicts`)."""
        return self._call("POST", "/v1/records/batch", json={"items": items, "restore": restore})

    def put_embeddings(self, model: str, items: list[tuple[str, list[float]]]) -> list[str]:
        return self._call("POST", "/v1/embeddings", json={"model": model, "items": [
            {"record_id": rid, "vector": list(vec)} for rid, vec in items]})["ids"]

    def record_answer(self, question: str, answer: str, inputs: list[str], transform: str, asked_by: str = "user",
                      destination: str | None = None) -> str:
        """`destination`: where the inputs were sent (e.g. "anthropic:eu"); recorded, flagged if not allowed."""
        return self._call("POST", "/v1/answers", json={"question": question, "answer": answer, "inputs": inputs,
                                                       "transform": transform, "asked_by": asked_by,
                                                       "destination": destination})["id"]

    # ------------------------------------------------------------------- read
    def search(self, vector: list[float], model: str, k: int = 5, policy: dict | None = None,
               meta: dict | None = None, query: str | None = None, mode: str = "vector") -> list[dict]:
        """`mode` "hybrid" or "keyword" also needs the query text as `query`."""
        return self._call("POST", "/v1/search", json={"vector": list(vector), "model": model, "k": k,
                                                      "policy": policy, "meta": meta, "query": query,
                                                      "mode": mode})["hits"]

    def get(self, record_id: str, *, principals: list[str] | None = None, user: str | None = None) -> dict:
        return self._call("GET", f"/v1/records/{_seg(record_id)}", params=_as(principals, user))

    def explain(self, record_id: str, *, principals: list[str] | None = None, user: str | None = None) -> str:
        return self._call("GET", f"/v1/records/{_seg(record_id)}/explain", params=_as(principals, user))["tree"]

    def lineage(self, record_id: str, *, principals: list[str] | None = None, user: str | None = None) -> dict:
        """The derivation tree as data; ancestors the caller can't read are redacted."""
        return self._call("GET", f"/v1/records/{_seg(record_id)}/lineage", params=_as(principals, user))

    def list_records(self, kind: str | None = None, status: str | None = None, uri: str | None = None,
                     limit: int = 50, after: str | None = None, principals: list[str] | None = None,
                     user: str | None = None) -> list[dict]:
        """One page's records, newest first. `list_records_page` also gives the cursor for the next page."""
        return self.list_records_page(kind, status, uri, limit, after, principals, user)["records"]

    def list_records_page(self, kind: str | None = None, status: str | None = None, uri: str | None = None,
                          limit: int = 50, after: str | None = None, principals: list[str] | None = None,
                          user: str | None = None) -> dict:
        """One page: {"records": [...], "next_after": <pass as `after` for the next page, null at the end>}. A page
        can hold fewer than `limit` records and still not be the last (records the live recheck at the source left
        out, Enterprise): follow `next_after`, never the page's length."""
        return self._call("GET", "/v1/records", params={
            "kind": kind, "status": status, "uri": uri, "limit": limit, "after": after, **_as(principals, user)})

    def iter_records(self, page: int = 200, **filters) -> "Iterator[dict]":
        """Every matching record, newest first, fetched a page at a time until the server's `next_after` is null."""
        after = None
        while True:
            got = self.list_records_page(limit=page, after=after, **filters)
            yield from got["records"]
            after = got.get("next_after")
            if after is None:
                return

    def descendants(self, record_id: str, *, principals: list[str] | None = None, user: str | None = None) -> list[dict]:
        return self._call("GET", f"/v1/records/{_seg(record_id)}/descendants", params=_as(principals, user))["records"]

    def audit_answers(self, since: str | None = None, until: str | None = None, asked_by: str | None = None,
                      source: str | None = None, limit: int = 1000) -> list[dict]:
        return self._call("GET", "/v1/audit/answers", params={"since": since, "until": until, "asked_by": asked_by,
                                                              "source": source, "limit": limit})["answers"]

    def events(self, after: int = 0, limit: int = 100, ops: str | None = None) -> dict:
        """The change feed: {"events": [...], "next_after": <pass as `after` next time>}."""
        return self._call("GET", "/v1/events", params={"after": after, "limit": limit, "ops": ops})

    def followups(self, since: str | None = None, limit: int = 500) -> list[dict]:
        """Answers no longer valid: who asked, why it changed, and the current versions of their sources."""
        return self._call("GET", "/v1/followups", params={"since": since, "limit": limit})["followups"]

    def status(self) -> dict:
        return self._call("GET", "/v1/status")

    # -------------------------------------------------------------- lifecycle
    def retract(self, *, uri: str | None = None, ids: list[str] | None = None, reason: str, dry_run: bool = False) -> dict:
        return self._call("POST", "/v1/retract", json={"uri": uri, "ids": ids, "reason": reason, "dry_run": dry_run})

    def supersede(self, ids: list[str] | None = None, reason: str | None = None, dry_run: bool = False, *,
                  uri: str | None = None, current: str | None = None) -> dict:
        """Supersede records by ID, or (`uri=`, `current=`) every other version of a source, linked to
        `current` so rebuilds and follow-ups use it."""
        return self._call("POST", "/v1/supersede", json={"ids": ids, "reason": reason, "dry_run": dry_run,
                                                         "uri": uri, "current": current})

    def supersede_parts(self, current: list[str], *, uri: str | None = None, doc: str | None = None,
                        reason: str | None = None, dry_run: bool = False, new: list[str] | None = None) -> dict:
        return self._call("POST", "/v1/parts/supersede", json={"uri": uri, "doc": doc, "current": current,
                                                               "reason": reason, "dry_run": dry_run, "new": new})

    def retract_parts(self, doc: str, reason: str, dry_run: bool = False) -> dict:
        return self._call("POST", "/v1/parts/retract", json={"doc": doc, "reason": reason, "dry_run": dry_run})

    def relabel(self, uri: str | None, labels: dict, reason: str, *, prefix: str | None = None) -> dict:
        body = {"labels": labels, "reason": reason, **{k: v for k, v in (("uri", uri), ("prefix", prefix)) if v}}
        return self._call("POST", "/v1/relabel", json=body)

    def erase(self, *, uri: str | None = None, subject: str | None = None, reason: str, dry_run: bool = False,
              compact: bool = False, promote_candidates: bool = False) -> dict:
        return self._call("POST", "/v1/erase", json={"uri": uri, "subject": subject, "reason": reason,
                                                     "dry_run": dry_run, "compact": compact,
                                                     "promote_candidates": promote_candidates})

    def subject_candidates(self, *, subject: str | None = None, prefix: str | None = None,
                           status: str = "proposed", limit: int = 500, records: int = 100,
                           id: str | None = None, since: str | None = None) -> list[dict]:
        """The data subjects a personal-data detector proposed (ADR-0032), each with its count of records and the first
        `records` of them; `id` for one record's (a framework document); `since` those found at or after a time."""
        params = {"status": status, "limit": limit, "records": records,
                  **{k: v for k, v in (("subject", subject), ("prefix", prefix), ("id", id), ("since", since)) if v}}
        return self._call("GET", "/v1/pii/candidates", params=params)["candidates"]

    def promote_candidate(self, subject: str, *, reason: str, uri: str | None = None, prefix: str | None = None,
                          id: str | None = None) -> dict:
        body = {"subject": subject, "reason": reason,
                **{k: v for k, v in (("uri", uri), ("prefix", prefix), ("id", id)) if v}}
        return self._call("POST", "/v1/pii/promote", json=body)

    def dismiss_detection(self, uri: str | None = None, *, reason: str, subject: str | None = None,
                          label: str | None = None, id: str | None = None, prefix: str | None = None,
                          everywhere: bool = False) -> dict:
        body = {"reason": reason, **{k: v for k, v in (("uri", uri), ("id", id), ("prefix", prefix), ("subject", subject),
                                                       ("label", label), ("everywhere", everywhere)) if v}}
        return self._call("POST", "/v1/pii/dismiss", json=body)

    def approve_answer(self, answer_id: str, approved_by: str | None = None, note: str | None = None) -> dict:
        return self._call("POST", f"/v1/answers/{_seg(answer_id)}/approve", json={"approved_by": approved_by, "note": note})

    def revoke_approval(self, answer_id: str, reason: str, revoked_by: str | None = None) -> dict:
        return self._call("POST", f"/v1/answers/{_seg(answer_id)}/revoke-approval",
                          json={"reason": reason, "revoked_by": revoked_by})

    def approvals(self, lapsed: bool = False, limit: int = 500, after: str | None = None) -> list[dict]:
        """One page, newest approval first; the next page is `after=` the last one's `answer_id`."""
        return self._call("GET", "/v1/approvals", params={"lapsed": lapsed, "limit": limit, "after": after})["approvals"]

    def history(self, rid: str) -> list[dict]:
        """Every status change of a record, oldest first."""
        return self._call("GET", f"/v1/records/{_seg(rid)}/history")["history"]

    def verdicts(self, rid: str) -> list[dict]:
        """What the ingestion scanners said of a source they quarantined, in the order they ran, and what a
        personal-data detector said of an active one."""
        return self._call("GET", f"/v1/records/{_seg(rid)}/verdicts")["verdicts"]

    def place_hold(self, matter: str, *, uri: str | None = None, subject: str | None = None, reason: str,
                   placed_by: str | None = None) -> dict:
        return self._call("POST", "/v1/holds", json={"matter": matter, "uri": uri, "subject": subject, "reason": reason,
                                                     "placed_by": placed_by})

    def release_hold(self, hold_id: str, reason: str, released_by: str | None = None) -> dict:
        return self._call("POST", f"/v1/holds/{_seg(hold_id)}/release", json={"reason": reason, "released_by": released_by})

    def holds(self, include_released: bool = False, matter: str | None = None) -> list[dict]:
        return self._call("GET", "/v1/holds", params={"include_released": include_released, "matter": matter})["holds"]

    def dsr_pending(self, include_completed: bool = False) -> list[dict]:
        """DSR requests whose erasure a hold or a retention requirement deferred (`Ledger.dsr_requests`)."""
        return self._call("GET", "/v1/dsr/pending", params={"include_completed": include_completed})["requests"]

    def place_retention_requirement(self, kind: str, keep_days: int, *, authority: str, reason: str,
                                    created_by: str | None = None) -> dict:
        return self._call("POST", "/v1/retention/requirements", json={
            "kind": kind, "keep_days": keep_days, "authority": authority, "reason": reason, "created_by": created_by})

    def retention_requirements(self, include_retired: bool = False) -> list[dict]:
        return self._call("GET", "/v1/retention/requirements", params={"include_retired": include_retired})["requirements"]

    def retire_retention_requirement(self, requirement_id: str, reason: str, retired_by: str | None = None) -> dict:
        return self._call("POST", f"/v1/retention/requirements/{_seg(requirement_id)}/retire",
                          json={"reason": reason, "retired_by": retired_by})

    def complete_deferred_erasures(self, dry_run: bool = False) -> list[dict]:
        return self._call("POST", "/v1/retention/complete", params={"dry_run": dry_run})["completed_erasures"]

    def quarantine(self, uri: str, reason: str, dry_run: bool = False) -> dict:
        return self._call("POST", "/v1/quarantine", json={"uri": uri, "reason": reason, "dry_run": dry_run})

    def release(self, uri: str | None = None, note: str = "reviewed", *, prefix: str | None = None,
                outcome: str | None = None, id: str | None = None) -> dict:
        body = {"note": note, **{k: v for k, v in (("uri", uri), ("prefix", prefix), ("outcome", outcome), ("id", id))
                                 if v}}
        return self._call("POST", "/v1/release", json=body)

    def expiring(self, before: str, after: str | None = None, *, principals: list[str] | None = None,
                 user: str | None = None) -> dict:
        return self._call("GET", "/v1/expiring", params={"before": before, "after": after, **_as(principals, user)})

    def reanswer(self, answer_id: str, answer: str, transform: str, inputs: list[str] | None = None,
                 destination: str | None = None) -> dict:
        """Answer a follow-up again (see Ledger.reanswer): the new answer, linked, and whether it changed."""
        return self._call("POST", f"/v1/followups/{_seg(answer_id)}/reanswer",
                          json={"answer": answer, "transform": transform, "inputs": inputs, "destination": destination})

    def ungrounded_answers(self, since: str | None = None, limit: int = 500) -> list[dict]:
        """Answers whose grounding check found claims their sources don't support."""
        return self._call("GET", "/v1/answers/ungrounded", params={"since": since, "limit": limit})["answers"]

    def check_grounding(self, answer_id: str) -> dict:
        """Check (again) whether an answer is supported by the passages it was built from."""
        return self._call("POST", f"/v1/answers/{_seg(answer_id)}/grounding")

    # ----------------------------------------------------------------- memory
    def memory_add(self, messages: str | list[dict], user_id: str, *, source: str | None = None,
                   labels: dict | None = None, run_id: str | None = None) -> dict:
        return self._call("POST", "/v1/memory/add", json={"messages": messages, "user_id": user_id, "source": source,
                                                          "labels": labels, "run_id": run_id})

    def memory_search(self, query: str, user_id: str, limit: int = 5, policy: dict | None = None) -> list[dict]:
        return self._call("POST", "/v1/memory/search", json={"query": query, "user_id": user_id, "limit": limit,
                                                             "policy": policy})["results"]

    def memory_all(self, user_id: str, *, principals: list[str] | None = None, user: str | None = None) -> list[dict]:
        return self._call("GET", f"/v1/memory/users/{_seg(user_id)}", params=_as(principals, user))["results"]

    def memory_history(self, memory_id: str) -> list[dict]:
        return self._call("GET", f"/v1/memory/{_seg(memory_id)}/history")["history"]

    def memory_update(self, memory_id: str, text: str, reason: str = "edited") -> str:
        return self._call("POST", f"/v1/memory/{_seg(memory_id)}", json={"text": text, "reason": reason})["id"]

    def memory_forget(self, user_id: str) -> dict:
        """Erase everything remembered about a user; returns the (signed, with Enterprise) certificate."""
        return self._call("POST", f"/v1/memory/users/{_seg(user_id)}/forget")

    # --------------------------------------------------------- cache, rederive
    def cache_store(self, question: str, answer: str, inputs: list[str], transform: str, vector: list[float],
                    model: str, asked_by: str = "user") -> str:
        return self._call("POST", "/v1/cache/store", json={"question": question, "answer": answer, "inputs": inputs,
                                                           "transform": transform, "asked_by": asked_by,
                                                           "vector": list(vector), "model": model})["id"]

    def cache_lookup(self, question: str, vector: list[float], model: str, threshold: float = 0.9,
                     policy: dict | None = None, asked_by: str = "user", approved_only: bool = False) -> dict | None:
        return self._call("POST", "/v1/cache/lookup", json={"question": question, "vector": list(vector), "model": model,
                                                            "threshold": threshold, "policy": policy,
                                                            "asked_by": asked_by, "approved_only": approved_only})["hit"]

    def pending_rederive(self, limit: int = 100, claim: bool = False, lease: float = 900) -> list[dict]:
        """`claim=True` claims the items for `lease` seconds (pass each item's "claim" to complete_rederive)."""
        params = {"limit": limit, **({"claim": "true", "lease": lease} if claim else {})}
        return self._call("GET", "/v1/rederive", params=params)["items"]

    def complete_rederive(self, record_id: str, payload: str | None = None, error: str | None = None,
                          claim: str | None = None) -> str | None:
        return self._call("POST", f"/v1/rederive/{_seg(record_id)}",
                          json={"payload": payload, "error": error, "claim": claim})["id"]
