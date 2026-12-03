"""The harness's API client: each call recorded in the history, its completion classified, a read's evidence taken.

**Classifying a completion** (`classify`), per topology, because the rule is "the API itself said nothing was
applied" (the design's "The model"):

- `ok`: 2xx.
- `fail`: a 4xx (validation, auth, a 409 `CascadeContention`, which the server rolled back), and a 504 whose body is
  the API's own `{"error": "CascadeTimeout"}`.
- `info`: everything else: a transport error, a client timeout, a 503 (the API maps every lost connection to 503
  `Unavailable`, after a commit too: the design's finding 2), and a 502 or 504 from anything in front of the API (a
  gateway's timeout says nothing about the database). The local topology has no gateway, but the rule is the same
  for both: only a 504 carrying the API's own body is the API's.

Reads have nothing at stake: one that isn't 2xx or a 404 (a 404 is a result: the record isn't there) is `fail` and
the checker drops it.

**A read's evidence** (`Evidence`): which documents' content a response carries, on any path, whatever its shape.
Every text derived from document d carries d's token; d's plaintext URI and data subject count too. The response is
parsed as JSON and every string in it is searched (keys and values, at any depth), so a URI inside another string
(explain's tree renders each node's text between quotes, inside one JSON string) is found; the URI and subject match
on identifier boundaries, as #178's verify-erasure does, so `doc://fault-1` is not found in `doc://fault-10`. A body
that isn't JSON is searched as one string.

Known limit (piece 2): a response that echoes its request (a keyword search's `query`, if a path ever returned it)
would count the request's own token as content. No path the erasure workload reads echoes one today; piece 2's
memory and cache paths are to be checked for it, and an echoed field left out of the walk if one does."""

from __future__ import annotations

import json
import re

import httpx

from bench.faults.history import History, Op

# An identifier's boundaries: #178's `verify.IDENTIFIER_RE` exactly, in Python's syntax (`[^\W_]` is POSIX
# `[[:alnum:]]`). Not preceded by a letter or digit, or by one of `@ . _ + -` after one; not followed by a letter or
# digit, or by one of those and then one: so `doc://fault-10`, `doc://fault-1.pdf` and `doc://fault-1@v2` are other
# identifiers, while a sentence's full stop and a path below it (`doc://fault-1/x`) still name `doc://fault-1`.
BEFORE, AFTER = r"(?<![^\W_])(?<![^\W_][@._+-])", r"(?![^\W_]|[@._+-][^\W_])"


def classify(r: httpx.Response | Exception, write: bool) -> tuple[str, str]:
    """(type, note) for a completion: ok, fail or info, as the module's docstring says."""
    if isinstance(r, Exception):
        return ("info" if write else "fail"), type(r).__name__
    if r.status_code < 300:
        return "ok", ""
    note = f"{r.status_code} {r.text[:160]}"
    if not write:
        return ("ok" if r.status_code == 404 else "fail"), note
    if r.status_code < 500:
        return "fail", note
    if r.status_code == 504:
        try:
            body = r.json()
        except ValueError:
            body = None
        if isinstance(body, dict) and body.get("error") == "CascadeTimeout":
            return "fail", note
    return "info", note


class Evidence:
    """Which documents a response's content belongs to: by token, plaintext URI or plaintext data subject."""

    def __init__(self, docs: dict):
        self.by_marker: dict[str, str] = {}
        idents = []
        for u, info in docs.items():
            self.by_marker[info["token"]] = u
            self.by_marker[u] = u
            idents.append(u)
            if info.get("subject"):
                self.by_marker[info["subject"]] = u
                idents.append(info["subject"])
        tokens = sorted((i["token"] for i in docs.values()), key=len, reverse=True)
        # Longest first, so a prefix never shadows the identifier it begins (the boundary would reject it anyway).
        alts = [re.escape(t) for t in tokens] + [BEFORE + re.escape(i) + AFTER
                                                 for i in sorted(idents, key=len, reverse=True)]
        self.pattern = re.compile("|".join(alts)) if alts else None

    def in_text(self, text: str) -> set[str]:
        if not text or self.pattern is None:
            return set()
        return {self.by_marker[m.group(0)] for m in self.pattern.finditer(text)}

    def in_body(self, body) -> set[str]:
        """Every string in a parsed JSON body, keys included, at any depth."""
        out: set[str] = set()
        stack = [body]
        while stack:
            x = stack.pop()
            if isinstance(x, str):
                out |= self.in_text(x)
            elif isinstance(x, dict):
                stack.extend(x.keys())
                stack.extend(x.values())
            elif isinstance(x, list):
                stack.extend(x)
        return out

    def in_response(self, text: str) -> list[str]:
        try:
            body = json.loads(text)
        except ValueError:
            return sorted(self.in_text(text))
        return sorted(self.in_body(body))


def erase_result(body: dict) -> dict:
    """What the checker keeps of an `ok` erasure: the operator's certificate (the subject's form left out), the IDs
    it lists, and M5-47's `already_erased` pointer when the server answers one (an erasure that finds
    nothing left of a scope erased before; None when it erased something, or nothing of the scope was ever erased)."""
    return {"certificate": {k: v for k, v in body.items() if k != "subject_certificate"},
            "records": [x["id"] for x in body.get("records") or []],
            "already_erased": body.get("already_erased")}


class ApiClient:
    """One client process's calls, each an operation in `history`."""

    def __init__(self, base: str, key: str, history: History, evidence: Evidence, timeout: float = 15):
        self.http = httpx.Client(base_url=base, headers={"Authorization": f"Bearer {key}"}, timeout=timeout)
        self.h, self.evidence = history, evidence

    def close(self) -> None:
        self.http.close()

    def __enter__(self) -> ApiClient:
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def _call(self, fn) -> httpx.Response | Exception:
        try:
            return fn()
        except httpx.HTTPError as e:
            return e

    def erase(self, process: str, uri: str, reason: str = "fault run") -> Op:
        op = self.h.invoke(process, "erase", {"doc": uri})
        r = self._call(lambda: self.http.post("/v1/erase", json={"uri": uri, "reason": reason}))
        t, note = classify(r, write=True)
        result = None
        if t == "ok":
            result = erase_result(r.json())
            if not result["records"]:
                note = "already erased: " + ("the pointer" if result["already_erased"] else "an empty certificate")
        return self.h.complete(op, t, result, note)

    def lifecycle(self, process: str, op: str, path: str, uri: str, body: dict) -> Op:
        """One lifecycle operation (`lifecycle.OPS`: retract, supersede, quarantine, release, relabel) on `uri`'s
        document; an `ok` keeps its impact's committed flag, count and the IDs it lists."""
        o = self.h.invoke(process, op, {"doc": uri})
        r = self._call(lambda: self.http.post(path, json=body))
        t, note = classify(r, write=True)
        result = None
        if t == "ok":
            b = r.json()
            result = {"committed": b.get("committed"), "count": b.get("count"),
                      "records": [x["id"] for x in b.get("records") or []]}
        return self.h.complete(o, t, result, note)

    def read(self, process: str, f: str, doc: str, *, rid: str | None = None, own: bool = False,
             vector: list[float] | None = None, model: str | None = None, query: str | None = None,
             chunk: int | None = None) -> Op:
        """One read on path `f`: get, explain or lineage of record `rid` (`own`: only `doc` reaches it, so a get that
        finds it gone is evidence `doc` is erased), or a vector or keyword search."""
        if f in ("search", "keyword"):
            body = {"vector": vector, "model": model, "k": 5}
            if f == "keyword":
                body.update(mode="keyword", query=query)
            op = self.h.invoke(process, f, {"doc": doc, "chunk": chunk})
            r = self._call(lambda: self.http.post("/v1/search", json=body))
        elif f in ("get", "explain", "lineage"):
            op = self.h.invoke(process, f, {"doc": doc, "id": rid})
            suffix = {"get": "", "explain": "/explain", "lineage": "/lineage"}[f]
            r = self._call(lambda: self.http.get(f"/v1/records/{rid}{suffix}"))
        else:
            raise ValueError(f"not a read path: {f!r}")
        t, note = classify(r, write=False)
        result = None
        if t == "ok":
            found = r.status_code == 200
            result = {"docs": self.evidence.in_response(r.text) if found else []}
            if f == "get":
                b = r.json() if found else {}
                tomb = b.get("status") == "erased"
                result["tombstone_with_content"] = tomb and bool(b.get("payload"))
                result["gone"] = own and (not found or (tomb and not b.get("payload")))
                # What a lifecycle case's R5 reads (`lifecycle.py`): the status and license the get saw.
                result["status"] = b.get("status")
                result["license"] = (b.get("labels") or {}).get("license")
            note = note or str(r.status_code)
        return self.h.complete(op, t, result, note)
