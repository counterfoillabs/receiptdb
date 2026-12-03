#!/usr/bin/env python3
"""Seed a server for the ZAP scan (roadmap M5-04 piece 4): a source, a chunk, an answer, a hold and a retention
requirement, written through the HTTP API. Then one request for every operation in the served OpenAPI document that
takes an ID, filled with these IDs, and one for every read, carrying its documented query parameters. A write gets a
minimal body built from its request schema, so ZAP's active scan starts from requests the handlers accept and reads
past validation (FD-2). ZAP's own defaults fill a path ID with a placeholder that 404s before any handler code runs.

The Enterprise explorer (`/ui`, its assets and `/ui/config`) is outside the document, so its paths are added when the
server serves it. Prints the requests, as JSON, for scripts/zap-scan.sh.

    RECEIPTDB_API_KEY=... scripts/zap-seed.py http://localhost:8321 seed.json

The seed holds the scoped credentials it minted, so its file is created readable by this user only (FD-11); with no
path it prints to standard output.
"""

import datetime
import json
import os
import re
import sys
from urllib.parse import urlencode

import httpx

# Query parameters filled where an operation documents them; the rest (cursors and timestamps) keep their defaults,
# since a made-up cursor is refused before the handler reads anything.
# A required one is filled from its schema. Not `user`: resolving a user to principals needs identity sync, which
# neither scan server has, so it would answer 400 before reading anything.
QUERY = {"limit": 10, "principals": "group:zap", "kind": "chunk", "uri": "zap://seed/handbook",
         "matter": "zap seed", "asked_by": "zap", "subject": "person:zap@example.com", "dry_run": "true"}


def query_value(param: dict) -> object:
    if param["name"] in QUERY:
        return QUERY[param["name"]]
    schema = param.get("schema", {})
    if schema.get("format") == "date-time":
        return (datetime.datetime.now(datetime.UTC) + datetime.timedelta(days=30)).isoformat(timespec="seconds")
    return {"integer": 1, "number": 1, "boolean": "true"}.get(schema.get("type"), "zap")
# On the seeded IDs these would revoke the scan's own credentials, switch its tenant off or delete it (FD-13).
SELF_DEFEATING = re.compile(r"^POST .*/(revoke|disable)$|^DELETE /v1/tenants/\{name\}$")


def self_defeating(method: str, path: str) -> bool:
    return bool(SELF_DEFEATING.search(f"{method.upper()} {path}"))


MEMORY = re.compile(r"^/v1/memory/")  # 501 unless the server has a memory model: requested, not expected to answer


def resolve(schema: dict, doc: dict) -> dict:
    while "$ref" in schema:
        schema = doc["components"]["schemas"][schema["$ref"].rsplit("/", 1)[-1]]
    if "anyOf" in schema:  # an optional field: its first non-null form
        schema = next((s for s in schema["anyOf"] if s.get("type") != "null"), schema["anyOf"][0])
        return resolve(schema, doc)
    return schema


def minimal(schema: dict, doc: dict, ids: dict, name: str = "") -> object:
    """A value the schema accepts: required fields only, IDs from the seed where the field names one."""
    schema = resolve(schema, doc)
    if "enum" in schema:
        return schema["enum"][0]
    kind = schema.get("type")
    if kind == "object" or "properties" in schema:
        props = schema.get("properties", {})
        return {k: minimal(props[k], doc, ids, k) for k in schema.get("required", []) if k in props}
    if kind == "array":
        item = minimal(schema.get("items", {}), doc, ids, name)
        return [item] if schema.get("minItems") else []
    if kind == "integer":
        return max(1, schema.get("minimum", 1), schema.get("exclusiveMinimum", 0) + 1)
    if kind == "number":
        return 1
    if kind == "boolean":
        return False
    if name in ("record_id", "rid", "id"):
        return ids["chunk"]
    if name == "kind":
        return "chunk"
    if name == "url":  # a webhook's: `.invalid` never resolves (RFC 2606), so nothing is delivered
        return WEBHOOK
    return "zap"


# Path parameters with no seeded resource behind them: the memory routes answer 501 without a memory model.
UNSEEDED = {"memory_id", "user_id"}


def path_id(name: str, path: str, ids: dict, method: str = "GET") -> str:
    """The seeded ID for a path parameter. An unknown name fails the seed loudly (FD-10): a placeholder would send the
    scan to a path that 404s before its handler, and the coverage gate can't see that for a write."""
    if path.startswith("/scim/v2/"):  # SCIM's own user and group, made through SCIM by the seed (Enterprise)
        kind = "scim_user" if name == "user_id" else "scim_group"
        # a delete takes a second user and group of its own, so the active scan still finds the first (FD-13)
        return ids.get(kind + ("_deleted" if method.upper() == "DELETE" else ""), "zap")
    known = {"rid": ids["chunk"], "record_id": ids["chunk"], "answer_id": ids["answer"], "hold_id": ids["hold"],
             "requirement_id": ids["requirement"], "name": ids.get("tenant", "zap"),
             "key_id": ids.get("tenant_key_id", "zap"), "token_id": ids.get("scim_token_id", "zap")}
    if name in known:
        return known[name]
    if name in UNSEEDED:
        return "zap"
    raise SystemExit(f"zap-seed: {path} takes {{{name}}}, which the seed has no resource for: add it to path_id")


# SCIM documents no request body (its handlers read the request's own JSON), so its writes get one here.
SCIM_BODIES = {
    ("PUT", "Users"): {"schemas": ["urn:ietf:params:scim:schemas:core:2.0:User"], "userName": "zap@example.com",
                       "active": True},
    ("PATCH", "Users"): {"schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
                         "Operations": [{"op": "replace", "path": "active", "value": True}]},
    ("PUT", "Groups"): {"schemas": ["urn:ietf:params:scim:schemas:core:2.0:Group"], "displayName": "zap"},
    ("PATCH", "Groups"): {"schemas": ["urn:ietf:params:scim:api:messages:2.0:PatchOp"],
                          "Operations": [{"op": "replace", "path": "displayName", "value": "zap"}]},
}
METHODS = ("get", "post", "put", "patch", "delete")


def requests(doc: dict, ids: dict) -> list[dict]:
    reads, writes = [], []
    for path, ops in doc["paths"].items():
        for method, op in ops.items():
            if method not in METHODS:
                continue
            names = re.findall(r"\{([^}]+)\}", path)
            if method != "get" and not names:
                continue  # ZAP's import requests these itself; nothing in the path to fill
            if self_defeating(method, path):
                continue
            filled = path
            for n in names:
                filled = filled.replace("{" + n + "}", path_id(n, path, ids, method))
            query = urlencode([(q["name"], query_value(q)) for q in op.get("parameters", [])
                               if q["in"] == "query" and (q["name"] in QUERY or q.get("required"))])
            entry = {"method": method.upper(), "path": filled + ("?" + query if query else "")}
            if MEMORY.match(path):
                entry["expect"] = False
            if method in ("post", "put", "patch"):
                body = op.get("requestBody", {}).get("content", {}).get("application/json", {}).get("schema")
                scim = re.match(r"/scim/v2/(Users|Groups)/", path)
                entry["body"] = (SCIM_BODIES[(entry["method"], scim[1])] if scim else minimal(body, doc, ids) if body
                                 else None)
            (reads if method == "get" else writes).append(entry)
    # the reads first, then the writes, the hold's release and then the deletes last, so the ID routes still answer
    # while they're requested
    writes.sort(key=lambda e: (e["method"] == "DELETE", "/release" in e["path"]))
    return reads + writes


def unseeded(doc: dict, ids: dict) -> list[str]:
    """The operations with an ID that `requests()` leaves to ZAP's placeholder, other than the self-defeating ones:
    none, on either server's document (FD-10, FD-13)."""
    seeded = {(e["method"], e["path"].split("?")[0]) for e in requests(doc, ids)}
    gaps = []
    for path, ops in doc["paths"].items():
        for method in ops:
            if "{" not in path or method not in METHODS or self_defeating(method, path):
                continue
            filled = re.sub(r"\{(\w+)\}", lambda m: path_id(m[1], path, ids, method), path)
            if (method.upper(), filled) not in seeded:
                gaps.append(f"{method.upper()} {path}")
    return gaps


TENANT = "zap"  # scripts/zap-serve-ee.py creates it
WEBHOOK = "https://zap.invalid/hook"
SCIM_USER = "urn:ietf:params:scim:schemas:core:2.0:User"
SCIM_GROUP = "urn:ietf:params:scim:schemas:core:2.0:Group"


def enterprise(c: httpx.Client, doc: dict, ids: dict) -> list[dict]:
    """On Enterprise, the credentials the deployment key isn't (FD-1): the tenant's SCIM token for `/scim/v2` and a
    tenant key for the per-tenant routes, minted through the admin API, with a SCIM user and group for their ID
    routes and a webhook that delivers nowhere. Returns ZAP's per-URL credentials; nothing on Community."""
    if "/v1/tenants/{name}/scim-tokens" not in doc["paths"]:
        return []
    scim = c.post(f"/v1/tenants/{TENANT}/scim-tokens")
    scim.raise_for_status()
    key = c.post(f"/v1/tenants/{TENANT}/keys", json={"name": "zap scan", "scopes": ["read", "write", "audit"]})
    key.raise_for_status()
    ids |= {"tenant": TENANT, "scim_token_id": scim.json()["id"], "tenant_key_id": key.json()["id"]}
    bearer = {"Authorization": f"Bearer {scim.json()['token']}"}
    user = c.post("/scim/v2/Users", headers=bearer, json={"schemas": [SCIM_USER], "userName": "zap@example.com",
                                                          "active": True})
    user.raise_for_status()
    group = c.post("/scim/v2/Groups", headers=bearer, json={"schemas": [SCIM_GROUP], "displayName": "zap"})
    group.raise_for_status()
    ids |= {"scim_user": user.json()["id"], "scim_group": group.json()["id"]}
    # a second user and group for the deletes, so the first two stay for the active scan (FD-13)
    gone_user = c.post("/scim/v2/Users", headers=bearer, json={"schemas": [SCIM_USER], "userName": "zap-deleted@example.com",
                                                               "active": True})
    gone_user.raise_for_status()
    gone_group = c.post("/scim/v2/Groups", headers=bearer, json={"schemas": [SCIM_GROUP], "displayName": "zap deleted"})
    gone_group.raise_for_status()
    ids |= {"scim_user_deleted": gone_user.json()["id"], "scim_group_deleted": gone_group.json()["id"]}
    # a webhook for the tenant, so its routes answer; `.invalid` never resolves (RFC 2606), so nothing is delivered
    c.put(f"/v1/tenants/{TENANT}/webhook", json={"url": WEBHOOK}).raise_for_status()
    return [{"url": r".*/scim/v2/.*", "token": scim.json()["token"]},
            {"url": r".*/v1/usage.*", "token": key.json()["key"]}]


def seed(base: str, key: str) -> dict:
    with httpx.Client(base_url=base.rstrip("/"), headers={"Authorization": f"Bearer {key}"}, timeout=30) as c:
        def post(path, body):
            r = c.post(path, json=body)
            r.raise_for_status()
            return r.json()
        src = post("/v1/sources", {"uri": "zap://seed/handbook", "text": "The travel policy allows economy upgrades.",
                                   "labels": {"trust": "verified", "license": "internal"}})["id"]
        (chunk,) = post("/v1/records/batch", {"items": [{"kind": "chunk", "payload": "economy upgrades",
                                                         "inputs": [src], "transform": "split@1"}]})["ids"]
        answer = post("/v1/answers", {"question": "upgrades?", "answer": "economy upgrades", "inputs": [chunk],
                                      "transform": "zap:seed@1", "asked_by": "zap"})["id"]
        hold = post("/v1/holds", {"matter": "zap seed", "uri": "zap://seed/handbook", "reason": "a scan target"})["id"]
        requirement = post("/v1/retention/requirements", {"kind": "answer", "keep_days": 30, "authority": "zap seed",
                                                          "reason": "a scan target"})["id"]
        doc = c.get("/openapi.json")
        doc.raise_for_status()
        page = c.get("/ui")
        ui = (["/ui", "/ui/config"] + sorted({"/" + a for a in re.findall(r'(?:src|href)="(ui/[^"#?]+)"', page.text)})
              if page.status_code == 200 else [])
        ids = {"source": src, "chunk": chunk, "answer": answer, "hold": hold, "requirement": requirement}
        auth = enterprise(c, doc.json(), ids)
    out = requests(doc.json(), ids)
    # the source and the answer are records too: their own reads
    out += [{"method": "GET", "path": f"/v1/records/{r}{tail}"} for r in (src, answer) for tail in ("", "/lineage")]
    out += [{"method": "GET", "path": p} for p in ui]
    return {**ids, "requests": out, "auth": auth}


def write_private(path: str, text: str) -> None:
    """Created at 0600 whatever the caller's umask, and an existing file's mode set before anything is written."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        os.fchmod(fd, 0o600)
        f.write(text)


LOCAL = {"localhost", "127.0.0.1", "::1", "host.docker.internal"}


def local_target(base: str) -> bool:
    from urllib.parse import urlsplit
    return (urlsplit(base).hostname or "") in LOCAL


if __name__ == "__main__":
    if not local_target(sys.argv[1]) and os.environ.get("ZAP_SCAN_ANY_TARGET") != "1":
        raise SystemExit(f"zap-seed: {sys.argv[1]} isn't a local server; the seed writes records, holds and tokens "
                         "(ZAP_SCAN_ANY_TARGET=1 to seed it anyway)")  # FD-9
    out = json.dumps(seed(sys.argv[1], os.environ["RECEIPTDB_API_KEY"]))
    if len(sys.argv) > 2:
        write_private(sys.argv[2], out)
    else:
        print(out)
