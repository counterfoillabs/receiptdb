"""Build the ZAP plan to run, and check what the scan covered (roadmap M5-04 piece 4). Used by scripts/zap-scan.sh.

    python3 scripts/zap_plan.py build SEED.json TARGET PLAN_OUT   # the plan, and the served document beside it
    python3 scripts/zap_plan.py redact DIR [SEED.json]            # the API key (and the seed's credentials) out of the reports
    ZAP ... | python3 scripts/zap_plan.py redact-stream SEED.json  # the same out of ZAP's output, line by line
    python3 scripts/zap_plan.py coverage SERVER_LOG DOC SEED.json [OFFSET]  # every operation reached; seeded reads answered

`build` reads security/zap-plan.yaml and sets the target, the API key (from the environment, never an argument), the seeded requests (scripts/zap-seed.py's output) and the
accepted filters in force (security/zap-alert-filters.yaml; an expired one is not applied) on the parsed plan, so no
value is ever read as YAML (FD-3). The plan holds the credentials (ZAP doesn't resolve variables in replacer rules),
so scripts/zap-scan.sh writes it in a directory only its user can read (FD-8). The server's OpenAPI document
is fetched with the key (Enterprise serves it to a key holder only) beside the plan, for ZAP to import as a file.

`coverage` is the gate the alerts can't be (FD-1): a scan that imported nothing, or whose requests were all refused (a
wrong key), raises no alert and would pass. It reads the server's access log (one line per request: method, route
template, status) from OFFSET, where the log stood when ZAP started, so the seed's own requests don't count. It fails
unless every operation in the document was requested with an answer other than 401 or 403, and every seeded read was
answered 2xx at least once.
"""

import datetime
import json
import os
import platform
import re
import sys
import urllib.request
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
UNLOGGED = {"/health", "/ready", "/metrics"}  # the server logs no access line for its probes (receiptdb/server.py)


def container_url(target: str) -> str:
    """The target as the ZAP container reaches it: on macOS Docker runs in a VM, where the host is host.docker.internal."""
    if platform.system() == "Darwin":
        return target.replace("localhost", "host.docker.internal").replace("127.0.0.1", "host.docker.internal")
    return target


def filters_in_force(today: datetime.date | None = None) -> list[dict]:
    today = today or datetime.date.today()
    out = []
    for f in (yaml.safe_load((ROOT / "security/zap-alert-filters.yaml").read_text()) or {}).get("filters") or []:
        if datetime.date.fromisoformat(str(f["expires"])) < today:
            print(f"zap-plan: the filter for rule {f['ruleId']} expired {f['expires']}, not applied", file=sys.stderr)
            continue
        rule = {"ruleId": f["ruleId"], "newRisk": f["newRisk"], "context": "receiptdb"}
        if f.get("url"):
            rule |= {"url": f["url"], "urlRegex": True}
        if f.get("parameter"):
            rule["parameter"] = f["parameter"]
        out.append(rule)
    return out


def request(url: str, entry: dict) -> dict:
    """A seeded request as ZAP's requestor job takes it."""
    out = {"url": url + entry["path"], "method": entry.get("method", "GET")}
    if entry.get("body") is not None:
        out["data"] = json.dumps(entry["body"])
        out["headers"] = ["Content-Type: application/json"]
    if out["method"] == "GET" and entry.get("expect", True):
        out["responseCode"] = 200  # a seeded read that isn't answered shows in the run's warnings too
    return out


def replacer_rules(base: dict, key: str, scoped: list[dict]) -> list[dict]:
    """The Authorization header for every request: a route family's own credential where the seed gives one (on
    Enterprise, the tenant's SCIM token for `/scim/v2` and a tenant key for the per-tenant routes, FD-1), the API key
    everywhere else. ZAP applies every matching rule, so the API key's rule excludes the scoped URLs. ZAP 2.17 doesn't
    resolve `${VAR}` inside a replacer rule (tested), so the values are in the plan, which scripts/zap-scan.sh keeps in
    a directory only its user can read, with the container run as that user (FD-8)."""
    rules = [base | {"description": f"its own credential: {a['url']}", "url": a["url"],
                     "replacementString": f"Bearer {a['token']}"} for a in scoped]
    rest = base | {"replacementString": f"Bearer {key}"}
    if scoped:
        rest["url"] = "^(?!" + "|".join(a["url"] for a in scoped) + "$).*$"
    return rules + [rest]


def build(seed: dict, target: str, key: str) -> dict:
    url = container_url(target)
    plan = yaml.safe_load((ROOT / "security/zap-plan.yaml").read_text())
    plan["env"]["contexts"][0]["urls"] = [url]
    for job in plan["jobs"]:
        if job["type"] == "replacer":
            job["rules"] = replacer_rules(job["rules"][0], key, seed.get("auth", []))
        if job["type"] == "openapi":
            job["parameters"]["targetUrl"] = url
        if job["type"] == "requestor":
            job["requests"] = [request(url, e if isinstance(e, dict) else {"path": e}) for e in seed["requests"]]
        if job["type"] == "alertFilter":
            job["alertFilters"] = filters_in_force()
    return plan


def fetch_openapi(target: str, key: str) -> bytes:
    req = urllib.request.Request(target + "/openapi.json", headers={"Authorization": f"Bearer {key}"})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.read()


# Credentials a scan can mint in a response body (an Enterprise key, a SCIM token, a webhook secret), whatever their
# value: the active scan calls the routes that create them, and ZAP's reports keep the responses.
MINTED = re.compile(r"\b(?:rdb|scim)_[0-9a-f]{8,}_[A-Za-z0-9_\-]+|\bwhsec_[A-Za-z0-9+/=]{16,}")


def redact(directory: Path, key: str) -> int:
    """The key out of every report (FD-4: ZAP's SARIF carries each alert's request headers), and any credential the
    scan minted. Returns the files changed."""
    changed = 0
    for f in directory.rglob("*"):
        if f.is_file():
            text = f.read_text(errors="surrogateescape")
            clean = redact_text(text, [key])
            if clean != text:
                f.write_text(clean, errors="surrogateescape")
                changed += 1
    return changed


def redact_text(text: str, secrets: list[str]) -> str:
    for s in secrets:
        text = text.replace(s, "[redacted]")
    return MINTED.sub("[redacted]", text)


def redact_stream(src, dst, secrets: list[str]) -> None:
    """ZAP's output with the credentials out (FD-15): the automation framework prints each job's parameters as it
    starts, the replacer's `Bearer ...` values among them, so the job log would carry them in clear."""
    for line in src:
        dst.write(redact_text(line, secrets))
        dst.flush()


ACCESS = re.compile(r"method=(\S+) route=(\S+) status=(\d+)")


def access_lines(log: str) -> list[tuple[str, str, int]]:
    """(method, route template, status) per request, from the text or the JSON log format."""
    out = []
    for line in log.splitlines():
        if m := ACCESS.search(line):
            out.append((m[1], m[2], int(m[3])))
        elif line.startswith("{"):
            try:
                d = json.loads(line)
            except ValueError:
                continue
            if d.get("event") == "request":
                out.append((d["method"], d["route"], int(d["status"])))
    return out


def template_of(path: str, templates: list[str]) -> str | None:
    bare = path.split("?")[0]
    for t in templates:
        if re.fullmatch(re.sub(r"\\\{[^}]+\\\}", "[^/]+", re.escape(t)), bare):
            return t
    return None


def coverage(log: str, doc: dict, seed: dict) -> list[str]:
    """What the scan missed: operations never answered past authentication, seeded requests never answered 2xx."""
    seen = access_lines(log)
    if not seen:
        return ["the server's log holds no access line: the scan reached nothing, or the log isn't the server's"]
    gaps = []
    templates = list(doc["paths"])
    for path, ops in doc["paths"].items():
        for method in ops:
            if method.startswith("x-") or path in UNLOGGED:
                continue
            statuses = {s for m, r, s in seen if m == method.upper() and r == path}
            if not statuses:
                gaps.append(f"{method.upper()} {path}: never requested")
            elif statuses <= {401, 403}:
                gaps.append(f"{method.upper()} {path}: only ever refused ({sorted(statuses)}): the key isn't reaching it")
    for entry in seed["requests"]:
        entry = entry if isinstance(entry, dict) else {"path": entry}
        method, t = entry.get("method", "GET"), template_of(entry["path"], templates)
        if method != "GET" or not entry.get("expect", True) or t is None or t in UNLOGGED:
            continue  # a seeded write may fairly answer 409 or 422; a read of a feature that's off, 501
        if not any(m == method and r == t and 200 <= s < 300 for m, r, s in seen):
            gaps.append(f"seeded {method} {entry['path']}: never answered 2xx")
    return gaps


def main(argv: list[str]) -> int:
    key = os.environ["RECEIPTDB_API_KEY"]
    if argv[0] == "build":
        seed_file, target, out = argv[1:4]
        target = target.rstrip("/")
        (Path(out).parent / "openapi.json").write_bytes(fetch_openapi(target, key))
        Path(out).write_text(yaml.safe_dump(build(json.loads(Path(seed_file).read_text()), target, key), sort_keys=False))
        return 0
    if argv[0] == "redact":  # the API key, and the scoped credentials the seed minted (SEED as a second argument)
        secrets = [key] + [a["token"] for a in json.loads(Path(argv[2]).read_text()).get("auth", [])] if len(argv) > 2 else [key]
        print(f"zap-plan: credentials redacted from {sum(redact(Path(argv[1]), k) for k in secrets)} report file(s)")
        return 0
    if argv[0] == "redact-stream":
        secrets = [key] + [a["token"] for a in json.loads(Path(argv[1]).read_text()).get("auth", [])]
        redact_stream(sys.stdin, sys.stdout, secrets)
        return 0
    if argv[0] == "coverage":
        log, doc, seed = (Path(a).read_text(errors="replace") for a in argv[1:4])
        if len(argv) > 4:
            log = Path(argv[1]).read_bytes()[int(argv[4]):].decode(errors="replace")  # ZAP's requests only
        gaps = coverage(log, json.loads(doc), json.loads(seed))
        for g in gaps:
            print(f"zap-coverage: {g}")
        print(f"zap-coverage: {len(gaps)} gap(s)")
        return 1 if gaps else 0
    raise SystemExit(f"unknown command {argv[0]!r}: build, redact, redact-stream or coverage")


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
