"""The ZAP scan's own parts (roadmap M5-04 piece 4, design section 5): the plan it runs (`scripts/zap_plan.py`), the
surface check (`scripts/check-zap-surface.py`) and, opt-in, a planted High that must fail the scan. No network but the
opt-in test; the real scan is security.yml's zap job."""

import datetime
import http.server
import importlib.util
import json
import re
from urllib.parse import quote, unquote
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

yaml = pytest.importorskip("yaml")

ROOT = Path(__file__).resolve().parents[1]


def load(name: str, rel: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


zap_plan = load("zap_plan", "scripts/zap_plan.py")
surface = load("check_zap_surface", "scripts/check-zap-surface.py")

SEED = {"requests": [{"method": "GET", "path": "/v1/records/a?limit=10"}, {"method": "GET", "path": "/v1/holds/h"},
                     {"method": "POST", "path": "/v1/holds/h/release", "body": {"reason": "zap"}}]}


def job(plan: dict, kind: str) -> dict:
    return next(j for j in plan["jobs"] if j["type"] == kind)


def test_the_plan_authenticates_every_request_and_requests_the_seed(monkeypatch):
    monkeypatch.setattr(zap_plan.platform, "system", lambda: "Linux")
    plan = zap_plan.build(SEED, "http://localhost:8321", "k-123")
    (rule,) = job(plan, "replacer")["rules"]
    assert rule["matchString"] == "Authorization" and rule["replacementString"] == "Bearer k-123"
    assert job(plan, "openapi")["parameters"] == {"apiFile": "/zap/wrk/openapi.json", "targetUrl": "http://localhost:8321"}
    assert plan["env"]["contexts"][0]["urls"] == ["http://localhost:8321"]
    reads, write = job(plan, "requestor")["requests"][:2], job(plan, "requestor")["requests"][2]
    assert [(r["method"], r["url"], r["responseCode"]) for r in reads] == [
        ("GET", "http://localhost:8321/v1/records/a?limit=10", 200), ("GET", "http://localhost:8321/v1/holds/h", 200)]
    assert (write["method"], json.loads(write["data"]), write["headers"]) == (
        "POST", {"reason": "zap"}, ["Content-Type: application/json"])


@pytest.mark.parametrize("key", ['a\\b', 'q"uote', "x: y # z", "${RECEIPTDB_API_KEY}"])
def test_the_key_is_set_as_a_value_never_read_as_yaml(key):
    """FD-3: a backslash, a quote or a YAML comment in the key reaches ZAP exactly, through the plan as written."""
    plan = yaml.safe_load(yaml.safe_dump(zap_plan.build(SEED, "http://localhost:8321", key)))
    assert job(plan, "replacer")["rules"][0]["replacementString"] == f"Bearer {key}"


# A stand-in for `docker`, first on PATH (FD-12): it records its arguments and the modes under the directory mounted
# at /zap/wrk, as ZAP would find them, then writes two reports the way a container at umask 022 would, the key in one.
STAND_IN = """#!{python}
import json, os, sys
args = sys.argv[1:]
work = next(a.split(":")[0] for a in args if a.endswith(":/zap/wrk:rw"))
mode = lambda p: oct(os.stat(os.path.join(work, p)).st_mode & 0o777)
seen = {{"args": args, "work": work, "umask": oct(os.umask(0o022)),
        "modes": {{p: mode(p) for p in (".", "home", "out", "plan.yaml", "openapi.json")}}}}
with open({record!r}, "w") as f:
    json.dump(seen, f)
print("Job replacer set replacementString = Bearer " + os.environ.get("STAND_IN_KEY", ""))  # as ZAP's framework does
print("Job replacer set replacementString = Bearer scim-minted", file=sys.stderr)
for name in ("zap-report.sarif.json", "zap-report.html"):
    with open(os.path.join(work, "out", name), "w") as f:
        f.write('{{"Authorization": "Bearer ' + os.environ.get("STAND_IN_KEY", "") + '"}}')
sys.exit(int(os.environ.get("STAND_IN_EXIT", "0")))
"""


@pytest.fixture
def stand_in(tmp_path):
    """The scan script against a stand-in `docker` and a target that serves only its document, with its own TMPDIR
    so the work directory can be looked for afterwards."""
    bin_dir, tmp = tmp_path / "bin", tmp_path / "tmp"
    bin_dir.mkdir(), tmp.mkdir()
    record = tmp_path / "docker.json"
    (bin_dir / "docker").write_text(STAND_IN.format(python=sys.executable, record=str(record)))
    (bin_dir / "docker").chmod(0o755)

    class Doc(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"paths": {}}')

        def log_message(self, *a):
            pass
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Doc)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    seed = tmp_path / "seed.json"
    seed.write_text(json.dumps({"requests": [], "auth": [{"url": ".*/scim/v2/.*", "token": "scim-minted"}]}))
    seed.chmod(0o644)  # as a caller's redirection would leave it

    def run(**env):
        env = {**os.environ, "RECEIPTDB_API_KEY": "stand-in-key", "STAND_IN_KEY": "stand-in-key", "TMPDIR": str(tmp),
               "PATH": f"{bin_dir}:{Path(sys.executable).parent}:{os.environ['PATH']}", **env}
        out = subprocess.run([str(ROOT / "scripts/zap-scan.sh"), f"http://127.0.0.1:{server.server_port}", str(seed),
                              str(tmp_path / "out")], cwd=ROOT, env=env, capture_output=True, text=True, timeout=60)
        return out, (json.loads(record.read_text()) if record.exists() else None)
    yield run, seed, tmp_path / "out", tmp
    server.shutdown()


def test_the_plan_and_seed_stay_private_to_the_user(stand_in):
    """FD-8, tested by its effect (FD-12): the plan holds the credentials (ZAP 2.17 doesn't resolve ${VAR} in a
    replacer rule, tested), so ZAP runs as this user, with its home inside a work directory only this user reads, and
    the seed and the reports end readable by this user only, the key gone from them."""
    run, seed, out, tmp = stand_in
    result, seen = run()
    assert result.returncode == 0, result.stderr
    args = seen["args"]
    assert args[args.index("--user") + 1] == f"{os.getuid()}:{os.getgid()}"
    assert "HOME=/zap/wrk/home" in args and args[args.index("-dir") + 1] == "/zap/wrk/zaphome"
    assert seen["umask"] == "0o77"
    assert seen["modes"] == {".": "0o700", "home": "0o700", "out": "0o700", "plan.yaml": "0o600", "openapi.json": "0o600"}
    assert oct(seed.stat().st_mode & 0o777) == "0o600" and oct(out.stat().st_mode & 0o777) == "0o700"
    reports = sorted(out.iterdir())
    assert [f.name for f in reports] == ["openapi.json", "zap-report.html", "zap-report.sarif.json"]
    assert {oct(f.stat().st_mode & 0o777) for f in reports} == {"0o600"}
    assert not any("stand-in-key" in f.read_text() for f in reports)
    # ZAP's own output, the job log on Actions, without the key or the seed's minted token (FD-15)
    assert "replacementString = Bearer [redacted]" in result.stdout
    assert not any(v in result.stdout + result.stderr for v in ("stand-in-key", "scim-minted"))
    assert Path(seen["work"]).parent == tmp and not Path(seen["work"]).exists()  # the work directory, with the plan, gone


def test_zap_s_exit_status_survives_the_redaction(stand_in):
    """FD-15: the output goes through the redaction in a pipeline, and ZAP's failing status still fails the scan."""
    run, _, _, _ = stand_in
    result, _ = run(STAND_IN_EXIT="3")
    assert result.returncode == 3 and "ZAP exit 3" in result.stdout


@pytest.mark.parametrize("env", [{"STAND_IN_EXIT": "3"}, {"SERVER_LOG": "/nonexistent/server.log"}],
                         ids=["zap-fails", "a-step-fails-after-the-plan"])
def test_the_work_directory_goes_however_the_scan_ends(stand_in, env):
    """FD-11: the plan, with the key and the scoped tokens, never outlives the run, whether ZAP fails or a step after the
    plan is written stops the script under `set -e`."""
    run, _, _, tmp = stand_in
    result, seen = run(**env)
    assert result.returncode != 0
    if seen:  # where ZAP ran, the work directory was made in this TMPDIR (so its absence below means something)
        assert Path(seen["work"]).parent == tmp
    assert list(tmp.iterdir()) == []


def test_the_reports_lose_the_key(tmp_path):
    """FD-4: ZAP's SARIF carries each alert's request headers; the key goes before the reports are kept."""
    (tmp_path / "zap-report.sarif.json").write_text('{"headers": {"Authorization": "Bearer s3cret-key"}}')
    (tmp_path / "zap-report.html").write_text("<p>no key here</p>")
    assert zap_plan.redact(tmp_path, "s3cret-key") == 1
    assert "s3cret-key" not in (tmp_path / "zap-report.sarif.json").read_text()


def test_the_reports_lose_credentials_the_scan_minted(tmp_path):
    """A token the active scan created through an admin route is in a response body ZAP kept; so is a webhook secret.
    An operation's name that merely contains `scim_` is left alone."""
    # the values assembled here, so this file holds nothing secret-shaped for the secret scan to report (piece 3)
    minted = {"token": "_".join(["scim", "cc98a7f7519a", "m64QkJTQKgUa9O9"]), "key": "_".join(["rdb", "0a1b2c3d4e5f", "Zz9-x_y"]),
              "secret": "whsec" + "_" + "txZY7+j98HD9Og8QGcRq", "operationId": "list_users_scim_v2_Users_get"}
    f = tmp_path / "zap-report.sarif.json"
    f.write_text(json.dumps(minted))
    assert zap_plan.redact(tmp_path, "unrelated") == 1
    text = f.read_text()
    assert "scim_cc98" not in text and "rdb_0a1b" not in text and "whsec_tx" not in text
    assert "list_users_scim_v2_Users_get" in text


DOC = {"paths": {"/health": {"get": {}}, "/v1/holds/{hold_id}": {"get": {}}, "/v1/holds/{hold_id}/release": {"post": {}},
                 "/v1/records/{rid}": {"get": {}}}}


def log(*lines):
    return "\n".join(f"INFO receiptdb.access [x] {m} {r} {s} 1.0ms event=request method={m} route={r} status={s}"
                     for m, r, s in lines)


def test_coverage_passes_a_scan_that_reached_everything():
    assert zap_plan.coverage(log(("GET", "/v1/holds/{hold_id}", 200), ("POST", "/v1/holds/{hold_id}/release", 409),
                                 ("GET", "/v1/records/{rid}", 200), ("GET", "/v1/records/{rid}", 422)), DOC, SEED) == []


@pytest.mark.parametrize("lines,gap", [
    ((), "no access line"),  # nothing reached
    ((("GET", "/v1/holds/{hold_id}", 401), ("POST", "/v1/holds/{hold_id}/release", 401), ("GET", "/v1/records/{rid}", 401)),
     "only ever refused"),  # a wrong key: every request refused, no alert raised (FD-1)
    ((("GET", "/v1/holds/{hold_id}", 200), ("GET", "/v1/records/{rid}", 200)), "never requested"),  # an operation missed
    ((("GET", "/v1/holds/{hold_id}", 404), ("POST", "/v1/holds/{hold_id}/release", 404), ("GET", "/v1/records/{rid}", 200)),
     "seeded GET /v1/holds/h: never answered 2xx"),  # the seed didn't land
])
def test_coverage_fails_a_scan_that_reached_less(lines, gap):
    assert any(gap in g for g in zap_plan.coverage(log(*lines), DOC, SEED))


def test_coverage_reads_the_json_log_format():
    line = json.dumps({"event": "request", "method": "GET", "route": "/v1/records/{rid}", "status": 200})
    assert zap_plan.access_lines(line) == [("GET", "/v1/records/{rid}", 200)]


def test_the_plan_fails_on_a_high_and_caps_the_active_scan(monkeypatch):
    plan = zap_plan.build(SEED, "http://localhost:8321", "k-123")
    status = job(plan, "exitStatus")["parameters"]
    assert status["errorLevel"] == "High" and status["errorExitValue"] == 1
    active = job(plan, "activeScan")["parameters"]
    assert active["maxScanDurationInMins"] <= 20 and active["maxRuleDurationInMins"] <= 2
    kinds = [j["type"] for j in plan["jobs"]]
    assert kinds.index("alertFilter") < kinds.index("report") < kinds.index("exitStatus")  # filtered before judged


def test_only_the_browser_rule_is_off():
    """DOM XSS (40026) drives real browsers and is off; every other rule runs at the default, reflected XSS (40012)
    among them. Turning another rule off is a decision for this test and the plan's comment, not a quiet edit."""
    rules = job(zap_plan.build(SEED, "http://localhost:8321", "k-123"), "activeScan")["policyDefinition"]["rules"]
    assert [(r["id"], r["threshold"]) for r in rules] == [(40026, "off")]


def test_on_macos_the_container_reaches_the_host(monkeypatch):
    monkeypatch.setattr(zap_plan.platform, "system", lambda: "Darwin")
    assert zap_plan.container_url("http://127.0.0.1:8321") == "http://host.docker.internal:8321"


def test_an_expired_filter_is_not_applied(tmp_path, monkeypatch, capsys):
    (tmp_path / "security").mkdir()
    (tmp_path / "security/zap-alert-filters.yaml").write_text(yaml.safe_dump({"filters": [
        {"ruleId": 10021, "newRisk": "False Positive", "url": ".*/health", "reason": "r", "accepted_by": "a",
         "date": "2026-10-01", "expires": "2026-12-01"},
        {"ruleId": 40012, "newRisk": "Low", "reason": "r", "accepted_by": "a", "date": "2026-08-01", "expires": "2026-10-01"},
    ]}))
    monkeypatch.setattr(zap_plan, "ROOT", tmp_path)
    (kept,) = zap_plan.filters_in_force(datetime.date(2026, 11, 1))
    assert kept == {"ruleId": 10021, "newRisk": "False Positive", "context": "receiptdb", "url": ".*/health", "urlRegex": True}
    assert "rule 40012 expired" in capsys.readouterr().err


def test_the_document_is_fetched_with_the_key(monkeypatch):
    """Enterprise serves /openapi.json to a key holder only: the plan's document and the surface check's carry it."""
    seen = []

    class Answer:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return b'{"paths": {}}'
    monkeypatch.setattr(zap_plan.urllib.request, "urlopen", lambda r, timeout: seen.append(r) or Answer())
    assert zap_plan.fetch_openapi("http://localhost:8321", "k-9") == b'{"paths": {}}'
    (request,) = seen
    assert request.full_url == "http://localhost:8321/openapi.json" and request.get_header("Authorization") == "Bearer k-9"


def test_the_surface_check_names_a_stable_operation_the_server_lacks():
    frozen = {"paths": {"/v1/search": {"post": {}}, "/v1/records/{rid}": {"get": {}, "x-ignored": {}}}}
    live = {"paths": {"/v1/search": {"post": {}}, "/v1/admin": {"get": {}}}}
    assert surface.missing(live, frozen) == [("GET", "/v1/records/{rid}")]
    assert surface.missing(frozen, frozen) == []


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.mark.skipif(os.environ.get("RECEIPTDB_ZAP_PLANTED") != "1" or not shutil.which("docker"),
                    reason="opt-in (RECEIPTDB_ZAP_PLANTED=1, Docker): runs the real ZAP image for a few minutes")
def test_a_planted_high_fails_the_scan(tmp_path):
    """The gate works end to end: a server with a reflected script in an HTML response (ZAP rule 40012, High) fails
    scripts/zap-scan.sh, with the finding in its SARIF report."""
    fastapi = pytest.importorskip("fastapi")
    uvicorn = pytest.importorskip("uvicorn")
    from fastapi.responses import HTMLResponse

    app = fastapi.FastAPI()

    @app.get("/v1/echo", response_class=HTMLResponse)
    def echo(q: str = "x") -> str:
        return f"<html><body>{q}</body></html>"  # the planted flaw: unescaped

    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="0.0.0.0", port=port, log_level="warning"))
    threading.Thread(target=server.run, daemon=True).start()
    while not server.started:
        time.sleep(0.1)
    try:
        seed = tmp_path / "seed.json"
        seed.write_text('{"paths": ["/v1/echo?q=hello"]}')
        env = {**os.environ, "RECEIPTDB_API_KEY": "planted", "PATH": f"{Path(sys.executable).parent}:{os.environ['PATH']}"}
        run = subprocess.run([str(ROOT / "scripts/zap-scan.sh"), f"http://localhost:{port}", str(seed), str(tmp_path / "out")],
                             cwd=ROOT, env=env, capture_output=True, text=True, timeout=1800)
    finally:
        server.should_exit = True
    assert run.returncode == 1, run.stdout[-2000:] + run.stderr[-2000:]
    sarif = json.loads((tmp_path / "out/zap-report.sarif.json").read_text())
    assert "40012" in {r["ruleId"] for run_ in sarif["runs"] for r in run_["results"]}


zap_seed = load("zap_seed", "scripts/zap-seed.py") if importlib.util.find_spec("httpx") else None
IDS = {"source": "s1", "chunk": "c1", "answer": "a1", "hold": "h1", "requirement": "q1"}
SEED_DOC = {
    "paths": {
        "/v1/records/{rid}": {"get": {"parameters": [{"name": "principals", "in": "query"}, {"name": "after", "in": "query"},
                                                     {"name": "user", "in": "query"}]}},
        "/v1/expiring": {"get": {"parameters": [{"name": "before", "in": "query", "required": True,
                                                 "schema": {"type": "string", "format": "date-time"}}]}},
        "/v1/holds/{hold_id}/release": {"post": {"requestBody": {"content": {"application/json": {
            "schema": {"$ref": "#/components/schemas/HoldReleaseIn"}}}}}},
        "/v1/rederive/{record_id}": {"post": {"requestBody": {"content": {"application/json": {
            "schema": {"$ref": "#/components/schemas/RederiveIn"}}}}}},
        "/v1/memory/{memory_id}/history": {"get": {}},
        "/v1/holds/{hold_id}": {"get": {"parameters": [{"name": "matter", "in": "query"}]}},  # a space, encoded
        "/v1/search": {"post": {}},
        "/scim/v2/Users/{user_id}": {"get": {}, "put": {}, "patch": {}, "delete": {}},
        "/v1/tenants/{name}/webhook": {"put": {"requestBody": {"content": {"application/json": {
            "schema": {"$ref": "#/components/schemas/WebhookIn"}}}}}, "delete": {}},
        "/v1/tenants/{name}": {"delete": {}},
    },
    "components": {"schemas": {
        "HoldReleaseIn": {"type": "object", "required": ["reason"], "properties": {"reason": {"type": "string"},
                                                                                   "released_by": {"type": "string"}}},
        "WebhookIn": {"type": "object", "required": ["url"], "properties": {"url": {"type": "string"}}},
        "RederiveIn": {"type": "object", "required": ["transform", "k"], "properties": {
            "transform": {"anyOf": [{"type": "string"}, {"type": "null"}]}, "k": {"type": "integer", "minimum": 1}}},
    }},
}


@pytest.mark.skipif(zap_seed is None, reason="httpx")
def test_the_seed_fills_every_id_route_from_the_document():
    """FD-2: each operation with an ID gets the seeded ID, its documented query parameters (not the cursors) and, for a
    write, a body with its required fields (SCIM's its own, since it documents none); the memory routes are requested
    but not expected to answer; the hold's release and then the deletes come last, so the ID routes still answer while
    they're requested, and a SCIM delete takes a user of its own (FD-13); deleting the scan's tenant isn't requested."""
    ids = IDS | {"tenant": "zap", "scim_user": "u1", "scim_user_deleted": "u2"}
    got = zap_seed.requests(SEED_DOC, ids)
    expiring = next(e["path"] for e in got if e["path"].startswith("/v1/expiring")).split("=", 1)[1]
    expiring = unquote(expiring)
    assert datetime.datetime.fromisoformat(expiring) > datetime.datetime.now(datetime.UTC)  # a required date: the future
    assert got == [
        {"method": "GET", "path": "/v1/records/c1?principals=group%3Azap"},
        {"method": "GET", "path": "/v1/expiring?before=" + quote(expiring, safe="")},
        {"method": "GET", "path": "/v1/memory/zap/history", "expect": False},
        {"method": "GET", "path": "/v1/holds/h1?matter=zap+seed"},
        {"method": "GET", "path": "/scim/v2/Users/u1"},
        {"method": "POST", "path": "/v1/rederive/c1", "body": {"transform": "zap", "k": 1}},
        {"method": "PUT", "path": "/scim/v2/Users/u1", "body": zap_seed.SCIM_BODIES[("PUT", "Users")]},
        {"method": "PATCH", "path": "/scim/v2/Users/u1", "body": zap_seed.SCIM_BODIES[("PATCH", "Users")]},
        {"method": "PUT", "path": "/v1/tenants/zap/webhook", "body": {"url": "https://zap.invalid/hook"}},
        {"method": "POST", "path": "/v1/holds/h1/release", "body": {"reason": "zap"}},
        {"method": "DELETE", "path": "/scim/v2/Users/u2"},
        {"method": "DELETE", "path": "/v1/tenants/zap/webhook"},
    ]


def test_each_route_family_gets_its_own_credential():
    """FD-1 on Enterprise: SCIM takes the tenant's SCIM token and the per-tenant routes a tenant key, never the API
    key; everything else takes the API key, and no URL gets two Authorization rules."""
    seed = {**SEED, "auth": [{"url": ".*/scim/v2/.*", "token": "scim-t"}, {"url": ".*/v1/usage.*", "token": "rdb-t"}]}
    rules = job(zap_plan.build(seed, "http://localhost:8321", "api-k"), "replacer")["rules"]

    def header_for(url):
        hits = [r["replacementString"] for r in rules if re.fullmatch(r.get("url", ".*"), url)]
        assert len(hits) == 1, (url, hits)
        return hits[0]
    assert header_for("http://localhost:8321/scim/v2/Users/u1") == "Bearer scim-t"
    assert header_for("http://localhost:8321/v1/usage?days=30") == "Bearer rdb-t"
    assert header_for("http://localhost:8321/v1/records/c1") == "Bearer api-k"
    assert all(r["matchString"] == "Authorization" for r in rules)


@pytest.mark.skipif(zap_seed is None, reason="httpx")
def test_an_unknown_id_name_fails_the_seed():
    """FD-10: a new route's ID name the seed doesn't know stops the seed, instead of a placeholder that 404s."""
    with pytest.raises(SystemExit, match="widget_id"):
        zap_seed.path_id("widget_id", "/v1/widgets/{widget_id}", IDS)


@pytest.mark.skipif(zap_seed is None, reason="httpx")
def test_every_id_route_of_the_served_document_is_seeded():
    """FD-10: on the Community app's own document, every operation that takes an ID, whatever its method, is in the
    seed's requests, except the ones that would revoke the scan's own credentials (Enterprise's document:
    ee/tests/test_zap_serve_ee.py)."""
    pytest.importorskip("fastapi")
    from receiptdb.server import create_app
    doc = create_app("postgresql://nobody@127.0.0.1:1/none", "receipt", api_key="k").openapi()
    assert zap_seed.unseeded(doc, IDS) == []


@pytest.mark.skipif(zap_seed is None, reason="httpx")
@pytest.mark.parametrize("method,path,skip", [("POST", "/v1/tenants/{name}/keys/{key_id}/revoke", True),
                                              ("POST", "/v1/tenants/{name}/disable", True),
                                              ("DELETE", "/v1/tenants/{name}", True),
                                              ("DELETE", "/v1/tenants/{name}/webhook", False),
                                              ("GET", "/v1/tenants/{name}", False)])
def test_only_what_would_end_the_scan_is_left_out(method, path, skip):
    """FD-13: revoking the scan's credentials, switching its tenant off or deleting it; nothing else."""
    assert zap_seed.self_defeating(method, path) is skip


@pytest.mark.skipif(zap_seed is None, reason="httpx")
def test_the_seed_file_is_private_whatever_the_umask(tmp_path):
    """FD-11: the seed holds the SCIM token and the tenant key it minted, so it's created 0600, not at the caller's
    umask, and a file already there is made 0600 before anything is written to it."""
    fresh, old = tmp_path / "fresh.json", tmp_path / "old.json"
    old.write_text("stale")
    old.chmod(0o644)
    mask = os.umask(0o022)
    try:
        zap_seed.write_private(str(fresh), "{}")
        zap_seed.write_private(str(old), "{}")
    finally:
        os.umask(mask)
    assert {oct(f.stat().st_mode & 0o777) for f in (fresh, old)} == {"0o600"} and old.read_text() == "{}"


@pytest.mark.skipif(zap_seed is None, reason="httpx")
@pytest.mark.parametrize("target,ok", [("http://localhost:8321", True), ("http://127.0.0.1:18321", True),
                                       ("http://host.docker.internal:8321", True), ("https://receiptdb.example.com", False),
                                       ("http://10.0.0.5:8321", False)])
def test_the_seed_and_the_scan_write_to_a_local_server_only(target, ok, tmp_path):
    """FD-9: both write (records, holds, tokens; the scan erases and retracts), so a remote target is refused unless
    ZAP_SCAN_ANY_TARGET=1."""
    assert zap_seed.local_target(target) is ok
    if not ok:
        env = {k: v for k, v in os.environ.items() if k != "ZAP_SCAN_ANY_TARGET"} | {"RECEIPTDB_API_KEY": "k"}
        run = subprocess.run([str(ROOT / "scripts/zap-scan.sh"), target, str(tmp_path / "seed.json"), str(tmp_path / "out")],
                             cwd=ROOT, env=env, capture_output=True, text=True, timeout=60)
        assert run.returncode == 2 and "isn't a local server" in run.stderr
