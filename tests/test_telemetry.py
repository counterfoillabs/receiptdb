"""No telemetry, by default or ever (ADR-0016, roadmap M6-09): nothing in ReceiptDB opens a connection that a setting
didn't name. `docs/ops/security.md`, "What leaves your network", lists the settings; these tests hold the rest of it.

The blocker sees what goes through Python's `socket` module: `getaddrinfo`, `gethostbyname(_ex)`, `connect`,
`connect_ex` and a datagram's `sendto`, which every HTTP client and the syslog sink use. It doesn't see a C library's
own sockets (libpq, which reaches only the database; gRPC's core, used only by the OTLP gRPC exporter when tracing is
switched on) or a subprocess. On its defaults first-party code opens libpq's connection to the database and nothing
else of these: no gRPC channel and no subprocess (EW-9)."""

import ast
import json
import os
import re
import socket
import subprocess
import sys
from pathlib import Path

import psycopg
import pytest

ROOT = Path(__file__).resolve().parent.parent
PACKAGES = [p for p in (ROOT / "receiptdb", ROOT / "ee" / "receiptdb_ee") if p.is_dir()]  # no ee/ in the Community export
ANALYTICS = {"posthog", "sentry_sdk", "analytics", "segment", "mixpanel", "amplitude", "scarf", "statsig", "rudderstack",
             "ddtrace", "datadog", "newrelic", "bugsnag", "rollbar", "honeybadger", "heap", "logrocket"}
# the settings that name a destination or a hosted model (ops/security.md's list, which
# test_every_documented_destination_is_unset checks against this): unset, the server has nowhere to send anything
DESTINATION = re.compile(r"_URL$|_ADDR$|_ISSUER$|_CIPHERTEXT$|_DSN$|^OTEL_|^RECEIPTDB_MASTER_KEY|^RECEIPTDB_AUTHZ_|"
                         r"^RECEIPTDB_(\w+_)?MODEL$|^RECEIPTDB_MODEL_|^RECEIPTDB_IMPORT_|^RECEIPTDB_(SCAN|GROUNDING|TRACING)$")
KEEP = {"RECEIPTDB_DSN", "RECEIPTDB_DIRECT_DSN", "DATABASE_URL"}  # the database itself, which the test talks to

# Installed in this process by `_block`, and in a child by `_IMPORT_ALL`: a connection or a name lookup to anywhere but
# this machine (or the test database's host) is recorded and refused, so nothing is sent while the test runs.
BLOCKER = '''
import ipaddress, socket

def _local(host, allowed):
    host = host.decode() if isinstance(host, bytes) else str(host)
    if host in allowed or host in ("", "localhost"):
        return True
    try:
        return ipaddress.ip_address(host.split("%")[0]).is_loopback
    except ValueError:
        return False

def install(allowed, attempts):
    lookup, connect, connect_ex = socket.getaddrinfo, socket.socket.connect, socket.socket.connect_ex

    def checked(address):
        if isinstance(address, tuple) and not _local(address[0], allowed):
            attempts.append(str(address[0]))
            raise OSError("ReceiptDB tried to reach " + str(address[0]))

    def getaddrinfo(host, *a, **k):
        if host is not None and not _local(host, allowed):
            attempts.append(str(host))
            raise socket.gaierror("ReceiptDB tried to resolve " + str(host))
        return lookup(host, *a, **k)

    def by_name(original):
        def resolve(host, *a, **k):
            if not _local(host, allowed):
                attempts.append(str(host))
                raise socket.gaierror("ReceiptDB tried to resolve " + str(host))
            return original(host, *a, **k)
        return resolve

    def sendto(self, data, *rest):  # a datagram names its address last: sendto(data[, flags], address)
        checked(rest[-1])
        return send_to(self, data, *rest)

    saved = (lookup, connect, connect_ex, socket.gethostbyname, socket.gethostbyname_ex, socket.socket.sendto)
    send_to = socket.socket.sendto
    socket.getaddrinfo = getaddrinfo
    socket.gethostbyname = by_name(socket.gethostbyname)
    socket.gethostbyname_ex = by_name(socket.gethostbyname_ex)
    socket.socket.connect = lambda self, address: (checked(address), connect(self, address))[1]
    socket.socket.connect_ex = lambda self, address: (checked(address), connect_ex(self, address))[1]
    socket.socket.sendto = sendto
    return saved
'''

_IMPORT_ALL = BLOCKER + '''
import importlib, json, pkgutil, sys
attempts = []
install(set(), attempts)
failed = {}
for root in sys.argv[1:]:
    package = importlib.import_module(root)
    def broken(name):  # walk_packages drops a subpackage whose __init__ fails unless told; the loop's record wins (EW-7)
        failed.setdefault(name, "broken " + repr(sys.exc_info()[1]))
    for module in pkgutil.walk_packages(package.__path__, root + ".", onerror=broken):
        if module.name.endswith(".__main__"):  # runs the CLI
            continue
        try:
            importlib.import_module(module.name)
        except ModuleNotFoundError as e:  # an optional extra not installed: its module can't run here either
            failed[module.name] = "missing " + (e.name or "")
        except ImportError as e:  # a name that isn't there: a breakage, never a missing extra (EW-8)
            failed[module.name] = "broken " + repr(e)
print(json.dumps({"attempts": attempts, "skipped": failed}))
'''


def _db_hosts() -> set[str]:
    hosts = set()
    for name in ("RECEIPTDB_DSN", "RECEIPTDB_DIRECT_DSN", "DATABASE_URL"):
        if os.environ.get(name):
            hosts.update(h for h in psycopg.conninfo.conninfo_to_dict(os.environ[name]).get("host", "").split(",") if h)
    return hosts


def _python_files():
    for package in PACKAGES:
        yield from package.rglob("*.py")


def test_no_first_party_module_imports_an_analytics_client():
    found = []
    for path in _python_files():
        for node in ast.walk(ast.parse(path.read_text(), str(path))):
            names = ([a.name for a in node.names] if isinstance(node, ast.Import)
                     else [node.module or ""] if isinstance(node, ast.ImportFrom) and not node.level else [])
            found += [f"{path.relative_to(ROOT)}:{node.lineno} {n}" for n in names if n.split(".")[0] in ANALYTICS]
    assert not found


def test_importing_every_module_reaches_nothing():
    """An import-time call (a version check, a ping) shows here: each module imported in a fresh interpreter whose
    sockets refuse anywhere but this machine."""
    roots = [p.name for p in PACKAGES]
    env = {k: v for k, v in os.environ.items() if k in KEEP or not DESTINATION.search(k)}
    out = subprocess.run([sys.executable, "-c", _IMPORT_ALL, *roots], capture_output=True, text=True, cwd=ROOT,
                         env=env, timeout=300, check=True)
    result = json.loads(out.stdout.strip().splitlines()[-1])
    assert result["attempts"] == []
    # a module is skipped only for a third-party package this environment lacks (ModuleNotFoundError naming it), never
    # for one of ours, a name missing from a module, or a subpackage whose __init__ broke (EW-7, EW-8)
    assert wrong_skips(result["skipped"], roots) == {}, result["skipped"]


def wrong_skips(skipped: dict, roots) -> dict:
    """The skips that aren't a third-party package this environment lacks (ModuleNotFoundError naming it)."""
    return {m: why for m, why in skipped.items()
            if not why.startswith("missing ") or why.split(" ", 1)[1].split(".")[0] in ("", *roots)}


def test_the_sweep_skips_only_a_missing_third_party_package(tmp_path):
    """EW-7, EW-8: a subpackage of ours whose __init__ breaks and a name missing from a module are breakages; only a
    package the environment lacks is a skip."""
    pkg = tmp_path / "ours_pkg"
    (pkg / "broken_sub").mkdir(parents=True)
    (pkg / "__init__.py").write_text("")
    (pkg / "broken_sub" / "__init__.py").write_text("from json import nothere\n")
    (pkg / "broken_sub" / "inner.py").write_text("")
    (pkg / "wrong_import.py").write_text("from json import nothere\n")
    (pkg / "needs_extra.py").write_text("import a_package_nobody_installed_9f3\n")
    (pkg / "sub_needs_extra").mkdir()  # walk_packages' onerror and the loop both see it: the loop's record stands (EW-10)
    (pkg / "sub_needs_extra" / "__init__.py").write_text("import a_package_nobody_installed_9f3\n")
    out = subprocess.run([sys.executable, "-c", _IMPORT_ALL, "ours_pkg"], capture_output=True, text=True,
                         env={**os.environ, "PYTHONPATH": str(tmp_path)}, timeout=60, check=True)
    skipped = json.loads(out.stdout.strip().splitlines()[-1])["skipped"]
    assert set(wrong_skips(skipped, ["ours_pkg"])) == {"ours_pkg.broken_sub", "ours_pkg.wrong_import"}
    assert skipped["ours_pkg.needs_extra"] == "missing a_package_nobody_installed_9f3"
    assert skipped["ours_pkg.sub_needs_extra"] == "missing a_package_nobody_installed_9f3"


def test_the_sweep_names_a_call_at_import(tmp_path):
    """The blocker itself: a package that resolves and connects at import is named, and nothing is sent (EW-1)."""
    (tmp_path / "phones_home").mkdir()
    (tmp_path / "phones_home" / "__init__.py").write_text(
        "import socket\ntry:\n    socket.create_connection(('example.com', 443), timeout=2)\nexcept OSError:\n    pass\n")
    env = {**os.environ, "PYTHONPATH": str(tmp_path)}
    out = subprocess.run([sys.executable, "-c", _IMPORT_ALL, "phones_home"], capture_output=True, text=True, env=env,
                         timeout=60, check=True)
    assert json.loads(out.stdout.strip().splitlines()[-1])["attempts"] == ["example.com"]


def test_the_blocker_refuses_every_route_off_the_machine(blocked):
    """In the process too: a connection, each name lookup and a datagram, each refused and named (EW-1, EW-3)."""
    for attempt in (lambda: socket.create_connection(("example.com", 443), timeout=2),
                    lambda: socket.gethostbyname("example.org"),
                    lambda: socket.gethostbyname_ex("example.net"),
                    lambda: socket.socket(socket.AF_INET, socket.SOCK_DGRAM).sendto(b"x", ("192.0.2.1", 514))):
        with pytest.raises(OSError):
            attempt()
    assert blocked == ["example.com", "example.org", "example.net", "192.0.2.1"]
    assert socket.getaddrinfo("localhost", 80)  # this machine stays allowed


def test_every_documented_destination_is_unset():
    """Each setting docs/ops/security.md lists under "What leaves your network" is one the tests unset (EW-6)."""
    text = (ROOT / "docs/ops/security.md").read_text()
    section = text[text.index("## What leaves your network"):]
    section = section.split("\n## ", 1)[0]
    named = set(re.findall(r"`((?:RECEIPTDB|OTEL|VAULT)_[A-Z_]+)`", section))
    switches = {"RECEIPTDB_ANSWER_SPANS_CONTENT", "RECEIPTDB_ONETRUST_POLL_SECONDS", "RECEIPTDB_IMPORT_API_KEY"}
    assert named and sorted(n for n in named - switches if not DESTINATION.search(n)) == []


@pytest.fixture
def blocked(monkeypatch):
    for name in list(os.environ):
        if DESTINATION.search(name) and name not in KEEP:
            monkeypatch.delenv(name)
    scope: dict = {}
    exec(BLOCKER, scope)
    attempts: list[str] = []
    saved = scope["install"](_db_hosts(), attempts)
    yield attempts
    (socket.getaddrinfo, socket.socket.connect, socket.socket.connect_ex, socket.gethostbyname, socket.gethostbyname_ex,
     socket.socket.sendto) = saved


def test_the_api_on_its_defaults_reaches_nothing(blocked):
    """The server with no destination set, through a write, search, explain, retraction and erasure: the database is
    the only thing it talks to (libpq's own connection isn't Python's socket; its host lookup is allowed)."""
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb import HashEmbedder, Ledger
    from receiptdb.server import create_app

    try:
        Ledger.connect(schema="receipt_test_telemetry").init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    emb = HashEmbedder()
    with TestClient(create_app(schema="receipt_test_telemetry", api_key="k")) as api:
        api.headers["Authorization"] = "Bearer k"
        src = api.post("/v1/sources", json={"uri": "wiki://t", "text": "Monitors up to $300.",
                                            "labels": {"trust": "verified", "license": "internal"}}).json()["id"]
        [chunk] = api.post("/v1/records/batch", json={"items": [
            {"kind": "chunk", "payload": "Monitors up to $300.", "inputs": [src], "transform": "split@1"}]}).json()["ids"]
        assert api.post("/v1/embeddings", json={"model": emb.model, "items": [
            {"record_id": chunk, "vector": emb.embed("Monitors up to $300.")}]}).status_code == 200
        assert api.post("/v1/search", json={"vector": emb.embed("monitor"), "model": emb.model, "k": 5}).json()["hits"]
        answer = api.post("/v1/answers", json={"question": "monitor?", "answer": "$300", "inputs": [chunk],
                                               "transform": "agent:t@1", "asked_by": "alice"}).json()["id"]
        for path in ("/health", "/ready", "/metrics", "/v1/status", f"/v1/records/{answer}/explain",
                     f"/v1/records/{answer}/lineage", "/v1/events"):
            assert api.get(path).status_code == 200, path
        assert api.post("/v1/retract", json={"uri": "wiki://t", "reason": "test"}).json()["committed"]
        assert api.post("/v1/erase", json={"uri": "wiki://t", "reason": "test"}).status_code == 200
    assert blocked == []


def test_the_suite_turns_haystacks_telemetry_off():
    """Haystack sends usage events to PostHog when a Pipeline runs unless HAYSTACK_TELEMETRY_ENABLED is off;
    `tests/test_haystack.py` runs pipelines, so `tests/conftest.py` turns it off before haystack is imported."""
    pytest.importorskip("haystack")
    from haystack.telemetry import _telemetry

    assert _telemetry.telemetry is None
