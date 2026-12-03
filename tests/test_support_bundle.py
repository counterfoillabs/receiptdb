"""The support bundle (roadmap M5-21, ADR-0034 as decided by decision 90): one archive by `receipt support-bundle` and
`GET /v1/support-bundle`, holding no record content, no subject, no secret and no log message's data. The scenario
list is M5-21's backlog entry; Enterprise's tenants, keys and connectors are `ee/tests/test_support_bundle_ee.py`."""

import ast
import contextlib
import hashlib
import io
import json
import logging
import tarfile
import threading
from pathlib import Path

import psycopg
import pytest

from receiptdb import Ledger, cli, config, logs, support
from tests import isolation

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = isolation.scoped("receipt_test_support")  # the run's name already: the CLI opens it without Ledger.connect

# One unique marker per kind of value the bundle must never carry (decided point 12): one non-ASCII, one with a quote.
TEXT = "mk-text-Zoë-Ångström"
META = 'mk-meta-"quoted"'
URI = "wiki://mk-uri-9f1c"
SUBJECT = "person:mk-subject-41@example.com"
QUESTION = "mk-question-who-broke-it"
ANSWER = "mk-answer-it-was-the-cache"
USER = "mk-user-hazel"
API_KEY = "mk-apikey-77e1"
SUBJECT_SECRET = "mk-subject-secret-0c2f"
DSN_PASSWORD = "mk-dsn-password-3a"
URL_USER, URL_PASSWORD, URL_PATH, URL_QUERY = "mk-url-user", "mk-url-password", "mk-url-slackpath", "mk-url-token"
IMPORT_ERROR, IMPORT_STORE = "mk-import-error-bucket-x", "mk-import-store-host"
LOG_ARG, EXC_MESSAGE, HTTPX_LINE = "mk-log-argument", "mk-exception-message-Ünïcode", "mk-httpx-path"


def unpack(data: bytes) -> dict[str, bytes]:
    """The archive's files by name, each manifest hash checked (decided point 12)."""
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
        files = {m.name.split("/", 1)[1]: tar.extractfile(m).read() for m in tar.getmembers() if m.isfile()}
    manifest = json.loads(files["manifest.json"])
    assert set(manifest["files"]) == set(files) - {"manifest.json"}
    for name, digest in manifest["files"].items():
        assert hashlib.sha256(files[name]).hexdigest() == digest, name
    return files


def strings(value):
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for k, v in value.items():
            yield k
            yield from strings(v)
    elif isinstance(value, list):
        for v in value:
            yield from strings(v)


def assert_no_marker(files: dict[str, bytes], markers: list[str]) -> None:
    """No marker in any file's bytes, nor in any string of its parsed JSON (an escape can hide one from the bytes)."""
    for name, data in files.items():
        texts = [data.decode().lower()]
        if name.endswith(".json"):
            texts += [s.lower() for s in strings(json.loads(data))]
        for marker in markers:
            assert not any(marker.lower() in t for t in texts), f"{marker!r} in {name}"


@pytest.fixture
def real_dsn():
    dsn = config.get("RECEIPTDB_DIRECT_DSN") or config.get("RECEIPTDB_DSN")
    try:
        psycopg.connect(dsn, connect_timeout=3).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    return dsn


@pytest.fixture
def marked(monkeypatch, real_dsn):
    """A ledger holding every marker, and an environment holding the secret ones."""
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", real_dsn)
    monkeypatch.setenv("RECEIPTDB_DSN", f"postgresql://receipt:{DSN_PASSWORD}@db.invalid:5432/receipt")
    monkeypatch.setenv("RECEIPTDB_API_KEY", API_KEY)
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET", SUBJECT_SECRET)
    monkeypatch.setenv("RECEIPTDB_SCAN_HTTP_URL",
                       f"https://{URL_USER}:{URL_PASSWORD}@hooks.slack.example/services/T01/B02/{URL_PATH}?t={URL_QUERY}")
    monkeypatch.setenv("RECEIPTDB_SCHEMA", SCHEMA)
    led = Ledger.connect(real_dsn, SCHEMA)
    led.init_schema(reset=True)
    src = led.put_source(TEXT, URI, {"trust": "verified", "subjects": [SUBJECT]})
    chunk = led.derive("chunk", TEXT, [src], "split@1", meta={"note": META})
    led.record_answer(QUESTION, ANSWER, [chunk], "agent@1", asked_by=USER)
    led.record_import_run("mk-prefix/", {"outcome": "failed", "error": IMPORT_ERROR, "store": IMPORT_STORE,
                                         "counts": {"added": 1}})
    keyed = led.hasher.keyed(SUBJECT)
    logs.configure()
    try:
        raise ValueError(EXC_MESSAGE)
    except ValueError:
        logging.getLogger("receiptdb.test_support").exception("failed on %s", LOG_ARG)
    logging.getLogger("httpx").warning("HTTP Request: GET https://example.test/%s", HTTPX_LINE)
    yield led, [TEXT, META, URI, SUBJECT, SUBJECT.split(":", 1)[1], keyed, QUESTION, ANSWER, USER, API_KEY,
                SUBJECT_SECRET, DSN_PASSWORD, URL_USER, URL_PASSWORD, URL_PATH, URL_QUERY, IMPORT_ERROR, IMPORT_STORE,
                LOG_ARG, EXC_MESSAGE, HTTPX_LINE]
    led.close()


def test_no_marker_reaches_the_bundle_either_way(marked, capsys, tmp_path, real_dsn):
    led, markers = marked
    out = tmp_path / "b.tar.gz"
    cli.main(["--schema", SCHEMA, "support-bundle", "--out", str(out), "--json"])
    manifest = json.loads(capsys.readouterr().out)
    files = unpack(out.read_bytes())
    assert manifest["made_by"] == "cli" and json.loads(files["manifest.json"]) == manifest
    assert_no_marker(files, markers)
    # What it does hold: the import's prefix and outcome, the ring's template and exception type, the URL's host
    ledgers = json.loads(files["ledgers.json"])
    imports = ledgers["ledgers"][0]["queues"]["imports"]
    assert imports["mk-prefix/"]["outcome"] == "failed" and "error" not in imports["mk-prefix/"]
    assert imports["mk-prefix/"]["counts"] == {"added": 1}
    ring = json.loads(files["errors.json"])["entries"]
    mine = [e for e in ring if e["logger"] == "receiptdb.test_support"][-1]
    assert mine["template"] == "failed on %s" and mine["args"] == ["<str>"]
    assert mine["exception"]["type"] == "ValueError" and mine["exception"]["frames"][-1]["module"] == __name__
    assert [e for e in ring if e["logger"] == "httpx"][-1].keys() == {"at", "level", "logger"}
    scan = json.loads(files["settings.json"])["settings"]["RECEIPTDB_SCAN_HTTP_URL"]
    assert scan["host"] == "hooks.slack.example" and scan["path_segments"] == 4 and scan["query"] is True

    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    with TestClient(create_app(dsn=real_dsn, schema=SCHEMA)) as client:
        r = client.get("/v1/support-bundle", headers={"Authorization": f"Bearer {API_KEY}"})
    assert r.status_code == 200 and r.headers["content-type"] == "application/gzip"
    assert r.headers["content-disposition"].startswith('attachment; filename="receiptdb-support-')
    files = unpack(r.content)
    assert json.loads(files["manifest.json"])["made_by"] == "server"
    assert_no_marker(files, markers)


def test_the_route_needs_the_deployments_credential(real_dsn, monkeypatch, caplog):
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    monkeypatch.delenv("RECEIPTDB_API_KEY", raising=False)
    Ledger.connect(real_dsn, SCHEMA).init_schema(reset=True)
    with TestClient(create_app(dsn=real_dsn, schema=SCHEMA, api_key="")) as client:
        r = client.get("/v1/support-bundle")
    assert r.status_code == 403 and "receipt support-bundle" in r.json()["detail"]
    with TestClient(create_app(dsn=real_dsn, schema=SCHEMA, api_key="k")) as client:
        assert client.get("/v1/support-bundle").status_code == 401
        with caplog.at_level(logging.INFO, logger="receiptdb.server"):
            r = client.get("/v1/support-bundle", headers={"Authorization": "Bearer k", "X-Request-ID": "rid-bundle-1"})
    assert r.status_code == 200
    line = [rec for rec in caplog.records if rec.getMessage().startswith("support bundle taken by api-key")]
    assert len(line) == 1 and line[0].request_id == "rid-bundle-1" and str(len(r.content)) in line[0].getMessage()


def test_one_bundle_at_a_time(real_dsn, monkeypatch):
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    Ledger.connect(real_dsn, SCHEMA).init_schema(reset=True)
    started, release = threading.Event(), threading.Event()
    made = support.bundle

    def slow(source, **kw):
        started.set()
        release.wait(10)
        return made(source, **kw)
    monkeypatch.setattr(support, "bundle", slow)
    with TestClient(create_app(dsn=real_dsn, schema=SCHEMA, api_key="k")) as client:
        first = {}
        t = threading.Thread(target=lambda: first.setdefault("r", client.get(
            "/v1/support-bundle", headers={"Authorization": "Bearer k"})))
        t.start()
        assert started.wait(10)
        second = client.get("/v1/support-bundle", headers={"Authorization": "Bearer k"})
        release.set()
        t.join(20)
    assert second.status_code == 429 and second.headers["retry-after"] == "5"
    assert first["r"].status_code == 200


def test_not_an_mcp_tool():
    tree = ast.parse((ROOT / "receiptdb" / "mcp_server.py").read_text())
    tools = [f.name for f in ast.walk(tree) if isinstance(f, ast.FunctionDef)
             and any("tool" in ast.unparse(d) for d in f.decorator_list)]
    assert tools and not [t for t in tools if "support" in t or "bundle" in t]


# -- the ring (decided point 5, FM-1, FM-8)

def ring_with(*calls, size=200) -> list[dict]:
    ring = logs.Ring(size)
    loggers = {}
    for name, call in calls:
        lg = loggers.setdefault(name, logging.getLogger(name))
        lg.addHandler(ring)
        call(lg)
    for lg in loggers.values():
        lg.removeHandler(ring)
    return ring.snapshot()["entries"]


def test_the_ring_keeps_templates_only():
    entries = ring_with(
        ("receiptdb.t", lambda lg: lg.info("an info line %s", "mk")),            # below WARNING: not kept
        ("receiptdb.t", lambda lg: lg.warning("w %s %d %.1f %s %s", "mk-str", 3, 1.5, True, None)),
        ("receiptdb_ee.t", lambda lg: lg.error("x" * 600)))
    assert len(entries) == 2
    assert entries[0]["template"] == "w %s %d %.1f %s %s" and entries[0]["args"] == ["<str>", 3, 1.5, True, None]
    assert entries[1]["template"] == "x" * 500 and entries[1]["logger"] == "receiptdb_ee.t"


def test_the_ring_drops_foreign_messages():
    import httpx  # noqa: F401 - its logger, with our QueryCutFilter, rewrites the template into the formatted line
    logs.configure()
    entries = ring_with(("httpx", lambda lg: lg.warning("GET %s", "https://h.example/mk-path?mk=1")),
                        ("psycopg.pool", lambda lg: lg.warning("mk-psycopg %s", "x")),
                        ("uvicorn.error", lambda lg: lg.error("mk-uvicorn")))
    assert [e.keys() for e in entries] == [{"at", "level", "logger"}] * 3
    assert "mk" not in json.dumps(entries)


def test_the_ring_record_shapes():
    def chained(lg):
        try:
            try:
                raise KeyError("mk-inner")
            except KeyError as e:
                raise RuntimeError("mk-outer") from e
        except RuntimeError:
            lg.exception("chained")
    entries = ring_with(
        ("receiptdb.t", lambda lg: lg.warning("%(a)s and %(b)s", {"a": "mk-a", "b": "mk-b"})),
        ("receiptdb.t", lambda lg: lg.warning("extra", extra={"mk_field": "mk-extra"})),
        ("receiptdb.t", lambda lg: lg.warning(ValueError("mk-as-msg"))),  # a message that isn't a string
        ("receiptdb.t", chained))
    assert entries[0]["args"] == ["<dict>"]
    assert "mk_field" not in entries[1] and "mk-extra" not in json.dumps(entries[1])
    assert entries[2]["template"] == "<ValueError>"
    exc = entries[3]["exception"]
    assert exc["type"] == "RuntimeError" and exc["causes"] == ["KeyError"]
    assert all("/" not in f["module"] and not f["module"].endswith(".py") for f in exc["frames"])
    assert "mk-" not in json.dumps(entries)


def test_the_ring_is_bounded():
    ring = logs.Ring(3)
    lg = logging.getLogger("receiptdb.bounded")
    lg.addHandler(ring)
    try:
        for i in range(5):
            lg.warning("n %d", i)
    finally:
        lg.removeHandler(ring)
    snap = ring.snapshot()
    assert [e["args"] for e in snap["entries"]] == [[2], [3], [4]] and snap["dropped"] == 2
    entries = ring_with(("receiptdb.deep", _deep))
    frames = entries[0]["exception"]["frames"]
    assert len(frames) == logs.FRAMES and frames[-1]["function"] == "_recurse"  # the innermost kept


def _recurse(n):
    if n == 0:
        raise ValueError("deep")
    _recurse(n - 1)


def _deep(lg):
    try:
        _recurse(40)
    except ValueError:
        lg.exception("deep")


def test_the_ring_reads_the_request_and_route(real_dsn, monkeypatch):
    from fastapi.testclient import TestClient

    from receiptdb import server
    from receiptdb.server import create_app
    Ledger.connect(real_dsn, SCHEMA).init_schema(reset=True)
    ring = logs.Ring()
    logging.getLogger("receiptdb.server").addHandler(ring)
    try:
        with TestClient(create_app(dsn=real_dsn, schema=SCHEMA, api_key="k")) as client:
            monkeypatch.setattr(server.Ledger, "stats", lambda self: (_ for _ in ()).throw(RuntimeError("mk-boom")))
            with contextlib.suppress(RuntimeError):
                client.get("/v1/status", headers={"Authorization": "Bearer k", "X-Request-ID": "rid-ring-1"})
    finally:
        logging.getLogger("receiptdb.server").removeHandler(ring)
    hit = [e for e in ring.snapshot()["entries"] if e.get("request_id") == "rid-ring-1"]
    assert hit and hit[0]["route"] == "/v1/status" and hit[0]["exception"]["type"] == "RuntimeError"


# -- every log template a constant (decided point 5 (b))

LOG_METHODS = {"debug", "info", "warning", "warn", "error", "exception", "critical"}


def _logger_name(name: str) -> bool:
    name = name.lower()
    return name in ("log", "logger", "logging") or name.endswith(("_log", "_logger"))


def _is_logger(node) -> bool:
    """A logging call's receiver (FN-2): a name (`log`, `LOG`, `audit_log`), an attribute whose last segment is one
    (`self.log`), or a `getLogger(...)` call. `math.log(x)` stays out: `math` is none of these."""
    if isinstance(node, ast.Name):
        return _logger_name(node.id)
    if isinstance(node, ast.Attribute):
        return _logger_name(node.attr)
    if isinstance(node, ast.Call):
        func = node.func
        return (isinstance(func, ast.Attribute) and func.attr == "getLogger") or (
            isinstance(func, ast.Name) and func.id == "getLogger")
    return False


def _log_methods(func) -> bool:
    if isinstance(func, ast.Attribute):
        return (func.attr in LOG_METHODS or func.attr == "log") and _is_logger(func.value)
    if isinstance(func, ast.IfExp):  # (log.error if lapsed else log.warning)(...)
        return _log_methods(func.body) and _log_methods(func.orelse)
    return False


def _log_calls(tree):
    """Each logging call in a module, with whether its template is a string constant."""
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and _log_methods(node.func)):
            continue
        is_log = isinstance(node.func, ast.Attribute) and node.func.attr == "log"
        args = node.args[1:] if is_log else node.args
        template = args[0] if args else next((k.value for k in node.keywords if k.arg == "msg"), None)
        yield node, isinstance(template, ast.Constant) and isinstance(template.value, str)


def test_the_walk_sees_every_receiver_shape():
    """The walker itself (FN-2): each receiver shape with a variable template is found, `math.log` and a catalogue
    aren't taken for a logger."""
    source = """
log.warning(text)
LOG.error(text)
audit_log.info(text)
self.log.warning(text)
self.logger.exception(text)
logging.getLogger("receiptdb.x").warning(text)
getLogger(__name__).critical(text)
log.log(logging.WARNING, text)
(log.error if lapsed else log.warning)(text)
math.log(x)
self.catalog.warning(x)
log.warning("%s", text)
"""
    found = [(node.lineno, constant) for node, constant in _log_calls(ast.parse(source))]
    assert sorted(found) == [(n, False) for n in range(2, 11)] + [(13, True)], found


# A logging helper that forwards its caller's template (and the caller's arguments) to the logger: its own call
# isn't a constant, so every call *to* it is held to the rule instead, on the argument it forwards as the template.
LOG_WRAPPERS = {("receiptdb/pooling.py", "log_failure"): 2}  # (file, function): the template's position in a call to it


def test_every_log_template_is_a_constant():
    calls, get_logger, bad, wrapped = 0, [], [], 0
    for package in (ROOT / "receiptdb", ROOT / "ee" / "receiptdb_ee"):
        for path in package.rglob("*.py"):
            tree = ast.parse(path.read_text(), str(path))
            rel = str(path.relative_to(ROOT))
            inside = {n.lineno for f in ast.walk(tree) if isinstance(f, ast.FunctionDef) and (rel, f.name) in LOG_WRAPPERS
                      for n in ast.walk(f) if hasattr(n, "lineno")}
            for node, constant in _log_calls(tree):
                calls += 1
                where = f"{rel}:{node.lineno}"
                if isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Call):
                    get_logger.append(where)
                if not constant and node.lineno not in inside:
                    bad.append(where)
            for node in ast.walk(tree):  # the calls to a wrapper: its template argument must be a string constant
                name = getattr(node.func, "id", None) or getattr(node.func, "attr", None) if isinstance(node, ast.Call) else None
                at = next((i for (_, fn), i in LOG_WRAPPERS.items() if fn == name), None)
                if at is not None:
                    wrapped += 1
                    t = node.args[at] if len(node.args) > at else None
                    if not (isinstance(t, ast.Constant) and isinstance(t.value, str)):
                        bad.append(f"{rel}:{node.lineno} ({name}'s template)")
    assert wrapped >= 10, wrapped  # the walk finds the background loops' calls to log_failure
    assert calls > (200 if (ROOT / "ee").exists() else 80), calls  # (the export has no ee/: 111 calls)  # the walk finds the calls (149 at warning and above alone, 2026-10-28)
    assert len(get_logger) >= (2 if (ROOT / "ee").exists() else 1), get_logger  # labels.py and audit_chain.py's getLogger(...) chains (FN-2)
    assert not bad, f"a logging call whose template isn't a string constant (pass the value as an argument): {bad}"


def test_dump_never_writes_an_objects_text():
    """`_dump` writes a date and a path as their text and anything else JSON has no form for as its type (FN-4)."""
    class Report:
        def __str__(self):
            return "mk-dump-str"
    from datetime import date, datetime, timezone
    out = json.loads(support._dump({"r": Report(), "e": RuntimeError("mk-dump-exc"), "d": date(2026, 10, 28),
                                    "t": datetime(2026, 10, 28, tzinfo=timezone.utc), "p": Path("/var/x")}))
    assert out == {"r": "<Report>", "e": "<RuntimeError>", "d": "2026-10-28", "t": "2026-10-28 00:00:00+00:00",
                   "p": "/var/x"}


def test_a_fired_cancel_never_reaches_the_next_borrower(real_dsn, monkeypatch):
    """A cancel the timer has started is done before the connection goes back (FN-5): with the cancel slowed past the
    check's end, the connection's next statement, another borrower's, still runs; and the cancel waits at most the
    ledger's bound for the server (FN-9)."""
    from psycopg.rows import dict_row

    from receiptdb import pooling
    monkeypatch.setattr(support, "LEDGER_SECONDS", 0.05)
    conn = pooling.connect(real_dsn, row_factory=dict_row, autocommit=True)
    real_cancel, fired, asked = conn.cancel_safe, threading.Event(), {}

    def slow_cancel(**k):
        asked.update(k)
        fired.set()
        threading.Event().wait(0.5)
        real_cancel()
    conn.cancel_safe = slow_cancel

    @contextlib.contextmanager
    def connection():
        yield conn
    try:
        with support._bounded(support.Source("cli", "public", connection, transactional=True), "public") as c:
            assert fired.wait(2)
            c.execute("SELECT 1")
        conn.execute("SELECT pg_sleep(1)")  # the next borrower's statement: a late cancel would land here
        assert asked == {"timeout": support.LEDGER_SECONDS}  # the cancel's own wait bounded, not psycopg's 30 s (FN-9)
    finally:
        conn.close()


# -- the settings, the queues and the database (decided points 6 to 8, 11, 13, 14)

def test_unknown_variables_by_name_only():
    env = {"RECEIPTDB_SEHCMA": "mk-typo-value", "RECEIPTDB_API_KEY_FILE": "/x", "RECEIPTDB_TEST_THING": "1",
           "AWS_REGION_FILE": "/y", "RECEIPTDB_WEBHOOK_URL": "https://h.example/x"}
    out = support._settings(env)
    assert out["unknown_variables"] == ["RECEIPTDB_SEHCMA"] and "mk-typo-value" not in json.dumps(out)
    assert set(out["settings"]) == set(config.SETTINGS)


def full_ledger(real_dsn) -> Ledger:
    """A Community ledger with every feature its status reports on: a webhook cursor and a dead letter, the sinks, the
    detector's proposals, an import, a pending re-derivation and key destruction, an embedding."""
    from receiptdb import HashEmbedder
    led = Ledger.connect(real_dsn, SCHEMA)
    led.init_schema(reset=True)
    src = led.put_source("text", "wiki://full", {"trust": "verified"})
    led.embed(src, HashEmbedder())
    led.record_import_run("p/", {"outcome": "ok", "counts": {"added": 1}, "model": "m", "seconds": 1.0})
    for key in ("webhook_cursor", "siem:splunk", "spans:langfuse", "lineage:openlineage"):
        led.conn.execute("INSERT INTO settings (key, value) VALUES (%s, '0') ON CONFLICT (key) DO NOTHING", (key,))
    return led


def test_every_status_field_is_classed(real_dsn):
    """Every key `operational_stats()` and `ann_index_state()` return is classed as taken or left out; a new one fails
    here, named (decided point 11). Enterprise's connectors and watcher in `ee/tests/test_support_bundle_ee.py`."""
    led = full_ledger(real_dsn)
    try:
        stats = led.operational_stats()
        assert stats["siem"] and stats["answer_spans"] and stats["openlineage"] and stats["imports"]
        support.project(support.QUEUES, stats, strict=True)
        support.project(support.SEARCH_INDEX, led.ann_index_state(count=True), strict=True)
    finally:
        led.close()
    with pytest.raises(support.Unclassed, match="imports.*.mk_new"):
        support.project(support.QUEUES, {"imports": {"p/": {"mk_new": 1}}}, strict=True)
    left: list = []
    got = support.project(support.QUEUES, {"connectors": {"c1": {"last": {"text": "mk"}, "outcome": "ok", "new": 1}}},
                          unclassed=left)
    assert got == {"connectors": {"c1": {"outcome": "ok"}}} and left == ["connectors.*.new"]


def test_ledgers_json_per_component(real_dsn, monkeypatch, tmp_path, capsys):
    from receiptdb import __version__, migrate
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", real_dsn)
    full_ledger(real_dsn).close()
    cli.main(["--schema", SCHEMA, "support-bundle", "--out", str(tmp_path / "b.tgz")])
    files = unpack((tmp_path / "b.tgz").read_bytes())
    entry = json.loads(files["ledgers.json"])["ledgers"][0]
    core = entry["readiness"]["components"]["core"]
    assert entry["name"] == "default" and entry["schema"] == SCHEMA and entry["state"] == "checked"
    assert core["version"] == core["expected"] == migrate.latest_version() and core["current"] is True
    assert core["applied_by"] == __version__ and core["applied_at"]
    assert entry["readiness"]["ok"] is True and entry["search_index"]["state"] in ("missing", "ready")
    assert entry["queues"]["siem"]["splunk"]["pending"] >= 0
    manifest = json.loads(files["manifest.json"])
    assert (manifest["ledgers_checked"], manifest["ledgers_unchecked"], manifest["ledgers_counted"]) == (1, 0, 0)


def test_ledgers_json_reports_a_rebuild_under_way(real_dsn, monkeypatch, tmp_path):
    """A build holding the lock beside a ready index (a rebuild, or the clearing of a leftover) is in the bundle's
    search index as `building`, with `state` `ready`; released, the next bundle says it ended."""
    from receiptdb import HashEmbedder
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", real_dsn)
    model = HashEmbedder().model
    led = full_ledger(real_dsn)
    other = Ledger.connect(real_dsn, SCHEMA)
    try:
        led.create_ann_index(model)
        assert other.conn.execute("SELECT pg_try_advisory_lock(hashtext('receiptdb:ann'), "
                                  "hashtext(current_schema() || ':' || %s)) AS ok", (model,)).fetchone()["ok"]

        def search_index(name: str) -> dict:
            cli.main(["--schema", SCHEMA, "support-bundle", "--out", str(tmp_path / name)])
            return json.loads(unpack((tmp_path / name).read_bytes())["ledgers.json"])["ledgers"][0]["search_index"]

        index = search_index("held.tgz")
        assert (index["state"], index["building"], index["leftover"]) == ("ready", True, False), index
        assert other.conn.execute("SELECT pg_advisory_unlock(hashtext('receiptdb:ann'), "
                                  "hashtext(current_schema() || ':' || %s)) AS ok", (model,)).fetchone()["ok"]
        index = search_index("released.tgz")
        assert (index["state"], index["building"]) == ("ready", False), index
    finally:
        other.close()
        led.close()


def test_database_settings_are_the_servers(real_dsn):
    """`database.json` reads pg_settings: in transaction mode the server's own statement timeout, not ReceiptDB's 30 s
    for the transaction (decided point 13); never the connection string."""
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    Ledger.connect(real_dsn, SCHEMA).init_schema(reset=True)
    with TestClient(create_app(dsn=real_dsn, schema=SCHEMA, api_key="k")) as client:
        files = unpack(client.get("/v1/support-bundle", headers={"Authorization": "Bearer k"}).content)
    db = json.loads(files["database.json"])
    assert db["pooler"] == config.get("RECEIPTDB_POOLER") and db["pgvector"] and db["extensions"]["vector"]
    timeout = db["settings"]["statement_timeout"]
    assert set(timeout) == {"setting", "unit", "reset_val", "source"} and timeout["reset_val"] != "30000"
    if config.get("RECEIPTDB_POOLER") == "transaction":  # nothing set for the session a pooler shares
        assert timeout["setting"] == timeout["reset_val"]
    assert "postgresql://" not in files["database.json"].decode()


def test_versions_json():
    v = support._versions(None)
    assert v["psycopg"]["implementation"] in ("python", "c", "binary") and v["psycopg"]["libpq"].count(".") == 1
    assert "psycopg-pool" in v["packages"] and "enterprise" not in v
    lic = {"features": ["rbac"], "status": "active", "expires": "2027-01-01", "days_left": 60}
    assert support._versions({"licence": lic})["enterprise"] == lic


def test_support_bundle_cli(real_dsn, monkeypatch, capsysbinary, tmp_path):
    """The default name is the archive's own, in the current directory; `--out -` writes the archive to stdout and the
    manifest (`--json`) to stderr."""
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", real_dsn)
    Ledger.connect(real_dsn, SCHEMA).init_schema(reset=True)
    monkeypatch.chdir(tmp_path)
    cli.main(["--schema", SCHEMA, "support-bundle"])
    made = list(tmp_path.glob("receiptdb-support-*.tar.gz"))
    assert len(made) == 1 and b"read each file before sending it" in capsysbinary.readouterr().err
    cli.main(["--schema", SCHEMA, "support-bundle", "--out", "-", "--json"])
    out, err = capsysbinary.readouterr()
    files = unpack(out)
    assert json.loads(err)["files"] == json.loads(files["manifest.json"])["files"]


def test_the_readme_is_the_docs_words():
    """`README.txt` holds docs/ops/monitoring.md's "The support bundle" from "What each file holds" on, word for word,
    so the reader of a forwarded archive needn't find the docs (ADR-0034 point 1)."""
    doc = (ROOT / "docs" / "ops" / "monitoring.md").read_text()
    section = doc[doc.index("## The support bundle"):]
    section = section[:section.find("\n## ", 3) % (len(section) + 1)]  # to the next section, or the page's end
    body = support.README[support.README.index("What each file holds:"):]
    assert " ".join(body.split()) in " ".join(section.split())
