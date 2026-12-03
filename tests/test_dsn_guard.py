"""No test reaches the registry's default database unless the suite runs there (tests/dsn_guard.py; FK-3's class):
a static check that tests name it only where nothing connects, and the runtime guard itself."""

import importlib.util
import os
import re
import subprocess
import sys
import types
from pathlib import Path

import psycopg
import pytest

from tests import dsn_guard

ROOT = Path(__file__).resolve().parents[1]
# Where the default is named and nothing connects to it: the one definition of the suite's DSN, the guard, a
# redaction case, the kit's .env line, and zap-serve's local-host check (refused before it connects)
ALLOWED = {"tests/helpers.py", "tests/dsn_guard.py", "tests/test_dsn_guard.py", "tests/test_exports.py",
           "tests/test_config.py", "ee/tests/test_zap_serve_ee.py"}
NAMES = re.compile(r"\bDEFAULT_DSN\b|\b54329\b")
# Earlier releases' code, pinned by scripts/release-archives.sh for the upgrade tests (the release job builds them
# before the suite; the preview export commits them): their old tests name the default, and none of it runs here
RELEASES = Path("tests/releases")


def naming_the_default(root):
    return sorted(str(p.relative_to(root)) for d in ("tests", "ee/tests") for p in (root / d).rglob("*")
                  if p.is_file() and "__pycache__" not in p.parts and p.suffix not in {".pyc", ".png", ".gz"}
                  and not (p.suffix == ".tar" and p.relative_to(root).is_relative_to(RELEASES))
                  and NAMES.search(p.read_text(errors="replace")))


def test_tests_name_the_default_database_only_where_nothing_connects():
    found = naming_the_default(ROOT)
    assert set(found) <= ALLOWED, f"use tests.helpers.DSN or DIRECT_DSN: {sorted(set(found) - ALLOWED)}"


def test_the_pinned_release_archives_are_not_read_but_a_test_beside_them_is(tmp_path):
    (tmp_path / "tests/releases").mkdir(parents=True)
    (tmp_path / "tests/releases/0.6.0.tar").write_text("tests/helpers.py: DSN = 'postgresql://localhost:54329/receipt'")
    assert naming_the_default(tmp_path) == []
    (tmp_path / "tests/releases/test_stray.py").write_text("PORT = 54329")  # git-ignored, yet pytest collects it
    (tmp_path / "tests/test_new.py").write_text("DSN = 'host=localhost port=54329'")
    (tmp_path / "tests/releases_notes.py").write_text("PORT = 54329")
    assert naming_the_default(tmp_path) == ["tests/releases/test_stray.py", "tests/releases_notes.py", "tests/test_new.py"]


def test_the_default_endpoint_is_recognised_however_it_is_spelled():
    assert dsn_guard.endpoints({"host": "127.0.0.1", "port": "54329"}) == dsn_guard.DEFAULT
    assert dsn_guard.endpoints({"host": "::1", "port": "54329"}) == dsn_guard.DEFAULT
    assert dsn_guard.dsn_endpoints("host=localhost port=54329 dbname=x") == dsn_guard.DEFAULT
    assert not dsn_guard.endpoints({"host": "localhost", "port": "57091"}) & dsn_guard.DEFAULT


def test_a_connection_to_the_default_is_refused_when_the_suite_runs_elsewhere(monkeypatch):
    """Against a stand-in for the default (port 1, where nothing listens), so a broken guard never reaches 54329."""
    for cls in (psycopg.Connection, psycopg.AsyncConnection):
        assert cls._get_connection_params.__func__._guarded  # psycopg's step is wrapped, sync and async
    # The module whose install() wrapped psycopg: `tests.dsn_guard` or `dsn_guard` (ee/tests/conftest.py's spelling),
    # whichever conftest ran first; its globals are the ones the wrapper reads
    guard = sys.modules[psycopg.Connection._get_connection_params.__func__.__module__]
    monkeypatch.setattr(guard, "DEFAULT", {("localhost", "1")})
    monkeypatch.setattr(guard, "CONFIGURED", {("localhost", "57091")})
    monkeypatch.setattr(guard, "UNSET", False)  # the per-test refusal, whatever this shell set: no stop of the session
    with pytest.raises(guard.DefaultDatabaseRefused, match="registry's default"):
        psycopg.connect("postgresql://u:p@127.0.0.1:1/x", connect_timeout=1)
    with pytest.raises(guard.DefaultDatabaseRefused):
        psycopg.connect("dbname=x", host="::1", port=1, connect_timeout=1)
    with pytest.raises(psycopg.OperationalError):  # another endpoint isn't the guard's business
        psycopg.connect("postgresql://u:p@127.0.0.1:2/x", connect_timeout=1)
    guard.violations.clear()  # recorded, but this test asked for them


def test_the_default_is_allowed_when_the_suite_runs_there(monkeypatch):
    monkeypatch.setattr(dsn_guard, "CONFIGURED", set(dsn_guard.DEFAULT))
    dsn_guard.check({"host": "localhost", "port": "54329"})  # no error: CI's database is the default


def fresh_guard(monkeypatch, **env):
    """A copy of the guard read under this environment (its globals are set at import), not installed: `check` is
    called directly, so nothing connects."""
    for name in ("CLAUDECODE", "RECEIPTDB_REQUIRE_DSN", "RECEIPTDB_DSN", "RECEIPTDB_DIRECT_DSN"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    spec = importlib.util.spec_from_file_location("dsn_guard_probe", ROOT / "tests" / "dsn_guard.py")
    guard = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(guard)
    return guard


DEFAULT_PARAMS = {"host": "localhost", "port": "54329"}
ELSEWHERE = "postgresql://u:p@127.0.0.1:57091/x"


def stopped_after(guard) -> str | None:
    """What the guard's plugin makes of one test's report: the reason the session stops after it, if any."""
    session = types.SimpleNamespace(shouldstop=False)
    hook = guard.Plugin().pytest_runtest_makereport(types.SimpleNamespace(session=session), None)
    next(hook)
    with pytest.raises(StopIteration):
        hook.send("report")
    return session.shouldstop or None


@pytest.mark.parametrize("marker", ["CLAUDECODE", "RECEIPTDB_REQUIRE_DSN"])
def test_an_unset_dsn_in_an_agents_shell_refuses_the_default(monkeypatch, marker):
    """Each of an agent's commands is a fresh shell: an earlier `export RECEIPTDB_DSN` is gone, and the default would
    be the shared developer database. Refused, with the cause and the fix, in the session's header and at the first
    connection, which stops the session: one message, not one per database test."""
    guard = fresh_guard(monkeypatch, **{marker: "1"})
    assert not guard.DEFAULT & guard.CONFIGURED
    assert "RECEIPTDB_DSN is unset in this shell" in guard.Plugin().pytest_report_header(None)
    assert stopped_after(guard) is None  # a run that never connects (the fast tests) goes on
    with pytest.raises(guard.DefaultDatabaseRefused, match="RECEIPTDB_DSN is unset in this shell") as refused:
        guard.check(DEFAULT_PARAMS)
    assert "in the same command as the test run" in str(refused.value)
    assert stopped_after(guard) == guard.UNSET_MESSAGE
    # RECEIPTDB_DIRECT_DSN alone doesn't name the database tests.helpers.DSN falls back to
    guard = fresh_guard(monkeypatch, **{marker: "1", "RECEIPTDB_DIRECT_DSN": ELSEWHERE})
    with pytest.raises(guard.DefaultDatabaseRefused, match="RECEIPTDB_DSN is unset"):
        guard.check(DEFAULT_PARAMS)


@pytest.mark.parametrize("marker", ["CLAUDECODE", "RECEIPTDB_REQUIRE_DSN"])
def test_an_agents_shell_may_name_the_default_explicitly(monkeypatch, marker):
    guard = fresh_guard(monkeypatch, **{marker: "1", "RECEIPTDB_DSN": "postgresql://u:p@localhost:54329/receipt"})
    assert guard.Plugin().pytest_report_header(None) is None
    guard.check(DEFAULT_PARAMS)  # no error: the run chose the default
    guard = fresh_guard(monkeypatch, **{marker: "1", "RECEIPTDB_DSN": ELSEWHERE})
    with pytest.raises(guard.DefaultDatabaseRefused, match="registry's default"):  # the usual refusal, per test
        guard.check(DEFAULT_PARAMS)
    assert stopped_after(guard) is None


def test_an_unset_dsn_without_a_marker_is_the_developers_own_database(monkeypatch):
    guard = fresh_guard(monkeypatch)
    assert guard.DEFAULT <= guard.CONFIGURED
    assert guard.Plugin().pytest_report_header(None) is None
    guard.check(DEFAULT_PARAMS)  # no error: a developer's terminal, nothing set, runs on 54329


@pytest.mark.parametrize("marker", ["CLAUDECODE", "RECEIPTDB_REQUIRE_DSN"])
def test_a_child_process_gets_a_closed_port_where_the_default_isnt_configured(monkeypatch, marker):
    """The wrap is in-process: a child (a server, a CLI) given the default, or nothing, would reach it unguarded."""
    guard = fresh_guard(monkeypatch, **{marker: "1"})
    inherited = guard.child_env(None)
    assert inherited["RECEIPTDB_DSN"] == guard.CLOSED and inherited["RECEIPTDB_DIRECT_DSN"] == ""
    assert inherited["PATH"] == os.environ["PATH"]  # the rest inherited as before
    given = guard.child_env({"PATH": "/bin", "RECEIPTDB_DSN": "postgresql://u:p@localhost:54329/receipt",
                             "RECEIPTDB_DIRECT_DSN": "host=127.0.0.1 port=54329"})
    assert given == {"PATH": "/bin", "RECEIPTDB_DSN": guard.CLOSED, "RECEIPTDB_DIRECT_DSN": ""}
    assert guard.child_env({"RECEIPTDB_DSN": ""})["RECEIPTDB_DSN"] == guard.CLOSED
    elsewhere = {"RECEIPTDB_DSN": ELSEWHERE, "RECEIPTDB_DIRECT_DSN": ELSEWHERE}
    assert guard.child_env(dict(elsewhere)) == elsewhere  # a database the test chose is passed on
    # and as installed: subprocess.Popen passes the guard's environment on (this module's, whichever wrapped it)
    installed = sys.modules[subprocess.Popen.__init__.__module__]
    monkeypatch.setattr(installed, "UNSET", True)
    monkeypatch.setattr(installed, "CONFIGURED", set())
    for env in (None, {"PATH": os.environ["PATH"]}):
        out = subprocess.run([sys.executable, "-c", "import os; print(os.environ['RECEIPTDB_DSN'])"], env=env,
                             capture_output=True, text=True, check=True).stdout.strip()
        assert out == guard.CLOSED, env


def test_children_keep_their_environment_where_the_default_is_configured(monkeypatch):
    guard = fresh_guard(monkeypatch)  # a developer's terminal, nothing set: the default is the suite's
    assert guard.child_env(None) is None
    guard = fresh_guard(monkeypatch, CLAUDECODE="1", RECEIPTDB_DSN="postgresql://u:p@localhost:54329/receipt")
    assert guard.child_env({"RECEIPTDB_DSN": "postgresql://u:p@localhost:54329/receipt"})["RECEIPTDB_DSN"].endswith("54329/receipt")


CONFTEST = f"""
import os
import sys
# as an agent's shell starts the session: the parent's guard gave this process the closed port (its children's
# RECEIPTDB_DSN), which is what the shell itself doesn't have
os.environ.pop("RECEIPTDB_DSN", None)
os.environ.pop("RECEIPTDB_DIRECT_DSN", None)
sys.path.insert(0, {str(ROOT)!r})
from tests import dsn_guard
dsn_guard.DEFAULT = {{("localhost", "1")}}  # a stand-in for the default, where nothing listens
dsn_guard.install()


def pytest_configure(config):
    dsn_guard.register(config)
"""


def run_session(tmp_path, source: str) -> subprocess.CompletedProcess:
    """A session of its own, as an agent's shell starts one (CLAUDECODE=1, no RECEIPTDB_DSN), against the stand-in."""
    (tmp_path / "conftest.py").write_text(CONFTEST)
    (tmp_path / "test_probe.py").write_text(source)
    env = {k: v for k, v in os.environ.items() if not k.startswith(("RECEIPTDB_", "PYTEST_"))} | {"CLAUDECODE": "1"}
    return subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "--rootdir", str(tmp_path),
                           str(tmp_path)], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=120)


PROBE = """
import psycopg
import pytest

def stand_in():
    return psycopg.connect("postgresql://u:p@127.0.0.1:1/x", connect_timeout=1)
"""


def test_a_fixture_time_refusal_interrupts_the_session(tmp_path):
    r = run_session(tmp_path, PROBE + """
@pytest.fixture
def db():
    try:
        return stand_in()
    except psycopg.OperationalError:
        pytest.skip("no database")

def test_one(db): pass
def test_two(db): pass
""")
    out = r.stdout + r.stderr
    assert r.returncode == 2, out  # interrupted
    assert "RECEIPTDB_DSN is unset in this shell" in out and "Interrupted" in out, out
    assert "1 error" in out and "test_two" not in out.split("short test summary")[-1], out


def test_a_collection_time_refusal_stops_the_session(tmp_path):
    r = run_session(tmp_path, PROBE + """
try:
    stand_in()
except Exception:  # swallowed at import, as a module's try/except may: the guard still stops the session
    pass

def test_one(): pass
def test_two(): pass
""")
    out = r.stdout + r.stderr
    assert r.returncode == 2, out
    assert "RECEIPTDB_DSN is unset in this shell" in out and "Interrupted" in out, out
    assert "passed" not in out, out  # stopped before the first test
