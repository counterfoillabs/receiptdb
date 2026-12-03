"""The suite never connects to the registry's default database unless it was configured to run there.

`RECEIPTDB_DSN`'s registered default (localhost:54329) is the developer's own database. A test that falls back to it
while the suite runs against another one (an agent's container, a second checkout) writes migrations and schemas into
a database nobody asked it to touch, and usually fails for an unrelated reason (FK-3's sweep; a pooler test reached it
through a hardcoded `DEFAULT_DSN`). Installed by both conftest files before any test module: every psycopg connection
attempt is checked, a connection to the default endpoint is refused when neither `RECEIPTDB_DSN` nor
`RECEIPTDB_DIRECT_DSN`, as the session started with them, names it, and the test that tried fails, whatever code in
between caught the error.

An unset `RECEIPTDB_DSN` means the developer runs the suite on their own database, the default, except in a shell that
asks for it to be named: an AI agent's (`CLAUDECODE`, set by Claude Code) or any with `RECEIPTDB_REQUIRE_DSN` set (a
CI or a user opting in). Each of an agent's commands starts a fresh shell, so an `export` in one is gone in the next
and the suite would fall back to the shared database. There only an explicitly set variable configures the session,
a connection to the default is refused, and the first refusal stops the session: one message (also in the session's
header), not one per database test. A run that never connects (CI's fast tests, preflight's) runs as before. The wrap
is in-process, so a child process (a server, a CLI, an exported suite) gets a closed port instead: `install` gives
every child whose environment names no database, or names the default, `CLOSED`. Setting `RECEIPTDB_DSN` to the
default explicitly still runs there, children too.
"""

import os
import subprocess

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict

from receiptdb.ledger import DEFAULT_DSN

LOCAL = {"localhost", "127.0.0.1", "::1"}
NAME = "receiptdb-dsn-guard"
violations: list[str] = []
stops: list[str] = []  # refusals that end the session (an unset RECEIPTDB_DSN where it must be named), never cleared


class DefaultDatabaseRefused(AssertionError):
    """Not a psycopg error: a test's `except psycopg.OperationalError: pytest.skip(...)` must not swallow it."""


def endpoints(params: dict) -> set[tuple[str, str]]:
    """The (host, port) pairs a libpq connection with these parameters tries, local names folded to one."""
    hosts = (params.get("hostaddr") or params.get("host") or os.environ.get("PGHOST") or "localhost").split(",")
    ports = str(params.get("port") or os.environ.get("PGPORT") or "5432").split(",")
    if len(ports) == 1:
        ports = ports * len(hosts)
    return {("localhost" if h.strip() in LOCAL else h.strip(), p.strip() or "5432") for h, p in zip(hosts, ports)}


def dsn_endpoints(dsn: str | None) -> set[tuple[str, str]]:
    return endpoints(conninfo_to_dict(dsn)) if dsn else set()


DEFAULT = dsn_endpoints(DEFAULT_DSN)
# What the session was configured with, read once: a test that sets RECEIPTDB_DIRECT_DSN to the default mid-run is
# exactly what this catches. In an agent's shell, or under RECEIPTDB_REQUIRE_DSN, an unset RECEIPTDB_DSN configures
# nothing: the export it relied on was in another command's shell
REQUIRED = bool(os.environ.get("CLAUDECODE") or os.environ.get("RECEIPTDB_REQUIRE_DSN"))
UNSET = REQUIRED and not os.environ.get("RECEIPTDB_DSN")
CONFIGURED = (dsn_endpoints(os.environ.get("RECEIPTDB_DSN") or (None if REQUIRED else DEFAULT_DSN))
              | dsn_endpoints(os.environ.get("RECEIPTDB_DIRECT_DSN")))
UNSET_MESSAGE = ("RECEIPTDB_DSN is unset in this shell (an agent's or RECEIPTDB_REQUIRE_DSN's): set it, with "
                 "RECEIPTDB_DIRECT_DSN, in the same command as the test run (tests/dsn_guard.py)")


CLOSED = "postgresql://nobody:nobody@127.0.0.1:1/nowhere"  # what a child is given where the default isn't configured


def names_default(dsn: str | None) -> bool:
    try:
        return bool(dsn_endpoints(dsn) & DEFAULT)
    except psycopg.Error:  # not a conninfo: not the guard's business
        return False


def child_env(env) -> dict | None:
    """A child's environment (None: inherited) as the guard passes it on: one whose RECEIPTDB_DSN is unset, empty or
    the unconfigured default would fall back to it in a process the wrap can't reach, so it gets `CLOSED`."""
    if not UNSET or DEFAULT & CONFIGURED:
        return env
    env = dict(os.environ if env is None else env)
    if not env.get("RECEIPTDB_DSN") or names_default(env["RECEIPTDB_DSN"]):
        env["RECEIPTDB_DSN"] = CLOSED
    if names_default(env.get("RECEIPTDB_DIRECT_DSN")):
        env["RECEIPTDB_DIRECT_DSN"] = ""  # helpers.DIRECT_DSN then falls back to the DSN, now closed
    env.setdefault("RECEIPTDB_DIRECT_DSN", "")
    return env


def check(params: dict) -> None:
    hit = endpoints(params) & DEFAULT
    if hit and not DEFAULT & CONFIGURED:
        host, port = sorted(hit)[0]
        message = UNSET_MESSAGE if UNSET else (
            f"a connection to {host}:{port}, the registry's default database, while the suite runs against "
            "RECEIPTDB_DSN/RECEIPTDB_DIRECT_DSN elsewhere: use tests.helpers.DSN or DIRECT_DSN (tests/dsn_guard.py)")
        violations.append(message)
        if UNSET:
            stops.append(message)
        raise DefaultDatabaseRefused(message)


def install() -> None:
    """Wrap psycopg's connection parameters step (sync and async; `psycopg.connect` and the pools both pass it).
    Imported as `tests.dsn_guard` and as `dsn_guard` (ee/tests/conftest.py): the second install shares the first's
    lists instead of wrapping again."""
    global violations, stops
    for cls in (psycopg.Connection, psycopg.AsyncConnection):
        original = cls.__dict__["_get_connection_params"].__func__
        if getattr(original, "_guarded", False):
            violations, stops = original._violations, original._stops
            continue
        if cls is psycopg.Connection:
            def guarded(cls, conninfo, _original=original, **kwargs):
                params = _original(cls, conninfo, **kwargs)
                check(params)
                return params
        else:
            async def guarded(cls, conninfo, _original=original, **kwargs):
                params = await _original(cls, conninfo, **kwargs)
                check(params)
                return params
        guarded._guarded, guarded._violations, guarded._stops = True, violations, stops
        cls._get_connection_params = classmethod(guarded)
    original_init = subprocess.Popen.__init__
    if not getattr(original_init, "_guarded", False):
        def popen_init(self, *args, _original=original_init, **kwargs):
            # env by keyword (positional env, the 11th argument, isn't used anywhere in the suite)
            kwargs["env"] = child_env(kwargs.get("env"))
            _original(self, *args, **kwargs)
        popen_init._guarded = True
        subprocess.Popen.__init__ = popen_init


class Plugin:
    def pytest_report_header(self, config):
        return f"receiptdb-dsn-guard: {UNSET_MESSAGE}" if UNSET and not DEFAULT & CONFIGURED else None

    @pytest.hookimpl(tryfirst=True)
    def pytest_runtestloop(self, session):
        if stops:  # refused while collecting (a module that connects at import): no test runs
            raise session.Interrupted(stops[0])

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_makereport(self, item, call):
        report = yield
        if stops:  # every later database test would fail the same way: stop after this one
            item.session.shouldstop = stops[0]
        return report

    @pytest.hookimpl(tryfirst=True)
    def pytest_runtest_setup(self, item):
        violations.clear()

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_call(self, item):
        result = yield
        if violations:  # the error may have been caught on the way (a server's /ready answering 503)
            found = list(violations)
            violations.clear()
            pytest.fail(found[0], pytrace=False)
        return result


def register(config) -> None:
    """Called from both conftests' `pytest_configure`: one plugin, by name."""
    if not config.pluginmanager.has_plugin(NAME):
        config.pluginmanager.register(Plugin(), name=NAME)
