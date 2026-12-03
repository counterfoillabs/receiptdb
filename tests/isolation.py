"""Per-run schema names, so two test runs against one database (CI and a laptop, or parallel
suites) never reset each other's tables. Imported by the conftest files before any test module.

Every schema named ``receipt_test...`` gets the run's suffix; RECEIPTDB_TEST_RUN fixes it (default:
random). Enterprise's control-plane schema and tenant schemas are per run too
(``receipt_test_<run>_control``, ``receipt_test_<run>_t_<tenant>``), so a test run never drops
``receipt_control`` or a real tenant (audit F-30). The schemas are dropped when the session ends. `install` also
gates the environment's writes against connection attempts (`gate_environ`, EZ-12).
"""

import os
import threading
import types
import uuid

import psycopg

RUN = os.environ.setdefault("RECEIPTDB_TEST_RUN", uuid.uuid4().hex[:6])
PREFIX = f"receipt_test_{RUN}_"
# Read by receiptdb_ee.control when it's first imported, which is after the conftest files import this.
os.environ["RECEIPTDB_CONTROL_SCHEMA"] = PREFIX + "control"
os.environ["RECEIPTDB_TENANT_SCHEMA_PREFIX"] = PREFIX + "t_"
# Tests scrape /metrics from apps built with an API key to read a counter; the rule that answers them 401 without a
# metrics token (ADR-0033) is tested on its own, with this unset (tests/test_api_key_rotation.py).
os.environ.setdefault("RECEIPTDB_METRICS_PUBLIC", "1")
# Apps built without a key answer only the loopback names (GB-5); the test client names itself `testserver`. The rule
# is tested with this unset (tests/test_loopback_boundary.py, tests/hunt/test_rc1sec_api.py names other hosts).
os.environ.setdefault("RECEIPTDB_ALLOWED_HOSTS", "localhost,127.0.0.1,::1,testserver")


def scoped(schema):
    if (isinstance(schema, str) and schema.startswith("receipt_test") and not schema.endswith(f"_{RUN}")
            and not schema.startswith(PREFIX)):
        return f"{schema}_{RUN}"
    return schema


ENVIRON_WAIT_SECONDS = 60.0
# The gate's one state: attached to the installed os.putenv as `_state`, since this module is imported twice (as
# `tests.isolation` and, from ee/tests/conftest.py, as `isolation`) and the second install adopts the first's.
state = types.SimpleNamespace(gate=threading.Condition(), connecting=0, writing=0)


def gate_environ() -> None:
    """Environment writes wait for the psycopg connection attempts in progress, and attempts wait for writes (EZ-12).
    A connection attempt reads the environment with the GIL released (psycopg's getaddrinfo when the host is a name;
    libpq's `PQconnectPoll` reads PGDATESTYLE and PGGEQO for the startup packet), and glibc's setenv (2.39 on the
    runners, 2.36 in bookworm) moves its array when a new name outgrows it and frees the old one under the reader:
    `monkeypatch.setenv` of new names while another app's threads connected crashed the suite five times (reproduced:
    a SIGSEGV in getenv). os.environ calls `os.putenv` and `os.unsetenv` by their module names, so replacing them gates
    every write, pytest's own PYTEST_CURRENT_TEST among them: an attempt that hangs (the test's own, or a live app's
    background thread's) surfaces as the next write's failure, often in the next test's setup or teardown.
    `psycopg.AsyncConnection.connect` isn't gated: nothing but tests/dsn_guard.py's own tests uses it."""
    global state
    if getattr(os.putenv, "_gated", False):
        state = os.putenv._state
        return
    gate = state.gate
    putenv, unsetenv = os.putenv, os.unsetenv

    def gated_connect(cls, *args, _original=psycopg.Connection.__dict__["connect"].__func__, **kwargs):
        with gate:
            gate.wait_for(lambda: not state.writing)
            state.connecting += 1
        try:
            return _original(cls, *args, **kwargs)
        finally:
            with gate:
                state.connecting -= 1
                gate.notify_all()

    def gated(write):
        def call(*args):
            with gate:
                state.writing += 1
                try:
                    if not gate.wait_for(lambda: not state.connecting, ENVIRON_WAIT_SECONDS):
                        raise AssertionError(
                            f"an environment write waited {ENVIRON_WAIT_SECONDS:g} s for {state.connecting} psycopg "
                            "connection attempt(s) to finish: the test that started one, or a live app's background "
                            "thread, is stuck connecting (tests/isolation.py, EZ-12)")
                    write(*args)
                finally:
                    state.writing -= 1
                    gate.notify_all()
        call._gated, call._state = True, state
        return call

    psycopg.Connection.connect = classmethod(gated_connect)
    psycopg.connect = psycopg.Connection.connect  # bound when psycopg was imported
    os.putenv, os.unsetenv = gated(putenv), gated(unsetenv)


def install() -> None:
    gate_environ()
    # `receipt erase` writes each certificate to RECEIPTDB_CERTIFICATE_DIR by default (FZ-7): never into the checkout
    if "RECEIPTDB_CERTIFICATE_DIR" not in os.environ:
        import tempfile
        os.environ["RECEIPTDB_CERTIFICATE_DIR"] = tempfile.mkdtemp(prefix="receiptdb-test-certificates-")
    import receiptdb.ledger as ledger_mod

    connect = ledger_mod.Ledger.connect.__func__
    if getattr(connect, "_isolated", False):
        return

    def isolated_connect(cls, dsn=None, schema="receipt"):
        return connect(cls, dsn, scoped(schema))

    isolated_connect._isolated = True
    ledger_mod.Ledger.connect = classmethod(isolated_connect)
    try:
        import receiptdb.server as server_mod
    except ImportError:  # no fastapi
        return
    create_app = server_mod.create_app

    def isolated_create_app(*args, **kwargs):
        if "schema" in kwargs:
            kwargs["schema"] = scoped(kwargs["schema"])
        return create_app(*args, **kwargs)

    server_mod.create_app = isolated_create_app

    import receiptdb.webhooks as webhooks_mod
    webhook_init = webhooks_mod.Webhook.__init__

    def isolated_init(self, schema, *a, **k):
        webhook_init(self, scoped(schema), *a, **k)

    webhooks_mod.Webhook.__init__ = isolated_init

    try:  # the removed-tenant check looks the schema up before connecting, so it must see the name connecting uses
        import receiptdb_ee.control as control_mod
    except ImportError:  # Community only
        return
    check = control_mod.check_ledger_schema

    def isolated_check(dsn, schema, deployment=None):
        return check(dsn, scoped(schema), scoped(deployment))

    control_mod.check_ledger_schema = isolated_check


def drop_schemas() -> None:
    try:
        from tests.helpers import DSN  # here, not at the top: this module is imported before the packages are
        conn = psycopg.connect(DSN, autocommit=True)
    except (psycopg.OperationalError, AssertionError):  # AssertionError: dsn_guard refused the default, so none here
        return
    with conn:
        for (name,) in conn.execute("""SELECT nspname FROM pg_namespace WHERE nspname LIKE 'receipt\\_test%%'
                                       AND (nspname LIKE %s OR starts_with(nspname, %s))""",
                                    (f"%\\_{RUN}", PREFIX)).fetchall():
            conn.execute(psycopg.sql.SQL("DROP SCHEMA {} CASCADE").format(psycopg.sql.Identifier(name)))


_UVICORN_LOGGERS = ("uvicorn", "uvicorn.error", "uvicorn.access")


def snapshot_logging():
    """Restore callable: uvicorn's loggers, the root's level and ReceiptDB's root handler as they are now. A test that starts a uvicorn server
    (the explorer's browser tests) leaves its loggers at the level, handlers and propagation `Config.configure_logging`
    gave them, and `tests/test_logs.py` then lost an INFO line when `ee/tests` ran first (M4-22, the open flake)."""
    import logging

    saved = {n: (lg.level, list(lg.handlers), lg.propagate, lg.disabled)
             for n in _UVICORN_LOGGERS for lg in [logging.getLogger(n)]}
    root_level = logging.getLogger().level
    root_handlers = set(logging.getLogger().handlers)
    httpx_saved = (logging.getLogger("httpx").level, list(logging.getLogger("httpx").filters))  # `logs.configure` (BS-9)

    def restore():
        # The handler `logs.configure` installs on the root (every in-process `cli.main()` call does, writing to that
        # test's captured stderr) and the level it sets would reach the next test: its caplog then records httpx's INFO
        # lines and a "Logging error" lands on its stderr. Only handlers added since, and only ours: pytest's own are
        # per phase.
        for h in list(logging.getLogger().handlers):
            if h not in root_handlers and getattr(h, "_receiptdb", False):
                logging.getLogger().removeHandler(h)
        for name, (level, handlers, propagate, disabled) in saved.items():
            lg = logging.getLogger(name)
            lg.setLevel(level)
            lg.handlers[:] = handlers
            lg.propagate, lg.disabled = propagate, disabled
        logging.getLogger().setLevel(root_level)
        logging.getLogger("httpx").setLevel(httpx_saved[0])
        logging.getLogger("httpx").filters[:] = httpx_saved[1]
    return restore


def reset_logging() -> None:
    """Root logger at WARNING, ReceiptDB's handler off: after collection and before each test. Collecting `tests/test_fuzz_api.py` builds an app, and that calls `logs.configure()`: the root logger is at INFO and
    carries ReceiptDB's handler before the first test runs, so a test that reads `caplog` after another suite's modules
    were collected records httpx's INFO lines (`test_approle_logs_in_and_revokes_its_token_...` failed in a full run and
    passed alone; M4-22). Tests that want INFO ask for it with `caplog.at_level`."""
    import logging

    root = logging.getLogger()
    for h in list(root.handlers):
        if getattr(h, "_receiptdb", False):
            root.removeHandler(h)
    root.setLevel(logging.WARNING)
