"""`receipt serve`'s start line (version and edition), and the wordmark above it for a person at a terminal."""

import io
import json
import logging

from receiptdb import __version__
from receiptdb import logs
from receiptdb.cli import WORDMARK, _start_banner


class App:
    def __init__(self, license_status=None):
        self.state = type("state", (), {})()
        self.state.license_status = license_status  # on the instance: called as given, as the server's hook is


class Terminal(io.StringIO):
    def isatty(self):
        return True


def started(monkeypatch, app, fmt="text", stream=None, **env):
    monkeypatch.setenv("RECEIPTDB_LOG_FORMAT", fmt)
    monkeypatch.setenv("COLUMNS", "100")  # the terminal's width, whatever runs the tests
    monkeypatch.setenv("RECEIPTDB_POOLER", "session")  # not the suite's mode: a test that wants a pooler says so
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    out = io.StringIO()
    handler = logs.configure(level="info", fmt=fmt, stream=out)
    try:
        _start_banner(app, "0.0.0.0", 8000, 2, stream=stream or Terminal())
    finally:
        logging.getLogger().removeHandler(handler)
    return out.getvalue()


def test_the_start_line_names_the_version_and_the_community_edition(monkeypatch):
    line = started(monkeypatch, App())
    assert f"ReceiptDB {__version__}, Community edition, starting on 0.0.0.0:8000 with 2 workers\n" in line
    assert "event=" not in line  # a text line says the fields already


def test_an_enterprise_licence_names_its_licensee_and_expiry(monkeypatch):
    app = App(lambda: {"licensee": "Acme Ltd", "expires": "2027-12-31", "status": "active"})
    line = started(monkeypatch, app, RECEIPTDB_POOLER="transaction")
    assert ("Enterprise edition, licensed to Acme Ltd until 2027-12-31, starting on 0.0.0.0:8000 with 2 workers, "
            "behind a transaction-mode pooler") in line


def test_an_expired_licence_says_so(monkeypatch):
    grace = App(lambda: {"licensee": "Acme Ltd", "expires": "2026-11-01", "status": "grace", "grace_until": "2026-12-01"})
    lapsed = App(lambda: {"licensee": "Acme Ltd", "expires": "2026-09-01", "status": "lapsed"})
    assert ("licensed to Acme Ltd expired on 2026-11-01, in its grace period until 2026-12-01"
            in started(monkeypatch, grace))
    assert "licensed to Acme Ltd expired on 2026-09-01, past its grace period" in started(monkeypatch, lapsed)


def test_one_worker_an_ipv6_address_and_a_failing_hook(monkeypatch):
    def broken():
        raise RuntimeError("no")
    monkeypatch.setenv("RECEIPTDB_LOG_FORMAT", "text")
    monkeypatch.setenv("RECEIPTDB_POOLER", "session")
    out = io.StringIO()
    handler = logs.configure(level="info", fmt="text", stream=out)
    try:
        _start_banner(App(broken), "::1", 8000, 1, stream=io.StringIO())
    finally:
        logging.getLogger().removeHandler(handler)
    assert "Enterprise edition, starting on [::1]:8000 with 1 worker\n" in out.getvalue()


def test_json_logs_get_the_fields_and_no_wordmark(monkeypatch):
    terminal = Terminal()
    out = started(monkeypatch, App(), fmt="json", stream=terminal)
    event = json.loads(out.strip().splitlines()[-1])
    assert event["event"] == "start" and event["version"] == __version__ and event["edition"] == "community"
    assert event["port"] == 8000 and event["workers"] == 2 and "licensee" not in event
    assert terminal.getvalue() == ""
    app = App(lambda: {"licensee": "Acme Ltd", "expires": "2027-12-31", "status": "active"})
    event = json.loads(started(monkeypatch, app, fmt="json").strip().splitlines()[-1])
    assert (event["licensee"], event["license_expires"], event["license_status"]) == ("Acme Ltd", "2027-12-31", "active")


def test_the_wordmark_only_for_a_terminal(monkeypatch):
    terminal, pipe = Terminal(), io.StringIO()
    started(monkeypatch, App(), stream=terminal)
    started(monkeypatch, App(), stream=pipe)
    assert WORDMARK in terminal.getvalue() and pipe.getvalue() == ""


def test_no_wordmark_when_the_line_itself_is_hidden(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_LOG_FORMAT", "text")
    terminal = Terminal()
    handler = logs.configure(level="warning", fmt="text", stream=io.StringIO())
    try:
        _start_banner(App(), "0.0.0.0", 8000, 1, stream=terminal)
    finally:
        logging.getLogger().removeHandler(handler)
    assert terminal.getvalue() == ""


def test_no_wordmark_on_a_terminal_too_narrow_for_it(monkeypatch):
    import os
    import shutil
    monkeypatch.setattr(shutil, "get_terminal_size", lambda fallback=None: os.terminal_size((80, 24)))
    terminal = Terminal()
    line = started(monkeypatch, App(), stream=terminal)
    assert terminal.getvalue() == "" and "Community edition, starting on" in line
