"""`receipt serve` refuses to listen beyond loopback without authentication."""

import pytest

from receiptdb.cli import _authenticated


class App:
    class state:
        key_authenticator = None


@pytest.fixture(autouse=True)
def no_env(monkeypatch):
    monkeypatch.delenv("RECEIPTDB_API_KEY", raising=False)
    monkeypatch.delenv("RECEIPTDB_ALLOW_UNAUTHENTICATED", raising=False)


def test_loopback_is_always_allowed():
    assert _authenticated(App, "127.0.0.1") and _authenticated(App, "localhost") and _authenticated(App, "::1")


def test_network_bind_needs_a_key_an_authenticator_or_an_explicit_waiver(monkeypatch):
    assert not _authenticated(App, "0.0.0.0")
    monkeypatch.setenv("RECEIPTDB_API_KEY", "k")
    assert _authenticated(App, "0.0.0.0")
    monkeypatch.delenv("RECEIPTDB_API_KEY")
    monkeypatch.setenv("RECEIPTDB_ALLOW_UNAUTHENTICATED", "1")
    assert _authenticated(App, "0.0.0.0")
    monkeypatch.delenv("RECEIPTDB_ALLOW_UNAUTHENTICATED")

    class WithKeys:
        class state:
            key_authenticator = object()  # Enterprise scoped keys or SSO
    assert _authenticated(WithKeys, "0.0.0.0")


def test_the_cli_exits_instead_of_serving_unauthenticated(monkeypatch):
    from receiptdb import cli
    served = []
    monkeypatch.setattr("uvicorn.run", lambda *a, **k: served.append(1))
    started = []
    monkeypatch.setattr(cli, "_start_banner", lambda *a, **k: started.append(a))
    with pytest.raises(SystemExit, match="refusing to serve on 0.0.0.0"):
        cli.main(["serve", "--host", "0.0.0.0"])
    assert served == [] and started == []  # a refused start never says it's starting


def test_workers_run_the_app_by_import_string(monkeypatch):
    """`receipt serve --workers N` (M1-18): uvicorn forks N processes, each building the app from the
    environment, so the DSN and schema go through it."""
    from receiptdb import cli
    runs = []
    monkeypatch.setenv("RECEIPTDB_API_KEY", "k")
    monkeypatch.setattr("uvicorn.run", lambda app, **k: runs.append((app, k)))
    cli.main(["--schema", "receipt_test_workers", "serve", "--workers", "4", "--port", "8999"])
    app, kw = runs[-1]
    assert app == "receiptdb.server:create_app" and kw["factory"] and kw["workers"] == 4 and kw["port"] == 8999
    assert __import__("os").environ["RECEIPTDB_SCHEMA"].startswith("receipt_test_workers")
    cli.main(["serve", "--workers", "1"])
    assert not isinstance(runs[-1][0], str) and "workers" not in runs[-1][1]          # one process: the app itself


def test_serve_says_it_is_starting_once_whatever_the_workers(monkeypatch):
    """The start line comes from the supervisor, once; the workers build the app without it."""
    from receiptdb import cli
    started = []
    monkeypatch.setenv("RECEIPTDB_API_KEY", "k")
    monkeypatch.setattr("uvicorn.run", lambda *a, **k: None)
    monkeypatch.setattr(cli, "_start_banner", lambda app, host, port, workers, **k: started.append((host, port, workers)))
    cli.main(["--schema", "receipt_test_workers", "serve", "--workers", "2", "--port", "8999"])
    assert started == [("127.0.0.1", 8999, 2)]
