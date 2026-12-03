"""The suite's environment gate (tests/isolation.py, EZ-12): a write to os.environ waits for the psycopg connection
attempts in progress, whose libpq reads the environment with the GIL released, and an attempt waits for the write."""

import os
import socket
import threading

import psycopg
import pytest

from tests.helpers import wait_for


@pytest.fixture
def stalled():
    """A listener that accepts a connection and answers nothing until `release` is set: an attempt held mid-connect."""
    release = threading.Event()
    srv = socket.create_server(("127.0.0.1", 0))

    def accept():
        conn, _ = srv.accept()
        release.wait()
        conn.close()

    threading.Thread(target=accept, daemon=True).start()
    yield srv.getsockname()[1], release
    release.set()
    srv.close()


def test_an_environment_write_waits_for_a_connection_attempt_in_progress(stalled, monkeypatch):
    port, release = stalled
    assert getattr(os.putenv, "_gated", False) and getattr(os.unsetenv, "_gated", False)
    errors = []

    def attempt():
        try:
            psycopg.connect(f"host=127.0.0.1 port={port} connect_timeout=5 sslmode=disable gssencmode=disable")
        except psycopg.OperationalError as e:
            errors.append(e)

    gate = os.putenv._state  # the installed gate's, whichever conftest imported tests/isolation.py first
    connecting = threading.Thread(target=attempt, daemon=True)
    connecting.start()
    try:
        wait_for(lambda: gate.connecting == 1, "the attempt to be in progress")
        monkeypatch.delenv("RECEIPTDB_TEST_GATE", raising=False)
        writer = threading.Thread(target=lambda: monkeypatch.setenv("RECEIPTDB_TEST_GATE", "1"), daemon=True)
        writer.start()
        wait_for(lambda: gate.writing == 1, "the write to wait")
        assert "RECEIPTDB_TEST_GATE" not in os.environ and writer.is_alive()  # still waiting while the attempt runs
    finally:
        release.set()  # the listener hangs up: the attempt fails, and the write goes ahead
    writer.join(30)
    connecting.join(30)
    assert os.environ["RECEIPTDB_TEST_GATE"] == "1" and errors and gate.connecting == gate.writing == 0
