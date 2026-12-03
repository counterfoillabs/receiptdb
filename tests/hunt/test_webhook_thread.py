"""Area 8: the webhook deliverer's loop (webhooks.py:83-106) caught only HTTP, delivery and database errors. Any
other exception, once, ended the daemon thread for good: webhooks stopped silently until the process restarted,
and nothing reported it. (Fixed in M1-10; since ADR-0028 the loop is the scheduler's.)"""

import time

import httpx
import psycopg
import pytest

from receiptdb import Ledger
from receiptdb.webhooks import Scheduler, Target, Webhook

SCHEMA = "receipt_test_hunt_webhooks"


class FlakyClient:
    """Fails once in an unexpected way (a bug in a transport, a proxy library, a TLS stack), then works."""
    def __init__(self):
        self.calls, self.delivered = 0, 0

    def post(self, url, content=None, headers=None):
        self.calls += 1
        if self.calls == 1:
            raise RuntimeError("unexpected failure inside the HTTP client")
        self.delivered += 1
        return httpx.Response(200)


def test_one_unexpected_error_does_not_stop_delivery_for_good():
    """H-015."""
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    from receiptdb import webhooks
    from tests.helpers import DSN as dsn
    from tests.helpers import WEBHOOK_SECRET
    client = FlakyClient()
    webhooks.start_cursor(led)
    hook = Webhook(SCHEMA, Target("http://receiver.invalid/hook", (WEBHOOK_SECRET,)), client=client)
    scheduler = Scheduler(dsn, [lambda connect: [hook]])
    led.put_source("v1", "doc://a", {"trust": "verified", "license": "internal"})
    led.retract("doc://a", "withdrawn")
    scheduler.start()
    deadline = time.monotonic() + 8
    while time.monotonic() < deadline and not client.delivered:
        time.sleep(0.1)
    alive = scheduler.alive
    scheduler.stop()
    led.close()
    assert client.delivered, f"nothing delivered after one unexpected error (scheduler alive: {alive}, calls: {client.calls})"
