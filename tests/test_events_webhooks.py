"""The change feed and signed webhooks."""

import http.server
import json
import threading
import time

import httpx
import psycopg
import pytest

from receiptdb import Ledger
from tests.helpers import DSN
from receiptdb.webhooks import Scheduler, Target, Webhook, new_secret, sign, signature_header, status, verify
from tests.helpers import WEBHOOK_SECRET as SECRET
from tests.helpers import deliver, drain, settle, webhook

SCHEMA = "receipt_test_events"
LABELS = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def seed(led, uri="wiki://policy"):
    src = led.put_source(f"policy text for {uri}", uri, LABELS)
    chunk = led.derive("chunk", f"passage of {uri}", [src], "t@1")
    return led.record_answer("q?", "a", [chunk], "agent@1", asked_by="dana")


def test_the_feed_lists_lifecycle_events_with_the_answers_they_affected(led):
    answer = seed(led)
    led.retract("wiki://policy", "withdrawn")
    settle(led)
    events = led.events()
    assert [e["op"] for e in events] == ["retract"]  # writes are left out by default
    assert events[0]["detail"]["answers"] == [answer] and events[0]["detail"]["reason"] == "withdrawn"
    assert "dana" not in json.dumps(events)  # askers stay out of the log
    everything = led.events(ops=None)
    assert {"put_source", "derive", "retract"} <= {e["op"] for e in everything}
    assert led.events(after=events[0]["id"]) == []


def test_signatures_follow_standard_webhooks_and_detect_tampering_wrong_secrets_and_replays():
    # The specification's own test vector (standard-webhooks, spec/standard-webhooks.md).
    assert sign("whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", "msg_p5jXN8AQM9LWM0D4loKWxJek", "1614265330",
                b'{"test": 2432232314}') == "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="
    body, ts, other = b'{"events": []}', str(int(time.time())), new_secret()

    def headers(secrets, t=ts, msg="msg_1"):
        return {"Webhook-Id": msg, "Webhook-Timestamp": t, "Webhook-Signature": signature_header(secrets, msg, t, body)}
    assert verify(SECRET, body, headers([SECRET]))
    assert not verify(SECRET, body + b" ", headers([SECRET]))
    assert not verify(other, body, headers([SECRET]))
    assert not verify(SECRET, body, headers([SECRET], t=str(int(time.time()) - 3600)))
    assert not verify(SECRET, body, {**headers([SECRET]), "webhook-id": "msg_2"})   # the ID is signed
    assert not verify(SECRET, body, {"webhook-id": "msg_1", "webhook-timestamp": ts})
    # During a rotation the list carries both signatures: a receiver with either secret verifies.
    both = headers([other, SECRET])
    assert both["Webhook-Signature"].count("v1,") == 2
    assert verify(SECRET, body, both) and verify(other, body, both) and verify([new_secret(), other], body, both)
    for bad in ("s3cret", "whsec_not base64!", "whsec_" + "QUJD"):  # not whsec_, not base64, too short
        with pytest.raises(ValueError):
            sign(bad, "msg_1", ts, body)


def test_failed_deliveries_are_retried_without_losing_or_repeating_events(led):
    received, fail = [], [True]

    def handle(request: httpx.Request) -> httpx.Response:
        if fail[0]:
            return httpx.Response(500)
        assert verify(SECRET, request.content, request.headers)
        received.extend(json.loads(request.content)["events"])
        return httpx.Response(204)

    client = httpx.Client(transport=httpx.MockTransport(handle))
    d = webhook(led, client)
    seed(led)
    led.retract("wiki://policy", "withdrawn")
    settle(led)
    assert deliver(d, led).outcome == "failed"
    assert d.round(led.conn).outcome == "not_due"  # the endpoint's backoff, kept in its state row
    fail[0] = False
    drain(d, led)
    seed(led, "wiki://other")
    led.retract("wiki://other", "withdrawn too")
    drain(d, led)
    assert [e["detail"]["reason"] for e in received] == ["withdrawn", "withdrawn too"]  # once each, in order
    restarted = Webhook(SCHEMA, Target("http://hooks.test/", (SECRET,)), client=client)
    assert deliver(restarted, led).outcome == "idle"  # the position was saved in the database


def test_delivery_end_to_end_with_one_round_at_a_time_across_replicas(led):
    received, in_flight, overlapped = [], [0], [False]

    class Hook(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            in_flight[0] += 1
            overlapped[0] |= in_flight[0] > 1
            body = self.rfile.read(int(self.headers["Content-Length"]))
            ok = verify(SECRET, body, self.headers)
            time.sleep(0.05)
            received.extend(json.loads(body)["events"] if ok else [])
            in_flight[0] -= 1
            self.send_response(200 if ok else 401)
            self.end_headers()

        def log_message(self, *a):
            pass

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Hook)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_address[1]}/"
    hook = webhook(led, url=url, batch=1)
    for i in range(3):
        seed(led, f"wiki://doc{i}")
        led.retract(f"wiki://doc{i}", f"withdrawn {i}")
    settle(led)
    # Two replicas: a scheduler each, every round for the one endpoint under its lock.
    a, b = (Scheduler(DSN, [lambda connect: [Webhook(SCHEMA, Target(url, (SECRET,)), batch=1)]], workers=2)
            for _ in range(2))
    a.start(), b.start()
    try:
        deadline = time.time() + 15
        while len(received) < 3 and time.time() < deadline:
            time.sleep(0.1)
        time.sleep(0.3)
    finally:
        a.stop(), b.stop()
        server.shutdown()
    assert [e["detail"]["reason"] for e in received] == ["withdrawn 0", "withdrawn 1", "withdrawn 2"]  # once, in order
    assert not overlapped[0]                                                # never two rounds' POSTs at once
    assert deliver(hook, led).outcome == "idle"


def test_events_endpoint(led):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.client import ReceiptClient
    from receiptdb.server import create_app
    seed(led)
    led.supersede_ids([r["id"] for r in led.conn.execute("SELECT id FROM records WHERE kind = 'source'")], "replaced")
    settle(led)
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as http_client:
        c = ReceiptClient(api_key="k", http=http_client)
        page = c.events()
        assert [e["op"] for e in page["events"]] == ["supersede_ids"] and page["next_after"] == page["events"][0]["id"]
        assert c.events(after=page["next_after"])["events"] == []
        assert len(c.events(ops="all")["events"]) > 1


def test_a_new_webhook_starts_from_now_unless_asked_to_replay(led):
    sent = []
    client = httpx.Client(transport=httpx.MockTransport(lambda r: sent.append(json.loads(r.content)) or httpx.Response(200)))
    seed(led)
    led.retract("wiki://policy", "before the webhook existed")
    settle(led)
    d = webhook(led, client)
    assert deliver(d, led).outcome == "idle" and sent == []
    led.conn.execute("DELETE FROM settings WHERE key = 'webhook_cursor'")
    assert deliver(d, led).outcome == "removed" and sent == []  # no cursor: never "from the start" (E-7)
    replay = webhook(led, client, from_start=True)
    drain(replay, led)
    assert [e["detail"]["reason"] for batch in sent for e in batch["events"]] == ["before the webhook existed"]


def test_a_long_transactions_event_is_delivered_after_it_commits(led):
    """Event IDs are handed out at insert, not commit: a later, faster transaction can commit a higher ID first.
    Its event is served at once; the slower one's gets a later feed position when it commits (ADR-0017), so a
    cursor that moved past the faster one still receives it."""
    seed(led, "wiki://slow")
    seed(led, "wiki://fast")
    slow, fast = Ledger.connect(schema=SCHEMA), Ledger.connect(schema=SCHEMA)
    received = []
    client = httpx.Client(transport=httpx.MockTransport(
        lambda r: received.extend(json.loads(r.content)["events"]) or httpx.Response(200)))
    d = webhook(led, client)
    try:
        with slow.conn.transaction():
            slow.retract("wiki://slow", "slow")          # lower event ID, not committed yet
            fast.retract("wiki://fast", "fast")          # higher event ID, committed
            while deliver(d, led).outcome == "sent":
                pass
            assert [e["detail"]["reason"] for e in led.events()] == ["fast"]  # committed: served, slow isn't yet
        drain(d, led)
    finally:
        slow.close(), fast.close()
    assert [e["detail"]["reason"] for e in received] == ["fast", "slow"]      # each once, in commit order
    assert [e["detail"]["reason"] for e in led.events()] == ["fast", "slow"]
    page = led.events(limit=1)
    assert [e["detail"]["reason"] for e in led.events(after=page[0]["id"])] == ["slow"]


def test_the_feed_survives_a_logical_restore(led):
    """Audit F-14 (fixed by ADR-0017, M2-14): a logical restore into another cluster keeps the stored transaction
    IDs, which the new cluster's are usually below; the feed used to serve nothing after it. It orders by its own
    position now, which the restore carries. Simulated by putting the stored IDs 10 million ahead."""
    seed(led, "wiki://before")
    cursor = led.events(ops=None, limit=100)[-1]["id"]                              # a consumer's saved position
    led.conn.execute("UPDATE events SET txid = ((txid::text::bigint) + 10000000)::text::xid8")  # "restored"
    seed(led, "wiki://after")
    after = led.events(after=cursor, ops=None, limit=100)
    assert after and all(e["id"] > cursor for e in after)                           # served, and only the new ones
    assert {e["id"] for e in led.events(ops=None, limit=1000)} >= {cursor} | {e["id"] for e in after}


def test_another_tenants_long_transaction_doesnt_hold_the_feed(led):
    """Audit F-27 (fixed by ADR-0017, M2-14): the feed served only events below the cluster's oldest snapshot, so a
    transaction open in any schema held every tenant's feed. Only this ledger's own events matter now."""
    other = Ledger.connect(schema=SCHEMA + "_other_tenant")
    other.init_schema(reset=True)
    try:
        with other.conn.transaction():
            other._log("derive", None, note="a long write in another tenant's schema")   # takes a transaction ID
            seed(led, "wiki://urgent")
            led.retract("wiki://urgent", "leaked credentials")
            assert [e["op"] for e in led.events()] == ["retract"]
    finally:
        other.close()


class _FlakyClient:
    """Fails once in an unexpected way (a bug in a transport or a TLS stack), then works."""

    def __init__(self):
        self.calls, self.delivered = 0, 0

    def post(self, url, content=None, headers=None):
        self.calls += 1
        if self.calls == 1:
            raise RuntimeError("unexpected failure inside the HTTP client")
        self.delivered += 1
        return httpx.Response(200)


def test_an_unexpected_error_does_not_stop_delivery(led):
    """Issue hunt H-015 (roadmap M1-10): the loop survives any exception, counts it, and carries on."""

    client = _FlakyClient()
    target = Target("http://receiver.invalid/hook", (SECRET,))
    webhook(led)  # the cursor, at the feed's end
    led.put_source("v1", "doc://flaky", LABELS)
    led.retract("doc://flaky", "withdrawn")
    scheduler = Scheduler(DSN, [lambda connect: [Webhook(SCHEMA, target, client=client)]])
    scheduler.start()
    deadline = time.monotonic() + 8
    # The client's counter flips inside the POST; the round saves its cursor and state just after, so wait for
    # the endpoint's own bookkeeping, not the client's.
    while time.monotonic() < deadline and not (status(led, target)["last_delivery_at"]
                                               and led.operational_stats()["webhook_pending"] == 0):
        time.sleep(0.1)
    described, alive = status(led, target), scheduler.alive
    scheduler.stop()
    assert client.delivered == 1 and alive and described["failures"] == 1
    assert described["last_error"].startswith("RuntimeError") and described["last_delivery_at"]
    assert described["failing_since"] is None and described["last_status"] is None  # delivering again
    assert led.operational_stats()["webhook_pending"] == 0


def test_a_batch_is_logged_as_one_event_listing_what_it_wrote(led):
    """Decision 15 (roadmap M2-27): derive_many writes one `derive_batch` event, not one per record; it lists the
    records the batch wrote (not those that already existed), how many of each kind, and the transforms."""
    src = led.put_source("doc", "wiki://batch", {"trust": "verified", "license": "internal"})
    first = led.derive_many([{"kind": "chunk", "payload": f"c{i}", "inputs": [src], "transform": "split@1"} for i in range(3)])
    items = [{"kind": "chunk", "payload": f"c{i}", "inputs": [src], "transform": "split@1"} for i in range(5)] + \
            [{"kind": "summary", "payload": "all of it", "inputs": [src], "transform": "summarise@2"}]
    ids = led.derive_many(items)
    led.derive_many(items)                                    # writes nothing new: logs nothing
    settle(led)
    batches = [e for e in led.events(ops=None) if e["op"] == "derive_batch"]
    assert [e["detail"]["count"] for e in batches] == [3, 3]
    assert batches[0]["detail"]["records"] == first and batches[0]["record_id"] is None
    assert batches[1]["detail"]["records"] == ids[3:]             # c0-c2 existed already
    assert batches[1]["detail"]["kinds"] == {"chunk": 2, "summary": 1}
    assert batches[1]["detail"]["transforms"] == ["split@1", "summarise@2"]
    assert not [e for e in led.events(ops=None) if e["op"] == "derive"]  # nothing per record from a batch
