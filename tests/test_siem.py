"""The SIEM export (roadmap M3-22): who is behind each event, access denials as events, the three sinks against a
real OpenTelemetry Collector (its Splunk HEC receiver is the Splunk-compatible collector; tests/collector.yaml), and
delivery at least once from a cursor that survives restarts. Enterprise's tenants are in ee/tests/test_siem_tenants.py."""

import json
import os
import socket
import threading
import time
import uuid
from argparse import Namespace
from pathlib import Path

import httpx
import psycopg
import pytest

from receiptdb import Ledger, siem, webhooks
from receiptdb.hashing import Hasher
from receiptdb.denials import Limiter
from tests.helpers import DSN
from tests.helpers import deliver, drain, settle

SCHEMA = "receipt_test_siem"
LABELS = {"trust": "verified", "license": "internal"}
COLLECTOR = os.environ.get("RECEIPTDB_TEST_COLLECTOR_DIR")
needs_collector = pytest.mark.skipif(not COLLECTOR, reason="no collector; `make test` starts one (RECEIPTDB_TEST_COLLECTOR_DIR)")


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    led.conn.execute("DELETE FROM settings WHERE key LIKE 'siem:%%'")
    yield led
    led.close()


def tenant() -> str:
    """A tenant name no other test (or run) sends, to find this test's records in the collector's files."""
    return "t" + uuid.uuid4().hex[:10]


def hook(led, sink, name, from_start=True, ops=None, **kw):
    """A sink's round in `led`'s schema for `name`, its cursor written as the source writes it."""
    webhooks.start_cursor(led, from_start=from_start, cursor_key=sink.cursor_key)
    h = siem.Source([sink], led.schema(), ops=ops).hook(sink, name, led.schema())
    h.retry_pause = 0
    for k, v in kw.items():
        setattr(h, k, v)
    return h


def activity(led) -> None:
    """A source about a data subject, a retraction with a reason, an erasure: the log's who, what and why."""
    led.actor = "key:k1"
    rid = led.put_source("Dana's salary review is in March", "doc://hr/1", {**LABELS, "subjects": ["person:dana"]})
    led.retract_ids([rid], "superseded by the 2026 review")
    led.actor = led.user_actor("dana@example.com")
    led.put_source("A policy", "doc://policy/1", LABELS)
    led.actor = None
    settle(led)


# ------------------------------------------------------------------------------------------ the event

def test_each_event_says_who_and_the_siem_event_says_who_what_which_and_why_without_content(led):
    activity(led)
    events = led.events(ops=None)
    by = [e["detail"].get("by") for e in events]
    assert by == ["key:k1", "key:k1", "user:dana@example.com"]   # a staff identifier, in plaintext (decision 33)
    out = [siem.siem_event(e, "acme") for e in events]
    put, retract, user_put = out
    assert put["actor"] == {"type": "key", "id": "k1"} and put["op"] == "put_source" and put["category"] == "write"
    assert put["records"] == [events[0]["record_id"]] and put["outcome"] == "success" and put["tenant"] == "acme"
    assert retract["category"] == "lifecycle" and retract["reason"] == "superseded by the 2026 review"
    assert retract["records"] == [events[0]["record_id"]]
    assert user_put["actor"] == {"type": "user", "name": "dana@example.com"}
    # Erased as a data subject, the user is the hash their events carried beside the name (decision 35).
    assert user_put["detail"]["by_h"] == led.hasher.keyed("user:dana@example.com")
    led.erase(subject="user:dana@example.com", reason="GDPR #3")
    erased = siem.siem_event(led.events(ops=None)[2], "acme")
    assert erased["actor"] == {"type": "user", "hash": led.hasher.keyed("user:dana@example.com")}
    text = json.dumps(out)
    assert "salary" not in text and "person:dana" not in text  # ADR-0019: no content, no subject; staff named


def test_a_batchs_record_list_is_lifted_out_of_the_detail_and_capped():
    ids = [uuid.uuid4().hex for _ in range(1500)]
    e = {"id": 7, "at": "2026-10-03T12:00:00+00:00", "op": "derive_batch", "record_id": None,
         "detail": {"count": 1500, "records": ids, "kinds": {"chunk": 1500}, "transforms": ["chunk"]}}
    ev = siem.siem_event(e, "acme")
    assert ev["records"] == ids[:1000] and ev["record_count"] == 1500 and "records" not in ev["detail"]
    assert ev["detail"]["count"] == 1500 and e["detail"]["records"] is ids           # the log's event is untouched
    msg = siem.SyslogSink("syslog", "udp://127.0.0.1:514").message(e, "acme")        # 100 IDs: under rsyslog's 8 KiB
    assert len(msg) < 8192 and json.loads(msg.split(b" ", 7)[7])["record_count"] == 1500
    small = siem.siem_event({**e, "detail": {"ids": ids[:3]}}, "acme")
    assert small["records"] == ids[:3] and "record_count" not in small


def test_a_feed_fork_is_a_lifecycle_event_with_no_records_and_no_actor():
    """The `lifecycle` category is the change feed's default (LIFECYCLE_OPS), `feed_fork` among them (FZ-12): the SIEM
    routes a fork with the events a default webhook carries, and a receiver reconciles it as one."""
    fork = {"id": 9001, "at": "2026-10-03T12:00:00+00:00", "op": "feed_fork", "record_id": None,
            "detail": {"before_seq": 9000, "lost_from_id": 8000, "floor": 9000, "forced": False}}
    ev = siem.siem_event(fork, "acme")
    assert ev["category"] == "lifecycle" and ev["outcome"] == "success"
    assert ev["records"] == [] and ev["actor"] is None and ev["detail"]["lost_from_id"] == 8000
    assert [siem.category(op) for op in ("put_source", "retract_ids", "feed_fork", "access_denied", "key_create")] == \
        ["write", "lifecycle", "lifecycle", "access", "admin"]


def test_an_event_written_without_a_caller_has_no_actor(led):
    led.put_source("x", "doc://x", LABELS)
    settle(led)
    (e,) = led.events(ops=None)
    assert "by" not in e["detail"] and siem.siem_event(e, "default")["actor"] is None


def test_the_limiter_counts_what_it_suppresses_and_the_next_denial_carries_it():
    now = [0.0]
    lim = Limiter(2, clock=lambda: now[0])
    assert [lim.admit("s"), lim.admit("s"), lim.admit("s"), lim.admit("s")] == [0, 0, None, None]
    assert lim.admit("other") == 0                       # per schema
    now[0] += 30                                         # a token back after half a minute
    assert lim.admit("s") == 2 and lim.admit("s") is None
    now[0] += 60
    assert lim.admit("s") == 1


def test_the_limiters_table_is_capped():
    """FJ-5: the schemas a stream of denials names can't grow the table past the buckets' cap."""
    from receiptdb.ratelimit import CAP
    lim = Limiter(2)
    for i in range(CAP + 50):
        lim.admit(f"s{i}")
    assert len(lim._buckets) == CAP


def test_a_scim_tokens_actor():
    """FJ-8: a SCIM token's events name it as its rate-limit bucket does, never as a user."""
    assert siem.actor("scim:3f9a1c0b2d4e") == {"type": "scim", "id": "3f9a1c0b2d4e"}
    assert siem.actor("scim") == {"type": "scim"}


# ------------------------------------------------------------------------------------------ denials through the server

def _app(**kw):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    return TestClient(create_app(dsn=DSN, schema=SCHEMA, api_key="k", **kw))


def test_the_server_records_refusals_as_events_and_names_the_api_key_as_the_actor(led, monkeypatch):
    monkeypatch.setenv("RECEIPTDB_DENIALS_PER_MINUTE", "3")
    with _app() as c:
        assert c.get("/v1/status").status_code == 401
        assert c.get("/v1/events", headers={"Authorization": "Bearer wrong"}).status_code == 401
        rid = c.post("/v1/sources", headers={"Authorization": "Bearer k"},
                     json={"text": "a", "uri": "doc://a", "labels": LABELS}).json()["id"]
        for _ in range(4):                                   # one more within the limit, then three suppressed
            c.get("/v1/status")
    settle(led)
    events = led.events(ops=None)
    denied = [e for e in events if e["op"] == "access_denied"]
    assert [(d["detail"]["status"], d["detail"]["route"]) for d in denied] == [(401, "/v1/status"), (401, "/v1/events"),
                                                                              (401, "/v1/status")]
    assert all("by" not in d["detail"] and d["detail"]["request_id"] for d in denied)
    assert denied[0]["detail"]["reason"] == "missing or invalid API key" and denied[0]["detail"]["method"] == "GET"
    (put,) = [e for e in events if e["op"] == "put_source"]
    assert put["record_id"] == rid and put["detail"]["by"] == "api-key"
    assert all(e["op"] != "access_denied" for e in led.events())  # not in the change feed


def test_the_server_starts_no_sinks_from_a_combination_that_does_not_work(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_SIEM_SPLUNK_URL", "https://splunk:8088")
    with pytest.raises(ValueError, match="RECEIPTDB_SIEM_SPLUNK_TOKEN"):
        siem.sinks_from_env()
    monkeypatch.setenv("RECEIPTDB_SIEM_SPLUNK_TOKEN", "t")
    monkeypatch.setenv("RECEIPTDB_SIEM_SYSLOG_URL", "http://siem:514")
    with pytest.raises(ValueError, match="tcp:// or tls:// or udp://"):
        siem.sinks_from_env()
    monkeypatch.setenv("RECEIPTDB_SIEM_SYSLOG_URL", "tls://siem")
    monkeypatch.setenv("RECEIPTDB_SIEM_OTLP_URL", "http://otel:4318")
    monkeypatch.setenv("RECEIPTDB_SIEM_OTLP_HEADERS", "Authorization=Bearer%20abc,x-scope=acme")
    splunk, otlp, syslog = siem.sinks_from_env()
    assert splunk.url == "https://splunk:8088/services/collector/event" and otlp.url == "http://otel:4318/v1/logs"
    assert otlp.headers == {"authorization": "Bearer abc", "x-scope": "acme"} and syslog.port == 6514
    from receiptdb import config
    assert config.check(env={"RECEIPTDB_SIEM_SPLUNK_URL": "https://s"}).errors == [
        "RECEIPTDB_SIEM_SPLUNK_URL needs RECEIPTDB_SIEM_SPLUNK_TOKEN: the HTTP Event Collector's token"]


# ------------------------------------------------------------------------------------------ the collector

def _value(v: dict):
    if "kvlistValue" in v:
        return {kv["key"]: _value(kv["value"]) for kv in v["kvlistValue"].get("values", [])}
    if "arrayValue" in v:
        return [_value(x) for x in v["arrayValue"].get("values", [])]
    if "intValue" in v:
        return int(v["intValue"])
    for k in ("stringValue", "boolValue", "doubleValue"):
        if k in v:
            return v[k]
    return None


def collected(kind: str, match, n: int, timeout: float = 15.0) -> list[dict]:
    """The log records the collector's `kind` receiver accepted (hec, otlp, syslog) that `match`, once there are
    `n`: each a dict of its resource's and its own attributes, its body and its event name."""
    deadline = time.monotonic() + timeout
    while True:
        found = []
        path = Path(COLLECTOR) / f"{kind}.jsonl"
        for line in path.read_text().splitlines() if path.exists() else []:
            try:
                parsed = json.loads(line)
            except ValueError:  # the collector's write in progress: the line is whole at the next poll (AH-5)
                continue
            for rl in parsed.get("resourceLogs", []):
                resource = {a["key"]: _value(a["value"]) for a in rl.get("resource", {}).get("attributes", [])}
                for sl in rl.get("scopeLogs", []):
                    for r in sl.get("logRecords", []):
                        rec = {"resource": resource, "attrs": {a["key"]: _value(a["value"]) for a in r.get("attributes", [])},
                               "body": _value(r.get("body", {})), "event_name": r.get("eventName"),
                               "severity": r.get("severityNumber")}
                        if match(rec):
                            found.append(rec)
        if len(found) >= n or time.monotonic() > deadline:
            return found
        time.sleep(0.2)


@needs_collector
def test_splunk_hec_receives_each_event_with_its_sourcetype(led):
    activity(led)
    name = tenant()
    sink = siem.SplunkSink("splunk", os.environ["RECEIPTDB_TEST_HEC_URL"], token="any", index="audit")
    assert drain(hook(led, sink, name), led) == 3
    got = collected("hec", lambda r: isinstance(r["body"], dict) and r["body"].get("tenant") == name, 3)
    assert [r["body"]["op"] for r in got] == ["put_source", "retract_ids", "put_source"]
    assert {r["resource"]["com.splunk.sourcetype"] for r in got} == {"receiptdb:audit"}
    assert {r["resource"]["com.splunk.index"] for r in got} == {"audit"}
    assert got[1]["body"]["actor"] == {"type": "key", "id": "k1"} and got[1]["body"]["reason"] == "superseded by the 2026 review"
    assert got[2]["body"]["actor"]["type"] == "user" and "salary" not in json.dumps([r["body"] for r in got])


@needs_collector
def test_otlp_logs_carry_who_what_which_and_why_as_attributes(led):
    activity(led)
    name = tenant()
    sink = siem.OtlpSink("otlp", os.environ["RECEIPTDB_TEST_OTLP_URL"])
    assert drain(hook(led, sink, name), led) == 3
    got = collected("otlp", lambda r: r["attrs"].get("receiptdb.tenant") == name, 3)
    assert [r["attrs"]["receiptdb.op"] for r in got] == ["put_source", "retract_ids", "put_source"]
    assert got[0]["resource"]["service.name"] == "receiptdb" and got[0]["event_name"] == "receiptdb.put_source"
    assert got[1]["attrs"]["receiptdb.actor.key"] == "k1" and got[1]["attrs"]["receiptdb.reason"]
    assert got[1]["attrs"]["receiptdb.records"] == [led.events(ops=None)[0]["record_id"]]
    assert got[2]["attrs"]["user.name"] == "dana@example.com"
    assert json.loads(got[1]["body"])["category"] == "lifecycle"


@pytest.mark.parametrize("by, attr", [
    ("hmac1:" + "a" * 64, ("receiptdb.actor.hash", "hmac1:" + "a" * 64)),  # a user erased as a subject (decision 35)
    ("user:dana@example.com", ("user.name", "dana@example.com")),
    ("key:k1", ("receiptdb.actor.key", "k1")),
    ("service:transcend", ("receiptdb.actor.service", "transcend")),
    ("api-key", None), ("scim:t1", None), (None, None)])
def test_every_sink_formats_every_actor_shape(by, attr):
    """Review GB-9: the OTLP record read `who["name"]` for every user and raised KeyError on an erased user's hashed
    actor, and the round took that for an outage and retried the batch for good. Every sink takes every shape."""
    e = {"id": 7, "at": "2026-11-30T00:00:00+00:00", "op": "retract", "record_id": None,
         "detail": {"by": by} if by else {}}
    attrs = {a["key"]: a["value"] for a in siem.OtlpSink.record(e, "default")["attributes"]}
    if attr:
        assert attrs[attr[0]] == {"stringValue": attr[1]}
    if by and by.startswith("hmac1:"):
        assert "user.name" not in attrs
    assert json.loads(siem.SplunkSink("s", "https://hec.example").body("default", [e]))["event"]["op"] == "retract"
    assert b"receiptdb" in siem.SyslogSink("y", "udp://127.0.0.1:514").message(e, "default")


@needs_collector
def test_an_erased_users_events_reach_the_otlp_collector_and_a_senders_failure_dead_letters_one(led, monkeypatch):
    """Review GB-9 end to end: a signed-in user erased as a subject while their events wait for the sink (an export
    from the start) reaches the collector with their keyed hash, not a name; and an event the sender can't format
    is dead-lettered with its error while the export goes on past it."""
    activity(led)
    led.erase(subject="user:dana@example.com", reason="data subject request")
    settle(led)
    name = tenant()
    sink = siem.OtlpSink("otlp", os.environ["RECEIPTDB_TEST_OTLP_URL"])
    feed = [e for e in led.events(limit=1000, ops=None)]
    erased = [e for e in feed if Hasher.is_hashed((e["detail"] or {}).get("by") or "")]
    assert erased, "the erasure left no hashed actor to export"
    poison = feed[1]["id"]
    record = siem.OtlpSink.record

    def failing(e, tenant):
        if e["id"] == poison:
            raise ValueError("a shape this sink can't format")
        return record(e, tenant)
    monkeypatch.setattr(siem.OtlpSink, "record", staticmethod(failing))
    h = hook(led, sink, name, pending_backoff=0)
    drain(h, led)
    got = collected("otlp", lambda r: r["attrs"].get("receiptdb.tenant") == name, len(feed) - 1)
    assert poison not in {int(r["attrs"]["receiptdb.event.id"]) for r in got}
    hashed = [r for r in got if "receiptdb.actor.hash" in r["attrs"]]
    assert hashed and all("user.name" not in r["attrs"] for r in hashed)
    (dead,) = [r for r in webhooks.dead_letters(led, sink.cursor_key)]
    assert dead["event_id"] == poison and dead["last_status"] is None and "ValueError" in dead["last_error"]


@pytest.mark.parametrize("answer", ["[]", '"ok"', '{"partialSuccess": []}', '{"partialSuccess": {"rejectedLogRecords": "x"}}',
                                    "<html>", ""])
def test_an_accepted_otlp_answer_of_another_shape_is_accepted_not_an_exception(answer):
    """A 2xx whose body isn't the collector's (a gateway's, an array) raised on `.get` after the events were taken:
    by GB-9's rule that reads as the sender failing on them, and they would be sent again and dead-lettered."""
    sink = siem.OtlpSink("otlp", "http://collector.test", http=httpx.Client(transport=httpx.MockTransport(
        lambda request: httpx.Response(200, content=answer.encode(), headers={"content-type": "application/json"}))))
    event = {"id": 1, "op": "retract", "at": "2026-11-30T00:00:00+00:00", "record_id": None, "detail": {"reason": "r"}}
    assert sink.send("t", [event], "msg_1")[0] == 200


@needs_collector
@pytest.mark.timing
def test_rfc_5424_syslog_over_tcp_is_parsed_by_the_collector(led):
    activity(led)
    name = tenant()
    sink = siem.SyslogSink("syslog", os.environ["RECEIPTDB_TEST_SYSLOG_URL"])
    assert drain(hook(led, sink, name), led) == 3
    got = collected("syslog", lambda r: name in (r["attrs"].get("message") or ""), 3)
    assert [r["attrs"]["msg_id"] for r in got] == ["put_source", "retract_ids", "put_source"]
    assert {(r["attrs"]["appname"], r["attrs"]["facility"], r["attrs"]["version"]) for r in got} == {("receiptdb", 13, 1)}
    assert json.loads(got[1]["attrs"]["message"])["reason"] == "superseded by the 2026 review"


@needs_collector
def test_access_denials_reach_the_siem_as_warnings(led, monkeypatch):
    with _app() as c:
        c.get("/v1/status", headers={"Authorization": "Bearer wrong"})
    name = tenant()
    sink = siem.OtlpSink("otlp", os.environ["RECEIPTDB_TEST_OTLP_URL"])
    assert drain(hook(led, sink, name, ops=("access_denied",)), led) == 1
    (got,) = collected("otlp", lambda r: r["attrs"].get("receiptdb.tenant") == name, 1)
    assert got["attrs"]["receiptdb.outcome"] == "denied" and got["attrs"]["receiptdb.category"] == "access"
    assert got["severity"] == 13 and json.loads(got["body"])["detail"]["status"] == 401


@needs_collector
def test_an_outage_moves_nothing_and_a_restarted_sink_resumes_from_its_cursor_once_each(led):
    activity(led)
    name = tenant()
    down = siem.SplunkSink("splunk", "http://127.0.0.1:9", token="t")
    first = hook(led, down, name)
    r = deliver(first, led)
    assert r.outcome == "failed" and r.sent == 0
    assert led.conn.execute("SELECT value FROM settings WHERE key = 'siem:splunk'").fetchone()["value"] == "0"
    assert json.loads(led.conn.execute("SELECT value FROM settings WHERE key = 'siem:splunk:state'").fetchone()["value"])[
        "failures"] == 1
    up = siem.SplunkSink("splunk", os.environ["RECEIPTDB_TEST_HEC_URL"], token="t")
    restarted = siem.Source([up], led.schema()).hook(up, name, led.schema())   # a new process: the cursor stayed
    assert drain(restarted, led) == 3
    led.put_source("one more", "doc://more", LABELS)
    assert drain(restarted, led) == 1
    got = collected("hec", lambda r: isinstance(r["body"], dict) and r["body"].get("tenant") == name, 4)
    ids = [r["body"]["id"] for r in got]
    assert ids == sorted(set(ids)) and len(ids) == 4


# ------------------------------------------------------------------------------------------ refusals, cursors, status

def test_an_event_a_sink_refuses_is_dead_lettered_under_its_own_cursor_key(led, capsys):
    activity(led)
    poison = led.events(ops=None)[1]["id"]

    def handle(request):
        ids = [json.loads(line)["event"]["id"] for line in request.content.decode().splitlines()]
        return httpx.Response(400, json={"text": "Invalid data format", "code": 6}) if poison in ids else \
            httpx.Response(200, json={"text": "Success", "code": 0})
    sink = siem.SplunkSink("splunk", "http://splunk.test", token="t", http=httpx.Client(transport=httpx.MockTransport(handle)))
    h = hook(led, sink, "default", max_attempts=1)
    drain(h, led)
    assert [(d["event_id"], d["state"]) for d in webhooks.dead_letters(led, "siem:splunk")] == [(poison, "dead")]
    assert webhooks.dead_letters(led) == []                                  # the webhook endpoint's are its own
    from receiptdb.cli import dead_letters_command
    dead_letters_command(led, Namespace(replay=None, discard=None, add=None, json=True, sink="splunk"))
    assert json.loads(capsys.readouterr().out)["event_id"] == poison


def test_a_started_server_marks_its_start_and_the_cursor_is_where_the_feed_was_then(led):
    """G-38: the first round comes after the server starts serving; the mark is the start, so what was logged in
    between is still sent."""
    led.put_source("before", "doc://before", LABELS)
    settle(led)
    before = led.events(ops=None)[-1]["id"]
    started = webhooks.feed_start(led)
    led.put_source("after", "doc://after", LABELS)
    sink = siem.SplunkSink("splunk", "http://splunk.test", token="t")
    conn = psycopg.connect(DSN, autocommit=True,
                           row_factory=psycopg.rows.dict_row)
    try:
        assert len(siem.Source([sink], led.schema(), started=started)(lambda: conn)) == 1
    finally:
        conn.close()
    setting = lambda key: led.conn.execute("SELECT value FROM settings WHERE key = %s", (key,)).fetchone()["value"]
    assert setting("siem:splunk:since") == started[0] and setting("siem:splunk") == str(before)


def test_the_first_configuration_starts_from_now_and_a_later_schema_from_its_start(led):
    other = Ledger.connect(schema=SCHEMA + "_acme")
    other.init_schema(reset=True)
    other.conn.execute("DELETE FROM settings WHERE key LIKE 'siem:%%'")
    behind = Ledger.connect(schema=SCHEMA + "_behind")  # exists at the configuration, listed only later (AH-2)
    behind.init_schema(reset=True)
    behind.conn.execute("DELETE FROM settings WHERE key LIKE 'siem:%%'")
    try:
        led.put_source("before", "doc://before", LABELS)
        behind.put_source("old", "doc://old", LABELS)
        settle(led)
        listed = [("acme", other.schema())]
        sink = siem.SplunkSink("splunk", "http://splunk.test", token="t")
        source = siem.Source([sink], led.schema(), tenants=lambda conn: list(listed))
        conn = psycopg.connect(DSN, autocommit=True,
                               row_factory=psycopg.rows.dict_row)
        hooks = source(lambda: conn)
        assert sorted((h.tenant, h.schema) for h in hooks) == [("acme", other.schema()), ("default", led.schema())]
        feed_end = str(led.events(ops=None)[-1]["id"])
        assert led.conn.execute("SELECT value FROM settings WHERE key = 'siem:splunk'").fetchone()["value"] == feed_end
        # A schema seen after the first configuration (a new tenant) is sent from its start.
        late = Ledger.connect(schema=SCHEMA + "_late")
        late.init_schema(reset=True)
        late.conn.execute("DELETE FROM settings WHERE key LIKE 'siem:%%'")
        late.put_source("early", "doc://early", LABELS)
        listed.append(("late", late.schema()))
        # One that existed then but whose first round comes later (a tenant M3-03's conversion hadn't reached, a replica
        # that refreshed after another wrote the mark) starts where the others did: after `old`, before `new` (AH-2).
        behind.put_source("new", "doc://new", LABELS)
        settle(behind)
        listed.append(("behind", behind.schema()))
        restarted = siem.Source([sink], led.schema(), tenants=lambda conn: list(listed))  # another replica, later
        assert len(restarted(lambda: conn)) == 4
        assert late.conn.execute("SELECT value FROM settings WHERE key = 'siem:splunk'").fetchone()["value"] == "0"
        assert led.conn.execute("SELECT value FROM settings WHERE key = 'siem:splunk'").fetchone()["value"] == feed_end
        old, new = behind.events(ops=None)
        assert behind.conn.execute("SELECT value FROM settings WHERE key = 'siem:splunk'").fetchone()["value"] == str(old["id"])
        late.close()
        conn.close()
    finally:
        other.close()
        behind.close()


def test_the_backlog_is_in_the_queues_and_the_metrics(led):
    activity(led)
    sink = siem.SplunkSink("splunk", "http://splunk.test", token="t")
    hook(led, sink, "default")
    stats = led.operational_stats()["siem"]
    assert stats["splunk"]["pending"] == 3 and stats["splunk"]["lag_seconds"] > 0 and stats["splunk"]["dead_letters"] == 0
    pytest.importorskip("prometheus_client")
    from receiptdb import metrics
    body = metrics.render(sample=lambda: {"queues": {"default": led.operational_stats()}, "webhooks": None})[0].decode()
    assert 'receiptdb_siem_pending_events{sink="splunk",tenant="default"} 3.0' in body


def test_status_shows_each_sink_to_the_deployment(led, monkeypatch):
    monkeypatch.setenv("RECEIPTDB_SIEM_SPLUNK_URL", "http://user:pass@127.0.0.1:9")
    monkeypatch.setenv("RECEIPTDB_SIEM_SPLUNK_TOKEN", "t")
    with _app() as c:
        deadline = time.monotonic() + 10   # the scheduler's first refresh writes the sink's cursor
        while "splunk" not in (out := c.get("/v1/status", headers={"Authorization": "Bearer k"}).json())["queues"]["siem"]:
            assert time.monotonic() < deadline
            time.sleep(0.1)
        c.app.state.webhooks.stop()
    assert out["siem"]["splunk"]["url"] == "http://127.0.0.1:9/services/collector/event" and out["siem"]["splunk"]["ops"] is None
    assert "splunk" in out["queues"]["siem"]


def test_syslog_over_udp_sends_a_datagram_per_event(led):
    activity(led)
    rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx.bind(("127.0.0.1", 0))
    rx.settimeout(5)
    got = []
    t = threading.Thread(target=lambda: [got.append(rx.recv(65535)) for _ in range(3)])
    t.start()
    sink = siem.SyslogSink("syslog", f"udp://127.0.0.1:{rx.getsockname()[1]}", facility=4)
    assert drain(hook(led, sink, "default"), led) == 3
    t.join(5)
    rx.close()
    assert [m.split(b" ")[0] for m in got] == [b"<37>1"] * 3          # facility 4, severity notice
    assert [m.split(b" ")[5] for m in got] == [b"put_source", b"retract_ids", b"put_source"]


def test_a_syslog_message_longer_than_a_datagram_is_dead_lettered_not_retried_forever(led):
    """A UDP sink and an event whose detail is longer than any datagram (AH-1): the round can't send it, ever, so it
    must be isolated and dead-lettered like a refusal, not retried forever as an outage that stalls the schema."""
    activity(led)
    led.conn.execute("INSERT INTO events (op, detail) VALUES ('derive_batch', %s)",
                     (json.dumps({"count": 1200, "transforms": ["transform-" + "x" * 50] * 1200}),))   # 70 KB
    settle(led)
    long_one = led.events(ops=None)[-1]["id"]
    rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    rx.bind(("127.0.0.1", 0))
    rx.settimeout(0.2)
    got, done = [], threading.Event()

    def receive():
        while not done.is_set():
            try:
                got.append(rx.recv(65535))
            except socket.timeout:
                pass
    t = threading.Thread(target=receive)
    t.start()
    sink = siem.SyslogSink("syslog", f"udp://127.0.0.1:{rx.getsockname()[1]}")
    drain(hook(led, sink, "default", max_attempts=1), led)
    done.set()
    t.join(5)
    rx.close()
    assert [(d["event_id"], d["state"]) for d in webhooks.dead_letters(led, "siem:syslog")] == [(long_one, "dead")]
    assert {m.split(b" ")[5] for m in got} == {b"put_source", b"retract_ids"}   # the others arrived, the long one never
    assert led.conn.execute("SELECT value FROM settings WHERE key = 'siem:syslog'").fetchone()["value"] == str(long_one)
