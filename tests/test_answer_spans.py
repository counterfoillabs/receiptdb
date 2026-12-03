"""Answer receipts as OpenTelemetry spans (roadmap M3-07): a trace of two spans per answer, named by the answer's ID; what
the spans carry as the answer's labels allow; an erasure deleting the trace; delivery as a webhook round. Against a
stand-in that decodes what it receives (every run), a live Phoenix (`make up`: RECEIPTDB_TEST_PHOENIX_URL) and a live
self-hosted Langfuse when RECEIPTDB_TEST_LANGFUSE_URL names one (docs/ops/integrations.md says how it was run). Enterprise's
sealed questions: ee/tests/test_answer_spans_sealed.py."""

import base64
import json
import os
import threading
import time
import uuid
from argparse import Namespace
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import psycopg
import pytest
from psycopg import sql

pytest.importorskip("opentelemetry.proto")

from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest  # noqa: E402

from receiptdb import Ledger, answer_spans, config, webhooks  # noqa: E402
from tests.helpers import DSN, deliver, drain, settle  # noqa: E402

SCHEMA = "receipt_test_answer_spans"
L = {"trust": "verified", "license": "internal"}
PHOENIX = os.environ.get("RECEIPTDB_TEST_PHOENIX_URL")
PHOENIX_KEY = os.environ.get("RECEIPTDB_TEST_PHOENIX_API_KEY", "receiptdb-test-phoenix-admin-0123456789")
LANGFUSE = os.environ.get("RECEIPTDB_TEST_LANGFUSE_URL")
LANGFUSE_KEYS = (os.environ.get("RECEIPTDB_TEST_LANGFUSE_PUBLIC_KEY", "pk-lf-receiptdb-test"),
                 os.environ.get("RECEIPTDB_TEST_LANGFUSE_SECRET_KEY", "sk-lf-receiptdb-test"))


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


# ------------------------------------------------------------------------------------------ a stand-in

def decode(body: bytes) -> list[dict]:
    """The spans of an OTLP export request, with their attributes as plain values."""
    def value(v):
        kind = v.WhichOneof("value")
        if kind == "array_value":
            return [value(x) for x in v.array_value.values]
        return getattr(v, kind)
    out = []
    for rs in ExportTraceServiceRequest.FromString(body).resource_spans:
        resource = {kv.key: value(kv.value) for kv in rs.resource.attributes}
        for ss in rs.scope_spans:
            for s in ss.spans:
                out.append({"trace": s.trace_id.hex(), "span": s.span_id.hex(), "parent": s.parent_span_id.hex(),
                            "name": s.name, "start": s.start_time_unix_nano, "end": s.end_time_unix_nano,
                            "attrs": {kv.key: value(kv.value) for kv in s.attributes}, "resource": resource})
    return out


class StandIn:
    """An HTTP server that records every request (method, path, headers, body) and answers `status` (a function of the
    request, or a number)."""

    def __init__(self, status=200):
        self.requests: list[dict] = []
        self.status = status
        self.reply: tuple[bytes, str] | None = None  # a body and its content type, when the answer carries one
        stand_in = self

        class Handler(BaseHTTPRequestHandler):
            def _any(self):
                body = self.rfile.read(int(self.headers.get("content-length") or 0))
                req = {"method": self.command, "path": self.path, "headers": {k.lower(): v for k, v in self.headers.items()},
                       "body": body}
                stand_in.requests.append(req)
                code = stand_in.status(req) if callable(stand_in.status) else stand_in.status
                reply, ctype = stand_in.reply or (b"", "text/plain")
                self.send_response(code)
                self.send_header("content-type", ctype)
                self.send_header("content-length", str(len(reply)))
                self.end_headers()
                self.wfile.write(reply)
            do_POST = do_DELETE = _any

            def log_message(self, *a):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def exported(self) -> list[dict]:
        return [s for r in self.requests if r["method"] == "POST" for s in decode(r["body"])]

    def deletes(self) -> list[dict]:
        return [r for r in self.requests if r["method"] == "DELETE"]

    def close(self):
        self.server.shutdown()


@pytest.fixture
def stand_in():
    s = StandIn()
    yield s
    s.close()


def langfuse(url, **kw):
    return answer_spans.LangfuseSink("langfuse", url, public_key="pk-lf-test", secret_key="sk-lf-test", **kw)


def hook(led, sink, from_start=True):
    webhooks.start_cursor(led, from_start=from_start, cursor_key=sink.cursor_key)
    h = answer_spans.Source([sink], led.schema()).hook(sink)
    h.retry_pause = 0
    return h


def answered(led, question="How long is the refund window?", answer="30 days.", asked_by="ann", labels=None,
             text="The refund window is 30 days.", uri=None):
    src = led.put_source(text, uri or f"doc://{uuid.uuid4().hex[:8]}", {**L, **(labels or {})})
    chunk = led.derive("chunk", text, [src], "chunk@1")
    return src, chunk, led.record_answer(question, answer, [chunk], "agent@1", asked_by=asked_by,
                                         destination="anthropic:eu")


# ------------------------------------------------------------------------------------------ the trace

def test_an_answer_is_a_trace_of_two_spans_named_by_its_id(led, stand_in):
    sink = langfuse(stand_in.url)
    h = hook(led, sink)
    _, chunk, aid = answered(led)
    assert drain(h, led) >= 1
    (post,) = [r for r in stand_in.requests if r["method"] == "POST"]
    assert post["path"] == "/api/public/otel/v1/traces" and post["headers"]["content-type"] == "application/x-protobuf"
    assert post["headers"]["authorization"] == "Basic " + base64.b64encode(b"pk-lf-test:sk-lf-test").decode()
    assert post["headers"]["x-langfuse-ingestion-version"] == "4"
    root, retrieval = stand_in.exported()
    assert root["trace"] == retrieval["trace"] == aid[:32]                    # found by the answer's ID
    assert (root["span"], retrieval["span"], retrieval["parent"]) == (aid[32:48], aid[48:64], aid[32:48])
    assert root["parent"] == "" and root["name"] == "receiptdb.answer" and retrieval["name"] == "receiptdb.retrieval"
    at = datetime.fromisoformat(led.get(aid)["meta"]["answered_at"])
    assert root["start"] == root["end"] == (at - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1) * 1000
    a = root["attrs"]
    assert a["openinference.span.kind"] == "CHAIN" and a["langfuse.observation.type"] == "chain"
    assert a["input.value"] == "How long is the refund window?" and a["output.value"] == "30 days."
    assert a["user.id"] == "ann" and a["receiptdb.answer.id"] == aid and a["receiptdb.destination"] == "anthropic:eu"
    assert a["receiptdb.inputs"] == [chunk] and a["receiptdb.content"] is True and a["receiptdb.transform"] == "agent@1"
    r = retrieval["attrs"]
    assert r["openinference.span.kind"] == "RETRIEVER" and r["langfuse.observation.type"] == "retriever"
    assert r["retrieval.documents.0.document.id"] == chunk
    assert json.loads(r["retrieval.documents.0.document.metadata"]) == {"kind": "chunk"}
    assert "retrieval.documents.0.document.content" not in r                  # IDs, never the passages
    assert root["resource"]["service.name"] == "receiptdb"


def test_an_answer_recorded_after_the_start_and_before_the_first_round_is_sent(led, stand_in):
    """G-38: the first round runs on the scheduler's thread some time after the server starts serving; its cursor is
    where the feed was at the start, so an answer recorded in between is sent and one from before isn't."""
    sink = langfuse(stand_in.url)
    _, _, before = answered(led, question="Asked before the start?")
    settle(led)
    started = webhooks.feed_start(led)
    _, _, after = answered(led)
    source = answer_spans.Source([sink], led.schema(), started=started)
    assert source._prepare(led.conn, sink)
    h = source.hook(sink)
    h.retry_pause = 0
    drain(h, led)
    assert {s["trace"] for s in stand_in.exported()} == {after[:32]}


def test_an_answer_after_the_start_is_sent_though_a_transaction_open_across_it_stamps_later(led, stand_in):
    """G-38a: a transaction begun before the start that writes its event after an answer recorded since is stamped
    after it in the feed; the cursor is the feed's position at the start, so the answer is still sent."""
    sink = langfuse(stand_in.url)
    across = psycopg.connect(DSN)
    try:
        across.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(led.schema())))
        across.execute("SELECT now()")                             # its transaction begins before the start
        started = webhooks.feed_start(led)
        _, _, after = answered(led)
        across.execute("INSERT INTO events (op, detail) VALUES ('hold', '{}')")
        across.commit()
    finally:
        across.close()
    source = answer_spans.Source([sink], led.schema(), started=started)
    assert source._prepare(led.conn, sink)
    h = source.hook(sink)
    h.retry_pause = 0
    drain(h, led)
    assert {s["trace"] for s in stand_in.exported()} == {after[:32]}


def test_only_answers_are_sent_and_a_resent_batch_writes_the_same_spans(led, stand_in):
    sink = langfuse(stand_in.url)
    h = hook(led, sink)
    led.put_source("A policy", "doc://p", L)                                  # not an answer: nothing sent
    drain(h, led)
    assert stand_in.requests == []
    _, _, aid = answered(led)
    drain(h, led)
    led.conn.execute("UPDATE settings SET value = '0' WHERE key = %s", (sink.cursor_key,))  # the round again
    drain(h, led)
    first, second = [decode(r["body"]) for r in stand_in.requests]
    assert [s["span"] for s in first] == [s["span"] for s in second] == [aid[32:48], aid[48:64]]


def test_what_the_spans_carry_follows_the_answers_labels(led):
    _, _, open_ = answered(led)
    _, _, readers = answered(led, labels={"readers": ["group:hr"]}, text="HR only")
    _, _, local = answered(led, labels={"egress": ["local"]}, text="Never leaves")
    _, _, allowed = answered(led, labels={"egress": ["local", "langfuse"]}, text="May go to Langfuse")
    _, _, retracted = answered(led, text="Withdrawn")
    led.retract_ids([retracted], "wrong")
    answers = {a.id: a for a in answer_spans.read_answers(led, [open_, readers, local, allowed, retracted])}

    def shown(aid, sink="langfuse", content="unrestricted"):
        return answer_spans.shows_content(answers[aid], sink, content)
    assert shown(open_) and shown(open_, content="all") and not shown(open_, content="off")
    assert not shown(readers) and shown(readers, content="all")             # a readers clause: only with `all`
    assert not shown(local) and not shown(local, content="all")              # egress always applies
    assert shown(allowed) and not shown(allowed, "phoenix")                  # the sink is the destination
    assert not shown(retracted, content="all")                               # only an active answer's
    root, retrieval = answer_spans.span_attributes(answers[readers], False)
    assert not {"input.value", "output.value", "user.id"} & (root.keys() | retrieval.keys())
    assert root["receiptdb.content"] is False and retrieval["retrieval.documents.0.document.id"]


# ------------------------------------------------------------------------------------------ erasure

def test_an_erasure_deletes_the_trace_and_an_answer_erased_before_its_round_is_never_sent(led, stand_in):
    sink = langfuse(stand_in.url)
    h = hook(led, sink)
    src1, _, kept = answered(led, uri="doc://one")
    src2, _, gone = answered(led, uri="doc://two", text="Another policy")
    led.erase(uri="doc://two", reason="takedown")
    drain(h, led)
    assert {s["trace"] for s in stand_in.exported()} == {kept[:32]}           # the erased answer is never sent
    (d,) = stand_in.deletes()
    assert d["path"] == "/api/public/traces" and json.loads(d["body"]) == {"traceIds": [gone[:32]]}
    assert d["headers"]["authorization"].startswith("Basic ")
    led.erase(uri="doc://one", reason="takedown")
    drain(h, led)
    assert json.loads(stand_in.deletes()[-1]["body"]) == {"traceIds": [kept[:32]]}


def test_with_the_erasure_hook_off_nothing_is_deleted(led, stand_in):
    sink = langfuse(stand_in.url, erase=False)
    h = hook(led, sink)
    answered(led, uri="doc://one")
    led.erase(uri="doc://one", reason="takedown")
    drain(h, led)
    assert stand_in.deletes() == [] and answer_spans.Source([sink], SCHEMA).target(sink).ops == ("derive", "derive_batch")


def test_a_refused_deletion_is_an_erasure_not_applied_and_the_certificate_says_so(led):
    """AY-10: a tool refusing a trace deletion as content (a key without the right) is told apart from a refused export:
    the certificate names the tools that delete after the commit, `/v1/status` and the metrics count the refused
    erasures, and `verify-erasure` reports it as a problem until a replay applies it."""
    from receiptdb.verify import verify_erasure
    tool = StandIn(lambda req: 400 if req["method"] == "DELETE" else 200)
    try:
        sink = langfuse(tool.url)
        h = hook(led, sink)
        assert answer_spans.Source([sink], led.schema())._prepare(led.conn, sink)   # records that this sink erases
        answered(led, uri="doc://one")
        drain(h, led)
        assert "traces" not in led.erase(uri="doc://one", reason="takedown", dry_run=True).scope   # BK-2
        cert = led.erase(uri="doc://one", reason="takedown")
        assert cert.scope["traces"] == {"langfuse": "pending"}
        assert cert.to_dict(for_subject=True)["scope"]["traces"] == {"langfuse": "pending"}
        check = verify_erasure(led.conn, cert.to_dict(), led.hasher)
        assert check.ok and not check.complete and check.outstanding == [
            "langfuse: the traces of 1 erased answer are still to be deleted"]
        h.max_attempts = 1
        settle(led)
        assert deliver(h, led).outcome == "failed"                 # refused alone, nothing after it to show it is content
        answered(led, uri="doc://two", text="Other text")          # the probe: accepted, the refusal is the erasure's
        drain(h, led)
        (dead,) = webhooks.dead_letters(led, sink.cursor_key)
        assert (dead["op"], dead["state"]) == ("erase", "dead")
        assert answer_spans.status(led, [sink])["langfuse"]["erasures_refused"] == 1
        assert led.operational_stats()["answer_spans"]["langfuse"]["erasures_refused"] == 1
        check = verify_erasure(led.conn, cert.to_dict(), led.hasher)
        assert not check.ok and check.problems == [
            "langfuse refused deleting the traces of 1 erased answer (HTTP 400, dead-lettered): they are still "
            "there; `receipt webhook dead-letters --sink langfuse` replays it"]
        tool.status = 200                                          # the key gets the right; the dead letter is replayed
        assert webhooks.replay(led, cursor_key=sink.cursor_key) == 1
        drain(h, led)
        assert verify_erasure(led.conn, cert.to_dict(), led.hasher).complete
        assert answer_spans.status(led, [sink])["langfuse"]["erasures_refused"] == 0
    finally:
        tool.close()


def test_a_key_without_the_delete_right_is_a_problem_of_the_certificate_not_a_wait(led):
    """BK-1: AY-10's own case. Langfuse answers a key without the delete right with 403, which is retried as an outage
    (a new key ends it), so the erase event is never dead-lettered; the streak's status says the key is wrong, so the
    certificate has a problem naming it, and `erasures_refused` counts the erasure. A tool that is down is a wait."""
    from receiptdb.verify import verify_erasure
    tool = StandIn(lambda req: 403 if req["method"] == "DELETE" else 200)
    try:
        sink = langfuse(tool.url)
        h = hook(led, sink)
        assert answer_spans.Source([sink], led.schema())._prepare(led.conn, sink)
        answered(led, uri="doc://one")
        drain(h, led)
        cert = led.erase(uri="doc://one", reason="takedown")
        settle(led)
        for _ in range(3):
            assert deliver(h, led).outcome == "failed"
        assert webhooks.dead_letters(led, sink.cursor_key) == []                  # retried, as a new key would end it
        state = answer_spans.status(led, [sink])["langfuse"]
        assert state["last_status"] == 403 and state["erasures_refused"] == 1
        assert led.operational_stats()["answer_spans"]["langfuse"]["erasures_refused"] == 1
        check = verify_erasure(led.conn, cert.to_dict(), led.hasher)
        (problem,) = check.problems
        assert not check.ok and check.outstanding == []
        assert problem.startswith(f"langfuse has refused every round since {state['failing_since']} (HTTP 403")
        assert "the traces of 1 erased answer are still there" in problem
        tool.status = 503                                                         # down, not misconfigured: a wait
        assert deliver(h, led).outcome == "failed"
        assert answer_spans.status(led, [sink])["langfuse"]["erasures_refused"] == 0
        check = verify_erasure(led.conn, cert.to_dict(), led.hasher)
        assert check.ok and check.outstanding == [f"langfuse: the traces of 1 erased answer are still to be deleted "
                                                  f"(the tool has been failing since {state['failing_since']}, HTTP 503)"]
        tool.status = 200                                                         # the key gets the right
        drain(h, led)
        assert verify_erasure(led.conn, cert.to_dict(), led.hasher).complete
        assert answer_spans.status(led, [sink])["langfuse"]["erasures_refused"] == 0
    finally:
        tool.close()


def test_a_sink_that_doesnt_delete_counts_no_refused_erasure_however_it_fails(led):
    """BK-7: with the erasure hook off, a key the tool refuses (401 on every export) holds no deletion to apply."""
    tool = StandIn(401)
    try:
        sink = langfuse(tool.url, erase=False)
        h = hook(led, sink)
        assert answer_spans.Source([sink], led.schema())._prepare(led.conn, sink)
        answered(led, uri="doc://one")
        answered(led, uri="doc://two", text="Kept text")                 # an export for the round to fail on
        led.erase(uri="doc://one", reason="takedown")
        settle(led)
        assert deliver(h, led).outcome == "failed"
        state = answer_spans.status(led, [sink])["langfuse"]
        assert state["last_status"] == 401 and state["erasures_refused"] == 0
    finally:
        tool.close()


def test_an_erasure_names_no_tool_that_doesnt_delete_or_when_no_answer_was_erased(led, stand_in):
    sink = langfuse(stand_in.url, erase=False)
    answer_spans.Source([sink], led.schema())._prepare(led.conn, sink)
    answered(led, uri="doc://one")
    assert "traces" not in led.erase(uri="doc://one", reason="takedown").scope       # the hook is off: nothing promised
    sink = langfuse(stand_in.url)
    answer_spans.Source([sink], led.schema())._prepare(led.conn, sink)
    led.put_source("No answers here", "doc://quiet", L)
    assert "traces" not in led.erase(uri="doc://quiet", reason="takedown").scope     # no answer erased: no trace to delete


def test_an_erasure_of_more_answers_than_its_event_lists_deletes_every_trace(led, stand_in):
    src = led.put_source("A popular page", "doc://popular", L)
    chunk = led.derive("chunk", "A popular page", [src], "chunk@1")
    n = answer_spans.ERASE_LISTED + 5
    ids = led.derive_many([{"kind": "answer", "payload": f"answer {i}", "inputs": [chunk], "transform": "agent@1",
                            "meta": {"question": f"q{i}", "answer": f"a{i}"}} for i in range(n)])
    sink = langfuse(stand_in.url)
    h = hook(led, sink, from_start=False)
    led.erase(uri="doc://popular", reason="takedown")
    settle(led)
    (event,) = led.events(ops=("erase",))
    assert len(event["detail"]["answers"]) == answer_spans.ERASE_LISTED       # the log's list is cut short
    assert sorted(answer_spans.erased_answers(led, [event])) == sorted(ids)
    drain(h, led)
    first, second = [json.loads(d["body"])["traceIds"] for d in stand_in.deletes()]   # Langfuse takes 1,000 a call
    assert len(first) == 1000 and len(second) == 5 and sorted(first + second) == sorted(i[:32] for i in ids)


def test_answers_written_in_a_batch_are_sent(led, stand_in):
    src = led.put_source("Batch page", "doc://batch", L)
    chunk = led.derive("chunk", "Batch page", [src], "chunk@1")
    sink = langfuse(stand_in.url)
    h = hook(led, sink, from_start=False)
    ids = led.derive_many([{"kind": "answer", "payload": "x", "inputs": [chunk], "transform": "t@1",
                            "meta": {"question": "q", "answer": "a", "answered_at": "2026-10-04T10:00:00+00:00"}},
                           {"kind": "chunk", "payload": "y", "inputs": [src], "transform": "chunk@1"}])
    drain(h, led)
    assert {s["trace"] for s in stand_in.exported()} == {ids[0][:32]}


def test_a_receipt_written_by_hand_in_another_shape_is_still_sent(led, stand_in):
    """AK-1: a round that raised would be retried as an outage for good, every later answer behind it. A library caller's
    `derive_many` may put anything in an answer's meta (the API's routes refuse these keys)."""
    src = led.put_source("A page", "doc://hand", L)
    chunk = led.derive("chunk", "A page", [src], "chunk@1")
    sink = langfuse(stand_in.url)
    h = hook(led, sink, from_start=False)
    odd, naive, fine = led.derive_many([
        {"kind": "answer", "payload": "odd", "inputs": [chunk], "transform": "t@1",
         "meta": {"question": {"q": 1}, "answer": ["a"], "asked_by": 7, "answered_at": "yesterday", "grounding": "yes",
                  "egress_violation": "abc"}},
        {"kind": "answer", "payload": "naive", "inputs": [chunk], "transform": "t@1",
         "meta": {"question": "q", "answer": "a", "answered_at": "2026-10-04T10:00:00"}},
        {"kind": "answer", "payload": "fine", "inputs": [chunk], "transform": "t@1",
         "meta": {"question": "q", "answer": "a", "grounding": {"score": 0.5, "grounded": False, "method": "lexical"}}}])
    assert drain(h, led) >= 1
    by_trace = {s["trace"]: s for s in stand_in.exported() if s["name"] == "receiptdb.answer"}
    assert set(by_trace) == {odd[:32], naive[:32], fine[:32]}
    created = led.conn.execute("SELECT created_at FROM records WHERE id = %s", (odd,)).fetchone()["created_at"]
    assert by_trace[odd[:32]]["start"] == answer_spans.nanos(created)              # an unreadable answered_at: created_at
    assert by_trace[odd[:32]]["attrs"]["input.value"] == '{"q": 1}' and by_trace[odd[:32]]["attrs"]["user.id"] == "7"
    assert "receiptdb.grounding.score" not in by_trace[odd[:32]]["attrs"]           # a grounding that isn't a verdict
    assert "receiptdb.egress_violation" not in by_trace[odd[:32]]["attrs"]
    assert by_trace[naive[:32]]["start"] == answer_spans.nanos(datetime(2026, 10, 4, 10, tzinfo=timezone.utc))  # naive: UTC
    assert by_trace[fine[:32]]["attrs"]["receiptdb.grounding.score"] == 0.5


# ------------------------------------------------------------------------------------------ delivery

def test_a_tool_that_is_down_is_retried_and_one_that_refuses_an_answer_dead_letters_it(led):
    down = StandIn(503)
    try:
        sink = langfuse(down.url)
        h = hook(led, sink)
        _, _, aid = answered(led)
        settle(led)
        assert deliver(h, led).outcome == "failed"
        cursor = led.conn.execute("SELECT value FROM settings WHERE key = %s", (sink.cursor_key,)).fetchone()["value"]
        down.status = 200
        assert deliver(h, led).outcome == "sent" and {s["trace"] for s in down.exported()} == {aid[:32]}
        assert led.conn.execute("SELECT value FROM settings WHERE key = %s", (sink.cursor_key,)).fetchone()["value"] != cursor
        # A refusal as content (400) of one answer, with another accepted beside it: that one is set aside.
        _, _, bad = answered(led, question="bad")
        _, _, good = answered(led, question="good", text="Other")
        down.status = lambda req: 400 if req["method"] == "POST" and bad[:32] in {s["trace"] for s in decode(req["body"])} else 200
        h.max_attempts = 1
        settle(led)
        assert deliver(h, led).outcome == "failed"   # refused, with nothing yet to show it was for its content: it heads the feed
        drain(h, led)                                 # retried alone; `good`, the probe after it, is accepted: the evidence (AK-2)
        assert [d["state"] for d in webhooks.dead_letters(led, sink.cursor_key)] == ["dead"]
        assert good[:32] in {s["trace"] for s in down.exported()}
    finally:
        down.close()


def test_events_that_send_nothing_are_not_a_refusals_evidence(led):
    """AK-2: a chunk's `derive` passes without a request, so it can't show the tool accepts others. A tool refusing every
    answer is an outage, not one dead letter per answer; the probe after a refused head is the next answer."""
    refusing = StandIn(400)
    try:
        sink = langfuse(refusing.url)
        h = hook(led, sink)
        src = led.put_source("A page", "doc://p", L)                           # events around the answer: no requests
        chunk = led.derive("chunk", "A page", [src], "chunk@1")
        first = led.record_answer("q1", "a1", [chunk], "agent@1")
        led.derive("chunk", "Another page", [src], "chunk@1")
        settle(led)
        assert deliver(h, led).outcome == "failed"                              # refused with nothing to prove it content
        (row,) = webhooks.dead_letters(led, sink.cursor_key)
        assert (row["event_id"], row["evidence"], row["state"]) == (led.events(ops=("derive",))[1]["id"], False, "pending")
        assert [r["method"] for r in refusing.requests] == ["POST", "POST"]       # the one answer, tried twice
        assert all(first[:32] in {s["trace"] for s in decode(r["body"])} for r in refusing.requests)
        # The probe for the refused head is the next *answer*, not the chunk between them: accepted, it is the evidence.
        led.derive("chunk", "A third page", [src], "chunk@1")
        second = led.record_answer("q2", "a2", [chunk], "agent@1")
        refusing.status = lambda req: 400 if first[:32] in {s["trace"] for s in decode(req["body"])} else 200
        h.max_attempts = 1
        drain(h, led)
        assert [(d["state"], d["evidence"]) for d in webhooks.dead_letters(led, sink.cursor_key)] == [("dead", True)]
        assert {s["trace"] for s in refusing.exported() if s["name"] == "receiptdb.answer"} >= {second[:32]}
        assert all(len(decode(r["body"])) in (2, 4) for r in refusing.requests)   # every request carried an answer
    finally:
        refusing.close()


def test_a_partial_success_is_a_success_that_is_logged(led, stand_in, caplog):
    """AK-3: an OTLP 200 may say it rejected spans (as the SIEM's OTLP sink reads it): accepted, and the log says so."""
    sink = langfuse(stand_in.url)
    h = hook(led, sink)
    stand_in.reply = (json.dumps({"partialSuccess": {"rejectedSpans": 1, "errorMessage": "too long"}}).encode(),
                      "application/json")
    answered(led)
    with caplog.at_level("WARNING", logger="receiptdb.answer_spans"):
        assert drain(h, led) >= 1
    assert "langfuse dropped 1 of 2 spans: too long" in caplog.text
    assert webhooks.dead_letters(led, sink.cursor_key) == []
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceResponse
    reply = ExportTraceServiceResponse()
    reply.partial_success.rejected_spans, reply.partial_success.error_message = 2, "dropped"
    stand_in.reply = (reply.SerializeToString(), "application/x-protobuf")       # Phoenix answers in protobuf
    answered(led, text="Other")
    with caplog.at_level("WARNING", logger="receiptdb.answer_spans"):
        drain(h, led)
    assert "langfuse dropped 2 of 2 spans: dropped" in caplog.text


def test_phoenix_names_its_project_and_a_missing_trace_is_nothing_to_delete(stand_in):
    stand_in.status = lambda req: 404 if req["method"] == "DELETE" else 200
    sink = answer_spans.PhoenixSink("phoenix", stand_in.url, api_key="k", project="rag")
    assert sink.delete(["0" * 32, "1" * 32]) == (200, "")
    assert [d["path"] for d in stand_in.deletes()] == ["/v1/traces/" + "0" * 32, "/v1/traces/" + "1" * 32]
    assert stand_in.deletes()[0]["headers"]["authorization"] == "Bearer k"
    assert stand_in.deletes()[0]["headers"]["x-project-name"] == "rag"
    stand_in.status = 500
    assert sink.delete(["0" * 32])[0] == 500


# ------------------------------------------------------------------------------------------ configuration and the server

def test_configuration_is_checked(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_LANGFUSE_URL", "langfuse:3000")
    report = config.check()
    assert any("RECEIPTDB_LANGFUSE_URL: http://" in e for e in report.errors)
    assert any("needs RECEIPTDB_LANGFUSE_PUBLIC_KEY" in e for e in report.errors)
    with pytest.raises(ValueError):
        answer_spans.sinks_from_env()
    monkeypatch.setenv("RECEIPTDB_LANGFUSE_URL", "http://langfuse:3000")
    monkeypatch.setenv("RECEIPTDB_LANGFUSE_PUBLIC_KEY", "pk")
    monkeypatch.setenv("RECEIPTDB_LANGFUSE_SECRET_KEY", "sk")
    monkeypatch.setenv("RECEIPTDB_PHOENIX_URL", "http://phoenix:6006")
    monkeypatch.setenv("RECEIPTDB_ANSWER_SPANS_CONTENT", "all")
    lf, px = answer_spans.sinks_from_env()
    assert (lf.name, px.name, px.project, lf.content, lf.erase) == ("langfuse", "phoenix", "receiptdb", "all", True)
    assert "sk" not in repr(lf) and not config.check().errors


def test_the_server_exports_its_answers_and_reports_the_sink(led, stand_in, monkeypatch):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    monkeypatch.setenv("RECEIPTDB_LANGFUSE_URL", stand_in.url)
    monkeypatch.setenv("RECEIPTDB_LANGFUSE_PUBLIC_KEY", "pk-lf-test")
    monkeypatch.setenv("RECEIPTDB_LANGFUSE_SECRET_KEY", "sk-lf-test")
    H = {"Authorization": "Bearer k"}
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as c:
        # No wait for the sink's first round: its cursor is where the feed was at the start (G-38).
        src = c.post("/v1/sources", headers=H, json={"uri": "doc://s", "text": "The window is 30 days.", "labels": L}).json()["id"]
        aid = c.post("/v1/answers", headers=H, json={"question": "How long?", "answer": "30 days.", "inputs": [src],
                                                     "transform": "agent@1", "asked_by": "ann"}).json()["id"]
        deadline = time.monotonic() + 30
        while aid[:32] not in {s["trace"] for s in stand_in.exported()} and time.monotonic() < deadline:
            time.sleep(0.2)
        assert aid[:32] in {s["trace"] for s in stand_in.exported()}
        st = c.get("/v1/status", headers=H).json()
        assert st["answer_spans"]["langfuse"]["url"] == stand_in.url and st["answer_spans"]["langfuse"]["running"]
        assert "langfuse" in st["queues"]["answer_spans"]


def test_the_dead_letter_command_takes_the_span_sinks(led, capsys):
    from receiptdb.cli import dead_letters_command
    webhooks.start_cursor(led, from_start=True, cursor_key="spans:phoenix")
    led.conn.execute("INSERT INTO events (op, detail) VALUES ('derive', '{}') RETURNING id")
    eid = led.conn.execute("SELECT max(id) AS i FROM events").fetchone()["i"]
    led.conn.execute("""INSERT INTO webhook_dead_letters (cursor_key, event_id, attempts, evidence, dead_at)
                        VALUES ('spans:phoenix', %s, 5, true, now())""", (eid,))
    dead_letters_command(led, Namespace(sink="phoenix", replay="all", discard=None, add=None, json=False))
    assert "1 dead letter will be sent again by the answer-span sink phoenix" in capsys.readouterr().out


# ------------------------------------------------------------------------------------------ live tools

@pytest.mark.skipif(not PHOENIX, reason="no Phoenix; `make test` starts one (RECEIPTDB_TEST_PHOENIX_URL)")
def test_phoenix_shows_the_answer_and_its_records_and_an_erasure_deletes_them(led):
    project = "receiptdb-test-" + uuid.uuid4().hex[:8]
    sink = answer_spans.PhoenixSink("phoenix", PHOENIX, api_key=PHOENIX_KEY, project=project)
    h = hook(led, sink)
    _, chunk, aid = answered(led)
    drain(h, led)
    auth = {"authorization": f"Bearer {PHOENIX_KEY}"}

    def spans():
        r = httpx.get(f"{PHOENIX}/v1/projects/{project}/spans", headers=auth, params={"limit": 100})
        return r.json()["data"] if r.status_code == 200 else []
    deadline = time.monotonic() + 30
    while len(spans()) < 2 and time.monotonic() < deadline:
        time.sleep(0.5)
    by_name = {s["name"]: s for s in spans()}
    root, retrieval = by_name["receiptdb.answer"], by_name["receiptdb.retrieval"]
    assert root["context"]["trace_id"] == aid[:32] and retrieval["parent_id"] == aid[32:48]
    assert root["span_kind"] == "CHAIN" and retrieval["span_kind"] == "RETRIEVER"
    assert root["attributes"]["output.value"] == "30 days." and root["attributes"]["user.id"] == "ann"
    assert retrieval["attributes"]["retrieval.documents.0.document.id"] == chunk   # Phoenix's document list
    led.conn.execute("UPDATE settings SET value = '0' WHERE key = %s", (sink.cursor_key,))
    drain(h, led)                                                             # sent again: still two spans
    time.sleep(1)
    assert len(spans()) == 2
    led.erase(subject="user:ann", reason="DSR 1")                             # the asker's erasure
    drain(h, led)
    deadline = time.monotonic() + 30
    while spans() and time.monotonic() < deadline:
        time.sleep(0.5)
    assert spans() == []


@pytest.mark.skipif(not LANGFUSE, reason="no Langfuse (RECEIPTDB_TEST_LANGFUSE_URL; docs/ops/integrations.md)")
def test_langfuse_shows_the_answer_and_its_records_and_an_erasure_deletes_them(led):
    sink = answer_spans.LangfuseSink("langfuse", LANGFUSE, public_key=LANGFUSE_KEYS[0], secret_key=LANGFUSE_KEYS[1])
    h = hook(led, sink)
    _, chunk, aid = answered(led, question=f"How long? {uuid.uuid4().hex[:6]}")
    drain(h, led)

    def observations():
        r = httpx.get(f"{LANGFUSE}/api/public/v2/observations", auth=LANGFUSE_KEYS,
                      params={"traceId": aid[:32], "fields": "core,basic,io,metadata"})
        return r.json().get("data") or []
    deadline = time.monotonic() + 120
    while len(observations()) < 2 and time.monotonic() < deadline:
        time.sleep(2)
    by_name = {o["name"]: o for o in observations()}
    root, retrieval = by_name["receiptdb.answer"], by_name["receiptdb.retrieval"]
    assert root["type"] == "CHAIN" and retrieval["type"] == "RETRIEVER" and root["isRootObservation"]
    assert root["output"] == "30 days." and root["userId"] == "ann" and retrieval["parentObservationId"] == aid[32:48]
    assert retrieval["metadata"]["attributes.retrieval.documents.0.document.id"] == chunk
    led.erase(subject="user:ann", reason="DSR 1")
    drain(h, led)
    deadline = time.monotonic() + 240                                          # Langfuse's worker deletes later
    while observations() and time.monotonic() < deadline:
        time.sleep(5)
    assert observations() == []
