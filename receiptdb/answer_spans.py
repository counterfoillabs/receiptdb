"""Answer receipts as OpenTelemetry spans, for LLM observability tools (roadmap M3-07): self-hosted Langfuse and Arize
Phoenix, from the default schema, by the deployment. ``pip install 'receiptdb[otel]'`` and

    RECEIPTDB_LANGFUSE_URL=http://langfuse:3000          # Langfuse's base URL
    RECEIPTDB_LANGFUSE_PUBLIC_KEY=pk-lf-...               # a project's API keys
    RECEIPTDB_LANGFUSE_SECRET_KEY=sk-lf-...
    RECEIPTDB_PHOENIX_URL=http://phoenix:6006             # Phoenix's base URL
    RECEIPTDB_PHOENIX_API_KEY=...                         # optional: with Phoenix's authentication on
    RECEIPTDB_PHOENIX_PROJECT=receiptdb                   # the Phoenix project (default receiptdb)
    RECEIPTDB_ANSWER_SPANS_CONTENT=unrestricted           # unrestricted (default), all, or off
    RECEIPTDB_ANSWER_SPANS_ERASE=on                       # delete an erased answer's trace (default on)
    RECEIPTDB_ANSWER_SPANS_FROM=start                     # optional: also the answers recorded before (default: from now)

Each answer recorded in the default schema (`Ledger.record_answer`: the API, `receipt ask`, the MCP server, the
integrations) is one trace of two spans, sent as OTLP over HTTP in protobuf (the one encoding both accept):

- `receiptdb.answer`, the root (OpenInference CHAIN, Langfuse `chain`): the answer's ID, transform, destination, the
  grounding verdict, and, when its labels allow (below), the question as `input.value`, the answer as `output.value`
  and the asker as `user.id`;
- `receiptdb.retrieval`, its child (RETRIEVER, `retriever`): the records the answer was built from, as OpenInference's
  documents (`retrieval.documents.<i>.document.id` and their kind), never their content.

The trace ID is the first 32 hex characters of the answer's ID, and the spans' IDs the next 16 and the 16 after: an
answer is found by its ID in either tool, a re-sent batch writes the same spans, and an erasure knows which trace to
delete without a stored mapping. Both spans are at `answered_at`, with no duration (the receipt records when, not how
long).

Content. `unrestricted` (the default) sends the question, the answer and the asker only for an active answer anyone
may read (no readers clause) whose egress labels allow the sink as a destination (`langfuse`, `phoenix`: label
documents `--egress local,langfuse` to allow it); `all` drops the readers condition; `off` sends no text (the IDs and
the receipt's own facts: transform, destination, the grounding verdict). Egress labels always apply: they are the rule
for what leaves.

A receipt a library caller wrote by hand (`derive_many` with kind `answer`, as the API's routes never allow) may carry
metadata in another shape: the spans take what fits and fall back for the rest (`created_at` for an unreadable
`answered_at`), since a round that raised would be retried as an outage for good, with every later answer behind it
(review AK-1).

Erasure (RECEIPTDB_ANSWER_SPANS_ERASE, on by default): an `erase` event deletes the traces of the answers it erased
(Langfuse: `DELETE /api/public/traces`, at most 1,000 IDs a call, deleted asynchronously by its worker; Phoenix:
`DELETE /v1/traces/<trace ID>`, a 404 being nothing to delete).

A deletion the tool refuses as content (a key without the right, say) is an erasure not applied there: the erase
event is dead-lettered on its own, `/v1/status` counts it (`erasures_refused`), as does
`receiptdb_answer_spans_erasures_refused`, and `receipt verify-erasure` reports it against the certificate, whose
scope names the tools that delete traces after the commit (`traces`, "pending"). A tool that is down is retried
forever (AY-10); so is a key without the right to delete (403), but a streak of 401, 403, 404 or 410 counts the erase
events behind it as refused too, and `verify-erasure` reports it as a problem (BK-1).

Each sink is a webhook round (ADR-0028 point 7), like the SIEM sinks: the same lock, cursor (`spans:<sink>`), backoff,
bisection and dead letters, so delivery is at least once, in feed order, and an answer erased before its round reads
it is never sent.
"""

from __future__ import annotations

import base64
import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Callable
from urllib.parse import quote, urlsplit

from psycopg import sql

from . import _version, config, migrate
from .labels import may_send
from .ledger import SEALED_META_KEYS, Ledger, plural
from .webhooks import HTTP_TIMEOUT, Target, Webhook, public_url, start_cursor

try:
    from . import metrics as _metrics
except ImportError:  # prometheus_client not installed
    _metrics = None

log = logging.getLogger("receiptdb.answer_spans")
SINKS = ("langfuse", "phoenix")
OPS = ("derive", "derive_batch", "erase")
CONTENT = ("unrestricted", "all", "off")
ERASE_LISTED = 1000          # answers an erase event lists (Ledger._erase_log); a list that long may be cut short
LANGFUSE_DELETE_BATCH = 1000  # the most trace IDs Langfuse's DELETE /api/public/traces takes


def cursor_key(sink: str) -> str:
    """A sink's cursor key in the schema's `settings` (its state is `<key>:state`, the dead letters' `cursor_key`)."""
    return f"spans:{sink}"


def trace_ids(answer_id: str) -> tuple[str, str, str]:
    """An answer's trace ID and its two spans' IDs (hex), from its ID: a SHA-256 in hex, 64 characters."""
    return answer_id[:32], answer_id[32:48], answer_id[48:64]


# ------------------------------------------------------------------------------------------ the spans

@dataclass
class Answer:
    """An answer as the spans carry it, read from the ledger (`read_answers`)."""
    id: str
    at: datetime                              # answered_at (aware)
    transform: str
    inputs: list[tuple[str, str]]             # (record ID, kind)
    meta: dict
    status: str
    unrestricted: bool                        # no readers clause
    egress: list
    unopened: bool = False                    # its sealed question or answer can't be opened now (M5-53)


def read_answers(led: Ledger, ids: list[str]) -> list[Answer]:
    """The answers among `ids` that a sink still sends: not erased, not held for an erasure. Sealed content is opened
    with the ledger's codec, when it has one; a sealed question or answer that can't be opened (a key not in the key
    store, a value that doesn't decrypt) is left out of `meta`, the answer marked `unopened`, never the marker in its
    place (M5-53)."""
    if not ids:
        return []
    rows = led.conn.execute(
        """SELECT id, status, meta, acl, egress, transform, created_at FROM records
           WHERE id = ANY(%s) AND kind = 'answer' AND status NOT IN ('erased', 'held')""", (list(ids),)).fetchall()
    if not rows:
        return []
    inputs: dict[str, list] = {}
    for e in led.conn.execute("""SELECT e.child, e.parent, r.kind FROM edges e JOIN records r ON r.id = e.parent
                                 WHERE e.child = ANY(%s) ORDER BY e.child, e.parent""", ([r["id"] for r in rows],)):
        inputs.setdefault(e["child"], []).append((e["parent"], e["kind"]))
    order = {rid: i for i, rid in enumerate(ids)}
    out = []
    for r in sorted(rows, key=lambda r: order[r["id"]]):
        stored = r["meta"] if isinstance(r["meta"], dict) else {}
        r = led._open_row(r)
        meta = r["meta"] if isinstance(r["meta"], dict) else {}
        unopened = [k for k in SEALED_META_KEYS if led._unopened(stored.get(k), meta.get(k))]
        meta = {k: v for k, v in meta.items() if k not in unopened}
        out.append(Answer(r["id"], answered_at(meta, r["created_at"]), r["transform"],
                          inputs.get(r["id"], []), meta, r["status"], not r["acl"], r["egress"] or [],
                          unopened=bool(unopened)))
    return out


def answered_at(meta: dict, created_at: datetime) -> datetime:
    """When the answer was given: `meta.answered_at` (`record_answer` writes the database's clock there), or the
    record's `created_at` when a library caller wrote something else, so that a receipt is always sent (AK-1)."""
    v = meta.get("answered_at")
    if isinstance(v, str):
        try:
            at = datetime.fromisoformat(v)
        except ValueError:
            return created_at
        return at if at.tzinfo is not None else at.replace(tzinfo=timezone.utc)
    return created_at


def shows_content(a: Answer, sink: str, content: str) -> bool:
    """Whether the spans carry the answer's question, text and asker (the module's "Content")."""
    if content == "off" or a.status != "active" or a.unopened:  # no content to carry: never the marker as it (M5-53)
        return False
    if not may_send(tuple(tuple(c) for c in a.egress), sink):
        return False
    return content == "all" or a.unrestricted


_EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def nanos(at: datetime) -> int:
    """An aware datetime as OTLP's Unix nanoseconds, exact to the microsecond the database keeps."""
    return (at - _EPOCH) // timedelta(microseconds=1) * 1000


def _value(v):
    from opentelemetry.proto.common.v1.common_pb2 import AnyValue, ArrayValue
    if isinstance(v, bool):
        return AnyValue(bool_value=v)
    if isinstance(v, int):
        return AnyValue(int_value=v)
    if isinstance(v, float):
        return AnyValue(double_value=v)
    if isinstance(v, (list, tuple)):
        return AnyValue(array_value=ArrayValue(values=[_value(x) for x in v]))
    if isinstance(v, dict):
        return AnyValue(string_value=json.dumps(v, default=str))
    return AnyValue(string_value=str(v))


def _attrs(d: dict) -> list:
    from opentelemetry.proto.common.v1.common_pb2 import KeyValue
    return [KeyValue(key=k, value=_value(v)) for k, v in d.items() if v is not None]


def span_attributes(a: Answer, with_content: bool) -> tuple[dict, dict]:
    """The two spans' attributes: OpenInference's names (Phoenix reads them; Langfuse maps the span kind and input and
    output from them) and Langfuse's own observation type, with `receiptdb.*` for what neither names."""
    grounding = a.meta.get("grounding")
    violation = a.meta.get("egress_violation")
    root = {"openinference.span.kind": "CHAIN", "langfuse.observation.type": "chain",
            "langfuse.trace.name": "receiptdb.answer",
            "receiptdb.answer.id": a.id, "receiptdb.transform": a.transform,
            "receiptdb.destination": a.meta.get("destination"),
            "receiptdb.inputs": [rid for rid, _ in a.inputs],
            "receiptdb.content": with_content}
    if isinstance(grounding, dict) and grounding:  # `Ledger.store_grounding` writes a dict; a hand-written one may not
        root.update({"receiptdb.grounding.score": grounding.get("score"),
                     "receiptdb.grounding.grounded": grounding.get("grounded"),
                     "receiptdb.grounding.method": grounding.get("method")})
    if isinstance(violation, list) and violation:
        root["receiptdb.egress_violation"] = [str(v) for v in violation]
    retrieval = {"openinference.span.kind": "RETRIEVER", "langfuse.observation.type": "retriever",
                 "receiptdb.answer.id": a.id, "receiptdb.inputs": [rid for rid, _ in a.inputs]}
    for i, (rid, kind) in enumerate(a.inputs):
        retrieval[f"retrieval.documents.{i}.document.id"] = rid
        retrieval[f"retrieval.documents.{i}.document.metadata"] = json.dumps({"kind": kind})
    if with_content:
        question = _text(a.meta.get("question"))
        root.update({"input.value": question, "input.mime_type": "text/plain",
                     "output.value": _text(a.meta.get("answer")), "output.mime_type": "text/plain",
                     "user.id": _text(a.meta.get("asked_by"))})
        retrieval.update({"input.value": question, "input.mime_type": "text/plain"})
    return root, retrieval


def _text(v) -> str | None:
    """A text attribute (OpenInference's `input.value`, `user.id`): the string, or JSON for a hand-written other shape."""
    return v if v is None or isinstance(v, str) else json.dumps(v, default=str)


def export_request(answers: list[Answer], sink: str, content: str, resource: dict | None = None) -> bytes:
    """An OTLP ExportTraceServiceRequest, serialized: the two spans of each answer."""
    from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
    from opentelemetry.proto.common.v1.common_pb2 import InstrumentationScope
    from opentelemetry.proto.resource.v1.resource_pb2 import Resource
    from opentelemetry.proto.trace.v1.trace_pb2 import ResourceSpans, ScopeSpans, Span, Status
    spans = []
    for a in answers:
        trace_id, root_id, retrieval_id = (bytes.fromhex(x) for x in trace_ids(a.id))
        at = nanos(a.at)
        root, retrieval = span_attributes(a, shows_content(a, sink, content))
        ok = Status(code=Status.STATUS_CODE_OK)
        spans.append(Span(trace_id=trace_id, span_id=root_id, name="receiptdb.answer", kind=Span.SPAN_KIND_INTERNAL,
                          start_time_unix_nano=at, end_time_unix_nano=at, attributes=_attrs(root), status=ok))
        spans.append(Span(trace_id=trace_id, span_id=retrieval_id, parent_span_id=root_id, name="receiptdb.retrieval",
                          kind=Span.SPAN_KIND_INTERNAL, start_time_unix_nano=at, end_time_unix_nano=at,
                          attributes=_attrs(retrieval), status=ok))
    res = Resource(attributes=_attrs({"service.name": "receiptdb", "service.version": _version.__version__,
                                      **(resource or {})}))
    scope = InstrumentationScope(name="receiptdb.answer_spans", version=_version.__version__)
    return ExportTraceServiceRequest(resource_spans=[ResourceSpans(
        resource=res, scope_spans=[ScopeSpans(scope=scope, spans=spans)])]).SerializeToString()


# ------------------------------------------------------------------------------------------ the sinks

def _first_line(text: str) -> str:
    return (text.strip().splitlines() or [""])[0][:200]


@dataclass
class Sink:
    """One tool. `export(answers)` and `delete(trace IDs)` return (status, the answer's first line) as a webhook
    sender does, and raise when no answer came."""
    name: str
    url: str
    content: str = "unrestricted"
    erase: bool = True
    http: object = field(default=None, repr=False)

    @property
    def cursor_key(self) -> str:
        return cursor_key(self.name)

    def _client(self):
        if self.http is None:
            import httpx  # the server extra's, imported when a sink is made
            self.http = httpx.Client(timeout=HTTP_TIMEOUT, follow_redirects=False)
        return self.http

    def observe(self, tenant: str, outcome: str, n: int = 1) -> None:
        if _metrics is not None:
            _metrics.observe_answer_spans(self.name, outcome, n)

    def headers(self) -> dict:
        return {}

    @property
    def traces_url(self) -> str:
        raise NotImplementedError

    def export(self, answers: list[Answer]) -> tuple[int, str]:
        from .outbound import call  # the answer's first 64 KiB at most, within a deadline (GB-16)
        r = call(self._client(), "POST", self.traces_url, truncate=True,
                 content=export_request(answers, self.name, self.content, self.resource()),
                 headers={**self.headers(), "content-type": "application/x-protobuf"})
        if 200 <= r.status_code < 300:  # a partial success is a success: the tool says what it dropped (as the SIEM's OTLP)
            rejected, why = _partial_success(r)
            if rejected:
                log.warning("%s dropped %s of %d spans: %s", self.name, rejected, 2 * len(answers), why)
        return r.status_code, _first_line(r.text or "")

    def resource(self) -> dict:
        return {}

    def delete(self, traces: list[str]) -> tuple[int, str]:
        raise NotImplementedError


@dataclass
class LangfuseSink(Sink):
    """Langfuse (v4): OTLP at `/api/public/otel/v1/traces` with the project's keys as Basic auth and
    `x-langfuse-ingestion-version: 4` (ingested directly, not through the dual-write pipeline, which shows a trace
    minutes later); traces deleted by `DELETE /api/public/traces`, which answers 200 for an unknown ID too."""
    public_key: str = ""
    secret_key: str = field(default="", repr=False)

    @property
    def base(self) -> str:
        return self.url.rstrip("/")

    @property
    def traces_url(self) -> str:
        return self.base + "/api/public/otel/v1/traces"

    def headers(self) -> dict:
        token = base64.b64encode(f"{self.public_key}:{self.secret_key}".encode()).decode()
        return {"authorization": f"Basic {token}", "x-langfuse-ingestion-version": "4"}

    def delete(self, traces: list[str]) -> tuple[int, str]:
        for i in range(0, len(traces), LANGFUSE_DELETE_BATCH):
            from .outbound import call  # GB-16
            r = call(self._client(), "DELETE", self.base + "/api/public/traces", truncate=True,
                     content=json.dumps({"traceIds": traces[i:i + LANGFUSE_DELETE_BATCH]}),
                     headers={**self.headers(), "content-type": "application/json"})
            if not 200 <= r.status_code < 300:
                return r.status_code, _first_line(r.text or "")
        return 200, ""


@dataclass
class PhoenixSink(Sink):
    """Arize Phoenix: OTLP at `/v1/traces` (protobuf only), the project named by `x-project-name` and the resource's
    `openinference.project.name`, a bearer API key when its authentication is on; a trace deleted by
    `DELETE /v1/traces/<OpenTelemetry trace ID>`, 404 when Phoenix holds none."""
    api_key: str | None = field(default=None, repr=False)
    project: str = "receiptdb"

    @property
    def base(self) -> str:
        return self.url.rstrip("/")

    @property
    def traces_url(self) -> str:
        return self.base + "/v1/traces"

    def headers(self) -> dict:
        h = {"x-project-name": self.project}
        if self.api_key:
            h["authorization"] = f"Bearer {self.api_key}"
        return h

    def resource(self) -> dict:
        return {"openinference.project.name": self.project}

    def delete(self, traces: list[str]) -> tuple[int, str]:
        for t in traces:
            from .outbound import call  # GB-16
            r = call(self._client(), "DELETE", f"{self.base}/v1/traces/{quote(t)}", truncate=True,
                     headers=self.headers())
            if r.status_code != 404 and not 200 <= r.status_code < 300:  # 404: nothing there to delete
                return r.status_code, _first_line(r.text or "")
        return 200, ""


def _partial_success(r) -> tuple[int, str]:
    """What an OTLP success says it rejected: the ExportTraceServiceResponse as protobuf (Phoenix answers in the
    request's encoding) or as JSON (`partialSuccess.rejectedSpans`); (0, "") for a body that is neither."""
    try:
        if "protobuf" in (r.headers.get("content-type") or ""):
            from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceResponse
            p = ExportTraceServiceResponse.FromString(r.content).partial_success
            return int(p.rejected_spans), p.error_message
        partial = ((r.json() or {}).get("partialSuccess") or {}) if r.content else {}
        return int(partial.get("rejectedSpans") or 0), str(partial.get("errorMessage") or "")
    except Exception:  # noqa: BLE001 - not the OTLP response: nothing to report
        return 0, ""


def config_errors(v: dict) -> list[str]:
    """What `receipt config check` says about these settings (`v`: the parsed environment)."""
    errors = []
    for name in ("RECEIPTDB_LANGFUSE_URL", "RECEIPTDB_PHOENIX_URL"):
        url = v.get(name)
        if url:
            u = urlsplit(url)
            if u.scheme not in ("http", "https") or not u.hostname:
                errors.append(f"{name}: http:// or https:// and a host, not {public_url(url)!r}")
    if v.get("RECEIPTDB_LANGFUSE_URL") and not (v.get("RECEIPTDB_LANGFUSE_PUBLIC_KEY") and v.get("RECEIPTDB_LANGFUSE_SECRET_KEY")):
        errors.append("RECEIPTDB_LANGFUSE_URL needs RECEIPTDB_LANGFUSE_PUBLIC_KEY and _SECRET_KEY: a project's API keys")
    return errors


def sinks_from_env() -> list[Sink]:
    """The sinks the environment configures; ValueError for a combination that doesn't work (the server doesn't
    start), and RuntimeError without the OpenTelemetry packages."""
    names = ("RECEIPTDB_LANGFUSE_URL", "RECEIPTDB_LANGFUSE_PUBLIC_KEY", "RECEIPTDB_LANGFUSE_SECRET_KEY",
             "RECEIPTDB_PHOENIX_URL")
    v = {n: config.get(n) for n in names}
    errors = config_errors(v)
    if errors:
        raise ValueError("; ".join(errors))
    common = {"content": config.get("RECEIPTDB_ANSWER_SPANS_CONTENT"), "erase": config.get("RECEIPTDB_ANSWER_SPANS_ERASE")}
    sinks: list[Sink] = []
    if v["RECEIPTDB_LANGFUSE_URL"]:
        sinks.append(LangfuseSink("langfuse", v["RECEIPTDB_LANGFUSE_URL"], public_key=v["RECEIPTDB_LANGFUSE_PUBLIC_KEY"],
                                  secret_key=v["RECEIPTDB_LANGFUSE_SECRET_KEY"], **common))
    if v["RECEIPTDB_PHOENIX_URL"]:
        sinks.append(PhoenixSink("phoenix", v["RECEIPTDB_PHOENIX_URL"], api_key=config.get("RECEIPTDB_PHOENIX_API_KEY"),
                                 project=config.get("RECEIPTDB_PHOENIX_PROJECT"), **common))
    if sinks:
        try:
            import opentelemetry.proto.collector.trace.v1.trace_service_pb2  # noqa: F401
        except ImportError as e:
            raise RuntimeError("exporting answers as spans needs the OpenTelemetry packages: "
                               "pip install 'receiptdb[otel]'") from e
    return sinks


# ------------------------------------------------------------------------------------------ the round's sender

def concerns(event: dict) -> bool:
    """Whether a feed event is one a sink's round makes a request for: a `derive` of an answer, a `derive_batch` with
    answers among its kinds, an `erase` listing answers. The round passes the others (chunks, relabels, the rest of
    the log) without a request, so they are never the evidence that a refused answer was refused for its content
    (`Target.filter`, review AK-2)."""
    d = event.get("detail") or {}
    if event["op"] == "derive":
        return d.get("kind") == "answer" and bool(event.get("record_id"))
    if event["op"] == "derive_batch":
        return bool((d.get("kinds") or {}).get("answer"))
    return event["op"] == "erase" and bool(d.get("answers"))


def answers_of(led: Ledger, events: list[dict]) -> list[str]:
    """The answers the `derive` and `derive_batch` events among `events` recorded, in feed order."""
    ids: list[str] = []
    batches: list[str] = []
    for e in events:
        d = e.get("detail") or {}
        if e["op"] == "derive" and d.get("kind") == "answer" and e.get("record_id"):
            ids.append(e["record_id"])
        elif e["op"] == "derive_batch" and (d.get("kinds") or {}).get("answer"):
            batches += [r for r in d.get("records") or [] if isinstance(r, str)]
    if batches:
        found = {r["id"] for r in led.conn.execute("SELECT id FROM records WHERE id = ANY(%s) AND kind = 'answer'",
                                                   (batches,))}
        ids += [r for r in batches if r in found]
    return ids


def erased_answers(led: Ledger, events: list[dict]) -> list[str]:
    """The answers the `erase` events among `events` erased. The event lists at most ERASE_LISTED; a list that long is
    completed from the records: those erased in the same transaction carry the event's time as their status change
    (both are its `now()`)."""
    ids: list[str] = []
    for e in events:
        if e["op"] != "erase":
            continue
        listed = [a for a in (e.get("detail") or {}).get("answers") or [] if isinstance(a, str)]
        if len(listed) >= ERASE_LISTED:
            listed = [r["id"] for r in led.conn.execute(
                """SELECT id FROM records WHERE kind = 'answer' AND status = 'erased' AND status_changed_at = %s::timestamptz
                   ORDER BY id""", (e["at"],))] or listed
        ids += listed
    return ids


def send(sink: Sink, led: Ledger, events: list[dict]) -> tuple[int, str]:
    """A batch of the feed to `sink`: the answers it recorded exported, the traces of those it erased deleted (an
    answer both recorded and erased in the batch is read as erased: not sent, its trace deleted)."""
    answers = read_answers(led, answers_of(led, events))
    if answers:
        status, text = sink.export(answers)
        if not 200 <= status < 300:
            return status, text
    if sink.erase:
        erased = list(dict.fromkeys(trace_ids(a)[0] for a in erased_answers(led, events)))
        if erased:
            status, text = sink.delete(erased)
            if not 200 <= status < 300:  # bisected down to the erase event alone, then retried and dead-lettered
                log.warning("%s refused deleting the traces of %s (HTTP %s): the erasure isn't applied "
                            "there until it accepts; `receipt verify-erasure` and /v1/status say so", sink.name,
                            plural(len(erased), "erased answer"), status)
            return status, text
    return 200, ""


# ------------------------------------------------------------------------------------------ the rounds

class Source:
    """The webhook scheduler's source of answer-span rounds: one per sink, in the default schema. A sink's cursor is
    written at its first round: at `started`'s feed position (the server's start, before it served: an answer recorded
    before the first round is still sent, G-38), the feed's end without it, or its start with
    RECEIPTDB_ANSWER_SPANS_FROM=start. A cursor once written is kept: a sink removed and added again resumes where it
    stopped. `setup(ledger)` gives the round's ledger what a request's has (Enterprise: the codec that opens sealed
    questions and answers)."""

    def __init__(self, sinks: list[Sink], schema: str, setup: Callable | None = None, from_start: bool = False,
                 batch: int = 100, started: tuple[str, int] | None = None):
        self.sinks, self.schema, self.setup = sinks, schema, setup
        self.from_start, self.batch, self.started = from_start, batch, started
        self._ready: set[str] = set()

    @classmethod
    def from_env(cls, sinks: list[Sink], schema: str, setup: Callable | None = None,
                 started: tuple[str, int] | None = None) -> "Source":
        return cls(sinks, schema, setup, config.get("RECEIPTDB_ANSWER_SPANS_FROM") == "start", started=started)

    def target(self, sink: Sink) -> Target:
        return Target(sink.url, (), OPS if sink.erase else OPS[:2], filter=concerns)

    def __call__(self, connect) -> list[Webhook]:
        conn = connect()
        hooks = []
        for sink in self.sinks:
            if sink.name not in self._ready and self._prepare(conn, sink):
                self._ready.add(sink.name)
            if sink.name in self._ready:
                hooks.append(self.hook(sink))
        return hooks

    def hook(self, sink: Sink) -> Webhook:
        hook = Webhook(self.schema, self.target(sink), cursor_key=sink.cursor_key, sender=lambda *a: None,
                       batch=self.batch, kind=f"answer-span sink {sink.name}", observe=sink.observe,
                       dead_letters_hint=f"receipt webhook dead-letters --sink {sink.name}")

        def sender(target, events, msg_id):
            led = hook.ledger
            if self.setup is not None:
                self.setup(led)
            return send(sink, led, events)
        hook.send = sender
        return hook

    def _prepare(self, conn, sink: Sink) -> bool:
        conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(self.schema)))
        found = migrate.recorded(conn, "core")
        if found is None or found[0] < migrate.latest_version():
            return False
        start_cursor(Ledger(conn, self.schema), from_start=self.from_start, cursor_key=sink.cursor_key,
                     after=self.started[1] if self.started else None)
        # Whether this sink deletes erased answers' traces: an erasure's certificate names the tools that will (AY-10).
        conn.execute("""INSERT INTO settings (key, value) VALUES (%s, %s)
                        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""",
                     (f"{sink.cursor_key}:erase", "on" if sink.erase else "off"))
        return True


def status(led: Ledger, sinks: list[Sink]) -> dict:
    """Each sink's state, as `/v1/status` shows it to the deployment (webhooks.status), with `erasures_refused`: the
    erase events whose traces are still in the tool because it refused them (AY-10, BK-1)."""
    from .webhooks import status as round_status
    return {s.name: {**round_status(led, Source([s], led.schema()).target(s), s.cursor_key),
                     "erasures_refused": erasures_refused(led, s.cursor_key)} for s in sinks}


def erasures_refused(led: Ledger, cursor_key: str, mapped: bool = True) -> int:
    """The erase events a sink refused: as content (a pending refusal or a dead letter), or behind a failure streak that
    says its credentials or URL are wrong (a key without the right to delete gets 403, retried as an outage, so every
    erase event after the cursor waits for the fix, BK-1). Erasures not applied at the tool."""
    from .webhooks import misconfigured_streak
    if led.conn.execute("SELECT to_regclass('webhook_dead_letters') AS t").fetchone()["t"] is None:
        return 0
    refused = led.conn.execute("""SELECT count(*) AS n FROM webhook_dead_letters d JOIN events e ON e.id = d.event_id
                                  WHERE d.cursor_key = %s AND e.op = 'erase'""", (cursor_key,)).fetchone()["n"]
    # A sink that doesn't delete traces holds no erasure to apply, however its exports fail (BK-7).
    erases = led.conn.execute("SELECT value FROM settings WHERE key = %s", (f"{cursor_key}:erase",)).fetchone()
    if erases is None or erases["value"] != "on" or misconfigured_streak(led.conn, cursor_key) is None:
        return refused
    cursor = led.conn.execute("SELECT value FROM settings WHERE key = %s", (cursor_key,)).fetchone()
    # through the feed's forks where the schema has them (0033; `mapped` False: a schema the conversion hasn't reached)
    position = led._feed_position(int(cursor["value"]), mapped) if cursor is not None else 0
    behind, _ = led._behind_feed(  # on the feed's two indexes, as every scrape's backlog is (BK-8, AF-1)
        position, "op = 'erase' AND jsonb_typeof(detail->'answers') = 'array' AND jsonb_array_length(detail->'answers') > 0"
                  " AND NOT EXISTS (SELECT 1 FROM webhook_dead_letters d WHERE d.cursor_key = %(k)s AND d.event_id = events.id)",
        {"k": cursor_key})
    return refused + behind
