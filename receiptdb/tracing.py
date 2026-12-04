"""OpenTelemetry tracing, optional (roadmap M1-11): ``pip install 'receiptdb[otel]'`` and

    RECEIPTDB_TRACING=on                      # off by default
    OTEL_EXPORTER_OTLP_ENDPOINT=http://collector:4318   # the SDK's own variables: endpoint, headers,
    OTEL_SERVICE_NAME=receiptdb                          # protocol (http/protobuf by default, or grpc),
    OTEL_TRACES_SAMPLER=parentbased_traceidratio, OTEL_TRACES_SAMPLER_ARG=0.1, ...
    RECEIPTDB_TRACING_STATEMENTS=on           # put the SQL text (200 characters) on database spans; off by default

Spans: one server span per request (``GET /v1/records/{rid}``: the route template, with the status,
the request ID and the tenant; the caller's ``traceparent`` is honoured), one client span per database
statement (``db.system`` postgresql, ``db.operation`` the leading keyword, and the statement text only
when RECEIPTDB_TRACING_STATEMENTS is on, since a few statements carry literals), and one span per
cascade (``receiptdb.cascade`` with the operation, the records changed and whether it committed).

Without the packages, or with tracing off, everything here is a no-op with no cost on the request path:
the traced cursor is installed only when tracing is on.
"""

import contextlib
import re

from . import config

_provider = None
_tracer = None
_STATEMENTS = False


def enabled() -> bool:
    return _tracer is not None


def configure(exporter=None, service_name: str | None = None) -> bool:
    """Turn tracing on from the environment (RECEIPTDB_TRACING=on), or with `exporter` (tests: an
    in-memory exporter). Returns whether tracing is on. Raises when it's asked for and the packages are
    missing, rather than silently tracing nothing."""
    global _provider, _tracer, _STATEMENTS
    wanted = exporter is not None or config.get("RECEIPTDB_TRACING")
    if not wanted:
        return False
    try:
        from opentelemetry import trace
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor
    except ImportError as e:
        raise RuntimeError("RECEIPTDB_TRACING=on needs the OpenTelemetry SDK: pip install 'receiptdb[otel]'") from e
    resource = Resource.create({"service.name": service_name or config.get("OTEL_SERVICE_NAME")})
    provider = TracerProvider(resource=resource)
    if exporter is not None:
        provider.add_span_processor(SimpleSpanProcessor(exporter))
    else:
        provider.add_span_processor(BatchSpanProcessor(_otlp_exporter()))
    if _provider is None:  # the global provider can be set once per process; tests re-point our own tracer
        trace.set_tracer_provider(provider)
    _provider = provider
    _tracer = provider.get_tracer("receiptdb")
    _STATEMENTS = config.get("RECEIPTDB_TRACING_STATEMENTS")
    return True


def _otlp_exporter():
    protocol = config.get("OTEL_EXPORTER_OTLP_PROTOCOL")
    if protocol == "grpc":
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
    else:
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    return OTLPSpanExporter()


def shutdown() -> None:
    global _provider, _tracer
    if _provider is not None:
        _provider.shutdown()
    _provider = _tracer = None


@contextlib.contextmanager
def span(name: str, kind: str = "internal", **attributes):
    """A span while tracing is on; otherwise yields None at no cost."""
    if _tracer is None:
        yield None
        return
    from opentelemetry.trace import SpanKind
    kinds = {"internal": SpanKind.INTERNAL, "server": SpanKind.SERVER, "client": SpanKind.CLIENT}
    with _tracer.start_as_current_span(name, kind=kinds[kind], attributes={k: v for k, v in attributes.items()
                                                                            if v is not None}) as s:
        yield s


def extract(headers) -> object | None:
    """The caller's trace context (W3C traceparent) as a context to run the request in, or None."""
    if _tracer is None:
        return None
    from opentelemetry.propagate import extract as _extract
    return _extract(dict(headers))


@contextlib.contextmanager
def attached(context):
    """Run the block under `context` (from `extract`), if any."""
    if context is None:
        yield
        return
    from opentelemetry import context as otel_context
    token = otel_context.attach(context)
    try:
        yield
    finally:
        otel_context.detach(token)


_KEYWORD = re.compile(r"^\s*(?:WITH\s+RECURSIVE|WITH|SELECT|INSERT|UPDATE|DELETE|CREATE|DROP|ALTER|SET|LOCK|COPY|VACUUM|ANALYZE|"
                      r"EXPLAIN|BEGIN|COMMIT|ROLLBACK|SAVEPOINT|RELEASE)\b", re.I)


def _operation(query) -> str:
    text = query
    if not isinstance(query, (str, bytes)):  # composed with psycopg.sql: its text, rendered without a connection
        try:
            text = query.as_string()
        except Exception:  # noqa: BLE001 - a span's name is never worth failing the statement for
            text = str(query)
    if isinstance(text, bytes):
        text = text.decode(errors="replace")
    m = _KEYWORD.match(text)
    return m.group(0).split()[0].upper() if m else "SQL"


def traced_cursor_class(base=None):
    """A psycopg cursor whose execute, executemany and copy run in client spans (`cursor_factory`). Over `base` (the
    transaction pooler's guard, M6-34; else the cursor that sends a statement again after a stale plan, GK-1) the span
    is outermost, so it holds the guard's round trip, not only the queueing."""
    from . import pooling

    class TracedCursor(base or pooling.replan_cursor_class()):
        def _text(self, query) -> str | None:
            if not _STATEMENTS:
                return None
            text = query.as_string(self.connection) if hasattr(query, "as_string") else str(query)
            return text[:200]

        def execute(self, query, params=None, **kw):
            with span("db.query", "client", **{"db.system": "postgresql", "db.operation": _operation(query),
                                              "db.statement": self._text(query)}):
                return super().execute(query, params, **kw)

        def executemany(self, query, params_seq, **kw):
            with span("db.query", "client", **{"db.system": "postgresql", "db.operation": _operation(query),
                                              "db.statement": self._text(query)}):
                return super().executemany(query, params_seq, **kw)

        def copy(self, statement, params=None, **kw):
            with span("db.copy", "client", **{"db.system": "postgresql", "db.operation": "COPY",
                                             "db.statement": self._text(statement)}):
                return super().copy(statement, params, **kw)

    return TracedCursor
