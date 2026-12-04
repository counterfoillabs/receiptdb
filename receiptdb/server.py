"""ReceiptDB HTTP service. Run with `receipt serve` (or `uvicorn receiptdb.server:app`).

Clients send their own vectors, so the service is independent of any embedding model.

Configuration: environment variables, every one defined in receiptdb.config and documented in
docs/configuration.md (`receipt config check` validates a deployment's).

Requires `pip install 'receiptdb[server]'`.
"""

import asyncio
import hmac
import math
import re
import json
import logging
import threading
import time
from collections import deque
from contextlib import asynccontextmanager, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime, timezone
from http import HTTPStatus
from typing import Any, Literal
from urllib.parse import urlsplit

from fastapi import Body, Depends, FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.concurrency import run_in_threadpool
from fastapi.dependencies.utils import request_body_to_args, request_params_to_args
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.exception_handlers import http_exception_handler
from fastapi.responses import JSONResponse, PlainTextResponse
from fastapi.routing import APIRoute
import psycopg
from psycopg import sql
from psycopg.rows import dict_row
from starlette.exceptions import HTTPException as StarletteHTTPException
from pydantic import BaseModel, ConfigDict, Field, model_validator
from pydantic_core import PydanticUndefined as Undefined

from . import ledger as ledger_module
from . import responses as R
from . import checkpoints, config, dbwatch, incarnation, logs, migrate, pooling, replication, search_retirement
from . import status_counts, tracing

try:
    from . import metrics as _metrics
except ImportError:  # prometheus_client not installed: no /metrics
    _metrics = None
from ._version import __version__
from .answerdiff import MAX_ANSWER_CHARS  # an answer's longest text: 422 beyond (GB-11)
from .denials import Limiter
from .denials import sources as denial_sources
from .labels import LabelError, fold_subject
from .ledger import release_build_turn, try_build_turn  # the database's build turn (GH-14)
from .ledger import (
    REQUEST_ID,
    Access,
    AccessDenied,
    CascadeBusyError,
    CascadeContentionError,
    CascadeTimeoutError,
    ReplayNotReady,
    DeferredErasureError,
    KeyStoreBehindError,
    KeyStoreUnavailableError,
    ErasedSourceError,
    IMPACT_IDS,
    check_session_pooling,
    forget_watermark_checks,
    Impact,
    InactiveRecordError,
    Ledger,
    local_settings,
    ModelMismatchError,
    NotFoundError,
    Policy,
    plural,
    ReasonError,
    ReceiptError,
    SubjectSettled,
    RetractedSourceError,
    SupersededSourceError,
    TaintedInputError,
    RecheckOverloadedError,
    VectorsUnavailableError,
    WATERMARK_CHECK_WAIT,
)


class ReadOnlyDatabase(Exception):
    """/ready's probe reached a standby or a read-only database (M5-10)."""


log = logging.getLogger("receiptdb.server")
# Client-side ceilings (`pooling.socket_deadline`) for what nothing on the server bounds, PgBouncer up with its
# PostgreSQL down: /ready's checks, past which it answers 503, and /v1/status's reads.
READY_DEADLINE = 3.0
STATUS_DEADLINE = 10.0
DEADLINE_FLOOR = 1.0  # the least a held connection gets of a deadline the wait for it mostly spent

# ------------------------------------------------------------------ schemas


# Request caps (issue hunt FB-8): vectors no longer than pgvector stores, and bounded batches. The body
# size limit is RECEIPTDB_MAX_BODY_BYTES (see BodyLimit).
MAX_VECTOR_DIM = 16_000
MAX_BATCH = 1_000
PREPARE_RETRY_SECONDS = 60.0  # a ledger's background preparation (M3-03) left unfinished is tried again after this
REPLICATION_SAMPLE_SECONDS = 60.0  # whether a synchronous standby confirms commits, for its gauge (M5-10)
DSR_SAMPLE_SECONDS = 60.0  # the DSR gauges are computed at most this often per ledger, the queues every 10 s (FR-1)
# Automatic index builds (RECEIPTDB_AUTO_INDEX, on by default since GH-14): a search asks at most this often a schema,
# and a schema whose build failed waits INDEX_RETRY_SECONDS, doubled at each failure in a row up to
# INDEX_RETRY_MAX_SECONDS, before an automatic build is tried again. A success resets it; POST /v1/ann-index and
# `receipt index build` don't wait for it
INDEX_CHECK_SECONDS = 60.0
INDEX_RETRY_SECONDS = 60.0
INDEX_RETRY_MAX_SECONDS = 3840.0  # 1, 2, 4 ... 64 minutes: about an hour
INDEX_TURN_RETRY_SECONDS = 5.0  # the database's build turn (ledger.try_build_turn) was taken: the queue asks after this
_clock = time.monotonic  # the backoff's clocks, one place for a test to set them
_wall = time.time


async def valid_first(request: Request) -> None:
    """The route's own parameters and body, validated before the request's ledger takes a pool connection (a
    dependency of `ledger`): FastAPI enters a route's dependencies before it validates the route's parameters, so an
    invalid request held a connection, or waited the pool's timeout for one, only to be answered 422. The same errors
    FastAPI would give, from its own functions, on the body it read (the JSON, or the bytes, or nothing); FastAPI
    validates again after, so a request that passes is unchanged. A form is left to it. If FastAPI moves an internal
    this relies on, nothing is validated here and FastAPI's own check follows, as before the fix;
    `test_an_invalid_request_is_refused_without_a_pool_connection` fails then."""
    route = request.scope.get("route")
    dependant = getattr(route, "dependant", None)
    embed = getattr(route, "_embed_body_fields", None)
    if dependant is None or embed is None:
        return
    body = Undefined
    if dependant.body_params:
        if hasattr(request, "_json"):
            body = request._json
        elif hasattr(request, "_body") and getattr(request, "_form", None) is None:  # Starlette sets _form = None
            body = request._body or Undefined  # what FastAPI passes for a body it didn't read as JSON: the bytes, or nothing
        else:
            return  # a form, or a body FastAPI hasn't read: left to it
    try:
        errors: list = []
        for fields, received in ((dependant.path_params, request.path_params), (dependant.query_params,
                                 request.query_params), (dependant.header_params, request.headers),
                                 (dependant.cookie_params, request.cookies)):
            if fields:
                errors += request_params_to_args(fields, received)[1]
        if dependant.body_params:
            errors += (await request_body_to_args(dependant.body_params, body, embed))[1]
    except (AttributeError, TypeError, IndexError):  # FastAPI moved an internal: its own validation follows, as before
        return
    if errors:
        raise RequestValidationError(errors)


class ReplayIn(BaseModel):
    event_ids: list[int] | None = None  # None: every dead letter


class DeadLetterIn(BaseModel):
    event_id: int


class SourceIn(BaseModel):
    uri: str
    text: str | None = Field(None, description="Full content. Omit to register the source by URI only.")
    labels: dict[str, Any] | None = None


class SourcesIn(BaseModel):
    items: list[SourceIn] = Field(..., max_length=MAX_BATCH)


class RecordIn(BaseModel):
    kind: str
    payload: str
    inputs: list[str]
    transform: str
    labels: dict[str, Any] | None = None
    meta: dict[str, Any] | None = None
    restore: bool = False  # bring back the record if it exists but was retracted (see Ledger.derive)


class Strict(BaseModel):
    """A request body that refuses a field it doesn't know (a 422 naming it), where the other bodies drop one (GB-31):
    the lifecycle bodies, whose `dry_run` defaults to committing, the search policy, whose every filter defaults
    to open, and the bodies that hold a policy (search, memory search, cache lookup), where a misspelt `Policy` or
    `filters` dropped the whole policy. Dropped, `dryRun: true` erased for good and `minTrust: "verified"` searched
    with no floor, each a 200 that said nothing. The shape 1.0 freezes: after it, refusing a field once ignored would be a breaking change."""
    model_config = ConfigDict(extra="forbid")


class PartsIn(Strict):
    uri: str | None = None      # supersede: the source whose parts to consider
    doc: str | None = None      # only parts of this document (meta.doc); required to retract
    current: list[str] = []     # supersede: parts to keep
    reason: str | None = None
    dry_run: bool = False
    new: list[str] | None = None  # supersede: which of `current` replace the superseded parts (default: inferred)


class BatchIn(BaseModel):
    items: list[RecordIn] = Field(..., max_length=MAX_BATCH)
    restore: bool = False


class VectorIn(BaseModel):
    record_id: str
    vector: list[float] = Field(..., max_length=MAX_VECTOR_DIM)


class EmbeddingsIn(BaseModel):
    model: str
    items: list[VectorIn] = Field(..., max_length=MAX_BATCH)


class PolicyIn(Strict):
    min_trust: Literal["untrusted", "low", "medium", "verified"] = "untrusted"
    commercial_use: bool = False
    allow_pii: bool = True
    allow_ai_generated: bool = True
    allow_unknown_provenance: bool = Field(True, description="False: leave out content whose origin nothing vouches for (the unknown-provenance label).")
    kinds: list[str] | None = None
    principals: list[str] | None = Field(None, description="Who is asking, e.g. ['user:alice', 'group:eng']. "
                                         "Omitted: only records readable by everyone.")
    bypass_acl: bool = Field(False, description="Skip access checks (administrative use).")
    as_of: datetime | None = Field(None, description="Only content valid at this moment (default: now, by the "
                                                     "database's clock, which every status time also uses).")
    include_expired: bool = False
    user: str | None = Field(None, description="Resolve principals for this user from the directory "
                             "(ReceiptDB Enterprise identity sync). Combined with `principals`.")
    destination: str | None = Field(None, description="Where the results will be sent, e.g. 'anthropic' or "
                                    "'anthropic:eu' (the model that reads them), or 'local'. Only content "
                                    "whose egress labels allow it is returned.")
    point_in_time: bool = Field(False, description="Replay: with as_of, each record's status as it was then, "
                                "and nothing created after it (for disputes and regulators).")


class SearchIn(Strict):
    vector: list[float] = Field(..., max_length=MAX_VECTOR_DIM)
    model: str
    query: str | None = None                       # the text, for keyword and hybrid search
    mode: Literal["vector", "hybrid", "keyword"] = "vector"
    k: int = Field(5, ge=1, le=200)
    policy: PolicyIn | None = None
    meta: dict[str, Any] | None = None


class RetractIn(Strict):
    uri: str | None = None
    ids: list[str] | None = None
    reason: str
    dry_run: bool = False


class SupersedeIn(Strict):
    ids: list[str] | None = None  # supersede these records, or
    uri: str | None = None        # every version of the source at `uri` except `current`, linked to it
    current: str | None = None
    reason: str | None = None
    dry_run: bool = False


class ReanswerIn(BaseModel):
    answer: str = Field(max_length=MAX_ANSWER_CHARS,
                        description="The new answer, produced from the current versions of the old answer's sources.")
    transform: str
    inputs: list[str] | None = Field(None, description="What the new answer was built from (default: the current "
                                     "versions of the old answer's sources).")
    destination: str | None = None


class AnswerIn(BaseModel):
    question: str
    answer: str = Field(max_length=MAX_ANSWER_CHARS)
    inputs: list[str]
    transform: str
    asked_by: str = "user"
    destination: str | None = Field(None, description="Where the inputs were sent to produce the answer "
                                    "(e.g. 'anthropic:eu'); recorded, and flagged if their egress labels forbid it.")
    principals: list[str] | None = Field(None, description="Whom the answer was given to, e.g. ['user:alice', "
                                         "'group:eng'], when a backend records it for its users: with ReceiptDB "
                                         "Enterprise's live recheck at the source, the inputs are rechecked for them. "
                                         "Ignored for a key or user with principals of its own.")
    user: str | None = Field(None, description="As `principals`, a user resolved from the directory (Enterprise).")


class EraseIn(Strict):
    uri: str | None = None
    subject: str | None = Field(None, description="Data-subject identifier, e.g. 'person:alice@example.com'")
    reason: str
    dry_run: bool = False
    compact: bool = False
    promote_candidates: bool = Field(False, description="With subject: first promote the subject's proposed candidates "
                                     "(personal data a detector found), in the erasure's transaction")


class PiiPromoteIn(BaseModel):
    """Make a proposed candidate a data subject: of every record that carries it, or those at `uri` or under
    `prefix` (a framework document's: its source's), or the one record `id`."""
    subject: str = Field(..., min_length=1, description="The candidate, e.g. 'person:jane@example.com'")
    reason: str = Field(..., min_length=1, description="Why, kept with the candidate and in the log: it may not name anyone")
    uri: str | None = Field(None, min_length=1)
    prefix: str | None = Field(None, min_length=1)
    id: str | None = Field(None, min_length=1, description="One record: a framework document, as the candidates list it")

    @model_validator(mode="after")
    def _one(self):
        if sum(x is not None for x in (self.uri, self.prefix, self.id)) > 1:
            raise ValueError("give uri, prefix or id, one of them")
        return self


class PiiDismissIn(BaseModel):
    """Clear what a detector raised on the sources at `uri`, on the one record `id` (a framework document), or
    on every record under `prefix`: a `subject`, or the `pii` label. A `subject` and `everywhere`: every record where it
    is a candidate or a detected subject."""
    uri: str | None = Field(None, min_length=1)
    id: str | None = Field(None, min_length=1)
    prefix: str | None = Field(None, min_length=1)
    everywhere: bool = False
    reason: str = Field(..., min_length=1, description="Why, kept on the record and in the log: it may not name anyone")
    subject: str | None = Field(None, min_length=1)
    label: Literal["pii"] | None = None

    @model_validator(mode="after")
    def _one(self):
        if (self.subject is None) == (self.label is None):
            raise ValueError("give subject or label, one of them")
        if sum(x is not None for x in (self.uri, self.id, self.prefix)) + self.everywhere != 1 or (
                self.everywhere and self.subject is None):
            raise ValueError("give uri, id or prefix, one of them, or a subject with everywhere")
        return self


class DsrErasureIn(BaseModel):
    subject: str = Field(..., min_length=1, description="Data-subject identifier, e.g. 'person:alice@example.com'")
    reason: str = Field(..., min_length=1, description="Why, kept in the audit log for good: it may not name anyone")
    request_id: str | None = Field(None, pattern=REQUEST_ID.pattern,
                                   description="The DSR platform's request ID, kept in both forms of the certificate")


class DsrAccessIn(BaseModel):
    subject: str = Field(..., min_length=1, description="Data-subject identifier, e.g. 'person:alice@example.com'")
    limit: int = Field(500, ge=1, le=1000, description="Records per page")
    after: str | None = Field(None, description="The last record ID of the previous page")


class AlreadyErasedOut(BaseModel):
    """The earlier erasure an erasure that found nothing left points at, from its erase event."""
    event: int = Field(..., description="The earlier erasure's event ID in the change feed (`GET /v1/events`)")
    certificate: str | None = Field(None, description="Its certificate's ID; absent for an erasure that recorded none")
    erased_at: str = Field(..., description="When its event was logged")
    count: int = Field(..., description="How many records it erased")
    by_kind: dict[str, int] = Field(..., description="Those records by kind")


class CertificateLedgerOut(BaseModel):
    """The ledger an erasure certificate was issued in, which `receipt erase --replay` checks before anything else."""
    schema_: str = Field(..., alias="schema", description="Its schema (a tenant's, with Enterprise)")
    id: str | None = Field(None, description="Its ID, a random UUID that a backup and a restore keep")


class CertificateBody(BaseModel):
    """An erasure certificate. `answers` and `held` are lists in the operator's form; in the data
    subject's form `answers` is {count, answered_at} and nothing names a third party."""
    id: str | None = Field(None, description="The certificate's ID (a UUID), the same in both forms and in the erase "
                                             "event; absent when the erasure recorded none")
    erased_at: str
    reason: str
    scope: dict = Field(..., description="What was erased: subject_hash, dsr_request, key_destroyed (Enterprise)")
    committed: bool
    compacted: bool
    counts: dict[str, int] = Field(..., description="Records this erasure erased, by kind")
    records: list[dict] = Field(..., description="Each erased record's id and kind; a completion of a held-back erasure "
                                                 "also lists those an earlier erasure erased first")
    erased_before: int | None = Field(None, description="How many of `records` an earlier erasure erased (a completion "
                                                         "of a held-back erasure; absent otherwise)")
    answers: list[dict] | dict
    held: list[dict] = Field(..., description="Records kept by a legal hold or a retention requirement, and why")
    seconds: float | None = Field(None, description="How long the erasure took, measured by the server around its "
                                                    "transaction; in the operator's form only, inside the digest")
    already_erased: AlreadyErasedOut | None = Field(
        None, description="When this erasure found nothing left because an earlier one erased it: that erasure, from its "
                          "erase event (for example a retry after a 503 whose erasure had committed); absent otherwise")
    ledger: CertificateLedgerOut | None = Field(
        None, description="The ledger that erased, inside the digest: a replay after a restore refuses the certificate "
                          "in another one; absent from a certificate an earlier server issued")
    digest: str = Field(..., description="SHA-256 of the certificate's other contents, to check a copy later")
    for_subject: bool | None = None
    signature: dict | None = Field(None, description="Ed25519 over the canonical JSON (Enterprise)")


class ErasureCertificateOut(CertificateBody):
    subject_certificate: CertificateBody = Field(..., description="The data subject's form, to hand to them")


class SubjectRecord(BaseModel):
    id: str
    kind: str
    status: str
    created_at: str
    uri: str | None = Field(None, description="A source's URI; hashed when its source names someone else too")
    content: str
    transform: str = Field(..., description="How the record was made from its inputs")
    origins: list[str] = Field(..., description="The sources it derives from (hashed as `uri` is)")
    meta: dict
    labels: dict
    unavailable: str | None = Field(None, description="Why the record's sealed content can't be shown now (`content` "
                                                      "is then empty); absent when it can")


class SubjectAccessOut(BaseModel):
    subject_hash: str = Field(..., description="The subject's keyed hash, as erasure certificates name them")
    records: list[SubjectRecord]
    next: str | None = Field(None, description="Pass as `after` for the next page; null on the last")
    candidates_not_reached: int = Field(0, description="Records where a detector found the subject and nobody has "
                                                       "confirmed it: not in `records` (they don't name the subject as "
                                                       "theirs) until promoted (`receipt pii candidates --subject`)")


class DsrDeferredOut(BaseModel):
    """Everything that names the subject is held already: what keeps it. Nothing was erased or logged."""
    deferred: bool = True
    request_id: str | None = None
    subject_hash: str = Field(..., description="The subject's keyed hash, as erasure certificates name them")
    records: int = Field(..., description="Records still held")
    holds: list[dict] = Field(..., description="The unreleased legal holds keeping them: id, matter")
    retention: list[dict] = Field(..., description="The retention requirements keeping them: id, authority, and the "
                                                   "latest date one keeps a record until")
    due: int = Field(..., description="Records nothing keeps any more: the next `receipt retention` run erases them")


NOTHING_HELD = {204: {"description": "Nothing names the subject: never stored, or erased already"}}


class ErrorOut(BaseModel):
    """Why a request was refused: `error` names the kind when the ledger refused it."""
    error: str | None = None
    detail: str


# What the DSR routes may answer besides their results (AY-24), for the published contract (docs/dsr-openapi.json).
DSR_ERRORS = {
    401: {"model": ErrorOut, "description": "No key, or a key that doesn't verify"},
    403: {"model": ErrorOut, "description": "The key lacks the `admin` scope"},
    429: {"model": ErrorOut, "description": "The caller is over `RECEIPTDB_RATE_LIMIT`, or its address over "
                                            "`RECEIPTDB_AUTH_FAILURES_PER_MINUTE`: retry after `Retry-After` seconds"},
    503: {"model": ErrorOut, "description": "The database is busy or unreachable, or the tenant has too many requests in "
                                            "flight: retry after `Retry-After` seconds"},
}
DSR_ERASURE_ERRORS = {
    422: {"description": "The body doesn't validate (a `request_id` outside 1 to 128 of `A-Za-z0-9._:-`), or the "
                         "`reason` names someone (`ReasonError`): nothing erased",
          "content": {"application/json": {"schema": {"anyOf": [
              {"$ref": "#/components/schemas/HTTPValidationError"}, {"$ref": "#/components/schemas/ErrorOut"}]}}}},
    400: {"model": ErrorOut, "description": "The ledger refused the erasure (a subject's erasure on a deployment that "
                                            "can't destroy their key: the master key is missing)"},
    409: {"model": ErrorOut, "description": "Concurrent writes kept deriving from the records being erased "
                                            "(`CascadeContention`); nothing changed: retry after `Retry-After` seconds"},
    503: {"model": ErrorOut, "description": "The database is busy or unreachable, the tenant has too many requests in "
                                            "flight, or the erasure is of more than 20,000 records and every "
                                            "large-cascade slot is taken (`CascadeBusy`, nothing changed), or a separate "
                                            "key store didn't answer (`KeyStoreUnavailable`, Enterprise: nothing "
                                            "erased): retry after `Retry-After` seconds"},
    504: {"model": ErrorOut, "description": "The erasure took longer than the cascade ceiling (`CascadeTimeout`) and "
                                            "was rolled back; nothing changed"},
}
# What a write that seals content may answer besides its result (M5-58): Enterprise crypto-shredding with a separate
# key store behind the ledger refuses it until an operator restores the key store.
SEALING_WRITE_ERRORS = {
    503: {"model": ErrorOut, "description": "The database is busy or unreachable, or the tenant has too many requests in "
                                            "flight, or a separate key store is behind the ledger (`KeyStoreBehind`, "
                                            "Enterprise: nothing written; needs an operator): retry after "
                                            "`Retry-After` seconds"},
}
DSR_ACCESS_ERRORS = {
    422: {"description": "The body doesn't validate (a `limit` outside 1 to 1000)",
          "content": {"application/json": {"schema": {"$ref": "#/components/schemas/HTTPValidationError"}}}},
    400: {"model": ErrorOut, "description": "`after` names no record about the subject (an erasure since the last page, "
                                            "or a mangled cursor): start again without it"},
}


class HoldIn(BaseModel):
    matter: str = Field(..., min_length=1, description="The case or inquiry, e.g. 'Doe v. Acme'")
    uri: str | None = None
    subject: str | None = Field(None, description="Data-subject identifier, e.g. 'person:alice@example.com'")
    reason: str = Field(..., min_length=1)
    placed_by: str | None = None


class RetentionRequirementIn(BaseModel):
    kind: str = Field(..., min_length=1, description="The record kind kept: one of source, part, chunk, memory, summary, answer, embedding")
    keep_days: int = Field(..., gt=0, description="Kept at least this many days from each record's creation")
    authority: str = Field(..., min_length=1, description="The obligation met, e.g. 'FINRA 4511, SEC 17a-4(b)(4)'")
    reason: str = Field(..., min_length=1)
    created_by: str | None = None


class RetentionRetireIn(BaseModel):
    reason: str = Field(..., min_length=1)
    retired_by: str | None = None


class HoldReleaseIn(BaseModel):
    reason: str = Field(..., min_length=1)
    released_by: str | None = None


class RelabelIn(BaseModel):
    """What to relabel: the sources at `uri`, or every source under `prefix` in one cascade."""
    uri: str | None = Field(None, min_length=1)
    prefix: str | None = Field(None, min_length=1)
    labels: dict[str, Any]
    reason: str

    @model_validator(mode="after")
    def _one(self):
        if (self.uri is None) == (self.prefix is None):
            raise ValueError("give uri or prefix, not both" if self.uri else "name what to relabel: uri or prefix")
        return self


class QuarantineIn(Strict):
    uri: str
    reason: str
    dry_run: bool = False


class ReleaseIn(BaseModel):
    """What to release: the sources at `uri`, or under `prefix`, or the one record `id`; with `outcome`, only
    those an ingestion scanner held with it (`error`: it couldn't screen them), there or, with none, anywhere. A
    framework document a scanner held is released by its source's URI, or by its ID."""
    uri: str | None = Field(None, min_length=1)
    prefix: str | None = Field(None, min_length=1)
    id: str | None = Field(None, min_length=1)
    outcome: Literal["error", "flagged"] | None = None
    note: str = "reviewed"

    @model_validator(mode="after")
    def _one(self):
        if sum(x is not None for x in (self.uri, self.prefix, self.id)) > 1:
            raise ValueError("give uri, prefix or id, one of them")
        if not (self.uri or self.prefix or self.outcome or self.id):
            raise ValueError("name what to release: uri, prefix, id or outcome")
        return self


class MemoryAddIn(BaseModel):
    messages: str | list[dict[str, str]]
    user_id: str
    source: str | None = None
    labels: dict[str, Any] | None = None
    run_id: str | None = None
    expires_at: datetime | None = None  # the memories learned here stop being served then


class MemorySearchIn(Strict):
    query: str
    user_id: str
    limit: int = Field(5, ge=1, le=100)
    policy: PolicyIn | None = None
    include_contested: bool = False  # a less trusted source's claim against a memory it couldn't overwrite


class MemoryUpdateIn(BaseModel):
    text: str
    reason: str = "edited"
    expires_at: datetime | None = None


class MemoryDeleteIn(BaseModel):
    ids: list[str] = Field(min_length=1, max_length=1000)
    reason: str = "deleted"


class CacheStoreIn(BaseModel):
    question: str
    answer: str = Field(max_length=MAX_ANSWER_CHARS)
    inputs: list[str]
    transform: str
    asked_by: str = "user"
    vector: list[float] = Field(..., description="Embedding of the question")
    model: str
    principals: list[str] | None = Field(None, description="Whom the answer was given to, e.g. ['user:alice', "
                                         "'group:eng'], when a backend records it for its users: with ReceiptDB "
                                         "Enterprise's live recheck at the source, the inputs are rechecked for them. "
                                         "Ignored for a key or user with principals of its own.")
    user: str | None = Field(None, description="As `principals`, a user resolved from the directory (Enterprise).")


class CacheLookupIn(Strict):
    question: str
    vector: list[float]
    model: str
    threshold: float = Field(0.9, ge=0, le=1)
    policy: PolicyIn | None = None
    asked_by: str = "user"
    approved_only: bool = Field(False, description="Serve only answers a reviewer approved, while the approval holds")


class ApproveIn(BaseModel):
    approved_by: str | None = None
    note: str | None = None


class RevokeApprovalIn(BaseModel):
    reason: str = Field(..., min_length=1)
    revoked_by: str | None = None


class RederiveIn(BaseModel):
    payload: str | None = Field(None, description="The rebuilt content. Omit (with no error) to skip the item.")
    error: str | None = None
    claim: str | None = Field(None, description="The claim token from GET /v1/rederive?claim=true.")


class AnnIndexIn(BaseModel):
    model: str | None = Field(None, description="An embedding model (default: the active one).")
    dim: int | None = Field(None, ge=1, le=2000)  # pgvector's HNSW limit for `vector`; default: the model's


# Written only by their own routes (see _check_generic_write).
RESERVED_KINDS = frozenset({"answer", "memory", "source", "embedding"})
RESERVED_META_KEYS = frozenset({"approval", "grounding", "egress_violation", "asked_by", "answered_at", "question",
                                "answer", "destination", "user_id", "supersedes", "contests", "event", "supplied"})

# Scope each /v1 route requires when scoped API keys are in use (ReceiptDB Enterprise `rbac`).
# Routes missing from this map require "admin", so a new route fails closed.
ROUTE_SCOPES = {
    ("GET", "/v1/status"): "read", ("GET", "/v1/whoami"): "read", ("GET", "/v1/records/{rid}"): "read", ("GET", "/v1/records/{rid}/explain"): "read",
    ("GET", "/v1/records/{rid}/lineage"): "read", ("GET", "/v1/records/{rid}/history"): "read",
    ("GET", "/v1/records/{rid}/verdicts"): "read",
    ("GET", "/v1/records"): "read", ("GET", "/v1/records/{rid}/descendants"): "read",
    ("POST", "/v1/search"): "read", ("GET", "/v1/expiring"): "read",
    # The MCP endpoint: reaching it needs `read`; each tool checks its own scope (record_answer: write).
    ("POST", "/mcp"): "read", ("GET", "/mcp"): "read", ("DELETE", "/mcp"): "read",
    ("POST", "/v1/memory/search"): "read", ("GET", "/v1/memory/users/{user_id}"): "read",
    ("GET", "/v1/memory/{memory_id}/history"): "read",
    ("POST", "/v1/sources"): "write", ("POST", "/v1/sources/batch"): "write", ("POST", "/v1/records"): "write", ("POST", "/v1/records/batch"): "write",
    ("POST", "/v1/embeddings"): "write", ("POST", "/v1/answers"): "write", ("POST", "/v1/memory/add"): "write",
    ("POST", "/v1/memory/{memory_id}"): "write", ("POST", "/v1/memory/delete"): "write",
    ("POST", "/v1/memory/users/{user_id}/delete"): "write",
    ("POST", "/v1/memory/users/{user_id}/forget"): "write",  # signed-in users, themselves only; service keys need admin (in the route)
    ("GET", "/v1/audit/answers"): "audit", ("GET", "/v1/answers/ungrounded"): "audit",
    ("POST", "/v1/answers/{answer_id}/grounding"): "write", ("POST", "/v1/followups/{answer_id}/reanswer"): "write", ("GET", "/v1/followups"): "audit", ("GET", "/v1/events"): "audit",
    ("GET", "/v1/holds"): "audit", ("GET", "/v1/holds/{hold_id}"): "audit", ("GET", "/v1/approvals"): "audit",
    ("GET", "/v1/retention/requirements"): "audit", ("GET", "/v1/dsr/pending"): "audit",
    ("POST", "/v1/cache/lookup"): "write", ("POST", "/v1/cache/store"): "write",  # a hit records an answer
}


def _same_secret(given: str, expected: str) -> bool:
    """Constant-time comparison that accepts any header text (non-ASCII is a mismatch, not a 500)."""
    return hmac.compare_digest(given.encode("utf-8", "surrogateescape"), expected.encode())


def _readable(led: Ledger, rid: str, policy: Policy) -> bool:
    try:
        led.get(rid, policy, exact=True)
        return True
    except NotFoundError:
        return False


RETIRE_ERROR_REPEAT = 600.0  # seconds between ERROR lines for one schema's failing search retirement (GK-4)


def _impact(i: Impact) -> dict:
    if _metrics is not None and i.committed:
        _metrics.observe_impact(i.op, dict(i.by_kind), i.seconds)
    # `count` and `by_kind` are always complete; the ID list is capped, so a cascade over millions of
    # records doesn't produce a response of millions of rows.
    return {"op": i.op, "committed": i.committed, "count": i.count, "by_kind": dict(i.by_kind),
            "records": [{"id": rid, "kind": kind} for rid, kind in i.records[:IMPACT_IDS]],
            "records_truncated": i.count > IMPACT_IDS,
            "seconds": None if i.seconds is None else round(i.seconds, 6)}



def _hit(h) -> dict:
    """A search hit as /v1/search answers it (`receiptdb/responses.py`'s `Hit`)."""
    return {"id": h.record_id, "kind": h.kind, "payload": h.payload, "distance": h.distance,
            "labels": {"trust": h.labels.trust_name, "license": h.labels.license,
                       "ai_generated": h.labels.ai_generated, "pii": h.labels.pii,
                       "unknown_provenance": h.labels.unknown_provenance,
                       "origins": list(h.labels.origins),
                       "readers": [list(c) for c in h.labels.acl],
                       "egress": [list(c) for c in h.labels.egress],
                       "valid_from": h.labels.valid_from, "valid_to": h.labels.valid_to},
            "meta": h.meta}


def _record(r: dict) -> dict:
    # Content that can't be opened now (M5-56): `payload` is a string in the frozen document, so it is empty, as an
    # erased record's is, with `unavailable` beside it saying why; never the marker.
    payload = "" if r["payload"] is None else r["payload"]
    return {
        "id": r["id"], "kind": r["kind"], "payload": payload, "uri": r["uri"], "transform": r["transform"],
        "labels": {"trust": ["untrusted", "low", "medium", "verified"][r["trust"]], "license": r["license"],
                   "ai_generated": r["ai_generated"], "unknown_provenance": r["unknown_provenance"], "pii": r["pii"],
                   "origins": r["origins"], "readers": r["acl"],
                   "egress": r.get("egress") or [],
                   "valid_from": r["valid_from"].isoformat() if r["valid_from"] else None,
                   "valid_to": r["valid_to"].isoformat() if r["valid_to"] else None},
        "status": r["status"], "status_reason": r["status_reason"],
        "status_changed_at": r["status_changed_at"].isoformat() if r.get("status_changed_at") else None,
        "meta": r["meta"],
        "embedding_model": r["embedding_model"], "created_at": r["created_at"].isoformat(),
        **({"unavailable": r["unavailable"]} if "unavailable" in r else {}),
    }


# ---------------------------------------------------------------------- app


def _grounding_from_env():
    """RECEIPTDB_GROUNDING: lexical (default), model (the configured model, or RECEIPTDB_GROUNDING_MODEL;
    `claude` is the pre-0.4 name), or off."""
    mode = config.get("RECEIPTDB_GROUNDING")
    if mode == "off":
        return None
    if mode == "model":
        from .llm import ModelGrounding, chat_from_spec
        return ModelGrounding(chat_from_spec(config.get("RECEIPTDB_GROUNDING_MODEL") or None))
    from .grounding import LexicalGrounding
    return LexicalGrounding()


def _no_fastapi_telemetry() -> dict:
    """FastAPI 0.142 added its own OpenTelemetry tracing, metrics and exporter setup, on whenever a tracer
    provider exists. ReceiptDB owns those (M1-09 to M1-11): its server span carries the request ID and the
    tenant, metrics are Prometheus, and the OTLP exporter may be gRPC, which FastAPI's would refuse at start.
    Off, where the constructor takes the option (found in CI 2026-09-30: two server spans per request)."""
    import inspect
    if "telemetry" not in inspect.signature(FastAPI.__init__).parameters:
        return {}
    return {"telemetry": {"tracing": False, "metrics": False, "logs": False, "auto_configure": False}}


def _memory_from_env():
    """The server-side embedder (RECEIPTDB_EMBED_MODEL: the /mcp endpoint's searches and the memory endpoints)
    and the memory model (RECEIPTDB_MEMORY_MODEL, see receiptdb.llm). Nothing calls a model unless that
    setting names one (roadmap M1-14): an embedder alone gives /mcp and search, and memory says why it's off."""
    name = config.get("RECEIPTDB_EMBED_MODEL")
    if not name:
        return None, None
    from .embedders import embedder_from_spec

    embedder = embedder_from_spec(name)
    spec = config.get("RECEIPTDB_MEMORY_MODEL")
    if not spec:
        log.info("memory endpoints off: RECEIPTDB_MEMORY_MODEL is not set (the model that extracts memories)")
        return embedder, None
    from .llm import ModelError, ModelMemory, chat_from_spec
    try:
        model = ModelMemory(chat_from_spec(spec))
    except ModelError as e:  # the SDK or key for the model is missing: search still works, memory says why
        log.warning("memory endpoints off: %s", e)
        return embedder, None
    return embedder, model


class NoSniff:
    """`X-Content-Type-Options: nosniff` on every response (ZAP rule 10021, M5-04 piece 4): a browser never reads a JSON
    answer, or an error page, as a script or a page of another type. Outermost, so a 413, a 503 and a preflight carry
    it too; a response that already sets it (the Enterprise explorer's pages) keeps its own."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)

        async def sending(message):
            if message["type"] == "http.response.start" and not any(
                    k.lower() == b"x-content-type-options" for k, _ in message.get("headers", [])):
                message = {**message, "headers": [*message.get("headers", []), (b"x-content-type-options", b"nosniff")]}
            await send(message)
        await self.app(scope, receive, sending)


class BodyLimit:
    """Refuse request bodies over `max_bytes` with 413 (issue hunt FB-8): by Content-Length before the body
    is read, and while it streams in for chunked requests, so no handler parses an unbounded body."""

    def __init__(self, app, max_bytes: int):
        self.app, self.max_bytes = app, max_bytes

    async def _refuse(self, send) -> None:
        body = json.dumps({"error": "PayloadTooLarge",
                           "detail": f"the request body exceeds {self.max_bytes} bytes (RECEIPTDB_MAX_BODY_BYTES)"})
        await send({"type": "http.response.start", "status": 413, "headers": [(b"content-type", b"application/json")]})
        await send({"type": "http.response.body", "body": body.encode()})

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        declared = next((v for k, v in scope.get("headers", []) if k == b"content-length"), None)
        if declared is not None and declared.isdigit() and int(declared) > self.max_bytes:
            return await self._refuse(send)
        seen = 0
        refused = False

        async def counted():
            # Past the limit: answer 413 ourselves and tell the app the client is gone; whatever the app
            # then tries to send (a 400 for the unreadable body) is dropped, since the response is out.
            nonlocal seen, refused
            message = await receive()
            if message["type"] == "http.request" and not refused:
                seen += len(message.get("body", b""))
                if seen > self.max_bytes:
                    refused = True
                    await self._refuse(send)
                    return {"type": "http.disconnect"}
            return message

        async def guarded(message):
            if not refused:
                await send(message)

        await self.app(scope, counted, guarded)


LOOPBACK_NAMES = ("localhost", "127.0.0.1", "::1")
UNSAFE_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})


def host_name(host: str) -> str:
    """The name in a `Host` header: no port, no IPv6 brackets, no trailing dot, lower case. A value that is not
    `name`, `name:port`, `[address]` or `[address]:port` (`localhost:1@other`, `[::1]other`) comes back whole, so it
    is no name a server answers for."""
    host = host.strip().lower()
    name, port = host, ""
    if host.startswith("["):
        end = host.find("]")
        if end < 0 or host[end + 1:end + 2] not in ("", ":"):
            return host
        name, port = host[1:end], host[end + 2:]
    elif host.count(":") == 1:
        name, port = host.split(":")
    if port and not (port.isascii() and port.isdigit()):
        return host
    return name.rstrip(".")


class LoopbackBoundary:
    """What keeps a browser out of a server with no authentication (GB-5). Its boundary is the loopback address, and a
    browser on that machine is inside it, two ways:

    - DNS rebinding: a page's own name re-pointed at 127.0.0.1 calls the API same-origin. On a keyless server a
      request whose `Host` isn't in `hosts()` is answered 421: the loopback names, unless RECEIPTDB_ALLOWED_HOSTS
      names others. With authentication `hosts()` is None and any `Host` is answered.
    - A page on another origin sends a state-changing request a browser sends without a preflight (a POST with no
      body, or a form's). On a keyless server, a POST, PUT, PATCH or DELETE another site's page sent is answered 403,
      unless its `Origin` is in RECEIPTDB_CORS_ORIGINS or it carries what a browser sends only after a preflight CORS
      allowed: a JSON content type or a header of its own (`Authorization`, `X-ReceiptDB-*`). Another site's: the
      browser's own word where it gives it (`Sec-Fetch-Site` other than `same-origin` or `none`), else an `Origin`
      whose host and port aren't the request's `Host`. The scheme is not compared, and `Sec-Fetch-Site` comes first:
      behind a proxy that ends TLS or rewrites `Host`, the server sees neither as the browser did. A request with
      neither header (curl, a script, a browser from before 2020) passes."""

    def __init__(self, app, hosts, keyless, origins: tuple[str, ...] = ()):
        self.app, self.hosts, self.keyless, self.origins = app, hosts, keyless, frozenset(origins)

    @staticmethod
    async def _refuse(scope, send, status: int, error: str, detail: str) -> None:
        if scope["type"] == "websocket":  # refused before it is accepted: the handshake is answered 403
            return await send({"type": "websocket.close", "code": 1008})
        body = json.dumps({"error": error, "detail": detail}).encode()
        await send({"type": "http.response.start", "status": status, "headers": [(b"content-type", b"application/json")]})
        await send({"type": "http.response.body", "body": body})

    def _cross_site(self, scope, headers: dict[bytes, bytes]) -> bool:
        if "*" in self.origins:
            return False
        content_type = headers.get(b"content-type", b"").split(b";")[0].strip().lower()
        if content_type == b"application/json" or b"authorization" in headers or any(
                k.startswith(b"x-receiptdb-") for k in headers):
            return False  # not a simple request: a browser sent it only after a preflight CORS allowed
        origin = headers.get(b"origin")
        origin = origin.decode("latin-1").strip() if origin is not None else None
        if origin is not None and origin in self.origins:
            return False
        site = headers.get(b"sec-fetch-site")
        if site is not None:
            return site.strip().lower() not in (b"same-origin", b"none")
        if origin is None:
            return False
        try:
            sender = urlsplit(origin).netloc.lower()  # `null` (a sandboxed frame, a redirect) has none
        except ValueError:
            return True
        return not sender or sender != headers.get(b"host", b"").decode("latin-1").strip().lower()

    async def __call__(self, scope, receive, send):
        if scope["type"] not in ("http", "websocket"):
            return await self.app(scope, receive, send)
        headers = dict(scope.get("headers", []))
        allowed = self.hosts()
        host = headers.get(b"host")
        if allowed is not None and "*" not in allowed and host is not None \
                and host_name(host.decode("latin-1")) not in allowed:
            return await self._refuse(scope, send, 421, "MisdirectedRequest", "this server doesn't answer for that host "
                                      "name (RECEIPTDB_ALLOWED_HOSTS)")
        if scope["type"] == "http" and scope["method"] in UNSAFE_METHODS and self.keyless() \
                and self._cross_site(scope, headers):
            return await self._refuse(scope, send, 403, "Forbidden", "a state-changing request from another site's page, "
                                      "to a server without authentication (RECEIPTDB_CORS_ORIGINS lists the origins "
                                      "that may call it)")
        await self.app(scope, receive, send)


HEADER_AUTH = "receiptdb.header_auth"  # in a request's scope: (the `Authorization` header, `HeaderAuth`'s verdict on it)


class HeaderAuth:
    """Authentication on the headers, before the gate admits a request and before anything reads its body (GB-4).
    FastAPI reads a route's body before it runs the route's dependencies, `auth` among them, so a client with no key
    could take a gate slot and hold it with a body that never ends. A request whose `Authorization` header can't be
    accepted to a route behind `auth` (`decide` says so) goes on with an empty body: `auth` answers its 401 (or the
    throttle's 429) at once, through the same handlers (the denial event, the access line), and the slot is free
    again. The body it sent is never read, and it takes no place in `WholeBody` either. What the header alone can't
    decide (an Enterprise key or token, checked against the database) goes on as it came: `WholeBody` reads its body
    before the gate, so it can't hold a slot either.

    `decide(scope)` compares the key under the failed-authentication throttle and leaves its verdict in the scope
    (`HEADER_AUTH`) for `auth`, which neither takes the throttle nor compares a second time (GA-7: no comparison
    without the throttle's leave). Where the throttle may wait (`waits()`), it runs in the thread pool, as `auth`
    does."""

    def __init__(self, app, decide, waits=lambda: False):
        self.app, self.decide, self.waits = app, decide, waits

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        if await run_in_threadpool(self.decide, scope) if self.waits() else self.decide(scope):
            return await self.app(scope, receive, send)
        given = False

        async def bodiless():  # an empty body, then only the client's disconnect
            nonlocal given
            if not given:
                given = True
                return {"type": "http.request", "body": b"", "more_body": False}
            while True:
                message = await receive()
                if message["type"] == "http.disconnect":
                    return message

        await self.app(scope, bodiless, send)


ADMITTED = "receiptdb.admitted"  # in a request's scope: `WholeBody`'s word from the gate that the request has its turn


async def _answer_no_one(send) -> None:
    """End a request whose client has left with a response nobody reads: 499, as nginx names a client that closed
    its request. A layer outside (Starlette's `BaseHTTPMiddleware`: the metrics' `observe`, an extension's) raises
    "No response returned" for a request that ends with none, and counts it a 500; with this it counts what
    happened. The server drops what is sent to a closed connection."""
    try:
        await send({"type": "http.response.start", "status": 499,
                    "headers": [(b"content-length", b"0"), (b"connection", b"close")]})
        await send({"type": "http.response.body", "body": b""})
    except OSError:  # a server that refuses to send to a closed connection
        pass


class _Arrival:
    """A body still arriving (`WholeBody`): whose it is, the bytes it holds, and its deadline, which giving way
    brings forward."""
    __slots__ = ("client", "key", "held", "timer", "displaced")

    def __init__(self, client: str):
        self.client, self.key, self.held, self.timer, self.displaced = client, None, 0, None, False


class WholeBody:
    """A request's body is read whole before the gate admits the request (GB-4). A client that sends its body slowly,
    or never finishes it, holds a place here, never a gate slot: a slot is taken only by a request that can be served
    at once. Each body has `seconds` from the request's arrival to arrive whole, or the request is answered 408; at
    most `most` bodies arrive at once in a process, and the bodies arriving and the whole ones waiting for a slot
    hold at most `most_bytes` between them. Under that bound a newcomer is never turned away for a body still
    arriving: one of those gives way, answered 408, so a flood of slow uploads delays no request that sends its body
    promptly (it would need to open connections faster than a request takes to send its body). Only when what the
    newcomer needs is held by bodies already whole, waiting for a slot (none left to give way), is it answered 503
    with `Retry-After`. Every refusal closes the connection: the rest of its body is never read. An HTTP/1 request
    whose headers say it has no body passes straight through.

    Who gives way: the client address holding the most (places, or bytes when it is bytes that ran out), the
    newcomer's own counted with what it asks for, and of that address the body arriving longest. So a flood from one
    address displaces itself, never another address's large upload over a slow link; between addresses that hold
    the same (a flood from many addresses, or every client behind one proxy address) it is the body arriving longest
    of them all. An address is `ratelimit.address_key`'s: an IPv6 /64 is one.

    Outside the gate and inside `HeaderAuth`, so a request whose key the headers refuse takes no place here either.
    No route reads a request body as a stream (the /mcp transport answers JSON, one message per POST), so a body
    read whole first changes nothing the app sees: one message, then whatever the client sends next (its
    disconnect)."""

    def __init__(self, app, seconds: float, most: int, most_bytes: int, observe=None):
        self.app, self.seconds, self.most, self.most_bytes = app, seconds, max(1, most), most_bytes
        self.observe = observe or (lambda outcome: None)  # body_late, body_displaced, body_busy (the gate's metric)
        self._arriving: dict[_Arrival, None] = {}  # in order of arrival
        self._held = 0  # bytes held by bodies still arriving and by whole ones waiting for a slot

    @staticmethod
    def _bodiless(scope) -> bool:
        """HTTP/1's word that there is no body: neither `Content-Length` (other than 0) nor `Transfer-Encoding`.
        HTTP/2 needs neither for a body, so it is always read."""
        if not str(scope.get("http_version", "")).startswith("1"):
            return False
        for k, v in scope.get("headers", []):
            if k == b"transfer-encoding" or (k == b"content-length" and v.strip() != b"0"):
                return False
        return True

    def _release(self, arrival: _Arrival) -> None:
        self._held -= arrival.held
        arrival.held = 0

    def _give_way(self, arrival: _Arrival) -> None:
        """`arrival` ends now with a 408: its place and its bytes are free at once, and its deadline is now."""
        del self._arriving[arrival]
        self._release(arrival)
        arrival.displaced = True
        if not arrival.timer.expired():  # its own deadline may be firing in this pass of the loop: it ends either way
            arrival.timer.reschedule(asyncio.get_running_loop().time())

    def _yielding(self, me: _Arrival, more: int | None = None) -> _Arrival | None:
        """The body that gives way to `me`: for a place (`more` is None), or for `more` bytes. Of the address holding
        the most, `me`'s own counted with what it asks for, the one arriving longest; None when no other body still
        arriving holds any. A pass over the bodies arriving, only when the bound is reached."""
        from .ratelimit import address_key
        load: dict[str, int] = {}
        oldest: dict[str, _Arrival] = {}  # each address's, in order of arrival: the first of the largest gives way
        for a in (*self._arriving, me) if me not in self._arriving else self._arriving:
            if a.key is None:
                a.key = address_key(a.client) if a.client else ""
            load[a.key] = load.get(a.key, 0) + (1 if more is None else a.held)
            if a is not me and (more is None or a.held):
                oldest.setdefault(a.key, a)
        if more is not None:
            load[me.key] += more
        return oldest[max(oldest, key=load.__getitem__)] if oldest else None

    def _room(self, me: _Arrival, more: int) -> bool:
        """Make room for `more` bytes of `me`'s body: bodies still arriving give way (`_yielding`)."""
        while self._held + more > self.most_bytes:
            other = self._yielding(me, more)
            if other is None:
                return False
            self._give_way(other)
        return True

    async def _refuse(self, send, status: int, detail: str, headers=()) -> None:
        error = {408: "RequestTimeout", 503: "Unavailable"}[status]
        body = json.dumps({"error": error, "detail": detail}).encode()
        await send({"type": "http.response.start", "status": status,
                    "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(body)).encode()),
                                (b"connection", b"close"), *headers]})
        await send({"type": "http.response.body", "body": body})

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or self._bodiless(scope):
            return await self.app(scope, receive, send)
        client = scope.get("client")
        me = _Arrival(client[0] if client and client[0] else "")
        chunks: list[bytes] = []
        late = busy = gone = False
        try:
            try:
                # A timer, not a task per read: a body that is already there (most are) is read without a pass of
                # the event loop. Giving way brings the deadline forward to now.
                async with asyncio.timeout_at(asyncio.get_running_loop().time() + self.seconds) as me.timer:
                    while len(self._arriving) >= self.most:
                        self._give_way(self._yielding(me))
                    self._arriving[me] = None
                    while True:
                        message = await receive()
                        if me.displaced:  # gave way as this read ended: over, whatever the read brought
                            raise TimeoutError
                        if message["type"] != "http.request":  # the client left
                            gone = True
                            break
                        body = message.get("body", b"")
                        if body:
                            if not self._room(me, len(body)):
                                busy = True
                                break
                            chunks.append(body)
                            me.held += len(body)
                            self._held += len(body)
                        if not message.get("more_body", False):
                            break
            except TimeoutError:  # late, or displaced: the request is over, the rest of its body unread
                late = True
            finally:
                self._arriving.pop(me, None)  # whole, refused, gone or late: its place goes back
            if late or gone or busy:  # its bytes go back before it is answered
                chunks.clear()
                self._release(me)
            if late and me.displaced:
                self.observe("body_displaced")
                return await self._refuse(send, 408, "the request body was still arriving when the server needed its "
                                          "place for other requests (RECEIPTDB_BODY_BUFFERS, "
                                          "RECEIPTDB_BODY_BUFFER_BYTES); send it again, faster")
            if late:
                self.observe("body_late")
                return await self._refuse(send, 408, f"the request body took longer than {self.seconds:g} s to arrive "
                                          "(RECEIPTDB_BODY_TIMEOUT)")
            if gone:
                return await _answer_no_one(send)
            if busy:
                self.observe("body_busy")
                return await self._refuse(send, 503, "the server holds as many request bodies waiting for their turn "
                                          "as it may (RECEIPTDB_BODY_BUFFER_BYTES); retry shortly",
                                          [(b"retry-after", b"1")])
            whole = chunks[0] if len(chunks) == 1 else b"".join(chunks)
            chunks.clear()
            given = False

            async def replay():  # the whole body, then the client's next word (its disconnect)
                nonlocal given, whole
                if not given:
                    given = True
                    message, whole = {"type": "http.request", "body": whole, "more_body": False}, b""
                    return message
                return await receive()

            # The body's bytes count here until the gate says the request has its turn (it is then one of
            # RECEIPTDB_POOL_SIZE being served), or until the request is over.
            scope[ADMITTED] = lambda: self._release(me)
            await self.app(scope, replay, send)
        finally:
            self._release(me)


class ConcurrencyGate:
    """Admit at most `limit` requests at a time, the size of the database pool (issue hunt H-019).

    Routes, the `ledger` dependency and authentication run in Starlette's thread pool (40 threads)
    and each takes a pooled connection. With more requests in flight than threads plus connections,
    every thread can end up waiting for a connection while the requests holding connections wait for a
    thread: nothing moves until the pool times out. Requests beyond the limit wait here, in the event
    loop and without a thread, so a thread never waits for a connection it can't get. A request that
    waits longer than `timeout` gets the same 503 as a busy pool. A request reaches the gate with its body whole
    (`WholeBody`), so a slot is never held waiting for a client. /health, /ready and /metrics bypass the gate, so
    probes answer under load (under `--root-path` too): /ready still checks the database, with its own short timeout.

    Requests that may write (anything but GET, HEAD and OPTIONS and the search routes, and the change feed's GET, which
    stamps the events it lists) take at most `writes(limit)` of the slots (FZ-4): the rest are kept for reads. Where every commit waits for a synchronous standby that is gone,
    writes then hold those slots and their connections, waiting, while searches, reads and `/ready` go on through the
    others, instead of every replica leaving the load balancer for want of a connection. Writes peak at about four at
    once per process (M5-41's grid), so the cap of eight at the default ten costs them nothing.
    """

    READS = frozenset({"GET", "HEAD", "OPTIONS"})
    READ_POSTS = frozenset({"/v1/search", "/v1/memory/search"})  # searches only read (M6-34)
    # A GET that commits: the feed read gives committed events their positions and forks the feed (ADR-0017, migration
    # 0033), so with the standby gone the first poll waits at COMMIT like a write and each one after it on the stamp's
    # lock until its timeout. Counted as reads, one consumer's polls held the reads' reserve (run on the pair).
    WRITE_GETS = frozenset({"/v1/events"})

    @staticmethod
    def writes(limit: int) -> int:
        """The slots writes may hold at once: all but a fifth (at least one) of `limit`, and one when `limit` is one."""
        return max(1, limit - max(1, limit // 5))

    def __init__(self, app, limit: int, timeout: float, exempt: tuple[str, ...] = ("/health", "/ready", "/metrics"),
                 observe=None):
        self.app, self.limit, self.timeout, self.exempt = app, limit, timeout, exempt
        self.observe = observe or (lambda outcome: None)  # admitted, queued, shed, dropped (metrics)
        self._sem: asyncio.Semaphore | None = None
        self._writes: asyncio.Semaphore | None = None

    @staticmethod
    def _path(scope) -> str:
        """The route path: under `--root-path`, scope["path"] starts with the root path."""
        path, root = scope["path"], scope.get("root_path", "")
        return path[len(root):] if root and path.startswith(root) else path

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        admitted = scope.get(ADMITTED) or (lambda: None)  # `WholeBody` stops counting the body's bytes as waiting
        path = self._path(scope)
        if path in self.exempt:
            admitted()
            return await self.app(scope, receive, send)
        if self._sem is None:
            self._sem = asyncio.Semaphore(self.limit)
            self._writes = asyncio.Semaphore(self.writes(self.limit))
        write = (scope.get("method", "GET") not in self.READS and path not in self.READ_POSTS) or path in self.WRITE_GETS
        if not self._sem.locked() and not (write and self._writes.locked()):
            await self._take(write)  # both free: no wait
            self.observe("admitted")
            admitted()
        else:
            self.observe("queued")
            waited = await self._wait(receive, send, write)
            if waited is None:  # shed (answered 503) or dropped (the client left): nothing to serve
                return
            admitted()
            buffered, pending = waited
            if buffered or pending is not None:
                original = receive

                async def receive():  # what arrived while waiting comes first, then the rest
                    nonlocal pending
                    if buffered:
                        return buffered.pop(0)
                    if pending is not None:  # a read in flight when the slot came: its message is the next one
                        task, pending = pending, None
                        return await task
                    return await original()
        try:
            await self.app(scope, receive, send)
        finally:
            self._give_back(write)

    async def _take(self, write: bool) -> None:
        """A write's share first, then a slot; a cancelled wait for the slot gives the share back."""
        if write:
            await self._writes.acquire()
            try:
                await self._sem.acquire()
            except BaseException:
                self._writes.release()
                raise
        else:
            await self._sem.acquire()

    def _give_back(self, write: bool) -> None:
        self._sem.release()
        if write:
            self._writes.release()

    async def _wait(self, receive, send, write: bool = False) -> tuple[list, asyncio.Future | None] | None:
        """Wait for a slot while watching the connection: a client that disconnects while queued is
        dropped instead of served (issue hunt FB2-7), and body chunks that arrive meanwhile are kept for
        the app. Returns the kept messages and the read still in flight, if any, or None when the request
        was shed or dropped. The in-flight read is handed to the app, never cancelled: a cancelled
        `receive()` can drop the message it had just taken, and the app then waits for a body that
        already arrived (found by the audit reproductions, 2026-09-30)."""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.timeout
        acquire = asyncio.ensure_future(self._take(write))
        reader = asyncio.ensure_future(receive())
        buffered: list = []
        admitted = complete = False
        try:
            while True:
                done, _ = await asyncio.wait({t for t in (acquire, reader) if t is not None},
                                             timeout=max(0.0, deadline - loop.time()), return_when=asyncio.FIRST_COMPLETED)
                if reader is not None and reader in done:
                    message = reader.result()
                    if message["type"] == "http.disconnect":
                        self.observe("dropped")
                        await _answer_no_one(send)  # nobody reads it; a layer outside needs a response to count
                        return None
                    if complete:  # a body message after the body ended: not a real server; stop watching
                        reader = None
                        continue
                    buffered.append(message)
                    complete = not message.get("more_body", False)
                    reader = asyncio.ensure_future(receive())  # the next chunk, or the disconnect
                if acquire in done:
                    admitted = True
                    self.observe("admitted")
                    return buffered, reader
                if not done:  # the timeout: the same answer as a busy pool
                    self.observe("shed")
                    body = json.dumps({"error": "Unavailable", "detail": "the database is busy or unreachable; retry shortly"})
                    await send({"type": "http.response.start", "status": 503,
                                "headers": [(b"content-type", b"application/json"), (b"retry-after", b"1")]})
                    await send({"type": "http.response.body", "body": body.encode()})
                    return None
        finally:
            if not acquire.done():
                acquire.cancel()
            if not admitted and reader is not None and not reader.done():  # the request is over: stop reading
                reader.cancel()
            if acquire.done() and not acquire.cancelled() and not admitted:  # a slot won too late: give it back
                if acquire.exception() is None:
                    self._give_back(write)


class TenantShare:
    """At most `share` requests in flight per tenant. A tenant whose requests are blocked (on its own locks,
    say) can then hold that many gate slots, never all of them (issue hunt FB2-9)."""

    def __init__(self, share: int):
        self.share = max(1, share)
        self._inflight: dict[str, int] = {}
        self._lock = threading.Lock()

    def enter(self, tenant: str) -> bool:
        with self._lock:
            if self._inflight.get(tenant, 0) >= self.share:
                return False
            self._inflight[tenant] = self._inflight.get(tenant, 0) + 1
            return True

    def leave(self, tenant: str) -> None:
        with self._lock:
            n = self._inflight.get(tenant, 0) - 1
            if n <= 0:
                self._inflight.pop(tenant, None)
            else:
                self._inflight[tenant] = n


def _access(request: Request) -> Access:
    """What this request's caller may read and write, from its key (roadmap M2-16): the ledger enforces it.
    No key context (the single break-glass key, or a local server without one) may do everything."""
    key = getattr(request.state, "key", None)
    if key is None:
        return Access(may_bypass=True, sees_withdrawn=True, admin=True)
    scopes = set(getattr(key, "scopes", None) or ())  # a SCIM token's context has no scopes: the least access
    fixed = getattr(key, "principals", None)
    return Access(principals=tuple(fixed) if fixed is not None else None,
                  may_bypass="admin" in scopes and not getattr(key, "bound", False),
                  sees_withdrawn=bool({"audit", "admin"} & scopes), admin="admin" in scopes,
                  user=getattr(key, "user", None), max_trust=getattr(key, "max_trust", None),
                  labels_floor=getattr(key, "labels_floor", None))


def _caller_name(request: Request) -> str:
    """Who made an administrative request, for the log: a signed-in user's name (a staff identifier, kept as ADR-0019
    and ADR-0027 point 7 have it), a key's ID, or the deployment's API key."""
    key = getattr(request.state, "key", None)
    if key is None:
        return "the API key"
    user = getattr(key, "user", None)
    return f"user {user}" if user else f"key {getattr(key, 'key_id', '?')}"


def _any_user_id(app: FastAPI) -> None:
    """The memory user routes registered with `{user_id:path}` (GB-13) keep the plain `{user_id}` template as their
    `path`, the one string the scopes (`ROUTE_SCOPES`), tiers, access log, metrics and reference are keyed on; FastAPI
    matches on the pattern compiled at registration and documents `path_format`, which is that template already."""
    for route in app.router.routes:
        if isinstance(route, APIRoute) and "{user_id:path}" in route.path:
            route.path = route.path_format
            # The converter's `.*` stops at a line break and `$` matches before a last one, so `victim%0A` was read as
            # `victim` (another user's memories) and `a%0Ab` reached no route: any character, to the path's very end.
            route.path_regex = re.compile(route.path_regex.pattern.removesuffix("$") + r"\Z", re.DOTALL)


def create_app(dsn: "config.Dsn | None" = None, schema: str | None = None, api_key: str | None = None,
               embedder=None, memory_model=None, memory_embedder=None) -> FastAPI:
    """Build the app. `embedder` and `memory_model` enable the /v1/memory endpoints (from the environment:
    RECEIPTDB_EMBED_MODEL and RECEIPTDB_MEMORY_MODEL; the embedder alone enables /mcp). `memory_embedder`
    (RECEIPTDB_MEMORY_EMBED_MODEL) embeds memories with a model of their own, kept in a side index."""
    if embedder is None and memory_model is None:
        embedder, memory_model = _memory_from_env()
    if memory_embedder is None and config.get("RECEIPTDB_MEMORY_EMBED_MODEL"):
        from .embedders import embedder_from_spec
        memory_embedder = embedder_from_spec(config.get("RECEIPTDB_MEMORY_EMBED_MODEL"))
    grounding = _grounding_from_env()
    dsn = dsn or config.conninfo("RECEIPTDB_DSN")  # a function reading the file at each connection, when file-backed
    schema = schema or config.get("RECEIPTDB_SCHEMA")
    api_key = api_key if api_key is not None else config.get("RECEIPTDB_API_KEY")
    # The key being rotated out (ADR-0033): read with the current key's, checked by the one validator `config check` runs
    from .apikeys import PreviousKey, key_rules, metrics_rule
    key_settings = {"RECEIPTDB_API_KEY": api_key, "RECEIPTDB_API_KEY_PREVIOUS": config.get("RECEIPTDB_API_KEY_PREVIOUS"),
                    "RECEIPTDB_API_KEY_PREVIOUS_UNTIL": config.get("RECEIPTDB_API_KEY_PREVIOUS_UNTIL")}
    key_errors, key_warnings = key_rules(key_settings)
    if key_errors:
        raise config.ConfigError("RECEIPTDB_API_KEY_PREVIOUS", None, "", "; ".join(key_errors))
    # The rate limit per caller (ADR-0033, decision 89 (1): off by default), charged on the verified identity only, and
    # in Enterprise between the authenticator and the quota meter, so a request refused here costs no quota (FH-6).
    from .ratelimit import KeyedBuckets
    rate = config.get("RECEIPTDB_RATE_LIMIT") or 0
    callers = KeyedBuckets(rate, config.get("RECEIPTDB_RATE_BURST") or max(1.0, 2 * rate)) if rate else None

    def rate_limit(identity: str, tenant: str | None = None) -> None:
        if callers is None:
            return
        wait = callers.take(identity)
        if wait:
            if _metrics is not None:
                _metrics.RATE_LIMITED.labels(identity.split(":", 1)[0], _metrics.tenant_label(tenant)).inc()
            raise HTTPException(429, f"rate limit: at most {rate:g} requests a second for this caller",
                                headers={"Retry-After": str(max(1, math.ceil(wait)))})
    # Failed authentication throttled per client address (ADR-0033, decision 89 (2) and (4): off by default, since behind
    # a proxy that isn't trusted to forward the client's address every client shares the proxy's). Its hard form: an
    # address out of tokens gets 429 before its credentials are compared, whatever it sends, until it refills. The gate
    # takes the token before the comparison, in one step, and any outcome but a 401 gives it back: a gate that only read
    # the bucket let a concurrent burst all reach the comparison (GA-7). A request that finds the address's last tokens
    # held by comparisons still under way waits for them rather than being refused (`ratelimit.FailureThrottle`).
    from .ratelimit import FailureThrottle, address_key
    per_minute = config.get("RECEIPTDB_AUTH_FAILURES_PER_MINUTE") or 0
    failures = FailureThrottle(KeyedBuckets(per_minute / 60.0, per_minute)) if per_minute else None

    # A request with no client address (in-process, a Unix socket) has no address to throttle: it is never charged,
    # rather than every such caller sharing one bucket that one failure empties for all (FJ-6).
    def auth_gate(request: Request) -> None:
        if failures is not None and request.client and request.client.host:
            wait = failures.enter(address_key(request.client.host))
            if wait:
                raise HTTPException(429, "too many failed authentications from this address",
                                    headers={"Retry-After": str(max(1, math.ceil(wait)))})

    def auth_done(request: Request, failed: bool) -> None:
        """After `auth_gate` let the request through, always: a failed authentication (a 401) keeps its token spent,
        anything else gives it back."""
        if failures is not None and request.client and request.client.host:
            failures.leave(address_key(request.client.host), failed)
    previous_key = PreviousKey(key_settings["RECEIPTDB_API_KEY_PREVIOUS"], key_settings["RECEIPTDB_API_KEY_PREVIOUS_UNTIL"],
                               log, _metrics.API_KEY_REQUESTS if _metrics is not None else None)

    from .scanners import from_env as scanners_from_env
    scanners = scanners_from_env()  # RECEIPTDB_SCAN, in its order (roadmap M3-11)
    scan_on_error = config.get("RECEIPTDB_SCAN_ON_ERROR")
    pii_on_error = config.get("RECEIPTDB_PII_ON_ERROR")  # the detector's own (ADR-0032's amendment for M4-30, A)

    pool_size = config.get("RECEIPTDB_POOL_SIZE")
    pool_timeout = config.get("RECEIPTDB_POOL_TIMEOUT")
    # RECEIPTDB_POOLER=transaction: each request is one transaction with SET LOCAL search_path, and the
    # work that needs a session of its own goes through RECEIPTDB_DIRECT_DSN (roadmap M1-01, ADR-0002).
    transactional = pooling.transaction_mode()
    implicit_search = config.get("RECEIPTDB_SEARCH_IMPLICIT")  # M6-34 (a); read once, at start
    direct_dsn = pooling.direct_dsn(dsn)
    # Statement, lock and idle-in-transaction timeouts for every request, and the cascades' own ceiling
    # (roadmap M1-06): set per session on the pool's connections, or per transaction behind a pooler.
    timeouts = pooling.timeouts_from_env(pooling.SERVER_DEFAULTS)
    max_body = config.get("RECEIPTDB_MAX_BODY_BYTES")
    # Build the search index in the background once a ledger has enough vectors to need one (H-005). On by
    # default since GH-14 (decision 122): one build at a time in a process, every tenant's included, under the one
    # memory cap every build has (RECEIPTDB_INDEX_BUILD_MEMORY_MB), and a schema whose build failed backs off
    # (INDEX_RETRY_SECONDS, doubling to about an hour). `off` leaves it to `receipt index build` or the Helm job,
    # and the server only warns.
    auto_index = config.get("RECEIPTDB_AUTO_INDEX")
    # The default schema's webhook endpoint (ADR-0028); a URL without a secret in the whsec_ form stops the start.
    webhook_target = None
    if config.get("RECEIPTDB_WEBHOOK_URL"):  # imported only when configured
        from .webhooks import target_from_env
        webhook_target = target_from_env()
    # The SIEM export (M3-22): the deployment's sinks; a combination that doesn't work stops the start.
    from .siem import sinks_from_env
    siem_sinks = sinks_from_env()
    from .dsr import Transcend
    transcend = Transcend.from_env()  # POST /v1/dsr/transcend, when RECEIPTDB_TRANSCEND_SOMBRA_URL is set (M3-09)
    transcend_per_tenant = config.get("RECEIPTDB_TRANSCEND_REQUIRE_TENANT")  # the bare URL refused (BI-4)
    from .onetrust import OneTrust
    onetrust = OneTrust.from_env()  # OneTrust's subtasks, polled, when RECEIPTDB_ONETRUST_URL is set (M3-24)
    from .answer_spans import sinks_from_env as span_sinks_from_env
    span_sinks = span_sinks_from_env()  # answer receipts as spans to Langfuse and Phoenix (M3-07); none unless configured
    from .openlineage import sink_from_env as lineage_sink_from_env
    lineage_sink = lineage_sink_from_env()  # the OpenLineage export to a catalog (M3-08); None unless configured

    def configure(conn):
        # bounded as the checkout's ping is: a pool worker never waits on a pooler whose database is down
        with pooling.socket_deadline(conn, pooling.POOL_CHECK_DEADLINE):
            conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
        if not transactional:  # behind a transaction pooler the session's settings don't follow the request
            with pooling.socket_deadline(conn, pooling.POOL_CHECK_DEADLINE):
                pooling.apply_session_timeouts(conn, timeouts)
        else:  # the search routes' guard (M6-34): server-side cursors refused on an armed connection
            pooling.install_guard(conn)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        index_closing.clear()  # started again after a stop (a test's second client): builds may start again
        if transactional:
            if not config.get("RECEIPTDB_DIRECT_DSN"):
                raise ReceiptError("RECEIPTDB_POOLER=transaction needs RECEIPTDB_DIRECT_DSN: a connection that "
                                   "bypasses the pooler, for the schema setup, webhook delivery, index builds and "
                                   "vector rebuilds, which hold session state (docs/ops/postgres.md)")
            check_session_pooling(direct_dsn, what="RECEIPTDB_DIRECT_DSN")
            if implicit_search:  # the searches' pipelined statements are tested with one PgBouncer (FZ-15)
                version, why = pooling.pooler_version(dsn)
                if warning := pooling.pooler_warning(version):
                    log.warning("%s", warning)
                elif version is None:
                    log.info("the transaction pooler's version couldn't be read (%s): searches behind PgBouncer are "
                             "tested with %s; add the role to PgBouncer's stats_users to have it checked", why,
                             ".".join(map(str, pooling.TESTED_PGBOUNCER)))
        else:
            check_session_pooling(dsn)  # before anything uses session state (audit F-5)
        # FZ-5: before anything is migrated, the direct DSN must reach the database RECEIPTDB_DSN does (where both
        # already hold the schema; a first start is checked once the pool is open, below)
        separate_direct = config.resolve(direct_dsn) != config.resolve(dsn)
        if separate_direct:
            with psycopg.connect(config.resolve(dsn), autocommit=True, prepare_threshold=None,
                                 connect_timeout=pooling.CONNECT_TIMEOUT) as through, \
                    pooling.connect(direct_dsn, autocommit=True) as around:
                dbwatch.compare_at_start(dbwatch.incarnation_if_any(through, schema, incarnation_home()),
                                         dbwatch.incarnation_if_any(around, schema, incarnation_home()))
        setup = Ledger.connect(direct_dsn, schema)  # creates the schema and runs migrations
        setup.init_schema()
        from .webhooks import feed_start
        started = feed_start(setup)  # the exports' "from now", before the first request (G-38)
        # Synchronous replication is the supported HA configuration (M5-10): the database watch's first reading, once
        # the pool is open, logs its warnings, and logs them again while they last (FZ-8). FZ-5 again once the pool is
        # open: a first start, where neither side held the schema before the setup.
        direct_incarnation = incarnation.current(setup.conn, schema, incarnation_home()) if separate_direct else None
        setup.close()
        if not api_key:
            log.warning("RECEIPTDB_API_KEY is not set: the API is unauthenticated. Bind to localhost only.")
        if keyless() and configured_hosts is None and config.get("RECEIPTDB_ALLOW_UNAUTHENTICATED"):
            # the waiver means callers beyond this machine, and every one of them names another host (GB-5)
            log.warning("RECEIPTDB_ALLOW_UNAUTHENTICATED is set and RECEIPTDB_ALLOWED_HOSTS is not: only requests "
                        "that name localhost, 127.0.0.1 or ::1 as their Host are answered, and any other (a probe "
                        "by address too) gets 421. List the names this server is reached by")
        for warning in key_warnings + metrics_rule(
                {"RECEIPTDB_METRICS": metrics_on, "RECEIPTDB_METRICS_TOKEN": config.get("RECEIPTDB_METRICS_TOKEN"),
                 "RECEIPTDB_METRICS_PUBLIC": config.get("RECEIPTDB_METRICS_PUBLIC")},
                bool(api_key) or app.state.key_authenticator is not None):
            log.warning("%s", warning)
        if not config.get("RECEIPTDB_SUBJECT_SECRET") and not any(config.get(k) for k in config.MASTER_KEY_SOURCES):
            log.warning("RECEIPTDB_SUBJECT_SECRET is not set: what erasure keeps of subjects, URIs and content are "
                        "unkeyed hashes, which anyone with the database can confirm a guess against (docs/limitations.md)")
        prepared_search = psycopg.Pipeline.is_supported() and (  # where a search is prepared (M6-34 (b): armed)
            config.get("RECEIPTDB_POOLER_PREPARED") and implicit_search if transactional
            else config.get("RECEIPTDB_SEARCH_FEWER_MESSAGES") or config.get("RECEIPTDB_ANN_PIPELINE"))
        # Only when set `on` explicitly: on by default, it does nothing behind a transaction pooler without being asked to
        if config.is_set("RECEIPTDB_SEARCH_GENERIC_PLAN") and config.get("RECEIPTDB_SEARCH_GENERIC_PLAN") and not prepared_search:
            log.warning("RECEIPTDB_SEARCH_GENERIC_PLAN does nothing here: it needs a search that is prepared, which "
                        "takes RECEIPTDB_SEARCH_FEWER_MESSAGES=on (or RECEIPTDB_ANN_PIPELINE=on), a libpq with "
                        "pipeline mode (14 or later); under RECEIPTDB_POOLER=transaction instead RECEIPTDB_POOLER_PREPARED=on "
                        "and RECEIPTDB_SEARCH_IMPLICIT on")
        # Connections are checked when taken (M5-39: pinged only when idle a second or more, or when the server has
        # sent something), so a database restart or failover costs no failed requests but those on a connection used
        # under a second before it: one 503 with Retry-After each, and the pool replaces the connection.
        kwargs = {"row_factory": dict_row, "autocommit": True}
        if transactional:
            # Off: a pooler may send the EXECUTE to a backend that never saw the PREPARE. On: only the statements that
            # ask (the indexed search's); a write's would cost PgBouncer a send each and gain nothing (`pooling`)
            kwargs["prepare_threshold"] = (pooling.PREPARE_ON_REQUEST if config.get("RECEIPTDB_POOLER_PREPARED")
                                           else None)
        if transactional:  # the search routes' guard (M6-34), under tracing's cursor when tracing is on
            kwargs["cursor_factory"] = pooling.pool_cursor_class(tracing.enabled())
        elif tracing.enabled():  # a client span per statement; without tracing, the pool's own (GK-1, `pooling.replan_cursor_class`)
            kwargs["cursor_factory"] = tracing.traced_cursor_class()
        app.state.pool = pooling.ReconnectingPool(dsn, configure=configure, kwargs=kwargs,
                                                  min_size=1, max_size=pool_size, timeout=pool_timeout,
                                                  max_lifetime=config.get("RECEIPTDB_POOL_MAX_LIFETIME"),
                                                  check=pooling.check_idle, open=True,
                                                  unique_names=transactional and config.get("RECEIPTDB_POOLER_PREPARED"))
        if separate_direct:
            try:
                with pooled() as conn:
                    pooled_incarnation = incarnation.current(conn, schema, incarnation_home())
            except (psycopg.errors.InvalidSchemaName, psycopg.errors.UndefinedFunction,
                    psycopg.errors.UndefinedTable) as e:  # the schema the setup made isn't in the pool's database
                raise dbwatch.DirectDsnMismatch(dbwatch.mismatch_message(
                    f"none: {str(e).strip().splitlines()[0]}", direct_incarnation)) from None
            dbwatch.compare_at_start(pooled_incarnation, direct_incarnation)
        app.state.database_watch = start_database_watch(separate_direct)  # FZ-4, FZ-5, FZ-8
        tenants = app.state.tenant_schemas() if app.state.tenant_schemas is not None else []
        if app.state.tenant_schemas is not None:  # GH-6: each tenant's statements are pg_stat_statements entries
            from . import statements
            try:
                with pooled() as conn:
                    if said := statements.warning(statements.setting(conn), len(tenants)):
                        log.warning("%s", said)
            except psycopg.Error as e:  # a check, never a reason not to start
                log.warning("couldn't read pg_stat_statements.max: %s", str(e).strip().splitlines()[0])
        for schema_name in [schema, *tenants]:
            prepare_ledger(schema_name)  # every tenant's conversion and rebuild, in the background (M3-03)
            _check_index(schema_name)  # say so when a ledger has outgrown exact search (H-005)
        app.state.search_retirement.track([schema, *tenants])  # the daily full walk reaches a quiet ledger too (GH-12)
        watch = app.state.incarnation_watch = start_incarnation_watch()  # a crash or failover while it runs (M5-10)
        checkpoint_worker = app.state.checkpoint_worker = start_checkpoint_worker()  # replays' totals (GK-6)
        # Push lifecycle events (ADR-0028): the default schema's endpoint from the environment, and each tenant's
        # (Enterprise), by one scheduler on direct connections: its rounds hold session locks, never through the pooler.
        scheduler = None
        sources = []
        if webhook_target is not None:
            from .webhooks import default_endpoint
            hook = default_endpoint(direct_dsn, schema, webhook_target)
            sources.append(lambda connect, hook=hook: [hook])
            from .webhooks import public_url
            log.info("delivering lifecycle events to %s", public_url(webhook_target.url))  # no userinfo (GB-14)
        if app.state.webhook_source is not None:
            sources.append(app.state.webhook_source)
        if siem_sinks:  # the audit log of the default schema and every tenant's, to each sink (M3-22)
            from .siem import Source
            from .webhooks import public_url
            sources.append(Source.from_env(siem_sinks, schema, app.state.tenant_list, started=started))
            log.info("exporting the audit log to %s", ", ".join(f"{s.name} ({public_url(s.url)})" for s in siem_sinks))
        if span_sinks:  # the default schema's answers, as spans (M3-07); the round's ledger gets a request's codec
            from .answer_spans import Source as SpanSource
            from .webhooks import public_url

            def span_setup(led):
                if app.state.ledger_setup is not None:
                    app.state.ledger_setup(led)
            sources.append(SpanSource.from_env(span_sinks, schema, span_setup, started=started))
            log.info("exporting answers as spans to %s", ", ".join(f"{s.name} ({public_url(s.url)})" for s in span_sinks))
        if lineage_sink is not None:  # the default schema's log, as OpenLineage runs (M3-08)
            from .openlineage import Source as LineageSource
            from .webhooks import public_url
            sources.append(LineageSource.from_env(lineage_sink, schema, started=started))
            log.info("exporting lineage to %s", public_url(lineage_sink.url))
        if sources:
            from .webhooks import Scheduler
            scheduler = Scheduler(direct_dsn, sources)
            scheduler.start()
        app.state.webhooks = scheduler
        for worker in app.state.background:
            worker.start()
        app.state.metrics_sampler = start_metrics_sampler() if metrics_on else None
        try:
            if app.state.mcp is not None:
                async with app.state.mcp.session_manager.run():
                    yield
            else:
                yield
        finally:  # the requests have ended: the denials' last summaries first, owed since their last line (GH-5)
            for line in denial_limiter.flush() if denial_limiter is not None else ():
                log.warning("%s", line)
            index_closing.set()  # a background build still queued won't start; a running one runs on
            with index_cond:
                index_cond.notify_all()
            app.state.search_retirement.stop()
            if app.state.metrics_sampler is not None:
                app.state.metrics_sampler.stop()
            for worker in app.state.background:
                worker.stop()
            watch.stop()
            app.state.incarnation_watch = None
            checkpoint_worker.stop()
            app.state.database_watch.stop()
            if scheduler:
                scheduler.stop()
            queue.stop()  # what hasn't started won't, nor will a retry; what has runs on, on its own connection
            app.state.pool.close()

    app = FastAPI(title="ReceiptDB", version=__version__, lifespan=lifespan,
                  description="Provenance-native storage for AI-derived data.", **_no_fastapi_telemetry())
    if not any(getattr(h, "_receiptdb", False) for h in logging.getLogger().handlers):
        logs.configure()  # worker processes build the app from the environment: same lines, same fields (M1-09)
    from . import pinning
    pinning.start()  # a worker under `receipt serve` pins itself, logged, before the lifespan starts threads (M5-41)
    if not tracing.enabled():
        tracing.configure()  # RECEIPTDB_TRACING=on: spans for requests, statements and cascades (M1-11)
    metrics_on = _metrics is not None and config.get("RECEIPTDB_METRICS")
    observe_gate = _metrics.observe_gate if metrics_on else None

    @app.middleware("http")
    async def request_context(request: Request, call_next):
        """A request ID on every log line of the request and in the response, and one access line (M1-09)."""
        rid = logs.new_request_id(request.headers.get(logs.HEADER))
        token = logs.REQUEST_ID.set(rid)
        route_token = logs.REQUEST_ROUTE.set({})  # filled once the router has matched (`auth`), for the ring
        started = request.state.started = time.perf_counter()
        status = 500
        with tracing.attached(tracing.extract(request.headers)), \
                tracing.span(f"{request.method} {request.url.path}", "server", **{
                    "http.request.method": request.method, "receiptdb.request_id": rid}) as span:
            try:
                response = await call_next(request)
                status = response.status_code
                response.headers[logs.HEADER] = rid
                return response
            except Exception:  # an unhandled error: the traceback carries the request ID; Starlette's 500 follows
                # the route's template, as the access line: a path holds identifiers, a subject's among them (GB-15)
                log.exception("unhandled error in %s %s", request.method,
                              getattr(request.scope.get("route"), "path", None) or "unmatched")
                raise
            finally:
                route = request.scope.get("route")
                path = getattr(route, "path", None) or "unmatched"  # the template, never the raw path
                tenant = getattr(getattr(request.state, "key", None), "tenant", None)
                if span is not None:
                    span.update_name(f"{request.method} {path}")
                    span.set_attribute("http.route", path)
                    span.set_attribute("http.response.status_code", status)
                    if tenant:
                        span.set_attribute("receiptdb.tenant", tenant)
                if path not in ("/health", "/ready", "/metrics"):  # probes and scrapes would drown the log
                    logs.log_access(request.method, path, status, started, tenant,
                                    request.client.host if request.client else None)
                logs.REQUEST_ID.reset(token)
                logs.REQUEST_ROUTE.reset(route_token)

    app.add_middleware(ConcurrencyGate, limit=pool_size, timeout=pool_timeout, observe=observe_gate)  # no pool deadlock
    app.add_middleware(WholeBody, seconds=config.get("RECEIPTDB_BODY_TIMEOUT"), most=config.get("RECEIPTDB_BODY_BUFFERS"),
                       most_bytes=max(max_body, config.get("RECEIPTDB_BODY_BUFFER_BYTES")),
                       observe=observe_gate)  # a slot only for a whole body (GB-4)
    app.add_middleware(HeaderAuth, decide=lambda s: header_auth(s),
                       waits=lambda: failures is not None)  # no slot for a refused key (GB-4); the throttle may wait
    app.add_middleware(BodyLimit, max_bytes=max_body)  # refused before the gate or any handler
    cors_origins = config.cors_origins(config.get("RECEIPTDB_CORS_ORIGINS"))  # ConfigError names a malformed item (EO-1)
    if cors_origins:
        # Outermost, so a preflight is answered before anything else and a refusal (401, 413, 503) still carries the
        # header a browser needs to show it. The routes take a bearer header, never a cookie: no credentials (M6-22).
        from starlette.middleware.cors import CORSMiddleware
        app.add_middleware(CORSMiddleware, allow_origins=list(cors_origins), allow_credentials=False,
                           allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
                           allow_headers=["Authorization", "Content-Type", logs.HEADER, "X-ReceiptDB-Tenant"],
                           expose_headers=[logs.HEADER, "Retry-After"])  # what a page may read: the id, the retry hint
    configured_hosts = config.get("RECEIPTDB_ALLOWED_HOSTS")
    configured_hosts = frozenset(host_name(h) for h in configured_hosts) if configured_hosts else None

    def keyless() -> bool:
        return not api_key and app.state.key_authenticator is None

    def allowed_hosts() -> frozenset[str] | None:
        """The host names a server without authentication answers for (GB-5), or None for any: with authentication,
        the key is the boundary and any name is answered."""
        if not keyless():
            return None
        return configured_hosts if configured_hosts is not None else frozenset(LOOPBACK_NAMES)
    app.state.allowed_hosts, app.state.keyless = allowed_hosts, keyless  # the /mcp transport's guard reads them
    app.add_middleware(LoopbackBoundary, hosts=allowed_hosts, keyless=keyless, origins=tuple(cors_origins or ()))
    app.add_middleware(NoSniff)
    # Set by extensions (ReceiptDB Enterprise): (ledger, user) -> tuple of principals; dict -> signed dict.
    app.state.principal_resolver = None
    app.state.document_signer = None
    # (request, authorization header) -> key context with .schema and .scopes; raises HTTPException(401).
    app.state.key_authenticator = None
    app.state.rate_limit = rate_limit  # Enterprise's authenticators charge it with the identity they verified
    app.state.auth_gate, app.state.auth_done = auth_gate, auth_done  # SCIM's own authentication uses them too
    # Ledger -> None, applied to every request's ledger (e.g. attaching a content codec).
    app.state.ledger_setup = None
    # Ledger -> bool, run once per schema in the background on a session connection, never in a request
    # (e.g. converting a ledger to sealed vectors): `prepare_ledger`, at startup and when a request asks.
    # False means the ledger isn't done (another process is converting it): it's tried again later.
    app.state.ledger_prepare = None
    # () -> the schemas of every Enterprise tenant, for startup checks that cover every ledger.
    app.state.tenant_schemas = None
    # The schema holding the database's incarnation marker (M5-10): None, the default schema's; Enterprise with tenants
    # sets its control schema. `app.state.incarnation_watch` reads it while the server runs.
    app.state.incarnation_home = None
    app.state.incarnation_watch = None
    # (connect) -> the tenants' webhook endpoints, and (conn, schema) -> a tenant's webhooks.Target or None, read in
    # the request's transaction (Enterprise, ADR-0028).
    app.state.webhook_source = None
    app.state.webhook_target = None
    app.state.webhooks = None  # the webhook Scheduler, while it runs (it runs the SIEM sinks' rounds too)
    # (conn) -> [(tenant name, schema)] for every Enterprise tenant, read on the caller's connection (the SIEM export).
    app.state.tenant_list = None
    # (conn, schema) -> whether that Enterprise tenant is disabled (M4-13): a DSR platform's request isn't done there.
    app.state.tenant_disabled = None
    # Extensions' background workers, each with start() and stop() (Enterprise: the audit chain's chainer, ADR-0009):
    # started once the pool is open, stopped before it closes.
    app.state.background = []
    # The MCP server mounted at /mcp (None without an embedder): its session manager runs in the lifespan.
    app.state.mcp = None
    # () -> dict describing the Enterprise licence (set by the extension), reported by /v1/status.
    app.state.license_status = None
    # Enterprise's hooks for the support bundle (`receiptdb_ee.support.hooks`: the licence, each ledger's components,
    # the tenants, the control schema); None: the default schema's core alone; Enterprise unlicensed, only why (FN-7).
    app.state.support_hooks = None
    # The live recheck at the source (Enterprise, ADR-0031): an object with `active(ledger)` (the caller's schema's
    # rechecked connectors, falsy when none), `idle(schema)` (True when known to recheck nothing, with no query),
    # `plan(ledger, [(record ID, origins)], principals, tenant)` (None when nothing behind them is rechecked) and
    # `describe(ledger, connectors)` (/v1/status). A plan's `run()` reads the sources with no connection held and its
    # `decide(ledger)`, on a second connection, returns the record IDs to drop. None: every read is the ledger's alone.
    app.state.recheck = None
    app.state.schema_versions = {}  # (schema, reader): the last version /ready or /v1/status read, while a migration locks it

    def _schema_version(request: Request, led: Ledger, read, reader: str = "status"):
        """`read()` (a schema's version) under `Ledger.bounded`: while a migration locks `schema_versions`, the one this
        process last read there; none read yet raises LockNotAvailable at once (/ready: not ready; /v1/status: 503)."""
        known = request.app.state.schema_versions
        value = led.bounded(read, ledger_module._LOCKED)
        if value is ledger_module._LOCKED:
            if (led.schema(), reader) not in known:
                raise psycopg.errors.LockNotAvailable("schema_versions is locked (a migration under way)")
            return known[(led.schema(), reader)]
        known[(led.schema(), reader)] = value
        return value
    # At most this many in-flight requests per tenant (Enterprise keys), so one tenant's blocked requests
    # never take every gate slot (issue hunt FB2-9). The default schema's key isn't a tenant.
    app.state.tenant_share = TenantShare(config.get("RECEIPTDB_TENANT_SHARE") or max(1, pool_size // 2))

    def authenticate(request: Request, authorization: str | None):
        """The caller's key context (None for the single API key, which has full access to the default schema), or an
        HTTPException. Checks the route's scope for scoped keys; a 401 is charged to the client's address.

        `HeaderAuth` has compared this header with the deployment's keys already, holding the throttle's token
        (`header_auth`): its verdict stands, so no key is compared twice and none without a token (GA-7). A verdict
        that settles the request (the key, a refusal, the throttle's 429) is answered here without the throttle
        again. With Enterprise's authenticator it gives none, and everything happens here, under the throttle as before."""
        said = request.scope.get(HEADER_AUTH)
        verdict = said[1] if said is not None and said[0] == authorization else None
        if isinstance(verdict, HTTPException):  # the throttle's 429, uncompared
            raise verdict
        if verdict == "refused":  # charged to the address when it was compared
            raise HTTPException(401, "missing or invalid API key")
        if verdict in ("current", "previous"):
            return _authenticate(request, authorization, verdict)
        auth_gate(request)  # takes the address's token first; every outcome but a 401 gives it back
        try:
            context = _authenticate(request, authorization, verdict)
        except BaseException as e:
            auth_done(request, failed=isinstance(e, HTTPException) and e.status_code == 401)
            raise
        auth_done(request, failed=False)
        return context

    def _authenticate(request: Request, authorization: str | None, verdict: str | None = None):
        """`verdict` is `header_auth`'s on the deployment's keys (`current`, `previous`, or `unknown`: neither); None
        when it gave none, and they are compared here."""
        compare = verdict is None and bool(authorization)
        if verdict == "current" or (compare and api_key and _same_secret(authorization, f"Bearer {api_key}")):
            if _metrics is not None:
                _metrics.API_KEY_REQUESTS.labels("current").inc()
            rate_limit("api-key")
            return None
        if verdict == "previous" or (compare and previous_key.accepts()
                                     and _same_secret(authorization, f"Bearer {previous_key.key}")):
            previous_key.used()  # acts as the API key does: one key, one identity (decision 89 (6))
            rate_limit("api-key")  # its bucket too: the two forms are one caller
            return None
        authenticator = request.app.state.key_authenticator
        if authenticator is not None:
            key = authenticator(request, authorization)  # raises HTTPException(401) if invalid
            required = ROUTE_SCOPES.get((request.method, request.scope["route"].path), "admin")
            if required not in key.scopes:
                request.state.key = key  # the denial is recorded in the key's tenant, by the key (M3-22)
                raise HTTPException(403, f"this API key lacks the {required!r} scope")
            return key
        if api_key:
            raise HTTPException(401, "missing or invalid API key")
        rate_limit("anonymous")  # an unauthenticated server (loopback only): every caller is one
        return None

    def auth(request: Request, authorization: str | None = Header(None)) -> None:
        if (holder := logs.REQUEST_ROUTE.get()) is not None:  # the route's template for the ring's lines (ADR-0034)
            holder["route"] = request.scope["route"].path
        key = authenticate(request, authorization)
        if key is not None:
            request.state.key = key

    def header_auth(scope) -> bool:
        """`HeaderAuth`'s question (GB-4): does this request go on as it came (True), or with an empty body, to be
        refused by `auth`? On a keyless server every request goes on. With Enterprise's authenticator any credential
        does, since only the database says which are valid: nothing is compared here, and `authenticate` does it all
        under the throttle. Otherwise the `Authorization` header is compared with the deployment's keys here, once,
        with the failed-authentication throttle's leave (`auth_gate`: an address out of tokens is not compared,
        GA-7), and the verdict is left in the scope for `authenticate`: `current` or `previous` (the key), `refused`
        (no key of this server's, charged to the address: only for a route behind `auth`, which answers the 401),
        the throttle's 429, or `unknown` (no key, and the route isn't behind `auth`: it authenticates its own way).
        Only a request `auth` will refuse loses its body."""
        authenticator = app.state.key_authenticator
        if not api_key and authenticator is None:
            return True
        raw = next((v for k, v in scope.get("headers", []) if k == b"authorization"), None)
        authorization = raw.decode("latin-1") if raw is not None else None
        if not authorization:  # nothing to compare: `auth` refuses it, and charges it
            return not behind_auth(scope)
        if authenticator is not None:  # a credential for the database to check, or none
            return bool(authorization.removeprefix("Bearer ").strip()) or not behind_auth(scope)
        request = Request(scope)
        try:
            auth_gate(request)
        except HTTPException as e:  # 429: not compared, whatever it sent
            scope[HEADER_AUTH] = (authorization, e)
            return not behind_auth(scope)
        failed = False
        try:  # the address's token is held: every outcome but a refusal gives it back
            if _same_secret(authorization, f"Bearer {api_key}"):
                verdict = "current"
            elif previous_key.accepts() and _same_secret(authorization, f"Bearer {previous_key.key}"):
                verdict = "previous"
            elif behind_auth(scope):
                verdict, failed = "refused", True
            else:
                verdict = "unknown"
        finally:
            auth_done(request, failed)
        scope[HEADER_AUTH] = (authorization, verdict)
        return verdict != "refused"

    behind: dict[int, bool] = {}  # id(route) -> whether `auth` is among its dependencies (routes live as long as the app)

    def behind_auth(scope) -> bool:
        """Whether the route a request matches depends on `auth` (so its 401 comes from the headers alone). The
        router's own choice: the first route that matches path and method, whatever matched the path alone before it
        (a path's GET registered before its POST); a path no method of which matches is a 405, no body read."""
        from starlette.routing import Match

        def needs(dependant) -> bool:
            return any(d.call is auth or needs(d) for d in dependant.dependencies)
        for route in app.router.routes:
            match, _ = route.matches(scope)
            if match is Match.FULL:
                if id(route) not in behind:
                    dependant = getattr(route, "dependant", None)
                    behind[id(route)] = dependant is not None and needs(dependant)
                return behind[id(route)]
        return False

    def _actor(request: Request, led: Ledger | None = None) -> str | None:
        """Who a request's events are by (`detail.by`, M3-22): `key:<ID>` for an Enterprise key, `user:<name>` for a
        signed-in user (ADR-0019, decision 33; `Ledger.user_actor`'s spelling), `api-key` for the deployment's API key,
        `scim:<ID>` for a tenant's SCIM token and `scim` for the deployment's (the spellings of their rate-limit
        buckets); None on an unauthenticated server."""
        key = getattr(request.state, "key", None)
        scim = getattr(key, "scim", None) if key is not None else getattr(request.state, "scim", None)
        if scim is not None:
            return f"scim:{scim}" if scim else "scim"
        if key is None:
            return "api-key" if api_key else None
        user = getattr(key, "user", None)
        return fold_subject(f"user:{user}") if user else f"key:{getattr(key, 'key_id', '?')}"

    def _request_schema(request: Request) -> str:
        key = getattr(request.state, "key", None)
        return key.schema if key is not None else schema

    def _tenant_slot(request: Request):
        """Take the tenant's share of the gate for this request, or refuse it at once (FB2-9)."""
        tenant = getattr(getattr(request.state, "key", None), "tenant", None)
        if tenant is not None and not request.app.state.tenant_share.enter(tenant):
            if observe_gate is not None:
                observe_gate("tenant_limited")
            raise HTTPException(503, "this tenant has too many requests in flight; retry shortly",
                                headers={"Retry-After": "1"})
        return tenant

    def ledger(request: Request, _valid: None = Depends(valid_first)):
        """The request's ledger on a pooled connection, in the caller's schema (the default or the key's
        tenant). Declared with scope="function" wherever it's depended on: in transaction mode the request
        is one transaction, and it must commit before the response is sent (FastAPI otherwise ends a yield
        dependency after the response), so a client reads its own writes."""
        yield from _ledger(request)

    def search_ledger(request: Request, _valid: None = Depends(valid_first)):
        """`ledger` for a search route's own reads (M6-34): under RECEIPTDB_POOLER=transaction no transaction is
        opened, and each statement carries the request's schema, timeouts and read-only mode in a transaction of its
        own (`pooling.scoped(..., implicit=True)`): a warm indexed search is one round trip, not five. Read-only:
        a write here fails (25006). Anything a search route writes (the recheck's dirty marks) goes through
        `request_ledger`, in a transaction."""
        yield from _ledger(request, implicit=implicit_search)

    def status_ledger(request: Request, _valid: None = Depends(valid_first)):
        """`ledger` for /v1/status, its database work bounded by STATUS_DEADLINE: the wait for a connection (the
        pool's timeout, capped by it), then the scoped BEGIN and settings, the reads and the commit."""
        yield from _ledger(request, deadline=STATUS_DEADLINE)

    def _ledger(request: Request, implicit: bool = False, deadline: float | None = None):
        tenant_schema = _request_schema(request)
        tenant = _tenant_slot(request)
        # `deadline`: the request's database budget. The wait for a connection takes the pool's own timeout, capped by
        # it (a pool-starved request answers 503 touching no connection); the rest, from the checkout on (at least
        # DEADLINE_FLOOR, so a long wait never shuts a healthy connection down at once), is the Deadline on the one held
        bound, started, conn = None, time.monotonic(), None
        pool = request.app.state.pool
        wait = min(pool.timeout, deadline) if deadline else None
        try:
            with pool.connection(timeout=wait) as conn:
                if deadline:
                    bound = pooling.Deadline(max(deadline - (time.monotonic() - started), DEADLINE_FLOOR))
                    bound.attach(conn)
                with pooling.scoped(conn, tenant_schema, transactional, schema, timeouts, implicit=implicit):
                    yield from _request_led(request, conn, tenant_schema)
        except psycopg.Error as e:
            if bound is not None and (raised := bound.unanswered(e)) is not e:
                raise raised from e
            if deadline and not isinstance(e, psycopg.OperationalError) and _went_away(e, conn):
                raise psycopg.OperationalError(f"the database went away during the request ({type(e).__name__}: "
                                               f"{str(e).strip()})") from e  # 503 unavailable, never a 500
            raise
        finally:
            if bound is not None:
                bound.close()
            if tenant is not None:
                request.app.state.tenant_share.leave(tenant)

    def _went_away(e: BaseException, conn) -> bool:
        """Whether `e`, an error other than OperationalError, comes of the database going away under the request: its
        connection broken or closed, a lost connection or a shutdown (pooling.gone) behind it (raised from it, or while
        it was handled, as a SAVEPOINT's ROLLBACK is), or "no active transaction" (25P01) inside the request's own:
        behind a transaction pooler the next statement after the backend died reaches another server, outside it."""
        if conn is not None and (conn.broken or conn.closed):
            return True
        seen = 0
        while e is not None and seen < 8:
            if pooling.gone(e) or getattr(e, "sqlstate", None) == "25P01":
                return True
            e, seen = e.__cause__ or e.__context__, seen + 1
        return False

    def _request_led(request: Request, conn, tenant_schema: str):
        """The request's Ledger on `conn`: the caller's access, actor, guards and hooks."""
        led = Ledger(conn, tenant_schema)
        led.scanners, led.scan_on_error, led.pii_on_error = scanners, scan_on_error, pii_on_error
        led.cascade_timeout = timeouts.cascade
        led.access = _access(request)  # the ledger applies the caller's access itself (M2-16)
        led.actor = _actor(request, led)
        led.write_guard = getattr(request.state, "write_guard", None)  # set by the auth (Enterprise quotas)
        led.setup_wait = WATERMARK_CHECK_WAIT  # holding a main-pool connection: the setup's wait bounded (FY-1)
        if request.app.state.ledger_setup is not None:
            request.app.state.ledger_setup(led)
        if auto_index:
            led.on_index_needed = lambda model, s=tenant_schema: _auto_index(s, model)
        poke_on_status_change(led, tenant_schema)
        # A key the key store doesn't hold is asked for once in this request, not once per hit sealed under
        # it; never across requests, so a key store restored meanwhile is seen by the next one (M5-53).
        memo = getattr(led.codec, "pass_memo", None)
        with memo() if memo is not None else nullcontext():
            yield led

    # The routes that recheck at the source, or call a model, run between two connections, never holding one while
    # they wait (issue hunt FB-11; ADR-0031 T-1): one to read, none while the source or the model answers, another to
    # decide or write.
    request_ledger = contextmanager(ledger)
    request_search_ledger = contextmanager(search_ledger)

    def _plan(request: Request, led: Ledger, records, policy: "Policy | None", need: int | None = None):
        """Phase 1 of the live recheck at the source (Enterprise, ADR-0031), on the request's connection: the plan for
        these records (a list of (ID, origins) in rank order, or a function returning one, called only when something
        is rechecked) read under `policy`, or None: no Enterprise recheck, nothing rechecked here, or a read that checks
        no access. `need`: a search's k, whose top records are rechecked first."""
        rc = request.app.state.recheck
        if rc is None or not rc.active(led):
            return None
        principals = led.read_principals(policy)
        if principals is None:  # a caller who may bypass, reading as nobody in particular
            return None
        return rc.plan(led, records() if callable(records) else records, principals,
                       getattr(getattr(request.state, "key", None), "tenant", None), need)

    def _settle(request: Request, plan, overload: bool = True) -> set[str]:
        """Phases 2 and 3: the sources read with no connection held, then the decision on another connection (twice
        for a search whose top records lost some); the record IDs to drop. A route raises its 404 after this returns,
        so the dirty marks it made are committed; RecheckOverloadedError (503) when a record would drop only because
        the server's slots were busy (`overload` False: the route looks at `plan.overloaded()` itself)."""
        return plan.settle(lambda: request_ledger(request), overload) if plan is not None else set()

    from psycopg_pool import PoolTimeout

    def unavailable(request, e):  # busy (every connection in use) or the database is unreachable: retry
        log.warning("database unavailable: %s", e)
        return JSONResponse({"error": "Unavailable", "detail": "the database is busy or unreachable; retry shortly"},
                            status_code=503, headers={"Retry-After": "1"})
    app.add_exception_handler(PoolTimeout, unavailable)

    def operational(request, e: psycopg.OperationalError):
        """Only a lost or unreachable database is 'unavailable' (audit F-25). Conflicts between
        transactions are retryable; a database limit is the request's fault; anything else is a bug.
        Timeouts (M1-06) and a database out of resources (issue hunt H-016) are retryable 503s."""
        state = getattr(e, "sqlstate", None) or ""
        if not state or state.startswith(("08", "57P")) or state == "25P03":
            return unavailable(request, e)
        if state.startswith("53"):  # disk full, out of memory, too many connections: an operational alert
            log.error("database out of resources (%s): %s", state, e)
            return JSONResponse({"error": "Unavailable", "detail": "the database is out of resources (disk, memory or "
                                 "connections); retry shortly"}, status_code=503, headers={"Retry-After": "5"})
        # A cancel (an operator, a shutdown) and the statement timeout share a state; the time taken tells them
        # apart (the message follows the server's lc_messages).
        elapsed = time.perf_counter() - getattr(request.state, "started", time.perf_counter())
        if state == "57014" and (timeouts.statement is None or elapsed < 0.9 * timeouts.statement):  # a cancel, not the timeout
            return JSONResponse({"error": "Cancelled", "detail": "the database cancelled the request (an operator or a "
                                 "shutdown); nothing it was doing was kept; retry"}, status_code=503,
                                headers={"Retry-After": "1"})
        if state == "57014":  # statement_timeout (a cascade's own ceiling is CascadeTimeoutError, below)
            return JSONResponse({"error": "StatementTimeout", "detail": f"a statement exceeded the statement timeout "
                                 f"({timeouts.statement:g} s, RECEIPTDB_STATEMENT_TIMEOUT); retry, narrow the request, "
                                 "or raise the limit"}, status_code=503, headers={"Retry-After": "1"})
        if state == "55P03":  # lock_timeout: RECEIPTDB_LOCK_TIMEOUT's, or a shorter wait (status's, ledger.STATUS_LOCK_WAIT)
            waited = min(elapsed, timeouts.lock) if timeouts.lock else elapsed
            limit = f"{timeouts.lock:g} s" if timeouts.lock else "unset"
            return JSONResponse({"error": "Busy", "detail": f"waited {waited:.1f} s for a lock held by another request "
                                 f"(RECEIPTDB_LOCK_TIMEOUT is {limit}); retry"},
                                status_code=503, headers={"Retry-After": "1"})
        if state in ("40P01", "40001"):
            return JSONResponse({"error": "Conflict", "detail": "the request conflicted with a concurrent change; retry"},
                                status_code=409, headers={"Retry-After": "1"})
        if state.startswith("54"):
            return JSONResponse({"error": "LimitExceeded", "detail": "the request exceeds a database limit"},
                                status_code=422)
        log.error("database error %s: %s", state, e)
        return JSONResponse({"error": "DatabaseError", "detail": "the database rejected the request"}, status_code=500)
    app.add_exception_handler(psycopg.OperationalError, operational)
    app.add_exception_handler(psycopg.errors.IdleInTransactionSessionTimeout, operational)  # an InternalError

    drained = [0.0]  # when read_only last drained the pool

    def drain_read_only(request) -> None:
        """Replace every pooled connection, at most once a second: one reached a read-only database. Behind a pooler a
        client connection outlives its backends, so after a failover it can go on reading from a demoted node (content
        retracted on the new primary included) until something notices; the new connections run libpq's read-write
        check and are refused while the name still reaches it (M5-10)."""
        pool = request.app.state.pool
        now = time.monotonic()
        if now - drained[0] >= 1.0 and pooling.refuses_standby(pool._resolve_conninfo()):  # with `any`, only churn
            drained[0] = now
            pool.drain()

    def read_only(request, e: psycopg.errors.ReadOnlySqlTransaction):
        """25006 on a write (M5-10): the database is a standby, a failover is in progress (a VIP or DNS name not yet
        moved) or the database was set read-only (some managed services do on a full disk); a retry outlives each, so
        503, as for an unreachable database, and the pool is drained. The pools refuse such a server
        (target_session_attrs=read-write), so this is a connection made before it became one, or kept by a pooler. A
        connection the code makes read-only on purpose (#245's armed searches) is to turn its own 25006 into a 500
        first: a write there is a bug."""
        log.error("database is read-only (a standby, a failover in progress, or set read-only): %s", e)
        drain_read_only(request)
        return JSONResponse({"error": "Unavailable", "detail": "the database is read-only (a standby, a failover in "
                             "progress, or set read-only); retry shortly"}, status_code=503, headers={"Retry-After": "1"})
    app.add_exception_handler(psycopg.errors.ReadOnlySqlTransaction, read_only)

    per_minute = config.get("RECEIPTDB_DENIALS_PER_MINUTE")
    denial_limiter = Limiter(per_minute) if per_minute else None

    def record_denial(request: Request, status: int, reason: str, route: str | None = None) -> None:
        """A 401 or 403 as an `access_denied` event (M3-22), or a signed Transcend webhook at the bare URL's 400 (BM-4), on a pooled connection of its own (the request's
        transaction, if any, has rolled back): in the caller's tenant when the key is known, else in the default
        schema. A sign-in refused for a known user (deactivated, not in the tenant) is by that user. Never fails the
        response: a denial that can't be written is logged."""
        key = getattr(request.state, "key", None)
        target = key.schema if key is not None else schema
        label = "default" if key is None or getattr(key, "tenant", None) is None else key.tenant  # the name (AY-12)
        if denial_limiter is None:
            suppressed = None  # None: not recorded
        elif key is None:  # no known key: its address's and key ID's limits too, one a minute past the burst (GJ-6)
            suppressed = denial_limiter.admit_source(target, *denial_sources(
                request.headers.get("authorization"), request.client.host if request.client else None))
        else:
            suppressed = denial_limiter.admit(target)
        if _metrics is not None and metrics_on:  # counted whatever the limit, 0 included (AH-4)
            _metrics.observe_denial(label, status, "suppressed" if suppressed is None else "recorded")
        if suppressed is None:
            if denial_limiter is not None:  # the start of suppression, then a summary at most once a minute (GH-5)
                for line in denial_limiter.report(target):
                    log.warning("%s", line)
            return
        route = route or getattr(request.scope.get("route"), "path", None) or "unmatched"  # the template, never the raw path
        user = getattr(request.state, "denied_user", None)
        try:
            with request.app.state.pool.connection(timeout=2) as conn, \
                    pooling.scoped(conn, target, transactional, schema, timeouts):
                led = Ledger(conn, target)
                if user:
                    led.actor = led.user_actor(user)
                elif status == 403 or key is not None:
                    led.actor = _actor(request, led)
                # Committed without waiting for a synchronous standby (`synchronous_commit = local`, as the incarnation
                # watch's writes): a denial is written on a pooled connection by a request of any kind, /metrics
                # included, so with the standby gone each one waited at COMMIT for good, holding a slot the gate keeps
                # for reads and a connection (FZ-4; run on the pair: a wrong key, or a scraper's stale token every 15 s).
                # The setting and the event's one INSERT in one round trip, no transaction opened for them
                # (`local_settings`): its own implicit transaction, or the pooler's request transaction (four before:
                # BEGIN or SAVEPOINT, SET LOCAL, the INSERT, COMMIT or RELEASE)
                with local_settings(conn, (("synchronous_commit", "local"),)):
                    led.log_denial(status, request.method, route, reason, logs.REQUEST_ID.get(), suppressed)
        except Exception as e:  # noqa: BLE001 - the refusal stands whatever happens to its record
            log.warning("recording an access denial (%s %s, %d) failed: %s", request.method, route, status, e)

    async def http_error(request, e: StarletteHTTPException):
        if e.status_code in (401, 403):
            await run_in_threadpool(record_denial, request, e.status_code, str(e.detail))
        return await http_exception_handler(request, e)
    app.add_exception_handler(StarletteHTTPException, http_error)

    def access_denied(request, e: AccessDenied):  # sync: Starlette runs it in its thread pool
        record_denial(request, 403, str(e))
        return JSONResponse({"error": "Forbidden", "detail": str(e)}, status_code=403)
    app.add_exception_handler(AccessDenied, access_denied)
    app.state.record_denial, app.state.actor = record_denial, _actor  # for /mcp, which answers outside these handlers

    def cascade_timeout(request, e: CascadeTimeoutError):
        return JSONResponse({"error": "CascadeTimeout", "detail": str(e)}, status_code=504)
    app.add_exception_handler(CascadeTimeoutError, cascade_timeout)

    def replay_not_ready(request, e: ReplayNotReady):
        """A point-in-time keyword or hybrid search whose moment has no replay checkpoint near enough yet (GK-6): the
        background worker writes one an hour, so a retry later succeeds; nothing was read past the bound."""
        return JSONResponse({"error": "ReplayNotReady", "detail": str(e)}, status_code=503,
                            headers={"Retry-After": str(int(checkpoints.CHECKPOINT_SECONDS))})  # the worker's next step
    app.add_exception_handler(ReplayNotReady, replay_not_ready)

    def cascade_contention(request, e: CascadeContentionError):
        return JSONResponse({"error": "CascadeContention", "detail": str(e)}, status_code=409, headers={"Retry-After": "5"})
    app.add_exception_handler(CascadeContentionError, cascade_contention)

    def key_store_unavailable(request, e: KeyStoreUnavailableError):  # an erasure refused, nothing erased (M5-09 F2 B)
        return JSONResponse({"error": "KeyStoreUnavailable", "detail": str(e)}, status_code=503,
                            headers={"Retry-After": str(e.retry_after)})
    app.add_exception_handler(KeyStoreUnavailableError, key_store_unavailable)

    def key_store_behind(request, e: KeyStoreBehindError):  # a write refused: the key store restored too far (M5-58)
        return JSONResponse({"error": "KeyStoreBehind", "detail": str(e)}, status_code=503,
                            headers={"Retry-After": str(e.retry_after)})
    app.add_exception_handler(KeyStoreBehindError, key_store_behind)

    def cascade_busy(request, e: CascadeBusyError):  # every large-cascade slot taken: refused at once (M5-49)
        return JSONResponse({"error": "CascadeBusy", "detail": str(e), "slots": e.slots, "held": e.held},
                            status_code=503, headers={"Retry-After": str(e.retry_after)})
    app.add_exception_handler(CascadeBusyError, cascade_busy)

    def unhandled(request, e: Exception):
        # Starlette's own 500, sent from outside every middleware (so NoSniff never sees it), with the header added
        # (FD-6). The body is Starlette's; the exception is still raised and logged with the request ID as before.
        return PlainTextResponse("Internal Server Error", status_code=500, headers={"X-Content-Type-Options": "nosniff"})
    app.add_exception_handler(Exception, unhandled)

    names: dict[str, str] = {}  # schema -> tenant name, for metric labels and status (AY-12)
    names_read = [float("-inf")]  # when: read again on a miss, or after 10 s, so a rename shows (BJ-7)

    def tenant_name(schema_name: str) -> str:
        """The name a ledger's metrics and status use: `default`, or its tenant's (the schema when it can't be read)."""
        if schema_name == schema:
            return "default"
        stale = schema_name not in names or time.monotonic() - names_read[0] > 10.0
        if stale and app.state.tenant_list is not None:
            try:
                with app.state.pool.connection(timeout=2) as conn, \
                        pooling.scoped(conn, schema, transactional, schema, timeouts):
                    listed = {s: n for n, s in app.state.tenant_list(conn)}
                app.state.search_retirement.retain({schema, *listed})  # a removed tenant's runs are forgotten
                app.state.search_retirement.track(listed)  # and a new one is looked in on
                names.update(listed)  # a tenant removed since keeps the name it had: a failure in its last moments
                names_read[0] = time.monotonic()
                forget_index_schemas({schema, *listed})  # but not its index backoff or search check (GH-14)
            except Exception:  # noqa: BLE001 - only a label: the last one read, or the schema, stands in
                pass
        return names.get(schema_name, schema_name)

    def label_name(schema_name: str) -> str:
        """`tenant_name` for a metric label: a ledger whose name was never read (the control schema unreachable, a tenant
        removed before it was) is `unknown`, never its schema: every tenant series is labelled by the name (AY-12)."""
        name = tenant_name(schema_name)
        return name if name != schema_name or schema_name == schema else "unknown"

    def background_failed(task: str, tenant: str) -> None:
        """Background work in one ledger failed and will be tried again (AY-17): counted by tenant name and task."""
        if metrics_on:
            _metrics.observe_background_failure(task, tenant)

    app.state.background_failed = background_failed

    def not_ready() -> list[str]:
        """The ledgers whose preparation failed and waits for its retry, by name (`/v1/status`, the gauge)."""
        return sorted(tenant_name(s) for s in queue.not_ready())

    def prepare_ledger(schema_name: str, retry: bool = False, urgent: bool = False, again: bool = False) -> None:
        """Bring a ledger up to what the server needs, in the background, never in a request (roadmap
        M3-03): an extension's conversion (`app.state.ledger_prepare`: Enterprise seals vectors and
        upgrades hashes), then a refill of sealed vectors lost in a crash, failover or restore. One
        process across replicas does each, by advisory locks; here, once per schema at a time, and
        RECEIPTDB_PREPARE_WORKERS schemas at a time, each on a direct connection of its own: hundreds of tenants
        don't open hundreds of connections at startup, and one tenant's long conversion doesn't hold up every other's
        rebuild. The workers are daemon threads that exit when nothing waits, so a stop never waits for them (a
        conversion cut short resumes at the next start). A ledger left unfinished (an error, or another
        process was converting it and may since have been stopped) is tried again after PREPARE_RETRY_SECONDS;
        a request that asks meanwhile (a search's 503, a tenant's readiness check) doesn't bring the retry
        forward, or a poller would repeat a failing conversion at its own interval (review AC-2). `urgent` (a
        search's 503) puts the ledger at the front of those waiting (M5-10). `again` is the incarnation watch's (a new
        incarnation, a PostgreSQL start): it brings a waiting retry forward, and a run in progress, which read the
        database before the event, is followed by another (`PrepareQueue`)."""
        queue.ask(schema_name, retry=retry, urgent=urgent, again=again)

    # Schemas whose kept-out vectors this process has read again (M5-09 F6), by the database incarnation it read them
    # in (M5-10): a new incarnation (a failover, a restore) reads them again once, as a start does.
    reopened: dict[str, object] = {}

    def prepare_now(schema_name: str) -> "bool | str":
        """Prepare one ledger: True done; False not done (an error: tried again after PREPARE_RETRY_SECONDS and listed
        in `tenants_not_ready`); `incarnation.BUSY` when another process holds its conversion or rebuild (tried again
        as late, not listed: at a failover every other replica's rebuild would otherwise read as a failure). Done, the ledger
        records the database incarnation it was prepared for, read before the work began (M5-10): a new incarnation
        meanwhile differs from it, and the watch queues the ledger again."""
        done = True
        try:
            if schema_name != schema:  # a tenant deleted since it was queued: connecting would make its schema again
                with pooling.connect(direct_dsn, autocommit=True) as conn:
                    if conn.execute("SELECT to_regnamespace(quote_ident(%s))", (schema_name,)).fetchone()[0] is None:
                        return True
            led = Ledger.connect(direct_dsn, schema_name)  # session locks and batches of its own
            try:
                try:  # what the ledger is prepared for; unreadable, it is prepared and records nothing
                    generation = incarnation.current(led.conn, schema, incarnation_home())
                except psycopg.Error as e:
                    log.warning("reading the database's incarnation before preparing schema %s failed: %s",
                                schema_name, e)
                    generation = None
                if app.state.ledger_setup is not None:
                    app.state.ledger_setup(led)
                if app.state.ledger_prepare is not None and app.state.ledger_prepare(led) is False:
                    done = incarnation.BUSY  # its contract: False is another process converting it
                ready = led.vectors_ready()  # with a separate key store, False until this process has checked (M5-55)
                # Vectors the last rebuild kept out of search: read again once per process and incarnation (a key
                # store restored since holds their keys), not at every readiness check (M5-09 F6).
                reopen = (reopened.get(schema_name, reopened) != generation and led._vectors_sealed()
                          and led.vectors_unopened() > 0)
                if ready and not reopen:
                    reopened[schema_name] = generation
                if not ready or reopen:
                    if led._vectors_sealed() and led.conn.execute("SELECT 1 FROM vectors_ready").fetchone() is None:
                        log.warning("sealed vectors in schema %s need rebuilding; its searches answer 503 until "
                                    "it's done", schema_name)
                    n = led.rebuild_vectors(reopen=True) if reopen else led.rebuild_vectors()
                    if n is not None:  # an error leaves it for the retry, which reads them again
                        reopened[schema_name] = generation
                    if n is None:  # another process is rebuilding it: look again, in case it's stopped
                        done = incarnation.BUSY
                    elif n:
                        log.info("rebuilt %s in schema %s", plural(n, "sealed vector"), schema_name)
                if done is True and generation is not None and incarnation.recorded(led.conn) != generation:
                    incarnation.record(led.conn, generation)
            finally:
                led.close()
        except Exception as e:  # noqa: BLE001 - the database gone away is a warning, and the retry is set either way
            pooling.log_failure(log, e, "preparing the ledger in schema %s failed", schema_name)
            background_failed("prepare", label_name(schema_name))
            done = False
        return done

    def incarnation_home() -> str:
        return app.state.incarnation_home or schema

    queue = incarnation.PrepareQueue(prepare_now, workers=config.get("RECEIPTDB_PREPARE_WORKERS"),
                                     retry_seconds=PREPARE_RETRY_SECONDS)

    app.state.prepare_ledger = prepare_ledger

    @contextmanager
    def pooled():
        """A pooled connection for the incarnation watch: at most 2 s waiting for one (a busy pool skips a tick), the
        statements in a transaction of their own behind a transaction pooler (with the request timeouts)."""
        with app.state.pool.connection(timeout=2) as conn, pooling.scoped(conn, schema, transactional, schema, timeouts):
            yield conn

    def start_database_watch(separate_direct: bool) -> dbwatch.DatabaseWatch:
        """The database watch (receiptdb/dbwatch.py) on a direct connection of its own: commits waiting for a
        synchronous standby, synchronous replication, and (with a direct DSN of its own) whether it reaches the pool's
        database. Its readings set the gauges, without a scrape or a pooled connection."""
        def connect():
            return pooling.connect(direct_dsn, autocommit=True, row_factory=dict_row,
                                   application_name="receiptdb-database-watch")

        def pooled_incarnation() -> str | None:
            with pooled() as conn:
                return incarnation.current(conn, schema, incarnation_home())

        def observe(state: dict) -> None:
            if state["synchronous"] is not None:
                replication_cache.update(at=time.monotonic(), value=state["synchronous"])
            if metrics_on:
                _metrics.observe_database_watch(state)
            # the denials' summaries a quiet minute has owed (GH-5), on the watch's timer rather than a thread of their own
            for line in denial_limiter.due() if denial_limiter is not None else ():
                log.warning("%s", line)
        watch = dbwatch.DatabaseWatch(connect, lambda conn: incarnation.current(conn, schema, incarnation_home()),
                                      pooled_incarnation if separate_direct else None, observe)
        watch.tick()  # the first reading now: the gauges and any warning from the start
        watch.start()
        return watch

    def start_checkpoint_worker() -> "checkpoints.CheckpointWorker":
        """The replay checkpoints' writer (receiptdb/checkpoints.py, finding GK-6): every ledger's (the default schema's
        and every tenant's) exact passage count at each settled hour, on a direct connection per ledger and step, so a
        point-in-time search reads its total from one without writing or scanning anything itself."""
        def ledgers() -> list[str]:
            if app.state.tenant_list is None:
                return [schema]
            with pooled() as conn:
                return [schema, *(s for _, s in app.state.tenant_list(conn))]

        def lease():
            return pooling.connect(direct_dsn, autocommit=True, row_factory=dict_row,
                                   application_name="receiptdb-checkpoints")

        worker = checkpoints.CheckpointWorker(lambda name: Ledger.connect(direct_dsn, name), lease, ledgers)
        worker.start()
        return worker

    def start_incarnation_watch() -> "incarnation.IncarnationWatch":
        """Read the database's incarnation every RECEIPTDB_INCARNATION_CHECK_SECONDS through the pool (D11), and on a
        new one queue every sealed ledger (or one being sealed) not yet prepared for it, smallest first (M5-10, gap 5)."""
        def check() -> tuple[str | None, str | None]:
            with pooled() as conn:
                return incarnation.current_and_start(conn, schema, incarnation_home())

        def every_ledger() -> list[str]:
            if app.state.tenant_list is None:
                return [schema]
            with pooled() as conn:
                ledgers = [schema, *(s for _, s in app.state.tenant_list(conn))]
            forget_index_schemas(ledgers)  # a tenant removed since: its index backoff and check go (GH-14)
            return ledgers

        def changed() -> None:
            # A restore that carried unlogged data brings back a search copy from before erasures the key store has
            # made since: every ledger checks it against the key store again at its next request (GC-4).
            forget_watermark_checks()
            if metrics_on:
                _metrics.INCARNATIONS.inc()

        def restarted() -> None:
            # A copy of a cleanly stopped database carries the marker: one taken in this incarnation and restored
            # shows only as a PostgreSQL start. Every ledger's check is forgotten for it too, and each sealed ledger
            # is prepared again, smallest first, so an idle one is checked without waiting for a search: two reads
            # when its search copy agrees with the key store, a rebuild when it doesn't (GC-4). The watch has forked
            # each ledger's feed before this (migration 0036): a rebuild's event takes no ID the copy's lost history had.
            forget_watermark_checks()
            for name, _ in sorted(incarnation.survey(pooled, every_ledger(), ""), key=lambda pair: (pair[1], pair[0])):
                prepare_ledger(name, again=True)

        watch = incarnation.IncarnationWatch(
            check, lambda now: incarnation.survey(pooled, every_ledger(), now),
            lambda name: prepare_ledger(name, again=True),  # a run cut short by the change isn't left to its retry
            interval=config.get("RECEIPTDB_INCARNATION_CHECK_SECONDS"), changed=changed,
            fork=lambda: incarnation.fork_feeds(pooled, every_ledger()),  # off the requests' path (M5-10, gap 4)
            restarted=restarted)
        watch.start()
        return watch

    # The search index's background builds (GH-14): every build this server starts (RECEIPTDB_AUTO_INDEX's and
    # POST /v1/ann-index's) goes through one builder thread a process, which takes the queued schemas first in, first
    # out (a schema is queued once). Before the head of the queue, it takes the database's build turn on one connection
    # (`ledger.try_build_turn`: every ReceiptDB build takes it, `receipt index build` and the Helm job too), so one
    # build runs at a time in the database whatever the workers and replicas. A missed turn costs one connection and one
    # statement, and the whole queue waits INDEX_TURN_RETRY_SECONDS before the next probe: a process asks once per
    # interval, however many ledgers it has queued (`queued` in /v1/status), holding nothing meanwhile
    # (pg_try_advisory_lock, never a blocking wait: GH-7's D1), and nothing counts as a failure. Across processes the
    # turn goes to whichever probes first after it is freed: no order between them, but every process asks again each
    # interval, so none waits for ever while builds end (L3 of Fable's read).
    index_cond = threading.Condition()
    index_queue: deque[dict] = deque()  # the jobs, in turn: schema, model, dim, only_if_needed, automatic
    index_queued: dict[str, dict] = {}  # schema -> its job, while it waits in the queue
    index_current: set[str] = set()  # the schema being built here now
    index_failed: dict[str, dict] = {}  # schema -> its last failure: failures in a row, error, sqlstate, when, retry
    auto_index_checked: dict[str, float] = {}  # schema -> when a search last had this checked
    index_closing = threading.Event()  # the app is stopping: what is still queued won't start
    builder: list[threading.Thread | None] = [None]  # the builder thread, while it has work
    turn_after = [0.0]  # the database's turn was another build's, or the builder couldn't connect: its next round
    builder_failed: dict = {}  # the builder's connection failing: failures in a row, error, sqlstate, at, retry_at
    app.state.index_closing = index_closing

    def index_backing_off(schema_name: str) -> bool:
        """Whether an automatic build of this schema waits out the backoff of the failures before it."""
        with index_cond:
            failed = index_failed.get(schema_name)
            return failed is not None and failed["retry"] is not None and _clock() < failed["retry"]

    def index_settled(schema_name: str) -> None:
        """The schema's index is there, however it got built: no failure to report, no backoff to wait out."""
        with index_cond:
            index_failed.pop(schema_name, None)

    app.state.index_settled = index_settled

    def forget_index_schemas(present: list[str] | set[str]) -> None:
        """Ledgers no longer listed (a tenant removed, by any replica or `receipt-ee tenant remove`): their entries go."""
        keep = set(present)
        with index_cond:
            for table in (index_failed, auto_index_checked):
                for name in [n for n in table if n not in keep]:
                    del table[name]

    def forget_index_schema(schema_name: str) -> None:
        with index_cond:
            index_failed.pop(schema_name, None)
            auto_index_checked.pop(schema_name, None)

    def index_background(schema_name: str, ann: dict, deployment: bool) -> dict:
        """What this process knows of a schema's background build, for `/v1/status`: `queued` while it waits in the
        queue (its turn here, or the database's), and `last_failure` until an index is there: `failures` (automatic
        builds failed in a row), `at`, `retry_at` (when an automatic build is tried again; null when it isn't waiting)
        and `sqlstate`; the error's text (`error`: it can name hosts, roles and paths) to the deployment's callers only,
        as with the replication summary (GA-8). A ready index with nothing left over clears it, built here or not.
        `builder_failure`, to the deployment's callers: the process's builder couldn't connect (`builder_failure`)."""
        if ann.get("state") == "ready" and not ann.get("leftover"):
            index_settled(schema_name)
        out: dict = {}
        with index_cond:
            if schema_name in index_queued:
                out["queued"] = True
            failed = index_failed.get(schema_name)
            if failed is not None:
                keys = ("failures", "at", "retry_at", "sqlstate") + (("error",) if deployment else ())
                out["last_failure"] = {k: failed[k] for k in keys}
            if builder_failed and deployment:  # the process's, so the deployment's callers'
                out["builder_failure"] = dict(builder_failed)
        return out

    app.state.index_background = index_background
    retire_errors: dict[str, float] = {}  # schema -> when its run's error was last logged at ERROR
    retire_errors_lock = threading.Lock()

    def retire_for_search(schema_name: str) -> dict:
        """What search reads, kept to live data (GH-12): `Ledger.retire_for_search` in the background, on a connection
        of its own (a session advisory lock; seconds of batches hold no pool slot). Never `Ledger.connect`, which creates
        the schema: a tenant removed meanwhile is reported gone (its `records` table), and forgotten."""
        try:
            extra = {"cursor_factory": tracing.traced_cursor_class()} if tracing.enabled() else {}  # as Ledger.connect's
            conn = pooling.connect(direct_dsn, row_factory=dict_row, autocommit=True, **extra)
            try:
                if not conn.execute("SELECT to_regclass(format('%%I.records', %s::text)) IS NOT NULL AS e",
                                    (schema_name,)).fetchone()["e"]:
                    if metrics_on:  # a removed tenant's series goes with it
                        _metrics.forget_search_retire_held(label_name(schema_name))
                    return {"gone": True}
                conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema_name)))
                pooling.apply_session_timeouts(conn, timeouts)
                led = Ledger(conn, schema_name)
                if app.state.ledger_setup is not None:
                    app.state.ledger_setup(led)
                result = led.retire_for_search(full_after=config.get("RECEIPTDB_SEARCH_RETIRE_FULL_INTERVAL"))
                if metrics_on:  # how long its watermark has waited on an open transaction (0: not waiting)
                    _metrics.observe_search_retire_held(label_name(schema_name), result.get("held_seconds", 0.0))
                return result
            finally:
                conn.close()
        except Exception as e:
            # The database going away is pooling's to rate-limit; the run's own error is logged with its traceback once
            # every RETIRE_ERROR_REPEAT seconds a schema (GK-4), as the worker retries it within minutes.
            if pooling.gone(e):  # the worker's probe tells an outage from this ledger's own lost connection, and
                # logs and counts that ledger's (`search_retirement`)
                return {"down": True, "error": (str(e).strip().splitlines() or [type(e).__name__])[0]}
            else:
                now = time.monotonic()
                with retire_errors_lock:
                    due = now - retire_errors.get(schema_name, float("-inf")) >= RETIRE_ERROR_REPEAT
                    if due:
                        retire_errors[schema_name] = now
                if due:
                    log.error("taking retired records out of what search reads in schema %s failed", schema_name,
                              exc_info=e)
                else:
                    log.debug("taking retired records out of what search reads in schema %s failed again: %s",
                              schema_name, e)
            background_failed("search_retirement", label_name(schema_name))
            return {}


    full_every = config.get("RECEIPTDB_SEARCH_RETIRE_FULL_INTERVAL")
    def retirement_probe() -> bool:
        """Whether the database answers at all: a direct connection and `SELECT 1`, of no ledger's (the outage probe)."""
        try:
            conn = pooling.connect(direct_dsn, autocommit=True)
            try:
                conn.execute("SELECT 1")
                return True
            finally:
                conn.close()
        except Exception:  # noqa: BLE001 - not answering is the answer
            return False

    app.state.search_retirement = search_retirement.SearchRetirement(
        config.get("RECEIPTDB_SEARCH_RETIRE_INTERVAL"), retire_for_search,
        check_every=min(3600.0, full_every) if full_every else 0.0, probe=retirement_probe,
        on_failure=lambda schema_name, why: background_failed("search_retirement", label_name(schema_name)))

    def poke_on_status_change(led: Ledger, schema_name: str) -> None:
        """Every ledger the server makes for a request, an MCP tool or a background worker tells the retirement of its
        status changes (cascades, holds)."""
        led.on_status_changed = lambda: app.state.search_retirement.poke(schema_name)
        app.state.search_retirement.track([schema_name])  # a tenant made after startup, from its first use (a set lookup)

    app.state.poke_on_status_change = poke_on_status_change

    def build_ann_index(schema_name: str, model: str | None = None, dim: int | None = None,
                        only_if_needed: bool = False, automatic: bool = False) -> None:
        """Queue a ledger's search index build for the builder thread: on its own connection (no gate slot, no pooled
        connection held for minutes), one at a time in this process and, through the database's build turn, in the
        database; one build per model across replicas besides (an advisory lock; another's build is reported as
        `building`). The build runs CONCURRENTLY, so writes and searches keep working meanwhile (issue hunt FB2-3).
        `automatic` (RECEIPTDB_AUTO_INDEX's triggers): not while the schema's failures back off."""
        if automatic and index_backing_off(schema_name):
            return
        with index_cond:
            if index_closing.is_set():
                return
            if schema_name not in index_current:
                job = index_queued.get(schema_name)
                if job is not None:  # queued once; an explicit ask makes the queued job explicit
                    if not automatic:
                        job.update(model=model or job["model"], dim=dim if dim is not None else job["dim"],
                                   only_if_needed=False, automatic=False)
                else:
                    job = {"schema": schema_name, "model": model, "dim": dim, "only_if_needed": only_if_needed,
                           "automatic": automatic}
                    index_queue.append(job)
                    index_queued[schema_name] = job
            # Whatever was queued, before: a builder that died would leave the queue `queued` for good
            if index_queue and (builder[0] is None or not builder[0].is_alive()):
                builder[0] = threading.Thread(target=build_queue, name=f"ann-index-builder-{schema}", daemon=True)
                builder[0].start()
            index_cond.notify_all()

    def build_queue() -> None:
        """The builder thread: the queue's jobs in turn, until it is empty (the next build starts another). Nothing a
        job raises ends it: a thread that died would leave its schemas `queued` for good."""
        while True:
            with index_cond:
                while True:
                    if index_closing.is_set() or not index_queue:
                        if index_closing.is_set():
                            index_queue.clear()
                            index_queued.clear()
                        builder[0] = None
                        return
                    wait = turn_after[0] - _clock()
                    if wait <= 0:
                        break
                    index_cond.wait(min(wait, 1.0))  # the turn was taken: a stop wakes it sooner
            try:
                build_next()
            except Exception:  # noqa: BLE001 - the builder goes on; the next probe waits its interval
                log.exception("the search index builder's round failed")
                with index_cond:
                    turn_after[0] = _clock() + INDEX_TURN_RETRY_SECONDS

    def build_next() -> None:
        """One round: the database's build turn on a connection of its own, then the queue's head built on it, or,
        with the turn another build's, the whole queue waits one interval."""
        try:
            extra = {"cursor_factory": tracing.traced_cursor_class()} if tracing.enabled() else {}  # as Ledger.connect's
            conn = pooling.connect(direct_dsn, row_factory=dict_row, autocommit=True, **extra)  # session locks
        except Exception as e:  # noqa: BLE001 - the database away, or the DSN wrong: reported, and backed off
            builder_failure(e)
            return
        with index_cond:
            builder_failed.clear()
        try:
            if not try_build_turn(conn):
                with index_cond:
                    turn_after[0] = _clock() + INDEX_TURN_RETRY_SECONDS
                    waiting = list(index_queued)
                log.debug("the database's build turn is another build's: %d queued here wait (%s)", len(waiting),
                          ", ".join(waiting))
                return
            try:
                with index_cond:
                    if not index_queue:
                        return
                    job = index_queue.popleft()
                    name = job["schema"]
                    del index_queued[name]
                    index_current.add(name)
                try:
                    if build(conn, name, job["model"], job["dim"], job["only_if_needed"]) == "ready":
                        index_settled(name)
                except Exception as e:  # noqa: BLE001 - the next search that needs it asks again, after the backoff
                    try:
                        dropped = (isinstance(e, (psycopg.errors.InvalidSchemaName, psycopg.errors.UndefinedTable))
                                   and ledger_gone(conn, name))
                        index_failure(name, e, job["automatic"], dropped)
                    except Exception:  # noqa: BLE001 - reporting it failed too: said, and the builder goes on
                        log.exception("reporting the failed search index build in schema %s failed", name)
                finally:
                    with index_cond:
                        index_current.discard(name)
            finally:
                release_build_turn(conn)
        finally:
            conn.close()

    def builder_failure(e: Exception) -> None:
        """The builder couldn't connect (RECEIPTDB_DIRECT_DSN wrong, the database away): its queue backs off as a
        failed build does (the database gone: the first interval, no failure counted), `/v1/status` says so to the
        deployment's callers (`ann_index.builder_failure`), each queued ledger counts in the failure metric (not
        while the database is away, as the backoff doesn't count it), and the log has one line a try, no traceback."""
        gone = pooling.gone(e)
        error = (str(e).strip().splitlines() or [type(e).__name__])[0][:300]
        now, wall = _clock(), _wall()
        with index_cond:
            n = builder_failed.get("failures", 0) + (0 if gone else 1)
            wait = INDEX_RETRY_SECONDS if gone else min(INDEX_RETRY_SECONDS * 2 ** (n - 1), INDEX_RETRY_MAX_SECONDS)
            turn_after[0] = now + wait
            retry_at = datetime.fromtimestamp(wall + wait, timezone.utc).isoformat(timespec="seconds")
            builder_failed.update(failures=n, error=error, sqlstate=getattr(e, "sqlstate", None), retry_at=retry_at,
                                  at=datetime.fromtimestamp(wall, timezone.utc).isoformat(timespec="seconds"))
            waiting = list(index_queued)
        log.warning("the search index builder couldn't connect (%s): %d queued ledger(s) wait, tried again at %s",
                    error, len(waiting), retry_at)
        if not gone:
            for name in waiting:
                background_failed("index", label_name(name))

    def ledger_gone(conn, schema_name: str) -> bool:
        """Whether the schema's ledger is gone (its `records` table): what tells a removed tenant from a build's own
        missing-relation error. Unreadable (the connection broken too): not gone, a failure like any other."""
        try:
            return not conn.execute("SELECT to_regclass(format('%%I.records', %s::text)) IS NOT NULL AS e",
                                    (schema_name,)).fetchone()["e"]
        except Exception:  # noqa: BLE001 - a failure to report, not a ledger to forget
            return False

    def index_failure(schema_name: str, e: Exception, automatic: bool, dropped: bool = False) -> None:
        """A build failed: an automatic one doubles the schema's wait (INDEX_RETRY_SECONDS up to
        INDEX_RETRY_MAX_SECONDS); the database gone away (a failover, a restart) counts no failure and waits the first
        interval; an explicit one (POST /v1/ann-index) is reported and leaves the automatic wait as it was. A ledger
        dropped between the builder's check and the build (a tenant removed; `dropped`: its `records` table checked
        gone after the error) is let go quietly: nothing to report. Any other missing relation is a failure."""
        if dropped:
            log.info("schema %s has no ledger any more (a tenant removed?): its search index isn't built", schema_name)
            forget_index_schema(schema_name)
            return
        gone = pooling.gone(e)
        error = (str(e).strip().splitlines() or [type(e).__name__])[0][:300]
        sqlstate = next((getattr(c, "sqlstate", None) for c in (e, e.__cause__) if getattr(c, "sqlstate", None)), None)
        now, wall = _clock(), _wall()
        with index_cond:
            prev = index_failed.get(schema_name) or {"failures": 0, "retry": None, "retry_at": None}
            n, retry, retry_at = prev["failures"], prev["retry"], prev["retry_at"]
            if automatic:
                if not gone:
                    n += 1
                wait = INDEX_RETRY_SECONDS if gone else min(INDEX_RETRY_SECONDS * 2 ** (n - 1), INDEX_RETRY_MAX_SECONDS)
                retry = now + wait
                retry_at = datetime.fromtimestamp(wall + wait, timezone.utc).isoformat(timespec="seconds")
            index_failed[schema_name] = {
                "failures": n, "error": error, "sqlstate": sqlstate, "retry": retry, "retry_at": retry_at,
                "at": datetime.fromtimestamp(wall, timezone.utc).isoformat(timespec="seconds")}
        pooling.log_failure(log, e, "building the search index in schema %s failed (%s; an automatic build is tried "
                            "again %s)", schema_name, f"{n} failed in a row" if automatic else "asked for",
                            f"at {retry_at} at the earliest" if retry_at else "after the next search")
        background_failed("index", label_name(schema_name))

    def build(conn, schema_name: str, model: str | None, dim: int | None, only_if_needed: bool) -> str:
        """One build, on the builder's connection (holding the database's build turn): `ready` when the index is there
        at its end (built, adopted, or already ready), `none` when nothing was needed, the ledger is gone, or another
        process holds the model's build. A schema with no ledger (a tenant removed since it was queued) is dropped,
        never created: `Ledger.connect` would make it."""
        if not conn.execute("SELECT to_regclass(format('%%I.records', %s::text)) IS NOT NULL AS e",
                            (schema_name,)).fetchone()["e"]:
            log.info("schema %s has no ledger any more (a tenant removed?): its search index isn't built", schema_name)
            forget_index_schema(schema_name)
            return "none"
        conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema_name)))
        build_timeouts = pooling.timeouts_from_env()  # as Ledger.connect's: no limits unless the environment sets them
        pooling.apply_session_timeouts(conn, build_timeouts)
        led = Ledger(conn, schema_name)
        led.cascade_timeout, led.dsn = build_timeouts.cascade, direct_dsn
        if app.state.ledger_setup is not None:
            app.state.ledger_setup(led)
        state = led.ann_index_state(model)
        if state["model"] is None:
            return "none"
        if not state["leftover"]:
            if state["state"] == "ready":
                return "ready"
            if only_if_needed and not state["needed"]:
                return "none"
        if state["leftover"]:
            # an interrupted rebuild's index beside the model's: any build finishes or clears it, needed or not
            log.info("clearing what an interrupted rebuild of the search index for %s left in schema %s",
                     state["model"], schema_name)
        else:
            log.info("building the search index for %s in schema %s", state["model"], schema_name)
        started = time.perf_counter()
        result = led.create_ann_index(state["model"], dim)
        if result["state"] != "ready":
            return "none"  # another process holds the model's build
        if result["cleared"]:
            log.info("dropped %s, left in schema %s by an interrupted rebuild of the search index for %s",
                     ", ".join(result["cleared"]), schema_name, state["model"])
        if result["adopted"] and result["replaced"]:
            log.info("finished an interrupted rebuild of the search index for %s in schema %s: its "
                     "replacement (m=%d, ef_construction=%d) took the old index's place",
                     state["model"], schema_name, result["m"], result["ef_construction"])
        elif result["adopted"]:
            log.info("adopted the search index for %s in schema %s that no build had recorded (m=%d, "
                     "ef_construction=%d): %d vectors", state["model"], schema_name, result["m"],
                     result["ef_construction"], result["vectors"])
        elif state["state"] != "ready":
            log.info("built the search index for %s in schema %s: %d vectors in %.0f s",
                     state["model"], schema_name, result["vectors"], time.perf_counter() - started)
        return "ready"

    app.state.build_ann_index = build_ann_index

    # The background counts' own ceilings (GH-16): a minute a statement and 5 s for a lock, or the operator's
    # RECEIPTDB_STATEMENT_TIMEOUT and RECEIPTDB_LOCK_TIMEOUT where higher (0, no limit, stays no limit)
    count_timeouts = pooling.Timeouts(
        statement=0 if timeouts.statement == 0 else max(timeouts.statement or 0, status_counts.STATEMENT_SECONDS),
        lock=0 if timeouts.lock == 0 else max(timeouts.lock or 0, status_counts.LOCK_SECONDS))

    def count_for_status(schema_name: str, model: str | None):
        """/v1/status's exact counts of a large ledger, in the background (GH-16): on a direct connection of its own,
        as an index build is, so the seconds they take at 10M chunks hold no pool slot, with `count_timeouts`. A
        schema without a ledger (a tenant dropped meanwhile) is GONE: never created, as `Ledger.connect` would."""
        from psycopg import sql
        from psycopg.rows import dict_row
        conn = pooling.connect(direct_dsn, row_factory=dict_row, autocommit=True)
        try:
            pooling.apply_session_timeouts(conn, count_timeouts)
            if conn.execute("SELECT to_regclass(format('%%I.records', %s::text)) AS t",
                            (schema_name,)).fetchone()["t"] is None:
                return status_counts.GONE
            conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema_name)))
            return Ledger(conn, schema_name).status_counts(model)
        finally:
            conn.close()

    app.state.status_counts = status_counts.StatusCounts(config.get("RECEIPTDB_STATUS_COUNTS_INTERVAL"),
                                                         count_for_status,
                                                         workers=config.get("RECEIPTDB_STATUS_COUNTS_WORKERS"))

    def _auto_index(schema_name: str, model: str) -> None:
        """After an exact search (no index): build one if the ledger needs it, checking at most once a minute
        (INDEX_CHECK_SECONDS), and not while the schema's failed builds back off."""
        if index_backing_off(schema_name):
            return  # checked before the minute's stamp: the first search after the backoff asks at once
        now = _clock()
        with index_cond:
            last = auto_index_checked.get(schema_name)
            if last is not None and now - last < INDEX_CHECK_SECONDS:
                return
            auto_index_checked[schema_name] = now
        build_ann_index(schema_name, model, only_if_needed=True, automatic=True)

    app.state.auto_index = _auto_index

    def _check_index(schema_name: str) -> None:
        """At startup: warn when a ledger has outgrown exact search, and build the index if that's on."""
        try:
            with app.state.pool.connection() as conn, pooling.scoped(conn, schema_name, transactional, schema, timeouts):
                state = Ledger(conn, schema_name).ann_index_state()
        except Exception as e:  # noqa: BLE001 - a tenant schema without a ledger yet, or a database blip: not fatal
            pooling.log_failure(log, e, "checking the search index in schema %s failed", schema_name)
            return
        if state["leftover"]:
            if auto_index:
                build_ann_index(schema_name, only_if_needed=True, automatic=True)
            else:
                log.warning("an interrupted rebuild left an index beside the %s search index in schema %s: nothing "
                            "searches it and every vector write maintains it. Run `receipt index build` (it finishes or "
                            "clears it), or set RECEIPTDB_AUTO_INDEX=on (docs/ops/scaling.md)", state["model"], schema_name)
        if state["needed"]:
            if auto_index:
                build_ann_index(schema_name, only_if_needed=True, automatic=True)
            else:
                log.warning("schema %s has at least %d %s vectors and no search index (%s): search is exact and "
                            "grows with the corpus. Run `receipt index build`, POST /v1/ann-index, or set "
                            "RECEIPTDB_AUTO_INDEX=on (docs/ops/scaling.md)",
                            schema_name, state["threshold"], state["model"], state["state"])

    def vectors_unavailable(request, e):  # sealed vectors lost with a crash, failover or restore: rebuilding
        key = getattr(request.state, "key", None)
        prepare_ledger(key.schema if key is not None else schema, urgent=True)  # to the front of the queue (M5-10)
        if app.state.incarnation_watch is not None:
            app.state.incarnation_watch.poke()  # a new incarnation is the likely reason: every ledger, not only this one
        return JSONResponse({"error": "VectorsUnavailable", "detail": str(e)}, status_code=503,
                            headers={"Retry-After": "10"})
    app.add_exception_handler(VectorsUnavailableError, vectors_unavailable)

    def recheck_overloaded(request, e):  # the live recheck's slots were full: the server's load, said as the gate says it
        return JSONResponse({"error": "Overloaded", "detail": str(e)}, status_code=503, headers={"Retry-After": "1"})
    app.add_exception_handler(RecheckOverloadedError, recheck_overloaded)

    def invalid(request, e):  # values the database can't store: NUL characters, out-of-range numbers or dates
        return JSONResponse({"error": "InvalidValue", "detail": "a value in the request can't be stored: text may not "
                             "contain NUL characters, and numbers and dates must be in range"}, status_code=422)
    app.add_exception_handler(psycopg.DataError, invalid)
    app.add_exception_handler(OverflowError, invalid)

    for exc, status in ((NotFoundError, 404), (LabelError, 422), (ReasonError, 422), (TaintedInputError, 409), (InactiveRecordError, 409),
                        (RetractedSourceError, 409), (SupersededSourceError, 409), (ErasedSourceError, 409), (ModelMismatchError, 409),
                        (ReceiptError, 400)):
        def handler(request, e, status=status):
            return JSONResponse({"error": type(e).__name__, "detail": str(e)}, status_code=status)
        app.add_exception_handler(exc, handler)

    v1 = dict(dependencies=[Depends(auth)])

    def _certificates(cert) -> dict:
        """The operator's certificate, carrying the data subject's form (ADR-0019) as `subject_certificate`, each
        signed on its own when a signing key is configured (Enterprise)."""
        signer = app.state.document_signer or (lambda doc: doc)
        return signer({**cert.to_dict(), "subject_certificate": signer(cert.to_dict(for_subject=True))})

    if metrics_on:
        metrics_token = config.get("RECEIPTDB_METRICS_TOKEN")
        metrics_public = config.get("RECEIPTDB_METRICS_PUBLIC")

        @app.middleware("http")
        async def observe(request: Request, call_next):
            start = time.perf_counter()
            status = 500
            try:
                response = await call_next(request)
                status = response.status_code
                return response
            finally:
                route = request.scope.get("route")
                path = getattr(route, "path", None) or "unmatched"  # the template, never the raw path
                if path != "/metrics":
                    _metrics.REQUESTS.labels(request.method, path, str(status)).inc()
                    _metrics.LATENCY.labels(request.method, path).observe(time.perf_counter() - start)
                    _metrics.observe_request(getattr(getattr(request.state, "key", None), "tenant", None), status)

        @app.get("/metrics", include_in_schema=False)
        def metrics(request: Request, authorization: str | None = Header(None)):
            if metrics_token:  # under the failed-authentication throttle, as a key is (GB-12)
                auth_gate(request)
                wrong = not (authorization and _same_secret(authorization, f"Bearer {metrics_token}"))
                auth_done(request, failed=wrong)  # a wrong token keeps its token spent, a right one gives it back
                if wrong:
                    raise HTTPException(401, "metrics require RECEIPTDB_METRICS_TOKEN")
            elif (api_key or request.app.state.key_authenticator is not None) and not metrics_public:
                # the API is authenticated and its metrics would be open to anyone who reaches the port (F-32, ADR-0033)
                raise HTTPException(401, "metrics require RECEIPTDB_METRICS_TOKEN: set it for the scraper, or "
                                         "RECEIPTDB_METRICS_PUBLIC=1 to serve them open")
            body, content_type = _metrics.render(getattr(request.app.state, "pool", None), _operational)
            return Response(body, media_type=content_type)

    # The DSR gauges' last values by ledger schema, (when, `operational_stats()["dsr"]`): computed once a minute, not
    # every sample, since their cost grows with the open requests and what they hold (FR-1; docs/ops/monitoring.md)
    dsr_cache: dict = {}
    # Whether a synchronous standby confirms commits (M5-10), (when, replication.state()): read once a minute, a query
    # of the server's settings and pg_stat_replication, for the gauge an alert on async fallback reads
    replication_cache: dict = {"at": None, "value": None}

    def _sample_replication(conn, now: float) -> int | None:
        if replication_cache["at"] is None or now - replication_cache["at"] >= REPLICATION_SAMPLE_SECONDS:
            # a failure fails the sample as the queues' would (logged, the last sample stands), read again next time
            replication_cache["value"] = replication.state(replication.read(conn))
            replication_cache["at"] = now
        return replication_cache["value"]

    def _take_operational(conn) -> dict:
        """The database's part of the operational metrics (GH-4 4a), on the metrics sampler's own direct connection
        (receiptdb/metrics_sampler.py), never a scrape's: what waits in each ledger (the default schema and the tenants,
        bounded like every tenant label), the synchronous standby, OneTrust's poll. Raises to fail the sample, so the
        last one stands, whole: an empty or partial map would read to `render` as every tenant it misses removed, and
        drop its connector series, an overdue one's included, for the outage (CC-10)."""
        now = time.monotonic()
        with pooling.scoped(conn, schema, False):
            synchronous = _sample_replication(conn, now)
            tenants = app.state.tenant_list(conn) if app.state.tenant_list is not None else []  # by name (AY-12)
        queues = {}
        for label, name in [("default", schema), *tenants]:
            label = _metrics.tenant_label(label) if label != "default" else "default"
            if label == "other":
                continue
            with pooling.scoped(conn, name, False):
                last = dsr_cache.get(name)
                fresh = last is None or now - last[0] >= DSR_SAMPLE_SECONDS
                queues[label] = Ledger(conn, name).operational_stats(dsr=fresh)
                if fresh:
                    dsr_cache[name] = (now, queues[label]["dsr"])
                else:
                    queues[label]["dsr"] = last[1]
                if name != schema and app.state.tenant_disabled is not None \
                        and (queues[label].get("connectors") or queues[label].get("imports")) \
                        and app.state.tenant_disabled(conn, name):
                    # Its watchers skip their passes on purpose, and its imports are refused: no series to page
                    # on until it is enabled (CC-2)
                    queues[label]["connectors"] = {} if queues[label].get("connectors") is not None else None
                    queues[label]["imports"] = {}
        onetrust_status = None
        poller = getattr(app.state, "onetrust", None)
        if poller is not None:
            try:
                from . import onetrust as ot
                with pooling.scoped(conn, schema, False):
                    onetrust_status = ot.status(conn, poller.interval)
            except Exception as e:  # noqa: BLE001 - the queues stand without it
                if pooling.lost(e, conn):
                    raise
                pooling.log_failure(log, e, "sampling the OneTrust poller's state failed")
        return {"queues": queues, "onetrust": onetrust_status, "replication": synchronous}

    def _operational() -> dict:
        """For a scrape: the sampler's last sample, as it is (no statement, no connection, no wait), with what this
        process knows of itself read now: the webhook scheduler, the ledgers not ready, the preparation queue."""
        sampler = getattr(app.state, "metrics_sampler", None)
        value, age = sampler.latest() if sampler is not None else (None, None)
        overdue = sampler.overdue() if sampler is not None else None
        scheduler = getattr(app.state, "webhooks", None)
        return {"queues": (value or {}).get("queues") or {}, "onetrust": (value or {}).get("onetrust"),
                "replication": (value or {}).get("replication", replication_cache["value"]), "sample_age": age,
                "sample_overdue": overdue,
                "webhooks": scheduler.describe() if scheduler is not None else None,
                "not_ready": not_ready(), "queued": queue.queued()}

    def start_metrics_sampler():
        """The operational metrics' sampler (GH-4 4a): a thread and one direct connection of its own, held only while
        the process is scraped; its first sample is taken at once, in the thread, not holding up the start."""
        from .metrics_sampler import MetricsSampler, peers_dir

        def connect():
            conn = pooling.connect(direct_dsn, autocommit=True, row_factory=dict_row,
                                   application_name="receiptdb-metrics-sampler")
            pooling.apply_session_timeouts(conn, timeouts)  # a session of its own, even behind a transaction pooler
            return conn
        # Its peers: the other workers behind this `receipt serve` address, whose lag each scrape reports too
        sampler = MetricsSampler(_take_operational, connect, failed=_metrics.METRICS_SAMPLE_FAILURES.inc,
                                 peers=peers_dir())
        sampler.start()
        return sampler

    @app.get("/health", responses=R.ok(R.HealthOut))
    def health() -> dict:
        """Liveness: the process is up. It doesn't touch the database, so an outage doesn't restart pods."""
        return {"ok": True, "version": __version__}

    @app.get("/ready", responses=R.ok(R.ReadyOut))
    def ready(request: Request) -> JSONResponse:
        """Readiness: the database answers and takes writes (not a standby or read-only). 503 takes this
        replica out of load balancing until it does.
        The body also reports the default schema's search index (`ann_index`: `state`, `needed`, and `building`
        while a build or a rebuild runs); a missing index never makes a replica unready, since search still works,
        only slower."""
        # No read waits past ledger.STATUS_LOCK_WAIT for a lock: a locked index or table makes the index's `state`
        # `unknown`, and a migration holding `schema_versions` serves the version this process last read (none read
        # yet: 503), so a lock never takes a replica out; an unreachable database still does
        def probe():
            with request.app.state.pool.connection(timeout=2) as conn, \
                    pooling.socket_deadline(conn, READY_DEADLINE), \
                    pooling.scoped(conn, schema, transactional, schema, timeouts):
                if conn.execute("SELECT pg_is_in_recovery() OR current_setting('transaction_read_only')::bool AS read_only"
                                ).fetchone()["read_only"]:
                    raise ReadOnlyDatabase()
                led = Ledger(conn, schema)
                return led.lock_bounded(lambda: (
                    led.ann_index_state(bounded=True),
                    _schema_version(request, led, lambda: migrate.recorded(conn, "core"), "ready")))
        try:
            try:
                ann, recorded = probe()
            except psycopg.OperationalError as e:  # one stale connection (M5-39) doesn't take the replica out: retry once
                if not pooling.gone(e) or isinstance(e, pooling.DatabaseUnanswered):  # gone, or shut down; not unanswered
                    raise
                ann, recorded = probe()
        except ReadOnlyDatabase:
            log.warning("not ready: the database is read-only (a standby, a failover in progress, or set read-only)")
            drain_read_only(request)
            return JSONResponse({"ok": False, "detail": "the database is read-only (a standby, a failover in "
                                 "progress, or set read-only)"}, status_code=503)
        except Exception as e:  # noqa: BLE001 - any failure means not ready
            watch = getattr(request.app.state, "database_watch", None)
            waiting = watch.state.get("waiting") if watch is not None else None
            cause = (f"; {waiting} commit(s) are waiting for a synchronous standby (the database watch's last reading)"
                     if waiting else "")
            log.warning("not ready: %s%s", e, cause)
            return JSONResponse({"ok": False, "detail": "the database is unreachable or busy"}, status_code=503)
        if ann.get("leftover") and auto_index:  # an interrupted rebuild's index beside ours: cleared from here, since
            _auto_index(schema, ann["model"])    # no exact search comes to notice it (at most one check a minute)
        version = recorded[0] if recorded else None
        if version is None or version < migrate.latest_version():  # M1-12: an older schema (a restore, another
            return JSONResponse({"ok": False, "ann_index": ann, "schema_version": version,  # release's database)
                                 "detail": f"the database's schema is version {version}, this release expects "
                                           f"{migrate.latest_version()}: the upgrade hasn't run here"}, status_code=503)
        return JSONResponse({"ok": True, "ann_index": ann, "schema_version": version})

    @app.get("/v1/whoami", responses=R.ok(R.WhoamiOut), **v1)
    def whoami(request: Request) -> dict:
        """Who the caller is and what it may do, for a client that shows only what it may use (the explorer):
        its scopes, its tenant (None: the deployment's default schema), a signed-in user's name, a key's ID, whether
        it is bound, and the licensed Enterprise features. The deployment's API key, or a server without keys, has
        every scope."""
        key = getattr(request.state, "key", None)
        describe = request.app.state.license_status
        features = describe()["features"] if describe else []  # what the server offers (its Enterprise licence)
        if key is None:
            return {"scopes": ["admin", "audit", "read", "write"], "tenant": None, "user": None, "key_id": None,
                    "bound": False, "deployment": True, "features": features}
        tenant = getattr(key, "tenant", None)
        return {"scopes": sorted(getattr(key, "scopes", None) or ()), "tenant": tenant,
                "user": getattr(key, "user", None), "key_id": getattr(key, "key_id", None),
                "bound": bool(getattr(key, "bound", False)), "deployment": tenant is None, "features": features}

    bundling = threading.Lock()  # one support bundle at a time in this process (ADR-0034 point 6)

    @app.get("/v1/support-bundle", **v1, response_class=Response)
    def support_bundle(request: Request) -> Response:
        """The support bundle (docs/ops/monitoring.md, "The support bundle"): one archive of this
        process's view of the deployment, for the deployment's callers only (the `admin` scope, absent from
        ROUTE_SCOPES): never on a server without a credential, never to a tenant's key or user, since it covers every
        tenant and the deployment's settings. One at a time per process; 429 meanwhile."""
        actor = _actor(request)
        if actor is None:
            raise HTTPException(403, "the support bundle needs the deployment's credential; on an unauthenticated "
                                     "server take it with receipt support-bundle")
        if getattr(getattr(request.state, "key", None), "tenant", None) is not None:
            raise HTTPException(403, "a tenant's key can't take the deployment's bundle")
        if not bundling.acquire(blocking=False):
            raise HTTPException(429, "a support bundle is being made in this process; retry shortly",
                                headers={"Retry-After": "5"})
        try:
            from . import support

            @contextmanager
            def connection():
                with request.app.state.pool.connection(timeout=support.CONNECT_SECONDS) as conn:
                    yield conn
            source = support.Source("server", schema, connection, transactional,
                                    concurrency=max(1, min(2, pool_size // 4)),
                                    hooks=request.app.state.support_hooks, not_ready=not_ready)
            name, data, _ = support.bundle(source)
        finally:
            bundling.release()
        log.info("support bundle taken by %s: %d bytes", actor, len(data))  # the request ID on the line (FM-12)
        return Response(data, media_type="application/gzip",
                        headers={"Content-Disposition": f'attachment; filename="{name}"'})

    @app.get("/v1/status", responses=R.ok(R.StatusOut), **v1)
    def status(request: Request, led: Ledger = Depends(status_ledger, scope="function")) -> dict:
        # Every read below that a lock can hold (a TRUNCATE of vectors, an index dropped or rebuilt, a migration's
        # ALTER) is `led.bounded`: one pass with none waiting past ledger.STATUS_LOCK_WAIT, and only when one is
        # locked a second with that figure None (`Ledger.lock_bounded`)
        return led.lock_bounded(lambda: _status(request, led))  # a database that doesn't answer: `status_ledger`

    def _status(request: Request, led: Ledger) -> dict:
        key = getattr(request.state, "key", None)
        database = led.database_versions()
        # Whether a standby confirms commits (M5-10): the deployment's HA, to the deployment's callers only, as its
        # other facts below are; a tenant's key, whatever its scopes, isn't told (GA-8)
        if getattr(key, "tenant", None) is None:
            database["replication"] = replication.summary(replication.read(led.conn))
        # The exact counts scan records and vectors (GH-16): counted here while both are small (or with
        # RECEIPTDB_STATUS_COUNTS_INTERVAL 0); past ledger.COUNT_EXACT_BYTES, the last background count, or until the
        # first is in the planner's estimates (`counts`: `pending`)
        # No read here waits past ledger.STATUS_LOCK_WAIT for a lock (a TRUNCATE of vectors, an index dropped or
        # rebuilt, a migration's ALTER): each is taken under `Ledger.bounded`, and a locked one is None (`unknown` for
        # the index's state); the inline count gives way to the last background count or the estimates
        bounded = led.bounded
        model = bounded(led.active_model, ledger_module._LOCKED)
        model_known = model is not ledger_module._LOCKED
        model = model if model_known else None
        counter = request.app.state.status_counts
        how, age, failed, counted = "exact", 0.0, None, None
        size = led.count_bytes() if model_known else None
        if size is not None and (counter.interval <= 0 or size <= ledger_module.COUNT_EXACT_BYTES):
            counted = bounded(lambda: led.status_counts(model))
            how = "exact" if counted is not None else "pending"
        elif counter.interval > 0 and model_known:
            counted, age, failed = counter.cached(led.schema(), model)
            how = "cached" if counted is not None else "pending"
        else:
            how = "pending"
        if counted is None:  # the planner's estimates: the vectors table's (every model's), None when unknown
            estimates = led.row_estimates()
            ann = led.ann_index_state(model, count=model is not None or not model_known, bounded=True,
                                      counts={"vectors": estimates.get("vectors"), "approximate": True})
            records, counted_at, age = {}, None, None
        else:
            ann = led.ann_index_state(model, count=model is not None, counts=counted["index"], bounded=True)
            records, counted_at = counted["records"], counted["counted_at"]
        out = {"version": __version__, "schema_version": _schema_version(request, led, lambda: migrate.version(led.conn)),
               "database": database,
               "records": records,
               "counts": how, "counted_at": counted_at, "counts_age_s": None if age is None else round(age, 1),
               "active_embedding_model": model,
               "ann_index": ann,
               "queues": led.operational_stats(bounded=True)}
        out["ann_index"].update(request.app.state.index_background(  # this process's queue and backoff (GH-14)
            _request_schema(request), out["ann_index"], deployment=getattr(key, "tenant", None) is None))
        if counted is None:
            out["records_estimate"] = estimates.get("records")  # all records, every status and kind; None: unknown
        if failed is not None:  # the last background count failed (the counts above are older, or pending)
            out["counts_error"] = failed if getattr(key, "tenant", None) is None else {"at": failed["at"]}  # GA-8
        if getattr(getattr(request.state, "key", None), "tenant", None) is None:  # the deployment's callers only
            from . import pinning
            out["process"] = pinning.status()  # the worker that answered: its CPUs, or why it isn't pinned (M5-41)
        rc = request.app.state.recheck
        if rc is not None and out["queues"].get("connectors") is not None:  # each connector's live recheck (ADR-0031)
            bounded(lambda: rc.describe(led, out["queues"]["connectors"]))
        endpoint = bounded(lambda: _webhook_target(request, led))
        if endpoint is not None:  # the caller's endpoint, from its state row: the same from every replica
            from .webhooks import status as webhook_status
            scheduler = request.app.state.webhooks
            st = bounded(lambda: webhook_status(led, endpoint))  # None: its rows locked
            out["webhooks"] = None if st is None else {**st, "running": scheduler is not None and scheduler.alive}
        if siem_sinks and getattr(getattr(request.state, "key", None), "tenant", None) is None:
            from . import siem  # the deployment's sinks, to the deployment's callers only: a tenant sees its backlog in queues
            scheduler = request.app.state.webhooks
            sinks = bounded(lambda: siem.status(led, siem_sinks, config.get("RECEIPTDB_SIEM_OPS") or None))
            out["siem"] = None if sinks is None else {name: {**st, "running": scheduler is not None and scheduler.alive}
                                                      for name, st in sinks.items()}
        if span_sinks and getattr(getattr(request.state, "key", None), "tenant", None) is None:
            from . import answer_spans  # the deployment's, about the default schema: to its callers only
            scheduler = request.app.state.webhooks
            sinks = bounded(lambda: answer_spans.status(led, span_sinks))
            out["answer_spans"] = None if sinks is None else {
                name: {**st, "running": scheduler is not None and scheduler.alive} for name, st in sinks.items()}
        if lineage_sink is not None and getattr(getattr(request.state, "key", None), "tenant", None) is None:
            from . import openlineage  # the deployment's, about the default schema: to its callers only
            scheduler = request.app.state.webhooks
            st = bounded(lambda: openlineage.status(led, lineage_sink))
            out["openlineage"] = None if st is None else {**st, "running": scheduler is not None and scheduler.alive}
        if getattr(getattr(request.state, "key", None), "tenant", None) is None:  # the deployment's callers (AY-17)
            out["tenants_not_ready"] = not_ready()  # this replica's: preparation failed, a retry waits
        poller = request.app.state.onetrust
        if poller is not None and getattr(getattr(request.state, "key", None), "tenant", None) is None:
            from . import onetrust as ot  # the deployment's poller, recorded by whichever replica ran the pass (AY-6)
            st = bounded(lambda: ot.status(led.conn, poller.interval))
            out["onetrust"] = None if st is None else {**st, "running": poller.thread.is_alive()}
        if getattr(getattr(request.state, "key", None), "tenant", None) is None:  # the database's, to its callers (M5-49)
            out["cascades"] = bounded(led.cascade_slots)
        describe = request.app.state.license_status
        if describe is not None:
            out["license"] = describe()
        return out

    @app.post("/v1/sources", responses={**R.ok(R.PutSourceOut), **SEALING_WRITE_ERRORS}, **v1)
    def put_source(body: SourceIn, request: Request, led: Ledger = Depends(ledger, scope="function")) -> dict:
        labels = body.labels
        rid = led.put_source(body.text, body.uri, labels) if body.text is not None \
            else led.put_source_ref(body.uri, labels)
        row = led._record(rid)  # what this request just wrote
        out = {"id": rid, "status": row["status"], "status_reason": row["status_reason"]}
        if row["status"] == "quarantined":
            out["verdicts"] = led.verdicts(rid)  # why, when a scanner held it (M3-11)
        elif led.unanalysed([rid]):  # let in with the detector's error kept (RECEIPTDB_PII_ON_ERROR=allow, M4-30)
            out["unanalysed"] = True
        return out

    @app.post("/v1/sources/batch", responses={**R.ok(R.PutSourcesOut), **SEALING_WRITE_ERRORS}, **v1)
    def put_sources(body: SourcesIn, request: Request, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Many sources in one transaction (`Ledger.put_sources`): a result per item, in order, each as `POST
        /v1/sources` returns it, or the refusal it would have answered with (`error`, `detail`). An item's labels that
        aren't valid answer 422 for the batch, and trust above a bound key's ceiling 403, naming the item (`items[n]`)
        and its URI. With ingestion scanners, the new items are screened before the transaction,
        `RECEIPTDB_SCAN_CONCURRENCY` (8) at a time across the server's batches: a request alone takes about its new
        items ÷ 8 × the scanner's latency, so send batches of a hundred or so to a hosted scanner."""
        out = led.put_sources([it.model_dump() for it in body.items])
        rows = {r["id"]: r for r in led.conn.execute("SELECT id, status, status_reason FROM records WHERE id = ANY(%s)",
                                                     ([r for r in out if isinstance(r, str)],))}
        results = []
        unanalysed = led.unanalysed(list(rows))
        for r in out:
            if isinstance(r, ReceiptError):
                results.append({"error": type(r).__name__, "detail": str(r)})
                continue
            item = {"id": r, "status": rows[r]["status"], "status_reason": rows[r]["status_reason"]}
            if item["status"] == "quarantined":
                item["verdicts"] = led.verdicts(r)  # why, when a scanner held it (M3-11)
            elif r in unanalysed:  # let in with the detector's error kept (RECEIPTDB_PII_ON_ERROR=allow, M4-30)
                item["unanalysed"] = True
            results.append(item)
        return {"results": results}

    def _check_generic_write(kind: str, meta: dict | None) -> None:
        """Answers, memories, sources and embeddings have routes of their own that enforce their rules
        (the asker, the memory's owner, approval by a reviewer). The generic routes may not write them,
        nor the metadata those features trust (audit F-6/F-7)."""
        if kind in RESERVED_KINDS:
            raise HTTPException(422, f"records of kind {kind!r} are written through their own route, not /v1/records")
        reserved = sorted(set(meta or {}) & RESERVED_META_KEYS)
        if reserved:
            raise HTTPException(422, f"metadata keys {reserved} are set by ReceiptDB and can't be written directly")

    def _check_restore(request: Request, restore: bool) -> None:
        """Bringing back a retracted record undoes an admin's retraction: it needs admin too (audit F-12)."""
        key = getattr(request.state, "key", None)
        if restore and key is not None and "admin" not in key.scopes:
            raise HTTPException(403, "restoring a retracted record needs the admin scope")

    def _held(led: Ledger, items) -> dict:
        """The document records a scanner holds among those the chunks written stand for (ADR-0032's amendment for M4-30,
        D.4: the part of a reference, else the reference), each with its reason and verdicts, as `POST /v1/sources`
        returns a held source's; nothing when none is."""
        held = led.held_documents({sorted(set(it.inputs))[0] for it in items if it.kind == "chunk" and it.inputs})
        return {"held": held} if held else {}

    @app.post("/v1/records", responses={**R.ok(R.DeriveOut), **SEALING_WRITE_ERRORS}, **v1)
    def derive(body: RecordIn, request: Request, led: Ledger = Depends(ledger, scope="function")) -> dict:
        _check_restore(request, body.restore)
        _check_generic_write(body.kind, body.meta)
        return {"id": led.derive(body.kind, body.payload, body.inputs, body.transform,
                                 body.labels, meta=body.meta, restore=body.restore), **_held(led, [body])}

    @app.post("/v1/records/batch", responses={**R.ok(R.DeriveManyOut), **SEALING_WRITE_ERRORS}, **v1)
    def derive_many(body: BatchIn, request: Request, led: Ledger = Depends(ledger, scope="function")) -> dict:
        _check_restore(request, body.restore or any(it.restore for it in body.items))
        for it in body.items:
            _check_generic_write(it.kind, it.meta)
        items = [{**it.model_dump(exclude={"restore"}), "labels": it.labels} for it in body.items]
        return {"ids": led.derive_many(items, restore=body.restore or any(it.restore for it in body.items)),
                **_held(led, body.items)}

    # Every read below returns record content through the access filter, so each is rechecked at the source where a
    # connector says so (Enterprise, ADR-0031): read on one connection, the sources asked with none held, decided on a
    # second; a record that fails is left out, or 404s as an unreadable one does.

    @app.get("/v1/records", responses=R.ok(R.RecordsPage), **v1)
    def list_records(request: Request, kind: str | None = None, status: str | None = None, uri: str | None = None,
                     limit: int = 50, before: datetime | None = None, after: str | None = None,
                     principals: str | None = None, user: str | None = None,
                     unknown_provenance: bool | None = None, exclude_kind: str | None = None) -> dict:
        """Newest first. Page with `after` = the previous page's `next_after`, until it is null: a page can hold fewer
        than `limit` records and not be the last. `unknown_provenance=true` (or `false`) keeps only records with (or
        without) that label. `exclude_kind` (comma-separated) leaves those kinds out, e.g. `chunk,part,embedding` for
        the documents and what was made from them without the plumbing."""
        limit = min(max(limit, 1), 500)
        excluded = [k.strip() for k in (exclude_kind or "").split(",") if k.strip()]
        with request_ledger(request) as led:
            policy = _read_policy(request, led, principals, user)
            rows = led.list_records(kind, status, uri, limit, before, policy=policy, after=after,
                                    unknown_provenance=unknown_provenance, exclude_kinds=excluded)
            plan = _plan(request, led, [(r["id"], r["origins"]) for r in rows], policy)
        dropped = _settle(request, plan, overload=False)
        full = len(rows) == limit
        # A page whose recheck ran out of the server's slots part way returns the part it decided, in page order up to
        # the first row it couldn't (BQ-4): the client continues from there; a 503 only when that part is empty.
        over = plan.overloaded() if plan is not None else set()
        cut = next((i for i, r in enumerate(rows) if r["id"] in over), None)
        if cut == 0:
            plan.raise_if_overloaded()
        if cut is not None:
            rows, full = rows[:cut], True
        # The cursor is the page as read: a page the recheck shortened mustn't end the listing (T-9).
        return {"records": [_record(r) for r in rows if r["id"] not in dropped],
                "next_after": rows[-1]["id"] if full else None}

    @app.get("/v1/records/{rid}/descendants", responses=R.ok(R.DescendantsPage), **v1)
    def descendants(rid: str, request: Request, principals: str | None = None, user: str | None = None,
                    limit: int = 500, after: str | None = None) -> dict:
        """Nearest first, `limit` at a time. Page with `after` = the previous page's `next_after`."""
        limit = min(max(limit, 1), 500)
        with request_ledger(request) as led:
            policy = _read_policy(request, led, principals, user)
            rows = led.descendants(rid, limit, policy=policy, exact=True, after=after)
            plan = _plan(request, led, lambda: [(rid, led.origins_of([rid]).get(rid, ())),
                                                *((r["id"], r["origins"]) for r in rows)], policy)
        dropped = _settle(request, plan)
        if rid in dropped:  # the record itself, rechecked away: as unreadable
            raise NotFoundError(f"no record matching {rid!r}")
        return {"records": [{**_record(r), "depth": r["depth"]} for r in rows if r["id"] not in dropped],
                "next_after": rows[-1]["id"] if len(rows) == limit else None}

    def _read_one(request: Request, rid: str, principals: str | None, user: str | None, read):
        """A route that reads one record: `read(led, policy, row)` on the first connection, after the record is found
        readable; a 404 when the recheck drops it, as for a record the caller can't read."""
        with request_ledger(request) as led:
            policy = _read_policy(request, led, principals, user)
            r = led.get(rid, policy, exact=True)
            out = read(led, policy, r)
            plan = _plan(request, led, [(r["id"], r["origins"])], policy)
        if r["id"] in _settle(request, plan):
            raise NotFoundError(f"no record matching {rid!r}")
        return out

    @app.get("/v1/records/{rid}", responses=R.ok(R.RecordOut), **v1)
    def get_record(rid: str, request: Request, principals: str | None = None, user: str | None = None) -> dict:
        def read(led, policy, r):
            # What took its place, if it was superseded (only the replacements this caller may read).
            replaced_by = [v for v in led.current_versions(r["id"]) if v != r["id"]] if r["status"] == "superseded" else []
            if policy is not None:
                replaced_by = [v for v in replaced_by if _readable(led, v, policy)]
            return {**_record(r), "replaced_by": replaced_by}
        return _read_one(request, rid, principals, user, read)

    @app.get("/v1/records/{rid}/explain", responses=R.ok(R.ExplainOut), **v1)
    def explain(rid: str, request: Request, principals: str | None = None, user: str | None = None) -> dict:
        return _read_one(request, rid, principals, user,
                         lambda led, policy, r: {"id": r["id"], "tree": led.explain(rid, policy=policy, exact=True)})

    @app.get("/v1/records/{rid}/lineage", responses=R.ok(R.LineageOut), **v1)
    def lineage(rid: str, request: Request, principals: str | None = None, user: str | None = None) -> dict:
        """The derivation tree as data (what `explain` renders as text); unreadable ancestors are redacted. A record
        whose root sources the live recheck drops is a 404: its origins hold every ancestor's."""
        return _read_one(request, rid, principals, user, lambda led, policy, r: led.lineage(rid, policy=policy, exact=True))

    @app.get("/v1/records/{rid}/history", responses=R.ok(R.HistoryOut), **v1)
    def history(rid: str, request: Request, principals: str | None = None, user: str | None = None) -> dict:
        """Every status change of a record, oldest first: when it was retracted, superseded, restored, ..."""
        return _read_one(request, rid, principals, user, lambda led, policy, r: {"history": led.history(r["id"])})

    @app.get("/v1/records/{rid}/verdicts", responses=R.ok(R.VerdictsOut), **v1)
    def verdicts(rid: str, request: Request, principals: str | None = None, user: str | None = None) -> dict:
        """What the ingestion scanners said of a source they quarantined, in the order they ran."""
        return _read_one(request, rid, principals, user,
                         lambda led, policy, r: {"id": r["id"], "verdicts": led.verdicts(r["id"])})

    @app.post("/v1/embeddings", responses={**R.ok(R.PutEmbeddingsOut), **SEALING_WRITE_ERRORS}, **v1)
    def put_embeddings(body: EmbeddingsIn, request: Request, led: Ledger = Depends(ledger, scope="function")) -> dict:
        if "#" in body.model:  # side indexes (the answer cache's "<model>#answer-cache") are written by their feature
            raise HTTPException(422, "model names containing '#' are reserved for side indexes")
        ids = led.derive_many([
            {"kind": "embedding", "payload": "", "inputs": [it.record_id], "transform": f"embed:{body.model}",
             "embedding": it.vector, "embedding_model": body.model, "meta": {"supplied": True},
             "labels": None} for it in body.items])
        return {"ids": ids}

    @app.post("/v1/search", responses=R.ok(R.SearchOut), **v1)
    def search(body: SearchIn, request: Request) -> dict:
        if body.mode != "vector" and not body.query:
            raise HTTPException(422, f"mode {body.mode!r} needs the query text in `query`")
        rc = request.app.state.recheck
        with request_search_ledger(request) as led:  # read-only; the recheck's marks are `_settle`'s, in a transaction
            policy = _policy(body.policy, led, request)
            # While a connector is rechecked, 2k are read so that k remain when some are dropped (ADR-0031 point 3); the
            # top k are rechecked first, the rest only if some of those drop.
            k = body.k * 2 if rc is not None and rc.active(led) else body.k
            if body.mode == "vector":
                hits = led.search_vector(body.vector, body.model, policy, k, body.meta)
            else:
                hits = led.search_hybrid(body.query, body.vector, body.model, policy, k, body.meta, mode=body.mode)
            plan = _plan(request, led, [(h.record_id, h.labels.origins) for h in hits], policy, body.k) \
                if k != body.k else None
        dropped = _settle(request, plan)
        hits = [h for h in hits if h.record_id not in dropped][:body.k]
        return {"hits": [_hit(h) for h in hits]}

    @app.post("/v1/retract", responses=R.ok(R.Impact), **v1)
    def retract(body: RetractIn, led: Ledger = Depends(ledger, scope="function")) -> dict:
        if (body.uri is None) == (body.ids is None):
            raise HTTPException(422, "give exactly one of uri or ids")
        impact = led.retract(body.uri, body.reason, body.dry_run) if body.uri is not None \
            else led.retract_ids(body.ids, body.reason, body.dry_run)
        return _impact(impact)

    @app.post("/v1/supersede", responses=R.ok(R.Impact), **v1)
    def supersede(body: SupersedeIn, led: Ledger = Depends(ledger, scope="function")) -> dict:
        if body.uri is not None:
            if body.current is None or body.ids is not None:
                raise HTTPException(422, "with uri, give current (the version to keep) and no ids")
            return _impact(led.supersede(body.uri, body.current, body.reason, body.dry_run))
        if not body.ids or not body.reason:
            raise HTTPException(422, "give ids and a reason, or uri and current")
        return _impact(led.supersede_ids(body.ids, body.reason, body.dry_run))

    @app.post("/v1/parts/supersede", responses=R.ok(R.Impact), **v1)
    def supersede_parts(body: PartsIn, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Versioned documents: supersede the parts of a source (or one document) not in `current`."""
        if body.uri is None and body.doc is None:
            raise HTTPException(422, "give uri, doc or both")
        return _impact(led.supersede_parts(body.uri, body.current, body.reason, body.dry_run, doc=body.doc, new=body.new))

    @app.post("/v1/parts/retract", responses=R.ok(R.Impact), **v1)
    def retract_parts(body: PartsIn, led: Ledger = Depends(ledger, scope="function")) -> dict:
        if body.doc is None or not body.reason:
            raise HTTPException(422, "give doc and reason")
        return _impact(led.retract_parts(body.doc, body.reason, body.dry_run))

    @app.get("/v1/events", responses=R.ok(R.EventsOut), **v1)
    def events(after: int = Query(0, json_schema_extra={"format": "int64"},
                                  description="The last event ID seen (`next_after`), or 0 for the oldest event"),
               limit: int = 100, ops: str | None = None, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """The change feed. `ops`: comma-separated operations, or "all" (default: lifecycle operations and `feed_fork`)."""
        from .ledger import LIFECYCLE_OPS
        chosen = None if ops == "all" else tuple(o.strip() for o in ops.split(",") if o.strip()) if ops else LIFECYCLE_OPS
        feed = led.events(after, limit, chosen)
        return {"events": feed, "next_after": feed[-1]["id"] if feed else after}

    def _webhook_target(request: Request, led: Ledger):
        """The caller's webhook endpoint: the environment's for the default schema, the control table's for a tenant."""
        if _request_schema(request) == schema:
            return webhook_target
        find = request.app.state.webhook_target
        return find(led.conn, _request_schema(request)) if find is not None else None

    @app.get("/v1/webhooks/dead-letters", **v1)
    def webhook_dead_letters(limit: int = 500, after: int | None = None,
                             led: Ledger = Depends(ledger, scope="function")) -> dict:
        """The caller's webhook endpoint's refused events, oldest first: `pending` while they are retried,
        `dead` once they no longer are, each with its attempts, its last status and error, and whether a replay waits.
        `limit` at a time (at most 5,000); page with `after` = the previous page's `next_after`. `pending` and
        `dead` count them all."""
        from . import webhooks
        limit = min(max(limit, 1), webhooks.DEAD_LETTERS_MAX)
        rows = webhooks.dead_letters(led, limit=limit, after=after)
        return {"dead_letters": rows, "next_after": rows[-1]["event_id"] if len(rows) == limit else None,
                **webhooks.dead_letter_counts(led)}

    @app.post("/v1/webhooks/dead-letters/replay", status_code=202, **v1)
    def webhook_replay(request: Request, body: ReplayIn | None = None, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Send dead letters again (all, or `event_ids`): the endpoint's next round sends them first, and removes those
        the receiver accepts. Nothing is sent from the request."""
        from . import webhooks
        n = webhooks.replay(led, body.event_ids if body else None)
        log.info("webhook dead letters: %s asked for by %s", plural(n, "replay"), _caller_name(request))
        return {"replaying": n}

    @app.delete("/v1/webhooks/dead-letters", **v1)
    def webhook_discard(request: Request, event_ids: str | None = None, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Discard dead letters (all, or `event_ids`, comma-separated): they won't be sent. Pending refusals stay."""
        from . import webhooks
        try:
            ids = [int(x) for x in event_ids.split(",") if x.strip()] if event_ids else None
        except ValueError:
            raise HTTPException(422, "event_ids: comma-separated event IDs")
        n = webhooks.discard(led, ids)
        log.info("webhook dead letters: %d discarded by %s", n, _caller_name(request))
        return {"discarded": n}

    @app.post("/v1/webhooks/dead-letters", status_code=202, **v1)
    def webhook_add_dead_letter(body: DeadLetterIn, request: Request, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Dead-letter by hand the refused event waiting at the head of the feed, which nothing after it can prove to be
        refused for its content: the next round moves past it. Any other event is refused (409)."""
        from . import webhooks
        if not webhooks.add_dead_letter(led, body.event_id):
            raise HTTPException(409, f"event {body.event_id} isn't the refused event waiting at the head of the feed "
                                     "(GET /v1/webhooks/dead-letters lists what is pending)")
        log.info("webhook dead letters: event %s dead-lettered by hand by %s", body.event_id, _caller_name(request))
        return {"dead_lettered": body.event_id}

    @app.get("/v1/followups", **v1)
    def followups(since: datetime | None = None, limit: int = 500, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Answers no longer valid, with who asked and the current versions of their sources."""
        return {"followups": led.followups(since, min(max(limit, 1), 5000))}

    @app.get("/v1/audit/answers", responses=R.ok(R.AuditAnswersOut), **v1)
    def audit_answers(since: datetime | None = None, until: datetime | None = None, asked_by: str | None = None,
                      source: str | None = None, limit: int = 1000, order: Literal["asc", "desc"] = "asc",
                      after: str | None = None, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Every answer's audit record, oldest first (`order=desc`: newest first). An erased answer is listed too, as a
        tombstone: its ID, times, status (`erased`) and lineage IDs, its content (`question`, `answer`, `asked_by`)
        null; its erasure certificate is its record. Page with `after` = the previous page's `next_after`, in the same
        order, until it is null."""
        limit = min(max(limit, 1), 10000)
        answers = list(led.audit_answers(since, until, asked_by, source, limit, newest_first=order == "desc", after=after))
        return {"answers": answers, "next_after": answers[-1]["answer_id"] if len(answers) == limit else None}

    @app.get("/v1/expiring", **v1)
    def expiring(request: Request, before: datetime, after: datetime | None = None, principals: str | None = None,
                 user: str | None = None, led: Ledger = Depends(ledger, scope="function")) -> dict:
        return _impact(led.expiring(before, after, policy=_read_policy(request, led, principals, user)))

    @app.post("/v1/erase", responses=R.ok(ErasureCertificateOut), **v1)
    def erase(body: EraseIn, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Erase a URI's records or a data subject's, and everything derived from them; the response is the erasure's
        certificate, in both forms. Keep it outside the database: the caller is the only one given it, the ledger
        can't issue it again, and after a restore it is what replays this erasure (docs/ops/backup-restore.md,
        "Keeping the certificates")."""
        if body.compact and transactional:  # VACUUM FULL can't run inside the request's transaction
            raise HTTPException(422, "compact needs a session of its own behind a transaction-mode pooler: "
                                     "erase without compact here, or run `receipt erase --compact` (a direct connection)")
        result = led.erase(uri=body.uri, subject=body.subject, reason=body.reason,
                           dry_run=body.dry_run, compact=body.compact, promote_candidates=body.promote_candidates)
        if _metrics is not None and result.committed:
            _metrics.observe_impact("erase", dict(result.by_kind), result.seconds)
        return _certificates(result)

    # Personal data a detector found (M4-16, ADR-0032): admin scope, as erasure is.
    @app.get("/v1/pii/candidates", **v1)
    def pii_candidates(subject: str | None = None, prefix: str | None = None,
                       status: Literal["proposed", "promoted", "dismissed", "all"] = "proposed", limit: int = 500,
                       records: int = 100, id: str | None = None, since: datetime | None = None,
                       led: Ledger = Depends(ledger, scope="function")) -> dict:
        """The data subjects detectors proposed, by subject and status, each with its `count` of records and the first
        `records` of them (plaintext: for the operator, as the right of access is; `records_truncated` past that); `id`
        for one record's (a framework document); `since` only what they found since then."""
        return {"candidates": led.subject_candidates(subject=subject, prefix=prefix, id=id, since=since,
                                                     status=None if status == "all" else status,
                                                     limit=min(max(limit, 1), 5000),
                                                     records=min(max(records, 0), 10_000))}

    @app.post("/v1/pii/promote", **v1)
    def pii_promote(body: PiiPromoteIn, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Make a proposed candidate a data subject: an erasure by it then reaches those records and what derives from
        them. Approvals of answers built on them lapse (counted)."""
        return led.promote_candidate(body.subject, reason=body.reason, uri=body.uri, prefix=body.prefix, id=body.id)

    @app.post("/v1/pii/dismiss", **v1)
    def pii_dismiss(body: PiiDismissIn, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Clear what a detector raised on a source, on a framework document by its `id`, under a `prefix`, or a subject
        everywhere: audited, never the caller's own labels; a batch of records a transaction and an event."""
        return led.dismiss_detection(body.uri, subject=body.subject, label=body.label, reason=body.reason, id=body.id,
                                     prefix=body.prefix, everywhere=body.everywhere)

    # The DSR target (roadmap M3-09): what a DSR platform calls, published as docs/dsr-openapi.json. Idempotent: a
    # subject nothing names any more (never stored, or erased by an earlier call) is a 204 and changes nothing.
    def _dsr_erase(led: Ledger, subject: str, reason: str, request_id: str | None, dry_run: bool = False,
                   platform: str | None = None, reply: dict | None = None) -> tuple[int, dict | None]:
        """(204, None) when nothing names the subject; (202, what keeps it) when everything that does is held already,
        so an erasure would only hold it again and writes nothing (M3-34); (200, the certificate) otherwise. A request
        whose records are held waits in `dsr_requests`, with the `platform` and `reply` given. Two erasures of one
        subject at once: the second, once the first has committed, answers 204 or 202 as a retry would (AY-18)."""
        if led.holds_subject(subject) or led.owes_subject(subject):  # an owed completion: the erasure completes it (FF-1)
            deferred = led.deferred_subject(subject)
            if deferred is None:
                try:  # a deferral is noted, with `platform` and `reply`, in the erasure's transaction
                    result = led.erase(subject=subject, reason=reason, request_id=request_id, dry_run=dry_run,
                                       platform=platform, reply=reply, settled_first=True)
                except SubjectSettled as e:  # an erasure that ran meanwhile did it: answered as if it had come first
                    deferred = e.deferral
                else:
                    if _metrics is not None and result.committed:
                        _metrics.observe_impact("erase", dict(result.by_kind), result.seconds)
                    return 200, _certificates(result)
            if deferred is not None:
                if request_id is not None and not dry_run:
                    led.defer_dsr_request(request_id, subject, platform, reply)
                return 202, {"deferred": True, **({"request_id": request_id} if request_id else {}), **deferred}
        if request_id is not None and reply and not dry_run:
            led.refresh_dsr_reply(request_id, reply)  # a retried job: the platform answers the latest one's reply
        return 204, None

    def _dsr_access(led: Ledger, subject: str, limit: int, after: str | None) -> dict | None:
        if after is None and not led.holds_subject(subject):
            return None
        records = led.subject_access(subject, limit, after)
        # The hash as erasure certificates carry it: of the identifier as the ledger stores it (decision 36).
        return {"subject_hash": led.hasher.keyed(fold_subject(subject)), "records": records,
                "next": records[-1]["id"] if len(records) == limit else None,
                "candidates_not_reached": led.unreached_candidates(subject) if after is None else 0}

    @app.post("/v1/dsr/erasure", response_model=None, tags=["DSR target"], summary="Erase a data subject",
              operation_id="dsrErasure",
              responses={200: {"model": ErasureCertificateOut}, 202: {"model": DsrDeferredOut, "description": "Everything that names the subject is held already: nothing written"}, **NOTHING_HELD, **DSR_ERRORS, **DSR_ERASURE_ERRORS}, **v1)
    def dsr_erasure(body: DsrErasureIn, led: Ledger = Depends(ledger, scope="function")):
        """Erase everything about a data subject and everything derived from it; the certificate in both forms, whose
        `held` lists what a legal hold or a retention requirement keeps (the request then waits: `GET /v1/dsr/pending`).
        204 when nothing names them, so a platform's retry is harmless; 202 when everything that does is held already:
        nothing is erased or logged, and the body says what keeps it."""
        status, out = _dsr_erase(led, body.subject, body.reason, body.request_id)
        return Response(status_code=204) if out is None else JSONResponse(out, status_code=status)

    @app.post("/v1/dsr/access", response_model=None, tags=["DSR target"], summary="What is held about a data subject",
              operation_id="dsrAccess",
              responses={200: {"model": SubjectAccessOut}, **NOTHING_HELD, **DSR_ERRORS, **DSR_ACCESS_ERRORS}, **v1)
    def dsr_access(body: DsrAccessIn, led: Ledger = Depends(ledger, scope="function")):
        """What the ledger holds about a data subject, oldest first, a page at a time: content included, nothing that
        names a third party. 204 when nothing names them."""
        out = _dsr_access(led, body.subject, body.limit, body.after)
        return Response(status_code=204) if out is None else out

    @app.get("/v1/dsr/pending", responses=R.ok(R.DsrPendingOut), **v1)
    def dsr_pending(include_completed: bool = False, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """DSR requests whose erasure a legal hold or a retention requirement deferred, oldest first: what keeps their
        records, and whether the platform was told. With `include_completed`, those since completed too."""
        return {"requests": led.dsr_requests(include_completed)}

    @contextmanager
    def service_ledger(actor: str, ledger_schema: str | None = None):
        """A ledger for a background worker, as a request's is made, acting as `actor`: the default schema's, or
        `ledger_schema` (a tenant's); the operator's view (no read policy), its own transaction committed when the
        block ends."""
        ledger_schema = ledger_schema or schema
        with app.state.pool.connection() as conn, pooling.scoped(conn, ledger_schema, transactional, schema, timeouts):
            led = Ledger(conn, ledger_schema)
            led.scanners, led.scan_on_error, led.pii_on_error = scanners, scan_on_error, pii_on_error
            led.cascade_timeout = timeouts.cascade
            led.actor = actor
            poke_on_status_change(led, ledger_schema)
            if app.state.ledger_setup is not None:
                app.state.ledger_setup(led)
            yield led

    @contextmanager
    def dsr_ledger(actor: str, tenant: str | None, ledger_schema: str):
        """`service_ledger` for a DSR platform's part of a request in one ledger: a disabled tenant's refuses it
        (`dsr.LedgerDisabled`, M4-13), so the request stays open rather than being reported done without it."""
        with service_ledger(actor, ledger_schema) as led:
            if tenant is not None and app.state.tenant_disabled is not None \
                    and app.state.tenant_disabled(led.conn, ledger_schema):
                from .dsr import LedgerDisabled
                raise LedgerDisabled(tenant)
            yield led

    def dsr_ledgers(tenant: str | None = None) -> list[tuple[str | None, str]]:
        """The ledgers a DSR platform's request reaches (M4-11, AY-5), as (tenant or None, schema): the default schema
        and every Enterprise tenant's, in name order, or only the tenant named `tenant` (LookupError when none is)."""
        found = []
        if app.state.tenant_list is not None:  # the control table, schema-qualified: any pooled connection reads it (BI-5)
            with app.state.pool.connection() as conn, pooling.scoped(conn, schema, transactional, schema, timeouts):
                found = app.state.tenant_list(conn)
        if tenant is None:
            return [(None, schema), *found]
        named = [(t, s) for t, s in found if t == tenant]
        if not named:
            raise LookupError(tenant)
        return named

    def _dsr_previous(led: Ledger, request_id: str) -> dict | None:
        """The latest erase event a DSR request's erasure wrote in this ledger, or None."""
        return led.conn.execute(  # `events_dsr_request_idx` (migration 0015): no walk of the event log
            "SELECT id, at FROM events WHERE op = 'erase' AND detail ? 'dsr_request' "
            "AND detail->>'dsr_request' = %s ORDER BY id DESC LIMIT 1", (request_id,)).fetchone()

    @contextmanager
    def replica_lock(name: str):
        """One replica runs a background worker's pass at a time: a session lock on a direct connection, held for it."""
        with pooling.connect(direct_dsn, row_factory=dict_row, autocommit=True) as conn:
            key = f"{name}:{schema}"
            held = conn.execute("SELECT pg_try_advisory_lock(hashtext(%s)) AS ok", (key,)).fetchone()["ok"]
            try:
                yield held
            finally:
                if held:
                    conn.execute("SELECT pg_advisory_unlock(hashtext(%s))", (key,))

    if transcend is not None:
        from . import dsr
        from .dsr import ACTED_ON, OWED_PREFIX, TOKEN_PREFIX, Closed, Refused, Rejected, Unavailable

        def _transcend_bind(digest: str, kind: str, expires: float) -> str:
            """The job type a token first came with (GB-10), kept in the default schema until the token expires, so
            every replica refuses a token sent again with another type; expired entries go as each webhook arrives."""
            with service_ledger("service:transcend") as led:
                led.conn.execute("DELETE FROM settings WHERE starts_with(key, %s) AND (value::jsonb ->> 'expires')::float8 "
                                 "< %s", (TOKEN_PREFIX, time.time()))
                led.conn.execute("INSERT INTO settings (key, value) VALUES (%s, %s) ON CONFLICT (key) DO NOTHING",
                                 (TOKEN_PREFIX + digest, json.dumps({"type": kind, "expires": expires})))
                row = led.conn.execute("SELECT value FROM settings WHERE key = %s", (TOKEN_PREFIX + digest,)).fetchone()
            return json.loads(row["value"])["type"]

        transcend.bind = _transcend_bind

        def _gather_access(ledgers: list[tuple[str | None, str]], subject: str) -> tuple[list[dict], bool, int]:
            """Every page of the subject's records in each ledger for the upload, while it fits under Sombra's size
            limit (a tenant's records say whose they are); whether it all did (AI-2: a 413 would be answered to every
            retry, so the rest is left to `POST /v1/dsr/access`); and the records a detector linked to the subject that
            nobody confirmed, which the upload leaves out (CH-6)."""
            records, size, unconfirmed = [], 0, 0
            for tenant, ledger_schema in ledgers:
                after = None
                with dsr_ledger("service:transcend", tenant, ledger_schema) as led:
                    while (page := _dsr_access(led, subject, 1000, after)) is not None:
                        unconfirmed += page["candidates_not_reached"]
                        for r in page["records"]:
                            r = {**r, "tenant": tenant} if tenant is not None else r
                            size += dsr.upload_size([r]) + 1
                            if size > dsr.UPLOAD_LIMIT and records:
                                return records, False, unconfirmed
                            records.append(r)
                        if (after := page["next"]) is None:
                            break
            return records, True, unconfirmed

        def _transcend_state(ledgers: list[tuple[str | None, str]], request_id: str) -> dict | None:
            """The request's state across `ledgers` (`dsr.merge_requests`), on one connection."""
            found = []
            with app.state.pool.connection() as conn:
                for tenant, ledger_schema in ledgers:
                    with pooling.scoped(conn, ledger_schema, transactional, schema, timeouts):
                        if (row := Ledger(conn, ledger_schema).dsr_request(request_id)) is not None:
                            found.append((tenant, row))
            return dsr.merge_requests(found)

        @app.post("/v1/dsr/transcend", tags=["DSR target"], include_in_schema=False)
        def transcend_webhook(request: Request, body: Any = Body(None), tenant: str | None = None):
            """Transcend's server webhook (receiptdb.dsr): authenticated by Sombra's signature, not an API key. It
            reaches every ledger, the default schema and each Enterprise tenant's (M4-11, AY-5), each in a transaction
            of its own, or the one `?tenant=` names (a data silo per tenant). The result is reported to Sombra once
            every ledger's part has committed; a ledger whose part fails is a 500 after the others are done (a 400 in
            its own words when the ledger refused it, BI-3), recorded as owed so the reporter doesn't report the
            request meanwhile (BI-2), and Transcend's retry finds the others done (204 there) and cites their erase
            events to Sombra (BI-1). If Sombra can't take it now (unreachable, a 429, a 5xx)
            the answer is 502 and Transcend sends the webhook again (an erasure then finds nothing: 204); if it
            refuses it for good, the answer is 500 and the error log carries what the operator needs to finish by
            hand; a 409 (the request is closed) is nothing to report."""
            try:
                job = transcend.verify(request.headers, body)
            except Refused as e:
                raise HTTPException(401, str(e)) from None
            except Unavailable as e:
                raise HTTPException(502, str(e)) from None
            if tenant is None and transcend_per_tenant:
                # BI-4: `?tenant=` isn't under Sombra's signature, so a webhook captured from one tenant's silo, replayed
                # here, would erase the subject in every ledger. With a silo per tenant this URL is nobody's.
                log.error("a Transcend webhook (request %s) came without ?tenant=, which RECEIPTDB_TRANSCEND_REQUIRE_TENANT "
                          "refuses: each data silo's URL names its tenant", job.request_id or "(no ID)")
                # Signed, so possibly a captured webhook replayed: an `access_denied` event too, for the chain and the
                # SIEM sinks, as an unsigned call's 401 is (BM-4).
                record_denial(request, 400, f"Transcend request {job.request_id or '(no ID)'} without ?tenant=, which "
                                            "RECEIPTDB_TRANSCEND_REQUIRE_TENANT refuses")
                raise HTTPException(400, "this deployment takes Transcend's webhook per tenant: the data silo's URL "
                                         "needs ?tenant=<name>")
            try:
                ledgers = dsr_ledgers(tenant)
            except LookupError:
                log.error("a Transcend webhook names tenant %r, which this deployment doesn't have: check the data "
                          "silo's URL", tenant[:60])
                raise HTTPException(404, "no tenant has this name") from None
            if job.type not in ACTED_ON:
                return Response(status_code=204)  # nothing here is affected: Transcend marks the silo skipped
            subject = transcend.subject(job)
            rid = job.request_id or "(no ID)"
            waiting = False
            results, failed = [], []
            # The job's reply names its silo, so the reporter tells the silo that sent it (BI-6).
            reply = {"nonce": job.nonce, **({"silo": tenant} if tenant is not None else {})}
            try:
                if job.type == "ERASURE":  # a test request runs as a dry run: its certificate says so
                    reason = f"Transcend erasure request {job.request_id or ''}".strip()
                    for t, ledger_schema in ledgers:
                        try:
                            # the events' `by`: Sombra's signature, not a key, admitted it
                            with dsr_ledger("service:transcend", t, ledger_schema) as led:
                                _, out = _dsr_erase(led, subject, reason, job.request_id, dry_run=job.is_test,
                                                    platform="transcend", reply=reply)
                        except Exception as e:  # noqa: BLE001 - this ledger's part: Transcend's retry tries it again
                            if (why := dsr.refusal(e)) is None:
                                log.exception("Transcend request %s: the erasure in %s failed", rid, dsr.ledger_name(t))
                            else:
                                log.error("Transcend request %s: %s refused the erasure: %s", rid, dsr.ledger_name(t),
                                          why)
                            failed.append((t, why))
                            continue
                        if out is not None:
                            results.append((t, out))
                    if job.request_id is not None and not job.is_test:
                        _transcend_owed(job.request_id, tenant, failed)
                    if failed:  # BI-3: a refusal is a 400 in its own words; a retry meets it again
                        others = "; the other ledgers' parts are done" if results else ""
                        if any(why is None for _, why in failed):
                            raise HTTPException(500, f"the erasure failed in {dsr.not_done(failed)}{others}; a retry "
                                                     "tries the rest again")
                        raise HTTPException(400, f"the erasure isn't done in {dsr.not_done(failed)}{others}")
                    complete = True
                    # Records held (M3-34): the silo stays unresolved, and Sombra is told once nothing is held in any
                    # ledger (`dsr.Reporter`); a 200 tells Transcend that a call to Sombra will complete the job.
                    state = (_transcend_state(ledgers, job.request_id)
                             if results and job.request_id is not None and not job.is_test else None)
                    waiting = state is not None and state["completed_at"] is None
                    result = (results[0][1] if len(results) == 1 and len(ledgers) == 1
                              else {"ledgers": [{"tenant": t, **r} for t, r in results]}) if results else None
                else:
                    try:
                        result, complete, unconfirmed = _gather_access(ledgers, subject)
                    except dsr.LedgerDisabled as e:  # the upload would leave the tenant out: not done (AY-11)
                        log.error("Transcend request %s: %s", rid, e)
                        raise HTTPException(400, f"the access request isn't done: {e}") from None
                    if unconfirmed:  # Sombra's upload has no message field: the operator hears it here
                        log.warning("Transcend request %s: %s", rid, dsr.unconfirmed_message(unconfirmed))
                    result = result or None
                if result is None:
                    return Response(status_code=204)
                if waiting:
                    log.info("Transcend request %s: records are held; Sombra is told once they are erased", rid)
                    return result
                if job.type == "ERASURE" and job.request_id is None and any(
                        r.get("held") or r.get("deferred") for _, r in results):
                    log.warning("a Transcend erasure job without a request ID left records held: the silo is resolved "
                                "now, and their erasure later reaches no request (`receipt dsr pending` can't list it)")
                if job.type == "ERASURE":
                    transcend.erased(job, results, _transcend_earlier(ledgers, results, job))
                    if state is not None:  # a deferral completed meanwhile: told now, so the reporter doesn't again
                        transcend_reported({"request_id": job.request_id, "schemas": [s for _, s in ledgers]})
                    return result
                if not complete:
                    log.warning("Transcend request %s: the access upload stopped at %s under Sombra's size "
                                "limit; the rest is at POST /v1/dsr/access", rid, plural(len(result), "record"))
                transcend.accessed(job, result, complete)
                return {"records": len(result), "complete": complete}
            except Closed as e:
                log.warning("Transcend request %s is closed in Transcend, nothing to report: %s", rid, e)
                return {"closed": True}
            except Rejected as e:
                what = dsr.ledgers_message(results) if job.type == "ERASURE" else plural(len(result), "record")
                log.error("Transcend request %s: Sombra refused the result (%s); finish it in Transcend by hand: %s",
                          rid, what, e)
                raise HTTPException(500, str(e)) from None
            except Unavailable as e:
                log.warning("Transcend request %s: %s", rid, e)
                raise HTTPException(502, str(e)) from None

        def _owed_key(request_id: str, silo: str | None) -> str:
            return f"{OWED_PREFIX}{silo or ''}:{request_id}"

        def _transcend_owed(request_id: str, silo: str | None, failed: list) -> None:
            """Record in the default schema which ledgers' parts of a request a silo's job left undone (BI-2), or clear
            it when a job did them all: `dsr_requests` has a row only where an erasure was deferred, so without this
            the reporter could tell Sombra a request is complete while a failed ledger still holds the subject."""
            with service_ledger("service:transcend") as led:
                if failed:
                    led.conn.execute(
                        "INSERT INTO settings (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value = "
                        "EXCLUDED.value", (_owed_key(request_id, silo), json.dumps(
                            {"ledgers": [t for t, _ in failed], "at": time.time()})))
                else:
                    led.conn.execute("DELETE FROM settings WHERE key = %s", (_owed_key(request_id, silo),))

        def _transcend_earlier(ledgers: list[tuple[str | None, str]], results: list, job) -> str:
            """The erase events an earlier job of this request wrote in the ledgers that had nothing left now (a retry
            after a ledger's part failed), as Sombra's message cites them (BI-1)."""
            if job.request_id is None or job.is_test or len(ledgers) == 1:
                return ""
            answered, found = {t for t, _ in results}, []
            for t, ledger_schema in ledgers:
                if t not in answered:
                    with service_ledger("service:transcend", ledger_schema) as led:
                        if (e := _dsr_previous(led, job.request_id)) is not None:
                            found.append(f"audit event {e['id']} in {dsr.ledger_name(t)} ({e['at']})")
            return ", ".join(found)

        def transcend_due() -> list[dict]:
            """The requests complete in every ledger their silo reached and not yet reported (`dsr.merge_requests`),
            with no part owed (`_transcend_owed`), each with its silo's latest reply (`refresh_dsr_reply`) and the
            schemas to mark. A silo is the job's `?tenant=` (its reply's `silo`), or every ledger (BI-6)."""
            ledgers = dsr_ledgers()
            due: dict[tuple[str, str | None], dict] = {}
            with app.state.pool.connection() as conn:
                for _, ledger_schema in ledgers:
                    with pooling.scoped(conn, ledger_schema, transactional, schema, timeouts):
                        for r in Ledger(conn, ledger_schema).dsr_replies_due("transcend"):
                            due.setdefault((r["request_id"], (r["reply"] or {}).get("silo")), r)
                with pooling.scoped(conn, schema, transactional, schema, timeouts):
                    owed_rows = conn.execute("SELECT key, value FROM settings WHERE starts_with(key, %s)",
                                             (OWED_PREFIX,)).fetchall()
            # An owed part is owed by ledgers that still exist: a tenant removed since has nothing left to do, so its
            # entry goes, or the request would never be reported (BJ-3).
            present = {t for t, _ in ledgers}
            owed, gone = set(), []
            for r in owed_rows:
                value = r["value"] if isinstance(r["value"], dict) else json.loads(r["value"])
                (owed.add if any(t in present for t in value.get("ledgers", [])) else gone.append)(r["key"])
            if gone:
                with service_ledger("service:transcend") as led:
                    led.conn.execute("DELETE FROM settings WHERE key = ANY(%s)", (gone,))
            out = []
            for (rid, silo), r in due.items():
                if _owed_key(rid, silo) in owed:
                    continue  # a ledger's part is still owed: Transcend's retry does it, and then this reports
                reached = ledgers if silo is None else [led for led in ledgers if led[0] == silo]
                if not reached:
                    log.warning("Transcend request %s came from the silo of tenant %r, which this deployment no longer "
                                "has: not reported", rid, silo[:60])
                    continue
                state = _transcend_state(reached, rid)
                if state is not None and state["completed_at"] is not None and state["reported_at"] is None:
                    out.append({**state, "reply": r["reply"], "schemas": [s for _, s in reached]})
            return out

        def transcend_reported(request: dict) -> None:
            with app.state.pool.connection() as conn:
                for ledger_schema in request["schemas"]:
                    with pooling.scoped(conn, ledger_schema, transactional, schema, timeouts):
                        Ledger(conn, ledger_schema).mark_dsr_request(request["request_id"], reported=True)

        app.state.transcend_reporter = dsr.Reporter(transcend, due=transcend_due, mark=transcend_reported,
                                                    lock=lambda: replica_lock(dsr.REPORT_LOCK))
        app.state.background.append(app.state.transcend_reporter)
    else:
        app.state.transcend_reporter = None

    if onetrust is not None:
        from .onetrust import LOCK as ONETRUST_LOCK
        from .onetrust import Poller

        def onetrust_erase(ledger: tuple, subject: str, reason: str, request_id: str,
                           dry_run: bool) -> tuple[int, dict | None]:
            with dsr_ledger("service:onetrust", ledger[0], ledger[1]) as led:
                return _dsr_erase(led, subject, reason, request_id, dry_run=dry_run, platform="onetrust")

        def onetrust_access(ledger: tuple, subject: str) -> tuple[list[dict], int]:
            records, unconfirmed, after = [], 0, None
            with dsr_ledger("service:onetrust", ledger[0], ledger[1]) as led:
                while (page := _dsr_access(led, subject, 1000, after)) is not None:
                    records += page["records"]
                    unconfirmed += page["candidates_not_reached"]
                    if (after := page["next"]) is None:
                        break
            return records, unconfirmed

        def onetrust_request(ledger: tuple, request_id: str) -> dict | None:
            with service_ledger("service:onetrust", ledger[1]) as led:
                return led.dsr_request(request_id)

        def onetrust_told(ledger: tuple, request_id: str, done: bool) -> None:
            with service_ledger("service:onetrust", ledger[1]) as led:
                led.mark_dsr_request(request_id, notified=not done, reported=done)

        def onetrust_previous(ledger: tuple, request_id: str) -> dict | None:
            with service_ledger("service:onetrust", ledger[1]) as led:
                return _dsr_previous(led, request_id)

        def onetrust_observe(out, seconds: float) -> None:
            from . import onetrust as ot
            with service_ledger("service:onetrust") as led:
                ot.record(led.conn, out, seconds)
            if _metrics is not None and out is not None:
                _metrics.observe_onetrust(out)

        app.state.onetrust = Poller(onetrust, ledgers=dsr_ledgers, erase=onetrust_erase, access=onetrust_access,
                                    previous=onetrust_previous, request=onetrust_request,
                                    told=onetrust_told, lock=lambda: replica_lock(ONETRUST_LOCK),
                                    interval=config.get("RECEIPTDB_ONETRUST_POLL_SECONDS"), observe=onetrust_observe)
        app.state.background.append(app.state.onetrust)
    else:
        app.state.onetrust = None

    @app.post("/v1/holds", responses=R.ok(R.Hold), **v1)
    def place_hold(body: HoldIn, request: Request, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Legal hold on a source URI or a data subject: erasure and retention keep what it covers."""
        return led.place_hold(body.matter, uri=body.uri, subject=body.subject, reason=body.reason,
                              placed_by=_asker(request, body.placed_by))

    @app.get("/v1/holds", responses=R.ok(R.HoldsOut), **v1)
    def holds(include_released: bool = False, matter: str | None = None, led: Ledger = Depends(ledger, scope="function")) -> dict:
        return {"holds": led.holds(include_released, matter)}

    @app.get("/v1/holds/{hold_id}", responses=R.ok(R.Hold), **v1)
    def hold(hold_id: str, led: Ledger = Depends(ledger, scope="function")) -> dict:
        return led.hold(hold_id)

    @app.post("/v1/holds/{hold_id}/release", responses=R.ok(R.ReleaseHoldOut), **v1)
    def release_hold(hold_id: str, body: HoldReleaseIn, request: Request, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Release a hold, completing the erasures it held back for what nothing else keeps."""
        return led.release_hold(hold_id, body.reason, _asker(request, body.released_by))

    @app.post("/v1/retention/requirements", **v1)
    def place_retention_requirement(body: RetentionRequirementIn, request: Request,
                                    led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Keep records of a kind for at least `keep_days`: an erasure that reaches one sooner keeps it, as
        a legal hold does, until `POST /v1/retention/complete` finds nothing keeping it."""
        return led.place_retention_requirement(body.kind, body.keep_days, authority=body.authority, reason=body.reason,
                                               created_by=_asker(request, body.created_by))

    @app.get("/v1/retention/requirements", **v1)
    def retention_requirements(include_retired: bool = False, led: Ledger = Depends(ledger, scope="function")) -> dict:
        return {"requirements": led.retention_requirements(include_retired)}

    @app.post("/v1/retention/requirements/{requirement_id}/retire", **v1)
    def retire_retention_requirement(requirement_id: str, body: RetentionRetireIn, request: Request,
                                     led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Retire a requirement; what it kept is erased by the next completion, unless something else keeps it."""
        return led.retire_retention_requirement(requirement_id, body.reason, _asker(request, body.retired_by))

    @app.post("/v1/retention/complete", **v1)
    def complete_deferred_erasures(request: Request, dry_run: bool = False, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Complete the erasures holds and retention requirements deferred, for what nothing keeps now, in committed
        batches. When some can't complete, the others still do: a 500 whose body lists both, `completed_erasures` and
        `failed`, or a 503 `KeyStoreUnavailable` with `Retry-After` when a separate key store that didn't answer is all
        that failed them. `dry_run` is the one query parameter: another (`dryRun=true`, a typo) is a 422 that names
        it, never dropped for a run that commits (GB-31)."""
        if unknown := sorted(set(request.query_params) - {"dry_run"}):
            raise HTTPException(422, f"unknown query parameter {', '.join(unknown)}: this route takes dry_run only")
        own = led
        if transactional:  # the request is one transaction behind the pooler: the batches commit on a connection of their own (BH-1)
            own = Ledger.connect(direct_dsn, led.schema())
            own.cascade_timeout, own.actor, own.setup_wait = led.cascade_timeout, led.actor, led.setup_wait
            if app.state.ledger_setup is not None:
                app.state.ledger_setup(own)
        unavailable = False
        try:
            try:
                certs, failed, detail = own.complete_deferred_erasures(dry_run=dry_run), [], ""
            except DeferredErasureError as e:
                certs, failed, detail, unavailable = e.completed, e.failed, str(e), e.key_store_unavailable
        finally:
            if own is not led:
                own.close()
        if _metrics is not None:
            for c in certs:
                if c.committed:
                    _metrics.observe_impact("erase", dict(c.by_kind), c.seconds)
        if failed and unavailable:  # only the key store failed them: retryable, as its 503 elsewhere (M5-09 F2 B)
            return JSONResponse(jsonable_encoder({"error": "KeyStoreUnavailable", "detail": detail,
                                                  "completed_erasures": [_certificates(c) for c in certs], "failed": failed}),
                                status_code=503, headers={"Retry-After": str(KeyStoreUnavailableError.retry_after)})
        if failed:
            return JSONResponse(jsonable_encoder({"error": "DeferredErasureError", "detail": detail,
                                                  "completed_erasures": [_certificates(c) for c in certs], "failed": failed}),
                                status_code=500)
        return {"completed_erasures": [_certificates(c) for c in certs]}

    @app.post("/v1/relabel", responses={**R.ok(R.Impact), **SEALING_WRITE_ERRORS}, **v1)
    def relabel(body: RelabelIn, request: Request, led: Ledger = Depends(ledger, scope="function")) -> dict:
        return _impact(led.relabel(body.uri, body.labels, body.reason, prefix=body.prefix))

    # A grounding checker that asks a model (`remote`) runs between two connections: the answer is recorded
    # and its passages read on one, the model is called with no connection held, and the verdict is stored
    # on another (issue hunt FB-11). A local checker (lexical) runs inline.
    remote_grounding = grounding is not None and getattr(grounding, "remote", False)

    def _ground_later(request: Request, rid: str, answer: str, passages: list[str], withheld: list[str]) -> dict:
        try:
            result = Ledger.run_grounding(grounding, answer, passages, withheld)
        except Exception as e:  # noqa: BLE001 - the answer is recorded; the check can be run again
            log.warning("grounding check for %s failed: %s", rid[:10], e)
            return {"grounding_error": f"the grounding model failed ({type(e).__name__}); "
                                       f"POST /v1/answers/{rid}/grounding runs the check again"}
        with request_ledger(request) as led:
            led.store_grounding(rid, result)
        return {"grounding": result}

    def _answer_plan(request: Request, inputs: list[str], principals: list[str] | None, user: str | None):
        """The live recheck of an answer's inputs (Enterprise, ADR-0031 point 3), on a connection of its own: for the
        caller's own principals (a bound key, a signed-in user), else for the `principals` and `user` the request names
        (resolved as a search policy's are), else for existence only (`decided_for` null: no reader was named, T-8).
        A request that carries `principals` or `user` names its reader even when they come to nobody (an empty list, a
        user the directory doesn't know or has deactivated): rechecked for nobody, what everyone may read, never for
        existence only (GB-27's rule for the reads).
        None when nothing is rechecked; no connection is taken when the server knows that already."""
        rc = request.app.state.recheck
        if rc is None or rc.idle(_request_schema(request)):
            return None
        with request_ledger(request) as led:
            if not rc.active(led):
                return None
            fixed = led.access is not None and led.access.principals is not None
            # A caller's own principals decide its read, whatever the request names: `user` isn't resolved (BQ-6).
            named = list(principals or []) + ([] if fixed else _resolve_user(led, user))
            names = fixed or principals is not None or user is not None
            who = led.read_principals(Policy(principals=tuple(sorted(set(named))) or None)) if names else None
            return rc.plan(led, list(led.origins_of(inputs).items()), who,
                           getattr(getattr(request.state, "key", None), "tenant", None))

    def _refused(plan, inputs: list[str], led: Ledger) -> set[str]:
        """Phase 3 of an answer's recheck, on the connection that records it: the inputs that failed."""
        return plan.decide(led) & set(inputs) if plan is not None else set()

    def _unknown(refused: set[str]) -> NotFoundError:
        """An input the recheck refused is reported as an unreadable one is: unknown, revealing nothing."""
        return NotFoundError(f"unknown inputs: {sorted(i[:10] for i in refused)}")

    @app.post("/v1/answers", responses={**R.ok(R.RecordAnswerOut), **SEALING_WRITE_ERRORS}, **v1)
    def record_answer(body: AnswerIn, request: Request) -> dict:
        plan = _answer_plan(request, body.inputs, body.principals, body.user)
        if plan is not None:
            plan.run()  # no connection held
        with request_ledger(request) as led:
            refused = _refused(plan, body.inputs, led)
            if not refused:
                rid = led.record_answer(body.question, body.answer, body.inputs, body.transform,
                                        _asker(request, body.asked_by), destination=body.destination,
                                        grounding=None if remote_grounding else grounding, labels=None,
                                        extra_meta={"recheck": plan.recorded(body.inputs)} if plan is not None else None)
                meta = led._record(rid)["meta"]  # the answer just recorded
                # what the model may be sent: none if the answer's or an input's egress labels forbid it (GB-6)
                passages, withheld = (led.grounding_passages(body.inputs, grounding, also=(rid,)) if remote_grounding
                                      else ([], []))
        if refused:  # raised once the decision's marks are committed
            plan.raise_if_overloaded()
            raise _unknown(refused)
        out = {"id": rid, **{k: meta[k] for k in ("egress_violation", "grounding") if k in meta}}
        if remote_grounding:
            out.update(_ground_later(request, rid, body.answer, passages, withheld))
        return out

    @app.post("/v1/followups/{answer_id}/reanswer", **v1)
    def reanswer(answer_id: str, body: ReanswerIn, request: Request) -> dict:
        """Record a new answer to a follow-up's question, linked to the old one, and say whether it changed
        (normalized text). A `reanswer` event goes to the change feed and webhooks."""
        with request_ledger(request) as led:
            led.get(answer_id, _read_policy(request, led, None, None), exact=True)  # 404 unless the caller can read it
            inputs = body.inputs or led._rebuild_inputs(answer_id)[0]
            out = led.reanswer(answer_id, body.answer, body.transform, inputs or None, destination=body.destination,
                               grounding=None if remote_grounding else grounding)
            passages, withheld = (led.grounding_passages(inputs, grounding, also=(out["new_answer_id"],))
                                  if remote_grounding and inputs else ([], []))
        if remote_grounding and inputs:
            out.update(_ground_later(request, out["new_answer_id"], body.answer, passages, withheld))
        return out

    @app.get("/v1/answers/ungrounded", **v1)
    def ungrounded(since: datetime | None = None, limit: int = 500, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Answers whose grounding check found claims their sources don't support, newest first."""
        return {"answers": led.ungrounded_answers(since, min(max(limit, 1), 5000))}

    @app.post("/v1/answers/{answer_id}/grounding", **v1)
    def recheck_grounding(answer_id: str, request: Request) -> dict:
        """Check (again) whether an answer is supported by the passages it was built from."""
        if grounding is None:
            raise HTTPException(501, "grounding checks are off on this server (RECEIPTDB_GROUNDING=off)")
        with request_ledger(request) as led:
            led.get(answer_id, _read_policy(request, led, None, None), exact=True)  # 404 unless readable
            if not remote_grounding:
                return led.check_grounding(answer_id, grounding)
            answer, passages, withheld = led.grounding_check_inputs(answer_id, grounding)
        result = Ledger.run_grounding(grounding, answer, passages, withheld)  # no connection held while the model answers
        with request_ledger(request) as led:
            return led.store_grounding(answer_id, result)

    @app.post("/v1/quarantine", responses=R.ok(R.Impact), **v1)
    def quarantine(body: QuarantineIn, led: Ledger = Depends(ledger, scope="function")) -> dict:
        return _impact(led.quarantine(body.uri, body.reason, body.dry_run))

    @app.post("/v1/release", responses=R.ok(R.Impact), **v1)
    def release(body: ReleaseIn, led: Ledger = Depends(ledger, scope="function")) -> dict:
        return _impact(led.release(body.uri, body.note, prefix=body.prefix, outcome=body.outcome, id=body.id))

    @app.post("/v1/cache/store", **v1)
    def cache_store(body: CacheStoreIn, request: Request) -> dict:
        plan = _answer_plan(request, body.inputs, body.principals, body.user)
        if plan is not None:
            plan.run()  # no connection held
        with request_ledger(request) as led:
            refused = _refused(plan, body.inputs, led)
            if not refused:
                rid = led.record_answer(body.question, body.answer, body.inputs, body.transform,
                                        _asker(request, body.asked_by), labels=None,
                                        extra_meta={"recheck": plan.recorded(body.inputs)} if plan is not None else None)
                led.put_embedding(rid, body.vector, f"{body.model}#answer-cache", index=False)
        if refused:
            plan.raise_if_overloaded()
            raise _unknown(refused)
        return {"id": rid}

    @app.post("/v1/cache/lookup", **v1)
    def cache_lookup(body: CacheLookupIn, request: Request) -> dict:
        """The closest cached answer the caller may read; with the live recheck at the source (Enterprise), only one
        whose sources still pass it: a cached answer whose source was revoked is a miss, and a fresh answer follows."""
        with request_ledger(request) as led:
            policy = _policy(body.policy, led, request)
            found = led.cached_answer(body.vector, f"{body.model}#answer-cache", policy, body.threshold,
                                      body.approved_only)
            if found is None:
                return {"hit": None}
            cached, approval = found
            plan = _plan(request, led, [(cached.record_id, cached.labels.origins)], policy)
            if plan is None:
                served = led.record_answer(body.question, cached.meta.get("answer", ""), [cached.record_id],
                                           "cache:hit@1", _asker(request, body.asked_by))
        if plan is not None:
            plan.run()  # no connection held
            with request_ledger(request) as led:
                missed = cached.record_id in plan.decide(led)
                if not missed:
                    # The served answer's row carries the recheck of the cached answer's sources (ADR-0031 point 5).
                    served = led.record_answer(body.question, cached.meta.get("answer", ""), [cached.record_id],
                                               "cache:hit@1", _asker(request, body.asked_by),
                                               extra_meta={"recheck": plan.recorded([cached.record_id])})
            if missed:
                plan.raise_if_overloaded()
                return {"hit": None}
        return {"hit": {"answer": cached.meta.get("answer", ""), "cached_answer_id": cached.record_id,
                        "served_answer_id": served, "question": cached.meta.get("question", ""),
                        "similarity": 1.0 - cached.distance, "approval": approval}}

    @app.post("/v1/answers/{answer_id}/approve", **v1)
    def approve_answer(answer_id: str, body: ApproveIn, request: Request, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Approve an answer; it lapses when any of its sources changes or expires."""
        approved_by = _asker(request, body.approved_by or "")
        if not approved_by:
            raise HTTPException(422, "give approved_by")
        return led.approve_answer(answer_id, approved_by, body.note)

    @app.post("/v1/answers/{answer_id}/revoke-approval", **v1)
    def revoke_approval(answer_id: str, body: RevokeApprovalIn, request: Request,
                        led: Ledger = Depends(ledger, scope="function")) -> dict:
        led.revoke_approval(answer_id, _asker(request, body.revoked_by or ""), body.reason)
        return {"revoked": True}

    @app.get("/v1/approvals", **v1)
    def approvals(lapsed: bool = False, limit: int = 500, after: str | None = None,
                  led: Ledger = Depends(ledger, scope="function")) -> dict:
        """Approved answers that hold, or (`lapsed=true`) those a source change or expiry ended, for re-review. Newest
        approval first; page with `after` = the previous page's `next_after`, until it is null."""
        limit = min(max(limit, 1), 5000)
        rows = led.approvals(lapsed, limit, after=after)
        return {"approvals": rows, "next_after": rows[-1]["answer_id"] if len(rows) == limit else None}

    @app.get("/v1/rederive", **v1)
    def pending_rederive(limit: int = 100, claim: bool = False, lease: float = 900, led: Ledger = Depends(ledger, scope="function")) -> dict:
        """`claim=true` claims the items for `lease` seconds, so parallel workers don't rebuild the same one."""
        items = led.pending_rederive(min(max(limit, 1), 1000), claim=claim, lease=min(max(lease, 1), 86400))
        return {"items": [{"record_id": it["record_id"], "kind": it["kind"], "transform": it["transform"],
                           **({"claim": it["claim"]} if claim else {}),
                           "payload": it["payload"], "reason": it["reason"],
                           "enqueued_at": it["enqueued_at"].isoformat(),
                           "inputs": [{"id": i["id"], "kind": i["kind"], "payload": i["payload"],
                                       "transform": i["transform"]} for i in it["inputs"]]} for it in items]}

    @app.post("/v1/rederive/{record_id}", **v1)
    def complete_rederive(record_id: str, body: RederiveIn, led: Ledger = Depends(ledger, scope="function")) -> dict:
        return {"id": led.complete_rederive(record_id, body.payload, error=body.error, claim=body.claim)}

    def memory(led: Ledger = Depends(ledger, scope="function")):
        if embedder is None or memory_model is None:
            raise HTTPException(501, "memory endpoints are not configured on this server: they need "
                                     "RECEIPTDB_EMBED_MODEL and RECEIPTDB_MEMORY_MODEL (see the server's log at start)")
        return _memory_on(led)

    def search_memory(led: Ledger = Depends(search_ledger, scope="function")):
        """`memory` on `search_ledger`: the memory search, which only reads (M6-34)."""
        return memory(led)

    def _memory_on(led):
        from .memory import ReceiptMemory
        return ReceiptMemory(led, memory_embedder or embedder, memory_model, separate_index=memory_embedder is not None)

    def _policy(p: PolicyIn | None, led: Ledger, request: Request | None = None) -> Policy:
        """The request's search policy, as given (a `user` resolved to principals). The ledger constrains it to
        the caller (Ledger.access, roadmap M2-16): a bound key's or signed-in user's own principals, bypass only
        for the admin scope, withdrawn content, replay and expired content only for the audit and admin scopes."""
        p = p or PolicyIn()
        fixed = getattr(getattr(request.state, "key", None), "principals", None) if request is not None else None
        principals = list(p.principals or []) + ([] if fixed is not None else _resolve_user(led, p.user))
        return Policy(p.min_trust, p.commercial_use, p.allow_pii, p.allow_ai_generated,
                      tuple(p.kinds) if p.kinds else None,
                      tuple(sorted(set(principals))) if principals else None, p.bypass_acl, p.as_of, p.include_expired,
                      p.destination, p.point_in_time, allow_unknown_provenance=p.allow_unknown_provenance)

    def _resolve_user(led: Ledger, user: str | None) -> list[str]:
        if not user:
            return []
        resolver = app.state.principal_resolver
        if resolver is None:
            raise HTTPException(400, "resolving a user to principals needs ReceiptDB Enterprise identity sync")
        return list(resolver(led, user))  # unknown or deactivated users resolve to nothing

    def _read_policy(request: Request, led: Ledger, principals: str | None, user: str | None) -> Policy | None:
        """Access for non-search reads (get, explain, list, descendants): the principals or user the request reads
        as, if it carries either parameter; None otherwise. The ledger constrains it to the caller (M2-16): with none,
        a caller who may bypass reads everything, a bound key or signed-in user reads as its own principals, and other
        keys read what's readable by everyone. A request that says whom it reads as reads as them even when they come
        to nobody (`principals=` empty: a user in no group; a `user` the directory doesn't know or has deactivated):
        what everyone may read, as a search with no principals, never the key's own read of everything (GB-27)."""
        if getattr(getattr(request.state, "key", None), "principals", None) is not None:
            return None  # fixed principals: the ledger reads as them, whatever the request says
        if principals is None and user is None:
            return None  # names no one: the caller's own read
        ps = [x.strip() for x in (principals or "").split(",") if x.strip()] + _resolve_user(led, user)
        return Policy(principals=tuple(sorted(set(ps))) or None)

    def _asker(request: Request, asked_by: str) -> str:
        """A signed-in user can't record answers under someone else's name."""
        key = getattr(request.state, "key", None)
        return getattr(key, "user", None) or asked_by

    @app.post("/v1/memory/add", **v1)
    def memory_add(body: MemoryAddIn, request: Request) -> dict:
        """Mem0's `{"results": [...]}`, each memory with `held: true` when an ingestion scanner held the conversation
        (written, not served until released) and `held` for the call. No pooled connection waits on the model:
        the facts are extracted with none held, the candidates read on one, the
        decisions and vectors worked out with none, and everything written on another, in one transaction."""
        if embedder is None or memory_model is None:
            raise HTTPException(501, "memory endpoints are not configured on this server: they need "
                                     "RECEIPTDB_EMBED_MODEL and RECEIPTDB_MEMORY_MODEL (see the server's log at start)")
        from .memory import check_owner
        check_owner(_access(request), body.user_id)  # before any model call; apply checks again
        labels = body.labels
        planner = _memory_on(None)
        text = planner.text_of(body.messages)
        planner.check_egress(labels, body.source)  # before the model sees any of it (GB-6)
        facts = memory_model.extract(text, body.user_id)
        with request_ledger(request) as led:
            existing = _memory_on(led).candidates_for(facts, body.user_id)
        plan = planner.plan(text, facts, existing, body.user_id, source=body.source, labels=labels, run_id=body.run_id,
                            expires_at=body.expires_at.isoformat() if body.expires_at else None)
        with request_ledger(request) as led:
            return _memory_on(led).apply(plan)

    @app.post("/v1/memory/search", **v1)
    def memory_search(body: MemorySearchIn, request: Request, mem=Depends(search_memory)) -> dict:
        return {"results": mem.search(body.query, body.user_id, body.limit, _policy(body.policy, mem.ledger, request),
                                      include_contested=body.include_contested)}

    # A memory user's ID is any text `memory/add` took (GB-13): `org/alice` too, which a client sends as `org%2Falice`
    # and the server decodes before it routes, so the user routes take the rest of the path, up to their fixed suffix,
    # as the ID. Their `path` stays the plain template the scopes, tiers, logs and metrics are keyed on
    # (`_any_user_id`); matching uses the pattern compiled from the converter.
    def _user_id(user_id: str) -> str:
        if not user_id:
            raise HTTPException(404, "Not Found")
        return user_id

    @app.get("/v1/memory/users/{user_id:path}", **v1)
    def memory_all(user_id: str, request: Request, mem=Depends(memory), principals: str | None = None,
                   user: str | None = None, include_contested: bool = False) -> dict:
        user_id = _user_id(user_id)
        policy = _read_policy(request, mem.ledger, principals, user) or Policy(bypass_acl=True)
        return {"results": mem.get_all(user_id, policy, include_contested=include_contested)}

    @app.post("/v1/memory/delete", **v1)
    def memory_delete(body: MemoryDeleteIn, request: Request, mem=Depends(memory)) -> dict:
        """Delete (retract) several memories in one transaction; each must be one the caller may act on."""
        return {"changed": mem.delete_many(body.ids, body.reason)}

    @app.post("/v1/memory/users/{user_id:path}/delete", **v1)
    def memory_delete_all(user_id: str, request: Request, mem=Depends(memory), reason: str = "deleted") -> dict:
        """Delete (retract) every active memory of a user, kept as history; `forget` erases the user instead."""
        return {"changed": mem.delete_all(_user_id(user_id), reason)}

    @app.get("/v1/memory/{memory_id}/history", **v1)
    def memory_history(memory_id: str, request: Request, mem=Depends(memory)) -> dict:
        return {"history": mem.history(memory_id)}

    @app.post("/v1/memory/{memory_id}", **v1)
    def memory_update(memory_id: str, body: MemoryUpdateIn, request: Request, mem=Depends(memory)) -> dict:
        return {"id": mem.update(memory_id, body.text, body.reason, labels=None,
                                 expires_at=body.expires_at.isoformat() if body.expires_at else None)}

    @app.post("/v1/memory/users/{user_id:path}/forget", **v1)
    def memory_forget(user_id: str, request: Request, mem=Depends(memory)) -> dict:
        # Forgetting erases everything about the user and destroys their key; who may is ReceiptMemory.forget's.
        return _certificates(mem.forget(_user_id(user_id)))

    _any_user_id(app)

    @app.post("/v1/ann-index", responses={**R.ok(R.AnnIndexOut), **R.ok(R.AnnIndexOut, 202)}, **v1)
    def ann_index(body: AnnIndexIn, request: Request, led: Ledger = Depends(ledger, scope="function")) -> JSONResponse:
        """Build the search index for the caller's ledger, in the background: 202 while it's being built, 200 once
        it's `ready` with no build running and nothing left to clear. To wait for a build, poll `/v1/status` until
        `ann_index` has `state` `ready` with `building` and `leftover` both false, which is when this route answers
        200 (`building` alone is false for a moment after a 202, until the build it started holds its lock, and for
        as long as `ann_index` says `queued`: the servers build one index at a time in the database, so a build waits
        its turn behind another ledger's; a build that failed ends with another `state`, `building` false and
        `last_failure` saying why). A rebuild, or the clearing of what an
        interrupted one left, running elsewhere (`receipt index build`, another replica) is 202 too, with `state`
        `ready` and `building` true: search uses the index meanwhile, and nothing more is started. The build runs
        concurrently with traffic."""
        state = led.ann_index_state(body.model)
        if state["model"] is None:
            raise HTTPException(409, "nothing has been embedded yet, so there's nothing to index")
        if state["dim"] is None:  # a model with no vectors: no index for a name nobody embedded with (M5-04 piece 4)
            raise HTTPException(409, f"no {state['model']} vectors to index yet")
        if body.dim is not None and body.dim != state["dim"]:
            raise HTTPException(409, f"{state['model']} vectors have dimension {state['dim']}, not {body.dim}")
        if state["building"]:  # a build holds the lock: another here would only find it so
            return JSONResponse(state, status_code=202)
        if state["state"] == "ready" and not state["leftover"]:  # (a leftover of an interrupted rebuild: the build clears it)
            request.app.state.index_settled(_request_schema(request))  # built elsewhere: no failure left to report
            return JSONResponse(state)
        request.app.state.build_ann_index(_request_schema(request), state["model"], body.dim)
        # As the status reads once the build holds its lock: building (the state too, with no ready index), and a
        # leftover no longer one (a build is seeing to it)
        return JSONResponse({**state, "state": "ready" if state["state"] == "ready" else "building", "building": True,
                             "leftover": False}, status_code=202)

    if embedder is not None and config.get("RECEIPTDB_MCP"):
        _mount_mcp(app, embedder, authenticate, schema, scanners, transactional, timeouts, scan_on_error, pii_on_error)
    if config.get("RECEIPTDB_API_DOCS") is False:  # unset: open in Community, closed beside Enterprise's explorer
        close_api_docs(app, auth)
    _load_extensions(app, ExtensionContext(app=app, ledger=ledger, auth=auth, dsn=dsn, schema=schema,
                                           direct_dsn=direct_dsn, transactional=transactional, timeouts=timeouts))
    # After the extensions: Enterprise's authenticator is installed by them. The one-line refusal `receipt serve` prints.
    if "*" in cors_origins and (api_key or app.state.key_authenticator is not None):
        raise config.ConfigError("RECEIPTDB_CORS_ORIGINS", "*", "origins", config.CORS_WILDCARD_REFUSAL)
    _mark_stability(app)  # after the extensions, so their routes carry a tier too
    return app


def close_api_docs(app: FastAPI, auth) -> None:
    """`/docs` and `/redoc` removed and `/openapi.json` behind `auth` (with `read` in Enterprise): RECEIPTDB_API_DOCS=off
    in either edition (decision 89 (3)), or Enterprise's explorer with the setting unset (decision 34, FB-13)."""
    own = {app.openapi_url, app.docs_url, app.redoc_url, app.swagger_ui_oauth2_redirect_url}
    app.router.routes[:] = [r for r in app.router.routes if getattr(r, "path", None) not in own]
    app.docs_url = app.redoc_url = None
    ROUTE_SCOPES[("GET", "/openapi.json")] = "read"

    @app.get("/openapi.json", dependencies=[Depends(auth)], include_in_schema=False)
    def openapi_document():
        return JSONResponse(app.openapi())


def _declared_model_only(operation: dict) -> None:
    """A response declared with `responses=R.ok(Model)` on a handler annotated `-> dict` (M6-23): FastAPI keeps the
    inferred `dict` as the route's response model, so the response is serialized by pydantic-core as before the
    declarations (FC-1: `response_model=None` sent it through `jsonable_encoder`, ten times slower), and merges that
    model's schema (`type`, `additionalProperties`, a generated `title`) into the declared `$ref`. The document keeps
    the declared model alone."""
    for response in operation.get("responses", {}).values():
        schema = response.get("content", {}).get("application/json", {}).get("schema")
        if isinstance(schema, dict) and "$ref" in schema and len(schema) > 1:
            ref = schema["$ref"]
            schema.clear()
            schema["$ref"] = ref


def _mark_stability(app: FastAPI) -> None:
    """Every operation in the OpenAPI document carries its tier as `x-stability` (ADR-0013, M6-01; the tiers are
    `receiptdb/stability.py`'s), and a deprecated one `deprecated: true` with `x-deprecated-since` and `x-removal`.
    FastAPI caches the document on first use, so the marks are added once."""
    from .stability import DEPRECATED_ROUTES, DEPRECATIONS, route_tier

    original = app.openapi

    def openapi() -> dict:
        if app.openapi_schema:
            return app.openapi_schema
        document = original()
        for path, operations in document.get("paths", {}).items():
            for method, operation in operations.items():
                if isinstance(operation, dict) and (tier := route_tier(method, path)):
                    operation["x-stability"] = tier
                if isinstance(operation, dict) and (name := DEPRECATED_ROUTES.get(f"{method.upper()} {path}")):
                    since, removal, _ = DEPRECATIONS[name]  # M6-02: the policy's marks, docs/stability.md
                    operation["deprecated"] = True
                    operation["x-deprecated-since"], operation["x-removal"] = since, removal
                if isinstance(operation, dict):
                    _declared_model_only(operation)
        return document

    app.openapi = openapi


def _mount_mcp(app: FastAPI, embedder, authenticate, schema: str, scanners, transactional: bool = False, timeouts=None,
               scan_on_error: str = "quarantine", pii_on_error: str = "quarantine") -> None:
    """The MCP server over streamable HTTP at /mcp, inside the API: stateless (any replica serves any
    request), authenticated per request exactly like /v1 (the API key, an Enterprise scoped key or an
    SSO token), each tool acting as that caller. A signed-in user searches as themselves; a key without
    a fixed identity acts as RECEIPTDB_MCP_PRINCIPALS, as the stdio server does."""
    try:
        from mcp.server.mcpserver.exceptions import ToolError
        from mcp.server.transport_security import TransportSecuritySettings
        from starlette.routing import Route

        from .mcp_server import Caller, build_server, principals_from_env
    except ImportError:
        log.warning("RECEIPTDB_EMBED_MODEL is set but the mcp package isn't installed: no /mcp endpoint")
        return
    from starlette.concurrency import run_in_threadpool

    env_principals = principals_from_env()
    env_user = config.get("RECEIPTDB_MCP_USER")
    destination = config.get("RECEIPTDB_MCP_DESTINATION") or None

    @contextmanager
    def caller(ctx):
        request = ctx.request_context.request
        key = getattr(request.state, "key", None)
        tenant_schema = key.schema if key is not None else schema
        fixed = getattr(key, "principals", None)
        principals = (tuple(fixed) or None) if fixed is not None else env_principals
        tenant = getattr(key, "tenant", None)
        if tenant is not None and not app.state.tenant_share.enter(tenant):
            raise ToolError("this tenant has too many requests in flight; retry shortly")
        try:
            with app.state.pool.connection() as conn, pooling.scoped(conn, tenant_schema, transactional, schema, timeouts):
                led = Ledger(conn, tenant_schema)
                led.scanners, led.scan_on_error, led.pii_on_error = scanners, scan_on_error, pii_on_error
                led.cascade_timeout = timeouts.cascade
                led.access = _access(request)  # the ledger applies the caller's access itself (M2-16)
                led.actor = app.state.actor(request, led)
                led.write_guard = getattr(request.state, "write_guard", None)
                led.setup_wait = WATERMARK_CHECK_WAIT  # as a request's ledger (FY-1)
                app.state.poke_on_status_change(led, tenant_schema)
                if app.state.ledger_setup is not None:
                    app.state.ledger_setup(led)
                yield Caller(led, principals, getattr(key, "user", None) or env_user, destination,
                             frozenset(key.scopes) if key is not None else None, getattr(key, "labels_floor", None))
        finally:
            if tenant is not None:
                app.state.tenant_share.leave(tenant)

    class Recheck:
        """The live recheck at the source for the tools (Enterprise, ADR-0031), as the HTTP routes run it."""

        @staticmethod
        def active(led):
            return app.state.recheck is not None and app.state.recheck.active(led)

        @staticmethod
        def plan(ctx, led, records, policy, need=None):
            rc = app.state.recheck
            if rc is None or not rc.active(led):
                return None
            principals = led.read_principals(policy)
            if principals is None:
                return None
            key = getattr(ctx.request_context.request.state, "key", None)
            return rc.plan(led, records() if callable(records) else records, principals, getattr(key, "tenant", None),
                           need)

    mcp = build_server(None, embedder, allow_admin=config.get("RECEIPTDB_MCP_ALLOW_ADMIN"), caller=caller,
                       recheck=Recheck())
    # The transport's DNS-rebinding guard (GB-5): on for a server with no authentication, whose boundary is the
    # loopback address, with the names `LoopbackBoundary` answers for; off behind authentication (and TLS in front),
    # where it would refuse every deployed host name. Decided at the first request: Enterprise installs its
    # authenticator after the app is built.
    guard = TransportSecuritySettings(enable_dns_rebinding_protection=False)
    decided = False

    def decide_guard() -> None:
        nonlocal decided
        hosts = app.state.allowed_hosts()
        if app.state.keyless() and hosts is not None and "*" not in hosts:
            names = [f"[{h}]" if ":" in h else h for h in hosts]
            guard.allowed_hosts = [*names, *(f"{n}:*" for n in names)]
            guard.allowed_origins = [*(f"{s}://{n}{p}" for s in ("http", "https") for n in names for p in ("", ":*")),
                                     *config.cors_origins(config.get("RECEIPTDB_CORS_ORIGINS"))]
            guard.enable_dns_rebinding_protection = True
        decided = True
    sub = mcp.streamable_http_app(streamable_http_path="/mcp", stateless_http=True, json_response=True,
                                  transport_security=guard)
    app.state.mcp_guard = guard
    (inner,) = [r.endpoint for r in sub.routes if getattr(r, "path", None) == "/mcp"]

    class Authenticated:
        """The MCP transport behind the API's authentication: the key context lands in the request state,
        where the tools' `caller` reads it."""

        async def __call__(self, scope, receive, send):
            if not decided:
                decide_guard()
            request = Request(scope, receive)
            try:
                key = await run_in_threadpool(authenticate, request, request.headers.get("authorization"))
            except HTTPException as e:
                if e.status_code in (401, 403):
                    await run_in_threadpool(app.state.record_denial, request, e.status_code, str(e.detail), "/mcp")
                # Labelled by the status, whatever `authenticate` raised (a 429 of the rate limit or the throttle
                # included), with its headers: `Retry-After` reaches an MCP client as it does any other (FJ-2).
                label = HTTPStatus(e.status_code).phrase.title().replace(" ", "").replace("-", "")
                response = JSONResponse({"error": label, "detail": e.detail}, status_code=e.status_code,
                                        headers=e.headers)
                await response(scope, receive, send)
                return
            scope.setdefault("state", {})["key"] = key
            await inner(scope, receive, send)

    app.router.routes.append(Route("/mcp", endpoint=Authenticated()))
    app.state.mcp = mcp
    log.info("MCP server mounted at /mcp (streamable HTTP)")


@dataclass
class ExtensionContext:
    """What an extension (e.g. ReceiptDB Enterprise) gets to plug into the server."""

    app: FastAPI
    ledger: Any  # FastAPI dependency yielding a request-scoped Ledger
    auth: Any  # FastAPI dependency enforcing the API key
    dsn: "config.Dsn"
    schema: str
    direct_dsn: "config.Dsn" = ""  # for work that needs a session of its own (receiptdb.pooling); `dsn` when unset
    transactional: bool = False  # RECEIPTDB_POOLER=transaction: scope pooled connections with pooling.scoped
    timeouts: Any = None  # pooling.Timeouts for pooled connections scoped in transaction mode


def _load_extensions(app: FastAPI, ctx: ExtensionContext) -> None:
    try:
        import receiptdb_ee
    except ImportError:
        return
    receiptdb_ee.install(ctx)
    if app.state.support_hooks is None and hasattr(receiptdb_ee, "support_hooks"):
        app.state.support_hooks = receiptdb_ee.support_hooks()  # unlicensed: only why, as the CLI's bundle says (FN-7)


def __getattr__(name: str):
    # `uvicorn receiptdb.server:app` builds the app lazily from the environment.
    if name == "app":
        return create_app()
    raise AttributeError(name)
