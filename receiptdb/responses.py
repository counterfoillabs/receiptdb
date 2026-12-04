"""The stable routes' response shapes (roadmap M6-23, ADR-0013): what each stable operation answers, as the OpenAPI
document and `docs/openapi-stable.json` declare it, so the frozen document holds responses as well as requests.

Each model requires the keys every response carries and allows extra ones: adding a key is not a breaking change
(`docs/versioning.md`), removing or renaming one is. A route's own resources are typed (a record, a search hit, an
impact, a hold, an event, a verdict); free-form parts (a record's `meta`, an event's `detail`, the status page's
diagnostic sections, counts by kind) are plain objects. Written from the responses the test suite produces (captured
across the API tests, 2026-10-26), then kept by hand.

They are declared, not applied: a route keeps returning its dict and serializes as before, so nothing is validated per
request. The test suite checks every stable response it produces against its model (`tests/conftest.py`'s contract
check, `tests/test_responses.py`), so a handler that drops or renames a key fails a test and an edit here changes the
frozen document.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class Out(BaseModel):
    """A response shape: the listed keys as declared, extra keys allowed (additive)."""
    model_config = ConfigDict(extra="allow")  # no populate_by_name: an aliased key (`from`) is read by its alias only (FC-2)


def ok(model: type[BaseModel], status: int = 200) -> dict:
    """A route's `responses=` entry: its success response's model, documented, not applied."""
    return {status: {"model": model, "description": "Successful Response"}}


# --- the shared resources

class Labels(Out):
    """A record's labels, inherited from its inputs, as a record and a search hit carry them: every key."""
    trust: str
    license: str
    pii: bool
    origins: list[str] = Field(..., description="The sources it derives from")
    readers: list[list[str]] = Field(..., description="Who may read it: every group of one list, any list")
    ai_generated: bool
    unknown_provenance: bool
    egress: list[list[str]] = Field(..., description="Where its content may be sent: every clause of one list, any destination in it")
    valid_from: str | None
    valid_to: str | None


class AnswerLabels(Out):
    """An audited answer's labels, as its audit trail recorded them: the keys every answer carries, the rest when set."""
    trust: str
    license: str
    pii: bool
    origins: list[str] = Field(..., description="The sources it derives from")
    readers: list[list[str]] = Field(..., description="Who may read it: every group of one list, any list")
    ai_generated: bool | None = None
    unknown_provenance: bool | None = None
    egress: list[list[str]] | None = Field(None, description="Where its content may be sent: every clause of one list, any destination in it")
    valid_from: str | None = None
    valid_to: str | None = None


class RecordRef(Out):
    id: str
    kind: str


class Record(Out):
    id: str
    kind: str
    status: str
    created_at: str
    uri: str | None
    payload: str
    transform: str
    labels: Labels
    meta: dict[str, Any]
    status_changed_at: str | None
    status_reason: str | None
    embedding_model: str | None
    unavailable: str | None = Field(None, description="Why the record's sealed content can't be shown now (`payload` is "
                                                      "then empty); absent when it can")


class Impact(Out):
    """What a lifecycle operation reached (retract, supersede, quarantine, release, relabel), or would with a dry run."""
    op: str
    committed: bool
    count: int
    by_kind: dict[str, int] = Field(..., description="Records reached, by kind")
    records: list[RecordRef]
    records_truncated: bool
    seconds: float | None = Field(..., description="How long the operation took, measured by the server around its "
                                                   "transaction (a dry run's too); null when nothing was measured")


class Hold(Out):
    id: str
    matter: str
    reason: str
    placed_at: str
    placed_by: str | None
    records: int
    subject: str | None
    uri: str | None
    released_at: str | None
    release_reason: str | None


# --- each stable route's response

class HealthOut(Out):
    ok: bool
    version: str


class ReadyOut(Out):
    ok: bool
    schema_version: int
    ann_index: dict[str, Any] = Field(..., description="The default schema's search index: state, needed and building (a build or a rebuild under way); when ready, its parameters, the search breadth in effect, `outgrown` (the corpus has outgrown the graph: `receipt index build --rebuild`) and `build` (how its build went: `memory_mb` given and `needed_mb`, `cap`, `in_memory` and `spilled_after` from pgvector's notice, `serial_retry` on one core after a short /dev/shm, `seconds`; null where nobody saw the build end)")


class WhoamiOut(Out):
    scopes: list[str]
    tenant: str | None
    user: str | None
    key_id: str | None
    bound: bool
    deployment: bool
    features: list[str]


class StatusOut(Out):
    version: str
    schema_version: int
    database: dict[str, Any]
    ann_index: dict[str, Any] = Field(..., description="The caller's search index, as `/ready` reports the default schema's, and with a model its exact `vectors`, `retired` and `to_retire`, as of `counted_at`; while `counts` is `pending`, `vectors` is the planner's estimate of the whole vectors table (every model's; null when unknown), `retired` and `to_retire` are absent, and `approximate` is true; and this server process's background build: `queued` while it waits for the database's build turn, `last_failure` (`failures` in a row, `at`, `retry_at`: when an automatic build is tried again, `sqlstate`, and the `error` text for the deployment's callers only) until an index is there; `builder_failure` (to the deployment's callers) while the process's builder can't connect")
    active_embedding_model: str | None
    queues: dict[str, Any]
    records: dict[str, Any] = Field(..., description="Records by status and kind, exact as of `counted_at`; empty while `counts` is `pending`")
    counts: str = Field("exact", description="How `records` and the index's counts were taken: `exact` (counted by this call: records and vectors are at most 16 MB, or RECEIPTDB_STATUS_COUNTS_INTERVAL is 0), `cached` (a background count's, at most RECEIPTDB_STATUS_COUNTS_INTERVAL old when this call started the next) or `pending` (a large ledger's first count is under way: `records_estimate` and the index's `vectors` are the planner's estimates)")
    counted_at: str | None = Field(None, description="When the counts were taken (the database's clock); null while `counts` is `pending`")
    counts_age_s: float | None = Field(None, description="The counts' age in seconds when this call answered; null while `counts` is `pending`")
    records_estimate: int | None = Field(None, description="With `counts` `pending` only: every record, as the planner estimates them (null when it can't yet)")
    counts_error: dict[str, Any] | None = Field(None, description="The last background count failed (`at`, by the server process's clock in UTC; to the deployment's callers, `error` too): the counts are older, or still pending; the next poll a minute later queues it again")
    license: dict[str, Any] | None = None
    webhooks: dict[str, Any] | None = None
    siem: dict[str, Any] | None = None
    openlineage: dict[str, Any] | None = None
    onetrust: dict[str, Any] | None = None
    answer_spans: dict[str, Any] | None = None
    tenants_not_ready: list[str] | None = None
    process: dict[str, Any] | None = Field(None, description="The worker that answered: its pid, its CPUs, and whether `receipt serve` pinned it (and why not)")
    cascades: dict[str, Any] | None = Field(None, description="The large cascades' database-wide slots (beta): `slots` (this process's `RECEIPTDB_CASCADE_SLOTS`), `held`, `highest_held`, and `mismatch` when a slot at or over the setting is held (another process is configured with more)")


class PutSourceOut(Out):
    id: str
    status: str
    status_reason: str | None
    verdicts: list[Verdict] | None = Field(None, description="Why, when a scanner held it")
    unanalysed: bool | None = Field(None, description="True when no scanner could read it")


class SourceResult(Out):
    """One item of a batch: its record, or why it was refused."""
    id: str | None = None
    status: str | None = None
    status_reason: str | None = None
    error: str | None = None
    detail: str | None = None
    verdicts: list[Verdict] | None = Field(None, description="Why, when a scanner held it")
    unanalysed: bool | None = Field(None, description="True when no scanner could read it")


class PutSourcesOut(Out):
    results: list[SourceResult]


class DeriveOut(Out):
    id: str
    held: list[dict[str, Any]] | None = Field(None, description="The documents a scanner holds among those written for")


class DeriveManyOut(Out):
    ids: list[str]
    held: list[dict[str, Any]] | None = None


class RecordsPage(Out):
    records: list[Record]
    next_after: str | None


class Descendant(Record):
    depth: int


class DescendantsPage(Out):
    records: list[Descendant]
    next_after: str | None


class RecordOut(Record):
    replaced_by: list[str] = Field(..., description="What took its place, if it was superseded")


class ExplainOut(Out):
    id: str
    tree: str


class LineageOut(Out):
    root: str
    nodes: dict[str, Any]
    parents: dict[str, Any]
    principal_names: dict[str, Any]
    truncated: bool


class HistoryEntry(Out):
    at: str
    from_: str = Field(..., alias="from")
    to: str
    reason: str


class HistoryOut(Out):
    history: list[HistoryEntry]


class Verdict(Out):
    scanner: str
    outcome: str
    reason: str | None = Field(description="Why it flagged or raised; null when it found nothing (a `passed`)")
    score: float | None
    categories: list[str]
    detail: dict[str, Any]
    scanned_at: str


class VerdictsOut(Out):
    id: str
    verdicts: list[Verdict]


class PutEmbeddingsOut(Out):
    ids: list[str]


class Hit(Out):
    id: str
    kind: str
    payload: str
    labels: Labels
    meta: dict[str, Any]
    distance: float


class SearchOut(Out):
    hits: list[Hit]


# Event IDs are 64-bit: they jump far past the old history (to the clock in µs) after a crash, failover, restore or PostgreSQL restart (M5-10, 0036),
# so a client must not read them into a 32-bit integer.
_EVENT_ID = {"format": "int64"}


class Event(Out):
    id: int = Field(..., json_schema_extra=_EVENT_ID, description="The event's ID: a 64-bit integer, never reused, with gaps")
    at: str
    op: str
    record_id: str | None
    detail: dict[str, Any]


class EventsOut(Out):
    events: list[Event]
    next_after: int = Field(..., json_schema_extra=_EVENT_ID, description="The `after` of the next page: the last "
                            "event's ID, or the request's `after` when none came")


class AuditAnswer(Out):
    """One answer's audit record. An erased answer is listed too, as a tombstone: its ID, times, status (`erased`) and
    lineage IDs, its content (`question`, `answer`, `asked_by`) null; its erasure certificate is its record."""
    answer_id: str
    question: str | None = Field(..., description="Null when the answer is erased")
    answer: str | None = Field(..., description="Null when the answer is erased")
    asked_by: str | None = Field(..., description="Null when the answer is erased")
    answered_at: str
    produced_by: str
    status: str
    status_changed_at: str | None
    status_reason: str | None
    labels: AnswerLabels
    sources: list[dict[str, Any]]
    inputs: list[dict[str, Any]]
    transforms: list[str]
    grounding: dict[str, Any] | None
    approval: dict[str, Any] | None
    destination: Any | None
    egress_violation: Any | None
    recheck: dict[str, Any] | None
    unavailable: str | None = Field(None, description="Why the answer's sealed content can't be shown now (`question` "
                                                      "and `answer` are then null); absent when it can")


class AuditAnswersOut(Out):
    answers: list[AuditAnswer]
    next_after: str | None


class RecordAnswerOut(Out):
    id: str
    grounding: dict[str, Any] | None = None
    egress_violation: list[str] | None = None


class PendingRequest(Out):
    request_id: str
    subject_hash: str
    deferred_at: str
    due: int
    records: int
    completed_at: str | None
    holds: list[dict[str, Any]]
    retention: list[dict[str, Any]]
    erasures: list[dict[str, Any]]
    platform: str | None
    notified_at: str | None
    reported_at: str | None


class DsrPendingOut(Out):
    requests: list[PendingRequest]


class HoldsOut(Out):
    holds: list[Hold]


class ReleaseHoldOut(Hold):
    completed_erasures: list[dict[str, Any]]


class AnnIndexOut(Out):
    state: str
    model: str | None
    needed: bool
    threshold: int
    dim: int | None = None
    building: bool = Field(False, description="A build holds the model's build lock: with `state` `ready`, a rebuild "
                           "(or the clearing of what an interrupted one left) is under way")
    leftover: bool = Field(False, description="An interrupted rebuild left an index beside the model's and no build "
                           "holds the lock yet: the build this route starts finishes or clears it")
