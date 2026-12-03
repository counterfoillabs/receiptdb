"""The OpenLineage export (roadmap M3-08): what the default schema's log records, as OpenLineage run events for a data
catalog (Marquez, DataHub, and any other that takes OpenLineage over HTTP), by the deployment.

    RECEIPTDB_OPENLINEAGE_URL=http://marquez:5000              # the catalog: a base URL gets /api/v1/lineage, or the
                                                               # endpoint itself (DataHub's /openapi/openlineage/api/v1/lineage)
    RECEIPTDB_OPENLINEAGE_API_KEY=...                          # optional: sent as a bearer token (DataHub's access token)
    RECEIPTDB_OPENLINEAGE_NAMESPACE=receiptdb://prod           # optional (default: receiptdb://<database host>:<port>)
    RECEIPTDB_OPENLINEAGE_OWNERS=team:data,user:jdoe           # optional: the jobs' and datasets' owners
    RECEIPTDB_OPENLINEAGE_FROM=start                           # optional: also the log before (default: from now)

The model. OpenLineage describes jobs and datasets, not records: ReceiptDB's ledger is the record-level lineage, and
the catalog shows where it sits among the rest of the data.

- **A dataset per record kind** in a schema: `<database>.<schema>.<kind>` (`receipt.public.source`, `.chunk`,
  `.embedding`, `.answer`, and any other kind written), in the namespace, with the facets `schema` (a record's
  fields), `dataSource` (the Postgres database: `postgres://host:port/database`), `datasetType` (`TABLE`, subtype the
  kind: `SOURCE`, `CHUNK`, `EMBEDDINGS`, `ANSWER`, `MEMORY`...), `documentation` and, with owners set, `ownership`.
- **A run per write or lifecycle event**, its ID derived from the event (a UUIDv7 with the event's time, the rest a
  hash of the namespace, the schema, the event's ID and the group's), so a re-sent batch writes the same runs:
  - `put_source`, and a `put_source_batch` (`put_sources`, a batch of an import, an ingest or a sync): job
    `<schema>.ingest`, writing `source`, one run for the batch;
  - `derive`, and each (kind, transform) of a `derive_batch`: job `<schema>.<kind>.<transform>` (`public.chunk.split:800`,
    `public.answer.rag:claude`), reading its inputs' kinds and writing its kind, with `columnLineage` and the explicit
    `lineage` facet. Runs are not nested (`parent`): DataHub refuses a parent whose producer isn't OpenLineage's own
    client, Airflow or Trino (HTTP 500: an outage the export would retry for good), and Marquez renames a nested job
    after its parent; the datasets already link source, chunk, embedding and answer in the graph;
  - the lifecycle (`erase`, `retract`, `supersede` (their `_ids` and `_parts` forms under the same job), `mark_stale`,
    `quarantine`, `release`, `restore`, `relabel`): job `<schema>.<op>`, writing the kinds it changed
    (`outputStatistics`: how many records), with the URI's keyed hash as a `subset` condition when the event names one;
  - `cutover` (the active embedding model changed: `lifecycleStateChange` ALTER), `rebuild_vectors` and
    `seal_vectors` (the vectors rewritten: OVERWRITE), each on `embedding`. A record-level change is not a dataset's
    lifecycle change: an erasure removes rows, it doesn't drop or truncate the dataset.
  Every run has `processing_engine` (DataHub refuses a run without it: its orchestrator), `jobType`, `documentation`,
  `datasetVersion` (the event's ID: the dataset as of that event), and two facets of ReceiptDB's own (their schema:
  `site/counterfoil/openlineage/receiptdb/1-0-0/ReceiptdbFacets.json`): `receiptdb_records` (the event, the operation, how many
  records and the first 100 IDs: the link back to the ledger's lineage) and, on an erasure, `receiptdb_erasure` (the
  certificate's ID, the counts, the scope's kind and the DSR request). The labels of the records a run wrote are its
  `tags` (trust, licence, PII, AI-generated, restricted readers or egress): the run's, since a dataset holds records
  of every label and a dataset's tags would change with each run.
- Each run is a START and a COMPLETE event at the event's time (the specification requires both; the log records
  when a write committed, not how long it took).
- Names hold what callers chose (a transform, a kind) with a parenthesis or a comma percent-encoded, as DataHub's URNs
  need (`_safe`); the exact strings are in `receiptdb_records`.

What leaves: kinds, transforms, counts, record IDs, label values and keyed hashes. Never content, a URI, a reason or a
subject: nothing a later erasure would have to reach in the catalog. Events of other operations (holds, approvals,
access denials, archives...) are passed without a request.

The sink is a webhook round (ADR-0028 point 7), like the SIEM sinks: the same lock, cursor (`lineage:openlineage`),
backoff, bisection and dead letters, so delivery is at least once, in feed order, and asynchronous: a write never
waits for the catalog.
"""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from urllib.parse import urlsplit

from psycopg import sql

from . import _version, config, migrate
from .hashing import Hasher
from .labels import TRUST_LEVELS
from .ledger import Ledger
from .webhooks import HTTP_TIMEOUT, Target, Webhook, public_url, start_cursor

try:
    from . import metrics as _metrics
except ImportError:  # prometheus_client not installed
    _metrics = None

log = logging.getLogger("receiptdb.openlineage")
SINK = "openlineage"
CURSOR_KEY = "lineage:openlineage"
ENDPOINT = "/api/v1/lineage"  # OpenLineage's HTTP transport default (Marquez's)
SPEC = "https://openlineage.io/spec/2-0-2/OpenLineage.json"
FACETS = "https://openlineage.io/spec/facets"
PRODUCER = f"https://counterfoillabs.com/receiptdb/{_version.__version__}"
OWN_FACETS = "https://counterfoillabs.com/openlineage/receiptdb/1-0-0/ReceiptdbFacets.json"
LISTED = 100  # record IDs a run's `receiptdb_records` lists

INGEST_OPS = ("put_source", "put_source_batch")
DERIVE_OPS = (*INGEST_OPS, "derive", "derive_batch")
CASCADE_OPS = ("retract", "retract_ids", "retract_parts", "supersede", "supersede_ids", "supersede_parts", "mark_stale",
               "quarantine", "release", "restore", "relabel", "erase")
DATASET_OPS = {"cutover": "ALTER", "rebuild_vectors": "OVERWRITE", "seal_vectors": "OVERWRITE"}
OPS = DERIVE_OPS + CASCADE_OPS + tuple(DATASET_OPS)

_TRUST = {v: k for k, v in TRUST_LEVELS.items()}
_SUBTYPES = {"embedding": "EMBEDDINGS"}
_KIND_DOCS = {
    "source": "Documents as ingested: the roots of ReceiptDB's lineage, each with its labels (trust, licence, readers, "
              "data subjects, validity)",
    "part": "Parts of a source document (pages, sheets, attachments) as ingested",
    "chunk": "Passages cut from sources: what search retrieves",
    "embedding": "Embedding vectors of passages, by model: the vector index search reads",
    "summary": "Summaries derived from other records",
    "answer": "Answers given, each with the records it was built from (its receipt)",
    "memory": "An agent's memories, derived from what it was told or read",
}
_OP_DOCS = {
    "ingest": "Sources written to the ledger (put_source, put_sources)",
    "erase": "An erasure: the records and everything derived from them removed, with a certificate",
    "retract": "A retraction: the records and everything derived from them withdrawn from search",
    "supersede": "A supersession: earlier versions and what was derived from them withdrawn, the new version kept",
    "mark_stale": "Records marked stale (e.g. the embeddings of a replaced model)",
    "quarantine": "Records held from search for review (a scanner's finding, or by hand)",
    "release": "Quarantined records released after review",
    "restore": "A withdrawn record made active again",
    "relabel": "A source's labels changed, and with them the labels of everything derived from it",
    "cutover": "The active embedding model changed",
    "rebuild_vectors": "The vector index rebuilt",
    "seal_vectors": "The vectors sealed (encrypted) in place",
}
# A record's fields, as each kind's dataset describes them (`schema`); the vector only on embeddings.
_FIELDS = [("id", "TEXT", "the record's ID: a hash of its kind, content, inputs and transform"),
           ("kind", "TEXT", None), ("payload", "TEXT", "the content"),
           ("uri", "TEXT", "a source's URI (its keyed hash when it is about data subjects)"),
           ("transform", "TEXT", "what made it from its inputs"), ("trust", "TEXT", "untrusted, low, medium or verified"),
           ("license", "TEXT", None), ("pii", "BOOLEAN", None), ("ai_generated", "BOOLEAN", None),
           ("unknown_provenance", "BOOLEAN", "nothing vouches for where it came from"),
           ("readers", "JSON", "who may read it (access clauses)"), ("egress", "JSON", "where it may be sent"),
           ("subjects", "ARRAY<TEXT>", "the data subjects it is about, as keyed hashes"),
           ("valid_from", "TIMESTAMP", None), ("valid_to", "TIMESTAMP", None), ("status", "TEXT", None),
           ("meta", "JSON", None), ("created_at", "TIMESTAMP", None)]
_LABELS = ("trust", "license", "pii", "ai_generated", "unknown_provenance", "readers", "egress", "subjects", "valid_from",
           "valid_to")


_URN_RESERVED = str.maketrans({"(": "%28", ")": "%29", ",": "%2C"})


def _safe(part: str) -> str:
    """A caller-chosen string (a transform, a kind, a schema or database name) as a job or dataset name carries it: a
    parenthesis or a comma percent-encoded, since DataHub's URN tuple (`urn:li:dataJob:(flow,name)`) has no escaping
    and a name holding one can't be parsed back (review AL-1). The exact string is in `receiptdb_records`."""
    return part.translate(_URN_RESERVED)


def dataset_name(place: Place, schema: str, kind: str) -> str:
    return f"{_safe(place.database)}.{_safe(schema)}.{_safe(kind)}"


def job_name(schema: str, job: str) -> str:
    return f"{_safe(schema)}.{_safe(job)}"


def _facet(path: str, **body) -> dict:
    """A facet of the OpenLineage specification, with its `_producer` and `_schemaURL`."""
    return {"_producer": PRODUCER, "_schemaURL": f"{FACETS}/{path}", **body}


def _own(name: str, **body) -> dict:
    return {"_producer": PRODUCER, "_schemaURL": f"{OWN_FACETS}#/$defs/{name}", **body}


def run_id(namespace: str, schema: str, key: str, at) -> str:
    """A run's ID: a UUIDv7 whose time is `at` (milliseconds) and whose other bits are a hash of where it comes from
    (`key`), so the same event always gives the same run (a re-sent batch is idempotent) and the IDs sort by time."""
    ms = int(_parse_time(at).timestamp() * 1000)
    h = hashlib.sha256(f"{namespace}\x00{schema}\x00{key}".encode()).digest()
    b = bytearray(ms.to_bytes(6, "big") + h[:10])
    b[6] = 0x70 | (b[6] & 0x0F)  # version 7
    b[8] = 0x80 | (b[8] & 0x3F)  # the RFC 9562 variant
    return str(uuid.UUID(bytes=bytes(b)))


def _parse_time(at) -> datetime:
    t = at if isinstance(at, datetime) else datetime.fromisoformat(str(at))
    return t if t.tzinfo is not None else t.replace(tzinfo=timezone.utc)


def _time(at) -> str:
    return _parse_time(at).isoformat()


# ------------------------------------------------------------------------------------------ the runs

@dataclass
class Place:
    """Where the datasets are: the namespace, and the Postgres database they live in (`dataSource`)."""
    namespace: str
    database: str
    datasource: str
    owners: tuple[str, ...] = ()

    @classmethod
    def of(cls, conn, namespace: str | None, owners=()) -> "Place":
        info = conn.info
        host = info.host if info.host and not info.host.startswith("/") else "localhost"
        return cls(namespace or f"receiptdb://{host}:{info.port}", info.dbname,
                   f"postgres://{host}:{info.port}/{info.dbname}", tuple(owners or ()))


@dataclass
class Run:
    """One run, before it is written as OpenLineage: what an event (or a group of a batch) did."""
    job: str                                  # the job's name after the schema: "ingest", "chunk.split:800", "erase"
    op: str
    event_id: int
    at: str
    group: str = ""                           # what tells apart the runs of one event (a batch's kind and transform)
    kind: str | None = None                   # a derivation's output kind
    transform: str | None = None
    inputs: list[str] = field(default_factory=list)          # the input kinds
    outputs: dict[str, int] = field(default_factory=dict)    # kind -> records written or changed
    records: list[str] = field(default_factory=list)         # the records written or changed (as far as known)
    count: int = 0
    tags: list[tuple[str, str]] = field(default_factory=list)
    lifecycle: str | None = None              # a dataset-wide change (DATASET_OPS)
    subset: str | None = None                 # the keyed hash of the URI the event names
    erasure: dict | None = None

    def key(self) -> tuple[str, str]:
        """What the run's ID derives from: its event and group, and the event's time."""
        return f"{self.event_id}\x00{self.group}", self.at


def concerns(event: dict) -> bool:
    """Whether the round makes requests for an event: a write, a lifecycle change or a dataset-wide one. The others
    pass without a request (`Target.filter`), so they are never a refusal's evidence."""
    return event["op"] in OPS


def runs(led: Ledger, events: list[dict]) -> list[Run]:
    """The runs `events` make, in feed order."""
    out: list[Run] = []
    for e in events:
        if not concerns(e):
            continue
        d = e.get("detail") or {}
        op, eid, at = e["op"], e["id"], e["at"]
        if op == "put_source":
            out.append(Run("ingest", op, eid, at, kind="source", outputs={"source": 1},
                           records=[e["record_id"]] if e.get("record_id") else [], count=1))
        elif op == "put_source_batch":
            ids = [r for r in d.get("records") or [] if isinstance(r, str)]
            if ids:
                out.append(Run("ingest", op, eid, at, kind="source", outputs={"source": len(ids)}, records=ids,
                               count=len(ids)))
        elif op == "derive":
            if e.get("record_id") and d.get("kind"):
                out.append(Run(f"{d['kind']}.{d.get('transform') or 'derive'}", op, eid, at, kind=d["kind"],
                               transform=d.get("transform"), outputs={d["kind"]: 1}, records=[e["record_id"]], count=1))
        elif op == "derive_batch":
            out += _batch_runs(led, e)
        elif op in DATASET_OPS:
            out.append(Run(op, op, eid, at, outputs={"embedding": 0}, lifecycle=DATASET_OPS[op]))
        else:
            out.append(_lifecycle_run(led, e))
    _read_inputs(led, [r for r in out if r.op in ("derive", "derive_batch")])
    _read_tags(led, [r for r in out if r.op in DERIVE_OPS])
    return out


def _batch_runs(led: Ledger, e: dict) -> list[Run]:
    """A `derive_batch`'s runs: one per (kind, transform) among the records it wrote."""
    ids = [r for r in (e.get("detail") or {}).get("records") or [] if isinstance(r, str)]
    if not ids:
        return []
    groups: dict[tuple[str, str], list[str]] = {}
    for r in led.conn.execute("SELECT id, kind, transform FROM records WHERE id = ANY(%s) ORDER BY id", (ids,)):
        groups.setdefault((r["kind"], r["transform"] or "derive"), []).append(r["id"])
    return [Run(f"{kind}.{transform}", "derive_batch", e["id"], e["at"], group=f"{kind}\x00{transform}", kind=kind,
                transform=transform, outputs={kind: len(rids)}, records=rids, count=len(rids))
            for (kind, transform), rids in sorted(groups.items())]


def _lifecycle_run(led: Ledger, e: dict) -> Run:
    d = e.get("detail") or {}
    op = e["op"]
    by_kind = d.get("by_kind") if isinstance(d.get("by_kind"), dict) else None
    if by_kind is None and e.get("record_id"):  # one record: a scanner's quarantine, a restore
        kind = d.get("kind") or (led.conn.execute("SELECT kind FROM records WHERE id = %s", (e["record_id"],)).fetchone()
                                 or {}).get("kind")
        by_kind = {kind: 1} if kind else {}
    by_kind = {str(k): int(v) for k, v in (by_kind or {}).items() if isinstance(v, int)}
    # The records changed: what the event counts by kind (a relabel's `count` is the derived records alone, its
    # `by_kind` has the sources too: review AL-2), else its count.
    count = sum(by_kind.values()) if by_kind else d.get("count") if isinstance(d.get("count"), int) else 0
    # One job per operation: `retract_ids` and `retract_parts` are retractions, `supersede_ids` and `supersede_parts`
    # supersessions (the exact operation is in `receiptdb_records`; review AL-3).
    job = op.removesuffix("_ids").removesuffix("_parts")
    run = Run(job, op, e["id"], e["at"], outputs=by_kind, count=count,
              records=[e["record_id"]] if e.get("record_id") else [])
    # The URI as its keyed hash, never in plaintext: `uri_h` (written beside a plaintext URI since 0.6), or the URI
    # itself when the log holds only its hash (a URI about data subjects, an erasure's, one redacted since).
    uri = d.get("uri_h") if isinstance(d.get("uri_h"), str) else d.get("uri")
    if isinstance(uri, str) and Hasher.is_hashed(uri):
        run.subset = uri
    if op == "erase":
        run.erasure = {k: v for k, v in {
            "certificateId": d.get("certificate"), "recordCount": count, "heldCount": d.get("held", 0),
            "answerCount": len(d.get("answers") or []),
            "scope": "subject" if "subject_hash" in d else "uri" if "uri" in d else None,
            "dsrRequest": d.get("dsr_request")}.items() if v is not None}
    return run


def _read_inputs(led: Ledger, derived: list[Run]) -> None:
    """Each derivation's input kinds, from the edges of the records it wrote."""
    ids = sorted({rid for r in derived for rid in r.records})
    if not ids:
        return
    kinds: dict[str, set[str]] = {}
    for x in led.conn.execute("""SELECT e.child, p.kind FROM edges e JOIN records p ON p.id = e.parent
                                 WHERE e.child = ANY(%s)""", (ids,)):
        kinds.setdefault(x["child"], set()).add(x["kind"])
    for r in derived:
        r.inputs = sorted(set().union(*(kinds.get(rid, set()) for rid in r.records)))


def _read_tags(led: Ledger, written: list[Run]) -> None:
    """The labels of the records each run wrote, as its tags."""
    for r in written:
        if not r.records:
            continue
        x = led.conn.execute(
            """SELECT array_agg(DISTINCT trust) AS trust, array_agg(DISTINCT license) AS license, bool_or(pii) AS pii,
                      bool_or(ai_generated) AS ai, bool_or(unknown_provenance) AS unknown, bool_or(acl <> '[]'::jsonb) AS readers,
                      bool_or(egress <> '[]'::jsonb) AS egress, bool_or(cardinality(subjects) > 0) AS subjects
               FROM records WHERE id = ANY(%s)""", (r.records,)).fetchone()
        if x["trust"] is None:
            continue
        tags = [("trust", _TRUST.get(t, str(t))) for t in sorted(x["trust"])]
        tags += [("license", v) for v in sorted(x["license"])]
        tags += [(k, "true") for k, on in (("pii", x["pii"]), ("ai_generated", x["ai"]), ("unknown_provenance", x["unknown"]),
                                       ("data_subjects", x["subjects"]))
                 if on]
        tags += [(k, "restricted") for k, on in (("readers", x["readers"]), ("egress", x["egress"])) if on]
        r.tags = tags


# ------------------------------------------------------------------------------------------ OpenLineage

def _dataset(place: Place, schema: str, kind: str) -> dict:
    """A kind's dataset with the facets every mention of it carries."""
    facets = {
        "schema": _facet("1-2-0/SchemaDatasetFacet.json#/$defs/SchemaDatasetFacet", fields=[
            {"name": n, "type": t, **({"description": desc} if desc else {})} for n, t, desc in _FIELDS]
            + ([{"name": "embedding", "type": "VECTOR", "description": "the vector"},
                {"name": "embedding_model", "type": "TEXT", "description": "the model that computed it"}]
               if kind == "embedding" else [])),
        "dataSource": _facet("1-0-1/DatasourceDatasetFacet.json#/$defs/DatasourceDatasetFacet", name="receiptdb",
                             uri=place.datasource),
        "datasetType": _facet("1-0-1/DatasetTypeDatasetFacet.json#/$defs/DatasetTypeDatasetFacet", datasetType="TABLE",
                              subType=_SUBTYPES.get(kind, kind.upper())),
        "documentation": _facet("1-1-0/DocumentationDatasetFacet.json#/$defs/DocumentationDatasetFacet",
                                description=_KIND_DOCS.get(kind, f"Records of kind {kind!r}") + ". Record-level lineage: "
                                "ReceiptDB's `receipt explain` and /v1/records/{id}/lineage.", contentType="text/markdown"),
    }
    if place.owners:
        facets["ownership"] = _facet("1-0-1/OwnershipDatasetFacet.json#/$defs/OwnershipDatasetFacet",
                                     owners=[{"name": o} for o in place.owners])
    return {"namespace": place.namespace, "name": dataset_name(place, schema, kind), "facets": facets}


def _column_lineage(place: Place, schema: str, run: Run) -> dict:
    """A derivation's columns: its content made from its inputs' (the vector from the passage's text), its labels
    combined from theirs (the label algebra: the strictest wins)."""
    def inputs(name, subtype):
        return [{"namespace": place.namespace, "name": dataset_name(place, schema, k), "field": name,
                 "transformations": [{"type": "DIRECT", "subtype": subtype}]} for k in run.inputs]
    content = "embedding" if run.kind == "embedding" else "payload"
    fields = {content: {"inputFields": inputs("payload", "TRANSFORMATION")}}
    fields |= {label: {"inputFields": inputs(label, "AGGREGATION")} for label in _LABELS}
    return _facet("1-2-0/ColumnLineageDatasetFacet.json#/$defs/ColumnLineageDatasetFacet", fields=fields)


def lineage_events(place: Place, schema: str, run: Run) -> list[dict]:
    """A run's START and COMPLETE events."""
    rid = run_id(place.namespace, schema, *run.key())
    job_type = ("INGEST" if run.op in INGEST_OPS else "ANSWER" if run.kind == "answer"
                else "DERIVE" if run.op in DERIVE_OPS else run.op.upper())
    job_facets = {
        "jobType": _facet("2-0-4/JobTypeJobFacet.json#/$defs/JobTypeJobFacet", processingType="BATCH",
                          integration="RECEIPTDB", jobType=job_type),
        "documentation": _facet("1-1-0/DocumentationJobFacet.json#/$defs/DocumentationJobFacet", description=(
            _OP_DOCS.get(run.job) or _OP_DOCS.get(run.op) or (_OP_DOCS["retract"] if run.op.startswith("retract")
                                                              else _OP_DOCS["supersede"] if run.op.startswith("supersede")
                                                              else f"{run.kind} records derived by {run.transform}"))),
    }
    if place.owners:
        job_facets["ownership"] = _facet("1-0-1/OwnershipJobFacet.json#/$defs/OwnershipJobFacet",
                                         owners=[{"name": o} for o in place.owners])
    job = {"namespace": place.namespace, "name": job_name(schema, run.job), "facets": job_facets}
    run_facets = {
        "processing_engine": _facet("1-1-1/ProcessingEngineRunFacet.json#/$defs/ProcessingEngineRunFacet",
                                    name="ReceiptDB", version=_version.__version__,
                                    openlineageAdapterVersion=_version.__version__),
        "receiptdb_records": _own("ReceiptdbRecordsRunFacet", schemaName=schema, eventId=run.event_id,
                                  operation=run.op, recordCount=run.count, recordIds=run.records[:LISTED]),
    }
    if run.transform:
        run_facets["receiptdb_records"]["transform"] = run.transform
    if run.tags:
        run_facets["tags"] = _facet("1-0-0/TagsRunFacet.json#/$defs/TagsRunFacet",
                                    tags=[{"key": k, "value": v, "source": "RECEIPTDB"} for k, v in run.tags])
    if run.erasure is not None:
        run_facets["receiptdb_erasure"] = _own("ReceiptdbErasureRunFacet", **run.erasure)
    inputs = [_dataset(place, schema, k) for k in run.inputs]
    outputs = []
    for kind, n in sorted(run.outputs.items()):
        ds = _dataset(place, schema, kind)
        ds["facets"]["version"] = _facet("1-0-1/DatasetVersionDatasetFacet.json#/$defs/DatasetVersionDatasetFacet",
                                         datasetVersion=str(run.event_id))
        if run.inputs and kind == run.kind:
            ds["facets"]["columnLineage"] = _column_lineage(place, schema, run)
            ds["facets"]["lineage"] = _facet("1-0-0/LineageFacet.json#/$defs/LineageDatasetFacet", inputs=[
                {"namespace": place.namespace, "name": dataset_name(place, schema, k), "type": "DATASET"}
                for k in run.inputs])
        if run.lifecycle:
            ds["facets"]["lifecycleStateChange"] = _facet(
                "1-0-1/LifecycleStateChangeDatasetFacet.json#/$defs/LifecycleStateChangeDatasetFacet",
                lifecycleStateChange=run.lifecycle)
        out_facets = {}
        if not run.lifecycle:
            out_facets["outputStatistics"] = _facet(
                "1-0-2/OutputStatisticsOutputDatasetFacet.json#/$defs/OutputStatisticsOutputDatasetFacet", rowCount=n)
        if run.subset:
            out_facets["subset"] = _facet("1-0-0/BaseSubsetDatasetFacet.json#/$defs/OutputSubsetOutputDatasetFacet",
                                          outputCondition={"type": "compare", "comparison": "EQUAL",
                                                           "left": {"type": "field", "field": "uri"},
                                                           "right": {"type": "literal", "value": run.subset}})
        if out_facets:
            ds["outputFacets"] = out_facets
        outputs.append(ds)
    at = _time(run.at)
    complete = {"eventType": "COMPLETE", "eventTime": at, "producer": PRODUCER, "schemaURL": f"{SPEC}#/$defs/RunEvent",
                "run": {"runId": rid, "facets": run_facets}, "job": job, "inputs": inputs, "outputs": outputs}
    start = {**complete, "eventType": "START",
             "run": {"runId": rid, "facets": {"processing_engine": run_facets["processing_engine"]}},
             "outputs": [{k: v for k, v in o.items() if k != "outputFacets"} for o in outputs]}
    return [start, complete]


# ------------------------------------------------------------------------------------------ the sink

def _first_line(text: str) -> str:
    return (text.strip().splitlines() or [""])[0][:200]


def endpoint(url: str) -> str:
    """The URL events are POSTed to: a base URL (no path) gets OpenLineage's default endpoint, `/api/v1/lineage`."""
    u = urlsplit(url)
    return url.rstrip("/") + ENDPOINT if u.path in ("", "/") else url


@dataclass
class Sink:
    """The catalog. `post(events)` sends OpenLineage events one at a time, as OpenLineage's HTTP transport does (Marquez
    and DataHub take one per request), and returns (status, the answer's first line) of the first refused, as a
    webhook sender does; it raises when no answer came."""
    url: str
    api_key: str | None = field(default=None, repr=False)
    namespace: str | None = None
    owners: tuple[str, ...] = ()
    http: object = field(default=None, repr=False)
    name: str = SINK

    @property
    def cursor_key(self) -> str:
        return CURSOR_KEY

    def _client(self):
        if self.http is None:
            import httpx  # the server extra's, imported when a sink is made
            self.http = httpx.Client(timeout=HTTP_TIMEOUT, follow_redirects=False)
        return self.http

    def observe(self, tenant: str, outcome: str, n: int = 1) -> None:
        if _metrics is not None:
            _metrics.observe_openlineage(outcome, n)

    def headers(self) -> dict:
        h = {"content-type": "application/json"}
        if self.api_key:
            h["authorization"] = f"Bearer {self.api_key}"
        return h

    def post(self, events: list[dict]) -> tuple[int, str]:
        from .outbound import call  # the answer's first 64 KiB at most, within a deadline (GB-16)
        for ev in events:
            r = call(self._client(), "POST", endpoint(self.url), truncate=True, content=json.dumps(ev),
                     headers=self.headers())
            if not 200 <= r.status_code < 300:
                return r.status_code, _first_line(r.text or "")
        return 200, ""


def config_errors(v: dict) -> list[str]:
    """What `receipt config check` says about these settings (`v`: the parsed environment)."""
    errors = []
    url = v.get("RECEIPTDB_OPENLINEAGE_URL")
    if url:
        u = urlsplit(url)
        if u.scheme not in ("http", "https") or not u.hostname:
            errors.append(f"RECEIPTDB_OPENLINEAGE_URL: http:// or https:// and a host, not {public_url(url)!r}")
    ns = v.get("RECEIPTDB_OPENLINEAGE_NAMESPACE")
    if ns is not None and not ns.strip():
        errors.append("RECEIPTDB_OPENLINEAGE_NAMESPACE: empty")
    return errors


def sink_from_env() -> Sink | None:
    """The sink the environment configures, or None; ValueError for settings that don't work (the server doesn't
    start)."""
    names = ("RECEIPTDB_OPENLINEAGE_URL", "RECEIPTDB_OPENLINEAGE_NAMESPACE")
    v = {n: config.get(n) for n in names}
    errors = config_errors(v)
    if errors:
        raise ValueError("; ".join(errors))
    if not v["RECEIPTDB_OPENLINEAGE_URL"]:
        return None
    return Sink(v["RECEIPTDB_OPENLINEAGE_URL"], api_key=config.get("RECEIPTDB_OPENLINEAGE_API_KEY"),
                namespace=v["RECEIPTDB_OPENLINEAGE_NAMESPACE"], owners=tuple(config.get("RECEIPTDB_OPENLINEAGE_OWNERS") or ()))


def send(sink: Sink, led: Ledger, events: list[dict], place: Place) -> tuple[int, str]:
    """A batch of the feed to the catalog: each run's START and COMPLETE, in feed order."""
    out: list[dict] = []
    for run in runs(led, events):
        out += lineage_events(place, led.schema(), run)
    if not out:
        return 200, ""
    return sink.post(out)


# ------------------------------------------------------------------------------------------ the round

class Source:
    """The webhook scheduler's source of the OpenLineage round, in the default schema. Its cursor is written at its
    first round: at `started`'s feed position (the server's start, before it served: what was logged before the first
    round is still sent, G-38), the feed's end without it, or its start with RECEIPTDB_OPENLINEAGE_FROM=start; once
    written it is kept."""

    def __init__(self, sink: Sink, schema: str, from_start: bool = False, batch: int = 100,
                 started: tuple[str, int] | None = None):
        self.sink, self.schema, self.from_start, self.batch, self.started = sink, schema, from_start, batch, started
        self.place: Place | None = None

    @classmethod
    def from_env(cls, sink: Sink, schema: str, started: tuple[str, int] | None = None) -> "Source":
        return cls(sink, schema, config.get("RECEIPTDB_OPENLINEAGE_FROM") == "start", started=started)

    def target(self) -> Target:
        return Target(self.sink.url, (), OPS, filter=concerns)

    def __call__(self, connect) -> list[Webhook]:
        if self.place is None:
            conn = connect()
            if not self._prepare(conn):
                return []
            self.place = Place.of(conn, self.sink.namespace, self.sink.owners)
        return [self.hook()]

    def hook(self) -> Webhook:
        hook = Webhook(self.schema, self.target(), cursor_key=CURSOR_KEY, sender=lambda *a: None, batch=self.batch,
                       kind="OpenLineage sink", observe=self.sink.observe,
                       dead_letters_hint="receipt webhook dead-letters --sink openlineage")
        hook.send = lambda target, events, msg_id: send(self.sink, hook.ledger, events, self.place)
        return hook

    def _prepare(self, conn) -> bool:
        conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(self.schema)))
        found = migrate.recorded(conn, "core")
        if found is None or found[0] < migrate.latest_version():
            return False
        start_cursor(Ledger(conn, self.schema), from_start=self.from_start, cursor_key=CURSOR_KEY,
                     after=self.started[1] if self.started else None)
        return True


def status(led: Ledger, sink: Sink) -> dict:
    """The sink's state, as `/v1/status` shows it to the deployment (webhooks.status)."""
    from .webhooks import status as round_status
    return round_status(led, Source(sink, led.schema()).target(), CURSOR_KEY)
