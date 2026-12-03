"""The OpenLineage export (roadmap M3-08): the default schema's log as OpenLineage runs, a dataset per record kind, an
erasure's run naming its certificate; delivery as a webhook round. Every event is validated against the OpenLineage
specification's schemas (tests/openlineage, 1.53.0) and ReceiptDB's own facets against theirs; delivery against a
stand-in (every run), a live Marquez (`make up`: RECEIPTDB_TEST_MARQUEZ_URL), and a live DataHub when
RECEIPTDB_TEST_DATAHUB_URL names one (docs/ops/integrations.md says how it was run)."""

import json
import os
import threading
import time
import uuid
from argparse import Namespace
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import quote

import httpx
import psycopg
import pytest

from receiptdb import Ledger, config, openlineage, webhooks
from receiptdb.openlineage import Place
from tests.helpers import deliver, drain, settle

SCHEMA = "receipt_test_openlineage"
L = {"trust": "verified", "license": "internal"}
SPEC = Path(__file__).parent / "openlineage"
OWN = Path(__file__).parent.parent / "site" / "counterfoil" / "openlineage" / "receiptdb" / "1-0-0" / "ReceiptdbFacets.json"
MARQUEZ = os.environ.get("RECEIPTDB_TEST_MARQUEZ_URL")
DATAHUB = os.environ.get("RECEIPTDB_TEST_DATAHUB_URL")          # GMS, e.g. http://localhost:8080
DATAHUB_TOKEN = os.environ.get("RECEIPTDB_TEST_DATAHUB_TOKEN")
PLACE = Place("receiptdb://test", "receipt", "postgres://localhost:5432/receipt")


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def life(led) -> dict:
    """A ledger's life in the log: an ingest, its chunks and embeddings (one by one and in a batch), an answer, a
    relabel, a retraction, a quarantine and its release, and an erasure."""
    src = led.put_source("The refund window is 30 days.", "doc://refunds", {**L, "pii": True})
    chunk = led.derive("chunk", "The refund window", [src], "split@1")
    batch = led.derive_many([
        {"kind": "chunk", "payload": "is 30 days.", "inputs": [src], "transform": "split@1"},
        {"kind": "embedding", "payload": "The refund window", "inputs": [chunk], "transform": "embed@1",
         "embedding": [0.1, 0.2, 0.3], "embedding_model": "toy"}])
    answer = led.record_answer("How long is the refund window?", "30 days.", [chunk], "agent@1",
                               asked_by="ann.lee@example.com")
    led.relabel("doc://refunds", {"readers": ["group:legal"]}, "legal only")
    old = led.put_source("The old policy", "doc://old", L)
    led.derive("chunk", "The old policy", [old], "split@1")
    led.retract("doc://old", "withdrawn by the author")
    led.put_source("A suspicious page", "doc://odd", L)
    led.quarantine("doc://odd", "looks injected")
    led.release("doc://odd", "reviewed: fine")
    cert = led.erase(uri="doc://refunds", reason="Ann's request 42")
    settle(led)
    return {"source": src, "chunk": chunk, "batch": batch, "answer": answer, "old": old, "certificate": cert}


def lineage(led, place=PLACE) -> list[dict]:
    """Every OpenLineage event the log so far makes."""
    return [ev for run in openlineage.runs(led, led.events(ops=None, limit=1000))
            for ev in openlineage.lineage_events(place, led.schema(), run)]


def completes(events) -> dict[str, list[dict]]:
    """The COMPLETE events by job name."""
    out: dict[str, list[dict]] = {}
    for ev in events:
        if ev["eventType"] == "COMPLETE":
            out.setdefault(ev["job"]["name"], []).append(ev)
    return out


# ------------------------------------------------------------------------------------------ the specification

def validator():
    """Every event against OpenLineage's RunEvent, and every facet against the schema its `_schemaURL` names: the
    specification's (vendored) or ReceiptDB's own."""
    jsonschema = pytest.importorskip("jsonschema")
    referencing = pytest.importorskip("referencing")
    from referencing.jsonschema import DRAFT202012
    if not OWN.exists():  # published from site/counterfoil/, which the preview and Community exports leave out
        pytest.skip("site/counterfoil/openlineage is not in this tree")
    docs = [json.loads(p.read_text()) for p in SPEC.glob("*.json")] + [json.loads(OWN.read_text())]
    registry = referencing.Registry().with_resources(
        (d["$id"], referencing.Resource.from_contents(d, default_specification=DRAFT202012)) for d in docs)
    check = jsonschema.Draft202012Validator.FORMAT_CHECKER

    def validate(ev):
        jsonschema.Draft202012Validator({"$ref": ev["schemaURL"]}, registry=registry, format_checker=check).validate(ev)
        facets = [*ev["run"]["facets"].values(), *ev["job"]["facets"].values()]
        for ds in ev["inputs"] + ev["outputs"]:
            facets += [*ds.get("facets", {}).values(), *ds.get("outputFacets", {}).values()]
        for f in facets:
            jsonschema.Draft202012Validator({"$ref": f["_schemaURL"]}, registry=registry,
                                            format_checker=check).validate(f)
        return len(facets)
    return validate


def test_every_event_validates_against_the_specification(led):
    life(led)
    validate = validator()
    events = lineage(led)
    assert events and sum(validate(ev) for ev in events) > 10 * len(events)
    # A START and a COMPLETE per run, at the event's time, the START first.
    by_run: dict[str, list[str]] = {}
    for ev in events:
        by_run.setdefault(ev["run"]["runId"], []).append(ev["eventType"])
    assert set(map(tuple, by_run.values())) == {("START", "COMPLETE")}


def test_the_jobs_and_datasets_of_a_ledgers_life(led):
    ids = life(led)
    jobs = completes(lineage(led))
    s = led.schema()
    assert set(jobs) == {f"{s}.ingest", f"{s}.chunk.split@1", f"{s}.embedding.embed@1", f"{s}.answer.agent@1",
                         f"{s}.relabel", f"{s}.retract", f"{s}.quarantine", f"{s}.release", f"{s}.erase"}
    assert len(jobs[f"{s}.ingest"]) == 3 and len(jobs[f"{s}.chunk.split@1"]) == 3   # one by one, the batch's, the old's

    def names(datasets):
        return sorted(d["name"] for d in datasets)
    chunks = jobs[f"{s}.chunk.split@1"][0]
    assert (names(chunks["inputs"]), names(chunks["outputs"])) == ([f"receipt.{s}.source"], [f"receipt.{s}.chunk"])
    (emb,) = jobs[f"{s}.embedding.embed@1"]
    assert (names(emb["inputs"]), names(emb["outputs"])) == ([f"receipt.{s}.chunk"], [f"receipt.{s}.embedding"])
    out = emb["outputs"][0]
    assert out["facets"]["datasetType"]["subType"] == "EMBEDDINGS" and out["outputFacets"]["outputStatistics"]["rowCount"] == 1
    assert {f["name"] for f in out["facets"]["schema"]["fields"]} >= {"id", "payload", "embedding", "trust", "readers",
                                                                       "unknown_provenance"}
    assert out["facets"]["columnLineage"]["fields"]["embedding"]["inputFields"] == [
        {"namespace": "receiptdb://test", "name": f"receipt.{s}.chunk", "field": "payload",
         "transformations": [{"type": "DIRECT", "subtype": "TRANSFORMATION"}]}]
    assert out["facets"]["lineage"]["inputs"] == [{"namespace": "receiptdb://test", "name": f"receipt.{s}.chunk",
                                                   "type": "DATASET"}]
    assert out["facets"]["dataSource"]["uri"] == "postgres://localhost:5432/receipt"
    (ans,) = jobs[f"{s}.answer.agent@1"]
    assert names(ans["inputs"]) == [f"receipt.{s}.chunk"] and ans["job"]["facets"]["jobType"]["jobType"] == "ANSWER"
    assert ans["run"]["facets"]["receiptdb_records"]["recordIds"] == [ids["answer"]]
    # The batch's records are two runs, one per kind and transform; its chunk written with the rest.
    batch_chunk = [e for e in jobs[f"{s}.chunk.split@1"] if e["run"]["facets"]["receiptdb_records"]["operation"] == "derive_batch"]
    assert [e["run"]["facets"]["receiptdb_records"]["recordIds"] for e in batch_chunk] == [[ids["batch"][0]]]
    # The lifecycle: what each changed, by kind.
    (retract,) = jobs[f"{s}.retract"]
    assert {o["name"]: o["outputFacets"]["outputStatistics"]["rowCount"] for o in retract["outputs"]} == {
        f"receipt.{s}.source": 1, f"receipt.{s}.chunk": 1}
    assert retract["inputs"] == [] and retract["job"]["facets"]["jobType"]["jobType"] == "RETRACT"
    (relabel,) = jobs[f"{s}.relabel"]
    assert {o["name"] for o in relabel["outputs"]} == {f"receipt.{s}.{k}" for k in ("source", "chunk", "embedding", "answer")}


def test_a_batch_is_a_run_per_kind_and_transform_and_no_run_is_nested(led):
    """A batch across sources is one run per kind and transform. No `parent`: DataHub refuses a parent from a producer
    other than OpenLineage's client, Airflow or Trino, and Marquez renames a nested job."""
    a = led.put_source("Alpha", "doc://a", L)
    b = led.put_source("Beta", "doc://b", L)
    both = led.derive_many([{"kind": "chunk", "payload": p, "inputs": i, "transform": "split@2"}
                            for p, i in (("Alpha 1", [a]), ("Beta 1", [b]), ("Alpha and Beta", [a, b]))])
    settle(led)
    events = lineage(led)
    (split,) = completes(events)[f"{led.schema()}.chunk.split@2"]
    assert sorted(split["run"]["facets"]["receiptdb_records"]["recordIds"]) == sorted(both)
    assert split["outputs"][0]["outputFacets"]["outputStatistics"]["rowCount"] == 3
    assert not any("parent" in e["run"]["facets"] for e in events)


def test_a_batch_of_sources_is_one_ingest_run(led):
    """M4-08: a `put_sources` batch (an import's, an ingest's, a sync's) is one run of `<schema>.ingest`, not one a
    source: a million-point import sent a million runs to the catalog."""
    ids = led.put_sources([{"uri": f"doc://{i}", "text": f"Text {i}", "labels": L} for i in range(5)])
    settle(led)
    events = lineage(led)
    (ingest,) = completes(events)[f"{led.schema()}.ingest"]
    assert ingest["run"]["facets"]["receiptdb_records"]["recordIds"] == ids
    assert ingest["run"]["facets"]["receiptdb_records"]["operation"] == "put_source_batch"
    assert ingest["job"]["facets"]["jobType"]["jobType"] == "INGEST"
    assert ingest["outputs"][0]["outputFacets"]["outputStatistics"]["rowCount"] == 5


def test_a_large_batch_lists_a_bounded_number_of_records_and_counts_them_all(led):
    """AY-15: a batch of 100,000 records is one run, and its event lists the first LISTED record IDs (with the count),
    as the SIEM's lists its first 1,000: an event of megabytes a catalog may refuse would be refused for good."""
    n = openlineage.LISTED + 5
    sources = led.put_sources([{"uri": f"doc://{i}", "text": f"Text {i}", "labels": L} for i in range(n)])
    chunks = led.derive_many([{"kind": "chunk", "payload": f"Text {i}", "inputs": [s], "transform": "split@1"}
                              for i, s in enumerate(sources)])
    settle(led)
    runs = completes(lineage(led))
    for job, ids in ((f"{led.schema()}.ingest", sources), (f"{led.schema()}.chunk.split@1", sorted(chunks))):
        (run,) = runs[job]
        records = run["run"]["facets"]["receiptdb_records"]
        assert records["recordIds"] == ids[:openlineage.LISTED] and records["recordCount"] == n  # a batch's run: by ID


def test_an_erasure_names_its_certificate_and_nothing_personal_leaves(led):
    ids = life(led)
    cert = ids["certificate"]
    assert uuid.UUID(cert.id).version == 4
    assert cert.to_dict()["id"] == cert.to_dict(for_subject=True)["id"] == cert.id
    from receiptdb.verify import _digest_ok
    assert _digest_ok(cert.to_dict()) and _digest_ok(cert.to_dict(for_subject=True))
    (event,) = led.events(ops=("erase",))
    assert event["detail"]["certificate"] == cert.id
    assert event["detail"]["by_kind"] == dict(cert.by_kind)
    events = lineage(led)
    (erase,) = completes(events)[f"{led.schema()}.erase"]
    assert erase["run"]["facets"]["receiptdb_erasure"] == {
        "_producer": openlineage.PRODUCER, "_schemaURL": f"{openlineage.OWN_FACETS}#/$defs/ReceiptdbErasureRunFacet",
        "certificateId": cert.id, "recordCount": len(cert.records), "heldCount": 0, "answerCount": 1, "scope": "uri"}
    assert {o["name"]: o["outputFacets"]["outputStatistics"]["rowCount"] for o in erase["outputs"]} == {
        f"receipt.{led.schema()}.{k}": n for k, n in cert.by_kind.items()}
    (subset,) = {json.dumps(o["outputFacets"]["subset"]["outputCondition"]) for o in erase["outputs"]}
    assert json.loads(subset)["right"]["value"] == event["detail"]["uri"] != "doc://refunds"   # the URI's keyed hash
    # No content, URI, reason or asker in any event: a later erasure has nothing to reach in the catalog.
    text = json.dumps(events)
    for secret in ("refund window", "30 days", "doc://refunds", "doc://old", "Ann's request", "withdrawn by",
                   "looks injected", "ann.lee", "The old policy", "group:legal"):
        assert secret not in text, secret
    # The labels of the records a run wrote are its tags, as the round reads them: here after the relabel and the
    # erasure (a tombstone's access is closed), as a round running behind the writes would.
    ingest = completes(events)[f"{led.schema()}.ingest"][0]
    assert {(t["key"], t["value"]) for t in ingest["run"]["facets"]["tags"]["tags"]} == {
        ("trust", "verified"), ("license", "internal"), ("pii", "true"), ("readers", "restricted"),
        ("unknown_provenance", "true")}
    old = completes(events)[f"{led.schema()}.ingest"][1]
    assert {(t["key"], t["value"]) for t in old["run"]["facets"]["tags"]["tags"]} == {
        ("trust", "verified"), ("license", "internal"), ("unknown_provenance", "true")}


def test_the_dataset_wide_changes(led):
    led.conn.execute("INSERT INTO events (op, detail) VALUES ('cutover', '{\"old\": \"a\", \"new\": \"b\"}'), "
                     "('rebuild_vectors', '{}'), ('seal_vectors', '{}'), ('hold', '{}'), ('approve', '{}')")
    settle(led)
    jobs = completes(lineage(led))
    assert set(jobs) == {f"{led.schema()}.cutover", f"{led.schema()}.rebuild_vectors", f"{led.schema()}.seal_vectors"}  # holds etc.: none
    changes = {name: e["outputs"][0]["facets"]["lifecycleStateChange"]["lifecycleStateChange"] for name, (e,) in jobs.items()}
    assert changes == {f"{led.schema()}.cutover": "ALTER", f"{led.schema()}.rebuild_vectors": "OVERWRITE",
                       f"{led.schema()}.seal_vectors": "OVERWRITE"}
    assert all("outputFacets" not in e["outputs"][0] for (e,) in jobs.values())


def test_run_ids_are_time_ordered_and_the_same_for_the_same_event(led):
    life(led)
    first, again = lineage(led), lineage(led)
    assert [e["run"]["runId"] for e in first] == [e["run"]["runId"] for e in again]
    ids = [uuid.UUID(e["run"]["runId"]) for e in first if e["eventType"] == "START"]
    assert {u.version for u in ids} == {7} and len(set(ids)) == len(ids)
    for e in first:
        ms = int.from_bytes(uuid.UUID(e["run"]["runId"]).bytes[:6], "big")
        assert ms == int(datetime.fromisoformat(e["eventTime"]).timestamp() * 1000)
    # Another deployment's namespace: other runs.
    other = lineage(led, Place("receiptdb://other", "receipt", "postgres://x:5432/receipt"))
    assert not {e["run"]["runId"] for e in other} & {e["run"]["runId"] for e in first}


def test_names_hold_what_callers_chose_in_a_form_the_catalogs_urns_can_parse(led):
    """A transform or a kind is the caller's string. DataHub's URN tuple (`urn:li:dataJob:(flow,name)`) has no escaping,
    so a parenthesis or a comma in a name is percent-encoded in the job and dataset names; the exact strings stay in
    `receiptdb_records` (review AL-1)."""
    src = led.put_source("A page", "doc://p", L)
    rid = led.derive("chunk", "A", [src], "split(800, 100)")
    (odd,) = led.derive_many([{"kind": "ch,unk", "payload": "B", "inputs": [src], "transform": "x"}])
    settle(led)
    events = lineage(led)
    s = led.schema()
    (split,) = completes(events)[f"{s}.chunk.split%28800%2C 100%29"]
    records = split["run"]["facets"]["receiptdb_records"]
    assert (records["transform"], records["recordIds"]) == ("split(800, 100)", [rid])
    (batch,) = completes(events)[f"{s}.ch%2Cunk.x"]
    assert batch["outputs"][0]["name"] == f"receipt.{s}.ch%2Cunk"
    assert batch["outputs"][0]["facets"]["columnLineage"]["fields"]["payload"]["inputFields"][0]["name"] == f"receipt.{s}.source"
    for ev in events:
        for name in [ev["job"]["name"], *(d["name"] for d in ev["inputs"] + ev["outputs"])]:
            assert not set(name) & set("(),"), name
    assert openlineage.dataset_name(PLACE, "pub,lic", "chunk") == "receipt.pub%2Clic.chunk"


def test_one_job_per_operation_and_the_count_is_the_records_changed(led):
    """`retract_ids` and `retract_parts` are retractions, `supersede_*` supersessions: one job each, the exact operation
    in `receiptdb_records` (review AL-3); and a run's record count is what it changed by kind, which for a relabel
    includes the sources (the event's `count` has the derived records alone: review AL-2)."""
    src = led.put_source("A page", "doc://p", L)
    chunk = led.derive("chunk", "A", [src], "split@1")
    led.relabel("doc://p", {"trust": "low"}, "downgraded")
    led.retract_ids([chunk], "one chunk")
    led.conn.execute("""INSERT INTO events (op, detail) VALUES ('supersede_parts', '{"by_kind": {"part": 2, "chunk": 3}, "count": 5}'),
                                                                ('retract_parts', '{"count": 4}')""")
    settle(led)
    jobs = completes(lineage(led))
    s = led.schema()
    assert {j for j in jobs if j.endswith(("retract", "supersede"))} == {f"{s}.retract", f"{s}.supersede"}
    ops = sorted(e["run"]["facets"]["receiptdb_records"]["operation"] for e in jobs[f"{s}.retract"])
    assert ops == ["retract_ids", "retract_parts"]
    (relabel,) = jobs[f"{s}.relabel"]
    rows = {o["name"]: o["outputFacets"]["outputStatistics"]["rowCount"] for o in relabel["outputs"]}
    assert rows == {f"receipt.{s}.source": 1, f"receipt.{s}.chunk": 1}
    assert relabel["run"]["facets"]["receiptdb_records"]["recordCount"] == sum(rows.values()) == 2
    (sup,) = jobs[f"{s}.supersede"]
    assert sup["run"]["facets"]["receiptdb_records"]["recordCount"] == 5 and len(sup["outputs"]) == 2
    (parts,) = [e for e in jobs[f"{s}.retract"] if e["run"]["facets"]["receiptdb_records"]["operation"] == "retract_parts"]
    assert parts["run"]["facets"]["receiptdb_records"]["recordCount"] == 4 and parts["outputs"] == []


# ------------------------------------------------------------------------------------------ delivery

class StandIn:
    """An HTTP server that records every POST's path, headers and JSON body, and answers `status` (a function of the
    request, or a number)."""

    def __init__(self, status=201):
        self.requests: list[dict] = []
        self.status = status
        stand_in = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers.get("content-length") or 0)))
                req = {"path": self.path, "headers": {k.lower(): v for k, v in self.headers.items()}, "body": body}
                stand_in.requests.append(req)
                code = stand_in.status(req) if callable(stand_in.status) else stand_in.status
                self.send_response(code)
                self.send_header("content-length", "0")
                self.end_headers()

            def log_message(self, *a):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def jobs(self) -> list[str]:
        return [r["body"]["job"]["name"] for r in self.requests if r["body"]["eventType"] == "COMPLETE"]

    def close(self):
        self.server.shutdown()


@pytest.fixture
def stand_in():
    s = StandIn()
    yield s
    s.close()


def hook(led, sink, from_start=True):
    webhooks.start_cursor(led, from_start=from_start, cursor_key=openlineage.CURSOR_KEY)
    source = openlineage.Source(sink, led.schema())
    source.place = Place.of(led.conn, sink.namespace, sink.owners)
    h = source.hook()
    h.retry_pause = 0
    return h


def test_the_cursor_is_where_the_feed_was_at_the_start(led):
    """G-38: the first round comes after the server starts serving; what was logged in between is still sent."""
    sink = openlineage.Sink("http://marquez.test", namespace="receiptdb://prod")
    led.put_source("Before the start", "doc://before", L)
    settle(led)
    before = led.events(ops=None)[-1]["id"]
    started = webhooks.feed_start(led)
    led.put_source("After the start", "doc://after", L)
    assert openlineage.Source(sink, led.schema(), started=started)._prepare(led.conn)
    cursor = led.conn.execute("SELECT value FROM settings WHERE key = %s", (openlineage.CURSOR_KEY,)).fetchone()
    assert cursor["value"] == str(before)


def test_the_round_sends_each_run_and_a_resent_batch_is_the_same(led, stand_in):
    sink = openlineage.Sink(stand_in.url, api_key="t0k", namespace="receiptdb://prod", owners=("team:data",))
    h = hook(led, sink)
    src = led.put_source("A page", "doc://p", L)
    led.conn.execute("INSERT INTO events (op, detail) VALUES ('hold', '{}')")       # no run: passed without a request
    led.derive("chunk", "A page", [src], "split@1")
    assert drain(h, led) >= 2
    assert {r["path"] for r in stand_in.requests} == {"/api/v1/lineage"}
    assert stand_in.requests[0]["headers"]["authorization"] == "Bearer t0k"
    assert [r["body"]["eventType"] for r in stand_in.requests] == ["START", "COMPLETE", "START", "COMPLETE"]
    assert stand_in.jobs() == [f"{led.schema()}.ingest", f"{led.schema()}.chunk.split@1"]
    first = stand_in.requests[1]["body"]
    assert first["job"]["namespace"] == "receiptdb://prod" and first["job"]["facets"]["ownership"]["owners"] == [
        {"name": "team:data"}]
    assert first["outputs"][0]["facets"]["dataSource"]["uri"].startswith("postgres://")
    # The same events again (a cursor moved back, as after a failure): the same runs, which a catalog upserts.
    sent = [r["body"] for r in stand_in.requests]
    webhooks.start_cursor(led, from_start=True, cursor_key=openlineage.CURSOR_KEY, replace=True)
    stand_in.requests.clear()
    drain(h, led)
    assert [r["body"] for r in stand_in.requests] == sent


def test_an_endpoint_path_is_kept_and_a_base_url_gets_openlineages(stand_in):
    assert openlineage.endpoint("http://marquez:5000") == "http://marquez:5000/api/v1/lineage"
    assert openlineage.endpoint("http://marquez:5000/") == "http://marquez:5000/api/v1/lineage"
    gms = "http://datahub-gms:8080/openapi/openlineage/api/v1/lineage"
    assert openlineage.endpoint(gms) == gms
    sink = openlineage.Sink(stand_in.url + "/openapi/openlineage/api/v1/lineage")
    assert sink.post([{"a": 1}]) == (200, "")
    assert stand_in.requests[0]["path"] == "/openapi/openlineage/api/v1/lineage"
    assert "authorization" not in stand_in.requests[0]["headers"]


def test_a_catalog_that_is_down_is_retried_and_one_that_refuses_a_run_dead_letters_it(led):
    down = StandIn(503)
    try:
        sink = openlineage.Sink(down.url)
        h = hook(led, sink)
        led.put_source("A page", "doc://p", L)
        settle(led)
        assert deliver(h, led).outcome == "failed"
        down.status = 201
        assert deliver(h, led).outcome == "sent" and down.jobs() == [f"{led.schema()}.ingest"]
        # A refusal as content (400) of one run, with another accepted after it: that one is set aside.
        bad = led.put_source("Bad", "doc://bad", L)
        led.put_source("Good", "doc://good", L)

        def status(req):
            return 400 if bad in req["body"]["run"]["facets"].get("receiptdb_records", {}).get("recordIds", []) else 201
        down.status = status
        h.max_attempts = 1
        settle(led)
        assert deliver(h, led).outcome == "failed"
        drain(h, led)
        assert [d["state"] for d in webhooks.dead_letters(led, openlineage.CURSOR_KEY)] == ["dead"]
        assert down.jobs()[-1] == f"{led.schema()}.ingest"
    finally:
        down.close()


def test_events_that_make_no_run_send_nothing(led, stand_in):
    h = hook(led, openlineage.Sink(stand_in.url))
    led.conn.execute("INSERT INTO events (op, detail) VALUES ('hold', '{}'), ('approve', '{}'), ('access_denied', '{}')")
    assert drain(h, led) == 0 and stand_in.requests == []
    assert openlineage.concerns({"op": "erase"}) and not openlineage.concerns({"op": "claim_askers"})


# ------------------------------------------------------------------------------------------ configuration and the server

def test_configuration_is_checked(monkeypatch):
    monkeypatch.setenv("RECEIPTDB_OPENLINEAGE_URL", "marquez:5000")
    assert any("RECEIPTDB_OPENLINEAGE_URL: http://" in e for e in config.check().errors)
    with pytest.raises(ValueError):
        openlineage.sink_from_env()
    monkeypatch.setenv("RECEIPTDB_OPENLINEAGE_URL", "http://marquez:5000")
    monkeypatch.setenv("RECEIPTDB_OPENLINEAGE_API_KEY", "secret-token")
    monkeypatch.setenv("RECEIPTDB_OPENLINEAGE_OWNERS", "team:data,user:jdoe")
    sink = openlineage.sink_from_env()
    assert (sink.url, sink.owners, sink.namespace) == ("http://marquez:5000", ("team:data", "user:jdoe"), None)
    assert "secret-token" not in repr(sink) and not config.check().errors
    monkeypatch.delenv("RECEIPTDB_OPENLINEAGE_URL")
    assert openlineage.sink_from_env() is None


def test_the_server_exports_its_log_and_reports_the_sink(led, stand_in, monkeypatch):
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    monkeypatch.setenv("RECEIPTDB_OPENLINEAGE_URL", stand_in.url)
    monkeypatch.setenv("RECEIPTDB_OPENLINEAGE_NAMESPACE", "receiptdb://server-test")
    monkeypatch.setenv("RECEIPTDB_OPENLINEAGE_FROM", "start")    # the first write may come before the first round
    H = {"Authorization": "Bearer k"}
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as c:
        c.post("/v1/sources", headers=H, json={"uri": "doc://s", "text": "The window is 30 days.", "labels": L})
        deadline = time.monotonic() + 30
        while f"{led.schema()}.ingest" not in stand_in.jobs() and time.monotonic() < deadline:
            time.sleep(0.2)
        assert stand_in.jobs() == [f"{led.schema()}.ingest"]
        assert stand_in.requests[0]["body"]["job"]["namespace"] == "receiptdb://server-test"
        st = c.get("/v1/status", headers=H).json()
        assert st["openlineage"]["url"] == stand_in.url and st["openlineage"]["running"]
        assert st["queues"]["openlineage"]["pending"] == 0


def test_the_dead_letter_command_takes_the_openlineage_sink(led, capsys):
    from receiptdb.cli import dead_letters_command
    webhooks.start_cursor(led, from_start=True, cursor_key=openlineage.CURSOR_KEY)
    eid = led.conn.execute("INSERT INTO events (op, detail) VALUES ('derive', '{}') RETURNING id").fetchone()["id"]
    led.conn.execute("""INSERT INTO webhook_dead_letters (cursor_key, event_id, attempts, evidence, dead_at)
                        VALUES (%s, %s, 5, true, now())""", (openlineage.CURSOR_KEY, eid))
    dead_letters_command(led, Namespace(sink="openlineage", replay="all", discard=None, add=None, json=False))
    assert "1 dead letter will be sent again by the OpenLineage export" in capsys.readouterr().out


# ------------------------------------------------------------------------------------------ live catalogs

def _deliver_life(led, url, namespace):
    sink = openlineage.Sink(url, api_key=DATAHUB_TOKEN if url.startswith(DATAHUB or "\0") else None, namespace=namespace)
    h = hook(led, sink)
    ids = life(led)
    drain(h, led)
    assert webhooks.dead_letters(led, openlineage.CURSOR_KEY) == []
    return ids


@pytest.mark.skipif(not MARQUEZ, reason="no Marquez; `make test` starts one (RECEIPTDB_TEST_MARQUEZ_URL)")
def test_marquez_shows_the_lineage_and_the_erasures_certificate(led):
    ns = f"receiptdb://marquez-test-{uuid.uuid4().hex[:8]}"
    ids = _deliver_life(led, MARQUEZ, ns)
    api = f"{MARQUEZ}/api/v1"
    jobs = {j["name"] for j in httpx.get(f"{api}/namespaces/{quote(ns, safe='')}/jobs", params={"limit": 100}).json()["jobs"]}
    s = led.schema()
    assert {f"{s}.ingest", f"{s}.chunk.split@1", f"{s}.embedding.embed@1", f"{s}.answer.agent@1", f"{s}.erase"} <= jobs
    datasets = {d["name"] for d in httpx.get(f"{api}/namespaces/{quote(ns, safe='')}/datasets",
                                             params={"limit": 100}).json()["datasets"]}
    assert {f"receipt.{led.schema()}.{k}" for k in ("source", "chunk", "embedding", "answer")} <= datasets
    # The graph: source -> chunking -> chunk -> embedding -> embedding.
    node = f"dataset:{ns}:receipt.{led.schema()}.chunk"
    graph = httpx.get(f"{api}/lineage", params={"nodeId": node, "depth": 2}).json()["graph"]
    edges = {(e["origin"], e["destination"]) for n in graph for e in n["outEdges"]}
    assert (f"dataset:{ns}:receipt.{s}.source", f"job:{ns}:{s}.chunk.split@1") in edges
    assert (f"job:{ns}:{s}.chunk.split@1", node) in edges
    assert (node, f"job:{ns}:{s}.embedding.embed@1") in edges
    assert (node, f"job:{ns}:{s}.answer.agent@1") in edges
    # The erasure's run, with its certificate.
    runs = httpx.get(f"{api}/namespaces/{quote(ns, safe='')}/jobs/{quote(led.schema() + '.erase', safe='')}/runs").json()["runs"]
    assert [r["state"] for r in runs] == ["COMPLETED"]
    facets = httpx.get(f"{api}/jobs/runs/{runs[0]['id']}/facets", params={"type": "run"}).json()["facets"]
    assert facets["receiptdb_erasure"]["certificateId"] == ids["certificate"].id


@pytest.mark.skipif(not DATAHUB, reason="no DataHub; RECEIPTDB_TEST_DATAHUB_URL names one (docs/ops/integrations.md)")
def test_datahub_shows_the_datasets_and_the_jobs(led):
    ns = f"receiptdb://datahub-test-{uuid.uuid4().hex[:8]}"
    _deliver_life(led, f"{DATAHUB}/openapi/openlineage/api/v1/lineage", ns)
    headers = {"authorization": f"Bearer {DATAHUB_TOKEN}"} if DATAHUB_TOKEN else {}

    def exists(urn):
        r = httpx.get(f"{DATAHUB}/openapi/v3/entity/{urn.split(':')[2]}/{quote(urn, safe='')}", headers=headers)
        return r.status_code == 200

    def dataset(kind):
        # DataHub keeps the dataset's name and the namespace's scheme (its platform), not the namespace's host.
        return f"urn:li:dataset:(urn:li:dataPlatform:receiptdb,receipt.{led.schema()}.{kind},PROD)"
    deadline = time.monotonic() + 120
    while not exists(dataset("embedding")) and time.monotonic() < deadline:
        time.sleep(2)
    assert all(exists(dataset(k)) for k in ("source", "chunk", "embedding", "answer"))
    assert exists(f"urn:li:dataJob:(urn:li:dataFlow:(receiptdb,{led.schema()},{ns}),{led.schema()}.erase)")
    # The chunking job reads `source` and writes `chunk`, the chunk's content from the source's (column lineage).
    job = f"urn:li:dataJob:(urn:li:dataFlow:(receiptdb,{led.schema()},{ns}),{led.schema()}.chunk.split@1)"
    io = httpx.get(f"{DATAHUB}/openapi/v3/entity/datajob/{quote(job, safe='')}", params={"aspects": "dataJobInputOutput"},
                   headers=headers).json()["dataJobInputOutput"]["value"]
    assert [e["destinationUrn"] for e in io["inputDatasetEdges"]] == [dataset("source")]
    assert [e["destinationUrn"] for e in io["outputDatasetEdges"]] == [dataset("chunk")]
    payload = next(f for f in io["fineGrainedLineages"] if f["downstreams"][0].endswith(",payload)"))
    assert payload["upstreams"] == [f"urn:li:schemaField:({dataset('source')},payload)"]
