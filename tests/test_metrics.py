"""GET /metrics: request, latency, lifecycle and pool metrics, with bounded, data-free labels."""

import pytest

pytest.importorskip("prometheus_client")

from fastapi.testclient import TestClient  # noqa: E402

from receiptdb import Ledger  # noqa: E402
from receiptdb.server import create_app  # noqa: E402

H = {"Authorization": "Bearer k"}
SCHEMA = "receipt_test_metrics"


def fresh_scrape(client, headers=None) -> str:
    """A scrape after a sample taken now: the scrape serves the sampler's last sample, taken on its own thread every
    10 s while scraped (GH-4 4a), so a test that has just written takes one first."""
    assert client.app.state.metrics_sampler.refresh()
    return client.get("/metrics", headers=headers or {}).text


@pytest.fixture
def client(monkeypatch):
    import psycopg
    try:
        Ledger.connect(schema=SCHEMA).init_schema(reset=True)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.delenv("RECEIPTDB_METRICS_TOKEN", raising=False)
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as c:
        yield c


def test_metrics_cover_requests_lifecycle_and_pool(client):
    src = client.post("/v1/sources", headers=H, json={"uri": "wiki://secret-uri", "text": "confidential text"}).json()["id"]
    client.post("/v1/records", headers=H, json={"kind": "chunk", "payload": "p", "inputs": [src], "transform": "t@1"})
    client.get(f"/v1/records/{src}", headers=H)
    client.post("/v1/retract", headers=H, json={"uri": "wiki://secret-uri", "reason": "r", "dry_run": True})
    client.post("/v1/retract", headers=H, json={"uri": "wiki://secret-uri", "reason": "r"})
    body = client.get("/metrics").text
    assert 'receiptdb_http_requests_total{method="GET",route="/v1/records/{rid}",status="200"}' in body
    assert 'receiptdb_lifecycle_records_total{kind="chunk",op="retract"}' in body
    assert 'receiptdb_db_pool_connections{state="size"}' in body and "receiptdb_build_info" in body
    # Labels are templates only: no record IDs, URIs or content.
    assert src not in body and "secret-uri" not in body and "confidential" not in body


def test_dry_runs_are_not_counted_as_changes(client):
    from receiptdb import metrics
    before = metrics.LIFECYCLE.labels("retract", "source")._value.get()
    client.post("/v1/sources", headers=H, json={"uri": "wiki://d", "text": "dry"})
    client.post("/v1/retract", headers=H, json={"uri": "wiki://d", "reason": "r", "dry_run": True})
    assert metrics.LIFECYCLE.labels("retract", "source")._value.get() == before


def test_metrics_token_and_off_switch(monkeypatch):
    import psycopg
    try:
        Ledger.connect(schema=SCHEMA).init_schema()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.setenv("RECEIPTDB_METRICS_TOKEN", "m-token")
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as c:
        assert c.get("/metrics").status_code == 401
        assert c.get("/metrics", headers={"Authorization": "Bearer m-token"}).status_code == 200
    monkeypatch.setenv("RECEIPTDB_METRICS", "off")
    with TestClient(create_app(schema=SCHEMA, api_key="k")) as c:
        assert c.get("/metrics").status_code in (401, 404)


def test_gate_outcomes_are_metrics():
    from receiptdb import metrics
    metrics.observe_gate("shed")
    body, _ = metrics.render()
    assert b'receiptdb_gate_requests_total{outcome="shed"}' in body


def test_operational_metrics(client):
    """Roadmap M1-10: queue depth and age, cascade duration and size, pool wait, bounded tenant labels."""
    from receiptdb import metrics
    src = client.post("/v1/sources", headers=H, json={"uri": "wiki://ops", "text": "t"}).json()["id"]
    client.post("/v1/records", headers=H, json={"kind": "chunk", "payload": "p", "inputs": [src], "transform": "t@1"})
    (summary,) = client.post("/v1/records/batch", headers=H, json={"items": [
        {"kind": "summary", "payload": "s", "inputs": [src], "transform": "sum@1"}]}).json()["ids"]
    client.post("/v1/records", headers=H, json={"kind": "chunk", "payload": "p2", "inputs": [summary], "transform": "t@1"})
    client.post("/v1/retract", headers=H, json={"uri": "wiki://ops", "reason": "r"})
    body = fresh_scrape(client)
    assert 'receiptdb_cascade_duration_seconds_count{op="retract"}' in body
    assert 'receiptdb_cascade_records_count{op="retract"}' in body
    assert 'receiptdb_rederive_queue_pending{tenant="default"}' in body
    assert 'receiptdb_rederive_queue_oldest_seconds{tenant="default"}' in body
    assert "receiptdb_db_pool_wait_seconds_total" in body and "receiptdb_db_pool_requests_total" in body
    assert 'receiptdb_tenant_requests_total{status="200",tenant="default"}' in body
    # The queue gauge reflects the database: nothing rebuildable is pending here (the chunks have no other input)
    assert 'receiptdb_rederive_queue_pending{tenant="default"} 0.0' in body
    # Bounded tenant labels: past the cap every tenant is "other".
    monkey_cap = metrics.MAX_TENANTS
    metrics.MAX_TENANTS = 2
    metrics._TENANTS.clear()
    try:
        assert [metrics.tenant_label(t) for t in ("a", "b", "c", "a", None)] == ["a", "b", "other", "a", "default"]
    finally:
        metrics.MAX_TENANTS = monkey_cap
        metrics._TENANTS.clear()


def test_status_reports_queues_and_metrics_survive_a_database_error(client, monkeypatch):
    status = client.get("/v1/status", headers=H).json()
    assert status["queues"]["rederive_pending"] == 0 and status["queues"]["webhook_pending"] is None
    assert "webhooks" not in status  # no webhook configured
    from receiptdb import Ledger
    monkeypatch.setattr(Ledger, "operational_stats", lambda self, **k: 1 / 0)
    assert client.app.state.metrics_sampler.refresh() is False  # on the sampler's thread, never the scrape's
    r = client.get("/metrics")
    assert r.status_code == 200  # a scrape never fails over the database


def test_webhook_gauges_from_a_sample():
    from receiptdb import metrics
    body, _ = metrics.render(sample=lambda: {
        "queues": {"default": {"rederive_pending": 3, "rederive_oldest_seconds": 12.5, "webhook_pending": 7,
                               "webhook_lag_seconds": 40.0, "webhook_dead_letters": 2,
                               "webhook_retry_seconds": 75.0}},
        "webhooks": {"alive": True, "endpoints": 1}})
    text = body.decode()
    assert 'receiptdb_webhook_pending_events{tenant="default"} 7.0' in text
    assert 'receiptdb_webhook_lag_seconds{tenant="default"} 40.0' in text
    assert 'receiptdb_webhook_deliverer_up{role="scheduler"} 1.0' in text
    assert 'receiptdb_webhook_dead_letters{tenant="default"} 2.0' in text
    assert 'receiptdb_webhook_retry_seconds{tenant="default"} 75.0' in text
    assert 'receiptdb_rederive_queue_oldest_seconds{tenant="default"} 12.5' in text
    assert "receiptdb_key_destructions" not in text  # no destruction waits any more (M5-09 F2 B)


def test_the_kept_out_vectors_gauge_from_a_sample():
    """M5-53: the sealed vectors a rebuild kept out of search (`operational_stats()["vectors_unopened"]`) are a gauge
    per tenant; a sample without the key (an older process's) reads 0."""
    from receiptdb import metrics
    base = {"rederive_pending": 0, "rederive_oldest_seconds": 0.0}
    text = metrics.render(sample=lambda: {"queues": {"default": {**base, "vectors_unopened": 4}, "t9": base}})[0].decode()
    assert 'receiptdb_sealed_vectors_kept_out{tenant="default"} 4.0' in text
    assert 'receiptdb_sealed_vectors_kept_out{tenant="t9"} 0.0' in text


def test_a_connectors_series_go_on_an_older_client_and_with_its_tenant(monkeypatch):
    """CC-9: a connector the sample no longer lists has its series removed, most of which were never set (no engine
    readers, outcome or change feed); prometheus_client before 0.22 (the pin's floor is 0.20) raises `KeyError`
    removing those, which would answer every scrape 500. A tenant no longer sampled at all (removed) loses its series
    too, rather than holding their last value until a restart."""
    from prometheus_client.metrics import MetricWrapperBase

    from receiptdb import metrics

    def remove_as_0_21(self, *labelvalues):  # `del self._metrics[labelvalues]`, unchecked
        with self._lock:
            del self._metrics[tuple(str(v) for v in labelvalues)]
    monkeypatch.setattr(MetricWrapperBase, "remove", remove_as_0_21)
    plain = {"success_age_seconds": 30.0, "interval_seconds": 300.0, "outcome": None, "last": None}
    series = 'receiptdb_connector_success_age_seconds{connector="drive",tenant="cc9"}'

    queue = {"rederive_pending": 0, "rederive_oldest_seconds": 0.0}

    def scrape(queues: dict) -> str:
        return metrics.render(sample=lambda: {"queues": queues})[0].decode()

    assert series in scrape({"cc9": {**queue, "connectors": {"drive": plain}}})
    assert series not in scrape({"cc9": {**queue, "connectors": {}}})  # its status row went: no KeyError
    assert series in scrape({"cc9": {**queue, "connectors": {"drive": plain}}})
    assert series not in scrape({})  # the tenant removed: nothing samples it
    assert "cc9" not in metrics._CONNECTOR_SERIES


def test_an_event_queues_figures_from_a_sample():
    """BZ-18: a queue's figures from the last pass's report and the last full sync's; a report from before them (an
    upgrade) sets none."""
    from receiptdb import metrics
    queue = {"rederive_pending": 0, "rederive_oldest_seconds": 0.0}
    feed = {"success_age_seconds": 30.0, "interval_seconds": 60.0, "outcome": "ok", "cursor_age_seconds": 1.0,
            "lapses": 0, "dirty_items": 0, "dirty_oldest_seconds": 0.0, "full_every_seconds": 86400.0,
            "last": {"feed_received": 12, "feed_unnamed": 2, "feed_end": "time"}, "last_full": {"feed_missed": 3}}
    old = {**feed, "last": {"added": 1}, "last_full": {"added": 1}}
    text = metrics.render(sample=lambda: {"queues": {"bz18": {**queue, "connectors": {"s3:docs": feed,
                                                                                       "s3:old": old}}}})[0].decode()
    assert 'receiptdb_connector_feed_messages{connector="s3:docs",kind="received",tenant="bz18"} 12.0' in text
    assert 'receiptdb_connector_feed_messages{connector="s3:docs",kind="unnamed",tenant="bz18"} 2.0' in text
    assert 'receiptdb_connector_feed_capped{connector="s3:docs",tenant="bz18"} 1.0' in text
    assert 'receiptdb_connector_feed_missed{connector="s3:docs",tenant="bz18"} 3.0' in text
    assert 'connector="s3:old"' in text and not any(
        'connector="s3:old"' in line for line in text.splitlines() if line.startswith("receiptdb_connector_feed_"))
    gone = metrics.render(sample=lambda: {"queues": {"bz18": {**queue, "connectors": {}}}})[0].decode()
    assert "receiptdb_connector_feed_" not in "".join(l for l in gone.splitlines() if 'tenant="bz18"' in l)


def test_an_uncounted_full_sync_clears_the_feed_missed_count(monkeypatch):
    """CD-3: a full sync whose last read ended at its time cap or failing counts nothing (`last_full` has no
    `feed_missed`), and the series goes, as it reads after a restart, rather than holding the last count: the alert's
    `for` starts again at the next count. On prometheus_client before 0.22, removing a series never set raises."""
    from prometheus_client.metrics import MetricWrapperBase

    from receiptdb import metrics

    def remove_as_0_21(self, *labelvalues):  # `del self._metrics[labelvalues]`, unchecked
        with self._lock:
            del self._metrics[tuple(str(v) for v in labelvalues)]
    monkeypatch.setattr(MetricWrapperBase, "remove", remove_as_0_21)
    queue = {"rederive_pending": 0, "rederive_oldest_seconds": 0.0}
    feed = {"success_age_seconds": 30.0, "interval_seconds": 60.0, "outcome": "ok", "cursor_age_seconds": 1.0,
            "lapses": 0, "dirty_items": 0, "dirty_oldest_seconds": 0.0, "full_every_seconds": 86400.0,
            "last": {"feed_received": 0, "feed_unnamed": 0, "feed_end": "time"}}
    series = 'receiptdb_connector_feed_missed{connector="s3:docs",tenant="cd3"}'

    def scrape(last_full: dict) -> str:
        connectors = {"s3:docs": {**feed, "last_full": last_full}}
        return metrics.render(sample=lambda: {"queues": {"cd3": {**queue, "connectors": connectors}}})[0].decode()

    assert series not in scrape({"added": 1})  # never counted: nothing to remove, no KeyError
    assert f"{series} 3.0" in scrape({"feed_missed": 3})
    assert series not in scrape({"added": 1})  # the next full sync's read capped
    assert f"{series} 0.0" in scrape({"feed_missed": 0})


def test_a_failed_sample_keeps_the_connector_series(client, monkeypatch):
    """CC-10: a sample taken while the database is unreachable keeps the last one, rather than an empty map that
    `render` would read as every tenant removed, dropping each connector's series (an overdue one's included) for the
    outage. The failure is counted and the sample's age grows (GH-4 4a). A removed tenant's still go at the next good
    sample."""
    import psycopg

    from receiptdb import metrics
    sampler = client.app.state.metrics_sampler

    def scrape(good: bool = True) -> str:
        assert sampler.refresh() is good
        return client.get("/metrics").text

    plain = {"success_age_seconds": 30.0, "interval_seconds": 300.0, "outcome": None, "last": None}
    stats = Ledger.operational_stats
    monkeypatch.setattr(Ledger, "operational_stats", lambda self, **k: {**stats(self, **k), "connectors": {"drive": plain}})
    series = 'receiptdb_connector_success_age_seconds{connector="drive",tenant="default"}'
    assert series in scrape()
    failures = metrics.METRICS_SAMPLE_FAILURES._value.get()

    def unreachable(*a, **k):
        raise psycopg.OperationalError("connection refused")
    with monkeypatch.context() as m:  # the database down: the sampler's connection lost and not reopened
        sampler._close()
        m.setattr(sampler, "connect", unreachable)
        body = scrape(good=False)
    assert series in body and 'receiptdb_rederive_queue_pending{tenant="default"}' in body
    with monkeypatch.context() as m:  # a ledger's stats raising mid-loop: the same
        m.setattr(Ledger, "operational_stats", lambda self, **k: 1 / 0)
        assert series in scrape(good=False)
    assert metrics.METRICS_SAMPLE_FAILURES._value.get() == failures + 2
    monkeypatch.setattr(Ledger, "operational_stats", lambda self, **k: {**stats(self, **k), "connectors": {}})
    assert series not in scrape()  # a good sample without it: gone


def test_import_runs_are_gauges_per_source(client):
    """BZ-30: an import's last run in /v1/status (`queues.imports`) and /metrics: the success age and whether the last
    run was ok, per tenant and source; a removed tenant's series go."""
    from receiptdb import metrics
    led = Ledger.connect(schema=SCHEMA)
    led.record_import_run("qdrant://q:6333/docs", {"store": "qdrant", "outcome": "held", "counts": {"held": 2}})
    led.close()
    status = client.get("/v1/status", headers=H).json()
    run = status["queues"]["imports"]["qdrant://q:6333/docs"]
    assert run["outcome"] == "held" and run["counts"] == {"held": 2} and run["last_ok_at"] is None
    body = fresh_scrape(client)
    assert 'receiptdb_import_last_run_ok{source="qdrant://q:6333/docs",tenant="default"} 0.0' in body
    assert 'receiptdb_import_success_age_seconds{source="qdrant://q:6333/docs",tenant="default"}' in body
    queue = {"rederive_pending": 0, "rederive_oldest_seconds": 0.0}
    ok = {"outcome": "ok", "success_age_seconds": 5.0}
    text = metrics.render(sample=lambda: {"queues": {"t1": {**queue, "imports": {"pg://x/t": ok}}}})[0].decode()
    assert 'receiptdb_import_last_run_ok{source="pg://x/t",tenant="t1"} 1.0' in text
    assert 'receiptdb_import_success_age_seconds{source="pg://x/t",tenant="t1"} 5.0' in text
    text = metrics.render(sample=lambda: {"queues": {}})[0].decode()  # the tenant removed: its series go
    assert 'source="pg://x/t"' not in text and "t1" not in metrics._IMPORT_SERIES


def test_the_new_gauges_render(client):
    """Scenario 10 (M5-22, FR-5): the scanner's oldest hold and the two DSR gauges from `operational_stats()`'s keys,
    in `/metrics` per tenant and in `/v1/status` under `queues`; a sample without them (a schema before 0016 or 0020)
    sets nothing."""
    from receiptdb import metrics
    status = client.get("/v1/status", headers=H).json()["queues"]
    assert status["scanner_held_oldest_seconds"] == 0.0
    assert status["dsr"] == {"due": 0, "due_oldest_seconds": 0.0, "unreported": 0, "unreported_oldest_seconds": 0.0}
    body = fresh_scrape(client)
    for g in ("receiptdb_scanner_held_oldest_seconds", "receiptdb_dsr_requests_due_oldest_seconds",
              "receiptdb_dsr_requests_unreported_oldest_seconds"):
        assert f'{g}{{tenant="default"}} 0.0' in body
    base = {"rederive_pending": 0, "rederive_oldest_seconds": 0.0}
    body = metrics.render(sample=lambda: {"queues": {"t1": {
        **base, "scanner_held_oldest_seconds": 7300.0,
        "dsr": {"due": 1, "due_oldest_seconds": 90000.0, "unreported": 2, "unreported_oldest_seconds": 4000.0}},
        "t0": {**base, "scanner_held_oldest_seconds": None, "dsr": None}}})[0].decode()
    assert 'receiptdb_scanner_held_oldest_seconds{tenant="t1"} 7300.0' in body
    assert 'receiptdb_dsr_requests_due_oldest_seconds{tenant="t1"} 90000.0' in body
    assert 'receiptdb_dsr_requests_unreported_oldest_seconds{tenant="t1"} 4000.0' in body
    assert 'tenant="t0"} ' not in "\n".join(line for line in body.splitlines()
                                             if "scanner_held" in line or "dsr_requests" in line)


def test_the_dsr_gauges_are_computed_once_a_minute(client, monkeypatch):
    """FR-1: the sampler runs every 10 s, the DSR gauges' statement at most once a minute per ledger: their cost grows
    with the open requests and what they hold. Between computations the last values stand, in `create_app`'s
    `dsr_cache`; `/v1/status` computes them each time."""
    client.app.state.metrics_sampler.stop()  # this test's refreshes only, under its clock
    import time as real_time
    import types

    from receiptdb import server

    offset = [0.0]
    clock = types.SimpleNamespace(**{k: getattr(real_time, k) for k in dir(real_time) if not k.startswith("_")})
    clock.monotonic = lambda: real_time.monotonic() + offset[0]
    monkeypatch.setattr(server, "time", clock)
    computed = []
    stats = Ledger._dsr_stats
    monkeypatch.setattr(Ledger, "_dsr_stats", lambda self: (computed.append(1), stats(self))[1])

    def scrape(after: float) -> str:
        offset[0] += after
        client.app.state.metrics_sampler.refresh()
        return client.get("/metrics").text

    series = 'receiptdb_dsr_requests_unreported_oldest_seconds{tenant="default"}'
    assert f"{series} 0.0" in scrape(61) and len(computed) == 1
    led = Ledger.connect(schema=SCHEMA)
    led.conn.execute("INSERT INTO dsr_requests (request_id, subject, platform, deferred_at) "
                     "VALUES ('ot-1', 'person:rae', 'onetrust', now() - interval '1 hour')")
    led.close()
    assert f"{series} 0.0" in scrape(11) and f"{series} 0.0" in scrape(11)  # sampled; the DSR part kept
    assert len(computed) == 1
    assert client.get("/v1/status", headers=H).json()["queues"]["dsr"]["unreported"] == 1 and len(computed) == 2
    body = scrape(40)  # a minute since the last computation
    assert len(computed) == 3 and f"{series} 0.0" not in body and series in body
