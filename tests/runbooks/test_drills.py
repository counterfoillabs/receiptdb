"""The runbooks' drills (M5-22, ADR-0035 point 6): one test per page in `docs/runbooks/`, named for its slug. Each
makes the page's failure for real on the suite's database, runs the page's marked fences (`drill.py`) and asserts
the figure under the alert crosses the chart's threshold and comes back under it after the page's fix."""

import os

import psycopg
import pytest

from receiptdb import Ledger
from tests.helpers import DIRECT_DSN, DSN, deliver, drain, settle, webhook
from tests.runbooks.drill import Drill, address, normalise, threshold
from tests.test_webhooks import Receiver, retracts

LABELS = {"trust": "verified", "license": "internal"}


def ledger(schema: str) -> Ledger:
    try:
        led = Ledger.connect(schema=schema)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    return led


@pytest.fixture
def app_client(monkeypatch):
    """A server on `schema` with the deployment's key `k`, as `curl` lines reach it."""
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app

    opened = []

    def make(schema: str, **env):
        for k, v in env.items():
            monkeypatch.setenv(k, v)
        c = TestClient(create_app(dsn=DSN, schema=schema, api_key="k"))
        opened.append(c.__enter__())
        return c

    yield make
    for c in opened:
        c.__exit__(None, None, None)


def test_webhooks(capsys, app_client):
    schema = "receipt_test_drill_webhooks"
    led = ledger(schema)
    led.conn.execute("DELETE FROM settings WHERE key LIKE 'webhook_cursor%%'")
    try:
        rx = Receiver()
        hook = webhook(led, rx.client)
        ids = retracts(led, 4)
        rx.refuse = {ids[1]}
        drain(hook, led)
        hook.pending_backoff = 0
        for _ in range(6):  # its own retries, alone, until it is dead
            led.conn.execute("UPDATE webhook_dead_letters SET next_attempt_at = now()")
            deliver(hook, led)
        assert led.operational_stats()["webhook_dead_letters"] == 1  # ReceiptDBWebhookDeadLetters: > 0

        c = app_client(schema, RECEIPTDB_WEBHOOK_URL="http://hooks.test/",
                       RECEIPTDB_WEBHOOK_SECRET="whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")
        c.app.state.webhooks.stop()  # every replica's thread stopped: ReceiptDBWebhookDelivererDown
        d = Drill("webhooks", led.schema(), capsys, client=c, key="k")
        d.step("confirm")
        d.step("deliverer")
        from receiptdb import metrics
        assert b'receiptdb_webhook_deliverer_up{role="scheduler"} 0.0' in metrics.render()[0]

        rx.refuse = set()  # the receiver fixed, then the page's replay
        d.step("fix")
        deliver(hook, led)
        d.step("cleared")
        assert led.operational_stats()["webhook_dead_letters"] == 0
        assert rx.accepted[-1] == ids[1]
        d.finish()
    finally:
        led.close()


def test_quarantine(capsys, app_client):
    from receiptdb.scanners import Verdict
    from tests.test_scanners import POISON, Stub

    schema = "receipt_test_drill_quarantine"
    led = ledger(schema)
    try:
        led.scanners = [Stub("heuristics", Verdict(True, "looks like an injection", 0.97, ("injection",)))]
        led.put_source(POISON, "web://tips/allowance", LABELS)
        led.scanners = []
        led.conn.execute("UPDATE records SET status_changed_at = now() - interval '2 days' WHERE status = 'quarantined'")
        held = led.operational_stats()["scanner_held_oldest_seconds"]
        assert held > threshold("scannerHoldsSeconds")  # ReceiptDBScannerHolds
        c = app_client(schema)
        d = Drill("quarantine", led.schema(), capsys, client=c, key="k")
        d.step("confirm")
        d.step("list")
        d.step("fix")
        d.step("cleared")
        assert led.operational_stats()["scanner_held_oldest_seconds"] == 0
        d.finish()
    finally:
        led.close()


def test_legal_holds(capsys):
    schema = "receipt_test_drill_legal_holds"
    led = ledger(schema)
    try:
        led.put_source("Rae's onboarding notes", "doc://hr/rae", {**LABELS, "subjects": ["person:rae"]})
        hold = led.place_hold("Doe v. Acme", subject="person:rae", reason="litigation hold")
        led.erase(subject="person:rae", reason="DSR erasure", request_id="OT-1001")
        d = Drill("legal-holds", led.schema(), capsys, values={"<hold-id>": hold["id"]})
        d.step("confirm")
        d.step("pending")
        d.step("fix")
        d.step("cleared")
        assert led.dsr_requests() == []
        d.finish()
    finally:
        led.close()



@pytest.mark.parametrize("hid", ["7519550668156184", "abcdefabcdefabcd", "d1ace76d118d7196"])
def test_a_hold_id_normalises_whatever_its_digits(hid):
    """A hold's ID is 16 random hex digits: all decimal ones (1 in about 1,850) read as a number, `hold_<n>` against the
    page's `hold_<id>`, and test_legal_holds failed on CI (2026-12-04); all letters stayed themselves."""
    page = "hold_d1ace76d118d7196  'Doe v. Acme'  person:rae  1 record  (litigation hold)"
    assert normalise(page.replace("d1ace76d118d7196", hid)) == normalise(page)
    assert normalise(f"ret_{hid} 3") == "ret_<id> <n>"

def test_dsr_deferred(capsys):
    schema = "receipt_test_drill_dsr_deferred"
    led = ledger(schema)
    try:
        led.put_source("Rae's trade confirmation", "doc://trades/rae", {**LABELS, "subjects": ["person:rae"]})
        q = led.place_retention_requirement("source", 30, authority="SEC 17a-4", reason="broker-dealer records")
        led.erase(subject="person:rae", reason="DSR erasure", request_id="OT-1001")
        led.conn.execute("UPDATE dsr_requests SET platform = 'onetrust'")  # as OneTrust's poller records it
        assert led.operational_stats()["dsr"]["due"] == 0  # a lawful deferral counts nowhere
        led.retire_retention_requirement(q["id"], "the wrong kind: these aren't broker-dealer records", retired_by="c")
        led.conn.execute("UPDATE retention_requirements SET retired_at = now() - interval '3 days'")
        led.conn.execute("UPDATE dsr_requests SET deferred_at = now() - interval '5 days'")
        dsr = led.operational_stats()["dsr"]
        assert dsr["due"] == 1 and dsr["due_oldest_seconds"] > threshold("dsrDueSeconds")  # ReceiptDBDsrDue
        assert dsr["unreported_oldest_seconds"] > threshold("dsrUnreportedSeconds")  # OneTrust not told: Unreported
        d = Drill("dsr-deferred", led.schema(), capsys)
        d.step("confirm")
        led.mark_dsr_request("OT-1001", notified=True)  # the poller's next pass tells OneTrust
        assert led.operational_stats()["dsr"]["unreported"] == 0
        d.step("fix")
        d.step("cleared")
        d.step("all")
        dsr = led.operational_stats()["dsr"]
        assert (dsr["due"], dsr["due_oldest_seconds"]) == (0, 0.0)
        assert dsr["unreported"] == 1  # completed, OneTrust not yet told: the poller's next pass reports it
        led.mark_dsr_request("OT-1001", reported=True)
        assert led.operational_stats()["dsr"]["unreported"] == 0
        d.finish()
    finally:
        led.close()


def test_failed_migration(capsys, monkeypatch):
    from receiptdb import migrate

    schema = "receipt_test_drill_failed_migration"
    led = ledger(schema)
    try:
        steps = list(migrate.migrations())
        n = steps[-1][0]
        broken = (n + 1, f"{n + 1:04d}_example.sql", "CREATE TABLE drill_half_done (x int); SELECT 1 / 0")
        monkeypatch.setattr(migrate, "migrations", lambda package="receiptdb", folder="migrations": [*steps, broken])
        d = Drill("failed-migration", led.schema(), capsys)
        d.step("confirm")
        assert led.conn.execute("SELECT to_regclass('drill_half_done') AS t").fetchone()["t"] is None  # rolled back
        fixed = (n + 1, broken[1], "CREATE TABLE drill_half_done (x int)")  # its cause fixed
        monkeypatch.setattr(migrate, "migrations", lambda package="receiptdb", folder="migrations": [*steps, fixed])
        d.step("fix")
        d.step("cleared")
        d.finish()
    finally:
        led.close()


def test_transaction_pooler(capsys, monkeypatch):
    pgbouncer = os.environ.get("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
    if not pgbouncer:
        pytest.skip("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN unset (the compose pgbouncer, 54330)")
    direct = DIRECT_DSN  # the database behind the suite's PgBouncer
    monkeypatch.setenv("RECEIPTDB_DSN", pgbouncer)
    monkeypatch.delenv("RECEIPTDB_DIRECT_DSN", raising=False)
    monkeypatch.setenv("RECEIPTDB_POOLER", "session")
    d = Drill("transaction-pooler", "receipt_test_drill_pooler", capsys,
              shown={address(pgbouncer): "pgbouncer.internal:6432", address(direct): "db.internal:5432"})
    d.step("confirm")
    monkeypatch.setenv("RECEIPTDB_POOLER", "transaction")  # the page's fix
    monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", direct)
    d.step("cleared")
    d.finish()


def test_cascade(capsys, monkeypatch):
    from tests.test_cascade_bounds import fanout

    schema = "receipt_test_drill_cascade"
    led = ledger(schema)
    holder = psycopg.connect(DSN, autocommit=False)
    try:
        led.put_source("The 2025 staff handbook.", "doc://handbook/2025", LABELS)
        fanout(led, 3_000, uri="doc://archive/2019")
        monkeypatch.setenv("RECEIPTDB_LOCK_TIMEOUT", "0.2")
        holder.execute(f"LOCK TABLE {led.schema()}.records IN ACCESS EXCLUSIVE MODE")  # a session holding a lock
        d = Drill("cascade", led.schema(), capsys)
        d.step("confirm")
        holder.rollback()  # the holder ended
        d.step("fix")
        assert led.conn.execute("SELECT status FROM records WHERE uri = 'doc://handbook/2025'").fetchone()["status"] \
            == "retracted"
        monkeypatch.setenv("RECEIPTDB_CASCADE_TIMEOUT", "0.001")  # a very wide operation against a short ceiling
        d.step("ceiling")
        assert led.conn.execute("SELECT status FROM records WHERE uri = 'doc://archive/2019'").fetchone()["status"] \
            == "active"  # rolled back whole
        d.step("raised")  # the page's fix: the ceiling raised for the one command
        assert led.conn.execute("SELECT status FROM records WHERE uri = 'doc://archive/2019'").fetchone()["status"] \
            == "retracted"
        d.finish()
    finally:
        holder.close()
        led.close()


def test_search_index(capsys, monkeypatch):
    from receiptdb import HashEmbedder

    schema = "receipt_test_drill_search_index"
    led = ledger(schema)
    try:
        src = led.put_source("The expenses policy.", "wiki://expenses", LABELS)
        chunks = led.derive_many([{"kind": "chunk", "payload": f"expenses rule {i}", "inputs": [src],
                                   "transform": "split@1"} for i in range(5_000)])
        led.embed_many(chunks, HashEmbedder())  # past the 5,000 where search needs the index
        build = Ledger.create_ann_index

        def disk_full(self, *a, **k):
            raise psycopg.errors.DiskFull("could not extend file \"base/16384/40213\": No space left on device")
        monkeypatch.setattr(Ledger, "create_ann_index", disk_full)
        d = Drill("search-index", led.schema(), capsys)
        out = d.run_line("receipt index build")  # the failure the page is found by
        assert "index failed: could not extend file" in out
        d.step("confirm")
        monkeypatch.setattr(Ledger, "create_ann_index", build)  # the disk grown
        d.step("fix")
        d.step("cleared")
        assert "index is ready" in d.written["cleared"][0]
        d.finish()
    finally:
        led.close()


def test_imports(capsys, monkeypatch, app_client):
    from tests.test_importers import MODEL, SRC, Pgvector, points

    schema = "receipt_test_drill_imports"
    led = ledger(schema)
    src = Pgvector()
    try:
        src.conn.execute(f"DROP TABLE IF EXISTS {SRC}.drill_kb")
        src.conn.execute(f"ALTER TABLE {SRC}.{src.table} RENAME TO drill_kb")
        src.table = "drill_kb"
        src.upsert(points())
        monkeypatch.setenv("RECEIPTDB_IMPORT_DSN", src.dsn)
        names = {"kb.articles": f"{SRC}.drill_kb", "st:all-MiniLM-L6-v2": MODEL}
        d = Drill("imports", led.schema(), capsys, client=None, key="k", values=names,
                  shown={**{v: k for k, v in names.items()}, address(src.dsn): "store.internal:5432"})
        d.run_line("receipt import pgvector --table kb.articles --model st:all-MiniLM-L6-v2 --prune")  # a good run
        for i in range(25):  # most of the store gone: a failed reindex
            src.delete(i)
        d.step("refused")
        led.conn.execute("""UPDATE settings SET value = jsonb_set(value::jsonb, '{ok_at}',
                              to_jsonb(now() - interval '3 days'))::text WHERE starts_with(key, 'import_run:')""")
        [run] = led.operational_stats()["imports"].values()
        assert run["outcome"] == "prune_refused" and run["success_age_seconds"] > 172800  # the page's two days
        d.client = app_client(schema)
        d.step("confirm")
        d.step("fix")  # the points were deleted on purpose
        [run] = led.operational_stats()["imports"].values()
        assert run["outcome"] == "ok" and run["success_age_seconds"] < 60
        d.step("cleared")
        d.finish()
    finally:
        src.close()
        led.close()


def test_pii_candidates(capsys, monkeypatch):
    from receiptdb import pii
    from tests.test_pii import EMAIL, detector

    schema = "receipt_test_drill_pii_candidates"
    led = ledger(schema)
    try:
        led.scanners = [detector()]
        led.put_source(EMAIL, "mail://inbox/1", LABELS)
        led.scanners = []
        led.conn.execute("UPDATE subject_candidates SET found_at = now() - interval '8 days'")
        p = led.operational_stats()["pii"]
        assert p["candidates_oldest_seconds"] > threshold("piiCandidatesWaitingSeconds")
        monkeypatch.setattr(pii, "from_env", lambda: detector())
        monkeypatch.setenv("RECEIPTDB_SCAN", "pii")
        d = Drill("pii-candidates", led.schema(), capsys)
        d.step("confirm")
        d.step("fix")
        d.step("cleared")
        assert led.operational_stats()["pii"]["candidates_proposed"] == 0
        d.finish()
    finally:
        led.close()


def test_rederive(capsys, app_client):
    from tests.test_rederive import EMB, digest_of, setup

    schema = "receipt_test_drill_rederive"
    led = ledger(schema)
    try:
        setup(led)
        led.retract("doc://1", "phishing")
        led.conn.execute("UPDATE rederive_queue SET enqueued_at = now() - interval '2 hours'")
        assert led.operational_stats()["rederive_oldest_seconds"] > 3600  # the page's value, an hour
        d = Drill("rederive", led.schema(), capsys, client=app_client(schema), key="k")
        d.step("confirm")
        d.step("items")
        assert led.rederive({"summarize:": digest_of}, embedder=EMB)["done"]  # the worker, started
        d.step("cleared")
        assert led.operational_stats()["rederive_pending"] == 0
        d.finish()
    finally:
        led.close()


def test_answer_spans(capsys, tmp_path):
    import json

    from receiptdb import answer_spans
    from tests.test_answer_spans import StandIn, answered, hook, langfuse

    schema = "receipt_test_drill_answer_spans"
    led = ledger(schema)
    tool = StandIn(lambda req: 400 if req["method"] == "DELETE" else 200)  # a key without the right to delete
    try:
        sink = langfuse(tool.url)
        h = hook(led, sink)
        assert answer_spans.Source([sink], led.schema())._prepare(led.conn, sink)
        answered(led, uri="doc://refunds/2025")
        drain(h, led)
        cert = led.erase(uri="doc://refunds/2025", reason="takedown request")
        path = tmp_path / "certificate.json"
        path.write_text(json.dumps(cert.to_dict()))
        h.max_attempts = 1
        settle(led)
        deliver(h, led)
        answered(led, uri="doc://refunds/2026", text="Other text")  # the next event, accepted: the refusal is the erase's
        drain(h, led)
        assert led.operational_stats()["answer_spans"]["langfuse"]["erasures_refused"] == 1  # ReceiptDBErasureNotApplied
        d = Drill("answer-spans", led.schema(), capsys, values={"certificate.json": str(path)})
        d.step("confirm")
        d.step("verify")
        tool.status = 200  # the key given the right to delete
        d.step("fix")
        drain(h, led)
        d.step("cleared")
        assert led.operational_stats()["answer_spans"]["langfuse"]["erasures_refused"] == 0
        d.finish()
    finally:
        tool.close()
        led.close()


def wait_for(check, seconds: float = 15.0):
    import time

    deadline = time.monotonic() + seconds
    while not check():
        assert time.monotonic() < deadline, "timed out"
        time.sleep(0.05)


def test_onetrust(capsys, monkeypatch, app_client):
    from tests.test_onetrust import OneTrustStandIn, _env

    schema = "receipt_test_drill_onetrust"
    ledger(schema).close()
    ot = OneTrustStandIn()
    try:
        _env(monkeypatch, ot)
        monkeypatch.setenv("RECEIPTDB_ONETRUST_CLIENT_SECRET", "rotated")  # rotated in OneTrust, not here
        c = app_client(schema)
        c.headers["Authorization"] = "Bearer k"
        wait_for(lambda: (c.get("/v1/status").json().get("onetrust") or {}).get("outcome") == "refused")
        p = c.app.state.onetrust
        p.stop()
        p.stopping.clear()
        d = Drill("onetrust", schema, capsys, client=c, key="k", shown={ot.url: "https://acme.my.onetrust.com"})
        d.step("confirm")
        p.onetrust.client_secret, p.onetrust._token = "csecret", None  # the new secret, the pods restarted
        p.observe(p.pass_once(), 0.01)
        d.step("cleared")
        d.finish()
    finally:
        ot.server.shutdown()


def test_tenant_not_ready(capsys, monkeypatch, app_client):
    schema = "receipt_test_drill_tenant_not_ready"
    ledger(schema).close()
    ready = Ledger.vectors_ready

    def refused(self):
        raise psycopg.OperationalError("connection failed: FATAL:  sorry, too many clients already")
    monkeypatch.setattr(Ledger, "vectors_ready", refused)
    c = app_client(schema)
    c.headers["Authorization"] = "Bearer k"
    wait_for(lambda: c.get("/v1/status").json()["tenants_not_ready"] == ["default"])
    from receiptdb import metrics
    assert b"receiptdb_tenants_not_ready 1.0" in metrics.render(sample=lambda: {"not_ready": ["default"]})[0]
    d = Drill("tenant-not-ready", schema, capsys, client=c, key="k")
    d.step("confirm")
    monkeypatch.setattr(Ledger, "vectors_ready", ready)  # the database's connections freed
    c.app.state.prepare_ledger(Ledger.connect(schema=schema).schema(), True)  # the retry, brought forward
    wait_for(lambda: c.get("/v1/status").json()["tenants_not_ready"] == [])
    d.step("cleared")
    d.finish()


def test_database_failover(capsys, monkeypatch):
    """FZ-5's half that a drill can make on one database: RECEIPTDB_DIRECT_DSN left on another database (the server's
    `postgres` one, holding the same schema, as a restored or old database would) while RECEIPTDB_DSN reaches the
    suite's through the pooler. The database watch reads 0 for the alert (ReceiptDBDirectDsnMismatch), then 1 after the
    page's fix. The standby's loss is tests/test_standby_loss.py's (the failover pair)."""
    from psycopg.conninfo import make_conninfo

    from receiptdb import dbwatch, incarnation

    pgbouncer = os.environ.get("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN")
    if not pgbouncer:
        pytest.skip("RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN unset (the compose pgbouncer, 54330)")
    schema = "receipt_test_drill_failover"
    led = ledger(schema)
    other = make_conninfo(DIRECT_DSN, dbname="postgres")
    old = Ledger.connect(other, schema)
    try:
        old.init_schema(reset=True)
        # each database's incarnation, as a running server claims it, shown as the page's
        pooled, direct = (incarnation.current(conn, led.schema(), led.schema()) for conn in (led.conn, old.conn))
        monkeypatch.setenv("RECEIPTDB_DSN", pgbouncer)
        monkeypatch.setenv("RECEIPTDB_POOLER", "transaction")
        monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", other)
        watch = dbwatch.DatabaseWatch(lambda: psycopg.connect(other, autocommit=True), lambda c: incarnation.current(
            c, led.schema(), led.schema()), lambda: incarnation.current(led.conn, led.schema(), led.schema()))
        assert watch.tick()["direct"] == dbwatch.DIFFERENT  # ReceiptDBDirectDsnMismatch: == 0
        d = Drill("database-failover", led.schema(), capsys,
                  shown={address(pgbouncer): "pgbouncer.internal:6432", address(DIRECT_DSN): "db.internal:5432",
                         direct: "7fc01e3f-772a-487f-b22c-deaf04d482f3", pooled: "875a4b98-3e64-4c61-afee-7daaf8a3f442"})
        d.step("confirm")
        monkeypatch.setenv("RECEIPTDB_DIRECT_DSN", DIRECT_DSN)  # the page's fix
        d.step("cleared")
        watch.connect = lambda: psycopg.connect(DIRECT_DSN, autocommit=True)
        watch._close()
        assert watch.tick()["direct"] == dbwatch.SAME
        watch.stop()
        d.finish()
    finally:
        old.conn.execute(f"DROP SCHEMA IF EXISTS {old.schema()} CASCADE")
        old.close()
        led.close()


def test_read_only_database(capsys, monkeypatch):
    """The database set read-only (`default_transaction_read_only`, as a provider's read-only mode sets it): every
    connection is refused (`target_session_attrs=read-write`), so the check can't connect; lifted, it can."""
    schema = "receipt_test_drill_read_only"
    ledger(schema).close()
    monkeypatch.setenv("RECEIPTDB_DSN", DSN + ("&" if "?" in DSN else "?") + "options=-c%20default_transaction_read_only%3Don")
    monkeypatch.setenv("RECEIPTDB_POOLER", "session")
    monkeypatch.delenv("RECEIPTDB_DIRECT_DSN", raising=False)
    port = address(DSN).rsplit(":", 1)[1]
    d = Drill("read-only-database", schema, capsys, shown={address(DSN): "db.internal:5432",
                                                           f'"127.0.0.1", port {port}': '"10.0.4.12", port 5432'})
    d.step("confirm")
    monkeypatch.setenv("RECEIPTDB_DSN", DSN)  # the page's fix: read-only lifted
    d.step("cleared")
    d.finish()
