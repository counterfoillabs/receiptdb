"""GH-7 pieces 1 and 2 (its design in the internal notes): the search index build's memory. The estimate is pgvector's
own allocation, the ask is min(need, max(cap, server's)) over the vectors the index holds, a build that leaves memory
is never silent (the NOTICE captured and recorded in the result, `ann_index_state`, `/v1/status`, `receipt index
status` and the support bundle), and a parallel build short of /dev/shm is recognised on untranslated fields, retried
on one core and recorded; `receipt index build --dry-run` (and `--probe`) builds nothing."""

import json
import logging
import types

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, annbuild, cli, config
from tests import isolation

EMB = HashEmbedder("hash-bow@v1", dim=256)
SCHEMA = isolation.scoped("receipt_test_ann_build")  # the run's name already: the CLI's bundle opens it as named
CORPUS = 3000  # m=16 at 256 dimensions: about 3.5 MB of graph, so a 1 MB build leaves memory


# ---------------------------------------------------------------- the arithmetic and the words (no database)

@pytest.mark.parametrize(("dim", "m", "bytes_"), [(64, 16, 843), (384, 16, 1483), (384, 24, 1738), (768, 24, 2506),
                                                  (1536, 24, 4042), (3072, 24, 7114)])
def test_the_estimate_is_pgvectors_own_allocation(dim, m, bytes_):
    """The design's table: a build on one core, halfvec (2 bytes a dimension)."""
    assert round(annbuild.hnsw_element_bytes(dim, m)) == bytes_


def test_the_estimate_matches_the_measured_builds():
    # The parallel figure of a plain 32-bit index: the 10M build of 2026-12-02 left memory at 2,474 bytes a vector.
    assert round(annbuild.hnsw_element_bytes(384, 24, value_bytes=4, serial=False), 1) == 2473.4
    # A serial build needs the allocation headers more: 1,738 against 1,705 at 384 and m=24 (halfvec).
    assert round(annbuild.hnsw_element_bytes(384, 24, serial=False), 1) == 1705.4
    assert [annbuild.build_need_mb(n, 384, 24) for n in (500_000, 1_000_000, 2_000_000, 10_000_000, 50_000_000)] == \
        [934, 1804, 3544, 17464, 87068]


def test_the_ask_is_the_need_bounded_by_the_cap_or_the_servers_setting():
    assert annbuild.build_ask(1804, 2048, 64) == (1804, "setting")       # fits under the cap: the need
    assert annbuild.build_ask(17464, 2048, 64) == (2048, "setting")      # an explicit cap is the cap
    assert annbuild.build_ask(1804, 2048, 8192) == (1804, "server")      # a server setting above the need: the need
    assert annbuild.build_ask(17464, 2048, 8192) == (8192, "server")     # above the cap, below the need: the server's
    assert annbuild.build_ask(1804, 0, 64) == (None, "server")           # 0: leave the server's setting


class _Fake(Exception):
    def __init__(self, sqlstate, message, source_file):
        super().__init__(message)
        self.sqlstate, self.diag = sqlstate, types.SimpleNamespace(source_file=source_file)


def test_shared_memory_failures_are_told_apart_on_untranslated_fields():
    # The source file decides, whatever language the message is in (lc_messages)
    assert annbuild.shared_memory_failure(_Fake("53100", "konnte Shared-Memory-Segment nicht vergrößern", "dsm_impl.c")) == "short"
    assert annbuild.shared_memory_failure(_Fake("53100", 'could not extend file "base/1/2": No space left', "md.c")) is None
    assert annbuild.shared_memory_failure(_Fake("53200", "could not resize shared memory segment: Cannot allocate "
                                                         "memory", "dsm_impl.c")) == "limit"
    assert annbuild.shared_memory_failure(_Fake("53200", "out of shared memory", "lock.c")) is None
    assert annbuild.shared_memory_failure(_Fake("57014", "canceling statement", None)) is None
    # Without a source file, the English message
    assert annbuild.shared_memory_failure(psycopg.errors.DiskFull(
        'could not resize shared memory segment "/PostgreSQL.1" to 2144374272 bytes: No space left on device')) == "short"
    assert annbuild.shared_memory_failure(psycopg.errors.DiskFull("could not extend file")) is None
    assert annbuild.asked_mb(psycopg.errors.DiskFull('... to 2144374272 bytes: No space left')) == 2045
    assert annbuild.asked_mb(psycopg.errors.DiskFull("no size")) is None


def test_the_notice_and_the_texts():
    assert annbuild.spilled_after("hnsw graph no longer fits into maintenance_work_mem after 1256000 tuples") == 1256000
    assert annbuild.spilled_after("hnsw graph no longer fits into maintenance_work_mem") == 0
    assert annbuild.spilled_after('table "t" does not exist, skipping') is None and annbuild.spilled_after(None) is None
    before = annbuild.before_text("bge-small", "receipt", 10_000_000, 17464, 2048, "setting")
    assert "needs 17,464 MB to build in memory and gets 2,048 MB (RECEIPTDB_INDEX_BUILD_MEMORY_MB)" in before
    assert "about 88% of it will be built on disk" in before and "Set RECEIPTDB_INDEX_BUILD_MEMORY_MB to 17464" in before
    assert "Give it 17464MB" in annbuild.before_text("m", "s", 1, 17464, 2048, "caller")
    build = {"memory_mb": 2048, "needed_mb": 17464, "in_memory": False, "spilled_after": 1256000, "serial_retry": True}
    assert "left memory after 1,256,000 vectors" in annbuild.after_text("m", "s", build)
    assert "left memory part-way" in annbuild.after_text("m", "s", {**build, "spilled_after": 0})
    said = annbuild.describe_build(build)
    assert "last built with 12% of its graph in memory (2,048 of 17,464 MB)" in said and "on one core" in said
    assert annbuild.describe_build(annbuild.unknown_build()) == "" and annbuild.describe_build(None) == ""
    assert "(? of 17,464 MB)" in annbuild.describe_build({**build, "memory_mb": None, "serial_retry": False})
    assert "1,500 MB of shared memory (/dev/shm)" in annbuild.short_text("m", "s", 1500)
    assert "not retried" in annbuild.limit_text("m", "s", None) and "? MB" in annbuild.limit_text("m", "s", None)


# ---------------------------------------------------------------- the boundary: the arithmetic against pgvector

@pytest.fixture(scope="module")
def dsn():
    dsn = config.get("RECEIPTDB_DIRECT_DSN") or config.get("RECEIPTDB_DSN")
    try:
        psycopg.connect(dsn, connect_timeout=3).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    return dsn


@pytest.mark.parametrize("parallel", [False, True], ids=["serial", "parallel"])
def test_the_boundary_pins_the_arithmetic(dsn, parallel):
    """12,100 vectors of ReceiptDB's index shape (halfvec(384), cosine, m=24). Parallel: with the graph's memory, the
    4 MB a parallel build keeps back and 2 MB more pgvector says nothing; at 90% of it, it says the graph left memory,
    at the count the arithmetic predicts within 1%. Serial: memory moves in blocks of about 1 MB, so the size is pinned
    at a block edge instead. 12,100 vectors are 20.05 MB at the serial figure (1,738 bytes) and 19.68 MB at the
    parallel one (1,705): given 20.02 MB, the build leaves memory only if the allocation headers are real, so the test
    fails if the arithmetic drops them (and it fits at 21.02). Fails the day pgvector's structs or its NOTICE change."""
    n = 12_100
    conn = psycopg.connect(dsn, autocommit=True)
    notices: list[int] = []
    conn.add_notice_handler(lambda d: notices.append(annbuild.spilled_after(d.message_primary)))
    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS receipt_test_ann_boundary")
        conn.execute("SET search_path TO receipt_test_ann_boundary, public")
        conn.execute("DROP TABLE IF EXISTS boundary")
        conn.execute(f"CREATE UNLOGGED TABLE boundary (v halfvec(384)) WITH (parallel_workers = {int(parallel)})")
        conn.execute("SELECT setseed(0.7)")
        conn.execute("INSERT INTO boundary SELECT (SELECT array_agg(random()) FROM generate_series(1, 384) WHERE g > 0)"
                     "::halfvec(384) FROM generate_series(1, %s) g", (n,))
        conn.execute(f"SET max_parallel_maintenance_workers = {int(parallel)}")
        conn.execute("SET client_min_messages = notice")
        kept = annbuild.PARALLEL_KEPT_BACK_MB if parallel else 0
        graph = annbuild.graph_mb(n, 384, 24, serial=not parallel)

        def build(memory_mb: float) -> list[int]:
            notices.clear()
            conn.execute(f"SET maintenance_work_mem = '{int(memory_mb * 1024)}kB'")
            conn.execute("CREATE INDEX boundary_idx ON boundary USING hnsw (v halfvec_cosine_ops) "
                         "WITH (m = 24, ef_construction = 48)")
            conn.execute("DROP INDEX boundary_idx")
            return [c for c in notices if c is not None]

        if parallel:
            assert build(graph + kept + 2) == []
            short = 0.9 * graph + kept
            spilled = build(short)
            assert len(spilled) == 1, spilled
            predicted = (short - kept) * 2**20 / annbuild.hnsw_element_bytes(384, 24, serial=False)
            assert abs(spilled[0] - predicted) <= 0.01 * predicted, (spilled, predicted)
        else:
            edge = 20.02  # just past the 20 MB block edge: the serial graph is above it, the parallel figure below
            spills = graph > 20.0  # what the arithmetic says: without the headers' 8 bytes x 4 it would say no
            spilled = build(edge)
            assert bool(spilled) == spills, (spilled, graph)
            predicted = edge * 2**20 / annbuild.hnsw_element_bytes(384, 24)
            assert abs(spilled[0] - predicted) <= 0.005 * predicted, (spilled, predicted)
            assert build(edge + 1) == []
    finally:
        conn.execute("DROP SCHEMA IF EXISTS receipt_test_ann_boundary CASCADE")
        conn.close()


# ---------------------------------------------------------------- the product's builds

@pytest.fixture(scope="module")
def corpus(dsn):
    led = Ledger.connect(dsn, SCHEMA)
    led.init_schema(reset=True)
    src = led.put_source("source", "doc://build-memory", {"trust": "verified", "license": "internal"})
    for start in range(0, CORPUS, 1000):
        ids = led.derive_many([{"kind": "chunk", "payload": f"topic{i % 53} item{i} words {i * 7}", "inputs": [src],
                                "transform": "split@1"} for i in range(start, start + 1000)])
        led.embed_many(ids, EMB)
    led.close()
    return dsn


@pytest.fixture
def led(corpus):
    led = Ledger.connect(corpus, SCHEMA)
    led.drop_ann_index(EMB.model)
    led.conn.execute("UPDATE vectors SET retired = false WHERE retired")
    led.conn.execute("ALTER TABLE vectors RESET (parallel_workers)")
    yield led
    led.conn.execute("ALTER TABLE vectors RESET (parallel_workers)")
    led.close()


def session(led) -> dict:
    """The four settings a build sets, as the session has them."""
    return led.conn.execute("SELECT current_setting('client_min_messages') AS c, current_setting('statement_timeout') "
                            "AS t, current_setting('maintenance_work_mem') AS m, "
                            "current_setting('max_parallel_maintenance_workers') AS w").fetchone()


def _messages(caplog) -> str:
    return "\n".join(r.getMessage() for r in caplog.records)


@pytest.mark.parametrize("quiet", [False, True], ids=["notice", "client_min_messages-warning"])
@pytest.mark.parametrize("concurrently", [True, False], ids=["concurrently", "in-a-transaction"])
def test_a_build_that_leaves_memory_is_said_and_recorded_everywhere(led, caplog, capsys, tmp_path, quiet,
                                                                      concurrently):
    """1 MB for a graph of about 3.5 MB: the warning before, pgvector's NOTICE captured (even with the session at
    `warning`, which would drop it), the warning after, and the record in the result, `ann_index_state`, `/v1/status`,
    `receipt index status` (text and --json) and the support bundle. The session's own settings are put back."""
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    from tests.test_support_bundle import unpack
    if quiet:
        led.conn.execute("SET client_min_messages = warning")
    led.conn.execute("SET statement_timeout = '123s'")
    with caplog.at_level(logging.WARNING, logger="receiptdb.ledger"):
        if concurrently:
            out = led.create_ann_index(EMB.model, maintenance_work_mem="1MB")
        else:
            with led.conn.transaction():
                out = led.create_ann_index(EMB.model, maintenance_work_mem="1MB")
                inside = session(led)  # still in the caller's transaction: the build's SET LOCALs are put back
    build = out["build"]
    assert build["in_memory"] is False and 0 < build["spilled_after"] < CORPUS, build
    assert (build["memory_mb"], build["cap"], build["serial_retry"]) == (1, "caller", False)
    assert build["needed_mb"] == annbuild.build_need_mb(CORPUS, EMB.dim, 16) and build["seconds"] >= 0
    said = _messages(caplog)
    assert "needs 67 MB to build in memory and gets 1 MB (the maintenance_work_mem asked for)" in said
    assert f"left memory after {build['spilled_after']:,} vectors" in said
    caller = {"c": "warning" if quiet else "notice", "t": "123s", "m": "64MB", "w": "2"}
    assert session(led) == caller                                               # the caller's, put back
    if not concurrently:
        assert inside == caller
    state = led.ann_index_state(EMB.model)
    assert state["state"] == "ready" and state["build"] == build
    with TestClient(create_app(schema=SCHEMA, api_key="k" * 32)) as client:
        status = client.get("/v1/status", headers={"Authorization": f"Bearer {'k' * 32}"}).json()
        ready = client.get("/ready").json()
    assert status["ann_index"]["build"] == build
    assert ready["ann_index"]["build"] == build                                 # /ready carries it too
    capsys.readouterr()
    cli.main(["--schema", SCHEMA, "index", "status", "--json"])
    assert json.loads(capsys.readouterr().out)["build"] == build
    cli.main(["--schema", SCHEMA, "index", "status"])
    text = capsys.readouterr().out
    assert "% of its graph in memory (1 of 67 MB): the next rebuild will be as slow" in text, text
    cli.main(["--schema", SCHEMA, "support-bundle", "--out", str(tmp_path / "b.tgz")])
    ledgers = json.loads(unpack((tmp_path / "b.tgz").read_bytes())["ledgers.json"])["ledgers"]
    assert next(e for e in ledgers if e["schema"] == SCHEMA)["search_index"]["build"] == build, ledgers


def test_a_parallel_build_that_leaves_memory_is_recorded_through_the_product(led, caplog):
    led.conn.execute("ALTER TABLE vectors SET (parallel_workers = 1)")  # plans a worker whatever the memory
    with caplog.at_level(logging.WARNING, logger="receiptdb.ledger"):
        out = led.create_ann_index(EMB.model, maintenance_work_mem="5MB", parallel_workers=1)
    assert out["build"]["in_memory"] is False and out["build"]["spilled_after"] > 0, out["build"]
    assert "left memory after" in _messages(caplog)


def test_a_build_that_fits_says_nothing_and_asks_only_the_need(led, caplog, monkeypatch):
    monkeypatch.setenv("RECEIPTDB_INDEX_BUILD_MEMORY_MB", "2048")
    led.conn.execute("SET maintenance_work_mem = '700MB'")  # a generous server: the build still asks only the need
    with caplog.at_level(logging.WARNING, logger="receiptdb.ledger"):
        out = led.create_ann_index(EMB.model)
    need = annbuild.build_need_mb(CORPUS, EMB.dim, 16)
    assert out["maintenance_work_mem"] == f"{need}MB"
    assert out["build"] == {"memory_mb": need, "needed_mb": need, "cap": "setting", "in_memory": True,
                            "spilled_after": None, "serial_retry": False, "seconds": out["build"]["seconds"]}
    assert "memory" not in _messages(caplog)
    assert led.conn.execute("SHOW maintenance_work_mem").fetchone()["maintenance_work_mem"] == "700MB"


def test_the_ask_follows_the_live_count_after_a_prune(led, monkeypatch):
    """Retired vectors are left out of the index, so out of its memory too; the parameters keep every vector."""
    monkeypatch.setenv("RECEIPTDB_INDEX_BUILD_MEMORY_MB", "2048")
    monkeypatch.setattr(annbuild, "MARGIN", 20.0)  # so the counts' difference shows in whole megabytes
    led.create_ann_index(EMB.model)
    led.conn.execute("UPDATE vectors SET retired = true WHERE id IN (SELECT id FROM vectors ORDER BY id LIMIT %s)",
                     (CORPUS // 2,))
    out = led.create_ann_index(EMB.model, rebuild=True)
    assert out["replaced"] and out["vectors"] == CORPUS
    assert out["build"]["needed_mb"] == annbuild.build_need_mb(CORPUS - CORPUS // 2, EMB.dim, 16)
    assert out["build"]["needed_mb"] < annbuild.build_need_mb(CORPUS, EMB.dim, 16)
    assert led.ann_index_state(EMB.model)["build"]["needed_mb"] == out["build"]["needed_mb"]


@pytest.mark.parametrize("concurrently", [True, False], ids=["concurrently", "in-a-transaction"])
def test_a_short_dev_shm_in_its_real_state_is_retried_on_one_core_and_recorded(led, caplog, monkeypatch, concurrently):
    """CI's Postgres has a 1 GB /dev/shm: a parallel build given 1,500 MB fails at once with the real 53100 from
    dsm_impl.c, and the build runs again on one core: said with the size, and `serial_retry` in the result and the
    status. Where /dev/shm holds it the test skips, and CI's strict skips fail it (tests/skips.py): a runner change
    must not remove the only real 53100 silently."""
    monkeypatch.setenv("RECEIPTDB_INDEX_BUILD_MEMORY_MB", "4096")
    monkeypatch.setattr(annbuild, "build_need_mb", lambda rows, dim, m, value_bytes=2: 1500)
    led.conn.execute("ALTER TABLE vectors SET (parallel_workers = 1)")
    with caplog.at_level(logging.WARNING, logger="receiptdb.ledger"):
        if concurrently:
            out = led.create_ann_index(EMB.model)
        else:
            with led.conn.transaction():
                out = led.create_ann_index(EMB.model)
    if not out["build"]["serial_retry"]:
        pytest.skip("the database's /dev/shm held a 1,500 MB parallel build (CI's has 1 GB)")
    assert out["state"] == "ready" and out["build"]["in_memory"] is True and out["build"]["memory_mb"] == 1500
    said = _messages(caplog)  # the size from the error: the segment PostgreSQL asked for, a little under 1,500 MB
    assert f"could not give a parallel build of the hash-bow@v1 index in schema {led.schema()} 1,4" in said, said
    assert "MB of shared memory (/dev/shm); building on one core instead" in said
    assert led.ann_index_state(EMB.model)["build"]["serial_retry"] is True


def test_memory_refused_and_a_full_disk_are_not_retried(led, caplog, monkeypatch):
    """53200 with the resize text (ENOMEM: a memory limit) is said in its own words and not retried; 53100 from a full
    disk and 53200's lock table are not retried either."""
    monkeypatch.setenv("RECEIPTDB_INDEX_BUILD_MEMORY_MB", "2048")
    execute = led.conn.execute
    for error, said in ((psycopg.errors.OutOfMemory('could not resize shared memory segment "/PostgreSQL.1" to '
                                                    '1048576000 bytes: Cannot allocate memory'), "not retried"),
                        (psycopg.errors.DiskFull('could not extend file "base/1/2": No space left on device'), None),
                        (psycopg.errors.OutOfMemory("out of shared memory"), None)):
        seen: list[str] = []

        def failing(query, params=None, _error=error, _seen=seen, **kw):
            text = query if isinstance(query, str) else query.as_string(led.conn)
            if "CREATE INDEX" in text:
                _seen.append(text)
                raise _error
            return execute(query, params, **kw)

        monkeypatch.setattr(led.conn, "execute", failing)
        caplog.clear()
        with caplog.at_level(logging.WARNING, logger="receiptdb.ledger"), pytest.raises(type(error)):
            led.create_ann_index(EMB.model)
        monkeypatch.setattr(led.conn, "execute", execute)
        assert len(seen) == 1, error                                         # one attempt: no retry on one core
        assert ("1,000 MB of memory" in _messages(caplog) and said in _messages(caplog)) if said else \
            "one core" not in _messages(caplog)


def test_dry_run_builds_nothing_and_prints_the_plan(led, capsys, monkeypatch):
    monkeypatch.setenv("RECEIPTDB_INDEX_BUILD_MEMORY_MB", "2048")
    capsys.readouterr()
    cli.main(["--schema", SCHEMA, "index", "build", "--dry-run", "--json"])
    plan = json.loads(capsys.readouterr().out)
    need = annbuild.build_need_mb(CORPUS, EMB.dim, 16)
    assert plan["dry_run"] and (plan["vectors"], plan["m"], plan["needed_mb"], plan["memory_mb"]) == (CORPUS, 16, need, need)
    assert plan["in_memory_share"] == 1.0 and plan["cap"] == "setting" and "probe" not in plan
    assert led.ann_index_state(EMB.model)["state"] == "missing"                  # nothing built
    cli.main(["--schema", SCHEMA, "index", "build", "--dry-run", "--maintenance-work-mem", "1MB"])
    text = capsys.readouterr().out
    assert f"needs {need} MB to build in memory and would get 1 MB (the maintenance_work_mem asked for)" in text, text
    assert "% of it on disk" in text and "Nothing built (--dry-run)" in text
    with pytest.raises(SystemExit, match="--probe goes with --dry-run"):
        cli.main(["--schema", SCHEMA, "index", "build", "--probe"])
    assert led.ann_index_state(EMB.model)["state"] == "missing"


def test_the_plan_reads_the_servers_parallel_settings(led, monkeypatch):
    monkeypatch.setenv("RECEIPTDB_INDEX_BUILD_MEMORY_MB", "0")                    # the server's setting
    led.conn.execute("SET max_parallel_maintenance_workers = 0")
    plan = led.ann_build_plan(EMB.model, m=24)
    assert plan["cap"] == "server" and plan["m"] == 24 and plan["parallel"]["shm_mb"] == 0
    from receiptdb.cli import _describe_plan
    assert "no parallel workers" in _describe_plan(plan)
    led.conn.execute("SET max_parallel_maintenance_workers = 2")
    plan = led.ann_build_plan()
    assert plan["parallel"]["shm_mb"] == plan["memory_mb"] and plan["parallel"]["workers"] == 2
    assert "/dev/shm" in _describe_plan({**plan, "parallel": {**plan["parallel"], "dynamic_shared_memory_type": "posix"}})
    assert "may cover" in _describe_plan({**plan, "parallel": {**plan["parallel"], "pool_may_cover": True}})
    led.conn.execute("RESET max_parallel_maintenance_workers")
    with pytest.raises(Exception, match="no other@v1 vectors"):
        led.ann_build_plan("other@v1")


def test_the_probe_at_2gb_against_a_1gb_dev_shm_says_no_and_leaves_nothing(led, capsys):
    """`--probe` really asks: a ten-row parallel build at the plan's memory, rolled back whatever happens."""
    capsys.readouterr()
    cli.main(["--schema", SCHEMA, "index", "build", "--dry-run", "--probe", "--maintenance-work-mem", "2GB", "--json"])
    probe = json.loads(capsys.readouterr().out)["probe"]
    if probe["granted"]:
        pytest.skip("the database's /dev/shm held a 2 GB parallel build (CI's has 1 GB)")
    assert (probe["memory_mb"], probe["sqlstate"], probe["shared_memory"]) == (2048, "53100", "short"), probe
    assert not led.conn.execute("SELECT count(*) AS n FROM pg_class WHERE relname LIKE 'receiptdb_build_probe%%'"
                                ).fetchone()["n"]
    cli.main(["--schema", SCHEMA, "index", "build", "--dry-run", "--probe", "--maintenance-work-mem", "2GB"])
    assert "Probe: the server could not give a parallel build 2,048 MB of shared memory" in capsys.readouterr().out
    small = led.probe_build_memory(64)
    assert small["granted"] and small["error"] is None
    assert not led.conn.execute("SELECT count(*) AS n FROM pg_class WHERE relname LIKE 'receiptdb_build_probe%%'"
                                ).fetchone()["n"]
    with led.conn.transaction(), pytest.raises(Exception, match="outside one"):
        led.probe_build_memory(64)


@pytest.mark.parametrize("in_transaction", [False, True])
def test_an_adopted_index_reads_unknown_and_says_nothing_about_memory(led, caplog, in_transaction):
    """An index whose client died after PostgreSQL finished it: nobody saw that build end, so `in_memory` is null, and
    taking it up (no build: inside a transaction the CREATE is a no-op) says nothing about memory."""
    from receiptdb.ledger import _ann_name
    led.conn.execute(f"CREATE INDEX CONCURRENTLY {_ann_name(EMB.model)} ON vectors USING hnsw "
                     f"((embedding::halfvec({EMB.dim})) halfvec_cosine_ops) WHERE model = '{EMB.model}' AND NOT retired")
    with caplog.at_level(logging.WARNING, logger="receiptdb.ledger"):
        if in_transaction:
            with led.conn.transaction():
                out = led.create_ann_index(EMB.model, maintenance_work_mem="1MB")
        else:
            out = led.create_ann_index(EMB.model, maintenance_work_mem="1MB")
    assert out["adopted"] and out["build"] == annbuild.unknown_build()
    assert led.ann_index_state(EMB.model)["build"]["in_memory"] is None
    assert "memory" not in _messages(caplog)


def test_the_probe_says_plainly_when_it_cannot_ask(led, monkeypatch):
    """No parallel workers planned: nothing is asked (a forced worker would ask what no build asks). A role without
    CREATE on the schema, or a read-only session as on a standby: said so, not a raw 42501 or 25006."""
    led.conn.execute("SET max_parallel_maintenance_workers = 0")
    out = led.probe_build_memory(64)
    assert out["granted"] is None and "max_parallel_maintenance_workers is 0" in out["error"]
    from receiptdb.cli import _describe_plan
    plan = led.ann_build_plan(EMB.model)
    assert "Probe: not probed: max_parallel_maintenance_workers is 0" in _describe_plan({**plan, "probe": out})
    led.conn.execute("RESET max_parallel_maintenance_workers")
    led.conn.execute("SET default_transaction_read_only = on")                  # as a standby answers
    out = led.probe_build_memory(64)
    led.conn.execute("RESET default_transaction_read_only")
    assert (out["granted"], out["sqlstate"]) == (None, "25006") and "not a standby" in out["error"]
    role = f"receipt_nocreate_{led.conn.info.backend_pid}"
    led.conn.execute(f"CREATE ROLE {role} NOLOGIN")
    try:
        led.conn.execute(f"GRANT USAGE ON SCHEMA {led.schema()} TO {role}")
        led.conn.execute(f"SET ROLE {role}")
        out = led.probe_build_memory(64)
        led.conn.execute("RESET ROLE")
        assert (out["granted"], out["sqlstate"]) == (None, "42501") and "needs CREATE on the schema" in out["error"]
    finally:
        led.conn.execute("RESET ROLE")
        led.conn.execute(f"REVOKE ALL ON SCHEMA {led.schema()} FROM {role}")
        led.conn.execute(f"DROP ROLE {role}")


def test_all_tenants_probe_once_per_size(led, monkeypatch, capsys):
    """`--all-tenants --probe` asks the database once for every ledger under the same memory, not once per schema."""
    from receiptdb import cli as cli_mod
    calls: list[int] = []
    real = Ledger.probe_build_memory

    def counted(self, memory_mb):
        calls.append(memory_mb)
        return real(self, memory_mb)

    monkeypatch.setattr(Ledger, "probe_build_memory", counted)
    monkeypatch.setattr(cli_mod, "_tenant_schemas", lambda conn: [SCHEMA, SCHEMA])
    capsys.readouterr()
    cli.main(["--schema", SCHEMA, "index", "build", "--dry-run", "--probe", "--all-tenants", "--json"])
    lines = [json.loads(x) for x in capsys.readouterr().out.splitlines()]
    assert len(lines) == 3 and len(calls) == 1 and all(x["probe"] == lines[0]["probe"] for x in lines)
