"""bench.realism's settling and memory (roadmap M5-43, M5-31): the load settles before the timed arms, by a CHECKPOINT
or, refused one, by waiting for the checkpointer, and the step says which, with the checkpointer's counters around
the load; the cascade records each phase's own peak memory where Linux can reset the high-water mark."""

import json
import sys
import threading

import psycopg
import pytest
from psycopg.rows import dict_row

pytest.importorskip("numpy")

from bench import realism  # noqa: E402
from tests.helpers import DIRECT_DSN  # noqa: E402

DIRECT = DIRECT_DSN  # SET ROLE is session state: not through a transaction pooler


@pytest.fixture
def conn():
    try:
        c = psycopg.connect(DIRECT, autocommit=True, row_factory=dict_row)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    yield c
    c.close()


@pytest.fixture
def plain(conn):
    """The connection as a role without pg_checkpoint, as a bench user that isn't the server's superuser."""
    if not conn.execute("SELECT rolsuper OR rolcreaterole AS ok FROM pg_roles WHERE rolname = current_user").fetchone()["ok"]:
        pytest.skip("needs a role that can create roles")
    role = "receipt_test_nocheckpoint"
    conn.execute(f"DROP ROLE IF EXISTS {role}")
    conn.execute(f"CREATE ROLE {role} NOSUPERUSER NOLOGIN")
    conn.execute(f"SET ROLE {role}")
    yield conn
    conn.execute("RESET ROLE")
    conn.execute(f"DROP ROLE {role}")


def test_the_counters_name_their_view_and_see_a_checkpoint(conn):
    before = realism.checkpoint_counters(conn)
    pg17 = conn.execute("SHOW server_version_num").fetchone()["server_version_num"] >= "170000"
    assert before["view"] == ("pg_stat_checkpointer" if pg17 else "pg_stat_bgwriter")
    conn.execute("CREATE TEMP TABLE t AS SELECT g FROM generate_series(1, 1000) g")  # some WAL
    assert realism.settle(conn, realism.checkpoint_counters(conn))["how"] == "CHECKPOINT"
    after = realism.checkpoint_counters(conn)
    requested = (lambda c: c["checkpointer"]["num_requested"]) if pg17 else (lambda c: c["bgwriter"]["checkpoints_req"])
    assert requested(after) > requested(before)
    assert after["wal_lsn_bytes"] > before["wal_lsn_bytes"] and "stats_reset" not in after["bgwriter"]
    # the checkpoint finished past the WAL the load wrote: what the wait without the privilege looks for
    assert realism.last_checkpoint_redo(conn) >= before["wal_lsn_bytes"]


def test_without_the_privilege_it_waits_for_the_checkpointer(plain):
    after_load = realism.checkpoint_counters(plain)
    other = psycopg.connect(DIRECT, autocommit=True)  # the server's next checkpoint, in half a second
    timer = threading.Timer(0.5, lambda: other.execute("CHECKPOINT"))
    timer.start()
    try:
        out = realism.settle(plain, after_load, poll_s=0.1, limit_s=30)
    finally:
        timer.join()
        other.close()
    assert out["how"].startswith("waited for the checkpointer (CHECKPOINT refused: permission denied")
    assert "gave up" not in out["how"] and 0.3 < out["settle_s"] < 30


def test_a_wait_that_runs_out_says_so(plain):
    never = {"wal_lsn_bytes": 2**62}  # a load whose WAL no checkpoint will pass
    out = realism.settle(plain, never, poll_s=0.05, limit_s=0.2)
    assert "gave up after 0 s" in out["how"] and "the load's tail may be in the timed arms" in out["how"]


def test_the_step_settles_before_the_timed_arms_and_says_so(tmp_path, monkeypatch, capsys):
    arms = []

    def selectivity(led, *a):  # the first timed arm: the load has settled by then
        arms.append((led.schema(), realism.last_checkpoint_redo(led.conn)))
        return {"index": {}}
    monkeypatch.setattr(realism, "SCHEMA", "receipt_test_realism")
    monkeypatch.setattr(realism, "selectivity", selectivity)
    out = tmp_path / "realism.json"
    try:
        realism.main(["--chunks", "2000", "--queries", "2", "--parts", "selectivity", "--out", str(out)])
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    result = json.loads(out.read_text())
    settle = result["settle"]
    assert settle["how"] == "CHECKPOINT" and settle["settle_s"] >= 0
    assert {"before load", "after load", "before the timed arms"} <= set(settle)
    assert settle["after load"]["wal_lsn_bytes"] > settle["before load"]["wal_lsn_bytes"]  # the load's WAL
    load, settled = settle["during the load"], settle["during the settle"]
    assert load["wal_bytes"] == settle["after load"]["wal_lsn_bytes"] - settle["before load"]["wal_lsn_bytes"] > 0
    assert load["checkpoints_timed"] >= 0 and load["checkpoints_requested"] >= 0
    assert settled["checkpoints_requested"] >= 1  # the settle's CHECKPOINT, which wrote the load's buffers
    assert settled["buffers_written"] > 0 and settled["write_time_ms"] >= 0 and settled["sync_time_ms"] >= 0
    schema, redo = arms[0]
    assert redo >= settle["after load"]["wal_lsn_bytes"]  # checkpointed past it before the first arm
    assert '{"settle": {"how": "CHECKPOINT"' in capsys.readouterr().out
    with psycopg.connect(DIRECT, autocommit=True) as c:
        c.execute(f'DROP SCHEMA "{schema}" CASCADE')  # the suite's own name for it (a suffix per run)


def test_each_phase_memory_resets_the_high_water_mark(tmp_path):
    proc = tmp_path / "proc"
    proc.mkdir()
    (proc / "clear_refs").write_text("")
    status = proc / "status"
    status.write_text("Name:\tpython\nVmHWM:\t 4096 kB\nVmRSS:\t 2048 kB\n")
    mem = realism.PhaseMemory(proc)
    assert mem.skip is None
    (proc / "clear_refs").write_text("")
    mem.start("relabel")
    assert (proc / "clear_refs").read_text() == "5"  # the reset: VmHWM back to the current RSS
    status.write_text("VmHWM:\t 10240 kB\nVmRSS:\t 3072 kB\n")
    mem.end("relabel")
    assert mem.result() == {"relabel": {"start_mb": 2, "peak_mb": 10, "rise_mb": 8}}


def test_phase_memory_skips_cleanly_where_it_cannot_reset(tmp_path):
    mem = realism.PhaseMemory(tmp_path / "missing")
    mem.start("load")
    mem.end("load")
    assert mem.result().startswith("not measured: FileNotFoundError")
    if not sys.platform.startswith("linux"):
        assert realism.PhaseMemory().result().startswith("not measured: needs Linux's /proc/self/clear_refs")


@pytest.mark.parametrize("pg17", [True, False])
def test_the_deltas_read_either_view(pg17):
    def snap(n, wal):
        row = {"timed": n, "req": 2 * n, "buf": 10 * n, "wt": 1.5 * n, "st": 0.5 * n}
        if pg17:
            return {"checkpointer": {"num_timed": row["timed"], "num_requested": row["req"], "buffers_written": row["buf"],
                                     "write_time": row["wt"], "sync_time": row["st"]}, "wal_lsn_bytes": wal}
        return {"bgwriter": {"checkpoints_timed": row["timed"], "checkpoints_req": row["req"],
                             "buffers_checkpoint": row["buf"], "checkpoint_write_time": row["wt"],
                             "checkpoint_sync_time": row["st"]}, "wal_lsn_bytes": wal}
    assert realism.counters_delta(snap(1, 100), snap(3, 400)) == {
        "wal_bytes": 300, "checkpoints_timed": 2, "checkpoints_requested": 4, "buffers_written": 20,
        "write_time_ms": 3.0, "sync_time_ms": 1.0}


def test_the_levels_arm_relabels_each_shape(tmp_path, monkeypatch):
    """P38: `--parts levels` builds bench/levels.py's five shapes and relabels each (small here, with every relabel
    staged), recording whether pg_stat_statements was reset before it."""
    from receiptdb import ledger as ledger_mod
    monkeypatch.setattr(ledger_mod, "_inline_bound", lambda: 0)
    out = tmp_path / "levels.json"
    try:
        realism.main(["--parts", "levels", "--levels-scale", "0.005", "--out", str(out)])
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    result = json.loads(out.read_text())["levels"]
    assert list(result) == ["fan-out", "fan-out in corpus", "small stage", "deep DAG", "hub"]
    for shape, r in result.items():
        assert r["relabel_s"] >= 0 and r["cascade"] > 0 and isinstance(r["statements_reset"], bool), (shape, r)
        assert not r["statements_reset"] or r["levelling"], (shape, r)  # where it was reset, the levelling is listed
        # M5-54: the relabel ran in a session of its own, fresh, and its buffers were fixed at the size it aimed for
        # (behind a transaction pooler it aims for none and the session's setting stands).
        rs = r["relabel_session"]
        assert rs["fresh_session"] and rs["count"] == r["cascade"] + 1, (shape, rs)
        from receiptdb import pooling
        assert (rs["temp_buffers_target"] is None) == pooling.transaction_mode(), (shape, rs)
        assert rs["temp_buffers_fixed_at"] == (rs["temp_buffers_target"] or rs["temp_buffers_setting"]), (shape, rs)
