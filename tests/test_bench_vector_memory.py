"""The vector-memory bench (roadmap M5-20): the exact-halfvec ceiling's arithmetic without a database, and a
small real run of the breadth sweep and the repeated builds."""

import json
import subprocess
import sys
from pathlib import Path

import numpy as np
import psycopg
import pytest

from tests.helpers import DSN

ROOT = Path(__file__).resolve().parents[1]


def test_the_ceiling_rounds_to_16_bits_and_measures_in_float64():
    from bench.vector_memory import exact_top, halfvec_ceiling
    a = np.array([0.6, 0.8, 0.0, 0.0])
    b = a + np.array([1e-5, 0.0, 0.0, 0.0])  # differs from a only below float16's spacing at 0.6 (2**-11)
    b /= np.linalg.norm(b)
    vecs = np.array([a, b, [0, 0, 1, 0], [0, 0, 0, 1]], dtype=np.float32)
    qs = np.array([[1, 0, 0, 0], [0, 0, 1, 0]], dtype=np.float32)
    assert np.array_equal(vecs[0].astype(np.float16), vecs[1].astype(np.float16))  # the premise: one 16-bit vector
    truth = exact_top(vecs, qs, 1)
    assert truth == [[1], [2]]  # at 32 bits, b is strictly nearer the first query; the second is unambiguous
    rounded = exact_top(vecs.astype(np.float16), qs.astype(np.float16), 1)
    assert rounded == [[0], [2]]  # rounded, a and b tie: the stable sort keeps a, the lower index
    out = halfvec_ceiling(vecs, qs, truth, 1)
    assert out["recall@1"] == 0.5 and out["queries"] == 2 and "ci95" in out  # the tie costs the first query


def test_the_sweep_and_the_builds_are_reported_apart(tmp_path):
    try:
        psycopg.connect(DSN, connect_timeout=5).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    out = tmp_path / "vm.json"
    run = subprocess.run([sys.executable, "-m", "bench.vector_memory", "--chunks", "2000", "--corpora", "clustered",
                          "--ef-search", "40,100", "--builds", "2", "--queries", "20", "--out", str(out)],
                         cwd=ROOT, capture_output=True, text=True, timeout=300)
    assert run.returncode == 0, run.stderr
    res = json.loads(out.read_text())
    c = res["corpora"]["clustered"]
    assert res["versions"]["pgvector"] and res["build settings"]["max_parallel_maintenance_workers"] is not None
    assert c["ef_search"] == [40, 100] and c["builds"] == 2 and c["maintenance_work_mem"].endswith("MB")
    assert 0 <= c["exact halfvec"]["recall@10"] <= 1
    assert set(c["variants"]) == {"vector", "halfvec", "halfvec, re-ranked 2k"}  # no binary without --binary
    for v in c["variants"].values():
        assert [b["build"] for b in v["builds"]] == [1, 2]
        for b in v["builds"]:
            assert b["notices"] == []  # sized above the 32-bit index: no build spills
            assert set(b["by ef_search"]) == {"40", "100"}
            assert all("ci95" in cell and cell["queries"] == 20 for cell in b["by ef_search"].values())
        for s in v["build spread"].values():
            assert s["min"] <= s["mean"] <= s["max"]
    assert "±" in run.stdout and "builds: mean" in run.stdout  # the interval in every printed cell
    with psycopg.connect(DSN) as conn:  # the schema dropped after
        assert conn.execute("SELECT 1 FROM pg_namespace WHERE nspname = 'receipt_bench_vecmem'").fetchone() is None
