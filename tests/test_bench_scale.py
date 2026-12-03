"""bench.scale's repeated builds (M5-40's acceptance): each build's rows fingerprinted by the IDs they returned, the
breadths searched in a rotated order each build, the mean and range across builds, and the JSON's first-build keys
unchanged for the readers of results-scale.json."""

import json
import subprocess
import sys
from pathlib import Path

import psycopg
import pytest

pytest.importorskip("numpy")

from bench.scale import build_spread, ef_order, fingerprint  # noqa: E402
from tests.helpers import DSN  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]


def test_the_fingerprint_follows_the_ids_and_their_order():
    a = [["r1", "r2"], ["r3"]]
    assert fingerprint(a) == fingerprint([list(x) for x in a]) and len(fingerprint(a)) == 12
    assert fingerprint(a) != fingerprint([["r2", "r1"], ["r3"]])   # order within a list
    assert fingerprint(a) != fingerprint([["r1"], ["r2", "r3"]])   # where one list ends
    assert fingerprint(a) != fingerprint([["r3"], ["r1", "r2"]])   # the queries' order


def test_each_build_searches_the_breadths_in_a_new_order():
    orders = [ef_order([100, 200, 400], b) for b in (1, 2, 3, 4)]
    assert orders[0] == [100, 200, 400]  # the first build as before
    assert [o[0] for o in orders[:3]] == [100, 200, 400]  # each breadth first once in three builds
    assert orders[3] == orders[0] and all(sorted(o) == [100, 200, 400] for o in orders)


def test_the_spread_is_the_mean_and_range_and_counts_distinct_results():
    def build(recall, p50, fp, secs):
        return {"index_build_s": secs,
                "ann_filtered": {"ef_search=100": {"recall@10": recall, "p50_ms": p50, "fingerprint": fp}}}
    spread = build_spread([build(0.98, 3.6, "a", 10.0), build(0.99, 4.0, "b", 12.0), build(0.97, 3.8, "a", 11.0)],
                          [100])
    assert spread["index_build_s"] == {"mean": 11.0, "min": 10.0, "max": 12.0}
    s = spread["ef_search=100"]
    assert s["recall@10"] == {"mean": 0.98, "min": 0.97, "max": 0.99}
    assert s["p50_ms"] == {"mean": 3.8, "min": 3.6, "max": 4.0} and s["distinct_fingerprints"] == 2


def test_three_builds_each_their_own_index(tmp_path):
    try:
        psycopg.connect(DSN, connect_timeout=5).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    out = tmp_path / "scale.json"
    run = subprocess.run([sys.executable, "-m", "bench.scale", "--chunks", "2000", "--seconds", "1", "--builds", "3",
                          "--ef-search", "40,100", "--queries", "10", "--writers", "1", "--readers", "1",
                          "--out", str(out)], cwd=ROOT, capture_output=True, text=True, timeout=300)
    assert run.returncode == 0, run.stderr
    res = json.loads(out.read_text())
    # The first build's figures where the readers have always found them
    assert {"index", "index_build_s", "ann_filtered", "mixed_workload"} <= set(res)
    assert set(res["ann_filtered"]) == {"ef_search=40", "ef_search=100"}
    assert res["ann_filtered"] == res["builds"][0]["ann_filtered"]
    assert res["index_build_s"] == res["builds"][0]["index_build_s"]
    builds = res["builds"]
    assert [b["build"] for b in builds] == [1, 2, 3]
    assert [b["ef_order"] for b in builds] == [[40, 100], [100, 40], [40, 100]]
    assert len({b["index_oid"] for b in builds}) == 3 and all(b["index_bytes"] > 0 for b in builds)  # rebuilt each time
    for b in builds:
        for row in b["ann_filtered"].values():
            assert row["queries"] == 10 and len(row["fingerprint"]) == 12 and "ci95" in row
    assert set(res["build_spread"]) == {"index_build_s", "ef_search=40", "ef_search=100"}
    with psycopg.connect(DSN) as conn:  # one index left, not one a build
        n = conn.execute("SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_am a "
                         "ON a.oid = c.relam WHERE i.indrelid = 'receipt_bench_scale.vectors'::regclass "
                         "AND a.amname = 'hnsw'").fetchone()[0]
    assert n == 1


def test_builds_refuse_reuse_and_bad_breadths():
    for argv in (["--reuse", "--builds", "2"], ["--ef-search", "0,100"], ["--ef-search", "x"], ["--builds", "0"]):
        run = subprocess.run([sys.executable, "-m", "bench.scale", *argv], cwd=ROOT, capture_output=True, text=True,
                             timeout=60)
        assert run.returncode == 2, (argv, run.stderr)


def test_run_all_builds_the_1m_index_three_times_in_one_step():
    """M5-40: `scale` builds three times (`builds`, `build_spread` in results-scale.json); the `scale-m24` step, a
    replicate of the build `scale` already picks at 1M, is gone, and nothing else writes results-scale-m24.json."""
    text = (ROOT / "bench" / "run-all.sh").read_text()
    assert 'run "$pass" scale -m bench.scale --seconds 60 --builds 3' in text
    assert 'run "$pass" scale-m24' not in text and "--out bench/results-scale-m24.json" not in text
    assert subprocess.run(["bash", "-n", str(ROOT / "bench" / "run-all.sh")]).returncode == 0
