"""bench/soak.py's profiles (GH-13): gh13, the soak as it was, and steady, a preloaded, indexed corpus kept about flat.
The Zipf vocabulary, deterministic by seed and Zipf-shaped, with its stop words kept out of queries; the mixes; each
minute's latency by operation with 4xx and timeouts apart; the aborts (server, errors, index, disk) and the JSON a cut
run keeps; and run-all.sh's soak-steady step. No database: a tiny steady run proved the whole (2026-12-03)."""

import json
import random
from pathlib import Path

import pytest

from bench import soak
from bench.soak import OP_KINDS, DiskWatch, ErrorWatch, IndexWatch, Reservoir, SoakAbort, Vocabulary, by_op, op_mix

ROOT = Path(__file__).parent.parent


def test_the_vocabulary_is_the_same_for_the_same_seed():
    a, b = Vocabulary("zipf", 3000, 1.0, seed=7), Vocabulary("zipf", 3000, 1.0, seed=7)
    assert a.words == b.words and a.cum == b.cum and a.query_words == b.query_words
    assert a.draw(random.Random(1), 50) == b.draw(random.Random(1), 50)
    assert Vocabulary("zipf", 3000, 1.0, seed=8).words != a.words
    assert len(set(a.words)) == 3000  # distinct words
    assert all(w.isalpha() and w.islower() and not set(w) & set("eiys") for w in a.words)  # the stemmer leaves them be


def test_the_vocabulary_is_zipf_shaped():
    v = Vocabulary("zipf", 2000, 1.0, seed=0)
    counts = {}
    for w in v.draw(random.Random(3), 400_000):
        counts[w] = counts.get(w, 0) + 1
    # Rank r is drawn 1/r as often as rank 1 (within sampling noise), and the commonest are the first ranks
    top = counts[v.words[0]]
    for rank in (2, 4, 10):
        assert counts[v.words[rank - 1]] / top == pytest.approx(1 / rank, rel=0.1)
    assert sorted(counts, key=counts.get, reverse=True)[:3] == v.words[:3]
    assert sum(v.p) == pytest.approx(1.0)


def test_queries_leave_out_the_stop_words_and_documents_keep_them():
    v = Vocabulary()  # 5,000 words, s 1.0, stop words in over 10% of chunks
    assert 5 <= len(v.stopwords) <= 20 and v.stopwords == v.words[:len(v.stopwords)]  # the head of the distribution
    assert all(soak.chunk_share(p) > 0.10 for p in v.p[:len(v.stopwords)])
    queries = set(v.draw_query(random.Random(0), 50_000))
    assert not queries & set(v.stopwords)
    assert set(v.draw(random.Random(0), 5_000)) & set(v.stopwords)  # documents still have them
    sel = v.query_selectivity()
    assert sel["median"] < sel["mean"] < sel["p90"] <= 0.10
    assert sel["median"] < 0.01
    d = v.describe()
    assert d["stopwords"] == len(v.stopwords) and d["query_word_chunk_share"] == sel and d["zipf_s"] == 1.0
    assert Vocabulary(stopword_share=None).stopwords == []
    with pytest.raises(ValueError):
        Vocabulary(stopword_share=0.0)


def test_the_legacy_vocabulary_is_gh13s():
    legacy = Vocabulary("legacy")
    assert legacy.words == soak.LEGACY_WORDS and len(legacy.words) == 20 and legacy.stopwords == []
    share = round(1 - (19 / 20) ** 12, 4)  # GH-13: every query word in ~46% of chunks
    assert legacy.query_selectivity() == {"mean": share, "median": share, "p90": share}
    with pytest.raises(ValueError):
        Vocabulary("words")


def test_the_gh13_mix_moves_search_with_the_retract_rate():
    assert op_mix() == [("ingest", 0.25), ("search", 0.65), ("retract", 0.8), ("relabel", 0.9), ("erase", 0.93),
                        ("followups", 1.0)]  # GH-13's mix
    mix = dict(op_mix(0.05))
    assert mix["search"] == pytest.approx(0.75) and mix["retract"] == pytest.approx(0.8)
    with pytest.raises(ValueError):
        op_mix(0.6)


def test_the_steady_mix_has_no_net_growth():
    shares = soak.mix_shares(op_mix(0.05, "steady"))
    # In the long run erasure takes every document about a subject (a fifth): ingest x 0.8 = retract
    assert shares["ingest"] * (1 - soak.SUBJECT_SHARE) == pytest.approx(shares["retract"], abs=1e-4)
    assert sum(shares.values()) == pytest.approx(1.0)
    assert soak.mix_shares(op_mix(0.05, "steady", 0.1))["search"] == pytest.approx(0.65)  # search takes up the change
    with pytest.raises(ValueError):
        op_mix(0.5, "steady")


def test_ingest_holds_the_corpus_at_its_size():
    base = 0.0625
    assert soak.hold_ingest(base, 1000, 1000, 5) == base
    assert soak.hold_ingest(base, 1000, 1100, 5) == pytest.approx(base * 0.5)  # 10% over: half the ingest
    assert soak.hold_ingest(base, 1000, 900, 5) == pytest.approx(base * 1.5)
    assert soak.hold_ingest(base, 1000, 2000, 5) == 0.0 and soak.hold_ingest(base, 1000, 0, 5) == base * 2  # bounded
    assert soak.hold_ingest(base, 1000, None, 5) == base and soak.hold_ingest(base, 1000, 900, 0) == base
    load = soak.Load("http://127.0.0.1:1", mix=op_mix(0.05, "steady"), retract_rate=0.05)
    load.set_ingest(0.1)
    assert soak.mix_shares(load.mix)["ingest"] == 0.1
    # The retract rate is of loop iterations; of HTTP calls it is less (an ingest is three)
    assert soak.expected_call_share(op_mix(0.05, "steady")) < 0.05


def test_a_bare_soak_is_the_gh13_profile_and_steady_is_bounded():
    bare, gh13 = soak.parse([]), soak.parse(["--profile", "gh13"])
    assert soak.settings_of(bare) == soak.settings_of(gh13)
    s = soak.settings_of(bare)
    assert (s["auto_index"], s["vocabulary"]["kind"], s["retract_rate"], s["subjects"]) == ("off", "legacy", 0.15, 50)
    assert bare.preload == 0 and s["corpus"] == "grows"
    steady = soak.parse(["--profile", "steady"])
    s = soak.settings_of(steady)
    assert (s["auto_index"], s["vocabulary"]["kind"], s["retract_rate"]) == ("on", "zipf", 0.05)
    assert steady.preload == 1_000_000 and s["subjects"] == 50_000
    assert s["corpus"] == {"held_at": "the preload's chunks", "ingest_base": 0.0625, "hold_gain": 5}
    assert s["retract_rate_is"] == "a share of loop iterations, not of HTTP calls"
    # A setting given on its own wins over the profile's
    assert soak.parse(["--profile", "steady", "--auto-index", "off"]).auto_index == "off"
    assert soak.parse(["--auto-index"]).auto_index == "on"


def test_each_kind_of_operation_has_its_own_latency_and_failures():
    out = by_op({"search_vector": [0.01] * 30, "search_hybrid": [0.05] * 30, "retract": [0.002] * 5,
                 "sources": [0.004] * 3, "answers": [0.006] * 3},
                {"retract": {"calls": 7, "rejected": 2, "timeouts": 0, "errors": 0},
                 "embeddings": {"calls": 1, "rejected": 0, "timeouts": 1, "errors": 1}})
    assert set(out) == set(OP_KINDS)
    assert out["search"]["n"] == 60 and out["search"]["p50_ms"] == pytest.approx(30.0)
    assert out["search_hybrid"] == {"n": 30, "p50_ms": 50.0, "p95_ms": 50.0, "rejected": 0, "timeouts": 0, "errors": 0}
    assert out["retract"] == {"n": 5, "p50_ms": 2.0, "p95_ms": None, "rejected": 2, "timeouts": 0, "errors": 0}
    assert out["write"]["n"] == 6 and out["write"]["timeouts"] == 1 and out["embeddings"]["errors"] == 1
    assert out["relabel"] == {"n": 0, "p50_ms": None, "p95_ms": None, "rejected": 0, "timeouts": 0, "errors": 0}


def test_failed_calls_are_counted_not_timed():
    load = soak.Load("http://127.0.0.1:1", timeout=1)  # nothing listens: the call fails
    assert load.call("POST", "/v1/retract", kind="retract", json={}) is None
    lat, by_kind, counts, errors, ops = load.take()
    assert lat == [] and by_kind["retract"] == [] and ops == 1 and len(errors) == 1
    assert counts["retract"] == {"calls": 1, "rejected": 0, "timeouts": 0, "errors": 1}
    assert load.take()[2] == {}  # reset


def test_the_reservoir_is_bounded():
    r = Reservoir(100, random.Random(0))
    for i in range(10_000):
        r.add(i)
    assert len(r) == 100
    got = {r.pop() for _ in range(50)}
    assert len(got) == 50 and len(r) == 50


def test_the_index_watch_aborts_an_index_that_never_comes():
    w = IndexWatch(30 * 60)
    w.update({"state": "missing", "needed": False}, 0)  # too small to need one
    w.update({"state": "missing", "needed": True}, 100)
    w.update({"state": "building", "needed": True}, 100 + 29 * 60)
    w.update({"state": "ready", "needed": False}, 100 + 31 * 60)  # it came: the clock stops
    w.update({"state": "invalid", "needed": True}, 10_000)
    w.update(None, 20_000)  # unreadable: no verdict
    with pytest.raises(SoakAbort, match="isn't ready 31 minutes"):
        w.update({"state": "invalid", "needed": True}, 10_000 + 31 * 60)


def test_past_the_threshold_no_index_runs_the_clock_needed_or_not():
    w = IndexWatch(60)
    w.update({"state": "missing", "needed": False}, 0)
    w.update({"state": "missing", "needed": False}, 1000)  # never past the threshold: no index expected
    w.update({"state": "ready", "needed": False}, 2000)
    w.update({"state": "invalid", "needed": False}, 3000)  # shrank back under it after passing: still no index
    with pytest.raises(SoakAbort, match="passed the threshold"):
        w.update({"state": "invalid", "needed": False}, 3061)


def test_a_blind_disk_guard_stops_the_run(capsys):
    w = DiskWatch(10, tries=3, where="root@db:/var/lib/docker")
    w.update(None)
    w.update(None)
    w.update(50.0)  # read again: the count starts over
    w.update(None)
    w.update(None)
    assert capsys.readouterr().err.count("WARNING: free disk at root@db:/var/lib/docker unreadable") == 4
    with pytest.raises(SoakAbort, match="unreadable 3 samples in a row"):
        w.update(None)
    with pytest.raises(SoakAbort, match="under --min-free-gb"):
        DiskWatch(10).update(9.5)
    DiskWatch(0).update(None)  # 0: no guard


def test_the_error_watch_needs_samples_in_a_row():
    w = ErrorWatch(0.01, 3)
    w.update(5, 100)
    w.update(5, 100)
    w.update(0, 100)  # a clean sample resets the run
    w.update(5, 100)
    w.update(5, 100)
    with pytest.raises(SoakAbort, match="3 samples in a row"):
        w.update(2, 100)
    ErrorWatch(0.01, 0).update(100, 100)  # 0: never


def test_a_cut_run_keeps_its_json(tmp_path):
    out = tmp_path / "results-soak.json"
    settings = soak.settings_of(soak.parse(["--profile", "steady"]))
    soak.write_json(str(out), soak.summarize(settings, [], "aborted: SIGTERM", {}))  # no sample yet
    data = json.loads(out.read_text())
    assert data["outcome"] == "aborted: SIGTERM" and data["samples"] == [] and data["profile"] == "steady"
    sample = {"ops": 10, "errors": 1, "rss_mb": 50.0, "connections": 9, "p95_ms": 12.0, "live_rows": 5,
              "active_chunks": 20000}
    totals = {"retract": {"calls": 3, "rejected": 0, "timeouts": 0, "errors": 0},
              "search_vector": {"calls": 97, "rejected": 0, "timeouts": 0, "errors": 1}}
    data = soak.summarize(settings, [sample, {**sample, "active_chunks": 20100}], "completed", totals)
    assert data["active_chunks"] == [20000, 20100] and data["errors"] == 2
    assert data["retract_share_of_calls_measured"] == 0.03
    assert not list(tmp_path.glob("*.tmp"))


def test_the_database_diagnostics_name_a_stall():
    psycopg = pytest.importorskip("psycopg")
    from tests.helpers import DSN
    try:
        conn = psycopg.connect(DSN, autocommit=True, connect_timeout=5)
    except psycopg.OperationalError:
        pytest.skip("no database")
    with conn:
        d = soak.db_diagnostics(conn, snapshots=2, gap=0.01)
    assert set(d) == {"tables", "checkpoints", "database_mb", "wait_events"}
    assert set(d["checkpoints"]) == {"timed", "requested", "buffers_written", "write_ms", "sync_ms"}
    assert d["database_mb"] > 0 and d["wait_events"]["snapshots"] == 2
    assert set(d["tables"]) <= set(soak.DIAG_TABLES)


def test_free_disk_is_read_or_none():
    assert soak.free_gb("/") > 0
    assert soak.free_gb("/no/such/path") is None


def test_run_all_runs_the_steady_soak_only_when_named():
    text = (ROOT / "bench/run-all.sh").read_text()
    assert 'if [ "$pass" = tuned ] && [[ " ${STEPS:-} " == *" soak-steady "* ]]; then' in text
    assert ('run "$pass" soak-steady -m bench.soak --profile steady --minutes "${SOAK_MINUTES:-60}" '
            '${DB_SSH:+--db-ssh "$DB_SSH"} ${SOAK_ARGS:-}') in text
    assert 'if [ "$pass" = default ]; then run "$pass" soak -m bench.soak' in text  # the gh13 soak, as before
