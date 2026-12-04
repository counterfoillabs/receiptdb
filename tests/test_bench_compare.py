"""The parse bench's percentage line judged on interleaved runs (roadmap M5-27, process review PC-4): the comparison
on fixed numbers, and `--against` end to end on one cheap case. The scenarios are M5-27's in `backlog.md`."""

import importlib
import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from bench import compare

ROOT = Path(__file__).resolve().parents[1]


def bench_worktrees(tmp) -> set[str]:
    """This test's comparison worktrees: those under `tmp`, the TMPDIR its run is given (`bench`), so
    `parse_bounds.worktree_of`'s `mkdtemp` makes them there. Not the whole `git worktree list`: another job's worktrees,
    their heads and another run of this file change under a run (a commit elsewhere failed this file twice in 40)."""
    r = subprocess.run(["git", "worktree", "list", "--porcelain"], cwd=ROOT, capture_output=True, text=True)
    if r.returncode:  # no repository (the Community export's suite runs in a copy): no worktree can be made either
        return set()
    out = r.stdout
    under = os.path.realpath(tmp) + os.sep
    paths = (os.path.realpath(line[len("worktree "):]) for line in out.splitlines() if line.startswith("worktree "))
    return {p for p in paths if p.startswith(under)}


def runs(*pairs, outcome="read: 10 characters"):
    return [{"seconds": s, "rss_grew_mb": m, "outcome": outcome} for s, m in pairs]


def test_the_two_sides_run_alternately_base_first():
    """(1): base, head, base, head, so drift during the run falls on both."""
    calls = []
    rows = compare.interleave(["a", "b"], 3, lambda n: calls.append(("base", n)) or {"seconds": 1},
                              lambda n: calls.append(("head", n)) or {"seconds": 1})
    assert calls == [("base", "a"), ("head", "a")] * 3 + [("base", "b"), ("head", "b")] * 3
    assert [len(rows["a"][s]) for s in ("base", "head")] == [3, 3]


def test_time_is_judged_on_medians_and_one_slow_run_doesnt_decide():
    """(2): the most of three put a case over the line by one slow run; the median doesn't."""
    base = runs((10.0, 100), (10.1, 100), (10.2, 100), (10.0, 100), (10.1, 100))
    head = runs((10.1, 100), (10.0, 100), (11.9, 100), (10.2, 100), (10.1, 100))  # one run 17% slow
    c = compare.verdict(base, head)
    assert c["verdict"] == "within" and c["seconds"] == {"base": 10.1, "head": 10.1, "change": 0.0}
    assert max(r["seconds"] for r in head) / max(r["seconds"] for r in base) > 1.05  # what the most of the runs said


def test_memory_is_judged_on_the_most_of_the_runs():
    """(2): a bound promises the peak, so memory compares the largest growth on each side."""
    base = runs((1.0, 200), (1.0, 240), (1.0, 220))
    head = runs((1.0, 200), (1.0, 260), (1.0, 210))
    c = compare.verdict(base, head)
    assert c["rss_grew_mb"] == {"base": 240, "head": 260, "change": round(260 / 240 - 1, 4)}
    assert c["verdict"] == "over"  # 8.3% on the peak, though the medians are close


@pytest.mark.parametrize("head_seconds,expected", [(10.4, "within"), (10.6, "over"), (9.4, "faster"), (9.6, "within")])
def test_the_line_both_ways(head_seconds, expected):
    """(3): over past +5%, faster past -5%, within between."""
    c = compare.verdict(runs((10.0, 50), (10.0, 50), (10.0, 50)), runs(*[(head_seconds, 50)] * 3))
    assert c["verdict"] == expected


def test_a_case_one_side_lacks_or_cant_run_isnt_compared():
    """(3): new on the head, gone from it, an error or a skip on a side: not compared, and said why."""
    ok = runs((1.0, 10), (1.0, 10))
    assert compare.verdict([{"missing": True}] * 2, ok)["verdict"] == "new"
    assert compare.verdict(ok, [{"missing": True}] * 2)["verdict"] == "gone"
    broke = compare.verdict(ok, [{"error": "Traceback: boom"}, *ok])
    assert broke["verdict"] == "not compared" and "head side: Traceback: boom" in broke["why"]
    skipped = compare.verdict([{"outcome": "skipped: offline"}] * 2, ok)
    assert skipped["verdict"] == "not compared" and "skipped: offline" in skipped["why"]


def test_outcomes_that_differ_are_said_and_still_compared():
    """(3): a bound that now refuses what the base read is the change to look at, beside the time."""
    c = compare.verdict(runs((1.0, 10), (1.0, 10)), runs((1.0, 10), (1.0, 10), outcome="refused: tokens"))
    assert c["verdict"] == "within" and c["outcomes"] == {"base": ["read: 10 characters"], "head": ["refused: tokens"]}


def test_an_over_the_line_case_is_run_again_and_judged_on_all_its_runs():
    """(2): the first pass puts it over; the second pass's runs join the first's, and the verdict is on all of them."""
    first = {"a": {"base": runs((10.0, 50), (10.0, 50)), "head": runs((10.8, 50), (10.9, 50))},
             "b": {"base": runs((5.0, 50)), "head": runs((5.0, 50))}}
    report = compare.judge(first)
    assert report["again"] == ["a"]
    fast = compare.judge({"f": {"base": runs((10.0, 50)), "head": runs((9.0, 50))}})
    assert fast["again"] == ["f"]  # a "faster" is quoted too: judged on two passes as "over" is (FG-5)
    again = {"a": {"base": runs((10.0, 50), (10.1, 50), (10.0, 50)), "head": runs((10.1, 50), (10.0, 50), (10.2, 50))}}
    both = compare.merged(first, again)
    assert [len(both["a"][s]) for s in ("base", "head")] == [5, 5] and both["b"] == first["b"]
    assert compare.judge(both)["cases"]["a"]["verdict"] == "within"


def bench(tmp, *argv, **kw):
    env = {**os.environ, "PYTHONPATH": f"{ROOT}:{ROOT / 'ee'}", "TMPDIR": str(tmp)}
    return subprocess.run([sys.executable, "-m", "bench.parse_bounds", *argv], cwd=ROOT, env=env,
                          capture_output=True, text=True, timeout=600, **kw)


def test_a_ref_that_names_no_commit_fails_before_any_run(tmp_path):
    """(4): refused at once, and no worktree made."""
    before = bench_worktrees(tmp_path)
    r = bench(tmp_path, "--against", "no-such-ref-m5-27", "--case", "pptx_shapes", "--out", str(tmp_path / "o.json"),
              "--compare-out", str(tmp_path / "c.json"))
    assert r.returncode != 0 and "names no commit" in r.stderr
    assert bench_worktrees(tmp_path) == before


@pytest.mark.skipif(importlib.util.find_spec("receiptdb_ee") is None or importlib.util.find_spec("pptx") is None,
                    reason="Enterprise and the office readers (`make install-ee`)")
def test_against_runs_both_trees_and_removes_the_worktree(tmp_path):
    """(4) and (5): against this tree's own commit, one cheap case, two runs a side: compared within the line (the
    same code), the published figures this tree's, the most of its runs; the worktree gone afterwards."""
    if subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], cwd=ROOT, capture_output=True,
                      text=True).stdout.strip():
        pytest.skip("uncommitted changes: HEAD isn't this tree")
    before = bench_worktrees(tmp_path)
    out, cmp = tmp_path / "out.json", tmp_path / "compare.json"
    r = bench(tmp_path, "--against", "HEAD", "--case", "pptx_shapes", "--repeat", "2", "--line", "0.5", "--compare-out", str(cmp))
    assert r.returncode == 0, r.stderr[-2000:]
    report = json.loads(cmp.read_text())
    case = report["cases"]["pptx_shapes"]
    assert case["verdict"] in ("within", "faster") and case["runs"][1] >= 2  # a wide line: the same code, any laptop
    head = subprocess.run(["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True).stdout.strip()
    assert report["base"] == {"ref": "HEAD", "commit": head}  # FG-2: both sides named, and when
    assert report["head"] == {"commit": head, "dirty": False} and report["date"].endswith("Z")
    assert f"head {head[:12]}" in r.stdout and "0 of 1 over the 50% line" in r.stdout
    assert not out.exists()  # FG-6: no published figures unless asked
    r = bench(tmp_path, "--against", "HEAD", "--case", "pptx_shapes", "--repeat", "1", "--line", "0.5", "--out", str(out),
              "--compare-out", str(cmp))
    (published,) = json.loads(out.read_text())
    assert published["commit"] == head and published["reads"] == len(published["runs"]) >= 1
    assert bench_worktrees(tmp_path) == before


@pytest.mark.skipif(importlib.util.find_spec("receiptdb_ee") is None or importlib.util.find_spec("pypdf") is None,
                    reason="Enterprise and the PDF reader (`make install-ee`)")
@pytest.mark.parametrize("sig,ignored", [("SIGINT", False), ("SIGINT", True), ("SIGTERM", False), ("SIGHUP", False)],
                         ids=["SIGINT", "SIGINT, started ignored", "SIGTERM", "SIGHUP"])
def test_the_worktree_goes_when_the_run_is_stopped(tmp_path, sig, ignored):
    """(4): Ctrl-C, a `kill`, a closed terminal: the comparison's worktree is removed, and no read is left running. A
    SIGINT too where the run started with SIGINT ignored (started in the background by a non-interactive shell, as a
    suite run in the background starts it: Python installs no Ctrl-C handler there)."""
    import signal
    import time
    before = bench_worktrees(tmp_path)
    env = {**os.environ, "PYTHONPATH": f"{ROOT}:{ROOT / 'ee'}", "TMPDIR": str(tmp_path)}
    p = subprocess.Popen([sys.executable, "-m", "bench.parse_bounds", "--against", "HEAD", "--case", "pdf_ocr",
                          "--out", str(tmp_path / "o.json"), "--compare-out", str(tmp_path / "c.json")],
                         cwd=ROOT, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                         preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_IGN if ignored else signal.SIG_DFL))
    try:
        # ready when a read of its own has started, so its worktree is made (a stop during `git worktree add` and one
        # while a child starts are proved on their own, below): a wait for the worktree then a fixed sleep stopped it
        # mid-add on a slow checkout, and a `pgrep` over every process saw another run's read (both 1 in 20)
        reads, deadline = [], time.monotonic() + 120
        while not reads and p.poll() is None and time.monotonic() < deadline:
            reads = subprocess.run(["pgrep", "-P", str(p.pid), "-f", "bench.parse_bounds --one pdf_ocr"],
                                   capture_output=True, text=True).stdout.split()
            time.sleep(0.05)
        if not reads:
            pytest.fail("no read of the comparison's ever started: the stop below would prove nothing")
        assert bench_worktrees(tmp_path) != before
        p.send_signal(getattr(signal, sig))
        assert p.wait(timeout=60) != 0
    finally:
        if p.poll() is None:
            p.kill()
    assert bench_worktrees(tmp_path) == before
    for _ in range(100):  # the read is killed as the run unwinds; give it a moment to go
        left = [r for r in reads if subprocess.run(["ps", "-p", r], capture_output=True).returncode == 0]
        if not left:
            break
        time.sleep(0.05)
    assert not left, f"a read still running: {left}"


def test_a_worktree_stopped_mid_add_is_removed(tmp_path, monkeypatch):
    """(4): a stop during `git worktree add` kills it with the tree still locked ("initializing"); the removal takes it
    anyway, and the `mkdtemp` directory too."""
    pb = importlib.import_module("bench.parse_bounds")
    monkeypatch.setattr("tempfile.tempdir", str(tmp_path))
    before = bench_worktrees(tmp_path)
    with pb.worktree_of("HEAD") as (path, _sha):
        subprocess.run(["git", "worktree", "lock", "--reason", "initializing", path], cwd=ROOT, check=True)
    assert bench_worktrees(tmp_path) == before and not Path(path).exists()


def test_a_worktree_stopped_before_its_git_file_is_removed(tmp_path, monkeypatch):
    """(4): an add stopped before it wrote `path/.git`: `git worktree remove` refuses that tree, and its lock keeps it
    from `prune`; the removal unlocks it and prunes it."""
    pb = importlib.import_module("bench.parse_bounds")
    monkeypatch.setattr("tempfile.tempdir", str(tmp_path))
    before = bench_worktrees(tmp_path)
    with pb.worktree_of("HEAD") as (path, _sha):
        subprocess.run(["git", "worktree", "lock", "--reason", "initializing", path], cwd=ROOT, check=True)
        (Path(path) / ".git").unlink()
    assert bench_worktrees(tmp_path) == before and not Path(path).exists()


def test_a_stop_while_a_child_starts_kills_the_child(monkeypatch):
    """(4): a stop raised inside `Popen` (between the fork and the child's exec) leaves the child running with no
    handle to kill it by; `_run` holds the stop until the child has one, then kills it."""
    import signal
    pb = importlib.import_module("bench.parse_bounds")
    started = []
    real = subprocess.Popen

    def popen(*a, **kw):  # the stop lands while the child is starting
        started.append(real(*a, **kw))
        pb._stop(signal.SIGTERM, None)
        return started[-1]
    monkeypatch.setattr(subprocess, "Popen", popen)
    try:
        with pytest.raises(SystemExit) as e:
            pb._run([sys.executable, "-c", "import time; time.sleep(60)"])
    finally:
        pb._held.clear()
    assert e.value.code == 128 + signal.SIGTERM
    assert started[0].poll() is not None  # killed, not left running


def test_a_stop_just_after_a_child_starts_kills_the_child(monkeypatch):
    """(4): the stop held until `_run`'s `try`, so one landing after `Popen` returns but before the `try` (here, in
    the `with`'s enter) still has the child killed."""
    import signal
    pb = importlib.import_module("bench.parse_bounds")
    started = []

    class Popen(subprocess.Popen):
        def __enter__(self):
            started.append(self)
            pb._stop(signal.SIGTERM, None)
            return super().__enter__()
    monkeypatch.setattr(subprocess, "Popen", Popen)
    try:
        with pytest.raises(SystemExit):
            pb._run([sys.executable, "-c", "import time; time.sleep(60)"])
    finally:
        pb._held.clear()
    assert started[0].poll() is not None  # killed, not left running


@pytest.mark.parametrize("base,head,expected", [
    ((10.0, 10), (10.0, 11), "within"),   # +10% of a small peak: one MB of rounding (FG-1)
    ((10.0, 100), (10.0, 112), "over"),   # +12% and past the 10 MB floor
    ((0.0, 50), (0.01, 50), "within"),    # 0.00 to 0.01 s: rounding, not infinitely slower
    ((0.5, 50), (0.58, 50), "within"),    # +16%, but 0.08 s: under the 0.1 s floor
    ((2.0, 50), (2.2, 50), "over"),       # +10% and past the floor
])
def test_a_change_counts_past_the_line_and_its_floor(base, head, expected):
    """FG-1: figures are rounded (0.01 s, a whole MB), so a small case's ratio crosses the line on rounding alone."""
    assert compare.verdict(runs(*[base] * 3), runs(*[head] * 3))["verdict"] == expected


def test_the_summary_fails_on_a_case_over_or_not_compared():
    """FG-4: a case that couldn't be judged isn't a pass; one skipped on both sides (offline) is said, not failed."""
    def report(**verdicts):
        return {"line": 0.05, "cases": {n: {"verdict": v} for n, v in verdicts.items()}}
    assert compare.summary(report(a="within", b="faster", c="new", d="skipped")) == (
        "0 of 4 over the 5% line; skipped on both sides: d", True)
    assert compare.summary(report(a="over", b="within"))[1] is False
    text, ok = compare.summary(report(a="not compared", b="within"))
    assert not ok and "not compared: a" in text
    assert "over the 3.5% line" in compare.summary({"line": 0.035, "cases": {}})[0]  # FG-8 (b)


def test_both_sides_skipped_is_its_own_verdict():
    skipped = [{"outcome": "skipped: offline"}] * 2
    assert compare.verdict(skipped, skipped)["verdict"] == "skipped"


def test_a_case_the_branch_dropped_is_compared_as_gone():
    """FG-3: with no `--case`, every case either side has."""
    pb = importlib.import_module("bench.parse_bounds")
    assert pb.every_case(["a", "b"], ["b", "c"]) == ["a", "b", "c"]
    assert compare.verdict(runs((1.0, 10)), [{"missing": True}])["verdict"] == "gone"


def test_the_base_worktree_shares_this_trees_cache():
    """FG-9: the real document is fetched once, into this tree's `bench/.cache`, and read there by both sides."""
    pb = importlib.import_module("bench.parse_bounds")
    with pb.worktree_of("HEAD") as (path, _sha):
        link = Path(path) / "bench" / ".cache"
        assert link.is_symlink() and link.resolve() == Path(pb.CACHE).resolve()
    assert not Path(path).exists()


@pytest.mark.skipif(importlib.util.find_spec("receiptdb_ee") is None or importlib.util.find_spec("pptx") is None,
                    reason="Enterprise and the office readers (`make install-ee`)")
def test_a_read_says_which_trees_code_it_ran():
    """FG-7: a read run in a tree names that tree's readers, not the editable install's checkout."""
    pb = importlib.import_module("bench.parse_bounds")
    assert pb.run_in(str(ROOT), "pptx_shapes")["code"] == str(ROOT)
