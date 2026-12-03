"""bench/run-all.sh's profiles and its cascade step (roadmap M4-37): the summaries py-spy's stacks become, the recorder
stopped when the load ends, and the 10M cascade's step running without the corpus. No py-spy: a stand-in records."""

import json
import os
import sys
import time
import xml.etree.ElementTree as ET
from collections import Counter

import pytest

from bench import profiles

STACKS = Counter({
    ('process 10:"uvicorn"', "run (asyncio/runners.py)", "search (receiptdb/server.py)", "search_vector (receiptdb/ledger.py)",
     "execute (psycopg/cursor.py)"): 60,
    ('process 10:"uvicorn"', "run (asyncio/runners.py)", "search (receiptdb/server.py)", "_vec (receiptdb/ledger.py)"): 30,
    # recursion: `walk` twice in one stack is one stack's samples, not two
    ('process 11:"uvicorn"', "walk (receiptdb/lineage.py)", "walk (receiptdb/lineage.py)"): 9,
    ('process 11:"uvicorn"', "tiny (receiptdb/x.py)"): 1,
})


def test_the_top_functions_count_self_and_total_once_per_stack():
    own, total = profiles.top(STACKS)
    assert own["execute (psycopg/cursor.py)"] == 60
    assert own["_vec (receiptdb/ledger.py)"] == 30
    assert own["walk (receiptdb/lineage.py)"] == 9
    assert total["search (receiptdb/server.py)"] == 90
    assert total["walk (receiptdb/lineage.py)"] == 9
    assert total["run (asyncio/runners.py)"] == 90
    # py-spy's process frames aren't functions
    assert not [f for f in (*own, *total) if f.startswith("process ")]


def test_the_written_top_list_says_the_samples_against_the_wall_time(tmp_path):
    raw = tmp_path / "api-search-4.txt"
    raw.write_text("".join(f"{';'.join(frames)} {n}\n" for frames, n in STACKS.items()) + "a line py-spy didn't write\n")
    assert profiles.read_stacks(raw) == STACKS
    profiles.summarise(raw, wall_s=2.0, note="under the profiler")
    top = (tmp_path / "api-search-4-top.txt").read_text().splitlines()
    assert top[0] == ("100 samples at 100 a second: 1.0 s of threads py-spy judged running over 2.0 s of wall time "
                      "(0.50 such threads on average)")
    assert top[1] == "under the profiler"
    first_self = top[top.index(next(x for x in top if x.startswith("by self"))) + 2]
    assert first_self.split() == ["60", "60.0%", "execute", "(psycopg/cursor.py)"]
    assert (tmp_path / "api-search-4.svg").exists()


def test_the_flame_graph_draws_every_wide_frame(tmp_path):
    out = tmp_path / "f.svg"
    stacks = STACKS + Counter({("main (a.py)", "narrow (a.py)"): 1, ("main (a.py)", "wide (a.py)"): 100_000})
    profiles.write_svg(stacks, out, "writer")
    root = ET.parse(out).getroot()  # well-formed
    ns = "{http://www.w3.org/2000/svg}"
    titles = [t.text for t in root.iter(f"{ns}title")]
    names = {t.rsplit(" (", 2)[0] for t in titles}
    assert {"main", "wide", "search", "execute"} <= names
    assert "narrow" not in names  # 1 sample in about 100,000: under a third of a pixel at 1,200
    # The root frames sit on the bottom row, each callee one row above its caller.
    rows = {t.text.rsplit(" (", 2)[0]: float(g.find(f"{ns}rect").get("y"))
            for g in root.iter(f"{ns}g") for t in [g.find(f"{ns}title")]}
    assert rows["main"] == float(root.get("height")) - profiles.ROW
    assert rows["wide"] == rows["main"] - profiles.ROW


FAKE_PY_SPY = """#!{python}
import signal, sys, time
args = sys.argv[1:]
out = args[args.index("--output") + 1]
def stop(*_):
    if {fail}:
        sys.exit(3)
    open(out, "w").write('process 1:"x";serve (s.py);work (w.py) 7\\n')
    sys.exit(0)
signal.signal(signal.SIGINT, stop)
with open(out + ".argv", "w") as f:  # once SIGINT is handled: the test waits for it
    f.write(" ".join(args))
time.sleep(60)
sys.exit(4)
"""


@pytest.fixture
def fake_py_spy(tmp_path, monkeypatch):
    def install(fail=False):
        exe = tmp_path / "py-spy"
        exe.write_text(FAKE_PY_SPY.format(python=sys.executable, fail=fail))
        exe.chmod(0o755)
        monkeypatch.setattr(profiles, "py_spy", lambda: str(exe))
    return install


def test_attach_stops_the_recorder_and_summarises(tmp_path, fake_py_spy):
    fake_py_spy()
    out = tmp_path / "profiles" / "api-write-4.txt"
    with profiles.attach(4242, out):
        for _ in range(100):  # until the recorder has started
            if out.with_name(out.name + ".argv").exists():
                break
            time.sleep(0.05)
    argv = out.with_name(out.name + ".argv").read_text().split()
    assert argv[argv.index("--pid") + 1] == "4242"
    assert {"--subprocesses", "--nolineno"} <= set(argv) and argv[argv.index("--format") + 1] == "raw"
    assert "work (w.py)" in (tmp_path / "profiles" / "api-write-4-top.txt").read_text()
    assert (tmp_path / "profiles" / "api-write-4.svg").exists()


def test_a_recorder_that_fails_fails_the_step(tmp_path, fake_py_spy):
    fake_py_spy(fail=True)
    out = tmp_path / "api-write-4.txt"
    with pytest.raises(SystemExit, match="py-spy failed"):
        with profiles.attach(4242, out):
            for _ in range(100):
                if out.with_name(out.name + ".argv").exists():
                    break
                time.sleep(0.05)


# py-spy as the writer's parent: the child's output (a result line, or none) and then py-spy's own exit.
FAKE_PARENT = """#!{python}
import sys
args = sys.argv[1:]
open(args[args.index("--output") + 1], "w").write('process 1:"x";main (p.py);derive_many (l.py) 5\\n')
if {finished}:
    print('{{"chunks": 10, "batch": 10, "seconds": 0.1, "chunks_per_s": 100.0, "ms_per_chunk": 10.0, "client_cpu_s": 0.05}}')
print("Error: No child process (os error 10)", file=sys.stderr)
sys.exit(1)
"""


@pytest.mark.parametrize("finished", [True, False])
def test_the_writer_is_judged_by_its_result_line_not_py_spys_exit(tmp_path, monkeypatch, capsys, finished):
    exe = tmp_path / "py-spy"
    exe.write_text(FAKE_PARENT.format(python=sys.executable, finished=finished))
    exe.chmod(0o755)
    monkeypatch.setattr(profiles, "py_spy", lambda: str(exe))
    monkeypatch.setattr(sys, "argv", ["profiles", "writer", "--out", str(tmp_path / "p"), "--chunks", "10"])
    if not finished:  # no result line: the writer failed, whatever py-spy wrote
        with pytest.raises(SystemExit, match="the profiled writer failed: no result line"):
            profiles.main()
        return
    profiles.main()  # py-spy's exit 1 after the writer's result line (G-35) keeps the step
    assert "py-spy exited 1 after the writer finished" in capsys.readouterr().err
    assert json.loads((tmp_path / "p" / "writer.json").read_text())["chunks"] == 10
    assert "derive_many (l.py)" in (tmp_path / "p" / "writer-top.txt").read_text()
    assert (tmp_path / "p" / "writer.svg").exists()


def test_the_writer_by_line_keeps_line_numbers_and_breaks_down_three_functions(tmp_path, monkeypatch):
    """M5-35's step 0: `--by line` records without `--nolineno`; the top lists and the flame graph stay per function,
    and the summary ends with the samples by line within derive_many, record_id and combine, once per stack."""
    exe = tmp_path / "py-spy"
    exe.write_text(f"""#!{sys.executable}
import sys
args = sys.argv[1:]
out = args[args.index("--output") + 1]
open(out + ".argv", "w").write(" ".join(args))
open(out, "w").write(
    'process 1:"x";main (p.py:3);derive_many (receiptdb/ledger.py:2440);combine (receiptdb/labels.py:290) 6\\n'
    'process 1:"x";main (p.py:3);derive_many (receiptdb/ledger.py:2440);combine (receiptdb/labels.py:301) 2\\n'
    'process 1:"x";main (p.py:3);derive_many (receiptdb/ledger.py:2372);record_id (receiptdb/ledger.py:637) 3\\n'
    'process 1:"x";main (p.py:4);other (o.py:9) 9\\n')
print('{{"chunks": 10, "batch": 10, "seconds": 0.1, "chunks_per_s": 100.0, "ms_per_chunk": 10.0, "client_cpu_s": 0.05}}')
""")
    exe.chmod(0o755)
    monkeypatch.setattr(profiles, "py_spy", lambda: str(exe))
    monkeypatch.setattr(sys, "argv", ["profiles", "writer", "--out", str(tmp_path / "p"), "--chunks", "10", "--by", "line"])
    profiles.main()
    argv = (tmp_path / "p" / "writer.txt.argv").read_text().split()
    assert "--nolineno" not in argv and "--subprocesses" in argv
    top = (tmp_path / "p" / "writer-top.txt").read_text()
    head, _, lines = top.partition("by line within derive_many, record_id, combine")
    assert "    11  55.0%  derive_many (receiptdb/ledger.py)" in head and ":2440" not in head
    assert [x.split() for x in lines.strip().splitlines()[2:]] == [
        ["8", "40.0%", "derive_many", "(receiptdb/ledger.py:2440)"], ["3", "15.0%", "derive_many", "(receiptdb/ledger.py:2372)"],
        ["3", "15.0%", "record_id", "(receiptdb/ledger.py:637)"],
        ["6", "30.0%", "combine", "(receiptdb/labels.py:290)"], ["2", "10.0%", "combine", "(receiptdb/labels.py:301)"]]
    assert ":2440" not in (tmp_path / "p" / "writer.svg").read_text()


def test_the_cascade_part_runs_alone(tmp_path, monkeypatch):
    pytest.importorskip("numpy")  # CI has it through the LlamaIndex extra
    from bench import realism

    def no_corpus(*a, **k):
        raise AssertionError("the cascade alone loads no corpus")
    out = tmp_path / "cascade.json"
    with monkeypatch.context() as m:
        m.setattr(realism, "FANOUT_SCHEMA", "receipt_test_fanout")
        m.setattr(realism, "Corpus", no_corpus)
        m.setattr(realism, "selectivity", no_corpus)
        realism.main(["--parts", "cascade", "--fanout", "300", "--out", str(out)])
    result = json.loads(out.read_text())
    cascade = result["fan-out 300"]
    assert cascade["descendants"] == 600
    assert not [k for k in cascade if k.endswith("_error")]
    assert {"impact_preview_s", "relabel_s", "retract, dry run_s", "retract_s"} <= set(cascade)
    # M5-31: each phase's own peak, not the process's (the load's build of the fan-out is its own phase)
    peaks = cascade["peak_rss"]
    if sys.platform.startswith("linux"):
        assert list(peaks) == ["load", "impact_preview", "relabel", "retract, dry run", "retract"]
        assert all(p["peak_mb"] >= p["start_mb"] > 0 and p["rise_mb"] == p["peak_mb"] - p["start_mb"]
                   for p in peaks.values())
    else:
        assert peaks.startswith("not measured: needs Linux's /proc/self/clear_refs")
    with pytest.raises(SystemExit):  # with another part: `shapes` has the cascade already
        realism.main(["--parts", "cascade", "shapes", "--out", os.devnull])


def test_a_writer_whose_profile_has_no_samples_fails_the_step(tmp_path, monkeypatch):
    exe = tmp_path / "py-spy"  # the writer's result line, an empty stacks file, py-spy's exit 1
    exe.write_text(FAKE_PARENT.format(python=sys.executable, finished=True).replace(" 5\\n'", "'").replace(
        'write(\'process 1:"x";main (p.py);derive_many (l.py)\')', "write('')"))
    exe.chmod(0o755)
    monkeypatch.setattr(profiles, "py_spy", lambda: str(exe))
    monkeypatch.setattr(sys, "argv", ["profiles", "writer", "--out", str(tmp_path / "p"), "--chunks", "10"])
    with pytest.raises(SystemExit, match="py-spy recorded no samples"):
        profiles.main()


def test_a_profile_is_also_written_for_speedscope(tmp_path):
    import json as _json
    from collections import Counter as _Counter

    from bench.profiles import write_speedscope
    write_speedscope(_Counter({("main", "f"): 3, ("main", "g"): 1}), tmp_path / "x.speedscope.json", "x")
    doc = _json.loads((tmp_path / "x.speedscope.json").read_text())
    names = [f["name"] for f in doc["shared"]["frames"]]
    prof = doc["profiles"][0]
    assert prof["type"] == "sampled" and prof["endValue"] == 4 and prof["weights"] == [3, 1]
    assert [[names[i] for i in s] for s in prof["samples"]] == [["main", "f"], ["main", "g"]]
