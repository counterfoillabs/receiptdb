"""py-spy profiles for bench/run-all.sh (roadmap M4-37): where a process's CPU goes, as a flame graph and its top functions.

    python -m bench.profiles writer --out DIR [--chunks 100000] [--by line]
        a batch writer: 1,000 chunks and their embeddings a call through `derive_many` (M3-18's workload, longer, so
        the profile has enough samples), run by py-spy as its child; `--by line` keeps py-spy's line numbers and adds
        the samples by line within `derive_many`, `record_id` and `combine` (M5-35's step 0)
    python -m bench.api_load --profile DIR ...
        the API server's processes, attached while the load runs (bench/api_load.py)

Each profile is four files in DIR: `<name>.txt`, py-spy's collapsed stacks (`--format raw`: one line per distinct
stack, its frames root first and separated by `;`, then its samples; speedscope.app and flamegraph.pl read it);
`<name>.svg`, a flame graph drawn from them (open it in a browser: hover a frame for its samples);
`<name>.speedscope.json`, the same stacks for speedscope.app; and
`<name>-top.txt`, the functions by samples at the top of the stack (self) and anywhere in it (total). py-spy leaves out
the threads it judges idle (`--idle` is off), and its judgement isn't the CPU's: at M4-37's dry run it counted
psycopg's `wait` for Postgres's answer as running (6.5 cores of samples against 3.7 measured from /proc for the API
server), so the samples say where the threads' time goes, waiting on the database included, and the CPU is the step's
own measurement (`server_cpu_cores` in the API's results, `client_cpu_s` in the writer's). Frames are per function
(`--nolineno`), unless the writer runs `--by line`: then the top lists and the flame graph are still per function (the
line numbers dropped from the frames) and `<name>-top.txt` ends with the lines.
Needs py-spy (`pip install -e '.[bench]'`) and the right to ptrace the process: root on Linux, or
`kernel.yama.ptrace_scope=0`; macOS allows it to root only.
"""

import argparse
import html
import json
import os
import re
import signal
import subprocess
import sys
import time
import zlib
from collections import Counter
from contextlib import contextmanager
from pathlib import Path

RATE = 100  # samples a second, py-spy's default
TOP = 40
BY_LINE = ("derive_many", "record_id", "combine")  # the writer's functions `--by line` breaks down (M5-35)
_LINE = re.compile(r":(\d+)\)$")  # a frame's line number, as py-spy writes it without --nolineno: "f (path.py:12)"


def py_spy() -> str:
    """py-spy beside this interpreter (the venv's), else on PATH."""
    here = Path(sys.executable).with_name("py-spy")
    return str(here) if here.exists() else "py-spy"


def _record(out: Path, *target: str, lines: bool = False) -> list[str]:
    return [py_spy(), "record", "--format", "raw", *(() if lines else ("--nolineno",)), "--subprocesses",
            "--rate", str(RATE), "--output", str(out), *target]


def read_stacks(path: Path) -> Counter:
    """py-spy's collapsed stacks: {tuple of frames, root first: samples}."""
    stacks: Counter = Counter()
    for line in path.read_text().splitlines():
        frames, _, n = line.rpartition(" ")
        if frames and n.isdigit():
            stacks[tuple(frames.split(";"))] += int(n)
    return stacks


def _function(frame: str) -> bool:
    """A Python frame, not py-spy's own grouping frames (`process 123:"..."`, `thread (0x...)`)."""
    return not frame.startswith(("process ", "thread "))


def top(stacks: Counter) -> tuple[Counter, Counter]:
    """Samples per function at the top of the stack (self) and anywhere in it (total: once per stack, so recursion
    isn't counted twice)."""
    own, total = Counter(), Counter()
    for frames, n in stacks.items():
        funcs = [f for f in frames if _function(f)]
        if not funcs:
            continue
        own[funcs[-1]] += n
        for f in set(funcs):
            total[f] += n
    return own, total


def per_function(stacks: Counter) -> Counter:
    """The stacks with their frames' line numbers dropped: "f (path.py:12)" -> "f (path.py)"."""
    out: Counter = Counter()
    for frames, n in stacks.items():
        out[tuple(_LINE.sub(")", f) for f in frames)] += n
    return out


def by_line(stacks: Counter, functions=BY_LINE) -> Counter:
    """Samples per (function's frame, line) for the named functions, anywhere in the stack: the line each was on
    (its own work there, or the call it was making), once per (function, line) a stack."""
    out: Counter = Counter()
    for frames, n in stacks.items():
        for f in {f for f in frames if _function(f) and f.split(" (", 1)[0] in functions and _LINE.search(f)}:
            out[f] += n
    return out


def write_top(stacks: Counter, out: Path, wall_s: float | None, note: str = "") -> None:
    at_line = by_line(stacks)
    stacks = per_function(stacks)
    own, total = top(stacks)
    samples = sum(stacks.values())
    lines = [f"{samples:,} samples at {RATE} a second: {samples / RATE:.1f} s of threads py-spy judged running"]
    if wall_s:
        lines[0] += f" over {wall_s:.1f} s of wall time ({samples / RATE / wall_s:.2f} such threads on average)"
    if note:
        lines.append(note)
    for title, counts in (("self (the function itself was running)", own),
                          ("total (the function was on the stack)", total)):
        lines += ["", f"by {title}", f"{'samples':>9} {'share':>6}  function"]
        for func, n in counts.most_common(TOP):
            lines.append(f"{n:>9,} {100 * n / samples if samples else 0:>5.1f}%  {func}")
    if at_line:
        lines += ["", f"by line within {', '.join(BY_LINE)} (the line each was on, anywhere in the stack)",
                  f"{'samples':>9} {'share':>6}  function (file:line)"]
        for func in BY_LINE:
            for frame, n in sorted(((f, n) for f, n in at_line.items() if f.split(" (", 1)[0] == func),
                                   key=lambda x: -x[1]):
                lines.append(f"{n:>9,} {100 * n / samples if samples else 0:>5.1f}%  {frame}")
    out.write_text("\n".join(lines) + "\n")


def _tree(stacks: Counter) -> dict:
    root: dict = {"n": 0, "kids": {}}
    for frames, n in stacks.items():
        root["n"] += n
        node = root
        for f in frames:
            node = node["kids"].setdefault(f, {"n": 0, "kids": {}})
            node["n"] += n
    return root


WIDTH, ROW, FONT = 1200, 17, 11
MIN_PX = 0.3  # a frame narrower is invisible, and the file would grow with them


def _depth(node: dict, total: int) -> int:
    """Rows the drawn frames need (those at least MIN_PX wide)."""
    return max((1 + _depth(k, total) for k in node["kids"].values() if WIDTH * k["n"] / total >= MIN_PX), default=0)


def write_svg(stacks: Counter, out: Path, title: str) -> None:
    """A flame graph: the root at the bottom, each frame as wide as its samples, the functions it called above it."""
    root = _tree(stacks)
    total = root["n"] or 1
    height = (_depth(root, total) + 1) * ROW  # and a row for the title
    rects: list[str] = []

    def draw(node: dict, x: float, level: int) -> None:
        y = height - (level + 1) * ROW
        for name, kid in sorted(node["kids"].items()):
            w = WIDTH * kid["n"] / total
            if w >= MIN_PX:
                hue = zlib.crc32(name.encode()) % 40  # warm colours, stable per function
                tip = f"{html.escape(name)} ({kid['n']:,} samples, {100 * kid['n'] / total:.2f}%)"
                chars = int((w - 6) / (FONT * 0.6))
                text = name if len(name) <= chars else (name[:chars - 2] + ".." if chars > 3 else "")
                rects.append(f'<g><title>{tip}</title><rect x="{x:.2f}" y="{y}" width="{w:.2f}" height="{ROW - 1}" '
                             f'fill="hsl({hue},85%,{55 + hue // 4}%)" rx="2"/>'
                             + (f'<text x="{x + 3:.2f}" y="{y + ROW - 5}">{html.escape(text)}</text>' if text else "")
                             + "</g>")
                draw(kid, x, level + 1)
            x += w

    draw(root, 0.0, 0)
    out.write_text(
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{WIDTH}" height="{height}" '
        f'font-family="monospace" font-size="{FONT}">\n'
        f'<rect width="100%" height="100%" fill="#fff"/>\n'
        f'<text x="4" y="{ROW - 4}" font-size="{FONT + 2}">{html.escape(title)}: {total:,} samples</text>\n'
        + "\n".join(rects) + "\n</svg>\n")


def write_speedscope(stacks: Counter, out: Path, name: str) -> None:
    """The stacks in speedscope's file format (https://www.speedscope.app: drop the file on the page), one sampled
    profile, each distinct stack a sample weighted by its count, as py-spy's own `--format speedscope` would give."""
    frames: dict[str, int] = {}
    samples, weights = [], []
    for stack, n in stacks.items():
        samples.append([frames.setdefault(f, len(frames)) for f in stack])
        weights.append(n)
    total = sum(weights)
    out.write_text(json.dumps({
        "$schema": "https://www.speedscope.app/file-format-schema.json", "exporter": "bench.profiles", "name": name,
        "shared": {"frames": [{"name": f} for f in frames]},
        "profiles": [{"type": "sampled", "name": name, "unit": "none", "startValue": 0, "endValue": total,
                      "samples": samples, "weights": weights}]}))


def summarise(raw: Path, wall_s: float | None = None, note: str = "") -> None:
    """`<name>-top.txt`, `<name>.svg` and `<name>.speedscope.json` beside py-spy's `<name>.txt`."""
    stacks = read_stacks(raw)
    write_top(stacks, raw.with_name(raw.stem + "-top.txt"), wall_s, note)
    write_svg(per_function(stacks), raw.with_suffix(".svg"), raw.stem)
    write_speedscope(per_function(stacks), raw.with_suffix(".speedscope.json"), raw.stem)


@contextmanager
def attach(pid: int, out: Path):
    """Record `pid` and its subprocesses while the block runs; then the summaries. SIGINT stops py-spy, which then
    writes what it has (it exits by itself when the process does)."""
    out.parent.mkdir(parents=True, exist_ok=True)
    log = out.with_suffix(".py-spy.log").open("wb")
    rec = subprocess.Popen(_record(out, "--pid", str(pid)), stdout=log, stderr=subprocess.STDOUT)
    t = time.perf_counter()
    try:
        yield
    finally:
        wall = time.perf_counter() - t
        rec.send_signal(signal.SIGINT)
        try:
            rec.wait(timeout=60)
        except subprocess.TimeoutExpired:
            rec.kill()
            rec.wait()
        log.close()
    if rec.returncode != 0 or not out.exists():
        raise SystemExit(f"py-spy failed (exit {rec.returncode}): {out.with_suffix('.py-spy.log')}")
    summarise(out, wall)


def can_attach() -> str | None:
    """None if py-spy may attach to a child of this process; else why not (run-all.sh's preflight)."""
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        time.sleep(0.5)
        r = subprocess.run([py_spy(), "dump", "--pid", str(child.pid)], capture_output=True, text=True, timeout=30)
        if r.returncode == 0:
            return None
        return (f"{(r.stderr or r.stdout).strip()[-300:] or f'exit {r.returncode}'} (py-spy may attach as root, "
                "or with kernel.yama.ptrace_scope=0)")
    except FileNotFoundError:
        return "py-spy isn't installed (pip install -e '.[bench]')"
    finally:
        child.kill()
        child.wait()


def _writer(chunks: int) -> None:
    """The profiled workload: bench.bench's batch ingest into a schema of its own."""
    import numpy as np

    from receiptdb import Ledger

    from .bench import bench_ingest_batch
    led = Ledger.connect(schema="receipt_bench_profile")
    try:
        led.init_schema(reset=True)
        cpu = time.process_time()
        out = bench_ingest_batch(led, np.random.default_rng(0), 384, chunks)
        out["client_cpu_s"] = round(time.process_time() - cpu, 2)
    finally:
        led.conn.execute("DROP SCHEMA IF EXISTS receipt_bench_profile CASCADE")
        led.close()
    print(json.dumps(out), flush=True)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="what", required=True)
    w = sub.add_parser("writer", help="profile a batch writer")
    w.add_argument("--out", type=Path, required=True, help="the directory the profile's files go to")
    w.add_argument("--chunks", type=int, default=100_000)
    w.add_argument("--by", choices=("function", "line"), default="function",
                   help="line: keep the line numbers and add the samples by line within " + ", ".join(BY_LINE))
    c = sub.add_parser("_writer")  # the child py-spy runs
    c.add_argument("--chunks", type=int, default=100_000)
    sub.add_parser("check", help="exit 1 unless py-spy may attach to a child of this process")
    args = ap.parse_args()
    if args.what == "_writer":
        _writer(args.chunks)
    elif args.what == "check":
        why = can_attach()
        if why:
            sys.exit(f"py-spy can't attach: {why}")
    else:
        args.out.mkdir(parents=True, exist_ok=True)
        raw = args.out / "writer.txt"
        t = time.perf_counter()
        r = subprocess.run(_record(raw, "--", sys.executable, "-m", "bench.profiles", "_writer", "--chunks", str(args.chunks),
                                   lines=args.by == "line"),
                           capture_output=True, text=True, env={**os.environ, "PYTHONUNBUFFERED": "1"})
        wall = time.perf_counter() - t
        sys.stdout.write(r.stdout)
        sys.stderr.write(r.stderr)
        # The writer's result line, its last act, says it finished; py-spy's exit isn't the writer's. As its parent,
        # py-spy can lose the child it reaps and exit 1 with every sample written (G-35, 2026-10-29's server run:
        # "No child process (os error 10)").
        lines = [ln for ln in r.stdout.splitlines() if ln.startswith("{")]
        if not lines:
            sys.exit(f"the profiled writer failed: no result line (py-spy exit {r.returncode})")
        if not raw.exists() or not read_stacks(raw):
            sys.exit(f"py-spy recorded no samples (exit {r.returncode})")
        if r.returncode != 0:
            print(f"py-spy exited {r.returncode} after the writer finished; its samples are kept", file=sys.stderr)
        result = json.loads(lines[-1])
        (args.out / "writer.json").write_text(json.dumps(result, indent=2) + "\n")
        summarise(raw, wall, f"the writer: {result['chunks']:,} chunks in {result['seconds']} s under the profiler "
                             f"({result['chunks_per_s']:,} a second), its own CPU {result['client_cpu_s']} s; the samples "
                             "include its start (imports, the schema)")


if __name__ == "__main__":
    main()
