"""A bench's percentage line, judged on interleaved runs (roadmap M5-27, process review PC-4).

An item's acceptance often says a bench's other cases stay "within 5%" of `main`. The same code varies 3 to 7% between
runs on a laptop, and a bench that keeps the most of three runs passes or fails that line partly by chance. So the two
sides run alternately (base, head, base, head ...), each case `repeat` times a side, and are compared on the median
for time and on the most for memory (a bound promises the peak). A case over the line on either is run again, the same
way, and judged on all its runs before it counts; so is one faster past it, since a false "faster" gets quoted too.
A change counts only past both the line and an absolute floor (`TIME_FLOOR_S`, `MEM_FLOOR_MB`): the figures are
rounded (time to 0.01 s, memory to a whole MB), and a small case's ratio would cross the line on rounding alone.

    rows = interleave(cases, repeat, run_base, run_head)          # each run_* returns one run's dict, or an error's
    report = judge(rows, line=0.05)                               # a verdict a case, what to run again
"""

from statistics import median

LINE = 0.05  # "within 5%", the line M4-59's and M4-60's acceptances name
TIME_FLOOR_S = 0.1  # a median moving less than this is rounding and scheduling, whatever its ratio
MEM_FLOOR_MB = 10  # a peak moving less than this is rounding and the allocator, whatever its ratio


def interleave(cases, repeat: int, run_base, run_head) -> dict:
    """Each case's runs on both sides, alternately, base first: {case: {"base": [...], "head": [...]}}."""
    out = {}
    for name in cases:
        runs = {"base": [], "head": []}
        for _ in range(repeat):
            runs["base"].append(run_base(name))
            runs["head"].append(run_head(name))
        out[name] = runs
    return out


def _timed(runs: list[dict]) -> list[dict]:
    return [r for r in runs if "seconds" in r]


def _ratio(head: float, base: float) -> float | None:
    return head / base if base > 0 else None


def verdict(base: list[dict], head: list[dict], line: float = LINE) -> dict:
    """One case's comparison. `seconds` compares the sides' medians, `rss_grew_mb` their most. `verdict`: within, over
    (slower or larger past the line and its floor), faster (quicker past both), or why it isn't compared: new, gone,
    skipped on both sides (a document that couldn't be fetched), or an error or a skip on one side."""
    b, h = _timed(base), _timed(head)
    if not base or all(r.get("missing") for r in base):
        return {"verdict": "new", "why": "the base has no such case"}
    if not head or all(r.get("missing") for r in head):
        return {"verdict": "gone", "why": "the head has no such case"}
    if not b and not h and all(str(r.get("outcome", "")).startswith("skipped") for r in base + head):
        return {"verdict": "skipped", "why": next(r["outcome"] for r in head)[:300]}
    for side, runs, timed in (("base", base, b), ("head", head, h)):
        if len(timed) < len(runs):
            bad = next(r for r in runs if "seconds" not in r)
            return {"verdict": "not compared", "why": f"the {side} side: {bad.get('error') or bad.get('outcome')}"[:300]}
    t_base, t_head = median(r["seconds"] for r in b), median(r["seconds"] for r in h)
    m_base, m_head = max(r["rss_grew_mb"] for r in b), max(r["rss_grew_mb"] for r in h)
    t_ratio, m_ratio = _ratio(t_head, t_base), _ratio(m_head, m_base)
    slower = t_head - t_base > TIME_FLOOR_S and (t_ratio is None or t_ratio > 1 + line)
    larger = m_head - m_base > MEM_FLOOR_MB and (m_ratio is None or m_ratio > 1 + line)
    quicker = t_base - t_head > TIME_FLOOR_S and t_ratio is not None and t_ratio < 1 - line
    out = {"runs": [len(b), len(h)],
           "seconds": {"base": round(t_base, 3), "head": round(t_head, 3),
                       "change": None if t_ratio is None else round(t_ratio - 1, 4)},
           "rss_grew_mb": {"base": m_base, "head": m_head, "change": None if m_ratio is None else round(m_ratio - 1, 4)},
           "verdict": "over" if slower or larger else "faster" if quicker else "within"}
    outcomes = ({r.get("outcome") for r in b}, {r.get("outcome") for r in h})
    if outcomes[0] != outcomes[1]:
        out["outcomes"] = {"base": sorted(o for o in outcomes[0] if o), "head": sorted(o for o in outcomes[1] if o)}
    return out


def judge(rows: dict, line: float = LINE) -> dict:
    """Every case's verdict, and the cases past the line either way, to run again before they count."""
    cases = {name: verdict(r["base"], r["head"], line) for name, r in rows.items()}
    return {"line": line, "floors": {"seconds": TIME_FLOOR_S, "rss_grew_mb": MEM_FLOOR_MB}, "cases": cases,
            "again": sorted(n for n, c in cases.items() if c["verdict"] in ("over", "faster"))}


def summary(report: dict) -> tuple[str, bool]:
    """The comparison's last line, and whether it passes: no case over the line, none that couldn't be compared."""
    cases = report["cases"]
    by = {v: sorted(n for n, c in cases.items() if c["verdict"] == v) for v in ("over", "not compared", "skipped")}
    line = report["line"]
    text = f"{len(by['over'])} of {len(cases)} over the {line * 100:g}% line" + (f": {', '.join(by['over'])}" if by["over"] else "")
    if by["not compared"]:
        text += f"; not compared: {', '.join(by['not compared'])}"
    if by["skipped"]:
        text += f"; skipped on both sides: {', '.join(by['skipped'])}"
    return text, not (by["over"] or by["not compared"])


def merged(first: dict, again: dict) -> dict:
    """A case's runs from its first pass and its second, together: what an over-the-line case is judged on."""
    return {name: {side: first[name][side] + again.get(name, {}).get(side, []) for side in ("base", "head")}
            for name in first}


def line_of(name: str, c: dict) -> str:
    """One case's line for the terminal."""
    if "seconds" not in c:
        return f"{name:24} {c['verdict']:13} {c.get('why', '')}"
    s, m = c["seconds"], c["rss_grew_mb"]
    pct = lambda x: "n/a" if x is None else f"{x:+.1%}"  # noqa: E731
    return (f"{name:24} {c['verdict']:13} time {s['base']:>8} -> {s['head']:>8} s ({pct(s['change'])}, medians)  "
            f"memory +{m['base']} -> +{m['head']} MB ({pct(m['change'])}, the most)"
            + (f"  outcomes differ: {c['outcomes']}" if "outcomes" in c else ""))
