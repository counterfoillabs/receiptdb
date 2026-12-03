"""Comparing an answer with its re-answer: did it change, and how."""

import difflib
import re

_TOKEN = re.compile(r"\s+|[^\s]+")

# An answer's text over the API and the MCP server (GB-11): a recorded or re-answered answer is compared word by word
# with the one it replaces, and kept whole in the ledger; 250,000 characters is over 60,000 tokens of model output.
# Longer gets 422 from the API (server.py's AnswerIn, ReanswerIn, CacheStoreIn) and a tool error from `record_answer`.
MAX_ANSWER_CHARS = 250_000


def normalized(text: str) -> str:
    """Case, spacing and punctuation don't count as a change."""
    return " ".join(re.sub(r"[^\w\s%$§.,]", " ", text.lower()).replace(",", " ").split()).strip(" .")


def same_text(old: str, new: str) -> bool:
    """The default comparator: the same after normalizing case, spacing and punctuation."""
    return normalized(old) == normalized(new)


# The word diff's budget (GB-11): SequenceMatcher with autojunk off costs far more than the answers' length when
# tokens repeat, and every answer's spaces do: each search for a longest match visits every pair of equal tokens in
# its range, and a rewritten answer (little shared but the spaces) needs a search per match found, so two answers of
# 1,000 different words took 21 s. The common prefix and suffix are trimmed first (linear), then the middle's
# searches are counted before they run: a search costs its tokens on the old side plus their occurrences on the new
# side, and one that would take the diff past DIFF_BUDGET isn't run: its stretch is one removal and one addition.
# Counted, not timed, so the same two answers always give the same diff. Four million is about 0.2 s at worst
# (measured: 0.11 s for 1,000 words a side of the same two words out of step, 0.21 s for 1,000 different words a side).
DIFF_BUDGET = 4_000_000


def _matching_blocks(a: list[str], b: list[str]) -> list[tuple[int, int, int]]:
    """difflib's matching blocks of `a` and `b` (the same searches in the same order, so the same blocks while the
    budget lasts), each search charged to DIFF_BUDGET before it runs; a range whose search can't be paid for has none."""
    if not a or not b:
        return []
    matcher = difflib.SequenceMatcher(a=a, b=b, autojunk=False)
    cost = [0]  # cost[i]: what a search over a[:i] visits, so a range's is a difference
    for token in a:
        cost.append(cost[-1] + 1 + len(matcher.b2j.get(token, ())))
    spent, blocks, queue = 0, [], [(0, len(a), 0, len(b))]
    while queue:
        alo, ahi, blo, bhi = queue.pop()
        if spent + cost[ahi] - cost[alo] > DIFF_BUDGET:
            continue
        spent += cost[ahi] - cost[alo]
        i, j, k = matcher.find_longest_match(alo, ahi, blo, bhi)
        if k:
            blocks.append((i, j, k))
            if alo < i and blo < j:
                queue.append((alo, i, blo, j))
            if i + k < ahi and j + k < bhi:
                queue.append((i + k, ahi, j + k, bhi))
    return sorted(blocks)


def diff_words(old: str, new: str) -> list[dict]:
    """A word-level diff: [{"op": "same"|"removed"|"added", "text": ...}, ...]; the "same" and "removed" texts joined
    are `old`, the "same" and "added" ones `new`. A differing stretch too costly to align within DIFF_BUDGET is one
    removal and one addition."""
    a, b = _TOKEN.findall(old), _TOKEN.findall(new)
    head = 0
    while head < min(len(a), len(b)) and a[head] == b[head]:
        head += 1
    tail = 0
    while tail < min(len(a), len(b)) - head and a[-1 - tail] == b[-1 - tail]:
        tail += 1
    mid_a, mid_b = a[head:len(a) - tail], b[head:len(b) - tail]
    out: list[dict] = []

    def put(op: str, tokens: list[str]) -> None:
        if not tokens:
            return
        if out and out[-1]["op"] == op:  # adjacent matches (difflib joins them too), the prefix or the suffix
            out[-1]["text"] += "".join(tokens)
        else:
            out.append({"op": op, "text": "".join(tokens)})

    put("same", a[:head])
    i = j = 0
    for bi, bj, size in [*_matching_blocks(mid_a, mid_b), (len(mid_a), len(mid_b), 0)]:
        put("removed", mid_a[i:bi])
        put("added", mid_b[j:bj])
        put("same", mid_a[bi:bi + size])
        i, j = bi + size, bj + size
    put("same", a[len(a) - tail:])
    return out


def render(diff: list[dict]) -> str:
    """Plain text: [-removed-]{+added+}."""
    return "".join(d["text"] if d["op"] == "same" else (f"[-{d['text']}-]" if d["op"] == "removed" else f"{{+{d['text']}+}}")
                   for d in diff)


def readable(old: str, new: str, diff: list[dict] | None = None) -> str:
    """For people: an inline diff when the wording mostly matches, otherwise "was: … / now: …"
    (a model rephrasing its answer makes a word diff unreadable)."""
    diff = diff if diff is not None else diff_words(old, new)
    kept = sum(len(d["text"]) for d in diff if d["op"] == "same")
    if kept >= 0.6 * max(len(old), len(new), 1):
        return render(diff)
    return f"was: {old}\nnow: {new}"
