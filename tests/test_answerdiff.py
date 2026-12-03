"""The word diff of an answer and its re-answer (GB-11): exact within its budget, linear beyond it. No database."""

import random
import time

import pytest

from receiptdb import answerdiff
from receiptdb.answerdiff import DIFF_BUDGET, diff_words, readable, render


def _rejoined(diff: list[dict], side: str) -> str:
    return "".join(d["text"] for d in diff if d["op"] in ("same", side))


def test_a_small_change_is_a_word_diff():
    diff = diff_words("§14.2 notice: 90 days.", "§14.2 notice: 60 days.")
    assert render(diff) == "§14.2 notice: [-90-]{+60+} days."
    assert diff_words("", "") == [] and diff_words("x", "x") == [{"op": "same", "text": "x"}]
    assert diff_words("", "x") == [{"op": "added", "text": "x"}] and diff_words("x", "") == [{"op": "removed", "text": "x"}]


def test_the_diff_rebuilds_both_answers_within_and_beyond_the_budget():
    for n in (3, 400, 5000):
        old, new = "intro. " + "a b " * n + "outro.", "intro. " + "b a " * n + "outro."
        diff = diff_words(old, new)
        assert _rejoined(diff, "removed") == old and _rejoined(diff, "added") == new
        assert diff[0] == {"op": "same", "text": "intro. "} and diff[-1]["op"] == "same"


def test_beyond_the_budget_the_middle_is_one_removal_and_one_addition():
    n = int(DIFF_BUDGET ** 0.5)  # tokens a side: words and spaces
    old, new = "keep " + "a b " * n + "end", "keep " + "b a " * n + "end"
    assert [d["op"] for d in diff_words(old, new)] == ["same", "removed", "added", "same"]
    assert readable(old, new).startswith("was: ")


def test_the_diff_costs_the_answers_length_not_its_square():
    """35 s for two 32,000-character answers before GB-11; 200,000 characters each now well under a second."""
    started = time.perf_counter()
    diff_words("a b " * 50_000, "b a " * 50_000)
    assert time.perf_counter() - started < 1.0


def test_a_rewritten_answer_stops_at_the_budget():
    """Two answers of 1,000 different words share only their spaces, and difflib searches again after each space it
    matches, every search visiting every pair of spaces left: 21 s uncounted, with both sides inside any bound on their
    lengths' product. Counted, the searches stop at DIFF_BUDGET (0.2 s) and the rest is one removal and one addition."""
    old, new = " ".join(f"x{i}" for i in range(1000)), " ".join(f"y{i}" for i in range(1000))
    started = time.perf_counter()
    diff = diff_words(old, new)
    assert time.perf_counter() - started < 5.0
    assert len(diff) < 30, len(diff)  # 14: a few spaces matched, then the budget; 2,996 pieces uncounted
    assert _rejoined(diff, "removed") == old and _rejoined(diff, "added") == new
    assert readable(old, new, diff).startswith("was: ")


@pytest.mark.parametrize("budget", [DIFF_BUDGET, 200, 20, 0])
def test_any_budget_gives_a_diff_that_rebuilds_both_answers_and_is_the_same_each_time(budget, monkeypatch):
    """Whatever the budget cuts short: the pieces rebuild both texts, none is empty, no two neighbours have the same op,
    and the same pair gives the same diff (the budget counts work, not time)."""
    monkeypatch.setattr(answerdiff, "DIFF_BUDGET", budget)
    rng, words = random.Random(11), ["a", "b", "c", "the", "§1", " ", "  ", "\n", "x.", "é", "\t"]
    for _ in range(2000):
        old = "".join(rng.choice(words) for _ in range(rng.randint(0, 40)))
        cut = rng.randint(0, len(old))
        new = ("".join(rng.choice(words) for _ in range(rng.randint(0, 40))) if rng.random() < 0.6
               else old[:cut] + rng.choice(words) + old[rng.randint(cut, len(old)):])
        diff = diff_words(old, new)
        assert _rejoined(diff, "removed") == old and _rejoined(diff, "added") == new, (old, new, diff)
        assert all(d["text"] for d in diff) and diff == diff_words(old, new), (old, new, diff)
        assert all(d["op"] != e["op"] for d, e in zip(diff, diff[1:])), (old, new, diff)
