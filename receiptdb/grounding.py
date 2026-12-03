"""Grounding checks: is each sentence of an answer supported by the passages it was built from?

A checker is called as ``checker(answer, passages) -> Grounding``. The result goes on the answer's
receipt (``meta.grounding``): a score (the share of checkable sentences that are supported), the
unsupported sentences as character spans of the answer (so no answer text is copied into metadata),
and the checker's name.

`LexicalGrounding` is built in and needs no model: a sentence is supported when most of its content
words appear in one passage and every number in it appears in the passages. That catches the common
failure (a figure, date or limit that isn't in the sources) but not a paraphrase that changes the
meaning; `receiptdb.integrations.anthropic.ClaudeGrounding` asks Claude instead.
"""

import re
from dataclasses import dataclass, field
from datetime import datetime, timezone

# A sentence ends at . ! or ? followed by whitespace (so "§14.2" and "3.5" don't end one), or a newline. Scanned by
# hand, each run of punctuation once: the regex it replaces (`[^\n]+?(?:[.!?]+(?=\s|$)|(?=\n)|$)`) rescanned a run
# for every character before it, quadratic in a long one (100,000 dots took 50 s, an answer to `POST /v1/log`; Fable's
# read of the reason check's fix, 2026-10-29). The spans are the regex's.
_STOPS = ".!?"
_WORD = re.compile(r"[a-z0-9]+(?:[.,][0-9]+)?")
_NUMBER_WORDS = {w: str(n) for n, w in enumerate(
    "zero one two three four five six seven eight nine ten eleven twelve thirteen fourteen fifteen sixteen "
    "seventeen eighteen nineteen twenty".split()) if w != "one"}  # "one" is too often not a number
_NUMBER_WORDS.update({"thirty": "30", "forty": "40", "fifty": "50", "sixty": "60", "seventy": "70", "eighty": "80",
                      "ninety": "90", "hundred": "100", "thousand": "1000"})
_STOP = set("""a an the and or but if then so of to in on at by for with from as is are was were be been being it its
this that these those there here which who whom whose what when where why how not no nor can could should would may
might must will shall do does did done has have had having i you he she we they them their our your my me us his her
than too very also just only such about into over under per any all each other more most some own same""".split())


def _sentence_spans(text: str):
    """The untrimmed spans `sentences` trims: from a character that isn't a newline, to the end of the first run of
    stops followed by whitespace or the end, or to the next newline, or to the end; at least one character."""
    n, i = len(text), 0
    while i < n:
        if text[i] == "\n":
            i += 1
            continue
        start, k = i, i + 1
        while True:
            if k >= n or text[k] == "\n":
                break
            if text[k] in _STOPS:
                r = k
                while r < n and text[r] in _STOPS:
                    r += 1
                if r == n or text[r].isspace():
                    k = r
                    break
                k = r  # a run followed by a word character ends nothing; none of its stops can either
                continue
            k += 1
        yield start, k
        i = k


def sentences(text: str) -> list[tuple[int, int]]:
    """Character spans of the sentences in `text` (trimmed, non-empty)."""
    spans = []
    for start, end in _sentence_spans(text):
        while start < end and text[start].isspace():
            start += 1
        while end > start and text[end - 1].isspace():
            end -= 1
        if end > start:
            spans.append((start, end))
    return spans


def _stem(w: str) -> str:
    for suffix in ("ing", "ed", "es", "ly", "s"):
        if len(w) > len(suffix) + 3 and w.endswith(suffix):
            return w[: -len(suffix)]
    return w


def _tokens(text: str) -> tuple[set[str], set[str]]:
    """(content words, numbers) of `text`."""
    words, numbers = set(), set()
    for w in _WORD.findall(text.lower()):
        if w in _NUMBER_WORDS:
            numbers.add(_NUMBER_WORDS[w])
        elif w[0].isdigit():
            numbers.add(w.replace(",", ""))
        elif w not in _STOP and len(w) > 2:
            words.add(_stem(w))
    return words, numbers


@dataclass
class Grounding:
    score: float  # supported / checkable sentences; 1.0 if nothing was checkable
    sentences: int
    unsupported: list[tuple[int, int]] = field(default_factory=list)  # character spans in the answer
    method: str = ""

    def to_meta(self, threshold: float) -> dict:
        return {"score": round(self.score, 3), "sentences": self.sentences,
                "unsupported": [list(s) for s in self.unsupported], "method": self.method,
                "grounded": self.score >= threshold, "checked_at": datetime.now(timezone.utc).isoformat()}


class LexicalGrounding:
    """Offline grounding check by word and number overlap (see the module docstring)."""

    name = "lexical@1"

    def __init__(self, overlap: float = 0.5, min_words: int = 3, threshold: float = 0.8):
        self.overlap, self.min_words, self.threshold = overlap, min_words, threshold

    def __call__(self, answer: str, passages: list[str]) -> Grounding:
        tokenized = [_tokens(p) for p in passages]
        all_numbers = set().union(*(n for _, n in tokenized)) if tokenized else set()
        spans = sentences(answer)
        checked, unsupported = 0, []
        for start, end in spans:
            words, numbers = _tokens(answer[start:end])
            if len(words) < self.min_words and not numbers:
                continue  # too short to judge ("Yes.", "See below.")
            checked += 1
            best = max((len(words & pw) / len(words) for pw, _ in tokenized), default=0.0) if words else 1.0
            if best < self.overlap or not numbers <= all_numbers:
                unsupported.append((start, end))
        score = 1.0 if not checked else (checked - len(unsupported)) / checked
        return Grounding(score, len(spans), unsupported, self.name)
