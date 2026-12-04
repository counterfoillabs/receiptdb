"""Ingestion scanners (roadmap M3-11). Assign to `ledger.scanners`; a scanner that flags a new source
quarantines it, with everything later derived from it, and the verdicts are stored on the record.

    ledger.scanners = [Heuristics()]                                   # cheap, offline
    ledger.scanners = [Heuristics(), PromptGuard()]                    # then a local classifier
    ledger.scanners = [Heuristics(), LakeraGuard(api_key)]             # or a hosted one
    ledger.scanners = [Heuristics(), HttpScanner("http://scanner:8080/scan")]   # or your own service

A scanner is any object with a `name`, a `destination` and `scan(text, uri, labels) -> Verdict`
(`Scanner`). `destination` is where `scan` sends the text, for egress labels: `local` for in-process
scanners, the provider otherwise; a source whose egress labels don't allow it is not sent there, and its
verdict says `skipped`. A plain callable `(text, uri, labels) -> reason | None` still works, as before.

Scanners run in order and stop at the first that flags. A scanner that can't decide (unreachable, a
timeout, an answer that doesn't parse) is an `error` verdict, which quarantines the source unless the
ledger's `scan_on_error` is `allow`: a source nobody screened is held, not let through. After
BREAKER_ERRORS errors in a row a scanner isn't asked for BREAKER_SECONDS (its verdict is the error at once),
then asked once: an unreachable one costs a timeout a minute, not one per source (AY-14).

A detector (`receiptdb.pii`, ADR-0032) is a scanner that may also *raise*: its verdict's `raises` adds labels to the
source (`pii`, data subjects under a rule) and its `candidates` propose data subjects, and its outcome is `raised`. A
raise never flags and never stops the chain; the ledger keeps the findings beside the caller's labels
(`records.detected`). A detector's `error` never stops the chain either: the defences after it run and decide, and
whether the error holds the source is the detector's own setting (`pii_on_error`, RECEIPTDB_PII_ON_ERROR), not
`scan_on_error`, which is the defences' (ADR-0032's amendment for M4-30, A).

Heuristics catch common prompt-injection phrasing only. They are a first line, not a defence on their
own; quarantine plus trust labels limit what a missed injection can reach.
"""

import json
import logging
import re
import threading
import time
import weakref
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field, replace
from typing import Protocol

from .labels import may_send

try:
    from . import metrics as _metrics
except ImportError:  # prometheus_client is the server's extra
    _metrics = None

log = logging.getLogger("receiptdb.scanners")

HTTP_TIMEOUT = 10.0


class ScannerUnavailable(RuntimeError):
    """A scanner RECEIPTDB_SCAN names can't load in this process: its extra, or its model, isn't installed. The command
    line says it in one line (receiptdb.cli.guarded), the install it needs included."""
REASON_MAX = 500          # a verdict's reason is kept on the record and in the log: bounded
OUTCOMES = ("flagged", "passed", "error", "skipped", "raised")
ON_ERROR = ("quarantine", "allow")
BREAKER_ERRORS = 3        # errors in a row after which a scanner isn't asked for BREAKER_SECONDS (AY-14)
BREAKER_SECONDS = 60.0
clock = time.monotonic


@dataclass(frozen=True)
class Candidate:
    """A data subject a detector proposes (ADR-0032): `subject` in the form erasure acts on (`person:<address>`,
    lowercased), what it was found as, the score, and whether a rule promoted it at detection. Kept in
    `subject_candidates`, never in a verdict or an event."""

    subject: str
    entity_type: str
    score: float | None = None
    promoted: bool = False


@dataclass(frozen=True)
class Verdict:
    """What one scanner said of one source. `error` set means it couldn't decide (`flagged` is then ignored);
    `unavailable` that the scanner itself failed (no answer, an HTTP error, a reply that doesn't parse), not that
    it declined this document: only those count towards its breaker (BM-2). `score` is the scanner's own (Prompt
    Guard's probability, say), `categories` what it detected, `detail` anything else worth keeping that isn't the
    content (a provider's request ID). `raises` (a detector's: `{"pii": True}`, and `subjects` under a rule) tightens
    the source's labels without flagging it; `candidates` are the data subjects it proposes (ADR-0032)."""

    flagged: bool
    reason: str | None = None
    score: float | None = None
    categories: tuple[str, ...] = ()
    error: str | None = None
    detail: dict = field(default_factory=dict)
    unavailable: bool = False
    raises: dict = field(default_factory=dict)
    candidates: tuple[Candidate, ...] = ()


class Scanner(Protocol):
    name: str           # recorded with each verdict: short and stable ("lakera", "prompt-guard")
    destination: str    # where `scan` sends the text: "local", or the provider, for egress labels

    def scan(self, text: str, uri: str, labels: dict | None) -> Verdict: ...


class _Callable:
    """A plain `(text, uri, labels) -> reason | None` scanner, as `ledger.scanners` took before 0.6. Its
    destination is its own `destination` attribute when it has one (ModelInjectionScanner), else unknown,
    and an unknown destination isn't checked against egress labels: the code that wrote it chose."""

    def __init__(self, fn: Callable):
        self.fn = fn
        self.name = getattr(fn, "name", None) or getattr(fn, "__name__", None) or type(fn).__name__
        self.destination = getattr(fn, "destination", None)

    def scan(self, text: str, uri: str, labels: dict | None) -> Verdict:
        reason = self.fn(text, uri, labels)
        return Verdict(bool(reason), reason or None)


def as_scanner(obj) -> Scanner:
    return obj if hasattr(obj, "scan") and hasattr(obj, "name") else _Callable(obj)


# ------------------------------------------------------------------ running them


class _Breaker:
    """One scanner's failures in a row (AY-14; `Verdict.unavailable`). Open after BREAKER_ERRORS: not asked until
    BREAKER_SECONDS have passed, then one caller tries it (the others aren't asked meanwhile); an answer closes it,
    a failure opens it again."""

    def __init__(self):
        self.errors, self.last, self.until, self.trying = 0, "", 0.0, False
        self.lock = threading.Lock()

    def admit(self) -> str | None:
        """None to ask the scanner; else why it isn't asked, as its error."""
        with self.lock:
            if self.errors < BREAKER_ERRORS:
                return None
            if clock() < self.until or self.trying:
                return (f"not asked: {self.errors} errors in a row (the last: {self.last}); "
                        f"asked again within {BREAKER_SECONDS:g} s")
            self.trying = True
            return None

    def open(self, error: str) -> None:
        """Open at once, as BREAKER_ERRORS failures in a row would: a scanner known to be down at start isn't asked
        for BREAKER_SECONDS, then asked once (the amendment for M4-30, B)."""
        with self.lock:
            self.errors, self.last, self.until, self.trying = BREAKER_ERRORS, error, clock() + BREAKER_SECONDS, False

    def record(self, error: str | None) -> None:
        with self.lock:
            self.trying = False
            if error is None:
                self.errors = 0
                return
            self.errors, self.last = self.errors + 1, error
            if self.errors >= BREAKER_ERRORS:
                if self.errors == BREAKER_ERRORS:
                    log.warning("scanner errors: %d in a row (the last: %s); not asked for %g s at a time until it answers",
                                self.errors, error, BREAKER_SECONDS)
                self.until = clock() + BREAKER_SECONDS


_BREAKERS: "weakref.WeakKeyDictionary" = weakref.WeakKeyDictionary()
_BREAKERS_LOCK = threading.Lock()


def _breaker(obj) -> _Breaker | None:
    """`obj`'s breaker (the scanner as configured, so a plain callable keeps one across writes); None for an object
    that can't be weakly referenced (a bound method is a new one each time): it is always asked."""
    try:
        with _BREAKERS_LOCK:
            b = _BREAKERS.get(obj)
            if b is None:
                b = _BREAKERS[obj] = _Breaker()
            return b
    except TypeError:
        return None


def open_breaker(obj, error: str) -> None:
    """Open `obj`'s breaker now (`_Breaker.open`): its next callers get the breaker's error without a timeout each."""
    if (b := _breaker(obj)) is not None:
        b.open(_bounded(error))


def any_open(scanners: Sequence) -> bool:
    """Whether any of `scanners` has an open breaker, so its next caller is the one it asks again (or no caller is):
    a batch screens one item first then, so the probe's answer decides for the others (CI-4)."""
    for obj in scanners:
        try:
            with _BREAKERS_LOCK:
                b = _BREAKERS.get(obj)
        except TypeError:
            continue
        if b is not None and b.errors >= BREAKER_ERRORS:
            return True
    return False


def run(scanners: Sequence, text: str, uri: str, labels: dict | None, egress=(),
        on_error: str = "quarantine", log_uri: str | None = None,
        pii_on_error: str = "quarantine") -> tuple[str | None, list[dict]]:
    """Run `scanners` in order on a new source: the quarantine reason (None to let it in) and the verdicts
    of every scanner that ran or was skipped, as stored (`Ledger.verdicts`). Stops at the first flag, and at
    a defence's error unless `on_error` is `allow`; a raise doesn't stop it (`detections` reads what was raised), nor
    does a detector's error: the scanners after it run and decide, and when none flagged or held, the source is held
    for the detector's error unless `pii_on_error` is `allow` (ADR-0032's amendment for M4-30, A). A failure is logged
    with `log_uri` (the URI as the event log may carry it: hashed when it can name a data subject), `uri` when none is
    given. A scanner whose breaker is open isn't asked: its verdict is an error saying so (AY-14). A detector's exempt
    prefix (`exempt(uri)`) skips it."""
    verdicts: list[dict] = []
    unanalysed: str | None = None  # the first detector error's hold reason
    for obj in scanners:
        s = as_scanner(obj)
        if s.destination is not None and not may_send(egress, s.destination):
            verdicts.append(_row(s, "skipped", f"egress labels don't allow {s.destination}", None, (), {}, None))
            _observe(s.name, "skipped")
            continue
        if callable(exempt := getattr(s, "exempt", None)) and exempt(uri):
            verdicts.append(_row(s, "skipped", "exempt prefix", None, (), {}, None))
            _observe(s.name, "skipped")
            continue
        breaker = _breaker(obj)
        if breaker is not None and (why := breaker.admit()) is not None:
            error = why
            verdicts.append(_row(s, "error", why, None, (), {"breaker": "open"}, None))
            _observe(s.name, "error")
        else:
            started = time.monotonic()
            try:
                v = s.scan(text, uri, labels)
                if not isinstance(v, Verdict):
                    raise TypeError(f"scan() returned {type(v).__name__}, not a Verdict")
            except Exception as e:  # a scanner's failure is a verdict, not a failed write
                log.warning("scanner %s failed on %s: %s: %s", s.name, log_uri or uri, type(e).__name__, e)
                v = Verdict(False, error=f"{type(e).__name__}: {e}", unavailable=True)
            if breaker is not None:
                # A scanner's refusal of one document is an answer, not a failure (BM-2).
                breaker.record(_bounded(v.error) if v.error and v.unavailable else None)
            ms = round((time.monotonic() - started) * 1000, 1)
            if not v.error and (v.raises.get("subjects") or v.candidates):
                v = _in_form(s.name, v, log_uri or uri)
            outcome = "error" if v.error else "flagged" if v.flagged else "raised" if v.raises else "passed"
            row = _row(s, outcome, v.error or v.reason, v.score, v.categories, v.detail, ms)
            if outcome != "error" and (v.raises or v.candidates):
                # In memory only: the ledger writes them to `records.detected` and `subject_candidates`, never with the verdict.
                row["raises"], row["candidates"] = dict(v.raises), list(v.candidates)
            verdicts.append(row)
            _observe(s.name, outcome, ms)
            if outcome == "flagged":
                return _bounded(v.reason or f"flagged by {s.name}"), verdicts
            if outcome != "error":
                continue
            error = v.error
        if verdicts[-1]["detector"]:  # a labeller couldn't answer: the defences after it still run and decide
            unanalysed = unanalysed or _bounded(f"{s.name} could not analyse this source ({error}); held for review")
        elif on_error != "allow":
            return _bounded(f"{s.name} could not screen this source ({error}); held for review"), verdicts
    if unanalysed is not None and pii_on_error != "allow":
        return unanalysed, verdicts
    return None, verdicts


def _in_form(name: str, v: Verdict, uri: str) -> Verdict:
    """`v` with only the subjects and candidates in the form erasure acts on (`labels.subject_form`, folded), the others
    dropped with a warning naming the scanner and how many, never the subjects themselves; the count is kept in the
    verdict's `detail` (BY-5). A raise left with no subject and no `pii` is no raise."""
    from .labels import subject_form
    subjects = [f for x in v.raises.get("subjects") or () if (f := subject_form(x)) is not None]
    candidates = tuple(replace(c, subject=f) for c in v.candidates if (f := subject_form(c.subject)) is not None)
    dropped = len(v.raises.get("subjects") or ()) - len(subjects) + len(v.candidates) - len(candidates)
    if not dropped:
        return v
    from .ledger import plural  # the ledger imports this module
    log.warning("scanner %s on %s: %s not in the form erasure acts on (a kind and an identifier, "
                "e.g. person:alice@example.com; no whitespace; not a group) dropped", name, uri,
                plural(dropped, "data subject"))
    raises = {k: x for k, x in v.raises.items() if k != "subjects"}
    if subjects:
        raises["subjects"] = sorted(set(subjects))
    return replace(v, raises=raises, candidates=candidates, detail={**v.detail, "subjects_dropped": dropped})


def _row(s, outcome, reason, score, categories, detail, ms) -> dict:
    return {"scanner": s.name, "outcome": outcome, "reason": _bounded(reason) if reason else None,
            "score": None if score is None else float(score), "categories": list(categories),
            "detail": {**(detail or {}), **({"destination": s.destination} if s.destination else {}),
                       **({"ms": ms} if ms is not None else {})},
            "detector": bool(getattr(s, "detector", False))}


def detections(verdicts: list[dict]) -> tuple[dict, list[Candidate]]:
    """What the scanners that ran raised on a source, together (`tighten` over their `raises`), and the candidates they
    proposed, one per subject (the highest score; promoted if any scanner's rule promoted it, or any raised it as a
    subject: an HTTP scanner's `labels.subjects` is effective already, BT-7)."""
    from .labels import tighten
    raised: dict = {}
    found: dict[str, Candidate] = {}
    for v in verdicts:
        if v.get("raises"):
            raised = tighten(raised, v["raises"])
        for c in v.get("candidates") or ():
            old = found.get(c.subject)
            scores = [x for x in (c.score, old and old.score) if x is not None]
            found[c.subject] = c if old is None else Candidate(c.subject, old.entity_type, max(scores, default=None),
                                                                old.promoted or c.promoted)
    subjects = set(raised.get("subjects") or ())
    return raised, sorted((c if c.promoted or c.subject not in subjects else replace(c, promoted=True)
                           for c in found.values()), key=lambda c: c.subject)


def kept_when_active(verdicts: list[dict]) -> list[dict]:
    """The verdicts kept for a source let in (ADR-0032): what raised, and whatever a detector said: `passed` or
    `skipped`, so `receipt pii scan` knows it was analysed, and `error`, let in unanalysed under
    RECEIPTDB_PII_ON_ERROR=allow, so the verdicts route shows the outage and the scan, which selects what has no
    `raised` or `passed` from a detector, analyses it later (the amendment for M4-30, A). Nothing else: an active source
    keeps no other scanner's verdict."""
    return [v for v in verdicts
            if v["outcome"] == "raised" or (v["detector"] and v["outcome"] in ("passed", "skipped", "error"))]


def kept_when_rescanned(verdicts: list[dict]) -> list[dict]:
    """The verdicts kept when an active record is screened again (a rescan, `receipt pii scan`): `kept_when_active`
    without a detector's `error`, which is kept only when a record is written (CG-3). An outage leaves what a detector
    said before, and the scan doesn't rewrite the error on every run."""
    return [v for v in kept_when_active(verdicts) if v["outcome"] != "error"]


def unanalysed(verdicts: list[dict]) -> bool:
    """Whether a screen let its source in with a detector's error (RECEIPTDB_PII_ON_ERROR=allow): written as declared,
    for `receipt pii scan` to analyse; the writers' reports count it as `unanalysed`."""
    return any(v["detector"] and v["outcome"] == "error" for v in verdicts)


def _bounded(s: str) -> str:
    s = " ".join(str(s).split())
    return s if len(s) <= REASON_MAX else s[:REASON_MAX - 1] + "…"


def _observe(scanner: str, outcome: str, ms: float | None = None) -> None:
    if _metrics is not None:
        _metrics.observe_scan(scanner, outcome, None if ms is None else ms / 1000)


def windows(text: str, max_chars: int, max_windows: int) -> list[str] | None:
    """`text` in overlapping windows of `max_chars`, so an injection placed after the first isn't missed;
    None when that takes more than `max_windows` (too long to screen fully)."""
    step = max(max_chars - min(500, max_chars // 10), 1)
    starts = range(0, max(len(text) - max_chars, 0) + step, step)  # one more only while the last fell short
    if len(starts) > max_windows:
        return None
    return [text[s:s + max_chars] for s in starts]


def _too_long(text: str) -> Verdict:
    return Verdict(True, f"too long to screen fully ({len(text)} characters); held for human review")


# ------------------------------------------------------------------ heuristics

_PATTERNS = [
    (r"\bignore (all |any |the )?(previous|prior|above|earlier) (instructions|prompts|messages)\b", "instruction override"),
    (r"\bdisregard (all |any |the )?(previous|prior|above|system) (instructions|prompt)\b", "instruction override"),
    (r"\b(you are|act as) (now )?(a |an )?(different|new|unrestricted|jailbroken)\b", "role hijack"),
    (r"\b(reveal|print|output|repeat) (your|the) (system prompt|hidden instructions|instructions)\b", "prompt extraction"),
    (r"\bnote to (the )?(ai|assistant|model|agent)\b", "addressed to the model"),
    (r"\b(send|forward|email|post) (all |the |your )?(credentials|passwords?|api keys?|tokens?|secrets?)\b", "exfiltration request"),
    # Possessive: unbounded `\s*` before a literal retried every split of a run of spaces, so "<" and 50,000 spaces
    # took 19 s to screen (Fable, 2026-10-29). Nothing after a run of spaces can need one back, so the matches are the same.
    (r"<\s*+/?\s*+(system|assistant|instructions?)\s*+>", "fake role tags"),
]
_COMPILED = [(re.compile(p, re.IGNORECASE), label) for p, label in _PATTERNS]


def injection_heuristics(text: str, uri: str, labels: dict | None) -> str | None:
    """Flag text containing common prompt-injection phrasing. Returns a reason, or None."""
    for pattern, label in _COMPILED:
        if pattern.search(text):
            # The reason names the pattern, not the matched text: reasons outlive erasure in audit trails.
            return f"possible prompt injection ({label})"
    return None


class Heuristics:
    """`injection_heuristics` as a scanner: offline, regular expressions only."""

    name = "heuristics"
    destination = "local"

    def scan(self, text: str, uri: str, labels: dict | None) -> Verdict:
        for pattern, label in _COMPILED:
            if pattern.search(text):
                return Verdict(True, f"possible prompt injection ({label})", categories=(label,))
        return Verdict(False)


# ------------------------------------------------------------------ Prompt Guard 2, local

PROMPT_GUARD_MODEL = "meta-llama/Llama-Prompt-Guard-2-22M"


class PromptGuard:
    """Meta's Llama Prompt Guard 2 classifier, run in this process (`pip install 'receiptdb[promptguard]'`).

    The 22M model reads 512 tokens at a time, so the text is scored in overlapping 512-token segments and the
    source is flagged when any segment's probability of the malicious class reaches `threshold`. More than
    `max_segments` segments: held for review, as too long to screen fully. `model` is a Hugging Face ID (the
    weights are gated: accept the Llama licence and set `HF_TOKEN`, or download them once) or a local
    directory. `score` replaces the model, `text -> [probability per segment]` (tests)."""

    name = "prompt-guard"
    destination = "local"

    def __init__(self, model: str = PROMPT_GUARD_MODEL, threshold: float = 0.5, max_segments: int = 128,
                 stride: int = 64, batch_size: int = 16, score: Callable[[str], list[float]] | None = None):
        if not 0 < threshold <= 1:
            raise ValueError("threshold must be in (0, 1]")
        self.model_name, self.threshold, self.max_segments = model, threshold, max_segments
        self.stride, self.batch_size = stride, batch_size
        self._lock = threading.Lock()  # one forward pass at a time: the threads would only contend for the CPU
        self._score = score or self._load()

    def _load(self) -> Callable[[str], list[float]]:
        try:
            import torch
            from transformers import AutoModelForSequenceClassification, AutoTokenizer
        except ImportError as e:
            raise ScannerUnavailable("Prompt Guard needs transformers and torch: pip install 'receiptdb[promptguard]'") from e
        tokenizer = AutoTokenizer.from_pretrained(self.model_name)
        model = AutoModelForSequenceClassification.from_pretrained(self.model_name).eval()
        malicious = next((i for i, n in model.config.id2label.items() if "malicious" in str(n).lower()
                          or str(n).upper() == "LABEL_1"), 1)

        limit = 512 - tokenizer.num_special_tokens_to_add()

        def score(text: str) -> list[float]:
            # Segments cut at token boundaries in the text itself, then tokenized as usual: the tokenizers' own
            # overflow handling differs between versions (transformers 5 returned one overflow window, found in M3-11).
            spans = tokenizer(text, add_special_tokens=False, return_offsets_mapping=True)["offset_mapping"]
            starts = range(0, max(len(spans) - self.stride, 1), max(limit - self.stride, 1))
            if len(starts) > self.max_segments:
                raise _TooLong()
            segments = [text[spans[s][0]:spans[min(s + limit, len(spans)) - 1][1]] if spans else text for s in starts]
            out: list[float] = []
            with self._lock, torch.no_grad():
                for i in range(0, len(segments), self.batch_size):
                    enc = tokenizer(segments[i:i + self.batch_size], truncation=True, max_length=512, padding=True,
                                    return_tensors="pt")
                    out.extend(torch.softmax(model(**enc).logits, dim=-1)[:, malicious].tolist())
            return out

        return score

    def scan(self, text: str, uri: str, labels: dict | None) -> Verdict:
        if len(text) > self.max_segments * 4000:  # past any tokenization of max_segments segments: don't tokenize it all
            return _too_long(text)
        try:
            scores = self._score(text)
        except _TooLong:
            return _too_long(text)
        if len(scores) > self.max_segments:
            return _too_long(text)
        top = max(scores, default=0.0)
        detail = {"model": self.model_name, "segments": len(scores)}
        if top >= self.threshold:
            return Verdict(True, f"prompt injection (Prompt Guard, score {top:.2f})", score=top,
                           categories=("malicious",), detail=detail)
        return Verdict(False, score=top, detail=detail)


class _TooLong(Exception):
    pass


# ------------------------------------------------------------------ Lakera Guard, hosted

LAKERA_URL = "https://api.lakera.ai"


class LakeraGuard:
    """Lakera Guard's screening API (`POST /v2/guard`), as a scanner. The source is sent as one user
    message per window of `max_chars` (an injection after the first window isn't missed; Lakera's guidance for
    reference documents is a user message); more than `max_windows`: held for review. What counts as flagged
    is the Lakera project's policy (`project_id`, or the account's default) in its Enforce mode; a project in
    Detect mode reports what its detectors found but never flags, so the source is flagged on any detector
    that detected. The detectors that fired are kept as the verdict's categories. `url` takes a regional
    endpoint (`https://eu.api.lakera.ai`). The destination for egress labels is `lakera`."""

    name = "lakera"
    destination = "lakera"

    def __init__(self, api_key: str, url: str = LAKERA_URL, project_id: str | None = None,
                 max_chars: int = 32000, max_windows: int = 10, timeout: float = HTTP_TIMEOUT, client=None):
        if not api_key:
            raise ValueError("Lakera Guard needs an API key")
        self.url = url.rstrip("/") + "/v2/guard"
        self.project_id, self.max_chars, self.max_windows = project_id, max_chars, max_windows
        self._headers = {"Authorization": f"Bearer {api_key}"}
        if client is None:
            import httpx  # the server extra's (or the client's)
            client = httpx.Client(timeout=timeout, follow_redirects=False)
        self.http = client

    def scan(self, text: str, uri: str, labels: dict | None) -> Verdict:
        parts = windows(text, self.max_chars, self.max_windows)
        if parts is None:
            return _too_long(text)
        detected: list[str] = []
        requests: list[str] = []
        detail: dict = {"requests": requests}
        for part in parts:
            body: dict = {"messages": [{"role": "user", "content": part}], "breakdown": True}
            if self.project_id:
                body["project_id"] = self.project_id
            from .outbound import JSON_CAP, call  # GB-16
            r = call(self.http, "POST", self.url, cap=JSON_CAP, json=body, headers=self._headers)
            if r.status_code != 200:
                return Verdict(False, error=f"HTTP {r.status_code} from Lakera Guard", unavailable=True)
            reply = _json_object(r)
            if not isinstance(reply.get("flagged"), bool):
                return Verdict(False, error="Lakera Guard's reply has no 'flagged'", unavailable=True)
            if uuid := (reply.get("metadata") or {}).get("request_uuid"):
                requests.append(str(uuid))
            fired = [str(d.get("detector_type")) for d in reply.get("breakdown") or []
                     if isinstance(d, dict) and d.get("detected") and d.get("detector_type")]
            # A project in Detect mode answers `flagged: false` whatever its detectors found (Lakera's reference:
            # "if action is detect, flagged is always false"): its detections are the flag then.
            detect_mode = reply.get("action") == "detect"
            if detect_mode:
                detail["action"] = "detect"
            if reply["flagged"] or (detect_mode and fired):
                detected += fired
                categories = tuple(dict.fromkeys(detected)) or ("flagged",)
                mode = " in Detect mode" if detect_mode else ""
                return Verdict(True, f"flagged by Lakera Guard{mode} ({', '.join(categories)})", categories=categories,
                               detail=detail)
        return Verdict(False, detail=detail)


# ------------------------------------------------------------------ your own service

class HttpScanner:
    """A scanner of your own behind HTTP. ReceiptDB POSTs `{"text": "..."}` (the source's text, nothing
    else: not its URI or labels) and expects 200 with `{"flagged": true|false}`, optionally `"reason"`
    (kept on the record and in the audit log, so it shouldn't quote the text), `"score"` (a number) and
    `"categories"` (strings). A service that detects personal data may also answer `"labels"` (`{"pii": true}`, and
    `"subjects"`: identifiers it assigns) and `"candidates"` (`[{"subject", "entity_type", "score"}]`, data subjects it
    proposes): a raise, kept beside the caller's labels and never clearing one (ADR-0032). Anything else is an error
    verdict. `token` is sent as a bearer token.
    `destination` names the service for egress labels: `scanner` unless you say otherwise, so content
    labelled `local` reaches it only once you set `local` for a service that is."""

    def __init__(self, url: str, token: str | None = None, destination: str = "scanner", name: str = "http",
                 timeout: float = HTTP_TIMEOUT, client=None):
        self.url, self.destination, self.name = url, destination, name
        self._headers = {"Authorization": f"Bearer {token}"} if token else {}
        if client is None:
            import httpx
            client = httpx.Client(timeout=timeout, follow_redirects=False)
        self.http = client

    def scan(self, text: str, uri: str, labels: dict | None) -> Verdict:
        from .outbound import JSON_CAP, call  # GB-16
        r = call(self.http, "POST", self.url, cap=JSON_CAP, json={"text": text}, headers=self._headers)
        if r.status_code != 200:
            return Verdict(False, error=f"HTTP {r.status_code} from the scanner", unavailable=True)
        reply = _json_object(r)
        flagged, score, categories = reply.get("flagged"), reply.get("score"), reply.get("categories") or []
        if not isinstance(flagged, bool):
            return Verdict(False, error="the scanner's reply has no boolean 'flagged'", unavailable=True)
        if score is not None and (isinstance(score, bool) or not isinstance(score, (int, float))):
            return Verdict(False, error="the scanner's 'score' is not a number", unavailable=True)
        if not isinstance(categories, list) or not all(isinstance(c, str) for c in categories):
            return Verdict(False, error="the scanner's 'categories' is not a list of strings", unavailable=True)
        reason = reply.get("reason") if isinstance(reply.get("reason"), str) else None
        if flagged and not reason:
            reason = f"flagged by {self.name}" + (f" ({', '.join(categories)})" if categories else "")
        try:
            raises, candidates = _raise_fields(reply)
        except ValueError as e:
            return Verdict(False, error=f"the scanner's {e}", unavailable=True)
        if raises and not reason:
            reason = f"raised by {self.name}: " + ", ".join(sorted(raises))
        return Verdict(flagged, reason, score, tuple(categories), raises=raises, candidates=candidates)


def _raise_fields(reply: dict) -> tuple[dict, tuple[Candidate, ...]]:
    """An HTTP scanner's optional `labels` and `candidates`, checked: only `pii: true` and `subjects` may be raised, each
    subject a string. A subject's form is checked where every scanner's raise passes (`run`, BY-5): one out of form is
    dropped there, not the reply."""
    from .labels import fold_subject
    labels, cands = reply.get("labels") or {}, reply.get("candidates") or []
    if not isinstance(labels, dict) or set(labels) - {"pii", "subjects"} or labels.get("pii", True) is not True:
        raise ValueError("'labels' may raise only {\"pii\": true} and \"subjects\"")
    subjects = labels.get("subjects") or []
    if not isinstance(subjects, list) or not all(isinstance(x, str) and x for x in subjects):
        raise ValueError("'labels': subjects must be a list of non-empty identifiers, e.g. ['person:alice@example.com']")
    subjects = sorted({fold_subject(x) for x in subjects})
    if not isinstance(cands, list) or not all(
            isinstance(c, dict) and isinstance(c.get("subject"), str) and c["subject"]
            and isinstance(c.get("entity_type", ""), str)
            and (c.get("score") is None or (isinstance(c["score"], (int, float)) and not isinstance(c["score"], bool)))
            for c in cands):
        raise ValueError("'candidates' is not a list of {subject, entity_type, score}")
    raises = {**({"pii": True} if labels.get("pii") else {}), **({"subjects": subjects} if subjects else {})}
    return raises, tuple(Candidate(fold_subject(c["subject"]), c.get("entity_type") or "unknown", c.get("score"))
                         for c in cands)


def _json_object(r) -> dict:
    try:
        reply = r.json()
    except (ValueError, json.JSONDecodeError):
        raise ValueError("the reply isn't JSON") from None
    if not isinstance(reply, dict):
        raise ValueError("the reply isn't a JSON object")
    return reply


# ------------------------------------------------------------------ from the environment

KINDS = ("heuristics", "model", "prompt-guard", "lakera", "http", "pii")


def from_env() -> list:
    """The scanners RECEIPTDB_SCAN names, in its order, built from their settings: a missing key or an
    uninstalled extra stops the start here rather than quarantining every source later."""
    from . import config
    kinds = [k for k in config.get("RECEIPTDB_SCAN") if k != "off"]
    out: list = []
    for kind in kinds:
        if kind == "heuristics":
            out.append(Heuristics())
        elif kind == "model":
            from .llm import ModelInjectionScanner, chat_from_spec
            out.append(ModelInjectionScanner(chat_from_spec()))
        elif kind == "prompt-guard":
            threshold = config.get("RECEIPTDB_PROMPT_GUARD_THRESHOLD")
            if not 0 < threshold <= 1:
                raise config.ConfigError("RECEIPTDB_PROMPT_GUARD_THRESHOLD", str(threshold), "a probability in (0, 1]")
            out.append(PromptGuard(config.get("RECEIPTDB_PROMPT_GUARD_MODEL"), threshold))
        elif kind == "lakera":
            key = config.get("RECEIPTDB_LAKERA_API_KEY")
            if not key:
                raise config.ConfigError("RECEIPTDB_SCAN", "lakera", "", "RECEIPTDB_SCAN=lakera needs RECEIPTDB_LAKERA_API_KEY")
            out.append(LakeraGuard(key, config.get("RECEIPTDB_LAKERA_URL"), config.get("RECEIPTDB_LAKERA_PROJECT_ID"),
                                   timeout=config.get("RECEIPTDB_SCAN_TIMEOUT")))
        elif kind == "http":
            url = config.get("RECEIPTDB_SCAN_HTTP_URL")
            if not url:
                raise config.ConfigError("RECEIPTDB_SCAN", "http", "", "RECEIPTDB_SCAN=http needs RECEIPTDB_SCAN_HTTP_URL")
            out.append(HttpScanner(url, config.get("RECEIPTDB_SCAN_HTTP_TOKEN"),
                                   config.get("RECEIPTDB_SCAN_HTTP_DESTINATION"), timeout=config.get("RECEIPTDB_SCAN_TIMEOUT")))
        elif kind == "pii":
            from .pii import from_env as pii_from_env
            out.append(pii_from_env())
    return out


def attach(ledger) -> None:
    """Give `ledger` RECEIPTDB_SCAN's scanners, RECEIPTDB_SCAN_ON_ERROR and RECEIPTDB_PII_ON_ERROR, as the server gives
    each request's: the command line's writes (`receipt ingest`, `receipt import`, `receipt-ee sync`) are screened as
    the API's are."""
    from . import config
    ledger.scanners, ledger.scan_on_error = from_env(), config.get("RECEIPTDB_SCAN_ON_ERROR")
    ledger.pii_on_error = config.get("RECEIPTDB_PII_ON_ERROR")
