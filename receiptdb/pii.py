"""Personal-data detection (roadmap M4-16, ADR-0032): a scanner that raises.

    ledger.scanners = [PiiDetector()]                                   # Presidio in this process: receiptdb[pii]
    ledger.scanners = [PiiDetector(url="http://presidio-analyzer:3000")]   # or its HTTP service
    ledger.scanners = [PiiDetector(engine="patterns")]                     # or the built-in patterns (pii_patterns)

`RECEIPTDB_SCAN=pii` builds it from the settings (`from_env`). It analyses each new source's text for the configured
entity types with the engine `RECEIPTDB_PII_ENGINE` names: Microsoft Presidio's recognisers (patterns with checksums
and context words for identifiers, a spaCy model for names), or ReceiptDB's own patterns and checksums for identifiers
only, in the process with no dependency (`receiptdb.pii_patterns`, M6-30). Where it finds at least one at or above its
entity's threshold and not on the allow list, *raises* `pii: true` on the source; an email address it finds is a
data-subject *candidate* (`person:<address>`, lowercased), promoted to a subject at once only under
`RECEIPTDB_PII_PROMOTE=EMAIL_ADDRESS` and the cap. It never flags, never clears a label, and never keeps the text it
matched: the verdict holds entity types, counts and scores, not the matches or their offsets. A failure is an `error`
verdict that never stops the other scanners; whether it holds the source is `RECEIPTDB_PII_ON_ERROR` (ADR-0032's
amendment for M4-30, A). The service is asked at most `PII_WINDOWS_PER_REQUEST` windows a request (C), and an analyzer
that doesn't answer at start doesn't stop it: the detector starts with its breaker open and checks the service again
when the breaker next lets a source through (B). A miss is not a guarantee broken: the writer's declaration stays the
mechanism erasure rests on, and `docs/limitations.md` says what the detector doesn't find.
"""

import logging
import os
import re
import threading
from collections import Counter
from collections.abc import Callable, Sequence
from dataclasses import dataclass

from .scanners import HTTP_TIMEOUT, Candidate, ScannerUnavailable, Verdict, open_breaker

try:
    from . import metrics as _metrics
except ImportError:  # prometheus_client is the server's extra
    _metrics = None

DEFAULT_ENTITIES = ("EMAIL_ADDRESS", "PHONE_NUMBER", "CREDIT_CARD", "IBAN_CODE", "PERSON")   # Presidio's
ENGINES = ("presidio", "patterns")   # RECEIPTDB_PII_ENGINE; the patterns engine's default is its four identifier types
# Presidio's calibration, on the fixture corpus (tests/fixtures/pii_corpus.json, 2026-10-09): a phone number with no
# context word ("phone", "call") scores 0.4 and one with it 0.75, so 0.4 counts a bare number; a name scores a flat 0.85
# whatever it names, so no threshold tells a person from a product called like one (the allow list does). The patterns
# engine's scores are chosen so these defaults behave the same (`pii_patterns`; a bare national phone number is 0.3).
DEFAULT_THRESHOLD = 0.5
DEFAULT_THRESHOLDS = {"PHONE_NUMBER": 0.4}
PROMOTABLE = ("EMAIL_ADDRESS",)   # the entity types a candidate is made from in 0.7: an identifier erasure acts on
WINDOW_CHARS = 20_000             # analysed in overlapping windows of this many characters, every one of them
WINDOW_OVERLAP = 500
# The service is sent at most this many windows a request (80,000 characters: under a second at the measured 100 ms per
# 2,000 words), the requests one after another, so a timeout says the analyzer is unhealthy, not that a document is long
# (BZ-22; ADR-0032's amendment for M4-30, C).
PII_WINDOWS_PER_REQUEST = 4

log = logging.getLogger("receiptdb.pii")


@dataclass(frozen=True)
class Finding:
    """One result of the analyzer: an entity type, where in the text, and its score. Lives only while a source is
    analysed: the offsets and the text they point at are never stored."""

    entity_type: str
    start: int
    end: int
    score: float


class ListError(ValueError):
    pass


class UnknownEntities(ValueError):
    """RECEIPTDB_PII_ENTITIES names an entity type the analyzer has no recogniser for: a configuration error."""


def read_allow(path: str) -> tuple[frozenset[str], frozenset[str]]:
    """An allow list: one entry a line, a term (matched exactly, case-folded) or `@domain` (every address at it). Blank
    lines and `#` comments are skipped. Returns (terms, domains)."""
    terms, domains = set(), set()
    for line in _lines(path):
        if line.startswith("@"):
            if len(line) < 2:
                raise ListError(f"{path}: '@' needs a domain")
            domains.add(line[1:].casefold())
        else:
            terms.add(line.casefold())
    return frozenset(terms), frozenset(domains)


def read_deny(path: str) -> dict[str, tuple[tuple[str, ...], tuple[str, ...]]]:
    """A deny list: `ENTITY_TYPE: term` or `ENTITY_TYPE: /regex/` a line, always counted (a score of 1.0). Returns
    {entity type: (terms, patterns)}."""
    out: dict[str, tuple[list, list]] = {}
    for n, line in enumerate(_lines(path), 1):
        entity, sep, value = line.partition(":")
        entity, value = entity.strip(), value.strip()
        if not sep or not re.fullmatch(r"[A-Z][A-Z0-9_]*", entity) or not value:
            raise ListError(f"{path}, line {n}: expected 'ENTITY_TYPE: term' or 'ENTITY_TYPE: /regex/'")
        terms, patterns = out.setdefault(entity, ([], []))
        if len(value) > 2 and value.startswith("/") and value.endswith("/"):
            try:
                re.compile(value[1:-1])
            except re.error as e:
                raise ListError(f"{path}, line {n}: {e}") from None
            patterns.append(value[1:-1])
        else:
            terms.append(value)
    return {e: (tuple(t), tuple(p)) for e, (t, p) in out.items()}


def _lines(path: str) -> list[str]:
    try:
        with open(path, encoding="utf-8") as f:
            return [s for s in (raw.strip() for raw in f) if s and not s.startswith("#")]
    except OSError as e:
        raise ListError(f"{path}: {e.strerror or e}") from None


def parse_thresholds(items: Sequence[str]) -> dict[str, float]:
    """`PERSON=0.85,PHONE_NUMBER=0.4` (as RECEIPTDB_PII_THRESHOLDS lists it) -> {entity type: threshold}."""
    out = {}
    for item in items:
        entity, sep, value = item.partition("=")
        try:
            number = float(value)
        except ValueError:
            number = -1.0
        if not sep or not entity.strip() or not 0 < number <= 1:
            raise ValueError(f"{item!r}: expected ENTITY_TYPE=a probability in (0, 1]")
        out[entity.strip().upper()] = number
    return out


def windows(text: str, size: int = WINDOW_CHARS, overlap: int = WINDOW_OVERLAP) -> list[tuple[int, str]]:
    """`text` in overlapping windows, each with its start: every window, however many (the cost is linear)."""
    step = max(size - overlap, 1)
    return [(s, text[s:s + size]) for s in range(0, max(len(text) - size, 0) + step, step)] or [(0, "")]


class PiiDetector:
    """Presidio or the built-in patterns as a detector. `engine="presidio"` (the default): `url` set, its HTTP service
    (`POST /analyze`, port 3000 in the image); unset, the analyzer in this process (`pip install 'receiptdb[pii]'` and
    a spaCy model, `en_core_web_lg` by default). `engine="patterns"`: `receiptdb.pii_patterns` in the process, no
    dependency; `url`, `model`, `language` and `destination` don't apply. `analyze` replaces the analysis, `texts ->
    [findings per text]` (tests). The destination for egress labels is `local` in process and `destination`
    (`presidio`) for the service. Each verdict's `detail.engine` names the engine.

    `entities` are the types asked for (None: the engine's default, `DEFAULT_ENTITIES` or the patterns' four);
    `threshold` the score a finding needs, `thresholds` per entity type above that; `allow` (terms, domains) drops findings, `deny` ({entity: (terms, patterns)}) adds recognisers that always
    count. `promote` names the entity types whose candidates are subjects at once (`EMAIL_ADDRESS` only), at most
    `promote_max` a source (above it none is). `exempt` are URI prefixes it skips. `allow_file` and `deny_file`, the
    files the two lists were read from, are read again when they change (a ConfigMap or a secret updated in place,
    BZ-10): no restart; a file that no longer reads keeps the lists in force, logged at ERROR."""

    name = "pii"
    detector = True

    def __init__(self, url: str | None = None, *, engine: str = "presidio", language: str = "en",
                 entities: Sequence[str] | None = None,
                 threshold: float = DEFAULT_THRESHOLD, thresholds: dict[str, float] | None = None,
                 allow: tuple[frozenset, frozenset] = (frozenset(), frozenset()), deny: dict | None = None,
                 promote: Sequence[str] = (), promote_max: int = 20, exempt: Sequence[str] = (),
                 destination: str = "presidio", timeout: float = HTTP_TIMEOUT, client=None,
                 analyze: Callable[[list[str]], list[list[Finding]]] | None = None, model: str = "en_core_web_lg",
                 allow_file: str | None = None, deny_file: str | None = None):
        for t in (threshold, *(DEFAULT_THRESHOLDS if thresholds is None else thresholds).values()):
            if not 0 < t <= 1:
                raise ValueError("a threshold is a probability in (0, 1]")
        if set(promote) - set(PROMOTABLE):
            raise ValueError(f"only {', '.join(PROMOTABLE)} can be promoted by rule")
        if engine not in ENGINES:
            raise ValueError(f"the engine is one of {', '.join(ENGINES)}")
        self.engine = engine
        if engine == "patterns":
            from . import pii_patterns
            url = None   # in the process, whatever RECEIPTDB_PII_URL says
            if entities is None:
                entities = pii_patterns.DEFAULT_ENTITIES
        elif entities is None:
            entities = DEFAULT_ENTITIES
        self.url, self.language = url.rstrip("/") if url else None, language
        self.deny = dict(deny or {})
        self._asked = tuple(entities)
        self.entities = tuple(dict.fromkeys([*entities, *self.deny]))
        self._files = {k: p for k, p in (("allow", allow_file), ("deny", deny_file)) if p}
        self._stamps = {k: _stamp(p) for k, p in self._files.items()}
        self._reread_lock = threading.Lock()
        self._register_deny: Callable[[], None] | None = None  # the analyzer in this process re-registers its own
        self.threshold = threshold
        self.thresholds = dict(DEFAULT_THRESHOLDS if thresholds is None else thresholds)
        self.allow_terms, self.allow_domains = allow
        self.promote, self.promote_max = tuple(promote), promote_max
        self.exempt_prefixes = tuple(exempt)
        self.destination = "local" if url is None and analyze is None else destination
        # The service's entity names, checked once it answers (B): until then each scan asks /supportedentities first;
        # an entity it has no recogniser for is a configuration error, every verdict an error naming the setting.
        self._checked = url is None or analyze is not None
        self._config_error: str | None = None
        if analyze is not None:
            self._analyze = analyze
        elif engine == "patterns":
            self._analyze = self._patterns()
        elif url is not None:
            if client is None:
                import httpx
                client = httpx.Client(timeout=timeout, follow_redirects=False)
            self.http = client
            self._analyze = self._remote
        else:
            self._analyze = self._load(model)

    # -- the analyzers

    def _patterns(self) -> Callable[[list[str]], list[list[Finding]]]:
        """The built-in engine: its recognisers and the deny list's, rebuilt when the deny file changes. An entity type
        asked for that it has no recogniser for (`PERSON`) stops the start, as an unknown one does in process."""
        from . import pii_patterns
        if unknown := set(self._asked) - set(pii_patterns.SUPPORTED_ENTITIES) - set(self.deny):
            raise ValueError(pii_patterns.no_recogniser(unknown))
        current: list = [None]

        def register_deny() -> None:   # compiled anew, then swapped in whole: a scan in flight keeps the old one
            current[0] = pii_patterns.analyzer(self.entities, self.deny)
        register_deny()
        self._register_deny = register_deny
        return lambda texts: current[0](texts)

    def _load(self, model: str) -> Callable[[list[str]], list[list[Finding]]]:
        try:
            from presidio_analyzer import AnalyzerEngine, Pattern, PatternRecognizer
            from presidio_analyzer.nlp_engine import NlpEngineProvider
        except ImportError as e:
            raise ScannerUnavailable("RECEIPTDB_SCAN=pii without RECEIPTDB_PII_URL needs Presidio in this process: "
                               "pip install 'receiptdb[pii]', and a spaCy model (python -m spacy download "
                               f"{model})") from e
        try:
            nlp = NlpEngineProvider(nlp_configuration={"nlp_engine_name": "spacy", "models": [
                {"lang_code": self.language, "model_name": model}]}).create_engine()
        except OSError as e:  # spaCy's "can't find model"
            raise ScannerUnavailable(f"the spaCy model {model} isn't installed: python -m spacy download {model}") from e
        engine = AnalyzerEngine(nlp_engine=nlp, supported_languages=[self.language])
        if "UK_NINO" in self.entities and "UK_NINO" not in engine.get_supported_entities(self.language):
            # Disabled in Presidio's default registry (conf/default_recognizers.yaml): enabled here when asked for, so
            # the entity list names the same types under either engine. Unasked, the registry is Presidio's.
            from presidio_analyzer.predefined_recognizers import UkNinoRecognizer
            engine.registry.add_recognizer(UkNinoRecognizer(supported_language=self.language))
        lock = threading.Lock()  # one analysis at a time: the threads would only contend for the CPU
        registered: list[str] = []

        def register_deny() -> None:  # the deny list's recognisers, again when the file changes (BZ-10)
            with lock:
                for name in registered:
                    engine.registry.remove_recognizer(name)
                registered.clear()
                for entity, (terms, patterns) in self.deny.items():
                    engine.registry.add_recognizer(PatternRecognizer(
                        supported_entity=entity, supported_language=self.language, name=f"deny-{entity}",
                        patterns=[Pattern(f"deny-{entity}-{i}", p, 1.0) for i, p in enumerate(patterns)] or None,
                        deny_list=list(terms) or None))
                    registered.append(f"deny-{entity}")
        register_deny()
        self._register_deny = register_deny
        unknown = set(self.entities) - set(engine.get_supported_entities(self.language))
        if unknown:
            raise ValueError(f"RECEIPTDB_PII_ENTITIES: Presidio has no recogniser for {', '.join(sorted(unknown))}")

        def analyze(texts: list[str]) -> list[list[Finding]]:
            with lock:
                return [[Finding(r.entity_type, r.start, r.end, float(r.score))
                         for r in engine.analyze(t, language=self.language, entities=list(self.entities),
                                                 score_threshold=self.lowest())] for t in texts]
        return analyze

    def _remote(self, texts: list[str]) -> list[list[Finding]]:
        """The service's results for `texts`, asked at most PII_WINDOWS_PER_REQUEST at a time, one request after
        another (C): a document of ten windows is three requests, each under RECEIPTDB_SCAN_TIMEOUT."""
        out: list[list[Finding]] = []
        for i in range(0, len(texts), PII_WINDOWS_PER_REQUEST):
            out += self._request(texts[i:i + PII_WINDOWS_PER_REQUEST])
        return out

    def _request(self, texts: list[str]) -> list[list[Finding]]:
        body: dict = {"text": texts, "language": self.language, "entities": list(self.entities),
                      "score_threshold": self.lowest()}
        if self.deny:
            body["ad_hoc_recognizers"] = [
                {"name": f"deny-{e}", "supported_language": self.language, "supported_entity": e,
                 **({"patterns": [{"name": f"deny-{e}-{i}", "regex": p, "score": 1.0} for i, p in enumerate(ps)]}
                    if ps else {}), **({"deny_list": list(ts)} if ts else {})}
                for e, (ts, ps) in self.deny.items()]
        from .outbound import JSON_CAP, call  # GB-16
        r = call(self.http, "POST", f"{self.url}/analyze", cap=JSON_CAP, json=body)
        if r.status_code != 200:
            raise _Unavailable(f"HTTP {r.status_code} from the analyzer")
        try:
            reply = r.json()
        except ValueError:
            raise _Unavailable("the analyzer's reply isn't JSON") from None
        if not isinstance(reply, list) or len(reply) != len(texts) or not all(isinstance(x, list) for x in reply):
            raise _Unavailable("the analyzer's reply isn't one list of results per text")
        try:
            return [[Finding(str(f["entity_type"]), int(f["start"]), int(f["end"]), float(f["score"])) for f in found]
                    for found in reply]
        except (KeyError, TypeError, ValueError):
            raise _Unavailable("a result in the analyzer's reply lacks entity_type, start, end or score") from None

    def health(self) -> None:
        """The service answers (RuntimeError, or the client's error, if not), and knows every entity type asked for
        (UnknownEntities if not, naming the setting)."""
        if self.url is None:
            return
        from .outbound import call  # GB-16
        r = call(self.http, "GET", f"{self.url}/supportedentities", params={"language": self.language})
        if r.status_code != 200:
            raise RuntimeError(f"HTTP {r.status_code} from {self.url}/supportedentities")
        try:
            names = r.json()
        except ValueError:
            raise RuntimeError(f"{self.url}/supportedentities didn't answer JSON") from None
        if not isinstance(names, list) or not all(isinstance(n, str) for n in names):
            raise RuntimeError(f"{self.url}/supportedentities didn't answer a list of names")
        unknown = set(self.entities) - set(self.deny) - set(names)
        if unknown:
            raise UnknownEntities(f"RECEIPTDB_PII_ENTITIES: the analyzer has no recogniser for {', '.join(sorted(unknown))}")

    def check(self) -> str | None:
        """The service's probe (B): None once it has answered with every entity type known, else why not. An entity
        it has no recogniser for is a configuration error, logged once at ERROR and kept: every verdict is then an error
        naming the setting until it is fixed (a restart reads it), and the breaker, which re-asks an outage, isn't
        what asks again."""
        if self._checked:
            return None
        if self._config_error is not None:
            return self._config_error
        try:
            self.health()
        except UnknownEntities as e:
            self._config_error = str(e)
            log.error("%s: every source's pii verdict is an error until the setting names only entity types it "
                      "recognises (GET %s/supportedentities lists them)", e, self.url)
            return self._config_error
        except Exception as e:  # noqa: BLE001 - whatever stops it answering is an outage
            raise _Unavailable(f"RECEIPTDB_PII_URL: {self.url} doesn't answer ({type(e).__name__}: {e})") from None
        self._checked = True
        return None

    # -- the scanner

    def lowest(self) -> float:
        return min([self.threshold, *(self.thresholds.get(e, self.threshold) for e in self.entities)])

    def exempt(self, uri: str) -> bool:
        return any(uri.startswith(p) for p in self.exempt_prefixes)

    def _allowed(self, matched: str, entity: str) -> bool:
        m = matched.strip().casefold()
        if m in self.allow_terms:
            return True
        return entity == "EMAIL_ADDRESS" and "@" in m and m.rpartition("@")[2] in self.allow_domains

    def reread(self) -> None:
        """Read the allow and deny lists again when their files changed since they were read (BZ-10): by the file's
        identity, size and modification time, so a ConfigMap's or a secret's update in place (a new file behind the
        mounted symlink) is seen at the next source. A file that no longer reads, or no longer parses, leaves the lists
        as they were, logged at ERROR once per change."""
        for kind, path in self._files.items():
            if (stamp := _stamp(path)) == self._stamps.get(kind):
                continue
            with self._reread_lock:
                if stamp == self._stamps.get(kind):
                    continue
                self._stamps[kind] = stamp
                name = "RECEIPTDB_PII_ALLOW_FILE" if kind == "allow" else "RECEIPTDB_PII_DENY_FILE"
                try:
                    value = read_allow(path) if kind == "allow" else read_deny(path)
                except ListError as e:
                    log.error("%s: %s; the list read before stays in force until the file reads", name, e)
                    continue
                if kind == "allow":
                    self.allow_terms, self.allow_domains = value
                else:
                    self.deny = dict(value)
                    self.entities = tuple(dict.fromkeys([*self._asked, *self.deny]))
                    if self._register_deny is not None:
                        self._register_deny()
                log.info("%s read again (%s changed): it applies from this source on; `receipt pii scan --rescan` "
                         "applies it to what the detector raised before", name, path)

    def scan(self, text: str, uri: str, labels: dict | None) -> Verdict:
        self.reread()
        parts = windows(text)
        try:
            if (wrong := self.check()) is not None:  # a configuration error, not an outage: no breaker count
                return Verdict(False, error=wrong, detail={"engine": self.engine})
            results = self._analyze([w for _, w in parts])
        except _Unavailable as e:
            return Verdict(False, error=str(e), unavailable=True, detail={"engine": self.engine})
        if len(results) != len(parts):
            return Verdict(False, error="the analyzer returned a result list per text other than one", unavailable=True,
                           detail={"engine": self.engine})
        # One finding per place in the text: each window owns the findings that start in its middle, half the overlap
        # in from each inner edge, so the owned ranges tile the text. A finding shorter than half the overlap (250
        # characters: any identifier or name) that starts there is whole in that window, and the part of one cut by a
        # window's start (`e@example.com` of `alice@example.com`) starts before the middle: counted once, whole (BT-1).
        found: dict[tuple, Finding] = {}
        half = WINDOW_OVERLAP // 2
        for i, ((start, window), results_) in enumerate(zip(parts, results)):
            lo = half if i else 0
            hi = len(window) - half if i < len(parts) - 1 else len(window) + 1
            for f in results_:
                key = (f.entity_type, start + f.start, start + f.end)
                if not lo <= f.start < hi:
                    continue
                if f.score >= self.thresholds.get(f.entity_type, self.threshold) and key not in found:
                    matched = text[key[1]:key[2]]
                    if not self._allowed(matched, f.entity_type):
                        found[key] = Finding(f.entity_type, key[1], key[2], f.score)
        counts = Counter(f.entity_type for f in found.values())
        if _metrics is not None and counts:
            _metrics.observe_pii_findings(counts)
        top: dict[str, float] = {}
        for f in found.values():
            top[f.entity_type] = max(top.get(f.entity_type, 0.0), round(f.score, 3))
        cands: dict[str, float] = {}
        for f in found.values():
            if f.entity_type in PROMOTABLE:
                subject = "person:" + text[f.start:f.end].strip().lower()
                cands[subject] = max(cands.get(subject, 0.0), f.score)
        capped = len(cands) > self.promote_max
        promoted = bool(self.promote) and not capped
        candidates = tuple(Candidate(s, "EMAIL_ADDRESS", round(sc, 3), promoted and "EMAIL_ADDRESS" in self.promote)
                           for s, sc in sorted(cands.items()))
        detail = {"engine": self.engine, "counts": dict(sorted(counts.items())), "top": dict(sorted(top.items())),
                  "windows": len(parts), "candidates": len(candidates), "promoted": sum(c.promoted for c in candidates)}
        if self.promote and capped:
            detail["promote_cap"] = self.promote_max
        if not found:
            return Verdict(False, detail=detail)
        raises: dict = {"pii": True}
        if subjects := [c.subject for c in candidates if c.promoted]:
            raises["subjects"] = subjects
        reason = "personal data: " + ", ".join(f"{n} {e}" for e, n in sorted(counts.items()))
        return Verdict(False, reason, max(top.values()), tuple(sorted(counts)), detail=detail, raises=raises,
                       candidates=candidates)


class _Unavailable(Exception):
    pass


def _stamp(path: str) -> tuple | None:
    """What says a list's file changed: its identity, size and modification time (None when it can't be read)."""
    try:
        st = os.stat(path)
    except OSError:
        return None
    return st.st_ino, st.st_size, st.st_mtime_ns


def from_env() -> PiiDetector:
    """The detector RECEIPTDB_SCAN=pii names, from its settings: a missing extra or model, an unknown entity type in
    process, a bad threshold or an unreadable list stops the start here, naming the setting. The service doesn't (B): an
    analyzer that doesn't answer is a warning and the detector's breaker open at once, so the first writes get its
    `error` without a timeout each and RECEIPTDB_PII_ON_ERROR decides them; `receipt config check` still refuses it."""
    from . import config
    engine = config.get("RECEIPTDB_PII_ENGINE")
    url = config.get("RECEIPTDB_PII_URL") or None
    try:
        thresholds = parse_thresholds(config.get("RECEIPTDB_PII_THRESHOLDS"))
    except ValueError as e:
        raise config.ConfigError("RECEIPTDB_PII_THRESHOLDS", config.raw("RECEIPTDB_PII_THRESHOLDS"), "",
                                 f"RECEIPTDB_PII_THRESHOLDS: {e}") from None
    threshold = config.get("RECEIPTDB_PII_THRESHOLD")
    if not 0 < threshold <= 1:
        raise config.ConfigError("RECEIPTDB_PII_THRESHOLD", str(threshold), "a probability in (0, 1]")
    lists: dict = {}
    for name, read in (("RECEIPTDB_PII_ALLOW_FILE", read_allow), ("RECEIPTDB_PII_DENY_FILE", read_deny)):
        if path := config.get(name):
            try:
                lists[name] = read(path)
            except ListError as e:
                raise config.ConfigError(name, path, "", f"{name}: {e}") from None
    try:
        detector = PiiDetector(
            url, engine=engine, language=config.get("RECEIPTDB_PII_LANGUAGE"),
            # unset, the engine's own default (the patterns engine has no PERSON)
            entities=[e.upper() for e in config.get("RECEIPTDB_PII_ENTITIES")]
            if config.is_set("RECEIPTDB_PII_ENTITIES") else None, threshold=threshold,
            thresholds=thresholds, allow=lists.get("RECEIPTDB_PII_ALLOW_FILE", (frozenset(), frozenset())),
            deny=lists.get("RECEIPTDB_PII_DENY_FILE"), promote=[p.upper() for p in config.get("RECEIPTDB_PII_PROMOTE")],
            promote_max=config.get("RECEIPTDB_PII_PROMOTE_MAX"), exempt=config.get("RECEIPTDB_PII_EXEMPT"),
            destination=config.get("RECEIPTDB_PII_DESTINATION"), timeout=config.get("RECEIPTDB_SCAN_TIMEOUT"),
            model=config.get("RECEIPTDB_PII_MODEL"), allow_file=config.get("RECEIPTDB_PII_ALLOW_FILE") or None,
            deny_file=config.get("RECEIPTDB_PII_DENY_FILE") or None)
    except ValueError as e:
        raise config.ConfigError("RECEIPTDB_PII_ENTITIES", ",".join(config.get("RECEIPTDB_PII_ENTITIES")), "", str(e)) from None
    if detector.url is not None:
        try:
            detector.check()  # a probe, not a condition (B)
        except _Unavailable as e:
            log.warning("%s; starting without it: each source's pii verdict is an error until it answers (asked again "
                        "within a minute), held or let in by RECEIPTDB_PII_ON_ERROR", e)
            open_breaker(detector, str(e))
    return detector
