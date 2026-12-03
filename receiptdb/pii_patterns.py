"""The built-in pattern engine for personal-data detection (`RECEIPTDB_PII_ENGINE=patterns`, ADR-0032's amendment
for M6-30): identifiers by pattern and checksum, in the process, with no dependency and no model.

    PiiDetector(engine="patterns")                  # what RECEIPTDB_SCAN=pii RECEIPTDB_PII_ENGINE=patterns builds
    analyze = analyzer(["EMAIL_ADDRESS", "IBAN_CODE"])   # texts -> [findings per text], the detector's hook

It finds email addresses, phone numbers, card numbers and IBANs (the default), and the US and UK national identifiers
under Presidio's entity names when the entity list names them (`US_SSN`, `US_ITIN`, `UK_NHS`, `UK_NINO`), plus the
deny list's terms and patterns. Not names or postal addresses: those need a model (Presidio). The scores are chosen
so the detector's default thresholds behave as they do with Presidio; the one departure is the phone number's, below.

Every pattern is possessive or bounded, with unambiguous separators, and the rest is code (Luhn, mod 97, the IBAN
registry's lengths, the label rules, the caps), so no input makes a pattern backtrack: the cost is linear in the text.
The compiled patterns are immutable and need no lock. No built-in finding is longer than 250 characters, so the
detector's windows own every one whole (BT-1).
"""

import re
from collections.abc import Callable, Iterable, Mapping, Sequence

from .pii import Finding

DEFAULT_ENTITIES = ("EMAIL_ADDRESS", "PHONE_NUMBER", "CREDIT_CARD", "IBAN_CODE")
NATIONAL_ENTITIES = ("US_SSN", "US_ITIN", "UK_NHS", "UK_NINO")   # opt-in: not in either engine's default list
SUPPORTED_ENTITIES = DEFAULT_ENTITIES + NATIONAL_ENTITIES
MAX_FINDING = 250   # an address at most this long: the windows own every finding whole (BT-1)

# -- the patterns

# Email: not after a letter, digit, `.`, `+`, `-` or `/` (a URL's userinfo, https://user@host/, isn't one); a local
# part of dot-separated atoms (RFC 5322's characters without `/`), `@`, dot-separated labels. Possessive runs, so a
# failed match never backtracks into them; the label rules are code (`_email`), so the full stop ending a sentence
# isn't swallowed.
EMAIL = re.compile(
    r"(?<![\w.+/-])"
    r"[A-Za-z0-9!#$%&'*+=?^_`{|}~-]{1,64}+(?:\.[A-Za-z0-9!#$%&'*+=?^_`{|}~-]{1,64}+){0,8}+"
    r"@"
    r"[A-Za-z0-9-]{1,63}+(?:\.[A-Za-z0-9-]{1,63}+){1,8}+"
    r"(?![\w-])")
_NEXT_WORD = re.compile(r"(?:\s+[a-z]|')")   # what follows a word that starts a sentence: a lower-case word, or I'll

# Card: not after a letter, digit or hyphen; a first digit 2 to 6, then digits in groups split by one space or hyphen
# or none; 13 to 19 digits and Luhn in code.
CARD = re.compile(r"(?<![\w-])[2-6]\d{3}+(?:[ -]?+\d{1,7}+){1,4}+(?![\d])")

# IBAN: two capitals, two check digits, then up to ten groups of one to four capitals or digits split by single
# spaces; in code, the groups up to the registry's length for its country (what follows dropped), then mod 97.
IBAN = re.compile(r"(?<![A-Za-z0-9])[A-Z]{2}\d{2}(?: ?[A-Z0-9]{1,4}+){3,10}+")
IBAN_GROUP = re.compile(r" ?[A-Z0-9]{1,4}")
# A lower-case or mixed IBAN's head just before a run of digits: the run is its groups, not a phone number.
IBAN_HEAD = re.compile(r"(?<![A-Za-z0-9])[A-Za-z]{2}\d{2}(?: [A-Za-z0-9]{4})* \Z")

# Phone: `+` and a country code with 2 to 6 more groups split by a space, `.` or `-` (and brackets); or a trunk 0 and
# 1 to 4 more groups split by a space or `-` only (a dot there is a date or a version); or (NNN) NNN-NNNN.
PHONE = re.compile(
    r"(?<![\w+])(?:"
    r"\+\d{1,3}+(?:[ .-]?+\(?\d{1,5}+\)?){2,6}+"
    r"|0\d{1,5}+(?:[ -]?+\d{2,8}+){1,4}+"
    r"|\(\d{3}\)[ ]?\d{3}[ .-]\d{4}"
    r")(?![\w])")
DATE = re.compile(r"\d{1,2}[./-]\d{1,2}[./-]\d{2,4}")

# The national identifiers (Presidio's entity names). One delimiter, the same twice, or none.
SSN = re.compile(r"(?<![\w-])\d{3}([ -]?+)\d{2}\1\d{4}(?![\w-])")
NHS = re.compile(r"(?<![\w-])\d{3}([ -]?+)\d{3}\1\d{4}(?![\w-])")
# NINO: HMRC's rules in the pattern: neither letter D, F, I, Q, U or V, the second not O, the prefix not BG, GB, NK,
# KN, NT, TN or ZZ; six digits, optionally in pairs with spaces; a suffix A to D, required.
NINO = re.compile(r"(?<![A-Za-z0-9])(?!BG|GB|NK|KN|NT|TN|ZZ)[A-CEGHJ-PR-TW-Z][A-CEGHJ-NPR-TW-Z]"
                  r" ?\d{2} ?\d{2} ?\d{2} ?[A-D](?![A-Za-z0-9])", re.IGNORECASE)

WORD = re.compile(r"[A-Za-z]+")
CONTEXT_WORDS_BEFORE = 5   # a context word counts among the five words before a finding, at most 80 characters back
CONTEXT_CHARS_BEFORE = 80
PHONE_CONTEXT = frozenset({"phone", "number", "telephone", "cell", "cellphone", "mobile", "call",   # Presidio's seven
                           "tel", "fax", "whatsapp", "sms", "dial"})
CONTEXT = {"US_SSN": ("ssn", "ssns", "social", "security", "ssid"),          # Presidio's words and phrases
           "US_ITIN": ("itin", "taxpayer", "tax", "tin", "individual", "payer", "taxid"),
           "UK_NHS": ("nhs", "health"),
           "UK_NINO": ("national insurance", "ni number", "nino")}

# The SSA's published samples, never issued: the two famous ones and the advertising range, all ten.
SAMPLE_SSNS = frozenset({"123456789", "078051120", *(f"98765432{i}" for i in range(10))})

IBAN_LENGTHS = {  # the ISO 13616 registry (SWIFT, release 2024)
    "AD": 24, "AE": 23, "AL": 28, "AT": 20, "AZ": 28, "BA": 20, "BE": 16, "BG": 22, "BH": 22, "BI": 27, "BR": 29,
    "BY": 28, "CH": 21, "CR": 22, "CY": 28, "CZ": 24, "DE": 22, "DJ": 27, "DK": 18, "DO": 28, "EE": 20, "EG": 29,
    "ES": 24, "FI": 18, "FK": 18, "FO": 18, "FR": 27, "GB": 22, "GE": 22, "GI": 23, "GL": 18, "GR": 27, "GT": 28,
    "HR": 21, "HU": 28, "IE": 22, "IL": 23, "IQ": 23, "IS": 26, "IT": 27, "JO": 30, "KW": 30, "KZ": 20, "LB": 28,
    "LC": 32, "LI": 21, "LT": 20, "LU": 20, "LV": 21, "LY": 25, "MC": 27, "MD": 24, "ME": 22, "MK": 19, "MN": 20,
    "MR": 27, "MT": 31, "MU": 30, "NI": 28, "NL": 18, "NO": 15, "OM": 23, "PK": 24, "PL": 28, "PS": 29, "PT": 25,
    "QA": 29, "RO": 24, "RS": 22, "RU": 33, "SA": 24, "SC": 31, "SD": 18, "SE": 24, "SI": 19, "SK": 24, "SM": 27,
    "SO": 23, "ST": 25, "SV": 28, "TL": 23, "TN": 24, "TR": 26, "UA": 29, "VA": 22, "VG": 24, "XK": 20, "YE": 30,
    # France's overseas departments and territories, in France's format
    **{c: 27 for c in ("GF", "GP", "MQ", "RE", "PF", "TF", "YT", "NC", "PM", "WF", "BL", "MF")}}

# Presidio's pattern recogniser's flags, so a deny file means the same under both engines.
DENY_FLAGS = re.IGNORECASE | re.MULTILINE | re.DOTALL


# -- the validators

def luhn(digits: str) -> bool:
    total, alt = 0, False
    for ch in reversed(digits):
        d = int(ch)
        if alt:
            d = d * 2 - 9 if d > 4 else d * 2
        total, alt = total + d, not alt
    return total % 10 == 0


def iban_ok(s: str) -> bool:
    """The registry's length for its country, then mod 97 = 1 (spaces ignored)."""
    s = s.replace(" ", "")
    if IBAN_LENGTHS.get(s[:2]) != len(s):
        return False
    moved = s[4:] + s[:4]
    return int("".join(str(int(c, 36)) for c in moved)) % 97 == 1


def ssn_ok(d: str) -> bool:
    """The SSA's rules: area not 000, 666 or 900 to 999, group not 00, serial not 0000, not all one digit, not a
    published sample."""
    area, group, serial = int(d[:3]), d[3:5], d[5:]
    return (area != 0 and area != 666 and area < 900 and group != "00" and serial != "0000"
            and len(set(d)) > 1 and d not in SAMPLE_SSNS)


def itin_ok(d: str) -> bool:
    """The IRS's: first digit 9, digits 4 and 5 in 50 to 65, 70 to 88, 90 to 92 or 94 to 99, serial not 0000, not all
    one digit."""
    mid = int(d[3:5])
    return (d[0] == "9" and d[5:] != "0000" and len(set(d)) > 1
            and (50 <= mid <= 65 or 70 <= mid <= 88 or 90 <= mid <= 92 or 94 <= mid <= 99))


def nhs_ok(d: str) -> bool:
    """Mod 11, weights 10 to 2 on the first nine digits, the tenth the check digit (a computed 10 invalid, 11 read as
    0), not all one digit."""
    check = 11 - sum(int(c) * w for c, w in zip(d[:9], range(10, 1, -1))) % 11
    check = 0 if check == 11 else check
    return check != 10 and check == int(d[9]) and len(set(d)) > 1


def _email(m: str, before: str, after: str) -> str | None:
    """The address a match is, or None. `before` is the text from the last whitespace up to the match, `after` the
    three characters after it. A match after a `:` in a token holding `//` is a URL's password and host
    (`https://user:pass@host.example/`), not an address (`mailto:Support@…` still is). A capitalised last label
    after a valid domain, followed by a space and a lower-case word, is the next sentence (`rosa@example.com.Please
    reply`): dropped when it has three letters or more, or one or two after a label of three or more
    (`example.com.We will reply`, `example.com.I'll reply`); a two-letter one after a two-letter one is a country
    code and stays (`rosa@example.co.Uk now`). Then the label rules: the last label alphabetic and at least 2
    letters, none starting or ending with a hyphen, the local part at most 64, the whole at most 250 characters."""
    if before.endswith(":") and "//" in before:
        return None
    local, _, domain = m.rpartition("@")
    labels = domain.split(".")
    if (len(labels) >= 3 and (len(labels[-1]) >= 3 or len(labels[-1]) in (1, 2) and len(labels[-2]) >= 3)
            and labels[-1][:1].isupper() and (len(labels[-1]) == 1 or labels[-1][1:].islower())
            and labels[-2].isalpha()
            and _NEXT_WORD.match(after)):
        m = m[: len(m) - len(labels[-1]) - 1]
        labels = labels[:-1]
        domain = ".".join(labels)
    ok = (len(m) <= MAX_FINDING and len(local) <= 64 and len(domain) <= 253 and labels[-1].isalpha()
          and len(labels[-1]) >= 2 and not any(x.startswith("-") or x.endswith("-") for x in labels))
    return m if ok else None


def _context(text: str, start: int, words: Iterable[str]) -> bool:
    """A context word, or phrase, among the five words before `start`, at most 80 characters back."""
    before = [w.lower() for w in WORD.findall(text[max(0, start - CONTEXT_CHARS_BEFORE):start])][-CONTEXT_WORDS_BEFORE:]
    joined = " " + " ".join(before) + " "
    return any((" " + w + " ") in joined for w in words)


def _token_before(text: str, start: int) -> str:
    """The text from the last whitespace before `start` up to it (at most 250 characters: a URL's scheme and user)."""
    head = text[max(0, start - MAX_FINDING):start]
    return head[max(head.rfind(c) for c in " \t\n\r\f\v") + 1:]


def _tier(formatted: bool, ctx: bool) -> float:
    return 0.85 if ctx else (0.6 if formatted else 0.3)


# -- the analysis

def find(text: str, entities: Iterable[str] = DEFAULT_ENTITIES) -> list[Finding]:
    """The built-in recognisers' findings in one text, offsets within it. IBANs, then cards, take their spans first;
    then the national identifiers and the phone numbers are ranked by score, an overlap keeping the higher (on a tie
    the identifier, checked by its rules or checksum), the loser dropped. One byte mask holds every span taken, so the
    resolution is linear in the text."""
    entities = frozenset(entities)
    out: list[Finding] = []
    mask = bytearray(len(text) + 1)

    def free(a: int, b: int) -> bool:
        return not any(mask[a:b])

    def take(a: int, b: int) -> None:
        mask[a:b] = b"\x01" * (b - a)

    if "EMAIL_ADDRESS" in entities:
        for m in EMAIL.finditer(text):
            before = _token_before(text, m.start()) if text[m.start() - 1:m.start()] == ":" else ""
            if (g := _email(m.group(), before, text[m.end():m.end() + 3])) is not None:
                out.append(Finding("EMAIL_ADDRESS", m.start(), m.start() + len(g), 1.0))
    if "IBAN_CODE" in entities:
        # A loop on search, not finditer: finditer resumes after the whole ten-group match, so of two IBANs the second
        # was lost, and an IBAN-shaped lead hid the real one.
        pos = 0
        while (m := IBAN.search(text, pos)) is not None:
            pos = m.start() + 1   # a failure: try again from the next character
            head = m.group()[:4]
            if (length := IBAN_LENGTHS.get(head[:2])) is None:
                continue   # no such country: not an IBAN's lead
            # The one candidate the registry's length allows: the groups up to that length, so trailing ones (a BIC, a
            # currency, a year, the next IBAN's head) are dropped without trying each.
            candidate, have = head, 4
            for g in IBAN_GROUP.findall(m.group(), 4):
                if have >= length:
                    break
                candidate, have = candidate + g, have + len(g.lstrip())
            end = m.start() + len(candidate)
            if have == length and (end >= len(text) or not text[end].isalnum()) and iban_ok(candidate):
                out.append(Finding("IBAN_CODE", m.start(), end, 1.0))
                take(m.start(), end)
                pos = end   # accepted: a following IBAN is read from its own start
    if "CREDIT_CARD" in entities:
        for m in CARD.finditer(text):
            digits = m.group().replace(" ", "").replace("-", "")
            if not 13 <= len(digits) <= 19 or not free(m.start(), m.end()):
                continue   # the length first, then inside an IBAN found already
            if len(set(digits)) > 1 and luhn(digits):
                out.append(Finding("CREDIT_CARD", m.start(), m.end(), 1.0))
                take(m.start(), m.end())
    ranked: list[Finding] = []
    if "UK_NINO" in entities:
        for m in NINO.finditer(text):
            ranked.append(Finding("UK_NINO", m.start(), m.end(),
                                  0.85 if _context(text, m.start(), CONTEXT["UK_NINO"]) else 0.6))
    if "UK_NHS" in entities:
        for m in NHS.finditer(text):
            if nhs_ok(re.sub(r"\D", "", m.group())):
                ranked.append(Finding("UK_NHS", m.start(), m.end(),
                                      0.85 if _context(text, m.start(), CONTEXT["UK_NHS"]) else 0.4))
    if "US_SSN" in entities or "US_ITIN" in entities:
        for m in SSN.finditer(text):
            d, formatted = re.sub(r"\D", "", m.group()), bool(m.group(1))
            if "US_SSN" in entities and ssn_ok(d):
                ranked.append(Finding("US_SSN", m.start(), m.end(),
                                      _tier(formatted, _context(text, m.start(), CONTEXT["US_SSN"]))))
            elif "US_ITIN" in entities and itin_ok(d):
                ranked.append(Finding("US_ITIN", m.start(), m.end(),
                                      _tier(formatted, _context(text, m.start(), CONTEXT["US_ITIN"]))))
    if "PHONE_NUMBER" in entities:
        for m in PHONE.finditer(text):
            digits = re.sub(r"\D", "", m.group())
            if not 8 <= len(digits) <= 15 or DATE.fullmatch(m.group().lstrip("+")):
                continue
            if IBAN_HEAD.search(text[max(0, m.start() - 45):m.start()]):   # a lower-case IBAN's digit groups
                continue
            if not free(m.start(), m.end()):
                continue
            # the five words before it, at most 80 characters back
            before = {w.lower() for w in
                      WORD.findall(text[max(0, m.start() - CONTEXT_CHARS_BEFORE):m.start()])[-CONTEXT_WORDS_BEFORE:]}
            score = 0.75 if PHONE_CONTEXT & before else (0.4 if m.group().startswith("+") else 0.3)
            ranked.append(Finding("PHONE_NUMBER", m.start(), m.end(), score))
    for f in sorted(ranked, key=lambda f: (-f.score, f.entity_type == "PHONE_NUMBER", f.start)):
        if free(f.start, f.end):
            out.append(f)
            take(f.start, f.end)
    return out


def compile_deny(deny: Mapping[str, tuple[Sequence[str], Sequence[str]]]) -> list[tuple[str, re.Pattern]]:
    """The deny list's recognisers: each entity's terms as one pattern of whole words, case-insensitive, and each of
    its patterns as written, with Presidio's flags (its deny-list recogniser's word bounds)."""
    out = []
    for entity, (terms, patterns) in deny.items():
        if terms:
            out.append((entity, re.compile(r"(?:^|(?<=\W))(" + "|".join(re.escape(t) for t in terms) + r")(?:(?=\W)|$)",
                                           DENY_FLAGS)))
        out += [(entity, re.compile(p, DENY_FLAGS)) for p in patterns]
    return out


def analyzer(entities: Iterable[str] = DEFAULT_ENTITIES, deny: Mapping | None = None
             ) -> Callable[[list[str]], list[list[Finding]]]:
    """`texts -> [findings per text]`, the detector's `analyze` hook: the built-in recognisers among `entities`, and
    the deny list's (`{entity: (terms, patterns)}`, as `pii.read_deny` reads it) at 1.0."""
    entities = frozenset(entities) & frozenset(SUPPORTED_ENTITIES)
    rules = compile_deny(deny or {})

    def analyze(texts: list[str]) -> list[list[Finding]]:
        out = []
        for t in texts:
            found = find(t, entities)
            found += [Finding(e, m.start(), m.end(), 1.0) for e, p in rules for m in p.finditer(t) if m.end() > m.start()]
            out.append(found)
        return out
    return analyze


def no_recogniser(unknown: Iterable[str]) -> str:
    """Why an entity list naming a type the engine can't find stops the start (and fails `receipt config check`)."""
    unknown = sorted(unknown)
    need = [w for e, w in (("PERSON", "names"), ("LOCATION", "addresses")) if e in unknown]
    why = (f"{' and '.join(need)} need a model: RECEIPTDB_PII_ENGINE=presidio" if need else
           f"it finds {', '.join(SUPPORTED_ENTITIES)}; a deny-list pattern (RECEIPTDB_PII_DENY_FILE) adds a type, "
           "or RECEIPTDB_PII_ENGINE=presidio")
    return f"RECEIPTDB_PII_ENTITIES: the patterns engine has no recogniser for {', '.join(unknown)} ({why})"
