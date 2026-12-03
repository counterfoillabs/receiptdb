"""Label algebra: how trust, license, flags and access propagate from inputs to derived records.

Every rule is conservative: a derived record is never more trusted, less restricted,
less flagged, or readable by more people than the least favourable of its inputs.

Access (`readers`) is kept as a conjunction of clauses: a record is readable by a caller
only if, for every clause, the caller holds at least one principal in it. A source with
readers ["group:eng"] contributes the clause {"group:eng"}; a summary of an eng-only and a
finance-only document carries both clauses, so only someone in both groups can read it.
"""

import re
from dataclasses import dataclass
from datetime import datetime, timezone

TRUST_LEVELS = {"untrusted": 0, "low": 1, "medium": 2, "verified": 3}
TRUST_NAMES = {v: k for k, v in TRUST_LEVELS.items()}

# Rank = restrictiveness. Anything above COMMERCIAL_MAX_RANK may not be used commercially.
LICENSE_RANKS = {"public": 0, "internal": 1, "cc-by-nc": 2, "restricted": 3}
COMMERCIAL_MAX_RANK = 1

# Unlabelled sources get the most restrictive defaults.
DEFAULT_SOURCE_LABELS = {"trust": "untrusted", "license": "restricted", "unknown_provenance": True}


class LabelError(ValueError):
    pass


EVERYONE = "*"

# A directory group by the identity provider's ID (ADR-0010): `group:id:<externalId>`. `group:<name>` names
# one; with Enterprise identity sync, a known name is stored as the ID (Ledger.resolve_readers).
GROUP_ID = "group:id:"

Acl = tuple[tuple[str, ...], ...]  # conjunction of clauses; each clause is a disjunction of principals


# What a source's group name becomes when it would read as an ID (`id:…`): a principal no caller holds, so the
# document is closed to that group rather than opened to another (review finding Z-8). Fail closed.
UNMATCHED = "unmatched:"

# A SharePoint site group (Owners, Members, Visitors, any group made in SharePoint), numbered within its site:
# `sitegroup:<site id>:<group id>` (ADR-0010's amendment for M4-38). Not a `group:` name (the directory would try to
# resolve it) nor a `group:id:` key (the directory's): Enterprise holds its members and gives a caller who is one the
# principal as their principals are made; without that, it matches nobody but a caller who asserts it.
SITE_GROUP = "sitegroup:"


def shown_name(principal: str, name: str) -> str:
    """How explain, lineage and the explorer show a principal by the name Enterprise gives it: a directory group as
    `group:<display name>`, a site group as its name says (`<name> (SharePoint site group)`)."""
    return name if principal.startswith(SITE_GROUP) else f"group:{name}"


def group_by_name(name: str) -> str:
    """The principal for a group a source names (a Confluence group, a SharePoint group without an ID, a Google
    group's email): `group:<name>`, resolved to the directory's ID as it is written, or `unmatched:group:<name>` for
    a name beginning `id:`, which would otherwise be read as another group's ID."""
    principal = "group:" + name
    if principal.startswith(GROUP_ID):
        import logging
        logging.getLogger("receiptdb.labels").warning(
            "a source names a group %r, which would read as a group ID: its readers entry matches nobody", name)
        return UNMATCHED + principal
    return principal


def group_name(principal) -> str | None:
    """The display name a `group:<name>` principal carries; None for any other principal (`group:id:…` too)."""
    if isinstance(principal, str) and principal.startswith("group:") and not principal.startswith(GROUP_ID):
        return principal[len("group:"):]
    return None


@dataclass(frozen=True)
class Labels:
    trust: int
    license: str
    ai_generated: bool
    pii: bool
    origins: tuple[str, ...]
    acl: Acl = ()  # empty: readable by everyone
    subjects: tuple[str, ...] = ()  # data subjects this content is about (for erasure), e.g. "person:alice@x.com"
    valid_from: str | None = None  # ISO 8601, UTC; derived records are valid only where all inputs are
    valid_to: str | None = None
    # Where the content may be sent (model providers, regions), as clauses like `acl`: empty means
    # anywhere. A destination is allowed if every clause names it or a prefix of it ("anthropic"
    # allows "anthropic:eu").
    egress: Acl = ()
    # Nothing vouches for where this content came from (M3-17): the default for a source written without
    # saying, and for what an importer brings. Inherited: one unknown input makes a derived record unknown.
    unknown_provenance: bool = False

    @property
    def license_rank(self) -> int:
        return LICENSE_RANKS[self.license]

    @property
    def trust_name(self) -> str:
        return TRUST_NAMES[self.trust]

    def describe(self, names: dict[str, str] | None = None) -> str:
        """One line; `names` shows a principal under another form (a group's ID as its name, for explain)."""
        flags = [f for f, on in (("ai", self.ai_generated), ("pii", self.pii),
                                 ("unknown-provenance", self.unknown_provenance)) if on]
        shown = (lambda p: names.get(p, p)) if names else (lambda p: p)  # noqa: E731
        readers = " readers=" + " & ".join("|".join(map(shown, c)) for c in self.acl) if self.acl else ""
        egress = " egress=" + " & ".join("|".join(c) for c in self.egress) if self.egress else ""
        return (f"trust={self.trust_name} license={self.license}{readers}{egress}"
                + (f" [{','.join(flags)}]" if flags else ""))


def user_principal(user_id: str) -> str:
    """The principal a user holds: ``user:<id>``, lowercased when the ID is an email address (as the
    Enterprise directory and connectors write it)."""
    return f"user:{user_id.lower() if '@' in user_id else user_id}"


def readable_by(acl: Acl, principals: set[str] | frozenset[str]) -> bool:
    """True if a caller holding `principals` satisfies every clause of `acl`."""
    return all(set(clause) & set(principals) for clause in acl)


def destinations(destination: str) -> list[str]:
    """A destination and the broader ones that cover it: "anthropic:eu" → ["anthropic", "anthropic:eu"]."""
    parts = destination.split(":")
    return [":".join(parts[:i]) for i in range(1, len(parts) + 1)]


def may_send(egress: Acl, destination: str) -> bool:
    """True if content with these egress labels may be sent to `destination`."""
    covering = set(destinations(destination))
    return all(set(clause) & covering for clause in egress)


_EXAMPLES = {"readers": "['group:eng', 'user:alice']", "egress": "['local', 'anthropic:eu']"}


def _clause(readers, what: str = "readers") -> tuple[str, ...] | None:
    if readers is None:
        return None
    # A list of text, checked before it is read: labels arrive as free JSON, and a number or an object here was
    # Python's own TypeError, the API's 500 (GB-24)
    if not isinstance(readers, (list, tuple, set, frozenset)) or not all(isinstance(r, str) and r for r in readers):
        raise LabelError(f"{what} must be a list of non-empty strings, e.g. {_EXAMPLES[what]}")
    if EVERYONE in readers:
        return None
    if not readers:
        raise LabelError(f"{what} must not be empty; use ['*'] for no restriction")
    return tuple(sorted(set(readers)))


def _ts(value) -> str | None:
    """Normalise a datetime or ISO 8601 string to a UTC ISO string (naive values are taken as UTC)."""
    if value is None:
        return None
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as e:
            raise LabelError(f"invalid timestamp {value!r}; use ISO 8601, e.g. '2026-12-31T00:00:00Z'") from e
    if not isinstance(value, datetime):
        raise LabelError(f"invalid timestamp {value!r}")
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    try:
        return value.astimezone(timezone.utc).isoformat()
    except OverflowError as e:  # the calendar's first or last day, at an offset that leaves it
        raise LabelError(f"invalid timestamp {value.isoformat()!r}: out of range in UTC") from e


def fold_subject(subject: str) -> str:
    """A data subject as the ledger stores and compares it (decision 36): an email form (`person:<email>`, and
    `user:<email>` as principals spell it) lowercased, so a request spelt as another system spells the address reaches
    what a writer spelt otherwise; every other identifier exactly as given."""
    return subject.lower() if subject.startswith(("person:", "user:")) and "@" in subject else subject


# A data subject as a detector may name one (BY-5): a kind, a colon and an identifier with no whitespace or control
# character in it, as erasure and the DSR platforms' template (`person:<email>`) spell it.
_SUBJECT_FORM = re.compile(r"[a-z][a-z0-9_.-]*:[^\s\x00-\x1f\x7f]+")


def subject_form(subject) -> str | None:
    """A detector's subject or candidate in the form erasure acts on, folded (`fold_subject`), or None when it isn't one:
    not a string, no kind (`alice@example.com`), whitespace anywhere, a control character, or a `group:` (a group reads;
    it isn't a data subject). A caller's declared subjects are checked only by `_subjects` (as old as the labels)."""
    if not isinstance(subject, str) or not _SUBJECT_FORM.fullmatch(subject) or subject.startswith("group:"):
        return None
    return fold_subject(subject)


def _subjects(subjects) -> tuple[str, ...]:
    if subjects is None:
        return ()
    if not isinstance(subjects, (list, tuple, set, frozenset)) or not all(isinstance(s, str) and s.strip() for s in subjects):
        raise LabelError("subjects must be a list of non-empty identifiers, e.g. ['person:alice@example.com']")
    return tuple(sorted({fold_subject(s) for s in subjects}))


def _clauses(readers, what: str = "readers") -> list[tuple[str, ...]]:
    """`readers` is one clause (["group:a", "user:b"]) or, for sources whose access is itself a
    conjunction (e.g. a page restricted and inside a restricted parent), a list of clauses. `egress`
    has the same shape."""
    if readers is None:
        return []
    if isinstance(readers, (list, tuple)) and readers and all(isinstance(r, (list, tuple)) for r in readers):
        return [c for c in (_clause(r, what) for r in readers) if c]
    c = _clause(readers, what)
    return [c] if c else []


def _normalize(clauses) -> Acl:
    """Deduplicate and drop clauses implied by stricter ones (absorption: {a} makes {a, b} redundant). Shortest first,
    each against the clauses kept so far only: a strict subset of a clause is shorter, and one that was dropped has a
    kept subset of its own, so the kept ones are enough (each against every other, with sets built per pair, made
    folding a batch's repeats one at a time cubic)."""
    kept: list[frozenset] = []
    for c in sorted({frozenset(c) for c in clauses}, key=len):
        if not any(o < c for o in kept):
            kept.append(c)
    return tuple(sorted(tuple(sorted(c)) for c in kept))


def _trust(name: str) -> int:
    if not isinstance(name, str) or name not in TRUST_LEVELS:
        raise LabelError(f"unknown trust level {name!r}; expected one of {list(TRUST_LEVELS)}")
    return TRUST_LEVELS[name]


def _license(name: str) -> str:
    if not isinstance(name, str) or name not in LICENSE_RANKS:
        raise LabelError(f"unknown license {name!r}; expected one of {list(LICENSE_RANKS)}")
    return name


def _flag(value, what: str) -> bool:
    if not isinstance(value, bool):
        raise LabelError(f"{what} must be true or false")
    return value


def _check_keys(own: dict) -> None:
    unknown = set(own) - {"trust", "license", "ai_generated", "pii", "readers", "subjects", "valid_from", "valid_to",
                          "egress", "unknown_provenance"}
    if unknown:
        raise LabelError(f"unknown label keys: {sorted(unknown)}")


def detected_labels(detected: dict | None) -> dict:
    """What a detector's findings on a source add to its labels (ADR-0032): `pii` and `subjects`, nothing else. The rest
    of `records.detected` (who raised it and when, the dismissals) is bookkeeping."""
    detected = detected or {}
    out: dict = {}
    if detected.get("pii") is True:
        out["pii"] = True
    if detected.get("subjects"):
        out["subjects"] = list(detected["subjects"])
    return out


def source_labels(own: dict | None, uri: str, detected: dict | None = None) -> Labels:
    """Labels for a root record. Missing labels fall back to the most restrictive defaults. `detected` is what
    detectors found on it (`records.detected`, ADR-0032): it tightens the caller's labels, and is kept apart from
    them so that nothing which writes the caller's labels (a relabel, a connector's label map) can clear it."""
    own = own or {}
    _check_keys(own)
    if found := detected_labels(detected):
        own = tighten(own, found, root=True)
    merged = {**DEFAULT_SOURCE_LABELS, **own}
    return Labels(
        trust=_trust(merged["trust"]),
        license=_license(merged["license"]),
        ai_generated=bool(merged.get("ai_generated", False)),
        pii=bool(merged.get("pii", False)),
        origins=(uri,),
        acl=_normalize(_clauses(merged.get("readers"))),
        subjects=_subjects(merged.get("subjects")),
        valid_from=_ts(merged.get("valid_from")),
        valid_to=_ts(merged.get("valid_to")),
        egress=_normalize(_clauses(merged.get("egress"), "egress")),
        unknown_provenance=_flag(merged["unknown_provenance"], "unknown_provenance"),
    )


def combine(own: dict | None, parents: list[Labels]) -> Labels:
    """Effective labels for a record derived from `parents`.

    `own` may make the result stricter (lower trust, tighter license, add flags) but never looser.
    """
    if not parents:
        raise LabelError("a derived record needs at least one input")
    own = own or {}
    _check_keys(own)

    trust = min(p.trust for p in parents)
    if "trust" in own:
        trust = min(trust, _trust(own["trust"]))

    licenses = [p.license for p in parents] + ([_license(own["license"])] if "license" in own else [])
    license = max(licenses, key=LICENSE_RANKS.__getitem__)

    return Labels(
        trust=trust,
        license=license,
        ai_generated=bool(own.get("ai_generated", False)) or any(p.ai_generated for p in parents),
        pii=bool(own.get("pii", False)) or any(p.pii for p in parents),
        origins=tuple(sorted({o for p in parents for o in p.origins})),
        acl=_normalize([c for p in parents for c in p.acl] + _clauses(own.get("readers"))),
        subjects=tuple(sorted({s for p in parents for s in p.subjects} | set(_subjects(own.get("subjects"))))),
        # Valid only where every input is valid: the latest start and the earliest end.
        valid_from=max((t for t in [*(p.valid_from for p in parents), _ts(own.get("valid_from"))] if t), default=None),
        valid_to=min((t for t in [*(p.valid_to for p in parents), _ts(own.get("valid_to"))] if t), default=None),
        # May go only where every input may.
        egress=_normalize([c for p in parents for c in p.egress] + _clauses(own.get("egress"), "egress")),
        unknown_provenance=(_flag(own.get("unknown_provenance", False), "unknown_provenance")
                            or any(p.unknown_provenance for p in parents)),
    )


def _implied(old: Acl, new: Acl, covers=lambda held, named: held == named) -> bool:
    """Whether every clause of `new` is satisfied wherever `old` is: each holds a clause of `old` whose every
    principal it covers (clauses are disjunctions of free principals, so that is the whole test)."""
    return all(any(all(any(covers(p, q) for p in c) for q in o) for o in old) for c in new)


def _covers(destination: str, named: str) -> bool:
    """An egress clause naming `destination` allows `named` (`anthropic` allows `anthropic:eu`)."""
    return named == destination or named.startswith(destination + ":")


def no_stricter(old: Labels, new: Labels) -> bool:
    """Whether `new` only loosens `old` (or equals it): no lower trust, no tighter licence, no flag set that wasn't, no
    data subject added, every caller and destination `old` allowed still allowed, a validity window no narrower. What
    lapses an approval and what doesn't (audit F-16, AY-13): content allowed to more callers, places or uses than it
    was approved for is still the content approved; a restriction, a flag or a person it is about is new."""
    def window(o, n, later):  # n allows at least what o did: unbounded, or at least as far out
        return n is None or (o is not None and (_ts(n) >= _ts(o) if later else _ts(n) <= _ts(o)))
    return (new.trust >= old.trust and new.license_rank <= old.license_rank
            and old.ai_generated >= new.ai_generated and old.pii >= new.pii
            and old.unknown_provenance >= new.unknown_provenance
            and set(new.subjects) <= set(old.subjects)
            and _implied(old.acl, new.acl) and _implied(old.egress, new.egress, _covers)
            and window(old.valid_from, new.valid_from, False) and window(old.valid_to, new.valid_to, True))


def fold(many) -> dict:
    """One set of labels as strict as each of `many` (a batch's repeats of one source): what `tighten` leaves writing
    them one after another, the stricter of each key. The readers and egress clauses are joined and normalised once,
    not at each step, where a thousand repeats with a reader each were a thousand normalisations of a growing list."""
    out: dict = {}
    joined: dict[str, list] = {}
    for labels in many:
        labels = labels or {}
        _check_keys(labels)
        for key in ("readers", "egress"):
            if key in labels:
                out.setdefault(key, labels[key])  # kept as written when every value means no restriction (["*"])
                joined.setdefault(key, []).extend(_clauses(labels[key], key))
        out = tighten(out, {k: v for k, v in labels.items() if k not in ("readers", "egress")})
    for key, clauses in joined.items():  # out[key] is set: the first value seen for it, as written
        both = _normalize(clauses)
        if clauses and both != _normalize(_clauses(out[key], key)):  # kept as written when it means the same, as tighten
            out[key] = [list(c) for c in both]
    return out


def tighten(own: dict | None, new: dict | None, *, root: bool = False) -> dict:
    """`own` labels made at least as strict as `new` on every key `new` sets (never looser): the lower
    trust, the more restrictive licence, flags on, both sets of readers and egress clauses, all
    subjects, the narrower validity window. Keys `new` doesn't set are left as they are. `root`: `own`
    are a source's labels, where a key left out is its default (`DEFAULT_SOURCE_LABELS`, the strictest),
    so naming a value for the first time can't loosen it either (audit F-15: looser labels need a
    relabel); a value that only restates the default isn't recorded, so nothing is relabelled for it. A value
    that means what the stored one does (readers in another order or spelling, a timestamp in another offset) keeps
    the stored spelling, so a repeated write with equal labels returns `own` unchanged (M3-32)."""
    out, new = dict(own or {}), new or {}
    _check_keys(new)
    for key, value in new.items():
        old = out.get(key)
        if old is None and root and key in DEFAULT_SOURCE_LABELS:
            old = DEFAULT_SOURCE_LABELS[key]
        if old is None:
            out[key] = value
        elif key == "trust":
            out[key] = min(old, value, key=_trust)
        elif key == "license":
            out[key] = max(_license(old), _license(value), key=LICENSE_RANKS.__getitem__)  # both checked (BY-9)
        elif key in ("pii", "ai_generated", "unknown_provenance"):
            out[key] = bool(old) or bool(value)
        elif key in ("readers", "egress"):
            what = "readers" if key == "readers" else "egress"
            both = _normalize(_clauses(old, what) + _clauses(value, what))
            out[key] = old if both == _normalize(_clauses(old, what)) else [list(c) for c in both]
        elif key == "subjects":
            both = set(_subjects(old)) | set(_subjects(value))
            out[key] = old if both == set(_subjects(old)) else sorted(both)
        elif key == "valid_from":
            out[key] = old if _ts(old) >= _ts(value) else _ts(value)
        elif key == "valid_to":
            out[key] = old if _ts(old) <= _ts(value) else _ts(value)
    if root:
        for key, default in DEFAULT_SOURCE_LABELS.items():
            if key not in (own or {}) and out.get(key) == default:
                del out[key]
    return out
