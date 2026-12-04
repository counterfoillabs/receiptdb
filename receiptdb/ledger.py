"""The derivation ledger: write path, read path, and lifecycle operations over Postgres."""

import concurrent.futures
import contextvars
import dataclasses
import hashlib
import contextlib
from contextlib import contextmanager
import array
import functools
import json
import logging
import re
import struct
import math
import threading
import os
import random
import time
import uuid
from collections import Counter, defaultdict
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from importlib import resources

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

from . import annbuild
from . import config
from . import tracing
from .embedders import Embedder
from .hashing import Hasher, sha256_hex
from . import migrate
from . import pooling
from .columns import RECORDS, RECORDS_SQL, columns, select_sql
from . import scanners as scanners_mod
from .labels import (
    COMMERCIAL_MAX_RANK,
    GROUP_ID,
    SITE_GROUP,
    LabelError,
    TRUST_LEVELS,
    TRUST_NAMES,
    Labels,
    combine,
    destinations,
    detected_labels,
    fold as fold_labels,
    fold_subject,
    may_send,
    no_stricter,
    readable_by,
    shown_name,
    source_labels,
    subject_form,
    tighten,
    user_principal,
)

DEFAULT_DSN = config.default("RECEIPTDB_DSN")
SEALED_PREFIX = "enc:"  # stored content sealed by a codec
UNOPENED = ("[erased]", "[encrypted]", "[unreadable]")  # what `Ledger._open` gives for sealed text it can't open
# Why sealed content couldn't be opened, by `_open`'s marker: what a reader is told in place of the content (M5-53).
UNOPENED_REASONS = {
    "[erased]": "its key is not in the key store: destroyed, or the key store was restored to an earlier point than "
                "the ledger",
    "[unreadable]": "its envelope can't be read here (a damaged value, or one this release can't parse)",
    "[encrypted]": "it is sealed, and this process has no codec to open it",
}
SEALED_META_KEYS = ("question", "answer")  # metadata fields that carry content and are sealed too"
EMBEDDABLE_STATUS = "active"


class ReceiptError(Exception):
    pass


class SchemaNameError(ReceiptError, ValueError):
    """A schema name that isn't a lowercase Postgres identifier of at most 63 bytes (M4-62, ED-1): refused by
    `Ledger.connect` before anything connects, as `--schema` and RECEIPTDB_SCHEMA refuse it."""


class NotFoundError(ReceiptError):
    """Raised when a record ID (or prefix) matches nothing."""


class TaintedInputError(ReceiptError):
    """Raised when deriving from an input that is retracted or stale."""


class InactiveRecordError(TaintedInputError):
    """Raised when re-deriving a record that exists but was retracted, superseded or made stale."""


class RetractedSourceError(ReceiptError):
    """Raised when re-ingesting content that was previously retracted."""


class SupersededSourceError(ReceiptError):
    """Raised when re-ingesting a version of a source that was superseded by a newer one."""


class ErasedSourceError(ReceiptError):
    """Raised when re-ingesting content that was erased."""


class VectorsUnavailableError(ReceiptError):
    """Sealed vectors are being rebuilt (after a crash, failover or restore): search is briefly unavailable."""


class KeyStoreUnavailableError(ReceiptError):
    """A separate key store (Enterprise crypto-shredding, RECEIPTDB_KEYSTORE_DSN) didn't answer in time, so the
    operation that needed it was refused with nothing committed: retry it. An erasure by subject destroys the key as
    its transaction's last act and fails with this when it can't, so an erasure never commits with its key alive
    (M5-09 F2 B). Retryable everywhere: HTTP 503 with `{"error": "KeyStoreUnavailable", "detail": ...}` and
    `Retry-After: 5`, a DSR platform's retry, the CLI's exit 75. The outcome in the key store can be unknown (an
    UPDATE that committed before its answer was lost): the key may be destroyed already, and a retry's certificate
    says so."""
    code = "KeyStoreUnavailable"
    retry_after = 5

    def __init__(self, detail: str | None = None):
        super().__init__(detail or "the key store (RECEIPTDB_KEYSTORE_DSN) didn't answer in time: nothing was erased; "
                                   "retry shortly")


class KeyStoreBehindError(ReceiptError):
    """A separate key store (Enterprise crypto-shredding, RECEIPTDB_KEYSTORE_DSN) is behind this ledger: it was restored
    to an earlier point and lacks subject keys this ledger's content is sealed under, or holds alive a key the ledger
    recorded as destroyed. A write that would create a subject key, or seal under such a key, is refused with nothing
    committed, so no key is ever created again under a generation the ledger already used (M5-58). It clears once the
    key store is restored to a point at least as new as the ledger, with no restart: HTTP 503 with
    `{"error": "KeyStoreBehind", "detail": ...}` and `Retry-After: 30`; the CLI exits 1. Not a key store that's down
    (`KeyStoreUnavailableError`, a sibling): this one needs an operator, so a DSR platform's retry doesn't spin on it."""
    code = "KeyStoreBehind"
    retry_after = 30

    def __init__(self, detail: str | None = None):
        super().__init__(detail or "the key store is behind this ledger: it was restored to an earlier point, and lacks "
                                   "subject keys this ledger's content is sealed under. Writes that would create a "
                                   "subject key are refused until it is restored to a point at least as new as the "
                                   "ledger (docs/ops/backup-restore.md); retry then")


class RecheckOverloadedError(ReceiptError):
    """The live recheck at the source (Enterprise, ADR-0031, decision 42) couldn't ask a source in time because the
    server's own slots were busy: a record would be left out for the server's load, not for anything the source said.
    The request returns nothing rather than fewer results; over HTTP, a 503 with Retry-After."""


class ModelMismatchError(ReceiptError):
    """Raised when a query embedder does not match the active index model."""


def checker_destination(checker) -> str | None:
    """Where a grounding checker sends what it checks, for egress labels (GB-6): its model's destination when it asks
    one (`remote`), None for an in-process checker, which sends nothing."""
    if checker is None or not getattr(checker, "remote", False):
        return None
    return getattr(checker, "destination", None) or getattr(getattr(checker, "chat", None), "destination", None) or "remote"


def asker_subject(asked_by: str | None) -> str | None:
    """The data subject an answer's asker is (ADR-0020): `user:<asked_by>`, the memory convention, or the
    identifier itself when it already is one. None for the default asker "user", which names no one."""
    if not asked_by or asked_by == "user":
        return None
    return fold_subject(asked_by if asked_by.startswith(("user:", "person:")) else f"user:{asked_by}")


# The same rule in SQL, over an answer's `meta->>'asked_by'` (claim_askers), an email form folded as fold_subject does.
_ASKER_SUBJECT_SQL = ("(SELECT CASE WHEN strpos(a, '@') > 0 THEN lower(a) ELSE a END FROM (SELECT CASE WHEN meta->>'asked_by' ~ "
                      "'^(user|person):' THEN meta->>'asked_by' ELSE 'user:' || (meta->>'asked_by') END AS a) s)")


REQUEST_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")  # a DSR platform's request ID, kept in certificates (M3-09); the one
# definition: the routes' models and Transcend's webhook check against it too


class EgressError(ReceiptError):
    """Content would go to a model whose destination its egress labels don't allow: nothing was sent (GB-6, GB-8)."""


class ReasonError(ReceiptError):
    """Raised when a reason names a person: reasons are kept in the audit log for good (ADR-0019)."""


# What a reason may not contain (ADR-0019): an email address, or a subject or reader identifier in the forms
# ReceiptDB itself uses. A reason is written to the event log, which an erasure can't clean unless it erases
# what the reason is about. RECEIPTDB_REASON_CHECK=off turns this off. An address's local part is matched only from the
# start of its run of characters, and possessively: unanchored, a long run with no `@` was tried from each of its
# positions, quadratic in the reason's length (a 100,000-character reason took 17 s of CPU, a 16 MB request body hours;
# the API fuzz test's retract and erase, 2026-10-29). Any match the unanchored form found, this one finds too.
_PERSONAL_IN_REASON = re.compile(r"(?<![^\s@<>()])[^\s@<>()]++@[^\s@<>()]+\.[a-z]{2,}|\b(?:person|user):\S",
                                 re.IGNORECASE)


# The kinds `records.kind` holds: what the ledger writes (`derive` takes a kind as free text, but these are the ones it
# and its callers use). A retention requirement names one of these, so a typo can't defer nothing.
RECORD_KINDS = ("source", "part", "chunk", "memory", "summary", "answer", "embedding")

# Why an ingestion scanner holds the quarantined record `r` (M3-33; a source, or a document record under a reference,
# ADR-0032's amendment for M4-30, D): `flagged` if one flagged it, `error` if one couldn't screen it and none flagged it,
# NULL if no scanner put it there, and NULL for a record that isn't quarantined (an active one may keep a detector's
# `error`, let in under RECEIPTDB_PII_ON_ERROR=allow: that is no hold). The scanner's quarantine writes the verdicts in
# the transaction that sets the status, so a status changed since (released, then quarantined by hand) isn't the
# scanner's.
CANDIDATE_STATUSES = ("proposed", "promoted", "dismissed")  # subject_candidates.status (ADR-0032)
CANDIDATE_RECORDS = 100  # records listed per candidate group by default, the count beside them (BT-8)
PII_BATCH = 500  # records a promotion, a dismissal or a rescan changes in one transaction and one event (BZ-24)
SCREEN_HOLD = """(SELECT CASE WHEN bool_or(v.outcome = 'flagged') THEN 'flagged' WHEN bool_or(v.outcome = 'error') THEN 'error' END
                  FROM scan_verdicts v WHERE v.record_id = r.id AND r.status = 'quarantined'
                  HAVING max(v.scanned_at) >= r.status_changed_at)"""
HOLD_OUTCOMES = ("error", "flagged")
# An Enterprise connector's clock (roadmap M4-28, ADR-0030's and ADR-0031's amendments): seconds since its copy was last
# known current (`ee_sync_status.caught_up_at`, advanced by a successful pass and by a full sync's interleaved passes,
# held while retractions are parked or the backstop didn't complete), since its first pass started when never. The one
# expression the status, the metrics and the overdue alert (`_connector_stats`) and the live recheck's `behind`
# (`receiptdb_ee.connectors.spec.rows`) read, over `ee_sync_status s`.
CONNECTOR_SUCCESS_AGE = "extract(epoch FROM now() - coalesce(s.caught_up_at, s.first_started_at))::float8"


# What the log takes for a hash already (`HASHED_SQL`, `Hasher.is_hashed`: by its prefix), and what is one.
_HASH_PREFIXED = re.compile(r"(?:sha256|hmac[0-9]+):")
_A_HASH = re.compile(r"(?:sha256|hmac[0-9]+):[0-9a-f]{64}\Z")


def _check_reason(reason: str | None) -> None:
    if reason and _HASH_PREFIXED.match(reason) and not _A_HASH.match(reason):
        # Whatever RECEIPTDB_REASON_CHECK says: an erasure replaces a reason or a note with its keyed hash and passes
        # over one that is a hash already, told by its prefix, so text that begins like one would stay in the log, the
        # status history and the rebuild queue after the erasure of what it is about (GB-32).
        raise ReasonError("a reason or a note may not begin with `sha256:` or `hmac<n>:` unless it is that hash and "
                          "nothing else: the log would take it for a reason already replaced by its hash, and an "
                          "erasure would leave its text. Put the hash after the first word")
    if reason and config.get("RECEIPTDB_REASON_CHECK") and _PERSONAL_IN_REASON.search(reason):
        raise ReasonError("a reason is kept in the audit log for good, so it may not name anyone: this one contains "
                          "an email address or a person:/user: identifier. Say why without naming the person (the "
                          "record, URI or subject already identify what it is about), or set "
                          "RECEIPTDB_REASON_CHECK=off if your identifiers look like these and aren't personal")


@dataclass
class Policy:
    """Read-time policy, evaluated against each record's inherited labels."""

    min_trust: str = "untrusted"
    commercial_use: bool = False
    allow_pii: bool = True
    allow_ai_generated: bool = True
    kinds: tuple[str, ...] | None = None  # restrict to embeddings of these parent kinds
    # Who is asking, e.g. ("user:alice", "group:eng"). None means an anonymous caller, who sees only
    # records readable by everyone. Access checks are skipped only with bypass_acl=True.
    principals: tuple[str, ...] | None = None
    bypass_acl: bool = False
    # Only content valid at this moment (default: now). include_expired=True disables the check.
    as_of: datetime | None = None
    include_expired: bool = False
    # Where the results will be sent, e.g. "anthropic" or "anthropic:eu" (the model that reads them), or
    # "local". Only content whose egress labels allow it is returned. None: not checked.
    destination: str | None = None
    # Replay: with as_of, each record's status as it was then (from its status history), and nothing
    # created after it. Content erased since is gone and never replayed. Labels and access are today's.
    point_in_time: bool = False
    # Records no longer active (retracted, superseded, quarantined) keep their receipt (ID, kind,
    # status, lineage) but not their content, unless this is set (audit F-13). The server sets it for
    # the audit and admin scopes. Without a policy, reads return everything.
    include_withdrawn: bool = False
    # False: only content whose origin something vouches for (M3-17); the unknown-provenance label is excluded.
    allow_unknown_provenance: bool = True


WITHDRAWN = "[withdrawn]"


def _withheld(row: dict, policy: "Policy | None") -> bool:
    """Whether a read under `policy` returns this record's receipt without its content."""
    return (policy is not None and row.get("status", "active") != "active"
            and not policy.include_withdrawn and not policy.point_in_time)


@dataclass
class Hit:
    record_id: str
    kind: str
    payload: str
    distance: float
    labels: Labels
    meta: dict = field(default_factory=dict)


class AccessDenied(ReceiptError):
    """The caller a ledger acts for (Ledger.access) may not do this: replay or read expired content without the
    audit or admin scope, or write trust above its key's ceiling. Over HTTP, a 403."""


@dataclass(frozen=True)
class Access:
    """What the caller a ledger acts for may read and write (roadmap M2-16, audit F-33). The server sets it on
    each request's ledger, from the API key; the ledger's read and write methods apply it themselves, so a
    route can't forget a check. None (the library used directly, the CLI, a break-glass server) applies
    nothing beyond the policies it's given.

    principals: the caller's fixed principals (a bound key, a signed-in user): every read is as them, whatever
        a policy says, and every input to a write must be readable by them. None: the caller says whom it
        acts for in each policy (a trusted backend acting for its users).
    may_bypass: may a policy skip access checks (bypass_acl)? The admin scope, unless bound.
    sees_withdrawn: the audit and admin scopes: content of withdrawn records, replay, expired content.
    admin: the admin scope (memory: acting for another user, forgetting a user with a service key).
    user: the signed-in user, if any (memory: their own only).
    max_trust, labels_floor: a bound key's limits on what it writes (ADR-0006).
    """
    principals: tuple[str, ...] | None = None
    may_bypass: bool = False
    sees_withdrawn: bool = False
    admin: bool = False
    user: str | None = None
    max_trust: str | None = None
    labels_floor: dict | None = None


def bound_labels(labels: dict | None, max_trust: str | None, floor: dict | None, root: bool = False) -> dict | None:
    """A bound key's limits on what it writes (ADR-0006, roadmap M2-02): no trust above its ceiling (refused),
    and nothing looser than its label floor (tightened in). `root`: labels for a source (or a relabel of one),
    where a label left out takes the most restrictive default, so the floor's licence is applied only where the
    caller set one; a derived record's own labels only ever tighten what it inherits."""
    if max_trust is None and not floor:
        return labels
    out = dict(labels or {})
    given = out.get("trust")
    if max_trust is not None and given in TRUST_LEVELS and TRUST_LEVELS[given] > TRUST_LEVELS[max_trust]:
        raise AccessDenied(f"this API key may write trust up to {max_trust!r}, not {given!r}")
    if floor:
        out = tighten(out, {k: v for k, v in floor.items() if not (root and k == "license" and k not in out)})
    return out or None


def _reference_text(uri: str | None, text: str | None) -> bool:
    """Whether a source's text, as written (never a stored payload: `Ledger._is_reference` opens those), is a reference's:
    `ref:<uri>`, or the remote LangChain adapter's `ref:<uri>@<digest>`."""
    if uri is None or not isinstance(text, str):
        return False
    ref = f"ref:{uri}"
    return text == ref or (text.startswith(ref + "@") and _REF_DIGEST.fullmatch(text[len(ref) + 1:]) is not None)


def plural(n: int, noun: str) -> str:
    """A count with its noun, for people to read: 1 chunk, 2 chunks, 2 summaries, 3 memories, 2 keys."""
    if n == 1:
        return f"{n} {noun}"
    if noun.endswith("y") and noun[-2:-1] not in ("", *"aeiou"):  # -y after a consonant: summaries, but keys, days
        return f"{n} {noun[:-1]}ies"
    return f"{n} {noun}s"


def _warn_left_out(left_out: set[str]) -> None:
    """One warning per search for the hits `Ledger._hits` left out (M5-56)."""
    if left_out:
        log.warning("search: %s left out: their sealed content can't be opened now (a key not in the key store, or a "
                    "value that doesn't decrypt)", plural(len(left_out), "hit"))
        if (m := _metrics_mod()) is not None:
            m.observe_hits_left_out(len(left_out))


def counted(by_kind: Mapping[str, int], by_count: bool = False) -> str:
    """Records by kind, for people to read: "1 answer, 2 chunks, 1 summary" (by kind's name, or the most first)."""
    order = sorted(by_kind.items(), key=(lambda kv: (-kv[1], kv[0])) if by_count else None)
    return ", ".join(plural(n, kind) for kind, n in order)


@dataclass
class Impact:
    """What an operation changed. `count` and `by_kind` are exact; `records` lists them as (id, kind), the first
    IMPACT_IDS of them for a status cascade (retract, supersede, quarantine, mark_stale and their variants, M5-45), so a
    cascade over millions of records doesn't hold millions of IDs in the client: `records_truncated` says when it holds
    fewer than `count`. A producer that gives only `records` has `count` and `by_kind` counted from it."""
    op: str
    committed: bool
    records: list[tuple[str, str]] = field(default_factory=list)  # (id, kind)
    seconds: float | None = None  # how long the cascade's transaction took (metrics, roadmap M1-10)
    passes: int | None = None  # graph walks it took to settle (more than one: children were committed meanwhile)
    count: int | None = None  # every record changed (or that would be, in a dry run)
    by_kind: Counter | None = None  # the same, by kind
    askers: int | None = None  # a cascade that reached answers: how many people asked them (`asked_by`)

    def __post_init__(self) -> None:
        if self.count is None:
            self.count = len(self.records)
        if self.by_kind is None:
            self.by_kind = Counter(kind for _, kind in self.records)

    @property
    def records_truncated(self) -> bool:
        return self.count > len(self.records)

    def summary(self) -> str:
        verb = "affected" if self.committed else "would be affected (dry run)"
        return f"{self.op}: {plural(self.count, 'record')} {verb}: {counted(self.by_kind) or 'none'}"


class _CascadeProgress:
    """What a long cascade reports while it runs (roadmap M2-05): a log line at most every CASCADE_PROGRESS_EVERY
    seconds, a gauge of records changed so far (metrics), and an event on the tracing span. Nothing is visible in
    the database before the transaction commits, so this is how an operator sees a cascade of millions move."""

    def __init__(self, op: str, started: float, span) -> None:
        self.op, self.started, self.span = op, started, span
        self.logged_at = started
        try:
            from .metrics import CASCADE_IN_PROGRESS  # prometheus_client is the server's dependency, not the library's
            self.gauge = CASCADE_IN_PROGRESS.labels(op)
        except ImportError:
            self.gauge = None

    def report(self, changed: int, passes: int, left: int | None = None) -> None:
        if self.gauge is not None:
            self.gauge.set(changed)
        now = time.perf_counter()
        if now - self.logged_at >= CASCADE_PROGRESS_EVERY:
            self.logged_at = now
            log.info("%s: %s changed so far%s, pass %d, %.0f s (RECEIPTDB_CASCADE_TIMEOUT applies)", self.op,
                     plural(changed, "record"), f", at least {left} to go" if left and left > 0 else "", passes,
                     now - self.started)
            if self.span is not None:
                self.span.add_event("progress", {"receiptdb.records": changed, "receiptdb.pass": passes})

    def done(self, changed: int, passes: int) -> None:
        if self.gauge is not None:
            self.gauge.set(0)
        if passes > 1:
            log.info("%s settled after %d passes: children were committed while it ran (%s)", self.op, passes,
                     plural(changed, "record"))


class _RelabelPlan:
    """A relabel's path (`Ledger._relabel_plan`, M5-49): `first`, the walk of every descendant for the inline path
    (its first pass), or None for the staged one; `slot`, the process's inline slot it holds, released once."""

    def __init__(self, first: list[str] | None, slot: threading.BoundedSemaphore | None = None) -> None:
        self.first, self.slot = first, slot

    def release(self) -> None:
        if self.slot is not None:
            slot, self.slot = self.slot, None
            slot.release()


class _Changed:
    """The records a relabel wrote (M5-49): counted whole and by kind, listed as (id, kind) to IMPACT_IDS, so a staged
    relabel of millions holds counts and a page of IDs, not every ID."""

    def __init__(self, rows: list[tuple[str, str]] = ()) -> None:
        self.records: list[tuple[str, str]] = []
        self.count = 0
        self.by_kind: Counter = Counter()
        self.add(rows)

    def add(self, rows) -> "_Changed":
        if isinstance(rows, _Changed):
            self.count += rows.count
            self.by_kind += rows.by_kind
            rows = rows.records
        else:
            self.count += len(rows)
            self.by_kind.update(kind for _, kind in rows)
        self.records += rows[:max(0, IMPACT_IDS - len(self.records))]
        return self

    __iadd__ = add


# A status cascade's walk (`_StatusCascade`): the seeds and everything derived from them, each child read from `edges`
# by its parent and, in the statements that use it, each record from `records` by its key. PostgreSQL estimates a
# recursive walk at about ten times its first step times the fan-out, whatever the graph (57,980 rows for 100 answers
# that have no descendants at all), so a plain join hashed all of `records`, and from a few thousand seeds all of
# `edges` once per level: at 420,000 records the walk from 30 answers took 55 ms where it now takes 0.4, and the cost
# grew with the tables, not with the cascade. OFFSET 0 keeps each lateral lookup a nested loop of index probes.
_CASCADE_WALK_SQL = """
                   {seed}
                   UNION
                   SELECT e.child FROM downstream d
                   CROSS JOIN LATERAL (SELECT e.child FROM edges e WHERE e.parent = d.id OFFSET 0) e"""
# ... and joined plainly, the planner choosing: for the large path's walk of a cascade known to be a large share of the
# ledger (`_StatusCascade._plain`), where hash joins over both tables are right (`mark_stale` on every chunk of 420,000
# records: 0.5 s a walk, against 1.6 s by key).
_CASCADE_WALK_PLAIN_SQL = """
                   {seed}
                   UNION
                   SELECT e.child FROM edges e JOIN downstream d ON e.parent = d.id"""
CASCADE_PLAIN_SHARE = 4  # a cascade known to reach a quarter of `records` or more walks by plain joins


def _row_estimate(reltuples: float, live: int | None, nbytes: int, block: int = 8192) -> int | None:
    """One table's rows for /v1/status's pending counts (GH-16), never 0 for a table with rows: `reltuples` when
    positive (rounded up: VACUUM's extrapolation can leave a fraction under 1), else `n_live_tup` when positive (a
    table ANALYZEd empty and loaded since says 0 in `reltuples`), else None, unknown; 0 only for a table with no pages
    (no rows, committed or not: exact, whatever the statistics say). Either statistic is capped by the most rows the
    table's pages can hold: after a TRUNCATE (`_truncate_vectors`) `n_live_tup` keeps the old table's count until the
    truncating backend's counts arrive, and a statistic read before a shrink outlives it. Both lag the table (an
    autoanalyze mid-load; each backend's counts reach `n_live_tup` at most once a second), so a positive estimate can
    be below the rows present: it is an estimate, and `approximate` says so."""
    if nbytes == 0:
        return 0
    # a heap page holds at most (block - 24 header bytes) / (24 tuple-header bytes + a 4-byte line pointer) tuples:
    # PostgreSQL's MaxHeapTuplesPerPage, 291 at 8 kB
    most = -(-nbytes // block) * ((block - 24) // 28)
    if reltuples > 0:
        return min(math.ceil(reltuples), most)
    if (live or 0) > 0:
        return min(int(live), most)
    return None


def _plain_walk(seeds: float, reached: int, ledger_records: float) -> bool:
    """Whether a walk known to reach `max(seeds, reached)` records of a ledger of about `ledger_records`
    (`pg_class.reltuples`; 0 when unknown, and then by key) joins plainly: from a quarter of the ledger
    (CASCADE_PLAIN_SHARE), where hash joins over `records` and `edges` are the cheaper walk."""
    return ledger_records > 0 and max(seeds, reached) * CASCADE_PLAIN_SHARE >= ledger_records


@contextmanager
def local_settings(conn, settings: Sequence[tuple[str, str]]):
    """`settings` (name, value) transaction-local for the statements the block sends, in one round trip with them: the
    settings and the statements go in one pipeline, with no transaction opened for them. Outside a transaction they
    are one implicit transaction, ended by the pipeline's one Sync (through a transaction-mode pooler too: one backend
    until the Sync), and the settings end with it, error or not; inside the caller's transaction they last until that
    ends. A transaction of its own costs what the statements sent one by one do: psycopg's block syncs on entering
    and leaving a pipeline (BEGIN, SET LOCAL, the statement and COMMIT were four round trips in a pipeline as without
    one, tests/test_round_trips.py). The block reads no rows: a fetch inside it sends a flush and waits, a round trip
    of its own; fetch after it. No savepoint either: inside the caller's transaction a statement that fails aborts that
    transaction, as any statement there does (the block's error is raised on leaving it), so a caller that must go on
    after a failure opens its own. In a pipeline the caller already holds, psycopg syncs on entering this one: what
    the caller queued before it commits on its own, without the settings."""
    with conn.pipeline():
        conn.execute(sql.SQL("SELECT {}").format(sql.SQL(", ").join(sql.SQL("set_config(%s, %s, true)") for _ in settings)),
                     [v for pair in settings for v in pair])
        yield


def rows_jit_off(conn, query, params) -> list:
    """A read's rows, with `jit` off for it: for a walk whose estimate is far too high, so a custom plan would be
    compiled (`_AUDIT_LINEAGE_SQL`, `verify.RECEIPT_WALK_SQL`). The setting and the statement in one round trip, no
    transaction opened (`local_settings`). Measured beside the statement alone (laptop, internal, medians of 400,
    `verify_receipt`'s walk of 2 inputs): 0.39 to 0.42 ms, where a transaction of its own (BEGIN, SET LOCAL, the walk,
    COMMIT in a pipeline) took 1.10, as much as the four sent one by one. Were the two ever split, the statement would
    be compiled, nothing else: the rows are the same."""
    with local_settings(conn, (("jit", "off"),)):
        cur = conn.execute(query, params)
    return cur.fetchall()


class _StatusCascade:
    """One status cascade's walks and writes (`Ledger._cascade`, M5-45), on one of two paths.

    Small: a walk that finds at most CASCADE_BATCH + 1 records and, in the same statement, changes them only when it
    found no more than CASCADE_BATCH (the gate is in the statement: changing a batch of a larger set here would leave
    those rows out of `done`). The changed rows stay in the client, at most about CASCADE_BATCH of them.

    Large, once a walk finds more (or the small path's rows pass CASCADE_BATCH): `todo` and `done`, temporary tables
    created here (`ON COMMIT DROP`, and dropped by `close`, so a second large cascade in the caller's transaction
    creates its own; never `IF NOT EXISTS`, which could reuse one without this transaction's `ON COMMIT DROP`). Each
    pass's walk inserts what it finds into `todo`, and its rows are changed by block range (a TID range
    scan, then probes of `records_pkey`), each batch inserting what it changed into `done` and returning its counts by
    kind and, until the client holds IMPACT_IDS, its rows. `todo` is truncated before each later pass, so its blocks are
    that pass's rows. The queue, the answers, the askers and `link`'s IDs are statements over `done`.

    The walks read `edges` and `records` by key (`_CASCADE_WALK_SQL`), so a cascade costs what it reaches, not the
    ledger's size; the large path's joins plainly once the cascade is known to be a quarter of the ledger (`_plain`)."""

    def __init__(self, led: "Ledger", seed_sql: str, params: dict, new_status: str, reason: str,
                 from_statuses: tuple[str, ...], progress: _CascadeProgress, seeds: int = 0,
                 ledger_records: float = 0) -> None:
        self.led, self.conn, self.progress = led, led.conn, progress
        self.op = progress.op
        self.seed = sql.SQL(seed_sql)  # built by the ledger's own methods; every value in it is a bound parameter
        self.walk_sql = sql.SQL(_CASCADE_WALK_SQL).format(seed=self.seed)
        # How many seeds there are and about how many records the ledger holds (`pg_class.reltuples`; 0 when unknown):
        # what `_plain` decides from.
        self.seeds, self.ledger_records = seeds, ledger_records
        # The seed's own parameter names beside these: none of theirs begins with `_cascade` (the paths' own).
        self.args = {**params, "new_status": new_status, "reason": reason, "from_statuses": list(from_statuses)}
        self.reason = reason
        self.todo, self.done = sql.Identifier(_stage("cascade_todo")), sql.Identifier(_stage("cascade_done"))
        self.large = False
        self.rows: list[tuple[str, str]] = []  # the small path's changed rows, in change order
        self.asked_by: set[str] = set()  # the small path's: who asked the answers it changed (no statement of its own)
        self.records: list[tuple[str, str]] = []  # the first IMPACT_IDS changed, in change order
        self.count = 0
        self.by_kind: Counter = Counter()

    def _changed(self, rows) -> None:
        """Rows this cascade changed: counted, and listed until the cap."""
        for r in rows:
            self.by_kind[r[1]] += 1
        self.count += len(rows)
        self.records += rows[:max(0, IMPACT_IDS - len(self.records))]

    def walk(self, passes: int) -> int:
        """One pass, in a fresh snapshot: what it changed."""
        return self._large_pass(passes) if self.large else self._small_pass(passes)

    def _small_pass(self, passes: int) -> int:
        found = self.conn.execute(sql.SQL(
            """WITH RECURSIVE downstream(id) AS ({walk}),
               found AS (SELECT r.id, r.kind, r.asker
                         FROM downstream d
                         CROSS JOIN LATERAL (SELECT r.id, r.kind,
                                                    CASE WHEN r.kind = 'answer' THEN r.meta->>'asked_by' END AS asker
                                             FROM records r
                                             WHERE r.id = d.id AND r.status = ANY(%(from_statuses)s) OFFSET 0) r
                         LIMIT %(probe)s),
               first AS (UPDATE records r SET status = %(new_status)s, status_reason = %(reason)s,
                                               status_changed_at = now()
                         WHERE r.id = ANY(ARRAY(SELECT id FROM found)) AND r.status = ANY(%(from_statuses)s)
                           AND (SELECT count(*) FROM found) <= %(batch)s
                         RETURNING r.id)
               SELECT f.id, f.kind, f.asker, u.id IS NOT NULL AS changed FROM found f LEFT JOIN first u ON u.id = f.id"""
        ).format(walk=self.walk_sql), {**self.args, "probe": CASCADE_BATCH + 1, "batch": CASCADE_BATCH}).fetchall()
        if len(found) > CASCADE_BATCH:  # the gate held: nothing changed; the large path walks it whole
            self._go_large()
            return self._large_pass(passes)
        changed = [(r["id"], r["kind"]) for r in found if r["changed"]]
        self.asked_by |= {r["asker"] for r in found if r["changed"] and r["asker"] is not None}
        rest = [r["id"] for r in found if not r["changed"]]  # changed by another transaction since the walk's snapshot
        if found:
            self.progress.report(len(self.rows) + len(changed), passes, len(rest))
            self.led._check_ceiling()
        if rest:
            again = self.conn.execute(
                """UPDATE records r SET status = %(new_status)s, status_reason = %(reason)s, status_changed_at = now()
                   WHERE r.id = ANY(%(_cascade_rest)s) AND r.status = ANY(%(from_statuses)s)
                   RETURNING r.id, r.kind, CASE WHEN r.kind = 'answer' THEN r.meta->>'asked_by' END AS asker""",
                {**self.args, "_cascade_rest": rest}).fetchall()
            changed += [(r["id"], r["kind"]) for r in again]
            self.asked_by |= {r["asker"] for r in again if r["asker"] is not None}
            self.progress.report(len(self.rows) + len(changed), passes)
            self.led._check_ceiling()
        self.rows += changed
        self._changed(changed)
        if len(self.rows) > CASCADE_BATCH:  # passes adding up past a batch: the rest of the cascade is the large path's
            self._go_large()
        return len(changed)

    def _go_large(self) -> None:
        # Admitted here, in the pass whose probe (or whose small passes adding up) first found it large, before its
        # temporary tables: a refusal rolls back whatever earlier small passes changed with the rest (M5-49). Once
        # large it stays large, so a later pass takes no second slot (the statement is re-entrant all the same).
        self.led._admit_large(self.op)
        self.conn.execute(sql.SQL(
            """CREATE TEMP TABLE {todo} (id text NOT NULL, kind text NOT NULL) ON COMMIT DROP;
               CREATE TEMP TABLE {done} (id text NOT NULL, kind text NOT NULL) ON COMMIT DROP"""
        ).format(todo=self.todo, done=self.done))
        if self.rows:  # what earlier small passes changed (at most about CASCADE_BATCH)
            self.conn.execute(sql.SQL("INSERT INTO {} (id, kind) SELECT * FROM unnest(%s::text[], %s::text[])").format(
                self.done), ([i for i, _ in self.rows], [k for _, k in self.rows]))
        self.rows = []
        self.large = True
        self.todo_used = False

    def _plain(self) -> bool:
        """Whether the large path's next walk joins plainly (`_CASCADE_WALK_PLAIN_SQL`): the cascade is known to reach a
        quarter of the ledger's records or more, by its seeds or by what it has changed so far. By key otherwise: a
        walk then costs what it finds, at most about three times the hash joins' on a cascade that turns out to reach
        the whole ledger from few seeds (its first walk; the next knows)."""
        return _plain_walk(self.seeds, self.count, self.ledger_records)

    def _blocks(self) -> int:
        return self.conn.execute(
            "SELECT pg_relation_size(quote_ident(%s)::regclass) / current_setting('block_size')::bigint AS n",
            (_stage("cascade_todo"),)).fetchone()["n"]

    def _large_pass(self, passes: int) -> int:
        # `todo` holds this pass's rows only: truncated before each later pass (in place, as the table was created in
        # this transaction: no catalogue row written), so its blocks from the first are this pass's. Appended instead,
        # the free space map can put a later pass's rows in the gaps of the earlier blocks, where its batches never
        # look (Fable's read of #204: shorter rows left active while the cascade settled).
        if self.todo_used:
            self.conn.execute(sql.SQL("TRUNCATE {}").format(self.todo))
        first = 0
        if self._plain():
            walk = sql.SQL(
                """WITH RECURSIVE downstream(id) AS ({walk})
                   INSERT INTO {todo} (id, kind)
                   SELECT r.id, r.kind FROM records r JOIN downstream d ON r.id = d.id
                   WHERE r.status = ANY(%(from_statuses)s)"""
            ).format(walk=sql.SQL(_CASCADE_WALK_PLAIN_SQL).format(seed=self.seed), todo=self.todo)
        else:
            walk = sql.SQL(
                """WITH RECURSIVE downstream(id) AS ({walk})
                   INSERT INTO {todo} (id, kind)
                   SELECT r.id, r.kind
                   FROM downstream d
                   CROSS JOIN LATERAL (SELECT r.id, r.kind FROM records r
                                       WHERE r.id = d.id AND r.status = ANY(%(from_statuses)s) OFFSET 0) r"""
            ).format(walk=self.walk_sql, todo=self.todo)
        inserted = self.conn.execute(walk, self.args).rowcount
        self.todo_used = True
        self.led._check_ceiling()
        if not inserted:
            return 0
        last = self._blocks()
        step = max(1, (last - first) * CASCADE_BATCH // inserted)  # blocks a batch: about CASCADE_BATCH rows
        changed = 0
        for lo in range(first, last, step):
            rows = self.conn.execute(sql.SQL(
                """WITH u AS (UPDATE records r SET status = %(new_status)s, status_reason = %(reason)s,
                                                    status_changed_at = now()
                              WHERE r.id = ANY(ARRAY(SELECT t.id FROM {todo} t
                                                     WHERE t.ctid >= %(lo)s::tid AND t.ctid < %(hi)s::tid))
                                AND r.status = ANY(%(from_statuses)s)
                              RETURNING r.id, r.kind),
                        d AS (INSERT INTO {done} (id, kind) SELECT id, kind FROM u)
                   SELECT * FROM (SELECT id, kind, NULL::bigint AS n FROM u LIMIT %(want)s) listed
                   UNION ALL
                   SELECT NULL, kind, count(*) FROM u GROUP BY kind"""
            ).format(todo=self.todo, done=self.done),
                {**self.args, "lo": f"({lo},0)", "hi": f"({lo + step},0)",
                 "want": IMPACT_IDS - len(self.records)}).fetchall()
            self.records += [(r["id"], r["kind"]) for r in rows if r["n"] is None]
            for r in rows:
                if r["n"] is not None:
                    self.by_kind[r["kind"]] += r["n"]
                    self.count += r["n"]
                    changed += r["n"]
            self.progress.report(self.count, passes, inserted - changed)
            self.led._check_ceiling()
        return changed

    def ids_of(self, kind: str) -> list[str]:
        """The changed records of one kind (`link`'s: the seeds' kind, so few)."""
        if not self.large:
            return [i for i, k in self.rows if k == kind]
        return [r["id"] for r in self.conn.execute(
            sql.SQL("SELECT id FROM {} WHERE kind = %s").format(self.done), (kind,))]

    def enqueue_rederive(self) -> None:
        """Queue the changed descendants (not the seeds, told by the seed query: never sent to the client) that are
        rebuildable and still have an active input, judged now, after every update."""
        if not self.large:
            self.conn.execute(sql.SQL(
                """INSERT INTO rederive_queue (record_id, reason)
                   SELECT r.id, %(reason)s FROM records r
                   WHERE r.id = ANY(%(_cascade_changed)s) AND r.kind NOT IN ('source', 'part', 'embedding', 'answer')
                     AND NOT EXISTS (SELECT 1 FROM ({seed}) s(id) WHERE s.id = r.id)
                     AND EXISTS (SELECT 1 FROM edges ed JOIN records p ON p.id = ed.parent
                                 WHERE ed.child = r.id AND p.status = 'active')
                   ON CONFLICT (record_id) DO NOTHING""").format(seed=self.seed),
                {**self.args, "_cascade_changed": [i for i, _ in self.rows]})
            return
        # Filtered on the kind before anything is joined (a fan-out of chunks and embeddings reads only its chunks),
        # after ANALYZE, so the plan is sized from what `done` holds.
        self.conn.execute(sql.SQL("ANALYZE {}").format(self.done))
        self.conn.execute(sql.SQL(
            """INSERT INTO rederive_queue (record_id, reason)
               SELECT d.id, %(reason)s FROM {done} d
               WHERE d.kind NOT IN ('source', 'part', 'embedding', 'answer')
                 AND NOT EXISTS (SELECT 1 FROM ({seed}) s(id) WHERE s.id = d.id)
                 AND EXISTS (SELECT 1 FROM edges ed JOIN records p ON p.id = ed.parent
                             WHERE ed.child = d.id AND p.status = 'active')
               ON CONFLICT (record_id) DO NOTHING""").format(done=self.done, seed=self.seed), self.args)

    def answers(self) -> tuple[list[str], int | None]:
        """The event's answers (the first 1,000 by ID) and how many people asked all of them, when it reached any."""
        if not self.by_kind["answer"]:
            return [], None
        if not self.large:
            return sorted(i for i, k in self.rows if k == "answer")[:1000], len(self.asked_by)
        first = [r["id"] for r in self.conn.execute(sql.SQL(
            """SELECT id FROM {} WHERE kind = 'answer' ORDER BY id COLLATE "C" LIMIT 1000""").format(self.done))]
        n = self.conn.execute(sql.SQL(
            """SELECT count(DISTINCT meta->>'asked_by') AS n FROM records
               WHERE id IN (SELECT id FROM {} WHERE kind = 'answer')""").format(self.done)).fetchone()["n"]
        return first, n

    def close(self) -> None:
        if self.large:
            self.conn.execute(sql.SQL("DROP TABLE {}, {}").format(self.todo, self.done))


@dataclass
class ErasureCertificate:
    """What an erasure removed. Two forms (ADR-0019): the operator's (`to_dict()`), which names who asked the
    answers built on the erased data so they can be told; and the data subject's (`to_dict(for_subject=True)`),
    which names no one else: the answers' count and dates, the erased URI's keyed hash, the holds' IDs."""

    erased_at: str
    reason: str
    scope: dict
    committed: bool
    records: list[tuple[str, str]]  # (id, kind)
    answers: list[dict]  # answers already given from the erased data: id, asked_by, answered_at
    compacted: bool
    # Records kept because a legal hold covers them or a retention requirement retains them (ADR-0026): id, kind, the
    # holds (id, matter, reason) and the requirements (id, authority, until).
    held: list[dict] = field(default_factory=list)
    seconds: float | None = None  # how long the erasure's transaction took (metrics, roadmap M1-10)
    uri_hash: str | None = None  # the erased URI's keyed hash, as the erase event logged it (the subject's form)
    # The certificate's ID (a random UUID), in both forms and in the erase event (`certificate`): how a copy is matched
    # to the event, and how a catalog's erasure run names it (the OpenLineage export, roadmap M3-08). Empty for a
    # certificate from before 0.6, whose form carried none.
    id: str = ""
    # A completion lists the records of its held-back erasure that another erasure erased first (M5-25); what this
    # erasure's own transaction erased is then counted here, so `counts` and the metrics count no record twice (FF-2).
    erased_by_kind: dict | None = None
    # An erasure that found nothing left of what an earlier one erased points at it (M5-47): that erasure's event ID,
    # certificate ID, time, count and records by kind, read from its erase event (the certificate itself isn't kept).
    # A retry after a reply that was lost (a 503 after the commit) gets this in place of nothing.
    already_erased: dict | None = None
    # The ledger that erased (GA-2): its schema and its ID (`settings.ledger_id`, a random UUID from migration 0034,
    # which a backup carries). A record's ID is its content, so the same document through the same pipeline has the
    # same IDs in every ledger: this, not the records, tells a replay whose certificate it is. None for a certificate
    # from before it was named (it still verifies and replays, judged by its records as before).
    ledger: dict | None = None

    @property
    def by_kind(self) -> Counter:
        if self.erased_by_kind is not None:
            return Counter(self.erased_by_kind)
        return Counter(kind for _, kind in self.records)

    def to_dict(self, for_subject: bool = False) -> dict:
        body = {**({"id": self.id} if self.id else {}),
                "erased_at": self.erased_at, "reason": self.reason, "scope": self.scope, "committed": self.committed,
                "compacted": self.compacted, "counts": dict(self.by_kind),
                "records": [{"id": rid, "kind": kind} for rid, kind in self.records], "answers": self.answers,
                "held": self.held,
                # in the digested body (verify.py's _digest_ok): added after it, a saved copy wouldn't verify
                "seconds": None if self.seconds is None else round(self.seconds, 6)}
        if self.already_erased is not None:  # in the digest, as every key is; names no third party: both forms
            body["already_erased"] = self.already_erased
        if self.ledger is not None:  # in the digest; both forms: the subject's needs it to be replayed too
            body["ledger"] = self.ledger
        if self.erased_by_kind is not None and len(self.records) > sum(self.by_kind.values()):
            body["erased_before"] = len(self.records) - sum(self.by_kind.values())  # listed, erased by an earlier erasure
        if for_subject:  # nothing in it names a third party: not who asked, not the matter or a URI
            del body["seconds"]  # the server's measurement, not the subject's business: the operator's form only
            scope = {k: v for k, v in self.scope.items() if k != "uri"}
            body |= {"for_subject": True, "scope": scope | ({"uri_hash": self.uri_hash} if "uri" in self.scope else {}),
                     "answers": {"count": len(self.answers),
                                 "answered_at": sorted(a["answered_at"] for a in self.answers if a.get("answered_at"))},
                     "held": [{"id": h["id"], "kind": h["kind"], "holds": [x["id"] for x in h["holds"]],
                               # the ground for keeping it (Art. 17(3)(b)) names no third party: kept whole
                               "retention": h.get("retention", [])} for h in self.held]}
        # A digest of the certificate's contents, so a copy handed to a data subject can be checked later.
        body["digest"] = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
        return body


def _validity_where(policy: Policy, alias: str, params: dict) -> list[str]:
    """The policy's validity windows over the records aliased `alias`: none with include_expired."""
    if policy.include_expired:
        return []
    # One clock (M1-22, issue hunt H-010): without as_of, validity is judged by the database's now(),
    # the clock every status time is stamped with, never this process's.
    at = "%(as_of)s" if policy.as_of is not None else "now()"
    if policy.as_of is not None:
        params["as_of"] = policy.as_of
    return [f"({alias}.valid_from IS NULL OR {alias}.valid_from <= {at})",
            f"({alias}.valid_to IS NULL OR {alias}.valid_to > {at})"]


def _label_where(policy: Policy, alias: str, params: dict, prefilter: bool = False, indexable: bool = True) -> list[str]:
    """The policy's label, validity and access filters over the records aliased `alias`."""
    where = [f"{alias}.trust >= %(min_trust)s"]
    params["min_trust"] = TRUST_LEVELS[policy.min_trust]
    if policy.commercial_use:
        where.append(f"{alias}.license_rank <= %(max_rank)s")
        params["max_rank"] = COMMERCIAL_MAX_RANK
    if not policy.allow_pii:
        where.append(f"NOT {alias}.pii")
    if not policy.allow_ai_generated:
        where.append(f"NOT {alias}.ai_generated")
    if not policy.allow_unknown_provenance:
        where.append(f"NOT {alias}.unknown_provenance")
    where += _validity_where(policy, alias, params)
    if policy.destination:
        params["destinations"] = destinations(policy.destination)
        where.append(f"NOT EXISTS (SELECT 1 FROM jsonb_array_elements({alias}.egress) c "
                     f"WHERE NOT (c ?| %(destinations)s::text[]))")
    return where + _acl_where(policy, alias, params, prefilter, indexable)


def _active_where(policy: Policy, alias: str, params: dict) -> str:
    """The record is active: now, or (point in time) at `policy.as_of`, from its status history. A record
    with no history has had its current status since it was written; one whose first change is after
    as_of had that change's old status."""
    if not policy.point_in_time:
        return f"{alias}.status = 'active'"
    if policy.as_of is None:
        raise ReceiptError("point_in_time needs as_of: the moment to replay")
    params["as_of"] = policy.as_of
    return f"""({alias}.created_at <= %(as_of)s AND coalesce(
        (SELECT h.new_status FROM status_history h WHERE h.record_id = {alias}.id AND h.at <= %(as_of)s
         ORDER BY h.at DESC, h.seq DESC LIMIT 1),
        (SELECT h.old_status FROM status_history h WHERE h.record_id = {alias}.id ORDER BY h.at, h.seq LIMIT 1),
        {alias}.status) = 'active')"""


def _search_where(policy: Policy, meta: dict | None, params: dict, prefilter: bool = False) -> list[str]:
    """Search filters over an embedding `e` (whose labels are inherited) and the passage `p` it embeds.
    Shared by vector and keyword search, so both apply exactly the same policy."""
    return ([_active_where(policy, "e", params)] + _passage_where(policy, meta, params)
            + _label_where(policy, "e", params, prefilter))


def _passage_where(policy: Policy, meta: dict | None, params: dict) -> list[str]:
    """`_search_where`'s filters on the passage `p`: its status, kind and `meta`."""
    where = [_active_where(policy, "p", params)]
    if policy.kinds:
        where.append("p.kind = ANY(%(kinds)s)")
        params["kinds"] = list(policy.kinds)
    if meta:
        where.append("p.meta @> %(meta)s::jsonb AND p.meta <> '{}'::jsonb")  # the second: records_meta_idx is partial
        params["meta"] = json.dumps(meta)
    return where


# The rows the caller's access matches that a filter-first search examines when validity windows filter them
# (`Ledger._filter_first`): no index serves the windows, so they are checked on each row the access index finds, at
# about 0.5-1.3 us a row (the reviews of 2026-12-03, 400k vectors: a caller with 100,000 matching and 2,565 valid got
# recall 1.0 filter-first, the index 0.08-0.77); past this many the caller takes the index, as one who reads much.
SELECTIVE_EXAMINE_ROWS = 250_000
# The count (`_selectivity_count`) examines at most this many times its cap: enough to settle a caller who reads
# much, or few, at about the cost it had without the windows; a caller it can't settle (fewer valid than the cap
# among them) is settled by the filter-first search itself, which examines up to SELECTIVE_EXAMINE_ROWS.
SELECTIVE_EXAMINE = 4


def _selectivity_count(policy: Policy, model: str, meta: dict | None, cap: int | None = None) -> tuple[str, dict]:
    """The statement `Ledger._few_readable` counts with: the embeddings of `model` that pass the caller's
    access, label and validity filters, up to `cap` (the filter-first threshold; SELECTIVE_ROWS by default). Only a
    `kinds` or `meta` filter is on the passage, so only then are the edge and the passage joined (M5-32); without them
    the count reads `records e` alone, dropping the passage's status and the edge's existence: a superset of the
    joined count's rows.

    Validity windows count (GH-17 review): a caller whose readable rows are mostly expired is seen as reading few, and
    searched filter-first, instead of through an index scan that filters them out and comes back short. They are a
    filter on the rows the access index finds, so the count stops at `cap` valid rows or SELECTIVE_EXAMINE x `cap`
    examined, whichever comes first; a count under `cap` that stopped at the second is settled by the filter-first
    search itself (`Ledger._filter_first`), which examines up to SELECTIVE_EXAMINE_ROWS and sends a caller past
    them, or with `cap` valid among them, to the index."""
    estimate = dataclasses.replace(policy, point_in_time=False)
    params: dict = {"model": model, "cap": SELECTIVE_ROWS if cap is None else cap}
    unwindowed = dataclasses.replace(estimate, include_expired=True)
    if estimate.kinds or meta:
        where = _search_where(unwindowed, meta, params, prefilter=True)
        source = "records e JOIN edges ed ON ed.child = e.id JOIN records p ON p.id = ed.parent"
    else:
        where = [_active_where(unwindowed, "e", params)] + _label_where(unwindowed, "e", params, prefilter=True)
        source = "records e"
    validity = _validity_where(estimate, "e", params)
    rows = f"""SELECT {"(" + " AND ".join(validity) + ") AS valid" if validity else "1"} FROM {source}
               WHERE e.kind = 'embedding' AND e.embedding_model = %(model)s AND {' AND '.join(where)}"""
    if not validity:
        return f"SELECT count(*) AS n FROM ({rows} LIMIT %(cap)s) s", params
    params["examine"] = SELECTIVE_EXAMINE * params["cap"]
    return (f"""SELECT count(*) AS n FROM (
                    SELECT 1 FROM ({rows} LIMIT %(examine)s) i WHERE i.valid LIMIT %(cap)s) s""", params)


# The change feed's default (`GET /v1/events`, webhooks, `receipt events`), and the SIEM export's `lifecycle` category:
# the operations that change what may be served, and `feed_fork` (migration 0033), in it from 1.0.0 (FZ-12): after a
# restore that lost history, a consumer holding events from the lost stretch learns of it from the fork's event (its
# `lost_from_id`), which a cursor from that stretch resumes in front of.
LIFECYCLE_OPS = ("retract", "retract_ids", "retract_parts", "supersede", "supersede_ids", "supersede_parts",
                 "mark_stale", "erase", "quarantine", "release", "relabel", "cutover", "restore",
                 "egress_violation", "reanswer", "feed_fork")

# A request the server refused (401, 403), as an event: in the audit log and the SIEM export, not the change feed.
ACCESS_DENIED = "access_denied"

EXPLAIN_MAX_LINES = 5000
ANCESTRY_MAX_EDGES = 20_000  # explain and lineage stop walking a derivation graph past this many edges
DESCENDANTS_MAX = 100_000  # descendants stops walking past this many records
# A cascade repeats its walk until a fresh snapshot finds no new descendant (children committed meanwhile); after
# this many passes it gives up and rolls back (CascadeContentionError) rather than stop with some left (M2-05).
CASCADE_PASSES = 20
RELABEL_ONE_BY_ONE = 10  # a relabel of more sources than this (a prefix's) writes their labels in bulk
# Records a cascade changes per statement: progress is reported between batches. Also the large floor (M5-49): a
# cascade (retract, supersede, quarantine, mark_stale, erase, relabel) of more records than this takes a database-wide
# slot (RECEIPTDB_CASCADE_SLOTS, `Ledger._admit_large`) or is refused; at or under it, none.
CASCADE_BATCH = 20_000
WATERMARK_RECHECK = 1.5  # seconds before a watermark difference is believed (M5-55)
# The ledgers (host, port, database, schema) this process has checked against their key store since it started, or
# since the server's incarnation watch last saw a new database incarnation (M5-55, GC-4): until then a sealed ledger's
# search answers 503, as during a rebuild.
_WATERMARK_CHECKED: set[tuple] = set()
# The longest the inline check (a search's, a tenant readiness's) waits on the key store, for a connection and its
# statement, before it reads as not ready: the readiness route's own budget, not the key-store pool's 30 s (M5-57).
WATERMARK_CHECK_WAIT = 2.0
_WATERMARK_WARNED: dict[tuple, float] = {}  # the inline check's last warning per ledger (monotonic), one a minute
# How often each ledger's check was forgotten (`_forget_watermark_check`): a check read before a forget is never added
# after it (Fable on F2 B: a stale re-add would hide a rolled-back erasure's destroyed key from this process).
_WATERMARK_FORGOTTEN: dict[tuple, int] = {}
# How often every ledger's check was forgotten at once (`forget_watermark_checks`: a new database incarnation or a
# PostgreSQL that started again, GC-4), so a check in flight then, of a ledger not yet checked, isn't added after it
# either.
_WATERMARK_EPOCH = 0
# Held by each forget and by `_remember_watermark_check`'s comparison and add: the watch's thread forgets while request
# threads remember, and a forget landing between the two would leave a check from before it standing (GC-4).
_WATERMARK_LOCK = threading.Lock()


def _forget_watermark_check(key: tuple) -> None:
    with _WATERMARK_LOCK:
        _WATERMARK_FORGOTTEN[key] = _WATERMARK_FORGOTTEN.get(key, 0) + 1
        _WATERMARK_CHECKED.discard(key)


def forget_watermark_checks() -> None:
    """Forget every ledger's check (M5-55): the server's incarnation watch, on a new database incarnation or a
    PostgreSQL that has started again since its last read (GC-4). A restore that carried unlogged data (a clean-stop
    file copy, a dump with unlogged tables) brings back a search copy and a watermark from before erasures the key
    store has since made; the next request checks again (two reads per ledger) instead of serving that copy until the
    process restarts. A copy of the incarnation the server last saw carries the same marker, but putting a file copy
    in place takes a PostgreSQL start, which the watch sees as well."""
    global _WATERMARK_EPOCH
    with _WATERMARK_LOCK:
        _WATERMARK_EPOCH += 1
        _WATERMARK_CHECKED.clear()


def _watermark_forgets(key: tuple) -> tuple[int, int]:
    """What `_remember_watermark_check` compares: the ledger's forgets and every ledger's, as read before a check."""
    return _WATERMARK_FORGOTTEN.get(key, 0), _WATERMARK_EPOCH


def _remember_watermark_check(key: tuple, forgotten: tuple[int, int]) -> None:
    """Record the check, unless the ledger's check was forgotten since the caller read `forgotten`
    (`_watermark_forgets`)."""
    with _WATERMARK_LOCK:  # the comparison and the add as one step: a forget between them would be undone
        if _watermark_forgets(key) == forgotten:
            _WATERMARK_CHECKED.add(key)
# The IDs a status cascade's Impact lists, and /v1/retract's response with it: the counts are always whole (M5-45).
IMPACT_IDS = 10_000
COMPLETION_BATCH = 1_000  # held records a deferred erasure's completion erases per committed transaction (AY-8)
CASCADE_PROGRESS_EVERY = 10.0  # seconds between a long cascade's progress log lines
_DF_SAMPLE_ROWS = 100_000  # above this many records, document frequencies are estimated from a sample
_DIM_CACHE: dict[tuple[str, str], int] = {}  # (schema, model) -> vector dimension: fixed by a model's first vector
_SCREEN_SLOTS: dict[int, threading.BoundedSemaphore] = {}  # RECEIPTDB_SCAN_CONCURRENCY -> the process's slots (CI-2)
_SCREEN_SLOTS_LOCK = threading.Lock()


def _screen_slots(n: int) -> threading.BoundedSemaphore:
    """The process-wide slots a batch's screens take, `n` of them: the setting caps the calls in flight across every
    batch at once, as a hosted scanner's per-key rate limit counts them, not per batch (CI-2)."""
    with _SCREEN_SLOTS_LOCK:
        return _SCREEN_SLOTS.setdefault(n, threading.BoundedSemaphore(n))


_INLINE_SLOTS: dict[int, threading.BoundedSemaphore] = {}  # RECEIPTDB_RELABEL_INLINE_SLOTS -> the process's slots (M5-49)


def _inline_slots(n: int) -> threading.BoundedSemaphore:
    """The process-wide slots for relabels labelled in memory over CASCADE_BATCH descendants, `n` of them: the memory
    they hold is the process's, so the bound is too (M5-49). Taken without waiting; none free, the staged path."""
    with _SCREEN_SLOTS_LOCK:
        return _INLINE_SLOTS.setdefault(n, threading.BoundedSemaphore(n))


def _inline_bound() -> int:
    """The most descendants a relabel labels in memory (RECEIPTDB_RELABEL_INLINE, at least CASCADE_BATCH's 20,000): a
    relabel over it keeps its walk and its locks in the database and recomputes the labels by level in batches of
    CASCADE_BATCH (M5-31). Over CASCADE_BATCH it needs an inline slot too (M5-49)."""
    return config.get("RECEIPTDB_RELABEL_INLINE")


# The database-wide slots of the large cascades (M5-49): transaction-scoped advisory locks keyed by this class and the
# slot's number, so a crashed backend's go with it and a transaction-mode pooler's backend keeps none past the
# transaction. One statement: the slot this backend already holds (re-entrant: a second large cascade in one
# transaction takes no second slot, whatever freed meanwhile), else the first free one, else None; never a wait.
CASCADE_SLOT_KEY = "receiptdb:cascade_slot"
CASCADE_SLOT_SQL = """SELECT COALESCE(
    (SELECT l.objid::int FROM pg_locks l WHERE l.locktype = 'advisory' AND l.objsubid = 2 AND l.granted
        AND l.classid = (hashtext('receiptdb:cascade_slot')::bigint & 4294967295) AND l.pid = pg_backend_pid() LIMIT 1),
    (SELECT s FROM generate_series(0, %(n)s - 1) s
      WHERE pg_try_advisory_xact_lock(hashtext('receiptdb:cascade_slot'), s) LIMIT 1)) AS s"""
# The holders, read on a refusal and by `/v1/status`: how many backends hold a slot, the highest slot held (at or over
# this process's setting: another is configured with more), and the youngest holder's age (its transaction's, from
# pg_stat_activity: NULL where the role may not see it).
CASCADE_HOLDERS_SQL = """SELECT count(DISTINCT l.pid) AS held, max(l.objid::int) AS highest,
                                extract(epoch FROM clock_timestamp() - max(a.xact_start)) AS youngest
                         FROM pg_locks l LEFT JOIN pg_stat_activity a ON a.pid = l.pid
                         WHERE l.locktype = 'advisory' AND l.objsubid = 2 AND l.granted
                           AND l.classid = (hashtext('receiptdb:cascade_slot')::bigint & 4294967295)"""
_MISMATCH_WARNED = [0.0]  # when this process last warned that another holds a slot over its setting


def _warn_mismatch(highest: int | None, n: int) -> None:
    """A held slot at or over this process's setting: another process is configured with more. Logged once a minute."""
    if highest is None or highest < n or time.monotonic() - _MISMATCH_WARNED[0] < 60:
        return
    _MISMATCH_WARNED[0] = time.monotonic()
    log.warning("another process is configured with more cascade slots (slot %d held; RECEIPTDB_CASCADE_SLOTS=%d "
                "here): the deployment's bound is the largest setting; set it the same everywhere", highest, n)


def _retry_after(age: float | None) -> int:
    """A refused large cascade's `Retry-After` (M5-49): the youngest holder's age, an estimate of a slot's turn that
    grows with long holders, clamped to 5 to 60 s, jittered ±20% so callers refused together don't come back together
    (and clamped again); 30 s where the role can't see the holders' transactions."""
    base = 30.0 if age is None else min(60.0, max(5.0, float(age)))
    return int(min(60, max(5, round(base * random.uniform(0.8, 1.2)))))


def _count_key_store_unavailable() -> None:
    """`receiptdb_key_store_unavailable_total`: erasures this process failed because a separate key store didn't answer
    (M5-09 F2 B), the signal the pending destructions' gauges were."""
    try:
        from .metrics import KEY_STORE_UNAVAILABLE  # prometheus_client is the server's dependency, not the library's
    except ImportError:
        return
    KEY_STORE_UNAVAILABLE.inc()


def _count_admission(op: str, outcome: str) -> None:
    """`receiptdb_cascade_admission_total{op, outcome}`: admitted, refused; a relabel's inline or staged (M5-49)."""
    try:
        from .metrics import CASCADE_ADMISSION  # prometheus_client is the server's dependency, not the library's
    except ImportError:
        return
    CASCADE_ADMISSION.labels(op, outcome).inc()


def _cursor_id(cursor: int) -> int:
    """A cursor as `receiptdb_feed_after`'s bigint. One out of its range names no event and no fork, so it pages from
    the oldest event, as any cursor naming no event does (psycopg would send it as numeric, which matches no function)."""
    return cursor if -2**63 <= cursor < 2**63 else 0


# Whether the connection's schema has `receiptdb_feed_after` (migration 0033): a column in the query that reads a
# cursor, so a schema the background conversion hasn't reached yet costs no extra round trip (M5-10).
FEED_AFTER_KNOWN = "to_regprocedure(quote_ident(current_schema()) || '.receiptdb_feed_after(bigint)') IS NOT NULL"
# Whether the Enterprise event chain is installed in this ledger's schema (named: the search path also holds public).
CHAINED_SQL = "SELECT to_regclass(format('%I.ee_event_chain', current_schema())) IS NOT NULL AS c"
# A stored value that is already a hash, in the 0.3.x form or the keyed one (receiptdb.hashing).
# The live retention requirements that keep the record aliased `r` now (ADR-0026): its kind, within the period.
RETAINED_SQL = ("SELECT q.id FROM retention_requirements q WHERE q.retired_at IS NULL AND q.kind = r.kind "
                "AND r.created_at + make_interval(days => q.keep_days) > now()")


# What keeps the record aliased `r` out of erasure now: the unreleased holds covering it, the live requirements retaining it.
DSR_KEPT_COLUMNS = (f"""ARRAY(SELECT h.id FROM holds h WHERE h.released_at IS NULL
                              AND (h.uri = ANY(r.origins) OR h.subject = ANY(r.subjects)) ORDER BY h.id) AS holds,
                        ARRAY({RETAINED_SQL} ORDER BY q.id) AS retained""")
# An erasure's walks (`Ledger._erase`), as a status cascade's (`_CASCADE_WALK_SQL`): each child read from `edges` by its
# parent and each record from `records` by its key. Joined plainly, PostgreSQL's estimate of the walk (about ten times
# its first step times the fan-out, whatever the graph) made the probe and each pass's decision hash all of `records`
# and compile (JIT): at 411,000 records a decision for 30 answers read every record, 0.3 s where it now takes 2 ms,
# and the erasure cost the table's size, not what it reached (`_erase_seed` turns `jit` off). The probe that tells a large
# erasure is by key always (it stops at CASCADE_BATCH + 1); the decision (`_erase_decide`) locks each record in its
# lookup, and joins plainly once the erasure is known to reach a quarter of the ledger (`_plain_walk`). `{seed}`: the
# erasure's own seed query, every value in it bound.
_ERASE_PROBE_SQL = "WITH RECURSIVE downstream(id) AS (" + _CASCADE_WALK_SQL + """)
    SELECT count(*) AS n FROM (SELECT 1 FROM downstream d
                               CROSS JOIN LATERAL (SELECT 1 FROM records r
                                                   WHERE r.id = d.id AND r.status <> 'erased' OFFSET 0) r
                               LIMIT %(_probe)s) found"""
_ERASE_DECIDE_SQL = "WITH RECURSIVE downstream(id) AS (" + _CASCADE_WALK_SQL + """)
    SELECT r.id, r.kind, r.status, r.meta, r.uri, r.subjects, r.origins, r.content_hash, r.created_at,
           """ + DSR_KEPT_COLUMNS + """
    FROM downstream d
    CROSS JOIN LATERAL (SELECT r.id, r.kind, r.status, r.meta, r.uri, r.subjects, r.origins, r.content_hash,
                               r.created_at
                        FROM records r WHERE r.id = d.id AND r.status <> 'erased' AND r.id <> ALL(%(_held)s)
                        OFFSET 0 FOR UPDATE) r"""
_ERASE_DECIDE_PLAIN_SQL = "WITH RECURSIVE downstream(id) AS (" + _CASCADE_WALK_PLAIN_SQL + """)
    SELECT r.id, r.kind, r.status, r.meta, r.uri, r.subjects, r.origins, r.content_hash, r.created_at,
           """ + DSR_KEPT_COLUMNS + """
    FROM records r JOIN downstream d ON d.id = r.id
    WHERE r.status <> 'erased' AND r.id <> ALL(%(_held)s) FOR UPDATE OF r"""
# The held records of the open DSR requests `%(ids)s` (roadmap M3-34): those naming the request's subject, and those held
# back from its erasure (a record derived from theirs may name no one).
DSR_HELD_SQL = f"""SELECT d.request_id, r.id, r.kind, r.created_at, {DSR_KEPT_COLUMNS}
    FROM dsr_requests d CROSS JOIN LATERAL (
        SELECT id FROM records WHERE subjects @> ARRAY[d.subject]::text[] AND subjects <> '{{}}' AND status = 'held'
        UNION SELECT record_id FROM held_erasures WHERE scope->>'dsr_request' = d.request_id) x
    JOIN records r ON r.id = x.id AND r.status = 'held'
    WHERE d.completed_at IS NULL AND d.request_id = ANY(%(ids)s)
    ORDER BY d.request_id, r.id"""
# The gauges' statements (M5-22, decided 4), one definition each that `operational_stats` runs and the plan test explains
# (FR-4). The scanner's holds (`SCREEN_HOLD`), driven by the verdicts that can hold (migration 0025's
# `scan_verdicts_holds_idx`, then `records_pkey`), never a scan of `records`: no index may name its status (`schema.sql`).
# Its cost is bounded by the kept `error` verdicts on active sources as well as the holds (FR-2).
SCANNER_HELD_SQL = f"""SELECT extract(epoch FROM now() - min(r.status_changed_at))::float8 AS oldest FROM records r
    WHERE r.id IN (SELECT record_id FROM scan_verdicts WHERE outcome IN ('flagged', 'error'))
      AND r.status = 'quarantined' AND {SCREEN_HOLD} IS NOT NULL"""
# Whether a DSR request is open at all (`dsr_requests_open_idx`): without one the due gauge reads nothing more.
DSR_OPEN_SQL = "SELECT EXISTS (SELECT 1 FROM dsr_requests WHERE reported_at IS NULL AND completed_at IS NULL) AS open"
# The open DSR requests waiting only on `receipt retention` (FO-1): a held record of theirs (as `DSR_HELD_SQL` finds
# them) nothing keeps any more, or a row of their subject's left on a record another erasure has erased since, whose
# completion and key are owed (decision 87 (b), `_due_held_erasures`; FR-1). How many, and how long the oldest has
# waited since it became due: the latest of its deferral and its covering holds' release and requirements' end, or of
# its deferral and that record's erasure. By request, each lookup through an index (`records_subjects_present_idx`,
# migration 0025's `held_erasures_dsr_request_idx` and `held_erasures_subject_idx`): O(open requests), not O(held).
DSR_DUE_SQL = f"""SELECT count(DISTINCT d.request_id) AS n,
           extract(epoch FROM now() - min(CASE WHEN r.status = 'erased' THEN greatest(d.deferred_at, r.status_changed_at)
             ELSE greatest(d.deferred_at,
               (SELECT max(h.released_at) FROM holds h WHERE h.released_at IS NOT NULL
                  AND (h.uri = ANY(r.origins) OR h.subject = ANY(r.subjects))),
               (SELECT max(least(coalesce(q.retired_at, 'infinity'), r.created_at + make_interval(days => q.keep_days)))
                  FROM retention_requirements q WHERE q.kind = r.kind)) END))::float8 AS oldest
    FROM dsr_requests d CROSS JOIN LATERAL (
        SELECT id, false AS owed FROM records WHERE subjects @> ARRAY[d.subject]::text[] AND subjects <> '{{}}' AND status = 'held'
        UNION SELECT record_id, false FROM held_erasures WHERE scope->>'dsr_request' = d.request_id
        UNION SELECT record_id, true FROM held_erasures WHERE subject = d.subject) x
    JOIN records r ON r.id = x.id AND (r.status = 'held' OR (x.owed AND r.status = 'erased'))
    WHERE d.completed_at IS NULL AND d.reported_at IS NULL
      AND (r.status = 'erased' OR (NOT EXISTS (SELECT 1 FROM holds h WHERE h.released_at IS NULL
                                               AND (h.uri = ANY(r.origins) OR h.subject = ANY(r.subjects)))
                                   AND NOT EXISTS ({RETAINED_SQL})))"""
# The requests of a platform not yet told (`dsr_requests_open_idx`: both kinds have `reported_at` NULL): an open one
# OneTrust wasn't told is deferred (the only platform told a deferral; Transcend asks), a completed one not reported.
DSR_UNREPORTED_SQL = """SELECT count(*) AS n,
           extract(epoch FROM now() - min(coalesce(completed_at, deferred_at)))::float8 AS oldest
    FROM dsr_requests WHERE reported_at IS NULL AND platform IS NOT NULL
      AND (completed_at IS NOT NULL OR (platform = 'onetrust' AND notified_at IS NULL))"""


def _until(req: dict, row: dict) -> str:
    """When `req` stops keeping `row`: its creation plus the requirement's period."""
    return (row["created_at"] + timedelta(days=req["keep_days"])).isoformat()


def _latest(reqs: dict, row: dict) -> dict:
    """The requirement among `row`'s that keeps it longest: {"until", "authority"}."""
    q = max((reqs[i] for i in row["retained"]), key=lambda q: q["keep_days"])
    return {"until": _until(q, row), "authority": q["authority"]}


HASHED_SQL = "({0} LIKE 'sha256:%%' OR {0} ~ '^hmac[0-9]+:')"
# A record's dismissed subjects (`detected.dismissed.subjects`, keyed by the subject's hash; ADR-0032), or none.
_DISMISSED_SUBJECTS = ("CASE WHEN jsonb_typeof(detected->'dismissed'->'subjects') = 'object' "
                       "THEN detected->'dismissed'->'subjects' ELSE '{}'::jsonb END")
# An undecided candidate's `decided_at` in `_upgrade_candidates`' ranking: below every decision.
_NEVER = datetime.min.replace(tzinfo=timezone.utc)
_READ = object()  # `ledger_identity`: no ID given, read it
# A stored hash behind the configured secret: unkeyed, or keyed with fewer than %(n)s layers (upgrade_hashes).
_STALE_HASH_SQL = "({0} LIKE 'sha256:%%' OR ({0} ~ '^hmac[0-9]+:' AND substring({0} from '^hmac([0-9]+):')::int < %(n)s))"
# Where `records` holds a stale hash, each condition read on an index (finding GK-7): the URI, subjects and origins
# of a tombstone and the subjects dismissed on a record behind `_HOLDS_HASH_SQL`, the predicate of `records_hashes_idx`
# (migration 0042), written as the index writes it so the planner proves it; the content hash on `records_content_hash_idx`.
_HOLDS_HASH_SQL = "receiptdb_holds_hash(uri, subjects, origins, detected)"
_STALE_IDENTIFIERS_SQL = (f"({_STALE_HASH_SQL.format('uri')} OR EXISTS (SELECT 1 FROM unnest(subjects) s WHERE {_STALE_HASH_SQL.format('s')})"
                          f" OR EXISTS (SELECT 1 FROM unnest(origins) o WHERE {_STALE_HASH_SQL.format('o')}))")
_STALE_CONTENT_HASH_SQL = (f"content_hash IS NOT NULL AND (content_hash ~ '^[0-9a-f]{{64}}$' "
                           f"OR {_STALE_HASH_SQL.format('content_hash')})")
_STALE_DISMISSED_SQL = (f"EXISTS (SELECT 1 FROM jsonb_object_keys({_DISMISSED_SUBJECTS}) k "
                        f"WHERE {_STALE_HASH_SQL.format('k')})")
# The erasure redaction of earlier events' reasons (see _redact_reasons). The events it reaches are found by key, each
# erased record's and URI's own lookups (events_record_idx, events_uri_idx, events_ids_idx), so the work grows with
# what the erasure reaches, not with the log (issue hunt H-007). A plain `record_id = ANY(...) OR ... ?| ...` over the
# three indexes was left to the planner, which read the whole log once the erasure reached a few hundred records (a
# subject over 1,236 records among 120,000 events: three sequential scans of the log, each testing every row against
# every ID; 2026-12-01). OFFSET 0 keeps each lateral lookup a nested loop of index probes, as in the cascade's walk
# (_CASCADE_WALK_SQL); the events found are then read by their key. `{chained}` adds the Enterprise chain's condition.
# The hash comes from `reason_h`, written with the event (chain format 4), else from the map %(m)s of
# reason -> keyed hash computed in Python (the secret never enters SQL).
# An approval's or a release's `note` is free text kept the same way (GB-2): the same redaction, `note_h` beside it.
REDACTED_TEXT_KEYS = ("reason", "note")
_REDACT_EVENTS_FOUND = """SELECT e.id FROM unnest(%(ids)s::text[]) r(id)
        CROSS JOIN LATERAL (SELECT id FROM events WHERE record_id = r.id OFFSET 0) e
      UNION SELECT e.id FROM unnest(%(uris)s::text[]) u(uri)
        CROSS JOIN LATERAL (SELECT id FROM events WHERE detail ? 'uri' AND detail->>'uri' = u.uri OFFSET 0) e
      UNION SELECT e.id FROM unnest(%(ids)s::text[]) r(id)
        CROSS JOIN LATERAL (SELECT id FROM events WHERE detail ? 'ids' AND detail->'ids' ? r.id
                                                    AND jsonb_typeof(detail->'ids') = 'array' OFFSET 0) e"""


def _redact_events_match(key: str, found: str = _REDACT_EVENTS_FOUND) -> str:
    """The events whose `key` the redaction hashes: among those `found` (a query of their IDs), the ones whose `key` is
    a plaintext string."""
    return """id = ANY(ARRAY(FOUND)) AND jsonb_typeof(detail->'KEY') = 'string' AND NOT {hashed}
      {chained}""".replace("{hashed}", HASHED_SQL.format("detail->>'KEY'")).replace("KEY", key).replace("FOUND", found)


def _redact_events_sql(key: str) -> str:
    return """UPDATE events SET detail = jsonb_set(detail, '{{KEY}}',
           to_jsonb(coalesce(detail->>'KEY_h', %(m)s::jsonb->>(detail->>'KEY')))) || '{{"redacted": true}}'
    WHERE (detail ? 'KEY_h' OR %(m)s::jsonb ? (detail->>'KEY')) AND """.replace("KEY", key) + _redact_events_match(key)


def _redact_events_texts(chained: dict[str, str]) -> sql.Composed:
    """The texts the redaction hashes, every key's in one statement (`k`, `t`): an event's plaintext where it has no
    `KEY_h`, NULL where it has (the UPDATE takes `KEY_h`). A key with no row has nothing to redact. `chained` maps each
    key of REDACTED_TEXT_KEYS to its Enterprise chain condition (a constant, or empty). The events reached are found
    once, for every key."""
    return sql.SQL("WITH found AS MATERIALIZED ({found}) ").format(found=sql.SQL(_REDACT_EVENTS_FOUND)) + sql.SQL(
        " UNION ").join(
        sql.SQL("SELECT {key} AS k, CASE WHEN detail ? {hashed} THEN NULL ELSE detail->>{key} END AS t "
                "FROM events WHERE {match}").format(
            key=sql.Literal(key), hashed=sql.Literal(f"{key}_h"),
            match=sql.SQL(_redact_events_match(key, "SELECT id FROM found")).format(chained=sql.SQL(chained[key])))
        for key in REDACTED_TEXT_KEYS)


REDACT_EVENTS_SQL = _redact_events_sql("reason")
# The erased records' earlier status changes (not their own `erased` rows), each record's read by its key
# (status_history_record_idx) for the same reason as the events' (_REDACT_EVENTS_FOUND): left to the planner, a few
# hundred records' IDs read the whole history.
_HISTORY_BY_RECORD = """unnest(%(ids)s::text[]) b(id) CROSS JOIN LATERAL (SELECT {cols} FROM status_history
    WHERE record_id = b.id AND new_status <> 'erased' AND {cond} OFFSET 0) h"""
_PLAIN_REASON_SQL = "reason IS NOT NULL AND NOT " + HASHED_SQL.format("reason")


_REDACT_HISTORY_SQL = """UPDATE status_history SET reason = %(m)s::jsonb->>reason
    WHERE seq = ANY(ARRAY(SELECT h.seq FROM {})) AND new_status <> 'erased' AND %(m)s::jsonb ? reason"""
# The erased URIs in earlier events, each URI's events read by its key as the reasons' (_REDACT_EVENTS_FOUND). An event
# written with `uri_h` (chain format 4) takes exactly that value: the chain stays verifiable.
REDACT_URIS_SQL = """UPDATE events SET detail = jsonb_set(detail, '{uri}',
           to_jsonb(coalesce(detail->>'uri_h', %(m)s::jsonb->>(detail->>'uri')))) || '{"redacted": true}'
    WHERE id = ANY(ARRAY(SELECT e.id FROM unnest(%(uris)s::text[]) u(uri) CROSS JOIN LATERAL
                         (SELECT id FROM events WHERE detail ? 'uri' AND detail->>'uri' = u.uri OFFSET 0) e))
      AND detail ? 'uri' AND detail->>'uri' = ANY(%(uris)s)"""


def _history_by_record(cols: str, cond: str) -> sql.Composed:
    """The erased records' earlier status changes (`_HISTORY_BY_RECORD`): their `cols`, as `h`, where `cond` holds. One
    row per change and ID given, so a record's twice if its ID is: the callers give each once, and use them as a set."""
    return sql.SQL(_HISTORY_BY_RECORD).format(cols=sql.SQL(cols), cond=sql.SQL(cond))


RRF_K = 60  # reciprocal rank fusion constant (Cormack et al., 2009)
_DF_CACHE: dict[str, dict] = {}  # schema -> {lexeme: (document frequency, when)}
_DF_TTL = 300.0
_DF_MAX = 50_000  # cached document frequencies per schema
KEYWORD_PER_TERM = 5_000  # keyword-search candidates taken per query word (see _keyword_hits)
# A replay's exact total moves from its nearest checkpoint by the activity between (`Ledger._passages_at`, GK-6); past
# this many rows of it (passages written, status changes) a replay answers `ReplayNotReady` (503) rather than read them.
PASSAGE_WINDOW = 2_000_000
CHECKPOINT_STEP = 3600  # seconds between a ledger's checkpoints (`Ledger.checkpoint_passages`): one an hour
CHECKPOINT_SUBSTEPS = 60  # an hour heavier than a replay's bound allows keeps one a minute too
EARLY_RECORDS = 100_000  # a replay's moment with fewer records written by it counts its terms over those (`_replay_df`)
REPLAY_READ = 40_000  # a replay's term reads at most this many of its matches before counting by intersection
CHUNK = 2_000_000  # rows a checkpoint statement reads at most (a window of activity, or a pass's chunk of `records`)
# The statuses whose passages `retire_for_search` takes out of the live full-text index (GH-12): those that stay out
# of search unless something restores them. Not `quarantined` (a hold under review, usually released) nor `erased`
# (its payload, and with it its full-text entry, is already gone). `stale` is here and not in the vector prune's list: a
# chunker re-run leaves stale passages for good, where a stale embedding is a former model's, outside the active index.
PASSAGE_RETIRABLE = ("retracted", "superseded", "stale", "held")
_RETIRE_HELD_WARNED: dict[str, float] = {}  # schema -> when `retire_for_search` last warned of a held watermark
VECTOR_RETIRABLE = ("retracted", "superseded", "held")  # `prune_index`'s, and `retire_for_search`'s for a model with no index
SELECTIVE_ROWS = 5_000  # below this many readable embeddings, search exactly instead of through HNSW
# ... or below RECEIPTDB_SEARCH_SELECTIVE_SHARE of the model's vectors, where that is more (GH-17, `_selective_threshold`).
# At 10M vectors (2026-12-03, the internal 10M profile, section 5) a caller reading 0.1% got recall@10
# 0.764 from the index at 152 ms p50 and 1.0 filter-first at 118 ms; at 1%, 0.988 at 22 ms from the index and
# filter-first 54x slower. Filter-first costs about 12 us a readable row, so the threshold sits between the two shares.
# A verdict's key -> (selective, when); and ("short", the verdict's key, k's bucket) -> (True, when): an index scan for
# that caller and k came back short with their readable rows under RECEIPTDB_SEARCH_SELECTIVE_MAX, so their searches go
# filter-first for _SELECTIVE_TTL (`Ledger._few_readable`).
_SELECTIVE_CACHE: dict[tuple, tuple[bool, float]] = {}
_SELECTIVE_TTL = 60.0  # a verdict of "selective": stale, it would send a caller just granted much to a filter-first scan
# A verdict of "not selective" (M5-32): stale after a revocation, it costs an HNSW scan and the exact fallback after
# a short one, the same rows; ten times longer, so callers who read much pay the count ten times less often.
_SELECTIVE_TTL_UNSELECTIVE = 600.0
# The same size, seen from the operator's side: with at least this many vectors and no index, search grows
# with the corpus, so /v1/status and /ready say the index is needed and the server (RECEIPTDB_AUTO_INDEX, on by default)
# or `receipt index build` builds it.
INDEX_NEEDED_ROWS = SELECTIVE_ROWS
# The database's build turn (GH-14, decision 122): every ReceiptDB index build (the server's automatic and
# POST /v1/ann-index builds, `receipt index build` and so the Helm job) takes it before it starts, so one runs at a
# time in the database. A session advisory lock on one bigint key, a keyspace apart from the per-model two-int locks
# (`create_ann_index`), taken in this order everywhere: the turn, then the model's lock, both with pg_try_advisory_lock.
ANN_BUILD_TURN_KEY = "receiptdb:ann-build"  # hashtext(key)::bigint: the one-key keyspace
BUILD_TURN_POLL_SECONDS = 5.0


def _first(row):
    return next(iter(row.values())) if isinstance(row, dict) else row[0]


def try_build_turn(conn) -> bool:
    """Take the database's build turn on `conn` (a session lock: an autocommit connection, outside any transaction),
    or say it is another build's. Never a blocking wait: a waiting session holds a snapshot that the running build's
    CREATE INDEX CONCURRENTLY waits on in turn (GH-7's D1)."""
    return bool(_first(conn.execute("SELECT pg_try_advisory_lock(hashtext(%s)::bigint)", (ANN_BUILD_TURN_KEY,)).fetchone()))


def release_build_turn(conn) -> None:
    if not conn.closed:
        conn.execute("SELECT pg_advisory_unlock(hashtext(%s)::bigint)", (ANN_BUILD_TURN_KEY,))


@contextmanager
def build_turn(conn, waiting: Callable[[float], None] | None = None, poll: float | None = None):
    """Hold the database's build turn for the block, polling for it every BUILD_TURN_POLL_SECONDS meanwhile;
    `waiting(seconds_so_far)` is called once a poll misses, then once a minute."""
    started = said = None
    while not try_build_turn(conn):
        now = time.monotonic()
        started = started if started is not None else now
        if waiting is not None and (said is None or now - said >= 60):
            waiting(now - started)
            said = now
        time.sleep(BUILD_TURN_POLL_SECONDS if poll is None else poll)
    try:
        yield
    finally:
        release_build_turn(conn)
# Whether a model has at least INDEX_NEEDED_ROWS vectors: a count over a LIMIT, so it stops at the threshold and costs
# the same at 10M vectors as at 5,000 (`ann_index_state`, read by /ready and /v1/status; GH-16).
_INDEX_NEEDED_SQL = "SELECT count(*) AS n FROM (SELECT 1 FROM vectors WHERE model = %s LIMIT %s) s"
# /v1/status's exact counts (records by status and kind; the index's vectors, retired and to retire) scan their tables:
# 3.0 s and 1.0 s at 10M chunks (GH-16). While records and vectors are at most this big (their main forks) a status
# call counts inline; past it, the server serves the counts a background refresh took (RECEIPTDB_STATUS_COUNTS_INTERVAL).
COUNT_EXACT_BYTES = 16 << 20
# How long /v1/status's and /ready's reads of records and vectors wait for a table lock (`Ledger.short_lock_wait`): a
# TRUNCATE (`_truncate_vectors`) or another ACCESS EXCLUSIVE holder makes them report that figure unknown, never wait.
STATUS_LOCK_WAIT = "100ms"
_LOCKED = object()  # a `Ledger.bounded` read whose lock wasn't granted, where None is a value
# The HNSW parameters the corpus's size picks (M5-42): `m`, `ef_construction` at the build, and the search breadth
# (`ef_search`) at each search from the index's own size estimate, unless someone chose them. At about this many
# vectors and above, pgvector's defaults cap recall (docs/benchmarks.md), so larger corpora get the larger pick.
ANN_LARGE_ROWS = 500_000
_BREADTH_LOGGED: set[tuple] = set()   # (schema, model, ef): a corpus-driven breadth already logged in this process
_OUTGROWN_LOGGED: set[tuple] = set()  # (schema, model, built vectors): an outgrown graph already logged


@functools.cache
def _selective_share() -> float:
    """RECEIPTDB_SEARCH_SELECTIVE_SHARE (0.002 by default), read once per process (tests clear the cache to change it)."""
    return float(config.get("RECEIPTDB_SEARCH_SELECTIVE_SHARE"))


@functools.cache
def _selective_max() -> int:
    """RECEIPTDB_SEARCH_SELECTIVE_MAX (20,000 by default), read once per process (tests clear the cache to change it)."""
    return int(config.get("RECEIPTDB_SEARCH_SELECTIVE_MAX"))


def _selective_threshold(vectors: int) -> int:
    """The readable embeddings under which a search runs filter-first: the configured share of the model's
    `vectors` (the index's estimate, `_corpus_rows`), at least SELECTIVE_ROWS and at most RECEIPTDB_SEARCH_SELECTIVE_MAX
    (the floor wins if the two cross). Filter-first is exact and grows linearly with the readable rows (about 12 us a
    row at 10M), so the ceiling bounds its worst case; under it the choice is recall first. Also the count's cap
    (`_selectivity_count`), so the count can tell a caller under it from one over it."""
    return max(SELECTIVE_ROWS, min(math.ceil(_selective_share() * max(vectors, 0)), _selective_max()))


@functools.cache
def _search_memoize() -> bool:
    """RECEIPTDB_SEARCH_MEMOIZE (off by default), read once per process (tests clear the cache to change it)."""
    return bool(config.get("RECEIPTDB_SEARCH_MEMOIZE"))


def _ann_pick(rows: int) -> tuple[int, int, int]:
    """(m, ef_construction, ef_search) for a corpus of `rows` vectors."""
    # ef_construction 256 at 500k+ (Joel, 2026-11-04): at 1M, recall@10 at ef_search 400 went from 0.981-0.984 at 128
    # to 0.996-0.997 over three builds each, for a build about 45% longer, the same index size and ~0.2 ms a search.
    # And 128 below 500k (GH-20; Joel, 2026-12-04): on clustered corpora a graph built at 64 caps recall as it grows
    # (0.78 at 200k, ef_search 100) whatever its m, 128 reads 0.89 and 256 0.95; on real embeddings 128 recalls as
    # 256 does (within a point at 500k), and 256 writes about a third fewer rows a second in batches, so 128, with 256
    # an operator's choice (docs/ops/scaling.md).
    return (24, 256, 400) if rows >= ANN_LARGE_ROWS else (16, 128, 100)


@functools.cache
def _fewer_messages() -> bool:
    """RECEIPTDB_SEARCH_FEWER_MESSAGES (on by default), read once per process (tests clear the cache to change it)."""
    return bool(config.get("RECEIPTDB_SEARCH_FEWER_MESSAGES"))


@functools.cache
def _generic_plan() -> bool:
    """RECEIPTDB_SEARCH_GENERIC_PLAN (on by default), read once per process (tests clear the cache to change it)."""
    return bool(config.get("RECEIPTDB_SEARCH_GENERIC_PLAN"))


# A search's settings (`Ledger._search_cfg`), with RECEIPTDB_SEARCH_FEWER_MESSAGES on: (database, schema, model) ->
# (when read, settings). One TTL for all of them, a second: the seal's bound (a sealed ledger whose unlogged vectors
# are being rebuilt must refuse searches, `_require_vectors`), and every other setting's with it. A change this
# process makes clears its schema's entries at once (`_forget_search_cfg`).
_SEARCH_CFG: dict[tuple, tuple[float, dict]] = {}
_SEARCH_CFG_TTL = 1.0
_SEARCH_CFG_FORGOTTEN = [0]  # bumped by each `_forget_search_cfg`: a read that overlapped one isn't kept
_clock = time.monotonic  # the cache's clock; tests move it


def _forget_search_cfg(schema: str | None = None) -> None:
    """Drop the cached search settings of `schema` (every schema's when None): after this process changes one."""
    _SEARCH_CFG_FORGOTTEN[0] += 1
    for key in [k for k in list(_SEARCH_CFG) if schema is None or k[1] == schema]:
        _SEARCH_CFG.pop(key, None)


def _corpus_rows(cfg: dict, model: str) -> int:
    """The model's corpus as its index sees it: the index's `reltuples` (`ann_rows` in `cfg`), which the build and
    ANALYZE set (an insert-only VACUUM leaves it: pgvector returns no statistics then), else the build's count."""
    rows = float(cfg.get("ann_rows") or -1)
    if rows >= 0:
        return int(rows)
    built = cfg.get(f"ann_built:{model}")
    return int(json.loads(built).get("vectors") or 0) if built else 0


def _ann_cfg_sql(model: str) -> tuple[str, list]:
    """A UNION ALL arm for a settings query: the model's index's `reltuples` as `ann_rows`, in this schema."""
    return ("SELECT 'ann_rows' AS key, c.reltuples::text AS value FROM pg_class c JOIN pg_namespace n "
            "ON n.oid = c.relnamespace WHERE n.nspname = current_schema() AND c.relname = %s", [_ann_name(model)])


# Without an index, an unselective search checks the nearest n vectors, n growing 16x from 4k, up to this many.
CANDIDATES_MAX = 200_000
SLOW_EXACT_SEARCH = 0.1  # seconds: an exact (unindexed) vector search slower than this is logged, once in a while
_SLOW_LOG_EVERY = 300.0
_SLOW_LOGGED: dict[str, float] = {}  # schema -> when the slow-search warning was last logged

log = logging.getLogger("receiptdb.ledger")


def _acl_where(policy: Policy, alias: str, params: dict, prefilter: bool = False, indexable: bool = True) -> list[str]:
    """SQL predicates for the caller's access: every readers clause must share a principal with them.

    `prefilter` adds an indexable necessary condition (public, or names one of the caller's principals;
    records_public_idx and records_acl_principals_idx), for callers who can read little. It's opt-in:
    the planner can't estimate it well, and for a caller who can read most records it would steer
    queries away from better plans (such as the HNSW index). `indexable=False` hides even the anonymous
    caller's `acl = '[]'` from the planner, for queries that another index must lead (keyword search).
    """
    if policy.bypass_acl:
        return []
    if not policy.principals:
        return [f"{alias}.acl = '[]'::jsonb" if indexable else f"({alias}.acl = '[]'::jsonb) IS TRUE"]
    params["principals"] = list(policy.principals)
    exact = f"NOT EXISTS (SELECT 1 FROM jsonb_array_elements({alias}.acl) c WHERE NOT (c ?| %(principals)s::text[]))"
    if not prefilter:
        return [exact]
    return [f"({alias}.acl = '[]'::jsonb OR (receiptdb_acl_principals({alias}.acl) && %(principals)s::text[] "
            f"AND {alias}.acl <> '[]'::jsonb))", exact]


def can_read(row: dict, policy: Policy | None) -> bool:
    """Whether a caller with `policy` may read this record (access only; status is separate)."""
    if policy is None or policy.bypass_acl:
        return True
    return readable_by([tuple(c) for c in row.get("acl") or []], set(policy.principals or ()))


def _loggable(labels: dict | None, hasher: Hasher) -> dict:
    """Labels safe for the append-only event log: data-subject identifiers are hashed (keyed, ADR-0011),
    since the log (hash-chained in Enterprise) can't be edited when a subject is later erased."""
    labels = dict(labels or {})

    def hashed(v: str) -> str:
        return v if Hasher.is_hashed(v) else hasher.keyed(v)

    if labels.get("subjects"):
        labels["subjects"] = [hashed(s) for s in labels["subjects"]]
    # Readers that name one person (user:…) identify them too, e.g. a private memory or mailbox.
    if isinstance(labels.get("readers"), list):
        def hide(v):
            return hashed(v) if isinstance(v, str) and v.startswith("user:") else v
        labels["readers"] = [[hide(v) for v in c] if isinstance(c, list) else hide(c) for c in labels["readers"]]
    return labels


def _batch_subjects(prepared, labels: dict) -> set[str]:
    """The subjects a `derive_many` batch may seal under: each item's own and its stored inputs' (an item's subjects are
    those, unioned; a detector's are looked up as they come). For `Ledger._prefetch` only: never a check."""
    out: set[str] = set()
    for _, inputs, it in prepared:
        own = it.get("labels")
        if isinstance(own, dict) and isinstance(own.get("subjects"), (list, tuple)):
            out.update(fold_subject(x) for x in own["subjects"] if isinstance(x, str))
        for i in inputs:
            if i in labels:
                out.update(labels[i].subjects)
    return out


def _metrics_mod():
    """The metrics module, or None without the server's extra (prometheus_client)."""
    try:
        from . import metrics
    except ImportError:
        return None
    return metrics


def _loggable_detected(detected: dict, hasher: Hasher) -> dict:
    """A detection as the event log carries it beside the caller's `labels` (ADR-0032): `pii`, the subjects as keyed
    hashes, and which detector; never a candidate, a dismissal's reason or the text."""
    out = _loggable({k: detected[k] for k in ("pii", "subjects") if detected.get(k)}, hasher)
    return {**out, **({"by": detected["by"]} if detected.get("by") else {})}


# `json.dumps(..., separators=(",", ":"))` builds an encoder on every call; this one is built once and gives the same
# string (the same arguments otherwise: ASCII-escaped, NaN allowed, no sorting). Stateless, so safe across threads.
_ID_ENCODER = json.JSONEncoder(separators=(",", ":"))


def erased_ids_digest(ids) -> str:
    """An erase event's `ids_sha256` (M6-28): the SHA-256 of the sorted IDs of every record its transaction made erased,
    one per line. `receipt verify-receipt` recomputes it from `status_history` at the event's time."""
    return hashlib.sha256("\n".join(sorted(ids)).encode()).hexdigest()


def record_id(kind: str, payload: str, inputs: list[str], transform: str, embedding_model: str | None) -> str:
    blob = _ID_ENCODER.encode([kind, payload, sorted(inputs), transform, embedding_model])
    return hashlib.sha256(blob.encode()).hexdigest()


def _json_or_empty(x) -> str:
    """`json.dumps(x or {})`, without the call for the usual falsy value."""
    return json.dumps(x) if x else "{}"


def _vec(v: list[float]) -> str:
    return "[" + ",".join(f"{x:.6f}" for x in v) + "]"


def _footprint(payload: str | None, meta: str | None, dim: int) -> int:
    """A new record's size for `write_guard`, cheaply: its stored payload and metadata in UTF-8 bytes (as the database
    stores them: a character may take four), its vector as halfvec (2 bytes a dimension). Row headers, indexes and
    compression aren't in it; a quota's refresh measures them."""
    return len((payload or "").encode()) + len((meta or "").encode()) + 2 * dim


MAX_DIM = 16000  # pgvector's limit for vector and halfvec (an HNSW index takes up to 4,000 halfvec dimensions)
HALF_MAX = 65504.0  # vectors are stored as 16-bit floats (halfvec, migration 0007): the largest finite value


def _half(x: float) -> float:
    """`x` rounded to a 16-bit float, as `vectors` stores it."""
    return struct.unpack("e", struct.pack("e", x))[0]


def _parse_vec(text: str) -> list[float]:
    return [float(x) for x in text.strip("[]").split(",")]


def _pack_vec(v) -> str:
    """A vector as stored in vector_store: float32 (pgvector's own precision, so lossless), base64."""
    import array
    import base64
    return "f32:" + base64.b64encode(array.array("f", v).tobytes()).decode()


def _unpack_vec(data: str) -> str:
    """vector_store data back to pgvector's text form."""
    import array
    import base64
    a = array.array("f")
    a.frombytes(base64.b64decode(data.removeprefix("f32:")))
    return "[" + ",".join(map("{:.9g}".format, a)) + "]"  # 9 significant digits: exact for float32


def create_schema(conn, schema: str) -> None:
    """CREATE SCHEMA IF NOT EXISTS, safe when two connections create the same schema at once: Postgres checks
    "if not exists" before it inserts, so the second fails on the catalogue's unique index (roadmap M2-07: two
    creations of one tenant at once). In a savepoint, so a caller's transaction carries on; the schema exists."""
    try:
        with conn.transaction():
            conn.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
    except (psycopg.errors.UniqueViolation, psycopg.errors.DuplicateSchema):
        pass


_NUMPY_UNSET = object()
_NUMPY = _NUMPY_UNSET  # numpy once imported, or None without it (the fallback); resolved on the first vector


def _numpy():
    """numpy, imported lazily once a process on the first vector, or None: without it (the server image has none, M5-34)
    or if importing it fails, the vector path is the standard library's, which packs the same bytes and refuses the
    same inputs with the same messages. No setting: nothing a caller sees depends on which path runs."""
    global _NUMPY
    if _NUMPY is _NUMPY_UNSET:
        try:
            import numpy
        except Exception:  # not installed, or broken: the fallback, for the rest of the process
            numpy = None
        _NUMPY = numpy
    return _NUMPY


_RANGE_ERROR = ("vector values must be finite and within ±65504: vectors are stored as 16-bit floats "
                "(normalised embeddings are always within range)")


def _checked_vector(v):
    """`v` as finite floats, 1 to MAX_DIM long: an `array('d')` with numpy, a list of floats without it, either of
    which `_halfvec_binary`, `len`, `zip` and `array('f', ...)` take. The conversion (what is a vector, and each
    refusal's message) is `array('d')`'s on both paths; the per-value work after it runs in numpy over the array's
    own buffer when numpy imports (M5-34, P29), else over one list, boxing each value once (M2-15, P4)."""
    if isinstance(v, Iterator):  # one-shot: the slow path below must see every value, not what the fast path left
        v = list(v)
    try:
        a = array.array("d", v)
    except (TypeError, ValueError, OverflowError):
        try:  # numbers given as strings, say: the slow path, which float() accepts
            a = array.array("d", [float(x) for x in v])
        except (TypeError, ValueError, OverflowError):
            raise ReceiptError("a vector must be a list of numbers") from None
    if not 0 < len(a) <= MAX_DIM:
        raise ReceiptError(f"a vector needs 1 to {MAX_DIM} dimensions, not {len(a)}")
    np = _numpy()
    if np is not None:
        x = np.frombuffer(a, np.float64)  # no copy
        if not (np.isfinite(x).all() and x.max() <= HALF_MAX and x.min() >= -HALF_MAX):
            raise ReceiptError(_RANGE_ERROR)
        return a
    vals = a.tolist()
    # The sum is finite only if every value is (a NaN or an infinity carries through; at most 16,000 values of at
    # most 65,504 can't overflow it); then min and max compare as numbers.
    if not math.isfinite(sum(vals)) or max(vals) > HALF_MAX or min(vals) < -HALF_MAX:
        raise ReceiptError(_RANGE_ERROR)
    return vals


def _clean_vector(v) -> list[float]:
    """A list of finite floats, 1 to MAX_DIM long (`_checked_vector`'s checks), for the callers that want a list."""
    a = _checked_vector(v)
    return a if isinstance(a, list) else a.tolist()


def _same_vector(model: str, stored: str, vector) -> None:
    """Re-writing an embedding record must not silently keep a different, earlier vector: `stored` is its text."""
    # Stored as 16-bit floats, after the wire format's six decimals and a 32-bit parse: the same vector sent again
    # lands within one 16-bit step of what's stored (rounding twice can move it a step, which exact comparison
    # after rounding missed for about 1% of values), a different one far outside it.
    if any(abs(a - b) > abs(b) * 2**-10 + 1e-6 for a, b in zip(_parse_vec(stored), vector)):
        raise ReceiptError(f"this record already has a different vector from {model}; retract that embedding first")


def _halfvec_binary(v) -> bytes:
    """`v` in pgvector's binary halfvec format (halfvec_recv: int16 dimensions, int16 zero, then each value as a
    big-endian 16-bit float), for a binary COPY: no text to format here or to parse in Postgres (P4). Rounded
    once, from the value given, to the nearest 16-bit float: numpy casts float64 to float16 directly, rounding half
    to even with subnormals as `struct`'s `e` does (through float32 would round twice and change stored bytes)."""
    np = _numpy() if isinstance(v, array.array) and v.typecode == "d" else None
    if np is not None:
        return struct.pack(">hh", len(v), 0) + np.frombuffer(v, np.float64).astype(">f2").tobytes()
    return struct.pack(f">hh{len(v)}e", len(v), 0, *v)


class _HalfvecBytes(bytes):
    """A vector already in halfvec's binary format (see _halfvec_binary), for psycopg's binary COPY and, by its
    class's dumper, as a statement's parameter (`derive_many`'s one-item write, M5-29)."""


# Whether new vectors get a durable copy (`Ledger._vectors_kept`), as an expression a write's statement carries.
_KEPT = "EXISTS (SELECT 1 FROM settings WHERE key IN ('vectors_sealing', 'vectors_sealed'))"

# A batch writing at most this many new records writes them in one statement from parameters, with no staging
# tables (M5-29): the API's one vector, a batch of one. Tests set 0 to send one item through the staged path.
ONE_STATEMENT_WRITES = 1


_HALFVEC_OIDS: dict[tuple, int] = {}  # (host, port, database) -> halfvec's OID there


@functools.lru_cache(maxsize=None)
def _halfvec_dumper(oid: int):
    """A psycopg dumper for halfvec's OID that passes _HalfvecBytes through unchanged, in binary."""
    from psycopg.adapt import Dumper
    from psycopg.pq import Format

    class HalfvecDumper(Dumper):
        format = Format.BINARY

        def dump(self, obj):
            return obj

    HalfvecDumper.oid = oid
    return HalfvecDumper


# Events and status history younger than this are never archived (`Ledger.archive_events`, ADR-0008): the EU AI
# Act (Art. 19, 26(6)) keeps automatically generated logs at least six months.
EVENT_RETENTION_FLOOR_DAYS = 183


# Settings for one ANN search, transaction-local (`Ledger._ann_rows`). Iterative scans keep reading the index until
# enough rows pass the filters, in exact distance order. enable_sort = off makes the planner walk the
# HNSW index for the order: with stale statistics (right after a large ingest, before autovacuum
# analyzes) it would otherwise filter first and compute every distance, 20x slower. This path is only
# taken when the caller can read many embeddings, where the index is always the right plan.
#
# hnsw.max_scan_tuples bounds how far an iterative scan goes for a filtered caller: pgvector's own 20,000, at every
# size. At 10M, 100,000 gained no recall for a caller over the filter-first threshold and made a scan that comes back
# short take longer to say so (the internal 10M profile's second run). pgvector also ends the scan when its memory
# passes work_mem x hnsw.scan_mem_multiplier, so the multiplier is sized here, from the server's work_mem, to hold
# the scan's tuples (`_ann_params`; at most pgvector's 1000): 2 at work_mem 4 MB. A bound, not an allocation.
#
# jit off: the relaxed form's re-rank is a Sort, which enable_sort = off costs at its disable cost (1e10) on PostgreSQL 17,
# far over jit_above_cost, so a search compiled its expressions: about 220 ms a search where it ran in 7.
#
# A caller whose access or filters leave out rows is scanned in relaxed_order, and the k rows re-ranked by exact
# distance (`Ledger._vector_hits`). At 10M and max_scan_tuples 20,000 (the internal 10M profile's third run), recall@10
# for a caller reading 1% / 0.5% / 0.3% / 0.2% was 0.990 / 0.978 / 0.934 / 0.924 relaxed against 0.972 / 0.928 /
# 0.872 / 0.878 strict, for 6-24% more p50 (4-22 ms). One who reads everything keeps strict order.
ANN_MAX_SCAN_TUPLES = 20_000
ANN_SETTINGS = ("SELECT set_config('hnsw.iterative_scan', %(order)s, true), "
                "set_config('hnsw.ef_search', %(ef)s, true), set_config('enable_sort', 'off', true), "
                "set_config('jit', 'off', true), "
                "set_config('hnsw.max_scan_tuples', %(max_scan)s, true), "
                "set_config('hnsw.scan_mem_multiplier', least(1000, greatest(1, ceil(%(scan_bytes)s::float8 "
                "/ pg_size_bytes(current_setting('work_mem')))))::text, true)")
# With RECEIPTDB_SEARCH_MEMOIZE off (the default; `_ann_settings`), the search plans no Memoize node: at 10M its one over
# the passage lookup cost 0.58-0.62 ms of a 3.3 ms search with 0 hits in every plan (a chunk is in a result once, so its
# key never repeats), and is the likely owner of the fifth of backend CPU spent in one libc address, zeroing a hash
# table sized for the planner's ~1M-row estimate on each search (GH-15). Without it the join is a Nested Loop with an
# index scan per passage (`records_pkey`), ten rows.
_ANN_NO_MEMOIZE = ", set_config('enable_memoize', 'off', true)"
# The filter-first search's own (`Ledger._filter_first`), transaction-local the same way: a statement costed past
# jit_above_cost compiled its expressions, 29 ms of it on a laptop for no gain at these row counts.
_EXACT_SETTINGS = "SELECT set_config('jit', 'off', true)"
# Their end inside a transaction, with RECEIPTDB_SEARCH_FEWER_MESSAGES on (`Ledger._ann_rows`): one message, two statements.
_ANN_SAVEPOINT_END = "ROLLBACK TO SAVEPOINT receiptdb_ann; RELEASE SAVEPOINT receiptdb_ann"
# With RECEIPTDB_SEARCH_GENERIC_PLAN on (`Ledger._ann_rows`), the prepared search reuses one plan, built without its
# parameters' values, instead of being planned again on every execution (2026-11-04: planning was 0.81 ms of a
# search's 1.9 ms of database CPU). Transaction-local like the rest: it ends with the search's implicit transaction.
ANN_SETTINGS_GENERIC = ANN_SETTINGS + ", set_config('plan_cache_mode', 'force_generic_plan', true)"


def _ann_settings(generic: bool = False) -> str:
    """The settings statement a search sends (ANN_SETTINGS, or ANN_SETTINGS_GENERIC), with `enable_memoize` off
    unless RECEIPTDB_SEARCH_MEMOIZE is on. Read from the module at each call (tests replace the two)."""
    return (ANN_SETTINGS_GENERIC if generic else ANN_SETTINGS) + ("" if _search_memoize() else _ANN_NO_MEMOIZE)


# What an iterative scan keeps for one visited tuple, rounded up: 170-210 bytes measured at 384 and at 1,536 dimensions
# alike (the review of 2026-12-03), so the multiplier doesn't depend on the dimension: 20,000 tuples need about 5 MB.
_ANN_SCAN_TUPLE_BYTES = 256
def _ann_params(ef: int, relaxed: bool = False) -> dict:
    """ANN_SETTINGS' parameters for a search at breadth `ef`, in `relaxed_order` or `strict_order`, scanning up to
    ANN_MAX_SCAN_TUPLES tuples with the memory for them."""
    return {"ef": str(ef), "order": "relaxed_order" if relaxed else "strict_order",
            "max_scan": str(ANN_MAX_SCAN_TUPLES), "scan_bytes": str(ANN_MAX_SCAN_TUPLES * _ANN_SCAN_TUPLE_BYTES)}


# The LIMITs the switch writes into the search's text: k rounded up to one of these, then cut to k on the server by an
# outer LIMIT k (a parameter), so only k rows cross the wire. A literal per k would make one prepared statement per k
# and filter shape (hybrid search asks for 4k, memory for 2k + 5): past
# psycopg's 100 per connection each search would prepare again, and each generic plan holds ~165 KB of the backend's
# memory. With these, at most eight per filter shape (past 800, a power of two: rare and still few).
ANN_LIMIT_BUCKETS = (5, 10, 20, 50, 100, 200, 400, 800)


def _ann_limit(k: int) -> int:
    """The LIMIT in a generic-plan search's text for `k` rows: the next bucket up (ANN_LIMIT_BUCKETS)."""
    k = int(k)
    for bucket in ANN_LIMIT_BUCKETS:
        if k <= bucket:
            return bucket
    return 1 << (k - 1).bit_length()


def _short_of_shared_memory(e: Exception) -> bool:
    """A parallel index build that couldn't get the dynamic shared memory it needed (e.g. a container's
    64 MB /dev/shm): `could not resize shared memory segment ... No space left on device`, SQLSTATE 53100 from
    `dsm_impl.c` (`annbuild.shared_memory_failure`: never a full disk, nor 53200's lock table or memory limit)."""
    return annbuild.shared_memory_failure(e) == "short"


# The schema version this code expects (the last migration's number); it names the staging tables.
SCHEMA_VERSION = migrate.latest_version()


@dataclass(eq=False)
class _SourceWrite:
    """One source being written (put_source, put_sources): what it is, and what screening it before the transaction
    said (`screen` for a new one, `again` for a version a scanner holds: its ID and the new screen)."""
    text: str
    uri: str
    labels: dict | None
    tag: str | None
    rid: str
    legacy: str
    forms: list[str]
    uri_forms: list[str]
    stored_hash: str
    scan: bool
    screen: tuple | None = None
    again: tuple | None = None
    detected: dict | None = None    # what the screen's detectors raised, for `records.detected` (ADR-0032)
    candidates: list | None = None  # the data subjects they proposed, for `subject_candidates`


# The columns of an input a derive reads (its labels, status and ID): what `_labels` and the checks use.
_INPUT_COLUMNS = ("id", "status", "status_reason", "trust", "license", "ai_generated", "unknown_provenance", "pii",
                  "origins", "acl", "subjects", "valid_from", "valid_to", "egress")
_INPUTS = ", ".join(_INPUT_COLUMNS)
_PRIOR_COLUMNS = ", ".join(f"NULL::{t} AS {c}" for c, t in
                           (("kind", "text"), ("own_labels", "jsonb"), ("model", "text"), ("vec", "text")))


def _vector_join(vectors: bool) -> tuple[str, str]:
    """The select list's vector columns and the join that reads them (the vector check's read: a vector exists only
    with its record), or NULLs and none: a write without a vector doesn't read `vectors`, or lock it."""
    if vectors:
        return "v.model, v.embedding::text AS vec", "LEFT JOIN vectors v ON v.id = r.id"
    return "NULL::text AS model, NULL::text AS vec", ""


def _derive_read(vectors: bool) -> str:
    """derive's one read (M5-29): its inputs share-locked, then its own row locked for update, with its vector when
    it writes one. Locking CTEs are materialised anyway (written so no reader has to know), and the Append reads `i`
    before `p`, so the inputs are locked before the row: the order an erasure in flight needs (AV-1, BY-1;
    tests/test_concurrency.py holds it)."""
    cols, join = _vector_join(vectors)
    return f"""
    WITH i AS MATERIALIZED (SELECT {_INPUTS} FROM records WHERE id = ANY(%(inputs)s) FOR SHARE),
         p AS MATERIALIZED (SELECT r.kind, r.status, r.status_reason, r.own_labels, {cols}
                            FROM records r {join} WHERE r.id = %(rid)s FOR UPDATE OF r)
    SELECT 'input' AS part, {_INPUTS}, {_PRIOR_COLUMNS} FROM i
    UNION ALL
    SELECT 'prior', {", ".join(c if c in ("status", "status_reason") else "NULL" for c in _INPUT_COLUMNS)},
           kind, own_labels, model, vec FROM p"""


def _batch_read(vectors: bool) -> str:
    """derive_many's one read (M5-29): the external inputs share-locked, then the batch's stored rows share-locked
    with their vectors when it writes any, in that order, as the two statements it replaces."""
    cols, join = _vector_join(vectors)
    return f"""
    WITH i AS MATERIALIZED (SELECT {_INPUTS} FROM records WHERE id = ANY(%(external)s) FOR SHARE),
         s AS MATERIALIZED (SELECT {", ".join("r." + c for c in _INPUT_COLUMNS)}, r.own_labels, {cols}
                            FROM records r {join} WHERE r.id = ANY(%(batch)s) FOR SHARE OF r)
    SELECT 'input' AS part, {_INPUTS}, NULL::jsonb AS own_labels, NULL::text AS model, NULL::text AS vec FROM i
    UNION ALL
    SELECT 'stored', {_INPUTS}, own_labels, model, vec FROM s"""


_DERIVE_READ = {v: _derive_read(v) for v in (False, True)}
_BATCH_READ = {v: _batch_read(v) for v in (False, True)}


# The columns derive_many writes to `records`, in its rows' order (the COPY's, and the one-item statement's).
_BATCH_COLUMNS = ("id", "kind", "payload", "transform", "own_labels", "trust", "license", "license_rank", "ai_generated",
                  "pii", "origins", "acl", "subjects", "valid_from", "valid_to", "embedding_model", "meta", "status",
                  "status_reason", "egress", "unknown_provenance", "detected")
_BATCH_COLS = ", ".join(_BATCH_COLUMNS)


def _stage(name: str) -> str:
    """The name of a session-local staging table, with the schema version in it. A pooled backend keeps temp
    tables across clients, so in a rolling upgrade a replica of the other release meets this one's under the same
    name, a column fewer or more (finding P-4; migration 0017, the first column added to `records`, made it real):
    named by version, each release's tables are its own."""
    return f"_stage_{name}_{SCHEMA_VERSION}"


def _rechecked(recheck: dict | None) -> str:
    """What explain shows of an answer's live recheck at the source (Enterprise, ADR-0031): when, for whom, and each
    outcome's count."""
    if not recheck:
        return ""
    counts = Counter(s.get("outcome") for s in recheck.get("sources") or [])
    who = ", ".join(recheck["decided_for"]) if recheck.get("decided_for") is not None else "no reader named"
    return (f"  [rechecked at the source {str(recheck.get('at') or '')[:19]} for {who or 'an anonymous caller'}: "
            + ", ".join(f"{n} {o}" for o, n in sorted(counts.items())) + "]")


def _labels(row: dict) -> Labels:
    iso = lambda t: t.astimezone(timezone.utc).isoformat() if t else None  # noqa: E731
    return Labels(row["trust"], row["license"], row["ai_generated"], row["pii"], tuple(row["origins"]),
                  tuple(tuple(c) for c in row.get("acl") or []), tuple(row.get("subjects") or []),
                  iso(row.get("valid_from")), iso(row.get("valid_to")),
                  tuple(tuple(c) for c in row.get("egress") or []), row["unknown_provenance"])


def check_session_pooling(dsn: "config.Dsn | None" = None, connect: Callable[..., "psycopg.Connection"] | None = None,
                          what: str = "RECEIPTDB_DSN") -> None:
    """Refuse a transaction-mode pooler (PgBouncer, Supavisor, ...) between us and Postgres (audit F-5)
    where session state is relied on: the library (`Ledger.connect`), and the server unless it runs
    with RECEIPTDB_POOLER=transaction (receiptdb.pooling), where this checks RECEIPTDB_DIRECT_DSN instead.

    The probe: connection A sets a random session value; connection B then opens a transaction. Direct
    connections and session pooling give B its own backend, without A's value. A transaction pooler
    typically gives B the backend A just released, value included.
    """
    if connect is None:
        from . import pooling
        connect = lambda: pooling.connect(dsn or config.conninfo("RECEIPTDB_DSN"),  # noqa: E731
                                          autocommit=True, connect_timeout=10)
    token = os.urandom(8).hex()
    with connect() as a, connect() as b:
        pid_a = a.execute("SELECT pg_backend_pid(), set_config('receiptdb.pool_probe', %s, false)",
                          (token,)).fetchone()[0]
        with b.transaction():
            pid_b, seen = b.execute("SELECT pg_backend_pid(), current_setting('receiptdb.pool_probe', true)").fetchone()
        pid_a2, kept = a.execute("SELECT pg_backend_pid(), current_setting('receiptdb.pool_probe', true)").fetchone()
    if pid_b == pid_a or seen == token or pid_a2 != pid_a or kept != token:
        if what == "RECEIPTDB_DIRECT_DSN":
            raise ReceiptError(
                "RECEIPTDB_DIRECT_DSN goes through a transaction-mode pooler too: it must bypass the pooler, "
                "since the schema setup, webhook delivery, index builds and vector rebuilds hold session state; "
                "see docs/ops/postgres.md")
        raise ReceiptError(
            f"the {what} connection goes through a transaction-mode pooler (PgBouncer pool_mode = transaction, "
            "RDS Proxy), which hands one client's session state to another. The API server supports one with "
            "RECEIPTDB_POOLER=transaction and RECEIPTDB_DIRECT_DSN; the library, CLI and MCP server "
            "(Ledger.connect) need a direct connection or session pooling (PgBouncer pool_mode = session); "
            "see docs/ops/postgres.md")


_SESSION_CHECKED: set[str] = set()  # DSNs Ledger.connect has probed in this process (issue hunt H-003)

# Supported database versions (ADR-0004, roadmap M1-07): PostgreSQL 16 and 17 with pgvector 0.8.2 or later.
# pgvector 0.8.0 brought the iterative index scans filtered search relies on; 0.8.3 fixed HNSW index
# corruption during vacuum, so older 0.8.x get a warning and a reindex note.
SUPPORTED_POSTGRES = (16, 17)
MIN_PGVECTOR = (0, 8, 0)
SAFE_PGVECTOR = (0, 8, 3)
_VERSIONS_WARNED: set[str] = set()  # one warning per condition per process


def _version_tuple(text: str) -> tuple[int, ...]:
    """The leading dotted number of a version string: "17.6 (Debian 17.6-1)" → (17, 6); "0.8.6" → (0, 8, 6)."""
    m = re.search(r"\d+(?:\.\d+)*", text or "")
    return tuple(int(p) for p in m.group(0).split("."))[:3] if m else ()


# M5-43: whether the connecting role owns the ACL index (`gin_clean_pending_list` needs it), by (host, port, database,
# user, schema). The server builds a Ledger per request: a role that doesn't own it is probed and logged once per
# process, not on every batch write. A True entry still runs the merge's one statement; a False one skips it.
_ACL_INDEX_OWNED: dict[tuple, bool] = {}

def acl_index_owner(conn, schema: str) -> dict | None:
    """Who owns `schema`'s ACL index and whether the connecting role may merge its pending list (M5-43): `owns`,
    `owner`, `role`; None when the index isn't there (a schema not migrated yet). Reads only."""
    return conn.execute("SELECT pg_has_role(relowner, 'USAGE') AS owns, pg_get_userbyid(relowner) AS owner, "
                        "current_user AS role FROM pg_class "
                        "WHERE oid = to_regclass(format('%%I.records_acl_principals_idx', %s::text))", (schema,)).fetchone()


def _acl_owned_key(conn, schema: str) -> tuple:
    info = conn.info
    return (info.host, info.port, info.dbname, info.user, schema)


def database_versions(conn) -> dict:
    """{"postgres": "17.6", "pgvector": "0.8.6"} for the connection's server (pgvector None if not installed)."""
    row = conn.execute("SELECT current_setting('server_version') AS pg, "
                       "(SELECT extversion FROM pg_extension WHERE extname = 'vector') AS vec").fetchone()
    pg, vec = (row["pg"], row["vec"]) if isinstance(row, dict) else (row[0], row[1])
    return {"postgres": pg, "pgvector": vec}


def check_database_versions(conn) -> dict:
    """Refuse pgvector older than 0.8 (no iterative index scans: filtered search would return too few
    rows); warn once per process below 0.8.3 (the HNSW vacuum fix) and on a PostgreSQL major outside
    16 and 17. Returns what `database_versions` does. Run after the baseline, when the extension exists."""
    versions = database_versions(conn)
    vec = versions["pgvector"]
    if vec is None:
        raise ReceiptError("the pgvector extension is not installed in this database (CREATE EXTENSION vector needs "
                           "a superuser or the service's extension allow-list); see docs/ops/postgres.md")
    if _version_tuple(vec) < MIN_PGVECTOR:
        raise ReceiptError(f"pgvector {vec} is too old: ReceiptDB needs {'.'.join(map(str, MIN_PGVECTOR))} or later "
                           "(iterative index scans, so filtered searches return full results). Update the extension "
                           "(ALTER EXTENSION vector UPDATE) or the service's PostgreSQL minor; see docs/ops/deploy.md")
    if _version_tuple(vec) < SAFE_PGVECTOR and vec not in _VERSIONS_WARNED:
        _VERSIONS_WARNED.add(vec)
        log.warning("pgvector %s: versions before %s could corrupt an HNSW index during VACUUM. Update the "
                    "extension, then REINDEX INDEX CONCURRENTLY each search index (receipt index build rebuilds "
                    "them); see docs/ops/deploy.md", vec, ".".join(map(str, SAFE_PGVECTOR)))
    major = _version_tuple(versions["postgres"])[0] if versions["postgres"] else 0
    if major not in SUPPORTED_POSTGRES and versions["postgres"] not in _VERSIONS_WARNED:
        _VERSIONS_WARNED.add(versions["postgres"])
        log.warning("PostgreSQL %s is outside the supported majors (%s): %s; see docs/ops/deploy.md",
                    versions["postgres"], " and ".join(map(str, SUPPORTED_POSTGRES)),
                    "untested and best effort" if major > max(SUPPORTED_POSTGRES) else "unsupported")
    return versions


class CascadeContentionError(ReceiptError):
    """A cascade kept finding new descendants, pass after pass (CASCADE_PASSES): concurrent writes kept deriving
    from records it was changing. It was rolled back; nothing changed. Retry when the writes pause (roadmap M2-05)."""


class CascadeBusyError(ReceiptError):
    """A large cascade (more than CASCADE_BATCH records: retract, supersede, quarantine, mark_stale, erase, relabel)
    found every database-wide slot taken (RECEIPTDB_CASCADE_SLOTS) and was refused at once, never queued: it was rolled
    back, nothing changed. Retry after `retry_after` seconds (from the holders' age, 5 to 60); the CLI waits (M5-49).
    `completed`: the certificates of what the same call had committed before this cascade, when it runs more than one
    transaction (a replay's completion of what it owed, batch by batch; its erasures, one per identifier): those
    stand, and are the caller's to report, since a retry issues only the rest's."""

    def __init__(self, retry_after: int, slots: int, held: int):
        self.retry_after, self.slots, self.held = retry_after, slots, held
        self.completed: list = []
        super().__init__(f"{plural(held, 'large cascade')} {'is' if held == 1 else 'are'} running "
                         f"(RECEIPTDB_CASCADE_SLOTS={slots}); nothing changed; retry after {retry_after} s")


class DeferredErasureError(ReceiptError):
    """`complete_deferred_erasures` completed what it could and committed it, but some erasures stay deferred (AY-8):
    `completed` holds the certificates of those that completed, `failed` each one that didn't (its reason, its scope as
    the log carries it, how many of its records stay held, and the error). The next run tries them again.
    `key_store_unavailable`: the run stopped at a separate key store that didn't answer (M5-09 F2 B), the erasures after
    it listed, not tried: retryable, as `KeyStoreUnavailableError` is (the route answers 503 when it is the only kind
    of failure)."""

    def __init__(self, completed: list, failed: list[dict], key_store_unavailable: bool = False):
        self.completed, self.failed = completed, failed
        self.key_store_unavailable = key_store_unavailable
        super().__init__("; ".join(f"{plural(f['records'], 'record')} held back from the erasure {f['reason']!r} "
                                   f"{'stays' if f['records'] == 1 else 'stay'} held: {f['error']}" for f in failed))


class ReplayNotReady(ReceiptError):
    """A point-in-time keyword or hybrid search whose moment has no checkpoint near enough yet (finding GK-6): the
    exact passage count it weighs terms by would read more than `PASSAGE_WINDOW` rows of activity. The server's
    background worker (`receiptdb.checkpoints`) and `receipt index checkpoints` write them (`Ledger.checkpoint_passages`);
    until one is near, the server answers 503 `ReplayNotReady` with `Retry-After` (the worker's next step). Nothing was
    read past the bound."""


class CascadeTimeoutError(ReceiptError):
    """A cascade (retract, supersede, quarantine, mark_stale, erase, relabel) exceeded `Ledger.cascade_timeout`
    and was rolled back: nothing changed (roadmap M1-06)."""


class SubjectSettled(Exception):
    """An erasure by subject with `settled_first` found, once it held the erasure's locks, that an erasure that ran
    meanwhile had left nothing to do (AY-18): nothing names the subject (`deferral` None), or everything that does is
    held (`deferral`, as `Ledger.deferred_subject` gives it). It was rolled back; nothing was written."""

    def __init__(self, deferral: dict | None):
        self.deferral = deferral
        super().__init__("an erasure that ran meanwhile left nothing to erase")


def attach_extensions(ledger: "Ledger") -> "Ledger":
    """Give a ledger opened outside the server (CLI, MCP, scripts) the licensed Enterprise features the
    server gives its own: the content codec (crypto-shredding) and erase hooks. A no-op without Enterprise."""
    try:
        import receiptdb_ee
    except ImportError:
        return ledger
    attach = getattr(receiptdb_ee, "attach", None)
    if attach is not None:
        attach(ledger)
    return ledger


def _would_tighten(own: dict | None, new: dict, parents: list) -> bool:
    """True if `new` labels would make a derived record's effective labels stricter than they are."""
    stricter = tighten(own, new)
    return stricter != (own or {}) and combine(stricter, parents) != combine(own or None, parents)


def _derived_own(own: dict | None, detected: dict | None) -> dict | None:
    """A derived record's own labels as its effective labels are computed from them: tightened by what a detector raised
    on it, for a document record under a reference (`combine(tighten(own, detected), parents)`, ADR-0032's amendment for
    M4-30, D.3). A record with `detected = {}` computes as before."""
    found = detected_labels(detected)
    return tighten(own, found) if found else (own or None)


def _relabelled(row: dict, parents: list[str], labs: dict[str, Labels], erased: set[str], memo: dict,
                current: dict | None) -> Labels:
    """A derived record's effective labels from its own (`row`: `own_labels`, `detected`) and its parents' (`labs`), as
    a relabel recomputes them, inline or by level (M5-31). A record with an erased input (only a record a legal hold
    keeps) combines its current labels (`current`, its row's label columns) with its live parents' and leaves the erased
    ones out: so the tombstone's closed access and hashes never enter it (G-5), and a tightening of a live parent always
    does, never leaving it looser than an input (G-7). `memo` combines each set of inputs once (siblings usually share
    one)."""
    own = _derived_own(row["own_labels"], row["detected"])  # a document record's detection too (D.3)
    if any(p in erased for p in parents):
        return combine(own, [_labels(current)] + [labs[p] for p in parents if p not in erased])
    key = (json.dumps(own, sort_keys=True) if own else None, tuple(labs[p] for p in parents))
    lab = memo.get(key)
    if lab is None:
        lab = memo[key] = combine(own, list(key[1]))
    return lab


@dataclass(eq=False)
class _Document:
    """A document record a derive's chunks stand for (ADR-0032's amendment for M4-30, D.2): the `part` of a reference,
    else the reference itself; its root reference's URI and the labels to screen under; whether the batch writes it
    (`new`) or its stored row; the texts to screen, in batch order; whether it is held for an error and screened again
    whole (`again`); and what the screen said."""
    doc: str
    uri: str
    labels: dict | None
    row: dict | None
    texts: list = field(default_factory=list)
    again: bool = False
    screen: tuple | None = None
    detected: dict | None = None
    candidates: list | None = None

    @property
    def new(self) -> bool:
        return self.row is None


_REF_DIGEST = re.compile(r"[0-9a-f]{64}")


def _ann_name(model: str) -> str:
    return "ann_" + hashlib.sha256(model.encode()).hexdigest()[:16]


def _readers_clauses(readers) -> list[list[str]]:
    from .labels import _clauses
    return [list(c) for c in _clauses(readers)]


# The lineage of a page of answers (`audit_answers`), down to the root sources: each ancestor once per answer, at its
# least depth, ordered by answer, depth, kind and ID. PostgreSQL estimates a recursive walk at about ten times its
# first step whatever the graph (183,816 rows for 1,999 at 200,000 answers), so a plain join to `records` became a
# hash join over a scan of the whole table on every page, and an export grew with the square of the answers
# (bench/answers_scale.py). The ancestors are grouped first, then each looked up by its key: OFFSET 0 keeps the
# lateral lookup a nested loop of primary-key probes, whatever the estimate. The walk reads `edges` the same way, each
# step by the child: joined plainly, a page of answers with six inputs each hashed all of `edges` at every level (360 ms
# a page at 1.4 million edges, where the probes take 45).
_AUDIT_LINEAGE_SQL = """
    WITH RECURSIVE up(root, id, depth) AS (
        SELECT a.id, e.parent, 1 FROM unnest(%(ids)s::text[]) a(id)
        CROSS JOIN LATERAL (SELECT e.parent FROM edges e WHERE e.child = a.id OFFSET 0) e
        UNION
        SELECT up.root, e.parent, up.depth + 1 FROM up
        CROSS JOIN LATERAL (SELECT e.parent FROM edges e WHERE e.child = up.id OFFSET 0) e)
    SELECT u.root, u.depth, r.id, r.kind, r.uri, r.transform, r.status, r.status_reason, r.status_changed_at,
           r.trust, r.license, r.own_labels
    FROM (SELECT root, id, min(depth) AS depth FROM up GROUP BY root, id) u
    CROSS JOIN LATERAL (SELECT * FROM records r WHERE r.id = u.id OFFSET 0) r
    ORDER BY u.root, u.depth, r.kind, r.id"""



class Ledger:
    def __init__(self, conn: psycopg.Connection, schema: str | None = None):
        self.conn = conn
        self._schema = schema  # the connection's search_path schema when known (saves a round trip per use)
        self._merges_acl = True  # False: this ledger never merges the ACL index's list (M5-43; tests use it)
        self.dsn: "config.Dsn | None" = None  # set by `connect`; None for a ledger on a connection given to it
        # The separate ceiling, in seconds, for the operations that walk the derivation graph (a statement
        # timeout local to their transaction; None: whatever the session has). RECEIPTDB_CASCADE_TIMEOUT.
        self.cascade_timeout: float | None = None
        self.access: Access | None = None  # whom this ledger acts for (the server sets it per request; M2-16)
        # The longest a request's ledger setup (`ledger_setup`: Enterprise's key table in a separate key store) waits
        # for a connection to a store outside this database before the request answers 503 with `Retry-After`: the
        # server sets `WATERMARK_CHECK_WAIT` on a request's ledger, which holds a main-pool connection meanwhile
        # (FY-1). None (background work on connections of its own): the store's own wait.
        self.setup_wait: float | None = None
        # The outermost erasure transaction's keys to destroy in a separate key store as its last act (M5-09 F2 B):
        # (certificate, subject, its earlier spellings' key rows); None outside one (`_keys_destroyed_last`).
        self._key_batch: list[tuple["ErasureCertificate", str, list[str]]] | None = None
        # HNSW search breadth: higher is slower but more accurate (pgvector's default is 40). None uses
        # the value create_ann_index stored for the model (chosen from the corpus size), else 100.
        self.ann_ef_search: int | None = None
        # Run on every new source (receiptdb.scanners: `Scanner` objects, or callables (text, uri, labels) ->
        # reason | None); a flag quarantines it and its verdicts are stored. A scanner that can't decide
        # quarantines it too, unless scan_on_error is "allow"; a personal-data detector's failure is pii_on_error's
        # (ADR-0032's amendment for M4-30, A).
        self.scanners: list = []
        self.scan_on_error = "quarantine"
        self.pii_on_error = "quarantine"
        # Called as hook(ledger, erased_ids) inside the erasure transaction, to purge data kept elsewhere.
        self.erase_hooks: list[Callable[["Ledger", list[str]], None]] = []
        # Optional content codec (ReceiptDB Enterprise crypto-shredding): encrypt(text, subjects) -> str,
        # decrypt(stored) -> str | None. Content about data subjects is stored sealed.
        self.codec = None
        # The hash scheme for what erasure keeps (subjects, URIs, content, reasons): keyed under
        # RECEIPTDB_SUBJECT_SECRET, or derived from the Enterprise master key (receiptdb.hashing, ADR-0011).
        self.hasher = Hasher.from_env()
        # Called as hook(model) after a vector search ran exactly because `model` has no index (the server
        # uses it to build one in the background when RECEIPTDB_AUTO_INDEX is on, the default).
        self.on_index_needed: Callable[[str], None] | None = None
        # Called as hook() after a cascade changed records' status (retract, supersede, quarantine, mark_stale): the
        # server uses it to take what is no longer active out of what search reads, in the background (GH-12).
        self.on_status_changed: Callable[[], None] | None = None
        # Called as guard(conn, records, vectors, bytes) inside the transaction of every write, on its connection,
        # before the new records it counts are committed (bytes: an estimate, from their payloads, metadata and
        # vectors); raising refuses the write and rolls it back. The server sets it per request (Enterprise storage
        # quotas, M3-20).
        self.write_guard: Callable[[psycopg.Connection, int, int, int], None] | None = None
        # Who the events this ledger writes are by (`detail.by`, roadmap M3-22): `api-key`, `key:<key ID>`, or a
        # signed-in user as `user:<name>` (a staff identifier, in plaintext: ADR-0019, decision 33); None (the
        # library, the CLI, background work) writes none. The server sets it per request (`actor`).
        self.actor: str | None = None
        # False for a run with the personal-data detector off (`receipt ingest --pii off`, ADR-0032 point 8): the
        # other scanners still run.
        self.detect = True
        self.candidates_removed = 0  # an erasure's count of `subject_candidates` rows deleted (ADR-0032)
        # Enterprise identity sync (ADR-0010): groups are keyed by the identity provider's ID. `resolve_readers(clause)
        # -> clause` turns the group names in a readers clause into IDs as it's written (an ambiguous name is a
        # LabelError); `resolve_principals(principals) -> principals` gives a caller naming a group its ID too;
        # `principal_names(principals) -> {principal: display name}` is what explain and lineage show for an ID.
        # None: principals are kept as written.
        self.resolve_readers: Callable[[list], list] | None = None
        self.resolve_principals: Callable[[tuple[str, ...]], tuple[str, ...]] | None = None
        self.principal_names: Callable[[list[str]], dict[str, str]] | None = None
        # Tests only: called inside a derive's transaction between its read and its insert (M5-29's scenario 5).
        self._after_read: Callable[[], None] | None = None

    # -------------------------------------------------------- content sealing

    def mark_content_sealed(self) -> None:
        """Record that this ledger seals content about data subjects (Enterprise crypto-shredding). From
        then on a process without the codec can't write such content in plaintext, or erase a subject
        without destroying their key: it's refused (audit F-8)."""
        self.conn.execute("INSERT INTO settings (key, value) VALUES ('content_sealed', now()::text) ON CONFLICT DO NOTHING")
        self._sealed_content = True

    def _content_sealed(self) -> bool:
        if not getattr(self, "_sealed_content", False):  # only True is cached: sealing is one-way
            self._sealed_content = self.conn.execute(
                "SELECT 1 FROM settings WHERE key = 'content_sealed'").fetchone() is not None
        return self._sealed_content

    def _require_codec(self, doing: str) -> None:
        if self.codec is None and self._content_sealed():
            raise ReceiptError(f"this ledger uses crypto-shredding: {doing} needs it attached "
                               "(receiptdb.ledger.attach_extensions, with the master key configured)")

    @contextmanager
    def _sealing(self):
        """A block of writes that seal many rows in one transaction, leaving on any error: Enterprise's codec looks a
        key the ledger has recorded up once in it, not once per row (M5-58, `SubjectKeyCodec.sealing`)."""
        sealing = getattr(self.codec, "sealing", None)
        if sealing is None:
            yield
            return
        with sealing():
            yield

    def _prefetch(self, subjects) -> None:
        """Within `_sealing`: what Enterprise's codec needs to know of these subjects' keys, read in one statement."""
        if subjects and self.codec is not None and hasattr(self.codec, "prefetch"):
            self.codec.prefetch(subjects)

    def _seal(self, text: str, subjects) -> str:
        # Refused first, whatever the subjects: sealed under a codec it was accepted, and a source write that carries
        # it isn't screened as text could be (M5-53, Fable's B1).
        if isinstance(text, str) and text.startswith(SEALED_PREFIX):
            raise ReceiptError(f"content may not start with the reserved prefix {SEALED_PREFIX!r}")
        if self.codec and subjects and text:
            return self.codec.encrypt(text, tuple(subjects))
        if subjects and text:
            self._require_codec("writing content about data subjects")
        return text

    def open_text(self, stored: str | None) -> str | None:
        """Stored text as written: content a codec sealed decrypted, the rest as it is (`receiptdb.verify.verify_receipt`
        reads the database directly and opens sealed text with this)."""
        return self._open(stored)

    def _open(self, stored):
        if not isinstance(stored, str) or not stored.startswith(SEALED_PREFIX):
            return stored
        if self.codec is None:
            return "[encrypted]"
        try:
            text = self.codec.decrypt(stored)
        except psycopg.Error:
            raise  # the key store or the database away: an error (the server's 503), never a marker (M5-53)
        except Exception:  # malformed envelope: never fail a whole search over one record
            return "[unreadable]"
        return text if text is not None else "[erased]"

    @staticmethod
    def _unopened(stored, text) -> bool:
        """Whether `_open` gave a marker for sealed text it couldn't open, rather than the text: never content to embed,
        check or seal again (M5-09 F6)."""
        return isinstance(stored, str) and stored.startswith(SEALED_PREFIX) and text in UNOPENED

    def _answer_unopened(self, answer_id: str) -> bool:
        """Whether an answer's sealed question or answer can't be opened now (M5-09 F6)."""
        row = self.conn.execute("SELECT meta->>'question' AS q, meta->>'answer' AS a FROM records WHERE id = %s",
                                (answer_id,)).fetchone()
        return row is not None and any(self._unopened(v, self._open(v)) for v in (row["q"], row["a"]))

    def opened_payloads(self, ids) -> dict[str, str | None]:
        """Each existing record's payload as written, None where it is sealed and can't be opened now."""
        out = {}
        for r in self.conn.execute("SELECT id, payload FROM records WHERE id = ANY(%s)", (list(ids),)):
            text = self._open(r["payload"])
            out[r["id"]] = None if self._unopened(r["payload"], text) else text
        return out

    def _seal_meta(self, meta: dict | None, subjects) -> dict | None:
        if meta is not None and not isinstance(meta, dict):  # a list or a string can't be read back as `meta` (AX-3)
            raise ReceiptError("meta must be a JSON object")
        if not (meta and self.codec and subjects):
            return meta
        return {k: (self._seal(v, subjects) if k in SEALED_META_KEYS and isinstance(v, str) else v) for k, v in meta.items()}

    def _open_row(self, row: dict | None, policy: "Policy | None" = None) -> dict | None:
        """Decrypt a record row for output. Under a `policy`, withdrawn content is withheld (audit F-13)."""
        if row is None:
            return None
        hide = _withheld(row, policy)
        if "payload" in row:
            row["payload"] = WITHDRAWN if hide and row["payload"] is not None else self._open(row["payload"])
        if isinstance(row.get("meta"), dict):
            row["meta"] = {k: ((WITHDRAWN if hide else self._open(v)) if k in SEALED_META_KEYS else v)
                           for k, v in row["meta"].items()}
        return row

    def _open_read(self, row: dict | None, policy: "Policy | None" = None) -> dict | None:
        """`_open_row` for a read that returns the record to its caller (`get`, the listings, lineage, the audit reads):
        sealed content that can't be opened now (a key the key store doesn't hold, a value that doesn't decrypt) is
        never shown as its marker. The row is kept, its `payload` None and a sealed `meta` question or answer left out,
        with why in `unavailable` (`UNOPENED_REASONS`), as memory's history does (M5-53, M5-56). Decided from the
        stored values, never the text."""
        if row is None:
            return None
        stored = row.get("payload")
        stored_meta = dict(row["meta"]) if isinstance(row.get("meta"), dict) else {}
        self._open_row(row, policy)
        unopened = []
        if "payload" in row and self._unopened(stored, row["payload"]):
            unopened.append(row["payload"])
            row["payload"] = None
        for k in SEALED_META_KEYS:
            if k in stored_meta and self._unopened(stored_meta[k], row["meta"].get(k)):
                unopened.append(row["meta"].pop(k))
        if unopened:
            row["unavailable"] = UNOPENED_REASONS[unopened[0]]
        return row

    # ------------------------------------------------------------------ setup

    @classmethod
    def connect(cls, dsn: "config.Dsn | None" = None, schema: str = "receipt") -> "Ledger":
        """A ledger on its own direct connection (or a session-mode pooler): the CLI, the MCP server over
        stdio, the integrations and the server's own session work. A transaction-mode pooler is refused,
        once per DSN and process (issue hunt H-003; the server's request path supports one, see
        receiptdb.pooling). `dsn` may be a function returning one (`config.conninfo`, a file-backed DSN), read
        when the connection is made. `schema` is a lowercase Postgres identifier, as RECEIPTDB_SCHEMA is (M4-62)."""
        if not config.is_identifier(schema):
            raise SchemaNameError(f"schema {schema!r}: expected {config.identifier_expected(schema)}")
        from . import pooling
        # RECEIPTDB_DIRECT_DSN first: next to a server behind a transaction pooler, the CLI, the Helm jobs and
        # the integrations need the connection that bypasses it (receiptdb.pooling).
        dsn = dsn or config.conninfo("RECEIPTDB_DIRECT_DSN") or config.conninfo("RECEIPTDB_DSN")
        checked = config.resolve(dsn)  # by the string it means now: a rotated password costs one more probe
        if checked not in _SESSION_CHECKED:
            check_session_pooling(dsn)
            _SESSION_CHECKED.add(checked)
        # autocommit: every write goes through an explicit conn.transaction() block.
        extra = {"cursor_factory": tracing.traced_cursor_class()} if tracing.enabled() else {}
        conn = pooling.connect(dsn, row_factory=dict_row, autocommit=True, **extra)
        with conn.transaction():
            create_schema(conn, schema)
            conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
        timeouts = pooling.timeouts_from_env()  # no limits unless the environment sets them (M1-06)
        pooling.apply_session_timeouts(conn, timeouts)
        led = cls(conn, schema)
        led.cascade_timeout = timeouts.cascade
        led.dsn = dsn  # what it connected with, for work that needs a connection of its own (Enterprise's quota measure)
        return led

    def exists(self) -> bool:
        """Whether this schema holds a ledger: `connect` creates the schema, so a mistyped one is there, empty (X-1)."""
        return self.conn.execute("SELECT EXISTS (SELECT 1 FROM pg_tables WHERE schemaname = %s AND tablename = 'records') AS e",
                                 (self.schema(),)).fetchone()["e"]

    def database_versions(self) -> dict:
        """The server's PostgreSQL and pgvector versions (`/v1/status` reports them)."""
        return database_versions(self.conn)

    def now(self) -> datetime:
        """The database's clock: the time every status change, event and approval is stamped with, and
        what validity windows and `as_of` are compared against (one clock, whatever each API replica's
        own clock says). Inside a transaction it is the transaction's start time, like those stamps."""
        return self.conn.execute("SELECT now() AS t").fetchone()["t"]

    def schema(self) -> str:
        """The schema this ledger reads and writes (queried once when it wasn't given)."""
        if self._schema is None:
            self._schema = self.conn.execute("SELECT current_schema() AS s").fetchone()["s"]
        return self._schema

    def init_schema(self, reset: bool = False, skip_if_current: bool = True) -> None:
        """Create or upgrade the schema (see receiptdb.migrate). Safe to call from many processes at once.
        By default a schema that is already exactly up to date is left alone after one query, so a restart
        takes no locks; `skip_if_current=False` re-applies the baseline (which also repairs an index or
        column dropped by hand). `reset` drops the ledger's tables first, and Enterprise's `ee_*` tables and functions
        in its schema (their components are installed again by whatever installed them: the server's start)."""
        from . import migrate

        ddl = resources.files("receiptdb").joinpath("schema.sql").read_text()
        if reset:
            with self.conn.transaction():
                # Every name qualified with the ledger's schema: unqualified, a table the schema lacks resolved
                # through the search path to `public`'s, and the reset dropped (or emptied) that one instead.
                schema = self.schema()
                # (`key_destructions`: dropped by migration 0031, named for a schema from before it.)
                # `incarnation` (migration 0032) stays: it is the database's marker, not this ledger's data, and its
                # row may be the one the server reads; a reset ledger records it again when it is next prepared.
                core = ["rederive_queue", "vectors", "vector_store", "vectors_ready", "events", "edges", "settings",
                        "supersessions", "holds", "held_erasures", "retention_requirements", "key_destructions",
                        "webhook_dead_letters", "scan_verdicts", "subject_candidates", "subject_spellings", "dsr_requests",
                        "status_history", "passage_totals", "records"]
                # Enterprise's tables too (DM-3): a chain head, a connector's cursor or a directory describes rows just
                # dropped, and `CHAINED_SQL` keys off the chain table, so a kept one sent `erase` to an `events`
                # table without `hash`.
                ee = [r["t"] for r in self.conn.execute(
                    "SELECT tablename AS t FROM pg_tables WHERE schemaname = %s AND tablename LIKE 'ee\\_%%'", (schema,))]
                self.conn.execute(sql.SQL("DROP TABLE IF EXISTS {} CASCADE").format(
                    sql.SQL(", ").join(sql.Identifier(schema, t) for t in core + ee)))
                # And its `ee_*` functions (DY-1): the chain's read the tables just dropped, and a kept `ee_chain_pending`
                # once made the chainer read a reset schema as chained. Their installs make them again.
                routines = [r["f"] for r in self.conn.execute(
                    "SELECT format('%%I.%%I(%%s)', n.nspname, p.proname, pg_get_function_identity_arguments(p.oid)) AS f "
                    "FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace "
                    "WHERE n.nspname = %s AND p.proname LIKE 'ee\\_%%'", (schema,))]
                if routines:
                    self.conn.execute(sql.SQL("DROP ROUTINE IF EXISTS {}").format(sql.SQL(", ").join(map(sql.SQL, routines))))
                if self.conn.execute("SELECT to_regclass(format('%%I.schema_versions', %s::text)) AS t", (schema,)).fetchone()["t"]:
                    # Every component: Enterprise ones add columns and triggers to the tables just dropped,
                    # so their recorded versions no longer describe the schema.
                    self.conn.execute(sql.SQL("DELETE FROM {}").format(sql.Identifier(schema, "schema_versions")))
        migrate.apply(self.conn, "core", ddl, skip_if_current=skip_if_current and not reset)
        check_database_versions(self.conn)  # after the baseline: the extension exists (ADR-0004)
        if reset:
            for key in [k for k in _DIM_CACHE if k[0] == self.schema()]:
                del _DIM_CACHE[key]
        _forget_search_cfg(self.schema())  # a schema made (again) or upgraded: its search settings are read afresh
        self._make_memories_private()
        self.upgrade_hashes()

    def _make_memories_private(self) -> None:
        """Once per ledger (0.3.1, audit F-1): memories written before 0.3.1 carried no readers, so any
        caller could read them and the conversations behind them. Give each memory, and each conversation
        the memory API created, a readers clause only its user satisfies, then recompute descendants."""
        if self.conn.execute("SELECT 1 FROM settings WHERE key = 'memories_private'").fetchone():
            return
        from .labels import user_principal
        with self.conn.transaction():
            self.conn.execute("SELECT pg_advisory_xact_lock(hashtext('receiptdb:memories_private'))")
            if self.conn.execute("SELECT 1 FROM settings WHERE key = 'memories_private'").fetchone():
                return
            rows = self.conn.execute(
                """SELECT m.id, m.own_labels, m.meta->>'user_id' AS uid, s.id AS src, s.uri, s.own_labels AS src_own
                   FROM records m JOIN edges e ON e.child = m.id JOIN records s ON s.id = e.parent
                   WHERE m.kind = 'memory' AND m.meta ? 'user_id' AND m.status <> 'erased'
                     AND s.kind = 'source' AND s.status <> 'erased'""").fetchall()
            uris: dict[str, dict] = {}
            for r in rows:
                clause = [user_principal(r["uid"])]
                own = r["own_labels"] or {}
                if clause not in _readers_clauses(own.get("readers")):
                    own = {**own, "readers": _readers_clauses(own.get("readers")) + [clause]}
                    self.conn.execute("UPDATE records SET own_labels = %s WHERE id = %s", (json.dumps(own), r["id"]))
                labels = {}
                if r["uri"].startswith("conversation://"):
                    src_readers = _readers_clauses((r["src_own"] or {}).get("readers"))
                    if clause not in src_readers:
                        labels = {"readers": src_readers + [clause]}
                uris.setdefault(r["uri"], {}).update(labels)
            for uri, labels in uris.items():
                self.relabel(uri, labels, "memories are private to their user (0.3.1)")
            self.conn.execute("INSERT INTO settings (key, value) VALUES ('memories_private', now()::text) "
                              "ON CONFLICT DO NOTHING")


    def upgrade_hashes(self, batch: int = 5000, force: bool = False) -> dict[str, int]:
        """Bring every stored hash to the configured secret (ADR-0011): the `sha256:` forms and bare digests
        0.3.x kept in tombstones, the event log, the status history and holds, and any keyed value with fewer
        layers than the secrets now configured (a rotation). Each new value is computed from the stored one,
        so no plaintext is needed. Runs once per configuration (recorded in `settings` as `hash_layers`),
        under an advisory lock, in one transaction; `init_schema` calls it. Returns rows changed by table.

        Events the Enterprise chain committed to with the old value are marked `rekeyed`: their links stay
        verifiable, their content can't be (`receipt-ee verify-log` counts them; docs/enterprise/audit-log.md).

        `force` runs the pass although the marker says it has: for hashes a process without the secret
        wrote since (`receipt hashes upgrade`; `stale_hashes` counts them). Lookups match those anyway."""
        if not self.hasher.enabled:
            return {}
        n = self.hasher.layers
        marker = "SELECT value FROM settings WHERE key = 'hash_layers'"
        row = self.conn.execute(marker).fetchone()
        if row and int(row["value"]) >= n and not force:
            return {}
        stale = _STALE_HASH_SQL
        up = lambda v: (self.hasher.upgrade(v) or v) if isinstance(v, str) else v  # noqa: E731
        counts: dict[str, int] = {}
        touched: dict[str, set] = defaultdict(set)  # a row two passes change counts once, as `stale_hashes` counts it (CA-2)

        def apply(table: str, key: str, key_type: str, columns: dict[str, str], rows: list[dict]) -> None:
            for start in range(0, len(rows), batch):
                chunk = rows[start:start + batch]
                sets = ", ".join(f"{c} = t.{c}" for c in columns)
                cols = ", ".join(f"{c} {t}" for c, t in ({key: key_type} | columns).items())
                self.conn.execute(f"UPDATE {table} r SET {sets} FROM jsonb_to_recordset(%s::jsonb) AS t({cols}) "
                                  f"WHERE r.{key} = t.{key}", (json.dumps(chunk),))
            touched[table].update(r[key] for r in rows)
            counts[table] = len(touched[table])

        started = time.monotonic()
        with self.conn.transaction():
            self.conn.execute("SELECT pg_advisory_xact_lock(hashtext('receiptdb:hash_layers'))")
            row = self.conn.execute(marker).fetchone()
            if row and int(row["value"]) >= n and not force:
                return {}
            # Every erasure and hold release takes `holds` first and then the records it erases (`_erase_seed`); this
            # rewrites records and then holds, so it takes the table first too: the two queue, where an erasure locking
            # a record rewritten here, while this waited for its `holds` lock, was a deadlock (EA-2).
            self.conn.execute("LOCK TABLE holds IN SHARE ROW EXCLUSIVE MODE")
            # Two index reads, never the table (GK-7): the rows holding a hash in their URI, subjects or origins, and the
            # sources whose content hash is stale, found by an index-only pass over the content hashes. The planner can't
            # estimate the index's predicate (a third of the table, it guesses, for a few tombstones), so `jit` is off
            # for the reads: compiling them cost more than reading the rows (0.5 s at 2M records).
            rows = rows_jit_off(self.conn,
                f"""SELECT id, uri, subjects, origins, content_hash FROM records
                    WHERE {_HOLDS_HASH_SQL} AND {_STALE_IDENTIFIERS_SQL}
                    UNION
                    SELECT id, uri, subjects, origins, content_hash FROM records
                    WHERE content_hash IN (SELECT content_hash FROM records WHERE {_STALE_CONTENT_HASH_SQL})""",
                {"n": n})
            apply("records", "id", "text", {"uri": "text", "subjects": "text[]", "origins": "text[]", "content_hash": "text"},
                  [{"id": r["id"], "uri": up(r["uri"]), "subjects": [up(v) for v in r["subjects"]],
                    "origins": [up(v) for v in r["origins"]],
                    "content_hash": (self.hasher.upgrade_bare(r["content_hash"]) or r["content_hash"]) if r["content_hash"] else None}
                   for r in rows])
            rows = self.conn.execute(f"SELECT seq, reason FROM status_history WHERE reason IS NOT NULL AND {stale.format('reason')}",
                                     {"n": n}).fetchall()
            apply("status_history", "seq", "bigint", {"reason": "text"}, [{"seq": r["seq"], "reason": up(r["reason"])} for r in rows])
            # An erased record's queue row keeps its reason as a hash too (GB-1).
            rows = self.conn.execute(sql.SQL("SELECT record_id, reason FROM rederive_queue WHERE {}").format(
                sql.SQL(stale).format(sql.Identifier("reason"))), {"n": n}).fetchall()
            apply("rederive_queue", "record_id", "text", {"reason": "text"},
                  [{"record_id": r["record_id"], "reason": up(r["reason"])} for r in rows])
            rows = self.conn.execute(f"SELECT id, uri, subject FROM holds WHERE {stale.format('uri')} OR {stale.format('subject')}",
                                     {"n": n}).fetchall()
            apply("holds", "id", "text", {"uri": "text", "subject": "text"},
                  [{"id": r["id"], "uri": up(r["uri"]), "subject": up(r["subject"])} for r in rows])
            rows = self.conn.execute(f"SELECT request_id, subject FROM dsr_requests WHERE {stale.format('subject')}",
                                     {"n": n}).fetchall()  # a completed request keeps its subject as a hash (BY-11)
            apply("dsr_requests", "request_id", "text", {"subject": "text"},
                  [{"request_id": r["request_id"], "subject": up(r["subject"])} for r in rows])
            # A dismissal keeps the subject as its hash, as the key of `detected.dismissed.subjects` (ADR-0032, BY-11).
            rows = rows_jit_off(self.conn, f"SELECT id, detected FROM records WHERE {_HOLDS_HASH_SQL} AND {_STALE_DISMISSED_SQL}",
                                {"n": n})
            for r in rows:
                det = r["detected"]
                det["dismissed"]["subjects"] = {up(k): v for k, v in det["dismissed"]["subjects"].items()}
            apply("records", "id", "text", {"detected": "jsonb"}, [{"id": r["id"], "detected": r["detected"]} for r in rows])
            self._upgrade_candidates(up, batch, counts)
            # The event log: hashed URIs, reasons and subjects (0.3.x wrote `subject_sha256`) wherever they sit.
            chained = self.conn.execute(CHAINED_SQL).fetchone()["c"]
            if chained:
                # The chainer's lock (ADR-0009): an event read below as unchained stays so until this commits, so one
                # the chainer reached in between can't be rewritten here without its `rekeyed` mark. Taken before the
                # chain table's lock, as the chainer takes them (`ee_chain_pending`), so the two never deadlock (G-28).
                self.conn.execute("SELECT pg_advisory_xact_lock(hashtext('receiptdb:chain'), hashtext(current_schema()))")
                # The rekey record's columns, when the chain predates them (a 0.3.x chain: the Enterprise DDL upgrade
                # runs after this).
                self.conn.execute("""ALTER TABLE ee_event_chain ADD COLUMN IF NOT EXISTS rekeyed_upto_seq bigint NOT NULL DEFAULT 0,
                                     ADD COLUMN IF NOT EXISTS rekeyed_root text NOT NULL DEFAULT '',
                                     ADD COLUMN IF NOT EXISTS rekeyed_from_seq bigint NOT NULL DEFAULT 0,
                                     ADD COLUMN IF NOT EXISTS rekeyed_pass bigint NOT NULL DEFAULT 0""")
            rows = self.conn.execute(
                f"""SELECT id, detail{', hash IS NOT NULL AS chained' if chained else ', false AS chained'} FROM events
                    WHERE detail::text ~ '(sha256:|hmac[0-9]+:|subject_sha256)'""").fetchall()
            changed, rekeyed = [], []
            for r in rows:
                d = r["detail"]
                before = json.dumps(d, sort_keys=True)
                for key in ("uri", "uri_h", "reason", "reason_h", "note", "note_h", "by", "by_h", "subject", "subject_hash", "prefix"):
                    if key in d:
                        d[key] = up(d[key])
                if isinstance(d.get("subject_sha256"), str):
                    v = d.pop("subject_sha256")
                    d["subject_hash"] = self.hasher.upgrade_bare(v) or v
                labels = d.get("labels")
                if isinstance(d.get("detected"), dict) and isinstance(d["detected"].get("subjects"), list):
                    d["detected"]["subjects"] = [up(v) for v in d["detected"]["subjects"]]  # a detection's (BY-11)
                if isinstance(labels, dict):
                    if isinstance(labels.get("subjects"), list):
                        labels["subjects"] = [up(v) for v in labels["subjects"]]
                    if isinstance(labels.get("readers"), list):
                        labels["readers"] = [[up(v) for v in c] if isinstance(c, list) else up(c) for c in labels["readers"]]
                if json.dumps(d, sort_keys=True) != before:
                    if r["chained"]:
                        d["rekeyed"] = True
                        rekeyed.append(r["id"])
                    changed.append({"id": r["id"], "detail": d})
            apply("events", "id", "bigint", {"detail": "jsonb"}, changed)
            has_fold = chained and self.conn.execute(
                "SELECT to_regproc('ee_chain_rekeyed_root') IS NOT NULL AS f").fetchone()["f"]
            if rekeyed:
                # The rekey record the Enterprise chain's anchors sign (ADR-0011, M4-56): the boundary verification allows
                # `rekeyed` rows up to, the pass counter, and the root over every marked row's content as it now stands,
                # recomputed whole (a rotation rewrites rows an earlier pass marked) after the boundary has moved, in a
                # statement of its own so it reads the window an archive may just have committed. A chain without the
                # fold's function (a 0.3.x one, before the Enterprise DDL upgrade) leaves the root to that upgrade.
                self.conn.execute("""UPDATE ee_event_chain SET rekeyed_pass = rekeyed_pass + 1,
                                         rekeyed_upto_seq = greatest(rekeyed_upto_seq, coalesce(
                                             (SELECT max(chain_seq) FROM events WHERE id = ANY(%s)), 0))
                                     WHERE id = 1""", (rekeyed,))
                if has_fold:
                    self.conn.execute("""UPDATE ee_event_chain SET rekeyed_root = ee_chain_rekeyed_root(rekeyed_from_seq,
                                                                                                         rekeyed_upto_seq)
                                         WHERE id = 1""")
            elif force and has_fold:
                # A forced pass that marked nothing still recomputes a converted chain's root (DR-3): one gone stale (an
                # earlier release's replica converting or rotating in the rolling window) has no other remedy than a
                # rotation. The pass advances only when the root moved, so `anchor-log` then signs the repaired record.
                self.conn.execute("""UPDATE ee_event_chain c SET rekeyed_pass = rekeyed_pass + 1, rekeyed_root = x.root
                                     FROM (SELECT ee_chain_rekeyed_root(rekeyed_from_seq, rekeyed_upto_seq) AS root
                                           FROM ee_event_chain WHERE id = 1) x
                                     WHERE c.id = 1 AND c.rekeyed_upto_seq > 0 AND c.rekeyed_root <> x.root""")
            self.conn.execute("INSERT INTO settings (key, value) VALUES ('hash_layers', %s) "
                              "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", (str(n),))
        changed = {t: c for t, c in counts.items() if c}
        if changed:  # `hashes` carries it as data: `receipt migrate` reports the conversion with the migrations
            log.info("keyed hashes: stored hashes brought to %s: %s", plural(n, "layer"), changed, extra={"hashes": {
                "schema": self.schema(), "layers": n, "converted": changed,
                "seconds": round(time.monotonic() - started, 3)}})
        return changed

    def _upgrade_candidates(self, up: Callable[[str], str], batch: int, counts: dict[str, int]) -> None:
        """`upgrade_hashes`' pass over `subject_candidates`: a candidate an erasure didn't reach keeps the subject as its
        hash (BT-2). Rows of one record that upgrade to one value (`hmac1:` and `hmac2:` for one subject, left by a
        process behind a rotation that rescreened and erased again: BY-10) become one, the primary key being
        (record, subject): a decision (promoted, dismissed) is kept over a proposal, then the latest decision (the last
        word given, CA-1), then the row already in the new form, then the stored value, so two copies of a database
        convert alike whatever order the rows are read in."""
        stale = self.conn.execute(f"SELECT record_id, subject FROM subject_candidates WHERE {_STALE_HASH_SQL.format('subject')}",
                                  {"n": self.hasher.layers}).fetchall()
        for start in range(0, len(stale), batch):
            chunk = stale[start:start + batch]
            keys = {(r["record_id"], v) for r in chunk for v in (r["subject"], up(r["subject"]))}
            rows = self.conn.execute(
                sql.SQL("""SELECT {} FROM subject_candidates c JOIN jsonb_to_recordset(%s::jsonb) AS t(record_id text, subject text)
                       ON c.record_id = t.record_id AND c.subject = t.subject""").format(select_sql("subject_candidates", "c")),
                (json.dumps([{"record_id": k[0], "subject": k[1]} for k in sorted(keys)]),)).fetchall()
            groups: dict[tuple, list[dict]] = defaultdict(list)
            for r in rows:
                groups[(r["record_id"], up(r["subject"]))].append(r)
            kept = [{**max(g, key=lambda r: (r["status"] != "proposed", r["decided_at"] or _NEVER, r["subject"] == new,
                                             r["subject"])), "subject": new}
                    for (_, new), g in groups.items()]
            self.conn.execute(
                """DELETE FROM subject_candidates c USING jsonb_to_recordset(%s::jsonb) AS t(record_id text, subject text)
                   WHERE c.record_id = t.record_id AND c.subject = t.subject""",
                (json.dumps([{"record_id": r["record_id"], "subject": r["subject"]} for r in rows]),))
            self.conn.execute("INSERT INTO subject_candidates SELECT * FROM jsonb_populate_recordset(NULL::subject_candidates, %s::jsonb)",
                              (json.dumps(kept, default=str),))
        counts["subject_candidates"] = len(stale)

    def stale_hashes(self) -> dict[str, int]:
        """Rows, by table, holding a hash behind the configured secret (unkeyed, or fewer layers): what
        `upgrade_hashes(force=True)` would convert. Reads the tables; for `receipt hashes status`."""
        if not self.hasher.enabled:
            return {}
        stale, n = _STALE_HASH_SQL, {"n": self.hasher.layers}
        q = {
            "records": f"""SELECT count(*) AS c FROM (
                               SELECT id FROM records WHERE {_HOLDS_HASH_SQL} AND ({_STALE_IDENTIFIERS_SQL} OR {_STALE_DISMISSED_SQL})
                               UNION SELECT id FROM records
                               WHERE content_hash IN (SELECT content_hash FROM records WHERE {_STALE_CONTENT_HASH_SQL})) x""",
            "status_history": f"SELECT count(*) AS c FROM status_history WHERE reason IS NOT NULL AND {stale.format('reason')}",
            "rederive_queue": f"SELECT count(*) AS c FROM rederive_queue WHERE {stale.format('reason')}",
            "holds": f"SELECT count(*) AS c FROM holds WHERE {stale.format('uri')} OR {stale.format('subject')}",
            "subject_candidates": f"SELECT count(*) AS c FROM subject_candidates WHERE {stale.format('subject')}",
            "dsr_requests": f"SELECT count(*) AS c FROM dsr_requests WHERE {stale.format('subject')}",
            "events": f"""SELECT count(*) AS c FROM events WHERE detail ? 'subject_sha256'
                          OR EXISTS (SELECT 1 FROM jsonb_each_text(detail) kv
                                     WHERE kv.key IN ('uri', 'uri_h', 'reason', 'reason_h', 'note', 'note_h', 'by', 'by_h', 'subject', 'subject_hash', 'prefix')
                                       AND {stale.format('kv.value')})
                          OR EXISTS (SELECT 1 FROM jsonb_array_elements_text(CASE WHEN jsonb_typeof(detail->'labels'->'subjects') = 'array'
                                     THEN detail->'labels'->'subjects' ELSE '[]'::jsonb END) s WHERE {stale.format('s')})
                          OR EXISTS (SELECT 1 FROM jsonb_array_elements_text(CASE WHEN jsonb_typeof(detail->'detected'->'subjects') = 'array'
                                     THEN detail->'detected'->'subjects' ELSE '[]'::jsonb END) s WHERE {stale.format('s')})""",
        }
        counts = {t: rows_jit_off(self.conn, sql_, n)[0]["c"] for t, sql_ in q.items()}  # jit: as upgrade_hashes'
        return {t: c for t, c in counts.items() if c}

    def close(self) -> None:
        self.conn.close()

    # ------------------------------------------------------------- write path

    def _log_uri(self, uri: str) -> str:
        """The URI as it may appear in the append-only event log: in plaintext for ordinary documents,
        hashed when any source at that URI is about data subjects (the URI may identify them)."""
        if not uri or Hasher.is_hashed(uri):
            return uri
        personal = self.conn.execute(
            "SELECT 1 FROM records WHERE kind = 'source' AND uri = %s AND cardinality(subjects) > 0 LIMIT 1", (uri,)).fetchone()
        return self.hasher.keyed(uri) if personal else uri

    def _chainable(self, detail: dict) -> dict:
        """An event's detail with the hash of its plaintext `uri` and `reason` beside them (`uri_h`,
        `reason_h`), so an erasure can later replace the plaintext with exactly the value the Enterprise
        chain (format 4) committed to, keeping the event verifiable. The hash needs the secret, which SQL
        never sees, so it is computed here, when the event is written."""
        for key in ("uri", *REDACTED_TEXT_KEYS):
            v = detail.get(key)
            if isinstance(v, str) and v and f"{key}_h" not in detail and not Hasher.is_hashed(v):
                detail[f"{key}_h"] = self.hasher.keyed(v)
        if self.actor and "by" not in detail:  # who: in the detail, so the Enterprise chain commits to it
            detail["by"] = self.actor
        by = detail.get("by")
        if isinstance(by, str) and by.startswith("user:") and "by_h" not in detail:
            # A user can be erased as an asker (decision 35): their name's hash beside it, for the erasure to apply.
            detail["by_h"] = self.hasher.keyed(by)
        return detail

    def _log(self, op: str, rid: str | None, **detail) -> None:
        self.conn.execute(
            "INSERT INTO events (op, record_id, detail) VALUES (%s, %s, %s)", (op, rid, json.dumps(self._chainable(detail)))
        )

    def user_actor(self, user: str) -> str:
        """A signed-in user as events name them (`detail.by`): `user:<name>`, in plaintext. Who caused an event is a
        staff identifier, accountability data the log keeps (ADR-0019's staff rule; decision 33), and a SIEM
        correlates it with the identity provider's sign-in logs by the name. An email is lowercased, as the user's
        principal spells it (decision 36): the directory keeps the name as the identity provider sent it, and the
        erasure of the user as an asker (`user:<email>`, folded) must find the events they caused."""
        return fold_subject(f"user:{user}")

    def log_denial(self, status: int, method: str, route: str, reason: str, request_id: str | None = None,
                   suppressed: int = 0) -> None:
        """An access denial as an event (`access_denied`, roadmap M3-22): a request the server refused with a 401 or a
        403, or a signed Transcend webhook it refused at the bare URL (a 400, BM-4). `route` is the route's template, never the raw path; `reason` the refusal's own text, which names no
        record content; `by` the caller when known (`actor`). `suppressed` counts the denials not recorded since the
        last one, over RECEIPTDB_DENIALS_PER_MINUTE. Not part of the change feed's default (LIFECYCLE_OPS)."""
        detail = {"status": status, "method": method, "route": route, "reason": reason[:300]}
        if request_id:
            detail["request_id"] = request_id
        if suppressed:
            detail["suppressed"] = suppressed
        self._log(ACCESS_DENIED, None, **detail)

    def _insert(self, rid, kind, payload, uri, transform, own, labels: Labels, embedding, model, meta=None,
                content_hash: str | None = None, inputs: list[str] | None = None, event: tuple | None = None,
                detected: dict | None = None, active_model: str | None = None, version_tag: str | None = None) -> bool:
        """Insert a record, and in the same statement its vector, its edges to `inputs` and its `event`
        (op, detail), all conditional on the record being new: one round trip per write (roadmap M1-19). With
        `active_model`, the same statement makes it the active index model if none is (put_embedding's, M5-29).
        With a vector, the statement also reads the sealing marker (`kept`): in the insert's own statement, which
        takes its lock on `vectors` before its snapshot, so a conversion's last step either is seen or waits for
        this write and copies its vector (`seal_vectors`; M5-29's scenario 5)."""
        with self._sealing():  # the payload and a sealed question or answer: one lookup of a subject's key (M5-58)
            sealed, sealed_meta = self._seal(payload, labels.subjects), self._seal_meta(meta, labels.subjects)
        params: dict = {
            "id": rid, "kind": kind, "payload": sealed, "uri": uri, "transform": transform,
            "own": json.dumps(own or {}), "trust": labels.trust, "license": labels.license, "rank": labels.license_rank,
            "ai": labels.ai_generated, "unknown": labels.unknown_provenance, "pii": labels.pii, "origins": list(labels.origins),
            "acl": json.dumps([list(c) for c in labels.acl]), "subjects": list(labels.subjects),
            "valid_from": labels.valid_from, "valid_to": labels.valid_to, "model": model,
            "meta": json.dumps(sealed_meta or {}),
            "egress": json.dumps([list(c) for c in labels.egress]), "content_hash": content_hash,
            "detected": json.dumps(detected or {}), "version_tag": version_tag,
        }
        parts = ["""r AS (INSERT INTO records (id, kind, payload, uri, transform, own_labels, trust, license, license_rank,
                                    ai_generated, pii, origins, acl, subjects, valid_from, valid_to, embedding_model, meta,
                                    egress, content_hash, unknown_provenance, detected, version_tag)
                   VALUES (%(id)s, %(kind)s, %(payload)s, %(uri)s, %(transform)s, %(own)s, %(trust)s, %(license)s, %(rank)s,
                           %(ai)s, %(pii)s, %(origins)s, %(acl)s, %(subjects)s, %(valid_from)s, %(valid_to)s, %(model)s,
                           %(meta)s, %(egress)s, %(content_hash)s, %(unknown)s, %(detected)s, %(version_tag)s)
                   ON CONFLICT (id) DO NOTHING RETURNING id)"""]
        if embedding is not None:
            params["vec"] = _vec(embedding)
            parts.append("v AS (INSERT INTO vectors (id, model, embedding) SELECT id, %(model)s, %(vec)s::halfvec FROM r)")
        if inputs:
            params["inputs"] = list(inputs)
            parts.append("e AS (INSERT INTO edges (child, parent) SELECT id, unnest(%(inputs)s::text[]) FROM r "
                         "ON CONFLICT DO NOTHING)")
        if event is not None:
            params["op"], params["detail"] = event[0], json.dumps(self._chainable(event[1]))
            parts.append("ev AS (INSERT INTO events (op, record_id, detail) SELECT %(op)s, id, %(detail)s FROM r)")
        if active_model is not None:  # unconditional, as put_embedding's own transaction was
            params["active"] = active_model
            parts.append("s AS (INSERT INTO settings (key, value) VALUES ('active_embedding_model', %(active)s) "
                         "ON CONFLICT DO NOTHING)")
        kept = f", {_KEPT} AS kept" if embedding is not None else ""
        row = self.conn.execute(f"WITH {', '.join(parts)} SELECT count(*) AS n{kept} FROM r", params).fetchone()
        inserted = row["n"] == 1
        if inserted and self.write_guard is not None:  # every caller holds a transaction: a refusal undoes the insert
            self.write_guard(self.conn, 1, 0 if embedding is None else 1,
                             _footprint(params["payload"], params["meta"], 0 if embedding is None else len(embedding))
                             + len((version_tag or "").encode()))
        if inserted and embedding is not None:
            self._keep_vectors([(rid, model, embedding, labels.subjects)], row["kept"])
        return inserted

    def put_source(self, text: str, uri: str, labels: dict | None = None, *, per_uri: bool = True,
                   version_tag: str | None = None) -> str:
        """Register root content. Re-putting identical content is a no-op; re-putting retracted content fails.

        A source's identity is (URI, content): the same text in two documents is two sources, each
        with its own labels and lifecycle. `version_tag` distinguishes a re-ingested version from an
        earlier one with the same content (e.g. a revert); it is kept with the source (the record's
        `version_tag`), so its ID can be recomputed from its text: don't put personal data in it. `per_uri`
        is accepted for compatibility and ignored. Erased content is refused at every URI. A repeated write's
        labels tighten the stored ones, on every version at the URI, and never loosen them (audit F-15);
        labels that mean the stored ones, however spelled, change nothing (M3-32). `put_sources` writes many with the same rules.
        """
        del per_uri
        (out,) = self._put_sources([self._source_write(text, uri, labels, version_tag)], batch=False)
        if isinstance(out, ReceiptError):
            raise out
        return out

    def put_sources(self, items: list[dict], *, revert: Callable[[dict, int], str] | None = None) -> list[str | ReceiptError]:
        """`put_source` for many sources in one transaction (roadmap M4-08), with its rules, and one result per item in
        the same order: the source's ID, or the refusal `put_source` would have raised (`ErasedSourceError`,
        `RetractedSourceError`, `SupersededSourceError`), returned rather than raised, so one refused item doesn't
        stop the others. Any other error (the database, a quota, a relabel's cascade) fails the whole batch; an item's
        labels that aren't valid (`LabelError`) or above a bound key's trust ceiling (`AccessDenied`) fail it before
        anything is written, the message naming the item's position (`items[n]`) and URI.

        Each item is a dict of `put_source`'s arguments: ``uri``, ``text`` (None or absent: a reference by URI, as
        `put_source_ref`), and optionally ``labels`` and ``version_tag``. Scanners run before the transaction, on the
        new items only. Items already there cost nothing beyond the batch's one lookup, unless stricter labels relabel
        them. The new sources go in by COPY and are logged as one `put_source_batch` event listing them (`records`),
        not one event each, so a change feed or an OpenLineage export sees one write per batch. An item repeating an
        earlier one in the batch (the same URI, content and version) is written after it, as a repeated write; its repeats with
        other labels are one repeated write of all their labels, the stricter of each, as writing them in turn leaves.

        `revert(item, n)`, for an item refused as a superseded version (its text went back to an earlier version's),
        returns the `n`th version tag to try instead, from 1, and each is tried in turn until one isn't superseded: the
        first that isn't there is written as a new version, after the batch, as an ingest does; one there and current
        is the version an earlier run wrote, so an unchanged re-run writes nothing. The tags must be deterministic (no
        clock): a tag that differs on each run makes each run a new version, superseding the last."""
        if not items:
            return []
        writes = []
        for n, it in enumerate(items):
            try:
                w = self._source_write(it.get("text") if it.get("text") is not None else f"ref:{it['uri']}", it["uri"],
                                       it.get("labels"), it.get("version_tag"))
                source_labels(w.labels, w.uri)  # what the insert reads, checked here, before anything is written
                writes.append(w)
            except (LabelError, AccessDenied) as e:  # which of a thousand items (BZ-29, CI-3): its position and URI
                raise type(e)(f"items[{n}] ({it['uri']}): {e}") from e
        # An item repeating an earlier one (the same ID) is a repeated write, after it: its labels may tighten what the
        # first wrote. The first item with an ID goes in the first round; its repeats with other labels go in the
        # second, as one write of all their labels (`labels.fold`: the stricter of each key, what writing them one after
        # another leaves); one with labels an earlier item had shares its result. A batch is at most two rounds and one
        # relabel per source however often an item repeats: a thousand repeats of one source with a reader each were a
        # thousand relabels, each of a longer list of readers, in one transaction (5.8 minutes; 0.08 s now).
        rounds: list[list[_SourceWrite]] = [[], []]
        at: dict[tuple, tuple[int, int]] = {}  # (ID, labels) -> (round, position) of the write whose result it has
        slot: list[dict[str, int]] = [{}, {}]  # per round, ID -> its write's position
        repeats: dict[str, list] = {}  # ID -> the labels of its repeats, in order
        where: list[tuple[int, int]] = []
        for w in writes:
            key = (w.rid, json.dumps(w.labels, sort_keys=True, default=str))
            if key not in at:
                r = 0 if w.rid not in slot[0] else 1
                if w.rid not in slot[r]:
                    slot[r][w.rid] = len(rounds[r])
                    rounds[r].append(w)
                if r:
                    repeats.setdefault(w.rid, []).append(w.labels)
                at[key] = (r, slot[r][w.rid])
            where.append(at[key])
        rounds[1] = [w if len(repeats[w.rid]) == 1 else dataclasses.replace(w, labels=fold_labels(repeats[w.rid]))
                     for w in rounds[1]]  # each item's labels were checked above; their fold has only their values
        results = [self._put_sources(r, batch=True) if r else [] for r in rounds]
        out: list = [results[r][p] for r, p in where]
        back, n = [i for i, r in enumerate(out) if isinstance(r, SupersededSourceError)] if revert is not None else [], 0
        while back:  # finite: each tag tried was a version written, and superseded, before
            n += 1
            for i, r in zip(back, self.put_sources([{**items[i], "version_tag": revert(items[i], n)} for i in back])):
                out[i] = r
            back = [i for i in back if isinstance(out[i], SupersededSourceError)]
        if len(items) > 1:  # a batch (M5-43); one item is a single write, as `put_source`
            self._merge_acl_pending_list()
        return out

    def _source_write(self, text: str, uri: str, labels: dict | None, version_tag: str | None) -> "_SourceWrite":
        labels = self._writing(labels, root=True)
        version_tag = version_tag or None  # "" is no tag: the untagged ID, and NULL stored
        # The content hash is keyed (ADR-0011); lookups match every form a row may still carry, from the bare digest
        # 0.3.x stored to the current secret's.
        digest = sha256_hex(text)
        return _SourceWrite(
            text=text, uri=uri, labels=labels, tag=version_tag,
            rid=record_id("source", text, [], f"source:{uri}" + (f"#{version_tag}" if version_tag else ""), None),
            legacy=record_id("source", text, [], "source", None),  # the ID before 0.2: content alone
            forms=[digest, *self.hasher.forms(text)], uri_forms=self.hasher.forms(uri),
            stored_hash=self.hasher.keyed(text) if self.hasher.enabled else digest,
            # A reference (put_source_ref) has no content to screen, only its URI: its chunks are screened (D). The
            # caller's text, never opened: `_open` is for stored payloads.
            scan=bool(self.scanners) and not _reference_text(uri, text))

    def _sources_found(self, writes: list["_SourceWrite"], *, held: bool = False) -> dict:
        """What decides each write, for all of them in one statement: the rows with their IDs (and the IDs before 0.2),
        with `held_by` (SCREEN_HOLD) when `held`; the erased content hashes and pre-0.2 IDs among theirs; the erased URIs
        among theirs. `_source_found` reads one write's from it. Only sources carry a content hash, and a pre-0.2 ID is a
        source's, so those two don't say `kind = 'source'`: with it, stale statistics after a bulk insert (an import's)
        led the planner to AND in the whole partial index of sources, 4 ms a write at 20,000 sources against 0.3."""
        # Composed by psycopg: SCREEN_HOLD is a module constant, every value a bound parameter.
        return self.conn.execute(sql.SQL(
            """SELECT (SELECT coalesce(jsonb_object_agg(r.id, jsonb_build_object(
                                'uri', r.uri, 'status', r.status, 'own_labels', r.own_labels,
                                'version_tag', r.version_tag, 'held_by', CASE WHEN %(held)s THEN {hold} END)), '{{}}')
                        FROM records r WHERE r.id = ANY(%(ids)s)) AS rows,
                       (SELECT coalesce(array_agg(content_hash), '{{}}') FROM records
                        WHERE status = 'erased' AND content_hash = ANY(%(forms)s)) AS erased_content,
                       (SELECT coalesce(array_agg(id), '{{}}') FROM records
                        WHERE status = 'erased' AND id = ANY(%(legacy)s)) AS erased_ids,
                       (SELECT coalesce(array_agg(DISTINCT uri), '{{}}') FROM records
                        WHERE kind = 'source' AND status = 'erased' AND uri = ANY(%(uri_forms)s)) AS erased_uris"""
        ).format(hold=sql.SQL(SCREEN_HOLD)),
            {"held": held, "ids": sorted({w.rid for w in writes} | {w.legacy for w in writes}),
             "legacy": sorted({w.legacy for w in writes}), "forms": sorted({f for w in writes for f in w.forms}),
             "uri_forms": sorted({f for w in writes for f in w.uri_forms})}).fetchone()

    @staticmethod
    def _source_found(w: "_SourceWrite", found: dict) -> tuple[str, dict | None, ReceiptError | None, list[dict]]:
        """One write against `_sources_found`: the source it finds already there (its ID and row, None if it is new),
        the refusal, if any, and the versions it may find in turn (the one with its ID, then the one before 0.2)."""
        rows = found["rows"]
        current = rows.get(w.rid)
        old = rows.get(w.legacy) if not w.tag and w.legacy in rows and \
            rows[w.legacy]["uri"] in (w.uri, *w.uri_forms) else None  # a source an earlier version wrote for this URI
        rid, existing = (w.rid, current) if current or not old else (w.legacy, old)
        refusal = None
        if set(w.forms) & set(found["erased_content"]) or w.legacy in found["erased_ids"]:
            refusal = ErasedSourceError(f"source {w.uri}: this content was erased and cannot be re-ingested")
        elif existing and existing["status"] == "retracted":
            refusal = RetractedSourceError(f"source {w.uri} ({rid[:10]}) was retracted and cannot be re-ingested")
        elif existing and existing["status"] == "erased":
            refusal = ErasedSourceError(f"source {w.uri} ({rid[:10]}) was erased and cannot be re-ingested")
        elif set(w.uri_forms) & set(found["erased_uris"]):
            # Any content at a URI that was erased is refused too (an edited copy would bring the data back).
            refusal = ErasedSourceError(f"{w.uri} was erased; delete it at the source rather than re-ingesting it")
        candidates = [{"id": i, **r} for i, r in ((w.rid, current), (w.legacy, old)) if r]
        return rid, existing, refusal, candidates

    def _put_sources(self, writes: list["_SourceWrite"], *, batch: bool) -> list[str | ReceiptError]:
        """put_source (`batch` False: one write, logged as `put_source` with its URI and labels, inserted in one
        statement) and put_sources (one `put_source_batch` event, inserted by COPY). Distinct IDs."""
        if any(w.scan for w in writes):
            # Screened before the transaction: no lock is held while a scanner (a model, a hosted API) works. Only a
            # hint which writes are new: the transaction decides again, and `_rescreen` under the row's lock. A write
            # found already there, or refused as erased, isn't screened (nor erased content sent to a scanner).
            found = self._sources_found([w for w in writes if w.scan], held=True)
            jobs: list[tuple[_SourceWrite, str | None, dict | None]] = []  # (write, the held version's ID, labels)
            for w in writes:
                if not w.scan:
                    continue
                _, existing, refusal, candidates = self._source_found(w, found)
                if existing is None and refusal is None:
                    jobs.append((w, None, w.labels))
                    continue
                held = next((r for r in candidates if r["status"] == "quarantined" and r["held_by"] == "error"), None)
                if held is not None:
                    # A version a scanner couldn't screen when it was written is screened again now (M3-33), with the
                    # labels it will have once this write's are applied.
                    jobs.append((w, held["id"], tighten(held["own_labels"], w.labels, root=True)
                                 if w.labels else held["own_labels"]))
            for (w, again, _), screen in zip(jobs, self._screen_many([(w.text, w.uri, labels) for w, _, labels in jobs])):
                if again is None:
                    w.screen = screen
                else:
                    w.again = (again, screen)
        try:
            return self._write_sources(writes, batch)
        except psycopg.errors.DeadlockDetected:
            # The URIs' advisory locks order the new versions', the relabels' and the rescreens' URIs, not every row
            # lock a batch takes: a relabel (FOR UPDATE on a URI's sources) can meet a second batch's FOR KEY SHARE on
            # a repeat at that URI, and an erasure's later pass the rows a batch holds (findings BF-1, FV-7). Postgres
            # aborts one; its transaction rolled back whole and its screens are kept on the writes, so it runs once
            # more, asking no scanner twice. A second deadlock is raised.
            return self._write_sources(writes, batch)

    def _write_sources(self, writes: list["_SourceWrite"], batch: bool) -> list[str | ReceiptError]:
        """`_put_sources`' transaction: decide each write under the locks, insert the new ones, apply the repeats."""
        out: dict[str, str | ReceiptError] = {}
        with self.conn.transaction():
            found = self._sources_found(writes)
            decided = {w.rid: self._source_found(w, found) for w in writes}
            new = [w for w in writes if decided[w.rid][1] is None and decided[w.rid][2] is None]
            stricter = {w.rid for w in writes if decided[w.rid][2] is None and decided[w.rid][1] is not None
                        and self._tightens(decided[w.rid][1]["own_labels"], w.labels, w.uri)}
            # The repeats: found by their own ID and not refused (a superseded version is refused below, unlocked).
            reps = {w.rid: decided[w.rid][0] for w in writes if decided[w.rid][1] is not None
                    and decided[w.rid][2] is None and decided[w.rid][1]["status"] != "superseded"}
            rescreened = [w for w in writes if w.rid in reps and w.again is not None and w.again[0] == reps[w.rid]]
            backfilling = any(w.tag and reps[w.rid] == w.rid and decided[w.rid][1].get("version_tag") is None
                              for w in writes if w.rid in reps)
            locked = new + [w for w in writes if w.rid in stricter] + rescreened
            if locked or backfilling:
                # Whatever tombstones, retracts or supersedes a source (an erasure's `_erase_seed` and `_erase_decide`,
                # a cascade's seed lock) holds it FOR UPDATE first. A transaction that writes, or waits, holds what it
                # decides on FOR KEY SHARE (which conflicts only with FOR UPDATE) and decides again on what the lock
                # returns: locked first, the erasure waits for this write and its next pass finds it; locked second,
                # the lock reads the row the erasure left. So a new version waits for an erasure in flight and sees its
                # tombstones (finding AV-1), and a repeat that commits after an erasure, retraction or supersession of
                # its version is refused as one call later would be (FV-7). A repeat in a transaction that writes
                # nothing takes no lock: its one read sees the version live during the call, and an erasure that
                # commits after it erases the version (the steady state of a re-run stays read-only).
                # One statement, in ID order, for the new versions' URIs and content and the repeats' IDs: two
                # statements, each in order, deadlock an erasure that locks between them. The URIs' advisory locks
                # come first, in the lock key's order, for the new versions, the stricter relabels and the rescreens,
                # so two writers of a URI can't both hold the rows and then both supersede, relabel or rescreen (the
                # upgrade to FOR UPDATE, finding BF-1). Left: an erasure's later passes (`_erase_decide`) lock what
                # they find in no order, against the rows this holds; and the tag backfill's FOR NO KEY UPDATE is
                # unordered by these. A deadlock rolls this back whole and `_put_sources` runs it once more.
                with self.conn.pipeline():  # one round trip; run in order, the URIs' locks first
                    if locked:
                        self.conn.execute("""SELECT pg_advisory_xact_lock(hashtext('receiptdb:uri'), k)
                                             FROM (SELECT DISTINCT hashtext(current_schema() || ':' || u) AS k
                                                   FROM unnest(%s::text[]) u) s ORDER BY k""",
                                          (sorted({w.uri for w in locked}),))
                    rows = self.conn.execute(
                        """SELECT id, status, version_tag FROM records
                           WHERE (kind = 'source' AND (uri = ANY(%s) OR content_hash = ANY(%s))) OR id = ANY(%s)
                           ORDER BY id FOR KEY SHARE""",
                        (sorted({u for w in new for u in (w.uri, *w.uri_forms)}),
                         sorted({f for w in new for f in w.forms}), sorted(set(reps.values()))))
                now = {r["id"]: r for r in rows.fetchall()}
                for w in writes:
                    if w.rid in reps and (row := now.get(reps[w.rid])) is not None:
                        decided[w.rid] = self._repeat_locked(w, decided[w.rid], row)
                if new:
                    found = self._sources_found(new)
                    decided |= {w.rid: self._source_found(w, found) for w in new}
            inserts, repeated = [], []
            for w in writes:
                rid, existing, refusal, _ = decided[w.rid]
                if refusal is not None:
                    out[w.rid] = refusal
                elif existing and existing["status"] == "superseded":
                    out[w.rid] = SupersededSourceError(
                        f"source {w.uri} ({rid[:10]}) is a superseded version; reverting to it isn't supported yet")
                elif existing:
                    repeated.append(w)
                else:
                    inserts.append(w)
            for w in inserts:
                if w.screen is None and w.scan:  # new after all (written since the check): screened here
                    w.screen = self._screen(w.text, w.uri, w.labels)
                # What a detector raised is written with the insert, beside the caller's labels (ADR-0032).
                w.detected, w.candidates = (self._merge_detection(None, w.screen[1]) if w.screen is not None
                                            else (None, None))
            for w in self._insert_sources(inserts, batch):
                if w.screen is not None and w.screen[0]:
                    reason, verdicts = w.screen
                    self._set_status(w.rid, "quarantined", f"quarantine: {reason}")
                    self._log("quarantine", w.rid, uri=self._log_uri(w.uri), reason=reason,
                              scanners=[v["scanner"] for v in verdicts if v["outcome"] in ("flagged", "error")])
                    self._store_verdicts(w.rid, verdicts)
                elif w.screen is not None:  # let in: a detector's verdicts are kept, no other scanner's
                    self._store_verdicts(w.rid, scanners_mod.kept_when_active(w.screen[1]))
                if w.candidates:
                    self._store_candidates(w.rid, w.candidates)
            for w in inserts:
                out[w.rid] = w.rid
            # A repeated tagged write found by its own ID names the tag that ID was made with: kept on a version that
            # has none (written before migration 0030, or by an older release during an upgrade), so its receipts'
            # check re-hashes it (M6-27). Only at the write's own URI: a version at `X#Y` written untagged has the ID
            # of `X` tagged `Y` (M6-32), and that tag would stop it re-hashing. Issued only for a version read with no
            # tag (none in steady state); locks only the rows it changes, in ID order; FOR NO KEY UPDATE doesn't wait
            # for the FOR KEY SHARE locks above. Never on a tombstone: an erasure that committed while this waited for
            # the row is seen when the lock re-reads it (finding FV-1), and a tombstone keeps nothing of its own.
            backfill = sorted({(w.rid, w.uri, w.tag) for w in repeated if w.tag and decided[w.rid][0] == w.rid
                               and decided[w.rid][1].get("version_tag") is None})
            if backfill:
                self.conn.execute(
                    """WITH l AS (SELECT r.id, v.tag FROM records r
                                  JOIN unnest(%s::text[], %s::text[], %s::text[]) v(id, uri, tag) ON v.id = r.id AND v.uri = r.uri
                                  WHERE r.version_tag IS NULL AND r.status <> 'erased' ORDER BY r.id
                                  FOR NO KEY UPDATE OF r)
                       UPDATE records r SET version_tag = l.tag FROM l WHERE r.id = l.id""",
                    ([b[0] for b in backfill], [b[1] for b in backfill], [b[2] for b in backfill]))
            # Repeated writes after the new ones, so stricter labels reach a new version at the same URI too (the
            # stricter outcome of the two orders one at a time), in one order (their relabels and rescreens lock rows).
            for w in sorted(repeated, key=lambda w: (w.uri, w.rid)):
                rid, existing, _, _ = decided[w.rid]
                # Stricter labels on a repeated write are applied (to every version at the URI and all derived from
                # them), never dropped; looser ones need an explicit relabel (audit F-15). Compared by meaning: labels
                # equal to the stored ones, spelled differently, change nothing (M3-32). Each version is tightened by
                # what was written, not given this version's labels, which could loosen it (review AR-1).
                if self._tightens(existing["own_labels"], w.labels, w.uri):
                    # Erased while this waited for the relabel's lock (BY-1): the version, or every version at the
                    # URI. Either way the item is refused as erased content is, and the relabel rolled back.
                    try:
                        with self.conn.transaction():
                            self._relabel(w.uri, w.labels, "stricter labels on a repeated write", tighten_each=True)
                            if self.conn.execute(  # checked directly: `impact.records` is a capped list (M5-49)
                                    "SELECT status = 'erased' AS gone FROM records WHERE id = %s", (rid,)).fetchone()["gone"]:
                                raise ErasedSourceError(f"source {w.uri} ({rid[:10]}) was erased while this was written")
                    except ErasedSourceError as e:
                        out[w.rid] = e
                        continue
                if w.again is not None and w.again[0] == rid:
                    self._rescreen(rid, w.uri, w.again[1])
                out[w.rid] = rid
        return [out[w.rid] for w in writes]

    @staticmethod
    def _repeat_locked(w: "_SourceWrite", decision: tuple, row: dict) -> tuple:
        """A repeat decided again on its version as the lock read it (FV-7): erased, retracted or superseded since the
        first read, it is refused as one call later would be (a superseded version by the caller's loop, which may try
        a revert's tag); a release, a quarantine or a hold meanwhile is no refusal. A tag another write kept meanwhile
        needs no backfill."""
        rid, existing, refusal, candidates = decision
        status = row["status"]
        if status != existing["status"] and status in ("erased", "retracted", "superseded"):
            refusal = (ErasedSourceError(f"source {w.uri} ({rid[:10]}) was erased while this was written")
                       if status == "erased" else
                       RetractedSourceError(f"source {w.uri} ({rid[:10]}) was retracted while this was written")
                       if status == "retracted" else None)
            existing = {**existing, "status": status}
        if row["version_tag"] is not None and existing.get("version_tag") is None:
            existing = {**existing, "version_tag": row["version_tag"]}
        return rid, existing, refusal, candidates

    @staticmethod
    def _tightens(own: dict, labels: dict | None, uri: str) -> bool:
        """Whether a repeated write's labels make the stored ones stricter, compared by meaning (M3-32)."""
        stricter = tighten(own, labels, root=True) if labels else None
        return stricter is not None and source_labels(stricter, uri) != source_labels(own, uri)

    def _insert_sources(self, writes: list["_SourceWrite"], batch: bool) -> list["_SourceWrite"]:
        """Insert new sources, in the caller's transaction; returns those inserted (another writer may have been first).
        One: in one statement with its `put_source` event, which names the URI (hashed when the source names data
        subjects: the log can't be edited) and the labels. More: by COPY, with one `put_source_batch` event listing the
        records (no URI: the records hold them, and erasure has nothing in it to redact)."""
        if not batch:
            inserted = []
            for w in writes:
                eff = source_labels(w.labels, w.uri, w.detected)
                logged_uri = self.hasher.keyed(w.uri) if eff.subjects else w.uri
                event = {"uri": logged_uri, "labels": _loggable(w.labels, self.hasher),
                         **({"detected": _loggable_detected(w.detected, self.hasher)} if w.detected else {})}
                if self._insert(w.rid, "source", w.text, w.uri, "source", w.labels, eff, None, None,
                                content_hash=w.stored_hash, event=("put_source", event), detected=w.detected,
                                version_tag=w.tag):
                    inserted.append(w)
            return inserted
        if not writes:
            return []
        rows = []
        effs = [source_labels(w.labels, w.uri, w.detected) for w in writes]
        with self._sealing():  # a row each, in this transaction: the subjects' keys looked up together (M5-58)
            self._prefetch({s for e in effs for s in e.subjects})
            for w, eff in zip(writes, effs):
                rows.append((w.rid, "source", self._seal(w.text, eff.subjects), w.uri, "source", json.dumps(w.labels or {}),
                             eff.trust, eff.license, eff.license_rank, eff.ai_generated, eff.pii, list(eff.origins),
                             json.dumps([list(c) for c in eff.acl]), list(eff.subjects), eff.valid_from, eff.valid_to,
                             json.dumps(self._seal_meta(None, eff.subjects) or {}), "active",
                             json.dumps([list(c) for c in eff.egress]), w.stored_hash, eff.unknown_provenance,
                             json.dumps(w.detected or {}), w.tag))
        if self.write_guard is not None:  # the batch counts whole, before any of it is written
            self.write_guard(self.conn, len(rows), 0,
                             sum(_footprint(r[2], r[16], 0) + len((r[-1] or "").encode()) for r in rows))
        cols = ("id, kind, payload, uri, transform, own_labels, trust, license, license_rank, ai_generated, pii, origins,"
                " acl, subjects, valid_from, valid_to, meta, status, egress, content_hash, unknown_provenance, detected,"
                " version_tag")
        with self.conn.cursor() as cur:
            # COPY into the session-local staging table (emptied first: a caller's open transaction may hold a
            # derive_many's rows in it), then insert what isn't there yet.
            cur.execute(f"CREATE TEMP TABLE IF NOT EXISTS {_stage('records')} (LIKE records INCLUDING DEFAULTS) "
                        f"ON COMMIT DELETE ROWS; DELETE FROM {_stage('records')}")
            with cur.copy(f"COPY {_stage('records')} ({cols}) FROM STDIN") as copy:
                for r in rows:
                    copy.write_row(r)
            done = {r["id"] for r in cur.execute(f"INSERT INTO records ({cols}) SELECT {cols} FROM {_stage('records')} "
                                              "ON CONFLICT (id) DO NOTHING RETURNING id").fetchall()}
        inserted = [w for w in writes if w.rid in done]
        if inserted:  # one event for the batch, listing what it wrote, as derive_batch (decision 15)
            detected = sum(1 for w in inserted if w.detected)  # how many a detector raised on (ADR-0032)
            self._log("put_source_batch", None, count=len(inserted), records=[w.rid for w in inserted],
                      **({"detected": detected} if detected else {}))
        return inserted

    def rescreen(self, rid: str, *, active: bool = False) -> str | None:
        """Screen a stored source again with `scanners` (M3-33), or a document record under a reference, whose text is
        its chunks' texts joined in the order they were written (ADR-0032's amendment for M4-30, D.5). A version a
        scanner couldn't screen (an `error` verdict, held since) is released, with what derives from it, when none flags
        it now (a document record whose reference is still held stays held with it), and held with the new verdicts
        otherwise. With `active`, an active one is screened too, and quarantined
        with everything derived from it if a scanner flags it; a scanner that can't answer leaves it as it is. One a
        scanner flagged, or that someone quarantined, is left for review. A released one keeps no verdicts but a
        detector's, as one that passed when written. Returns `released`, `held`, `passed`, `unscreened` (active, and a
        scanner couldn't answer), or None when there was nothing to screen. put_source and derive_many do this
        themselves for a held version they are given again."""
        if not self.scanners:
            return None
        row = self.conn.execute(f"""SELECT r.kind, r.uri, r.payload, r.own_labels, r.status, {SCREEN_HOLD} AS held_by
                                    FROM records r WHERE r.id = %s""", (rid,)).fetchone()
        if row is None:
            raise NotFoundError(f"no record {rid}")
        held = row["status"] == "quarantined" and row["held_by"] == "error"
        if not (held or (active and row["status"] == "active")):
            return None
        if row["kind"] == "source" and not self._is_reference(row["uri"], row["payload"], False):
            text, uri, labels = self._open(row["payload"]), row["uri"], row["own_labels"]
            if self._unopened(row["payload"], text):
                text = None
        else:  # a reference, or a part of one: its document's text is its chunks'
            root = self._document_root(rid)
            if root is None:
                return None
            uri, labels = root
            texts = self._document_texts([rid], ("active", "quarantined") if held else ("active",))[rid]
            if texts == []:
                return None
            text = None if texts is None else "\n\n".join(texts)
        if text is None:
            raise ReceiptError(f"record {rid[:10]}: its content can't be read here to screen it (crypto-shredding: attach "
                               "the codec with the master key configured)")
        screen = self._screen(text, uri, labels)  # no lock held while a scanner works
        with self.conn.transaction():
            return self._rescreen(rid, uri, screen, active=active)

    def _document_root(self, rid: str) -> tuple[str, dict] | None:
        """A stored document record's root reference (D.2): the URI and the labels to screen it under, or None when the
        record is neither a reference nor a part of one, or its root is sealed and can't be opened now (what the re-screen
        and the personal-data sweep did before M5-53: the sweep counts that source unreadable in its first pass)."""
        row = self.conn.execute(
            """SELECT r.kind, r.uri, r.payload, r.own_labels, p.uri AS root_uri, p.payload AS root_payload,
                      p.own_labels AS root_labels
               FROM records r LEFT JOIN LATERAL (
                   SELECT s.uri, s.payload, s.own_labels FROM edges e JOIN records s ON s.id = e.parent
                   WHERE r.kind = 'part' AND e.child = r.id AND s.kind = 'source' ORDER BY s.id LIMIT 1) p ON true
               WHERE r.id = %s""", (rid,)).fetchone()
        if row is None:
            return None
        if row["kind"] == "source":
            return (row["uri"], row["own_labels"]) if self._is_reference(row["uri"], row["payload"], False) else None
        if row["kind"] == "part" and self._is_reference(row["root_uri"], row["root_payload"], False):
            own = row["own_labels"]
            return row["root_uri"], tighten(row["root_labels"], own, root=True) if own else row["root_labels"]
        return None

    def _rescreen(self, rid: str, uri: str, screen: tuple[str | None, list[dict]], *, active: bool = False) -> str | None:
        """Apply a screen of a stored source, in the caller's transaction, if it is still what the screen was for: held
        for an error (or active, with `active`). The verdicts are replaced, in the transaction that sets the status, so
        a later quarantine by hand is never taken for the scanner's (`SCREEN_HOLD`)."""
        row = self.conn.execute(f"SELECT r.status, {SCREEN_HOLD} AS held_by FROM records r WHERE r.id = %s FOR UPDATE",
                                (rid,)).fetchone()
        reason, verdicts = screen
        flagged = any(v["outcome"] == "flagged" for v in verdicts)
        scanners = [v["scanner"] for v in verdicts if v["outcome"] in ("flagged", "error")]
        # What a detector raised is applied whatever the outcome, as at the insert (ADR-0032).
        if row is not None and row["status"] == "quarantined" and row["held_by"] == "error":
            self.conn.execute("DELETE FROM scan_verdicts WHERE record_id = %s", (rid,))
            if reason is None:  # a source that passes keeps no verdicts but a detector's; the events keep the hold and the release
                impact = self._release("SELECT r.id FROM records r WHERE r.id = %(rid)s", {"rid": rid},
                                       "screened again: nothing flagged it", {"uri": self._log_uri(uri)})
                self._store_verdicts(rid, scanners_mod.kept_when_active(verdicts))
                self._detect_stored(rid, verdicts)
                if any(r == rid for r, _ in impact.records):
                    return "released"
                # A part whose reference is still held stays held with it, under the reason a derive gives (CG-9).
                parent = self.conn.execute(
                    """SELECT e.parent FROM edges e JOIN records p ON p.id = e.parent
                       WHERE e.child = %s AND p.status = 'quarantined' ORDER BY e.parent LIMIT 1""", (rid,)).fetchone()
                if parent is not None:
                    self._set_status(rid, "quarantined", f"quarantine: inherited from {parent['parent'][:10]}")
                return "held"
            self._store_verdicts(rid, verdicts)
            self._set_status(rid, "quarantined", f"quarantine: {reason}")
            self._log("quarantine", rid, uri=self._log_uri(uri), reason=reason, scanners=scanners, again=True)
            self._detect_stored(rid, verdicts)
            return "held"
        if active and row is not None and row["status"] == "active":
            if not flagged:
                if kept := scanners_mod.kept_when_rescanned(verdicts):  # a detector's verdicts replace its earlier ones
                    self._replace_verdicts(rid, kept)
                    self._detect_stored(rid, verdicts)
                return "unscreened" if any(v["outcome"] == "error" for v in verdicts) else "passed"
            self._cascade("SELECT id FROM records WHERE id = %(source)s", {"source": rid}, "quarantined",
                          f"quarantine: {reason}", "quarantine", False, from_statuses=("active",))
            self.conn.execute("DELETE FROM scan_verdicts WHERE record_id = %s", (rid,))
            self._store_verdicts(rid, verdicts)
            self._detect_stored(rid, verdicts)
            return "held"
        return None

    def _screen(self, text: str, uri: str, labels: dict | None, scanners: list | None = None,
                on_error: str | None = None, pii_on_error: str | None = None,
                log_uri: str | None = None) -> tuple[str | None, list[dict]]:
        egress = source_labels(labels, uri).egress
        log_uri = log_uri or self._screen_log_uri(uri, labels)
        listed = self.scanners if scanners is None else scanners
        if not self.detect:  # a run with the detector off (`--pii off`, ADR-0032 point 8)
            listed = [s for s in listed if not getattr(scanners_mod.as_scanner(s), "detector", False)]
        return scanners_mod.run(listed, text, uri, labels, egress, on_error or self.scan_on_error, log_uri=log_uri,
                                pii_on_error=pii_on_error or self.pii_on_error)

    def _screen_log_uri(self, uri: str, labels: dict | None) -> str:
        """The URI a scanner's failure is logged by: hashed when it may name a data subject, as the event log keeps it."""
        return self.hasher.keyed(uri) if (labels or {}).get("subjects") else self._log_uri(uri)

    def _screen_many(self, writes: list[tuple[str, str, dict | None]]) -> list[tuple[str | None, list[dict]]]:
        """`_screen` for each (text, URI, labels), in order: at once, up to RECEIPTDB_SCAN_CONCURRENCY at a time across
        every batch the process screens (CI-2), so a batch of new sources waits for its slowest calls rather than for
        every call one after another (BZ-28); one at a time when the setting is 1. A write of one new source takes no
        slot. When a scanner's breaker is open, the first item is screened alone and the rest after it, so the probe's
        answer decides for the batch rather than holding every item but it (CI-4). The threads run the scanners only:
        what reads the database (the URI to log by) is read here first. Each screen runs in a copy of the caller's
        context (its trace span)."""
        if len(writes) <= 1:
            return [self._screen(*w) for w in writes]
        setting = config.get("RECEIPTDB_SCAN_CONCURRENCY")
        slots = _screen_slots(setting)

        def screen(text, uri, labels, log_uri=None):
            with slots:
                return self._screen(text, uri, labels, log_uri=log_uri)

        first = [screen(*writes[0])] if scanners_mod.any_open(self.scanners) else []
        rest = writes[len(first):]
        bound = min(setting, len(rest))
        if bound <= 1:
            return first + [screen(*w) for w in rest]
        logged = [self._screen_log_uri(uri, labels) for _, uri, labels in rest]
        with concurrent.futures.ThreadPoolExecutor(max_workers=bound, thread_name_prefix="receiptdb-screen") as pool:
            futures = [pool.submit(contextvars.copy_context().run, screen, *w, log_uri=log_uri)
                       for w, log_uri in zip(rest, logged)]
            return first + [f.result() for f in futures]

    def _replace_verdicts(self, rid: str, kept: list[dict]) -> None:
        """An active source's verdicts from a detector, replacing what the same scanners said before, after any other's."""
        names = sorted({v["scanner"] for v in kept})
        self.conn.execute("DELETE FROM scan_verdicts WHERE record_id = %s AND scanner = ANY(%s)", (rid, names))
        start = self.conn.execute("SELECT coalesce(max(position) + 1, 0) AS n FROM scan_verdicts WHERE record_id = %s",
                                  (rid,)).fetchone()["n"]
        self._store_verdicts(rid, kept, start)

    def _merge_detection(self, current: dict | None, verdicts: list[dict]) -> tuple[dict | None, list]:
        """What a screen's detectors raised, merged into a source's `records.detected` (`current`, None for a new
        source): the new value, None when it adds nothing, and the candidates they proposed. A detection only adds, and
        never raises again what a person dismissed on that record (ADR-0032, point 6)."""
        raised, candidates = scanners_mod.detections(verdicts)
        out = dict(current or {})
        dismissed = out.get("dismissed") or {}
        gone = set(dismissed.get("subjects") or {})
        changed = False
        if raised.get("pii") and not out.get("pii") and "pii" not in dismissed:
            out["pii"], changed = True, True
        have = set(out.get("subjects") or ())
        new = [s for s in raised.get("subjects") or () if s not in have and not gone & set(self.hasher.forms(s))]
        if new:
            out["subjects"], changed = sorted(have | set(new)), True
        if changed:
            out["by"] = ",".join(sorted({v["scanner"] for v in verdicts if v.get("raises")}))
            out["at"] = self.now().isoformat()
        return (out if changed else None), candidates

    def _store_candidates(self, rid: str, candidates: list) -> None:
        """The data subjects a detector proposed on a source (`subject_candidates`): `promoted` by the rule when it named
        them, `proposed` otherwise. A row already there keeps its status: a dismissal stands."""
        with self.conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO subject_candidates (record_id, subject, entity_type, score, status, decided_by, decided_at)
                   VALUES (%s, %s, %s, %s, %s, %s, CASE WHEN %s THEN now() END) ON CONFLICT DO NOTHING""",
                [(rid, c.subject, c.entity_type, c.score, "promoted" if c.promoted else "proposed",
                  "rule" if c.promoted else None, c.promoted) for c in candidates])
        if (m := _metrics_mod()) is not None:
            for c in candidates:
                m.observe_candidate("promoted" if c.promoted else "proposed")

    def _store_verdicts(self, rid: str, verdicts: list[dict], start: int = 0) -> None:
        if not verdicts:
            return
        with self.conn.cursor() as cur:
            cur.executemany(
                """INSERT INTO scan_verdicts (record_id, position, scanner, outcome, score, reason, categories, detail)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s) ON CONFLICT DO NOTHING""",
                [(rid, start + i, v["scanner"], v["outcome"], v["score"], v["reason"], v["categories"],
                  json.dumps(v["detail"])) for i, v in enumerate(verdicts)])

    def verdicts(self, rid: str) -> list[dict]:
        """What the ingestion scanners said of a source they quarantined, in the order they ran: each scanner's
        name, outcome (flagged, passed, error, skipped, raised), score, reason, categories and detail; and of an
        active source, what a personal-data detector said (ADR-0032). Empty for a record no scanner quarantined and no
        detector analysed. Readability is the caller's check (`get` with a policy)."""
        rows = self.conn.execute("""SELECT scanner, outcome, score, reason, categories, detail, scanned_at FROM scan_verdicts
                                    WHERE record_id = %s ORDER BY position""", (rid,)).fetchall()
        return [{"scanner": r["scanner"], "outcome": r["outcome"], "score": r["score"], "reason": r["reason"],
                 "categories": list(r["categories"]), "detail": r["detail"], "scanned_at": r["scanned_at"].isoformat()}
                for r in rows]

    def unanalysed(self, ids) -> set[str]:
        """Of the records `ids`, the active ones a personal-data detector couldn't analyse when they were written, let in
        as declared under RECEIPTDB_PII_ON_ERROR=allow with its `error` kept (ADR-0032's amendment for M4-30, A): the
        writers' reports count them as `unanalysed`, and `receipt pii scan` analyses them. Selected as the scan selects:
        a detector's `error` and no `raised` or `passed` from one, so a defence's error kept by a release by hand isn't
        one (CG-2)."""
        names = [scanners_mod.as_scanner(d).name for d in self._detectors()]
        if not names or not ids:
            return set()
        return {r["record_id"] for r in self.conn.execute(
            """SELECT DISTINCT v.record_id FROM scan_verdicts v JOIN records r ON r.id = v.record_id
               WHERE v.record_id = ANY(%(ids)s) AND v.scanner = ANY(%(names)s) AND v.outcome = 'error'
                 AND r.status = 'active'
                 AND NOT EXISTS (SELECT 1 FROM scan_verdicts w WHERE w.record_id = v.record_id
                                 AND w.scanner = v.scanner AND w.outcome IN ('raised', 'passed'))""",
            {"ids": sorted(set(ids)), "names": names})}

    def _detectors(self) -> list:
        """The configured scanners that are personal-data detectors (ADR-0032)."""
        return [s for s in self.scanners if getattr(scanners_mod.as_scanner(s), "detector", False)]

    def _set_status(self, rid: str, status: str, reason: str | None) -> None:
        self.conn.execute(
            "UPDATE records SET status = %s, status_reason = %s, status_changed_at = now() WHERE id = %s",
            (status, reason, rid))

    def put_source_ref(self, uri: str, labels: dict | None = None) -> str:
        """Register a source by URI only, for integrations that see chunks but not the original document.

        Identity is the URI, so the first labels registered for a URI win. The text later derived under it as chunks is
        screened when it is written, on the record that stands for the document (`derive_many`).
        """
        return self.put_source(f"ref:{uri}", uri, labels)

    def _is_reference(self, uri: str | None, payload: str | None, unopened: bool | None = None) -> bool:
        """Whether a source's stored payload makes it a reference: no text of its own, only its URI (`put_source_ref`,
        or the remote LangChain adapter's `ref:<uri>@<digest>`, one per version of the source). A sealed payload that
        can't be opened now says neither: refused, rather than taken for a source with text, whose chunks a screen
        skips (M5-53); a caller that only skips or counts what it can't read passes `unopened`, the answer to give."""
        if uri is None or payload is None:
            return False
        text = self._open(payload)
        if self._unopened(payload, text):
            if unopened is not None:
                return unopened
            raise ReceiptError("a source's content can't be opened, so whether it is a reference can't be told: "
                               + UNOPENED_REASONS[text])
        return _reference_text(uri, text)

    # A derive's text under a reference (ADR-0032's amendment for M4-30, D): what the four framework adapters write, the
    # document's text as chunks of a `part` of a reference (or of the reference itself), is screened as it is written,
    # on the record that stands for the document. Chunks under a source with text aren't: its text was screened whole.

    def _documents(self, prepared: list[tuple], screen: bool = True) -> dict[str, "_Document"]:
        """The document records a derive's chunks stand for, by ID, each screened (`screen`) on the join of its new
        chunks' texts in batch order (D.1, D.2); one held because a scanner couldn't screen it is screened again whole,
        its stored chunks first (D.5). A chunk's document record is its first input in sorted order when that is the
        `part` of a reference or the reference itself; any other chunk, and every other kind, isn't screened. Run before
        the derive's transaction when it opens one, so no lock is held while a scanner works (D.6). Empty with no
        scanner, and for chunks under a source with text (one read of their parents, by key)."""
        if not self.scanners:
            return {}
        batch = {rid: (inputs, it) for rid, inputs, it in prepared}
        chunks = [(rid, inputs) for rid, inputs, it in prepared if it["kind"] == "chunk"]
        if not chunks:
            return {}
        firsts = {inputs[0] for _, inputs in chunks}
        look = firsts | {batch[i][0][0] for i in firsts if i in batch and batch[i][1]["kind"] == "part"}
        rows = {r["id"]: r for r in self.conn.execute(
            f"""SELECT r.id, r.kind, r.uri, CASE WHEN r.kind = 'source' THEN r.payload END AS payload, r.status,
                       r.own_labels, r.detected, {SCREEN_HOLD} AS held_by,
                       p.uri AS root_uri, p.payload AS root_payload, p.own_labels AS root_labels
                FROM records r LEFT JOIN LATERAL (
                    SELECT s.uri, s.payload, s.own_labels FROM edges e JOIN records s ON s.id = e.parent
                    WHERE r.kind = 'part' AND e.child = r.id AND s.kind = 'source' ORDER BY s.id LIMIT 1) p ON true
                WHERE r.id = ANY(%s)""", (sorted(look),))}

        def document(first: str) -> "_Document | None":
            row = rows.get(first)
            if row is None and first in batch:  # a part this batch writes, of a reference
                inputs, it = batch[first]
                src = rows.get(inputs[0])
                if it["kind"] != "part" or src is None or src["kind"] != "source" \
                        or not self._is_reference(src["uri"], src["payload"]):
                    return None
                own = it.get("labels")
                return _Document(first, src["uri"], tighten(src["own_labels"], own, root=True) if own else src["own_labels"],
                                 None)
            if row is None:
                return None
            if row["kind"] == "source" and self._is_reference(row["uri"], row["payload"]):
                return _Document(first, row["uri"], row["own_labels"], row)
            if row["kind"] == "part" and self._is_reference(row["root_uri"], row["root_payload"]):
                own = row["own_labels"]
                return _Document(first, row["root_uri"], tighten(row["root_labels"], own, root=True) if own
                                 else row["root_labels"], row)
            return None

        found = {first: document(first) for first in firsts}
        if not any(found.values()):
            return {}  # chunks under sources with text, the common case: one read, by key
        under = [rid for rid, inputs in chunks if found[inputs[0]] is not None]
        stored = {r["id"] for r in self.conn.execute("SELECT id FROM records WHERE id = ANY(%s)", (under,))}
        seen: set[str] = set()
        for rid, inputs in chunks:
            d = found[inputs[0]]
            if d is not None and rid not in stored and rid not in seen:  # a new chunk: its text is the document's
                seen.add(rid)
                d.texts.append(batch[rid][1]["payload"])
        docs = {i: d for i, d in found.items() if d is not None}
        for d in docs.values():
            if d.row is not None:
                d.again = d.row["status"] == "quarantined" and d.row["held_by"] == "error"
                if d.row["status"] not in ("active", "quarantined"):
                    d.texts = []  # inactive: the derive refuses
        again = [d.doc for d in docs.values() if d.again]
        if again:
            stored = self._document_texts(again, ("active", "quarantined"))
            for i in again:
                if stored.get(i) is None:  # sealed, and no codec here to read it: left held, as it was
                    docs[i].texts = []
                else:
                    docs[i].texts = stored[i] + docs[i].texts
        if not screen:
            return docs
        for d in docs.values():
            if d.texts:
                d.screen = self._screen("\n\n".join(d.texts), d.uri, d.labels)
                d.detected, d.candidates = self._merge_detection(d.row["detected"] if d.row else None, d.screen[1])
        return {i: d for i, d in docs.items() if d.screen is not None}

    def _document_texts(self, ids: list[str], statuses: tuple[str, ...]) -> dict[str, list[str] | None]:
        """Each document record's chunks' texts, in the order they were written (D.5): those in `statuses`. None for one
        whose chunks are sealed and can't be opened here (crypto-shredding without the master key)."""
        out: dict[str, list[str] | None] = {i: [] for i in ids}
        for r in self.conn.execute(
                """SELECT e.parent, c.payload FROM edges e JOIN records c ON c.id = e.child
                   WHERE e.parent = ANY(%s) AND c.kind = 'chunk' AND c.status = ANY(%s)
                   ORDER BY e.parent, c.created_at, c.id""", (sorted(ids), list(statuses))):
            text = self._open(r["payload"])
            if self._unopened(r["payload"], text):
                out[r["parent"]] = None
            elif out[r["parent"]] is not None:
                out[r["parent"]].append(text)
        return out

    def _screen_stored_documents(self, docs: list["_Document"]) -> None:
        """Apply the screens of document records already stored (D.4), in the derive's transaction, before its inputs are
        read, so the new chunks are born as their document record now is: one held for an error is released or held
        again (`_rescreen`); an active one a flag (or an error under `quarantine`) holds is quarantined with the chunks
        it already had, its verdicts kept with the hold; one held otherwise is held by its own screen when that holds
        (CG-1), so a release of what it derives from leaves it held; and what a detector raised is merged in as a
        relabel."""
        for d in sorted(docs, key=lambda d: d.doc):
            if d.again:
                self._rescreen(d.doc, d.uri, d.screen)
                continue
            reason, verdicts = d.screen
            row = self.conn.execute(f"SELECT r.kind, r.status, {SCREEN_HOLD} AS held_by FROM records r "
                                    "WHERE r.id = %s FOR UPDATE", (d.doc,)).fetchone()
            if row is None or row["status"] not in ("active", "quarantined") or row["held_by"] == "error":
                continue  # withdrawn, or held for an error since the screen: its new chunks follow it
            flagged = any(v["outcome"] == "flagged" for v in verdicts)
            if row["status"] == "active":
                if reason:
                    self._cascade("SELECT id FROM records WHERE id = %(record)s", {"record": d.doc}, "quarantined",
                                  f"quarantine: {reason}", "quarantine", False, from_statuses=("active",))
                    self.conn.execute("DELETE FROM scan_verdicts WHERE record_id = %s", (d.doc,))
                    self._store_verdicts(d.doc, verdicts)
                elif kept := scanners_mod.kept_when_active(verdicts):  # a detector's verdicts replace its earlier ones
                    self._replace_verdicts(d.doc, kept)
            elif reason and (flagged or row["held_by"] is None and row["kind"] != "source"):
                # Held, not by its own screen (a part held with its reference, or a reference held by hand), or by an
                # earlier flag: the screen's hold is its own now. A flag replaces a hold by hand, its verdicts with it;
                # an error doesn't: a rescreen that passes would release the reference the hand held. A flag on a
                # flagged record adds its verdicts after the earlier ones, so both texts' flags stay.
                if row["held_by"] is None:
                    self.conn.execute("DELETE FROM scan_verdicts WHERE record_id = %s", (d.doc,))
                start = self.conn.execute("SELECT coalesce(max(position) + 1, 0) AS n FROM scan_verdicts "
                                          "WHERE record_id = %s", (d.doc,)).fetchone()["n"]
                self._store_verdicts(d.doc, verdicts, start)
                self._set_status(d.doc, "quarantined", f"quarantine: {reason}")
                self._log("quarantine", d.doc, reason=reason, record=d.doc, uri=self._log_uri(d.uri), again=True,
                          scanners=[v["scanner"] for v in verdicts if v["outcome"] in ("flagged", "error")])
            self._detect_stored(d.doc, verdicts)

    def held_documents(self, ids) -> list[dict]:
        """Of the document records `ids`, those a scanner holds (D.4): each one's ID, why (`status_reason`), whether it
        was `flagged` or held for an `error`, its verdicts and its metadata (the framework's handle). What an adapter's
        `on_held` reports and the derive routes return. Nothing without scanners: nothing was screened."""
        if not ids or not self.scanners:
            return []
        rows = self.conn.execute(
            f"""SELECT r.id, coalesce(r.uri, r.origins[1]) AS uri, r.status_reason, r.meta, {SCREEN_HOLD} AS held_by
                FROM records r WHERE r.id = ANY(%s) AND r.status = 'quarantined' ORDER BY r.id""",
            (sorted(set(ids)),)).fetchall()
        return [{"id": r["id"], "uri": r["uri"], "reason": (r["status_reason"] or "").removeprefix("quarantine: "),
                 "held_by": r["held_by"], "meta": r["meta"], "verdicts": self.verdicts(r["id"])}
                for r in rows if r["held_by"] is not None]

    def derive(
        self,
        kind: str,
        payload: str,
        inputs: list[str],
        transform: str,
        labels: dict | None = None,
        embedding: list[float] | None = None,
        embedding_model: str | None = None,
        meta: dict | None = None,
        restore: bool = False,
    ) -> str:
        """Record a derived artifact. Labels are inherited from inputs via the label algebra.

        Deriving a record that already exists returns it. If it was retracted, superseded or made
        stale, that raises InactiveRecordError, unless `restore=True` makes it active again (for
        "add after delete" in a vector store). An embedding of an active record is always restored:
        it's a pure function of the record. Erased records are never restored.

        `meta` is free-form metadata stored with the record; it is not part of its identity.
        """
        return self._derive(kind, payload, inputs, transform, labels, embedding, embedding_model, meta, restore)[0]

    def _derive(self, kind, payload, inputs, transform, labels, embedding, embedding_model, meta, restore,
                active_model: str | None = None) -> tuple[str, bool]:
        """`derive`, and whether its insert statement ran (which writes `active_model` as the active index model if
        none is: put_embedding's, in the same statement). Four round trips (M5-29): the transaction, one read of the
        inputs and the prior row with its vector, the insert, the commit."""
        if not inputs:
            raise ReceiptError("derive() needs at least one input; use put_source() for roots")
        if kind == "chunk" and self.scanners and self._documents(
                [(record_id(kind, payload, sorted(set(inputs)), transform, embedding_model), sorted(set(inputs)),
                  {"kind": kind, "payload": payload})], screen=False):
            # Text under a reference is screened on its document record as it is written (ADR-0032's amendment, D).
            return self.derive_many([{"kind": kind, "payload": payload, "inputs": inputs, "transform": transform,
                                      "labels": labels, "embedding": embedding, "embedding_model": embedding_model,
                                      "meta": meta}], restore=restore)[0], False
        labels = self._writing(labels)
        inputs = sorted(set(inputs))
        rid = record_id(kind, payload, inputs, transform, embedding_model)
        if embedding is not None:
            embedding = _clean_vector(embedding)
        with self.conn.transaction():
            # One statement: the inputs share-locked first (an erasure in flight is waited for and its tombstone
            # seen, AV-1), then this record's row locked for update with its vector (the vector check's read).
            parents, prior = [], None
            for row in self.conn.execute(_DERIVE_READ[embedding is not None], {"inputs": inputs, "rid": rid}):
                if row.pop("part") == "input":
                    parents.append({k: row[k] for k in _INPUT_COLUMNS})
                else:
                    prior = row
            if self._after_read is not None:
                self._after_read()
            missing = set(inputs) - {p["id"] for p in parents}
            if missing:
                raise NotFoundError(f"unknown inputs: {sorted(m[:10] for m in missing)}")
            self._check_readable_inputs(parents)  # first: nothing below may reveal an unreadable input exists
            if embedding is not None:
                self._model_dim(embedding_model, len(embedding))
                if prior is not None and prior["vec"] is not None:
                    _same_vector(prior["model"], prior["vec"], embedding)
            bad = [p for p in parents if p["status"] not in ("active", "quarantined")]
            if bad:
                b = bad[0]
                raise TaintedInputError(f"input {b['id'][:10]} is {b['status']} ({b['status_reason']}); refusing to derive {kind}")
            if prior and prior["status"] not in ("active", "quarantined"):
                self._restore(rid, prior, restore, any(p["status"] == "quarantined" for p in parents))
                return rid, False
            if prior and labels and _would_tighten(prior["own_labels"], labels, [_labels(p) for p in parents]):
                raise ReceiptError(f"an identical {kind} ({rid[:10]}) exists with looser labels; it can't be tightened "
                                   "in place: relabel its source, or derive it with a different transform")
            eff = combine(labels, [_labels(p) for p in parents])
            if self._insert(rid, kind, payload, None, transform, labels, eff, embedding, embedding_model, meta,
                            inputs=inputs, event=("derive", {"kind": kind, "transform": transform, "inputs": inputs}),
                            active_model=active_model):
                held = [p for p in parents if p["status"] == "quarantined"]
                if held:  # derivatives of quarantined content are held with it, not refused
                    self._set_status(rid, "quarantined", f"quarantine: inherited from {held[0]['id'][:10]}")
        return rid, True

    def _restore(self, rid: str, row: dict, restore: bool, held: bool) -> None:
        """Bring back an inactive record being derived again (see derive), or refuse."""
        if row["status"] == "erased":
            raise ErasedSourceError(f"{row['kind']} {rid[:10]} was erased and cannot be derived again")
        if row["status"] == "held":  # kept for a legal hold, pending an erasure: never served again (ADR-0018)
            raise InactiveRecordError(f"{row['kind']} {rid[:10]} is held under a legal hold, pending an erasure")
        if not (restore or row["kind"] == "embedding"):
            raise InactiveRecordError(f"{row['kind']} {rid[:10]} is {row['status']} ({row['status_reason']}); "
                                      "pass restore=True to bring it back")
        status = "quarantined" if held else "active"
        self.conn.execute("UPDATE records SET status = %s, status_reason = %s, status_changed_at = now() WHERE id = %s",
                          (status, "quarantine: inherited" if held else None, rid))
        self.conn.execute("""UPDATE rederive_queue SET state = 'skipped', error = 'restored', updated_at = now()
                             WHERE record_id = %s AND state = 'pending'""", (rid,))
        if row["kind"] != "embedding":  # its embeddings were retracted with it and are functions of it
            self.conn.execute(
                """UPDATE records e SET status = %s, status_reason = NULL, status_changed_at = now()
                   FROM edges ed WHERE ed.parent = %s AND ed.child = e.id AND e.kind = 'embedding'
                     AND e.status IN ('retracted', 'superseded')
                     AND NOT EXISTS (SELECT 1 FROM edges o JOIN records p ON p.id = o.parent
                                     WHERE o.child = e.id AND o.parent <> %s AND p.status NOT IN ('active', 'quarantined'))""",
                (status, rid, rid))
        self._log("restore", rid, kind=row["kind"], was=row["status"])

    def derive_many(self, items: list[dict], restore: bool = False) -> list[str]:
        """Record many derived artifacts in one transaction, with the same rules as `derive`.

        Each item is a dict of `derive`'s arguments: ``kind``, ``payload``, ``inputs``, ``transform``,
        and optionally ``labels``, ``embedding``, ``embedding_model``, ``meta``. Inputs may refer to
        records created earlier in the same batch. Nothing is written if any item is invalid.
        Returns record IDs in the same order as `items`. The batch is logged as one `derive_batch` event
        listing the records it wrote, not one event per record.

        New chunks whose document record is the `part` of a reference, or the reference itself, are screened by the
        ledger's scanners before the transaction, their texts joined, on that record, which keeps the verdicts, what a
        detector raised and its candidates, and is held when a scanner holds it, with everything derived from it
        (ADR-0032's amendment for M4-30, D; `held_documents` says which).
        """
        prepared = []
        for it in items:
            if not it.get("inputs"):
                raise ReceiptError("every item needs at least one input; use put_source() for roots")
            inputs = sorted(set(it["inputs"]))
            rid = record_id(it["kind"], it["payload"], inputs, it["transform"], it.get("embedding_model"))
            if it.get("embedding") is not None:
                it = {**it, "embedding": _checked_vector(it["embedding"])}
            if self.access is not None:
                it = {**it, "labels": self._writing(it.get("labels"))}
            prepared.append((rid, inputs, it))
        batch_ids = {rid for rid, _, _ in prepared}
        external = sorted({i for _, inputs, _ in prepared for i in inputs} - batch_ids)
        docs = self._documents(prepared)  # before the transaction: no lock held while a scanner works (D.6)
        with self.conn.transaction():
            if stored_docs := [d for d in docs.values() if not d.new]:
                self._screen_stored_documents(stored_docs)  # first: what the new chunks are born under (D.4)
            # One statement: the external inputs share-locked, then the batch's stored rows with their vectors.
            # Batch items that already exist keep their *stored* status and labels: a batch that re-derives
            # from a retracted or quarantined record must be refused or held, not recomputed as clean.
            rows, stored = [], {}
            for row in self.conn.execute(_BATCH_READ[any(it.get("embedding") is not None for _, _, it in prepared)],
                                         {"external": external, "batch": list(batch_ids)}):
                if row.pop("part") == "input":
                    rows.append({k: row[k] for k in _INPUT_COLUMNS})
                else:
                    stored[row["id"]] = row
            if self._after_read is not None:
                self._after_read()
            known = {r["id"]: r for r in rows}
            missing = set(external) - set(known)
            if missing:
                raise NotFoundError(f"unknown inputs: {sorted(m[:10] for m in missing)}")
            self._check_readable_inputs(rows)  # first: nothing below may reveal an unreadable input exists
            for model, dim in sorted({(it.get("embedding_model"), len(it["embedding"]))
                                      for _, _, it in prepared if it.get("embedding") is not None}, key=str):
                self._model_dim(model, dim)
            for rid, _, it in prepared:  # the vector check, from the stored rows' vectors
                if it.get("embedding") is not None and rid in stored and stored[rid]["vec"] is not None:
                    _same_vector(stored[rid]["model"], stored[rid]["vec"], it["embedding"])
            bad = [r for r in rows if r["status"] not in ("active", "quarantined")]
            if bad:
                b = bad[0]
                raise TaintedInputError(f"input {b['id'][:10]} is {b['status']} ({b['status_reason']}); refusing to derive")
            held: dict[str, str] = {r["id"]: r["id"] for r in rows if r["status"] == "quarantined"}
            status = {rid: r["status"] for rid, r in known.items()}
            reason = {rid: r["status_reason"] for rid, r in known.items()}
            labels: dict[str, Labels] = {rid: _labels(r) for rid, r in known.items()}
            new_records, new_edges, new_vectors, events = [], [], [], []
            written: set[str] = set()
            # A batch's items mostly share their own labels and their parents' (a document's chunks, their
            # embeddings): `combine` is pure in both, so each distinct pair is combined once, with its ACL's and
            # egress's JSON (M5-35, P30). Keyed on the own labels' canonical JSON, since a key with a label floor
            # gives every item own labels; an item with a detection, or whose own labels can't be JSON-encoded, isn't memoised.
            inherited: dict[tuple, tuple[Labels, str, str]] = {}
            with self._sealing():  # every row's seal in this transaction: the subjects' keys looked up together (M5-58)
                self._prefetch(_batch_subjects(prepared, labels))
                for rid, inputs, it in prepared:  # items may depend on earlier items in the batch
                    unresolved = [i for i in inputs if i not in labels]
                    if unresolved:
                        raise ReceiptError(f"input {unresolved[0][:10]} must come earlier in the batch")
                    tainted = [i for i in inputs if status[i] not in ("active", "quarantined")]
                    if tainted:
                        raise TaintedInputError(f"input {tainted[0][:10]} is {status[tainted[0]]} ({reason[tainted[0]]}); "
                                                "refusing to derive")
                    if rid in stored:
                        r = stored[rid]
                        if r["status"] in ("active", "quarantined") and it.get("labels") and \
                                _would_tighten(r["own_labels"], it["labels"], [labels[i] for i in inputs]):
                            raise ReceiptError(f"an identical {it['kind']} ({rid[:10]}) exists with looser labels; relabel "
                                               "its source, or derive it with a different transform")
                        if r["status"] not in ("active", "quarantined"):
                            origin = next((held[i] for i in inputs if i in held), None)
                            self._restore(rid, {**r, "kind": it["kind"]}, restore, origin is not None)
                            r = {**r, "status": "quarantined" if origin else "active", "status_reason": None}
                        labels[rid], status[rid], reason[rid] = _labels(r), r["status"], r["status_reason"]
                        if r["status"] == "quarantined":
                            held[rid] = rid
                        continue
                    if rid in written:
                        continue
                    written.add(rid)
                    doc = docs.get(rid)  # a part of a reference this batch writes, screened on its chunks (D)
                    detected = doc.detected if doc is not None else None
                    parents = [labels[i] for i in inputs]
                    key = None
                    if not detected:
                        try:
                            key = (json.dumps(it.get("labels") or {}, sort_keys=True), tuple(parents))
                        except (TypeError, ValueError):  # not JSON (combine says why, or the row's own JSON does)
                            key = None
                    hit = inherited.get(key) if key is not None else None
                    if hit is None:
                        eff = combine(_derived_own(it.get("labels"), detected), parents)
                        hit = (eff, json.dumps([list(c) for c in eff.acl]), json.dumps([list(c) for c in eff.egress]))
                        if key is not None:
                            inherited[key] = hit
                    eff, acl_json, egress_json = hit
                    labels[rid] = eff
                    origin = next((held[i] for i in inputs if i in held), None)
                    hold = doc.screen[0] if doc is not None else None  # its own screen holds it, whatever its inputs' status
                    if origin or hold:
                        held[rid] = rid if hold else origin
                    status[rid] = "quarantined" if origin or hold else "active"
                    reason[rid] = None
                    new_records.append((rid, it["kind"], self._seal(it["payload"], eff.subjects), it["transform"],
                                        _json_or_empty(it.get("labels")),
                                        eff.trust, eff.license, eff.license_rank, eff.ai_generated, eff.pii,
                                        list(eff.origins), acl_json, list(eff.subjects),
                                        eff.valid_from, eff.valid_to,
                                        it.get("embedding_model"), _json_or_empty(self._seal_meta(it.get("meta"), eff.subjects)),
                                        "quarantined" if origin or hold else "active",
                                        f"quarantine: {hold}" if hold else
                                        f"quarantine: inherited from {origin[:10]}" if origin else None,
                                        egress_json, eff.unknown_provenance, _json_or_empty(detected)))
                    new_edges += [(rid, i) for i in inputs]
                    if it.get("embedding") is not None:
                        new_vectors.append((rid, it["embedding_model"], _HalfvecBytes(_halfvec_binary(it["embedding"])),
                                            eff.subjects, it["embedding"]))
                    events.append((rid, it["kind"], it["transform"]))
            if new_records and self.write_guard is not None:  # the batch counts whole, before any of it is written
                self.write_guard(self.conn, len(new_records), len(new_vectors),
                                 sum(_footprint(r[2], r[16], 0) for r in new_records)
                                 + sum(_footprint("", "", len(v[4])) for v in new_vectors))
            models = {it["embedding_model"] for _, _, it in prepared if it.get("embedding") is not None}
            # One event for the batch, listing what it wrote (decision 15, roadmap M2-27): every write stays
            # in the log, and in Enterprise's hash chain, at a fraction of one event per record. The list is
            # `records`, not `ids`: erasure never needs to find these events (they carry no reason or URI to
            # redact), and under `ids` they would fill events_ids_idx and tip the redaction's plan to a scan of
            # the whole log. Inputs are in `edges`.
            # The document records it screened (D.7), by ID, and how many a detector raised on: never a text.
            screened = sorted(docs)
            raised = sum(1 for d in docs.values() if d.detected)
            detail = json.dumps(self._chainable({
                "count": len(events), "records": [rid for rid, _, _ in events],
                "kinds": dict(Counter(kind for _, kind, _ in events)),
                "transforms": sorted({t for _, _, t in events}),
                **({"screened": screened} if screened else {}),
                **({"detected": raised} if raised else {})})) if events else None
            kept = None
            if not new_records:  # nothing new: only the active model, as the staged path's pipeline wrote it
                if models:  # the first model ever written becomes the active one (the smallest name, as below)
                    self.conn.execute("INSERT INTO settings (key, value) VALUES ('active_embedding_model', %s) "
                                      "ON CONFLICT DO NOTHING", (sorted(models)[0],))
            elif len(new_records) <= ONE_STATEMENT_WRITES:
                kept = self._write_one(new_records[0], [parent for _, parent in new_edges],
                                       new_vectors[0][:3] if new_vectors else None, sorted(models)[:1], detail)
            else:
                kept = self._write_staged(new_records, new_edges, new_vectors, models, detail)
            for d in sorted((d for d in docs.values() if d.new and d.doc in written), key=lambda d: d.doc):
                reason_, verdicts = d.screen
                if status[d.doc] == "quarantined" and held[d.doc] == d.doc:  # held by its own screen (D.4)
                    self._set_status(d.doc, "quarantined", f"quarantine: {reason_}")  # stamps the hold's time
                    self._log("quarantine", d.doc, reason=reason_, record=d.doc, uri=self._log_uri(d.uri),
                              scanners=[v["scanner"] for v in verdicts if v["outcome"] in ("flagged", "error")])
                    self._store_verdicts(d.doc, verdicts)
                else:
                    self._store_verdicts(d.doc, scanners_mod.kept_when_active(verdicts))
                if d.candidates:
                    self._store_candidates(d.doc, d.candidates)
            self._keep_vectors([(rid, model, floats, subjects) for rid, model, _, subjects, floats in new_vectors], kept)
        if len(prepared) > 1:  # a batch; `derive`'s one record is a single write, left to the list (M5-43)
            self._merge_acl_pending_list()
        return [rid for rid, _, _ in prepared]

    def _merge_acl_pending_list(self) -> None:
        """Merge the ACL index's GIN pending list into its tree, at the end of a batch write (M5-43, perf P24).

        `records_acl_principals_idx` keeps GIN's default `fastupdate = on` (migration 0027): an insert appends its
        entries to the pending list, which is cheaper to write than the tree (the 1M load 13% faster, its WAL 47% less,
        than with 0026's `fastupdate = off`) but read whole by every scan of the index, a restricted caller's
        filter-first search and the selectivity count, until a vacuum or the insert that passes `gin_pending_list_limit`
        merges it. A batch (`derive_many`, so `embed_many`, `put_sources`, a relabel's cascade) merges what it left, so
        a search right after reads the tree alone; a single write leaves its few entries to the next merge. About
        0.3 ms when the list is empty, 0.6 ms after a batch of 1,000 restricted records (the builder's database).

        One statement, one round trip, inside the caller's transaction or on its own: the index is named in this
        ledger's schema (a tenant's has its own). The function needs the index's owner (or a member of the owning
        role), the role migrations run as; the statement checks that first rather than be refused, so a role that
        isn't leaves the caller's transaction usable. That answer is kept per database, role and schema for the
        process (`_ACL_INDEX_OWNED`; the server builds a ledger per request): a role that isn't is logged once and
        not asked again, its lists left to autovacuum (`receipt config check` warns of it)."""
        if not self._merges_acl:
            return
        key = _acl_owned_key(self.conn, self.schema())
        if _ACL_INDEX_OWNED.get(key) is False:
            return
        row = self.conn.execute(
            "SELECT CASE WHEN pg_has_role(relowner, 'USAGE') THEN gin_clean_pending_list(oid) END AS pages, "
            "current_user AS role FROM pg_class "
            "WHERE oid = to_regclass(format('%%I.records_acl_principals_idx', %s::text))", (self.schema(),)).fetchone()
        if row is None:
            return
        owned = row["pages"] is not None
        if not owned and _ACL_INDEX_OWNED.get(key) is not False:  # first seen, or revoked since it merged
            log.warning("the ACL index's pending list is left to autovacuum: role %s doesn't own %s's, so may not merge "
                        "it", row["role"], self.schema())
        _ACL_INDEX_OWNED[key] = owned

    def _write_one(self, record: tuple, parents: list[str], vector: tuple | None, active: list[str],
                   detail: str) -> bool:
        """derive_many's write of one new record (M5-29), as one statement from parameters: the staged path's
        statements, no staging tables and no COPY. The edges, the vector and the event are written as the staged
        path writes them (unconditionally, so a concurrent batch writing the same record behaves the same), the
        vector in binary, the same bytes as its COPY. Returns `kept`, the sealing marker as this statement read it
        (`_KEPT`, after taking its lock on `vectors`: see `_insert`)."""
        params = dict(zip(_BATCH_COLUMNS, record))
        parts = [f"""r AS (INSERT INTO records ({_BATCH_COLS}) VALUES ({", ".join(f"%({c})s" for c in _BATCH_COLUMNS)})
                          ON CONFLICT (id) DO NOTHING)""",
                 "e AS (INSERT INTO edges (child, parent) SELECT %(id)s, unnest(%(parents)s::text[]) ON CONFLICT DO NOTHING)"]
        params["parents"] = parents
        if vector is not None:
            self._halfvec_oid()  # the dumper that sends _HalfvecBytes as halfvec, in binary
            params["vmodel"], params["vec"] = vector[1], vector[2]
            parts.append("v AS (INSERT INTO vectors (id, model, embedding) VALUES (%(id)s, %(vmodel)s, %(vec)s) "
                         "ON CONFLICT (id) DO NOTHING)")
        if active:
            params["active"] = active[0]
            parts.append("s AS (INSERT INTO settings (key, value) VALUES ('active_embedding_model', %(active)s) "
                         "ON CONFLICT DO NOTHING)")
        params["detail"] = detail
        parts.append("ev AS (INSERT INTO events (op, record_id, detail) VALUES ('derive_batch', NULL, %(detail)s))")
        return self.conn.execute(f"WITH {', '.join(parts)} SELECT {_KEPT} AS kept", params).fetchone()["kept"]

    def _write_staged(self, new_records: list[tuple], new_edges: list[tuple], new_vectors: list[tuple],
                      models: set[str], detail: str) -> bool:
        """derive_many's write of many new records: COPY into session-local staging tables, then insert with
        ON CONFLICT DO NOTHING, so two concurrent batches containing the same record don't fail with a unique
        violation. Returns `kept`, read with the event after the vectors' insert (see `_insert`)."""
        halfvec = self._halfvec_oid() if new_vectors else None  # before the cursor: it takes the adapters then
        with self.conn.cursor() as cur:
            cur.execute(f"CREATE TEMP TABLE IF NOT EXISTS {_stage('records')} (LIKE records INCLUDING DEFAULTS) ON COMMIT DELETE ROWS;"
                        f"CREATE TEMP TABLE IF NOT EXISTS {_stage('edges')} (LIKE edges) ON COMMIT DELETE ROWS;"
                        f"CREATE TEMP TABLE IF NOT EXISTS {_stage('vectors')} (LIKE vectors INCLUDING DEFAULTS) ON COMMIT DELETE ROWS")
            with cur.copy(f"COPY {_stage('records')} ({_BATCH_COLS}) FROM STDIN") as copy:
                for r in new_records:
                    copy.write_row(r)
            with cur.copy(f"COPY {_stage('edges')} (child, parent) FROM STDIN") as copy:
                for e in new_edges:
                    copy.write_row(e)
            if new_vectors:  # binary: the vectors go as halfvec bytes, not as text (P4)
                with cur.copy(f"COPY {_stage('vectors')} (id, model, embedding) FROM STDIN (FORMAT BINARY)") as copy:
                    copy.set_types(["text", "text", halfvec])
                    for v in new_vectors:
                        copy.write_row(v[:3])
            # Nothing below waits on a result: one round trip for all of it. The event and the sealed read are one
            # statement after it: nothing more goes in the pipeline (M5-37: psycopg retakes the GIL per command).
            with self.conn.pipeline():
                cur.execute(f"INSERT INTO records ({_BATCH_COLS}) SELECT {_BATCH_COLS} FROM {_stage('records')} ON CONFLICT (id) DO NOTHING")
                cur.execute(f"INSERT INTO edges SELECT * FROM {_stage('edges')} ON CONFLICT DO NOTHING")
                cur.execute(f"INSERT INTO vectors (id, model, embedding) SELECT id, model, embedding FROM {_stage('vectors')} "
                            "ON CONFLICT (id) DO NOTHING")
                for model in sorted(models):  # the first model ever written becomes the active one
                    cur.execute("INSERT INTO settings (key, value) VALUES ('active_embedding_model', %s) "
                                "ON CONFLICT DO NOTHING", (model,))
            return cur.execute("WITH ev AS (INSERT INTO events (op, record_id, detail) VALUES ('derive_batch', NULL, %s)) "
                               f"SELECT {_KEPT} AS kept", (detail,)).fetchone()["kept"]

    def embed(self, rid: str, embedder: Embedder) -> str:
        """Embed a record's payload. The first embedding ever written sets the active index model.

        Idempotent, and a vector already computed by the same model for identical text is reused,
        so re-ingesting a new version of a document only computes vectors for text that changed.
        """
        text = self.opened_payloads([rid])
        if rid not in text:
            raise ReceiptError(f"unknown record {rid[:10]}")
        row = {"payload": text[rid]}
        existing = self.conn.execute(
            """SELECT e.id FROM edges ed JOIN records e ON e.id = ed.child
               WHERE ed.parent = %s AND e.kind = 'embedding' AND e.embedding_model = %s AND e.status = 'active'""",
            (rid, embedder.model),
        ).fetchone()
        if existing:
            return existing["id"]
        if row["payload"] is None:  # never an embedding of the marker (M5-09 F6)
            raise ReceiptError(f"can't embed record {rid[:10]}: its content can't be opened (its key destroyed, or not "
                               "in the key store)")
        cached = self.conn.execute(  # only vectors this ledger computed itself, never supplied ones
            """SELECT v.embedding::text AS vec FROM records p
               JOIN edges ed ON ed.parent = p.id JOIN vectors v ON v.id = ed.child JOIN records e ON e.id = v.id
               WHERE md5(p.payload) = md5(%s) AND p.payload = %s AND p.kind NOT IN ('source', 'embedding')
                 AND v.model = %s AND NOT e.meta ? 'supplied' LIMIT 1""",
            (row["payload"], row["payload"], embedder.model),
        ).fetchone()
        if not cached:
            self._check_embed_egress([rid], embedder)
        vector = _parse_vec(cached["vec"]) if cached else embedder.embed(row["payload"])
        return self._put_embedding(rid, vector, embedder.model)

    def _check_embed_egress(self, rids: list[str], embedder: Embedder) -> None:
        """Refuse, before anything is sent, to embed records whose egress labels don't allow the embedder's
        destination (GB-8: `--egress local` is for documents that must never reach a hosted model, an embeddings
        endpoint included). An embedder in the process has none, and is never refused."""
        from .embedders import destination_of
        if not rids or (destination := destination_of(embedder)) is None:
            return
        refused = sorted(r["id"] for r in self.conn.execute("SELECT id, egress FROM records WHERE id = ANY(%s)",
                                                            (list(rids),))
                         if not may_send(tuple(tuple(c) for c in r["egress"] or []), destination))
        if refused:
            raise EgressError(f"the egress labels of {plural(len(refused), 'record')} don't allow the embedder "
                              f"{embedder.model} (destination {destination!r}), so nothing was sent to it: use an "
                              "embedder they allow, one in the process or on this machine "
                              f"({', '.join(r[:10] for r in refused[:5])}{', ...' if len(refused) > 5 else ''})")

    def embedding_vectors(self, texts: list[str], embedder: Embedder) -> dict[str, list[float]]:
        """The vectors `embed_many` would give `texts`, by text: cached ones reused, the rest from the model, in one call
        (`embedder.embed_many` when it has it). Writes nothing, so a caller can ask before taking a lock and hand the
        result to `embed_many(vectors=...)`, keeping the model's latency out of its transaction (CI-1)."""
        texts = list(dict.fromkeys(texts))
        model = embedder.model
        vectors = {r["payload"]: _parse_vec(r["vec"]) for r in self.conn.execute(
            """SELECT DISTINCT ON (p.payload) p.payload, v.embedding::text AS vec FROM records p
               JOIN edges ed ON ed.parent = p.id JOIN vectors v ON v.id = ed.child JOIN records e ON e.id = v.id
               WHERE md5(p.payload) = ANY(ARRAY(SELECT md5(t) FROM unnest(%s::text[]) t)) AND p.payload = ANY(%s)
                 AND p.kind NOT IN ('source', 'embedding') AND v.model = %s AND NOT e.meta ? 'supplied'""",
            (texts, texts, model))} if texts else {}
        to_compute = [t for t in texts if t not in vectors]
        if to_compute:
            batch = getattr(embedder, "embed_many", None)
            computed = batch(to_compute) if batch else [embedder.embed(t) for t in to_compute]
            vectors.update(zip(to_compute, computed))
        return vectors

    def embed_many(self, rids: list[str], embedder: Embedder,
                   vectors: dict[str, list[float]] | None = None) -> list[str]:
        """Batch version of `embed`: one embedding per record, reusing existing and cached vectors.

        Uses `embedder.embed_many(texts)` when the embedder has it (one model call for the batch).
        `vectors` (text -> vector, from `embedding_vectors` with the same embedder) are used before the cache and the
        model. Returns embedding record IDs in the same order as `rids`.
        """
        if not rids:
            return []
        model = embedder.model
        payloads = self.opened_payloads(rids)
        missing = set(rids) - set(payloads)
        if missing:
            raise ReceiptError(f"unknown records: {sorted(m[:10] for m in missing)}")
        # Start from this batch's edges, then look children up by ID, one indexed lookup per ID (`OFFSET 0`
        # keeps each lookup a subquery, so the planner can't merge it into a join): with
        # `= ANY(<hundreds of IDs>)` and stale statistics (a large ingest before autovacuum analyzes), the
        # planner assumes each ID matches 0.5% of the table and reads all of `edges`, or every embedding
        # of the model, which grows with the ledger (tests/test_plans.py).
        # The child lookup carries the primary key alone: with the model and status in the predicate too,
        # the planner has been seen to walk the (embedding_model, status) index once per child instead.
        have = {r["parent"]: r["id"] for r in self.conn.execute(
            """WITH kids AS MATERIALIZED (
                   SELECT u.id AS parent, ed.child FROM unnest(%s::text[]) u(id)
                   CROSS JOIN LATERAL (SELECT child FROM edges WHERE parent = u.id OFFSET 0) ed)
               SELECT k.parent, e.id, e.kind, e.embedding_model, e.status FROM kids k
               CROSS JOIN LATERAL (SELECT id, kind, embedding_model, status FROM records e WHERE e.id = k.child OFFSET 0) e""",
            (list(rids),)) if r["kind"] == "embedding" and r["embedding_model"] == model and r["status"] == "active"}
        need = list(dict.fromkeys(r for r in rids if r not in have))
        sealed = [r for r in need if payloads[r] is None]
        if sealed:  # never an embedding of the marker (M5-09 F6)
            raise ReceiptError(f"can't embed {plural(len(sealed), 'record')} whose content can't be opened (its key "
                               f"destroyed, or not in the key store): {sorted(r[:10] for r in sealed)}")
        given = vectors or {}
        vectors = {payloads[r]: given[payloads[r]] for r in need if payloads[r] in given}
        self._check_embed_egress([r for r in need if payloads[r] not in vectors], embedder)
        vectors.update(self.embedding_vectors([payloads[r] for r in need if payloads[r] not in vectors], embedder))
        new_ids = self.derive_many([
            {"kind": "embedding", "payload": "", "inputs": [r], "transform": f"embed:{model}",
             "embedding": list(vectors[payloads[r]]), "embedding_model": model}
            for r in need
        ])
        have.update(zip(need, new_ids))
        return [have[r] for r in rids]

    def _model_dim(self, model: str, dim: int | None = None) -> int | None:
        """The vector dimension of `model`, fixed by its first vector. With `dim`, check it (and record
        it if it's the first); a mismatch raises instead of breaking every later search."""
        cached = _DIM_CACHE.get((self.schema(), model))
        if cached is not None:
            if dim is not None and dim != cached:
                raise ReceiptError(f"{model} vectors have dimension {cached}, not {dim}")
            return cached
        key = f"embedding_dim:{model}"
        row = self.conn.execute("SELECT value FROM settings WHERE key = %s", (key,)).fetchone()
        known = int(row["value"]) if row else None
        if known is None:
            first = self.conn.execute("SELECT vector_dims(embedding) AS d FROM vectors WHERE model = %s LIMIT 1",
                                      (model,)).fetchone()  # ledgers from before this was recorded
            known = first["d"] if first else None
            if dim is not None:  # only on writes: searches may run on a read replica
                self.conn.execute("INSERT INTO settings (key, value) VALUES (%s, %s) ON CONFLICT (key) DO NOTHING",
                                  (key, str(known or dim)))
                known = int(self.conn.execute("SELECT value FROM settings WHERE key = %s", (key,)).fetchone()["value"])
        if dim is not None and known is not None and dim != known:
            raise ReceiptError(f"{model} vectors have dimension {known}, not {dim}")
        if known is not None:
            _DIM_CACHE[(self.schema(), model)] = known  # recorded once, never changed
        return known

    def put_embedding(self, rid: str, vector: list[float], model: str, index: bool = True) -> str:
        """Store a vector computed elsewhere (e.g. by a framework) as an embedding record of `rid`.

        `index=False` stores it outside the main search index (it won't set the active model),
        for side indexes such as the answer cache. Storing a different vector for a record that
        already has one from `model` raises; retract the old embedding first. Supplied vectors are
        never reused for other records with the same text.
        """
        return self._put_embedding(rid, vector, model, index, supplied=True)

    def _put_embedding(self, rid: str, vector: list[float], model: str, index: bool = True,
                       supplied: bool = False) -> str:
        eid, ran = self._derive("embedding", "", [rid], f"embed:{model}", None, vector, model,
                                {"supplied": True} if supplied else None, False, active_model=model if index else None)
        if not index or ran:  # the insert's statement made it the active model if none was
            return eid
        with self.conn.transaction():  # an embedding that already existed (restored): no insert ran
            self.conn.execute(
                "INSERT INTO settings (key, value) VALUES ('active_embedding_model', %s) ON CONFLICT DO NOTHING",
                (model,),
            )
        return eid

    # -------------------------------------------------------------- read path

    # -------------------------------------------------------- sealed vectors

    def _halfvec_oid(self) -> int:
        """halfvec's type OID in this database (pgvector's, so it differs between databases: looked up once per
        database per process), and a dumper on this connection that sends _HalfvecBytes as they are, in binary.
        Call it before opening the cursor that copies: a cursor takes the connection's adapters when it opens."""
        info = self.conn.info
        key = (info.host, info.port, info.dbname)
        oid = _HALFVEC_OIDS.get(key)
        if oid is None:
            oid = _HALFVEC_OIDS[key] = self.conn.execute("SELECT 'halfvec'::regtype::oid AS o").fetchone()["o"]
        dumper = _halfvec_dumper(oid)
        self.conn.adapters.register_dumper(None, dumper)  # by OID, for the COPY's set_types
        self.conn.adapters.register_dumper(_HalfvecBytes, dumper)  # by class, for a parameter (M5-29)
        return oid

    def _vectors_sealed(self) -> bool:
        # Only "sealed" is cached: sealing is one-way, and another process may seal the ledger at any time.
        if not getattr(self, "_sealed_flag", False):
            self._sealed_flag = self.conn.execute(
                "SELECT 1 FROM settings WHERE key = 'vectors_sealed'").fetchone() is not None
        return self._sealed_flag

    def _vectors_kept(self) -> bool:
        """Whether new vectors get a durable copy: from the moment `seal_vectors` starts converting the ledger."""
        if not getattr(self, "_kept_flag", False):  # only True is cached, as for "sealed"
            self._kept_flag = self.conn.execute(
                "SELECT 1 FROM settings WHERE key IN ('vectors_sealing', 'vectors_sealed')").fetchone() is not None
        return self._kept_flag

    def _keep_vectors(self, rows: list[tuple], kept: bool | None = None) -> None:
        """With sealed vectors, keep the durable copy of new vectors: (id, model, vector text, subjects). `kept` is
        the marker as the insert's own statement read it (`_KEPT`), None to read it here."""
        if kept:
            self._kept_flag = True  # only True is cached
        if not rows or not (self._vectors_kept() if kept is None else kept):
            return
        if self.codec is None:
            raise ReceiptError("this ledger's vectors are sealed (or being sealed): writing them needs crypto-shredding "
                               "(the master key and licence) so they can be kept")
        self._stage_vector_store()
        self._store_vectors([(rid, model, _pack_vec(vec), subjects) for rid, model, vec, subjects in rows])

    def _stage_vector_store(self) -> None:
        self.conn.execute(f"CREATE TEMP TABLE IF NOT EXISTS {_stage('vector_store')} (LIKE vector_store) ON COMMIT DELETE ROWS")

    def _store_vectors(self, rows: list[tuple]) -> None:
        """Write durable copies: (id, model, packed vector, subjects), sealed where there are subjects."""
        personal = [i for i, r in enumerate(rows) if r[3]]
        sealed = dict(zip(personal, self.codec.encrypt_many([(rows[i][2], tuple(rows[i][3])) for i in personal])
                          if hasattr(self.codec, "encrypt_many") else
                          [self.codec.encrypt(rows[i][2], tuple(rows[i][3])) for i in personal]))
        with self.conn.cursor() as cur:
            with cur.copy(f"COPY {_stage('vector_store')} (id, model, data) FROM STDIN") as copy:
                for i, (rid, model, packed, _) in enumerate(rows):
                    copy.write_row((rid, model, sealed.get(i, packed)))
            cur.execute(f"INSERT INTO vector_store SELECT * FROM {_stage('vector_store')} ON CONFLICT (id) DO NOTHING")
            cur.execute(f"DELETE FROM {_stage('vector_store')}")

    def seal_vectors(self, batch: int = 2000) -> bool | None:
        """Keep vectors about data subjects only sealed on durable storage (Enterprise crypto-shredding).

        Every vector gets a durable copy in `vector_store`, sealed under its subjects' keys when it has
        any; `vectors`, which search and the HNSW indexes use, becomes UNLOGGED. Unlogged data never
        reaches the WAL, WAL archives, base backups (pg_basebackup) or streaming replicas (a disk or
        volume snapshot does copy its files), so after a crash, failover or base-backup restore
        `vectors` is empty and `rebuild_vectors()` refills it from the copies: those of subjects erased
        since (their keys destroyed) can't be opened and stay gone. Logical backups must skip unlogged data (`pg_dump
        --no-unlogged-table-data`).

        Writes and searches go on while it runs (roadmap M3-03): a marker makes every writer keep the
        copies of new vectors from then on, the existing ones are copied in batches of their own, and
        only the last step holds a lock on `vectors`: the copies of what was written meanwhile, then the
        switch to UNLOGGED (a rewrite of the table, during which searches wait). A vector write in flight
        across that last step can fail with a deadlock (its read holds a lock the switch waits for) and must be
        retried; nothing is lost. A conversion cut short
        resumes where it stopped. Idempotent; returns True when this call converted the ledger, False
        when it already was, None while another process is converting it (an advisory lock, needing a
        session of its own: never through a transaction pooler).
        """
        if self.codec is None:
            raise ReceiptError("sealing vectors needs crypto-shredding (a content codec)")
        if self._vectors_sealed():
            return False
        lock = "receiptdb:vectors:" + self.conn.execute("SELECT current_schema() AS s").fetchone()["s"]  # rebuild_vectors' too
        if not self.conn.execute("SELECT pg_try_advisory_lock(hashtext(%s)) AS ok", (lock,)).fetchone()["ok"]:
            return None
        try:
            if self.conn.execute("SELECT 1 FROM settings WHERE key = 'vectors_sealed'").fetchone():
                self._sealed_flag = True
                return False  # another process converted it first
            self.conn.execute("INSERT INTO settings (key, value) VALUES ('vectors_sealing', now()::text) ON CONFLICT DO NOTHING")

            # A writer reads the marker in its vector's insert statement (`_KEPT`, M5-29), so one that missed it has
            # a row the copies below may not have reached: the last step copies those, under the lock.
            def copy(locked: bool) -> None:
                last = ""
                while True:
                    with self.conn.transaction():
                        self._stage_vector_store()
                        # FOR SHARE: an erasure or relabel of these records waits for this batch, or has already won.
                        # The records only (`OF r`): an erasure locks the record before it deletes the search row, so
                        # locking the row first and the record second could deadlock with one (Fable on F6, S-B).
                        rows = self.conn.execute(sql.SQL(
                            """SELECT v.id, v.model, v.embedding::text AS vec, r.subjects
                               FROM vectors v JOIN records r ON r.id = v.id
                               WHERE v.id > %s AND NOT EXISTS (SELECT 1 FROM vector_store s WHERE s.id = v.id)
                                 AND r.status <> 'erased'
                               ORDER BY v.id LIMIT %s{lock}""").format(lock=sql.SQL("" if locked else " FOR SHARE OF r")),
                            (last, batch)).fetchall()
                        if not rows:
                            return
                        self._store_vectors([(r["id"], r["model"], _pack_vec(_parse_vec(r["vec"])), r["subjects"])
                                             for r in rows])
                        last = rows[-1]["id"]

            copy(locked=False)
            kept_against = self._watermark_kept()
            with self.conn.transaction():
                if kept_against:
                    # No erasure between its key's destruction and its commit meanwhile: each holds this lock from its
                    # start to its commit (M5-09 F2 B, Fable's blocker 4). Taken first, as an erasure takes it before
                    # it deletes vectors, so the two can't deadlock.
                    self.conn.execute("LOCK TABLE holds IN SHARE MODE")
                self.conn.execute("LOCK TABLE vectors IN EXCLUSIVE MODE")  # no vector writes meanwhile
                # The key store's destroyed keys as of now, under the locks: the vectors copied are consistent with
                # them, and no erasure's delta is in flight to count one of them again (M5-55).
                forgotten = _watermark_forgets(self._checked_key())
                tombstones = self.codec.tombstones() if kept_against else None
                copy(locked=True)
                # Copies of vectors deleted while the batches ran (a retraction, an erasure that won the race).
                self.conn.execute("DELETE FROM vector_store s WHERE NOT EXISTS (SELECT 1 FROM vectors v WHERE v.id = s.id)")
                self.conn.execute("ALTER TABLE vectors SET UNLOGGED")
                self.conn.execute("INSERT INTO vectors_ready (ok) VALUES (true) ON CONFLICT DO NOTHING")
                self.conn.execute("INSERT INTO settings (key, value) VALUES ('vectors_sealed', now()::text)")
                if tombstones is not None:
                    self._write_watermark(tombstones)
                self.conn.execute("DELETE FROM settings WHERE key = 'vectors_sealing'")
                self._log("seal_vectors", None)
            if tombstones is not None:
                _remember_watermark_check(self._checked_key(), forgotten)  # sealed against these keys: no check owed
        finally:
            self.conn.execute("SELECT pg_advisory_unlock(hashtext(%s))", (lock,))
        self._sealed_flag = True
        _forget_search_cfg(self.schema())
        return True

    def _watermark_kept(self) -> bool:
        """Whether this ledger's sealed vectors are checked against a separate key store's destroyed keys (M5-55)."""
        return getattr(self.codec, "keystore", None) is not None and hasattr(self.codec, "tombstones")

    def _watermark(self) -> tuple[int, int] | None:
        """The key store's destroyed keys as this ledger's `vectors` last reflected them (M5-55): (count, the newest
        destruction in microseconds since the epoch), or None if unset."""
        rows = {r["key"]: r["value"] for r in self.conn.execute(
            "SELECT key, value FROM settings WHERE key IN ('key_tombstones', 'key_tombstones_at')")}
        if "key_tombstones" not in rows:
            return None
        return int(rows["key_tombstones"]), int(rows.get("key_tombstones_at") or 0)

    def _write_watermark(self, pair: tuple[int, int]) -> None:
        """The watermark as an absolute pair: only where `vectors` was just made consistent with the key store (a full
        rebuild's end, sealing). In the caller's transaction."""
        self.conn.execute("""INSERT INTO settings (key, value) VALUES ('key_tombstones', %s), ('key_tombstones_at', %s)
                             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""", (str(pair[0]), str(pair[1])))

    def _advance_watermark(self) -> None:
        """Add the keys the codec destroyed and hasn't counted to the watermark, by delta (never an absolute read: an
        erasure on a restored ledger mustn't overwrite the evidence of the restore; two erasures' deltas add up). The
        codec forgets them only once the caller's transaction commits; while the watermark is unset there's nothing to
        add to."""
        if not self._watermark_kept():
            return
        delta = self.codec.destroyed()
        if not delta[0]:
            return
        self.conn.execute("UPDATE settings SET value = (value::bigint + %s)::text WHERE key = 'key_tombstones'",
                          (delta[0],))
        self.conn.execute("UPDATE settings SET value = greatest(value::bigint, %s)::text WHERE key = 'key_tombstones_at'",
                          (delta[1],))
        self._counted.append(delta)

    def _settle_watermark(self, committed: bool) -> None:
        """After the transaction `_advance_watermark` wrote in: the codec forgets the deltas that committed."""
        for delta in self._counted:
            if committed:
                self.codec.counted(delta)
        self._counted.clear()

    @property
    def _counted(self) -> list:
        if "_counted_deltas" not in self.__dict__:
            self.__dict__["_counted_deltas"] = []
        return self.__dict__["_counted_deltas"]

    def _watermark_mismatch(self, recheck: bool = True, wait: float | None = None) -> tuple[int, int] | None:
        """The key store's pair when it differs from this ledger's watermark (keys destroyed that `vectors` may still
        hold, as after a restore that carried unlogged data), else None. With `recheck`, a difference is read again
        after a moment: an erasure between its key's destruction and its delta isn't a restore. An unset watermark
        on a sealed ledger is a difference (sealing sets it). `wait` bounds the key store's read (`WATERMARK_CHECK_WAIT`
        for the inline check; the pool's own wait when None, the rebuild's, under its lock)."""
        store = self.codec.tombstones() if wait is None else self.codec.tombstones(wait=wait)
        if store is None or store == self._watermark():
            return None
        if not recheck:
            return store
        time.sleep(WATERMARK_RECHECK)
        store = self.codec.tombstones()
        mine = self._watermark()
        if store == mine:
            return None
        if mine is not None and store[0] < mine[0]:
            log.warning("the key store has fewer destroyed keys (%d) than this ledger's sealed vectors last saw (%d): "
                        "the key store was restored to an earlier point, and the destructions since are lost from it; "
                        "the sealed vectors are rebuilt against it", store[0], mine[0])
        return store

    def vectors_ready(self) -> bool:
        """False while sealed vectors need rebuilding (after a crash, failover or restore), and, with a separate key
        store, until this process has checked them against it once (M5-55: a restore that carried unlogged data).
        The check is two reads, here the first time (a restore's difference is left for the rebuild, under its lock;
        a key store that can't be reached reads as not ready), not again in this process unless something forgets it
        (a failed erasure that may have destroyed a key; a new database incarnation or a PostgreSQL start,
        `forget_watermark_checks`)."""
        if not self._vectors_sealed():
            return True
        if self.conn.execute("SELECT 1 FROM vectors_ready").fetchone() is None:
            return False
        return self._watermark_checked()

    def _watermark_checked(self) -> bool:
        """For a ready, sealed ledger: whether its search copy is known consistent with the key store's destroyed keys
        (no separate key store, or this process has checked; the first time, the check's two reads, M5-55). False
        while they differ (the rebuild acts on it, under its lock) or the key store can't be reached."""
        if not self._watermark_kept() or self._checked_key() in _WATERMARK_CHECKED:
            return True
        forgotten = _watermark_forgets(self._checked_key())
        try:
            if self._watermark_mismatch(recheck=False, wait=WATERMARK_CHECK_WAIT) is not None:
                return False
        except psycopg.Error as e:  # the key store away or slow (a PoolTimeout is one too): not ready, retried
            now, key = time.monotonic(), self._checked_key()
            if now - _WATERMARK_WARNED.get(key, -60.0) >= 60.0:
                _WATERMARK_WARNED[key] = now
                log.warning("sealed vectors in schema %s can't be checked against the key store (%s): its searches "
                            "answer 503 until they can", key[0] if key else "?", type(e).__name__)
            return False
        _remember_watermark_check(self._checked_key(), forgotten)
        return True

    def _checked_key(self) -> tuple:
        """The ledger as the key store's codec knows it: its schema and the schema's OID (`SubjectKeyCodec._scope`), the
        same through a pooler or the direct DSN, and new for a schema dropped and created again (Fable's B-2)."""
        return self.codec._scope

    def vectors_state(self) -> str:
        """Where the ledger's vectors stand: `unsealed`, `sealing` (`seal_vectors` has started converting it and
        not finished), `rebuilding` (sealed, the search copy waiting for `rebuild_vectors`), `checking` (sealed, the
        search copy there but not yet checked against a separate key store's destroyed keys: they differ, and the
        rebuild is to act on it, or the key store can't be reached; M5-55, M5-57) or `sealed`. Searches answer 503
        in `rebuilding` and `checking` alike (`vectors_ready`)."""
        if self._vectors_sealed():
            if self.conn.execute("SELECT 1 FROM vectors_ready").fetchone() is None:
                return "rebuilding"
            return "sealed" if self._watermark_checked() else "checking"
        return "sealing" if self._vectors_kept() else "unsealed"

    def _require_vectors(self) -> None:
        if not self.vectors_ready():
            raise VectorsUnavailableError("vectors are being rebuilt after a restart, failover or restore; retry shortly")

    def vectors_unopened(self) -> int:
        """How many sealed vectors the last rebuild kept out of search because it couldn't open them (a key the key
        store doesn't hold, or a copy that didn't decrypt), 0 when none; an erasure since may have removed some."""
        row = self.conn.execute("SELECT value FROM settings WHERE key = 'vectors_unopened'").fetchone()
        return int(row["value"]) if row else 0

    def rebuild_vectors(self, batch: int = 2000, reopen: bool = False) -> int | None:
        """Refill the unlogged `vectors` from their durable copies. A copy whose key was destroyed (its subject
        erased since) can never be opened and is deleted. One that can't be opened for another reason (a key the
        key store doesn't hold, as after restoring the key store to an earlier point than the ledger, or a copy that
        doesn't decrypt) is kept, left out of search, counted in `vectors_unopened()` and logged (M5-09 F6). With
        `reopen=True`, a ledger whose vectors are ready while some are counted reads just those copies again and
        adds the ones that open now (the server does at each start). An error reaching the key store or the database
        stops the rebuild with nothing marked ready, to be run again. Returns the number of vectors restored, or None
        if another process is already rebuilding this ledger."""
        if not self._vectors_sealed():
            return 0
        if self.codec is None:
            raise ReceiptError("rebuilding sealed vectors needs crypto-shredding (a content codec)")
        lock = "receiptdb:vectors:" + self.conn.execute("SELECT current_schema() AS s").fetchone()["s"]
        if not self.conn.execute("SELECT pg_try_advisory_lock(hashtext(%s)) AS ok", (lock,)).fetchone()["ok"]:
            return None
        try:
            ready = self.conn.execute("SELECT 1 FROM vectors_ready").fetchone() is not None
            kept_against = self._watermark_kept()
            forgotten = _watermark_forgets(self._checked_key()) if kept_against else (0, 0)
            store = None  # the key store's destroyed keys, as the rebuild about to run will reflect them (M5-55)
            if kept_against:
                # Under the lock, so two processes never both clear and rebuild (M5-55, Fable's B2). A key-store
                # error raises here with nothing cleared: an outage never costs a full rebuild.
                mine = self._watermark() if ready else None
                differs = self._watermark_mismatch() if ready else None
                if differs is not None:
                    if mine is None or differs[0] >= mine[0]:  # (fewer: `_watermark_mismatch` has said so)
                        log.warning("sealed vectors in schema %s were made before keys the key store has destroyed "
                                    "since (a restore that carried unlogged data, or another key store): rebuilding "
                                    "them from their sealed copies", lock.removeprefix("receiptdb:vectors:"))
                    self.conn.execute("DELETE FROM vectors_ready")
                    ready = False
                if not ready:
                    store = self.codec.tombstones()
            if ready and not (reopen and self.vectors_unopened()):
                if kept_against:
                    _remember_watermark_check(self._checked_key(), forgotten)
                return 0  # ready (rebuilt by another process meanwhile, or never lost) and consistent with the keys
            if not ready:
                # From an empty search copy: rows a restore brought back (whose copies may be gone, or whose keys may be
                # destroyed) would otherwise stay, since the batches only add (M5-55).
                self._truncate_vectors()
            # Ready: the copies with no search row are the ones kept out (only an erasure deletes a search row, and it
            # deletes the copy too).
            only = " AND NOT EXISTS (SELECT 1 FROM vectors v WHERE v.id = s.id)" if ready else ""
            states = getattr(self.codec, "key_states", None)  # a codec without it: nothing it can't open is deleted
            before = self.vectors_unopened() if ready else 0

            def one_batch(after: str) -> tuple[str, int, int, int, int] | None:
                """One batch, committed: (its last ID, restored, deleted, missing, undecrypted), or None when done."""
                with self.conn.transaction():
                    # The batch's records are locked (KEY SHARE, in ID order), not the copies: an erasure locks the
                    # records (FOR UPDATE, `_erase_seed` and `_erase_decide`) before it deletes the copies, so this
                    # batch never holds a copy an erasure waits for while it waits for that erasure's record (locking
                    # the copies first, then the records through `vectors`' foreign key, did). A batch that waited for
                    # an erasure gets the record as the erasure left it (READ COMMITTED's re-check) but the copy as it
                    # was: `erased` (the erasure sets the status in the transaction that deletes the copy) puts it
                    # with the copies to delete, never restored. This depends on every erasure taking FOR UPDATE on
                    # the records first and setting `status = 'erased'` with the delete; a copy of an erased record a
                    # pieced-together restore brought back goes the same way. One statement: a second read of the
                    # copies cost a third of the rebuild (M5-09 F6). An erasure that locks descendants out of ID order
                    # can still deadlock with a batch: the batch is then retried, nothing committed.
                    rows = self.conn.execute(
                        f"SELECT s.id, s.model, s.data, r.status = 'erased' AS erased FROM vector_store s "
                        f"JOIN records r ON r.id = s.id WHERE s.id > %s{only} ORDER BY s.id LIMIT %s "
                        "FOR KEY SHARE OF r", (after, batch)).fetchall()
                    if not rows:
                        return None
                    ids = [r["id"] for r in rows]
                    erased = [r["id"] for r in rows if r["erased"]]
                    rows = [r for r in rows if not r["erased"]]
                    good, unopened = [], []
                    for r in rows:
                        data = r["data"]
                        try:
                            text = self.codec.decrypt(data) if data.startswith(SEALED_PREFIX) else data
                        except psycopg.Error:
                            raise  # the key store or the database away: nothing is marked ready, the caller retries
                        except Exception:
                            text = None  # a malformed envelope, or a key wrapped under another master key
                        if text is None:
                            unopened.append(r)
                        else:
                            good.append((r["id"], r["model"], _unpack_vec(text) if text.startswith("f32:") else text))
                    verdicts = (states([r["data"] for r in unopened]) if states else ["present"] * len(unopened)
                                ) if unopened else []
                    destroyed = [r["id"] for r, v in zip(unopened, verdicts) if v == "destroyed"]
                    gone = erased + destroyed
                    with self.conn.cursor() as cur:
                        cur.execute(f"CREATE TEMP TABLE IF NOT EXISTS {_stage('vectors')} (LIKE vectors INCLUDING DEFAULTS) ON COMMIT DELETE ROWS")
                        with cur.copy(f"COPY {_stage('vectors')} (id, model, embedding) FROM STDIN") as copy:
                            for row in good:
                                copy.write_row(row)
                        cur.execute(f"INSERT INTO vectors (id, model, embedding) SELECT id, model, embedding FROM {_stage('vectors')} "
                                    "ON CONFLICT (id) DO NOTHING")
                    if gone:
                        self.conn.execute("DELETE FROM vector_store WHERE id = ANY(%s)", (gone,))
                    return (ids[-1], len(good), len(gone), verdicts.count("missing"),
                            len(verdicts) - len(destroyed) - verdicts.count("missing"))

            restored, deleted, missing, undecrypted, last = 0, 0, 0, 0, ""
            memo = getattr(self.codec, "pass_memo", None)  # absent keys asked once per pass, not per copy
            with memo() if memo else contextlib.nullcontext():
                while True:
                    for attempt in range(5):
                        try:
                            done = one_batch(last)
                            break
                        except psycopg.errors.DeadlockDetected:
                            if attempt == 4:
                                raise
                    if done is None:
                        break
                    last, n_good, n_gone, n_missing, n_undecrypted = done
                    restored, deleted = restored + n_good, deleted + n_gone
                    missing, undecrypted = missing + n_missing, undecrypted + n_undecrypted
            kept = missing + undecrypted
            with self.conn.transaction():
                if store is not None:
                    # The pair this rebuild reflects, read under the `holds` lock every erasure keeps from its key's
                    # destruction to its commit (M5-09 F2 B, Fable's blocker 4): exact, each destruction since the start
                    # opened against this rebuild's batches or deleted by its erasure, and none in flight to add its
                    # delta to it again.
                    self.conn.execute("LOCK TABLE holds IN SHARE MODE")
                    if _watermark_forgets(self._checked_key()) == forgotten:
                        store = self.codec.tombstones()
                    # else an erasure in this process rolled back after destroying a key, maybe of a vector this
                    # rebuild restored before: the start's pair, so the difference stays for the next check.
                self.conn.execute("INSERT INTO vectors_ready (ok) VALUES (true) ON CONFLICT DO NOTHING")
                if store is not None:
                    self._write_watermark(store)
                if kept:
                    self.conn.execute("INSERT INTO settings (key, value) VALUES ('vectors_unopened', %s) "
                                      "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", (str(kept),))
                else:
                    self.conn.execute("DELETE FROM settings WHERE key = 'vectors_unopened'")
            # A reopen that changed nothing (copies that still don't open) logs and records nothing: the library opens
            # one at every connect (Fable on F6, S-C).
            changed = not ready or restored or deleted or kept != before
            if kept:
                # A reopen that changed nothing logs at INFO: the library opens one at every connect, while a server
                # (once per process, at its start) still says so (Fable on F6).
                (log.warning if changed else log.info)("%s in schema %s kept out of search, nothing deleted: %d name a key the key store doesn't "
                            "hold, %d did not decrypt.%s", plural(kept, "sealed vector"),
                            lock.removeprefix("receiptdb:vectors:"), missing, undecrypted,
                            " Restore the key store to a point at or after the ledger's and restart: they are added "
                            "back at the next start." if missing else "")
            if changed:
                self._log("rebuild_vectors", None, restored=restored, unopened=kept, **({"reopen": True} if ready else {}))
            if kept_against:
                _remember_watermark_check(self._checked_key(), forgotten)
            return restored
        finally:
            self.conn.execute("SELECT pg_advisory_unlock(hashtext(%s))", (lock,))

    def _truncate_vectors(self) -> None:
        """Empty the search copy for a full rebuild: in a transaction of its own, waiting at most 0.5 s for the table's
        lock and backing off, so a TRUNCATE queued behind a long write never stalls every vector writer behind it.
        Four round trips an attempt, kept (2026-12-01): once per full rebuild, beside its batches' thousands, and the
        transaction is what lets an attempt that timed out be retried inside a caller's (a savepoint rolled back);
        `local_settings` would save three and leave that caller's transaction aborted."""
        for attempt in range(60):
            try:
                with self.conn.transaction():
                    self.conn.execute("SET LOCAL lock_timeout = '500ms'")
                    self.conn.execute("TRUNCATE vectors")
                return
            except psycopg.errors.LockNotAvailable:
                if attempt == 59:
                    raise
                time.sleep(2.0)  # mostly out of the writers' way

    def active_model(self) -> str | None:
        row = self.conn.execute("SELECT value FROM settings WHERE key = 'active_embedding_model'").fetchone()
        return row["value"] if row else None

    def set_active_model(self, model: str) -> str:
        """Name the active embedding model (audit F-31): without this, the first model any writer sends becomes it,
        and a wrong or side-index name fixes the ledger until a cutover. Naming the model the ledger already has is a
        no-op. Another name is taken while nothing is embedded under the active one (a name mistyped, or a writer's
        model while the named one has no vectors: no embedding goes stale, nothing is lost; review AU-1), and refused
        once something is, since changing it then is `backfill` and `cutover`."""
        with self.conn.transaction():
            fresh = self.conn.execute(
                "INSERT INTO settings (key, value) VALUES ('active_embedding_model', %s) ON CONFLICT DO NOTHING "
                "RETURNING 1", (model,)).fetchone()
            if fresh:
                self._log("set_embed_model", None, model=model)
                return model
            active = self.active_model()
            if active == model:
                return model
            self.conn.execute("LOCK TABLE vectors IN SHARE MODE")  # embedding writes wait: none lands under the old name
            if self.conn.execute("SELECT 1 FROM vectors WHERE model = %s LIMIT 1", (active,)).fetchone():
                raise ReceiptError(f"the active embedding model is {active!r} and has embeddings: changing it is a "
                                   f"backfill and a cutover (docs/ops/scaling.md), not a setting")
            self.conn.execute("UPDATE settings SET value = %s WHERE key = 'active_embedding_model'", (model,))
            self._log("set_embed_model", None, model=model, was=active)
        _forget_search_cfg(self.schema())
        return model

    def search(
        self, query: str, embedder: Embedder, policy: Policy | None = None, k: int = 5, meta: dict | None = None,
        mode: str = "vector",
    ) -> list[Hit]:
        """Search active passages, filtered by policy on inherited labels.

        `mode` is "vector" (similarity of meaning), "keyword" (full-text match) or "hybrid" (both,
        merged by reciprocal rank fusion: best for exact terms such as clause numbers, names and
        codes that embeddings blur). Every mode applies the same policy. `meta` restricts results to
        records whose metadata contains those key/value pairs. Hits are content the ledger can open: a passage whose
        sealed content can't be opened now is left out, so a search can return fewer than `k` (M5-56, `_hits`).
        """
        self._check_model(embedder.model)
        # Some models encode queries differently from documents; use a query encoder if the embedder has one.
        qvec = getattr(embedder, "embed_query", embedder.embed)(query)
        if mode == "vector":
            return self.search_vector(qvec, embedder.model, policy, k, meta)
        return self.search_hybrid(query, qvec, embedder.model, policy, k, meta, mode=mode)

    def search_hybrid(
        self, text: str, vector: list[float], model: str, policy: Policy | None = None, k: int = 5,
        meta: dict | None = None, mode: str = "hybrid", depth: int | None = None,
    ) -> list[Hit]:
        """Keyword (or keyword + vector) search, for a query vector computed elsewhere by `model`.

        Each list is ranked separately, `depth` deep (default: max(4k, 20)), and merged by reciprocal
        rank fusion. Every hit carries its true vector distance, whichever list found it.
        """
        if mode not in ("hybrid", "keyword"):
            raise ReceiptError(f"mode must be vector, hybrid or keyword, not {mode!r}")
        policy = self._constrain(policy)
        active = self.active_model()
        if active is None:
            return []
        if model != active:
            self._check_model(model)  # raises ModelMismatchError
        depth = depth or max(4 * k, 20)
        lexemes = [r["l"] for r in self.conn.execute(
            "SELECT unnest(tsvector_to_array(to_tsvector('english', %s))) AS l", (text,))]
        if policy and policy.point_in_time and policy.as_of is not None and policy.as_of.tzinfo is None:
            # a moment without an offset is UTC, as the database read it in a UTC session (the replay's totals compare
            # it in Python too, where a naive moment can't meet an aware one)
            policy = dataclasses.replace(policy, as_of=policy.as_of.replace(tzinfo=timezone.utc))
        weights = self._idf(lexemes, at=policy.as_of if policy and policy.point_in_time else None)
        keyword, left_out = self._keyword_hits(weights, vector, model, policy or Policy(), depth, meta) if weights \
            else ([], set())
        if mode == "keyword":
            _warn_left_out(left_out)
            return keyword[:k]
        semantic, more = self._vector_hits(vector, model, policy, depth, meta)
        _warn_left_out(left_out | more)  # one warning for the search, a record either list left out counted once
        scores: dict[str, float] = defaultdict(float)
        hits: dict[str, Hit] = {}
        for ranked in (semantic, keyword):
            for rank, h in enumerate(ranked):
                scores[h.record_id] += 1.0 / (RRF_K + rank + 1)
                hits.setdefault(h.record_id, h)
        best = sorted(scores, key=lambda rid: (-scores[rid], hits[rid].distance, rid))  # a total order: ties by ID
        return [hits[rid] for rid in best[:k]]

    def _idf(self, lexemes: list[str], keep: int = 10, consider: int = 32, cap: int = 10000,
             at: datetime | None = None) -> dict[str, float]:
        """BM25 inverse document frequency of each query term, for the `keep` rarest terms that occur.

        A word's weight reflects how rare it is: "Beyoncé" says far more than "year". Document
        frequencies count active records (through the live full-text index: `NOT search_retired`, which every active
        passage satisfies, GH-12), exactly up to `cap` matches; beyond that (a common word,
        whose weight is low anyway) they're estimated from a 1% sample. The first `consider` distinct
        terms are counted, in one round trip, and cached briefly per schema.

        `at` (a point-in-time search's `as_of`) counts the records active at that moment instead (written by then,
        and active then by the status history: the definition `_active_where` reads from the other end), so a replay
        weighs every term as a search at that moment would have: a term only a passage retracted
        since carries keeps its weight (finding GK-6), passages retracted long before or written after count for
        nothing, and a replay as of now ranks as a current search does wherever the current counts are exact (below
        the sampling thresholds, where they are estimates). A replay's counts are exact and never sampled, so the same
        moment weighs the same whatever is written later: each term's count is led by the full-text index and stops at
        `cap`, reading the status history by key once for each match (623 ms warm for five common terms at a million
        passages, against 249 ms for a current search's, which samples instead); the total comes from a checkpoint
        (`_passages_at`). The counts are cached per moment, apart from the current ones, so neither ever weighs with
        the other's.
        """
        schema = self.schema()
        now = time.monotonic()
        cache = _DF_CACHE.setdefault(schema if at is None else f"{schema}\0at", {})
        if len(cache) > _DF_MAX:  # bounded: drop everything stale, or everything
            fresh = {k: v for k, v in cache.items() if now - v[1] <= _DF_TTL}
            cache.clear()
            cache.update(fresh if len(fresh) <= _DF_MAX // 2 else {})
        key = (lambda t: t) if at is None else (lambda t: (at, t))  # a replay's counts are its moment's
        params: dict = {"cap": cap}
        params["as_of"] = at
        total = cache.get(key(("",)))
        if not total or now - total[1] > _DF_TTL:
            if at is None:
                big = self.conn.execute("SELECT reltuples > %s AS big FROM pg_class WHERE oid = to_regclass('records')",
                                        (_DF_SAMPLE_ROWS,)).fetchone()["big"]
                n = self.conn.execute(  # the total needn't be exact either: sample large tables
                    "SELECT count(*) * 100 AS n FROM records TABLESAMPLE SYSTEM (1) REPEATABLE (7) "
                    "WHERE fts IS NOT NULL AND NOT search_retired AND status = 'active'" if big else
                    "SELECT count(*) AS n FROM records WHERE fts IS NOT NULL AND NOT search_retired AND status = 'active'"
                ).fetchone()["n"]
            else:
                n = self._passages_at(at)  # exact: a replay is an audit answer (GK-6)
            total = (n, now)
            cache[key(("",))] = total
        n = total[0]
        terms = list(dict.fromkeys(lexemes))[:consider]
        todo = [t for t in terms if not (hit := cache.get(key(t))) or now - hit[1] > _DF_TTL]
        if todo and at is not None:
            for lex, df in self._replay_df(todo, at, cap).items():
                cache[key(lex)] = (df, now)
        elif todo:
            params["terms"] = todo
            rows = self.conn.execute(
                """SELECT l, (SELECT count(*) FROM (SELECT 1 FROM records
                                                   WHERE fts @@ to_tsquery('simple', quote_literal(l)) AND NOT search_retired
                                                     AND status = 'active'
                                                   LIMIT %(cap)s) m) AS df
                   FROM unnest(%(terms)s::text[]) l""", params).fetchall()
            # A replay counts a common term exactly up to `cap` and no further: a sample would move with what is
            # written later (its pages' other rows, rows a later update moved), and a replay weighs the same whatever
            # is written after its moment. The term's weight there is low anyway.
            common = [r["l"] for r in rows if r["df"] >= cap] if at is None else []
            estimates = {}
            if common:  # a 1% sample of the table's pages, scaled up
                params["common"] = common
                sample = self.conn.execute(
                    """SELECT l, (SELECT count(*) FROM records TABLESAMPLE SYSTEM (1) REPEATABLE (7)
                                  WHERE fts @@ to_tsquery('simple', quote_literal(l)) AND NOT search_retired
                                    AND status = 'active') * 100 AS df
                       FROM unnest(%(common)s::text[]) l""", params).fetchall()
                estimates = {r["l"]: max(cap, r["df"]) for r in sample}
            for r in rows:
                cache[key(r["l"])] = (estimates.get(r["l"], r["df"]), now)
        dfs = {lex: cache[key(lex)][0] for lex in terms}
        # Never fewer passages than one term's matches: a sampled total (or a sampled term count) can come out below a
        # term's count, and the weight of a term in more passages than the total is meaningless (negative, or past -1
        # a math domain error).
        n = max([n, *dfs.values()])
        weights = {}
        for lex, df in dfs.items():
            if df:
                weights[lex] = math.log(1 + (n - df + 0.5) / (df + 0.5))
        return dict(sorted(weights.items(), key=lambda kv: -kv[1])[:keep])

    # A match of a replay's term counts if it was written by the moment and its status then was active: the old status
    # of its first change after it, or its status now (the definition `_passages_at` counts by). Every status change
    # stamps `status_changed_at` (migration 0043's trigger for any ReceiptDB doesn't make), so only a match changed
    # after the moment reads the history, by key. Written out in each statement below and in `receiptdb_df_at` (0043).

    def _replay_df(self, terms: list[str], at: datetime, cap: int) -> dict[str, int]:
        """Each term's count of passages active at `at`, exactly, up to `cap` (finding GK-6), at a cost bounded at any
        moment, whichever way the word's matches fall in time:

        - a moment early in the ledger (fewer than EARLY_RECORDS records written by it): over those records, in order
          of writing (`records_created_id_idx`): at most that many a term;
        - otherwise over the term's matches (the full-text index alone), at most REPLAY_READ of them, stopping at
          `cap` counted: a common word reaches it within its first matches; a rare one has fewer matches than that;
        - a word with more matches than REPLAY_READ and fewer than `cap` of its first REPLAY_READ counted (one that
          became common after the moment: 300 matches then, two million since, minutes read match by match in Fable's
          review) is counted by intersecting its matches with the records written by the moment, both from their
          indexes (a bitmap AND of the full-text index and `records_created_id_idx`, `_df_intersecting`), reading only
          the rows in both: bounded by the indexes, not by the word's matches."""
        params = {"as_of": at, "cap": cap, "bound": EARLY_RECORDS, "read": REPLAY_READ, "terms": terms}
        if self.conn.execute("SELECT count(*) < %(bound)s AS early FROM (SELECT 1 FROM records WHERE created_at <= "
                             "%(as_of)s LIMIT %(bound)s) w", params, prepare=False).fetchone()["early"]:
            # (The limit cuts nothing, fewer were written: it keeps the plan on the index.)
            return {r["l"]: r["df"] for r in self.conn.execute(
                """SELECT l, (SELECT count(*) FROM (
                                 SELECT 1 FROM (SELECT r.id, r.fts, r.created_at, r.status, r.status_changed_at
                                                FROM records r WHERE r.created_at <= %(as_of)s
                                                ORDER BY r.created_at, r.id LIMIT %(bound)s) r
                                 WHERE r.fts @@ to_tsquery('simple', quote_literal(l))
                                   AND r.created_at <= %(as_of)s
                                   AND CASE WHEN r.status_changed_at IS NULL OR r.status_changed_at <= %(as_of)s
                                            THEN r.status
                                            ELSE coalesce((SELECT h.old_status FROM status_history h
                                                           WHERE h.record_id = r.id AND h.at > %(as_of)s
                                                           ORDER BY h.at, h.seq LIMIT 1), r.status) END = 'active'
                                 LIMIT %(cap)s) m) AS df
                    FROM unnest(%(terms)s::text[]) l""", params, prepare=False)}
        # the first REPLAY_READ matches at most (`OFFSET 0`: from the full-text index alone, the limit not reordered),
        # stopping at `cap` counted. Both full-text indexes (GH-12's split: `NOT search_retired OR search_retired`, a
        # BitmapOr of the two partial indexes; a bare `fts @@` matches neither), since a passage active at `at` may have
        # been retired since.
        out = {r["l"]: r["df"] for r in self.conn.execute(
            """SELECT l, (SELECT count(*) FROM (
                             SELECT 1 FROM (SELECT r.id, r.created_at, r.status, r.status_changed_at FROM records r
                                            WHERE r.fts @@ to_tsquery('simple', quote_literal(l))
                                              AND (NOT r.search_retired OR r.search_retired) OFFSET 0
                                            LIMIT %(read)s) r
                             WHERE r.created_at <= %(as_of)s
                               AND CASE WHEN r.status_changed_at IS NULL OR r.status_changed_at <= %(as_of)s
                                        THEN r.status
                                        ELSE coalesce((SELECT h.old_status FROM status_history h
                                                   WHERE h.record_id = r.id AND h.at > %(as_of)s
                                                   ORDER BY h.at, h.seq LIMIT 1), r.status) END = 'active'
                             LIMIT %(cap)s) m) AS df
                FROM unnest(%(terms)s::text[]) l""", params, prepare=False)}
        short = [t for t, df in out.items() if df < cap]
        if short:  # fewer than `cap` counted: all its matches read, or more than REPLAY_READ of them?
            params["short"] = short
            many = [r["l"] for r in self.conn.execute(
                """SELECT l FROM unnest(%(short)s::text[]) l
                   WHERE (SELECT count(*) FROM (SELECT 1 FROM records WHERE fts @@ to_tsquery('simple', quote_literal(l))
                                                AND (NOT search_retired OR search_retired)
                                                LIMIT %(read)s + 1) m) > %(read)s""", params, prepare=False)]
            for t in many:
                out[t] = self._df_intersecting(t, at, cap)
        return out

    def _df_intersecting(self, term: str, at: datetime, cap: int) -> int:
        """A term's count at `at` (up to `cap`) from the rows both its full-text matches and the records written by `at`
        hold: a bitmap AND of the two indexes (`receiptdb_df_at`, migration 0043, plans it with only bitmap scans
        allowed), so the rows read are those in both, whatever the word's matches since."""
        return self.conn.execute("SELECT receiptdb_df_at(%s, %s, %s) AS df", (term, at, cap),
                                 prepare=False).fetchone()["df"]

    def _passages_at(self, at: datetime) -> int:
        """The passages active at `at`, exactly, for a replay's weights (finding GK-6): the same moment always counts
        the same, whatever is written later. A passage counts if it was written by `at` and its status then was active:
        the old status of its first change after `at`, or its status now if nothing changed it since (the status history
        is a chain, each change's old status the one before's new status; `_active_where` reads the same chain from the
        other end).

        Read-only, and bounded: from the nearest checkpoint (`passage_totals`, migration 0043, which only
        `checkpoint_passages` writes, in the background) on either side, moved to `at` by the activity between
        (`_passages_between`). Before a ledger's first checkpoint, the moment before its first record counts nothing,
        so a ledger with no archive cut also moves from there. Whichever window holds less activity is read; when both
        hold more than `PASSAGE_WINDOW` rows, `ReplayNotReady` (503) rather than a read without a bound."""
        row = self.conn.execute(
            """SELECT (SELECT value FROM settings WHERE key = 'events_archived_before') IS NULL AS whole,
                      b.at AS b_at, b.n AS b_n, a.at AS a_at, a.n AS a_n
               FROM (SELECT 1) one
               LEFT JOIN LATERAL (SELECT at, n FROM passage_totals WHERE at <= %(at)s ORDER BY at DESC LIMIT 1) b ON true
               LEFT JOIN LATERAL (SELECT at, n FROM passage_totals WHERE at > %(at)s ORDER BY at LIMIT 1) a ON true""",
            {"at": at}, prepare=False).fetchone()
        candidates = [(row[f"{s}_at"], row[f"{s}_n"]) for s in ("b", "a") if row[f"{s}_at"] is not None]
        candidates.sort(key=lambda c: abs((c[0] - at).total_seconds()))
        if row["whole"]:
            candidates.append((None, 0))  # before every record: nothing yet (only while the history is whole: an
            # archive's cut takes the changes moving from there would read)
        near = None
        for c_at, c_n in candidates:  # nearest first; each window's activity counted through its indexes, to the bound
            if c_at == at or self.conn.execute(
                    """SELECT (SELECT count(*) FROM (SELECT 1 FROM records WHERE created_at > %(lo)s
                                                     AND created_at <= %(hi)s LIMIT %(window)s) w)
                            + (SELECT count(*) FROM (SELECT 1 FROM status_history WHERE at > %(lo)s
                                                     AND at <= %(hi)s LIMIT %(window)s) h) AS activity""",
                    {"lo": "-infinity" if c_at is None else min(c_at, at), "hi": at if c_at is None else max(c_at, at),
                     "window": PASSAGE_WINDOW}, prepare=False).fetchone()["activity"] < PASSAGE_WINDOW:
                near = {"at": c_at, "n": c_n}
                break
        if near is None:
            raise ReplayNotReady(f"no checkpoint of the passage count near {at.isoformat()} yet: the server writes them "
                                 "in the background (or `receipt index checkpoints`, for a ledger no server runs "
                                 "against); retry later")
        if near["at"] == at:
            return near["n"]
        if near["at"] is None or near["at"] < at:
            return near["n"] + self._passages_between(near["at"], at)
        return near["n"] - self._passages_between(at, near["at"])

    def _passages_between(self, lo: datetime | None, hi: datetime) -> int:
        """How many more passages were active at `hi` than at `lo` (lo < hi; None: before every record): those written in the
        window, each with its status when written (the old status of its first change, or its status now if it has
        none: every change sets `status_changed_at`, so one never changed reads no history), and the window's status changes of passages, each +1 to active and -1 from it. A passage written in the
        window takes its status when written plus its changes in the window, which is its status at `hi`; one written
        before, its changes in the window, which is the difference of its two statuses. A change's kind says whether
        its record is a passage (`fts` is set for every kind but these three); history from before 0.5 has none, so
        its record is read. Through `records_created_id_idx` and `status_history_at_idx` (0043, which carries every
        column read)."""
        return self.conn.execute(
            """SELECT (SELECT count(*) FROM records r
                       WHERE r.created_at > coalesce(%(lo)s::timestamptz, '-infinity') AND r.created_at <= %(hi)s
                         AND r.fts IS NOT NULL
                         AND CASE WHEN r.status_changed_at IS NULL THEN r.status  -- never changed: no history to read
                                  ELSE coalesce((SELECT h.old_status FROM status_history h WHERE h.record_id = r.id
                                                 ORDER BY h.at, h.seq LIMIT 1), r.status) END = 'active')
                    + (SELECT coalesce(sum(CASE WHEN h.new_status = 'active' THEN 1 ELSE 0 END
                                           - CASE WHEN h.old_status = 'active' THEN 1 ELSE 0 END), 0)
                       FROM status_history h
                       WHERE h.at > coalesce(%(lo)s::timestamptz, '-infinity') AND h.at <= %(hi)s
                         AND coalesce(h.kind, (SELECT r.kind FROM records r WHERE r.id = h.record_id))
                             NOT IN ('source', 'part', 'embedding')) AS d""",
            {"lo": lo, "hi": hi}, prepare=False).fetchone()["d"]

    def _passages_by_pass(self, at: datetime) -> int:
        """The exact count at `at` by passes over `records` in order of writing (`records_created_id_idx`), `CHUNK` rows a
        statement, each its own transaction outside a caller's, so no long one holds back VACUUM or a concurrent index
        build: a passage written by `at` counts if its status then was active (its status now, unless it changed after
        `at`: then the old status of its first change after it, read by key). A ledger's first checkpoint after an
        archive's cut (`checkpoint_passages`); the tests' too."""
        n, key = 0, (None, None)
        while True:
            row = self.conn.execute(
                """WITH chunk AS (
                       SELECT created_at, id, fts IS NOT NULL AS passage, status, status_changed_at FROM records
                       WHERE created_at <= %(at)s
                         AND (%(ca)s::timestamptz IS NULL OR (created_at, id) > (%(ca)s::timestamptz, %(id)s::text))
                       ORDER BY created_at, id LIMIT %(chunk)s)
                   SELECT count(*) FILTER (
                              WHERE passage AND CASE WHEN status_changed_at IS NULL OR status_changed_at <= %(at)s
                                                     THEN status
                                                     ELSE coalesce((SELECT h.old_status FROM status_history h
                                                                    WHERE h.record_id = chunk.id AND h.at > %(at)s
                                                                    ORDER BY h.at, h.seq LIMIT 1), status) END = 'active'
                          ) AS n, count(*) AS rows,
                          (SELECT array[created_at::text, id] FROM chunk ORDER BY created_at DESC, id DESC LIMIT 1) AS last
                   FROM chunk""",
                {"at": at, "ca": key[0], "id": key[1], "chunk": CHUNK}, prepare=False).fetchone()
            n += row["n"]
            if row["rows"] < CHUNK:
                return n
            key = (row["last"][0], row["last"][1])

    def _checkpoints_between(self, lo: datetime, hi: datetime, n: int) -> list[tuple[datetime, int]]:
        """The counts at the checkpoint moments in (lo, hi], from the count `n` at `lo`, in one statement over the
        window's activity (the passages written in it with their status when written, its status changes of passages,
        as `_passages_between` reads them), bucketed by sub-step (`CHECKPOINT_STEP` / `CHECKPOINT_SUBSTEPS`): a moment
        at the end of every step with activity, and at the end of every sub-step of a step with more than
        `PASSAGE_WINDOW` / 4 rows of it (a bulk load), so no moment is more than that much activity from a checkpoint;
        and at `hi`."""
        sub = CHECKPOINT_STEP / CHECKPOINT_SUBSTEPS
        rows = self.conn.execute(
            """WITH first_change AS (
                   -- the first change of each passage written in the window that has changed: after `lo`, since a
                   -- record changes only once written; hashed, not read by key for each (random reads from a cold
                   -- cache at ten million records)
                   SELECT DISTINCT ON (h.record_id) h.record_id, h.old_status FROM status_history h
                   WHERE h.at > %(lo)s
                     AND h.record_id IN (SELECT id FROM records WHERE created_at > %(lo)s AND created_at <= %(hi)s
                                         AND status_changed_at IS NOT NULL AND fts IS NOT NULL)
                   ORDER BY h.record_id, h.at, h.seq),
               change AS (
                   SELECT r.created_at AS t,
                          CASE WHEN CASE WHEN r.status_changed_at IS NULL THEN r.status
                                         ELSE coalesce(f.old_status, r.status) END = 'active'
                               THEN 1 ELSE 0 END AS d
                   FROM records r LEFT JOIN first_change f ON f.record_id = r.id
                   WHERE r.created_at > %(lo)s AND r.created_at <= %(hi)s AND r.fts IS NOT NULL
                   UNION ALL
                   SELECT h.at, CASE WHEN h.new_status = 'active' THEN 1 ELSE 0 END
                                - CASE WHEN h.old_status = 'active' THEN 1 ELSE 0 END
                   FROM status_history h
                   WHERE h.at > %(lo)s AND h.at <= %(hi)s
                     AND coalesce(h.kind, (SELECT r.kind FROM records r WHERE r.id = h.record_id))
                         NOT IN ('source', 'part', 'embedding'))
               -- each change at the end of its sub-step (the boundary at or after it), never past its step's end
               SELECT least(date_bin(make_interval(secs => %(sub)s), t - interval '1 microsecond',
                                     '1970-01-01 00:00:00+00') + make_interval(secs => %(sub)s),
                            date_bin(make_interval(secs => %(step)s), t - interval '1 microsecond',
                                     '1970-01-01 00:00:00+00') + make_interval(secs => %(step)s)) AS at,
                      sum(d) AS d, count(*) AS rows
               FROM change GROUP BY 1 ORDER BY 1""",
            {"lo": lo, "hi": hi, "sub": sub, "step": CHECKPOINT_STEP}, prepare=False).fetchall()
        step = timedelta(seconds=CHECKPOINT_STEP)
        epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
        heavy: dict[datetime, int] = defaultdict(int)
        for r in rows:  # each step's activity, by the step's end
            heavy[epoch + -((epoch - r["at"]) // step) * step] += r["rows"]
        out = []
        for i, r in enumerate(rows):
            n += r["d"]
            end = epoch + -((epoch - r["at"]) // step) * step
            last_of_step = i + 1 == len(rows) or epoch + -((epoch - rows[i + 1]["at"]) // step) * step != end
            if heavy[end] > PASSAGE_WINDOW // 4 or (last_of_step and end <= hi):
                out.append((min(r["at"], hi) if heavy[end] > PASSAGE_WINDOW // 4 else end, n))
        if not out or out[-1][0] != hi:
            out.append((hi, n))
        return out

    def _stamp_status_changes(self, batch: int = 50_000) -> int:
        """Give every record with history and no `status_changed_at` its last change's time (migration 0043: the stamp
        says which records changed after a moment), once per ledger. ReceiptDB has stamped every status change since
        before 0.1, so there is nothing to do unless something else changed statuses: one check says so, reading the
        history's records through its index and each record by key, and the pass stops there. When there is, the
        records with history, `batch` at a time in a short transaction each, their last change from the history's
        index, and only those without a stamp written. Returns the records stamped."""
        if self.conn.execute("SELECT 1 FROM settings WHERE key = 'status_stamps_checked'").fetchone():
            return 0
        stamped = 0
        if self.conn.execute(
                """SELECT EXISTS (SELECT 1 FROM (SELECT DISTINCT record_id FROM status_history) h
                                  JOIN records r ON r.id = h.record_id WHERE r.status_changed_at IS NULL) AS any""",
                prepare=False).fetchone()["any"]:
            after = ""
            while True:
                with self.conn.transaction():
                    row = self.conn.execute(
                        """WITH last AS (SELECT record_id, max(at) AS at FROM status_history WHERE record_id > %(after)s
                                         GROUP BY record_id ORDER BY record_id LIMIT %(batch)s),
                                u AS (UPDATE records r SET status_changed_at = last.at FROM last
                                      WHERE r.id = last.record_id AND r.status_changed_at IS NULL RETURNING 1)
                           SELECT (SELECT max(record_id) FROM last) AS last, (SELECT count(*) FROM u) AS n""",
                        {"after": after, "batch": batch}, prepare=False).fetchone()
                if row["last"] is None:
                    break
                stamped, after = stamped + row["n"], row["last"]
        self.conn.execute("INSERT INTO settings (key, value) VALUES ('status_stamps_checked', now()::text) "
                          "ON CONFLICT (key) DO NOTHING")
        return stamped

    def checkpoint_passages(self, settled: datetime, limit: int = 1_000_000) -> dict:
        """Keep the exact passage count at checkpoint moments up to `settled` (finding GK-6; `_passages_at` reads
        them): one at the end of every hour (`CHECKPOINT_STEP`) with activity since this ledger's last, and of every
        sub-step of an hour heavier than a replay's window bound allows. The background worker's step
        (`receiptdb.checkpoints`) and `receipt index checkpoints` call it with a moment no transaction still open
        started at or before (`receiptdb.checkpoints.Settle`: so no late commit lands behind a checkpoint).

        From the last checkpoint, or the ledger's start (nothing before its first record), or an archive's cut (one
        pass in chunks, `_passages_by_pass`, since the archive took the history before it), it moves forward a window
        at a time: up to `CHUNK` rows of activity, read in one statement and kept in one short transaction, so a
        ledger's first checkpoints take as many short transactions as its size needs and an interrupted run carries on
        from the last kept. Another process keeping this ledger's (an advisory lock) makes this one return at once.
        Returns `written` (the moments) and `skipped` (why nothing was, or None)."""
        if not self.conn.execute("SELECT pg_try_advisory_lock(hashtextextended('receiptdb.passage_totals.' "
                                 "|| current_schema(), 0)) AS mine").fetchone()["mine"]:
            return {"written": [], "skipped": "another process is writing this ledger's checkpoints"}
        try:
            row = self.conn.execute(
                """SELECT (SELECT value::timestamptz FROM settings WHERE key = 'events_archived_before') AS cut,
                          (SELECT at FROM passage_totals ORDER BY at DESC LIMIT 1) AS last,
                          (SELECT n FROM passage_totals ORDER BY at DESC LIMIT 1) AS n,
                          (SELECT min(created_at) FROM records) AS first""").fetchone()
            written: list[datetime] = []
            if row["last"] is None:
                if row["cut"] is not None:
                    if row["cut"] > settled:
                        return {"written": [], "skipped": "the archive's cut is after the last settled moment"}
                    last, n = row["cut"], self._passages_by_pass(row["cut"])
                elif row["first"] is None or row["first"] > settled:
                    last, n = settled, 0
                else:
                    last, n = row["first"] - timedelta(microseconds=1), 0  # nothing was written before
                self.conn.execute("INSERT INTO passage_totals (at, n) VALUES (%s, %s) ON CONFLICT (at) DO NOTHING",
                                  (last, n))
                written.append(last)
            else:
                last, n = row["last"], row["n"]
            step = timedelta(seconds=CHECKPOINT_STEP)
            epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
            while len(written) < limit:
                # the window: from `last`, to the step boundary before the CHUNK-th row of activity (or the one after
                # it, for a step heavier than that), and never past `settled`
                w = self.conn.execute(
                    """SELECT least((SELECT created_at FROM records WHERE created_at > %(lo)s
                                     ORDER BY created_at OFFSET %(chunk)s LIMIT 1),
                                    (SELECT at FROM status_history WHERE at > %(lo)s ORDER BY at OFFSET %(chunk)s LIMIT 1))
                                  AS full_at,
                              least((SELECT min(created_at) FROM records WHERE created_at > %(lo)s),
                                    (SELECT min(at) FROM status_history WHERE at > %(lo)s)) AS next""",
                    {"lo": last, "chunk": CHUNK}, prepare=False).fetchone()
                if w["next"] is None or w["next"] > settled:
                    break
                hi = settled if w["full_at"] is None else min(settled, w["full_at"])
                boundary = epoch + ((hi - epoch) // step) * step
                if boundary > last and boundary >= w["next"]:
                    hi = boundary
                elif hi < settled:  # one step heavier than CHUNK: all of it, to its end or `settled`
                    hi = min(settled, epoch + -((epoch - w["next"]) // step) * step)
                with self.conn.transaction():
                    # the window's records from `records_created_id_idx`, by a bitmap scan (pages in order, read ahead):
                    # for a window a sixth of the table the planner preferred a scan of all of it, so a ledger's first
                    # checkpoints were quadratic in its size, and a plain index scan reads a cold heap page by page.
                    # The worker's own transaction, never a request's.
                    self.conn.execute("SELECT set_config('enable_seqscan', 'off', true), "
                                      "set_config('enable_indexscan', 'off', true)")
                    points = self._checkpoints_between(last, hi, n)
                    self.conn.execute("INSERT INTO passage_totals (at, n) SELECT * FROM unnest(%s::timestamptz[], "
                                      "%s::bigint[]) ON CONFLICT (at) DO NOTHING",
                                      ([a for a, _ in points], [v for _, v in points]))
                written += [a for a, _ in points]
                last, n = points[-1]
            # After the checkpoints, so a replay needn't wait for it: a record with history and no stamp (none
            # ReceiptDB wrote) was counted as never changed; if the pass stamps any, the checkpoints are counted again
            # at the next step.
            if self._stamp_status_changes():
                self.conn.execute("DELETE FROM passage_totals")
                return {"written": [], "skipped": "status changes without a stamp were stamped: counting again"}
            return {"written": written, "skipped": None}
        finally:
            self.conn.execute("SELECT pg_advisory_unlock(hashtextextended('receiptdb.passage_totals.' "
                              "|| current_schema(), 0))")

    def _keyword_hits(self, weights: dict[str, float], vector: list[float], model: str, policy: Policy, depth: int,
                      meta: dict | None) -> tuple[list[Hit], set[str]]:
        """Passages matching the query's rarest terms, scored by the IDF of the terms they contain, and the IDs of
        those left out because their sealed content can't be opened now (`_hits`).

        Two stages, so a common term with many matches stays fast: rank the matching passages by
        their own labels (which their embeddings inherit), with term frequency breaking ties, and keep
        the best few; then apply the full policy to their embeddings and compute vector distances for
        those only. The second stage enforces every filter, so nothing unreadable is ever returned.
        """
        self._require_vectors()
        # The lexemes are already stemmed, so the 'simple' config leaves them as they are.
        quoted = {lex: "'" + lex.replace("'", "''") + "'" for lex in weights}
        params = {"model": model, "q": _vec(vector), "tsq": " | ".join(quoted.values()), "depth": depth,
                  "pool": depth * 3}
        score = []
        for i, (lex, w) in enumerate(weights.items()):
            params[f"t{i}"], params[f"w{i}"] = quoted[lex], w
            score.append(f"CASE WHEN p.fts @@ to_tsquery('simple', %(t{i})s) THEN %(w{i})s ELSE 0 END")
        # Which full-text index: the live one (`records_fts_live_idx`) holds every passage not retired from search
        # (`search_retired`, migration 0038), so every active one, and leaves out what a prune took out (GH-12). A
        # point-in-time search may need a passage retired since, so it reads both, a BitmapOr of the two partial
        # indexes: the disjunction is each index's predicate, which is how the planner proves either applies.
        live = "(NOT p.search_retired OR p.search_retired)" if policy.point_in_time else "NOT p.search_retired"
        first = [live, _active_where(policy, "p", params), "p.kind <> 'answer'"]
        if policy.kinds:
            first.append("p.kind = ANY(%(kinds)s)")
            params["kinds"] = list(policy.kinds)
        if meta:
            first.append("p.meta @> %(meta)s::jsonb AND p.meta <> '{}'::jsonb")  # records_meta_idx is partial
            params["meta"] = json.dumps(meta)
        # The access predicate is written so no index but the full-text one can lead here: for an
        # anonymous caller, `acl = '[]'` would otherwise tempt the planner into scanning every public
        # record and filtering by term, which reads the whole table for a rare word (issue hunt H-009).
        first += _label_where(policy, "p", params, indexable=False)
        where = _search_where(policy, meta, params) + ["v.model = %(model)s"]
        # Candidates, term by term (rarest first; `weights` is ordered that way): at most `per_term`
        # readable matches each, through the full-text index. The index answers through a bitmap, so a
        # term's whole posting list is read; the heap scan stops at the limit. Ranking then touches a
        # bounded set however common the words are. A passage matching only very common words (whose
        # weight is near zero) may be left out; one with any rarer query word is found through that word.
        # Each branch scores the rows it reads (the full score over every term, not only its own: a
        # passage with two words can be outside each word's best `pool` by one word's weight alone) and
        # keeps its best `pool`. The score is a function of the record, so a record among the union's best
        # `pool` is among the best `pool` of every branch that found it, under the same (rank, tf, id)
        # order: the same pool as scoring the union, without reading each candidate again by key (M5-30).
        # `id` is the last key, so ties at the cut fall the same way every run.
        params["per_term"] = KEYWORD_PER_TERM
        rank = " + ".join(score)
        per_term = " UNION ALL ".join(
            f"(SELECT * FROM (SELECT p.id, ({rank}) AS rank, ts_rank(p.fts, to_tsquery('simple', %(tsq)s)) AS tf "
            f"FROM records p WHERE p.fts @@ to_tsquery('simple', %(t{i})s) AND {' AND '.join(first)} "
            f"LIMIT %(per_term)s) b ORDER BY rank DESC, tf DESC, id LIMIT %(pool)s)" for i in range(len(weights)))
        # A record found by several terms carries the same rank and tf in each branch: `DISTINCT ON` keeps
        # one (it must lead its own `ORDER BY`, hence the subquery).
        # Never prepared (`prepare=False`, as `_ann_rows` sends its settings): the plan depends on the terms' values,
        # which a generic plan can't see, and psycopg prepares a statement on its fifth run on a connection that
        # prepares (session pooling, direct), after which Postgres's plan cache chose the generic plan. Planned for
        # its values, a term in most passages is read by a scan that stops at `per_term` and each `to_tsquery` is
        # folded to a constant once; the generic plan reads that term's whole posting list through the full-text
        # index and evaluates `to_tsquery($n)` row by row. On the 2026-12 servers (set ab, 32 workers) prepared
        # planning fell 2.49 -> 0.07 ms and execution rose 28.1 -> 119.7 ms, halving hybrid searches. Same message,
        # same round trip; only the plan (tests/test_plans.py).
        rows = self.conn.execute(
            f"""WITH candidates AS (
                    SELECT * FROM (SELECT DISTINCT ON (id) id, rank, tf FROM ({per_term}) u ORDER BY id) d
                    ORDER BY rank DESC, tf DESC, id LIMIT %(pool)s)
                SELECT * FROM (
                    SELECT DISTINCT ON (p.id) p.id, p.kind, p.payload, p.meta, e.trust, e.license, e.ai_generated,
                           e.unknown_provenance, e.pii, e.origins, e.acl, e.subjects, e.valid_from, e.valid_to, e.egress,
                           v.embedding <=> %(q)s::halfvec AS distance, c.rank, c.tf
                    FROM candidates c
                    JOIN records p ON p.id = c.id
                    JOIN edges ed ON ed.parent = p.id
                    JOIN records e ON e.id = ed.child
                    JOIN vectors v ON v.id = e.id
                    WHERE {' AND '.join(where)}
                    ORDER BY p.id, distance, e.id) matches
                ORDER BY rank DESC, distance, id
                LIMIT %(depth)s""", params, prepare=False).fetchall()
        return self._hits(rows)

    def _hits(self, rows: list) -> tuple[list[Hit], set[str]]:
        """Search rows as hits, opened, and the IDs of those left out. A hit whose stored payload is sealed and can't be
        opened now (a key the key store doesn't hold, a value that doesn't decrypt) is left out: its marker is no
        passage for a prompt, nor a memory for a model to update (M5-56). Decided from the stored value, never the
        text, which may read `[erased]`; from the rows already fetched, so a search sends no statement more for it. A
        sealed question or answer in a hit's `meta` that can't be opened is left out of it."""
        hits, left_out = [], set()
        for r in rows:
            stored, stored_meta = r["payload"], r["meta"] if isinstance(r.get("meta"), dict) else {}
            r = self._open_row(r)
            if self._unopened(stored, r["payload"]):
                left_out.add(r["id"])
                continue
            meta = r["meta"]
            if stored_meta and any(self._unopened(stored_meta.get(k), meta.get(k)) for k in SEALED_META_KEYS):
                meta = {k: v for k, v in meta.items()
                        if not (k in SEALED_META_KEYS and self._unopened(stored_meta.get(k), v))}
            hits.append(Hit(r["id"], r["kind"], r["payload"], float(r["distance"]), _labels(r), meta))
        return hits, left_out

    def _check_model(self, model: str) -> None:
        active = self.active_model()
        if active is not None and model != active:
            raise ModelMismatchError(
                f"query embedder is {model!r} but the active index is {active!r}; "
                "cross-model similarity is meaningless — backfill and cutover first"
            )

    # ----------------------------------------------------------- ANN indexes

    def ann_index_state(self, model: str | None = None, count: bool = False, counts: dict | None = None,
                        bounded: bool = False) -> dict:
        """The HNSW index of `model` (default: the active model), as /v1/status, /ready and `receipt index
        status` report it. `state` is one of: `none` (nothing embedded yet), `missing`, `building` (a build is
        running, in this or another process), `invalid` (a build failed; the next build replaces it) or
        `ready`. `invalid` also covers a valid index whose build never recorded it (`ann_dim`): its client died
        after PostgreSQL finished the CONCURRENTLY build (a Job's deadline, an OOM kill, a node drain), and search
        doesn't use it until the next build adopts it. `needed` is true when there's no usable index and at
        least INDEX_NEEDED_ROWS vectors, so exact search is growing with the corpus. `leftover` is true when an
        interrupted `rebuild` left an index beside the model's (the replacement it was building, or the old one it
        had replaced) and no build is running: nothing searches it and every vector write maintains it, until the
        next build (`create_ann_index`, without `rebuild` too) finishes or clears it. `building` is true while a
        build holds the model's build lock (`create_ann_index`, in any session of this database): with `state` still
        `ready` while the index at the name serves searches, that is a rebuild, or the clearing of what an interrupted
        one left, under way, so a client polling for the end of one waits for `ready` with `building` and `leftover`
        both false, not for `ready` alone. `count=True` adds the exact number of vectors, retired and to retire
        (`index_counts`, a scan), or `counts` when given (counts taken earlier: /v1/status, GH-16). `needed` is never
        a scan: its count stops at the threshold. `bounded` (/v1/status, /ready) takes each read under
        `short_lock_wait`: a table or index locked past STATUS_LOCK_WAIT (a TRUNCATE of vectors, an index dropped or
        rebuilt, a migration) leaves its figure None, and a catalog read that can't be taken makes `state` `unknown`
        (with `needed` None), never a wait."""
        guard = self.bounded if bounded else (lambda fn, fallback=None: fn())
        if model is None:
            model = guard(self.active_model, _LOCKED)
        if model is _LOCKED:  # settings locked: which model is active is unknown
            return {"model": None, "state": "unknown", "needed": None, "threshold": INDEX_NEEDED_ROWS,
                    "leftover": False, "building": False}
        out: dict = {"model": model, "state": "none", "needed": False, "threshold": INDEX_NEEDED_ROWS, "leftover": False,
                     "building": False}
        if model is None:
            return out
        name = _ann_name(model)

        def read() -> tuple[bool | None, bool, bool]:
            indexes = self._ann_indexes(model)
            index = indexes.get(name)
            return (None if index is None else index["valid"], index is not None and index["recorded"],
                    any(n != name for n in indexes))

        def unknown(building: bool) -> dict:
            out.update(state="unknown", needed=None, building=building)
            if count and counts is not None:
                out.update(counts)
            return out

        first = guard(read, None)  # pg_get_expr takes the index's table's lock
        if first is None:
            return unknown(False)
        valid, recorded, beside = first
        # The catalog first, then the lock, and with the lock free the catalog again: a builder records before it
        # unlocks, so what is read after the lock was seen free is what that build left, never its last moment
        # (a valid index not yet recorded, a replacement not yet renamed) taken for an orphan or a leftover. Read with
        # a ready index too: a rebuild, or a build clearing a leftover, holds the lock before it touches the catalog.
        building = self._ann_building(model)  # pg_locks only: takes no lock
        if not building and (not (valid and recorded) or beside):
            again = guard(read, None)
            if again is None:
                return unknown(building)
            valid, recorded, beside = again
        if valid and recorded:  # search uses the index only through its recorded ann_dim
            out["state"] = "ready"  # (a rebuild running beside it included: search keeps using this one meanwhile)
        elif building:
            out["state"] = "building"
        else:
            out["state"] = "missing" if valid is None else "invalid"
        out["leftover"] = beside and not building
        out["building"] = building
        out["dim"] = guard(lambda: self._model_dim(model), None)
        if out["state"] == "ready":
            out.update(guard(lambda: self._ann_parameters(model), {}))
        if out["state"] != "ready":
            n = guard(lambda: self.conn.execute(_INDEX_NEEDED_SQL, (model, INDEX_NEEDED_ROWS)).fetchone()["n"], None)
            out["needed"] = None if n is None else n >= INDEX_NEEDED_ROWS
        if count:
            # The index's hygiene (roadmap M2-12): vectors it leaves out, entries it still holds for retracted
            # or superseded embeddings (`receipt index prune` takes them out past a share), its size on disk.
            out.update(counts if counts is not None else self.index_counts(model))
            if out["state"] == "ready":
                out["index_bytes"] = guard(lambda: self.conn.execute(
                    "SELECT pg_relation_size(to_regclass(quote_ident(current_schema()) || '.' || %s)) AS b",
                    (_ann_name(model),)).fetchone()["b"], None)
        return out

    def index_counts(self, model: str) -> dict:
        """`model`'s vectors, those retired (out of its index) and those to retire (`receipt index prune`): exact, a
        scan of its vectors joined to their records."""
        row = self.conn.execute(
            """SELECT count(*) AS n, count(*) FILTER (WHERE v.retired) AS retired,
                      count(*) FILTER (WHERE NOT v.retired AND r.status IN ('retracted', 'superseded', 'held')) AS to_retire
               FROM vectors v JOIN records r ON r.id = v.id WHERE v.model = %s""", (model,)).fetchone()
        return {"vectors": row["n"], "retired": row["retired"], "to_retire": row["to_retire"]}

    def _ann_parameters(self, model: str) -> dict:
        """A ready index's parameters against its corpus (M5-42): `built_vectors` (the count at its build; None for
        an index built before M5-42 recorded it), `vectors_estimate` (its `reltuples`, moved by ANALYZE), `m` and
        `ef_construction` (its own reloptions), the search breadth in effect and its `ef_source`, and `outgrown`:
        the corpus is past ANN_LARGE_ROWS, the graph is smaller than the pick at that size and nobody chose it
        (`m` or `ef_construction`: an index given either is never outgrown), and `build`: how its build went (GH-7;
        `create_ann_index`'s record: `memory_mb`, `needed_mb`, `cap`, `in_memory`, `spilled_after`, `serial_retry`,
        `seconds`; each null when nobody saw the build end, or it ran before GH-7 recorded it).
        `receipt index build --rebuild` picks again; nothing rebuilds unasked. An outgrown graph is logged once."""
        rows_sql, rows_params = _ann_cfg_sql(model)
        cfg = {r["key"]: r["value"] for r in self.conn.execute(
            "SELECT key, value FROM settings WHERE key = ANY(%s) UNION ALL " + rows_sql + " UNION ALL "
            "SELECT 'ann_options', array_to_string(c.reloptions, ',') FROM pg_class c JOIN pg_namespace n "
            "ON n.oid = c.relnamespace WHERE n.nspname = current_schema() AND c.relname = %s",
            ([f"ann_ef:{model}", f"ann_built:{model}"], *rows_params, _ann_name(model))).fetchall()}
        options = dict(o.split("=", 1) for o in (cfg.get("ann_options") or "").split(",") if "=" in o)
        built = json.loads(cfg[f"ann_built:{model}"]) if f"ann_built:{model}" in cfg else {}
        m, efc = int(options.get("m", 16)), int(options.get("ef_construction", 64))  # pgvector's defaults
        estimate = _corpus_rows(cfg, model)
        ef, source = self._ann_breadth(cfg, model)
        outgrown = estimate >= ANN_LARGE_ROWS and m < _ann_pick(estimate)[0] and not built.get("m_chosen")
        if outgrown and (seen := (self.schema(), model, built.get("vectors"))) not in _OUTGROWN_LOGGED:
            _OUTGROWN_LOGGED.add(seen)
            size = f"{built['vectors']} vectors" if built.get("vectors") else "a size not recorded (before M5-42)"
            log.warning("the %s search index in schema %s was built at %s with m=%d and has outgrown it (about "
                        "%d now): `receipt index build --rebuild` picks m=%d, ef_construction=%d (docs/ops/scaling.md)",
                        model, seen[0], size, m, estimate, *_ann_pick(estimate)[:2])
        return {"built_vectors": built.get("vectors"), "vectors_estimate": estimate, "m": m, "ef_construction": efc,
                "ef_search": ef, "ef_source": source, "outgrown": outgrown,
                # GH-7: how its build went (memory, in memory or not, a retry on one core); unknown before GH-7
                "build": built.get("build") or annbuild.unknown_build()}

    def _ann_building(self, model: str) -> bool:
        """Whether a build of `model`'s index holds its lock (`create_ann_index`), in any session of this database."""
        return self.conn.execute(
            """SELECT EXISTS (SELECT 1 FROM pg_locks l WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 2
                              AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
                              AND l.classid = (hashtext('receiptdb:ann')::bigint & 4294967295)
                              AND l.objid = (hashtext(current_schema() || ':' || %s)::bigint & 4294967295)) AS b""",
            (model,)).fetchone()["b"]

    def _ann_indexes(self, model: str, dim: int | None = None) -> dict[str, dict]:
        """`model`'s indexes in this schema by name: its own (`_ann_name`) and what an interrupted rebuild leaves
        beside it (`_next`, the replacement being built; `_old`, the index it replaced). Each has `valid` (PostgreSQL
        finished building it and maintains it: indisvalid, indisready and indislive, so never a CONCURRENTLY build
        or drop under way), `recorded` (the model's own index only: whether its build recorded `ann_dim`, which
        search goes by), `options` (its reloptions) and `fits`: it is the index `create_ann_index` builds for vectors
        of dimension `dim` (hnsw, halfvec_cosine_ops on embedding::halfvec(dim), WHERE model = the model AND NOT
        retired), so recording it makes search use it."""
        name = _ann_name(model)
        # The predicate's text is as PostgreSQL prints a text constant with standard_conforming_strings on (quotes
        # doubled, backslashes as they are); anything else reads as not fitting, and is built again.
        rows = self.conn.execute(
            """SELECT c.relname AS name, i.indisvalid AND i.indisready AND i.indislive AS valid,
                      array_to_string(c.reloptions, ',') AS options,
                      c.relname = %s AND EXISTS (SELECT 1 FROM settings WHERE key = %s) AS recorded,
                      a.amname = 'hnsw' AND i.indnatts = 1 AND o.opcname = 'halfvec_cosine_ops'
                        AND i.indrelid = to_regclass(quote_ident(current_schema()) || '.vectors')
                        AND pg_get_expr(i.indexprs, i.indrelid) = format('(embedding)::halfvec(%%s)', %s::int)
                        AND pg_get_expr(i.indpred, i.indrelid) = '((model = ' || chr(39)
                            || replace(%s::text, chr(39), chr(39) || chr(39)) || chr(39) || '::text) AND (NOT retired))'
                        AS fits
               FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_namespace n ON n.oid = c.relnamespace
               JOIN pg_am a ON a.oid = c.relam JOIN pg_opclass o ON o.oid = i.indclass[0]
               WHERE n.nspname = current_schema() AND c.relname = ANY(%s)""",
            (name, f"ann_dim:{model}", dim, model, [name, name + "_next", name + "_old"])).fetchall()
        return {r["name"]: {"valid": r["valid"], "recorded": r["recorded"], "fits": bool(r["fits"]),
                            "options": dict(o.split("=", 1) for o in (r["options"] or "").split(",") if "=" in o)}
                for r in rows}

    def _ann_index(self, model: str, dim: int | None = None) -> dict | None:
        """`model`'s own index in this schema (`_ann_indexes`), None when there's none."""
        return self._ann_indexes(model, dim).get(_ann_name(model))

    def _ann_index_valid(self, model: str) -> bool | None:
        """Whether `model`'s index exists and is valid; None when there's no index in this schema."""
        row = self.conn.execute(
            """SELECT i.indisvalid AS valid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid
               JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = current_schema() AND c.relname = %s""",
            (_ann_name(model),)).fetchone()
        return None if row is None else row["valid"]

    def _in_transaction(self) -> bool:
        return self.conn.info.transaction_status != psycopg.pq.TransactionStatus.IDLE

    @contextmanager
    def _build_turn(self, what: str):
        """The database's build turn (`build_turn`) around a build of the ledger's own (`prune_index`'s rebuild, a
        cutover's index), logged once a minute while it waits. Inside a caller's transaction it is not taken: a wait
        there would hold a snapshot the running build's CONCURRENTLY waits on (GH-7's D1), and such a build isn't
        CONCURRENTLY anyway."""
        if self._in_transaction():
            yield
            return

        def waiting(so_far: float) -> None:
            log.warning("%s in schema %s waits for the database's build turn: another ReceiptDB index build is running "
                        "(%.0f s so far)", what, self.schema(), so_far)
        with build_turn(self.conn, waiting):
            yield

    def create_ann_index(self, model: str, dim: int | None = None, m: int | None = None, ef_construction: int | None = None,
                         maintenance_work_mem: str | None = None, parallel_workers: int | None = None,
                         ef_search: int | None = None, concurrently: bool = True, rebuild: bool = False) -> dict:
        """Build an HNSW index for one embedding model. Searches with that model then use it.

        The build runs CONCURRENTLY: writes and searches keep working meanwhile, and one build at a time
        runs per model (another process finds it `building` and does nothing). Inside a caller's
        transaction, where CONCURRENTLY isn't possible, or with `concurrently=False`, the build locks
        `vectors` against writes until it ends. A leftover from a failed build (an invalid index) is
        replaced. `dim` defaults to the model's recorded dimension, and must equal it; a model with no vectors
        has nothing to index and is refused.

        Filtered searches use pgvector's iterative index scans, so policy filters don't silently
        return fewer than `k` results. Parameters left as None are chosen from the corpus size:
        m=24, ef_construction=256 and a search breadth of 400 at ANN_LARGE_ROWS (500k) vectors and above, and m=16,
        ef_construction=128 and 100 below (pgvector's default, 64, caps recall on clustered corpora: GH-20; see
        docs/ops/scaling.md). The breadth is stored only when given (`ann_ef:<model>`); otherwise each search
        picks it from the index's size, so it follows the corpus without a rebuild (M5-42). What the build chose
        and saw is `ann_built:<model>`; a rebuild that names nothing keeps what an operator chose before. Returns the parameters used (an index kept as it is: its own `m` and `ef_construction`) and the index's `state` (`ready`, or
        `building` when another process is building it).

        Without `maintenance_work_mem`, the build gets what its graph needs to fit in memory (`_build_memory`:
        pgvector's own allocation for the vectors the index will hold, plus 5% and 64 MB), up to
        RECEIPTDB_INDEX_BUILD_MEMORY_MB or the server's own setting, whichever is larger, and never more than that
        need (a parallel build reserves all of it as shared memory): pgvector builds several times faster in memory.
        A build that won't fit is said before it starts, pgvector's NOTICE that it left memory is captured, and the
        result's `build` (stored with the index: `ann_index_state`'s `build`) records the memory given and needed,
        where the bound came from (`cap`), `in_memory`, `spilled_after` and `seconds`. If a build we sized runs short
        of shared memory (a container's small /dev/shm, with parallel workers: SQLSTATE 53100 from dsm_impl.c), it is
        retried once without parallel workers, said, and recorded (`serial_retry`); memory refused outright (53200, a
        memory limit) is not retried.

        The index leaves out retired vectors (`prune_index`). `rebuild=True` replaces an existing index: the
        new one is built beside it (search keeps using the old one meanwhile), then takes its name
        (`replaced` in the result). Without it, an existing valid index is kept as it is. A valid index no build
        recorded (its client died after PostgreSQL finished the CONCURRENTLY build: a Job's deadline, an OOM kill,
        a node drain) is adopted (`adopted` in the result): recorded with its own m and ef_construction, so search
        uses it; one that isn't the index this build makes (another expression, predicate or method, or another
        graph than the `m` or `ef_construction` given now) is replaced.

        A rebuild that died part-way leaves an index beside the model's: its replacement (`_next`; PostgreSQL
        finishes a CONCURRENTLY build whose client is gone) or, after the two changed names, the old one (`_old`).
        Any build clears them first, `rebuild` or not: a valid replacement of the right shape takes the name as it
        would have (`replaced` and `adopted` in the result), anything else is dropped (`cleared` names them).
        `ann_index_state` reports them as `leftover`.
        """
        known = self._model_dim(model)
        if known is None:  # never an index for a model with no vectors: each is one more on every write (M5-04 piece 4)
            raise ReceiptError(f"no {model} vectors to index yet")
        if dim is not None and dim != known:  # an index of another dimension would refuse the model's next write
            raise ReceiptError(f"{model} vectors have dimension {known}, not {dim}")
        dim = known
        counted = self.conn.execute("SELECT count(*) AS n, count(*) FILTER (WHERE NOT retired) AS live FROM vectors "
                                    "WHERE model = %s", (model,)).fetchone()
        # The parameters are picked from every vector; the memory from those the index holds (NOT retired: after a
        # prune of half the corpus, the whole count would ask twice the need, all of it reserved by a parallel build).
        rows, live = counted["n"], counted["live"]
        # What someone chose before stays chosen (M5-42): a rebuild that names nothing (`prune_index`, a takeover)
        # keeps an operator's graph and breadth. An `ann_ef` row with no `ann_built` beside it is a build before
        # M5-42 storing its pick: not a choice, so this build clears it.
        prior = {r["key"].split(":", 1)[0]: r["value"] for r in self.conn.execute(
            "SELECT key, value FROM settings WHERE key = ANY(%s)", ([f"ann_built:{model}", f"ann_ef:{model}"],)).fetchall()}
        before = json.loads(prior["ann_built"]) if "ann_built" in prior else {}
        given = {k: v for k, v in (("m", m), ("ef_construction", ef_construction)) if v is not None}  # asked for now
        if m is None and ef_construction is None and before.get("m_chosen"):
            m, ef_construction = before.get("m"), before.get("ef_construction")
        if ef_search is None and before.get("ef_search_chosen") and "ann_ef" in prior:
            ef_search = int(prior["ann_ef"])
        # m_chosen covers either graph parameter: an index given only --ef-construction is the operator's graph too,
        # so it never reads outgrown on m.
        m_chosen, ef_chosen = m is not None or ef_construction is not None, ef_search is not None
        pick = _ann_pick(rows)
        m = m or pick[0]
        ef_construction = ef_construction or pick[1]
        ef_search = ef_search or pick[2]
        name = _ann_name(model)
        next_name, old_name = name + "_next", name + "_old"
        replacing = rebuild and self._ann_index_valid(model) is True
        build_name = next_name if replacing and concurrently and not self._in_transaction() else name
        sized = maintenance_work_mem is None
        plan = self._build_memory(live, dim, m, maintenance_work_mem)
        maintenance_work_mem = plan["memory"]
        out = {"model": model, "vectors": rows, "dim": dim, "m": m, "ef_construction": ef_construction,
               "ef_search": ef_search, "maintenance_work_mem": maintenance_work_mem, "state": "ready",
               "replaced": replacing, "adopted": False, "cleared": [], "build": None}
        # The build's record (GH-7): `memory_mb` as the server reports it for the CREATE INDEX, `in_memory` and
        # `spilled_after` from pgvector's NOTICE, `seconds` the statements' own time (every attempt's).
        build = {"memory_mb": None, "needed_mb": plan["needed_mb"], "cap": plan["cap"], "in_memory": None,
                 "spilled_after": None, "serial_retry": False, "seconds": None}
        spills: list[int] = []

        def note(diag) -> None:  # pgvector's "hnsw graph no longer fits into maintenance_work_mem after N tuples"
            n = annbuild.spilled_after(diag.message_primary)
            if n is not None:
                spills.append(n)

        def create_watched(warn: bool, builds: bool = True) -> None:
            """The CREATE INDEX, with the memory it was given read back, said beforehand when the graph won't fit
            (`warn`: the first attempt), and pgvector's NOTICE captured: the caller sets client_min_messages to notice
            around it, since a role or session at `warning` would drop it. `builds` False: the index is there already
            (IF NOT EXISTS makes the statement a no-op), so there is nothing to say or record."""
            if not builds:
                self.conn.execute(create)
                return
            got = int(self.conn.execute("SELECT setting FROM pg_settings WHERE name = 'maintenance_work_mem'"
                                        ).fetchone()["setting"]) // 1024
            build["memory_mb"] = got
            if warn and got < annbuild.graph_mb(live, dim, m):
                log.warning("%s", annbuild.before_text(model, self.schema(), live, build["needed_mb"], got, build["cap"]))
            spills.clear()
            self.conn.add_notice_handler(note)
            started = time.perf_counter()
            try:
                self.conn.execute(create)
            finally:
                self.conn.remove_notice_handler(note)
                build["seconds"] = round((build["seconds"] or 0) + time.perf_counter() - started, 1)
            build.update(in_memory=not spills, spilled_after=spills[0] if spills else None)
            if spills:
                log.warning("%s", annbuild.after_text(model, self.schema(), build))
            elif got < 0.98 * annbuild.graph_mb(live, dim, m, serial=False):
                log.warning("the %s index in schema %s was expected to leave memory (%d MB given, about %.0f MB of "
                            "graph) and pgvector said nothing: its NOTICE may have changed, so the record's in_memory "
                            "may be wrong", model, self.schema(), got, annbuild.graph_mb(live, dim, m, serial=False))

        def short(e: psycopg.Error) -> None:
            """A parallel attempt short of shared memory (a small /dev/shm), retried on one core: said, and recorded."""
            log.warning("%s", annbuild.short_text(model, self.schema(), annbuild.asked_mb(e) or build["memory_mb"]))
            build["serial_retry"] = True

        def limited(e: psycopg.Error) -> None:
            """Memory refused outright (53200 from dsm_impl.c: a memory limit): said in its own words, never retried."""
            if annbuild.shared_memory_failure(e) == "limit":
                log.error("%s", annbuild.limit_text(model, self.schema(), annbuild.asked_mb(e) or build["memory_mb"]))
        # (memory, parallel workers) per attempt: a build we sized is retried without parallel workers if
        # shared memory runs short; one the caller configured is not.
        attempts = [(maintenance_work_mem, parallel_workers)]
        if sized and maintenance_work_mem and parallel_workers is None:
            attempts.append((maintenance_work_mem, 0))
        if concurrently and self._in_transaction():
            concurrently = False  # CREATE INDEX CONCURRENTLY can't run inside a transaction block
        create = sql.SQL(
            "CREATE INDEX {concurrently} IF NOT EXISTS {name} ON vectors USING hnsw ((embedding::halfvec({dim})) "
            "halfvec_cosine_ops) WITH (m = {m}, ef_construction = {efc}) WHERE model = {model} AND NOT retired"
        ).format(concurrently=sql.SQL("CONCURRENTLY" if concurrently else ""), name=sql.Identifier(build_name),
                 dim=sql.Literal(dim), m=sql.Literal(m), efc=sql.Literal(ef_construction), model=sql.Literal(model))
        # The breadth is stored only when chosen; otherwise each search picks it from the index's size (M5-42).
        settings = [("ann_dim", str(dim)), ("ann_ef", str(ef_search) if ef_chosen else None),
                    ("ann_built", {"vectors": rows, "m": m, "ef_construction": ef_construction,
                                   "m_chosen": m_chosen, "ef_search_chosen": ef_chosen, "build": build})]

        def record(built: bool = True):
            if built:
                out["build"] = settings[2][1]["build"]
            for key, value in settings:
                value = json.dumps(value) if isinstance(value, dict) else value
                if not built and key != "ann_ef":
                    continue  # an index kept as it is keeps its build's record; a breadth given now is still stored
                if not built and value is None:
                    continue
                if value is None:
                    self.conn.execute("DELETE FROM settings WHERE key = %s", (f"{key}:{model}",))
                    continue
                self.conn.execute(
                    "INSERT INTO settings (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value",
                    (f"{key}:{model}", value))
            if not built and ef_chosen:
                # A breadth given to a kept index is the operator's from now on; on an index built before M5-42 (no
                # ann_built) the row is created, or the next rebuild would clear the breadth as an old auto-pick.
                self.conn.execute(
                    "INSERT INTO settings (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET "
                    "value = jsonb_set(settings.value::jsonb, '{ef_search_chosen}', 'true')::text",
                    (f"ann_built:{model}", json.dumps({"vectors": None, "ef_search_chosen": True})))
            if built and not ef_chosen:
                _BREADTH_LOGGED.discard((self.schema(), model, ef_search))

        def graph(index: dict) -> tuple[int, int]:  # as its reloptions say (pgvector's defaults when unset)
            return int(index["options"].get("m", 16)), int(index["options"].get("ef_construction", 64))

        def suits(index: dict) -> bool:
            # An index no build recorded that is the one this build would make: finished and maintained, of the model's
            # shape, and of the graph asked for now when one is (a build given --m isn't answered with another graph).
            built = dict(zip(("m", "ef_construction"), graph(index)))
            return bool(index["valid"]) and index["fits"] and all(built[k] == v for k, v in given.items())

        def adopt(index: dict) -> None:
            # The index's own graph. Chosen when it is the graph asked for now, or the one an operator chose before (a
            # rebuild that named nothing kept it); otherwise nobody's choice that we know of, so a rebuild that names
            # nothing picks again. Its count is the corpus now.
            built = graph(index)
            chosen = bool(given) or (bool(before.get("m_chosen")) and built == (before.get("m"), before.get("ef_construction")))
            out.update(m=built[0], ef_construction=built[1], adopted=True)
            # Nobody saw that build end: its record says unknown, not in memory (GH-7)
            settings[2] = ("ann_built", {"vectors": rows, "m": built[0], "ef_construction": built[1],
                                         "m_chosen": chosen, "ef_search_chosen": ef_chosen,
                                         "build": annbuild.unknown_build()})

        def swap(drop) -> None:
            # The replacement takes the name, and its record with it, in one transaction: ALTER INDEX ... RENAME waits
            # for no search or write (SHARE UPDATE EXCLUSIVE on the index), so a build that dies here leaves the old
            # index in use or the new one, never the name without an index. The old one is dropped after; a build that
            # dies before that leaves it as `_old`, which the next build clears.
            with self.conn.transaction():
                self.conn.execute(sql.SQL("ALTER INDEX IF EXISTS {} RENAME TO {}").format(
                    sql.Identifier(name), sql.Identifier(old_name)))
                self.conn.execute(sql.SQL("ALTER INDEX {} RENAME TO {}").format(
                    sql.Identifier(next_name), sql.Identifier(name)))
                record()
            drop(old_name)

        def finish(indexes: dict, drop) -> bool:
            """What an interrupted rebuild left beside the index, under the build's lock (so nobody is building it):
            the old index goes; its replacement takes the name if it is the index this build would make (True: there
            is nothing left to build), else goes too."""
            if old_name in indexes:
                drop(old_name)
                out["cleared"].append(old_name)
            left = indexes.get(next_name)
            if left is None:
                return False
            if rebuild or not suits(left):  # a rebuild builds anew: what was retired since is still in that graph
                drop(next_name)
                out["cleared"].append(next_name)
                return False
            adopt(left)
            out["replaced"] = name in indexes
            swap(drop)
            return True

        def session_settings() -> dict:  # the four a build sets, as the session has them now (GH-7 D7)
            return self.conn.execute(
                "SELECT current_setting('statement_timeout') AS st, current_setting('maintenance_work_mem') AS mwm, "
                "current_setting('max_parallel_maintenance_workers') AS pw, "
                "current_setting('client_min_messages') AS cmm").fetchone()

        def put_back(prior: dict, local: bool) -> None:
            self.conn.execute(
                "SELECT set_config('statement_timeout', %(st)s, %(l)s), set_config('maintenance_work_mem', %(mwm)s, %(l)s), "
                "set_config('max_parallel_maintenance_workers', %(pw)s, %(l)s), "
                "set_config('client_min_messages', %(cmm)s, %(l)s)", {**prior, "l": local})

        if not concurrently:
            def drop(index_name: str) -> None:
                self.conn.execute(sql.SQL("DROP INDEX IF EXISTS {}").format(sql.Identifier(index_name)))

            # Inside a caller's transaction the build's SET LOCALs (a savepoint's) would last until the caller's
            # commit: put back on the way out. A failed attempt's savepoint rolls them back by itself.
            caller = session_settings() if self._in_transaction() else None

            def leave(result: dict) -> dict:
                if caller is not None:
                    put_back(caller, True)
                return result

            for i, (memory, workers) in enumerate(attempts):
                try:
                    with self.conn.transaction():
                        self.conn.execute("SET LOCAL statement_timeout = 0")  # a build takes as long as it takes (M1-06)
                        # One build per model at a time here too: against a CONCURRENTLY build elsewhere, dropping its
                        # half-built index would wait for it while it waits for this transaction, and its last
                        # moment (valid, not yet recorded) would read as an orphan to adopt.
                        if not self.conn.execute(
                                "SELECT pg_try_advisory_xact_lock(hashtext('receiptdb:ann'), "
                                "hashtext(current_schema() || ':' || %s)) AS ok", (model,)).fetchone()["ok"]:
                            return leave({**out, "state": "building", "replaced": False})
                        indexes = self._ann_indexes(model, dim)
                        if not finish(indexes, drop):
                            index = indexes.get(name)
                            orphan = index is not None and index["valid"] and not index["recorded"] and not replacing
                            if (index is not None and not index["valid"]) or replacing or (orphan and not suits(index)):
                                drop(name)
                                index, orphan = None, False
                            # Large indexes build much faster when the whole graph fits in memory.
                            if memory:
                                self.conn.execute(sql.SQL("SET LOCAL maintenance_work_mem = {}").format(sql.Literal(memory)))
                            if workers is not None:
                                self.conn.execute(sql.SQL("SET LOCAL max_parallel_maintenance_workers = {}").format(sql.Literal(workers)))
                            self.conn.execute("SET LOCAL client_min_messages = notice")  # pgvector's NOTICE (GH-7)
                            kept = index is not None
                            create_watched(warn=i == 0, builds=not kept)
                            if orphan:
                                adopt(index)
                            elif kept:  # kept as it is: the graph it was built with, not today's pick (GH-20)
                                out.update(zip(("m", "ef_construction"), graph(index)))
                            record(built=not kept or orphan)
                    _forget_search_cfg(self.schema())
                    return leave(out)
                except psycopg.Error as e:
                    if i + 1 < len(attempts) and _short_of_shared_memory(e):
                        short(e)
                        out.update(adopted=False, cleared=[])  # that transaction's, rolled back with it
                        continue
                    limited(e)
                    raise
        # One build per model at a time, across processes: the lock is what ann_index_state reports as `building`.
        locked = self.conn.execute(
            "SELECT pg_try_advisory_lock(hashtext('receiptdb:ann'), hashtext(current_schema() || ':' || %s)) AS ok",
            (model,)).fetchone()["ok"]
        if not locked:
            return {**out, "state": "building", "replaced": False}

        def drop(index_name: str) -> None:
            self.conn.execute(sql.SQL("DROP INDEX CONCURRENTLY IF EXISTS {}").format(sql.Identifier(index_name)))

        try:
            indexes = self._ann_indexes(model, dim)
            if finish(indexes, drop):
                return out
            index = indexes.get(name)
            valid = None if index is None else bool(index["valid"])
            orphan = bool(valid) and not index["recorded"] and not replacing  # a build whose client died at its end
            if orphan and not suits(index):  # not the index this build makes for the model's search: built again
                valid = orphan = False
            if orphan:
                adopt(index)
            elif valid and not replacing:  # kept as it is: the graph it was built with, not today's pick (GH-20)
                out.update(zip(("m", "ef_construction"), graph(index)))
            if valid is False:  # a failed build's leftover: unusable, and IF NOT EXISTS would keep it
                drop(name)
            building = attempts if not valid or replacing else []
            # The session's own values, put back after each attempt: a RESET would drop what the caller set (GH-7 D7)
            prior = session_settings() if building else None
            for i, (memory, workers) in enumerate(building):
                try:
                    self.conn.execute("SET statement_timeout = 0")  # a build takes as long as it takes (M1-06)
                    if memory:
                        self.conn.execute(sql.SQL("SET maintenance_work_mem = {}").format(sql.Literal(memory)))
                    if workers is not None:
                        self.conn.execute(sql.SQL("SET max_parallel_maintenance_workers = {}").format(sql.Literal(workers)))
                    self.conn.execute("SET client_min_messages = notice")  # pgvector's NOTICE (GH-7)
                    try:
                        create_watched(warn=i == 0)
                    except Exception:
                        # A failed concurrent build leaves an invalid index behind; clear it while we still can.
                        try:
                            drop(build_name)
                        except Exception:  # noqa: BLE001 - e.g. the connection is gone; the next build replaces it
                            pass
                        raise
                    break
                except psycopg.Error as e:
                    if i + 1 < len(attempts) and _short_of_shared_memory(e):
                        short(e)
                        continue
                    limited(e)
                    raise
                finally:
                    put_back(prior, False)
            if build_name != name:  # the replacement is built: it takes the name, the old index goes
                swap(drop)
            else:
                with self.conn.transaction():
                    record(built=not valid or replacing or orphan)
        finally:
            self.conn.execute("SELECT pg_advisory_unlock(hashtext('receiptdb:ann'), hashtext(current_schema() || ':' || %s))",
                              (model,))
            _forget_search_cfg(self.schema())
        return out

    def _build_memory(self, rows: int, dim: int, m: int, given: str | None = None) -> dict:
        """The memory for an HNSW build of `rows` vectors (those the index will hold) at `m` (GH-7): `needed_mb`, what
        holds the whole graph (`annbuild.build_need_mb`: pgvector's own allocation, plus 5% and 64 MB), and `memory`,
        the maintenance_work_mem to set (None: the server's stays), by `annbuild.build_ask`: the need, up to
        RECEIPTDB_INDEX_BUILD_MEMORY_MB or the server's own setting, whichever is larger; 0 leaves the server's. `cap`
        says where the bound came from: `setting`, `server`, or `caller` for a `given` maintenance_work_mem, which is
        used as it is. `server_mb` is the server's setting."""
        need = annbuild.build_need_mb(rows, dim, m)
        server_mb = int(self.conn.execute(
            "SELECT setting FROM pg_settings WHERE name = 'maintenance_work_mem'").fetchone()["setting"]) // 1024
        if given is not None:
            return {"memory": given, "needed_mb": need, "cap": "caller", "server_mb": server_mb}
        ask, cap = annbuild.build_ask(need, config.get("RECEIPTDB_INDEX_BUILD_MEMORY_MB"), server_mb)
        return {"memory": None if ask is None else f"{ask}MB", "needed_mb": need, "cap": cap, "server_mb": server_mb}

    def ann_build_plan(self, model: str | None = None, m: int | None = None, ef_construction: int | None = None,
                       maintenance_work_mem: str | None = None) -> dict:
        """What a build of `model`'s index (the active model's by default) would do, building nothing (`receipt index
        build --dry-run`, GH-7): `vectors` (those the index would hold), the graph's `m` and `ef_construction` as the
        build would pick them, the memory `needed_mb` and `memory_mb` given (from the cap, `cap`), `in_memory_share`
        (the share of the graph that would be built in memory), and `parallel`: the workers a build may plan
        (`max_parallel_maintenance_workers`), the dynamic shared memory a parallel build reserves at its start
        (`shm_mb`: all of its memory, in /dev/shm with `dynamic_shared_memory_type` posix) and whether the server's
        `min_dynamic_shared_memory` may cover it (it is shared with every parallel query, so may, not does).
        Arithmetic and pg_settings only."""
        model = model or self.active_model()
        dim = self._model_dim(model) if model else None
        if dim is None:
            raise ReceiptError(f"no {model} vectors to index yet" if model else "nothing embedded yet")
        counted = self.conn.execute("SELECT count(*) AS n, count(*) FILTER (WHERE NOT retired) AS live FROM vectors "
                                    "WHERE model = %s", (model,)).fetchone()
        row = self.conn.execute("SELECT value FROM settings WHERE key = %s", (f"ann_built:{model}",)).fetchone()
        before = json.loads(row["value"]) if row else {}
        if m is None and ef_construction is None and before.get("m_chosen"):  # as create_ann_index keeps a choice
            m, ef_construction = before.get("m"), before.get("ef_construction")
        pick = _ann_pick(counted["n"])
        m, ef_construction = m or pick[0], ef_construction or pick[1]
        plan = self._build_memory(counted["live"], dim, m, maintenance_work_mem)
        if plan["memory"] is None:
            memory_mb = plan["server_mb"]
        elif plan["cap"] == "caller":  # as the server reads it (a bare number is kB there), then rolled back
            read: list[int] = []
            with self.conn.transaction():
                self.conn.execute(sql.SQL("SET LOCAL maintenance_work_mem = {}").format(sql.Literal(maintenance_work_mem)))
                read.append(int(self.conn.execute("SELECT setting FROM pg_settings WHERE name = 'maintenance_work_mem'"
                                                  ).fetchone()["setting"]) // 1024)
                raise psycopg.Rollback()
            memory_mb = read[0]
        else:
            memory_mb = int(plan["memory"][:-2])
        settings = {r["name"]: r["setting"] for r in self.conn.execute(
            "SELECT name, setting FROM pg_settings WHERE name IN ('max_parallel_maintenance_workers', "
            "'dynamic_shared_memory_type', 'min_dynamic_shared_memory')").fetchall()}
        workers = int(settings.get("max_parallel_maintenance_workers") or 0)
        pool = int(settings.get("min_dynamic_shared_memory") or 0)  # MB
        graph = annbuild.graph_mb(counted["live"], dim, m)
        return {"model": model, "vectors": counted["live"], "dim": dim, "m": m, "ef_construction": ef_construction,
                "needed_mb": plan["needed_mb"], "memory_mb": memory_mb, "cap": plan["cap"],
                "in_memory_share": round(min(1.0, memory_mb / graph), 2) if graph else 1.0,
                "parallel": {"workers": workers, "dynamic_shared_memory_type": settings.get("dynamic_shared_memory_type"),
                             "shm_mb": memory_mb if workers else 0, "min_dynamic_shared_memory_mb": pool,
                             "pool_may_cover": bool(workers) and pool >= memory_mb}}

    def probe_build_memory(self, memory_mb: int) -> dict:
        """Whether the database grants a parallel index build `memory_mb` of dynamic shared memory (`receipt index
        build --dry-run --probe`, GH-7): a ten-row unlogged table that plans a worker, and an HNSW build of it at that
        memory, all inside one transaction that is rolled back, so nothing is left whatever happens to the client. A
        short /dev/shm fails it in milliseconds (53100). The probe really reserves that memory for a moment: past a
        container's memory limit that can end the database (an out-of-memory kill), so it is asked for, never implied.
        Returns `granted` (None when nothing was asked: the server plans no parallel workers,
        max_parallel_maintenance_workers 0, so no build takes shared memory), and the `sqlstate` and `error` when not.
        It needs CREATE on the schema and a primary: a role without it, or a standby, is told so."""
        if self._in_transaction():
            raise ReceiptError("the build memory probe runs in a transaction of its own: call it outside one")
        out = {"memory_mb": int(memory_mb), "granted": None, "sqlstate": None, "shared_memory": None, "error": None}
        workers = int(self.conn.execute("SELECT setting FROM pg_settings WHERE name = "
                                        "'max_parallel_maintenance_workers'").fetchone()["setting"])
        if not workers:  # the plan says no parallel build: forcing a worker would ask what no build asks
            return {**out, "error": "not probed: max_parallel_maintenance_workers is 0, so builds take no shared memory"}
        table = sql.Identifier(f"receiptdb_build_probe_{self.conn.info.backend_pid}")
        try:
            with self.conn.transaction():
                self.conn.execute(sql.SQL("CREATE UNLOGGED TABLE {} (v halfvec(3)) WITH (parallel_workers = 1)").format(table))
                self.conn.execute(sql.SQL("INSERT INTO {} SELECT ARRAY[random(), random(), random()]::halfvec(3) "
                                          "FROM generate_series(1, 10)").format(table))
                self.conn.execute(sql.SQL("SET LOCAL maintenance_work_mem = {}").format(sql.Literal(f"{int(memory_mb)}MB")))
                self.conn.execute(sql.SQL("CREATE INDEX ON {} USING hnsw (v halfvec_cosine_ops)").format(table))
                raise psycopg.Rollback()
        except (psycopg.errors.InsufficientPrivilege, psycopg.errors.ReadOnlySqlTransaction) as e:
            return {**out, "sqlstate": e.sqlstate, "error": "not probed: the probe needs CREATE on the schema, and a "
                                                            "primary (not a standby)"}
        except psycopg.Error as e:
            return {**out, "granted": False, "sqlstate": e.sqlstate, "shared_memory": annbuild.shared_memory_failure(e),
                    "error": (str(e).strip().splitlines() or [type(e).__name__])[0][:300]}
        return {**out, "granted": True}

    def drop_ann_index(self, model: str) -> None:
        """Drop `model`'s HNSW index (concurrently, outside a transaction); searches with it go exact."""
        name = _ann_name(model)
        for index in (name, name + "_next", name + "_old"):  # an interrupted rebuild's leftovers with it
            self.conn.execute(sql.SQL("DROP INDEX {} IF EXISTS {}").format(
                sql.SQL("" if self._in_transaction() else "CONCURRENTLY"), sql.Identifier(index)))
        with self.conn.transaction():
            self.conn.execute("DELETE FROM settings WHERE key IN (%s, %s, %s)",
                              (f"ann_dim:{model}", f"ann_ef:{model}", f"ann_built:{model}"))
        _forget_search_cfg(self.schema())

    def prune_index(self, model: str | None = None, min_share: float | None = None, batch: int = 5000) -> dict:
        """Take the vectors of retracted and superseded embeddings out of the search index (roadmap M2-12).

        They stay stored: point-in-time replay searches them exactly, and an embedding that becomes active
        again (an identical re-derive, `restore`) is back in the index at once (a trigger). A few dead
        entries cost little, so nothing happens until they are at least `min_share` of what the index holds
        (RECEIPTDB_INDEX_PRUNE_SHARE, 0.1; 0 prunes any). Then they are marked `retired` and the index is
        rebuilt beside the old one, which it replaces: deleting them in place would leave VACUUM to repair
        the HNSW graph, which took minutes and cost recall (0.98 to 0.93 at half the vectors retracted),
        where the rebuild took seconds per hundred thousand vectors and kept it. Marking runs in short
        transactions of `batch` and skips records a running cascade holds (the next prune takes them).
        Run it outside a transaction, in the background (`receipt index prune`), never inside a cascade.

        Returns, per model: `dead` (entries the index holds for inactive embeddings), `share`, `retired`
        (marked now) and `rebuilt`."""
        if min_share is None:
            min_share = config.get("RECEIPTDB_INDEX_PRUNE_SHARE")
        models = [model] if model else self._vector_models()
        out: dict = {}
        for m in models:
            row = self.conn.execute(
                """SELECT count(*) AS n, count(*) FILTER (WHERE r.status IN ('retracted', 'superseded', 'held')) AS dead
                   FROM vectors v JOIN records r ON r.id = v.id WHERE v.model = %s AND NOT v.retired""", (m,)).fetchone()
            share = row["dead"] / row["n"] if row["n"] else 0.0
            out[m] = {"dead": row["dead"], "share": round(share, 4), "retired": 0, "rebuilt": False}
            if not row["dead"] or share < min_share:
                continue
            retired, last = 0, ""
            while True:
                with self.conn.transaction():
                    window = [r["id"] for r in self.conn.execute(
                        "SELECT id FROM vectors WHERE id > %s AND model = %s AND NOT retired ORDER BY id LIMIT %s",
                        (last, m, batch)).fetchall()]
                    if not window:
                        break
                    last = window[-1]
                    # FOR SHARE: a restore of one of these waits for this batch (and its trigger then clears the
                    # flag), or committed first and the record is no longer retracted here.
                    retired += self.conn.execute(
                        """UPDATE vectors v SET retired = true FROM (
                               SELECT r.id FROM records r WHERE r.id = ANY(%s) AND r.kind = 'embedding'
                                 AND r.status IN ('retracted', 'superseded', 'held') FOR SHARE OF r SKIP LOCKED) d
                           WHERE v.id = d.id""", (window,)).rowcount
            out[m]["retired"] = retired
            if self._ann_index_valid(m) is not None:  # a missing index leaves them out when it's built
                with self._build_turn(f"the rebuild of the {m} index after pruning"):  # one build at a time (GH-14)
                    out[m]["rebuilt"] = self.create_ann_index(m, rebuild=True)["replaced"]
            self._log("prune_index", None, model=m, retired=retired, rebuilt=out[m]["rebuilt"])
        return out

    def _ann_breadth(self, cfg: dict, model: str) -> tuple[int, str]:
        """The search breadth (`hnsw.ef_search`) for `model` and where it comes from: this connection's
        `ann_ef_search` (`connection`), the operator's `ann_ef:<model>` (`setting`), or else the pick for the corpus
        the index holds (`corpus`, M5-42), which follows the corpus without a rebuild. `cfg` holds the settings and
        the index's `ann_rows` (one query: `search_vector`'s). A corpus-driven breadth other than its build's pick is
        logged once per process."""
        if self.ann_ef_search is not None:
            return self.ann_ef_search, "connection"
        if f"ann_ef:{model}" in cfg:
            return int(cfg[f"ann_ef:{model}"]), "setting"
        rows = _corpus_rows(cfg, model)
        ef = _ann_pick(rows)[2]
        built = cfg.get(f"ann_built:{model}")
        if built and ef != _ann_pick(int(json.loads(built).get("vectors") or 0))[2]:
            seen = (self.schema(), model, ef)
            if seen not in _BREADTH_LOGGED:
                _BREADTH_LOGGED.add(seen)
                log.info("search breadth for %s in schema %s is now %d: its index holds about %d vectors "
                         "(`receipt index build --rebuild --ef-search N` fixes a breadth; docs/ops/scaling.md)",
                         model, seen[0], ef, rows)
        return ef, "corpus"

    def _search_cfg_key(self, model: str) -> tuple:
        info = self.conn.info
        return (info.host, info.port, info.dbname), self.schema(), model

    def _search_cfg(self, model: str, side_index: bool = False) -> dict:
        """Every setting a search of `model` needs, and the index's `ann_rows`, in one statement (each used to be its
        own query). With RECEIPTDB_SEARCH_FEWER_MESSAGES on, kept per (database, schema, model) for _SEARCH_CFG_TTL,
        so most searches send none: what another process changes (a seal, a cutover, an index built or dropped, an
        operator's breadth, an ANALYZE moving `reltuples`) reaches this process's searches within that, what this
        process changes as soon as it commits (`_forget_search_cfg`; under RECEIPTDB_POOLER=transaction the forget runs
        before the request commits, so within the TTL there too). A ledger with nothing embedded isn't kept: its first
        embedding is searchable at once. A search with a model other than the cached active one drops that model's
        entry and reads the active model live (`_check_model`), so a cutover never makes a search of the new model
        fail, and a client sending another model's searches can't empty the schema's other entries."""
        fewer = _fewer_messages()
        if fewer:
            key = self._search_cfg_key(model)
            hit = _SEARCH_CFG.get(key)
            if hit is not None and _clock() - hit[0] < _SEARCH_CFG_TTL:
                return hit[1]
            read_at, forgotten = _clock(), _SEARCH_CFG_FORGOTTEN[0]
        rows_sql, rows_params = _ann_cfg_sql(model)
        cfg = {r["key"]: r["value"] for r in self.conn.execute(
            "SELECT key, value FROM settings WHERE key = ANY(%s) UNION ALL " + rows_sql,
            (["vectors_sealed", "active_embedding_model", f"embedding_dim:{model}", f"ann_dim:{model}",
              f"ann_ef:{model}", f"ann_built:{model}"], *rows_params))}
        if fewer and (side_index or cfg.get("active_embedding_model") is not None) \
                and forgotten == _SEARCH_CFG_FORGOTTEN[0]:
            _SEARCH_CFG[key] = (read_at, cfg)
        return cfg

    def _ann_dim(self, model: str) -> int | None:
        row = self.conn.execute("SELECT value FROM settings WHERE key = %s", (f"ann_dim:{model}",)).fetchone()
        return int(row["value"]) if row else None

    def retire_for_search(self, batch: int = 5000, full: bool = False, full_after: float | None = None,
                          max_rows: int | None = None, pause: float | None = None) -> dict:
        """Take passages and vectors that are no longer active out of what search reads (finding GH-12).

        **Passages** (retracted, superseded, stale or held: PASSAGE_RETIRABLE) are marked `search_retired` (migration
        0038), which moves each one's full-text entry from `records_fts_live_idx`, which current search reads, to
        `records_fts_retired_idx`, which only point-in-time search adds; VACUUM then drops the dead entry from the live
        index. **Vectors** of retracted, superseded or held embeddings are marked `retired` (0009) for a model with no
        search index (an exact search then skips them through `vectors_live_idx`); a model with an index is left to
        `prune_index`, which rebuilds it without them (0009's path: marking under a live HNSW index would leave its
        graph for VACUUM to repair). Nothing is built, so there is no share to wait for, as `prune_index` waits. Each
        mark is one row update, in short transactions of `batch`, never inside a cascade, so status changes stay HOT
        updates; a row a running cascade or restore holds is skipped (`FOR NO KEY UPDATE SKIP LOCKED`) and taken by a
        later run. A record active again is back at once (triggers).

        What it reads: the status changes since the last run (`status_history` by its key, from the watermark in
        `settings`, `search_retire_seq`), not every live passage (the first run reads the whole history). The watermark
        is commit-safe: it moves to the sequence value a run read only once every transaction that could hold a lower
        seq has ended (a later run's snapshot xmin past that run's xmax), and stays below the first change of a record a
        lock kept from the run; a transaction left open holds it back, never skips it. A run whose history the archive
        took first (`status_history_archived_seq`, recorded by `archive_events`), and `full=True`, walk every live
        passage and every embedding of a model with no index instead.

        One run at a time a schema (a session advisory lock): another returns at once with `busy`. Returns `retired`
        (passages marked), `vectors_retired`, `busy`, `full` (whether it walked every live passage), `read` (records
        looked at) and `caught_up` (false: a later run has more to read, a commit still to wait for or a lock skipped).
        The server runs it in the background (RECEIPTDB_SEARCH_RETIRE_INTERVAL, and a full walk every
        RECEIPTDB_SEARCH_RETIRE_FULL_INTERVAL); `receipt index prune` runs it before `prune_index`."""
        out = {"retired": 0, "vectors_retired": 0, "busy": False, "full": full, "read": 0, "caught_up": False,
               "held_seconds": 0.0}
        if not self.conn.execute("SELECT pg_try_advisory_lock(hashtext('receiptdb:retire'), hashtext(current_schema())) "
                                 "AS ok").fetchone()["ok"]:
            return {**out, "busy": True}
        try:
            if max_rows is None:
                max_rows = config.get("RECEIPTDB_SEARCH_RETIRE_MAX_ROWS")
            if pause is None:
                pause = config.get("RECEIPTDB_SEARCH_RETIRE_PAUSE")
            return self._retire_for_search(out, batch, full, full_after, max_rows or 0, pause or 0.0)
        finally:
            self.conn.execute("SELECT pg_advisory_unlock(hashtext('receiptdb:retire'), hashtext(current_schema()))")

    def _retire_for_search(self, out: dict, batch: int, full: bool, full_after: float | None, max_rows: int = 0,
                           pause: float = 0.0) -> dict:
        self._retire_held = 0.0  # `_warn_held_mark` sets it when the watermark waits
        # The commit-safe watermark (GH-12's reviews, M-A). The invariant: a status change's history row takes its seq
        # inside a transaction that already has an xid (the status trigger runs after the update of `records`, which
        # assigned it; in a subtransaction the top-level xid comes first), and xids are assigned in increasing order.
        # So any writer holding a seq at or below the value this run reads got its xid before its seq, hence before this
        # run's own xid, taken after that read (`pg_current_xact_id()`, which assigns one; at the run's end, by a run
        # that stores a new pending value). A later run whose
        # snapshot xmin is above that xid knows every such writer has ended (committed, aborted, or a prepared
        # transaction resolved: xmin counts those too), and reads from the old mark what they committed: only then does
        # the watermark move to the value. Until then the rows above the watermark are read again each run, and a
        # transaction left open holds the mark back, never past it. (A snapshot's xmax is no bound: it is one past the
        # newest *completed* xid, and an open writer's can be above it, as Fable's second check showed.)
        settings = {r["key"]: r["value"] for r in self.conn.execute(
            """SELECT key, value FROM settings
               WHERE key IN ('search_retire_seq', 'search_retire_pending', 'status_history_archived_seq',
                             'search_retire_full_at', 'search_retire_full_cursor')""")}
        mark = int(settings["search_retire_seq"]) if "search_retire_seq" in settings else None
        # (seq, the run's xid, when): the seq value and the xid a later run's snapshot xmin must pass (above). A pair
        # from the first version (seq:xmax) is read as a pending value to wait on once more: harmless.
        parts = settings["search_retire_pending"].split(":") if "search_retire_pending" in settings else []
        pending = (int(parts[0]), int(parts[1]), float(parts[2])) if len(parts) == 3 else None  # an older form: dropped
        archived = int(settings["status_history_archived_seq"]) if "status_history_archived_seq" in settings else None
        last = self.conn.execute("SELECT pg_sequence_last_value(pg_get_serial_sequence('status_history', 'seq')) AS v"
                                 ).fetchone()["v"] or 0  # read before this run's xid, by its own statement
        # A mark past the sequence (a partial restore, a sequence reset) would skip every change until the sequence
        # caught up with it: say so, forget it and the pending value, and walk every live passage instead.
        if mark is not None and mark > last:
            log.warning("schema %s: the search-retirement watermark (%d) is past the status history's sequence (%d), as "
                        "after a partial restore or a sequence reset: it is reset and every live passage checked",
                        self.schema(), mark, last)
            self.conn.execute("DELETE FROM settings WHERE key IN ('search_retire_seq', 'search_retire_pending', "
                              "'search_retire_full_cursor')")
            mark, pending, full = None, None, True
            settings.pop("search_retire_full_cursor", None)
        snap = self.conn.execute("SELECT pg_snapshot_xmin(pg_current_snapshot())::text AS xmin, "
                                 "pg_snapshot_xmax(pg_current_snapshot())::text AS xmax").fetchone()
        xmin = int(snap["xmin"])
        # A pending xid from another cluster (a pg_dump restored, a blue/green switch) can be any number, and one
        # above this cluster's would hold the mark for good. Ours never is: the run that stored it had completed, so
        # its xid is below every later snapshot's xmax. One at or above it is dropped, and this run starts afresh.
        if pending is not None and pending[1] >= int(snap["xmax"]):
            log.info("schema %s: a search-retirement watermark from another database cluster was dropped",
                     self.schema())
            pending = None
        promotable = pending is not None and xmin > pending[1]
        if pending is not None and not promotable:
            self._warn_held_mark(pending)
        # History the archive took before this ledger read it (`archive_events` records the highest seq it deleted):
        # then walk every live passage. A ledger archived before that record existed has none: its first run, with
        # history missing from the start, walks too.
        if archived is not None:
            full = full or archived > (mark or 0)
        elif mark is None:
            lowest = self.conn.execute("SELECT min(seq) AS s FROM status_history").fetchone()["s"]
            full = full or (lowest is not None and lowest > 1 and self.conn.execute(
                "SELECT EXISTS (SELECT 1 FROM settings WHERE key = 'events_archived_before') AS a").fetchone()["a"])
        # The safety net (`full_after` seconds, the server's RECEIPTDB_SEARCH_RETIRE_FULL_INTERVAL): a full walk that
        # often, timed from the ledger's first run, by the database's clock.
        now = self.conn.execute("SELECT extract(epoch FROM now())::float8 AS t").fetchone()["t"]
        if full_after and full_after > 0:
            if "search_retire_full_at" not in settings:
                self._set_retire_setting("search_retire_full_at", str(now))
            elif now - float(settings["search_retire_full_at"]) >= full_after:
                full = True
        # A full walk a cap stopped goes on where it stopped (the next run walks on from that record's key), not from
        # the start: a capped `--full` or daily walk reads each passage once.
        # The cursor carries the walk's first run's watermark too ("<key>|<mark>"): the commit-safe value when the walk
        # began, which the walk covers (every passage committed by then). The runs of a walk never move the watermark;
        # the one that finishes sets it to that value, so the history read on from there covers whatever changed
        # while the walk went on, behind its cursor too (Fable's check of a7ffb2e9).
        walk_from = walk_mark = None
        if "search_retire_full_cursor" in settings:
            walk_from, bar, start = settings["search_retire_full_cursor"].rpartition("|")
            if not bar:  # an older form, the key alone: no watermark to finish with (the walk's end leaves it)
                walk_from, start = start, ""
            walk_mark = int(start) if start else None
            full = True
        out["full"] = full
        # Vectors only for models with no index and none being built (`prune_index` owns the indexed ones).
        bare = [m for m in self._vector_models()
                if self._ann_index_valid(m) is None and not self._ann_building(m)]
        eligible = """SELECT r.id, r.fts IS NOT NULL AS passage FROM records r
                      WHERE r.id = ANY(%(w)s)
                        AND ((r.fts IS NOT NULL AND NOT r.search_retired AND r.status = ANY(%(p)s))
                             OR (r.kind = 'embedding' AND r.embedding_model = ANY(%(bare)s) AND r.status = ANY(%(v)s)
                                 AND EXISTS (SELECT 1 FROM vectors v WHERE v.id = r.id AND NOT v.retired)))"""
        skipped: list[str] = []
        cursor_seq, cursor_id, read, capped = mark or 0, (walk_from or "") if full else "", 0, False
        while True:
            # Paced (GK-2): a pause between batches that wrote (RECEIPTDB_SEARCH_RETIRE_PAUSE), and at most `max_rows`
            # marked a run (RECEIPTDB_SEARCH_RETIRE_MAX_ROWS), the rest left to the next run: the first run after an
            # upgrade writes about 4 KB of WAL a passage with its vector, which would otherwise come all at once.
            if max_rows and out["retired"] + out["vectors_retired"] >= max_rows:
                capped = True
                break
            with self.conn.transaction():
                if full:  # every live passage, and every embedding of a model with no index, in key order
                    window = [r["id"] for r in self.conn.execute(
                        """SELECT id FROM records WHERE id > %s AND ((fts IS NOT NULL AND NOT search_retired)
                                                                     OR (kind = 'embedding' AND embedding_model = ANY(%s)))
                           ORDER BY id LIMIT %s""", (cursor_id, bare, batch)).fetchall()]
                    if not window:
                        break
                    cursor_id = window[-1]
                else:
                    changes = self.conn.execute(
                        "SELECT seq, record_id FROM status_history WHERE seq > %s ORDER BY seq LIMIT %s",
                        (cursor_seq, batch)).fetchall()
                    if not changes:
                        break
                    cursor_seq = changes[-1]["seq"]
                    window = list(dict.fromkeys(c["record_id"] for c in changes))
                read += len(window)
                # What is to be marked now, and of it what this run could lock: the rest a cascade or a restore holds.
                # Statements by key, with lists in between (one statement joining CTEs to each other planned nested loops).
                args = {"w": window, "p": list(PASSAGE_RETIRABLE), "v": list(VECTOR_RETIRABLE), "bare": bare}
                wanted = {r["id"] for r in self.conn.execute(eligible, args).fetchall()}
                if not wanted:
                    continue
                locked = self.conn.execute(sql.SQL("{} FOR NO KEY UPDATE OF r SKIP LOCKED").format(sql.SQL(eligible)),
                                           args).fetchall()
                skipped += sorted(wanted - {r["id"] for r in locked})
                ids = [r["id"] for r in locked if r["passage"]]
                if ids:
                    out["retired"] += self.conn.execute(
                        "UPDATE records SET search_retired = true WHERE id = ANY(%s) AND NOT search_retired", (ids,)).rowcount
                ids = [r["id"] for r in locked if not r["passage"]]
                if ids:
                    out["vectors_retired"] += self.conn.execute(
                        "UPDATE vectors SET retired = true WHERE id = ANY(%s) AND NOT retired", (ids,)).rowcount
            if pause > 0 and locked:
                time.sleep(pause)
        out["read"] = read
        out["capped"] = capped
        # The first change of a record a lock kept from this run: no watermark this run sets or carries goes past it.
        skip_floor = None
        if skipped:
            first = self.conn.execute("SELECT min(seq) AS s FROM status_history WHERE record_id = ANY(%s)",
                                      (skipped,)).fetchone()["s"]
            if first is not None:
                skip_floor = first - 1
        if full and capped:
            first_mark = walk_mark if walk_from is not None else (pending[0] if promotable else mark)
            if skip_floor is not None:  # a walk run that skipped a locked row: the finishing run must not pass it
                first_mark = None if first_mark is None else min(first_mark, skip_floor)  # None stays None: not safe
            self._set_retire_setting("search_retire_full_cursor",
                                     f"{cursor_id}|{'' if first_mark is None else first_mark}")
        elif full and walk_from is not None:
            self.conn.execute("DELETE FROM settings WHERE key = 'search_retire_full_cursor'")
        if full and not skipped and not capped:  # a complete walk: one that skipped locked rows doesn't count as the safety net
            self._set_retire_setting("search_retire_full_at", str(now))
        elif full and full_after:  # incomplete (a row lock held long): the next try in an hour, not on every retry
            self._set_retire_setting("search_retire_full_at", str(now - full_after + min(3600.0, full_after)))
        # The new watermark: the pending sequence value once its transactions have all ended, never past the first
        # change of a record a lock kept from this run; the pending pair replaced once it is promoted (or with none).
        start_mark = pending[0] if promotable else mark  # this run's commit-safe value, taken before it read anything
        new = start_mark
        if full:
            if walk_from is not None:  # a walk's later run: the value from when the walk began, once it finishes
                start_mark = walk_mark
            new = mark if capped else start_mark
        elif capped:  # never past what this run read: the next run goes on from there
            new = min(new, cursor_seq) if new is not None else None
        if new is not None and skip_floor is not None:  # incremental runs too, capped or not
            new = min(new, skip_floor)
        if new is not None and new != mark:
            self._set_retire_setting("search_retire_seq", str(new))
        # A quiet look (nothing since the pending value, the mark already there) writes nothing and takes no xid
        # (GK-4): the pending value stands.
        quiet = promotable and pending[0] == last and new == last and not skipped and not capped
        if (promotable or pending is None) and not quiet:
            # The run's own xid, taken after its read of the sequence (any later moment bounds the same writers), and
            # only by a run that stores it: a held run assigns none.
            own = int(self.conn.execute("SELECT pg_current_xact_id()::text AS x").fetchone()["x"])
            self._set_retire_setting("search_retire_pending", f"{last}:{own}:{now}")
        # Caught up: the watermark covers every change there is, and nothing was skipped. Otherwise the server runs
        # again soon (`receiptdb.search_retirement`): a change committed late, or a record a lock kept, is read then.
        out["caught_up"] = not skipped and not capped and new is not None and new >= last
        out["held_seconds"] = round(self._retire_held, 1)
        if out["retired"] or out["vectors_retired"]:
            self._log("retire_for_search", None, retired=out["retired"], vectors=out["vectors_retired"], full=full)
        return out

    def _warn_held_mark(self, pending: tuple) -> None:
        """The watermark waits on a transaction left open (GH-12): say so, once an hour a schema, with how long it has
        waited and the oldest open transaction's age; `held_seconds` goes in the run's result for the metric."""
        row = self.conn.execute(
            """SELECT extract(epoch FROM now())::float8 AS now,
                      (SELECT extract(epoch FROM now() - least(
                           (SELECT min(xact_start) FROM pg_stat_activity WHERE backend_xid IS NOT NULL),
                           (SELECT min(prepared) FROM pg_prepared_xacts))))::float8 AS oldest""").fetchone()
        held = row["now"] - pending[2] if pending[2] is not None else 0.0
        self._retire_held = held
        key = self.schema()
        last = _RETIRE_HELD_WARNED.get(key)
        if held >= 600 and (last is None or time.monotonic() - last >= 3600):
            _RETIRE_HELD_WARNED[key] = time.monotonic()
            log.warning("schema %s: taking retracted records out of what search reads has waited %.0f s for an open "
                        "transaction (the oldest open one is %.0f s old); end it, or a prepared transaction, to let "
                        "it through", key, held, row["oldest"] or 0.0)

    def _vector_models(self) -> list[str]:
        """The models `vectors` holds, by a skip scan over `vectors_model_idx` (one index probe a model, GK-3), not a
        scan of every vector."""
        return [r["model"] for r in self.conn.execute(
            """WITH RECURSIVE m AS (
                   SELECT (SELECT model FROM vectors ORDER BY model LIMIT 1) AS model
                   UNION ALL
                   SELECT (SELECT v.model FROM vectors v WHERE v.model > m.model ORDER BY v.model LIMIT 1) FROM m
                   WHERE m.model IS NOT NULL)
               SELECT model FROM m WHERE model IS NOT NULL""").fetchall()]

    def _set_retire_setting(self, key: str, value: str) -> None:
        self.conn.execute("""INSERT INTO settings (key, value) VALUES (%s, %s)
                             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""", (key, value))

    def search_vector(
        self, vector: list[float], model: str, policy: Policy | None = None, k: int = 5, meta: dict | None = None,
        side_index: bool = False,
    ) -> list[Hit]:
        """Like `search`, for a query vector computed elsewhere by `model`.

        `side_index=True` searches vectors stored with `put_embedding(..., index=False)` under `model`,
        without the active-model check.
        """
        hits, left_out = self._vector_hits(vector, model, policy, k, meta, side_index)
        _warn_left_out(left_out)
        return hits

    def _vector_hits(self, vector: list[float], model: str, policy: Policy | None, k: int, meta: dict | None,
                     side_index: bool = False) -> tuple[list[Hit], set[str]]:
        """`search_vector`'s hits, and the IDs of those left out because their sealed content can't be opened now."""
        policy = self._constrain(policy)
        cfg = self._search_cfg(model, side_index)
        if "vectors_sealed" in cfg:
            self._sealed_flag = True
            self._require_vectors()  # read live each time: the readiness a crash or restore takes away
        if not side_index:
            active = cfg.get("active_embedding_model")
            if active is None:
                return [], set()  # nothing has been embedded yet
            if model != active:
                _SEARCH_CFG.pop(self._search_cfg_key(model), None)  # a cutover since it was cached, or a wrong model
                self._check_model(model)  # raises ModelMismatchError
        vector = _clean_vector(vector)
        known = int(cfg[f"embedding_dim:{model}"]) if f"embedding_dim:{model}" in cfg else self._model_dim(model)
        if known is not None and known != len(vector):
            raise ReceiptError(f"{model} vectors have dimension {known}, not {len(vector)}")
        params = {"model": model, "q": _vec(vector), "k": k}
        where = _search_where(policy or Policy(), meta, params)
        dim = int(cfg[f"ann_dim:{model}"]) if f"ann_dim:{model}" in cfg else None
        if policy is not None and policy.point_in_time:
            dim = None  # replay may need retired vectors, which the index leaves out: search exactly
        # The vectors an exact search reads: outside point-in-time, only those not retired (`prune_index`), through
        # `vectors_live_idx` (migration 0039), so a retracted vector a prune took out is never read (GH-12). A retired
        # vector's record is never active, so this changes no result.
        live = "" if policy is not None and policy.point_in_time else " AND NOT v.retired"
        if dim is None:
            distance = "v.embedding <=> %(q)s::halfvec"
            where.append("v.model = %(model)s")  # (`live` goes where `v` is the table, not the candidates)
        else:
            # Match the partial HNSW index: same expression, the model as a literal and `NOT retired` in the
            # predicate. A retired vector's record is never active, so this changes no result.
            distance = f"(v.embedding::halfvec({dim})) <=> %(q)s::halfvec({dim})"
            where.append(sql.SQL("v.model = {} AND NOT v.retired").format(sql.Literal(model)).as_string(self.conn))
        # Equal distances are ordinary (one passage in two documents embeds to one vector), and a sort by distance
        # alone leaves their order, and which of them are cut at k, to the plan: the same search gave other hits once
        # the planner chose another join. Every exact form below orders by (distance, the embedding's ID, the
        # passage's ID), a total order (the passage's ID last: an embedding derived from several passages is a row
        # for each, at one distance and one embedding ID; the IDs in byte order, `COLLATE "C"`: the same in every
        # database whatever its collation, and a memcmp where a corpus of many copies makes most comparisons a
        # tie), so each returns the same hits in the same order under any plan, and the same as the other forms.
        # The index scan keeps `ORDER BY distance` alone (a second key would cost it the index): there a tie's
        # order is the index's own, the same on every run of a plan that walks the index (ANN_SETTINGS turn sorts
        # off; the nested loops above the scan keep its order), until the index or the search's breadth changes
        # (another `hnsw.ef_search` walks the graph differently: other tied hits). The two orders differ, so a
        # search that moves between the index and an exact form can return other tied hits (docs/ops/scaling.md).
        def query(distance: str, where: list[str], limit: str = "%(k)s", order: str = "distance") -> str:
            return f"""SELECT p.id, p.kind, p.payload, p.meta, e.trust, e.license, e.ai_generated, e.unknown_provenance, e.pii, e.origins,
                           e.acl, e.subjects, e.valid_from, e.valid_to, e.egress,
                           {distance} AS distance
                    FROM vectors v
                    JOIN records e ON e.id = v.id
                    JOIN edges ed ON ed.child = e.id
                    JOIN records p ON p.id = ed.parent
                    WHERE {' AND '.join(where)}
                    ORDER BY {order}
                    LIMIT {limit}"""

        # A search that matches little (fewer than SELECTIVE_ROWS embeddings, or RECEIPTDB_SEARCH_SELECTIVE_SHARE of
        # the model's vectors where that is more, pass the caller's access check and filters) runs filter-first
        # below, with or without an index: filtering every vector's record first and then computing distances for
        # the few that remain beats both an index scan that comes back short (or, at 10M vectors, full but with
        # the wrong rows: GH-17) and an exact scan of every vector.
        rows: list = []
        done = False
        if dim is not None and self._few_readable(policy or Policy(), model, meta, _corpus_rows(cfg, model), k=k,
                                                  exact=True):
            # Past the filter-first budget and short through the index: the exact search alone (the mark's note).
            return self._hits(self._filter_first(policy or Policy(), meta, params, None))
        selective = self._few_readable(policy or Policy(), model, meta, _corpus_rows(cfg, model), k=k)
        if selective and dim is not None:
            # Exact, unless more rows match the caller's access than SELECTIVE_EXAMINE_ROWS before validity, or as
            # many as RECEIPTDB_SEARCH_SELECTIVE_MAX are valid (a count that stopped at its examined bound can't
            # tell, and a short scan's mark allows up to the ceiling): then the index, and the verdict is "many".
            got = self._filter_first(policy or Policy(), meta, params, SELECTIVE_EXAMINE_ROWS,
                                     max(_selective_threshold(_corpus_rows(cfg, model)), _selective_max()))
            if got is None:
                selective = self._few_readable(policy or Policy(), model, meta, _corpus_rows(cfg, model), k=k,
                                               record=False)
            else:
                rows, done = got, True
        if dim is None and not selective:
            # No index, and the caller reads plenty: take the nearest n vectors by distance alone (a top-n sort
            # of ids and distances), then check those, growing n until k pass. The one-query form sorted every
            # vector's whole row, embedding included, before the access check, spilling to disk on default
            # settings (FB3-1: 18 s at 1M; 6-8x slower than this at 200k). A caller who reads a smaller share
            # takes more rounds; past CANDIDATES_MAX the one-query form runs instead.
            started = time.perf_counter()
            # The candidates' ID is collated in the select list, not in the ORDER BY: as a sort key of its own
            # (`ORDER BY distance, id COLLATE "C"`) it is one more column in every tuple the top-n sort reads (in
            # the database, 20,000 vectors without a tie, 2026-12-02: 2.14 ms against 2.10 without the key at
            # n = 40, 6.45 against 5.05 at n = 10,240; this form 2.03 and 4.87). The join then compares it under
            # the column's own collation (`COLLATE "default"`), or it would lose `records_pkey`. The outer order
            # is the subquery's with the passage's ID after: an incremental sort within each embedding, no more.
            params["n"] = k * 4
            while params["n"] <= CANDIDATES_MAX:
                # Composed (psycopg.sql): the distance expression, the filters and `live` are this code's own text.
                rows = self.conn.execute(sql.SQL(
                    """SELECT p.id, p.kind, p.payload, p.meta, e.trust, e.license, e.ai_generated, e.unknown_provenance, e.pii, e.origins,
                               e.acl, e.subjects, e.valid_from, e.valid_to, e.egress, v.distance
                        FROM (SELECT id COLLATE "C" AS id, model, {distance} AS distance FROM vectors v
                              WHERE v.model = %(model)s{live} ORDER BY distance, id LIMIT %(n)s) v
                        JOIN records e ON e.id = v.id COLLATE "default"
                        JOIN edges ed ON ed.child = e.id
                        JOIN records p ON p.id = ed.parent
                        WHERE {where}
                        ORDER BY v.distance, v.id, p.id COLLATE "C"
                        LIMIT %(k)s""").format(distance=sql.SQL(distance), live=sql.SQL(live),
                                               where=sql.SQL(" AND ".join(where))), params).fetchall()
                if len(rows) >= k:
                    break
                # Short, but were the candidates already every vector of the model? Then there are no more.
                if self.conn.execute(sql.SQL("SELECT count(*) AS c FROM (SELECT 1 FROM vectors v WHERE v.model = %(model)s{} "
                                             "LIMIT %(n)s + 1) s").format(sql.SQL(live)), params).fetchone()["c"] <= params["n"]:
                    break
                params["n"] *= 16
            else:
                rows = self.conn.execute(query(distance, where + (["NOT v.retired"] if live else []),
                                               order='distance, v.id COLLATE "C", p.id COLLATE "C"'), params).fetchall()
            self._exact_search_ran(model, time.perf_counter() - started)
            done = True  # fewer than k rows here means there are no more, not that the scan stopped short
        elif dim is not None and not selective:
            # Keep scanning the index until enough rows pass the filters, in exact distance order.
            ef = max(self._ann_breadth(cfg, model)[0], k)
            # Relaxed order for a caller whose access or filters leave rows out (ANN_SETTINGS' note): the scan
            # returns rows only roughly by distance, so the k are re-ranked exactly, through a materialized CTE (a
            # real sort, which the planner can't skip as satisfied by the index), ties by the passage's ID.
            pol = policy or Policy()
            relaxed = not (pol.bypass_acl and not (meta or pol.kinds or pol.destination or pol.commercial_use
                                                   or not pol.allow_pii or not pol.allow_ai_generated
                                                   or not pol.allow_unknown_provenance or TRUST_LEVELS[pol.min_trust] > 0))
            # RECEIPTDB_SEARCH_GENERIC_PLAN: the LIMIT in the text, so the one plan is costed for about k rows. As a
            # parameter, a generic plan costs it as a tenth of the rows (36,766 against 513 at 200k vectors), the
            # reason Postgres kept planning afresh, and a join chosen for that many rows could be a worse one at scale.
            # k is rounded up to a bucket (a bounded set of texts) and the rows cut to k on the server, by an outer
            # LIMIT k (a parameter: the plan is costed by the inner literal, so the HNSW path stays): the index returns
            # them in distance order, a larger LIMIT only lets the same scan run on, so the first k are the same rows,
            # and only those k cross the wire (2026-11-05: k = 25 had shipped its bucket's 50 rows, 28.4 rows a call
            # against 21.0 for the k mix 5/10/25/50). The outer ORDER BY makes distance order an SQL guarantee, not a
            # plan shape's: the subquery's order already satisfies it, so the planner adds no Sort node, with
            # enable_sort on or off, and ties keep the order the switch off returns them in.
            if relaxed:
                inner = query(distance, where, str(_ann_limit(k)) if k >= 0 else "%(k)s")  # one text, either switch
                rows = self._ann_rows(f"WITH s AS MATERIALIZED ({inner}) "
                                      'SELECT * FROM s ORDER BY s.distance + 0, s.id COLLATE "C" LIMIT %(k)s',
                                      params, ef, relaxed=True)
            elif _generic_plan() and k >= 0:  # a negative k keeps the parameter: Postgres refuses it, as before
                rows = self._ann_rows(f"SELECT * FROM ({query(distance, where, str(_ann_limit(k)))}) s "
                                      "ORDER BY s.distance LIMIT %(k)s",
                                      params, ef)
            else:
                rows = self._ann_rows(query(distance, where), params, ef)
        if len(rows) < k and not done:
            # The index scan stops after hnsw.max_scan_tuples candidates, so with a very selective
            # filter (a caller who can read little) it can come back short. Search exactly instead:
            # this expression and predicate don't match the index.
            if not selective:
                # The count said "many" (a stale verdict after a revocation, or rows the count can't rule out:
                # validity windows, a passage whose cascade is in flight), the scan found fewer than k: this caller's
                # next searches go filter-first at once for _SELECTIVE_TTL, not through another scan to its bound
                # first (at 400k vectors a scan that comes back short took 1.1 s at 20,000 candidates and 3.2 s at
                # 100,000, the review of 2026-12-03).
                self._few_readable(policy or Policy(), model, meta, _corpus_rows(cfg, model), k=k, short=True)
            rows = self._filter_first(policy or Policy(), meta, params, None)
        return self._hits(rows)

    def _filter_first(self, policy: Policy, meta: dict | None, params: dict, budget: int | None,
                      cap: int | None = None) -> list | None:
        """The exact search for a caller who reads few: their readable rows first, then the distance to each of the
        valid ones (`params`: the search's, with `q` and `k`). With a `budget`, None if more rows than it match the
        caller's access before validity (`SELECTIVE_EXAMINE_ROWS`), or `cap` or more of them are valid (the
        ceiling, RECEIPTDB_SEARCH_SELECTIVE_MAX): no index serves the windows, so they are checked on each matching row, and past
        either the index serves the caller better. Without one (the fallback after a
        short index scan, or no index), every matching row.

        Only the IDs and distances go through the ordering, and the rows are read for the k that win: carrying
        every readable row's payload and labels through it spilled (20,000 readable rows wrote 25.5 MB of temp at
        work_mem 4 MB and 32 MB alike, the review of 2026-12-03). The top k are read again by primary key in the
        same statement, so under the same snapshot as the filter."""
        # The embedding's own filters (access, labels, status) find the matching rows, the budget's measure; the
        # windows mark the valid ones; only those are joined to their passages (status), so an expired row costs
        # its index entry and heap tuple, not two lookups more. A `kinds` or `meta` filter is on the passage and may
        # be what leads the plan (records_meta_idx), so then the passage is joined among the matching rows.
        matching = [_active_where(policy, "e", params)] + _label_where(
            dataclasses.replace(policy, include_expired=True), "e", params, prefilter=True)
        passage = _passage_where(policy, meta, params)
        joined = bool(policy.kinds or meta)
        validity = _validity_where(policy, "e", params)
        if budget is not None:
            params["examine"], params["cap"] = budget, cap if cap is not None else SELECTIVE_ROWS
        over = ("(SELECT count(*) > %(examine)s OR count(*) FILTER (WHERE valid) >= %(cap)s FROM matching)"
                if budget is not None else "false")
        join = "JOIN edges ed ON ed.child = {}.id JOIN records p ON p.id = ed.parent"
        rows = self._with_settings(
            f"""WITH matching AS MATERIALIZED (
                    SELECT {"p.id, " if joined else ""}e.id AS eid,
                           {"(" + " AND ".join(validity) + ")" if validity else "true"} AS valid
                    FROM records e {join.format("e") if joined else ""}
                    WHERE e.kind = 'embedding' AND e.embedding_model = %(model)s
                      AND {' AND '.join(matching + (passage if joined else []))}
                    {"LIMIT %(examine)s + 1" if budget is not None else ""}),
                o AS MATERIALIZED (
                    SELECT {over} AS over),
                readable AS MATERIALIZED (
                    SELECT {"m.id" if joined else "p.id"}, m.eid
                    FROM matching m {"" if joined else "JOIN edges ed ON ed.child = m.eid JOIN records p ON p.id = ed.parent"}
                    WHERE m.valid AND NOT (SELECT over FROM o){"" if joined else " AND " + " AND ".join(passage)}),
                top AS MATERIALIZED (
                    SELECT r.id, r.eid, v.embedding <=> %(q)s::halfvec AS distance
                    FROM readable r JOIN vectors v ON v.id = r.eid AND v.model = %(model)s
                    ORDER BY distance, r.eid COLLATE "C", r.id COLLATE "C"
                    LIMIT %(k)s)
                SELECT o.over, p.id, p.kind, p.payload, p.meta, e.trust, e.license, e.ai_generated,
                       e.unknown_provenance, e.pii, e.origins, e.acl, e.subjects, e.valid_from, e.valid_to, e.egress,
                       t.distance
                FROM o LEFT JOIN (top t JOIN records e ON e.id = t.eid JOIN records p ON p.id = t.id) ON true
                ORDER BY t.distance, t.eid COLLATE "C", t.id COLLATE "C"
            """, params, lambda generic: _EXACT_SETTINGS, {}, prepared=False)
        if rows and rows[0]["over"]:
            return None
        return [{key: value for key, value in r.items() if key != "over"} for r in rows if r["id"] is not None]

    def _ann_rows(self, statement: str, params: dict, ef: int, relaxed: bool = False) -> list:
        """`statement`'s rows under ANN_SETTINGS (`_ann_settings`, in relaxed order if `relaxed`), the settings
        ending with it (M5-37).

        On an idle autocommit connection (the server's pool in session mode, `Ledger.connect`) the settings and
        the statement go in one pipeline: the statements before its Sync are one implicit transaction, so the
        transaction-local settings reach the statement and end at the Sync, error or not, in one round trip. The
        rows are fetched after the block: a fetch inside it sends a flush request and costs a round trip of its
        own (an `EXPLAIN` through here is read the same way). Inside a transaction (a caller's own block; a
        transaction pooler's request other than a search's) the block below is only a savepoint, and transaction-local settings would
        outlive its release: rolling it back undoes them (H-001); that keeps today's round trips.
        The pipeline alone is opt-in (RECEIPTDB_ANN_PIPELINE=on): its extra socket polls each drop and retake the GIL;
        where a worker is limited by its own cores the loss went with a shorter switch interval (M5-37's pinned probe,
        2026-10-31). With both switches off, the block is taken everywhere.

        RECEIPTDB_SEARCH_FEWER_MESSAGES=on (the default since the server A/Bs of 2026-11-05, where the two switches
        together gained at every size measured, 1 to 32 processes) takes the pipeline whatever RECEIPTDB_ANN_PIPELINE says, and inside a transaction sends the savepoint, the settings and the statement in one pipeline,
        then rolls the savepoint back and releases it in one more round trip (two, against five): the settings end
        there, error or not, so they never reach the request's later statements nor, through a pooler, another
        request. The block's ROLLBACK also empties psycopg's prepared-statement cache on every search (a ROLLBACK
        does); the autocommit pipeline sends none, so a search's statements are prepared after a few on a
        connection that prepares (session pooling, direct).

        RECEIPTDB_SEARCH_GENERIC_PLAN=on (the default too, since 2026-11-05) adds `plan_cache_mode = force_generic_plan` to the
        autocommit pipeline's settings and prepares the statement from its first run, so it is planned once per
        connection (again after DDL, an ANALYZE or a change of search path) instead of on every execution. Only
        there: the savepoint path's ROLLBACK TO empties psycopg's cache on every search, so nothing is reused, and
        a connection that prepares nothing (`prepare_threshold=None`: RECEIPTDB_POOLER=transaction without
        RECEIPTDB_POOLER_PREPARED) gets nothing; with it, the armed path below prepares (M6-34 (b)).

        A search route's connection under RECEIPTDB_POOLER=transaction is armed (`pooling.scoped(..., implicit=True)`,
        M6-34): idle, autocommit, and every statement sent with the request's prelude by the pool's guard cursor. It
        takes the autocommit pipeline whatever the switches say: the prelude, the settings and the statement before
        one Sync, one implicit transaction, one round trip (the block would be four: BEGIN, two pipelines, ROLLBACK).
        Inside a transaction it never takes the savepoint pipeline, whose end is two statements in one message, which
        the guard can't send in a pipeline: the block below runs, the guard's prelude with each statement."""
        return self._with_settings(statement, params, _ann_settings, _ann_params(ef, relaxed), prepared=True)

    def _with_settings(self, statement: str, params: dict, settings_sql: Callable[..., str], settings: dict,
                       prepared: bool) -> list:
        """`statement`'s rows under the transaction-local settings `settings_sql(generic)` sends with `settings`,
        ending with it, by `_ann_rows`' ways (its docstring). `prepared`: the statement may run prepared under a
        generic plan (RECEIPTDB_SEARCH_GENERIC_PLAN); otherwise it is sent as `conn.execute` would."""
        conn = self.conn
        status = conn.info.transaction_status
        fewer = _fewer_messages()
        armed_with = pooling.armed(conn)
        armed = armed_with is not None
        if armed and status == psycopg.pq.TransactionStatus.IDLE:
            # One prelude for both statements (the guard would send it before each), on plain cursors, in one span.
            # Prepared under one generic plan where the pooler keeps prepares (RECEIPTDB_POOLER_PREPARED, M6-34 (b));
            # if it loses one, prepares go off for the process and the search runs again unprepared, once. Plain
            # cursors, not the replan cursor: in a pipeline the error comes at its end, outside any cursor, so a stale
            # plan (GK-1) is caught here, and the search runs again once, its statements dropped.
            for attempt in (0, 1):
                generic = prepared and _generic_plan() and conn.prepare_threshold is not None
                try:
                    with tracing.span("db.query", "client", **{"db.system": "postgresql", "db.operation": "SELECT"}), \
                            conn.pipeline():
                        pooling._send_prelude(conn, armed_with)
                        psycopg.Cursor(conn).execute(settings_sql(generic), settings,
                                                     prepare=False)  # a cursor each: the rows are the statement's
                        cur = psycopg.Cursor(conn).execute(statement, params, prepare=True if generic else False)
                    return cur.fetchall()
                except psycopg.Error as exc:
                    if not attempt and generic and pooling.prepare_failed(conn, exc):
                        continue
                    if pooling.stale_plan(conn, exc, retried=not attempt) and not attempt:
                        continue
                    raise
        if (status == psycopg.pq.TransactionStatus.IDLE and conn.autocommit
                and (fewer or config.get("RECEIPTDB_ANN_PIPELINE")) and psycopg.Pipeline.is_supported()):
            for attempt in (0, 1):  # a stale plan (GK-1) comes at the pipeline's end: run again once, dropped
                generic = prepared and _generic_plan() and conn.prepare_threshold is not None
                try:
                    with conn.pipeline():
                        conn.execute(settings_sql(generic), settings)
                        cur = conn.execute(statement, params, prepare=True if generic else None)
                    return cur.fetchall()
                except psycopg.Error as exc:
                    if not (pooling.stale_plan(conn, exc, retried=not attempt) and not attempt):
                        raise
        if fewer and not armed and status == psycopg.pq.TransactionStatus.INTRANS and psycopg.Pipeline.is_supported():
            try:
                with conn.pipeline():
                    conn.execute("SAVEPOINT receiptdb_ann", prepare=False)
                    conn.execute(settings_sql(False), settings)
                    cur = conn.execute(statement, params)
                rows = cur.fetchall()
            except BaseException:
                if not conn.closed:
                    with contextlib.suppress(psycopg.Error):  # the savepoint may never have been made; the error stands
                        conn.execute(_ANN_SAVEPOINT_END, prepare=False)
                raise
            conn.execute(_ANN_SAVEPOINT_END, prepare=False)
            return rows
        if (not prepared and not armed and status == psycopg.pq.TransactionStatus.IDLE and conn.autocommit
                and conn.info.pipeline_status == psycopg.pq.PipelineStatus.OFF):
            # An unprepared statement (the filter-first search, GH-17) on an idle autocommit connection with the switches
            # off, outside a caller's pipeline (where every statement is sent extended, one command each, so the block
            # below runs): the settings and the statement in one simple-query message, bound on the client. Postgres runs a
            # message's statements as one implicit transaction, planning each after the one before has run, so the
            # transaction-local settings reach the statement's plan and end with it, error or not: one round trip, not
            # the block's four (BEGIN, two statements, ROLLBACK: the vector search 6 against its budget of 3 on the
            # levers-off leg, 2026-12-04). No pipeline, so it suits a pooler that mishandles them, as the switches off do.
            cur = psycopg.ClientCursor(conn, row_factory=conn.row_factory)
            with tracing.span("db.query", "client", **{"db.system": "postgresql", "db.operation": "SELECT"}):
                cur.execute(f"{settings_sql(False)}; {statement}", {**params, **settings})
            cur.nextset()  # the settings' row, then the statement's rows
            return cur.fetchall()
        with conn.transaction(force_rollback=True):
            conn.execute(settings_sql(False), settings)
            return conn.execute(statement, params).fetchall()

    def _exact_search_ran(self, model: str, seconds: float) -> None:
        """After an exact scan of every `model` vector (no index): warn when it was slow (rate-limited per
        schema), and tell the server, which may build the index (H-005)."""
        if seconds >= SLOW_EXACT_SEARCH:
            schema = self.schema()
            now = time.monotonic()
            if now - _SLOW_LOGGED.get(schema, -_SLOW_LOG_EVERY) >= _SLOW_LOG_EVERY:
                _SLOW_LOGGED[schema] = now
                log.warning("exact vector search took %.0f ms in schema %s: %s has no search index, so search grows "
                            "with the corpus. Build it with `receipt index build` or POST /v1/ann-index; the server "
                            "builds it by itself past 5,000 vectors unless RECEIPTDB_AUTO_INDEX is off "
                            "(docs/ops/scaling.md)", seconds * 1000, schema, model)
        if self.on_index_needed is not None:
            self.on_index_needed(model)

    def _few_readable(self, policy: Policy, model: str, meta: dict | None = None, vectors: int = 0,
                      k: int | None = None, short: bool = False, record: bool | None = None,
                      exact: bool = False) -> bool:
        """Whether this search matches only a few embeddings of `model` (fewer than `_selective_threshold(vectors)`
        pass the caller's access check and the policy's label, validity, kind, egress and `meta` filters: the
        RECEIPTDB_SEARCH_SELECTIVE_SHARE of the model's `vectors`, between SELECTIVE_ROWS and
        RECEIPTDB_SEARCH_SELECTIVE_MAX), so a filter-first exact search beats an HNSW scan that would come back short
        and then fall back (issue hunt H-002), or, at 10M vectors, come back full with a quarter of the wrong rows,
        which no fallback sees (GH-17). The count stops at the threshold. Without a `kinds` or `meta` filter it
        reads the embeddings alone, not their edges and passages (M5-32): it drops the passage's status, so it can
        only overcount (an active embedding under a passage whose cascade is in flight), towards the index path.
        Cached per schema, caller and filter, a "selective" verdict _SELECTIVE_TTL and a "not selective" one
        _SELECTIVE_TTL_UNSELECTIVE; it decides speed, and with an index which order equal distances come back in
        (the index's, or the exact forms': `_vector_hits`), never who reads what.

        `short=True`: this caller's index scan for `k` rows just came back short (a stale "not selective" verdict
        after a revocation, or the passages' status). If a count up to RECEIPTDB_SEARCH_SELECTIVE_MAX finds fewer,
        their searches for k's bucket (`_ann_limit`) go filter-first for _SELECTIVE_TTL, not through another scan
        to its bound first; past the ceiling they never do. `record` stores that verdict without counting (False:
        the filter-first search found more rows than its budget), and drops a mark for k's bucket; after False, no
        short scan marks the caller until _SELECTIVE_TTL_UNSELECTIVE has passed. A short scan then marks them for
        the exact search without a budget instead, for k's bucket and the rest of that verdict's life: `exact=True`
        answers whether that mark stands (no count), and `_vector_hits` then skips the index scan, which would only
        come back short again (at 10M, 500,000 matching rows: 456 ms for 3 rows before the 1.43 s exact search)."""
        filtered = bool(meta or policy.kinds or policy.destination or policy.commercial_use or not policy.allow_pii
                        or not policy.allow_ai_generated or not policy.allow_unknown_provenance or TRUST_LEVELS[policy.min_trust] > 0)
        if policy.bypass_acl and not filtered:
            return False
        threshold = _selective_threshold(vectors)
        key = (self.schema(), model, tuple(sorted(policy.principals or ())), policy.bypass_acl, policy.min_trust,
               policy.commercial_use, policy.allow_pii, policy.allow_ai_generated, policy.allow_unknown_provenance, policy.kinds, policy.destination,
               json.dumps(meta, sort_keys=True) if meta else None, policy.include_expired,
               # to the minute: a verdict decides speed, not who reads what, and a key per timestamp would count each
               policy.as_of.replace(second=0, microsecond=0) if isinstance(policy.as_of, datetime) else policy.as_of,
               threshold)
        now = time.monotonic()
        bucket = _ann_limit(k) if k is not None and k >= 0 else None
        if record is not None:
            _SELECTIVE_CACHE.pop(("short", key, bucket), None)
            _SELECTIVE_CACHE[key] = (record, now)
            if not record:  # over the budget: no mark sends this caller back to it until the verdict expires
                _SELECTIVE_CACHE[("over", key)] = (False, now)
            return record
        over = _SELECTIVE_CACHE.get(("over", key))
        over_live = over is not None and now - over[1] < _SELECTIVE_TTL_UNSELECTIVE
        if exact:
            mark = _SELECTIVE_CACHE.get(("exact", key, bucket)) if bucket is not None else None
            return bool(over_live and mark is not None and mark[1] == over[1])  # a later verdict ends it
        if short and over_live:
            if bucket is not None:
                _SELECTIVE_CACHE[("exact", key, bucket)] = (True, over[1])
            return True
        if short:
            ceiling = max(threshold, _selective_max())
            query, params = _selectivity_count(policy, model, meta, ceiling)
            if bucket is not None and self.conn.execute(query, params).fetchone()["n"] < ceiling:
                if len(_SELECTIVE_CACHE) > 10_000:
                    _SELECTIVE_CACHE.clear()
                _SELECTIVE_CACHE[("short", key, bucket)] = (True, now)
            return True
        marked = _SELECTIVE_CACHE.get(("short", key, bucket)) if bucket is not None else None
        if marked is not None and now - marked[1] < _SELECTIVE_TTL:
            return True
        hit = _SELECTIVE_CACHE.get(key)
        if hit and now - hit[1] < (_SELECTIVE_TTL if hit[0] else _SELECTIVE_TTL_UNSELECTIVE):
            return hit[0]
        query, params = _selectivity_count(policy, model, meta, threshold)
        n = self.conn.execute(query, params).fetchone()["n"]
        if len(_SELECTIVE_CACHE) > 10_000:
            _SELECTIVE_CACHE.clear()
        _SELECTIVE_CACHE[key] = (n < threshold, time.monotonic())
        return n < threshold

    # ------------------------------------------------------------- access (M2-16)

    def _constrain(self, policy: "Policy | None") -> "Policy | None":
        """`policy` as the caller (`self.access`) may use it: their fixed principals in place of any given, no
        bypass unless allowed, withdrawn content only for the audit and admin scopes, and no replay or expired
        content without them (AccessDenied). With no policy: everything for a caller who may bypass, else what
        their principals read. Without `access`, the policy as given. Either way a policy's group names are
        resolved to the directory's IDs where the ledger has a resolver (ADR-0010)."""
        a = self.access
        if policy is not None and policy.principals and self.resolve_principals is not None and (a is None or a.principals is None):
            policy = dataclasses.replace(policy, principals=tuple(sorted(set(self.resolve_principals(policy.principals)))))
        if a is None:
            return policy
        if policy is None:
            if a.principals is None and a.may_bypass:
                return None
            return Policy(principals=a.principals or None, include_withdrawn=a.sees_withdrawn)
        if not a.sees_withdrawn:
            if policy.point_in_time:  # a replay returns content withdrawn since (retracted, superseded, quarantined)
                raise AccessDenied("point_in_time replay needs the audit or admin scope")
            # "Past" by the database's clock, as the search will judge it (one clock, M1-22).
            past = policy.as_of is not None and self.conn.execute(
                "SELECT %s::timestamptz < now() - interval '60 seconds' AS past", (policy.as_of,)).fetchone()["past"]
            if policy.include_expired or past:  # validity windows are a control, not a default (audit F-24)
                raise AccessDenied("include_expired and a past as_of need the audit or admin scope")
        changes: dict = {"include_withdrawn": a.sees_withdrawn}
        if a.principals is not None:
            changes["principals"] = a.principals or None
        if policy.bypass_acl and not a.may_bypass:
            changes["bypass_acl"] = False
        return dataclasses.replace(policy, **changes)

    def _check_readable_inputs(self, rows: list[dict]) -> None:
        """A caller with fixed principals may only build on records they can read; an unreadable input is
        reported exactly like a missing one, so the error reveals neither its existence nor its status."""
        a = self.access
        if a is None or a.principals is None or not rows:
            return
        policy = Policy(principals=a.principals or None)
        hidden = sorted(r["id"][:10] for r in rows if not can_read(r, policy))
        if hidden:
            raise NotFoundError(f"unknown inputs: {hidden}")

    def _writing(self, labels: dict | None, root: bool = False) -> dict | None:
        """The labels of a write, as the caller's key allows them (its trust ceiling and label floor), with
        the readers' group names resolved to the directory's IDs where the ledger has a resolver (ADR-0010)."""
        a = self.access
        if a is not None:
            labels = bound_labels(labels, a.max_trust, a.labels_floor, root)
        resolve = self.resolve_readers
        if resolve is None or not labels or not isinstance(labels.get("readers"), list):
            return labels
        readers = labels["readers"]
        if readers and all(isinstance(c, (list, tuple)) for c in readers):  # a conjunction of clauses
            return {**labels, "readers": [list(resolve(list(c))) for c in readers]}
        return {**labels, "readers": list(resolve(list(readers)))}

    def _shown_principals(self, rows) -> dict[str, str] | None:
        """What explain and lineage show for the group IDs in these rows' readers: `{principal: "group:<name>"}`
        from the directory (Enterprise identity sync), and a SharePoint site group's name as Enterprise gives it
        (`<name> (SharePoint site group)`, M4-38); None without either."""
        if self.principal_names is None:
            return None
        ids = sorted({p for r in rows for c in (r.get("acl") or []) for p in c
                      if isinstance(p, str) and p.startswith((GROUP_ID, SITE_GROUP))})
        return {p: shown_name(p, name) for p, name in self.principal_names(ids).items()} if ids else {}

    def _record(self, rid: str) -> dict:
        """A record by its exact ID, whoever the caller is: the ledger's own bookkeeping (reading back what a
        request just wrote, a record a route has already checked), never a read on the caller's behalf."""
        row = self.conn.execute(sql.SQL("SELECT {} FROM records WHERE id = %s").format(RECORDS_SQL), (rid,)).fetchone()
        if row is None:
            raise NotFoundError(f"no record matching {rid!r}")
        return self._open_row(row)

    def read_principals(self, policy: "Policy | None") -> tuple[str, ...] | None:
        """The principals a read under `policy` is decided for, as `_constrain` decides it (the caller's fixed ones, the
        policy's with group names resolved): () for an anonymous caller, None for a read that checks no access (a caller
        who may bypass, reading with no principals or with `bypass_acl`). The live recheck at the source decides with
        these (Enterprise, ADR-0031)."""
        p = self._constrain(policy)
        if p is None or p.bypass_acl:
            return None
        return tuple(p.principals or ())

    def origins_of(self, ids) -> dict[str, tuple[str, ...]]:
        """The root sources (`origins`, URIs) of each of these records that exists, whoever the caller is."""
        return {r["id"]: tuple(r["origins"] or ()) for r in self.conn.execute(
            "SELECT id, origins FROM records WHERE id = ANY(%s)", (list(ids),))}

    def get(self, rid: str, policy: "Policy | None" = None, exact: bool = False) -> dict:
        """Fetch a record by ID (or unique prefix, unless `exact`). With a `policy`, a record the caller
        can't read is reported as not found, so its existence isn't revealed."""
        policy = self._constrain(policy)
        if exact:
            rows = self.conn.execute(sql.SQL("SELECT {} FROM records WHERE id = %s").format(RECORDS_SQL), (rid,)).fetchall()
        else:  # a prefix: literal (no wildcards), and only among records the caller may read
            params = {"p": rid.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"}
            acl = _acl_where(policy, "records", params) if policy is not None else []
            rows = self.conn.execute(f"SELECT {RECORDS} FROM records WHERE id LIKE %(p)s{''.join(' AND ' + w for w in acl)} LIMIT 2",
                                     params).fetchall()
        if not rows or (policy is not None and not can_read(rows[0], policy)):
            raise NotFoundError(f"no record matching {rid!r}")
        if len(rows) > 1:
            raise ReceiptError(f"ambiguous record prefix {rid!r}")
        return self._open_read(rows[0], policy)

    # ------------------------------------------------------------- lifecycle

    @contextmanager
    def _ceiling(self, op: str):
        """Around a cascade's transaction: its own statement timeout (`cascade_timeout`, set as the
        transaction's first statement by `_raise_ceiling`) and a clear error when it's hit. The transaction
        has rolled back by the time the error is raised, so nothing changed. Inside a caller's transaction the
        cascade's is a savepoint, whose release keeps the timeout until the caller's transaction ends:
        `_raise_ceiling` reads the caller's setting in the statement that raises it, and it is put back after
        (CG-4; one round trip, only there)."""
        started = time.perf_counter()
        nested = self.cascade_timeout is not None and self._in_transaction()
        slot: list = []  # the caller's setting, filled by _raise_ceiling when nested
        stack = self.__dict__.setdefault("_ceilings", [])
        stack.append(slot if nested else None)
        starts = self.__dict__.setdefault("_ceiling_starts", [])  # read between batches (_check_ceiling)
        starts.append((op, started))
        try:
            yield
        except psycopg.errors.QueryCanceled as e:
            # Postgres cancels a statement for its timeout or on request (pg_cancel_backend, a shutdown): only
            # the first is the ceiling, told apart by the time taken, not the message (which follows the server's
            # lc_messages). Either way the transaction rolled back (M2-19).
            if self.cascade_timeout is None or time.perf_counter() - started < 0.9 * self.cascade_timeout:
                raise
            raise self._ceiling_error(op) from e
        finally:
            stack.pop()
            starts.pop()
        if slot:  # a rolled-back savepoint undid the raise already; one released didn't
            self.conn.execute("SELECT set_config('statement_timeout', %s, true)", (slot[0],))

    def _ceiling_error(self, op: str) -> CascadeTimeoutError:
        return CascadeTimeoutError(
            f"{op} exceeded the cascade ceiling of {self.cascade_timeout:g} s and was rolled back; nothing "
            f"changed. Narrow the operation (retract by IDs, erase one subject) or raise RECEIPTDB_CASCADE_TIMEOUT")

    def _check_ceiling(self) -> None:
        """Between a cascade's batches: past its ceiling by the clock, it fails as a statement over the ceiling does
        (M5-31), so a cascade made of many statements, none of them reaching `statement_timeout`, still stops at
        `cascade_timeout`. The caller's transaction rolls back on the error. Outside `_ceiling`, nothing."""
        starts = self.__dict__.get("_ceiling_starts")
        if starts and self.cascade_timeout and time.perf_counter() - starts[-1][1] >= self.cascade_timeout:
            raise self._ceiling_error(starts[-1][0])

    def _raise_ceiling(self) -> None:
        if self.cascade_timeout is None:
            return
        value = f"{int(round(self.cascade_timeout * 1000))}ms" if self.cascade_timeout else "0"
        stack = self.__dict__.get("_ceilings")
        slot = stack[-1] if stack else None
        if slot is None:
            self.conn.execute("SELECT set_config('statement_timeout', %s, true)", (value,))
            return
        # The caller's setting, read before the raise in the same statement (the lateral depends on it).
        slot[:] = [self.conn.execute(
            """SELECT prev.t FROM (SELECT current_setting('statement_timeout') AS t OFFSET 0) prev,
                      LATERAL (SELECT set_config('statement_timeout', %s, true) WHERE prev.t IS NOT NULL) s""",
            (value,)).fetchone()["t"]]

    def _admit_large(self, op: str) -> int:
        """A large cascade's admission (M5-49), in its transaction, after its seeds' locks and a bounded probe found more
        than CASCADE_BATCH records: one of RECEIPTDB_CASCADE_SLOTS database-wide slots, held to the transaction's end
        (the one this backend holds already, if any: re-entrant), or CascadeBusyError at once, which the caller's
        transaction rolls back. Nothing waits for a slot, so no lock cycle passes through one. Returns the slot."""
        n = config.get("RECEIPTDB_CASCADE_SLOTS")
        slot = self.conn.execute(CASCADE_SLOT_SQL, {"n": n}).fetchone()["s"]
        if slot is not None:
            _count_admission(op, "admitted")
            return slot
        holders = self.conn.execute(CASCADE_HOLDERS_SQL).fetchone()
        if not holders["held"]:  # every holder ended between the two statements: a slot is free, so ask again once
            slot = self.conn.execute(CASCADE_SLOT_SQL, {"n": n}).fetchone()["s"]
            if slot is not None:
                _count_admission(op, "admitted")
                return slot
            holders = self.conn.execute(CASCADE_HOLDERS_SQL).fetchone()
        _warn_mismatch(holders["highest"], n)
        _count_admission(op, "refused")
        retry = _retry_after(holders["youngest"])
        log.info("%s refused: %s of %s large-cascade slots held; retry after %d s", op, holders["held"], n, retry)
        raise CascadeBusyError(retry, n, max(holders["held"], 1))

    def cascade_slots(self) -> dict:
        """The large cascades' slots as `/v1/status` shows them (M5-49): this process's setting, the backends holding a
        slot now, the highest slot held, and whether that is at or over the setting (another process is configured
        with more: the deployment's bound is the largest setting). One read of pg_locks."""
        n = config.get("RECEIPTDB_CASCADE_SLOTS")
        holders = self.conn.execute(CASCADE_HOLDERS_SQL).fetchone()
        _warn_mismatch(holders["highest"], n)
        return {"slots": n, "held": holders["held"], "highest_held": holders["highest"],
                "mismatch": holders["highest"] is not None and holders["highest"] >= n}

    def _cascade(self, seed_sql: str, params: dict, new_status: str, reason: str, op: str, dry_run: bool,
                 from_statuses: tuple[str, ...] = ("active", "quarantined"),
                 link: Callable[[list[str]], None] | None = None, link_kind: str = "source",
                 guard: Callable[[], bool] | None = None) -> Impact:
        """Set `new_status` on seed records and all their descendants in `from_statuses`, atomically. `guard`
        runs first in the transaction; when it returns False the cascade changes nothing. `link` is given the IDs of
        the changed records of `link_kind`, in the same transaction.

        Two paths (M5-45), with the client's memory bounded on both. A cascade of at most CASCADE_BATCH records (the
        common one: a document's few dozen) is two statements: a walk that finds at most CASCADE_BATCH + 1 records and,
        when it found no more than CASCADE_BATCH, changes them all, then the confirming walk. A larger one keeps its
        work in two temporary tables created for it (`todo`, what each pass's walk found; `done`, what changed), changes
        `todo` in batches of about CASCADE_BATCH by block range, and reads the queue, the event's answers, the askers
        and `link`'s IDs from `done`; the client holds counts, one batch and the first IMPACT_IDS (id, kind) pairs."""
        tx = self.conn.transaction(force_rollback=dry_run)
        started = time.perf_counter()
        with tracing.span("receiptdb.cascade", **{"receiptdb.op": op, "receiptdb.dry_run": dry_run}) as sp, \
                self._ceiling(op), tx:
            self._raise_ceiling()
            if guard is not None and not guard():
                impact = Impact(op, committed=not dry_run, records=[], passes=0)
                impact.seconds = time.perf_counter() - started
                return impact
            # Lock the seeds first: a concurrent derive() holds its inputs FOR SHARE, so this waits for it to
            # commit, and later derives from these records then see the new status and are refused. In ID order, the
            # order a source write's FOR KEY SHARE takes (`_write_sources`), so the two can't each hold what the
            # other waits for (FV-7). Counted, not returned: `mark_stale`'s seeds are every record of a transform
            # (millions of embeddings), and the queue tells the seeds by their query (M5-45). The same statement turns
            # `jit` off for the cascade's transaction (the caller's, when this is a savepoint in it): the walks' estimates
            # are far too high (`_CASCADE_WALK_SQL`), so each would be compiled, 0.1 to 0.2 s a walk that takes 2 ms.
            # And it reads about how many records the ledger holds, for the large path's choice of walk (`_plain`).
            seeds = self.conn.execute(sql.SQL(
                "SELECT count(*) AS n, set_config('jit', 'off', true) AS jit, "
                "(SELECT reltuples FROM pg_class WHERE oid = to_regclass('records'))::float8 AS ledger_records "
                "FROM (SELECT id FROM records WHERE id IN ({}) ORDER BY id FOR UPDATE) locked"
            ).format(sql.SQL(seed_sql)), params).fetchone()
            run = _StatusCascade(self, seed_sql, params, new_status, reason, from_statuses,
                                 _CascadeProgress(op, started, sp), seeds["n"], seeds["ledger_records"] or 0)
            # Each pass walks the graph in a fresh snapshot and changes what it finds, in batches (progress is
            # reported between them); a pass that finds nothing ends it. Children committed mid-way (a derive that
            # held its inputs FOR SHARE before this transaction reached them) appear in the next pass; after
            # CASCADE_PASSES passes of that, the writes are not pausing and the cascade gives up, rolled back.
            for passes in range(1, CASCADE_PASSES + 1):
                if not run.walk(passes):
                    passes -= 1  # this walk only confirmed the last one: the cascade settled
                    break
            else:
                raise CascadeContentionError(
                    f"{op} found new descendants on each of {CASCADE_PASSES} passes: concurrent writes keep deriving "
                    "from the records it is changing. It was rolled back; nothing changed. Retry when the ingest pauses")
            run.progress.done(run.count, passes)
            if link is not None and run.by_kind[link_kind]:
                link(run.ids_of(link_kind))  # e.g. record what replaced the superseded versions, in the same transaction
            if new_status in ("retracted", "superseded") and run.count:
                # Only descendants: the seeds were removed on purpose, so rebuilding them would undo it.
                run.enqueue_rederive()
            answers, askers = run.answers()
            run.close()
            impact = Impact(op, committed=not dry_run, records=run.records, passes=passes, count=run.count,
                            by_kind=run.by_kind, askers=askers)
            logged = {k: (self._log_uri(v) if k == "uri" else v) for k, v in params.items()}
            self._log(op, None, reason=reason, count=run.count, by_kind=dict(run.by_kind), answers=answers,
                      passes=passes, **logged)  # the answers' IDs only: askers stay out of the log
            if sp is not None:
                sp.set_attribute("receiptdb.records", run.count)
        impact.seconds = time.perf_counter() - started
        if impact.committed and impact.count:
            self._status_changed()
        return impact

    def _status_changed(self) -> None:
        """Records left what search may serve (a cascade, a hold): tell the server (`on_status_changed`, GH-12). Called
        where the change is made, maybe inside the caller's transaction: the run comes a few seconds later, and a
        change still uncommitted then holds its watermark back until it commits (`retire_for_search`)."""
        if self.on_status_changed is not None:
            self.on_status_changed()

    # --------------------------------------------------------- re-derivation

    def pending_rederive(self, limit: int = 100, claim: bool = False, lease: float = 900) -> list[dict]:
        """Queued derivatives, oldest first, each with the inputs to rebuild from: its remaining active
        inputs plus the current version of each superseded one (``item["replaced"]`` maps them).

        With `claim=True`, the items returned are claimed for `lease` seconds: other workers skip them
        until then, so two workers never rebuild the same item. Pass ``item["claim"]`` back to
        complete_rederive. A worker that dies loses its claim when the lease runs out.

        An item whose content or inputs are sealed and can't be opened now (a key destroyed, or not in the key store)
        isn't returned, with a warning, since a rebuild from the markers would hold them as content (M5-09 F6): it stays
        queued, and with `claim=True` stays claimed until its lease runs out. Without a claim, such items among the
        oldest `limit` take their places in each call's answer.
        """
        live = "q.state = 'pending' AND r.status IN ('retracted', 'superseded', 'stale')"
        if claim:
            token = os.urandom(12).hex()
            with self.conn.transaction():
                claimed = [r["record_id"] for r in self.conn.execute(
                    f"""UPDATE rederive_queue SET claim_token = %(t)s, claimed_until = now() + %(lease)s * interval '1 second'
                        WHERE record_id IN (
                            SELECT q.record_id FROM rederive_queue q JOIN records r ON r.id = q.record_id
                            WHERE {live} AND (q.claimed_until IS NULL OR q.claimed_until < now())
                            ORDER BY q.enqueued_at LIMIT %(n)s FOR UPDATE OF q SKIP LOCKED)
                        RETURNING record_id""", {"t": token, "lease": lease, "n": limit})]
            where, params = "q.record_id = ANY(%s)", (claimed,)
        else:
            where, params = live, ()
        items = self.conn.execute(
            f"""SELECT q.record_id, q.reason, q.enqueued_at, q.claim_token AS claim, r.kind, r.payload, r.transform,
                       r.own_labels, r.meta
                FROM rederive_queue q JOIN records r ON r.id = q.record_id
                WHERE {where} ORDER BY q.enqueued_at LIMIT %s""", (*params, limit)).fetchall()
        for it in items:
            if not claim:
                it.pop("claim")
        ready, held = [], 0
        for it in items:
            sealed = it["payload"]
            self._open_row(it)
            ids, it["replaced"] = self._rebuild_inputs(it["record_id"])
            rows, unopened = {}, self._unopened(sealed, it["payload"])
            for r in self.conn.execute("SELECT id, kind, payload, transform, meta FROM records WHERE id = ANY(%s)", (ids,)):
                stored = r["payload"]
                rows[r["id"]] = self._open_row(r)
                unopened = unopened or self._unopened(stored, rows[r["id"]]["payload"])
            if unopened:  # rebuilt from markers it would hold them as content: it waits for the keys (M5-09 F6)
                held += 1
                continue
            it["inputs"] = [rows[i] for i in ids if i in rows]
            ready.append(it)
        if held:
            log.warning("%s left queued: their content or inputs can't be opened (a key destroyed, or not in the key "
                        "store)", plural(held, "re-derivation"))
        return ready

    def complete_rederive(self, record_id: str, payload: str | None, embedder: Embedder | None = None,
                          error: str | None = None, claim: str | None = None) -> str | None:
        """Resolve a queued item: write the rebuilt version from the old record's active inputs, skip it
        (`payload=None`), or mark it failed (`error=...`). Returns the new record's ID, if any.

        `claim` is the token from pending_rederive(claim=True); it's refused if another worker has
        claimed the item since (the lease ran out). Resolving an item twice raises.
        """
        with self.conn.transaction():
            rows = self.conn.execute(
                """SELECT q.state, q.claim_token, q.claimed_until > now() AS claimed, r.kind, r.transform, r.own_labels, r.meta
                   FROM rederive_queue q JOIN records r ON r.id = q.record_id WHERE q.record_id = %s FOR UPDATE OF q""",
                (record_id,)).fetchall()
            if not rows:
                raise NotFoundError(f"{record_id[:10]} is not queued for re-derivation")
            item = rows[0]
            if item["state"] != "pending":
                raise ReceiptError(f"{record_id[:10]} is already {item['state']}")
            if item["claimed"] and item["claim_token"] != claim:
                raise ReceiptError(f"{record_id[:10]} is claimed by another worker")
            if error is not None or payload is None:
                state = "failed" if error is not None else "skipped"
                self.conn.execute("UPDATE rederive_queue SET state = %s, error = %s, updated_at = now() WHERE record_id = %s",
                                  (state, error, record_id))
                return None
            inputs, _ = self._rebuild_inputs(record_id)
            if not inputs:  # everything it was built from is gone too: nothing to rebuild from
                self.conn.execute("""UPDATE rederive_queue SET state = 'skipped', error = 'no active inputs left',
                                     updated_at = now() WHERE record_id = %s""", (record_id,))
                return None
            meta = {**{k: v for k, v in item["meta"].items() if k != "rederived_from"}, "rederived_from": record_id}
            new_id = self.derive(item["kind"], payload, inputs, item["transform"], item["own_labels"] or None, meta=meta)
            self.conn.execute(
                "UPDATE rederive_queue SET state = 'done', result_id = %s, updated_at = now() WHERE record_id = %s",
                (new_id, record_id))
        if embedder is not None:
            self.embed(new_id, embedder)
        return new_id

    def rederive(self, handlers: dict[str, Callable], embedder: Embedder | None = None, limit: int = 100) -> dict:
        """Rebuild queued derivatives with `handlers`, keyed by transform or transform prefix (longest wins).

        A handler is called as ``handler(old_record, inputs) -> str | None``, where `inputs` are the
        remaining active inputs plus the current version of each superseded one, and returns the
        new payload, or None to skip. Items with no matching handler stay queued. Returns counts and
        the new record IDs.
        """
        report: dict = {"done": [], "skipped": [], "failed": [], "unhandled": []}
        for item in self.pending_rederive(limit, claim=True):
            if not item["inputs"]:
                try:
                    self.complete_rederive(item["record_id"], "", claim=item["claim"])  # skipped: no active inputs left
                except ReceiptError:  # resolved since it was claimed (below)
                    pass
                report["skipped"].append(item["record_id"])
                continue
            matches = [k for k in handlers if item["transform"].startswith(k)]
            if not matches:  # leave it for a worker that has a handler
                self.conn.execute("""UPDATE rederive_queue SET claim_token = NULL, claimed_until = NULL
                                     WHERE record_id = %s AND claim_token = %s""", (item["record_id"], item["claim"]))
                report["unhandled"].append(item["record_id"])
                continue
            fn = handlers[max(matches, key=len)]
            try:
                payload = fn(item, item["inputs"])
            except Exception as e:  # a failing handler shouldn't stop the rest of the queue
                try:
                    self.complete_rederive(item["record_id"], None, error=f"{type(e).__name__}: {e}", claim=item["claim"])
                except ReceiptError:
                    # Resolved while the handler ran (its record erased, held or restored, or the claim's lease ran out
                    # and another worker has it): the row is that outcome's, the error isn't written over it (after an
                    # erasure it could quote what was erased, GB-1), and the rest of the queue goes on.
                    pass
                report["failed"].append(item["record_id"])
                continue
            try:
                new_id = self.complete_rederive(item["record_id"], payload, embedder, claim=item["claim"])
            except ReceiptError as e:  # e.g. an input was retracted meanwhile: record it and carry on
                self.conn.execute("""UPDATE rederive_queue SET state = 'failed', error = %s, updated_at = now()
                                     WHERE record_id = %s AND state = 'pending'""",
                                  (f"{type(e).__name__}: {e}", item["record_id"]))
                report["failed"].append(item["record_id"])
                continue
            report["done" if new_id else "skipped"].append(new_id or item["record_id"])
        return report

    def quarantine(self, uri: str, reason: str, dry_run: bool = False) -> Impact:
        """Hold the source(s) at `uri` and everything derived from them out of retrieval, pending review."""
        _check_reason(reason)
        return self._cascade(
            "SELECT id FROM records WHERE kind = 'source' AND uri = %(uri)s",
            {"uri": uri}, "quarantined", f"quarantine: {reason}", "quarantine", dry_run, from_statuses=("active",),
        )

    def release(self, uri: str | None = None, note: str = "reviewed", *, prefix: str | None = None,
                outcome: str | None = None, id: str | None = None) -> Impact:
        """Release quarantined source(s) after review: those at `uri`, or every one whose URI starts with `prefix`;
        with `outcome`, only those an ingestion scanner holds with that outcome (`error`: it couldn't screen them;
        `flagged`), there or, with neither, anywhere (M3-33). A source quarantined by hand has no outcome. The document
        records a scanner holds under a reference (a framework's document, ADR-0032's amendment for M4-30, D.5) are
        released the same way, by the URIs they come from (`origins`), or one by its record ID (`id`, which also takes
        a source's). Derivatives are restored only once none of their inputs is still quarantined (or otherwise
        inactive); one a scanner holds itself is released only by naming it."""
        _check_reason(note)
        if sum(x is not None for x in (uri, prefix, id)) > 1:
            raise ReceiptError("release takes a URI, a prefix or a record ID, one of them")
        if outcome is not None and outcome not in HOLD_OUTCOMES:
            raise ReceiptError(f"an outcome is one of {', '.join(HOLD_OUTCOMES)}, not {outcome!r}")
        if not (uri or prefix or outcome or id):
            raise ReceiptError("name what to release: a URI, a prefix, an outcome or a record ID")
        # Only the held records are seeds: an active one under the prefix is neither locked nor walked, so a release
        # under a million-point import's prefix doesn't lock the import's rows against its own writes (review BA-1).
        # A seed is a quarantined source, or a document record a scanner holds (its own verdicts: a record held only
        # because what it derives from is, is restored with it, not released on its own).
        source, document = ["r.kind = 'source'"], ["r.kind <> 'source'", f"{SCREEN_HOLD} IS NOT NULL"]
        params, logged = {"uri": uri, "prefix": prefix, "outcome": outcome, "id": id}, {}
        if uri:
            source.append("r.uri = %(uri)s")
            document.append("r.origins @> ARRAY[%(uri)s]::text[]")
            logged["uri"] = self._log_uri(uri)
        if prefix:
            source.append("starts_with(r.uri, %(prefix)s)")
            document.append("EXISTS (SELECT 1 FROM unnest(r.origins) o WHERE starts_with(o, %(prefix)s))")
            logged["prefix"] = self._log_prefix(prefix)
        if id:
            source.append("r.id = %(id)s")
            document.append("r.id = %(id)s")
            logged["id"] = id
            logged["ids"] = [id]  # the list an erasure of the record finds the event by, to redact its note (GB-2)
        if outcome:
            source.append(f"{SCREEN_HOLD} = %(outcome)s")
            document.append(f"{SCREEN_HOLD} = %(outcome)s")
            logged["outcome"] = outcome
        return self._release(f"""SELECT r.id FROM records r WHERE r.status = 'quarantined'
                                 AND (({' AND '.join(source)}) OR ({' AND '.join(document)}))""", params, note, logged)

    def _release(self, seed_sql: str, params: dict, note: str, logged: dict) -> Impact:
        """`release` of the sources and document records `seed_sql` selects (`SELECT r.id FROM records r WHERE ...`):
        the sources first, then, parents before children, every record among the seeds and their descendants whose
        inputs are all active, except a descendant a scanner holds itself (D.5), which only its own release frees."""
        started = time.perf_counter()
        with self.conn.transaction():
            seeds = [r["id"] for r in self.conn.execute(f"{seed_sql} ORDER BY r.id FOR UPDATE", params)]
            sources = self.conn.execute(
                """UPDATE records SET status = 'active', status_reason = NULL, status_changed_at = now()
                   WHERE id = ANY(%s) AND kind = 'source' AND status = 'quarantined' RETURNING id""", (seeds,)).fetchall()
            documents = sorted(set(seeds) - {s["id"] for s in sources})
            ids = sorted(set(self._lock_descendants("SELECT unnest(%(seeds)s::text[]) AS id", {"seeds": seeds}))
                         | set(documents))
            rows, parents, outside = self._graph(ids, "id, kind, status")
            own_holds = {r["id"] for r in self.conn.execute(  # from the few verdicts, not each descendant's row
                f"""SELECT r.id FROM records r WHERE r.id IN (SELECT v.record_id FROM scan_verdicts v
                                                              WHERE v.record_id = ANY(%s))
                      AND r.kind <> 'source' AND {SCREEN_HOLD} IS NOT NULL""", (sorted(set(ids) - set(documents)),))}
            order = self._topological(ids, parents)
            status = {i: r["status"] for i, r in outside.items()} | {i: r["status"] for i, r in rows.items()}
            released = [(s["id"], "source") for s in sources]
            freed = []
            for rid in order:  # parents before children
                if rid in own_holds:
                    continue
                if status[rid] == "quarantined" and all(status[p] == "active" for p in parents.get(rid, ())):
                    status[rid] = "active"
                    freed.append(rid)
                    released.append((rid, rows[rid]["kind"]))
            if freed:
                self.conn.execute("""UPDATE records SET status = 'active', status_reason = NULL, status_changed_at = now()
                                     WHERE id = ANY(%s)""", (freed,))
            self._log("release", None, **logged, note=note, count=len(released),
                      by_kind=dict(Counter(k for _, k in released)))
        return Impact("release", committed=True, records=released, seconds=time.perf_counter() - started)

    def impact_preview(self, uri: str, policy: Policy | None = None) -> Counter:
        """What retracting `uri` would reach, counted by kind: read-only (no locks, nothing written) and
        limited to records `policy` may read. Empty if the caller can't read the source itself."""
        policy = self._constrain(policy)
        params: dict = {"uri": uri}
        acl = _acl_where(policy or Policy(), "r", params)
        rows = self.conn.execute(
            f"""WITH RECURSIVE down(id) AS (
                    SELECT r.id FROM records r WHERE r.kind = 'source' AND r.uri = %(uri)s
                      AND r.status IN ('active', 'quarantined') {''.join(' AND ' + w for w in acl)}
                    UNION
                    SELECT e.child FROM edges e JOIN down d ON e.parent = d.id)
                SELECT r.kind, count(*) AS n FROM down JOIN records r ON r.id = down.id
                WHERE r.status IN ('active', 'quarantined') {''.join(' AND ' + w for w in acl)}
                GROUP BY r.kind""", params).fetchall()
        return Counter({r["kind"]: r["n"] for r in rows})

    def retract(self, uri: str, reason: str, dry_run: bool = False) -> Impact:
        """Retract every source at `uri` and everything derived from it."""
        _check_reason(reason)
        return self._cascade(
            "SELECT id FROM records WHERE kind = 'source' AND uri = %(uri)s",
            {"uri": uri}, "retracted", reason, "retract", dry_run,
        )

    def supersede(self, uri: str, current: str, reason: str | None = None, dry_run: bool = False) -> Impact:
        """Mark every other version of the source at `uri`, and everything derived from it, superseded."""
        _check_reason(reason)
        def link(sources: list[str]) -> None:
            self._link_versions(sources, [current])

        return self._cascade(
            "SELECT id FROM records WHERE kind = 'source' AND uri = %(uri)s AND id <> %(current)s",
            {"uri": uri, "current": current}, "superseded", reason or f"superseded by {current[:10]}",
            "supersede", dry_run, link=link, guard=lambda: self._still_current(uri, [current]),
        )

    def _still_current(self, uri: str, current: list[str]) -> bool:
        """For a new version of the document at `uri`: take the document's lock for this transaction, so two
        new versions supersede one after the other, then say whether `current` is still in force. Two syncs
        of a changed document each superseded "every version but mine", each other included, and left it with
        none (issue hunt H-012): the second now finds its version superseded by the first and changes nothing,
        so exactly one stays active (the next sync's revert path brings the newer content back if it lost).
        Only `superseded` means that: a current part that is held, retracted or erased is the ledger's own earlier
        decision about that part, and the new version still supersedes the others (the 0.5 gate's G-9: a document
        with one held or erased paragraph had silently stopped taking new versions)."""
        self._lock_uri(uri)
        rows = {r["id"]: r["status"] for r in self.conn.execute(
            "SELECT id, status FROM records WHERE id = ANY(%s)", (list(current),))}
        missing = [c for c in current if c not in rows]
        if missing:
            raise NotFoundError(f"no record {missing[0][:10]}: the current version must exist")
        lost = [c for c in current if rows[c] == "superseded"]
        if lost:  # record IDs only: a URI can name a person, and the process log is never redacted
            log.info("version %s was %s by a concurrent new version of its document; nothing to supersede",
                     lost[0][:10], rows[lost[0]])
        return not lost

    def _lock_uri(self, uri: str) -> None:
        """The document at `uri`'s lock, for this transaction: its new versions are written and superseded one at a time."""
        self.conn.execute("SELECT pg_advisory_xact_lock(hashtext('receiptdb:uri'), hashtext(current_schema() || ':' || %s))",
                          (uri,))

    def relabel(self, uri: str | None, labels: dict, reason: str, *, prefix: str | None = None) -> Impact:
        """Change the labels of the source(s) at `uri`, or of every source whose URI starts with `prefix` (an
        import's `qdrant://host/collection/`: AY-13), and recompute everything derived from them.

        `labels` is merged into each source's own labels, e.g. ``{"readers": ["group:legal"]}`` to
        restrict access, or ``{"pii": True}`` to reclassify. Effective labels of all descendants are
        recomputed from their inputs in one transaction, so revoking access to a document also
        revokes it on the summaries, memories and answers built from it. A prefix is one cascade and one event,
        however many sources it names. An approved answer's approval lapses when its labels become stricter in any
        way (`labels.no_stricter`), and holds when they only loosen (audit F-16, AY-13).
        """
        if (uri is None) == (prefix is None):
            raise ReceiptError("relabel takes a URI or a prefix, not both" if uri is not None
                               else "name what to relabel: a URI or a prefix")
        if prefix is not None and not prefix:
            raise ReceiptError("a prefix must not be empty: it would relabel every source")
        return self._relabel(uri, labels, reason, prefix=prefix)

    def _relabel(self, uri: str | None, labels: dict, reason: str, *, tighten_each: bool = False,
                 prefix: str | None = None, uris: list[str] | None = None) -> Impact:
        """`relabel`; with `tighten_each`, each version's own labels are tightened by `labels` (a repeated write's,
        which may never loosen a version: audit F-15, review AR-1) rather than taking them. With `uris` (and no `uri`),
        the sources at each of them, one cascade and one event listing them by record ID (an import's batch of points
        given the same access: BZ-27); a URI with nothing left there is passed over, and NotFoundError only when none
        has anything."""
        _check_reason(reason)
        labels = self._writing(labels, root=True) or {}
        started = time.perf_counter()
        # A tombstone keeps its closed access and no labels of its own (the 0.5 gate, G-1): never a seed.
        seed = ("SELECT id FROM records WHERE kind = 'source' AND status <> 'erased' AND "
                + ("uri = %(uri)s" if prefix is None and uris is None else
                   "uri = ANY(%(uris)s)" if prefix is None else "starts_with(uri, %(prefix)s)"))
        params = {"uri": uri, "prefix": prefix, "uris": uris}
        with tracing.span("receiptdb.cascade", **{"receiptdb.op": "relabel"}) as sp, self._ceiling("relabel"), \
                self.conn.transaction():
            self._raise_ceiling()
            # The status is named on the locked rows themselves: a source an erasure in flight holds is waited for, and
            # Postgres re-checks these conditions on the row it left. `id IN (<seed>)` alone would still hold for the
            # tombstone (the subquery ran before the wait), which the relabel would then rewrite (the 0.7 gate, BY-1).
            sources = self.conn.execute(f"SELECT id, uri, own_labels, subjects, detected FROM records WHERE id IN ({seed}) "
                                        "AND kind = 'source' AND status <> 'erased' ORDER BY id FOR UPDATE",
                                        params).fetchall()
            if not sources:  # a tombstone keeps its URI as a keyed hash: found by URI, never by prefix (BK-5)
                if uris is not None:
                    raise NotFoundError(f"no source at any of {len(uris)} URIs")
                if prefix is None and self.conn.execute(
                        "SELECT 1 FROM records WHERE kind = 'source' AND status = 'erased' AND uri = ANY(%s) LIMIT 1",
                        (self.hasher.forms(uri),)).fetchone():
                    raise ErasedSourceError(f"{uri} was erased: there is nothing left to relabel")
                raise NotFoundError(f"no source at {uri!r}" if prefix is None else
                                    f"no source under {prefix!r} (an erased source keeps only a hash of its URI, so a "
                                    "prefix doesn't find it)")
            owns = {s["id"]: tighten(s["own_labels"], labels, root=True) if tighten_each else {**s["own_labels"], **labels}
                    for s in sources}
            # Walked from what was locked, as `_redetect` does: the seed query run again could name a version written
            # since, neither locked nor relabelled here.
            changed, stricter = self._relabel_sources(sources, owns, None, reason)
            # A group of URIs is listed by its sources' record IDs, as `_redetect` lists its records: an erasure finds
            # an event by its `uri` (and rewrites it), never inside a list, so a list of URIs would keep an erased one.
            where = ({"uri": self._log_uri(uri)} if prefix is None and uris is None else
                     {"records": sorted(s["id"] for s in sources)[:1000], "sources": len(sources)} if prefix is None else
                     {"prefix": self._log_prefix(prefix), "sources": len(sources)})
            by_kind = changed.by_kind + Counter({"source": len(sources)})
            self._log("relabel", None, **where, labels=_loggable(labels, self.hasher), reason=reason,
                      count=changed.count, by_kind=dict(by_kind),
                      approvals_lapsed=len(stricter))  # 0 when none lapsed, approved answers or not (BK-6)
            if sp is not None:
                sp.set_attribute("receiptdb.records", len(sources) + changed.count)
        self._merge_acl_pending_list()  # the cascade rewrote its records' ACLs: a batch write (M5-43)
        # The sources first, then what derives from them, listed to IMPACT_IDS; the counts whole (M5-49, as M5-45's).
        listed = [(s["id"], "source") for s in sources[:IMPACT_IDS]]
        return Impact("relabel", committed=True, records=listed + changed.records[:IMPACT_IDS - len(listed)],
                      count=len(sources) + changed.count, by_kind=by_kind, seconds=time.perf_counter() - started)

    def _relabel_sources(self, sources: list[dict], owns: dict[str, dict], detected: dict[str, dict] | None,
                         reason: str) -> tuple["_Changed", list[str]]:
        """A relabel's writes, in the caller's transaction with `sources` locked: its path and admission first
        (`_relabel_plan`, M5-49: the walk reads `edges`, not labels, so a refused relabel wrote nothing), then each
        source's own labels (`owns`) and, given, its detection (`detected`, ADR-0032), its effective labels from both
        (`source_labels`), then everything derived from them, and the approvals of answers whose labels became stricter
        lapse. Returns the derived records changed and the answers whose approval lapsed."""
        seeds = [s["id"] for s in sources]
        plan = self._relabel_plan(seeds, len(sources))
        try:
            dets = {s["id"]: (detected or {}).get(s["id"], s["detected"]) for s in sources}
            if len(sources) <= RELABEL_ONE_BY_ONE:  # a URI's versions: one statement each, as few round trips as any
                for src in sources:
                    self._write_labels(src["id"], source_labels(owns[src["id"]], src["uri"], dets[src["id"]]),
                                       owns[src["id"]], dets[src["id"]] if detected and src["id"] in detected else None)
            else:  # a prefix's thousands of sources: two statements and a staged write, however many
                self.conn.execute("UPDATE records r SET own_labels = o.own, detected = o.det "
                                  "FROM unnest(%s::text[], %s::jsonb[], %s::jsonb[]) AS o(id, own, det) WHERE r.id = o.id",
                                  (list(owns), [json.dumps(o) for o in owns.values()], [json.dumps(dets[i]) for i in owns]))
                self._write_labels_many({s["id"]: source_labels(owns[s["id"]], s["uri"], dets[s["id"]]) for s in sources},
                                        {s["id"]: s["subjects"] for s in sources})
            # A relabelled source changes what its answers rest on: their approvals lapse (audit F-16), unless the
            # answer's labels only loosened (AY-13: a confirmed origin, a wider audience).
            stricter: list[str] = []
            approved: list[str] = []
            changed = self._relabel_below(seeds, include_seeds=False, approvals=(approved, stricter), plan=plan)
        finally:
            plan.release()  # should a source's write fail first (`_relabel_below` releases it on every other path)
        self._lapse_approvals(stricter, reason)
        return changed, stricter

    def _lapse_approvals(self, answers: list[str], reason: str) -> None:
        """The approvals of `answers` lapse: a source (or a document record) they rest on was relabelled stricter."""
        if answers:
            self.conn.execute(
                """UPDATE records SET meta = jsonb_set(meta, '{approval,lapsed}', to_jsonb(%s::text))
                   WHERE id = ANY(%s) AND kind = 'answer' AND meta ? 'approval' AND NOT (meta->'approval' ? 'lapsed')""",
                (f"a source was relabelled: {reason}", answers))

    def _redetect(self, ids: list[str], update: Callable[[dict], dict | None], reason: str, **detail) -> dict | None:
        """Change what detectors found on the records `ids` (ADR-0032): sources, and document records under a reference
        (the amendment for M4-30, D.3). `update(row)` gives a record's new `detected` under its lock (None: unchanged),
        and the changed ones are relabelled with everything derived from them, the approvals of answers made stricter
        lapsing, as a relabel does. One `relabel` event, with `detail` (the detection in its loggable form, which
        change). Returns the counts, or None when nothing changed."""
        _check_reason(reason)
        started = time.perf_counter()
        with tracing.span("receiptdb.cascade", **{"receiptdb.op": "relabel"}), self._ceiling("relabel"), \
                self.conn.transaction():
            self._raise_ceiling()
            rows = self.conn.execute(
                """SELECT id, kind, uri, own_labels, subjects, detected FROM records
                   WHERE id = ANY(%s) AND status <> 'erased' ORDER BY id FOR UPDATE""",
                (sorted(set(ids)),)).fetchall()
            new = {r["id"]: d for r in rows if (d := update(r)) is not None and d != r["detected"]}
            if not new:
                return None
            sources = [r for r in rows if r["id"] in new and r["kind"] == "source"]
            documents = sorted(i for i in new if i not in {s["id"] for s in sources})
            changed, stricter = _Changed(), []
            if sources:
                changed, stricter = self._relabel_sources(sources, {r["id"]: r["own_labels"] for r in sources}, new,
                                                          reason)
            if documents:
                # A document record's own labels stay the writer's; what was detected is beside them, and its labels
                # are recomputed from both and its parents', with everything derived from it. Planned before the write,
                # as a source's relabel is; within the transaction the slot is the sources' relabel's (re-entrant).
                plan = self._relabel_plan(documents, len(documents))
                more: list[str] = []
                try:
                    self.conn.execute("UPDATE records r SET detected = d.det FROM unnest(%s::text[], %s::jsonb[]) "
                                      "AS d(id, det) WHERE r.id = d.id", (documents, [json.dumps(new[i]) for i in documents]))
                    changed.add(self._relabel_below(documents, include_seeds=True, approvals=([], more), plan=plan))
                finally:
                    plan.release()
                self._lapse_approvals(more, reason)
                stricter += more
            one = rows[0] if len(new) == 1 else None
            where = ({"uri": self._log_uri(one["uri"])} if one is not None and one["kind"] == "source" else
                     {"record": one["id"]} if one is not None else
                     {"records": sorted(new)[:1000], "sources": len(sources)})
            self._log("relabel", None, **where, **detail, reason=reason, count=changed.count,
                      by_kind=dict(changed.by_kind + Counter({"source": len(sources)})),
                      approvals_lapsed=len(stricter))
        return {"sources": len(sources), "records": len(sources) + changed.count, "approvals_lapsed": len(stricter),
                "seconds": round(time.perf_counter() - started, 3)}

    def _detect_stored(self, rid: str, verdicts: list[dict]) -> dict | None:
        """Apply what a screen of a stored source raised (a rescreen, `pii_scan`): its candidates recorded, and its
        detection merged in as a relabel (`_redetect`)."""
        raised, candidates = scanners_mod.detections(verdicts)
        if candidates:
            self._store_candidates(rid, candidates)
        if not raised:
            return None
        by = ",".join(sorted({v["scanner"] for v in verdicts if v.get("raises")}))
        return self._redetect([rid], lambda row: self._merge_detection(row["detected"], verdicts)[0],
                              "personal data detected on a stored source",
                              detected=_loggable_detected({**raised, "by": by}, self.hasher), change="detect")

    def _rescan_stored(self, rid: str, verdicts: list[dict]) -> tuple[dict | None, dict, bool]:
        """Apply a rescan of a record a detector raised on (`pii_scan(rescan=True)`, BZ-10), under its lock: what the
        detectors find now replaces what they found before. The candidate rows they no longer propose are deleted
        (`proposed`, and `promoted` by the rule), the new ones recorded, and the rows the detectors decide take the
        promotion rule in force now (CH-1): `promoted` by the rule where it promotes the candidate now, `proposed` where
        it no longer does. `detected` keeps the subjects a person promoted and every dismissal, and takes `pii` and the
        rule's subjects from this screen (`_merge_detection`), as a relabel (`_redetect`: one `relabel` event, a
        tightening's approvals lapsing). The rows are written after the relabel has locked the record's descendants, as
        a promotion and a dismissal write theirs, so a rescan never deadlocks with an erasure (BT-9, CH-2). A row an
        erasure left as the subject's keyed hash stands for the subject the text still names: kept, and no plaintext row
        written beside it. Returns the relabel's counts (None when unchanged), the rows `removed` and `rule_changed`,
        and whether it loosened (`pii` or a subject gone)."""
        raised, candidates = scanners_mod.detections(verdicts)
        query = "SELECT subject, status, decided_by FROM subject_candidates WHERE record_id = %s"
        person = {r["subject"] for r in self.conn.execute(query, (rid,))
                  if r["status"] == "promoted" and r["decided_by"] != "rule"}
        loosened = False

        def update(row: dict) -> dict | None:
            nonlocal loosened
            det = dict(row["detected"] or {})
            base = {k: det[k] for k in ("dismissed", "by", "at") if k in det}
            if kept := sorted(s for s in det.get("subjects") or () if s in person):
                base["subjects"] = kept
            merged = self._merge_detection(base, verdicts)[0] or base
            if all(merged.get(k) == det.get(k) for k in ("pii", "subjects", "dismissed")):
                return None
            loosened = bool(det.get("pii") and not merged.get("pii")) or bool(
                set(det.get("subjects") or ()) - set(merged.get("subjects") or ()))
            return merged
        done = self._redetect([rid], update, "personal data analysed again under the current lists",
                              change="rescan", by=",".join(sorted({v["scanner"] for v in verdicts})),
                              detected=_loggable_detected({**raised}, self.hasher))
        # Read again: an erasure that held a descendant may have rewritten a row to the subject's hash meanwhile.
        rows = self.conn.execute(query, (rid,)).fetchall()
        forms = {c.subject: {c.subject, *self.hasher.forms(c.subject)}
                 for c in candidates} | {s: {s, *self.hasher.forms(s)} for s in raised.get("subjects") or ()}
        found = set().union(*forms.values()) if forms else set()
        stale = [r["subject"] for r in rows if r["subject"] not in found
                 and (r["status"] == "proposed" or (r["status"] == "promoted" and r["decided_by"] == "rule"))]
        have = {r["subject"] for r in rows}
        new = [c for c in candidates if not (forms[c.subject] - {c.subject}) & have]
        # The rows the detectors decide (not a person's, not dismissed) whose status the rule now decides otherwise.
        now = {f: c.promoted for c in candidates for f in forms[c.subject]}
        flip = [(r["subject"], now[r["subject"]]) for r in rows if r["subject"] in now and r["status"] != "dismissed"
                and r["decided_by"] in (None, "rule") and (r["status"] == "promoted") != now[r["subject"]]]
        removed = self.conn.execute("DELETE FROM subject_candidates WHERE record_id = %s AND subject = ANY(%s)",
                                    (rid, stale)).rowcount if stale else 0
        if new:
            self._store_candidates(rid, new)
        if flip:
            with self.conn.cursor() as cur:
                cur.executemany(
                    """UPDATE subject_candidates SET status = %s, decided_by = %s, decided_at = CASE WHEN %s THEN now() END
                       WHERE record_id = %s AND subject = %s""",
                    [("promoted" if p else "proposed", "rule" if p else None, p, rid, subject) for subject, p in flip])
        return done, {"removed": removed, "rule_changed": len(flip)}, loosened

    def _log_prefix(self, prefix: str) -> str:
        """A URI prefix as the event log may carry it: hashed as `_log_uri` hashes a URI, when a source under it is
        about data subjects (the prefix may name one, as a URI may)."""
        personal = self.conn.execute(
            "SELECT 1 FROM records WHERE kind = 'source' AND starts_with(uri, %s) AND cardinality(subjects) > 0 LIMIT 1",
            (prefix,)).fetchone()
        return self.hasher.keyed(prefix) if personal else prefix

    _LABEL_COLS = ("id, kind, status, own_labels, trust, license, ai_generated, unknown_provenance, pii, origins, acl, "
                   "subjects, valid_from, valid_to, egress")
    _APPROVED_SQL = ", kind = 'answer' AND meta ? 'approval' AND NOT (meta->'approval' ? 'lapsed') AS approved"
    _DOWN_SQL = """WITH RECURSIVE down(id) AS (SELECT unnest(%(ids)s::text[])
                                              UNION SELECT e.child FROM edges e JOIN down d ON e.parent = d.id)"""

    def _relabel_plan(self, seeds: list[str], counted: int) -> "_RelabelPlan":
        """Which path a relabel of everything derived from `seeds` (locked by the caller) takes, and its admission
        (M5-49), decided before anything is written: a walk bounded at CASCADE_BATCH + 1 records, counting the
        `counted` the cascade writes besides its descendants (a prefix's sources, the seeds recomputed with them), so a
        relabel of thousands of sources with few descendants each is large too. At or under CASCADE_BATCH, small: no
        slot, inline (as before M5-49). Over it, a database-wide slot (`_admit_large`, or CascadeBusyError), then
        inline only for descendants within RECEIPTDB_RELABEL_INLINE: up to CASCADE_BATCH of them with no more, beyond
        that with an inline slot of this process taken without waiting (RECEIPTDB_RELABEL_INLINE_SLOTS); else staged,
        bounded memory, never a wait. The plan holds the inline slot until `release`."""
        bound = _inline_bound()
        room = max(1, CASCADE_BATCH + 1 - counted)
        probe = self._relabel_walk(seeds, room)
        if counted + len(probe) <= CASCADE_BATCH:  # small: the walk is whole
            return _RelabelPlan(probe if len(probe) <= bound else None)
        self._admit_large("relabel")
        slot = None
        limit = min(bound, CASCADE_BATCH)  # in memory with no inline slot: what a small relabel may hold
        if len(probe) < room:  # the probe found every descendant (at most CASCADE_BATCH): no inline slot asked
            first = probe
        else:  # cut short: more than `room` descendants, so the inline bound decides, with a slot past CASCADE_BATCH
            if bound > CASCADE_BATCH:
                slots = _inline_slots(config.get("RECEIPTDB_RELABEL_INLINE_SLOTS"))
                if slots.acquire(blocking=False):
                    slot, limit = slots, bound
            first = self._relabel_walk(seeds, limit + 1) if limit + 1 > room else None
        plan = _RelabelPlan(first if first is not None and len(first) <= limit else None, slot)
        if plan.first is None or len(plan.first) <= CASCADE_BATCH:
            # Staged, or few enough descendants that a small relabel's memory holds them (large by its sources): the
            # inline slot goes back now, free for a relabel that needs it (Fable's read of #211).
            plan.release()
        _count_admission("relabel", "staged" if plan.first is None else "inline")
        return plan

    def _relabel_walk(self, seeds: list[str], bound: int) -> list[str]:
        """The descendants of `seeds` (seeds excluded), at most `bound` of them."""
        return [r["id"] for r in self.conn.execute(sql.SQL(
            "{down} SELECT id FROM down WHERE id NOT IN (SELECT unnest(%(ids)s::text[])) LIMIT %(bound)s"
        ).format(down=sql.SQL(self._DOWN_SQL)), {"ids": seeds, "bound": bound})]

    def _relabel_below(self, seeds: list[str], *, include_seeds: bool,
                       approvals: tuple[list, list] | None = None, plan: "_RelabelPlan | None" = None) -> "_Changed":
        """Lock everything derived from `seeds` (locked by the caller) and recompute its labels, the seeds' own too with
        `include_seeds` (a document record's redetection, `claim_askers`). One entry for the three callers (M5-31), on
        the path `plan` chose (`_relabel_plan`, made here when not given: a caller that writes before this plans
        first, so a refused relabel wrote nothing): inline, the graph read whole and labelled in memory
        (`_lock_descendants`, `_recompute_labels`, the plan's walk serving as the first pass's), or staged, the walk,
        the locks and the order kept in the database (`_relabel_staged`). Returns what it wrote, counted whole and
        listed to IMPACT_IDS. Releases the plan's inline slot."""
        if plan is None:
            plan = self._relabel_plan(seeds, len(seeds) if include_seeds else 0)
        try:
            if plan.first is None:
                return self._relabel_staged(seeds, include_seeds, approvals)
            below = self._lock_descendants("SELECT unnest(%(ids)s::text[])", {"ids": seeds}, first=plan.first)
            return _Changed(self._recompute_labels(seeds + below if include_seeds else below, approvals=approvals))
        finally:
            plan.release()

    def _relabel_staged(self, seeds: list[str], include_seeds: bool,
                        approvals: tuple[list, list] | None) -> "_Changed":
        """`_relabel_below` over RECEIPTDB_RELABEL_INLINE descendants, or without an inline slot (M5-31, M5-49): no ID crosses the wire to walk or lock, and no batch
        holds more than CASCADE_BATCH records. The descendants are staged in a temporary table pass by pass and locked
        from it by ID (the order of `_lock_descendants`). Each pass walks level by level, one statement a depth, and
        stages each new row with its depth from the seeds (M5-54), so a stage row is written once. One statement then
        verifies that every in-stage edge runs from a lower level to a higher one, which is all the batches need; where
        it fails (a record reached at two depths, or a cycle), the levels are reset and computed in Kahn's order by a
        frontier (P38): level 0 is the candidates the seeds give (the seeds themselves with `include_seeds`, else
        their children) that have no parent inside the stage, and level L + 1 is the in-stage children of level L whose
        in-stage parents all have a level. Each statement of the walk and the frontier reads `edges` by index, in
        proportion to its frontier, never the whole of `edges`. Each level is labelled in batches
        paged by key: a batch's IDs first, then its rows and their parents read by key (a parent inside the cascade was
        written at an earlier level of this transaction, so it reads its new labels), combined as `_recompute_labels`
        combines them (`_relabelled`), and written back by key. A tombstone is levelled like any record and skipped
        without a write (G-1). The labels are those of the inline path: a record's depend only on its own and its
        parents', all final once it is ready. A cycle inside the stage is never levelled: the guard raises and the
        cascade rolls back."""
        stage = sql.Identifier(_stage("cascade"))  # composed into every statement below (psycopg's `sql`)
        cols = self._LABEL_COLS
        row_cols = cols + ", detected" + (self._APPROVED_SQL if approvals is not None else "")
        # Clocked from the cascade's start (its ceiling's), so the log's seconds are those RECEIPTDB_CASCADE_TIMEOUT
        # counts, and reported on the caller's cascade span (current while tracing is on).
        starts = self.__dict__.get("_ceiling_starts")
        started = starts[-1][1] if starts else time.perf_counter()
        span = None
        if tracing.enabled():
            from opentelemetry import trace
            span = trace.get_current_span()
        progress = _CascadeProgress("relabel", started, span)
        self._size_temp_buffers()
        # Truncated here: a redetection relabels its sources' descendants and then its document records' in one
        # transaction, so the stage may hold the first cascade's rows.
        self.conn.execute(sql.SQL("""CREATE TEMP TABLE IF NOT EXISTS {stage} (
                                         id text PRIMARY KEY, pass int NOT NULL, level int) ON COMMIT DELETE ROWS;
                                     CREATE INDEX IF NOT EXISTS {index} ON {stage} (level, id);
                                     TRUNCATE {stage}""").format(
            stage=stage, index=sql.Identifier(_stage("cascade") + "_level")))
        total = 0
        counts: dict[int, int] | None = defaultdict(int)  # level -> the stage's rows at it, as the walk inserts them
        top = -1  # the deepest level staged
        if include_seeds:  # locked by the caller; recomputed with their descendants, the seeds level 0
            total = counts[0] = self.conn.execute(
                sql.SQL("INSERT INTO {} (id, pass, level) SELECT unnest(%s::text[]), 0, 0 ON CONFLICT DO NOTHING").format(
                    stage),
                (seeds,)).rowcount
            top = 0
        # Each pass walks in a fresh snapshot and stages what is new, then locks it FOR UPDATE in ID order: a derive
        # holding an input FOR SHARE is waited for, and its child is found by the next pass (as `_lock_descendants`).
        # The walk is level-synchronous (M5-54, B): one statement a depth, each new row inserted with its BFS depth
        # from the seeds (level 0 the seeds' children, or the seeds with `include_seeds`), so no level is written
        # later. A pass's depth d reads the children of every staged row at level d, the earlier passes' too, so each
        # pass is a full walk of the snapshot. After the first pass nearly every child is staged already, so the later
        # passes skip them by an anti join rather than one conflicting insert each.
        seed_children = (sql.SQL("SELECT e.child AS id FROM edges e WHERE e.parent = ANY(%(ids)s)") if not include_seeds
                         else None)
        for passes in range(1, CASCADE_PASSES + 1):
            known = (sql.SQL(" AND NOT EXISTS (SELECT 1 FROM {} s WHERE s.id = k.id)").format(stage) if passes > 1
                     else sql.SQL(""))
            news, depth = 0, -1 if seed_children else 0
            while depth <= top:
                # Each frontier row's children by `edges`' index on parent (the lateral's OFFSET 0 keeps it a nested
                # loop): analysed, the stage's level is estimated well but a parent's children by `edges`' average,
                # and with a corpus beside the cascade the planner then hash-joined a scan of all of `edges`.
                kids = (seed_children if depth < 0 else
                        sql.SQL("""SELECT e.id FROM {} p CROSS JOIN LATERAL (
                                       SELECT child AS id FROM edges WHERE parent = p.id OFFSET 0) e
                                   WHERE p.level = %(depth)s""").format(stage))
                n = self.conn.execute(
                    sql.SQL("""INSERT INTO {stage} (id, pass, level)
                               SELECT k.id, %(pass)s, %(next)s FROM ({kids}) k
                               WHERE k.id NOT IN (SELECT unnest(%(ids)s::text[])){known} ON CONFLICT DO NOTHING""").format(
                        stage=stage, kids=kids, known=known),
                    {"ids": seeds, "pass": passes, "depth": depth, "next": depth + 1}).rowcount
                if n:
                    counts[depth + 1] += n
                    top = max(top, depth + 1)
                    news += n
                self._check_ceiling()
                depth += 1
            if not news:
                break
            total += news
            self.conn.execute(sql.SQL("""SELECT count(*) FROM (SELECT 1 FROM records r JOIN {} s USING (id) WHERE s.pass = %s
                                                              ORDER BY r.id FOR UPDATE OF r) l""").format(stage), (passes,))
            if passes == 1:
                self.conn.execute(sql.SQL("ANALYZE {}").format(stage))  # a temp table has no statistics until analysed
            self._check_ceiling()
        else:
            raise CascadeContentionError(f"descendants kept changing on each of {CASCADE_PASSES} passes while being "
                                         "locked: concurrent writes keep deriving from them. Nothing changed; retry when "
                                         "the ingest pauses")
        passes -= 1  # the last walk only confirmed the one before
        # The walk's levels are BFS depths, the shortest path from the seeds; `_relabel_batch` needs only that every
        # parent inside the stage has a lower level than its child (it reads a parent's labels from `records`, written
        # at an earlier level). One statement checks it over every in-stage edge (mandatory: it is also what finds a
        # cycle, which no levels satisfy). Where a record is reached at different depths (answers citing answers, a
        # chunk under its source and under a sibling) it fails, and the levels are reset and computed by the frontier
        # (C2) below; else they stand.
        behind = self.conn.execute(sql.SQL(
            """SELECT EXISTS (SELECT 1 FROM {stage} c CROSS JOIN LATERAL (
                                  SELECT parent FROM edges WHERE child = c.id OFFSET 0) e
                              JOIN {stage} p ON p.id = e.parent WHERE c.level <= p.level) AS behind""").format(
            stage=stage)).fetchone()["behind"]
        self._check_ceiling()
        if behind:  # analysed again: the frontier's statements plan on a stage of unlevelled rows, as C2 always did
            self.conn.execute(sql.SQL("UPDATE {} SET level = NULL").format(stage))
            self._check_ceiling()
            self.conn.execute(sql.SQL("ANALYZE {}").format(stage))
            self._check_ceiling()
            counts = None
        # C2, the frontier (P38), when the walk's levels don't stand. Level 0, a seeded frontier: every staged record
        # was reached from a seed through staged records, so one with no parent in the stage is a seed's child (or,
        # with `include_seeds`, a seed). A NOT EXISTS over the whole stage instead plans as an anti join that reads all
        # of `edges` once the stage is analysed.
        candidates = (sql.SQL("SELECT unnest(%(ids)s::text[]) AS id") if include_seeds else
                      sql.SQL("SELECT DISTINCT e.child AS id FROM edges e WHERE e.parent = ANY(%(ids)s)"))
        changed = _Changed()
        left, level = total, 0
        while left:
            if counts is not None:  # the walk's levels stand
                ready = counts.get(level, 0)
            elif level == 0:
                ready = self.conn.execute(sql.SQL(
                    """UPDATE {stage} c SET level = 0 FROM ({candidates}) k
                       WHERE c.id = k.id AND c.level IS NULL AND NOT EXISTS (
                           SELECT 1 FROM edges e2 JOIN {stage} p2 ON p2.id = e2.parent WHERE e2.child = c.id)""").format(
                    stage=stage, candidates=candidates), {"ids": seeds}).rowcount
            else:
                # Level L + 1: the in-stage children of level L whose in-stage parents all have a level (this
                # statement's snapshot: one levelled here frees its children at the next level, Kahn's order).
                ready = self.conn.execute(sql.SQL(
                    """UPDATE {stage} c SET level = %(next)s FROM (
                           SELECT e2.child AS id FROM edges e2 JOIN {stage} p2 ON p2.id = e2.parent
                           WHERE e2.child IN (SELECT e.child FROM {stage} p JOIN edges e ON e.parent = p.id
                                              WHERE p.level = %(level)s)
                           GROUP BY e2.child HAVING bool_and(p2.level IS NOT NULL)) d
                       WHERE c.id = d.id AND c.level IS NULL""").format(stage=stage),
                    {"next": level, "level": level - 1}).rowcount
            if not ready or ready > left:  # a cycle, or the stage out of step: never write a partial cascade
                raise ReceiptError(f"relabel: {left} of {total} descendants never became ready (level {level} found "
                                   f"{ready}); rolled back, nothing changed")
            last, before = "", changed.count
            while True:
                ids = [r["id"] for r in self.conn.execute(
                    sql.SQL("SELECT id FROM {} WHERE level = %s AND id > %s ORDER BY id LIMIT %s").format(stage),
                    (level, last, CASCADE_BATCH))]
                if not ids:
                    break
                last = ids[-1]
                changed.add(self._relabel_batch(ids, row_cols, cols, approvals))
                progress.report(changed.count, passes, left - (changed.count - before))
                self._check_ceiling()
                if len(ids) < CASCADE_BATCH:
                    break
            left -= ready
            level += 1
        progress.done(changed.count, passes)
        return changed

    # Bytes of `temp_buffers` a staged row needs to stay in memory: the stage's row, its key and its (level, id) entry
    # with 64-hex IDs, about 300 (M5-54).
    _STAGE_ROW_BYTES = 300

    def _size_temp_buffers(self) -> None:
        """Call it inside the relabel's transaction: the setting is transaction-local (`set_config(..., true)`), so
        outside one it would be lost at its own commit, before the stage's first use. Every caller is in one.

        Give this session's temporary tables room for the stage (M5-54): at 8 MB of `temp_buffers` (Postgres's
        default) a stage of a million rows went in and out of the temp files at every statement that touched it. Set
        to what the stage can reach (`records`' rows, by the planner's count) up to RECEIPTDB_RELABEL_TEMP_BUFFERS,
        never lowered. Postgres fixes `temp_buffers` at a session's first use of a temporary table, so this sets it
        only in a session with no temporary schema: the CLI's, a script's, a fresh connection's. That isn't proof of
        no first use (Fable's read of #268): a rolled-back transaction or savepoint that made the schema forgets it,
        the buffers staying fixed (an earlier staged relabel that failed, say), and Postgres then refuses another
        size. So the raise runs in a savepoint and a refusal keeps the session's buffers, logged at debug. It is
        transaction-local: the buffers are sized at the first use either way, and no setting stays on the session.
        Never behind RECEIPTDB_POOLER=transaction: the server session there isn't this client's, and its buffers would
        stay with whoever uses it next. The memory is the server's, allocated as the stage fills it and held until
        the session ends."""
        size = self._temp_buffers_target()
        if size is None:
            return
        try:
            with self.conn.transaction():  # a savepoint: a refusal must not abort the caller's transaction
                self.conn.execute("SELECT set_config('temp_buffers', %s, true)", (size,))
        except psycopg.errors.InvalidParameterValue as e:
            log.debug("staged relabel: temp_buffers kept, already fixed for this session (%s)", e)

    def _temp_buffers_target(self) -> str | None:
        """What `_size_temp_buffers` would raise `temp_buffers` to (`'12345kB'`), or None where it raises nothing: off,
        behind a transaction pooler, or a session with a temporary schema. One statement."""
        cap = config.get("RECEIPTDB_RELABEL_TEMP_BUFFERS")
        if not cap or pooling.transaction_mode():
            return None
        row = self.conn.execute(
            """SELECT (greatest(pg_size_bytes(current_setting('temp_buffers')),
                                least(%(cap)s, (SELECT CASE WHEN reltuples < 0 THEN %(cap)s ELSE reltuples * %(row)s END
                                                FROM pg_class WHERE oid = 'records'::regclass)))::bigint
                      / 1024)::text || 'kB' AS size
               WHERE pg_my_temp_schema() = 0""",
            {"cap": cap * 2**20, "row": self._STAGE_ROW_BYTES}).fetchone()
        return row["size"] if row else None  # no row: the session has a temporary schema, its buffers fixed

    def _relabel_batch(self, ids: list[str], row_cols: str, cols: str,
                       approvals: tuple[list, list] | None) -> list[tuple[str, str]]:
        """One batch of a level (`_relabel_staged`): its rows and parents read by key, labelled, written back by key."""
        rows, parents, outside = self._graph(ids, row_cols, cols)
        erased = {i for i, r in outside.items() if r["status"] == "erased"}
        labs = {i: _labels(r) for i, r in outside.items() if i not in erased}
        memo: dict[tuple, Labels] = {}
        out: dict[str, Labels] = {}
        for rid in ids:
            row = rows[rid]
            if row["status"] == "erased":  # a tombstone: done, never rewritten (G-1)
                continue
            out[rid] = lab = _relabelled(row, parents[rid], labs, erased, memo, row)
            if approvals is not None and row["approved"]:
                approvals[0].append(rid)
                if not no_stricter(_labels(row), lab):
                    approvals[1].append(rid)
        self._write_labels_many(out, {rid: rows[rid]["subjects"] for rid in out}, by_key=True)
        return [(rid, rows[rid]["kind"]) for rid in out]

    def _recompute_labels(self, ids: list[str], approvals: tuple[list, list] | None = None) -> list[tuple[str, str]]:
        """Recompute the effective labels of derived records `ids` (locked by the caller) from their own labels and
        their inputs', parents before children, re-sealing those whose subjects changed. Returns (id, kind) for
        each, in that order."""
        # Only what's needed to recompute (kept small for cascades over millions of records).
        cols = self._LABEL_COLS
        approved_sql = self._APPROVED_SQL if approvals is not None else ""
        rows, parents, outside = self._graph(ids, "id, kind, status, own_labels, detected, subjects" + approved_sql, cols)
        # The approved answers' labels before: read only when there are any (one more round trip, rarely).
        approved = [rid for rid, r in rows.items() if r.get("approved") and r["status"] != "erased"]
        before = {r["id"]: _labels(r) for r in self.conn.execute(
            f"SELECT {cols} FROM records WHERE id = ANY(%s)", (approved,))} if approved else {}
        order = self._topological(ids, parents)
        held = [rid for rid in order if rows[rid]["status"] != "erased"
                and any(p in outside and outside[p]["status"] == "erased" or p in rows and rows[p]["status"] == "erased"
                        for p in parents[rid])]
        rows_full = {r["id"]: r for r in self.conn.execute(f"SELECT {cols} FROM records WHERE id = ANY(%s)",
                                                           (held,))} if held else {}
        labs = {i: _labels(r) for i, r in outside.items()}
        memo: dict[tuple, Labels] = {}  # siblings usually have identical inputs: combine each set once
        # A tombstone is never rewritten: it keeps its hashes and closed access (the 0.5 gate, G-1); its children
        # leave it out (`_relabelled`: G-5, G-7).
        frozen = {rid for rid in order if rows[rid]["status"] == "erased"}
        erased_any = frozen | {i for i, r in outside.items() if r["status"] == "erased"}
        for rid in order:
            if rid not in frozen:
                labs[rid] = _relabelled(rows[rid], parents[rid], labs, erased_any, memo, rows_full.get(rid))
        if approvals is not None:  # (approved, stricter): an approval lapses where the labels became stricter (AY-13)
            approvals[0].extend(approved)
            approvals[1].extend(rid for rid in approved if not no_stricter(before[rid], labs[rid]))
        # Unchanged rows are skipped in SQL (see _write_labels_many).
        live = [rid for rid in order if rid not in frozen]
        self._write_labels_many({rid: labs[rid] for rid in live}, {rid: rows[rid]["subjects"] for rid in live})
        return [(rid, rows[rid]["kind"]) for rid in live]

    def claim_askers(self, dry_run: bool = False, batch: int = 500) -> dict:
        """Make each earlier answer's asker one of its data subjects (ADR-0020; `record_answer` does it since 0.5),
        so erasing the asker erases the questions they asked and the answers they got. Run once after upgrading
        (`receipt answers claim-askers`). The answers' derivatives (their embeddings, the cache's hits) get the
        subject too, and with crypto-shredding are re-sealed under it. Works in transactions of `batch` answers,
        paged by ID; re-running it finds nothing left. A held answer (kept by a legal hold through an erasure) is
        left alone: its labels are preserved as they were (G-5), and its release completes the erasure whoever
        asked. Returns the answers claimed and every record whose labels changed."""
        todo = f"""SELECT id, own_labels, {_ASKER_SUBJECT_SQL} AS subject FROM records
                   WHERE kind = 'answer' AND status NOT IN ('erased', 'held') AND meta->>'asked_by' IS NOT NULL
                     AND meta->>'asked_by' NOT IN ('', 'user') AND NOT ({_ASKER_SUBJECT_SQL} = ANY(subjects))"""
        if dry_run:
            n = self.conn.execute(f"SELECT count(*) AS n FROM ({todo}) t").fetchone()["n"]
            return {"committed": False, "answers": n, "records": None}
        answers = records = 0
        after = ""
        while True:
            with self.conn.transaction():
                rows = self.conn.execute(todo + " AND id > %s ORDER BY id LIMIT %s FOR UPDATE", (after, batch)).fetchall()
                if not rows:
                    break
                after = rows[-1]["id"]
                seeds = [r["id"] for r in rows]
                plan = self._relabel_plan(seeds, len(seeds))  # before the writes: a refusal wrote nothing (M5-49)
                try:
                    for r in rows:
                        own = {**(r["own_labels"] or {})}
                        own["subjects"] = sorted({*(own.get("subjects") or ()), r["subject"]})
                        self.conn.execute("UPDATE records SET own_labels = %s WHERE id = %s", (json.dumps(own), r["id"]))
                    records += self._relabel_below(seeds, include_seeds=True, plan=plan).count
                finally:
                    plan.release()  # the inline slot, should a write fail before the relabel (released there too)
                answers += len(rows)
                self._log("claim_askers", None, count=len(rows), answers=seeds)
        return {"committed": True, "answers": answers, "records": records}

    def _graph(self, ids: list[str], cols: str, outside_cols: str | None = None
               ) -> tuple[dict[str, dict], dict[str, list[str]], dict[str, dict]]:
        """For records `ids`: their rows (`cols`, which must include id), their parents, and the rows of
        parents outside `ids` (`outside_cols`, default `cols`). Three queries, however many records."""
        rows = {r["id"]: r for r in self.conn.execute(f"SELECT {cols} FROM records WHERE id = ANY(%s)", (ids,))}
        parents: dict[str, list[str]] = defaultdict(list)
        for e in self.conn.execute("SELECT child, parent FROM edges WHERE child = ANY(%s)", (ids,)):
            parents[e["child"]].append(e["parent"])
        others = sorted({p for ps in parents.values() for p in ps} - set(rows))
        outside = {r["id"]: r for r in self.conn.execute(f"SELECT {outside_cols or cols} FROM records WHERE id = ANY(%s)",
                                                         (others,))}
        return rows, parents, outside

    def _write_labels_many(self, labels: dict[str, Labels], old_subjects: dict[str, list], by_key: bool = False) -> None:
        """Write effective labels for many records at once (staged, then one UPDATE). With `by_key`, the UPDATE also names
        the records' IDs, so it reads `records` by its key at any ratio of staged rows to the table (a batch of a staged
        relabel, M5-31: the planner hash-joined a scan of `records` to 20,000 staged rows of 200,000)."""
        if not labels:
            return
        changed = [rid for rid, lab in labels.items() if sorted(lab.subjects) != sorted(old_subjects.get(rid) or [])]
        if changed:
            self._require_codec("changing the data subjects of content")
        reseal = changed if self.codec is not None else []
        for rid in reseal:  # the subject set changed: re-seal content under the new set
            self._write_labels(rid, labels[rid])
        with self.conn.cursor() as cur:
            cur.execute(f"""CREATE TEMP TABLE IF NOT EXISTS {_stage('labels')} (
                               id text PRIMARY KEY, trust smallint, license text, license_rank smallint,
                               ai_generated boolean, pii boolean, origins text[], acl jsonb, subjects text[],
                               valid_from timestamptz, valid_to timestamptz, egress jsonb,
                               unknown_provenance boolean) ON COMMIT DELETE ROWS""")
            with cur.copy(f"COPY {_stage('labels')} FROM STDIN") as copy:
                for rid, lab in labels.items():
                    if rid in reseal:
                        continue
                    copy.write_row((rid, lab.trust, lab.license, lab.license_rank, lab.ai_generated, lab.pii,
                                    list(lab.origins), json.dumps([list(c) for c in lab.acl]), list(lab.subjects),
                                    lab.valid_from, lab.valid_to, json.dumps([list(c) for c in lab.egress]),
                                    lab.unknown_provenance))
            # A temp table has no statistics until analysed: without this the planner guessed hundreds of
            # rows and hash-joined a full scan of `records` to them, once per relabel (2026-09-30 index
            # audit, FB3-3). Analysed, it looks each staged row up by key.
            cur.execute(f"ANALYZE {_stage('labels')}")
            cur.execute(f"""UPDATE records r SET trust = s.trust, license = s.license, license_rank = s.license_rank,
                                  ai_generated = s.ai_generated, pii = s.pii, origins = s.origins, acl = s.acl,
                                  subjects = s.subjects, valid_from = s.valid_from, valid_to = s.valid_to,
                                  egress = s.egress, unknown_provenance = s.unknown_provenance
                           FROM {_stage('labels')} s WHERE r.id = s.id
                             AND (r.trust, r.license, r.ai_generated, r.pii, r.origins, r.acl, r.subjects,
                                  r.valid_from, r.valid_to, r.egress, r.unknown_provenance)
                                 IS DISTINCT FROM (s.trust, s.license, s.ai_generated, s.pii, s.origins, s.acl,
                                                   s.subjects, s.valid_from, s.valid_to, s.egress,
                                                   s.unknown_provenance)"""
                        + (" AND r.id = ANY(%s)" if by_key else ""), (list(labels),) if by_key else None)
            # A staged relabel's batches (`by_key`, many a transaction) empty it by TRUNCATE (M5-54): a DELETE left each
            # batch's rows dead in the table and its key, so the later batches copied, analysed and joined over every
            # earlier batch's (at 2M descendants the hundred DELETEs alone read 1.95M blocks). The first TRUNCATE in a
            # transaction gives the table a new file (catalogue rows); the later ones truncate that file in place. The
            # table is this session's, so its ACCESS EXCLUSIVE lock waits for nobody. One write a transaction (the
            # inline relabel, a prefix's sources) keeps DELETE, cheaper than a new file (Fable's read of #268).
            cur.execute(f"TRUNCATE {_stage('labels')}" if by_key else f"DELETE FROM {_stage('labels')}")

    def _lock_descendants(self, seed_sql: str, params: dict, first: list[str] | None = None) -> list[str]:
        """Lock every descendant of the seeds (seeds excluded) FOR UPDATE, and return their IDs.

        A concurrent derive() holds its inputs FOR SHARE, so locking a descendant waits for any
        child being written from it to commit. Repeats until a fresh snapshot finds nothing new; after
        that, new derivations must wait for this transaction and then see its changes. `first`: the first
        pass's walk, already run (`_relabel_below`'s bounded one, which found them all).
        """
        locked: set[str] = set()
        for _ in range(CASCADE_PASSES):
            ids = first if first is not None else [r["id"] for r in self.conn.execute(
                f"""WITH RECURSIVE down(id) AS ({seed_sql} UNION SELECT e.child FROM edges e JOIN down d ON e.parent = d.id)
                    SELECT id FROM down EXCEPT {seed_sql}""", params)]
            first = None
            new = sorted(set(ids) - locked)
            if not new:
                return ids
            self.conn.execute("SELECT id FROM records WHERE id = ANY(%s) ORDER BY id FOR UPDATE", (new,))
            locked.update(new)
        raise CascadeContentionError(f"descendants kept changing on each of {CASCADE_PASSES} passes while being locked: "
                                     "concurrent writes keep deriving from them. Nothing changed; retry when the ingest pauses")

    @staticmethod
    def _topological(ids, parents: dict[str, list[str]]) -> list[str]:
        """`ids` ordered so every record comes after its inputs among them (Kahn's algorithm), so
        diamond-shaped derivation graphs don't blow up the way path-enumerating recursion does."""
        members = set(ids)
        pending: dict[str, int] = defaultdict(int)
        children: dict[str, list[str]] = defaultdict(list)
        for child in ids:
            for parent in parents.get(child, ()):
                if parent in members:
                    pending[child] += 1
                    children[parent].append(child)
        ready = sorted(i for i in ids if pending[i] == 0)
        order = []
        while ready:
            node = ready.pop()
            order.append(node)
            for c in children[node]:
                pending[c] -= 1
                if pending[c] == 0:
                    ready.append(c)
        return order

    def _write_labels(self, rid: str, lab: Labels, own: dict | None = None, detected: dict | None = None) -> None:
        if self.codec is not None:  # subjects may have changed: re-seal content under the new set
            cur = self.conn.execute("SELECT payload, meta FROM records WHERE id = %s", (rid,)).fetchone()
            opened = self._open_row(dict(cur))
            raw_meta = cur["meta"] if isinstance(cur["meta"], dict) else {}
            open_meta = opened["meta"] if isinstance(opened["meta"], dict) else {}
            # Content it can't open (a destroyed key, one the key store doesn't hold, a copy that doesn't decrypt)
            # stays sealed as it is: sealing the marker would replace the content with it (M5-09 F6). It stays under
            # the old subjects while the labels change: erasing one of those subjects still makes it unreadable.
            if not (self._unopened(cur["payload"], opened["payload"])
                    or any(self._unopened(raw_meta.get(k), open_meta.get(k)) for k in SEALED_META_KEYS)):
                self.conn.execute("UPDATE records SET payload = %s, meta = %s WHERE id = %s",
                                  (self._seal(opened["payload"], lab.subjects),
                                   json.dumps(self._seal_meta(opened["meta"], lab.subjects) or {}), rid))
            kept = self.conn.execute("SELECT data FROM vector_store WHERE id = %s", (rid,)).fetchone()
            if kept is not None:
                packed = self._open(kept["data"])
                if packed.startswith("f32:"):
                    self.conn.execute("UPDATE vector_store SET data = %s WHERE id = %s", (self._seal(packed, lab.subjects), rid))
        self.conn.execute(
            """UPDATE records SET trust = %s, license = %s, license_rank = %s, ai_generated = %s, pii = %s,
                                  origins = %s, acl = %s, subjects = %s, valid_from = %s, valid_to = %s,
                                  egress = %s, unknown_provenance = %s, own_labels = COALESCE(%s::jsonb, own_labels),
                                  detected = COALESCE(%s::jsonb, detected)
               WHERE id = %s""",
            (lab.trust, lab.license, lab.license_rank, lab.ai_generated, lab.pii, list(lab.origins),
             json.dumps([list(c) for c in lab.acl]), list(lab.subjects), lab.valid_from, lab.valid_to,
             json.dumps([list(c) for c in lab.egress]), lab.unknown_provenance,
             json.dumps(own) if own is not None else None, json.dumps(detected) if detected is not None else None, rid),
        )

    def audit_answers(
        self,
        since: datetime | str | None = None,
        until: datetime | str | None = None,
        asked_by: str | None = None,
        source_uri: str | None = None,
        limit: int | None = None,
        newest_first: bool = False,
        after: str | None = None,
    ):
        """Yield one audit record per answer: what was asked and answered, by whom and when, which
        model produced it, its current status (and when and why that changed), and its lineage down
        to the root sources. Filter by time window, asker, or a source anywhere in the lineage.

        Answers are yielded oldest first (`newest_first`: newest first), in pages, so large exports don't
        load everything at once. `after` is an answer ID: continue the listing after it, in its order (a
        screen's next page); an ID that isn't an answer's yields nothing.
        """
        from .labels import _ts

        where, params = ["a.kind = 'answer'"], {}
        if since:
            where.append("a.created_at >= %(since)s")
            params["since"] = _ts(since)
        if until:
            where.append("a.created_at < %(until)s")
            params["until"] = _ts(until)
        if asked_by:
            where.append("a.meta->>'asked_by' = %(asked_by)s")
            params["asked_by"] = asked_by
        if source_uri:
            where.append("a.origins @> ARRAY[%(source_uri)s]")
            params["source_uri"] = source_uri
        # The cursor: (created_at, id) of the last answer yielded, or of `after`'s; none, the start of the listing.
        cursor = None
        if after:
            cursor = self.conn.execute("SELECT created_at, id FROM records WHERE id = %s AND kind = 'answer'",
                                       (after,)).fetchone()
            if cursor is None:
                return
            cursor = (cursor["created_at"], cursor["id"])
        cmp, direction = ("<", " DESC") if newest_first else (">", "")
        emitted = 0
        while limit is None or emitted < limit:
            page = min(500, limit - emitted) if limit is not None else 500
            keyset = (sql.SQL(" AND (a.created_at, a.id) {} (%(after_t)s, %(after_id)s)").format(sql.SQL(cmp))
                      if cursor else sql.SQL(""))
            answers = self.conn.execute(
                sql.SQL("""SELECT {} FROM records a WHERE {}{}
                    ORDER BY a.created_at{}, a.id{} LIMIT %(page)s""").format(
                    select_sql("records", "a"), sql.SQL(" AND ").join(map(sql.SQL, where)), keyset, sql.SQL(direction), sql.SQL(direction)),
                {**params, "after_t": cursor and cursor[0], "after_id": cursor and cursor[1], "page": page},
            ).fetchall()
            if not answers:
                return
            lineage = defaultdict(list)
            # The walk's estimate is far too high, so a custom plan would compile it (JIT, 0.1 to 0.3 s a page): `jit`
            # off for this statement, sent with it (`rows_jit_off`: one round trip, as the query alone).
            found = rows_jit_off(self.conn, _AUDIT_LINEAGE_SQL, {"ids": [a["id"] for a in answers]})
            for r in found:
                lineage[r["root"]].append(r)
            for a in answers:
                self._open_read(a)  # what can't be opened now: null, with why in `unavailable` (M5-56)
                anc = lineage[a["id"]]
                question, _, rest = (a["payload"] or "").partition("\nA: ")  # fallback for answers recorded by hand
                yield {
                    "answer_id": a["id"],
                    "asked_by": a["meta"].get("asked_by") or (a["payload"].split(" asked: ", 1)[0]
                                                               if " asked: " in (a["payload"] or "") else None),
                    "answered_at": a["meta"].get("answered_at") or a["created_at"].isoformat(),
                    "question": a["meta"].get("question") or (question.split(" asked: ", 1)[-1] if a["payload"] else None),
                    "answer": a["meta"].get("answer") or (rest.rsplit("\nat: ", 1)[0] if a["payload"] else None),
                    "produced_by": a["transform"],
                    "destination": a["meta"].get("destination"),
                    "egress_violation": a["meta"].get("egress_violation"),
                    "grounding": a["meta"].get("grounding"),
                    "approval": a["meta"].get("approval"),
                    "recheck": a["meta"].get("recheck"),  # the live recheck of its inputs at the source (ADR-0031)
                    "status": a["status"],
                    "status_reason": a["status_reason"],
                    "status_changed_at": a["status_changed_at"].isoformat() if a["status_changed_at"] else None,
                    "labels": {"trust": TRUST_NAMES[a["trust"]], "license": a["license"], "pii": a["pii"],
                               "readers": a["acl"], "origins": a["origins"]},
                    "transforms": sorted({r["transform"] for r in anc if r["kind"] != "source"}),
                    "sources": [{"uri": r["uri"], "id": r["id"], "status": r["status"], "status_reason": r["status_reason"],
                                 "trust": TRUST_NAMES[r["trust"]], "license": r["license"], "depth": r["depth"]}
                                for r in anc if r["kind"] == "source"],
                    "inputs": [{"id": r["id"], "kind": r["kind"], "transform": r["transform"], "status": r["status"],
                                "depth": r["depth"]} for r in anc if r["kind"] != "source"],
                    **({"unavailable": a["unavailable"]} if "unavailable" in a else {}),
                }
                emitted += 1
            cursor = (answers[-1]["created_at"], answers[-1]["id"])

    def expiring(self, before: datetime | str, after: datetime | str | None = None,
                 policy: Policy | None = None) -> Impact:
        """Active records whose validity ends in [after, before) — what an expiry is about to affect.
        With `policy`, only records it may read."""
        from .labels import _ts
        policy = self._constrain(policy)
        params = {"b": _ts(before), "a": _ts(after) if after else None}  # None: the database's now()
        acl = _acl_where(policy, "records", params) if policy is not None else []
        rows = self.conn.execute(
            f"""SELECT id, kind FROM records WHERE status = 'active' AND valid_to IS NOT NULL
                AND valid_to < %(b)s AND valid_to >= coalesce(%(a)s::timestamptz, now())
                {''.join(' AND ' + w for w in acl)} ORDER BY valid_to""",
            params).fetchall()
        return Impact("expiring", committed=False, records=[(r["id"], r["kind"]) for r in rows])

    def erase(
        self,
        *,
        uri: str | None = None,
        subject: str | None = None,
        reason: str,
        dry_run: bool = False,
        compact: bool = False,
        request_id: str | None = None,
        platform: str | None = None,
        reply: dict | None = None,
        settled_first: bool = False,
        promote_candidates: bool = False,
        by: str | None = None,
    ) -> "ErasureCertificate":
        """Erase a source (by `uri`) or everything about a data subject, and everything derived from it.

        Unlike retraction, erasure covers records in *any* status (a retracted record still holds the
        data) and physically removes content: payloads, metadata and vectors are deleted, leaving
        tombstones (id, kind, transform, content hash) so the erasure itself stays auditable and
        erased content can't be re-ingested. Subject identifiers are replaced by their SHA-256 hash.

        `compact=True` then rewrites the records, vectors and vector_store tables and their indexes (VACUUM FULL),
        so deleted bytes don't linger in table or HNSW index files. It takes an exclusive lock.
        Copies in WAL archives and backups are outside the database and must be handled separately.
        `request_id`, a DSR platform's request (roadmap M3-09), is kept in the certificate's scope as `dsr_request`;
        when a hold or a retention requirement keeps records, the request waits (`dsr_requests`, M3-34) with the
        `platform` and `reply` given, noted in the erasure's own transaction (AZ-3). With `settled_first` (the DSR
        target), an erasure by subject that finds, once it holds the locks, that one which ran meanwhile left nothing
        to erase raises `SubjectSettled` instead of writing an empty certificate (AY-18).

        An erasure by subject reaches the records whose subjects carry it: declared, inherited, or a detector's
        candidate promoted by a rule or a person (ADR-0032). With `promote_candidates`, the subject's proposed candidates
        are promoted first, in the same transaction (for the operator who has looked: `receipt pii candidates`), by
        `by` (the actor otherwise); the certificate's scope counts, under `candidates`, the rows removed with the
        records erased, the records an unpromoted candidate links to the subject, which the erasure didn't reach, and
        the rows kept for those with the subject as its keyed hash (`hashed`), so `receipt pii candidates --subject`
        and `receipt pii promote` still find them afterwards and a second erasure reaches them (BT-2).
        """
        _check_reason(reason)
        if (uri is None) == (subject is None):
            raise ReceiptError("give exactly one of uri or subject")
        if request_id is not None and not REQUEST_ID.match(request_id):
            raise ReceiptError("request_id: 1 to 128 letters, digits and . _ : -")
        if subject is not None:
            subject = fold_subject(subject)
        # By URI: the sources there, and anything derived from them. After a first erasure the source's
        # URI is only a hash, but records a legal hold kept still name it in their origins (audit F-3).
        # (`@>` rather than `= ANY`, so the GIN indexes on origins and subjects are used.)
        seed = ("SELECT id FROM records WHERE (kind = 'source' AND uri = %(v)s) OR origins @> ARRAY[%(v)s]::text[]"
                if uri is not None else "SELECT id FROM records WHERE subjects @> ARRAY[%(v)s]::text[] AND subjects <> '{}'")
        scope = {"uri": uri} if uri is not None else {"subject_hash": self.hasher.keyed(subject)}
        if request_id is not None:
            scope["dsr_request"] = request_id
        if subject is not None:
            self._require_codec("erasing a data subject (to destroy their key)")
        if promote_candidates:
            if subject is None or compact:
                raise ReceiptError("promote_candidates erases a data subject, and without compact (VACUUM can't run in "
                                   "the transaction both share)")
            # One transaction: a failure in either undoes both; the key destroyed as its last act (F2 B).
            with self._keys_destroyed_last(self.conn.transaction(force_rollback=dry_run)):
                promoted = self.promote_candidate(subject, reason=reason, by=by, missing_ok=True)["promoted"]
                scope["candidates"] = {"promoted": promoted}
                cert = self._erase(seed, {"v": subject}, scope, reason, dry_run, False, subject, platform, reply,
                                   settled_first)
        else:
            cert = self._erase(seed, {"v": uri if uri is not None else subject}, scope, reason, dry_run, compact, subject,
                               platform, reply, settled_first and subject is not None)
        return cert

    # -------------------------------------------------------------- personal-data detection (M4-16, ADR-0032)

    def subject_candidates(self, *, subject: str | None = None, prefix: str | None = None,
                           status: str | None = "proposed", limit: int = 500,
                           records: int = CANDIDATE_RECORDS, id: str | None = None,
                           since: datetime | str | None = None) -> list[dict]:
        """The data subjects detectors proposed (`receipt pii candidates`), grouped by subject and status, each with
        `count`, the records that carry it, and the first `records` of them (ID and URI, in plaintext: for the operator,
        as the right of access is; `records_truncated` when there are more: a role address on every ticket, BT-8).
        Only live records, or the one record `id` (a framework document, by the ID its adapter's warning names; CG-6);
        `status` None for every status. A subject erased already is listed as its keyed hash, and `subject` finds it by
        the identifier (BT-2). `since`: only the rows found since then (BZ-26: what the detector proposed this week)."""
        where, params = ["r.status <> 'erased'"], {"limit": limit, "records": max(records, 0)}
        if since is not None:
            from .labels import _ts
            where.append("c.found_at >= %(since)s")
            params["since"] = _ts(since)
        if subject is not None:
            folded = fold_subject(subject)
            where.append("c.subject = ANY(%(subject)s)")
            params["subject"] = [folded, *self.hasher.forms(folded)]
        if prefix is not None:  # a document record under a reference by the URIs it comes from (D.5)
            where.append("EXISTS (SELECT 1 FROM unnest(r.origins) o WHERE starts_with(o, %(prefix)s))")
            params["prefix"] = prefix
        if id is not None:
            where.append("r.id = %(id)s")
            params["id"] = id
        if status is not None:
            if status not in CANDIDATE_STATUSES:
                raise ReceiptError(f"status: one of {', '.join(CANDIDATE_STATUSES)}")
            where.append("c.status = %(status)s")
            params["status"] = status
        cond = " AND ".join(where)
        rows = self.conn.execute(
            f"""SELECT g.*, (SELECT coalesce(jsonb_agg(jsonb_build_object('id', x.id, 'uri', x.uri,
                                                       'record_status', x.status, 'decided_by', x.decided_by)
                                                       || CASE WHEN x.kind <> 'source' THEN jsonb_build_object(
                                                              'kind', x.kind, 'origins', x.origins, 'meta', x.meta)
                                                          ELSE '{{}}' END
                                                       ORDER BY x.uri, x.id), '[]')
                             FROM (SELECT r.id, coalesce(r.uri, r.origins[1]) AS uri, r.status, r.kind, r.origins,
                                          r.meta, c.decided_by
                                   FROM subject_candidates c JOIN records r ON r.id = c.record_id
                                   WHERE {cond} AND c.subject = g.subject AND c.status = g.status
                                   ORDER BY coalesce(r.uri, r.origins[1]), r.id LIMIT %(records)s) x) AS records
                FROM (SELECT c.subject, c.status, min(c.entity_type) AS entity_type, max(c.score) AS score,
                             count(*) AS count
                      FROM subject_candidates c JOIN records r ON r.id = c.record_id
                      WHERE {cond}
                      GROUP BY c.subject, c.status ORDER BY c.subject, c.status LIMIT %(limit)s) g""", params).fetchall()
        return [{"subject": r["subject"], "status": r["status"], "entity_type": r["entity_type"],
                 "score": r["score"], "count": r["count"], "records": r["records"],
                 "records_truncated": r["count"] > len(r["records"])} for r in rows]

    def promote_candidate(self, subject: str, *, reason: str, uri: str | None = None, prefix: str | None = None,
                          by: str | None = None, missing_ok: bool = False, id: str | None = None,
                          batch: int = PII_BATCH) -> dict:
        """Make a proposed candidate a data subject of the records that carry it (`receipt pii promote`), or of those at
        `uri` or under `prefix` (a document record under a reference by the URIs it comes from), or of the one record
        `id`: added to each record's `detected.subjects` (never its own labels, which a writer's relabel replaces), the
        rows marked `promoted` with `by` and the reason, and each relabelled with everything derived from it
        (Enterprise re-seals under the new set; approvals of answers built on them lapse, counted). `batch` records at a
        time, each batch its own transaction and `relabel` event, the subject as its keyed hash (BZ-24): a subject on
        200,000 records doesn't hold their locks for one long transaction, and a run stopped part-way is finished by
        running it again (the promoted ones counted as `already_promoted`). Inside a caller's transaction
        (`erase --promote-candidates`) the batches are that one transaction. The subject must be in the form erasure
        acts on (`labels.subject_form`, BY-5). No proposed candidate: an error, or a no-op that says so when it is
        promoted already (`missing_ok`: a no-op either way)."""
        _check_reason(reason)
        if (folded := subject_form(subject)) is None:
            raise ReceiptError("subject: not in the form erasure acts on (a kind and an identifier, e.g. "
                               "person:alice@example.com; no whitespace; not a group): a candidate stored so can be "
                               "dismissed, not promoted")
        subject = folded
        if sum(x is not None for x in (uri, prefix, id)) > 1:
            raise ReceiptError("promote takes a URI, a prefix or a record ID, one of them")
        # The rows as an erasure left them, the subject as its keyed hash (BT-2), match too. Candidates are on sources
        # and on document records under a reference (ADR-0032's amendment for M4-30, D.3), whose URIs are their origins.
        where, params = "", {"s": subject, "forms": [subject, *self.hasher.forms(subject)], "n": max(batch, 1)}
        if uri is not None:
            where, params["uri"] = "AND r.origins @> ARRAY[%(uri)s]::text[]", uri
        elif prefix is not None:
            where, params["prefix"] = "AND EXISTS (SELECT 1 FROM unnest(r.origins) o WHERE starts_with(o, %(prefix)s))", prefix
        elif id is not None:
            where, params["id"] = "AND r.id = %(id)s", id
        actor = by or self.actor or "unknown"
        already = self.conn.execute(
            f"""SELECT count(DISTINCT c.record_id) AS n FROM subject_candidates c JOIN records r ON r.id = c.record_id
                WHERE c.subject = ANY(%(forms)s) AND c.status = 'promoted' AND r.status <> 'erased' {where}""",
            params).fetchone()["n"]
        out = {"subject_hash": self.hasher.keyed(subject), "promoted": 0, "already_promoted": already, "records": 0,
               "approvals_lapsed": 0, "batches": 0}

        def update(row: dict) -> dict | None:
            det = dict(row["detected"] or {})
            if subject in (det.get("subjects") or ()):
                return None
            det["subjects"] = sorted({*(det.get("subjects") or ()), subject})
            det.setdefault("by", "pii")
            dismissed = det.get("dismissed") or {}
            if gone := set(dismissed.get("subjects") or {}) & set(self.hasher.forms(subject)):
                det["dismissed"] = {**dismissed, "subjects": {k: v for k, v in dismissed["subjects"].items()
                                                              if k not in gone}}
            return det
        after = ""
        while True:
            with self.conn.transaction():
                # The records, then what derives from them (`_redetect`), then their candidate rows: the order an
                # erasure takes them in, so a promotion and an erasure of one subject at once wait rather than deadlock
                # (BT-5), also over an answer built on a source that declares the subject and one where it is a
                # candidate (BT-9). The rows are read again under the records' locks: a dismissal or a promotion of
                # them waits for those, and an erasure's rewrite to the hash in between is matched by the forms.
                locked = [r["id"] for r in self.conn.execute(
                    f"""SELECT r.id FROM records r WHERE r.status <> 'erased' AND r.id > %(after)s {where}
                        AND r.id IN (SELECT record_id FROM subject_candidates
                                     WHERE subject = ANY(%(forms)s) AND status = 'proposed')
                        ORDER BY r.id LIMIT %(n)s FOR UPDATE""", {**params, "after": after})]
                if not locked:
                    break
                ids = [r["record_id"] for r in self.conn.execute(
                    """SELECT DISTINCT record_id FROM subject_candidates WHERE record_id = ANY(%(ids)s)
                       AND subject = ANY(%(forms)s) AND status = 'proposed' ORDER BY record_id""",
                    {**params, "ids": locked})]
                if ids:
                    done = self._redetect(ids, update, reason, change="promote", by=actor,
                                          detected=_loggable_detected({"subjects": [subject]}, self.hasher))
                    # A promoted row names the subject in plaintext again, as the record's `detected.subjects` now does:
                    # one row a record, the plaintext one kept where an erasure's hashed row sits beside it.
                    self.conn.execute("""DELETE FROM subject_candidates c WHERE c.record_id = ANY(%(ids)s)
                                             AND c.subject = ANY(%(forms)s) AND c.subject <> %(s)s AND EXISTS (
                                                 SELECT 1 FROM subject_candidates p WHERE p.record_id = c.record_id
                                                 AND p.subject = %(s)s)""", {**params, "ids": ids})
                    self.conn.execute("""UPDATE subject_candidates SET subject = %(s)s, status = 'promoted',
                                                decided_by = %(by)s, decided_at = now(), reason = %(reason)s
                                         WHERE subject = ANY(%(forms)s) AND record_id = ANY(%(ids)s)""",
                                      {**params, "ids": ids, "by": actor, "reason": reason})
                    out["promoted"] += len(ids)
                    out["records"] += (done or {}).get("records", 0)
                    out["approvals_lapsed"] += (done or {}).get("approvals_lapsed", 0)
                    out["batches"] += 1
            after = locked[-1]
            if ids and (m := _metrics_mod()) is not None:
                m.observe_candidate("promoted", len(ids))
        if not out["promoted"] and not already and not missing_ok:
            raise NotFoundError("no proposed candidate for that subject" + (" there" if where else "")
                                + " (receipt pii candidates lists them)")
        return out

    def dismiss_detection(self, uri: str | None = None, *, reason: str, subject: str | None = None,
                          label: str | None = None, by: str | None = None, id: str | None = None,
                          prefix: str | None = None, everywhere: bool = False, batch: int = PII_BATCH) -> dict:
        """Clear what a detector raised on the sources at `uri`, on the one record `id` (a document record under a
        reference, ADR-0032's amendment for M4-30, D.5), on every record under `prefix` (a document record by the URIs
        it comes from), or, for a `subject` and `everywhere`, wherever it is a candidate or a detected subject
        (`receipt pii dismiss`, BZ-10; asked for by name, never the default of an omitted target, CH-4): `label="pii"` its `pii`, or a `subject` it proposed or that was promoted (its
        candidate row `dismissed`). The audited loosening ADR-0005 provides for: recorded on the record
        (`detected.dismissed`, the subject by its keyed hash) so a rescan doesn't raise it again, relabelled with
        everything derived from it, `batch` records a transaction and a `relabel` event (BZ-24). A caller's own `pii`
        or declared subject is never touched: the effective labels fall back to the declaration."""
        _check_reason(reason)
        if (subject is None) == (label is None) or label not in (None, "pii"):
            raise ReceiptError("dismiss a subject or the pii label, one of them")
        if sum(x is not None for x in (uri, prefix, id)) + everywhere != 1 or (everywhere and subject is None):
            raise ReceiptError("dismiss takes a URI, a prefix or a record ID, one of them, or a subject everywhere")
        subject = fold_subject(subject) if subject is not None else None
        actor = by or self.actor or "unknown"
        stamp = {"by": actor, "at": self.now().isoformat(), "reason": reason}
        forms = [subject, *self.hasher.forms(subject)] if subject is not None else []
        params: dict = {"s": subject, "forms": forms, "n": max(batch, 1)}
        if uri is not None:
            target, params["uri"] = "r.kind = 'source' AND r.uri = %(uri)s", uri
        elif id is not None:
            target, params["id"] = "r.id = %(id)s", id
        elif prefix is not None:
            target, params["prefix"] = "EXISTS (SELECT 1 FROM unnest(r.origins) o WHERE starts_with(o, %(prefix)s))", prefix
        else:
            target = "TRUE"
        if uri is not None or id is not None:
            if self.conn.execute(f"SELECT 1 FROM records r WHERE r.status <> 'erased' AND {target} LIMIT 1",
                                 params).fetchone() is None:
                raise NotFoundError(f"no source at {uri!r}" if uri is not None else f"no record {id}")
        # Only the records with something to dismiss are visited: a prefix or a subject over 50,000 records reads those.
        has = ("""(r.id IN (SELECT record_id FROM subject_candidates WHERE subject = ANY(%(forms)s)
                            AND status <> 'dismissed')
                   OR (r.subjects @> ARRAY[%(s)s]::text[] AND r.subjects <> '{}' AND r.detected -> 'subjects' ? %(s)s))"""
               if subject is not None else "(r.detected ->> 'pii')::boolean IS TRUE")

        def update(row: dict) -> dict | None:
            det = dict(row["detected"] or {})
            dismissed = dict(det.get("dismissed") or {})
            if label == "pii":
                if not det.pop("pii", False):
                    return None
                dismissed["pii"] = stamp
            else:
                if subject not in (det.get("subjects") or ()) and row["id"] not in rows:
                    return None
                det["subjects"] = [s for s in det.get("subjects") or () if s != subject]
                if not det["subjects"]:
                    del det["subjects"]
                dismissed["subjects"] = {**(dismissed.get("subjects") or {}), self.hasher.keyed(subject): stamp}
            det["dismissed"] = dismissed
            return det
        out = {"dismissed": label or "subject", "records": 0, "candidates": 0, "batches": 0}
        after, rows = "", set()
        while True:
            with self.conn.transaction():
                # The records, then what derives from them (`_redetect`), then their candidate rows, as a promotion and
                # an erasure take them (BT-9).
                ids = [r["id"] for r in self.conn.execute(
                    f"""SELECT r.id FROM records r WHERE r.status <> 'erased' AND r.id > %(after)s AND {target}
                        AND {has} ORDER BY r.id LIMIT %(n)s FOR UPDATE""", {**params, "after": after})]
                if not ids:
                    break
                rows = {r["record_id"] for r in self.conn.execute(
                    """SELECT DISTINCT record_id FROM subject_candidates
                       WHERE subject = ANY(%s) AND record_id = ANY(%s) AND status <> 'dismissed'""",
                    (forms, ids))} if subject is not None else set()
                done = self._redetect(ids, update, reason, change="dismiss", by=actor,
                                      detected=({"pii": False} if label else
                                                {"subjects": [self.hasher.keyed(subject)], "dismissed": True}))
                n = self.conn.execute(
                    """UPDATE subject_candidates SET status = 'dismissed', decided_by = %s, decided_at = now(), reason = %s
                       WHERE subject = ANY(%s) AND record_id = ANY(%s) AND status <> 'dismissed'""",
                    (actor, reason, forms, ids)).rowcount if rows else 0
                out["records"] += (done or {}).get("records", 0)
                out["candidates"] += n
                out["batches"] += bool(done or n)
            after = ids[-1]
            if n and (m := _metrics_mod()) is not None:
                m.observe_candidate("dismissed", n)
        if not out["batches"]:
            raise NotFoundError("nothing a detector raised there to dismiss" + ("" if label else " for that subject"))
        if subject is not None:
            out["hint"] = f"to stop counting {subject.partition(':')[2]} everywhere, add it to RECEIPTDB_PII_ALLOW_FILE"
        return out

    def pii_scan(self, *, prefix: str | None = None, since: datetime | str | None = None, limit: int | None = None,
                 dry_run: bool = False, batch: int = 100, rescan: bool = False) -> dict:
        """Run the personal-data detector over stored active sources it hasn't analysed (`receipt pii scan`, ADR-0032
        point 8): how a deployment that turns it on reaches what it holds. Then over the active document records under
        references it hasn't analysed (a framework adapter's documents, the amendment for M4-30, D.5), each the join of
        its active chunks. Each one's raise is a relabel (approvals of answers built on it lapse, counted); one a scanner
        holds is the rescreen's, not this; an error leaves it for the next run. One transaction a record, paged by ID: a
        run stopped part-way resumes where it was (the analysed ones keep a verdict). `dry_run` analyses and counts,
        writing nothing.

        `rescan` (BZ-10) analyses instead the records a detector raised on, again, under the lists and thresholds in
        force now, and replaces what the detectors found with what they find now (`_rescan_stored`): an allow-list entry
        added after a scan clears the `pii` it raised and the candidates and rule-promoted subjects it proposed, with one
        command. What a person decided stands: a promotion by hand, a dismissal. A run stopped part-way is resumed by
        running it again (it re-analyses from the start, changing nothing where nothing changed)."""
        detectors = self._detectors()
        if not detectors:
            raise ReceiptError("no personal-data detector is configured (RECEIPTDB_SCAN=pii)")
        names = [scanners_mod.as_scanner(d).name for d in detectors]
        params: dict = {"names": names}
        # A record is analysed when every detector has a `raised` or `passed` on it, or exempts it; the scan runs the
        # ones that haven't (CH-7: one detector's `passed` beside another's outage doesn't mark it analysed by both).
        lacking = """NOT EXISTS (SELECT 1 FROM scan_verdicts v WHERE v.record_id = r.id
                                 AND v.scanner = %(name{i})s AND v.outcome IN ('raised', 'passed'))"""
        need: dict[str, list[str]] = {"uri": [], "origins": []}
        for i, d in enumerate(detectors):
            params[f"name{i}"] = names[i]
            params[f"exempt{i}"] = list(getattr(scanners_mod.as_scanner(d), "exempt_prefixes", ()))
            for k in need:
                need[k].append(f"({lacking.format(i=i)} AND NOT EXISTS (SELECT 1 FROM unnest(%(exempt{i})s::text[]) p"
                               + (" WHERE starts_with(r.uri, p))" if k == "uri" else
                                  ", unnest(r.origins) o WHERE starts_with(o, p))") + ")")
        analysed = {k: "(" + " OR ".join(v) + ")" for k, v in need.items()}
        if rescan:
            analysed = dict.fromkeys(need, """EXISTS (SELECT 1 FROM scan_verdicts v WHERE v.record_id = r.id
                                              AND v.scanner = ANY(%(names)s) AND v.outcome = 'raised')""")
        done = """ARRAY(SELECT v.scanner FROM scan_verdicts v WHERE v.record_id = r.id AND v.scanner = ANY(%(names)s)
                        AND v.outcome IN ('raised', 'passed')) AS done"""
        sources = ["kind = 'source'", "status = 'active'", "payload <> 'ref:' || uri", "id > %(after)s", analysed["uri"]]
        # A document record: a part, or a reference (sealed, it is told apart from a source with text after the read),
        # with active chunks.
        documents = ["r.kind IN ('part', 'source')", "r.status = 'active'", "r.id > %(after)s", analysed["origins"],
                     "(r.kind = 'part' OR r.payload = 'ref:' || r.uri OR starts_with(r.payload, 'ref:' || r.uri || '@')"
                     " OR starts_with(r.payload, %(sealed)s))",
                     """EXISTS (SELECT 1 FROM edges e JOIN records c ON c.id = e.child
                                WHERE e.parent = r.id AND c.kind = 'chunk' AND c.status = 'active')"""]
        params["sealed"] = SEALED_PREFIX
        # A prefix every detector exempts is never analysed: not selected, so not rewritten each run (BT-3).
        exempt = set.intersection(*(set(getattr(scanners_mod.as_scanner(d), "exempt_prefixes", ())) for d in detectors))
        if exempt:
            sources.append("NOT EXISTS (SELECT 1 FROM unnest(%(exempt)s::text[]) p WHERE starts_with(uri, p))")
            documents.append("NOT EXISTS (SELECT 1 FROM unnest(%(exempt)s::text[]) p, unnest(r.origins) o "
                             "WHERE starts_with(o, p))")
            params["exempt"] = sorted(exempt)
        if prefix is not None:
            sources.append("starts_with(uri, %(prefix)s)")
            documents.append("EXISTS (SELECT 1 FROM unnest(r.origins) o WHERE starts_with(o, %(prefix)s))")
            params["prefix"] = prefix
        if since is not None:
            from .labels import _ts
            sources.append("created_at >= %(since)s")
            documents.append("r.created_at >= %(since)s")
            params["since"] = _ts(since)
        out = Counter(scanned=0, skipped=0, raised=0, candidates=0, relabelled=0, approvals_lapsed=0, errors=0,
                      unreadable=0, **({"cleared": 0, "candidates_removed": 0, "rule_changed": 0} if rescan else {}))

        def analyse(rid: str, text: str, uri: str, labels: dict | None, done: list[str]) -> None:
            run = detectors if rescan else [d for d in detectors if scanners_mod.as_scanner(d).name not in done]
            _, verdicts = self._screen(text, uri, labels, scanners=run, on_error="allow", pii_on_error="allow")
            if all(v["outcome"] == "skipped" for v in verdicts):
                out["skipped"] += 1  # its egress labels keep it from the detector: nothing to write, tried again
                return
            out["scanned"] += 1
            raised, candidates = scanners_mod.detections(verdicts)
            error = any(v["outcome"] == "error" for v in verdicts)
            out["errors"] += error
            out["raised"] += bool(raised)
            out["candidates"] += len(candidates)
            if dry_run or not (kept := scanners_mod.kept_when_rescanned(verdicts)) or (rescan and error):
                return  # an outage writes nothing: the record stays as it was, for the next run (in a rescan, any
                # detector's: what the others find now would replace what the one down found, CH-3)
            with self.conn.transaction():
                still = self.conn.execute("SELECT status FROM records WHERE id = %s FOR UPDATE", (rid,)).fetchone()
                if still is None or still["status"] != "active":
                    return
                self._replace_verdicts(rid, kept)
                if rescan:
                    done, rows, cleared = self._rescan_stored(rid, verdicts)
                    out["candidates_removed"] += rows["removed"]
                    out["rule_changed"] += rows["rule_changed"]
                    out["cleared"] += cleared
                else:
                    done = self._detect_stored(rid, verdicts)
                if done is not None:
                    out["relabelled"] += done["records"]
                    out["approvals_lapsed"] += done["approvals_lapsed"]

        after = ""
        while limit is None or out["scanned"] < limit:
            n = batch if limit is None else min(batch, limit - out["scanned"])
            rows = self.conn.execute(f"""SELECT id, uri, payload, own_labels, {done} FROM records r
                                         WHERE {' AND '.join(sources)}
                                         ORDER BY id LIMIT %(n)s""", {**params, "after": after, "n": n}).fetchall()
            if not rows:
                break
            after = rows[-1]["id"]
            for r in rows:
                text = self._open(r["payload"])
                if self._unopened(r["payload"], text):
                    out["unreadable"] += 1  # crypto-shredding without the master key here
                    continue
                if self._is_reference(r["uri"], r["payload"]):
                    continue  # a sealed reference: its text is its chunks', analysed below
                analyse(r["id"], text, r["uri"], r["own_labels"], r["done"])
        after = ""
        while limit is None or out["scanned"] < limit:
            n = batch if limit is None else min(batch, limit - out["scanned"])
            dones = {r["id"]: r["done"] for r in self.conn.execute(
                f"SELECT r.id, {done} FROM records r WHERE {' AND '.join(documents)} ORDER BY r.id LIMIT %(n)s",
                {**params, "after": after, "n": n})}
            if not dones:
                break
            ids = list(dones)
            after = ids[-1]
            texts = self._document_texts(ids, ("active",))
            for rid in ids:
                root = self._document_root(rid)
                if root is None or texts[rid] == []:
                    continue  # a source with text (sealed), or a part of one: the first pass's
                if texts[rid] is None:
                    out["unreadable"] += 1
                    continue
                analyse(rid, "\n\n".join(texts[rid]), *root, dones[rid])
        return {"committed": not dry_run, **out}

    def holds_subject(self, subject: str) -> bool:
        """Whether any record still names the data subject, or a detector proposed them on one nobody has promoted or
        dismissed (`unreached_candidates`, BY-4): false for one never stored or already erased (an erasure replaces the
        identifier with its hash) with no such candidate. The DSR target's 204 (roadmap M3-09), so it is never sent
        while records a detector linked to the subject keep their text."""
        return self.conn.execute("SELECT 1 FROM records WHERE subjects @> ARRAY[%s]::text[] AND subjects <> '{}' LIMIT 1",
                                 (fold_subject(subject),)).fetchone() is not None or self.unreached_candidates(subject) > 0

    def owes_subject(self, subject: str) -> bool:
        """Whether an erasure of the data subject was held back and is still owed: a row of theirs in `held_erasures`,
        though another erasure may have erased its record since (M5-25, decision 87 (b)). Their key isn't destroyed
        until it completes, so the DSR target runs the erasure (which completes it) rather than answering 204 (FF-1)."""
        return self.conn.execute("SELECT 1 FROM held_erasures WHERE subject = %s LIMIT 1",
                                 (fold_subject(subject),)).fetchone() is not None

    def unreached_candidates(self, subject: str) -> int:
        """The live records where a detector proposed the data subject and nobody promoted or dismissed it, which an
        erasure by the subject doesn't reach (ADR-0032 point 4 as amended, BT-2): the subject in plaintext, or as the keyed
        hash an earlier erasure left it in. `receipt pii candidates --subject` lists them."""
        subject = fold_subject(subject)
        return self.conn.execute(
            """SELECT count(DISTINCT c.record_id) AS n FROM subject_candidates c JOIN records r ON r.id = c.record_id
               WHERE c.subject = ANY(%s) AND c.status = 'proposed' AND r.status <> 'erased'""",
            ([subject, *self.hasher.forms(subject)],)).fetchone()["n"]

    def subject_access(self, subject: str, limit: int = 500, after: str | None = None) -> list[dict]:
        """What the ledger holds about a data subject (the right of access, GDPR Art. 15; roadmap M3-09): every record
        that names them, in any status but erased, oldest first, `limit` at a time (page with `after` = the last ID
        of the previous page). Content is opened; the policy's access checks don't apply (the caller is the operator
        answering the subject). In the subject's form (ADR-0019): no other subject's identifier, no reader or
        principal, and an answer's asker only when it is the subject. What ReceiptDB writes into `meta` is brought to that
        form: an approval (`approval`: the approver, the reviewer's note) is left out, a memory's `user_id` stays only for that user, and a LangGraph item's URI and namespace
        are left out when the URI is hashed above. The keys a writer sets are returned as stored, so what a writer puts
        there is the subject's to read. A record whose sealed content can't be opened now is still listed, its
        `content` empty and `unavailable` saying why (M5-53)."""
        subject = fold_subject(subject)
        params: dict = {"s": subject, "limit": limit}
        page = ""
        if after is not None:
            # A cursor that names no record about the subject would page to nothing, which a platform reads as the
            # end of the export (AY-18): refused instead. One erased since the last page no longer names them.
            if self.conn.execute("SELECT 1 FROM records WHERE id = %s AND subjects @> ARRAY[%s]::text[] AND subjects <> '{}'",
                                 (after, subject)).fetchone() is None:
                raise ReceiptError(f"after: no record about the subject has the ID {after[:80]!r} (an erasure since "
                                   "the last page, or a mangled cursor): start again without it")
            page = "AND (created_at, id) > (SELECT created_at, id FROM records WHERE id = %(after)s)"
            params["after"] = after
        rows = self.conn.execute(
            f"""SELECT {RECORDS} FROM records WHERE subjects @> ARRAY[%(s)s]::text[] AND subjects <> '{{}}' AND status <> 'erased'
                {page} ORDER BY created_at, id LIMIT %(limit)s""", params).fetchall()
        lg = lambda r: ((r.get("meta") or {}).get("langgraph") or {}) if isinstance(r.get("meta"), dict) else {}  # noqa: E731
        uris = {u for r in rows for u in (r["uri"], *r["origins"], lg(r).get("uri")) if u and not Hasher.is_hashed(u)}
        others = {o["uri"] for o in self.conn.execute(  # a URI that may identify someone else: its hash, as the log keeps it
            """SELECT DISTINCT uri FROM records WHERE kind = 'source' AND uri = ANY(%s)
               AND EXISTS (SELECT 1 FROM unnest(subjects) s WHERE s <> %s)""", (list(uris), subject)).fetchall()}
        shown = lambda u: self.hasher.keyed(u) if u in others else u  # noqa: E731
        out = []
        for r in rows:
            stored, stored_meta = r["payload"], dict(r["meta"]) if isinstance(r.get("meta"), dict) else {}
            r = self._open_row(r)
            meta = dict(r["meta"]) if isinstance(r.get("meta"), dict) else {}
            content = r["payload"]
            # Content that can't be opened now (a key the key store doesn't hold, a value that doesn't decrypt) is not
            # the subject's: the record is listed, so they see it exists, with an empty `content` and why in
            # `unavailable`, never the marker (M5-53). A sealed `meta` field that can't be opened is left out.
            unopened = []
            if self._unopened(stored, content):
                unopened.append(content)
                content = ""
            for k in SEALED_META_KEYS:
                if self._unopened(stored_meta.get(k), meta.get(k)):
                    unopened.append(meta.pop(k))
            meta.pop("approval", None)  # the approver and the reviewer's note: staff, not the subject's data (AV-3)
            if "user_id" in meta and fold_subject(user_principal(str(meta["user_id"]))) != subject:
                meta.pop("user_id")  # a memory's user (ReceiptMemory.plan) is another subject's identifier unless it is this one (AX-1)
            if isinstance(meta.get("langgraph"), dict) and meta["langgraph"].get("uri") in others:
                meta["langgraph"] = {k: v for k, v in meta["langgraph"].items() if k in ("store", "path")}  # AX-2: the item's URI and namespace
            if "asked_by" in meta and asker_subject(meta["asked_by"]) != subject:
                # Someone else asked: the subject's form names no third party, nor does an answer's text
                # ("<asker> asked: ..." as record_answer writes it).
                asker = str(meta.pop("asked_by"))
                if r["kind"] == "answer" and isinstance(content, str) and content.startswith(f"{asker} asked: "):
                    content = content[len(asker) + 1:]
            out.append({
                "id": r["id"], "kind": r["kind"], "status": r["status"], "created_at": r["created_at"].isoformat(),
                "uri": shown(r["uri"]), "content": content, "transform": r["transform"],
                "origins": [shown(o) for o in r["origins"]],
                "meta": meta,
                "labels": {"trust": TRUST_NAMES[r["trust"]], "license": r["license"], "pii": r["pii"],
                           "ai_generated": r["ai_generated"], "unknown_provenance": r["unknown_provenance"],
                           "valid_from": r["valid_from"].isoformat() if r["valid_from"] else None,
                           "valid_to": r["valid_to"].isoformat() if r["valid_to"] else None},
                **({"unavailable": UNOPENED_REASONS[unopened[0]]} if unopened else {}),
            })
        return out

    def apply_retention(self, kind: str, older_than_days: int, reason: str | None = None,
                        dry_run: bool = False) -> "ErasureCertificate":
        """Erase records of `kind` (e.g. "answer") created more than `older_than_days` ago, and their derivatives.

        Content is removed and tombstones kept, like `erase`. Use it to enforce storage limits, e.g.
        keep answer receipts for at least the AI Act's six months, then remove their content.
        """
        _check_reason(reason)
        if older_than_days < 0:
            raise ReceiptError("older_than_days must be >= 0")
        seed = "SELECT id FROM records WHERE kind = %(kind)s AND created_at < now() - make_interval(days => %(days)s)"
        return self._erase(seed, {"kind": kind, "days": older_than_days},
                           {"retention": {"kind": kind, "older_than_days": older_than_days}},
                           reason or f"retention: {kind} older than {older_than_days} days", dry_run, False)

    def place_retention_requirement(self, kind: str, keep_days: int, *, authority: str, reason: str,
                                    created_by: str | None = None) -> dict:
        """Keep records of `kind` for at least `keep_days` from their creation (ADR-0026): an erasure or retention that
        reaches one sooner keeps it as a legal hold would (status `held`, listed in the certificate with `authority`
        and the date), and `complete_deferred_erasures` erases it once nothing keeps it. Never edited: retire it and
        place another."""
        _check_reason(reason)
        _check_reason(authority)  # kept in the log for good and handed to data subjects (ADR-0019): names no one
        if not kind or not authority or not reason:
            raise ReceiptError("a retention requirement needs a kind, an authority and a reason")
        if kind not in RECORD_KINDS:
            raise ReceiptError(f"{kind!r} is not a record kind (retention requirements take one of: "
                               f"{', '.join(RECORD_KINDS)})")
        if not isinstance(keep_days, int) or isinstance(keep_days, bool) or keep_days <= 0:
            raise ReceiptError("keep_days must be a whole number of days, at least 1")
        rid = "ret_" + os.urandom(8).hex()
        with self.conn.transaction():
            self.conn.execute("""INSERT INTO retention_requirements (id, kind, keep_days, authority, reason, created_by)
                                 VALUES (%s, %s, %s, %s, %s, %s)""", (rid, kind, keep_days, authority, reason, created_by))
            self._log("retention_requirement", None, requirement=rid, kind=kind, keep_days=keep_days,
                      authority=authority, reason=reason, created_by=created_by)
        return self.retention_requirement(rid)

    def retire_retention_requirement(self, requirement_id: str, reason: str, retired_by: str | None = None) -> dict:
        """Retire a requirement. What it kept is erased at the next `complete_deferred_erasures`, unless another
        requirement or a hold still keeps it."""
        _check_reason(reason)
        with self.conn.transaction():
            row = self.conn.execute(
                """UPDATE retention_requirements SET retired_at = now(), retired_by = %s, retire_reason = %s
                   WHERE id = %s AND retired_at IS NULL RETURNING id, kind""", (retired_by, reason, requirement_id)).fetchone()
            if row is None:
                if self.conn.execute("SELECT 1 FROM retention_requirements WHERE id = %s", (requirement_id,)).fetchone():
                    raise ReceiptError(f"retention requirement {requirement_id} is already retired")
                raise NotFoundError(requirement_id)
            self._log("retention_requirement_retired", None, requirement=requirement_id, kind=row["kind"], reason=reason,
                      retired_by=retired_by)
        return self.retention_requirement(requirement_id)

    def retention_requirement(self, requirement_id: str) -> dict:
        found = self.retention_requirements(include_retired=True, ids=[requirement_id])
        if not found:
            raise NotFoundError(requirement_id)
        return found[0]

    def retention_requirements(self, include_retired: bool = False, ids: list[str] | None = None) -> list[dict]:
        """Retention requirements, newest first, each with how many records it keeps out of erasure now (`held`) and
        `records`, how many records of its kind exist (0 is worth a look: a kind nothing has been written as)."""
        where = ["TRUE"] + (["q.retired_at IS NULL"] if not include_retired else []) + (["q.id = ANY(%(ids)s)"] if ids else [])
        rows = self.conn.execute(
            f"""SELECT {columns("retention_requirements", "q")}, CASE WHEN q.retired_at IS NOT NULL THEN 0 ELSE (
                       SELECT count(*) FROM records r WHERE r.status = 'held' AND r.kind = q.kind
                       AND r.created_at + make_interval(days => q.keep_days) > now()) END AS held,
                       (SELECT count(*) FROM records r WHERE r.kind = q.kind) AS records
                FROM retention_requirements q WHERE {' AND '.join(where)} ORDER BY q.created_at DESC, q.id""",
            {"ids": ids}).fetchall()
        return [{k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in r.items()} for r in rows]

    def complete_deferred_erasures(self, dry_run: bool = False, batch: int | None = None,
                                   ids: list[str] | None = None, subjects: list[str] | None = None,
                                   busy_raises: bool = False) -> list["ErasureCertificate"]:
        """Complete every erasure a hold or a retention requirement deferred, for the records nothing keeps now (a
        requirement's period ended, or it was retired, and no unreleased hold covers them): certificates with scope
        `after_retention`, one per erasure they came from and `batch` held records (a completion by subject also reaches the records about them written since, as a re-run of the erasure would, so its transaction can erase more, FF-3). `receipt retention` runs it first on
        every run. Each batch is its own transaction, committed before the next (AY-8): a run cut short (the server's
        cascade ceiling, a crash) keeps what it completed, and holds and requirements wait for one batch, not the run.
        An erasure that can't complete (completing one by subject without the master key, a key store's error) stays
        deferred and the others still complete; the run then raises DeferredErasureError, which carries both.
        Needs a connection of its own, outside any transaction (a request behind a transaction pooler is one: the
        server's route takes a direct connection for it, BH-1). `ids`: only the held erasures on those records, and
        `subjects`: of those, only the rows of these subjects, or the subject-less rows when it is empty (a replay's of
        the erasure it replays, `replay._complete_owed`: another subject's row on the same record is that subject's
        completion, which the retention run makes). `busy_raises`: a large cascade that finds no slot
        (CascadeBusyError) is raised, its batch rolled back, instead of left deferred for the next run, so a replay
        exits 75 (run it again) rather than 1. The batches before it stay committed: the error carries their
        certificates (`completed`), and a run after it completes the rest."""
        # A batch bounds the held records it completes; a completion by subject also reaches what a re-run of the erasure
        # would (records about them written since, decision 87 (a)), so its transaction can erase more than `batch` (FF-3).
        batch = batch or COMPLETION_BATCH
        certs: list = []
        failed: list[dict] = []
        due = list(self._due_held_erasures(ids, subjects).items())
        other = False  # a failure that isn't the key store's
        for n, ((why, _subject, scope), ids) in enumerate(due):
            for start in range(0, len(ids), batch):
                try:
                    # The batch is re-read under the locks; its keys destroyed as its last act (F2 B).
                    with self._keys_destroyed_last(self.conn.transaction(force_rollback=dry_run)):
                        done = self._complete_held_erasures({"after_retention": True}, dry_run, ids[start:start + batch],
                                                            subjects)
                except Exception as e:  # noqa: BLE001 - this erasure stays deferred; the others still complete
                    if busy_raises and isinstance(e, CascadeBusyError):
                        e.completed = [] if dry_run else list(certs)  # the batches before it are committed
                        raise
                    if pooling.lost(e, self.conn):
                        raise  # no database: nothing else can complete either (a deadlock is the batch's, EA-3)
                    left = self.conn.execute(  # what the committed batches' cascades reached is erased already (BH-3)
                        "SELECT count(*) AS n FROM records WHERE id = ANY(%s) AND status = 'held'", (ids[start:],)).fetchone()["n"]
                    failed.append({"reason": why, "scope": self._logged_scope(json.loads(scope)),
                                   "records": left, "error": str(e) or type(e).__name__})
                    if isinstance(e, KeyStoreUnavailableError):
                        # The key store didn't answer: one wait for the run, not one per erasure under the holds lock
                        # (F7): the rest are listed, not tried, for the next run.
                        for (rwhy, _s, rscope), rids in due[n + 1:]:
                            held = self.conn.execute("SELECT count(*) AS n FROM records WHERE id = ANY(%s) AND "
                                                     "status = 'held'", (rids,)).fetchone()["n"]
                            failed.append({"reason": rwhy, "scope": self._logged_scope(json.loads(rscope)),
                                           "records": held, "error": "not tried: " + str(e)})
                        raise DeferredErasureError(certs, failed, key_store_unavailable=not other) from e
                    other = True
                    break  # its later batches would fail alike
                certs += done
        if failed:
            raise DeferredErasureError(certs, failed)
        return certs

    # A DSR platform's request whose erasure was deferred (roadmap M3-34): open while a held record names its subject or
    # was held back from its erasure. The platform is told it is done only once nothing is (`dsr_requests`).
    def defer_dsr_request(self, request_id: str, subject: str, platform: str | None = None,
                          reply: dict | None = None) -> None:
        """Note that the erasure for DSR request `request_id` left records about `subject` held, so the platform waits:
        `platform` and `reply` (what telling it the outcome needs, Transcend's nonce) are kept when given. An erasure
        with a `request_id` that holds anything back notes it itself; a request seen again while it waits keeps its
        row, and one that had completed is open again, unless nothing about the subject is held any more (a retry
        that read the records as held while their release completed the request: complete it stays, AZ-2)."""
        if not REQUEST_ID.match(request_id):
            raise ReceiptError("request_id: 1 to 128 letters, digits and . _ : -")
        self.conn.execute(
            """INSERT INTO dsr_requests (request_id, subject, platform, reply) VALUES (%(r)s, %(s)s, %(p)s, %(reply)s)
               ON CONFLICT (request_id) DO UPDATE SET
                   subject = EXCLUDED.subject,
                   platform = coalesce(EXCLUDED.platform, dsr_requests.platform),
                   reply = CASE WHEN EXCLUDED.reply = '{}' THEN dsr_requests.reply ELSE EXCLUDED.reply END,
                   deferred_at = CASE WHEN dsr_requests.completed_at IS NULL THEN dsr_requests.deferred_at ELSE now() END,
                   notified_at = CASE WHEN dsr_requests.completed_at IS NULL THEN dsr_requests.notified_at END,
                   completed_at = NULL, reported_at = NULL""",
            {"r": request_id, "s": fold_subject(subject), "p": platform, "reply": json.dumps(reply or {})})
        self._settle_dsr_requests([request_id])

    def refresh_dsr_reply(self, request_id: str, reply: dict) -> None:
        """A platform's job seen again for a request this ledger noted: keep its `reply` (Transcend's nonce), the one
        the platform will answer, until the request is reported. A ledger with nothing left to erase sees a retry
        too, when another ledger's part of the request failed (M4-11)."""
        self.conn.execute("UPDATE dsr_requests SET reply = %s WHERE request_id = %s AND reported_at IS NULL",
                          (json.dumps(reply), request_id))

    def _settle_dsr_requests(self, ids: list[str] | None = None) -> None:
        """In an erasure's transaction: the open DSR requests (`ids`, or all) nothing is held for any more are complete,
        and keep only their subject's keyed hash, as a released hold does."""
        open_ = self.conn.execute(
            "SELECT request_id, subject FROM dsr_requests WHERE completed_at IS NULL AND (%(ids)s::text[] IS NULL "
            "OR request_id = ANY(%(ids)s))", {"ids": ids}).fetchall()
        if not open_:
            return
        still = {r["request_id"] for r in self.conn.execute(
            DSR_HELD_SQL, {"ids": [r["request_id"] for r in open_]})}
        # A row of the request's subject left on a record another erasure erased: their own completion, and the key's
        # destruction with it, are still to come, and the request settles with them (FE-7).
        owed = {r["subject"] for r in self.conn.execute(
            "SELECT DISTINCT subject FROM held_erasures WHERE subject = ANY(%s)", ([r["subject"] for r in open_],))}
        still |= {r["request_id"] for r in open_ if r["subject"] in owed}
        for r in open_:
            if r["request_id"] not in still:
                self.conn.execute("UPDATE dsr_requests SET completed_at = now(), subject = %s WHERE request_id = %s",
                                  (r["subject"] if Hasher.is_hashed(r["subject"]) else self.hasher.keyed(r["subject"]),
                                   r["request_id"]))

    def _deferral(self, rows: list[dict]) -> dict:
        """What keeps `rows` (held records, with their `holds` and `retained`): how many, the holds and the retention
        requirements (each with the latest date it keeps one until), and how many nothing keeps now (`due`: the next
        `receipt retention` run erases them)."""
        holds = {h["id"]: h for h in self.conn.execute(
            "SELECT id, matter FROM holds WHERE id = ANY(%s) ORDER BY id",
            (sorted({h for r in rows for h in r["holds"]}),)).fetchall()}
        reqs = self._requirements([q for r in rows for q in r["retained"]])
        retention: dict = {}
        for r in rows:
            for q in r["retained"]:
                until = _until(reqs[q], r)
                if q not in retention or until > retention[q]["until"]:
                    retention[q] = {"id": q, "authority": reqs[q]["authority"], "until": until}
        return {"records": len(rows), "holds": list(holds.values()), "retention": list(retention.values()),
                "due": sum(1 for r in rows if not r["holds"] and not r["retained"])}

    def deferred_subject(self, subject: str) -> dict | None:
        """When everything that still names a data subject is held (an earlier erasure was deferred, and nothing about
        them has been written since): what keeps it, as `_deferral` gives it, with the subject's keyed hash. None when
        there is something to erase, or nothing at all. An erasure would only hold the same records again."""
        s = fold_subject(subject)
        # Only this subject's own row makes a record deferred for them: one held for an erasure by URI, or for another
        # subject's, is one this erasure takes over (`_erase_hold` writes its row), so their key goes with it (FE-1).
        found = {(r["status"], r["owned"]) for r in self.conn.execute(
            """SELECT DISTINCT r.status, he.record_id IS NOT NULL AS owned FROM records r
               LEFT JOIN held_erasures he ON he.record_id = r.id AND he.subject = %(s)s
               WHERE r.subjects @> ARRAY[%(s)s]::text[] AND r.subjects <> '{}' AND r.status <> 'erased'""", {"s": s})}
        if found != {("held", True)}:
            return None
        rows = self.conn.execute(
            f"""SELECT r.id, r.kind, r.created_at, {DSR_KEPT_COLUMNS} FROM records r WHERE r.status = 'held' AND r.id IN (
                    SELECT id FROM records WHERE subjects @> ARRAY[%(s)s]::text[] AND subjects <> '{{}}' AND status = 'held'
                    UNION SELECT record_id FROM held_erasures WHERE subject = %(s)s)""", {"s": s}).fetchall()
        return {"subject_hash": self.hasher.keyed(s), **self._deferral(rows)}

    def dsr_requests(self, include_completed: bool = False, ids: list[str] | None = None) -> list[dict]:
        """DSR requests whose erasure was deferred, oldest first: the request, the platform, the subject's keyed hash,
        when it was deferred, when the platform was told so, completed and told that; what keeps its records now
        (`_deferral`); and its erasures (`erasures`: each erase event with its certificate, the first one and those
        that completed it). Completed requests only with `include_completed` or by ID."""
        where = (["d.completed_at IS NULL"] if not include_completed and not ids else []) + \
                (["d.request_id = ANY(%(ids)s)"] if ids else [])
        reqs = self.conn.execute(
            f"""SELECT request_id, subject, platform, deferred_at, notified_at, completed_at, reported_at
                FROM dsr_requests d {'WHERE ' + ' AND '.join(where) if where else ''}
                ORDER BY deferred_at, request_id""", {"ids": ids}).fetchall()
        if not reqs:
            return []
        rids = [r["request_id"] for r in reqs]
        held: dict = defaultdict(list)
        for r in self.conn.execute(DSR_HELD_SQL, {"ids": rids}):
            held[r["request_id"]].append(r)
        erasures: dict = defaultdict(list)
        for e in self.conn.execute(  # `events_dsr_request_idx` (migration 0015)
                """SELECT id, at, detail FROM events WHERE op = 'erase' AND detail ? 'dsr_request'
                   AND detail->>'dsr_request' = ANY(%s) ORDER BY id""", (rids,)):
            d = e["detail"]
            erasures[d["dsr_request"]].append(
                {"event": e["id"], "at": e["at"].isoformat(), "certificate": d.get("certificate"),
                 "count": d.get("count", 0), "held": d.get("held", 0),
                 **{k: d[k] for k in ("after_hold", "after_retention") if k in d}})
        # Held-back erasures of the request's subject whose records another erasure erased: their completion, and the
        # key's destruction, are still to run (the next `receipt retention` run or release), so the request is open (FF-1).
        owed = {o["subject"]: o["n"] for o in self.conn.execute(
            """SELECT h.subject, count(*) AS n FROM held_erasures h JOIN records x ON x.id = h.record_id
               WHERE x.status = 'erased' AND h.subject = ANY(%s) GROUP BY h.subject""", ([r["subject"] for r in reqs],))}
        out = []
        for r in reqs:
            subject = r["subject"] if Hasher.is_hashed(r["subject"]) else self.hasher.keyed(r["subject"])
            out.append({"request_id": r["request_id"], "platform": r["platform"], "subject_hash": subject,
                        **{k: (r[k].isoformat() if r[k] else None)
                           for k in ("deferred_at", "notified_at", "completed_at", "reported_at")},
                        **self._deferral(held[r["request_id"]]), "owed": owed.get(r["subject"], 0),
                        "erasures": erasures[r["request_id"]]})
        return out

    def dsr_request(self, request_id: str) -> dict | None:
        """One DSR request whose erasure was deferred (`dsr_requests`), completed or not; None for any other."""
        found = self.dsr_requests(ids=[request_id])
        return found[0] if found else None

    def dsr_replies_due(self, platform: str) -> list[dict]:
        """The completed DSR requests of `platform` not yet reported to it, oldest first, each with what reporting needs
        (`reply`) and its erasures: the work of a platform that waits to be called (Transcend)."""
        due = self.conn.execute(
            """SELECT request_id, reply FROM dsr_requests WHERE platform = %s AND completed_at IS NOT NULL
               AND reported_at IS NULL ORDER BY completed_at, request_id""", (platform,)).fetchall()
        if not due:
            return []
        found = {r["request_id"]: r for r in self.dsr_requests(ids=[r["request_id"] for r in due])}
        return [{**found[r["request_id"]], "reply": r["reply"]} for r in due]

    def mark_dsr_request(self, request_id: str, *, notified: bool = False, reported: bool = False) -> None:
        """Record that the platform was told the request's erasure is deferred (`notified`), or complete (`reported`)."""
        with self.conn.transaction():
            if notified:
                self.conn.execute("UPDATE dsr_requests SET notified_at = now() WHERE request_id = %s", (request_id,))
            if reported:
                self.conn.execute("UPDATE dsr_requests SET reported_at = now() WHERE request_id = %s "
                                  "AND completed_at IS NOT NULL", (request_id,))

    def place_hold(self, matter: str, *, uri: str | None = None, subject: str | None = None, reason: str,
                   placed_by: str | None = None) -> dict:
        """Put a legal hold on a source URI (every version, and everything derived from it) or on a data
        subject (everything about them). Held records are kept through `erase` and `apply_retention`,
        whose certificates list what was held back and why, until the hold is released. A hold on a URI
        also covers versions ingested after it was placed."""
        _check_reason(reason)
        if (uri is None) == (subject is None):
            raise ReceiptError("give exactly one of uri or subject")
        if not matter or not reason:
            raise ReceiptError("a hold needs a matter and a reason")
        if subject is not None:
            subject = fold_subject(subject)
        hid = "hold_" + os.urandom(8).hex()
        with self.conn.transaction():
            self.conn.execute("INSERT INTO holds (id, matter, uri, subject, reason, placed_by) VALUES (%s, %s, %s, %s, %s, %s)",
                              (hid, matter, uri, subject, reason, placed_by))
            scope = ({"uri": self._log_uri(uri)} if uri is not None else {"subject_hash": self.hasher.keyed(subject)})
            self._log("hold", None, hold=hid, matter=matter, reason=reason, placed_by=placed_by, **scope)
        return self.hold(hid)

    def release_hold(self, hold_id: str, reason: str, released_by: str | None = None) -> dict:
        """Release a hold, and complete in the same transaction the erasures it held back: every record it kept
        (status `held`) that no other unreleased hold covers is erased with the erasure's own reason, and an
        erased subject's key is destroyed (Enterprise) once nothing of theirs is held. The result is the hold,
        with the certificates of those erasures (`completed_erasures`). An erasure by subject completes as a re-run
        would: it also reaches what names the subject now, written since the hold (decision 87 (a)). A released
        hold on a subject keeps only the subject's hash."""
        _check_reason(reason)
        completed: list = []
        # One transaction with the erasures it completes, their keys destroyed as its last act: a key store that's
        # down fails the release, nothing changed (M5-09 F2 B).
        with self._keys_destroyed_last(self.conn.transaction()):
            # The completion below locks these tables; taken first, before this release's own UPDATE of `holds`, so two
            # releases queue here instead of each upgrading its lock into a deadlock (M3-15's review).
            self.conn.execute("LOCK TABLE holds IN SHARE ROW EXCLUSIVE MODE")
            self.conn.execute("LOCK TABLE retention_requirements IN SHARE ROW EXCLUSIVE MODE")
            held = self.conn.execute("SELECT subject FROM holds WHERE id = %s AND released_at IS NULL", (hold_id,)).fetchone()
            subject = held["subject"] if held else None
            row = self.conn.execute(
                """UPDATE holds SET released_at = now(), release_reason = %s, subject = %s
                   WHERE id = %s AND released_at IS NULL RETURNING id, matter""",
                (reason, self.hasher.keyed(subject) if subject and not Hasher.is_hashed(subject) else subject, hold_id),
            ).fetchone()
            if row is None:
                if self.conn.execute("SELECT 1 FROM holds WHERE id = %s", (hold_id,)).fetchone():
                    raise ReceiptError(f"hold {hold_id} is already released")
                raise NotFoundError(hold_id)
            self._log("hold_release", None, hold=hold_id, matter=row["matter"], reason=reason, released_by=released_by)
            completed = self._complete_held_erasures({"after_hold": hold_id})
        out = self.hold(hold_id)
        out["completed_erasures"] = [c.to_dict() for c in completed]
        return out

    def _due_held_erasures(self, ids: list[str] | None = None, subjects: list[str] | None = None) -> dict:
        """The held erasures due now, of `ids` or all, by the erasure they were held back from: (reason, subject, scope)
        to record IDs. With `subjects`, only the rows of those subjects, or the subject-less rows when it is empty. Due: a held record nothing keeps (no unreleased hold covers it, no live requirement retains it,
        ADR-0026), or a subject's row on a record another erasure has erased meanwhile, whose subject's completion and
        key are still owed (M5-25, decision 87 (b))."""
        pending = self.conn.execute(
            sql.SQL("""SELECT he.record_id, he.reason, he.subject, he.scope FROM held_erasures he JOIN records r ON r.id = he.record_id
               WHERE (%(ids)s::text[] IS NULL OR he.record_id = ANY(%(ids)s))
                 AND (%(subjects)s::text[] IS NULL OR he.subject = ANY(%(subjects)s)
                      OR (he.subject IS NULL AND cardinality(%(subjects)s::text[]) = 0))
                 AND ((r.status = 'erased' AND he.subject IS NOT NULL) OR (r.status = 'held' AND NOT EXISTS (
                   SELECT 1 FROM holds h WHERE h.released_at IS NULL AND (h.uri = ANY(r.origins) OR h.subject = ANY(r.subjects)))
                 AND NOT EXISTS ({})))
               ORDER BY he.record_id""").format(sql.SQL(RETAINED_SQL)), {"ids": ids, "subjects": subjects}).fetchall()
        groups: dict = defaultdict(list)
        for p in pending:
            groups[(p["reason"], p["subject"], json.dumps(p["scope"], sort_keys=True))].append(p["record_id"])
        return groups

    def _complete_held_erasures(self, after: dict, dry_run: bool = False, ids: list[str] | None = None,
                                subjects: list[str] | None = None) -> list["ErasureCertificate"]:
        """In a transaction: the erasures holds and retention requirements held back, for the records (of `ids`, or
        all; of `subjects`, as `_due_held_erasures` reads it) nothing keeps now, read under the locks. `after` goes
        into each certificate's scope."""
        self.conn.execute("LOCK TABLE holds IN SHARE ROW EXCLUSIVE MODE")  # as _erase_seed: nothing placed meanwhile
        self.conn.execute("LOCK TABLE retention_requirements IN SHARE ROW EXCLUSIVE MODE")
        certs = []
        for (why, subject, scope), ids in self._due_held_erasures(ids, subjects).items():
            seed, params = "SELECT unnest(%(ids)s::text[]) AS id", {"ids": ids}
            if subject is not None:  # as erase() insists: completing it must destroy the key too, so the release waits
                self._require_codec("completing an erasure by subject (to destroy their key)")
                # What a re-run of the erasure would reach besides its rows (decision 87 (a)): a record naming the
                # subject written after it, held now under another's erasure or active. Without it such a record keeps
                # the key with nothing owing it, or is left sealed under a destroyed key and served unreadable.
                seed += """ UNION SELECT r.id FROM records r WHERE r.subjects @> ARRAY[%(v)s]::text[] AND r.subjects <> '{}'
                            AND r.status <> 'erased' AND NOT EXISTS (
                                SELECT 1 FROM held_erasures h WHERE h.record_id = r.id AND h.subject = %(v)s)"""
                params["v"] = subject
            seed = f"SELECT id FROM ({seed}) seeded"  # one term, as the cascade's recursive walk takes it
            cert = self._erase(seed, params, {**json.loads(scope), **after}, why, dry_run, False, subject)
            # Its rows' records, a URI's or a retention's too: erased by it or before it, all listed (`_list_completed`).
            self._list_completed(cert, ids)
            certs.append(cert)
        return certs

    def hold(self, hold_id: str) -> dict:
        """A hold, with how many records it covers now (none once released)."""
        found = self.holds(include_released=True, ids=[hold_id])
        if not found:
            raise NotFoundError(hold_id)
        return found[0]

    def holds(self, include_released: bool = False, matter: str | None = None, ids: list[str] | None = None) -> list[dict]:
        """Legal holds, newest first, each with the number of (unerased) records it covers."""
        where = ["TRUE"] + (["h.released_at IS NULL"] if not include_released else []) + \
                (["h.matter = %(matter)s"] if matter is not None else []) + (["h.id = ANY(%(ids)s)"] if ids else [])
        rows = self.conn.execute(
            f"""SELECT {columns("holds", "h")}, CASE WHEN h.released_at IS NOT NULL THEN 0 ELSE (
                       SELECT count(*) FROM records r WHERE r.status <> 'erased'
                       AND (h.uri = ANY(r.origins) OR h.subject = ANY(r.subjects))) END AS records
                FROM holds h WHERE {' AND '.join(where)} ORDER BY h.placed_at DESC, h.id""",
            {"matter": matter, "ids": ids}).fetchall()
        return [{k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in r.items()} for r in rows]

    def _erase(self, seed: str, params: dict, scope: dict, reason: str, dry_run: bool, compact: bool,
               subject: str | None = None, platform: str | None = None, reply: dict | None = None,
               settled_first: bool = False) -> "ErasureCertificate":
        """An erasure in four steps (audit F-33, roadmap M2-16), each testable on its own: `_erase_seed` locks
        what it starts from; `_erase_decide` finds, pass by pass, what to erase and what a hold keeps;
        `_erase_apply` erases a batch; `_erase_log` records it and redacts what earlier events said."""
        tx = self.conn.transaction(force_rollback=dry_run)
        started = time.perf_counter()
        with tracing.span("receiptdb.cascade", **{"receiptdb.op": "erase", "receiptdb.dry_run": dry_run}) as sp, \
                self._ceiling("erase"), self._keys_destroyed_last(tx):
            self._raise_ceiling()
            self.candidates_removed = 0
            seeds, ledger_records, ledger_id = self._erase_seed(seed, params)
            if settled_first:  # two erasures of one subject at once: the second waited above for the first (AY-18)
                if not self.holds_subject(subject) and not self.owes_subject(subject):
                    raise SubjectSettled(None)
                if (deferral := self.deferred_subject(subject)) is not None:
                    raise SubjectSettled(deferral)
            # Large (M5-49): the erasure's own walk and filter (a tombstone isn't counted, so an erasure run again over
            # its own isn't large), counted to CASCADE_BATCH + 1; over it, a database-wide slot or CascadeBusyError,
            # rolled back with nothing written but the seeds' locks taken.
            if self.conn.execute(sql.SQL(_ERASE_PROBE_SQL).format(seed=sql.SQL(seed)),  # its seed: every value bound
                                 {**params, "_probe": CASCADE_BATCH + 1}).fetchone()["n"] > CASCADE_BATCH:
                self._admit_large("erase")
            rows, held, history = [], [], set()
            progress = _CascadeProgress("erase", started, sp)
            for passes in range(1, CASCADE_PASSES + 1):  # until a fresh snapshot finds nothing new (see _cascade)
                batch, newly_held = self._erase_decide(seed, params, [r["id"] for r in held],
                                                       _plain_walk(seeds, len(rows) + len(held), ledger_records))
                held += newly_held
                self._erase_hold(newly_held, reason, scope, subject)
                if not batch:
                    passes -= 1  # this walk only confirmed the last one
                    break
                rows += batch
                history |= self._erase_apply(batch, reason)
                progress.report(len(rows), passes)
            else:
                raise CascadeContentionError(
                    f"erase found new records on each of {CASCADE_PASSES} passes: concurrent writes keep deriving from "
                    "the records it is erasing. It was rolled back; nothing changed. Retry when the ingest pauses")
            progress.done(len(rows), passes)
            settled = self._settle_held_rows(subject)  # before the DSR requests settle: a row left keeps its subject's open
            if subject is not None:
                # What a detector proposed about them and nobody promoted: not reached, counted. The rows of the
                # records it didn't reach stay, the subject as its keyed hash as a tombstone keeps it, so the gap can
                # still be found and promoted by the subject and a second erasure closes it (ADR-0032 point 4, BT-2).
                forms = [subject, *self.hasher.forms(subject)]
                missed = self.conn.execute("""SELECT count(DISTINCT record_id) AS n FROM subject_candidates
                                              WHERE subject = ANY(%s) AND status = 'proposed'""", (forms,)).fetchone()["n"]
                self.candidates_removed += self.conn.execute(  # a record that kept a hashed row from an earlier one
                    """DELETE FROM subject_candidates c WHERE c.subject = %s AND EXISTS (
                           SELECT 1 FROM subject_candidates o WHERE o.record_id = c.record_id AND o.subject = ANY(%s))""",
                    (subject, forms[1:])).rowcount
                hashed = self.conn.execute("UPDATE subject_candidates SET subject = %s WHERE subject = %s",
                                           (self.hasher.keyed(subject), subject)).rowcount
                if self.candidates_removed or missed or hashed or "candidates" in scope:
                    scope["candidates"] = {**scope.get("candidates", {}), "removed": self.candidates_removed,
                                           "records_not_reached": missed, "hashed": hashed}
            elif self.candidates_removed:
                scope["candidates"] = {"removed": self.candidates_removed}
            # Nothing left: point at the erasure that took it, before this one's own event is logged (M5-47)
            already = self._earlier_erasure(scope, subject) if not rows and not held else None
            certificate = str(uuid.uuid4())
            answers, held_back = self._erase_log(rows, held, scope, reason, certificate, history)
            if subject is not None and held_back and scope.get("dsr_request"):
                self.defer_dsr_request(scope["dsr_request"], subject, platform, reply)
            self._settle_dsr_requests()
            if subject is not None:
                self._redact_actor(subject)
            ids = [r["id"] for r in rows]
            if not dry_run:  # hooks act outside this transaction's rollback
                for hook in self.erase_hooks:  # e.g. Enterprise connectors drop sync state for erased documents
                    hook(self, ids)
            cert = ErasureCertificate(
                erased_at=self.now().isoformat(), reason=reason, scope=scope,
                committed=not dry_run, records=[(r["id"], r["kind"]) for r in rows], answers=answers, compacted=False,
                held=held_back, uri_hash=self._logged_scope(scope).get("uri"), id=certificate, already_erased=already,
                ledger=self.ledger_identity(ledger_id),
            )
            self._list_completed(cert, settled)
            if subject is not None and not dry_run:
                self._destroy_key(subject, cert)
            if not dry_run:  # nothing erased: no trace to delete, no copy to name (BK-2)
                self._mark_copies(cert)
            if sp is not None:
                sp.set_attribute("receiptdb.records", len(rows))
        cert.seconds = time.perf_counter() - started  # the erasure's transaction, not the VACUUM FULL after it
        if compact and not dry_run and ids:
            self.compact_tables()
            cert.compacted = True
        return cert

    def ledger_id(self) -> str | None:
        """This ledger's ID (`settings.ledger_id`, a random UUID written by migration 0034; only `new_ledger_id` changes
        it), or None when the row is missing (removed by hand)."""
        row = self.conn.execute("SELECT value FROM settings WHERE key = 'ledger_id'").fetchone()
        return None if row is None else row["value"]

    def new_ledger_id(self, reason: str | None = None) -> tuple[str | None, str]:
        """Give this ledger a new ID (GA-2): for a copy that lives on as a ledger of its own (a staging database loaded
        from production's dump, a tenant's schema dumped into a new one), which carries the original's ID and so reads
        the original's erasure certificates as its own. Logged as a `ledger_id` event (`was`, `id`). Returns the old ID
        and the new one; the certificates this ledger issued before then name the old."""
        new = str(uuid.uuid4())
        with self.conn.transaction():
            row = self.conn.execute("SELECT value FROM settings WHERE key = 'ledger_id' FOR UPDATE").fetchone()
            old = row["value"] if row else None
            self.conn.execute("INSERT INTO settings (key, value) VALUES ('ledger_id', %s) "
                              "ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", (new,))
            self._log("ledger_id", None, was=old, id=new, **({"reason": reason} if reason else {}))
        return old, new

    def ledger_identity(self, lid: str | None | object = _READ) -> dict:
        """What an erasure certificate names its ledger by (GA-2): its schema, and its ID when it has one. `lid` is the
        ID when the caller has read it already (an erasure, with its seeds' lock)."""
        if lid is _READ:
            lid = self.ledger_id()
        return {"schema": self.schema(), **({"id": lid} if lid else {})}

    def compact_tables(self) -> None:
        """Rewrite the records and vectors tables and their indexes (VACUUM FULL), so erased bytes don't linger in
        table or HNSW index files: an erasure's `compact`, and a replay's once after all its erasures (M5-09 F3)."""
        with self.conn.cursor() as cur:  # VACUUM can't run inside a transaction; the connection autocommits
            cur.execute("VACUUM FULL records")
            cur.execute("VACUUM FULL vectors")
            cur.execute("VACUUM FULL vector_store")

    def _mark_copies(self, cert: "ErasureCertificate") -> None:
        """The copies outside the ledger the certificate can't vouch for, in its scope. `traces`: each LLM observability
        tool whose traces of the erased answers are deleted after the commit, by its sink's round (AY-10), "pending"
        until then; `receipt verify-erasure` says later whether it was done or refused. `archived_before`: the log was
        archived up to then, to files an erasure doesn't reach (AY-25), so events before it may still name the subject."""
        if cert.answers:
            tools = sorted(r["key"].split(":")[1] for r in self.conn.execute(
                "SELECT key FROM settings WHERE key ~ '^spans:[a-z]+:erase$' AND value = 'on'"))
            if tools:
                cert.scope["traces"] = {t: "pending" for t in tools}
        archived = self.conn.execute("SELECT value FROM settings WHERE key = 'events_archived_before'").fetchone()
        if archived is not None:
            cert.scope["archived_before"] = archived["value"]

    def _destroy_key(self, subject: str, cert: "ErasureCertificate") -> None:
        """In the erasure's transaction (roadmap M2-04): destroy the subject's key (Enterprise crypto-shredding), which
        makes every sealed copy unreadable, backups included. Not while a legal hold keeps anything about them. With
        the keys in this database it is part of the transaction, so the erasure and the destruction commit together
        or not at all. With a separate key store the key rows are queued on the outermost erasure transaction, which
        destroys them as its last act (`_keys_destroyed_last`, M5-09 F2 B): a key store that can't be reached fails the
        erasure with nothing committed, so no erasure ever commits with its key alive."""
        codec = self.codec
        still = cert.held or self.conn.execute(
            "SELECT 1 FROM records WHERE status = 'held' AND subjects @> ARRAY[%s]::text[] AND subjects <> '{}' LIMIT 1",
            (subject,)).fetchone()
        # Content sealed before an email form was folded (migration 0018, decision 36) names the key of the spelling
        # it was written with: those keys go with the subject's, and the spellings' digests with them.
        spellings = [] if still else [r["digest"] for r in self.conn.execute(
            "DELETE FROM subject_spellings WHERE subject = %s RETURNING digest", (subject,))]
        if codec is None or not hasattr(codec, "shred"):
            return
        if still:
            cert.scope["key_destroyed"] = False
        elif getattr(codec, "keystore", None) is None:
            cert.scope["key_destroyed"] = any([codec.shred(subject), *(codec.shred_row(codec.digest_row(d)) for d in spellings)])
        else:
            if self._key_batch is None:
                raise RuntimeError("an erasure by subject outside `_keys_destroyed_last`: its key would never be "
                                   "destroyed")
            rows = [codec.digest_row(d) for d in spellings]
            self._key_batch.append((cert, subject, rows))
            if hasattr(codec, "record_destroyed"):  # the ledger's record, in the erasure's transaction (M5-58)
                codec.record_destroyed([codec.key_row(subject), *rows])

    @contextmanager
    def _keys_destroyed_last(self, tx):
        """`tx`, an erasure's transaction. The outermost one destroys, as its last act before the commit, the keys its
        erasures queued for a separate key store (`_destroy_key`), and adds them to M5-55's watermark in the same
        transaction; a nested one leaves them to it. A key store that fails (`DESTROY_WAIT`) raises
        `KeyStoreUnavailableError` there, and the transaction rolls back: nothing erased. Keys destroyed before the
        failure, or before a commit that then failed, stay destroyed with the records live (the state a restore
        leaves; the retry erases them, its certificate saying `key_destroyed: true`). They are never counted in the
        watermark: their subjects' plaintext vectors are still in `vectors`, so the ledger must keep differing from
        the key store until a rebuild has dropped them (Fable's should-fix 1). The codec forgets them and this
        process forgets its check, so its next search waits for that rebuild, as the next start's does. Behind a
        transaction pooler `committed` means the savepoint was released: a request that rolls back later loses the
        delta, and the next start rebuilds once (the safe direction). Every erasure holds the `holds` lock here,
        which sealing and the rebuild take to read the key store's pair with none in flight (Fable's blocker 4)."""
        if self._key_batch is not None:
            with tx:
                yield
            return
        self._key_batch = []
        committed, attempted = False, False
        try:
            with tx:
                yield
                attempted = bool(self._key_batch)
                self._destroy_batched_keys()
            committed = True
        finally:
            self._key_batch = None
            self._settle_watermark(committed)
            if not committed:
                self._discard_destroyed(attempted)

    def _discard_destroyed(self, attempted: bool) -> None:
        """After an erasure that rolled back: the keys it destroyed are left out of the watermark (see
        `_keys_destroyed_last`), and this process checks the ledger against the key store again: when it counted a
        destruction, or when a destruction it `attempted` failed (an answer lost after the key store's UPDATE
        committed leaves no count). Another process sees the difference at its next start, or a process that hasn't
        checked yet at its check."""
        if not self._watermark_kept():
            return
        delta = self.codec.destroyed()
        if delta[0]:
            self.codec.counted(delta)
        if delta[0] or attempted:
            _forget_watermark_check(self._checked_key())
            log.warning("an erasure that failed may have destroyed keys in the key store (%s counted): this process "
                        "checks its sealed vectors against it again before search serves them",
                        plural(delta[0], "key"))

    def _destroy_batched_keys(self) -> None:
        """`_keys_destroyed_last`'s last act: each queued certificate's keys destroyed, the first failure ending it."""
        if not self._key_batch:
            return
        codec = self.codec
        for cert, subject, spellings in self._key_batch:
            try:
                cert.scope["key_destroyed"] = any([codec.shred(subject), *(codec.shred_row(r) for r in spellings)])
            except KeyStoreUnavailableError as e:  # the codec's own label: a separate key store unreachable, or no
                # answer within DESTROY_WAIT. A failure of the ledger's database stays its own error, never this one.
                cause = e.__cause__ or e
                log.warning("an erasure failed with nothing erased: the key store didn't answer (%s: %s)",
                            type(cause).__name__, str(cause).strip())
                _count_key_store_unavailable()
                raise
        self._advance_watermark()  # with the erasure: done once, or not at all (M5-55)

    def _erase_seed(self, seed: str, params: dict) -> tuple[int, float, str | None]:
        """Step 1: lock what the erasure starts from, and the holds table. No hold may be placed or released while
        this erasure decides what it keeps. SHARE ROW EXCLUSIVE conflicts with itself, so concurrent erasures
        queue here instead of deadlocking when each later updates holds or the Enterprise event chain (F-17).
        The statement that locks the seeds also turns `jit` off for the erasure's transaction (the caller's, when this
        is a savepoint in it), as the cascade's does: the walks' estimates are far too high, so each would be compiled.
        Returns how many seeds it locked and about how many records the ledger holds (`pg_class.reltuples`, 0 when
        unknown), for `_erase_decide`'s choice of walk (`_plain_walk`); and the ledger's ID (`ledger_id`), which the
        certificate names (GA-2), read here rather than in a statement of its own."""
        self.conn.execute("LOCK TABLE holds IN SHARE ROW EXCLUSIVE MODE")
        self.conn.execute("LOCK TABLE retention_requirements IN SHARE ROW EXCLUSIVE MODE")  # likewise (ADR-0026)
        locked = self.conn.execute(sql.SQL(  # in ID order: see _cascade
            "SELECT count(*) AS n, set_config('jit', 'off', true) AS jit, "
            "(SELECT reltuples FROM pg_class WHERE oid = to_regclass('records'))::float8 AS ledger_records, "
            "(SELECT value FROM settings WHERE key = 'ledger_id') AS ledger_id "
            "FROM (SELECT id FROM records WHERE id IN ({seed}) ORDER BY id FOR UPDATE) locked"
        ).format(seed=sql.SQL(seed)), params).fetchone()  # the erasure's own seed query: every value in it bound
        return locked["n"], max(locked["ledger_records"] or 0, 0), locked["ledger_id"]

    def _erase_decide(self, seed: str, params: dict, held: list[str], plain: bool = False) -> tuple[list[dict], list[dict]]:
        """Step 2, one pass: the records under `seed` not yet erased (or already found held), locked, split into
        those to erase and those kept: an unreleased hold covers them (by the document's URI or a data subject), or a
        live retention requirement retains them (by kind and age, ADR-0026). Changes nothing. The walk reads by key
        (`_ERASE_DECIDE_SQL`), or joins plainly when `plain` (the erasure is known to reach a quarter of the ledger)."""
        found = self.conn.execute(
            sql.SQL(_ERASE_DECIDE_PLAIN_SQL if plain else _ERASE_DECIDE_SQL).format(seed=sql.SQL(seed)),
            {**params, "_held": list(held)},
        ).fetchall()
        return ([r for r in found if not r["holds"] and not r["retained"]],
                [r for r in found if r["holds"] or r["retained"]])

    def _erase_hold(self, rows: list[dict], reason: str, scope: dict, subject: str | None) -> None:
        """Step 3a: the records a hold keeps leave retrieval (decision 12, ADR-0018): status `held`, content kept,
        readable to the audit and admin scopes only; and which erasure they were held back from, so releasing
        the hold completes it (`release_hold`)."""
        if not rows:
            return
        ids = [r["id"] for r in rows]
        self.conn.execute("""UPDATE records SET status = 'held', status_reason = %s, status_changed_at = now()
                             WHERE id = ANY(%s) AND status <> 'held'""",
                          (f"held for an erasure: {reason}", [r["id"] for r in rows if r["holds"]]))
        retained = [r for r in rows if not r["holds"]]  # kept only by a retention requirement: say which, and until when
        if retained:
            reqs = self._requirements([q for r in retained for q in r["retained"]])
            self.conn.execute(
                """UPDATE records r SET status = 'held', status_changed_at = now(), status_reason = 'retained until '
                          || to_char(t.until AT TIME ZONE 'UTC', 'YYYY-MM-DD') || ' (' || t.authority || ') for an erasure: ' || %s
                   FROM jsonb_to_recordset(%s::jsonb) AS t(id text, until timestamptz, authority text)
                   WHERE r.id = t.id AND r.status <> 'held'""",
                (reason, json.dumps([{"id": r["id"], **_latest(reqs, r)} for r in retained])))
        self._status_changed()  # held records leave search: what it reads follows (GH-12)
        # Nothing is rebuilt from a held record: a rederivation queued for it (an input retracted earlier) is over.
        self.conn.execute("""UPDATE rederive_queue SET state = 'skipped', error = 'held', updated_at = now()
                             WHERE record_id = ANY(%s) AND state = 'pending'""", (ids,))
        # A row per erasure by subject, each the record of that subject's key still owed (M5-25, ADR-0018's amendment
        # of 2026-10-27): a record naming two people held for both completes both erasures. An erasure by URI (or
        # retention) is the subject-less row: a subject's erasure takes it over, since completing it covers the URI's
        # and destroys the key (M3-34); one by URI writes none where a subject's is; the same subject twice keeps the first.
        if subject is not None:
            self.conn.execute("DELETE FROM held_erasures WHERE record_id = ANY(%s) AND subject IS NULL", (ids,))
            insert = """INSERT INTO held_erasures (record_id, reason, subject, scope) VALUES (%s, %s, %s, %s)
                        ON CONFLICT (record_id, subject) DO NOTHING"""
        else:
            insert = """INSERT INTO held_erasures (record_id, reason, subject, scope)
                        SELECT %s, %s, %s, %s WHERE NOT EXISTS (
                            SELECT 1 FROM held_erasures WHERE record_id = %s AND subject IS NOT NULL)
                        ON CONFLICT (record_id, subject) DO NOTHING"""
        with self.conn.cursor() as cur:
            cur.executemany(insert, [(rid, reason, subject, json.dumps(scope), *(() if subject is not None else (rid,)))
                                     for rid in ids])

    def _erase_apply(self, batch: list[dict], reason: str) -> set[str]:
        """Step 3: erase `batch` (rows from `_erase_decide`): their vectors and durable copies deleted, content and
        metadata emptied, access closed, identifiers replaced by keyed hashes, re-derivation stopped. Returns the
        plaintext reasons of the batch's earlier status changes, which `_redact_reasons` hashes (read here, with the
        queue's, in one statement)."""
        bids = [r["id"] for r in batch]
        self.conn.execute("DELETE FROM vectors WHERE id = ANY(%s)", (bids,))
        self.conn.execute("DELETE FROM vector_store WHERE id = ANY(%s)", (bids,))
        # What the tombstones keep of subjects, URIs, origins and content: keyed hashes (ADR-0011),
        # computed here (the secret never enters SQL) and applied through a value -> hash map.
        hashes = self._hash_map(v for r in batch for v in (r["uri"], *r["subjects"], *r["origins"]))
        hashes.update({r["content_hash"]: self.hasher.upgrade_bare(r["content_hash"]) for r in batch
                       if r["content_hash"] and self.hasher.upgrade_bare(r["content_hash"])})
        self.conn.execute(
            """UPDATE records SET status = 'erased', status_reason = %(reason)s, status_changed_at = now(),
                      payload = '', meta = '{}',
                      -- Access labels can name the person too (a mailbox readable by its owner):
                      -- an erased record has nothing left to read, so its access is closed.
                      own_labels = '{}', acl = '[["receiptdb:erased"]]', detected = '{}', version_tag = NULL,
                      subjects = ARRAY(SELECT coalesce(%(m)s::jsonb->>s, s) FROM unnest(subjects) s),
                      -- URIs can identify people too (ticket titles, mailboxes): keep only hashes.
                      uri = coalesce(%(m)s::jsonb->>uri, uri),
                      origins = ARRAY(SELECT coalesce(%(m)s::jsonb->>o, o) FROM unnest(origins) o),
                      content_hash = coalesce(%(m)s::jsonb->>content_hash, content_hash)
               WHERE id = ANY(%(ids)s)""",
            {"reason": reason, "ids": bids, "m": json.dumps(hashes)},
        )
        # Nothing about erased records may be rebuilt from the queue, and nothing it says of them stays in plaintext
        # (GB-1), whatever the row's state: the cascade's reason is the text `_redact_reasons` hashes in
        # `status_history` (a keyed hash here too), and a worker's error is free text that can quote the content (a
        # handler's exception), so it becomes the marker `erased`; a pending row is skipped.
        # The status history's reasons, which `_redact_reasons` hashes, are read here with the queue's (one statement,
        # 2026-12-01): the erased records' own `erased` rows aren't among them, and the records stay locked, so no change
        # of status adds a reason before `_redact_reasons` runs.
        found = self.conn.execute(sql.SQL(
            "SELECT false AS history, reason FROM rederive_queue WHERE record_id = ANY(%(ids)s) "
            "UNION SELECT true, h.reason FROM {history}"
        ).format(history=_history_by_record("reason", _PLAIN_REASON_SQL)), {"ids": bids}).fetchall()
        reasons = self._hash_map(r["reason"] for r in found if not r["history"])
        self.conn.execute(
            """UPDATE rederive_queue SET state = CASE WHEN state = 'pending' THEN 'skipped' ELSE state END,
                      error = CASE WHEN state = 'pending' OR error IS NOT NULL THEN 'erased' END,
                      reason = coalesce(%(m)s::jsonb->>reason, reason), claim_token = NULL, claimed_until = NULL,
                      updated_at = now()
               WHERE record_id = ANY(%(ids)s)""", {"ids": bids, "m": json.dumps(reasons)})
        # The data subjects a detector proposed on them, in plaintext: gone with them (ADR-0032).
        self.candidates_removed += self.conn.execute("DELETE FROM subject_candidates WHERE record_id = ANY(%s)",
                                                     (bids,)).rowcount
        return {r["reason"] for r in found if r["history"]}

    def _settle_held_rows(self, subject: str | None) -> list[str]:
        """The held erasures this erasure completes, once its passes are done: its own subject's rows on records erased
        now or earlier, and the subject-less ones (an erasure by URI or retention) on erased records. Another subject's
        row stays though its record is erased: it is the record of that subject's key still owed, completed by their own
        erasure (M5-25, decision 87 (b)). Returns the records of this subject's own rows it settled, which the
        certificate lists (FF-9); none for an erasure without a subject."""
        settled = self.conn.execute("""DELETE FROM held_erasures h USING records r
                                       WHERE r.id = h.record_id AND r.status = 'erased'
                                         AND (h.subject IS NULL OR h.subject = %s)
                                       RETURNING h.record_id, h.subject""", (subject,)).fetchall()
        return sorted({r["record_id"] for r in settled if subject is not None and r["subject"] == subject})

    def _list_completed(self, cert: "ErasureCertificate", ids: list[str]) -> None:
        """A completion's certificate lists the records of its held-back erasure that are tombstones now, whether it or
        an earlier erasure erased them (FE-6), on either path that completes one: a release or a retention run, or a
        fresh erasure in the window after another's erased them (FF-9). Its `counts` stay what it erased itself (FF-2)."""
        if not ids:
            return
        if cert.erased_by_kind is None:
            cert.erased_by_kind = dict(cert.by_kind)
        listed = {rid for rid, _ in cert.records}
        cert.records += [(r["id"], r["kind"]) for r in self.conn.execute(
            "SELECT id, kind FROM records WHERE id = ANY(%s) AND status = 'erased' ORDER BY id", (ids,))
            if r["id"] not in listed]

    def _earlier_erasure(self, scope: dict, subject: str | None) -> dict | None:
        """The latest earlier erasure of the same URI or subject that erased anything, from its erase event: the
        `already_erased` pointer (M5-47). Matched on the identifier's stored forms (a hash from before a secret
        rotation included). By URI the event log's URI index finds it; by subject it reads the erase events."""
        if "uri" in scope:
            row = self.conn.execute(
                """SELECT id, at, detail FROM events WHERE op = 'erase' AND detail ? 'uri' AND detail->>'uri' = ANY(%s)
                   AND coalesce((detail->>'count')::int, 0) > 0 ORDER BY id DESC LIMIT 1""",
                (self.hasher.forms(scope["uri"]),)).fetchone()
        elif subject is not None:
            row = self.conn.execute(
                """SELECT id, at, detail FROM events WHERE op = 'erase' AND detail->>'subject_hash' = ANY(%s)
                   AND coalesce((detail->>'count')::int, 0) > 0 ORDER BY id DESC LIMIT 1""",
                (self.hasher.forms(subject),)).fetchone()
        else:
            return None
        if row is None:
            return None
        d = row["detail"]
        return {"event": row["id"], "certificate": d.get("certificate"), "erased_at": row["at"].isoformat(),
                "count": d["count"], "by_kind": d.get("by_kind", {})}

    def _logged_scope(self, scope: dict) -> dict:
        """An erasure's scope as the log and the subject's certificate carry it: the URI as its keyed hash."""
        return {k: (self.hasher.keyed(v) if k == "uri" else v) for k, v in scope.items()}

    def _erase_log(self, rows: list[dict], held: list[dict], scope: dict, reason: str,
                   certificate: str | None = None, history: set[str] | None = None) -> tuple[list[dict], list[dict]]:
        """Step 4: the erase event (never the erased URI in plaintext; with the certificate's ID and the records erased
        by kind), and the redaction of what earlier events and released holds said about the erased records. Returns
        the certificate's `answers` (those built on the erased data, with who asked) and `held` (what holds kept back,
        and why). `history` is the erased records' earlier status reasons, from `_erase_apply` (None: read here)."""
        ids = [r["id"] for r in rows]
        answers = [{"id": r["id"], "asked_by": r["meta"].get("asked_by"), "answered_at": r["meta"].get("answered_at")}
                   for r in rows if r["kind"] == "answer"]
        logged_scope = self._logged_scope(scope)
        holds = {h["id"]: h for h in self.conn.execute(
            "SELECT id, matter, reason FROM holds WHERE id = ANY(%s)",
            (sorted({h for r in held for h in r["holds"]}),)).fetchall()}
        reqs = self._requirements([q for r in held for q in r["retained"]])
        held_back = [{"id": r["id"], "kind": r["kind"], "holds": [holds[h] for h in r["holds"]],
                      "retention": [{"id": q, "authority": reqs[q]["authority"], "until": _until(reqs[q], r)}
                                    for q in r["retained"]]} for r in held]
        # The records this transaction has made erased so far (this erasure's, and a completion's earlier ones at the
        # same time), as the status trigger recorded them: `receipt verify-receipt` recomputes the digest from the same
        # rows, so a tombstone forged at this time, or a sibling's row deleted to make room for one, doesn't match it.
        # The IDs are the tombstones' own, kept in the ledger anyway: the digest adds nothing to read.
        erased_now = [h["record_id"] for h in self.conn.execute(
            "SELECT record_id FROM status_history WHERE new_status = 'erased' AND at = now() ORDER BY record_id")]
        self._log("erase", None, reason=reason, count=len(ids), **({"certificate": certificate} if certificate else {}),
                  ids_sha256=erased_ids_digest(erased_now),
                  by_kind=dict(Counter(r["kind"] for r in rows)), answers=[a["id"] for a in answers][:1000],
                  **logged_scope, **({"held": len(held), "holds": sorted(holds)} if held else {}),
                  **({"requirements": sorted(reqs)} if reqs else {}))
        # Earlier events may name an erased URI in plaintext (logged before it was known to be
        # personal): replace it with its hash. The only edit ever made to the log.
        uris = sorted({r["uri"] for r in rows if r["uri"] and not Hasher.is_hashed(r["uri"])})
        self._redact_reasons(ids, uris, history)
        if uris:
            m = json.dumps(self._hash_map(uris))
            self.conn.execute(REDACT_URIS_SQL, {"m": m, "uris": uris})
            self.conn.execute("""UPDATE holds SET uri = %(m)s::jsonb->>uri
                                 WHERE released_at IS NOT NULL AND uri = ANY(%(uris)s)""", {"m": m, "uris": uris})
        return answers, held_back

    def _requirements(self, ids) -> dict[str, dict]:
        """{id: requirement} for the retention requirements named, with each record's `created_at` needed for `until`."""
        ids = sorted(set(ids))
        if not ids:
            return {}
        return {q["id"]: q for q in self.conn.execute(
            "SELECT id, authority, keep_days FROM retention_requirements WHERE id = ANY(%s)", (ids,)).fetchall()}

    def _redact_actor(self, subject: str) -> None:
        """A user erased as a data subject (an asker, ADR-0020) asked to be gone: the events they caused keep only the
        keyed hash of their name as `by` (decision 35), the `by_h` written beside it (so the Enterprise chain, which
        commits to `by_h`, stays verifiable, and a SIEM's earlier copies correlate by it). Staff never erased as a
        subject stay in plaintext (decision 33). Events written before `by_h` existed (0.6's development) keep `by`."""
        if subject.startswith("user:"):
            self.conn.execute("""UPDATE events SET detail = jsonb_set(detail, '{by}', detail->'by_h') || '{"redacted": true}'
                                 WHERE detail ? 'by_h' AND detail->>'by' = %s""", (subject,))

    def _hash_map(self, values) -> dict[str, str]:
        """value -> its keyed hash, for the plaintext values among `values` (hashes and None are skipped)."""
        return {v: self.hasher.keyed(v) for v in set(values) if v and not Hasher.is_hashed(v)}

    def _redact_reasons(self, ids: list[str], uris: list[str], reasons: set[str] | None = None) -> None:
        """Reasons given for earlier changes to erased records (a quarantine, a retraction) can name the
        person or quote the content: keep only their hash. `reasons` is those changes' plaintext reasons, read by
        `_erase_apply`; None reads them here (a caller that didn't collect them redacts all the same). In the Enterprise
        hash chain, only events chained in format 3 or later can be redacted this way; earlier ones keep their reason."""
        if not ids:
            return
        if reasons is None:
            reasons = {r["reason"] for r in self.conn.execute(sql.SQL("SELECT DISTINCT h.reason FROM {}").format(
                _history_by_record("reason", _PLAIN_REASON_SQL)), {"ids": ids})}
        if reasons:
            # The conditions again on the row updated: a row another transaction changed while this waited for it is
            # checked as it is then (READ COMMITTED), as before the lookup by key, never hashed from a reason it no
            # longer has (the map has no such key: NULL).
            self.conn.execute(sql.SQL(_REDACT_HISTORY_SQL).format(_history_by_record("seq", "%(m)s::jsonb ? reason")),
                              {"ids": ids, "m": json.dumps(self._hash_map(reasons))})
        # A scanner's reason (a model's explanation) can quote the content too (M3-11).
        reasons = [r["reason"] for r in self.conn.execute(
            f"""SELECT DISTINCT reason FROM scan_verdicts WHERE record_id = ANY(%s) AND reason IS NOT NULL
                AND NOT {HASHED_SQL.format('reason')}""", (ids,))]
        if reasons:
            self.conn.execute("""UPDATE scan_verdicts SET reason = %(m)s::jsonb->>reason
                                 WHERE record_id = ANY(%(ids)s) AND %(m)s::jsonb ? reason""",
                              {"ids": ids, "m": json.dumps(self._hash_map(reasons))})
        chained = self.conn.execute(CHAINED_SQL).fetchone()["c"]
        # URIs of sources about data subjects are logged as their hash (_log_uri): match every form.
        params = {"ids": ids, "uris": uris + [f for u in uris for f in self.hasher.forms(u)]}
        # The Enterprise chain (format 4) commits to `reason_h` in place of the reason, so a chained event's reason
        # can be replaced; it commits to a note's plaintext, so only a note not yet chained can be (the chainer
        # locks an event before it hashes it, and skips one this holds).
        conds = {key: (("AND (hash IS NULL OR chain_v >= 3)" if key == "reason" else "AND hash IS NULL") if chained else "")
                 for key in REDACTED_TEXT_KEYS}
        # Every key's matched texts in one statement (`_redact_events_texts`). A note no event matched has no UPDATE: a
        # note is rare (only approvals and releases carry one), so most erasures send the reason's alone.
        found = self.conn.execute(_redact_events_texts(conds), params).fetchall()
        for key in REDACTED_TEXT_KEYS:
            matched = [r["t"] for r in found if r["k"] == key]
            if key == "reason" or matched:  # the reason's always: its UPDATE as before GB-2
                self.conn.execute(sql.SQL(_redact_events_sql(key)).format(chained=sql.SQL(conds[key])),
                                  {**params, "m": json.dumps(self._hash_map(matched))})

    def supersede_parts(
        self, uri: str, current: list[str], reason: str | None = None, dry_run: bool = False, doc: str | None = None,
        new: list[str] | None = None,
    ) -> Impact:
        """Supersede every part (version unit) of the source at `uri` that isn't in `current`.

        Parts that changed and parts no longer present are both superseded, with everything derived from them.
        With `doc`, only parts belonging to that document (``meta.doc``) are considered. The superseded
        parts are linked to the version's `new` parts (those in `current` that weren't there before; by
        default, the ones created since this document was last versioned), so derivatives can be rebuilt on them.
        """
        _check_reason(reason)
        scope = "meta->>'doc' = %(doc)s" if doc is not None else "meta->>'source' = %(uri)s"

        def link(old: list[str]) -> None:
            fresh = new
            if fresh is None:
                # New parts are those created since this document was last versioned. With no earlier
                # versioning to compare against, link nothing: a missing link is safer than a wrong one.
                prior = self.conn.execute(
                    """SELECT max(at) AS at FROM events WHERE detail ? 'uri' AND detail->>'uri' = %s
                       AND op = 'supersede_parts'
                       AND (%s::text IS NULL OR detail->>'doc' = %s)""",
                    (self._log_uri(uri), doc, doc)).fetchone()["at"]
                fresh = [] if prior is None else [r["id"] for r in self.conn.execute(
                    "SELECT id FROM records WHERE id = ANY(%s) AND created_at > %s", (list(current), prior))]
            self._link_versions(old, [p for p in fresh if p in set(current)])

        return self._cascade(
            f"SELECT id FROM records WHERE kind = 'part' AND {scope} AND NOT (id = ANY(%(current)s))",
            {"uri": uri, "current": list(current), "doc": doc}, "superseded",
            reason or "superseded by a newer version", "supersede_parts", dry_run, link=link, link_kind="part",
            guard=lambda: self._still_current(uri, list(current)),
        )

    def _link_versions(self, old: list[str], new: list[str]) -> None:
        if old and new:
            self.conn.execute(
                """INSERT INTO supersessions (old_id, new_id) SELECT o, n FROM unnest(%s::text[]) o, unnest(%s::text[]) n
                   ON CONFLICT DO NOTHING""", (old, new))

    def current_versions(self, rid: str) -> list[str]:
        """The active record(s) that took the place of `rid`: itself if active; for a superseded source or
        part, what the new version linked to it; for a superseded derived record, the active records of the
        same kind and transform derived from the current versions of its superseded inputs. Empty when
        nothing replaced it (retracted, erased, or its content was simply removed).

        Iterative, so a record with thousands of versions resolves without deep recursion; a chain of
        versions is followed in one query.
        """
        done: dict[str, list[str]] = {}
        stack, open_ = [rid], set()
        while stack:
            node = stack[-1]
            if node in done:
                stack.pop()
                continue
            # Everything reachable through version links, stopping at records that aren't superseded.
            chain = self.conn.execute(
                """WITH RECURSIVE chain(id) AS (
                       SELECT %s::text
                       UNION
                       SELECT s.new_id FROM chain c JOIN records r ON r.id = c.id AND r.status = 'superseded'
                       JOIN supersessions s ON s.old_id = c.id)
                   SELECT r.id, r.kind, r.transform, r.status,
                          EXISTS (SELECT 1 FROM supersessions s WHERE s.old_id = r.id) AS linked
                   FROM chain JOIN records r ON r.id = chain.id""", (node,)).fetchall()
            active = [r["id"] for r in chain if r["status"] == "active"]
            # Superseded records with no version link: derived records, resolved through their inputs.
            ends = [r for r in chain if r["status"] == "superseded" and not r["linked"]]
            pending, parents_of = [], {}
            for end in ends:
                ps = [p["id"] for p in self.conn.execute(
                    """SELECT p.id FROM edges e JOIN records p ON p.id = e.parent
                       WHERE e.child = %s AND p.status = 'superseded'""", (end["id"],))]
                parents_of[end["id"]] = ps
                pending += [p for p in ps if p not in done and p not in open_]
            if pending:  # resolve the inputs first, then come back to this node
                open_.add(node)
                stack.extend(pending)
                continue
            out = list(active)
            for end in ends:
                replacements = [v for p in parents_of[end["id"]] for v in done.get(p, [])]
                if replacements:
                    out += [r["id"] for r in self.conn.execute(
                        """SELECT DISTINCT c.id FROM edges e JOIN records c ON c.id = e.child
                           WHERE e.parent = ANY(%s) AND c.kind = %s AND c.transform = %s AND c.status = 'active'
                           ORDER BY c.id""", (replacements, end["kind"], end["transform"]))]
            done[node] = list(dict.fromkeys(out))
            open_.discard(node)
            stack.pop()
        return done.get(rid, [])

    def _rebuild_inputs(self, record_id: str, parents: list[dict] | None = None,
                        versions: dict[str, list[str]] | None = None) -> tuple[list[str], dict[str, list[str]]]:
        """A queued derivative's inputs for rebuilding: its active inputs, plus the current version of each
        superseded input. Returns (input IDs, {superseded input: its current versions}). `parents` and
        `versions` (a cache of current_versions) let callers batch many records."""
        if parents is None:
            parents = self.conn.execute(
                """SELECT p.id, p.status FROM edges ed JOIN records p ON p.id = ed.parent
                   WHERE ed.child = %s ORDER BY p.created_at, p.id""", (record_id,)).fetchall()
        versions = {} if versions is None else versions
        inputs, replaced = [], {}
        for p in parents:
            if p["status"] == "active":
                inputs.append(p["id"])
            elif p["status"] == "superseded":
                if p["id"] not in versions:
                    versions[p["id"]] = self.current_versions(p["id"])
                now = versions[p["id"]]
                if now:
                    replaced[p["id"]] = now
                    inputs += now
        return list(dict.fromkeys(inputs)), replaced

    def retract_parts(self, doc: str, reason: str, dry_run: bool = False) -> Impact:
        """Retract every part belonging to document `doc` (``meta.doc``) and everything derived from it."""
        _check_reason(reason)
        return self._cascade(
            "SELECT id FROM records WHERE kind = 'part' AND meta->>'doc' = %(doc)s",
            {"doc": doc}, "retracted", reason, "retract_parts", dry_run,
        )

    def record_answer(
        self, question: str, answer: str, inputs: list[str], transform: str, asked_by: str = "user",
        destination: str | None = None, extra_meta: dict | None = None, grounding=None, labels: dict | None = None,
    ) -> str:
        """Record an answer derived from the records in `inputs`, so later retractions can find it.

        Answers are events: each call creates its own record, even for identical text, so a
        retraction can report every time an affected answer was given.

        `destination` is where the inputs were sent to produce the answer (the model, e.g.
        "anthropic:eu"). It's recorded on the receipt. If any input's egress labels don't allow it, the
        answer is still recorded, since it has happened, but flagged (`meta.egress_violation`, the
        inputs concerned) and an `egress_violation` event is logged for the change feed and webhooks.

        `grounding` is a checker (see receiptdb.grounding, e.g. `LexicalGrounding()`): the answer's
        sentences are checked against the input passages, and the result stored as `meta.grounding`.
        """
        if not inputs:
            raise ReceiptError("an answer needs at least one input record")
        meta = {"asked_by": asked_by, "question": question, "answer": answer, **(extra_meta or {})}
        violations = []
        if destination:
            meta["destination"] = destination
            for r in self.conn.execute("SELECT id, egress FROM records WHERE id = ANY(%s)", (list(inputs),)):
                if not may_send(tuple(tuple(c) for c in r["egress"] or []), destination):
                    violations.append(r["id"])
            if violations:
                meta["egress_violation"] = sorted(violations)
        if grounding is not None:
            meta["grounding"] = self._grounding(grounding, answer, inputs)
        labels = {**(labels or {}), "ai_generated": True}
        if subject := asker_subject(asked_by):  # the question and answer are the asker's data too (ADR-0020)
            labels["subjects"] = sorted({*(labels.get("subjects") or ()), subject})
        with self.conn.transaction():
            # The database's clock, as for every other timestamp (created_at, status changes): a replica whose own
            # clock is off would otherwise write receipts whose time disagrees with the ledger's (M2-19). Inside
            # the transaction, now() is its start: the same instant as the record's created_at.
            answered_at = self.now().isoformat()
            meta["answered_at"] = answered_at
            rid = self.derive(
                "answer", f"{asked_by} asked: {question}\nA: {answer}\nat: {answered_at}", inputs, transform,
                labels=labels, meta=meta,
            )
            if violations:  # IDs only, like every lifecycle event: askers and content stay out of the log
                self._log("egress_violation", rid, destination=destination, inputs=sorted(violations), answers=[rid])
        return rid

    def passages(self, ids: list[str]) -> list[str]:
        """The readable text of `ids` (those that exist, and the caller may read), in order: what a grounding
        check sees."""
        return self.grounding_passages(ids)[0]

    def grounding_passages(self, ids: list[str], checker=None, also: tuple[str, ...] = ()) -> tuple[list[str], list[str]]:
        """`passages(ids)`, and the records whose egress labels don't allow `checker`'s destination (GB-6): `ids`'
        and `also`'s (the answer itself, which carries its inputs' labels). Only a checker that sends (`remote`) has
        a destination to check; an in-process one (lexical) sends nothing."""
        policy = self._constrain(None)
        destination = checker_destination(checker)
        rows, withheld = {}, []
        for r in self.conn.execute("SELECT id, payload, acl, egress FROM records WHERE id = ANY(%s)",
                                   (list(dict.fromkeys([*ids, *also])),)):
            if destination is not None and not may_send(tuple(tuple(c) for c in r.get("egress") or []), destination):
                withheld.append(r["id"])
            if r["id"] not in ids:
                continue
            text = self._open(r["payload"]) if policy is None or can_read(r, policy) else None
            if not self._unopened(r["payload"], text):  # a marker isn't a passage (M5-09 F6)
                rows[r["id"]] = text
        return [rows[i] for i in ids if rows.get(i)], sorted(withheld)

    @staticmethod
    def run_grounding(checker, answer: str, passages: list[str], withheld: list[str] | tuple = ()) -> dict:
        """The checker's verdict as `meta.grounding`. Needs no connection: a server calls a remote checker
        here between two connections, so no pooled connection waits on a model (issue hunt FB-11).

        `withheld` (from `grounding_passages`) names records whose egress labels don't allow the checker's model
        (GB-6): then nothing is sent to it, the answer is checked here by the lexical checker instead, and the
        verdict says so (`withheld`: the model's destination and those records)."""
        threshold = getattr(checker, "threshold", 0.8)
        if not withheld:
            return checker(answer, passages).to_meta(threshold)
        from .grounding import LexicalGrounding
        out = LexicalGrounding(threshold=threshold)(answer, passages).to_meta(threshold)
        out["withheld"] = {"destination": checker_destination(checker), "records": sorted(withheld)}
        return out

    def _grounding(self, checker, answer: str, inputs: list[str]) -> dict:
        return self.run_grounding(checker, answer, *self.grounding_passages(inputs, checker))

    def grounding_inputs(self, answer_id: str) -> tuple[str, list[str]]:
        """An answer's text and the passages it was built from, for a grounding check run elsewhere."""
        answer, passages, _ = self.grounding_check_inputs(answer_id)
        return answer, passages

    def grounding_check_inputs(self, answer_id: str, checker=None) -> tuple[str, list[str], list[str]]:
        """`grounding_inputs`, and the records (the answer and its inputs) whose egress labels don't allow
        `checker`'s model (`grounding_passages`), for `run_grounding`."""
        rec = self._record(answer_id)
        if rec["kind"] != "answer":
            raise ReceiptError(f"{answer_id[:10]} is a {rec['kind']}, not an answer")
        if self._answer_unopened(answer_id):
            raise ReceiptError(f"answer {answer_id[:10]} can't be opened (its key destroyed, or not in the key store): "
                               "nothing to check")
        inputs = [r["parent"] for r in self.conn.execute("SELECT parent FROM edges WHERE child = %s", (answer_id,))]
        passages, withheld = self.grounding_passages(inputs, checker, also=(answer_id,))
        return rec["meta"].get("answer") or "", passages, withheld

    def store_grounding(self, answer_id: str, result: dict) -> dict:
        self.conn.execute("UPDATE records SET meta = jsonb_set(meta, '{grounding}', %s::jsonb) WHERE id = %s",
                          (json.dumps(result), answer_id))
        return result

    def check_grounding(self, answer_id: str, checker) -> dict:
        """(Re)check an answer already recorded, against the passages it was built from; stores and
        returns `meta.grounding`."""
        answer, passages, withheld = self.grounding_check_inputs(answer_id, checker)
        return self.store_grounding(answer_id, self.run_grounding(checker, answer, passages, withheld))

    # An approval holds while the answer is active, its status hasn't changed since it was approved and it is
    # still valid: a change to any source (retraction, new version, a model's expiry, quarantine, a relabel) or
    # the end of a source's validity (inherited as the answer's `valid_to`) ends it for good. Validity is
    # judged on the database's clock, like everything else (`now`).
    _APPROVAL_VALID = """r.status = 'active' AND NOT (r.meta->'approval' ? 'lapsed')
                         AND (r.meta->'approval'->>'approved_at')::timestamptz >= coalesce(r.status_changed_at, '-infinity')
                         AND (r.valid_to IS NULL OR r.valid_to > now())"""

    def approve_answer(self, answer_id: str, approved_by: str, note: str | None = None) -> dict:
        """A reviewer approves an answer, for regulated FAQs: `AnswerCache.lookup(approved_only=True)`
        serves only approved answers. The approval lapses automatically, and for good, when any source
        of the answer changes or expires; `approvals(lapsed=True)` lists those for review."""
        if not approved_by:
            raise ReceiptError("approved_by is required")
        _check_reason(note)  # kept in the event log like a reason (GB-2)
        rec = self._record(answer_id)
        if rec["kind"] != "answer":
            raise ReceiptError(f"{answer_id[:10]} is a {rec['kind']}, not an answer")
        if rec["status"] != "active":
            raise ReceiptError(f"answer {answer_id[:10]} is {rec['status']}; only an active answer can be approved")
        if rec["valid_to"] is not None and rec["valid_to"] <= self.now():
            raise ReceiptError(f"answer {answer_id[:10]} expired at {rec['valid_to'].isoformat()} (a source's validity "
                               "ended); only an answer still valid can be approved")
        with self.conn.transaction():
            approval = self.conn.execute(
                """UPDATE records SET meta = jsonb_set(meta, '{approval}',
                          jsonb_build_object('approved_by', %s::text, 'approved_at', now(), 'note', %s::text))
                   WHERE id = %s RETURNING meta->'approval' AS a""", (approved_by, note, answer_id)).fetchone()["a"]
            self._log("approve", answer_id, approved_by=approved_by, note=note)
        return approval

    def revoke_approval(self, answer_id: str, revoked_by: str, reason: str) -> None:
        _check_reason(reason)  # GB-2
        with self.conn.transaction():
            row = self.conn.execute("""UPDATE records SET meta = meta - 'approval'
                                       WHERE id = %s AND kind = 'answer' AND meta ? 'approval' RETURNING id""",
                                    (answer_id,)).fetchone()
            if row is None:
                raise NotFoundError(f"no approval on {answer_id}")
            self._log("approval_revoked", answer_id, revoked_by=revoked_by, reason=reason)

    def approval(self, answer_id: str) -> dict | None:
        """The answer's approval while it holds, else None."""
        row = self.conn.execute(f"SELECT r.meta->'approval' AS a FROM records r WHERE r.id = %s AND r.meta ? 'approval' "
                                f"AND {self._APPROVAL_VALID}", (answer_id,)).fetchone()
        return row["a"] if row else None

    def approvals(self, lapsed: bool = False, limit: int = 500, after: str | None = None) -> list[dict]:
        """Approved answers that still hold, newest approval first; `lapsed=True`: those whose approval
        lapsed because a source changed or expired, with why and when, so reviewers can approve the new answer.
        Page with ``after=<the last answer ID seen>`` (an ID that isn't an approved answer's: nothing)."""
        keyset = sql.SQL("")
        if after:
            keyset = sql.SQL("""AND (r.meta->'approval'->>'approved_at', r.id) <
                        (SELECT a.meta->'approval'->>'approved_at', a.id FROM records a WHERE a.id = %(after)s)""")
        rows = self.conn.execute(
            sql.SQL("""SELECT {} FROM records r WHERE r.kind = 'answer' AND r.meta ? 'approval'
                AND {} ({}) {}
                ORDER BY r.meta->'approval'->>'approved_at' DESC, r.id DESC LIMIT %(limit)s""").format(
                select_sql("records", "r"), sql.SQL("NOT" if lapsed else ""), sql.SQL(self._APPROVAL_VALID), keyset),
            {"limit": limit, "after": after}).fetchall()
        out = []
        for r in rows:
            self._open_read(r)
            out.append({"answer_id": r["id"], "question": r["meta"].get("question"), "answer": r["meta"].get("answer"),
                        "approval": r["meta"]["approval"], "status": r["status"],
                        **(self._lapse(r) if lapsed else {}), **({"unavailable": r["unavailable"]} if "unavailable" in r else {})})
        return out

    @staticmethod
    def _lapse(r: dict) -> dict:
        """Why and when an approval stopped holding (see _APPROVAL_VALID)."""
        approved_at = datetime.fromisoformat(r["meta"]["approval"]["approved_at"])
        changed = r["status"] != "active" or (r["status_changed_at"] is not None and r["status_changed_at"] > approved_at)
        if r["meta"]["approval"].get("lapsed"):  # a relabel (audit F-16)
            because, at = r["meta"]["approval"]["lapsed"], r["status_changed_at"]
        elif changed:
            because, at = r["status_reason"] or f"status changed to {r['status']}", r["status_changed_at"]
        else:  # past its validity
            because, at = "a source's validity ended", r["valid_to"]
        return {"lapsed_because": because, "lapsed_at": at.isoformat() if at else None}

    def cached_answer(self, vector: list[float], model: str, policy: Policy | None = None, threshold: float = 0.9,
                      approved_only: bool = False) -> tuple[Hit, dict | None] | None:
        """The closest cached answer (side index `model`) above `threshold` cosine similarity that the policy
        may read, with its approval if it has one that holds. `approved_only`: only approved answers.

        Only answers active now are served: a point-in-time replay would bring back ones withdrawn since, so
        the policy's `point_in_time` is ignored (its `as_of` still decides validity)."""
        import dataclasses

        policy = dataclasses.replace(policy or Policy(), kinds=("answer",), point_in_time=False)
        hits = self.search_vector(vector, model, policy, k=3 if approved_only else 1,
                                  meta={"approval": {}} if approved_only else None, side_index=True)
        for hit in hits:
            if 1.0 - hit.distance < threshold:
                return None
            if not isinstance((hit.meta or {}).get("answer"), str):
                continue  # no answer to serve: its sealed text can't be opened now, or a damaged value (M5-56)
            approval = self.approval(hit.record_id) if "approval" in hit.meta else None
            if approval or not approved_only:
                return hit, approval
        return None

    def ungrounded_answers(self, since: datetime | str | None = None, limit: int = 500) -> list[dict]:
        """Answers whose grounding check found unsupported claims, newest first."""
        rows = self.conn.execute(
            """SELECT id, meta, status, created_at FROM records
               WHERE kind = 'answer' AND meta->'grounding'->>'grounded' = 'false'
                 AND (%(since)s::timestamptz IS NULL OR created_at >= %(since)s::timestamptz)
               ORDER BY created_at DESC LIMIT %(limit)s""", {"since": since, "limit": limit}).fetchall()
        out = []
        for r in rows:
            self._open_read(r)
            m = r["meta"]
            out.append({"answer_id": r["id"], "asked_by": m.get("asked_by"), "question": m.get("question"),
                        "answer": m.get("answer"), "status": r["status"], "grounding": m["grounding"],
                        "unsupported": [m["answer"][s:e] for s, e in m["grounding"]["unsupported"]]
                                       if isinstance(m.get("answer"), str) else [],
                        **({"unavailable": r["unavailable"]} if "unavailable" in r else {})})
        return out

    def events(self, after: int = 0, limit: int = 100, ops: tuple[str, ...] | None = LIFECYCLE_OPS, *,
               pipelined: bool = False) -> list[dict]:
        """The change feed: logged operations after event `after`, oldest first.

        By default only lifecycle operations (retractions, supersessions, erasures, quarantine, relabels,
        model cutovers), whose `detail` includes the IDs of the answers they affected, and the feed's forks
        (`feed_fork`, below; its `detail` says which IDs the lost history could have handed out). `ops=None` returns
        every operation, writes included. Page with ``after=<last id seen>``.

        Events are listed in the order they were stamped after their transactions committed (ADR-0017): roughly
        commit order, not always ID order. A cursor never moves past an event that commits later, since that event
        is stamped later; nothing outside this ledger's schema delays the feed, and a dump carries it whole.

        After a crash, failover, restore or any PostgreSQL start (0036) the feed forks (migration 0033, roadmap M5-10): event IDs continue past the
        old history's, to at least the database clock in microseconds since 1970, and a cursor naming an event the
        restore lost resumes from the last position both histories share, so its consumer sees some events again; only
        an event that committed in the instant of the restore point, out of ID order, can be missed. The fork's own
        `feed_fork` event follows, in the default feed too: its `lost_from_id` and `floor` bound the IDs of the events
        the restore lost, which a consumer holding them should reconcile.

        `pipelined` sends the stamp and the read together, one round trip, on an autocommit connection outside any
        transaction: one implicit transaction, the read seeing the stamp's positions as it would after its commit. A
        schema the background conversion hasn't reached (no `receiptdb_feed_after`, 0033; GA-6) fails that read, which
        rolls the stamp back with it, and the read is made again the checked way. Inside a transaction (the caller's
        `conn.transaction()` on an autocommit connection too) that failure would abort the caller's transaction, so
        there the checked way is the only one.
        """
        params = {"after": _cursor_id(after), "ops": list(ops) if ops else None, "limit": max(1, min(limit, 1000))}
        read = """SELECT id, at, op, record_id, detail FROM events
                  WHERE feed_seq > {}
                    AND (%(ops)s::text[] IS NULL OR op = ANY(%(ops)s))
                  ORDER BY feed_seq LIMIT %(limit)s"""
        rows = None
        if (pipelined and self.conn.autocommit and psycopg.Pipeline.is_supported()
                and self.conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE):
            try:
                with self.conn.pipeline():
                    self._stamp_feed()  # forks first when the database is a new incarnation
                    cur = self.conn.execute("""SELECT id, at, op, record_id, detail FROM events
                                               WHERE feed_seq > (SELECT receiptdb_feed_after(%(after)s))
                                                 AND (%(ops)s::text[] IS NULL OR op = ANY(%(ops)s))
                                               ORDER BY feed_seq LIMIT %(limit)s""", params)
                rows = cur.fetchall()
            except psycopg.errors.UndefinedFunction:
                rows = None  # before 0033 in this schema: the stamp went back with the read
        if rows is None:
            # The stamp forks first when the database is a new incarnation; the same round trip asks whether the
            # schema has `receiptdb_feed_after` (0033), which a tenant's schema the background conversion hasn't
            # reached lacks (GA-6).
            mapped = self.conn.execute(sql.SQL("SELECT receiptdb_stamp_feed() AS _, {} AS mapped").format(
                sql.SQL(FEED_AFTER_KNOWN))).fetchone()["mapped"]
            # The cursor's position as a scalar subquery: evaluated once, so the feed_seq index seeks to it. A cursor
            # that was archived (ADR-0008) finds no row and starts from the oldest remaining event; one the restore
            # lost, from its fork's last shared position (`receiptdb_feed_after`, 0033). Before 0033, the cursor
            # event's own position.
            position = sql.SQL("(SELECT receiptdb_feed_after(%(after)s))" if mapped
                               else "coalesce((SELECT feed_seq FROM events WHERE id = %(after)s), 0)")
            rows = self.conn.execute(sql.SQL(read).format(position), params).fetchall()
        return [{**r, "at": r["at"].isoformat()} for r in rows]

    def archive_events(self, before, out, batch: int = 50_000, dry_run: bool = False, *, prefix_sql: str | None = None,
                       on_written=None, on_archived=None) -> dict:
        """Write the event log and status history older than `before` to `out` (JSON Lines, a path) and delete them
        from the ledger in batches (ADR-0008, roadmap M2-13). `before` must be at least EVENT_RETENTION_FLOOR_DAYS
        old: the EU AI Act keeps logs six months. What goes is a prefix of the change feed (every event up to the
        first one written at or after `before`), so the feed carries on without a gap, its positions above the
        archived ones (migration 0037), every event archived or not; a consumer whose cursor
        was archived resumes from the oldest remaining event (it may see a few again, never miss one). Answers'
        own content goes by `apply_retention`, as before.

        A ledger with the Enterprise audit chain must archive a prefix of the chain, anchored first: `prefix_sql`
        (the events to archive, as SQL), `on_written` (after the file is written, before the first delete: it signs
        the file and records the cut, so an interrupted run can be finished) and `on_archived` (after the
        deletes, in their last transaction) come from `receipt-ee archive-log`, and plain calls are refused there.
        Returns the counts and the cut."""
        from .labels import _ts
        cutoff = _ts(before)
        floor = self.conn.execute("SELECT %s::timestamptz > now() - make_interval(days => %s) AS recent",
                                  (cutoff, EVENT_RETENTION_FLOOR_DAYS)).fetchone()["recent"]
        if floor:
            raise ReceiptError(f"events younger than {EVENT_RETENTION_FLOOR_DAYS} days are kept (the EU AI Act's six "
                               "months of logs): choose an earlier date")
        chained = self.conn.execute(CHAINED_SQL).fetchone()["c"]
        if chained and prefix_sql is None:
            raise ReceiptError("this ledger's event log is hash-chained (Enterprise): archive it with "
                               "`receipt-ee archive-log`, which anchors the chain at the cut first")
        self._stamp_feed()
        if prefix_sql is None:  # a prefix of the feed: up to the first event written at or after the cut
            prefix_sql = """SELECT id FROM events WHERE feed_seq IS NOT NULL AND feed_seq < coalesce(
                                (SELECT min(feed_seq) FROM events WHERE at >= %(cutoff)s),
                                (SELECT max(feed_seq) + 1 FROM events))"""
        params = {"cutoff": cutoff}
        ids = [r["id"] for r in self.conn.execute(f"SELECT id FROM ({prefix_sql}) p ORDER BY id", params)]
        history = self.conn.execute("SELECT count(*) AS n FROM status_history WHERE at < %(cutoff)s", params).fetchone()["n"]
        out_counts = {"events": len(ids), "status_history": history, "committed": not dry_run}
        if self.conn.execute("SELECT to_regclass('webhook_dead_letters') AS t").fetchone()["t"]:
            # Webhook refusals and dead letters of archived events go with them (the cascade, ADR-0028 E-13): the file
            # carries the events, and the count says what a receiver will no longer be sent.
            out_counts["webhook_dead_letters"] = self.conn.execute(
                "SELECT count(*) AS n FROM webhook_dead_letters WHERE event_id = ANY(%s)", (ids,)).fetchone()["n"]
        if dry_run:
            return out_counts
        import json as _json
        with open(out, "w") as f:  # everything first; nothing is deleted until the file is written
            for i in range(0, len(ids), batch):
                for r in self.conn.execute(sql.SQL("SELECT {} FROM events WHERE id = ANY(%s) ORDER BY id").format(
                        select_sql("events")), (ids[i:i + batch],)):
                    f.write(_json.dumps({"table": "events", **r}, default=str) + "\n")
            for r in self.conn.execute(sql.SQL("SELECT {} FROM status_history WHERE at < %(cutoff)s ORDER BY seq").format(
                    select_sql("status_history")), params):
                f.write(_json.dumps({"table": "status_history", **r}, default=str) + "\n")
        if on_written is not None:  # not in a transaction: it hashes the file first, then records the cut in one statement
            on_written(self, out_counts)
        # The latest cut, one row an erasure reads to mark its certificate (AY-25): written before the first delete, as
        # the archive exists from now on, so a run that dies in the deletes still has it named (BK-4).
        with self.conn.transaction():
            row = self.conn.execute("SELECT value FROM settings WHERE key = 'events_archived_before' FOR UPDATE").fetchone()
            if ids and (row is None or datetime.fromisoformat(row["value"]) < datetime.fromisoformat(cutoff)):
                self.conn.execute("""INSERT INTO settings (key, value) VALUES ('events_archived_before', %s)
                                     ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value""", (cutoff,))
        self._delete_archived(ids, cutoff, batch)
        if on_archived is not None:
            with self.conn.transaction():
                on_archived(self, ids)
        with self.conn.transaction():
            self._log("archive", None, events=len(ids), status_history=history, before=cutoff)
        return out_counts

    def _delete_archived(self, ids: list[int], cutoff, batch: int) -> None:
        """Delete archived events (by ID) and the status history before `cutoff`, a batch per transaction."""
        with self.conn.transaction():
            # A replay's checkpoints before the cut go first (GK-6, `_passages_at`): moving one forward reads the status
            # history after it, which the cut takes. Those at or after it read only what stays.
            self.conn.execute("DELETE FROM passage_totals WHERE at < %s", (cutoff,))
        for i in range(0, len(ids), batch):
            with self.conn.transaction():
                self.conn.execute("DELETE FROM events WHERE id = ANY(%s)", (ids[i:i + batch],))
        while True:
            with self.conn.transaction():
                # The highest seq taken is recorded, so `retire_for_search` knows what history it can no longer read.
                n = self.conn.execute(
                    """WITH d AS (DELETE FROM status_history WHERE seq IN (SELECT seq FROM status_history
                                  WHERE at < %s ORDER BY seq LIMIT %s) RETURNING seq),
                            s AS (INSERT INTO settings (key, value)
                                  SELECT 'status_history_archived_seq', max(seq)::text FROM d HAVING count(*) > 0
                                  ON CONFLICT (key) DO UPDATE
                                  SET value = greatest(settings.value::bigint, EXCLUDED.value::bigint)::text)
                       SELECT count(*) AS n FROM d""", (cutoff, batch)).fetchone()["n"]
            if not n:
                break

    def _feed_position(self, cursor: int, mapped: bool = True) -> int:
        """The feed position a cursor (an event ID) pages from: `receiptdb_feed_after` (migration 0033, which knows the
        feed's forks), or, in a schema the background conversion hasn't reached (`mapped` False), the cursor event's
        own position as before it. One round trip."""
        if mapped:
            return self.conn.execute("SELECT receiptdb_feed_after(%s) AS p", (_cursor_id(cursor),)).fetchone()["p"]
        return self.conn.execute("SELECT coalesce((SELECT feed_seq FROM events WHERE id = %s), 0) AS p",
                                 (cursor,)).fetchone()["p"]

    def feed_forks(self) -> list[dict]:
        """The change feed's forks (migration 0033), oldest first: each `before_seq` (the last position the histories
        share), `lost_from_id` and `floor` (the IDs a lost history could have handed out) and `at`. A fork a writer
        made (the jump) is recorded by the first feed reader: this stamps the feed first, so it is listed."""
        self._stamp_feed()
        row = self.conn.execute("SELECT value FROM settings WHERE key = 'feed_forks'").fetchone()
        return json.loads(row["value"]) if row else []

    def fork_feed(self, force: bool = False) -> dict | None:
        """Fork the change feed (migration 0033) when this incarnation of the database, or this PostgreSQL start
        (0036), hasn't had its fork (the unlogged `feed_floor` reset, `feed_start` naming another start, or a writer's
        jump not yet recorded), or always with `force` (`receipt feed fork`: a dump that carried the unlogged markers,
        loaded into the server it was taken from with no restart, so nothing tells the restored history from the one
        consumers saw). Event IDs continue past the highest the old
        history could have handed out, to at least the database clock in microseconds since 1970; cursors naming a lost
        event resume from the last shared position. Commits with `synchronous_commit = local` (its own transaction:
        never inside a caller's; on an autocommit connection outside one, the statement's implicit transaction, one
        round trip where BEGIN and COMMIT around it made three, as the watch's forks in `incarnation.py`): a fork lost with a later failover is done again at the next incarnation. Returns the
        fork it made (`clock_behind` when the clock was behind the IDs held), or None when there was none to make (a
        writer's jump not yet recorded is recorded, and None returned: that fork is the writer's)."""
        with pooling.savepoint(self.conn):
            fork = self.conn.execute(sql.SQL("SELECT set_config('synchronous_commit', 'local', true) AS _, "
                                             "{}.receiptdb_feed_fork(%s) AS f").format(sql.Identifier(self.schema())),
                                     (force,)).fetchone()["f"]
        if fork is not None:
            fork.pop("reset", None)  # the function's note to the watch's log (0036), not part of the fork's record
        return fork

    def _stamp_feed(self) -> None:
        """Give each committed, unstamped event the next feed position, in event-ID order (ADR-0017): the schema's
        `receiptdb_stamp_feed()` (migration 0012) takes a per-schema lock, then numbers under a fresh snapshot, so
        two readers never hand out the same position. Positions continue from the highest ever handed out, the
        archived ones included (`settings.feed_top`, migration 0037): an archive that takes every event doesn't
        restart them. One round trip; a cheap check when there's nothing to do."""
        self.conn.execute("SELECT receiptdb_stamp_feed()")

    def operational_stats(self, dsr: bool = True, bounded: bool = False) -> dict:
        """What waits in this ledger (metrics and /v1/status, roadmap M1-10): the re-derivation queue's
        pending items and the age of the oldest, and the change-feed events not yet delivered by webhooks (None when
        no webhook has ever been set here) with the age of the oldest, the endpoint's dead letters and how long its
        current failure streak has lasted (ADR-0028), and the events the Enterprise chain hasn't appended yet with the
        age of the oldest (None without the chain; ADR-0009), and each Enterprise connector's last sync (`connectors`,
        None without them; M4-01), the detector's proposals awaiting a decision (`pii`, BZ-26), each import's last run
        (`imports`, BZ-30), the scanner's oldest hold and the deferred DSR requests that can lose a deadline (M5-22),
        and the sealed vectors the last rebuild kept out of search (`vectors_unopened`, M5-53).
        `dsr=False` leaves `dsr` None: the metrics' sampler computes it once a minute and keeps the last between
        (`create_app`'s `dsr_cache`, FR-1). One transaction (a savepoint in a scoped one) with `jit` off: a sample costs
        its plan, never a compile the cost estimate switched on (FR-2). `bounded` (/v1/status) takes each figure under
        `short_lock_wait`: one whose table is locked past STATUS_LOCK_WAIT (a TRUNCATE, a migration) is None."""
        with self.conn.transaction():
            self.conn.execute("SET LOCAL jit = off")
            return self._operational_stats(dsr, self.bounded if bounded else (lambda fn, fallback=None: fn()))

    def _operational_stats(self, dsr: bool, guard: Callable) -> dict:
        def rederive() -> dict:
            q = self.conn.execute("""SELECT count(*) AS n, extract(epoch FROM now() - min(enqueued_at)) AS oldest
                                     FROM rederive_queue WHERE state = 'pending'""").fetchone()
            return {"rederive_pending": q["n"],
                    "rederive_oldest_seconds": float(q["oldest"]) if q["oldest"] is not None else 0.0}
        out = guard(rederive, {"rederive_pending": None, "rederive_oldest_seconds": None})
        out["vectors_unopened"] = guard(self.vectors_unopened)  # kept out of search by the last rebuild (M5-09 F6, M5-53)

        def webhooks() -> dict:
            cursor = self.conn.execute(
                sql.SQL("SELECT value, {} AS mapped FROM settings WHERE key = 'webhook_cursor'").format(
                    sql.SQL(FEED_AFTER_KNOWN))).fetchone()
            w = dict(webhook_pending=None, webhook_lag_seconds=None, webhook_dead_letters=None, webhook_retry_seconds=None)
            if cursor is None:
                return w
            delivered = self._feed_position(int(cursor["value"]), cursor["mapped"])
            n, oldest = self._behind_feed(delivered)
            w.update(webhook_pending=n, webhook_lag_seconds=oldest)
            # The endpoint's dead letters and how long its current failure streak has lasted (ADR-0028), from its rows.
            if self.conn.execute("SELECT to_regclass('webhook_dead_letters') AS t").fetchone()["t"]:
                d = self.conn.execute(
                    """SELECT (SELECT count(*) FROM webhook_dead_letters WHERE cursor_key = 'webhook_cursor'
                                 AND dead_at IS NOT NULL) AS dead,
                              extract(epoch FROM clock_timestamp())::float8
                                - ((SELECT value FROM settings WHERE key = 'webhook_cursor:state')::jsonb->>'streak_since')::float8
                                AS streak""").fetchone()
                w.update(webhook_dead_letters=d["dead"], webhook_retry_seconds=max(0.0, d["streak"] or 0.0))
            return w
        out.update(guard(webhooks, dict(webhook_pending=None, webhook_lag_seconds=None, webhook_dead_letters=None,
                                         webhook_retry_seconds=None)))
        out["siem"] = guard(lambda: self._sink_stats("siem"))
        out["answer_spans"] = guard(lambda: self._sink_stats("spans"))  # M3-07's sinks, in the default schema
        out["openlineage"] = guard(lambda: self._sink_stats("lineage").get("openlineage"))  # M3-08's; None without
        # Events the Enterprise chain hasn't appended yet and the age of the oldest (ADR-0009); None without the chain, or
        # with one from before 0.6.
        out.update(chain_pending=None, chain_lag_seconds=None)
        backlog = guard(self.chain_backlog)
        if backlog is not None:
            out.update(chain_pending=backlog["events"], chain_lag_seconds=backlog["oldest_seconds"])
        out["connectors"] = guard(self._connector_stats)
        out["authz"] = guard(self._authz_stats)
        out["pii"] = guard(self._pii_stats)
        out["imports"] = guard(self._import_stats)
        out["scanner_held_oldest_seconds"] = guard(self._scanner_held_oldest)
        out["dsr"] = guard(self._dsr_stats) if dsr else None
        return out

    def record_import_run(self, prefix: str, run: dict) -> None:
        """An import's run (`importers.import_points`, BZ-30): one `import_run` event with `run` (the store, the
        outcome, the report's counts, the model, the seconds) and the prefix (as `_log_prefix` gives it), and the
        prefix's last run in `settings` (`import_run:<prefix>`, read by `_import_stats`), carrying the success clock
        forward: the last ok run, and the first run there was. One statement, atomic without a transaction of its own."""
        detail = self._chainable({**run, "prefix": self._log_prefix(prefix)})
        self.conn.execute(
            """WITH last AS (SELECT value::jsonb AS v FROM settings WHERE key = %(key)s FOR UPDATE),
                    saved AS (
                      INSERT INTO settings (key, value)
                      SELECT %(key)s, (%(run)s::jsonb || jsonb_build_object(
                                 'at', now(), 'first_at', coalesce((SELECT v->'first_at' FROM last), to_jsonb(now())),
                                 'ok_at', CASE WHEN %(ok)s THEN to_jsonb(now()) ELSE (SELECT v->'ok_at' FROM last) END))::text
                      ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value)
               INSERT INTO events (op, record_id, detail) VALUES ('import_run', NULL, %(detail)s)""",
            {"key": "import_run:" + prefix, "run": json.dumps(run), "ok": run.get("outcome") == "ok",
             "detail": json.dumps(detail)})

    def _import_stats(self) -> dict:
        """Each import's last run here, by its prefix (`receipt import`, BZ-30; `record_import_run` writes the
        `settings` row `import_run:<prefix>`): when it ended and how long ago, its outcome (`ok`, `held`,
        `prune_refused`, `failed` with its error's kind), the report's counts, and how long since a run last ended ok
        (`success_age_seconds`; since the first run, when none has), which the metrics give per source. Empty when
        nothing was imported, or before 0.7."""
        rows = self.conn.execute(
            """SELECT substr(key, length('import_run:') + 1) AS prefix, value::jsonb AS v,
                      extract(epoch FROM now() - (value::jsonb->>'at')::timestamptz)::float8 AS age,
                      extract(epoch FROM now() - coalesce(value::jsonb->>'ok_at', value::jsonb->>'first_at')::timestamptz)
                        ::float8 AS success_age
               FROM settings WHERE starts_with(key, 'import_run:') ORDER BY key""").fetchall()
        return {r["prefix"]: {"store": r["v"].get("store"), "outcome": r["v"].get("outcome"), "at": r["v"].get("at"),
                              "age_seconds": max(0.0, r["age"]), "success_age_seconds": max(0.0, r["success_age"]),
                              "last_ok_at": r["v"].get("ok_at"), "counts": r["v"].get("counts") or {},
                              "answers_affected": r["v"].get("answers_affected"), "model": r["v"].get("model"),
                              "seconds": r["v"].get("seconds"),
                              **({"error": r["v"]["error"]} if r["v"].get("error") else {})} for r in rows}

    def _scanner_held_oldest(self) -> float | None:
        """How long the oldest source a scanner holds has waited for someone to decide (M5-22, FO-2): a hold as
        `SCREEN_HOLD` defines it, so a source quarantined by hand (its old verdicts kept) and what a hold cascades to
        aren't counted (`SCANNER_HELD_SQL`); 0 with nothing held, None before migration 0016."""
        if not self.conn.execute("SELECT to_regclass('scan_verdicts') AS t").fetchone()["t"]:
            return None
        return max(0.0, self.conn.execute(SCANNER_HELD_SQL).fetchone()["oldest"] or 0.0)

    def _dsr_stats(self) -> dict | None:
        """The deferred DSR requests that can lose a deadline (M5-22, FO-1); one a hold or a retention requirement
        defers is lawful and counts in neither. `due`: open requests waiting only on `receipt retention` (`DSR_DUE_SQL`)
        and how long the oldest has waited since it became due; 0 at once with no request open. `unreported`: requests
        of a platform not yet told (`DSR_UNREPORTED_SQL`), since their deferral or completion. The platform-neutral
        route's requests have no one to tell. None before migration 0020."""
        if not self.conn.execute("SELECT to_regclass('dsr_requests') AS t").fetchone()["t"]:
            return None
        due = {"n": 0, "oldest": None}
        if self.conn.execute(DSR_OPEN_SQL).fetchone()["open"]:
            due = self.conn.execute(DSR_DUE_SQL).fetchone()
        told = self.conn.execute(DSR_UNREPORTED_SQL).fetchone()
        return {"due": due["n"], "due_oldest_seconds": max(0.0, due["oldest"] or 0.0),
                "unreported": told["n"], "unreported_oldest_seconds": max(0.0, told["oldest"] or 0.0)}

    def _pii_stats(self) -> dict | None:
        """The detector's proposals awaiting a decision (BZ-26): how many data subjects are proposed and nobody has
        promoted or dismissed, and the age of the oldest proposal, each a person a DSR by that identifier doesn't reach
        until one does (`receipt pii candidates`). None before migration 0023 (its index makes this an index-only scan)."""
        if not self.conn.execute("SELECT to_regclass('subject_candidates_proposed_idx') AS t").fetchone()["t"]:
            return None
        r = self.conn.execute("""SELECT count(DISTINCT subject) AS n, extract(epoch FROM now() - min(found_at))::float8
                                        AS oldest
                                 FROM subject_candidates WHERE status = 'proposed'""").fetchone()
        return {"candidates_proposed": r["n"], "candidates_oldest_seconds": max(0.0, r["oldest"] or 0.0)}

    def _authz_stats(self) -> dict | None:
        """The authorization engine's watcher (Enterprise M4-06, `receiptdb_ee/authz_watch.py`), from its row in the
        default schema (`ee_authz_watch`): the cursor's age, the backlog and the oldest mark's age (a reconcile's own
        marks only once one has failed: a long reconcile isn't a stuck object; nor one waiting for a sync of its
        connector, counted apart as `waiting_on_sync`), the lapses, the last
        reconcile, what in the model no relationship watcher can follow, and the types the feed is read for (`reach`, BZ-33;
        None: every type). None without the table or a row (a tenant's
        schema has the table, empty: one feed serves the deployment)."""
        if not self.conn.execute("SELECT to_regclass('ee_authz_watch') AS t").fetchone()["t"]:
            return None
        r = self.conn.execute(
            """SELECT w.engine, w.poll_seconds, w.lapses, w.last_reconcile_at, w.last_reconcile_seconds, w.reconcile_due,
                      w.reconcile_every_seconds, w.exclusions, w.reach, w.changes,
                      extract(epoch FROM now() - w.advanced_at)::float8 AS age,
                      (SELECT count(*) FROM ee_authz_dirty d WHERE d.engine = w.engine) AS dirty,
                      (SELECT count(*) FROM ee_authz_dirty d WHERE d.engine = w.engine AND d.waiting IS NOT NULL) AS waiting,
                      (SELECT extract(epoch FROM now() - min(d.since))::float8 FROM ee_authz_dirty d
                       WHERE d.engine = w.engine AND (d.reason <> 'reconcile' OR d.attempts > 0)
                         AND d.waiting IS NULL) AS dirty_oldest
               FROM ee_authz_watch w ORDER BY w.engine LIMIT 1""").fetchone()
        if r is None:
            return None
        return {"engine": r["engine"], "cursor_age_seconds": max(0.0, r["age"]), "poll_seconds": r["poll_seconds"],
                "dirty_objects": r["dirty"], "dirty_oldest_seconds": max(0.0, r["dirty_oldest"] or 0.0),
                "waiting_on_sync": r["waiting"],
                "lapses": r["lapses"], "reconcile_due": r["reconcile_due"],
                "last_reconcile_at": r["last_reconcile_at"].isoformat() if r["last_reconcile_at"] else None,
                "last_reconcile_seconds": r["last_reconcile_seconds"],
                "reconcile_every_seconds": r["reconcile_every_seconds"], "exclusions": r["exclusions"] or [],
                "reach": r["reach"], "changes": r["changes"] or {}}

    def _connector_stats(self) -> dict | None:
        """Each Enterprise connector's last sync here (M4-01, `ee_sync_status`): whether one runs, the last outcome and
        its counts, how often it is meant to run, and how long since its copy was last known current
        (`CONNECTOR_SUCCESS_AGE`, M4-28; since the first started, when never), also in intervals, which the alert
        compares with N. None without the connectors' table. `running` is
        whether a session holds the sync's lock (`SyncEngine._lock` in `receiptdb_ee/connectors/sync.py`: the two keys
        `hashtext('receiptdb_ee.sync')` and `hashtext('<schema>/<connector>')`), so a sync whose process died isn't
        running (review BC-7)."""
        if not self.conn.execute("SELECT to_regclass('ee_sync_status') AS t").fetchone()["t"]:
            return None
        # A connector whose readers come from an authorization engine too (M4-06, `ee.connectors` 6): the metrics say
        # when no watcher has a row for it (review BR-10).
        engines = {r["connector"] for r in self.conn.execute(
            """SELECT connector FROM ee_connectors WHERE engine_template IS NOT NULL""")} if self.conn.execute(
            """SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('ee_connectors')
                                  AND attname = 'engine_template' AND NOT attisdropped) AS t""").fetchone()["t"] else set()
        # A connector with a change feed (M4-02, ADR-0030, `ee.connectors` 4): its mode, the last full sync's report and
        # time, the cursor's age, the lapses, the dirty rows and the oldest's age (the stuck alert's input).
        feeds = bool(self.conn.execute("SELECT to_regclass('ee_sync_cursor') AS t").fetchone()["t"])
        # The clock's column (`ee.connectors` 7): a schema whose connectors component is older (its licence no longer
        # includes them, so nothing upgrades it) reads as never caught up, from `first_started_at`.
        caught_up = self.conn.execute(
            """SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('ee_sync_status')
                                  AND attname = 'caught_up_at' AND NOT attisdropped) AS t""").fetchone()["t"]
        status = "ee_sync_status" if caught_up else "(SELECT *, NULL::timestamptz AS caught_up_at FROM ee_sync_status)"
        # A SharePoint connector's site groups (M4-38, `ee.connectors` 9): how many it holds, and the oldest read.
        site_groups = {r["connector"]: {"groups": r["n"], "read_at": r["read_at"].isoformat()} for r in self.conn.execute(
            """SELECT connector, count(*) AS n, min(read_at) AS read_at FROM ee_site_groups GROUP BY connector""")} \
            if self.conn.execute("SELECT to_regclass('ee_site_groups') IS NOT NULL AS t").fetchone()["t"] else {}
        extra = """, s.mode, s.last_full, s.full_every_seconds, c.lapses, c.last_full_at,
                      extract(epoch FROM now() - c.advanced_at)::float8 AS cursor_age,
                      extract(epoch FROM now() - c.last_full_at)::float8 AS full_age,
                      (SELECT count(*) FROM ee_sync_dirty d WHERE d.connector = s.connector) AS dirty,
                      (SELECT count(*) FROM ee_sync_dirty d WHERE d.connector = s.connector AND d.refused_at IS NOT NULL)
                          AS parked,
                      (SELECT extract(epoch FROM now() - min(d.since))::float8 FROM ee_sync_dirty d
                       WHERE d.connector = s.connector) AS dirty_oldest""" if feeds else ""
        rows = self.conn.execute(
            f"""SELECT s.connector, s.interval_seconds, s.outcome, s.report, s.started_at, s.finished_at, s.succeeded_at,
                      s.caught_up_at, {CONNECTOR_SUCCESS_AGE} AS since,
                      EXISTS (SELECT 1 FROM pg_locks l
                              WHERE l.locktype = 'advisory' AND l.granted AND l.objsubid = 2
                                AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
                                AND l.classid = (hashtext('receiptdb_ee.sync')::bigint & 4294967295)::oid
                                AND l.objid = (hashtext(%s || '/' || s.connector)::bigint & 4294967295)::oid) AS running
                      {extra}
               FROM {status} s {"LEFT JOIN ee_sync_cursor c ON c.connector = s.connector" if feeds else ""}
               ORDER BY s.connector""", (self.schema(),)).fetchall()
        return {r["connector"]: {
            "running": r["running"], "outcome": r["outcome"], "interval_seconds": r["interval_seconds"],
            "success_age_seconds": max(0.0, r["since"]), "intervals_since_success": max(0.0, r["since"]) / r["interval_seconds"],
            "succeeded_at": r["succeeded_at"].isoformat() if r["succeeded_at"] else None,
            "caught_up_at": r["caught_up_at"].isoformat() if r["caught_up_at"] else None,
            "started_at": r["started_at"].isoformat(), "finished_at": r["finished_at"].isoformat() if r["finished_at"] else None,
            "last": r["report"], "engine_readers": r["connector"] in engines,
            **({"site_groups": site_groups[r["connector"]]} if r["connector"] in site_groups else {}),
            **({"mode": r["mode"], "last_full": r["last_full"], "full_every_seconds": r["full_every_seconds"],
                "lapses": r["lapses"], "last_full_at": r["last_full_at"].isoformat() if r["last_full_at"] else None,
                "full_sync_age_seconds": max(0.0, r["full_age"]) if r["full_age"] is not None else None,
                "cursor_age_seconds": max(0.0, r["cursor_age"]) if r["cursor_age"] is not None else None,
                "dirty_items": r["dirty"], "parked_items": r["parked"],
                "dirty_oldest_seconds": max(0.0, r["dirty_oldest"] or 0.0)}
               if feeds else {})} for r in rows}

    def _sink_stats(self, prefix: str) -> dict:
        """Each sink's backlog here, from its cursor (`<prefix>:<sink>`: `siem` for the SIEM sinks of roadmap M3-22,
        `spans` for M3-07's answer spans, `lineage` for M3-08's OpenLineage export), state and dead letters: the events after its cursor and the oldest's age, its
        dead letters and its failure streak. {} with no sink."""
        out = {}
        for c in self.conn.execute(
                sql.SQL("SELECT key, value, {} AS mapped FROM settings WHERE key ~ %s ORDER BY key").format(
                    sql.SQL(FEED_AFTER_KNOWN)),
                (f"^{prefix}:[a-z]+$",)).fetchall():
            delivered = self._feed_position(int(c["value"]), c["mapped"])
            n, oldest = self._behind_feed(delivered)
            d = self.conn.execute(
                """SELECT (SELECT count(*) FROM webhook_dead_letters WHERE cursor_key = %(k)s AND dead_at IS NOT NULL) AS dead,
                          extract(epoch FROM clock_timestamp())::float8
                            - ((SELECT value FROM settings WHERE key = %(k)s || ':state')::jsonb->>'streak_since')::float8
                            AS streak""", {"k": c["key"]}).fetchone()
            out[c["key"][len(prefix) + 1:]] = {"pending": n, "lag_seconds": oldest, "dead_letters": d["dead"],
                                            "retry_seconds": max(0.0, d["streak"] or 0.0)}
            if prefix == "spans":  # an erasure the tool refused to apply: its traces stay there (AY-10)
                from .answer_spans import erasures_refused
                out[c["key"][len(prefix) + 1:]]["erasures_refused"] = erasures_refused(self, c["key"], c["mapped"])
        return out

    def _behind_feed(self, position: int, where: str = "", params: dict | None = None) -> tuple[int, float]:
        """How many events the change feed holds after `position`, the unstamped ones included (they come after every
        stamped one), that also match `where`; and the age of the oldest in seconds (0 when none). Two halves, each on
        its feed index (`events_unstamped_idx`, `events_feed_seq_idx`), under a generic plan too: as one predicate,
        `feed_seq IS NULL OR feed_seq > ...`, the planner walked every event by its primary key or a seq scan on every
        `/metrics` scrape and `/v1/status`, per tenant (finding AF-1; 36 ms and 416,000 buffers at 200,000 events).
        The stamped half reads `feed_seq > position` behind OFFSET 0, and `where` filters what it returns: beside it, a
        generic plan has `where`'s own ranges at the same guessed selectivity (the chain's `id > floor`, a third of the
        table either way), and chose between the two indexes by their size. With the primary key no larger than the
        feed index (freshly built: a restore, a REINDEX) it walked every event above the floor by the primary key again
        (2026-12-01, CI on #295). And the range is closed, `feed_seq <= <the last bigint>`, a parameter too: a generic
        plan guesses an open range at a third of the table, and where `feed_seq` no longer follows the heap's order (a
        vacuum between two of the chainer's rounds: the second's row versions fill the space the first's left) a third
        of the table through the feed index cost more than a sequential scan, which read every event (the same test,
        about one run in 300). A range closed between two parameters is guessed at half a percent, where the feed
        index wins whatever the heap's order.
        One state costs more behind the fence than planned for its values without it: a chain installed over events
        nothing had stamped (no feed reader: every event is after its position and none above its floor) reads them
        all, where `id > floor` by the primary key read none, until the chain's first event moves its position past
        them. The chainer's own round reads them all in that state too, under its generic plan (12 ms a round and a scrape
        at 200,000 events, 2026-12-01)."""
        extra = f" AND {where}" if where else ""
        r = self.conn.execute(
            f"""SELECT count(*) AS n, extract(epoch FROM now() - min(at)) AS oldest FROM (
                    SELECT at FROM events WHERE feed_seq IS NULL{extra}
                    UNION ALL
                    SELECT at FROM (SELECT * FROM events WHERE feed_seq > %(position)s AND feed_seq <= %(feed_end)s
                                    OFFSET 0) events
                    WHERE true{extra}) behind""",
            {**(params or {}), "position": position, "feed_end": 2**63 - 1}).fetchone()
        return r["n"], float(r["oldest"]) if r["oldest"] is not None else 0.0

    def chain_backlog(self) -> dict | None:
        """Events the Enterprise tamper-evident chain hasn't appended yet (ADR-0009): how many (`events`), and how far
        behind the chain is in seconds (`oldest_seconds`, 0 when none wait): the lesser of the oldest one's age and the
        time since every event committed before it was chained (`ee_event_chain.complete_at`, EE migration
        `audit_chain/0003`). An event's age counts from its transaction's start, so a long write transaction alone
        would read as lag; a stalled or overrun chainer grows both. None without the chain, or with one from before
        0.6 (no reached position: the trigger chained every event as it was written). What `/metrics` and `/v1/status`
        report and `receiptdb_ee.audit_chain.pending` returns; `audit_chain.UNCHAINED` names the same events as one
        predicate, for reading them."""
        if not self.conn.execute("""SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attname = 'complete_at' AND NOT attisdropped
                                       AND attrelid = to_regclass(format('%I.ee_event_chain', current_schema()))) AS c""").fetchone()["c"]:
            return None
        chain = self.conn.execute("""SELECT coalesce(prechain_max_id, 0) AS floor_id, feed_seq_upto,
                                            extract(epoch FROM now() - complete_at) AS since_complete
                                     FROM ee_event_chain WHERE id = 1""").fetchone()
        n, oldest = self._behind_feed(chain["feed_seq_upto"], "hash IS NULL AND chain_seq IS NULL AND id > %(floor_id)s",
                                      {"floor_id": chain["floor_id"]})
        if n and chain["since_complete"] is not None:
            oldest = min(oldest, float(chain["since_complete"]))
        return {"events": n, "oldest_seconds": oldest}

    def followups(self, since: datetime | str | None = None, limit: int = 500,
                  include_resolved: bool = False) -> list[dict]:
        """Answers that are no longer valid, for following up with the people who were given them.

        Each has the question and answer, who asked and when, why it changed, and `current_inputs`:
        the current versions of the passages it was built on (empty when they were withdrawn), so the
        question can be asked again against today's sources. Newest change first; `since` filters on
        when the answer's status changed. Answers already re-answered (see `reanswer`) are left out
        unless `include_resolved`.
        """
        # Through status_history (its answers' changes to superseded or retracted are indexed, newest first),
        # not an index on `records`: none may reference status columns, so status changes stay HOT updates
        # (migration 0008, roadmap M2-15). An answer counts when that change is still its latest: no later one
        # (through status_history_record_idx), and of two in one transaction (the same `at`) the one whose
        # status the record has now. Not `r.status_changed_at = h.at`, which says the same but which the
        # planner estimates at one row, then reads and sorts every stale answer (H-008 again). OFFSET 0 keeps the "no
        # later one" a lookup per change read, newest first, until the limit: as a join (which the planner makes of a
        # plain NOT EXISTS) it read the whole history and every stale answer, then sorted them, once the history
        # had current statistics (2026-12-01, `tests/hunt/probe_soak_ops.py`: 11,890 rows and 627 answers for 50).
        rows = self.conn.execute(
            sql.SQL("""SELECT {} FROM status_history h JOIN records r ON r.id = h.record_id
               WHERE h.kind = 'answer' AND h.new_status IN ('superseded', 'retracted') AND r.status = h.new_status
               AND NOT EXISTS (SELECT 1 FROM status_history l WHERE l.record_id = h.record_id AND l.at > h.at OFFSET 0)
               AND (%(since)s::timestamptz IS NULL OR h.at >= %(since)s::timestamptz)
               AND (%(resolved)s OR NOT EXISTS (SELECT 1 FROM supersessions s WHERE s.old_id = r.id))
               ORDER BY h.at DESC LIMIT %(limit)s""").format(select_sql("records", "r")),
            {"since": since, "limit": limit, "resolved": include_resolved}).fetchall()
        # Two changes to one answer in one transaction share an `at` (retracted, restored, retracted again):
        # neither is later than the other, so both rows pass. Keep the first.
        seen: set[str] = set()
        rows = [r for r in rows if not (r["id"] in seen or seen.add(r["id"]))]
        out = []
        parents: dict[str, list[dict]] = defaultdict(list)  # every answer's inputs, in one query
        for p in self.conn.execute(
                """SELECT ed.child, p.id, p.status FROM edges ed JOIN records p ON p.id = ed.parent
                   WHERE ed.child = ANY(%s) ORDER BY p.created_at, p.id""", ([r["id"] for r in rows],)):
            parents[p["child"]].append(p)
        versions: dict[str, list[str]] = {}  # answers often share inputs: resolve each once
        for r in rows:
            self._open_read(r)
            meta = r["meta"] or {}
            inputs, replaced = self._rebuild_inputs(r["id"], parents[r["id"]], versions)
            out.append({"answer_id": r["id"], "asked_by": meta.get("asked_by"), "question": meta.get("question"),
                        "answer": meta.get("answer"), "answered_at": meta.get("answered_at"), "status": r["status"],
                        "reason": r["status_reason"],
                        "changed_at": r["status_changed_at"].isoformat() if r["status_changed_at"] else None,
                        "current_inputs": inputs, "replaced": replaced, **({"unavailable": r["unavailable"]} if "unavailable" in r else {})})
        return out

    def reanswer(self, answer_id: str, answer: str, transform: str, inputs: list[str] | None = None,
                 same: Callable[[str, str], bool] | None = None, destination: str | None = None,
                 grounding=None) -> dict:
        """Answer a follow-up again: record `answer` as a new answer to the same question, for the same
        person, built on `inputs` (default: the current versions of the old answer's sources), and link
        the old answer to it. Returns what changed, for telling the person only if it matters:

            {"answer_id", "new_answer_id", "asked_by", "question", "old_answer", "new_answer",
             "changed", "diff"}

        `same(old, new)` decides whether the answer changed (default: the same text after normalizing
        case, spacing and punctuation; `receiptdb.integrations.anthropic.ClaudeSameAnswer` judges
        meaning instead). A `reanswer` event, with `changed`, goes to the change feed and webhooks.
        """
        from .answerdiff import diff_words, same_text
        old = self._record(answer_id)
        if old["kind"] != "answer":
            raise ReceiptError(f"{answer_id[:10]} is a {old['kind']}, not an answer")
        meta = old["meta"] or {}
        if self._answer_unopened(answer_id):  # never a new answer to the marker, or a diff against it (M5-09 F6)
            raise ReceiptError(f"answer {answer_id[:10]} can't be opened (its key destroyed, or not in the key store)")
        if inputs is None:
            inputs, _ = self._rebuild_inputs(answer_id)
            if not inputs:
                raise ReceiptError(f"{answer_id[:10]}'s sources were all withdrawn: nothing to answer it from")
        changed = not (same or same_text)(meta.get("answer") or "", answer)
        with self.conn.transaction():
            # The new answer repeats the old question, so it keeps every restriction the old answer had,
            # whatever inputs it's built on (audit F-11).
            kept = {"license": old["license"], "trust": TRUST_NAMES[old["trust"]], "pii": old["pii"],
                    **({"readers": old["acl"]} if old["acl"] else {}),
                    **({"egress": old["egress"]} if old.get("egress") else {}),
                    **({"subjects": [s for s in old["subjects"] if not Hasher.is_hashed(s)]} if old["subjects"] else {})}
            new_id = self.record_answer(meta.get("question") or "", answer, inputs, transform,
                                        asked_by=meta.get("asked_by") or "user", destination=destination,
                                        grounding=grounding, extra_meta={"reanswer_of": answer_id}, labels=kept)
            self._link_versions([answer_id], [new_id])
            self._log("reanswer", new_id, answer=answer_id, changed=changed, answers=[answer_id, new_id])
        return {"answer_id": answer_id, "new_answer_id": new_id, "asked_by": meta.get("asked_by"),
                "question": meta.get("question"), "old_answer": meta.get("answer"), "new_answer": answer,
                "changed": changed, "diff": diff_words(meta.get("answer") or "", answer)}

    def reanswer_followups(self, handler: Callable, transform: str, same: Callable[[str, str], bool] | None = None,
                           limit: int = 100, destination: str | None = None, grounding=None) -> dict:
        """Re-answer every follow-up with `handler(question, passages) -> answer text`, where `passages`
        are the current versions of the old answer's sources (records with `payload`). Returns
        {"changed": [...], "unchanged": [...], "withdrawn": [...], "failed": [...]}: the first three
        are results as from `reanswer` (withdrawn: the follow-up, whose sources are gone); a handler
        that raises is reported under "failed" and the rest continue."""
        report: dict = {"changed": [], "unchanged": [], "withdrawn": [], "failed": []}
        for f in self.followups(limit=limit):
            if not f["current_inputs"]:
                report["withdrawn"].append(f)
                continue
            if self._answer_unopened(f["answer_id"]):  # the handler would get the marker as the question
                report["failed"].append({**f, "error": "ReceiptError: the answer can't be opened (its key destroyed, "
                                                       "or not in the key store)"})
                continue
            passages = []
            for r in self.conn.execute("SELECT id, kind, payload, transform, meta FROM records WHERE id = ANY(%s)",
                                       (f["current_inputs"],)):
                stored = r["payload"]
                if not self._unopened(stored, self._open_row(r)["payload"]):  # a marker isn't a passage
                    passages.append(r)
            if not passages:  # every source sealed and unopenable: an answer from nothing would supersede the old one
                report["failed"].append({**f, "error": "ReceiptError: none of its sources can be opened (a key "
                                                       "destroyed, or not in the key store)"})
                continue
            try:
                text = handler(f["question"], passages)
                result = self.reanswer(f["answer_id"], text, transform, f["current_inputs"], same=same,
                                       destination=destination, grounding=grounding)
            except Exception as e:  # noqa: BLE001 - one failure mustn't stop the rest
                report["failed"].append({**f, "error": f"{type(e).__name__}: {e}"})
                continue
            report["changed" if result["changed"] else "unchanged"].append(result)
        return report

    def supersede_ids(self, ids: list[str], reason: str, dry_run: bool = False) -> Impact:
        """Supersede specific records and everything derived from them."""
        _check_reason(reason)
        return self._cascade(
            "SELECT unnest(%(ids)s::text[])", {"ids": list(ids)}, "superseded", reason, "supersede_ids", dry_run,
        )

    def retract_ids(self, ids: list[str], reason: str, dry_run: bool = False) -> Impact:
        """Retract specific records (of any kind) and everything derived from them."""
        _check_reason(reason)
        return self._cascade(
            "SELECT unnest(%(ids)s::text[])", {"ids": list(ids)}, "retracted", reason, "retract_ids", dry_run,
        )

    def mark_stale(self, transform: str, reason: str, dry_run: bool = False) -> Impact:
        """Mark everything produced by `transform` (and its descendants) stale."""
        _check_reason(reason)
        return self._cascade(
            "SELECT id FROM records WHERE transform = %(transform)s",
            {"transform": transform}, "stale", reason, "mark_stale", dry_run,
        )

    def _index_models(self) -> list[str]:
        """Every model the main search index has used: the active one and each a cutover switched from or to."""
        row = self.conn.execute("SELECT value FROM settings WHERE key = 'index_models'").fetchone()
        models = set(json.loads(row["value"])) if row else set()
        active = self.active_model()
        return sorted(models | ({active} if active else set()))

    def pending_reembed(self, embedder: Embedder) -> list[str]:
        """Active records embedded under a model the search index has used that lack an embedding under
        `embedder.model`: before a cutover, those of the active model; after one, also any a writer embedded under the
        old model just as it switched (the 0.5 gate, G-8), which the next backfill brings over."""
        rows = self.conn.execute(
            """SELECT DISTINCT p.id FROM records p
               JOIN edges ed ON ed.parent = p.id
               JOIN records e ON e.id = ed.child
               WHERE e.kind = 'embedding' AND e.status = 'active' AND e.embedding_model = ANY(%(models)s)
                 AND e.embedding_model <> %(new)s AND p.status = 'active'
                 AND NOT EXISTS (
                     SELECT 1 FROM edges ed2 JOIN records e2 ON e2.id = ed2.child
                     WHERE ed2.parent = p.id AND e2.kind = 'embedding'
                       AND e2.embedding_model = %(new)s AND e2.status = 'active')""",
            {"models": self._index_models(), "new": embedder.model},
        ).fetchall()
        return [r["id"] for r in rows]

    def backfill(self, embedder: Embedder) -> int:
        """Build a shadow index for `embedder.model`. Search keeps using the active model meanwhile."""
        pending = self.pending_reembed(embedder)
        for rid in pending:
            self.embed(rid, embedder)
        return len(pending)

    def cutover(self, embedder: Embedder) -> Impact:
        """Atomically switch the active index model and mark the old model's embeddings stale.

        Refused while any active record lacks an embedding under the new model. The check runs again inside the
        switch's transaction, under a SHARE lock on `vectors` (roadmap M2-10): embedding writes in flight finish
        first and new ones wait until the switch commits, so nothing embedded under the old model in between is
        left with only a stale embedding. Vector writes pause for the switch (its stale-marking included)."""
        old = self.active_model()
        if old == embedder.model:
            return Impact("cutover", committed=True)
        missing = self.pending_reembed(embedder)  # early, before the index build; checked again under the lock
        if missing:
            raise ReceiptError(f"{plural(len(missing), 'record')} {'lacks' if len(missing) == 1 else 'lack'} a "
                               f"{embedder.model} embedding; run backfill() first")
        # The new model needs an index where the old one had one, or where the corpus is big enough to need
        # one; built before the switch, so search stays fast the moment it flips (issue hunt FB2-2).
        old_indexed = old is not None and self.ann_index_state(old)["state"] != "missing"
        if old_indexed or self.ann_index_state(embedder.model)["needed"]:
            with self._build_turn(f"the cutover's {embedder.model} index build"):  # one build at a time (GH-14)
                self.create_ann_index(embedder.model)
        with self.conn.transaction():
            self.conn.execute("LOCK TABLE vectors IN SHARE MODE")  # every embedding write inserts here
            missing = self.pending_reembed(embedder)
            if missing:
                one = len(missing) == 1
                raise ReceiptError(f"{plural(len(missing), 'record')} {'was' if one else 'were'} embedded under {old} while "
                                   f"the cutover ran and {'lacks' if one else 'lack'} a {embedder.model} embedding; run "
                                   "backfill() again, then cutover")
            self.conn.execute(
                "UPDATE settings SET value = %s WHERE key = 'active_embedding_model'", (embedder.model,)
            )
            self.conn.execute("""INSERT INTO settings (key, value) VALUES ('index_models', %(v)s)
                                 ON CONFLICT (key) DO UPDATE SET value = (
                                     SELECT to_jsonb(ARRAY(SELECT DISTINCT jsonb_array_elements_text(
                                         settings.value::jsonb || %(v)s::jsonb) ORDER BY 1))::text)""",
                              {"v": json.dumps([old, embedder.model])})
            impact = self.mark_stale(f"embed:{old}", f"superseded by {embedder.model}")
            self._log("cutover", None, old=old, new=embedder.model)
        _forget_search_cfg(self.schema())
        if old_indexed:  # the old model's embeddings are stale now: its index is dead weight
            self.drop_ann_index(old)
        # A writer that read the old model as active just before the switch embeds under it just after; the lock above
        # can't wait for what it hasn't started. Bring those over now; any later ones, the next backfill (G-8).
        self.backfill(embedder)
        impact.op = "cutover"
        return impact

    # --------------------------------------------------------------- explain

    def _ancestry(self, root: str) -> tuple[dict[str, list[str]], dict[str, dict], bool]:
        """Every ancestor of `root`: parent lists by child, the records by ID, and whether the walk stopped at
        ANCESTRY_MAX_EDGES. Only what explain and lineage show is fetched: labels, status, the start of
        the content (sealed content whole, so it can be opened), and the question and asker of answers."""
        edges = self.conn.execute(
            """WITH RECURSIVE up(child, parent) AS (
                   SELECT child, parent FROM edges WHERE child = %s
                   UNION
                   SELECT e.child, e.parent FROM edges e JOIN up ON e.child = up.parent)
               SELECT child, parent FROM up LIMIT %s""",
            (root, ANCESTRY_MAX_EDGES + 1),
        ).fetchall()
        truncated = len(edges) > ANCESTRY_MAX_EDGES
        edges = edges[:ANCESTRY_MAX_EDGES]
        parents: dict[str, list[str]] = defaultdict(list)
        for e in edges:
            parents[e["child"]].append(e["parent"])
        ids = {root} | {e["parent"] for e in edges}
        rows = {r["id"]: self._open_read(r) for r in self.conn.execute(
            """SELECT id, kind, status, status_reason, status_changed_at, transform, uri, trust, license, ai_generated,
                      unknown_provenance, pii, origins, acl, subjects, valid_from, valid_to, egress,
                      CASE WHEN payload LIKE %s THEN payload ELSE left(payload, 1000) END AS payload,
                      jsonb_strip_nulls(jsonb_build_object('question', meta->'question', 'asked_by', meta->'asked_by',
                                                           'recheck', meta->'recheck')) AS meta
               FROM records WHERE id = ANY(%s)""", (SEALED_PREFIX + "%", list(ids)))}
        return parents, rows, truncated

    def lineage(self, rid: str, policy: "Policy | None" = None, exact: bool = False, max_text: int = 240) -> dict:
        """The derivation tree of a record as data: ``{"root", "nodes": {id: node}, "parents": {id: [ids]}}``.

        The structured form of `explain`, with the same rule: with a `policy`, ancestors the caller
        can't read appear only as ``{"id", "kind", "restricted": true}``.
        """
        policy = self._constrain(policy)
        root = self.get(rid, policy, exact)["id"]
        parents, rows, truncated = self._ancestry(root)
        nodes = {}
        for node_id, r in rows.items():
            if policy is not None and not can_read(r, policy):
                nodes[node_id] = {"id": node_id, "kind": r["kind"], "restricted": True}
                continue
            hide = _withheld(r, policy)
            # Content that can't be opened now has empty text, and says why in `unavailable` (M5-56).
            text = (r["uri"] or (WITHDRAWN if hide else r["payload"]) or "").replace("\n", " ")
            meta = {k: WITHDRAWN if hide and k in SEALED_META_KEYS else v for k, v in (r["meta"] or {}).items()}
            nodes[node_id] = {
                "id": node_id, "kind": r["kind"], "status": r["status"], "status_reason": r["status_reason"],
                "status_changed_at": r["status_changed_at"].isoformat() if r["status_changed_at"] else None,
                "transform": r["transform"], "uri": r["uri"],
                "text": text if len(text) <= max_text else text[: max_text - 1] + "…",
                "question": meta.get("question"), "asked_by": meta.get("asked_by"), "recheck": meta.get("recheck"),
                "labels": {"trust": TRUST_NAMES[r["trust"]], "license": r["license"], "readers": r["acl"],
                           "ai_generated": r["ai_generated"], "pii": r["pii"],
                           "unknown_provenance": r["unknown_provenance"]},
                "restricted": False,
                **({"unavailable": r["unavailable"]} if "unavailable" in r and not hide else {}),
            }
        return {"root": root, "nodes": nodes,
                "parents": {c: sorted(ps, key=lambda p: rows[p]["kind"]) for c, ps in parents.items()},
                "truncated": truncated,  # stopped at ANCESTRY_MAX_EDGES: the farthest ancestors are missing
                # The names behind the `group:id:…` readers shown above (Enterprise identity sync; else empty).
                "principal_names": self._shown_principals(r for r in rows.values() if policy is None or can_read(r, policy)) or {}}

    def history(self, rid: str) -> list[dict]:
        """Every status change of a record, oldest first. Changes before status history was kept (0.3)
        show only each record's last one, as from active."""
        rows = self.conn.execute("""SELECT old_status, new_status, reason, at FROM status_history
                                    WHERE record_id = %s ORDER BY at, seq""", (rid,)).fetchall()
        return [{"from": r["old_status"], "to": r["new_status"], "reason": r["reason"], "at": r["at"].isoformat()}
                for r in rows]

    def explain(self, rid: str, max_payload: int = 60, policy: "Policy | None" = None, exact: bool = False) -> str:
        """Render the full derivation tree (ancestors) of a record. With a `policy`, ancestors the caller
        can't read are shown only as "[restricted]", without their content, URI or labels."""
        policy = self._constrain(policy)
        root = self.get(rid, policy, exact)["id"]
        parents, rows, truncated = self._ancestry(root)
        names = self._shown_principals(rows.values())  # group IDs rendered as names
        lines: list[str] = []
        shown: set[str] = set()  # a shared ancestor is drawn once; later it's a reference (audit F-18: was 2^n)
        # Depth-first with an explicit stack: a chain of thousands of derivations renders without recursion
        # (issue hunt FB-9). Each entry: (node, prefix, last among its siblings, the root).
        stack: list[tuple[str, str, bool, bool]] = [(root, "", True, True)]
        while stack and len(lines) < EXPLAIN_MAX_LINES:
            node, prefix, last, top = stack.pop()
            r = rows[node]
            head = "" if top else prefix + ("└─ " if last else "├─ ")
            if node in shown:
                lines.append(f"{head}{r['kind']} {node[:10]} (see above)")
                continue
            shown.add(node)
            if policy is not None and not can_read(r, policy):
                lines.append(f"{head}{r['kind']} [restricted]")
                continue
            text = r["uri"] or (WITHDRAWN if _withheld(r, policy) else r["payload"])
            if text is None:  # sealed content that can't be opened now: why, never its marker as the text (M5-56)
                shown_text = f"(content unavailable: {r['unavailable']})"
            else:
                text = text.replace("\n", " ")
                shown_text = '"' + (text if len(text) <= max_payload else text[: max_payload - 1] + "…") + '"'
            status = "" if r["status"] == "active" else f" !{r['status'].upper()}"
            lines.append(f"{head}{r['kind']} {node[:10]} ({r['transform']}) {_labels(r).describe(names)}{status}  {shown_text}"
                         + _rechecked((r["meta"] or {}).get("recheck")))
            kids = sorted(parents.get(node, []), key=lambda p: rows[p]["kind"])
            child_prefix = "" if top else prefix + ("   " if last else "│  ")
            for i, p in reversed(list(enumerate(kids))):  # pushed last-first, so the first child renders next
                stack.append((p, child_prefix, i == len(kids) - 1, False))
        if len(lines) >= EXPLAIN_MAX_LINES:
            lines.append(f"… truncated at {EXPLAIN_MAX_LINES} lines (see lineage() for the full graph)")
        elif truncated:
            lines.append(f"… the derivation graph was cut at {ANCESTRY_MAX_EDGES} edges: the farthest ancestors are not shown")
        return "\n".join(lines)

    def list_records(self, kind: str | None = None, status: str | None = None, uri: str | None = None,
                     limit: int = 50, before: str | None = None, policy: "Policy | None" = None,
                     after: str | None = None, unknown_provenance: bool | None = None,
                     exclude_kinds: Sequence[str] | None = None) -> list[dict]:
        """Recent records, newest first, optionally filtered. `uri` matches sources' URI or any origin;
        `unknown_provenance` True or False keeps only records with or without that label (M3-17, M3-13);
        `exclude_kinds` leaves those kinds out (the explorer's list without chunks, parts and embeddings).
        With a `policy`, only records the caller can read are returned. Page with ``after=<last id seen>``
        (records written in one transaction share a timestamp, so `before` alone can skip some)."""
        policy = self._constrain(policy)
        where, params = [], {"limit": limit}
        if policy is not None:
            where += _acl_where(policy, "records", params)
        if kind:
            where.append("kind = %(kind)s")
            params["kind"] = kind
        if exclude_kinds:
            # The ledger's own kinds as constants, so the planner can prove a partial index's predicate (0035's,
            # without chunks, parts and embeddings) against a parameter it wouldn't; any other kind as a parameter.
            known = sorted({k for k in exclude_kinds if k in RECORD_KINDS})
            other = sorted({k for k in exclude_kinds if k not in RECORD_KINDS})
            if known:
                where.append("kind NOT IN (" + ", ".join(f"'{k}'" for k in known) + ")")
            if other:
                where.append("kind <> ALL(%(exclude_kinds)s::text[])")
                params["exclude_kinds"] = other
        if status:
            where.append("status = %(status)s")
            params["status"] = status
        if uri:
            where.append("origins @> ARRAY[%(uri)s]")  # a source's origins are its own URI
            params["uri"] = uri
        if unknown_provenance is not None:
            where.append("unknown_provenance = %(unknown)s")
            params["unknown"] = unknown_provenance
        if before:
            where.append("created_at < %(before)s")
            params["before"] = before
        if after:
            where.append("(created_at, id) < (SELECT created_at, id FROM records WHERE id = %(after)s)")
            params["after"] = after
        return [self._open_read(r, policy) for r in self.conn.execute(
            f"""SELECT {RECORDS} FROM records {'WHERE ' + ' AND '.join(where) if where else ''}
                ORDER BY created_at DESC, id DESC LIMIT %(limit)s""", params).fetchall()]

    def list_readable(self, kind: str, policy: "Policy | None" = None, meta: dict | None = None, limit: int | None = 500,
                      after: str | None = None, count: bool = False, order: bool = True,
                      meta_any: list[dict] | None = None, distinct: str | None = None) -> "list[dict] | list[str] | int":
        """Active records of `kind` that `policy` lets the caller read (labels, validity, access, egress and its
        `kinds`, as a search applies them, not access alone as `list_records` does), newest first; `meta` keeps those
        whose metadata contains those key/value pairs, `meta_any` those that contain any one of these dicts; page with
        ``after=<last id seen>``. `count=True` returns how many match instead (M4-19: the Haystack store's
        `count_documents` and `filter_documents`). `order=False` returns the matches unsorted, which a lookup by
        metadata wants (sorting walks the ordering index until it meets the row: review BV-3); `limit=None` returns
        them all. `distinct=<key>` returns the distinct values of that metadata key among the matches, sorted (the
        Semantic Kernel store's collection names under its policy, BY-8)."""
        policy = self._constrain(policy)
        params: dict = {"kind": kind, "limit": limit}
        where = ["r.kind = %(kind)s"]
        if policy is not None:
            where.append(_active_where(policy, "r", params))
            if policy.kinds:
                where.append("r.kind = ANY(%(kinds)s)")
                params["kinds"] = list(policy.kinds)
            where += _label_where(policy, "r", params)
        else:
            where.append("r.status = 'active'")
        if meta:
            where.append("r.meta @> %(meta)s::jsonb AND r.meta <> '{}'::jsonb")  # the second: records_meta_idx is partial
            params["meta"] = json.dumps(meta)
        if meta_any is not None:
            where.append("r.meta @> ANY(%(meta_any)s::jsonb[]) AND r.meta <> '{}'::jsonb")
            params["meta_any"] = [json.dumps(m) for m in meta_any]
        if after:
            if not order:
                raise ValueError("paging with after= needs order=True")
            where.append("(r.created_at, r.id) < (SELECT created_at, id FROM records WHERE id = %(after)s)")
            params["after"] = after
        clause = " AND ".join(where)
        if count:
            return self.conn.execute(f"SELECT count(*) AS n FROM records r WHERE {clause}", params).fetchone()["n"]
        if distinct is not None:
            params["key"] = distinct
            return [r["v"] for r in self.conn.execute(
                f"SELECT DISTINCT r.meta->>%(key)s AS v FROM records r WHERE {clause} AND r.meta ? %(key)s "
                "AND r.meta <> '{}'::jsonb ORDER BY 1", params).fetchall()]
        sort = " ORDER BY r.created_at DESC, r.id DESC" if order else ""
        cap = " LIMIT %(limit)s" if limit is not None else ""
        return [self._open_read(r, policy) for r in self.conn.execute(  # never a marker as content (M5-56)
            f"SELECT {columns('records', 'r')} FROM records r WHERE {clause}{sort}{cap}", params).fetchall()]

    def descendants(self, rid: str, limit: int = 500, policy: "Policy | None" = None, exact: bool = False,
                    after: str | None = None) -> list[dict]:
        """Everything derived from a record, any status, nearest first (with `policy`: only readable ones),
        `limit` at a time: page with `after` = the last record ID of the previous page. The walk covers at
        most DESCENDANTS_MAX records; only the page's records are fetched in full (issue hunt FB-10)."""
        policy = self._constrain(policy)
        root = self.get(rid, policy, exact)["id"]
        depth, frontier = {}, [root]
        while frontier and len(depth) < DESCENDANTS_MAX:  # breadth-first: each record once, at its shortest depth
            children = self.conn.execute(  # one indexed lookup per parent, however stale the statistics (OFFSET 0: see embed_many)
                """SELECT DISTINCT ed.child FROM unnest(%s::text[]) u(id)
                   CROSS JOIN LATERAL (SELECT child FROM edges WHERE parent = u.id OFFSET 0) ed""", (frontier,)).fetchall()
            level = max((depth[f] for f in frontier if f in depth), default=0) + 1
            frontier = [c["child"] for c in children if c["child"] not in depth]
            for c in frontier:
                depth[c] = level
        params: dict = {"ids": list(depth)}
        acl = _acl_where(policy, "records", params) if policy is not None else []
        order = self.conn.execute(  # IDs and kinds only, for the order and the access check
            f"SELECT id, kind FROM records WHERE id = ANY(%(ids)s){''.join(' AND ' + w for w in acl)}", params).fetchall()
        order.sort(key=lambda r: (depth[r["id"]], r["kind"], r["id"]))
        if after is not None:
            position = next((i for i, r in enumerate(order) if r["id"] == after), None)
            order = order[position + 1:] if position is not None else []
        page = [r["id"] for r in order[:limit]]
        rows = {r["id"]: r for r in self.conn.execute(sql.SQL("SELECT {} FROM records WHERE id = ANY(%s)").format(RECORDS_SQL), (page,)).fetchall()}
        return [{**self._open_read(rows[i], policy), "depth": depth[i]} for i in page]

    def stats(self) -> dict[str, Counter]:
        """Records by status and kind, exactly (a scan of `records`)."""
        rows = self.conn.execute("SELECT kind, status, count(*) AS n FROM records GROUP BY kind, status").fetchall()
        out: dict[str, Counter] = defaultdict(Counter)
        for r in rows:
            out[r["status"]][r["kind"]] = r["n"]
        return out

    def status_counts(self, model: str | None) -> dict:
        """/v1/status's exact counts (GH-16): `records` by status and kind, `index` (`index_counts` of `model`, None
        without one) and `counted_at`, the database's time when the count began."""
        at = self.conn.execute("SELECT now() AS t").fetchone()["t"]
        return {"records": {st: dict(kinds) for st, kinds in self.stats().items()},
                "index": self.index_counts(model) if model is not None else None, "counted_at": at.isoformat()}

    @contextmanager
    def short_lock_wait(self) -> Iterator[None]:
        """The block's statements wait at most STATUS_LOCK_WAIT for a lock (a lower `lock_timeout` stays), in a
        transaction of its own (a savepoint in the caller's), and the caller's `lock_timeout` is back after it. A lock
        not granted in time raises `psycopg.errors.LockNotAvailable` with the block rolled back, the caller's
        transaction usable: /v1/status and /ready answer without a figure rather than queue behind a TRUNCATE."""
        with self.conn.transaction():
            prev = self.conn.execute(
                "SELECT current_setting('lock_timeout') AS p, set_config('lock_timeout', CASE WHEN "
                "current_setting('lock_timeout')::interval = '0' OR current_setting('lock_timeout')::interval > %s::interval "
                "THEN %s ELSE current_setting('lock_timeout') END, true)", (STATUS_LOCK_WAIT, STATUS_LOCK_WAIT)
            ).fetchone()["p"]
            yield
            self.conn.execute("SELECT set_config('lock_timeout', %s, true)", (prev,))

    def bounded(self, fn: Callable[[], object], fallback: object = None) -> object:
        """`fn()` under `short_lock_wait`, or `fallback` when a lock it needs isn't granted in time. Inside
        `lock_bounded`'s first pass it is `fn()` alone, a lock not granted raising to it: the pass that answers when
        nothing is locked costs no savepoint per read."""
        mode = getattr(self, "_lock_pass", None)
        if mode == "fast":
            return fn()
        try:
            with self.conn.transaction() if mode == "careful" else self.short_lock_wait():
                return fn()
        except psycopg.errors.LockNotAvailable:
            return fallback

    def lock_bounded(self, body: Callable[[], object]) -> object:
        """`body()` (/v1/status's, /ready's reads), never waiting past STATUS_LOCK_WAIT for a lock: one pass under one
        `short_lock_wait`, its `bounded` reads plain; when a lock isn't granted, a second in which each is a savepoint
        of its own and a locked one its fallback. The second pass reads everything again, so `body` must be safe to
        repeat (reads, and idempotent bookkeeping such as queueing a background count)."""
        for mode in ("fast", "careful"):
            self._lock_pass = mode
            try:
                with self.short_lock_wait():
                    return body()
            except psycopg.errors.LockNotAvailable:
                if mode == "careful":
                    raise  # a read outside `bounded`: a lock it has no fallback for
            finally:
                self._lock_pass = None

    def count_bytes(self) -> int | None:
        """The larger of `records`'s and `vectors`'s main forks, in bytes: what /v1/status's exact counts read. None
        when either is locked past STATUS_LOCK_WAIT (a TRUNCATE under way): its size is unknown."""
        return self.bounded(lambda: self.conn.execute(
            "SELECT greatest(pg_relation_size(to_regclass('records')), pg_relation_size(to_regclass('vectors'))) AS b"
        ).fetchone()["b"] or 0)

    def row_estimates(self) -> dict[str, int | None]:
        """`records`'s and `vectors`'s rows as the planner estimates them: catalog reads only, what /v1/status gives
        before its first counts are in (GH-16); `_row_estimate` reads each. A table locked past STATUS_LOCK_WAIT (its
        size takes a lock: a TRUNCATE under way) is None, unknown."""
        out: dict[str, int | None] = {}
        for table in ("records", "vectors"):
            r = self.bounded(lambda: self.conn.execute(
                """SELECT c.reltuples, pg_stat_get_live_tuples(c.oid) AS live, pg_relation_size(c.oid) AS bytes,
                          current_setting('block_size')::int AS block
                   FROM pg_class c WHERE c.oid = to_regclass(quote_ident(current_schema()) || '.' || quote_ident(%s))""", (table,)).fetchone(), _LOCKED)
            if r is _LOCKED:
                out[table] = None
            elif r is not None:
                out[table] = _row_estimate(r["reltuples"], r["live"], r["bytes"], r["block"])
        return out
