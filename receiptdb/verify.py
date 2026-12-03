"""An independent check of an erasure (roadmap M2-03): `receipt verify-erasure <certificate>`.

It reads the database directly, with none of the erasure code: what it checks is what an auditor would, from the
certificate and the identifiers the operator was asked to erase.

1. Every record the certificate lists is a tombstone: erased, no content, metadata, own labels or version tag, every
   subject, origin and URI a hash, access closed, no vector in either vector table, nothing pending to rebuild it,
   and its rebuild queue row (whatever its state) keeping its reason only as a hash and no worker's error.
2. Each identifier (the data subject, the URI) appears in plaintext in no row of any table in the ledger's schema,
   except where a legal hold or a retention requirement (ADR-0026) still keeps it: a record whose status is `held`,
   an unreleased hold, the erasure held back for it. Those are reported as kept, not as leftovers.
3. The certificate is for that subject (its `subject_hash` is the identifier's keyed hash, in any layer: one issued
   before a secret rotation keeps the hash of its day), unaltered (its digest), and this ledger's (its `ledger`, GA-2,
   as `receipt erase --replay` reads it, `replay.ledger_match`): another ledger ID, or without IDs another schema, is
   a problem, since another tenant holding the same document has the same record IDs and the same subject hash, so
   the rest of the check would pass or fail on someone else's data; the same ID under another schema name is this
   ledger restored or renamed, and only noted. A certificate from before it named its ledger is checked as before,
   and `this_ledger` checks one that names another here (a ledger whose ID a restore didn't bring back), noting it.
4. The copies the certificate names outside the ledger (AY-10, AY-25): each LLM observability tool in `scope.traces`
   has deleted the erased answers' traces (its sink passed the erase event), is still to (`outstanding`), or refused
   (a problem: the erasure isn't applied there); `scope.archived_before` says the log was archived to files no
   erasure reaches (`elsewhere`).
5. The records a detector linked to the subject that nobody has confirmed (ADR-0032 point 4, BY-4): live records with a
   `proposed` candidate row for the subject (in plaintext, or as its keyed hash, as the erasure leaves it) keep their
   text, which may name them; they are `outstanding` until promoted and erased again, or dismissed.

Identifiers are matched case-insensitively in each row's text, as a whole identifier (`IDENTIFIER_RE`), so a subject
inside a URI, a reason or a JSON document is found too, and `customer:1` isn't found in `customer:10`, nor
`person:jane` in `person:jane.doe`. Content can't be checked this way (the certificate doesn't carry it); point 1
checks that the erased records have none.

`verify_receipt` is the same kind of check for an answer's receipt (M6-26, decision 105 (a)): `receipt verify-receipt
<receipt>`, on what `receipt audit` exports, by content address (below).
"""

import hashlib
import json
import re
import string
from collections.abc import Callable
from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import datetime, timezone

import psycopg
from psycopg import sql

from .hashing import Hasher, sha256_hex
from .labels import fold_subject
from .ledger import SEALED_PREFIX, ReceiptError, erased_ids_digest, plural, record_id, rows_jit_off
from .replay import HashIndex, ledger_match

ERASED_ACL = [["receiptdb:erased"]]
# An identifier in a row's text, as a Postgres regular expression around the escaped identifier: not preceded or
# followed by a letter or digit, or by one of `@._+-` joined to one (`customer:10`, `person:jane.doe`, `mary.jane@...`
# continue it; a full stop ending a sentence, the `,`, `"`, `(`, `{` and `:` around a value in the row's text don't).
# `[[:alnum:]]` follows the database's ctype: any language's letters and digits under a UTF-8 locale, ASCII's under C.
IDENTIFIER_RE = "(?<![[:alnum:]])(?<![[:alnum:]][@._+-]){}(?![[:alnum:]]|[@._+-][[:alnum:]])"
# Longer identifiers are matched as a substring. The regex costs about the square of the identifier's length a row
# (on 17.11, rows that pass the ILIKE: 0.09 ms at 254 characters, 3.6 ms at 2,000, about 100 ms at 10,000), and Postgres
# refuses a pattern past a size that depends on the platform ("too complex": 40,000 characters on arm64, not on
# x86_64). A fixed cap keeps the cost bounded and the result the same on every server: an email is at most 254
# characters and a URL in practice under 2,083. The probe below catches a server that refuses a shorter pattern.
WHOLE_MATCH_MAX = 2_000
# A reason replaced by its hash, in either form (`Hasher.keyed`), and nothing else: the prefix alone is no proof (GB-32).
_A_HASH = re.compile(r"(?:sha256|hmac[0-9]+):[0-9a-f]{64}\Z")
SUBSTRING_MATCH = (", matched as a substring (the identifier is too long to match as a whole: a longer one it begins "
                   "counts too)")
# Rows where a legal hold legitimately keeps an identifier, as SQL over the table's alias `t`.
KEPT_BY_HOLD = {
    "records": "t.status = 'held'",
    "holds": "t.released_at IS NULL",
    # While its record is held. A subject's row on a record another erasure erased is a completion still owed (M5-25,
    # decision 87 (b)): reported as outstanding below (OWED), not as a problem.
    "held_erasures": "EXISTS (SELECT 1 FROM records r WHERE r.id = t.record_id AND r.status = 'held')",
    # An earlier spelling's key digest (migration 0018), destroyed with the subject's key once nothing of theirs is held.
    "subject_spellings": "EXISTS (SELECT 1 FROM records r WHERE r.status = 'held' AND r.subjects @> ARRAY[t.subject] AND r.subjects <> '{}')",
    # A DSR request waiting on held records (M3-34); once nothing is held it keeps only the subject's hash.
    "dsr_requests": "t.completed_at IS NULL",
}
# Rows naming the subject that a completion still to run will remove, as SQL over `t`: not kept by a hold, not a problem.
OWED = {
    "held_erasures": "t.subject IS NOT NULL AND EXISTS (SELECT 1 FROM records r WHERE r.id = t.record_id AND r.status = 'erased')",
    # an earlier spelling's digest goes with the key, at the completion still owed (FF-4)
    "subject_spellings": "NOT EXISTS (SELECT 1 FROM records r WHERE r.status = 'held' AND r.subjects @> ARRAY[t.subject] AND r.subjects <> '{}') "
                         "AND EXISTS (SELECT 1 FROM held_erasures h WHERE h.subject = t.subject)",
}


@dataclass
class ErasureCheck:
    records_checked: int = 0
    problems: list[str] = field(default_factory=list)
    kept: list[str] = field(default_factory=list)  # where a hold keeps an identifier (not a problem)
    outstanding: list[str] = field(default_factory=list)  # a tool's deletion still to come (not a problem yet)
    elsewhere: list[str] = field(default_factory=list)  # copies no erasure reaches: the archived log
    substring_match: bool = False  # a leftover counted by the substring match alone (SUBSTRING_MATCH)
    notes: list[str] = field(default_factory=list)  # what is worth knowing and isn't wrong: a renamed schema

    @property
    def ok(self) -> bool:
        return not self.problems

    @property
    def complete(self) -> bool:
        """Nothing wrong, and nothing the erasure still waits for."""
        return self.ok and not self.outstanding

    def to_dict(self) -> dict:
        return {"ok": self.ok, "complete": self.complete, "records_checked": self.records_checked,
                "problems": self.problems, "kept": self.kept, "outstanding": self.outstanding,
                "elsewhere": self.elsewhere, "substring_match": self.substring_match, "notes": self.notes}


def _digest_ok(cert: dict) -> bool:
    body = {k: v for k, v in cert.items() if k not in ("digest", "signature", "subject_certificate")}
    return cert.get("digest") == hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()


def _tables(conn) -> list[str]:
    return [r["t"] for r in conn.execute(
        """SELECT table_name AS t FROM information_schema.tables
           WHERE table_schema = current_schema() AND table_type = 'BASE TABLE' ORDER BY table_name""")]


def verify_erasure(conn, cert: dict, hasher: Hasher, subjects: list[str] = (), uris: list[str] = (),
                   index: HashIndex | None = None, this_ledger: bool = False) -> ErasureCheck:
    """Check an erasure certificate against the database `conn` is connected to (its search path set to the ledger's
    schema). `subjects` and `uris` are the identifiers erased, in plaintext; an erasure by URI names its URI in the
    operator's certificate, which is used too. Without `subjects` (or, for the data subject's form of a URI erasure,
    `uris`), the identifiers are the ones this ledger still holds in plaintext whose keyed hash the certificate carries
    (`replay.HashIndex`, `index` when the caller has one): each found is a leftover, unless a hold keeps it.
    `this_ledger`: the operator says a certificate that names another ledger's ID is this ledger's (its ID didn't come
    back with a restore, and the certificate was replayed with `--this-ledger`): noted, not a problem."""
    out = ErasureCheck()
    if not _digest_ok(cert):
        out.problems.append("the certificate's digest doesn't match its contents: it was altered")
    if not cert.get("committed", True):
        out.problems.append("the certificate is a dry run: nothing was erased")
        return out
    match = ledger_match(conn, cert)
    if match.other and this_ledger:
        out.notes.append(f"--this-ledger: checked here though the certificate names {match.other}")
    elif match.other:
        out.problems.append(f"the certificate names another ledger: {match.other}. Check it in its own (--schema, "
                            "--tenant): another tenant holding the same document has the same record IDs and subject "
                            "hash (--this-ledger checks it here, if this is the certificate's ledger and its ID "
                            "didn't come back with a restore)")
    elif match.renamed:
        out.notes.append(f"the certificate names schema {match.renamed}: this ledger by its ID, restored or renamed "
                         "under another name")
    scope = cert.get("scope") or {}
    subjects = [fold_subject(s) for s in subjects]  # as the erasure took it (decision 36)
    uris = list(uris) + ([scope["uri"]] if scope.get("uri") and not Hasher.is_hashed(scope["uri"]) else [])
    tables = set(_tables(conn))
    if not subjects and not uris and (scope.get("subject_hash") or scope.get("uri_hash")):
        # No identifier given: the ledger's own whose keyed hash the certificate carries (M5-09 F3).
        index = index or HashIndex(conn, hasher, tables)
        try:
            if scope.get("subject_hash"):
                subjects = index.subjects(scope["subject_hash"])
            else:
                uris = index.uris(scope["uri_hash"])
        except ReceiptError as e:  # more secret layers than this process knows, or not a hash
            out.problems.append(f"the certificate can't be matched here: {e}")
    for s in subjects:
        # Any layer: a certificate issued before a secret rotation keeps the hash it was issued with (BY-13).
        if scope.get("subject_hash") and scope["subject_hash"] not in hasher.forms(s):
            out.problems.append(f"the certificate is for another subject: its subject_hash isn't {s}'s keyed hash")

    # 1. Every listed record is a tombstone.
    ids = [r["id"] for r in cert.get("records", [])]
    out.records_checked = len(ids)
    rows = {r["id"]: r for r in conn.execute(
        """SELECT id, status, payload, meta, own_labels, acl, subjects, origins, uri,
                  to_jsonb(r) -> 'detected' AS detected,  -- 0022's column, absent before 0.7
                  to_jsonb(r) ->> 'version_tag' AS version_tag  -- 0030's, absent before it
           FROM records r WHERE id = ANY(%s)""", (ids,))}
    vector_tables = [t for t in ("vectors", "vector_store") if t in tables]
    with_vectors = {r["id"] for t in vector_tables for r in conn.execute(
        sql.SQL("SELECT id FROM {} WHERE id = ANY(%s)").format(sql.Identifier(t)), (ids,))}
    queue = {r["record_id"]: r for r in conn.execute(
        "SELECT record_id, state, reason, error FROM rederive_queue WHERE record_id = ANY(%s)", (ids,))}
    for rid in ids:
        r = rows.get(rid)
        short = rid[:12]
        if r is None:
            out.problems.append(f"{short}: listed as erased but not in the ledger")
            continue
        if r["status"] != "erased":
            out.problems.append(f"{short}: status is {r['status']}, not erased")
        if r["payload"] or r["meta"] or r["own_labels"] or r["detected"] or r["version_tag"]:
            out.problems.append(f"{short}: keeps content, metadata or labels of its own (or a detector's findings, or "
                                "a version tag)")
        if r["acl"] != ERASED_ACL:
            out.problems.append(f"{short}: its access isn't closed (acl {r['acl']})")
        plain = [v for v in (*r["subjects"], *r["origins"], *([r["uri"]] if r["uri"] else [])) if not Hasher.is_hashed(v)]
        if plain:
            out.problems.append(f"{short}: keeps {plural(len(plain), 'identifier')} in plaintext (subjects, origins or URI)")
        if rid in with_vectors:
            out.problems.append(f"{short}: a vector of it remains")
        q = queue.get(rid)
        if q is not None and q["state"] == "pending":
            out.problems.append(f"{short}: a rebuild of it is still queued")
        elif q is not None and (not _A_HASH.match(q["reason"]) or q["error"] not in (None, "erased")):
            # The queue's reason (the cascade's, which can quote the content) and a worker's error (free text, a
            # handler's exception): GB-1. A whole hash, not text that begins like one (GB-32).
            out.problems.append(f"{short}: its rebuild queue row keeps a reason or an error in plaintext")

    # 2. No identifier left in plaintext, anywhere but where a hold keeps it.
    for needle in [*subjects, *uris]:
        # The substring match first, which is cheaper and rules out nearly every row, then the whole identifier.
        pattern = "%" + needle.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        regex = _whole(needle)
        if len(needle) > WHOLE_MATCH_MAX or not _compiles(conn, regex):
            regex = ""  # the substring match alone for this identifier: a possible false leftover, said so, not a crash
        for t in sorted(tables):
            q = sql.SQL("SELECT count(*) AS n{kept}{owed} FROM {t} t WHERE t::text ILIKE %s AND t::text ~* %s").format(
                t=sql.Identifier(t),
                kept=sql.SQL(", count(*) FILTER (WHERE {}) AS kept").format(sql.SQL(KEPT_BY_HOLD[t]))
                if t in KEPT_BY_HOLD else sql.SQL(", 0 AS kept"),
                owed=sql.SQL(", count(*) FILTER (WHERE {}) AS owed").format(sql.SQL(OWED[t]))
                if t in OWED else sql.SQL(", 0 AS owed"))
            n = conn.execute(q, (pattern, regex)).fetchone()
            if n["kept"]:
                out.kept.append(f"{t}: {plural(n['kept'], 'row')} a legal hold or a retention requirement keeps")
            if n["owed"]:
                out.outstanding.append(f"{t}: {plural(n['owed'], 'row')} a held-back erasure still to run removes, with the key: "
                                       "another erasure erased its record first (`receipt retention` completes it)")
            if n["n"] - n["kept"] - n["owed"]:
                left = n["n"] - n["kept"] - n["owed"]
                out.problems.append(f"{t}: {plural(left, 'row')} still {'contains' if left == 1 else 'contain'} an erased "
                                    "identifier in plaintext" + ("" if regex else SUBSTRING_MATCH))
                out.substring_match |= not regex

    # 4. The copies outside the ledger.
    _check_traces(conn, cert, scope.get("traces") or {}, tables, out)
    # 5. What a detector linked to the subject and the erasure didn't reach.
    if subjects and "subject_candidates" in tables:
        for s in subjects:
            n = conn.execute("""SELECT count(DISTINCT c.record_id) AS n FROM subject_candidates c
                                JOIN records r ON r.id = c.record_id
                                WHERE c.subject = ANY(%s) AND c.status = 'proposed' AND r.status <> 'erased'""",
                             ([s, *hasher.forms(s)],)).fetchone()["n"]
            if n:
                one = n == 1
                them = "it" if one else "them"
                out.outstanding.append(
                    f"{plural(n, 'record')} where a detector found the subject and nobody has confirmed it "
                    f"{'keeps its' if one else 'keep their'} text: `receipt pii candidates --subject {s}` lists {them}; "
                    f"`receipt pii promote` and a second erasure reach {them}, `receipt pii dismiss` clears {them}")
    if scope.get("archived_before"):
        out.elsewhere.append(f"the event log before {scope['archived_before']} was archived: an archive is a copy no "
                             "erasure reaches, kept under the policy you state")
    return out


def _whole(identifier: str) -> str:
    """IDENTIFIER_RE around `identifier`, its ASCII punctuation escaped (a backslash before it is always literal)."""
    return IDENTIFIER_RE.format("".join("\\" + ch if ch in string.punctuation else ch for ch in identifier))


def _compiles(conn, regex: str) -> bool:
    """Whether the server compiles `regex` (a pattern it finds "too complex" raises InvalidRegularExpression)."""
    try:
        with nullcontext() if conn.autocommit else conn.transaction():  # a savepoint only inside a transaction
            conn.execute("SELECT '' ~* %s", (regex,))
    except psycopg.errors.InvalidRegularExpression:
        return False
    return True


def _check_traces(conn, cert: dict, traces: dict, tables: set[str], out: ErasureCheck) -> None:
    """Whether each tool's sink deleted the erased answers' traces: refused (a dead letter or a pending refusal of the
    erase event), done (its cursor is past the event) or still to come."""
    if not traces or not cert.get("id"):
        return
    event = conn.execute("SELECT id, feed_seq FROM events WHERE op = 'erase' AND detail->>'certificate' = %s",
                         (cert["id"],)).fetchone()
    if event is None:  # archived since: what the tool did is no longer recorded here
        out.elsewhere.append("the erase event was archived: whether the tools deleted the traces isn't recorded here")
        return
    from .ledger import FEED_AFTER_KNOWN
    mapped = conn.execute(sql.SQL("SELECT {} AS m").format(sql.SQL(FEED_AFTER_KNOWN))).fetchone()["m"]
    n = len(cert.get("answers") or []) if isinstance(cert.get("answers"), list) else (cert.get("answers") or {}).get("count")
    for tool in sorted(traces):
        key = f"spans:{tool}"
        refused = conn.execute("""SELECT last_status, dead_at FROM webhook_dead_letters
                                  WHERE cursor_key = %s AND event_id = %s""", (key, event["id"])).fetchone() \
            if "webhook_dead_letters" in tables else None
        if refused is not None:
            out.problems.append(f"{tool} refused deleting the traces of {plural(n, 'erased answer')} ("
                                f"{'HTTP %s' % refused['last_status'] if refused['last_status'] is not None else 'the sender failed'}, "
                                f"{'dead-lettered' if refused['dead_at'] else 'retried'}): "
                                f"they are still there; `receipt webhook dead-letters --sink {tool}` replays it")
            continue
        # Its cursor's position, through the feed's forks (migration 0033) where the schema has them (M5-10)
        cursor = conn.execute("""SELECT receiptdb_feed_after(s.value::bigint) AS feed_seq FROM settings s
                                 WHERE s.key = %s""" if mapped else
                              """SELECT e.feed_seq FROM settings s JOIN events e ON e.id = s.value::bigint
                                 WHERE s.key = %s""", (key,)).fetchone()
        done = event["feed_seq"] is not None and cursor is not None and cursor["feed_seq"] is not None \
            and cursor["feed_seq"] >= event["feed_seq"]
        if done:
            continue
        # Behind the event: a streak that says the credentials or URL are wrong won't end by waiting (BK-1).
        from .webhooks import _iso, misconfigured_streak
        streak = misconfigured_streak(conn, key)
        if streak is not None:
            out.problems.append(f"{tool} has refused every round since {streak['since']} (HTTP {streak['status']}: its "
                                f"credentials or URL are wrong, a key without the right to delete, say): the traces of "
                                f"{plural(n, 'erased answer')} are still there until that is fixed")
            continue
        failing = conn.execute("SELECT value::jsonb->>'streak_since' AS since, value::jsonb->>'last_status' AS status "
                               "FROM settings WHERE key = %s", (f"{key}:state",)).fetchone()
        waiting = "" if failing is None or failing["since"] is None else \
            f" (the tool has been failing since {_iso(float(failing['since']))}" \
            + (f", HTTP {failing['status']})" if failing["status"] else ")")
        out.outstanding.append(f"{tool}: the traces of {plural(n, 'erased answer')} are still to be deleted{waiting}")


@dataclass(frozen=True)
class Note:
    """What a check couldn't establish on its own, beside it: `reason` is a code a script can act on (`erased`,
    `erased_unlogged`, `erased_mismatch`, `sealed`, `tag_keyed`, `tag_unkeyed`, `tag_unchecked`, `tombstone`,
    `not_in_ledger`, `uri_moved`, `field_moved`, `field_unchecked`), `text` the line
    `receipt verify-receipt` prints."""
    reason: str
    text: str

    def __str__(self) -> str:
        return self.text


@dataclass
class ReceiptCheck:
    checks: list[tuple[bool, str]] = field(default_factory=list)  # (passed, what was checked), in the order run
    notes: list[list[Note]] = field(default_factory=list)  # what each check couldn't establish on its own, beside it
    # Each check that didn't pass only because a record couldn't be re-hashed (erased, sealed and can't be opened here, or
    # a source with no tag whose content hash can't vouch for it: unkeyed, or keyed under a secret `hasher` lacks):
    # it isn't vouched for, but nothing was found changed either. A mismatch beside them still fails it.
    unverified: list[bool] = field(default_factory=list)
    status: str | None = None  # the answer's status in the ledger today; None when the ledger doesn't hold it
    status_reason: str | None = None

    @property
    def ok(self) -> bool:
        return bool(self.checks) and all(passed for passed, _ in self.checks)

    @property
    def outcome(self) -> str:
        """`verified` (every check passed), `failed` (one found a mismatch, or the ledger doesn't hold the answer), or
        `unverified` (none failed, but one couldn't re-hash every record: the lineage was erased or sealed, or a source
        was matched only by a content hash that can't vouch for it)."""
        if self.ok:
            return "verified"
        return "unverified" if all(passed or u for (passed, _), u in zip(self.checks, self.unverified)) else "failed"

    def add(self, passed: bool, what: str, notes: list[Note] = (), unverified: bool = False) -> None:
        self.checks.append((passed, what))
        self.notes.append(list(notes))
        self.unverified.append(not passed and unverified)

    def to_dict(self) -> dict:
        return {"ok": self.ok, "outcome": self.outcome,
                "checks": [{"ok": passed, "outcome": "verified" if passed else "unverified" if u else "failed", "check": what,
                            "notes": [{"reason": n.reason, "note": n.text} for n in notes]}
                           for (passed, what), notes, u in zip(self.checks, self.notes, self.unverified)],
                "status": self.status, "status_reason": self.status_reason}


RECEIPT_KEYS = ("answer_id", "asked_by", "question", "answer", "answered_at", "produced_by", "inputs", "sources")
# A source with no version tag stored that doesn't re-hash to its ID without one (M6-27): when it was written, by the
# marker migration 0030 set (wording only: the outcome doesn't depend on it), then what its content hash showed.
TAG_BEFORE = "no version tag stored, and it doesn't re-hash without one (written before the ledger kept tags)"
TAG_SINCE = "no version tag stored, and it doesn't re-hash without one (written by an older release during an " \
            "upgrade, or its tag removed)"
TAG_KEYED = "matched by its keyed content hash, which can't be remade without RECEIPTDB_SUBJECT_SECRET"
TAG_UNKEYED = "not independently verifiable: its content hash is unkeyed, so whoever can write the database can remake it"
TAG_UNCHECKED = "not checked: its content hash is keyed under a secret this process doesn't have " \
                "(RECEIPTDB_SUBJECT_SECRET, or a later rotation's)"
TAG_DOWNGRADED = "not independently verifiable: its content hash is unkeyed though RECEIPTDB_SUBJECT_SECRET is set " \
                 "(written before the secret and never upgraded, or remade by whoever can write the database)"
SEALED_UNOPENED = "sealed: can't be opened here"
SEALED_UNREADABLE = "sealed: its envelope can't be read here (a damaged value, or one this release can't parse)"
TOMBSTONE = "an erased answer's tombstone: no question, answer or asker to hash; its erasure certificate is its record"
NOT_IN_LEDGER = "no answer with this ID is in this ledger: never recorded here, or the database was remade (a reset, " \
                "another schema)"
URI_MOVED = "the receipt names this source at"
# The four fields an answer's stored line joins (`Ledger.record_answer`), which its ID hashes as one text, and what the
# note calls each (GB-22).
RECEIPT_FIELDS = {"asked_by": "asker", "question": "question", "answer": "answer", "answered_at": "time"}
FIELD_MOVED = "the same text, divided between the receipt's fields at other places than the ledger recorded"
FIELD_UNCHECKED = "the answer was erased, so the ledger no longer holds its fields apart, and their text can be " \
                  "divided between them at more than one place"
FIELD_SEALED = "the ledger holds it sealed and it can't be opened here, so it can't be compared, and the text can be " \
               "divided between the fields at more than one place"


def _is_time(value: str) -> bool:
    """Whether `value` reads as one timestamp, as `record_answer` writes an answer's time (ISO 8601)."""
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return True


def _line_fields(line: str) -> dict:
    """The asker, question and answer in an answer's stored line, as `Ledger.audit_answers` reads them where the ledger
    didn't store one apart (an answer recorded by hand): the one reading of the line a receipt may carry then."""
    question, _, rest = line.partition("\nA: ")
    return {"asked_by": line.split(" asked: ", 1)[0] if " asked: " in line else None,
            "question": question.split(" asked: ", 1)[-1], "answer": rest.rsplit("\nat: ", 1)[0]}


def _moved_fields(receipt: dict, line: str, meta, open_text, erased: bool) -> tuple[list[str], list[str], list[str]]:
    """The receipt's fields that aren't the ones the ledger recorded for the answer (GB-22). The answer's ID hashes
    `<asker> asked: <question>\\nA: <answer>\\nat: <time>` as one line, so text moved from one field to the next (a
    question that carries `\\nA: `, cut there) hashes the same: each field is compared with the one the ledger stored
    apart (`meta`, opened where a codec sealed it; one that can't be opened here isn't compared), or, where it stored
    none, with `audit_answers`' reading of the line. Returns the fields that differ, those an erasure left nothing
    to compare with, and those sealed that can't be opened here. An erased answer keeps no field, so where its line
    can be divided at more than one place (a question that carries `\\nA: `: the real receipt and a forgery are both
    readings of it) a receipt saved before the erasure has nothing to be compared with; a line with one division has
    one reading. A sealed question or answer read with no codec (or a key it can't use) is the same case: the stored
    field is there and can't be read, so a line with more than one division is unchecked, never passed."""
    meta = meta if isinstance(meta, dict) else {}
    read = _line_fields(line)
    ambiguous = any(line.count(mark) > 1 for mark in (" asked: ", "\nA: ", "\nat: "))
    moved, unchecked, sealed = [], [], []
    for key in RECEIPT_FIELDS:
        stored = meta.get(key)
        if isinstance(stored, str) and stored:
            opened = open_text(stored) if open_text is not None else stored
            if stored.startswith(SEALED_PREFIX) and opened in (stored, "[encrypted]", "[erased]", "[unreadable]"):
                if ambiguous:
                    sealed.append(key)
                continue
            if receipt[key] != opened:
                moved.append(key)
        elif key in read and erased:
            if ambiguous:
                unchecked.append(key)
        elif key in read and receipt[key] != read[key]:
            moved.append(key)
    return moved, unchecked, sealed


# The lineage `verify_receipt` re-hashes: the receipt's inputs and every ancestor, each with its record (null for an
# input the ledger doesn't hold) and its parents. Each step reads `edges` by the child and each record is read by its
# key; OFFSET 0 keeps each lateral lookup a nested loop of index probes whatever the estimate. PostgreSQL estimates a
# recursive walk at about ten times its first step times the fan-out, whatever the graph, and the plain joins this
# replaced rested two choices on that estimate. Measured (laptop, internal; 411,000 records, 2.4M edges, six inputs an
# answer): to 32 inputs the plain walk probed by index too, and what it cost was the compile (JIT, about 4 ms a custom
# plan, from 20 inputs: the estimate past `jit_above_cost`); from 36 inputs it merge-joined `up` to all of
# `records_pkey` (150 ms). By key the walk costs the lineage's size, never the ledger's (40 inputs: 1.2 ms), and it is
# always by key: a receipt's lineage is never a large share of the ledger. The lateral form's estimate is the higher
# (8,300 an input there, past `jit_above_cost` from 13 inputs and past `jit_optimize_above_cost` from 61: 4 ms, then
# 50 ms, for a walk of 0.5 to 2), so it runs with `jit` off (`rows_jit_off`: 0.03 ms beside the walk alone).
RECEIPT_WALK_SQL = """
    WITH RECURSIVE up(id) AS (
        SELECT unnest(%(inputs)s::text[])
        UNION
        SELECT e.parent FROM up CROSS JOIN LATERAL (SELECT e.parent FROM edges e WHERE e.child = up.id OFFSET 0) e)
    SELECT r.id, r.kind, r.payload, r.uri, r.transform, r.embedding_model, r.content_hash, r.status,
           r.status_changed_at,
           -- 0030's column and marker, read so that a schema before it reads as having no tags, written before
           to_jsonb(r) ->> 'version_tag' AS version_tag,
           r.created_at < %(tags_since)s::timestamptz AS before_tags,
           ARRAY(SELECT e.parent FROM edges e WHERE e.child = up.id ORDER BY e.parent) AS parents
    FROM up LEFT JOIN LATERAL (SELECT * FROM records r WHERE r.id = up.id OFFSET 0) r ON true"""


def _when(at: datetime) -> str:
    return at.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def verify_receipt(conn, receipt: dict, hasher: Hasher | None = None,
                   open_text: Callable[[str | None], str | None] | None = None) -> ReceiptCheck:
    """Check a saved answer receipt (a row of `audit_answers`: what `receipt audit` and `GET /v1/audit/answers` give)
    against the database `conn` is connected to (its search path set to the ledger's schema), by content address: a
    record's ID is the SHA-256 of its kind, its text, its inputs' IDs and the transform that made it (`record_id`), so
    an ID recomputed from the receipt's own text, and down the lineage from each stored record's, matches only if
    nothing changed. Three checks, in order: the receipt hashes to its answer ID; the ledger holds that answer, built
    from the same inputs; each input and source re-hashes from its stored text, down to the sources the receipt names.
    The ID hashes the asker, question, answer and time as one line, which doesn't say where one ends (GB-22): the
    first check also wants each of the four as text and the time a timestamp (`null` and the text "None" make the same
    line), and the second compares each with the field the ledger stored apart, failing with a `field_moved` note when
    the receipt divides the same text at other places (a question written to carry an answer). An erased answer keeps
    no field: a receipt saved before its erasure passes when its line can be divided in one way only, and is
    unverified (`field_unchecked`) otherwise, as is one whose question or answer the ledger holds sealed where it
    can't be opened here. The encoding of the ID is 1.0's; a forger who also rewrites the ledger's stored
    fields can still move a boundary.
    An answer ID the ledger doesn't hold fails the second check, which a `not_in_ledger` note explains, and stops there.
    An erased answer's own receipt (its tombstone, as the listing gives it: question and answer null, the answer erased
    in the ledger) has nothing to hash: the first check is unverified, not failed, with a `tombstone` note.

    A source's ID is keyed by its URI and the version tag it was written with, which the ledger keeps since migration
    0030 (M6-27): a source with its tag re-hashes from its text and tag, with no fallback. One with no tag stored that
    doesn't re-hash without one (written before 0030, or by an older release during an upgrade) is matched by its
    stored content hash instead, and the third check's notes say so: a keyed hash (`hasher` with
    RECEIPTDB_SUBJECT_SECRET) can't be remade without the secret, and passes; an unkeyed one can, also where the
    database's are keyed (a forger downgrades it), so it leaves the check unverified, never verified, as does one keyed
    under more secrets than `hasher` has (it can't be checked here). A repeat write
    of such a source stores its tag. `open_text` reads stored text a codec sealed (`Ledger.open_text`).

    A record that can't be re-hashed and wasn't changed either leaves the third check unverified, not failed (M6-28):
    an erased one (a tombstone keeps no text; its note names the erasure's time and, for a single erasure at that
    time, its certificate from the erase event while the log keeps it) or text sealed that can't be opened here. A tombstone with no erase event, in a log
    not archived past its time, fails (`erased_unlogged`); so do the records erased at an erasure's time when they
    aren't the ones its event names by digest (`erased_mismatch`), a source the receipt names at another URI than the
    ledger does (`uri_moved`, M6-32: compared for every source with text), and a mismatch elsewhere in the lineage. The check is
    as strong as the erase event it reads, which the Enterprise audit chain fixes once chained, and as the archive's
    watermark it trusts for an erasure archived out of the log. Two erasures that start in the same microsecond (they
    aren't serialised) share a time, and read as `erased_mismatch`: a false failure, rare, not detected."""
    missing = [k for k in RECEIPT_KEYS if k not in receipt]
    if missing:
        raise ValueError(f"not an answer receipt (as `receipt audit` exports one): no {', '.join(missing)}")
    # A receipt is a file someone hands over: its lists are lists and its IDs text before anything reads them, so one
    # that isn't is refused as the command's usage error, not a traceback from a set or the database (GB-23)
    if not all(isinstance(receipt[k], list) for k in ("inputs", "sources")) \
            or not all(isinstance(x, dict) and isinstance(x.get("id"), str) for x in (*receipt["inputs"], *receipt["sources"])):
        raise ValueError("not an answer receipt: its inputs and sources are lists of objects with an id")
    if not isinstance(receipt["answer_id"], str):
        raise ValueError("not an answer receipt: its answer_id isn't text")
    out = ReceiptCheck()
    payload = f"{receipt['asked_by']} asked: {receipt['question']}\nA: {receipt['answer']}\nat: {receipt['answered_at']}"
    named = {s["id"] for s in receipt["sources"]}
    receipt_uris = {s["id"]: s["uri"] for s in receipt["sources"] if "uri" in s}  # one with no `uri` isn't compared
    answer = conn.execute("SELECT id, status, status_reason, meta FROM records WHERE id = %s AND kind = 'answer'",
                          (receipt["answer_id"],)).fetchone()
    parents = sorted(r["parent"] for r in conn.execute("SELECT parent FROM edges WHERE child = %s",
                                                       (receipt["answer_id"],)))
    # The answer's own inputs: the lineage's first step, sources included. A receipt saved before sources carried
    # their depth names its direct sources only among all of them; the ledger's edges say which those were.
    direct = {x["id"] for x in (*receipt["inputs"], *receipt["sources"]) if x.get("depth") == 1}
    if any("depth" not in s for s in receipt["sources"]):
        direct |= named & set(parents)
    inputs = sorted(direct)
    hashed = "the receipt's question, answer, asker and time hash to its answer ID"
    if receipt["question"] is None and receipt["answer"] is None and answer is not None and answer["status"] == "erased":
        # A tombstone's receipt: its content was erased, so there is nothing to hash, and nothing found changed either.
        # Null content on an answer the ledger still holds unerased is no tombstone: it fails, as any edit does.
        out.add(False, hashed, [Note("tombstone", TOMBSTONE)], unverified=True)
        tombstone = True
    else:
        # Each field as text and the time one timestamp: the line is an f-string's, so `None` and "None" join alike,
        # and a time that carries the rest of the line is the forgery's shape (GB-22).
        typed = all(isinstance(receipt[k], str) for k in RECEIPT_FIELDS) and _is_time(receipt["answered_at"])
        out.add(typed and record_id("answer", payload, inputs, receipt["produced_by"], None) == receipt["answer_id"], hashed)
        tombstone = False
    if answer is None:
        out.add(False, "the ledger holds that answer", [Note("not_in_ledger", NOT_IN_LEDGER)])
        return out
    out.status, out.status_reason = answer["status"], answer["status_reason"]
    # Only for a receipt that hashed: one that didn't has failed already, and its edit isn't a boundary moved
    moved, unchecked, sealed = ([], [], []) if tombstone or not out.checks[0][0] else \
        _moved_fields(receipt, payload, answer["meta"], open_text, answer["status"] == "erased")
    out.add(parents == inputs and not moved and not unchecked and not sealed,
            "the ledger holds that answer, built from the same passages",
            [Note(reason, f"its {' and '.join(RECEIPT_FIELDS[k] for k in keys)}: {text}")
             for reason, keys, text in (("field_moved", moved, FIELD_MOVED), ("field_unchecked", unchecked, FIELD_UNCHECKED),
                                        ("field_unchecked", sealed, FIELD_SEALED))
             if keys], unverified=parents == inputs and not moved)
    # When 0030 began keeping tags, for the note's wording only: absent (a schema before it) or unreadable, every row
    # with no tag reads as from before, and the check doesn't fail on the marker (FV-6).
    mark = conn.execute("SELECT value FROM settings WHERE key = 'source_tags_since'").fetchone()
    try:
        tags_since = datetime.fromisoformat(mark["value"]) if mark is not None else None
    except (TypeError, ValueError):
        tags_since = None
    if tags_since is not None and tags_since.tzinfo is None:
        tags_since = tags_since.replace(tzinfo=timezone.utc)
    rows = rows_jit_off(conn, RECEIPT_WALK_SQL, {"inputs": inputs, "tags_since": tags_since})
    hasher = hasher or Hasher()
    ok, sources, notes, unverifiable = bool(rows) or not inputs, set(), [], False
    # A tombstone: erased, its text emptied. A row marked erased that still has text is re-hashed like any other, so
    # marking an edited record erased doesn't turn its mismatch into an erasure.
    erased = [r for r in rows if r["id"] is not None and r["status"] == "erased" and not r["payload"]]
    # An erasure's tombstones change status in its transaction, the one that logs the erase event (`now()` is the
    # same in both): its certificate's ID. Its absence is explained only by the log having been archived past that
    # time (`receipt archive-events`' watermark); otherwise a tombstone with no erase event is a forgery's shape, and
    # fails (the empty row of an edited record). The status trigger writes a `status_history` row for each record a
    # change makes erased, at that time, and the event names those records by digest (`ids_sha256`, the last event of
    # a transaction covering all it erased: a completion logs several at one time): a record added at its time (a
    # forger borrowing a real erasure's time) or one removed (a sibling's row deleted to make room) changes the
    # digest, and every tombstone at that time fails. One whose own row is gone fails too. An event from before the
    # digest is checked by its count. Nothing changes a tombstone's status after its erasure. Migrations 0028 and
    # 0029's partial indexes serve the lookups (none on `records`, whose status changes stay HOT updates: 0008).
    certificates, archived_before, mismatched, unhistoried = {}, None, {}, set()
    if erased:
        times = sorted({r["status_changed_at"] for r in erased if r["status_changed_at"] is not None})
        mark = conn.execute("SELECT value FROM settings WHERE key = 'events_archived_before'").fetchone()
        if mark is not None:
            archived_before = datetime.fromisoformat(mark["value"])
            if archived_before.tzinfo is None:
                archived_before = archived_before.replace(tzinfo=timezone.utc)
        digests: dict = {}  # at -> the last event's `ids_sha256`: it covers every record its transaction erased
        counts: dict = {}  # at -> how many its events erased, for one logged without a digest; None if one has neither
        for e in conn.execute("SELECT at, detail->>'certificate' AS certificate, detail->'count' AS count, "
                              "detail->>'ids_sha256' AS digest FROM events WHERE op = 'erase' AND at = ANY(%s) "
                              "ORDER BY id", (times,)):
            seen = certificates.setdefault(e["at"], e["certificate"])
            if seen != e["certificate"]:  # two erasures logged at once: logged, neither certificate named
                certificates[e["at"]] = None
            if e["digest"]:
                digests[e["at"]] = e["digest"]
            if counts.get(e["at"], 0) is not None:  # a completion's several erasures share one time: summed
                counts[e["at"]] = counts.get(e["at"], 0) + e["count"] if isinstance(e["count"], int) else None
        # Not before the archive's watermark: an archive run moves `status_history` and the events in batches, so
        # mid-archive a time's history rows can be gone while its event is still here (the watermark says the log
        # there is partial: its tombstones read their certificate, or the archived note).
        checked = sorted(t for t in certificates if (t in digests or counts.get(t) is not None)
                         and (archived_before is None or t >= archived_before))
        for h in conn.execute("SELECT at, array_agg(record_id ORDER BY record_id) AS ids FROM status_history "
                              "WHERE new_status = 'erased' AND at = ANY(%s) GROUP BY at", (checked,)) if checked else ():
            if h["at"] in digests:
                if erased_ids_digest(h["ids"]) != digests[h["at"]]:
                    mismatched[h["at"]] = "the records erased at that time don't match its erasure's digest"
            elif len(h["ids"]) > counts[h["at"]]:  # an event from before the digest: its count
                mismatched[h["at"]] = f"the erasure at that time erased {plural(counts[h['at']], 'record')}; " \
                                      f"{len(h['ids'])} tombstones carry its time"
        held = {(h["record_id"], h["at"]) for h in conn.execute(
            "SELECT record_id, at FROM status_history WHERE record_id = ANY(%s) AND new_status = 'erased'",
            ([r["id"] for r in erased],))}
        unhistoried = {r["id"] for r in erased if r["status_changed_at"] in certificates
                       and (r["id"], r["status_changed_at"]) not in held}
    for r in sorted(rows, key=lambda r: r["id"] or ""):
        if r["id"] is None:  # an edge to a record the ledger doesn't hold
            ok = False
            continue
        if r["kind"] == "source":
            sources.add(r["id"])
        if r["status"] == "erased" and not r["payload"]:  # a tombstone: no text to re-hash, by design
            at, name = r["status_changed_at"], f"{r['kind']} ({r['id'][:12]})"
            if at in mismatched:
                notes.append(Note("erased_mismatch", f"{name}: erased at {_when(at)}, but {mismatched[at]}"))
                ok = False
            elif r["id"] in unhistoried and not (archived_before is not None and at < archived_before):
                notes.append(Note("erased_unlogged", f"{name}: erased, but its status history has no erasure at "
                                                     f"{_when(at)}"))
                ok = False
            elif at is not None and at in certificates:
                cert = certificates[at]
                notes.append(Note("erased", f"{name}: erased (" + (f"certificate {cert}, " if cert else "") + f"{_when(at)})"))
                unverifiable = True
            elif at is not None and archived_before is not None and at < archived_before:
                notes.append(Note("erased", f"{name}: erased ({_when(at)}; the log before "
                                            f"{_when(archived_before)} is archived)"))
                unverifiable = True
            else:
                notes.append(Note("erased_unlogged", f"{name}: erased, but the log has no erasure "
                                                     + (f"at {_when(at)}" if at is not None else "for it")))
                ok = False
            continue
        text = open_text(r["payload"]) if open_text is not None else r["payload"]
        named_as = f"{r['uri']} ({r['id'][:12]})" if r["kind"] == "source" else f"{r['kind']} ({r['id'][:12]})"
        if r["kind"] == "source" and r["id"] in receipt_uris and receipt_uris[r["id"]] != r["uri"]:
            # The receipt names the source at another URI than the ledger does (M6-32): compared for every source with
            # text, however its ID matched. A source's ID binds its URI only through the string `uri#tag`, and not at
            # all where the check falls back to the content hash (a tag nulled) or for an ID from before 0.2; the
            # receipt, held outside the database, does. A tombstone (its URI replaced by a keyed hash) isn't compared.
            notes.append(Note("uri_moved", f"{named_as}: {URI_MOVED} {receipt_uris[r['id']]}"))
            ok = False
        sealed = isinstance(r["payload"], str) and r["payload"].startswith(SEALED_PREFIX)
        if sealed and text in (r["payload"], "[encrypted]", "[erased]", "[unreadable]"):
            # Sealed by a codec and not opened: no codec here (or no `open_text`), or the codec couldn't ("[erased]",
            # which today means a destroyed key, a missing key row or an altered envelope alike: finding FT-2).
            # "[unreadable]" (the codec couldn't read the envelope: a damaged value, or one this release can't parse)
            # is unverified too, never a mismatch: nothing was re-hashed (M5-53). It weakens nothing: an altered envelope already reads "[erased]". Text that isn't
            # sealed is re-hashed below whatever it says, so a value that only reads like a marker is still a mismatch.
            notes.append(Note("sealed", f"{named_as}: "
                                        f"{SEALED_UNREADABLE if text == '[unreadable]' else SEALED_UNOPENED}"))
            unverifiable = True
            continue
        if r["kind"] != "source":
            ok &= record_id(r["kind"], text, r["parents"], r["transform"], r["embedding_model"]) == r["id"]
            continue
        if r["version_tag"] is not None:  # its tag, kept: the one ID it can have, no fallback (M6-27)
            ok &= record_id("source", text, [], f"source:{r['uri']}#{r['version_tag']}", None) == r["id"]
            continue
        if r["id"] in (record_id("source", text, [], f"source:{r['uri']}", None),
                       record_id("source", text, [], "source", None)):  # its URI's form, or the content-only one before 0.2
            continue
        # No tag stored and no untagged ID: its content hash, keyed (layers after the first form) or not (the bare
        # digest, the first form). Only a keyed one vouches for the text; an unkeyed one can be remade, and is accepted
        # also where the hasher is keyed (a forger can downgrade a keyed hash), so it leaves the check unverified.
        keyed, unkeyed = (hasher.forms(text)[1:], [sha256_hex(text), hasher.forms(text)[0]]) if text is not None else ([], [])
        when = TAG_SINCE if r["before_tags"] is False else TAG_BEFORE  # NULL: no marker, a schema before 0030
        layers = Hasher.stored_layers(r["content_hash"]) if r["content_hash"] else None
        if layers is not None and layers > hasher.layers:
            # Keyed under more secrets than this process has (none, or a rotation it wasn't told of): it can't be
            # checked here, which isn't a mismatch either (FV-2).
            notes.append(Note("tag_unchecked", f"{named_as}: {when}; {TAG_UNCHECKED}"))
            unverifiable = True
        elif r["content_hash"] in keyed:
            notes.append(Note("tag_keyed", f"{named_as}: {when}; {TAG_KEYED}"))
        elif r["content_hash"] in unkeyed:
            notes.append(Note("tag_unkeyed", f"{named_as}: {when}; {TAG_DOWNGRADED if hasher.enabled else TAG_UNKEYED}"))
            unverifiable = True
        else:
            ok = False
    ok &= sources == named
    out.add(ok and not unverifiable, "each passage and source re-hashes from its stored text, down to the source "
            "versions it names", notes, unverified=ok)
    return out
