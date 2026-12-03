"""Replaying erasure certificates after a restore (roadmap M5-09 F3): `receipt erase --replay <certificate>…`.

A restore to a point before an erasure brings back what it erased: the subjects, URIs, labels, unsealed vectors and
the events naming them (with Enterprise crypto-shredding and a separate key store, the sealed content stays
unreadable). The operator still holds the erasure's certificate, and that is enough to erase it all again: a
certificate carries the subject only as its keyed hash (`subject_hash`), and a URI erasure its URI (the operator's
form) or the URI's keyed hash (the data subject's form), but the restored ledger holds the plaintext of everything it
holds unerased. So the ledger maps each hash back to its own subjects and URIs (`HashIndex`), through every secret
layer the hash may carry, and the ordinary erasure runs again for each. No list of erased people needs to be kept
anywhere outside the ledger.

The replay runs each erasure as the original ran: it promotes the subject's proposed candidates first when the
original did (`scope.candidates.promoted`), and compacts when it was compacted (once, after every erasure of the
command). It never passes the DSR request again: the platform was told once. It refuses:
- a certificate that was altered (its digest: unkeyed, so it catches accidents, not forgery) or a dry run's;
- one that names another ledger (`ledger`: its schema, and its ID, migration 0034; GA-2): a subject's keyed hash is
  the same in every tenant of one deployment, and a record's ID is derived from its content, so the same document
  through the same pipeline has the same IDs in two tenants, chunks and embeddings included: the records can't tell.
  The ID decides when both carry one: the same ID under another schema's name is this ledger, restored or renamed
  (replayed, `renamed_from` says so); another ID is another ledger. With `this_ledger` it replays anyway (its ID
  didn't come back with the restore, say), and the erasure's reason says so;
- a certificate from before it named its ledger: one none of whose listed records is in this ledger, or only sources
  (`this_ledger` accepts sources alone). Not when every listed record here is a tombstone and nothing under the hash
  is live or in plaintext: that is `already_erased`, with nothing to erase;
- one whose hash carries more secret layers than this process knows (a rotation it wasn't told about): an error, not
  "no subject here";
- one that lists records a legal hold or a retention requirement kept, when nothing keeps those records here now (the
  hold was placed after the backup, released since, or the requirement's period ended): `force` erases them anyway,
  and says so in the erasure's reason; the runbook places the holds again first;
- one older than the backup: every listed record here is erased already, yet what the hash maps to is live, so it was
  written after that erasure. An ordinary `receipt erase` erases it, deliberately;
- one whose erasure this ledger already holds (its erase event is here, or a replay's, or the log was archived past
  its time: `_holds_erasure`) while its subject is in plaintext in the events or a detector's candidates: written
  after that erasure, as above (FZ-1);
- one that lists no record while records here carry its subject: the erasure found none, so they were written after it
  or the certificate is another ledger's.
An erasure by subject also redacts where no record is involved: a signed-in person's events keep only the keyed hash of
`by`, and a detector's candidates naming them only the subject's keyed hash; and it removes the subject's held-back
erasures on records another erasure erased since (`_settle_held_rows`), each holding the subject in plaintext. A
restore brings those back too, so the replay asks the map before it calls a certificate settled, and runs the erasure
again when any holds the subject in plaintext, a certificate that lists no record included (FZ-1).
After the erasures it reads the listed records again: one neither erased nor held (it named the subject only in the
history the restore lost, say) makes the outcome `live`, not a success.

`verify.verify_erasure` uses the same map, so `receipt verify-erasure` needs no `--subject` for a certificate whose
hash a subject here matches.
"""

from __future__ import annotations

import json
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone

from psycopg import sql

from .hashing import Hasher, sha256_hex
from .labels import fold_subject
from .ledger import (DSR_KEPT_COLUMNS, CascadeBusyError, DeferredErasureError, ErasureCertificate,
                     KeyStoreUnavailableError, Ledger, ReceiptError, plural)

# Where the ledger keeps a data subject in plaintext, as (table, SQL listing the distinct values): the records' subjects
# (held ones too), a detector's candidates, a signed-in person's events (`by`, written with its keyed hash `by_h`,
# ADR-0020: a skip scan of `events_by_user_idx`, migration 0019, one index probe per distinct person, not a read of
# the log), the unreleased holds on a subject, the erasures they hold back and the DSR requests waiting on them. Read
# once per command (`HashIndex`), however many certificates it replays; the records' read is the large one.
SUBJECT_SOURCES = (
    ("records", "SELECT DISTINCT unnest(subjects) AS v FROM records WHERE status <> 'erased' AND subjects <> '{}'"),
    ("subject_candidates", "SELECT DISTINCT subject AS v FROM subject_candidates"),
    ("events", """WITH RECURSIVE t(v) AS (
                      (SELECT detail->>'by' FROM events WHERE detail ? 'by_h' AND detail->>'by' IS NOT NULL
                       ORDER BY detail->>'by' LIMIT 1)
                      UNION ALL
                      SELECT (SELECT detail->>'by' FROM events WHERE detail ? 'by_h' AND detail->>'by' > t.v
                              ORDER BY detail->>'by' LIMIT 1) FROM t WHERE t.v IS NOT NULL)
                  SELECT v FROM t WHERE v IS NOT NULL"""),
    ("holds", "SELECT DISTINCT subject AS v FROM holds WHERE subject IS NOT NULL"),
    ("held_erasures", "SELECT DISTINCT subject AS v FROM held_erasures WHERE subject IS NOT NULL"),
    ("dsr_requests", "SELECT DISTINCT subject AS v FROM dsr_requests"),
)
# Where it keeps a URI in plaintext: a source's URI, the origins every derived record carries, a hold on a URI.
URI_SOURCES = (
    ("records", "SELECT DISTINCT uri AS v FROM records WHERE status <> 'erased' AND uri IS NOT NULL "
                "UNION SELECT DISTINCT unnest(origins) FROM records WHERE status <> 'erased'"),
    ("holds", "SELECT DISTINCT uri AS v FROM holds WHERE uri IS NOT NULL"),
)


class UnknownLayersError(ReceiptError):
    """A certificate's hash carries more secret layers than this process knows: a rotation it wasn't told about."""


def hash_layers(stored: str, hasher: Hasher, what: str = "subject_hash") -> int:
    """How many secret layers `stored` carries, when this process can compute that many; else UnknownLayersError (or
    ReceiptError for a value that isn't a keyed hash at all)."""
    n = Hasher.stored_layers(stored) if isinstance(stored, str) else None
    if n is None:
        raise ReceiptError(f"its {what} isn't a keyed hash")
    if n > hasher.layers:
        raise UnknownLayersError(
            f"its {what} carries {plural(n, 'secret layer')} and this process knows {hasher.layers}: set "
            "RECEIPTDB_SUBJECT_SECRET and RECEIPTDB_SUBJECT_SECRET_PREVIOUS as the ledger's server has them (with "
            "Enterprise, its master key), or the hash can't be matched")
    return n


class HashIndex:
    """The ledger's plaintext subjects and URIs by their keyed hash: each source read once, each layer count's hashes
    computed once, on first use. One per command; an erasure it runs leaves it stale, which is harmless: a stale entry
    maps to a subject with nothing left, and `replay` checks what is live before it acts."""

    def __init__(self, conn, hasher: Hasher, tables: set[str] | None = None):
        self.conn, self.hasher, self._tables = conn, hasher, tables
        self._values: dict[str, set[str]] = {}
        self._by_layers: dict[tuple[str, int], dict[str, set[str]]] = {}

    def present(self) -> set[str]:
        """The tables of the current schema (read once)."""
        if self._tables is None:
            self._tables = {r["t"] for r in self.conn.execute(
                "SELECT table_name AS t FROM information_schema.tables WHERE table_schema = current_schema()")}
        return self._tables

    def _plain(self, kind: str) -> set[str]:
        if kind not in self._values:
            sources, fold = (SUBJECT_SOURCES, True) if kind == "subject" else (URI_SOURCES, False)
            present = self.present()
            values = {r["v"] for table, q in sources if table in present for r in self.conn.execute(q)}
            self._values[kind] = {fold_subject(v) if fold else v for v in values if v and not Hasher.is_hashed(v)}
        return self._values[kind]

    def lookup(self, kind: str, stored: str, what: str) -> list[str]:
        n = hash_layers(stored, self.hasher, what)
        if (kind, n) not in self._by_layers:
            m: dict[str, set[str]] = defaultdict(set)
            for v in self._plain(kind):
                m[self.hasher.keyed_hex(sha256_hex(v), n)].add(v)
            self._by_layers[(kind, n)] = m
        return sorted(self._by_layers[(kind, n)].get(stored, ()))

    def subjects(self, subject_hash: str) -> list[str]:
        """The data subjects held here in plaintext whose keyed hash, in the layers `subject_hash` carries, is
        `subject_hash` (folded, as erasure takes them). UnknownLayersError for more layers than the hasher knows."""
        return self.lookup("subject", subject_hash, "subject_hash")

    def uris(self, uri_hash: str) -> list[str]:
        """The URIs held here in plaintext whose keyed hash is `uri_hash` (any layer it carries)."""
        return self.lookup("uri", uri_hash, "uri_hash")


def subjects_for(conn, hasher: Hasher, subject_hash: str, tables: set[str] | None = None) -> list[str]:
    return HashIndex(conn, hasher, tables).subjects(subject_hash)


def uris_for(conn, hasher: Hasher, uri_hash: str, tables: set[str] | None = None) -> list[str]:
    return HashIndex(conn, hasher, tables).uris(uri_hash)


@dataclass
class Replay:
    """One certificate's replay. `outcome`:
    - `replayed` (`would_replay` in a dry run): its erasures ran, and every record it lists here is erased or held;
    - `already_erased`: every record it lists here is erased (or held back from this erasure, its own row on it:
      `_held_back`; one held back from another erasure only is not, and the erasure runs), nothing live is under its
      hash, and nothing the erasure redacts holds its subject in plaintext (`_unredacted`): nothing to do;
    - `nothing`: it lists no record and nothing here holds its subject in plaintext where the erasure redacts it (or it
      is by URI: such an erasure changed nothing), so there is nothing to replay;
    - `owed_completed` (`would_complete_owed` in a dry run): this ledger holds its erasure (`_holds_erasure`), and the
      held-back erasures it still owed here (a held record nothing keeps now, a row of its subject on a record another
      erasure erased since) were completed, as `receipt retention` completes them: its own rows only (`_owed`), and
      by subject what was written about them since too (decision 87 (a));
    - `live`: a record it lists here is neither erased nor held after the replay (`live` names them): the record named
      the subject or URI only in the history the restore lost, so the hash doesn't reach it;
    - `refused` (`why`): nothing erased by it (unless `erasures` lists some that ran before a failure)."""

    certificate: str  # the certificate's ID ("" for one from before 0.6)
    kind: str  # "subject" or "uri" ("" when refused before that was known)
    hash: str = ""  # the keyed hash it carries (an operator form's URI, as its keyed hash)
    outcome: str = ""
    why: str = ""
    listed: int = 0  # records it lists, erased or held
    present: int = 0  # of those, in this ledger
    subjects: list[str] = field(default_factory=list)  # what the hash maps to, in plaintext
    uris: list[str] = field(default_factory=list)
    erasures: list[ErasureCertificate] = field(default_factory=list)
    live: list[str] = field(default_factory=list)
    forced: list[str] = field(default_factory=list)  # held records erased under `force` (their IDs)
    sources_only: bool = False  # replayed under `this_ledger`: only sources of it were found here
    other_ledger: str = ""  # replayed under `this_ledger` though it names another ledger: which
    renamed_from: str = ""  # it names this ledger by its ID under another schema's name: that name
    compact: bool = False  # the original was compacted, and the caller owes the compaction (`compact=False`)
    busy: bool = False  # refused because a large cascade found no slot: run it again (exit 75)
    owed: int = 0  # held-back records it owed that were completed (`owed_completed`)
    # Refused because a separate key store didn't answer its erasure, which failed with nothing erased (M5-09 F2 B),
    # or not tried after a certificate that met that: retryable, as everywhere; run it again (exit 75)
    unavailable: bool = False

    @property
    def ok(self) -> bool:
        return self.outcome not in ("refused", "live")

    @property
    def retry(self) -> bool:
        """Refused for now only: the same command run again replays it (a cascade slot, the key store)."""
        return self.busy or self.unavailable

    def by_kind(self) -> Counter:
        return sum((c.by_kind for c in self.erasures), Counter())

    def to_dict(self, plaintext: bool = False) -> dict:
        """The report: counts, records by kind, and the hash. The subjects and URIs it mapped to only with `plaintext`
        (`--show-identifiers`): a report goes to logs, and after the erasure it would be their only copy."""
        out = {"certificate": self.certificate, "kind": self.kind, "hash": self.hash, "outcome": self.outcome,
               "ok": self.ok, "listed": self.listed, "present": self.present,
               "matched": len(self.subjects) + len(self.uris), "by_kind": dict(self.by_kind())}
        if self.why:
            out["why"] = self.why
        if self.retry:
            out["retry"] = True
        if plaintext:
            out |= {"subjects": self.subjects, "uris": self.uris}
        if self.live:
            out["live"] = self.live
        if self.forced:
            out["forced"] = self.forced
        if self.sources_only:
            out["sources_only"] = True
        if self.other_ledger:
            out["other_ledger"] = self.other_ledger
        if self.renamed_from:
            out["renamed_from"] = self.renamed_from
        if self.owed:
            out["owed"] = self.owed
        out["erasures"] = [c.to_dict() for c in self.erasures]
        return out


def _held_ids(entry: dict) -> tuple[list[str], list[str]]:
    """The holds and retention requirements a certificate's `held` entry names: the operator's form lists each hold as
    {id, matter, reason}, the data subject's by ID."""
    holds = [h["id"] if isinstance(h, dict) else h for h in entry.get("holds") or []]
    return holds, [q["id"] if isinstance(q, dict) else q for q in entry.get("retention") or []]


def _unkept(led: Ledger, cert: dict) -> tuple[list[str], str]:
    """The records the certificate lists as held that this ledger holds unerased with nothing keeping them now (no
    unreleased hold covers them, no live requirement retains them), and what is gone of what kept them: the holds
    and requirements missing or released here, or else a hold released since or a period that has ended."""
    held = {h["id"]: h for h in cert.get("held") or [] if isinstance(h, dict) and h.get("id")}
    if not held:
        return [], ""
    rows = led.conn.execute(
        sql.SQL("SELECT r.id, {} FROM records r WHERE r.id = ANY(%s) AND r.status <> 'erased' ORDER BY r.id").format(
            sql.SQL(DSR_KEPT_COLUMNS)),
        (sorted(held),)).fetchall()
    unkept = [r["id"] for r in rows if not r["holds"] and not r["retained"]]
    if not unkept:
        return [], ""
    named_holds = sorted({h for rid in unkept for h in _held_ids(held[rid])[0]})
    named_reqs = sorted({q for rid in unkept for q in _held_ids(held[rid])[1]})
    live_holds = {r["id"] for r in led.conn.execute(
        "SELECT id FROM holds WHERE id = ANY(%s) AND released_at IS NULL", (named_holds,))}
    live_reqs = {r["id"] for r in led.conn.execute(
        "SELECT id FROM retention_requirements WHERE id = ANY(%s) AND retired_at IS NULL", (named_reqs,))}
    gone = [f"hold {h} missing or released" for h in named_holds if h not in live_holds] + \
           [f"retention requirement {q} missing or retired" for q in named_reqs if q not in live_reqs]
    return unkept, ", ".join(gone) or "a hold released since, or a retention period that has ended"


def _live_under(led: Ledger, subjects: list[str], uris: list[str]) -> int:
    """How many records neither erased nor held carry one of `subjects`, or are at or derive from one of `uris` (erase's
    own seeds)."""
    return led.conn.execute(
        """SELECT count(*) AS n FROM records WHERE status NOT IN ('erased', 'held') AND (
               (subjects && %(s)s::text[] AND subjects <> '{}')
               OR (kind = 'source' AND uri = ANY(%(u)s)) OR origins && %(u)s::text[])""",
        {"s": subjects, "u": uris}).fetchone()["n"]


def _unredacted(led: Ledger, subjects: list[str], tables: set[str]) -> int:
    """How many rows hold one of `subjects` in plaintext where an erasure by subject redacts them whatever it finds in
    the records (FZ-1): a signed-in person's events (`by`, written with `by_h`; `_redact_actor`, `user:` only), a
    detector's candidates (`subject_candidates.subject`, hashed or removed), and the subject's held-back erasures on
    records erased since (another erasure erased the record; the subject's own erasure removes the row,
    `_settle_held_rows`: owed, not kept). Holds, held-back erasures on records still held and waiting DSR requests keep
    the subject while something holds it back, so they are not counted."""
    users = [s for s in subjects if s.startswith("user:")]
    n = 0
    if users and "events" in tables:
        n += led.conn.execute("SELECT count(*) AS n FROM events WHERE detail ? 'by_h' AND detail->>'by' = ANY(%s)",
                              (users,)).fetchone()["n"]
    if subjects and "subject_candidates" in tables:
        n += led.conn.execute("SELECT count(*) AS n FROM subject_candidates WHERE subject = ANY(%s)",
                              (subjects,)).fetchone()["n"]
    if subjects and "held_erasures" in tables:
        n += led.conn.execute("""SELECT count(*) AS n FROM held_erasures h JOIN records r ON r.id = h.record_id
                                 WHERE h.subject = ANY(%s) AND r.status = 'erased'""", (subjects,)).fetchone()["n"]
    return n


def _owed(led: Ledger, cert: dict, kind: str, subjects: list[str], tables: set[str]) -> list[str]:
    """The records whose held-back erasure is due now and belongs to this certificate's erasure: for an erasure by
    subject the rows of its subjects, for one by URI the subject-less rows on the records it lists as held. Never
    another subject's row on the same record: that is their erasure's to complete, and completing it would erase what
    was written about them since (`_owed_rows`). Due as `receipt retention` reads it (`Ledger._due_held_erasures`): a
    held record nothing keeps now, or a subject's row on a record another erasure erased since."""
    if "held_erasures" not in tables:
        return []
    if kind == "subject":
        if not subjects:
            return []
        ids = [r["record_id"] for r in led.conn.execute(
            "SELECT record_id FROM held_erasures WHERE subject = ANY(%s)", (subjects,))]
    else:
        ids = [h["id"] for h in cert.get("held") or [] if isinstance(h, dict) and h.get("id")]
    if not ids:
        return []
    return sorted({rid for group in led._due_held_erasures(ids, _owed_rows(kind, subjects)).values() for rid in group})


def _held_back(led: Ledger, kind: str, subjects: list[str], ids: list[str], tables: set[str]) -> set[str]:
    """Of the held records `ids`, those this certificate's erasure holds back here: a row of its subjects on them, or
    for an erasure by URI a subject-less one."""
    if not ids or "held_erasures" not in tables:
        return set()
    return {r["record_id"] for r in led.conn.execute(
        """SELECT record_id FROM held_erasures WHERE record_id = ANY(%(ids)s)
           AND (subject = ANY(%(s)s) OR (subject IS NULL AND cardinality(%(s)s::text[]) = 0))""",
        {"ids": ids, "s": _owed_rows(kind, subjects)})}


def _owed_rows(kind: str, subjects: list[str]) -> list[str]:
    """Whose held-back rows a certificate's erasure owes (`Ledger._due_held_erasures`'s `subjects`): its subjects', or
    for an erasure by URI the subject-less ones (an empty list)."""
    return subjects if kind == "subject" else []


def _complete_owed(led: Ledger, out: Replay, owed: list[str], how: str, dry_run: bool) -> Replay:
    """The held-back erasures the certificate's erasure still owes, completed as `receipt retention` completes them,
    on a ledger that holds that erasure (`how`, `_holds_erasure`): the original isn't run again, and its completion
    reaches what the retention run's would (by subject, the records about them written since too, decision 87 (a)).
    Then what is left under its hash is judged as for a settled certificate: written after the erasure, so refused."""
    try:
        out.erasures = led.complete_deferred_erasures(dry_run=dry_run, ids=owed,
                                                      subjects=_owed_rows(out.kind, out.subjects), busy_raises=True)
    except CascadeBusyError:
        raise
    except DeferredErasureError as e:
        out.erasures = list(e.completed)
        out.unavailable = e.key_store_unavailable  # only the key store failed: retryable (exit 75), what ran stays
        out.outcome, out.why = "refused", ("completing the held-back erasures it owes failed: "
                                           + "; ".join(f["error"] for f in e.failed)
                                           + (": run it again" if out.unavailable else ""))
        return out
    except ReceiptError as e:
        out.outcome, out.why = "refused", f"completing the held-back erasures it owes failed: {e}"
        return out
    out.owed = len(owed)
    if not dry_run:
        live = _live_under(led, out.subjects, out.uris) if out.subjects or out.uris else 0
        left = _unredacted(led, out.subjects, {"events", "subject_candidates"}) if out.subjects else 0
        if live or left:
            out.outcome, out.why = "refused", (
                f"this ledger already holds this erasure ({how}); the {plural(len(owed), 'held-back record')} it owed "
                f"{'was' if len(owed) == 1 else 'were'} completed, and what is left under its hash ("
                + ", ".join(([plural(live, 'live record')] if live else [])
                            + ([plural(left, 'row') + " of the events or a detector's candidates"] if left else []))
                + ") was written after it: `receipt erase --subject` erases that, if it is meant")
            return out
    out.outcome = "would_complete_owed" if dry_run else "owed_completed"
    verb = "would be" if dry_run else "was" if len(owed) == 1 else "were"
    out.why = (f"this ledger already holds this erasure ({how}); {plural(len(owed), 'held-back record')} it still "
               f"owed {verb} completed, as `receipt retention` completes them")
    return out


def _holds_erasure(led: Ledger, cert: dict, certificate: str) -> str | None:
    """How this ledger shows it holds the certificate's erasure (its state is from after it), or None when nothing
    shows it, which is read as a restore to before it:
    - its erase event is in the log;
    - a replay's erase event is (its reason starts `replay of certificate <id>:`, `_erase_again`): after a restore
      and a replay the log has the replay's event, never the original's, and a later replay of the same certificate
      must not take what was written since;
    - the log was archived past the erasure's time (`events_archived_before`, the watermark `verify` trusts for an
      erasure archived out of the log): the cut is at least the retention floor old when it is made, so a ledger
      that carries one later than `erased_at` was archived, and so written, after the erasure. Without this an
      archived erase event would read as "restored to before it" and the same person's later events would go."""
    if led.conn.execute("""SELECT 1 FROM events WHERE op = 'erase' AND detail->>'certificate' = %s LIMIT 1""",
                        (certificate,)).fetchone() is not None:
        return "its erase event is here"
    if led.conn.execute("""SELECT 1 FROM events WHERE op = 'erase' AND starts_with(detail->>'reason', %s) LIMIT 1""",
                        (f"replay of certificate {certificate}: ",)).fetchone() is not None:
        return "the erase event of a replay of it is here"
    mark = led.conn.execute("SELECT value FROM settings WHERE key = 'events_archived_before'").fetchone()
    erased_at, archived_before = _when(cert.get("erased_at")), _when(mark["value"] if mark else None)
    if erased_at is not None and archived_before is not None and erased_at < archived_before:
        return f"its log was archived up to {archived_before.isoformat()}, past this erasure's time"
    return None


def _when(value) -> datetime | None:
    """An ISO 8601 time as the certificate and the archive's watermark carry it (naive: UTC), or None."""
    if not isinstance(value, str):
        return None
    try:
        at = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return at if at.tzinfo is not None else at.replace(tzinfo=timezone.utc)


def _came_back(led: Ledger, out: Replay, cert: dict, left: int) -> str | None:
    """Why not to erase again what the erasure redacts and the ledger holds in plaintext (`left` rows), or None to run
    it: the ledger holds this erasure (`_holds_erasure`), so those rows were written after it; or a certificate from
    before 0.6 (no ID) can't tell."""
    rows = f"{plural(left, 'row')} of the events, a detector's candidates or the held-back erasures"
    if not out.certificate:
        return (f"{rows} hold its subject in plaintext, and a certificate from before 0.6 carries no ID to tell whether "
                "this ledger holds its erasure (they came after it) or not (the restore brought them back): `receipt "
                "verify-erasure` shows them; `receipt erase --subject` erases them, if it is meant")
    if (how := _holds_erasure(led, cert, out.certificate)) is not None:
        return (f"this ledger already holds this erasure ({how}), and {rows} that hold its subject in plaintext were "
                "written after it: `receipt erase --subject` erases them, if it is meant (--show-identifiers names "
                "the subject)")
    return None


@dataclass
class LedgerMatch:
    """How a certificate's `ledger` compares with the ledger a connection is on (GA-2; `ledger_match`)."""
    other: str = ""  # it names another ledger: how ("" when not)
    renamed: str = ""  # the same ledger by its ID under another schema's name: the schema it names ("" when not)
    by_id: bool = False  # it names this ledger by its ID


def ledger_match(conn, cert: dict) -> LedgerMatch:
    """Whether the certificate names this ledger (the connection's schema). The ID decides when both carry one: the
    same ID under another schema name is this ledger restored or renamed (`renamed`), another ID is another ledger
    (another database's of the same schema name, say). Without an ID on either side the schema decides. A certificate
    from before it named its ledger matches nothing and nothing refuses it: its records judge, as before."""
    named = cert.get("ledger") if isinstance(cert, dict) else None
    if not isinstance(named, dict):
        return LedgerMatch()
    here_schema = conn.execute("SELECT current_schema() AS s").fetchone()["s"]
    row = conn.execute("SELECT value FROM settings WHERE key = 'ledger_id'").fetchone()
    here_id = row["value"] if row else None
    schema, lid = named.get("schema"), named.get("id")
    if lid and here_id:
        if lid != here_id:
            return LedgerMatch(other=f"ledger ID {lid} (schema {schema}), and this ledger's is {here_id} ({here_schema})")
        return LedgerMatch(renamed=schema if schema != here_schema else "", by_id=True)
    if schema != here_schema:
        return LedgerMatch(other=f"schema {schema}, and this is {here_schema}")
    return LedgerMatch()


def replay(led: Ledger, cert: dict, *, dry_run: bool = False, force: bool = False, this_ledger: bool = False,
           reason: str | None = None, by: str | None = None, index: HashIndex | None = None,
           compact: bool = True) -> Replay:
    """Erase again what the erasure certificate `cert` (either form, as saved) erased, in this ledger (see the module).
    `force` overrides only the hold refusal, `this_ledger` only the ledger's: another ledger named (judged first, on
    its own) or, for a certificate that names none, only sources found. The sources-only and hold refusals are judged
    together, and when both apply both are named; each override used goes into the new erasure's reason. `reason`
    replaces the certificate's own in the new erasure's (`replay of certificate <id>: <reason>`); `by` is who decided the
    candidates' promotion, when the original promoted them. `index`: the command's map, shared by its
    certificates (one is built otherwise). `compact=False` leaves a compaction the original made to the caller (one for
    the command, `Ledger.compact_tables`), flagged in `Replay.compact`. A refusal from the ledger (a reason it won't
    keep) is the outcome `refused`. So is a separate key store that doesn't answer (`KeyStoreUnavailableError`: the
    erasure failed with nothing erased, M5-09 F2 B; or a completion of what it owed stopped there), flagged
    `Replay.unavailable`: retryable, and the caller tries no certificate after it (each would wait for the key store
    again, F7). A cascade waiting for a slot raises, for the caller to wait
    (CascadeBusyError: its `completed` carries the certificates of what was committed before it, which a second call
    doesn't issue again)."""
    from .verify import _digest_ok

    out = Replay(certificate=str(cert.get("id") or "") if isinstance(cert, dict) else "", kind="")

    def refuse(why: str) -> Replay:
        out.outcome, out.why = "refused", why
        return out

    if not isinstance(cert, dict) or not isinstance(cert.get("scope"), dict):
        return refuse("not an erasure certificate (no scope)")
    if not _digest_ok(cert):
        return refuse("its digest doesn't match its contents: it was altered")
    if not cert.get("committed", True):
        return refuse("it is a dry run's: nothing was erased")
    scope = cert["scope"]
    if scope.get("subject_hash"):
        out.kind, stored = "subject", scope["subject_hash"]
    elif scope.get("uri") or scope.get("uri_hash"):
        out.kind, stored = "uri", scope.get("uri") or scope["uri_hash"]
    else:
        return refuse("it is not an erasure by subject or URI (a retention run's: `receipt retention` applies it again)")
    plain_uri = out.kind == "uri" and not Hasher.is_hashed(stored)
    out.hash = led.hasher.keyed(stored) if plain_uri else stored
    if not plain_uri:
        try:
            hash_layers(stored, led.hasher, "subject_hash" if out.kind == "subject" else "uri_hash")
        except ReceiptError as e:
            return refuse(str(e))

    # The right ledger, first: the one it names (GA-2). Every refusal of the ledger is lifted by --this-ledger alone.
    match = ledger_match(led.conn, cert)
    other, ours = match.other, match.by_id
    out.renamed_from = match.renamed
    if other and not this_ledger:
        return refuse(f"it names another ledger: {other}. A record's ID is its content, so another tenant holding the "
                      "same document through the same pipeline has its records too (--schema, --tenant; --this-ledger "
                      "replays it if this is the certificate's ledger: restored into a schema that already had a "
                      "ledger's ID of its own, or from a backup taken before the ledger had its ID, which the upgrade "
                      "then gave it anew)")
    out.other_ledger = other
    ledger_override = [f"--this-ledger: it names {other}"] if other else []
    # A certificate from before it named its ledger: its records must be here, and more than a source's (an ID is its
    # content: the same document in two tenants is one ID).
    kinds = {r["id"]: r.get("kind") for r in [*(cert.get("records") or []), *(cert.get("held") or [])]
             if isinstance(r, dict) and r.get("id")}
    out.listed = len(kinds)
    index = index or HashIndex(led.conn, led.hasher)
    if not kinds:
        # An erasure by URI that found no record changed nothing. One by subject still redacted the subject's events
        # and candidates (FZ-1): run it again when the restore brought those back.
        if out.kind == "subject":
            out.subjects = index.subjects(stored)
        if (owed := _owed(led, cert, out.kind, out.subjects, index.present())) and out.certificate and \
                (how := _holds_erasure(led, cert, out.certificate)) is not None:
            return _complete_owed(led, out, owed, how, dry_run)
        carried = led.conn.execute("SELECT count(*) AS n FROM records WHERE status <> 'erased' AND subjects && %s::text[] "
                                   "AND subjects <> '{}'", (out.subjects,)).fetchone()["n"] if out.subjects else 0
        if carried:  # the erasure found none: never "nothing to replay" while records here carry the subject
            return refuse(f"it lists no record, yet {plural(carried, 'record')} here {'carries' if carried == 1 else 'carry'} "
                          "its subject: written after the erasure, named by a change the restore lost, or the "
                          "certificate is another ledger's or tenant's: `receipt erase --subject` erases them, if it "
                          "is meant")
        left = _unredacted(led, out.subjects, index.present()) if out.subjects else 0
        if not left:
            out.outcome = "nothing"
            out.why = ("it lists no record, and nothing here holds its subject in plaintext" if out.kind == "subject"
                       else "it lists no record: an erasure by URI that found none changed nothing")
            return out
        if (why := _came_back(led, out, cert, left)) is not None:
            return refuse(why)
        return _erase_again(led, out, cert, kinds, scope, dry_run, reason, by, ledger_override, compact)
    found = {r["id"]: r["status"] for r in led.conn.execute(
        "SELECT id, status FROM records WHERE id = ANY(%s)", (sorted(kinds),))}
    out.present = len(found)
    if not found:
        return refuse(f"none of the {plural(len(kinds), 'record')} it lists is in this ledger: a certificate of another "
                      "ledger or tenant (--schema, --tenant), or all its records were written after the backup's point")
    if out.kind == "subject":
        out.subjects = index.subjects(stored)
    else:
        out.uris = [stored] if plain_uri else index.uris(stored)
    # Owed held-back erasures on a ledger that holds the erasure: completed as `receipt retention` would, before any
    # refusal below reads them as written after it (or a held record nothing keeps as a hold lost to the restore), so
    # the outcome doesn't depend on which certificate of a glob ran first.
    if (owed := _owed(led, cert, out.kind, out.subjects, index.present())) and out.certificate and \
            (how := _holds_erasure(led, cert, out.certificate)) is not None:
        return _complete_owed(led, out, owed, how, dry_run)
    live_mapped = _live_under(led, out.subjects, out.uris) if out.subjects or out.uris else 0
    left = _unredacted(led, out.subjects, index.present()) if out.subjects else 0
    if all(status == "erased" for status in found.values()) and not live_mapped and not left:
        # Every listed record here a tombstone and nothing under the hash live or in plaintext: the ledger holds this
        # erasure (a certificate from before the backup), whichever ledger it came from. Nothing to erase, so neither
        # refusal below applies: a sources-only certificate isn't refused for want of --this-ledger.
        out.outcome = "already_erased"
        return out
    # Both refusals judged before either override is honoured, each override for its own (and named when both apply).
    sources_only = all(kinds[rid] == "source" for rid in found) and not ours and not other  # named: no guess needed
    unkept, gone = _unkept(led, cert)  # what the original kept must be kept here too, or the replay would erase it
    refusals = []
    if sources_only and not this_ledger:
        refusals.append(f"only {plural(len(found), 'source')} of the {plural(len(kinds), 'record')} it lists "
                        f"{'is' if len(found) == 1 else 'are'} here, and a source's ID is its content, so the same "
                        "document in another tenant has it (--this-ledger replays it if this is the certificate's "
                        "ledger)")
    if unkept and not force:
        refusals.append(f"{plural(len(unkept), 'record')} it lists as kept by a legal hold or a retention requirement "
                        f"{'is' if len(unkept) == 1 else 'are'} kept by nothing here ({gone}): place the holds again "
                        "first (or --force erases them)")
    if refusals:
        return refuse("; and ".join(refusals))
    out.forced, out.sources_only = unkept, sources_only
    overrides = ([f"forced: {plural(len(unkept), 'held record')} kept by nothing here, {gone}"] if unkept else []) + \
                (["--this-ledger: only sources of it found here"] if sources_only else []) + ledger_override

    held_back = _held_back(led, out.kind, out.subjects, sorted(rid for rid, status in found.items() if status == "held"),
                           index.present())
    if all(status == "erased" or (status == "held" and rid in held_back) for rid, status in found.items()):
        # Settled: erased, or held as the erasure left them (its own held-back row on the record). What is live under
        # the hash came after it: the ledger holds this erasure (a certificate older than the backup). A record held
        # back from another erasure only isn't settled: this one hasn't reached it here, so it runs again.
        if live_mapped:
            return refuse(f"this ledger already holds this erasure (every record it lists here is erased or held); what it "
                          f"maps to ({plural(live_mapped, 'live record')}) was written after it: `receipt erase "
                          f"--{'subject' if out.kind == 'subject' else 'uri'}` erases that, if it is meant")
        # Nothing live, but the events or candidates the erasure redacted may be back in plaintext (FZ-1).
        if not left:
            out.outcome = "already_erased"
            return out
        if (why := _came_back(led, out, cert, left)) is not None:
            return refuse(why)
    if not out.subjects and not out.uris:
        return _check_listed(led, out, kinds, dry_run)
    return _erase_again(led, out, cert, kinds, scope, dry_run, reason, by, overrides, compact)


def _erase_again(led: Ledger, out: Replay, cert: dict, kinds: dict, scope: dict, dry_run: bool, reason: str | None,
                 by: str | None, overrides: list[str], compact: bool) -> Replay:
    """Run the erasure again for each subject and URI the hash maps to here, as the original ran (`replay`)."""
    def refuse(why: str) -> Replay:
        out.outcome, out.why = "refused", why
        return out

    named = f"certificate {out.certificate}" if out.certificate else f"the certificate of {cert.get('erased_at')}"
    because = f"replay of {named}: {reason or cert.get('reason')}"
    if overrides:
        because += f" ({'; '.join(overrides)})"
    promote = out.kind == "subject" and bool((scope.get("candidates") or {}).get("promoted"))
    try:
        for s in out.subjects:
            out.erasures.append(led.erase(subject=s, reason=because, dry_run=dry_run, promote_candidates=promote, by=by))
        for u in out.uris:
            out.erasures.append(led.erase(uri=u, reason=because, dry_run=dry_run))
    except CascadeBusyError as e:
        e.completed = [] if dry_run else list(out.erasures)  # the identifiers before it are erased, and stay so
        raise
    except KeyStoreUnavailableError:  # nothing erased by the erasure that met it; the ledger has logged the cause
        out.unavailable = True
        return refuse("the key store (RECEIPTDB_KEYSTORE_DSN) didn't answer, so the erasure failed with nothing erased"
                      + (f" (after {plural(len(out.erasures), 'erasure')} that ran, which stay erased)"
                         if out.erasures else "") + ": run it again")
    except ReceiptError as e:
        return refuse(f"the erasure failed: {e}" + (f" (after {plural(len(out.erasures), 'erasure')} that ran)"
                                                     if out.erasures else ""))
    out.compact = bool(cert.get("compacted")) and not promote and not dry_run  # the original couldn't have done both
    if out.compact and compact:
        led.compact_tables()
        for c in out.erasures:
            c.compacted = True
        out.compact = False
    return _check_listed(led, out, kinds, dry_run)


def _check_listed(led: Ledger, out: Replay, kinds: dict, dry_run: bool) -> Replay:
    """The outcome, from the listed records as they are now (in a dry run, as its erasures would leave them): one here
    neither erased nor held is `live`. Erasures that ran make it `replayed`, even when they found only events or
    candidates to redact."""
    reached = {rid for c in out.erasures for rid, _ in c.records} | {h["id"] for c in out.erasures for h in c.held}
    now = {r["id"]: r["status"] for r in led.conn.execute(
        "SELECT id, status FROM records WHERE id = ANY(%s)", (sorted(kinds),))}
    out.live = sorted(rid for rid, status in now.items()
                      if status not in ("erased", "held") and not (dry_run and rid in reached))
    if out.live:
        one = len(out.live) == 1
        out.outcome = "live"
        out.why = (f"{plural(len(out.live), 'record')} it lists {'is' if one else 'are'} neither erased nor held here: "
                   f"its {'subject' if out.kind == 'subject' else 'URI'} doesn't reach {'it' if one else 'them'} (named "
                   "only in the history the restore lost): erase them by URI, or promote or relabel the subject onto "
                   f"{'it' if one else 'them'} again and replay")
    elif out.erasures:
        out.outcome = "would_replay" if dry_run else "replayed"
    else:
        out.outcome = "already_erased"
    return out


def load(path: str) -> dict:
    """A saved certificate: the JSON `receipt erase --certificate` writes or the API answers (`/v1/erase`'s body)."""
    with open(path) as f:
        data = json.load(f)
    if not isinstance(data, dict):
        raise ReceiptError(f"{path}: expected one erasure certificate, a JSON object")
    return data
