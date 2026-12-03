"""The M5-09 restore harness's pure part (roadmap M5-09's design): what each restore is expected to show,
how an observation is judged, and the parsing and command building the Docker side (`restore_stack.py`) and the
phases (`restore.py`) share. No Docker, no database, no Enterprise imports here: `tests/test_bench_restore.py` runs it
on fixed inputs.

    event_identity / model_feed_after / classify_feed / classify_webhooks    the change feed after a restore (W4)
    fingerprint_sql / diff_states / distinct_states                          exact table fingerprints
    recovery_conf / basebackup_argv / verifybackup_argv / dump_argv / ...    the commands, guarded
    recovery_facts                                                           what a recovering server's log says
    anchors_upto                                                             the anchors a restored chain can pass
    sequence_range / expected / judge                                        each restore x key store, today and after PR-B/PR-C
    plan / render_summary                                                    the run's cells, disk, and its summary.md

W4 (the feed's contract): an event ID names one event forever. An event's identity is `(id, op, at)`; erasure redacts
`detail` (and a URI in it) of earlier events, so a difference in content alone is "redacted", not a violation.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass

SUBJECTS = ("alice", "bob", "carol", "dave", "erin", "frank")
FORK_GAP = 2 ** 32           # PR-C's fork and the manual one: past every ID a consumer may hold
SEQ_CACHE = 32               # a recovered sequence resumes up to 32 past its last logged value (SEQ_LOG_VALS)
# S: a streaming standby, promoted; C: a file copy of the ledger's data directory, taken while PostgreSQL was cleanly
# stopped after two erasures (bob's, carol's) and before a third (erin's)
RESTORES = ("P-name", "P-lsn", "P-time", "P-end", "B", "D", "DU", "F", "S", "C")
KEY_STORES = ("live", "t0", "pre")
SEQUENCES = ("events.id", "status_history.seq")

# Session settings pinned for every fingerprint, so a row's text form can't change with the connection.
FINGERPRINT_SETTINGS = {"TimeZone": "UTC", "DateStyle": "ISO, YMD", "IntervalStyle": "postgres",
                        "extra_float_digits": "1", "bytea_output": "hex"}


# ---------------------------------------------------------------------------------------------------- the change feed

def content_hash(event: dict) -> str:
    """What erasure may change about an event: its record ID and detail."""
    body = json.dumps({"record_id": event.get("record_id"), "detail": event.get("detail")}, sort_keys=True,
                      separators=(",", ":"), default=str)
    return hashlib.sha256(body.encode()).hexdigest()


def event_identity(event: dict) -> dict:
    """A consumer's log entry for an event it received: W4's identity `(op, at)` under its ID, and the content hash."""
    return {"op": event["op"], "at": str(event["at"]), "content": content_hash(event)}


def model_feed_after(events: list[dict], after: int, limit: int | None = None) -> list[dict]:
    """What `Ledger.events(after=...)` returns over `events` (each with `id` and `feed_seq`): those past the cursor
    event's feed position, or every event when no event has the cursor's ID (`coalesce(..., 0)`), in feed order. So a
    cursor naming a lost event replays from the start until a new event reuses its ID, then seeks from that one."""
    at = next((e["feed_seq"] for e in events if e["id"] == after), 0)
    out = sorted((e for e in events if e["feed_seq"] > at), key=lambda e: e["feed_seq"])
    return out[:limit] if limit is not None else out


def first_new_class(first_new: int | None, restored_max: int, floor_us: int | None = None) -> str | None:
    """Where the first ID handed out after the restore landed against the restored `max(id)`. With `floor_us` (the
    clock in microseconds since the epoch at or before the restore), a first ID past it is `>time`: PR-C's fork sets
    the sequence to `greatest(clock_us, greatest(last_value, max(id)) + 1)`, so its first ID is above both; past
    max + 2^32 (the manual fork's `setval`) is `>max+2^32`."""
    if first_new is None:
        return None
    gap = first_new - restored_max
    if gap == 1:
        return "max+1"
    if 1 < gap <= SEQ_CACHE + 1:
        return "<=max+33"
    if floor_us is not None and first_new > floor_us:
        return ">time"
    if gap > FORK_GAP:
        return ">max+2^32"
    return "other"


def classify_feed(seen: dict[int, dict], delivered: list[dict], new_ids: list[int], restored_max: int,
                  restored_ids: list[int] = (), floor_us: int | None = None) -> dict:
    """A consumer's resumption after a restore. `seen`: its log before the loss (`{id: event_identity}`); `delivered`:
    every event it received resuming from its cursor (read to the end of the feed); `new_ids`: the events written after
    the restore. Each delivered event is a `replay` (an ID it saw, same identity and content), `redacted` (same
    identity, content changed by an erasure), a `w4_violation` (an ID it saw naming another event: an ID-deduplicating
    consumer drops it), a `duplicate` (delivered twice in this resumption) or `new`; `skipped` are new events never
    delivered (a cursor that seeked past them); `unseen_skipped` are events the restore brought back (`restored_ids`)
    that the consumer never saw and the feed never delivered (Fable's S1: a skip of a pre-cut event, which `skipped`
    can't see). `lost_by_dedup` is what an ID-deduplicating consumer never processes. `floor_us`: PR-C's time floor."""
    counts = {"replay": 0, "redacted": 0, "w4_violation": 0, "duplicate": 0, "new": 0}
    violations, got = [], set()
    for e in delivered:
        i = e["id"]
        if i in got:
            counts["duplicate"] += 1
            continue
        got.add(i)
        if i not in seen:
            counts["new"] += 1
            continue
        mine, before = event_identity(e), seen[i]
        if (mine["op"], mine["at"]) != (before["op"], before["at"]):
            counts["w4_violation"] += 1
            violations.append(i)
        elif mine["content"] != before["content"]:
            counts["redacted"] += 1
        else:
            counts["replay"] += 1
    skipped = sorted(set(new_ids) - got)
    # Fable's S1: an event the restore brought back that the consumer never saw (past its cursor in the lost
    # history) and the feed never delivered: a skip `new_ids` alone can't see.
    unseen = sorted(set(restored_ids) - set(seen) - got)
    first_new = min(new_ids) if new_ids else None
    return {**counts, "skipped": len(skipped), "skipped_ids": skipped[:20], "violation_ids": violations[:20],
            "unseen_skipped": len(unseen), "unseen_skipped_ids": unseen[:20],
            "lost_by_dedup": counts["w4_violation"] + len(skipped) + len(unseen),
            "first_new_id": first_new, "first_new": first_new_class(first_new, restored_max, floor_us),
            "w4_holds": counts["w4_violation"] == 0}


def classify_webhooks(seen: list[dict], after: list[dict], new_ids: list[int], restored_max: int,
                      restored_ids: list[int] = (), floor_us: int | None = None) -> dict:
    """Webhook deliveries (`{"webhook_id", "events"}`, the recording sender's) before the loss and after the restore,
    classified as the feed is, plus `webhook_id_reuse`: a delivery after the restore whose `webhook-id` a receiver saw
    on a delivery of other events (a receiver de-duplicating by message ID drops the whole batch)."""
    log: dict[int, dict] = {}
    batches: dict[str, list] = {}

    def ids(d):
        return [(e["id"], e["op"], str(e["at"])) for e in d["events"]]
    for d in seen:
        for e in d["events"]:
            log.setdefault(e["id"], event_identity(e))
        batches[d["webhook_id"]] = ids(d)
    out = classify_feed(log, [e for d in after for e in d["events"]], new_ids, restored_max, restored_ids, floor_us)
    reuse = [d["webhook_id"] for d in after if d["webhook_id"] in batches and batches[d["webhook_id"]] != ids(d)]
    return {**out, "deliveries": len(after), "webhook_id_reuse": len(reuse), "reused_ids": reuse[:10]}


# ----------------------------------------------------------------------------------------------------- fingerprints

def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def fingerprint_sql(schema: str, table: str) -> str:
    """One logged table's exact fingerprint: its row count and the sum of every row's 64-bit text hash (order-free).
    Run under FINGERPRINT_SETTINGS on a raw connection before any Ledger attaches (a Ledger's start writes)."""
    t = f"{quote_ident(schema)}.{quote_ident(table)}"
    return f"SELECT count(*) AS n, coalesce(sum(hashtextextended(t::text, 0)::numeric), 0)::text AS h FROM {t} t"


def diff_states(a: dict, b: dict, *, ignore: tuple[str, ...] = ()) -> list[str]:
    """What differs between two saved states (`{"tables": {name: {"n", "h"}}, ...scalars}`): one line per table or
    value, empty when they match exactly. A table in one state only is a difference."""
    out = []
    ta, tb = a.get("tables", {}), b.get("tables", {})
    for t in sorted(set(ta) | set(tb)):
        if t in ignore:
            continue
        if t not in ta or t not in tb:
            out.append(f"table {t}: only in {'the first' if t in ta else 'the second'}")
        elif ta[t] != tb[t]:
            out.append(f"table {t}: {ta[t]['n']} rows {ta[t]['h']} != {tb[t]['n']} rows {tb[t]['h']}")
    for k in sorted((set(a) | set(b)) - {"tables", *ignore}):
        if a.get(k) != b.get(k):
            out.append(f"{k}: {a.get(k)!r} != {b.get(k)!r}")
    return out


def distinct_states(*states: dict) -> bool:
    """fp(T0) != fp(T1) != fp(T2): the timeline's points are told apart by their tables, or the run proves nothing."""
    fps = [json.dumps(s.get("tables", {}), sort_keys=True) for s in states]
    return len(set(fps)) == len(fps)


# --------------------------------------------------------------------------------------------------------- commands

ARCHIVE_DIR = "/m509/archive"


def recovery_conf(target: dict | None, *, archive: str = ARCHIVE_DIR) -> list[str]:
    """The settings a PITR start appends to postgresql.auto.conf (with recovery.signal beside it). `target` names one of
    `name`, `lsn`, `time`, or none (`{}`: to the end of the archive, P-end); `None` is a base backup alone (B): no
    recovery settings at all, only `archive_mode=off`. Every restore starts with archiving off, so it never archives
    into the original's archive."""
    lines = ["archive_mode = 'off'"]
    if target is None:
        return lines
    named = [k for k in ("name", "lsn", "time") if target.get(k) is not None]
    unknown = set(target) - {"name", "lsn", "time"}
    if unknown:
        raise ValueError(f"unknown recovery targets {sorted(unknown)}")
    if len(named) > 1:
        raise ValueError(f"one recovery target at a time, not {named}")
    lines.append(f"restore_command = 'cp {archive}/%f %p'")
    if named:
        k = named[0]
        v = target[k]
        if k == "time" and not re.search(r"\.\d+([+-]\d{2}(:?\d{2})?|Z| UTC)$", str(v)):
            raise ValueError(f"a time target needs microseconds and a zone, not {v!r}")
        if "'" in str(v):
            raise ValueError("a recovery target can't hold a quote")
        lines.append(f"recovery_target_{k} = '{v}'")
        if k == "lsn":
            lines.append("recovery_target_inclusive = 'true'")  # P-lsn stops after the target record (the default, named)
        lines.append("recovery_target_action = 'promote'")
    return lines


def basebackup_argv(host: str, port: int, user: str, dest: str, label: str) -> list[str]:
    """A plain-format base backup with its WAL streamed (`-Fp -Xs`: what pg_verifybackup can check), fast checkpoint."""
    return ["pg_basebackup", "-h", host, "-p", str(port), "-U", user, "-D", dest, "-Fp", "-Xs", "-c", "fast",
            "-l", label, "--no-password"]


def standby_argv(host: str, port: int, user: str, dest: str, slot: str) -> list[str]:
    """A streaming standby's clone, as the failover pair's (`bench/faults/pair.compose.yml`): `-R` writes
    `standby.signal` and `primary_conninfo` (the password from PGPASSWORD with it), `-X stream`, fast checkpoint; with a
    replication slot created for it (`-C -S`)."""
    return ["pg_basebackup", "-h", host, "-p", str(port), "-U", user, "-D", dest, "-Fp", "-Xs", "-c", "fast", "-R",
            "-C", "-S", slot, "--no-password"]


def verifybackup_argv(dest: str) -> list[str]:
    return ["pg_verifybackup", dest]


DUMP_KINDS = ("D", "DU", "keys")


def dump_argv(kind: str, host: str, port: int, user: str, db: str, out: str, schema: str | None = None) -> list[str]:
    """`pg_dump -Fc` for the ledger (`D`), the ledger with unlogged data (`DU`, the negative control: the only argv
    without `--no-unlogged-table-data`) or the key store (`keys`)."""
    if kind not in DUMP_KINDS:
        raise ValueError(f"dump kind is one of {DUMP_KINDS}, not {kind!r}")
    argv = ["pg_dump", "-h", host, "-p", str(port), "-U", user, "-d", db, "-Fc", "-f", out, "--no-password"]
    if schema:
        argv += ["-n", schema]
    if kind != "DU":
        argv.append("--no-unlogged-table-data")
    return argv


def restore_argv(host: str, port: int, user: str, db: str, dump: str, jobs: int = 4) -> list[str]:
    return ["pg_restore", "-h", host, "-p", str(port), "-U", user, "-d", db, "--exit-on-error", "-j", str(jobs),
            "--no-password", dump]


def listing_argv(dump: str) -> list[str]:
    """A custom-format dump as SQL text on stdout: what a marker grep reads (the `-Fc` file itself is compressed, so a
    grep of it finds nothing whatever it holds)."""
    return ["pg_restore", "-f", "-", dump]


# ------------------------------------------------------------------------------------------------- recovery facts

_FACTS = [
    ("stop", re.compile(r'recovery stopping (?:at|before|after) .*')),
    ("pitr_start", re.compile(r'starting point-in-time recovery to .*')),
    ("archive_recovery_start", re.compile(r'starting archive recovery')),
    ("backup_recovery_start", re.compile(r'starting backup recovery .*')),
    ("consistent_at", re.compile(r'consistent recovery state reached at ([0-9A-F]+/[0-9A-F]+)')),
    ("redo_done", re.compile(r'redo done at ([0-9A-F]+/[0-9A-F]+)')),
    ("last_xact", re.compile(r'last completed transaction was at log time (.+)')),
    ("archive_recovery_complete", re.compile(r'archive recovery complete')),
    ("ready", re.compile(r'database system is ready to accept connections')),
]
_TIMELINE = re.compile(r'selected new timeline ID: (\d+)')
_RESTORED = re.compile(r'restored log file "([0-9A-F]{24})" from archive')
_TARGET = re.compile(r'recovery stopping (at|before|after) (?:restore point "([^"]+)"|WAL location \(LSN\) "([^"]+)"|'
                     r'(?:commit|abort) of transaction (\d+))(?:, time (.+))?')
_ERRORS = re.compile(r'\b(FATAL|PANIC):\s+(.*)')


def recovery_facts(log: str) -> dict:
    """What a recovering server's log says (its stderr): where recovery stopped and why, the new timeline, the WAL
    files restored from the archive, the redo end, whether it came up, and any FATAL or PANIC line. The last of each."""
    out: dict = {"timeline": None, "restored_files": 0, "last_restored": None, "errors": []}
    for line in log.splitlines():
        msg = line.split("LOG:  ", 1)[-1].strip()
        for key, rx in _FACTS:
            m = rx.search(msg)
            if m:
                out[key] = m.group(1) if m.groups() else True
                if key == "stop":
                    out["stop"] = m.group(0)
        if m := _TIMELINE.search(msg):
            out["timeline"] = int(m.group(1))
        if m := _RESTORED.search(msg):
            out["restored_files"] += 1
            out["last_restored"] = m.group(1)
        if m := _TARGET.search(msg):
            out["stop_kind"] = m.group(1)
            out["stop_target"] = ({"name": m.group(2)} if m.group(2) else {"lsn": m.group(3)} if m.group(3)
                                  else {"xid": int(m.group(4))})
            if m.group(5):
                out["stop_time"] = m.group(5)
        if m := _ERRORS.search(line):
            out["errors"].append(f"{m.group(1)}: {m.group(2)}")
    return out


# ------------------------------------------------------------------------------------------------------ the chain

def anchors_upto(anchors: list[dict], chain_seq: int) -> tuple[list[dict], list[dict]]:
    """The signed anchors a chain restored to position `chain_seq` can pass, and those from the lost history after it
    (each verifies as "truncated" against the restored chain, and as "rewritten" once new events pass its position)."""
    kept = [a for a in anchors if a["chain_seq"] <= chain_seq]
    lost = [a for a in anchors if a["chain_seq"] > chain_seq]
    return kept, lost


# ---------------------------------------------------------------------------------------------------- expectations

# Which point each restore lands on, and how its sequences resume (section 2 step 8; Fable's read).
# S, the streaming standby: cloned from the ledger after T0, streaming through t1, the crash restart and t2, then the
# ledger stopped and the standby promoted at T2 (the live run's end), as P-end ends there.
# C, the clean-stop copy: the ledger stopped cleanly (fast) in t2 after carol's erasure and the c2 catch-up, before
# erin's, its data directory copied and the ledger started again: its point is Tc, between them.
TARGET = {"P-name": "T1", "P-lsn": "T1", "P-time": "T1", "P-end": "T2", "B": "T0", "D": "T0", "DU": "T0", "F": "T0",
          "S": "T2", "C": "Tc"}
PHYSICAL = {"P-name", "P-lsn", "P-time", "P-end", "B", "S", "C"}
POINTS = ("T0", "T1", "Tc", "T2")   # the timeline's points in order (Tc: the clean-stop copy's, inside t2)
ANSWERED = {"T0": "T0", "T1": "T1", "T2": "Tc"}   # the first point holding each saved answer (t2's is before Tc)


def sequence_range(restore: str, *, forked: bool, post_target_draws: int = 0, floor_offset: int = 0,
                   pr_c: bool = False) -> tuple[int, int | None]:
    """The first value a sequence hands out after the restore, as an offset from the restored `max`: a dump restores
    the sequence exactly (D, DU: +1); a base backup taken by a quiescent fast checkpoint too (B: +1), and a copy of a
    cleanly stopped data directory (C: the shutdown checkpoint writes the sequences as they stood); a PITR resumes
    from the last logged value, up to 32 ahead (P-name, P-lsn, P-end: +1..+33), as a promoted standby does (S: it
    replayed the same WAL), P-time also past the draws of the first
    transaction after the target (it stops before that commit, its WAL-logged draws replayed). Forked by hand (F): past
    max + 2^32; by PR-C: past the clock in microseconds and the restored max (past 2^32 only on a ledger's first fork,
    so not asserted)."""
    if forked:  # F: the manual setval past 2^32; else PR-C's fork, `greatest(clock_us, greatest(last_value, max) + 1)`
        if restore == "F" and pr_c:  # the manual setval, then PR-C's own fork at start: the clock's floor or max + 2^32
            return (max(floor_offset + 1, FORK_GAP + 1), None)
        if restore == "F":       # then +1: above the clock at the fork (`floor_offset`: the restore's µs - max) and max
            return (FORK_GAP + 1, FORK_GAP + SEQ_CACHE + 1)
        return (max(floor_offset + 1, 2), None)
    if restore in ("D", "DU", "B", "F", "C"):
        return (1, 1)
    if restore == "P-time":
        return (1, SEQ_CACHE + 1 + max(0, post_target_draws))
    return (1, SEQ_CACHE + 1)


@dataclass(frozen=True)
class Cell:
    restore: str
    keys: str = "live"

    def __post_init__(self):
        if self.restore not in RESTORES:
            raise ValueError(f"restore is one of {RESTORES}, not {self.restore!r}")
        if self.keys not in KEY_STORES:
            raise ValueError(f"key store is one of {KEY_STORES}, not {self.keys!r}")

    @property
    def id(self) -> str:
        return f"{self.restore}x{self.keys}"


# The timeline: who exists and who is erased at each point, in the ledger and in each key store (section 1).
#   T0: alice..dave seeded (erin seeded too, frank not yet). K_pre: before dave. t1: bob erased, frank keyed.
#   t2: carol erased; Tc, the clean-stop copy; erin erased with the key store down (her destruction pending in the
#   ledger's key_destructions, or since the keystore-erase change refused and retried, her key destroyed).
IN_LEDGER = {"T0": {"alice", "bob", "carol", "dave", "erin"},
             "T1": {"alice", "bob", "carol", "dave", "erin", "frank"},
             "Tc": {"alice", "bob", "carol", "dave", "erin", "frank"},
             "T2": {"alice", "bob", "carol", "dave", "erin", "frank"}}
ERASED_IN_LEDGER = {"T0": set(), "T1": {"bob"}, "Tc": {"bob", "carol"}, "T2": {"bob", "carol", "erin"}}
KEYS_PRESENT = {"live": {"alice", "dave", "erin", "frank"},             # bob, carol destroyed; erin pending, still there
                "t0": {"alice", "bob", "carol", "dave", "erin"},       # before any erasure; no frank
                "pre": {"alice", "bob", "carol", "erin"}}              # older than the ledger: no dave, no frank


LIVE_ERASED = ("bob", "carol", "erin")   # erased in the live history: the certificates (and subjects) kept outside


def expected(cell: Cell, *, pr_b: bool = False, pr_c: bool = False, post_target_draws: int = 0,
             fork_floor_offset: int = 0, erin_refused: bool = False, watermark: bool = False,
             feed_start: bool = False) -> dict:
    """What `cell` shows (section 2's steps), today (`pr_b`, `pr_c` False) or with PR-B or PR-C merged.

    `readable` (step 4) is per subject in the restored ledger after its rebuild, before remediation: a subject reads only
    where the ledger holds its data unerased and the key store its key. P-end replays erin's pending destruction at
    start, so her key goes on the live key store too. `gone` (step 3) are the subjects the ledger holds unerased whose
    vector copies the rebuild deletes for good, their key missing (an erased subject's copies went with its erasure).
    DU is the exception: its unlogged copy came back with the dump and `vectors_ready` with it, so nothing is rebuilt,
    nothing deleted, and every restored subject's vector is served whatever the key store holds.
    `erasure_verify` (step 5) is `verify-erasure`'s exit per live certificate: 0 where the ledger has that erasure, 1
    where the restore undid it (its records aren't tombstones). `receipts` (step 6) is `verify-receipt`'s exit per saved
    receipt: 0 verified, 3 unverified (a lineage record sealed and unreadable, or erased), 1 failed (`not_in_ledger`: an
    answer from after the restore point). Remediation (step 11) re-erases each live erasure the restore undid; after it
    no erased subject reads, each new certificate verifies, and bob's receipt is unverified.
    Event IDs (step 8): the events sequence is forked by the manual `setval` (F) and by PR-C (not on DU, whose
    unlogged data hides the restore); `status_history.seq` is never forked.
    `feed_start` (migration 0036): the feed forks at every PostgreSQL start, so every restore put in place under
    another PostgreSQL than the one its feed last jumped under forks by itself: DU (its dump carries `feed_start`,
    loaded into the restore instance) and C (the copy's files, started), before any event of the restored ledger is
    numbered.
    `erin_refused`: the live erasure with the key store down refused (main since the keystore-erase change) and its
    retry destroyed her key on the live key store, so no destruction is pending anywhere: on live keys erin reads
    nowhere, and a restore from before her erasure deletes her copies for good (`gone`) until remediation erases her.
    `watermark` (M5-55, on main): a restored unlogged copy made before keys the key store has destroyed since is
    withheld from search (`checking`) and rebuilt, so DU no longer serves plaintext: it reads as D does.
    C (the clean-stop copy, Tc) carries its search copy and the incarnation marker as they stood, erin's vector among
    them: with the watermark and a key store that destroyed a key since the copy (erin's, on live keys), it is withheld
    and rebuilt without her (`gone`); with no key destroyed since, it is served as it is (nobody erased is in it). The
    events after the copy (erin's erasure's) must not get their IDs again (`ids_past_lost_history`): the first event
    the restored ledger writes is the rebuild's own (`rebuild_vectors`, as the first `receipt` command connects), so
    only a fork made by the database covers it (`feed_start`). Before 0036 the cell ran `receipt feed fork` after the
    rebuild (`feed_fork`), too late for that event: the finding this cell made."""
    point = TARGET[cell.restore]
    keys = set(KEYS_PRESENT[cell.keys])
    if erin_refused and cell.keys == "live":
        keys.discard("erin")
    if point == "T2":
        keys.discard("erin")  # her key_destructions row came back with the ledger and completes at enable()
    present = IN_LEDGER[point]
    erased = ERASED_IN_LEDGER[point]
    destroyed = ({"bob", "carol"} | ({"erin"} if erin_refused or point == "T2" else set())) if cell.keys == "live" \
        else set()
    du_withheld = cell.restore == "DU" and watermark
    du = cell.restore == "DU" and not watermark
    copy = cell.restore == "C"
    copy_withheld = copy and watermark and "erin" in destroyed   # a key destroyed since the copy: erin's
    readable = {s: (s in keys and s not in erased) for s in sorted(present)}
    redo = [s for s in LIVE_ERASED if s not in erased]
    # DU: its unlogged data hides the restore from PR-C; C (its marker kept too) was forked by hand, as F is. With
    # `feed_start` both fork by themselves at the restore instance's first event
    forked = cell.restore in ("F", "C") or (pr_c and cell.restore != "DU") or feed_start
    lost_history = point != "T2"
    anchors_lost = POINTS.index(point) < POINTS.index("Tc")   # the last anchor is at c2, before Tc
    reuse = lost_history and not forked

    def receipt(s: str, at: str) -> int:
        if POINTS.index(ANSWERED[at]) > POINTS.index(point):
            return 1
        return 0 if readable.get(s) else 3
    receipts = {"alice-T0": receipt("alice", "T0"), "bob-T0": receipt("bob", "T0"),
                "alice-T1": receipt("alice", "T1"), "alice-T2": receipt("alice", "T2")}
    return {
        "target": point,
        "vectors_before_rebuild": "restored" if du or (copy and not copy_withheld) else
                                  "withheld" if du_withheld or copy_withheld else "empty",
        "plaintext_vector_served": du,
        # Deleted for good only where the cell's key store destroyed the key (main's F6: a copy whose key is merely
        # missing, as frank's on t0 or dave's on pre, is kept unopened, left out of search, not deleted)
        "gone": [] if du else sorted(s for s in present if s not in keys and s not in erased and s in destroyed),
        "readable": readable,
        "vectors_kept": {s: (s not in erased) if du else readable[s] for s in sorted(present)},
        "erasure_verify": {s: 0 if s in erased else 1 for s in LIVE_ERASED},
        "receipts": receipts,
        "anchors_all": "truncated" if anchors_lost else "ok",
        "anchors_filtered": "ok",
        "anchors_after_writes": "rewritten" if anchors_lost else "ok",
        "anchor_log": 0,
        "sequences": {"events.id": sequence_range(cell.restore, forked=forked, post_target_draws=post_target_draws,
                                                  floor_offset=fork_floor_offset, pr_c=pr_c),
                      "status_history.seq": sequence_range("D" if cell.restore == "F" else cell.restore, forked=False,
                                                           post_target_draws=post_target_draws)},
        "id_reuse": reuse,
        "w4_holds": not reuse,
        # enough new events reach the cursor's ID: the feed seeks past. With PR-C the live crash restart forked the IDs,
        # so c2 lies past REACH_LIMIT of a restore that doesn't fork (DU): step 8 can't reach it, nothing is skipped
        "skips": reuse and not pr_c,
        "erin_key_destroyed": "erin" not in keys,           # pending: where her row came back and completed (T2)
        "pending_destructions": 0,
        "uris": {s: s not in erased for s in sorted(present)},   # erasure replaces the URI with its hash
        "unseen_skipped": 0,
        # The restored files after remediation (`erase(compact=True)`: VACUUM FULL of records, vectors and
        # vector_store): bob's plaintext vector bytes are gone, even where his vector was served (DU's restored copy,
        # or rebuilt under a key store that still had his key). A plain erasure leaves them (F8).
        **({"bob_vector_in_files": False} if cell.restore in ("D", "DU") else {}),
        # C: the new IDs start past every ID the live history handed out after the copy (T2's largest), which
        # without a fork they would take again; before 0036, `receipt feed fork` ran too (exit 0)
        **({"ids_past_lost_history": True} if copy else {}),
        **({"feed_fork": 0} if copy and not feed_start else {}),
        "remediated": redo,
        "readable_after_remediation": {s: readable[s] and s not in LIVE_ERASED for s in sorted(present)},
        "remediation_verify": {s: 0 for s in redo},
        "vectors_kept_after_remediation": {s: ((s not in erased) if du else readable[s]) and s not in LIVE_ERASED
                                           for s in sorted(present)},
        "uris_after_remediation": {s: s not in LIVE_ERASED for s in sorted(present)},
        "receipts_after_remediation": {**receipts, "bob-T0": 3},
    }


def expected_api(*, pr_b: bool = False, pr_c: bool = False) -> dict:
    """Cell 13, the API left running while its database is swapped for P-name in place (same port): today nothing
    rebuilds the sealed copy until a search answers 503 (PR-B rebuilds at the new incarnation, unasked); the change
    feed from c2, a cursor the restore lost, starts again from the feed's first event (PR-C resumes from the fork's
    last shared position), and the three retractions' events take IDs the consumer saw (PR-C forks first)."""
    return {"ready_without_search": pr_b, "first_search": 200 if pr_b else 503, "ready_after_search": True,
            "events_after_c2": "from_fork" if pr_c else "from_start", "api_id_reuse": not pr_c,
            "retractions": [200, 200, 200]}


def judge_api(observed: dict, *, pr_b: bool = False, pr_c: bool = False) -> dict:
    want, today = expected_api(pr_b=pr_b, pr_c=pr_c), expected_api()
    return {k: "not run" if k not in observed else "finding" if observed[k] != w else
            "as expected after the PR" if w != today[k] else "as expected" for k, w in want.items()}


def expected_failover(*, pr_b: bool = False, pr_c: bool = False) -> dict:
    """The standby cell's server (`S-server`): an app through a VIP on the old primary (the live ledger at T2), the
    primary stopped and the VIP moved to the promoted standby. The standby has the primary's whole history, so the
    feed from c2 resumes after the cursor (the events after c2, then new ones), and no ID is handed out again with or
    without PR-C. The database's incarnation marker (unlogged) is empty after the promotion, so the server sees a new
    incarnation; with PR-B it refills without a search, as in cell 13."""
    return {"incarnation_changed": True, "ready_without_search": pr_b, "first_search": 200 if pr_b else 503,
            "ready_after_search": True, "events_after_c2": "after_cursor", "api_id_reuse": False,
            "retractions": [200, 200, 200]}


def judge_failover(observed: dict, *, pr_b: bool = False, pr_c: bool = False) -> dict:
    want, today = expected_failover(pr_b=pr_b, pr_c=pr_c), expected_failover()
    return {k: "not run" if k not in observed else "finding" if observed[k] != w else
            "as expected after the PR" if w != today[k] else "as expected" for k, w in want.items()}


def expected_cleancopy_server(*, pr_b: bool = False, pr_c: bool = False, feed_start: bool = False) -> dict:
    """The clean-stop copy's server (`C-server`): an app on the live ledger at its end (erin erased), then PostgreSQL
    stopped, the copy put in its data directory (taken before erin's erasure: her vector in its search copy) and
    started on the same port, under the running app. The copy keeps the incarnation marker, so the server sees no new
    incarnation; it sees PostgreSQL's start (`pg_postmaster_start_time`, GC-4), forgets its key-store checks and checks
    each sealed ledger again: the key store destroyed erin's key since the copy, so the search copy is rebuilt without
    her, with no search (PR-B's watch; before it, a search's 503 started the rebuild). Her vector and its sealed copy
    are gone after it, and a search answers 200. The rebuild logs an event (`rebuild_vectors`), the first the copy
    writes: with `feed_start` (migration 0036) the feed forks at the PostgreSQL start, so it and every later event take
    IDs past the live ledger's last (`ids_past_lost_history`); before it they took the IDs of the events after the copy."""
    return {"incarnation_changed": False, "restart_noticed": pr_b, "ready_without_search": pr_b,
            "first_search": 200 if pr_b else 503, "ready_after_search": True, "erased_since_copy_served": False,
            "ids_past_lost_history": feed_start}


def judge_cleancopy_server(observed: dict, *, pr_b: bool = False, pr_c: bool = False, feed_start: bool = False) -> dict:
    want, today = expected_cleancopy_server(pr_b=pr_b, pr_c=pr_c, feed_start=feed_start), expected_cleancopy_server()
    return {k: "not run" if k not in observed else "finding" if observed[k] != w else
            "as expected after the PR" if w != today[k] else "as expected" for k, w in want.items()}


def judge_controls(ctl: dict) -> dict:
    """The positive and negative controls (Fable's S6: the needle bug passed because nothing judged them): bob's
    vector bytes in the stopped ledger's files, none in the base backup or the archive; the URI marker in D's SQL and
    the payload marker nowhere; bob's vector text in DU's SQL, not D's. With the standby cell: the ledger served bob's
    vector while the standby streamed at T0, and the standby's files (stopped cleanly then, and again after its
    promotion) hold bob's URI (logged: the scan sees them) and not his vector bytes. With the clean-stop copy: its files
    hold bob's URI and erin's vector (unlogged: kept by the clean stop; she is erased only after the copy), and not
    bob's vector bytes (erased before it, his search copy's row gone with the crash restart's reset)."""
    checks = {"stopped_ledger_has_bob_vector": ctl["stopped_ledger"]["bob_vector"] >= 1,
              "base_has_no_bob_vector": ctl["base"]["bob_vector"] == 0,
              "archive_has_no_bob_vector": ctl["archive"]["bob_vector"] == 0,
              "dump_D_has_uri": ctl["dump_D_sql"]["uri"] >= 1,
              "dump_D_has_no_bob_vector": ctl["dump_D_sql"]["bob_vector_text"] == 0,
              "dump_DU_has_bob_vector": ctl["dump_DU_sql"]["bob_vector_text"] >= 1,
              "payload_nowhere": all(v.get("payload", 0) == 0 for v in ctl.values() if isinstance(v, dict))}
    if "standby_following" in ctl:  # the standby cell's: its files while it streamed at T0, and after its promotion
        sb = ctl["standby_following"]
        checks.update({
            "standby_primary_had_bob_vector": sb.get("primary_serves_bob_vector") is True,
            "standby_has_uri": sb["uri"] >= 1,                    # the scan reads the standby's files: a logged needle
            "standby_has_no_bob_vector": sb["bob_vector"] == 0,
            "promoted_standby_has_no_bob_vector": ctl["standby_promoted"]["bob_vector"] == 0})
    if "cleancopy" in ctl:  # the clean-stop copy's files: after bob's erasure, before erin's
        cc = ctl["cleancopy"]
        checks.update({
            "cleancopy_has_uri": cc["uri"] >= 1,                  # the scan reads the copy's files: bob's URI, logged
            "cleancopy_has_erin_vector": cc["erin_vector"] >= 1,  # the search copy as it stood: what the check catches
            "cleancopy_has_no_bob_vector": cc["bob_vector"] == 0})
    return {k: "as expected" if ok else "finding" for k, ok in checks.items()}


def classify_log(stdout: str, code: int) -> str:
    """`receipt-ee verify-log`'s verdict: `ok`, `truncated` (an anchor past the chain's end), `rewritten` (an anchor
    whose position now holds another head) or `tampered` (any other problem)."""
    if code == 0 and stdout.startswith("OK"):
        return "ok"
    if "the chain was truncated" in stdout:
        return "truncated"
    if "the chain was rewritten before anchored position" in stdout:
        return "rewritten"
    return "tampered"


PR_DEPENDENT = {"sequences", "id_reuse", "w4_holds", "skips"}   # cell 13 has its own: expected_api


def _matches(key: str, want, got) -> bool:
    if key == "sequences":
        for name, (lo, hi) in want.items():
            v = (got or {}).get(name)
            if v is None or v < lo or (hi is not None and v > hi):
                return False
        return True
    return want == got


def judge(cell: Cell, observed: dict, *, pr_b: bool = False, pr_c: bool = False, post_target_draws: int = 0,
          fork_floor_offset: int = 0, erin_refused: bool = False, watermark: bool = False,
          feed_start: bool = False) -> dict:
    """Each observed check against the expectation for the PRs found: `as expected`, `as expected after the PR` (a
    check the PR changes, matching its new behaviour) or `finding`; a check not observed is `not run`. `observed`'s
    `sequences` are offsets of the first new value from the restored max."""
    want = expected(cell, pr_b=pr_b, pr_c=pr_c, post_target_draws=post_target_draws,
                    fork_floor_offset=fork_floor_offset, erin_refused=erin_refused, watermark=watermark,
                    feed_start=feed_start)
    today = expected(cell, post_target_draws=post_target_draws, erin_refused=erin_refused, watermark=watermark)
    out = {}
    for key, w in want.items():
        if key not in observed:
            out[key] = "not run"
        elif not _matches(key, w, observed[key]):
            out[key] = "finding"
        elif key in PR_DEPENDENT and w != today[key]:
            out[key] = "as expected after the PR"
        else:
            out[key] = "as expected"
    return out


# ----------------------------------------------------------------------------------------------------------- the plan

# Peak disk in GB per scale: the ledger, its base backup and archive, dumps, one restored copy, the key store's (with
# room for the 1M rebuild's index build). The 1M figure is the design's ~40 GB; a run needs a quarter more free.
DISK_GB = {"tiny": 1, "small": 3, "100k": 8, "1m": 40}
SMALL_CELLS = [Cell(r) for r in ("P-name", "P-lsn", "P-time", "P-end", "B", "D", "DU", "F", "S", "C")] + \
    [Cell("D", "t0"), Cell("B", "t0"), Cell("P-name", "t0"), Cell("D", "pre")]
TINY_CELLS = [Cell("D"), Cell("P-name"), Cell("P-end"), Cell("P-name", "t0"), Cell("S"), Cell("C")]  # the opt-in test's
LARGE_CELLS = [Cell("B"), Cell("D"), Cell("P-name")]
LARGE_REBUILDS = "P-name"    # the one 1M restore whose sealed copy is rebuilt (timed; the others only checked empty)
CHECKS_LARGE = ("crypto", "vectors", "chain", "feed")
CHECKS_SMALL = ("crypto", "vectors", "chain", "feed", "api", "unlogged", "pending", "order")


class PlanRefused(ValueError):
    pass


def plan(scale: str, *, free_gb: float | None = None) -> dict:
    """The run at `scale`: its cells (restore x key store), which checks run, which restores rebuild the sealed copy,
    and the disk it needs; refused when `free_gb` is short of a quarter over the peak."""
    if scale not in DISK_GB:
        raise PlanRefused(f"scale is one of {tuple(DISK_GB)}, not {scale!r}")
    need = DISK_GB[scale]
    if free_gb is not None and free_gb < need * 1.25:
        raise PlanRefused(f"{free_gb:.1f} GB free; the {scale} run peaks at ~{need} GB and needs {need * 1.25:g} GB free")
    # 1M runs the small matrix whole (Joel 2026-11-30: every cell the small run covers, at 1M records, each with its
    # rebuild and checks); 100k keeps the design's reduced set (B, D, P-name, one rebuild)
    large = scale == "100k"
    cells = LARGE_CELLS if large else TINY_CELLS if scale == "tiny" else SMALL_CELLS
    checks = CHECKS_LARGE if large else tuple(c for c in CHECKS_SMALL if c != "api") if scale == "tiny" else CHECKS_SMALL
    return {"scale": scale, "cells": [c.id for c in cells], "checks": list(checks),
            "rebuild": [LARGE_REBUILDS] if large else sorted({c.restore for c in cells}),
            "rebuild_cap_min": 90 if scale == "1m" else 30, "disk_gb": need}


# --------------------------------------------------------------------------------------------------------- the summary

def render_summary(results: dict) -> str:
    """summary.md: one row per cell with its judged checks (findings named), then the timings."""
    lines = [f"# M5-09 restore run: {results.get('run', '?')} ({results.get('scale', '?')})", ""]
    prs = results.get("prs", {})
    lines.append(f"PR-B {'present' if prs.get('pr_b') else 'absent'}, PR-C {'present' if prs.get('pr_c') else 'absent'}, "
                 f"the fork at a PostgreSQL start (0036) {'present' if prs.get('feed_start') else 'absent'}.")
    lines += ["", "| Cell | Target | As expected | After the PR | Findings |", "|---|---|---|---|---|"]
    total = 0
    for cid, cell in sorted(results.get("cells", {}).items()):
        v = cell.get("verdicts", {})
        findings = sorted(k for k, x in v.items() if x == "finding")
        total += len(findings)
        findings += [f"{k} (warning)" for k, x in sorted(v.items()) if x == "warning"]
        lines.append(f"| {cid} | {cell.get('target', '?')} | {sum(x == 'as expected' for x in v.values())} | "
                     f"{sum(x == 'as expected after the PR' for x in v.values())} | {', '.join(findings) or 'none'} |")
    controls = results.get("controls_verdicts", {})
    if controls:
        bad = sorted(k for k, v in controls.items() if v != "as expected")
        total += len(bad)
        lines += ["", f"Controls: {len(controls) - len(bad)} of {len(controls)} as expected"
                  + (f"; findings: {', '.join(bad)}" if bad else "") + "."]
    lines += ["", f"{total} finding{'s' if total != 1 else ''}."]
    timings = results.get("timings", {})
    if timings:
        lines += ["", "| Timing | Seconds |", "|---|---|"]
        lines += [f"| {k} | {v:.1f} |" for k, v in sorted(timings.items())]
    return "\n".join(lines) + "\n"
