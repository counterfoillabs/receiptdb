"""The lifecycle operations' wire-triggered cases (M5-46 piece 7): one operation on one document, cut on the wire, and
the final state checked per record.

`commit_cut.py` runs these beside the erasure's cases: for each of retract, supersede, quarantine, release and relabel,
a cut mid-transaction (after the operation's event is written, its last statement before `COMMIT`: it must roll back
and its retry apply in full) and a cut after `COMMIT` (it committed; the retry finds nothing left to change), in both
pooler modes. The data is the erasure workload's (`workload.ErasureWorkload`: the overlapping families, so the
operation's scope crosses into records two documents share), with the operation's precondition added at setup
(`LifecycleWorkload.setup`): a second version of the document for `supersede` (the `current` it keeps), the document
quarantined for `release`. Every operation acts on the first document, d.

**The ancestor rule, as for erasure.** A record is in scope iff d is in A(r) (for `supersede`, the kept version aside):
every lifecycle cascade walks the graph down from d's source, so a record with d among its ancestors changes with it
and none other does. `applied` is read from d's source in the final state (its status, or for `relabel` its license),
which only this operation touches.

**What is checked** (the design's R invariants, E0 to E5's analogues for withdrawal, numbered as the design does; the
ones a single scripted operation can prove, on piece 1's data, without piece 2's `withdraw` workload):

- **R2 all or nothing, per record** (E1's analogue): every in-scope record has the operation's state (status, or
  license) iff applied, and its state at setup otherwise; every record out of scope its state at setup; on every
  record payload, `meta`, subjects, vectors, durable vector copies and edges unchanged (a withdrawal keeps the
  records); `status_history` one row of the new status per changed record, none otherwise; exactly one event of the
  operation that counts records iff applied (relabel: one or more, one a committed call), each counting the scope's
  records (relabel's: the descendants it recomputed); the operation's side rows (`rederive_queue`
  for retract and supersede, `supersessions` for supersede) none unless applied, and supersede's link to the kept
  version when applied.
- **R3 acknowledged is applied** (E2's): an `ok` operation ⇒ applied, and at most one `ok` impact lists records it
  changed, exactly the scope; `relabel` rewrites its scope on every call (a repeat recomputes the same labels and
  logs another event), so each of its `ok` impacts lists the scope and each of its events counts it.
- **R4 failed is not applied** (E3's): every attempt `fail` ⇒ not applied.
- **R5 no read after** (E4's, strict real-time visibility): a get of d's own record invoked after the first `ok`
  completed shows the new state; a keyword search for d's token invoked after a withdrawal's `ok` (retract,
  quarantine, supersede) returns nothing of d.

Left to piece 2's `withdraw` workload: R1 and R6 (E0's and E5's analogues: a withdrawn record never read back as
current, no reappearance after a read saw it withdrawn), which need concurrent readers and the state machine that
says what a read may legally see; relabel's reads filtered by the new labels (a reader the new labels exclude); and
the plants `retract_skips_memory` and `relabel_two_txns`. These cases' checks are shown to fire on hand-made final
states in `tests/test_fault_checker.py`, as E0's are."""

from __future__ import annotations

from dataclasses import dataclass

from psycopg import sql

from bench.faults import workload
from bench.faults.checker import Violation
from bench.faults.history import History, Op

NEW_LICENSE = "restricted"  # relabel's: stricter than the workload's `internal`, so every descendant's effective one


@dataclass(frozen=True)
class Spec:
    path: str
    status: str | None              # the status the operation sets (None: relabel changes labels, not status)
    withdraws: bool = False         # whether search stops returning the scope
    side: tuple[str, ...] = ()      # the tables the operation writes rows to besides `records` and `events`
    reapplies: bool = False         # a repeat writes again (relabel recomputes its scope each call) or finds nothing

    def body(self, uri: str, data: dict) -> dict:
        return {"retract": {"uri": uri, "reason": "commit cut"},
                "supersede": {"uri": uri, "current": data.get("current"), "reason": "commit cut"},
                "quarantine": {"uri": uri, "reason": "commit cut"},
                "release": {"uri": uri, "note": "commit cut"},
                "relabel": {"uri": uri, "labels": {"license": NEW_LICENSE}, "reason": "commit cut"}}[self.op]

    @property
    def op(self) -> str:
        return self.path.rsplit("/", 1)[1]


OPS: dict[str, Spec] = {
    "retract": Spec("/v1/retract", "retracted", withdraws=True, side=("rederive_queue",)),
    "supersede": Spec("/v1/supersede", "superseded", withdraws=True, side=("rederive_queue", "supersessions")),
    "quarantine": Spec("/v1/quarantine", "quarantined", withdraws=True),
    "release": Spec("/v1/release", "active"),
    "relabel": Spec("/v1/relabel", None, reapplies=True),
}
# The statement each operation's transaction sends last before `COMMIT`: its event (`Ledger._log`). A cut after it
# leaves everything written and nothing committed. Run once a request, so it is never a prepared statement on a fresh
# server (proxy.py: in session mode psycopg prepares a statement after its fifth execution on a connection).
MID = b"INSERT INTO events"
SIDE_KEYS = {"rederive_queue": "record_id", "supersessions": "old_id"}


class LifecycleWorkload(workload.ErasureWorkload):
    """The erasure workload's data with one operation's precondition; `self.data["target"]` is d's URI."""

    name = "lifecycle"
    invariants = ("R2", "R3", "R4", "R5")

    def __init__(self, op: str, docs: int = 4, chunks: int = 50, colliding: bool = True):
        if op not in OPS:
            raise ValueError(f"not a lifecycle operation: {op!r} ({', '.join(OPS)})")
        super().__init__(docs, chunks, colliding)
        self.op, self.spec = op, OPS[op]

    def setup(self, led, rng) -> dict:
        out = super().setup(led, rng)
        u = next(iter(out["docs"]))
        out["target"], out["op"] = u, self.op
        if self.op == "supersede":  # the version supersede keeps: not d's descendant, never in scope
            out["current"] = led.put_source(f"document {out['docs'][u]['token']} revised", u, dict(workload.LABELS))
        if self.op == "release":
            led.quarantine(u, "held for the release case")
        ids = list(out["records"]) + ([out["current"]] if "current" in out else [])
        out["before"] = {r["id"]: {"status": r["status"], "license": r["license"]} for r in led.conn.execute(
            "SELECT id, status, license FROM records WHERE id = ANY(%s)", (ids,))}
        out["scope"] = sorted(r for r, i in out["records"].items() if u in i["A"])
        self.data = out
        return out

    def final_state(self, conn, schema: str) -> dict:
        st = super().final_state(conn, schema)
        data, q = self.data, conn.execute
        ids = list(data["before"])
        st["license"] = {r["id"]: r["license"] for r in q("SELECT id, license FROM records WHERE id = ANY(%s)", (ids,))}
        st["status"] = {r["id"]: r["status"] for r in q("SELECT id, status FROM records WHERE id = ANY(%s)", (ids,))}
        st["history"] = {}
        if self.spec.status:  # the trigger writes a row on each status change (UPDATE only, so none at insert)
            st["history"] = {r["record_id"]: r["n"] for r in q(
                "SELECT record_id, count(*) AS n FROM status_history WHERE new_status = %s AND record_id = ANY(%s) "
                "GROUP BY record_id", (self.spec.status, ids))}
        st["op_events"] = [{"event": r["id"], "count": r["n"]} for r in q(
            "SELECT id, (detail->>'count')::int AS n FROM events WHERE op = %s ORDER BY id", (self.op,))]
        st["side"] = {}
        for t, col in SIDE_KEYS.items():
            st["side"][t] = [r["k"] for r in q(sql.SQL("SELECT {} AS k FROM {} WHERE {} = ANY(%s)").format(
                sql.Identifier(col), sql.Identifier(t), sql.Identifier(col)), (ids,))]
        if "current" in data:
            st["links"] = {(r["old_id"], r["new_id"]) for r in q(
                "SELECT old_id, new_id FROM supersessions WHERE new_id = %s", (data["current"],))}
        return st

    def check(self, history: History, st: dict, verify) -> tuple[list[Violation], dict]:
        return check(self.op, history, self.data, st)


# -- the check ---------------------------------------------------------------------------------------------------------

def state_of(op: str, rid: str, st: dict) -> str:
    return st["license"].get(rid) if op == "relabel" else st["status"].get(rid)


def target_state(op: str) -> str:
    return NEW_LICENSE if op == "relabel" else OPS[op].status


def before_state(op: str, rid: str, data: dict) -> str:
    b = data["before"][rid]
    return b["license"] if op == "relabel" else b["status"]


def applied(op: str, data: dict, st: dict) -> bool:
    src = data["docs"][data["target"]]["source"]
    return state_of(op, src, st) == target_state(op) != before_state(op, src, data)


def attempts(op: str, history: History, data: dict) -> list[Op]:
    return [o for o in history.completed() if o.f == op and o.doc == data["target"]]


def counted_events(st: dict) -> list[dict]:
    """The operation's events that count records (a repeat that found nothing to change logs a count of 0)."""
    return [e for e in st["op_events"] if e["count"]]


def r2_all_or_nothing(op: str, h: History, data: dict, st: dict) -> list[Violation]:
    out, u = [], data["target"]
    ops = attempts(op, h, data)
    app = applied(op, data, st)
    scope = set(data["scope"])
    for rid, info in data["records"].items():
        bad = []
        want = target_state(op) if app and rid in scope else before_state(op, rid, data)
        if state_of(op, rid, st) != want:
            bad.append(f"{'license' if op == 'relabel' else 'status'} {state_of(op, rid, st)}, expected {want}")
        r = st["records"].get(rid)
        if r is None:
            bad.append("the record row is gone")
        else:
            if r["payload"] != info["payload"]:
                bad.append("payload changed")
            if r["meta"] != info["meta"]:
                bad.append("meta changed")
            if r["subjects"] != info["subjects"]:
                bad.append("subjects changed")
        if info["vector"] and rid not in st["vectors"]:
            bad.append("vector missing")
        if info["vector"] and rid not in st["vector_store"]:
            bad.append("vector_store copy missing")
        if workload.edges_by_record(st).get(rid, set()) != workload.edges_by_record(data).get(rid, set()):
            bad.append("edges changed")
        if OPS[op].status:
            n = st["history"].get(rid, 0)
            if n != (1 if app and rid in scope else 0):
                bad.append(f"status_history has {n} '{OPS[op].status}' rows")
        if bad:
            out.append(Violation("R2", info["A"][0], f"{info['kind']} {rid[:12]} (from {', '.join(info['A'])}) "
                                                     f"{'in' if rid in scope else 'out of'} scope, applied={app}: "
                                                     + "; ".join(bad), ops))
    if "current" in data:
        c = data["current"]
        if st["status"].get(c) != "active":
            out.append(Violation("R2", u, f"the kept version {c[:12]} is {st['status'].get(c)}, not active", ops))
    counted = counted_events(st)
    if (len(counted) != (1 if app else 0)) if not OPS[op].reapplies else (bool(counted) != app):
        out.append(Violation("R2", u, f"{len(counted)} {op} events count records, applied={app}", ops))
    want_count = len(scope) - (1 if op == "relabel" else 0)  # relabel counts the descendants it recomputed
    for e in counted:
        if e["count"] != want_count:
            out.append(Violation("R2", u, f"the {op} event counts {e['count']} records, the scope has {want_count}",
                                 ops))
    for t, keys in st["side"].items():
        if keys and (not app or t not in OPS[op].side):
            out.append(Violation("R2", u, f"{t} has {len(keys)} rows for the workload's records, applied={app}", ops))
    if op == "supersede" and app:
        src = data["docs"][u]["source"]
        if (src, data["current"]) not in st.get("links", set()):
            out.append(Violation("R2", u, "superseded, but no supersessions row links the old version to the kept "
                                          "one", ops))
    return out


def r3_acknowledged_is_applied(op: str, h: History, data: dict, st: dict) -> list[Violation]:
    out, u = [], data["target"]
    oks = [o for o in attempts(op, h, data) if o.type == "ok"]
    if oks and not applied(op, data, st):
        out.append(Violation("R3", u, f"a {op} answered ok but d's source isn't {target_state(op)}", oks))
    listing = [o for o in oks if o.result["records"]]
    if len(listing) > 1 and not OPS[op].reapplies:
        out.append(Violation("R3", u, f"{len(listing)} ok impacts list records they changed", listing))
    if OPS[op].reapplies and len(listing) != len(oks):
        out.append(Violation("R3", u, f"{len(oks) - len(listing)} ok {op} impacts list nothing; each rewrites the "
                                      "scope", oks))
    want = set(data["scope"])
    for o in listing:
        got = set(o.result["records"])
        if got != want:
            out.append(Violation("R3", u, f"the impact lists {len(got)} records; {len(got - want)} outside the scope, "
                                          f"{len(want - got)} of the scope's {len(want)} left out", [o]))
    return out


def r4_failed_is_not_applied(op: str, h: History, data: dict, st: dict) -> list[Violation]:
    ops = attempts(op, h, data)
    if ops and all(o.type == "fail" for o in ops) and applied(op, data, st):
        return [Violation("R4", data["target"], f"every {op} failed definitely, yet it is applied", ops)]
    return []


def r5_no_read_after(op: str, h: History, data: dict, st: dict) -> list[Violation]:
    out, u = [], data["target"]
    oks = [o for o in attempts(op, h, data) if o.type == "ok"]
    if not oks:
        return out
    first = min(oks, key=lambda o: o.complete)
    own = set(data["docs"][u]["own"])
    for r in h.completed():
        if r.type != "ok" or r.invoke <= first.complete or r.doc != u:
            continue
        res = r.result or {}
        if r.f == "get" and (r.value or {}).get("id") in own:
            seen = res.get("license") if op == "relabel" else res.get("status")
            if seen != target_state(op):
                out.append(Violation("R5", u, f"a get invoked {(r.invoke - first.complete) / 1e6:.1f} ms after the "
                                              f"{op} was acknowledged saw {seen}, not {target_state(op)}", [first, r]))
        if r.f in ("search", "keyword") and OPS[op].withdraws and u in res.get("docs", ()):
            out.append(Violation("R5", u, f"a {r.f} search invoked {(r.invoke - first.complete) / 1e6:.1f} ms after the "
                                          f"{op} was acknowledged returned the document's content", [first, r]))
    return out


INVARIANTS = {"R2": r2_all_or_nothing, "R3": r3_acknowledged_is_applied, "R4": r4_failed_is_not_applied,
              "R5": r5_no_read_after}


def check(op: str, h: History, data: dict, st: dict, invariants=INVARIANTS) -> tuple[list[Violation], dict]:
    out: list[Violation] = []
    for fn in invariants.values():
        out += fn(op, h, data, st)
    scope = data["scope"]
    n = sum(1 for r in scope if state_of(op, r, st) == target_state(op))
    tally = {"scope": len(scope), "changed": n,
             "outcome": "applied" if n == len(scope) else "untouched" if n == 0 else "partial"}
    return out, tally
