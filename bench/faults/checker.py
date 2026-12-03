"""The erasure checker: a history and the final state in, each invariant's violations out (the design's E0 to E6).

`applied(d)`, whether an erasure of document d committed, is read from the history where it can be (an `ok` erase)
and otherwise from d's source record, which only d's erasure touches. With A(r) the documents a record descends from,
a record's expectation is erased iff some d in A(r) is applied, and as written otherwise.

- **E0 a tombstone is empty**: no read returns a record with status `erased` and a payload.
- **E1 all or nothing, per record**: r is an erased tombstone in every per-record table (`workload.record_check`) iff
  some d in A(r) is applied, and exactly as written otherwise; the log too (d's `put_source` event redacted iff d is
  applied); and the tables the workload never writes for a record hold no row for any (an erasure creates none).
- **E2 acknowledged is applied**: an `ok` erase of d ⇒ applied(d) in the final state, and `verify_erasure` of each `ok`
  certificate is clean.
- **E3 failed is not applied**: every erase of d `fail` (none `ok` or `info`) ⇒ not applied(d).
- **E4 no read after**: a read invoked after the first `ok` erase of d completed carries nothing of d, on any path
  (get, explain, lineage, vector and keyword search; `client.Evidence` says what "of d" is).
- **E5 no resurrection**: after a get of one of d's own records completed showing it gone (a 404, or an empty
  tombstone), no read invoked later carries anything of d.
- **E6 one erasure, one certificate**: per d, at most one `ok` certificate lists records, and exactly one erase event
  counts any iff d is applied; no record is listed by two certificates; a listing certificate for d lists only records
  with d in A(r), and every such record it leaves out was erased by another applied document's erasure.

`info` operations are concurrent with everything after them (they may commit after the API answered), so no invariant
reads an `info` as either outcome; a read that isn't `ok` is dropped. Each violation carries the operations that show
it; `report.slice` adds the faults around them. One function per invariant, each `(Context) -> [Violation]`, so a
later workload composes its own list (`INVARIANTS`)."""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import cached_property

from bench.faults.history import History, Op


@dataclass
class Violation:
    invariant: str
    doc: str
    detail: str
    ops: list[Op] = field(default_factory=list)


@dataclass
class Context:
    history: History
    data: dict
    st: dict
    verify: object  # certificate -> list of problems

    @cached_property
    def ops(self) -> list[Op]:
        return self.history.completed()

    @cached_property
    def erases(self) -> dict[str, list[Op]]:
        out: dict[str, list[Op]] = {u: [] for u in self.data["docs"]}
        for o in self.ops:
            if o.f == "erase":
                out[o.doc].append(o)
        return out

    @cached_property
    def reads(self) -> list[Op]:
        """The `ok` reads, by invocation time."""
        return [o for o in self.ops if o.f != "erase" and o.type == "ok"]

    def oks(self, u: str) -> list[Op]:
        return [o for o in self.erases[u] if o.type == "ok"]

    def source_erased(self, u: str) -> bool:
        return self.st["records"][self.data["docs"][u]["source"]]["status"] == "erased"

    @cached_property
    def applied(self) -> dict[str, bool]:
        return {u: bool(self.oks(u)) or self.source_erased(u) for u in self.data["docs"]}

    def expected_erased(self, rid: str) -> bool:
        return any(self.applied[a] for a in self.data["records"][rid]["A"])

    @cached_property
    def wrong(self) -> dict[str, list[str]]:
        """Each record not matching its expectation, with what is wrong with it."""
        from bench.faults.workload import record_check
        out = {}
        for rid, info in self.data["records"].items():
            if bad := record_check(rid, info, self.expected_erased(rid), self.st, self.data):
                out[rid] = bad
        return out


def e0_tombstone_empty(ctx: Context) -> list[Violation]:
    return [Violation("E0", r.doc, f"{r.f} returned an erased record with its payload", [r])
            for r in ctx.reads if (r.result or {}).get("tombstone_with_content")]


def e1_all_or_nothing(ctx: Context) -> list[Violation]:
    out = []
    for rid, bad in ctx.wrong.items():
        info = ctx.data["records"][rid]
        exp = ctx.expected_erased(rid)
        out.append(Violation("E1", info["A"][0], f"{info['kind']} {rid[:12]} (from {', '.join(info['A'])}) expected "
                                                 f"{'erased' if exp else 'as written'}: {'; '.join(bad)}",
                             [o for a in info["A"] for o in ctx.erases[a]]))
    for table, n in (ctx.st.get("absent") or {}).items():
        if n:
            out.append(Violation("E1", "", f"{table} has {n} rows for the workload's records; it wrote none"))
    return out


def e2_acknowledged_is_applied(ctx: Context) -> list[Violation]:
    out = []
    for u in ctx.data["docs"]:
        oks = ctx.oks(u)
        if oks and not ctx.source_erased(u):
            out.append(Violation("E2", u, "an erase answered ok but the source isn't erased", ctx.erases[u]))
        for o in oks:
            if problems := ctx.verify(o.result["certificate"]):
                out.append(Violation("E2", u, f"verify-erasure: {list(problems)[:3]}", [o]))
    return out


def e3_failed_is_not_applied(ctx: Context) -> list[Violation]:
    return [Violation("E3", u, "every erase failed definitely, yet the document is erased", e)
            for u, e in ctx.erases.items() if e and all(o.type == "fail" for o in e) and ctx.applied[u]]


def _seen_after(ctx: Context, u: str, after: int) -> list[Op]:
    return [r for r in ctx.reads if r.invoke > after and u in (r.result or {}).get("docs", ())]


def e4_no_read_after(ctx: Context) -> list[Violation]:
    out = []
    for u in ctx.data["docs"]:
        if oks := ctx.oks(u):
            first = min(oks, key=lambda o: o.complete)
            for r in _seen_after(ctx, u, first.complete):
                out.append(Violation("E4", u, f"{r.f} invoked {(r.invoke - first.complete) / 1e6:.1f} ms after the "
                                              "erase was acknowledged returned its content", [first, r]))
    return out


def e5_no_resurrection(ctx: Context) -> list[Violation]:
    out = []
    for u in ctx.data["docs"]:
        gone = [r for r in ctx.reads if r.doc == u and (r.result or {}).get("gone")]
        if gone:
            g = min(gone, key=lambda r: r.complete)
            for r in _seen_after(ctx, u, g.complete):
                out.append(Violation("E5", u, f"{r.f} saw the document after a get saw it gone", [g, r]))
    return out


def e6_one_certificate(ctx: Context) -> list[Violation]:
    out = []
    records = ctx.data["records"]
    for u, info in ctx.data["docs"].items():
        listing = [o for o in ctx.oks(u) if o.result["records"]]
        if len(listing) > 1:
            out.append(Violation("E6", u, f"{len(listing)} ok certificates list records", listing))
        events = [x for x in ctx.st["erase_events"].get(info["uri_h"], []) if x["count"]]
        if len(events) != (1 if ctx.applied[u] else 0):
            out.append(Violation("E6", u, f"{len(events)} erase events with records, applied={ctx.applied[u]}",
                                 ctx.erases[u]))
        mine = {r for r, i in records.items() if u in i["A"]}
        for o in listing:
            listed = set(o.result["records"])
            if stray := listed - mine:
                out.append(Violation("E6", u, f"the certificate lists {len(stray)} records outside its scope", [o]))
            for r in sorted(mine - listed):
                if not any(ctx.applied[a] for a in records[r]["A"] if a != u):
                    out.append(Violation("E6", u, f"the certificate leaves out {records[r]['kind']} {r[:12]}, "
                                                  "which no other erasure took", [o]))
    seen: dict[str, Op] = {}
    for o in ctx.ops:
        if o.f == "erase" and o.type == "ok":
            for r in o.result["records"]:
                if r in seen:
                    out.append(Violation("E6", o.doc, f"{r[:12]} listed by two certificates", [seen[r], o]))
                seen[r] = o
    # Conservation: the erase events count every erased record once (one erasure took each), and the `ok`
    # certificates list no more than that (an `info` erasure's certificate was never seen).
    erased = sum(1 for r in ctx.st["records"].values() if r["status"] == "erased")
    counted = sum(x["count"] or 0 for evs in ctx.st["erase_events"].values() for x in evs)
    listed = sum(len(o.result["records"]) for o in ctx.ops if o.f == "erase" and o.type == "ok")
    if counted != erased:
        out.append(Violation("E6", "", f"the erase events count {counted} records; {erased} are erased"))
    if listed > erased:
        out.append(Violation("E6", "", f"the ok certificates list {listed} records; only {erased} are erased"))
    return out


INVARIANTS = {"E0": e0_tombstone_empty, "E1": e1_all_or_nothing, "E2": e2_acknowledged_is_applied,
              "E3": e3_failed_is_not_applied, "E4": e4_no_read_after, "E5": e5_no_resurrection,
              "E6": e6_one_certificate}


def tally(ctx: Context) -> dict:
    """Documents erased, intact and partial, by each document's own records (A(r) = {d}) in every table."""
    out = {"erased": 0, "intact": 0, "partial": 0}
    recs = ctx.st["records"]
    for info in ctx.data["docs"].values():
        n = sum(1 for r in info["own"] if r in recs and recs[r]["status"] == "erased" and not recs[r]["payload"])
        whole = n in (0, len(info["own"])) and not set(ctx.wrong).intersection(info["own"])
        out["partial" if not whole else "erased" if n else "intact"] += 1
    return out


def check(history: History, data: dict, st: dict, verify, invariants=INVARIANTS) -> tuple[list[Violation], dict]:
    """Every invariant's violations, in invariant order, and the documents' tally."""
    ctx = Context(history, data, st, verify)
    out: list[Violation] = []
    for fn in invariants.values():
        out += fn(ctx)
    return out, tally(ctx)
