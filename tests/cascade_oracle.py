"""`Ledger._cascade` as it was before M5-45 (P38's C2 branch at 8163c0b): the oracle of `tests/test_cascade_paths.py`'s
equivalence tests, kept until 1.0.0 ships (M5-45's design, test 1). Changed only where the callers' interface changed:
`link` is given the IDs of `link_kind`, the queue's statement is kept here (`Ledger._enqueue_rederive`, gone
since M5-45), and the constants are read from the module, so a test's monkeypatch reaches them.
Install it on one ledger with `types.MethodType(cascade_today, led)`."""

import time
from collections.abc import Callable

from receiptdb import ledger as ledger_mod
from receiptdb import tracing
from receiptdb.ledger import CascadeContentionError, Impact, _CascadeProgress


def cascade_today(self, seed_sql: str, params: dict, new_status: str, reason: str, op: str, dry_run: bool,
                  from_statuses: tuple[str, ...] = ("active", "quarantined"),
                  link: Callable[[list[str]], None] | None = None, link_kind: str = "source",
                  guard: Callable[[], bool] | None = None) -> Impact:
    """Set `new_status` on seed records and all their descendants in `from_statuses`, atomically. `guard`
    runs first in the transaction; when it returns False the cascade changes nothing."""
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
        # commit, and later derives from these records then see the new status and are refused.
        seeds = {r["id"] for r in self.conn.execute(f"SELECT id FROM records WHERE id IN ({seed_sql}) FOR UPDATE", params)}
        rows: list = []
        progress = _CascadeProgress(op, started, sp)
        # Each pass walks the graph in a fresh snapshot and changes what it finds, in batches (progress is
        # reported between them); a pass that finds nothing ends it. Children committed mid-way (a derive that
        # held its inputs FOR SHARE before this transaction reached them) appear in the next pass; after
        # CASCADE_PASSES passes of that, the writes are not pausing and the cascade gives up, rolled back.
        for passes in range(1, ledger_mod.CASCADE_PASSES + 1):
            # One statement walks the graph and changes the first batch (a small cascade, the common one, is
            # this statement and the confirming walk: two round trips); the rest follow in batches.
            found = self.conn.execute(
                f"""WITH RECURSIVE downstream(id) AS (
                        {seed_sql}
                        UNION
                        SELECT e.child FROM edges e JOIN downstream d ON e.parent = d.id
                    ),
                    found AS (SELECT r.id, r.kind FROM records r JOIN downstream d ON r.id = d.id
                              WHERE r.status = ANY(%(from_statuses)s)),
                    first AS (UPDATE records r SET status = %(new_status)s, status_reason = %(reason)s,
                                                    status_changed_at = now()
                              WHERE r.id IN (SELECT id FROM found ORDER BY id LIMIT %(batch)s)
                                AND r.status = ANY(%(from_statuses)s)
                              RETURNING r.id)
                    SELECT f.id, f.kind, u.id IS NOT NULL AS changed FROM found f LEFT JOIN first u ON u.id = f.id""",
                {**params, "new_status": new_status, "reason": reason, "from_statuses": list(from_statuses),
                 "batch": ledger_mod.CASCADE_BATCH}).fetchall()
            changed = [r for r in found if r["changed"]]
            rest = [r["id"] for r in found if not r["changed"]]
            rows += changed
            if found:
                progress.report(len(rows), passes, len(rest))
                self._check_ceiling()
            for start in range(0, len(rest), ledger_mod.CASCADE_BATCH):
                batch = self.conn.execute(
                    """UPDATE records r SET status = %(new_status)s, status_reason = %(reason)s, status_changed_at = now()
                       WHERE r.id = ANY(%(ids)s) AND r.status = ANY(%(from_statuses)s)
                       RETURNING r.id, r.kind""",
                    {"ids": rest[start:start + ledger_mod.CASCADE_BATCH], "new_status": new_status, "reason": reason,
                     "from_statuses": list(from_statuses)}).fetchall()
                rows += batch
                changed += batch
                progress.report(len(rows), passes, len(rest) - start - ledger_mod.CASCADE_BATCH)
                self._check_ceiling()
            if not changed:
                passes -= 1  # this walk only confirmed the last one: the cascade settled
                break
        else:
            raise CascadeContentionError(
                f"{op} found new descendants on each of {ledger_mod.CASCADE_PASSES} passes: concurrent writes keep deriving "
                "from the records it is changing. It was rolled back; nothing changed. Retry when the ingest pauses")
        progress.done(len(rows), passes)
        impact = Impact(op, committed=not dry_run, records=[(r["id"], r["kind"]) for r in rows], passes=passes)

        if link is not None and rows:
            link([r["id"] for r in rows if r["kind"] == link_kind])  # IDs since M5-45
        if new_status in ("retracted", "superseded") and rows:
            # Only descendants: the seeds were removed on purpose, so rebuilding them would undo it.
            _enqueue_rederive(self, [r["id"] for r in rows if r["id"] not in seeds], reason)
        logged = {k: (self._log_uri(v) if k == "uri" else v) for k, v in params.items()}
        answers = [r["id"] for r in rows if r["kind"] == "answer"][:1000]  # IDs only: askers stay out of the log
        self._log(op, None, reason=reason, count=len(rows), by_kind=dict(impact.by_kind), answers=answers, passes=passes,
                  **logged)
        if sp is not None:
            sp.set_attribute("receiptdb.records", len(rows))
    impact.seconds = time.perf_counter() - started
    return impact


def _enqueue_rederive(self, ids: list[str], reason: str) -> None:
    # Rebuildable: derived content (not sources, parts, embeddings or answers) that still has an active input.
    self.conn.execute(
        """INSERT INTO rederive_queue (record_id, reason)
           SELECT r.id, %s FROM records r
           WHERE r.id = ANY(%s) AND r.kind NOT IN ('source', 'part', 'embedding', 'answer')
             AND EXISTS (SELECT 1 FROM edges ed JOIN records p ON p.id = ed.parent
                         WHERE ed.child = r.id AND p.status = 'active')
           ON CONFLICT (record_id) DO NOTHING""",
        (reason, ids),
    )
