"""The replay checkpoints' writer (finding GK-6): a point-in-time keyword or hybrid search weighs its terms by the exact
number of passages active at its moment, which it reads from the nearest checkpoint (`passage_totals`, migration 0043)
and the activity between (`Ledger._passages_at`, read-only). Only this worker and `receipt index checkpoints` write
checkpoints (`Ledger.checkpoint_passages`), for the default schema and every Enterprise tenant.

**Settled moments.** A row is stamped with its transaction's start (`created_at`; a status change's time), so a
checkpoint is kept only at a moment no transaction still open started at or before: one still open could commit a row
behind it and make it wrong for good. Every transaction holds a lock on its own virtual transaction ID from its start
to its end, whatever its role, and `pg_locks` shows those to every role (`pg_stat_activity` hides another role's
sessions without `pg_read_all_stats`): `Settle` notes the moment and the virtual transactions open then, and the moment
is settled once all of them have ended (another database's don't count). A prepared transaction (two-phase commit)
holds every moment back while it lasts, whenever it was prepared: PREPARE ends its virtual transaction. A moment held back an hour or more is logged, with the oldest transaction holding it if this role can see it.

**One process per database.** Every process of every replica runs the worker; each step first takes a session
advisory lock (the lease) on a direct connection of its own, and only the process holding it writes. A step every
CHECKPOINT_SECONDS, the first a few seconds after the start (jittered, so replicas started together don't all try at
once). A ledger's first checkpoints are many short transactions (`Ledger.checkpoint_passages`), off the requests' path.
"""

from __future__ import annotations

import logging
import random
import threading
import time
from collections.abc import Callable
from datetime import datetime

from . import pooling

log = logging.getLogger("receiptdb.checkpoints")

CHECKPOINT_SECONDS = 300.0  # between the worker's steps: an hour's checkpoint is written within minutes of settling
FIRST_STEP = (5.0, 30.0)  # the first step this many seconds after the start, at random
FIRST_SETTLE = 10.0  # the first step waits this long at most for a moment to settle, rather than a whole interval
LAG_WARN = 3600.0  # a settled moment this far behind now is logged (an old open transaction: a long dump, say)
LEASE = "receiptdb.checkpoint_worker"


class Settle:
    """Moments, each with the virtual transactions open then; `settled(conn)` is the latest whose transactions have
    all ended (None while none has), and notes a new moment for later. `wait(conn, timeout)`: one moment, waited for."""

    def __init__(self):
        self.marks: list[tuple[datetime, list[str]]] = []

    # The virtual transactions open in this database (or in one its role can't tell: no database known for the
    # holder), not this connection's own: another database's can't write here, so they hold nothing back. A backend's
    # database shows in pg_stat_activity to every role.

    @staticmethod
    def mark(conn) -> tuple[datetime, list[str]]:
        row = conn.execute(
            """SELECT clock_timestamp() AS at,
                      array(SELECT l.virtualxid::text FROM pg_locks l LEFT JOIN pg_stat_activity a ON a.pid = l.pid
                            WHERE l.locktype = 'virtualxid' AND l.granted AND l.pid IS DISTINCT FROM pg_backend_pid()
                              AND (a.datid IS NULL
                                   OR a.datid = (SELECT oid FROM pg_database WHERE datname = current_database())))
                        AS open""").fetchone()
        return row["at"], row["open"]

    @staticmethod
    def still_open(conn, vxids: list[str]) -> list[str]:
        """Those of `vxids` still open, and "prepared" while this database has any prepared transaction: PREPARE ends
        a transaction's virtual one, and one open at a moment may have been prepared since (Fable's review: a
        checkpoint behind a transaction prepared after the moment, 71 against brute force's 78), whatever its prepare
        time. Every moment waits for prepared transactions to end."""
        row = conn.execute(
            """SELECT array(SELECT l.virtualxid::text FROM pg_locks l
                            WHERE l.locktype = 'virtualxid' AND l.granted AND l.virtualxid::text = ANY(%s)) AS open,
                      (SELECT count(*) FROM pg_prepared_xacts WHERE database = current_database()) AS prepared""",
            (vxids,)).fetchone()
        return row["open"] + (["prepared"] if row["prepared"] else [])

    def settled(self, conn) -> datetime | None:
        """The latest noted moment whose transactions have all ended (older ones dropped), then a new moment noted."""
        done = None
        for i, (_, vxids) in enumerate(self.marks):
            if not self.still_open(conn, vxids):
                done = i
        best = self.marks[done][0] if done is not None else None
        if done is not None:
            self.marks = self.marks[done + 1:]
        self.marks.append(self.mark(conn))
        return best

    def holding(self, conn) -> str:
        """What holds the oldest noted moment back, as far as this role can see."""
        if not self.marks:
            return "nothing"
        vxids = self.still_open(conn, self.marks[0][1])
        if "prepared" in vxids:
            return "a prepared transaction"
        row = conn.execute(
            """SELECT l.pid, a.usename, a.application_name, a.xact_start
               FROM pg_locks l LEFT JOIN pg_stat_activity a ON a.pid = l.pid
               WHERE l.locktype = 'virtualxid' AND l.virtualxid::text = ANY(%s)
               ORDER BY a.xact_start NULLS FIRST LIMIT 1""", (vxids,)).fetchone()
        if row is None:
            return "nothing now"
        if row["xact_start"] is None:
            return f"the transaction of process {row['pid']} (another role's: grant pg_read_all_stats to see it)"
        return (f"the transaction of process {row['pid']} ({row['usename']}, {row['application_name'] or 'no name'}), "
                f"open since {row['xact_start'].isoformat()}")

    @classmethod
    def wait(cls, conn, timeout: float, poll: float = 1.0) -> datetime | None:
        """Note a moment and wait until its transactions have ended, at most `timeout` seconds: the moment, or None."""
        at, vxids = cls.mark(conn)
        deadline = time.monotonic() + timeout
        while cls.still_open(conn, vxids):
            if time.monotonic() >= deadline:
                return None
            time.sleep(poll)
        return at


class CheckpointWorker:
    """`connect(schema)` opens a `Ledger` on its own direct connection; `lease()` opens a direct connection (autocommit,
    rows as dicts) for the lease and the settle marks; `ledgers()` lists the schemas to keep."""

    def __init__(self, connect: Callable[[str], object], lease: Callable[[], object], ledgers: Callable[[], list[str]],
                 interval: float = CHECKPOINT_SECONDS):
        self.connect, self.lease, self.ledgers, self.interval = connect, lease, ledgers, interval
        self.settle = Settle()
        self.stopping = threading.Event()
        self.thread = threading.Thread(target=self.run, name="replay-checkpoints", daemon=True)
        self._said: dict[str, str | None] = {}  # schema -> the last reason it held back, said once
        self._lag_said = -LAG_WARN

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.stopping.set()
        self.thread.join(timeout=10)

    def run(self) -> None:
        wait = random.uniform(*FIRST_STEP)
        while not self.stopping.wait(wait):
            wait = self.interval
            try:
                self.tick()
            except Exception as e:  # noqa: BLE001 - the next step tries again
                pooling.log_failure(log, e, "the replay checkpoints' step failed")

    def tick(self) -> dict[str, dict] | None:
        """One step, if this process holds the lease: every ledger's checkpoints up to the latest settled moment (the
        first time, a moment noted and waited for at most FIRST_SETTLE seconds). None when another process holds the
        lease."""
        conn = self.lease()
        try:
            if not conn.execute("SELECT pg_try_advisory_lock(hashtextextended(%s, 0)) AS mine", (LEASE,)).fetchone()["mine"]:
                return None
            settled = self.settle.settled(conn)
            if settled is None and len(self.settle.marks) == 1:  # the first step: a moment, waited for briefly
                settled = Settle.wait(conn, FIRST_SETTLE)
            if settled is None:
                if len(self.settle.marks) > 1:
                    self._lag(conn, self.settle.marks[0][0])
                return {}
            self._lag(conn, settled)
            out: dict[str, dict] = {}
            for schema in self.ledgers():
                if self.stopping.is_set():
                    break
                out[schema] = self._step(schema, settled)
            return out
        finally:
            conn.close()  # the lease ends with the connection

    def _lag(self, conn, moment: datetime) -> None:
        lag = conn.execute("SELECT extract(epoch FROM clock_timestamp() - %s::timestamptz)::float8 AS s",
                           (moment,)).fetchone()["s"]
        if lag >= LAG_WARN and time.monotonic() - self._lag_said >= LAG_WARN:
            log.warning("replay checkpoints are %.0f s behind: held back by %s", lag, self.settle.holding(conn))
            self._lag_said = time.monotonic()

    def _step(self, schema: str, settled: datetime) -> dict:
        try:
            led = self.connect(schema)
            try:
                step = led.checkpoint_passages(settled)
            finally:
                led.close()
        except Exception as e:  # noqa: BLE001 - one ledger's failure doesn't stop the others'
            pooling.log_failure(log, e, "writing the replay checkpoints of schema %s failed", schema)
            return {"written": [], "skipped": None, "error": str(e)}
        if step["written"]:
            log.info("schema %s: %d replay checkpoint(s) written up to %s", schema, len(step["written"]),
                     step["written"][-1].isoformat())
        if step["skipped"] != self._said.get(schema):
            if step["skipped"]:
                log.info("schema %s: replay checkpoints not written: %s", schema, step["skipped"])
            self._said[schema] = step["skipped"]
        return step
