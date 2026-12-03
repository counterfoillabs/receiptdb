"""What both runners share: a run's schema, its setup, the system under test, the final read and the check.

    with Harness(opts, schema, workload, rng, out) as hx:   # setup, proxy, server
        ...                                                 # clients drive hx.client(name), the nemesis hx.nemesis
    violations, tally, st = hx.finish()                     # final state, verify-erasure, the checker

The schema is the run's own (`m546_<runner>_<...>`), written fresh by the workload's setup and dropped after the
check, so runs never share state and a failed run leaves nothing a later one reads. Setup, the final read and
verify-erasure use the direct DSN; only the API goes through the proxy."""

from __future__ import annotations

import random
from dataclasses import dataclass
from pathlib import Path

import psycopg
from psycopg import sql

from bench.faults import stack
from bench.faults.client import ApiClient, Evidence
from bench.faults.history import History
from bench.faults.nemesis import LocalNemesis
from bench.faults.poolwatch import PoolWatch
from bench.faults.proxy import CutProxy
from bench.faults.server import API_KEY, Server, ServerConfig, verifier


@dataclass
class Options:
    pg: str = "127.0.0.1:56201"          # Postgres host:port (direct)
    bouncer: str = "127.0.0.1:56202"     # PgBouncer host:port, behind the proxy
    pooler: str = "transaction"
    proxy_port: int = 56204
    api_port: int = 56205
    timeout: float = 15.0                # each client request's
    plant: str = ""
    plant_gap: float | None = None
    plant_hold: float | None = None
    containers: str = ""                 # `stack.py`'s prefix: the run's report gets their logs

    @property
    def direct(self) -> str:
        return stack.dsn(self.pg)


def add_stack_args(ap) -> None:
    d = Options()
    ap.add_argument("--pg", default=d.pg, help="Postgres host:port (setup, the final read, verify-erasure)")
    ap.add_argument("--bouncer", default=d.bouncer, help="PgBouncer host:port in the pooler mode named, behind the "
                                                         "proxy (stack.py up starts both)")
    ap.add_argument("--pooler", choices=("transaction", "session"), default=d.pooler)
    ap.add_argument("--proxy-port", type=int, default=d.proxy_port)
    ap.add_argument("--api-port", type=int, default=d.api_port)
    ap.add_argument("--containers", default="", help="stack.py's prefix, to keep the containers' logs in the run")


def drop_schema(dsn: str, schema: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as c:
        c.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))


class Harness:
    def __init__(self, opts: Options, schema: str, workload, rng: random.Random, out: Path):
        self.opts, self.schema, self.workload, self.rng, self.out = opts, schema, workload, rng, Path(out)
        self.out.mkdir(parents=True, exist_ok=True)
        self.calm_marker = self.out / "faults-over"  # a held plant's window ends once it exists (`mark_calm`)
        self.calm_marker.unlink(missing_ok=True)
        self.h = History()
        self.proxy: CutProxy | None = None
        self.server: Server | None = None
        self.nemesis: LocalNemesis | None = None
        self.evidence: Evidence | None = None
        self.poolwatch: PoolWatch | None = None

    def __enter__(self) -> Harness:
        from receiptdb import Ledger
        led = Ledger.connect(self.opts.direct, self.schema)
        try:
            self.workload.setup(led, self.rng)
        except BaseException:
            led.close()
            drop_schema(self.opts.direct, self.schema)  # a half-written schema is no later run's
            raise
        led.close()
        self.evidence = Evidence(self.workload.data["docs"])
        host, port = self.opts.bouncer.rsplit(":", 1)
        self.proxy = CutProxy(self.opts.proxy_port, (host, int(port)))
        self.nemesis = LocalNemesis(self.proxy, self.h)
        cfg = ServerConfig(pg=self.opts.pg, proxy_port=self.proxy.port, api_port=self.opts.api_port,
                           pooler=self.opts.pooler, schema=self.schema, plant=self.opts.plant,
                           plant_gap=self.opts.plant_gap, plant_hold=self.opts.plant_hold,
                           plant_calm=str(self.calm_marker))
        self.server = Server(cfg, self.out / "server.log")
        self.poolwatch = PoolWatch(self.out / "server.log", self.out / "pool-waits.jsonl", self.opts.direct,
                                   self.opts.bouncer).start()
        try:
            self.server.start()
        except BaseException:
            self.proxy.close()
            self.poolwatch.stop()
            drop_schema(self.opts.direct, self.schema)
            raise
        return self

    def __exit__(self, *exc) -> None:
        if self.proxy:
            self.proxy.close()
        if self.server:
            self.server.stop()
        if self.poolwatch:
            self.poolwatch.stop()

    def client(self, timeout: float | None = None) -> ApiClient:
        return ApiClient(self.server.cfg.base, API_KEY, self.h, self.evidence,
                         timeout=self.opts.timeout if timeout is None else timeout)

    def mark_calm(self) -> None:
        """The faults are over: a held plant (`erasure_cut.HELD_PLANTS`) stops holding its window open for a cut."""
        self.calm_marker.touch()

    def snapshot(self) -> dict:
        """The workload's state as `finish` reads it, mid-run: one REPEATABLE READ snapshot over every table, so an
        erasure committing meanwhile is in it whole or not at all."""
        with psycopg.connect(self.opts.direct, autocommit=True, row_factory=psycopg.rows.dict_row) as c:
            c.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
            try:
                return self.workload.final_state(c, self.schema)
            finally:
                c.execute("ROLLBACK")

    def finish(self, keep_schema: bool = False):
        """The final state, the check, the schema dropped: (violations, tally, final state)."""
        with psycopg.connect(self.opts.direct, autocommit=True, row_factory=psycopg.rows.dict_row) as c:
            st = self.workload.final_state(c, self.schema)
        verify, vled = verifier(self.opts.direct, self.schema)
        try:
            violations, tally = self.workload.check(self.h, st, verify)
        finally:
            vled.close()
        if not keep_schema:
            drop_schema(self.opts.direct, self.schema)
        return violations, tally, st

    def pooler_pool(self) -> int | str:
        """The pooler's pool size for the database, read from its console (`SHOW DATABASES`), or why it couldn't be."""
        try:
            with psycopg.connect(f"postgresql://receipt:receipt@{self.opts.bouncer}/pgbouncer", autocommit=True,
                                 connect_timeout=3) as c:
                cur = c.execute("SHOW DATABASES")
                names = [d.name for d in cur.description]
                for row in cur.fetchall():
                    r = dict(zip(names, row))
                    if r.get("name") == "receipt":
                        return int(r["pool_size"])
        except psycopg.Error as e:
            return f"unknown ({type(e).__name__})"
        return "unknown"

    def pool_waits(self) -> dict:
        """The report's `pool_waits` (`poolwatch.py`): how many, the samples taken, the longest streak."""
        return self.poolwatch.summary() if self.poolwatch else {}

    def logs(self) -> dict[str, str]:
        if not self.opts.containers:
            return {}
        n = stack.names(self.opts.containers)
        return {"postgres.log": stack.logs(n["pg"]), "pgbouncer.log": stack.logs(n[self.opts.pooler])}
