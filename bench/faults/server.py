"""The system under test: `receipt serve` started for one run, its pool behind the cutting proxy, a plant or none.

The shape (the design's "The prototype"): `receipt serve --workers 2`, pool 4, `RECEIPTDB_DSN` through `CutProxy` to
PgBouncer (so a cut drops the API's pooled connections while requests are in them; PgBouncer then drops its server
connection and Postgres rolls back whatever was open) and `RECEIPTDB_DIRECT_DSN` straight to Postgres. The server's
environment is built from nothing of the caller's `RECEIPTDB_*`, so a developer's settings can't leak into a run,
except the subject secret and its previous ones (`HASHER_SETTINGS`, and their `_FILE` forms): the harness's own
ledgers (setup, verify-erasure) hash with `Hasher.from_env()` in this process, so the server must hash with the same
secrets or every erase event's keyed URI hash differs from the one setup recorded, and E6 fires falsely.

**Plants** (`plants/sitecustomize.py`): the plants' directory goes on the server's `PYTHONPATH` only for a plant run,
with the plant's name in `RECEIPTDB_FAULTS_PLANT`; the name is checked here against the plants' own list before the
server starts, and the loader refuses an unknown one again at import, so a typo can't pass as a clean run."""

from __future__ import annotations

import ast
import os
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[2]
PLANTS = Path(__file__).parent / "plants"
API_KEY = "k"
# What the harness's Ledgers and the server must agree on: passed through, as set, never printed.
HASHER_SETTINGS = ("RECEIPTDB_SUBJECT_SECRET", "RECEIPTDB_SUBJECT_SECRET_PREVIOUS")


def known_plants() -> tuple[str, ...]:
    """The plant names, read from the loader's `KNOWN` without importing it (importing it would apply a plant)."""
    tree = ast.parse((PLANTS / "sitecustomize.py").read_text())
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(getattr(t, "id", "") == "KNOWN" for t in node.targets):
            return tuple(ast.literal_eval(node.value))
    raise RuntimeError("plants/sitecustomize.py has no KNOWN tuple")


@dataclass
class ServerConfig:
    pg: str                  # Postgres host:port, the direct DSN
    proxy_port: int          # the CutProxy in front of PgBouncer
    api_port: int
    pooler: str              # transaction | session
    schema: str
    plant: str = ""
    workers: int = 2
    pool_size: int = 4
    plant_gap: float | None = None  # erase_vectors_first's window between its two transactions
    plant_hold: float | None = None  # that window held open until a cut lands, this long at most (the randomized run)
    plant_calm: str = ""             # a file whose existence ends the hold: the faults are over

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.api_port}"

    def env(self) -> dict[str, str]:
        env = {k: v for k, v in os.environ.items() if not k.startswith("RECEIPTDB_")}
        env.update({k: v for k, v in os.environ.items() if k in HASHER_SETTINGS
                    or k in {f"{s}_FILE" for s in HASHER_SETTINGS}})
        env.update({
            "RECEIPTDB_DSN": f"postgresql://receipt:receipt@127.0.0.1:{self.proxy_port}/receipt",
            "RECEIPTDB_DIRECT_DSN": f"postgresql://receipt:receipt@{self.pg}/receipt",
            "RECEIPTDB_POOLER": self.pooler, "RECEIPTDB_SCHEMA": self.schema, "RECEIPTDB_API_KEY": API_KEY,
            "RECEIPTDB_POOL_SIZE": str(self.pool_size), "RECEIPTDB_PIN_WORKERS": "off",
            "RECEIPTDB_AUTO_INDEX": "off", "PYTHONPATH": str(ROOT),
        })
        if self.plant:
            if self.plant not in known_plants():
                raise SystemExit(f"--plant {self.plant!r}: not a plant ({', '.join(known_plants())})")
            env["PYTHONPATH"] = os.pathsep.join([str(PLANTS), str(ROOT)])
            env["RECEIPTDB_FAULTS_PLANT"] = self.plant
            if self.plant_gap is not None:
                env["RECEIPTDB_FAULTS_PLANT_GAP"] = str(self.plant_gap)
            if self.plant_hold is not None:
                env["RECEIPTDB_FAULTS_PLANT_HOLD"] = str(self.plant_hold)
                env["RECEIPTDB_FAULTS_PLANT_CALM"] = self.plant_calm
        return env


class Server:
    def __init__(self, cfg: ServerConfig, log_path: Path):
        self.cfg, self.log_path = cfg, Path(log_path)
        self.proc: subprocess.Popen | None = None

    def command(self) -> list[str]:
        return [sys.executable, "-m", "receiptdb.cli", "serve", "--port", str(self.cfg.api_port),
                "--workers", str(self.cfg.workers)]

    def start(self, ready_within: float = 60) -> Server:
        """Start the server and return once every worker has finished its startup and one answers `/ready`.

        One `/ready` isn't enough: it proves one worker up, while another may still be in its startup, whose
        statements go through the proxy too (`check_session_pooling`'s transaction, its `COMMIT`). A case arms its
        cut right after this returns, so a startup still running took the armed `COMMIT` meant for the case's
        operation: the operation answered ok and that worker failed to start (#200's CI, on Linux)."""
        offset = self.log_path.stat().st_size if self.log_path.exists() else 0
        log = open(self.log_path, "a")
        self.proc = subprocess.Popen(self.command(), env=self.cfg.env(), stdout=log, stderr=subprocess.STDOUT,
                                     cwd=ROOT)
        log.close()
        deadline = time.time() + ready_within
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise SystemExit(f"the server exited ({self.proc.returncode}); see {self.log_path}")
            started = self._startups(offset)
            if started < 0:
                self.stop()
                raise SystemExit(f"a worker failed to start; see {self.log_path}")
            if started >= self.cfg.workers:
                try:
                    if httpx.get(f"{self.cfg.base}/ready", timeout=2).status_code == 200:
                        return self
                except httpx.HTTPError:
                    pass
            time.sleep(0.3)
        self.stop()
        raise SystemExit(f"the server didn't become ready in {ready_within:.0f} s; see {self.log_path}")

    def _startups(self, offset: int) -> int:
        """How many workers uvicorn says finished their startup in this run's part of the log; -1 if one failed."""
        with open(self.log_path, "rb") as f:
            f.seek(offset)
            text = f.read().decode(errors="replace")
        if "Application startup failed" in text:
            return -1
        return text.count("Application startup complete")

    def stop(self) -> None:
        if self.proc is None or self.proc.poll() is not None:
            return
        self.proc.terminate()
        try:
            self.proc.wait(15)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(5)

    def __enter__(self) -> Server:
        return self.start()

    def __exit__(self, *exc) -> None:
        self.stop()


def verifier(dsn: str, schema: str):
    """(verify, ledger): `verify(certificate)` is `verify_erasure`'s problems for an operator's certificate, on a
    direct connection; close the ledger after."""
    from receiptdb import Ledger
    from receiptdb.verify import verify_erasure
    led = Ledger.connect(dsn, schema)

    def verify(cert: dict) -> list[str]:
        # The URI comes from the certificate's own scope (verify_erasure reads it there when it is plaintext): passing
        # it again would only check it twice.
        return verify_erasure(led.conn, cert, led.hasher, [], []).problems
    return verify, led
