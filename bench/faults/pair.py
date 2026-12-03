"""The failover pair (M5-46 piece 8a, backlog M5-10): a primary and a streaming standby in Docker, replicating
synchronously or asynchronously, and the operations a failover is made of.

    python -m bench.faults.pair up     [--mode sync|async] [--project nsha] [--port-base 56300] [--subnet CIDR]
    python -m bench.faults.pair status [--project nsha] [--port-base 56300]
    python -m bench.faults.pair down   [--project nsha]

`up` starts `pair.compose.yml` (the suite's image, `pgvector/pgvector:pg17`) as compose project `--project`: `primary`
on the port base, `standby` (pg_basebackup of the primary, then a hot standby streaming from it) on the next port,
both on 127.0.0.1 only. It waits until the standby streams, then sets the mode on the running primary: `sync` is
`synchronous_standby_names = '*'` (which means `FIRST 1 (*)`: any one standby) with `synchronous_commit = on` (a
commit returns once the standby has flushed it), and waits for the standby's `sync_state` to read `sync`. With one
standby and no fallback to asynchronous, a commit waits (`wait_event = 'SyncRep'`) for as long as the standby is gone:
Patroni's `synchronous_mode_strict`, the strictest form of what `docs/ops/postgres.md` asks for. `async` is
`synchronous_standby_names = ''` (the misconfiguration the docs warn against). The port after the two is the VIP's, a
`CutProxy` (`proxy.py`) in the caller's process: `vip(port, node)` starts one on a node (a second VIP on another port
in the project's range gives a stale and a fresh route side by side), `CutProxy.repoint` moves it. `--subnet` (or
`subnet=`) is the pair's Docker network (`HA_SUBNET` in the compose file, 10.231.63.0/24 by default): move it if it
clashes with a VPN or another network.

The faults, each one call (and `FailoverNemesis` in `nemesis.py` puts them behind `start(kind)` and `heal()`):
`kill(node)` is SIGKILL of the node's postmaster (the container's PID 1, so the container dies with it: a crash, with
nothing flushed that wasn't); `isolate(node)` disconnects it from the pair's network (a black hole: it keeps running,
it can't reach its peer and the host can't reach it), `reconnect(node)` undoes that; `pause(node)` freezes it.
`promote(node)` ends the node's recovery (`pg_promote`, waiting for it) and returns the seconds it took; `timeline(node)`
reads the node's timeline (1 at the start, 2 after a promotion).

The pair is the harness's: a failover leaves it unusable, so each case starts its own (`up` removes a previous one of
the same project first). `down` removes the containers and network compose created for this file under the project
(no `--remove-orphans`: another file's containers under the same project name are left alone), and a project name must
start with `nsha`, so a mistyped one can't name some other stack. The ports are the caller's to choose: the two nodes'
from the port base, the VIPs' wherever `vip(port)` puts them."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import time
from pathlib import Path

import psycopg
from psycopg.rows import dict_row

from bench.faults.proxy import CutProxy

COMPOSE = Path(__file__).resolve().with_name("pair.compose.yml")
PROJECT = "nsha"
PORT_BASE = 56300          # primary, standby, the VIP
IMAGE = "pgvector/pgvector:pg17@sha256:7d0a41464797aeb9862dfdc0bbf1526b82cfd324cdd8036df19e3545f4a9ccb8"
SUBNET = "10.231.63.0/24"  # the compose file's default; a fixed subnet so `reconnect` can restore a node's address
DOCKER_TIMEOUT = 30        # seconds for one plain `docker` call (inspect, network connect and disconnect)
USER = PASSWORD = DB = "receipt"
NODES = ("primary", "standby")


class Pair:
    def __init__(self, project: str = PROJECT, port_base: int = PORT_BASE, image: str = IMAGE, subnet: str = SUBNET):
        if not project.startswith("nsha"):
            raise ValueError(f"the pair's compose project must start with 'nsha' (got {project!r}): down() removes it")
        self.project, self.image, self.subnet = project, image, subnet
        self.ports = {"primary": port_base, "standby": port_base + 1}
        self.vip_port = port_base + 2
        self.mode: str | None = None
        self._ips: dict[str, str] = {}     # an isolated node's address, to reconnect it at

    # ------------------------------------------------------------------ addresses

    def addr(self, node: str) -> tuple[str, int]:
        return ("127.0.0.1", self.ports[node])

    def dsn(self, node: str | None = None, port: int | None = None, **params) -> str:
        """A libpq DSN for a node (or a port: the VIP's), with `params` (`target_session_attrs`, `connect_timeout`)."""
        p = self.ports[node] if node else port
        extra = "".join(f"&{k}={v}" for k, v in {"connect_timeout": 3, **params}.items())
        return f"postgresql://{USER}:{PASSWORD}@127.0.0.1:{p}/{DB}?application_name=nsha-harness{extra}"

    def connect(self, node: str | None = None, port: int | None = None, **params) -> psycopg.Connection:
        return psycopg.connect(self.dsn(node, port, **params), autocommit=True)

    def vip(self, port: int | None = None, node: str = "primary") -> CutProxy:
        """A VIP: a proxy on `port` (the third port by default), forwarding to `node` until `repoint`ed. The caller
        closes it."""
        return CutProxy(self.vip_port if port is None else port, self.addr(node))

    # ------------------------------------------------------------------ docker

    def _compose(self, *args: str, check: bool = True, timeout: float = 180) -> subprocess.CompletedProcess:
        env = {**os.environ, "HA_IMAGE": self.image, "HA_PRIMARY_PORT": str(self.ports["primary"]),
               "HA_STANDBY_PORT": str(self.ports["standby"]), "HA_SUBNET": self.subnet}
        r = subprocess.run(["docker", "compose", "-p", self.project, "-f", str(COMPOSE), *args],
                           capture_output=True, text=True, env=env, timeout=timeout)
        if check and r.returncode != 0:
            raise RuntimeError(f"docker compose {' '.join(args[:2])} failed ({r.returncode}): {r.stderr.strip()[-800:]}")
        return r

    def container(self, node: str) -> str:
        cid = self._compose("ps", "-aq", node).stdout.strip()
        if not cid:
            raise RuntimeError(f"no {node} container in project {self.project}")
        return cid

    @property
    def network(self) -> str:
        return f"{self.project}_default"

    def logs(self, node: str) -> str:
        r = self._compose("logs", "--no-color", node, check=False)
        return r.stdout + r.stderr

    # ------------------------------------------------------------------ lifecycle

    def up(self, mode: str = "sync", timeout: float = 120) -> Pair:
        if mode not in ("sync", "async"):
            raise ValueError("mode is sync or async")
        self.down()
        self._compose("up", "-d", "--wait", "--wait-timeout", str(int(timeout)), timeout=timeout + 30)
        self.wait_streaming(timeout)
        self.set_mode(mode)
        return self

    def down(self) -> None:
        self._compose("down", "-v", "-t", "1", check=False)

    def set_mode(self, mode: str, on: str = "primary", timeout: float = 30) -> None:
        names = "*" if mode == "sync" else ""
        with self.connect(on) as c:
            c.execute(f"ALTER SYSTEM SET synchronous_standby_names = '{names}'")
            c.execute("ALTER SYSTEM SET synchronous_commit = 'on'")
            c.execute("SELECT pg_reload_conf()")
        self.mode = mode
        if mode == "sync":
            self._until(lambda: any(r["sync_state"] == "sync" for r in self.replication()), timeout,
                        "the standby to become synchronous")

    # ------------------------------------------------------------------ reads

    def replication(self, on: str = "primary") -> list[dict]:
        """`pg_stat_replication` on `on`: one row a connected standby (its state, sync_state and LSNs)."""
        with self.connect(on) as c, c.cursor(row_factory=dict_row) as cur:
            return cur.execute("SELECT application_name, state, sync_state, sent_lsn::text, flush_lsn::text, "
                               "replay_lsn::text FROM pg_stat_replication").fetchall()

    def in_recovery(self, node: str) -> bool:
        with self.connect(node) as c:
            return c.execute("SELECT pg_is_in_recovery()").fetchone()[0]

    def timeline(self, node: str) -> int:
        """The node's timeline: from its current WAL file's name on a primary, its last checkpoint's on a standby."""
        with self.connect(node) as c:
            if c.execute("SELECT pg_is_in_recovery()").fetchone()[0]:
                return c.execute("SELECT timeline_id FROM pg_control_checkpoint()").fetchone()[0]
            return int(c.execute("SELECT substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8)").fetchone()[0], 16)

    def wait_streaming(self, timeout: float = 60) -> None:
        self._until(lambda: any(r["state"] == "streaming" for r in self.replication()), timeout,
                    "the standby to stream")

    def wait_replayed(self, timeout: float = 30) -> None:
        """Until the standby has replayed everything the primary has written so far."""
        with self.connect("primary") as c:
            target = c.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]

        def caught_up() -> bool:
            with self.connect("standby") as c:
                return c.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn", (target,)).fetchone()[0]
        self._until(caught_up, timeout, f"the standby to replay {target}")

    @staticmethod
    def _until(ok, timeout: float, what: str) -> None:
        deadline = time.monotonic() + timeout
        last: Exception | None = None
        while time.monotonic() < deadline:
            try:
                if ok():
                    return
            except psycopg.OperationalError as e:
                last = e
            time.sleep(0.2)
        raise TimeoutError(f"waited {timeout:g} s for {what}" + (f" (last error: {last})" if last else ""))

    # ------------------------------------------------------------------ faults

    def kill(self, node: str = "primary") -> None:
        """SIGKILL the node's postmaster (PID 1): a crash; the container exits with it."""
        self._compose("kill", "-s", "SIGKILL", node)

    def isolate(self, node: str = "primary") -> None:
        """Black-hole the node: off the pair's network, still running, unreachable from its peer and the host."""
        cid = self.container(node)
        self._ips[node] = subprocess.run(
            ["docker", "inspect", "-f", f'{{{{(index .NetworkSettings.Networks "{self.network}").IPAddress}}}}', cid],
            check=True, capture_output=True, text=True, timeout=DOCKER_TIMEOUT).stdout.strip()
        subprocess.run(["docker", "network", "disconnect", "-f", self.network, cid],
                       check=True, capture_output=True, text=True, timeout=DOCKER_TIMEOUT)

    def reconnect(self, node: str = "primary", timeout: float = 30) -> None:
        """Back on the network under its service name (the alias the standby's primary_conninfo resolves) at the
        address it had (the compose file's subnet says why), and wait until its host port answers again."""
        ip = ["--ip", self._ips.pop(node)] if node in self._ips else []
        r = subprocess.run(["docker", "network", "connect", "--alias", node, *ip, self.network, self.container(node)],
                           capture_output=True, text=True, timeout=DOCKER_TIMEOUT)
        if r.returncode != 0 and "already exists" not in r.stderr:
            raise RuntimeError(f"docker network connect {node}: {r.stderr.strip()}")

        def answers() -> bool:
            with self.connect(node, connect_timeout=2) as c:
                return c.execute("SELECT 1").fetchone()[0] == 1
        self._until(answers, timeout, f"the reconnected {node} to answer on its host port")

    def pause(self, node: str = "primary") -> None:
        self._compose("pause", node)

    def unpause(self, node: str = "primary") -> None:
        self._compose("unpause", node)

    def promote(self, node: str = "standby", timeout: int = 60) -> float:
        """End the node's recovery and wait until it accepts writes; the seconds it took."""
        t = time.monotonic()
        with self.connect(node) as c:
            if not c.execute("SELECT pg_promote(true, %s)", (timeout,)).fetchone()[0]:
                raise RuntimeError(f"pg_promote on {node} didn't finish in {timeout} s")
        return time.monotonic() - t


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("action", choices=("up", "status", "down"))
    ap.add_argument("--mode", choices=("sync", "async"), default="sync")
    ap.add_argument("--project", default=PROJECT)
    ap.add_argument("--port-base", type=int, default=PORT_BASE)
    ap.add_argument("--image", default=IMAGE)
    ap.add_argument("--subnet", default=SUBNET, help=f"the pair's Docker network (default {SUBNET})")
    a = ap.parse_args(argv)
    pair = Pair(a.project, a.port_base, a.image, a.subnet)
    if a.action == "down":
        pair.down()
        return 0
    if a.action == "up":
        pair.up(a.mode)
    print(json.dumps({"primary": pair.dsn("primary"), "standby": pair.dsn("standby"),
                      "replication": pair.replication()}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
