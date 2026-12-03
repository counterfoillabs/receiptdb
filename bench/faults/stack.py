"""The local stack the harness runs against: throwaway Postgres and PgBouncer (both pooler modes) in Docker.

    python -m bench.faults.stack up   [--prefix m546] [--pg-port 56201] [--tx-port 56202] [--session-port 56203]
                                      [--pooler-pool 8]
    python -m bench.faults.stack down [--prefix m546]

`up` starts, on a Docker network of its own (`<prefix>-net`), `pgvector/pgvector:0.8.2-pg16` (the managed services'
floor) as `<prefix>-pg` and `edoburu/pgbouncer:v1.24.1-p1` twice, `<prefix>-bouncer-transaction` (a pool of
`--pooler-pool` server connections, 8 by default) and `<prefix>-bouncer-session` (PgBouncer's default pool, as CI's), the harness's user an admin of each one's console (so a run can
sample `SHOW POOLS`), each published on 127.0.0.1 only, and waits until all three accept
a connection. It prints the addresses the runners take (`--pg`, `--bouncer`). `down` removes the three containers and
the network. Nothing here touches a container or a port it didn't name: the prefix is the whole namespace.

The containers are the harness's, not the suite's: every run writes its own schema and drops it after."""

import argparse
import json
import subprocess
import time

import psycopg

# The transaction-mode pooler's server connections. 8 is the API's own: two workers with a pool of 4 each, so a
# randomized run measures the product under cuts, not the pooler's queue (piece 1's 90 s runs at 4 had the eight API
# connections contending for four server slots). 4 is CI's shape (`ci.yml`'s pgbouncer service): `--pooler-pool 4`.
POOLER_POOL = 8
CI_POOLER_POOL = 4

PG_IMAGE = "pgvector/pgvector:0.8.2-pg16@sha256:00ba258a66dac104fd5171074a0084462a64a1369d8513f3d0a634e2f24d15bc"
BOUNCER_IMAGE = "edoburu/pgbouncer:v1.24.1-p1@sha256:3db3d7223e93af52b4116f642951a1a5fa44702a88c2a59cf7562cac19320c9e"
USER = PASSWORD = DB = "receipt"


def dsn(addr: str) -> str:
    return f"postgresql://{USER}:{PASSWORD}@{addr}/{DB}"


def _docker(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    r = subprocess.run(["docker", *args], capture_output=True, text=True)
    if check and r.returncode != 0:
        raise RuntimeError(f"docker {' '.join(args[:3])} ... failed ({r.returncode}): {r.stderr.strip()[-500:]}")
    return r


def names(prefix: str) -> dict[str, str]:
    return {"network": f"{prefix}-net", "pg": f"{prefix}-pg", "transaction": f"{prefix}-bouncer-transaction",
            "session": f"{prefix}-bouncer-session"}


def wait(addr: str, seconds: float = 60) -> None:
    deadline = time.time() + seconds
    while True:
        try:
            with psycopg.connect(dsn(addr), connect_timeout=2) as c:
                c.execute("SELECT 1")
            return
        except psycopg.OperationalError:
            if time.time() > deadline:
                raise
            time.sleep(0.5)


def up(prefix: str, pg_port: int, tx_port: int, session_port: int, pooler_pool: int = POOLER_POOL) -> dict[str, str]:
    n = names(prefix)
    if _docker("network", "inspect", n["network"], check=False).returncode != 0:
        _docker("network", "create", n["network"])
    _docker("run", "-d", "--name", n["pg"], "--network", n["network"], "-p", f"127.0.0.1:{pg_port}:5432",
            "-e", f"POSTGRES_USER={USER}", "-e", f"POSTGRES_PASSWORD={PASSWORD}", "-e", f"POSTGRES_DB={DB}",
            PG_IMAGE, "-c", "max_connections=200")
    wait(f"127.0.0.1:{pg_port}")
    for mode, port in (("transaction", tx_port), ("session", session_port)):
        env = {"DB_HOST": n["pg"], "DB_USER": USER, "DB_PASSWORD": PASSWORD, "DB_NAME": DB,
               "AUTH_TYPE": "scram-sha-256", "POOL_MODE": mode, "MAX_CLIENT_CONN": "200",
               "IGNORE_STARTUP_PARAMETERS": "extra_float_digits",
               "ADMIN_USERS": USER, "STATS_USERS": USER}  # the console's SHOW POOLS etc. for a run's pool-wait samples
        if mode == "transaction":
            env["DEFAULT_POOL_SIZE"] = str(pooler_pool)  # requests share and switch backends
        _docker("run", "-d", "--name", n[mode], "--network", n["network"], "-p", f"127.0.0.1:{port}:5432",
                *[a for k, v in env.items() for a in ("-e", f"{k}={v}")], BOUNCER_IMAGE)
    for port in (tx_port, session_port):
        wait(f"127.0.0.1:{port}")
    return {"pg": f"127.0.0.1:{pg_port}", "transaction": f"127.0.0.1:{tx_port}", "session": f"127.0.0.1:{session_port}"}


def down(prefix: str) -> None:
    n = names(prefix)
    _docker("rm", "-f", n["pg"], n["transaction"], n["session"], check=False)
    _docker("network", "rm", n["network"], check=False)


def logs(container: str) -> str:
    """A container's log (stdout and stderr), for a run's report; empty if it isn't there."""
    r = _docker("logs", container, check=False)
    return r.stdout + r.stderr


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("action", choices=("up", "down"))
    ap.add_argument("--prefix", default="m546")
    ap.add_argument("--pg-port", type=int, default=56201)
    ap.add_argument("--tx-port", type=int, default=56202)
    ap.add_argument("--session-port", type=int, default=56203)
    ap.add_argument("--pooler-pool", type=int, default=POOLER_POOL,
                    help=f"the transaction-mode pooler's server connections (default {POOLER_POOL}, the API's; "
                         f"{CI_POOLER_POOL} is CI's shape)")
    a = ap.parse_args(argv)
    if a.action == "down":
        down(a.prefix)
        return 0
    print(json.dumps(up(a.prefix, a.pg_port, a.tx_port, a.session_port, a.pooler_pool)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
