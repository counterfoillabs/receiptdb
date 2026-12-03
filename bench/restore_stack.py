"""The M5-09 restore harness's Docker side (roadmap M5-09's design, section 1): the ledger's Postgres with
WAL archiving, the key store's, and the restore under test, one at a time, on one host. Modelled on the failover pair
(`bench/faults/pair.py` on `ha-failover-harness`: its replication hba line written at initdb, its skip-initdb-when-
PG_VERSION pattern, its wait loop), with plain `docker run` so every resource carries this stack's labels.

    python -m bench.restore_stack up        [--prefix m509] [--port-base 56310] [--image pgvector/pgvector:pg17]
    python -m bench.restore_stack status    [--prefix m509]
    python -m bench.restore_stack down      [--prefix m509]
    python -m bench.restore_stack rehearse  [--prefix m509] [--port-base 56310] [--out DIR] [--fixtures DIR]

| Container       | Port (127.0.0.1) | What |
|-----------------|------------------|------|
| `<prefix>-ledger` | base           | `wal_level=replica`, archiving into `/m509/archive` (never overwriting), `--shm-size 4g` |
| `<prefix>-keys`   | base + 1       | the key store |
| `<prefix>-r`      | base + 2       | the restore under test: archiving off, `/m509` mounted read-only; in the live run, the streaming standby until its promotion (`standby`) |
| (the harness's VIP) | base + 3     | the standby cell's server: a `CutProxy` in the harness's process, on the ledger, then moved to the promoted standby |

Named volumes: `<prefix>-work` at `/m509` (`archive/`, `base/`, `dumps/`), one data volume per instance (PGDATA a
subdirectory of it). Every file operation runs in a sidecar (`docker run --rm` of the same image on the stack's
network, as `postgres`). Every resource is labelled `receiptdb.bench=restore` and `receiptdb.prefix=<prefix>`; `down`
removes exactly those (never a prune, never `--remove-orphans`). Every command run is appended to `commands.log` in the
output directory.

`rehearse` is the Postgres-only rehearsal (build order step 3): a trivial table, a bigserial and an unlogged table
with a marker; base backup and `pg_verifybackup`; the dumps with and without unlogged data; t1, a restore point, its
LSN and time; t2 past the sequence's 32-value cache; the archive waited for; then P-name, P-lsn, P-time, P-end, B, D
and DU, each one's rows, sequence, unlogged rows, timeline and log facts (`restore_checks.recovery_facts`). It writes
`rehearsal.json` and each restore's server log (the fixtures `tests/test_bench_restore.py` parses)."""

from __future__ import annotations

import argparse
import json
import shlex
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

from bench import restore_checks as rc
from bench.harness import RUNS, run_lock

PREFIX = "m509"
PORT_BASE = 56310            # ledger, keys, r, 56313 the standby cell's VIP, 56314 (the in-place API cell, unused here)
PORT_SPAN = 5
IMAGE = "pgvector/pgvector:pg17"
USER = PASSWORD = DB = "receipt"
LABEL = "receiptdb.bench=restore"
WORK = "/m509"
PGDATA = "/var/lib/postgresql/data/pgdata"
ARCHIVE_COMMAND = f"test ! -f {WORK}/archive/%f && cp %p {WORK}/archive/%f"
ROLES = ("ledger", "keys", "r")
LEDGER_ARGS = ("-c", "wal_level=replica", "-c", "archive_mode=on", "-c", "archive_timeout=30",
               "-c", f"archive_command={ARCHIVE_COMMAND}", "-c", "max_wal_senders=4")

# The replication hba line at initdb (the image's `host all all all` doesn't cover replication), then the image's
# entrypoint: it skips initdb when PGDATA has PG_VERSION, which is how a restored copy starts as itself.
ENTRY = ('echo \'echo "host replication all all scram-sha-256" >> "$PGDATA/pg_hba.conf"\' '
         '> /docker-entrypoint-initdb.d/10-replication.sh; exec docker-entrypoint.sh postgres "$@"')


def _bytes(size: str) -> int:
    """A Docker size ("1g", "512m") in bytes."""
    units = {"k": 1 << 10, "m": 1 << 20, "g": 1 << 30}
    return int(size[:-1]) * units[size[-1].lower()] if size[-1].lower() in units else int(size)


class StackError(RuntimeError):
    pass


class Stack:
    def __init__(self, prefix: str = PREFIX, port_base: int = PORT_BASE, image: str = IMAGE, log: Path | None = None,
                 pg_args: tuple[str, ...] = (), shm: str | None = None, timeout: float = 1800):
        """`pg_args` are added to every instance's start (the 1M run's memory settings), `shm` is every instance's
        smallest /dev/shm, and `timeout` bounds each sidecar (a dump, a restore, a copy, a scan): the 1M run's are
        longer than the small run's half hour."""
        if not prefix.replace("-", "").isalnum():
            raise ValueError(f"a prefix is letters, digits and dashes, not {prefix!r}")
        self.prefix, self.image, self.log = prefix, image, log
        self.pg_args, self.shm, self.timeout = tuple(pg_args), shm, timeout
        self.port_base = port_base
        self.ports = {"ledger": port_base, "keys": port_base + 1, "r": port_base + 2, "vip": port_base + 3}

    # ------------------------------------------------------------------ names

    def name(self, role: str) -> str:
        return f"{self.prefix}-{role}"

    @property
    def network(self) -> str:
        return self.prefix

    @property
    def work(self) -> str:
        return f"{self.prefix}-work"

    def data(self, role: str) -> str:
        return f"{self.prefix}-{role}-data"

    def labels(self) -> list[str]:
        return ["--label", LABEL, "--label", f"receiptdb.prefix={self.prefix}"]

    def dsn(self, role: str, db: str = DB) -> str:
        """A libpq DSN for an instance, refused outside this stack's ports (the shared database is never ours)."""
        port = self.ports[role]
        self.check_port(port)
        return f"postgresql://{USER}:{PASSWORD}@127.0.0.1:{port}/{db}?connect_timeout=3&application_name={self.prefix}"

    def check_port(self, port: int) -> None:
        if not self.port_base <= port < self.port_base + PORT_SPAN:
            raise StackError(f"port {port} is outside this stack's {self.port_base}-{self.port_base + PORT_SPAN - 1}")

    # ------------------------------------------------------------------ docker

    def docker(self, *args: str, check: bool = True, timeout: float = 600, input: str | None = None
               ) -> subprocess.CompletedProcess:
        t = time.monotonic()
        r = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout, input=input)
        if self.log:
            self.log.parent.mkdir(parents=True, exist_ok=True)
            with self.log.open("a") as f:
                f.write(f"{datetime.now(timezone.utc).isoformat()} [{r.returncode}] {time.monotonic() - t:.2f}s "
                        f"docker {shlex.join(args)}\n")
        if check and r.returncode != 0:
            raise StackError(f"docker {' '.join(args[:3])} failed ({r.returncode}): {r.stderr.strip()[-1200:]}")
        return r

    def sidecar(self, script: str, *, root: bool = False, mounts: tuple[str, ...] = (), timeout: float | None = None
                ) -> subprocess.CompletedProcess:
        """`bash -ec script` in a throwaway container of the image on the stack's network, with the work volume at
        /m509 and `mounts` (`volume:path[:ro]`), as postgres unless `root`."""
        args = ["run", "--rm", *self.labels(), "--network", self.network, "-v", f"{self.work}:{WORK}",
                "-e", f"PGPASSWORD={PASSWORD}"]
        for m in mounts:
            args += ["-v", m]
        if not root:
            args += ["-u", "postgres"]
        return self.docker(*args, "--entrypoint", "bash", self.image, "-ec", script, timeout=timeout or self.timeout)

    def mine(self, kind: str) -> list[str]:
        """This stack's containers, volumes or networks, by label."""
        flt = ["--filter", f"label=receiptdb.prefix={self.prefix}", "--filter", f"label={LABEL}"]
        if kind == "container":
            out = self.docker("ps", "-aq", *flt).stdout
        elif kind == "volume":
            out = self.docker("volume", "ls", "-q", *flt).stdout
        else:
            out = self.docker("network", "ls", "-q", *flt).stdout
        return out.split()

    def image_digest(self) -> str:
        r = self.docker("image", "inspect", "--format", "{{json .RepoDigests}}", self.image, check=False)
        try:
            return (json.loads(r.stdout) or [self.image])[0]
        except ValueError:
            return self.image

    # ------------------------------------------------------------------ lifecycle

    def up(self, pg_args: tuple[str, ...] = ()) -> Stack:
        """The network, the work volume (its directories owned by postgres), the ledger and the key store."""
        if self.mine("container"):
            raise StackError(f"stack {self.prefix} is already up; `down` first")
        self.docker("network", "create", *self.labels(), self.network)
        for v in (self.work, self.data("ledger"), self.data("keys"), self.data("r")):
            self.docker("volume", "create", *self.labels(), v)
        self.sidecar(f"mkdir -p {WORK}/archive {WORK}/base {WORK}/dumps {WORK}/pristine && "
                     f"chown -R postgres:postgres {WORK} /d/ledger /d/keys /d/r", root=True,
                     mounts=tuple(f"{self.data(r)}:/d/{r}" for r in ROLES))
        self.start("ledger", *LEDGER_ARGS, *pg_args, shm="4g")
        self.start("keys")
        return self

    def start(self, role: str, *pg_args: str, shm: str = "1g", work_ro: bool = False, standby: bool = False) -> None:
        """Start an instance on its data volume (initdb on an empty one; a restored copy starts as itself) and wait
        until it accepts connections and is out of recovery (`standby`: in recovery, its WAL receiver streaming)."""
        work = f"{self.work}:{WORK}" + (":ro" if work_ro else "")
        if self.shm and _bytes(self.shm) > _bytes(shm):
            shm = self.shm
        self.docker("run", "-d", "--name", self.name(role), *self.labels(), "--network", self.network,
                    "--network-alias", self.name(role), "--shm-size", shm,
                    "-p", f"127.0.0.1:{self.ports[role]}:5432", "-v", f"{self.data(role)}:/var/lib/postgresql/data",
                    "-v", work, "-e", f"POSTGRES_USER={USER}", "-e", f"POSTGRES_PASSWORD={PASSWORD}",
                    "-e", f"POSTGRES_DB={DB}", "-e", f"PGDATA={PGDATA}", "--stop-timeout", "30",
                    "--entrypoint", "bash", self.image, "-ec", ENTRY, "postgres", "-c", f"cluster_name={role}",
                    *self.pg_args, *pg_args)
        self.wait_ready(role, standby=standby)

    def stop(self, role: str) -> None:
        """A clean shutdown (SIGTERM is a smart stop for the image's postgres: fast is SIGINT), then the container
        removed; its data volume stays."""
        self.docker("kill", "-s", "SIGINT", self.name(role), check=False)
        self.docker("wait", self.name(role), check=False, timeout=120)
        self.docker("rm", "-f", self.name(role), check=False)

    def logs(self, role: str) -> str:
        r = self.docker("logs", self.name(role), check=False)
        return r.stdout + r.stderr

    def wait_ready(self, role: str, timeout: float | None = None, standby: bool = False) -> float:
        """Until the instance accepts connections out of recovery, or (`standby`) in recovery with its WAL receiver
        streaming; the seconds."""
        import psycopg
        timeout = timeout or (600 if self.timeout <= 1800 else self.timeout)  # a 1M recovery replays more WAL
        t = time.monotonic()
        deadline, last = t + timeout, None
        while time.monotonic() < deadline:
            state = self.docker("inspect", "-f", "{{.State.Status}}", self.name(role), check=False).stdout.strip()
            if state in ("exited", "dead"):
                raise StackError(f"{self.name(role)} exited:\n{self.logs(role)[-3000:]}")
            try:
                with psycopg.connect(self.dsn(role), autocommit=True) as c:
                    if standby and c.execute("SELECT pg_is_in_recovery() AND EXISTS (SELECT 1 FROM "
                                             "pg_stat_wal_receiver WHERE status = 'streaming')").fetchone()[0]:
                        return time.monotonic() - t
                    if not standby and not c.execute("SELECT pg_is_in_recovery()").fetchone()[0]:
                        return time.monotonic() - t
            except psycopg.OperationalError as e:
                last = e
            time.sleep(0.3)
        raise StackError(f"waited {timeout:g} s for {self.name(role)} (last error: {last})")

    def down(self) -> dict:
        """Remove this stack's containers, then its volumes and network: only resources with its labels."""
        gone = {"containers": self.mine("container")}
        if gone["containers"]:
            self.docker("rm", "-f", "-v", *gone["containers"], check=False)
        gone["volumes"] = self.mine("volume")
        if gone["volumes"]:
            self.docker("volume", "rm", *gone["volumes"], check=False)
        gone["networks"] = self.mine("network")
        if gone["networks"]:
            self.docker("network", "rm", *gone["networks"], check=False)
        return {k: len(v) for k, v in gone.items()}

    # ------------------------------------------------------------------ connections

    def connect(self, role: str, db: str = DB):
        import psycopg
        return psycopg.connect(self.dsn(role, db), autocommit=True)

    # ------------------------------------------------------------------ backups

    def basebackup(self, label: str) -> dict:
        """`pg_basebackup -Fp -Xs -c fast` of the ledger into /m509/base/<label>, a pristine copy kept beside it, and
        pg_verifybackup on the pristine copy; the seconds and bytes."""
        dest, pristine = f"{WORK}/base/{label}", f"{WORK}/pristine/{label}"
        argv = rc.basebackup_argv(self.name("ledger"), 5432, USER, dest, label)
        t = time.monotonic()
        self.sidecar(f"rm -rf {dest} && {shlex.join(argv)}")
        took = time.monotonic() - t
        t = time.monotonic()
        self.sidecar(f"rm -rf {pristine} && cp -a {dest} {pristine} && {shlex.join(rc.verifybackup_argv(pristine))}")
        verify = time.monotonic() - t
        size = int(self.sidecar(f"du -sb {dest} | cut -f1").stdout.split()[0])
        return {"seconds": round(took, 2), "verify_seconds": round(verify, 2), "bytes": size, "path": dest}

    def dump(self, kind: str, role: str, db: str, name: str, schema: str | None = None) -> dict:
        out = f"{WORK}/dumps/{name}.dump"
        argv = rc.dump_argv(kind, self.name(role), 5432, USER, db, out, schema=schema)
        t = time.monotonic()
        self.sidecar(shlex.join(argv))
        size = int(self.sidecar(f"stat -c %s {out}").stdout.strip())
        return {"seconds": round(time.monotonic() - t, 2), "bytes": size, "path": out}

    def grep_dump(self, dump: str, needle: str) -> int:
        """How many lines of the dump's SQL text (`pg_restore -f -`) hold `needle`."""
        r = self.sidecar(f"{shlex.join(rc.listing_argv(dump))} | grep -c -F -- {shlex.quote(needle)} || true")
        return int(r.stdout.strip() or 0)

    def grep_binary(self, path: str, needle: str) -> int:
        """Files under `path` whose bytes hold `needle`: a backup or the archive under /m509, the restore's data
        directory under /r, the ledger's (a disk snapshot's view: the positive control) under /ledger."""
        r = self.sidecar(f"grep -rlaF -- {shlex.quote(needle)} {shlex.quote(path)} | wc -l",
                         mounts=(f"{self.data('r')}:/r:ro", f"{self.data('ledger')}:/ledger:ro"))
        return int(r.stdout.strip() or 0)

    def scan_bytes(self, path: str, needles: dict[str, bytes], where: dict | None = None) -> dict[str, int]:
        """For each needle, how many files under `path` hold its bytes (a vector's bytes can't go through grep's argv):
        the tree streamed out of a sidecar as a tar (Popen: never the whole tree in memory) and each file read in 8 MB
        chunks overlapping by the longest needle. `path` as for `grep_binary`. `where`, when given, is filled with each
        needle's matching files (tar member names, `./base/<db>/<filenode>[.<segment>|_<fork>]`)."""
        import tarfile
        args = ["run", "--rm", *self.labels(), "-v", f"{self.work}:{WORK}:ro", "-v", f"{self.data('r')}:/r:ro",
                "-v", f"{self.data('ledger')}:/ledger:ro", "-u", "postgres", "--entrypoint", "tar", self.image,
                "-C", path, "-cf", "-", "."]
        t = time.monotonic()
        found = dict.fromkeys(needles, 0)
        keep = max((len(n) for n in needles.values()), default=1) - 1
        proc = subprocess.Popen(["docker", *args], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            with tarfile.open(fileobj=proc.stdout, mode="r|") as tf:
                for m in tf:
                    if not m.isfile():
                        continue
                    f, tail, hit = tf.extractfile(m), b"", set()
                    while chunk := f.read(8 << 20):
                        buf = tail + chunk
                        hit |= {k for k, n in needles.items() if n in buf}
                        tail = buf[-keep:] if keep else b""
                    for k in hit:
                        found[k] += 1
                        if where is not None:
                            where.setdefault(k, []).append(m.name)
            err = proc.stderr.read()
            code = proc.wait(timeout=self.timeout)
        finally:
            if proc.poll() is None:
                proc.kill()
        if self.log:
            with self.log.open("a") as f:
                f.write(f"{datetime.now(timezone.utc).isoformat()} [{code}] {time.monotonic() - t:.2f}s "
                        f"docker {shlex.join(args)}\n")
        if code not in (0, 1):  # 1: a file changed as it was read (the archive of a stopped server doesn't)
            raise StackError(f"tar of {path} failed ({code}): {err.decode(errors='replace')[-800:]}")
        return found

    def create_db(self, role: str, db: str, template: str = "template0") -> None:
        """A database made afresh from `template` (dropped first if it exists; nobody may be connected to either)."""
        with self.connect(role) as c:
            for name in (db, template):
                if name != "template0":
                    c.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s "
                              "AND pid <> pg_backend_pid()", (name,))
            c.execute(f"DROP DATABASE IF EXISTS {rc.quote_ident(db)}")
            c.execute(f"CREATE DATABASE {rc.quote_ident(db)} TEMPLATE {rc.quote_ident(template)}")

    def restore_into(self, role: str, db: str, dump: str, jobs: int = 4) -> float:
        """`pg_restore` of a dump into a fresh database on `role` (the key store's copies); the seconds."""
        self.create_db(role, db)
        t = time.monotonic()
        self.sidecar(shlex.join(rc.restore_argv(self.name(role), 5432, USER, db, dump, jobs=jobs)))
        return time.monotonic() - t

    def wait_archived(self, timeout: float = 120) -> dict:
        """Switch WAL on the ledger and wait until the archiver has the segment the switch completed."""
        with self.connect("ledger") as c:
            lsn = c.execute("SELECT pg_switch_wal()::text").fetchone()[0]
            seg = c.execute("SELECT pg_walfile_name(%s::pg_lsn)", (lsn,)).fetchone()[0]
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                row = c.execute("SELECT last_archived_wal, failed_count FROM pg_stat_archiver").fetchone()
                if row[0] and row[0] >= seg:
                    return {"switch_lsn": lsn, "segment": seg, "last_archived": row[0], "failed": row[1]}
                time.sleep(0.5)
        raise StackError(f"the archiver didn't reach {seg} in {timeout:g} s")

    # ------------------------------------------------------------------ the streaming standby

    def standby(self, role: str = "r", slot: str = "m509_standby") -> dict:
        """A streaming standby of the ledger on `role`'s volume, as `bench/faults/pair.compose.yml` makes its standby:
        `pg_basebackup -R -X stream -c fast` from the running ledger (here with a replication slot, `-C -S`, so the
        ledger keeps the WAL it hasn't sent through a crash restart), then started as a hot standby (archiving off,
        /m509 read-only) and waited for until its WAL receiver streams; the seconds."""
        self.stop(role)
        argv = rc.standby_argv(self.name("ledger"), 5432, USER, "/r/pgdata", slot)
        t = time.monotonic()
        self.sidecar(f"rm -rf /r/pgdata && {shlex.join(argv)}", mounts=(f"{self.data(role)}:/r",))
        took = time.monotonic() - t
        t = time.monotonic()
        self.start(role, "-c", "archive_mode=off", work_ro=True, standby=True)
        return {"basebackup_seconds": round(took, 2), "streaming_seconds": round(time.monotonic() - t, 2)}

    def wait_replayed(self, role: str = "r", timeout: float = 300) -> dict:
        """Until the standby on `role` has replayed everything the ledger has written so far (`pair.py`'s
        `wait_replayed`); the ledger's LSN and the standby's replay LSN."""
        with self.connect("ledger") as c:
            target = c.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self.connect(role) as c:
                done, at = c.execute("SELECT pg_last_wal_replay_lsn() >= %s::pg_lsn, pg_last_wal_replay_lsn()::text",
                                     (target,)).fetchone()
            if done:
                return {"ledger_lsn": target, "replay_lsn": at}
            time.sleep(0.2)
        raise StackError(f"the standby on {role} didn't replay {target} in {timeout:g} s")

    def promote(self, role: str = "r", timeout: int = 60) -> dict:
        """End the standby's recovery (`pg_promote(true, timeout)`, as `pair.py`'s `promote`) and wait until it accepts
        writes; the seconds and its timeline before and after."""
        with self.connect(role) as c:
            before = c.execute("SELECT timeline_id FROM pg_control_checkpoint()").fetchone()[0]
            t = time.monotonic()
            if not c.execute("SELECT pg_promote(true, %s)", (timeout,)).fetchone()[0]:
                raise StackError(f"pg_promote on {self.name(role)} didn't finish in {timeout} s")
            took = time.monotonic() - t
            after = int(c.execute("SELECT substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8)").fetchone()[0], 16)
        return {"seconds": round(took, 2), "timeline_before": before, "timeline_after": after}

    # ------------------------------------------------------------------ restores

    def restore_physical(self, label: str, target: dict | None, role: str = "r", pg_args: tuple[str, ...] = (),
                         source: str | None = None) -> dict:
        """An instance (`role`: the restore's, or the ledger's for a restore in place on its own port) from base backup
        `label` (or the data directory at `source` under /m509: the promoted standby's, kept): its data volume emptied,
        the copy put in, the recovery settings appended (`target` None: the copy alone; else archive recovery to it,
        with recovery.signal), then started with archiving off, /m509 read-only and `pg_args`; the seconds to copy and
        to come up, and the log's facts."""
        self.stop(role)
        conf = "\n".join(rc.recovery_conf(target))
        signal = "touch /r/pgdata/recovery.signal" if target is not None else "true"
        t = time.monotonic()
        self.sidecar(f"rm -rf /r/pgdata && cp -a {source or f'{WORK}/base/{label}'} /r/pgdata && "
                     f"printf '%s\\n' {shlex.quote(conf)} >> /r/pgdata/postgresql.auto.conf && {signal}",
                     mounts=(f"{self.data(role)}:/r",))
        copy = time.monotonic() - t
        t = time.monotonic()
        self.start(role, "-c", "archive_mode=off", *pg_args, work_ro=True)
        ready = time.monotonic() - t
        log = self.logs(role)
        return {"copy_seconds": round(copy, 2), "ready_seconds": round(ready, 2), "facts": rc.recovery_facts(log),
                "log": log}

    def restore_dump(self, dump: str, db: str, jobs: int = 4, extensions: tuple[str, ...] = ("vector",)) -> dict:
        """A fresh restore instance (an empty data volume: initdb), a database from template0 with `extensions`
        created first (a schema's dump, `-n`, doesn't carry the extensions its tables use), `pg_restore
        --exit-on-error -j` into it."""
        self.stop("r")
        self.sidecar("rm -rf /r/pgdata", mounts=(f"{self.data('r')}:/r",))
        self.start("r", "-c", "archive_mode=off", work_ro=True)
        with self.connect("r") as c:
            c.execute(f"CREATE DATABASE {rc.quote_ident(db)} TEMPLATE template0")
        with self.connect("r", db) as c:
            for e in extensions:
                c.execute(f"CREATE EXTENSION IF NOT EXISTS {rc.quote_ident(e)}")
        argv = rc.restore_argv(self.name("r"), 5432, USER, db, dump, jobs=jobs)
        t = time.monotonic()
        self.sidecar(shlex.join(argv))
        return {"restore_seconds": round(time.monotonic() - t, 2), "log": self.logs("r")}


# ---------------------------------------------------------------------------------------------------- the rehearsal

R_SCHEMA = "m509_rehearsal"
MARKER_LOGGED = "m509-logged-marker"
MARKER_UNLOGGED = "m509-unlogged-plaintext-marker"


def _rows(c, n: int, phase: str) -> None:
    """`n` rows, each in its own transaction (one sequence draw each, as events are)."""
    for i in range(n):
        c.execute(f"INSERT INTO {R_SCHEMA}.t (phase, v) VALUES (%s, %s)", (phase, f"{MARKER_LOGGED}-{phase}-{i}"))


def _observe(c) -> dict:
    """A restored copy's rows, max ID, the sequence's state and its first new value, unlogged rows, timeline."""
    out = {"rows": c.execute(f"SELECT count(*) FROM {R_SCHEMA}.t").fetchone()[0],
           "max_id": c.execute(f"SELECT max(id) FROM {R_SCHEMA}.t").fetchone()[0],
           "by_phase": dict(c.execute(f"SELECT phase, count(*) FROM {R_SCHEMA}.t GROUP BY 1 ORDER BY 1").fetchall()),
           "unlogged_rows": c.execute(f"SELECT count(*) FROM {R_SCHEMA}.u").fetchone()[0],
           "seq_last_value": c.execute(f"SELECT last_value FROM {R_SCHEMA}.t_id_seq").fetchone()[0],
           "timeline": c.execute("SELECT timeline_id FROM pg_control_checkpoint()").fetchone()[0],
           "vector": c.execute("SELECT extversion FROM pg_extension WHERE extname = 'vector'").fetchone()}
    out["vector"] = out["vector"][0] if out["vector"] else None
    out["first_new_id"] = c.execute(f"INSERT INTO {R_SCHEMA}.t (phase, v) VALUES ('after', 'x') RETURNING id"
                                    ).fetchone()[0]
    out["first_new_offset"] = out["first_new_id"] - (out["max_id"] or 0)
    return out


def rehearse(stack: Stack, out: Path, fixtures: Path | None = None) -> dict:
    out.mkdir(parents=True, exist_ok=True)
    res: dict = {"image": stack.image_digest(), "prefix": stack.prefix, "port_base": stack.port_base, "restores": {}}
    stack.up()
    with stack.connect("ledger") as c:
        res["server_version"] = c.execute("SHOW server_version").fetchone()[0]
        c.execute("CREATE EXTENSION IF NOT EXISTS vector")
        c.execute(f"CREATE SCHEMA {R_SCHEMA}")
        c.execute(f"CREATE TABLE {R_SCHEMA}.t (id bigserial PRIMARY KEY, phase text, v text)")
        c.execute(f"CREATE UNLOGGED TABLE {R_SCHEMA}.u (id int PRIMARY KEY, v text)")
        c.execute(f"INSERT INTO {R_SCHEMA}.u VALUES (1, %s)", (MARKER_UNLOGGED,))
        c.execute(f"CREATE TABLE {R_SCHEMA}.vec (id int PRIMARY KEY, e vector(3))")  # needs the extension in a dump's target
        c.execute(f"INSERT INTO {R_SCHEMA}.vec VALUES (1, '[1,2,3]')")
        _rows(c, 10, "t0")
        t0 = _observe_ledger(c)
    res["T0"] = t0
    res["archive_before_backup"] = stack.wait_archived()
    res["basebackup"] = stack.basebackup("T0")
    res["dump_D"] = stack.dump("D", "ledger", DB, "D", schema=R_SCHEMA)
    res["dump_DU"] = stack.dump("DU", "ledger", DB, "DU", schema=R_SCHEMA)
    res["marker_in_dump"] = {"D": stack.grep_dump(res["dump_D"]["path"], MARKER_UNLOGGED),
                             "DU": stack.grep_dump(res["dump_DU"]["path"], MARKER_UNLOGGED),
                             "D_logged": stack.grep_dump(res["dump_D"]["path"], MARKER_LOGGED),
                             "D_create_extension": stack.grep_dump(res["dump_D"]["path"], "CREATE EXTENSION")}
    res["marker_in_base"] = stack.grep_binary(f"{WORK}/base/T0", MARKER_UNLOGGED)
    with stack.connect("ledger") as c:
        _rows(c, 50, "t1")
        rp = c.execute("SELECT pg_create_restore_point('m509_t1')::text").fetchone()[0]
        when = c.execute("SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', "
                         "'YYYY-MM-DD HH24:MI:SS.US') || '+00'").fetchone()[0]
        t1 = _observe_ledger(c)
        time.sleep(0.05)
        _rows(c, 100, "t2")
        t2 = _observe_ledger(c)
    res["targets"] = {"name": "m509_t1", "lsn": rp, "time": when}
    res["T1"], res["T2"] = t1, t2
    res["archive_after_t2"] = stack.wait_archived()
    res["marker_in_archive"] = stack.grep_binary(f"{WORK}/archive", MARKER_UNLOGGED)
    stack.stop("ledger")
    # A checkpoint skips unlogged buffers; the shutdown checkpoint writes them: the stopped ledger's files hold the
    # plaintext (what a disk or volume snapshot copies), the positive control for the greps of backups and the archive.
    res["marker_in_stopped_ledger"] = stack.grep_binary(PGDATA.replace("/var/lib/postgresql/data", "/ledger"),
                                                        MARKER_UNLOGGED)

    plan = [("P-name", {"name": "m509_t1"}), ("P-lsn", {"lsn": rp}), ("P-time", {"time": when}), ("P-end", {}),
            ("B", None)]
    for rid, target in plan:
        r = stack.restore_physical("T0", target)
        with stack.connect("r") as c:
            r["observed"] = _observe(c)
        stack.stop("r")
        r["marker_in_data"] = stack.grep_binary("/r/pgdata", MARKER_UNLOGGED)
        _keep_log(res, rid, r, out, fixtures)
    for rid in ("D", "DU"):
        r = stack.restore_dump(res[f"dump_{rid}"]["path"], "cell")
        with stack.connect("r", "cell") as c:
            r["observed"] = _observe(c)
        stack.stop("r")  # its shutdown checkpoint writes the unlogged table, if it has rows
        r["marker_in_data"] = stack.grep_binary("/r/pgdata", MARKER_UNLOGGED)
        _keep_log(res, rid, r, out, fixtures)
    (out / "rehearsal.json").write_text(json.dumps(res, indent=2, default=str) + "\n")
    return res


def _observe_ledger(c) -> dict:
    return {"rows": c.execute(f"SELECT count(*) FROM {R_SCHEMA}.t").fetchone()[0],
            "max_id": c.execute(f"SELECT max(id) FROM {R_SCHEMA}.t").fetchone()[0],
            "lsn": c.execute("SELECT pg_current_wal_lsn()::text").fetchone()[0]}


def _keep_log(res: dict, rid: str, r: dict, out: Path, fixtures: Path | None) -> None:
    log = r.pop("log")
    (out / f"{rid}.log").write_text(log)
    if fixtures and "facts" in r:  # the physical restores' logs: what recovery_facts is tested on
        fixtures.mkdir(parents=True, exist_ok=True)
        (fixtures / f"{rid}.log").write_text(log)
    res["restores"][rid] = r


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("action", choices=("up", "status", "down", "rehearse"))
    ap.add_argument("--prefix", default=PREFIX)
    ap.add_argument("--port-base", type=int, default=PORT_BASE)
    ap.add_argument("--image", default=IMAGE)
    ap.add_argument("--out", type=Path, default=RUNS / "m509-rehearsal")
    ap.add_argument("--fixtures", type=Path, default=None)
    ap.add_argument("--keep", action="store_true", help="rehearse: leave the stack up afterwards")
    a = ap.parse_args(argv)
    stack = Stack(a.prefix, a.port_base, a.image, log=a.out / "commands.log")
    if a.action == "down":
        print(json.dumps(stack.down()))
    elif a.action == "up":
        stack.up()
        print(json.dumps({r: stack.dsn(r) for r in ("ledger", "keys")}, indent=2))
    elif a.action == "status":
        print(json.dumps({k: stack.mine(k) for k in ("container", "volume", "network")}, indent=2))
    else:
        try:
            with run_lock():
                res = rehearse(stack, a.out, a.fixtures)
            print(json.dumps({k: res[k] for k in ("targets", "T0", "T1", "T2")}, indent=2))
            for rid, r in res["restores"].items():
                f, o = r.get("facts", {}), r["observed"]
                print(rid, o["rows"], o["max_id"], o["first_new_id"], o["first_new_offset"], o["timeline"],
                      o["unlogged_rows"], f.get("stop"))
        finally:
            if not a.keep:
                stack.down()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
