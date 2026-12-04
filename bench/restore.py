"""M5-09: backup, restore and PITR, executed (roadmap M5-09's design; its "Fable's read" wins over its body).

    python -m bench.restore run [--scale tiny|small|1m] [--prefix m509] [--port-base 56310] [--image ...] [--keep]
                                [--vectors N] [--wal-chunks N] [--index none|product] [--cells Dxlive,P-namexlive,...]
    python -m bench.restore verify --cell D --keys live --manifest M --ledger-dsn ... --keys-dsn ... --out DIR

`run` starts the stack (`restore_stack.py`), writes the timeline on the ledger in this process (licensed in-process
with throwaway licence, master and signing keys), takes the backups, then restores each cell of the plan
(`restore_checks.plan`) and runs its checks in a **subprocess** (`verify`), one per restore x key store, with its own
DSNs: the in-process key caches (`codec._keys`, `_SHARED_KEYS`, keyed by schema OID) never carry from one cell to the
next. Each cell's key store is a fresh database made from a template frozen at the end of t2 (`keys_live_T2`,
`keys_t0`, `keys_pre`), each cell's ledger a fresh restore. Output: `bench/runs/<date>-<commit>-restore-<scale>/`
(`manifest.json`, `results-restore.json`, `summary.md`, each cell's `verify.json` and CLI output, logs,
`commands.log`) and `<run>-progress.log` beside it.

The timeline (section 1, with Fable's cells): subjects alice, bob, carol and erin seeded; K_pre (the key store
before dave); dave; one answer each; anchor 1; a recording webhook (every operation) and a feed consumer (every
operation) caught up; T0. The backups: a clean restart of the ledger first (its shutdown checkpoint writes the
unlogged vectors: the binary scan's positive control), then T0's state, the base backup, the dumps with and without
unlogged data, the key store's dump after them, T0's state again (unchanged, or the run is invalid). t1: bob erased,
frank keyed, filler events, an answer, anchor 2, webhooks and consumer caught up, T1, the restore point and its time,
T1 again. Between t1 and t2, a crash restart of the ledger (SIGKILL, restart: its unlogged tables empty; with PR-C it
forks its feed), so every restore to T1 crosses a history with IDs handed out after a crash (Fable's read of PR-C:
W4 must hold against a consumer that read the post-crash events). t2: carol erased, filler events, an answer, anchor 3, caught up (c2); the key store stopped, erin erased
(her destruction pending; on main since the keystore-erase change the erasure refuses with nothing erased, and is
retried once the key store is back, her key destroyed: `erin_refused`, the cells' expectations follow), the key store
started again; erin's `key_destructions` row, her key and bob's and carol's
destroyed asserted; T2. Nothing enables crypto or runs a CLI on the live ledger after erin's erasure: it would
complete her pending destruction.

`verify` (section 2's steps, in Fable's order): 1 fingerprints on a raw connection before any Ledger attaches (and,
for F, the manual fork); 12 PR-B / PR-C detected; 2 the sealed copy before the rebuild through a codec without
`enable()`; 3 the rebuild, timed; 4 readability per subject and its vector; 5 `receipt verify-erasure` per kept
certificate; 6 `receipt verify-receipt` per saved receipt; 7a `receipt-ee verify-log --read-only` with every anchor
and with those up to the restored position; 8 new events (5, then enough to pass c2's ID and the last lost anchor's
position: counts derived from the restored state) and the consumer resumed from c2 after each; 9 the restored
webhook cursor's rounds; 7b `verify-log` (chaining) with every anchor, then `anchor-log`; 11 remediation (each live
erasure the restore undid run again, then 4 to 6 again). Cell 13 (`api_cell`, small scale): the API in place, P-name
swapped in under a running app on the ledger's own port.

The standby cell (`S`; the tiny, small and 1m plans, not 100k's reduced set; Fable's lever for claims row 126's "replicas" and "a failover"): after T0's backups,
a streaming standby of the ledger on the restore instance (`pg_basebackup -R -X stream -c fast` from the running ledger
with its sealed vectors and bob's plaintext copy in `vectors`, as `bench/faults/pair.compose.yml` clones its standby).
Caught up, it is stopped cleanly and its files scanned for bob's vector bytes, his URI (logged: the positive control)
and the payload, then started again; it streams through t1, the crash restart and t2. At the run's end the ledger is
caught up with, stopped, and the standby promoted (`pg_promote`, as `bench/faults/pair.py`); its incarnation marker is
read (empty: a new incarnation), it is stopped cleanly and its files scanned again, and its data directory kept
(`/m509/standby/promoted`). Cell `Sxlive` runs `verify` on it (target T2: the same checks as every cell, the refill,
erasures, `verify-erasure`, receipts, chain and feed). `S-server` (`failover_cell`): an app through a VIP (a `CutProxy`
on the port base + 3) on the old primary, the primary stopped and the VIP moved to the promoted standby, as
`bench/faults/failover.py` repoints its VIP; the server must see the new incarnation and refill without a search, and
its feed and writes carry on from the standby's history. What it models: asynchronous streaming (PostgreSQL's default;
no `synchronous_standby_names`), through a replication slot, and a failover with no lost tail (the standby caught up
before the primary's clean stop). A standby that had fallen behind is promoted at an earlier point of the same history,
which is the point-in-time cells' state (P-name, P-lsn and P-time with the live key store: erasures after the point
come back un-run in the ledger, their keys destroyed all the same); what such a failover loses under load is
`bench/faults/failover.py`'s measurement, not this cell's.

The clean-stop copy cell (`C`; the tiny, small and 1m plans; claims row 151's file-copy half): in t2, after carol's
erasure and the c2 catch-up and before erin's, the ledger's incarnation marker is claimed (as a running server would
have), the ledger stopped cleanly (fast: SIGINT, `pg_ctl stop -m fast`), its data directory copied as it stands (the
file-level copy or snapshot an operator takes of a stopped cluster; kept at `/m509/cleancopy`) and its files scanned
(bob's vector bytes, his URI, the payload, and erin's vector: still in its search copy), then the ledger started again
(state Tc, unchanged across the stop and copy, or the run is invalid). Erin is erased after it, so the live key store
destroyed a key since the copy. Cell `Cxlive` runs `verify` on the copy (target Tc: the copy's search copy withheld at
the key-store check and rebuilt without erin, erased stays erased, `verify-erasure`, receipts, chain, and the feed:
the copy keeps `feed_floor`, and its first event is the rebuild's own, so the feed must fork by itself at the copy's
PostgreSQL start (migration 0036's `feed_start`; before it the cell ran `receipt feed fork` after the rebuild, too late
for that event), the new IDs past every ID the live history used after the copy). `C-server` (`cleancopy_server_cell`): an app on the live
ledger at its end, then PostgreSQL stopped, the copy put in its data directory and started on the same port under the
running app: the copy keeps the incarnation marker, so only PostgreSQL's start time tells the server (GC-4's
`pg_postmaster_start_time` path); it must refill without a search and stop serving erin's vector, and the events it
writes (the rebuild's first) must take IDs past the live ledger's last.

`--scale 1m` (Joel 2026-11-30): the small run's whole matrix (every cell, key-store variant and check, cell 13 too) on a
ledger that also holds `--vectors` (1,000,000) background chunks, each with its embedding (the subjects' model and
dimension), COPY-loaded before the subjects and sealed with them (public: plain copies), and `--wal-chunks` (100,000)
more chunks COPY-loaded in t1, so every PITR replays a 1M-sized history; every instance with `PG_1M`'s memory. Every
cell's rebuild refills the 1M copies. `--index none` (the default) leaves `vectors` without an HNSW index, as the small
run does, so a rebuild is the refill alone (the indexed rebuild's rate is `rebuild-rate`'s); `--index product` builds
the product's index (`create_ann_index`'s choice at 1M: m=24, ef_construction=256) at T0, and every rebuild inserts
into it (hours per cell: see the runbook). `--cells` runs only the cells named. Background vectors are about nobody,
so no rebuild decrypts them (the design's caveat)."""

from __future__ import annotations

import argparse
import base64
import io
import json
import os
import secrets
import struct
import subprocess
import sys
import time
from contextlib import redirect_stderr, redirect_stdout
from datetime import date, datetime, timezone
from pathlib import Path

from bench import restore_checks as rc
from bench.harness import RUNS, describe_tree, licensed, run_lock, run_name
from bench.restore_stack import IMAGE, LEDGER_ARGS, PORT_BASE, PREFIX, Stack, StackError

ROOT = Path(__file__).resolve().parents[1]
SCHEMA = "receipt_bench_restore"
SUBJ = {n: f"person:{n}@example.com" for n in rc.SUBJECTS}
BASE = {"trust": "verified", "license": "internal"}
FEATURES = ("crypto_shredding", "signed_certificates")
FILLER = {"t1": 41, "t2": 100}       # events: >40 in t1; >32 after the target (a PITR's sequence resumes up to 32 on)
FIRST_NEW = 5                        # step 8's first batch of new events
REACH_LIMIT = 10_000                 # new events written to reach an ID at most: past it, a fork moved the IDs away
STANDBY_COPY = "/m509/standby/promoted"  # the promoted standby's data directory, kept after its clean stop
CLEAN_COPY = "/m509/cleancopy"           # the ledger's data directory, copied while it was cleanly stopped in t2
KEY_TEMPLATES = {"live": "keys_live_t2", "t0": "keys_t0", "pre": "keys_pre"}
RESTORE_TARGET = {"P-name": "name", "P-lsn": "lsn", "P-time": "time", "P-end": None}
# The 1M run's instances (every one: the ledger, the key store, each restore): the small run's are the image's defaults
PG_1M = ("-c", "shared_buffers=4GB", "-c", "maintenance_work_mem=2GB", "-c", "max_wal_size=16GB",
         "-c", "checkpoint_timeout=15min")
SCALE_1M = {"vectors": 1_000_000, "wal_chunks": 100_000}


class RunInvalid(RuntimeError):
    """A precondition of the run didn't hold (quiescence, distinct states, erin's pending destruction)."""


# ------------------------------------------------------------------------------------------------------- helpers

def _embedder():
    from receiptdb import HashEmbedder
    return HashEmbedder()


def text_of(name: str) -> str:
    """A subject's source text: its payload marker is encrypted at rest (a grep of a backup must not find it)."""
    return f"{name.title()}'s ticket m509-payload-{name}: laptop broken, case {name}"


def uri_of(name: str) -> str:
    """A subject's source URI: stored in the clear until erased (the grep's positive control)."""
    return f"ticket://m509-uri-{name}"


def raw(dsn: str):
    import psycopg
    from psycopg.rows import dict_row
    return psycopg.connect(dsn, autocommit=True, row_factory=dict_row)


def state(conn, schema: str = SCHEMA) -> dict:
    """The schema's exact state: each logged table's fingerprint (under pinned session settings), the largest event
    ID and status-history position, the chain's position and head. Sequence positions are reported apart
    (`sequences`): a PITR resumes them ahead of the last value, so they aren't part of the state."""
    for k, v in rc.FINGERPRINT_SETTINGS.items():
        conn.execute(f"SET {k} = '{v}'")
    tables = [r["relname"] for r in conn.execute(
        """SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
           WHERE n.nspname = %s AND c.relkind IN ('r', 'p') AND c.relpersistence = 'p' ORDER BY 1""", (schema,))]
    fp = {}
    for t in tables:
        r = conn.execute(rc.fingerprint_sql(schema, t)).fetchone()
        fp[t] = {"n": r["n"], "h": r["h"]}
    q = rc.quote_ident(schema)
    out = {"tables": fp,
           "max_event_id": conn.execute(f"SELECT max(id) AS m FROM {q}.events").fetchone()["m"],
           "max_status_seq": conn.execute(f"SELECT max(seq) AS m FROM {q}.status_history").fetchone()["m"]}
    if "ee_event_chain" in fp:
        row = conn.execute(f"SELECT seq, head FROM {q}.ee_event_chain WHERE id = 1").fetchone()
        out["chain_seq"], out["chain_head"] = (row["seq"], row["head"]) if row else (None, None)
    return out


def sequences(conn, schema: str = SCHEMA) -> dict:
    out = {}
    for name, (table, col) in {"events.id": ("events", "id"), "status_history.seq": ("status_history", "seq")}.items():
        seq = conn.execute("SELECT pg_get_serial_sequence(%s, %s) AS s",
                           (f"{rc.quote_ident(schema)}.{table}", col)).fetchone()["s"]
        out[name] = {"sequence": seq, "last_value": conn.execute(f"SELECT last_value FROM {seq}").fetchone()["last_value"]}
    return out


def vector_window(conn, vec_id: str) -> list[str]:
    """Every component of a stored vector, as pgvector prints it: the whole vector is the needle (a hashed embedding
    is mostly zeros and a few repeated values, so a short window matches other subjects' vectors, and a window of zeros
    every file: the first scans found "bob's vector" in 1,139 files of the base backup)."""
    text = conn.execute(f"SELECT embedding::text AS v FROM {rc.quote_ident(SCHEMA)}.vectors WHERE id = %s",
                        (vec_id,)).fetchone()["v"]
    return text.strip("[]").split(",")


def vector_bytes(conn, vec_id: str) -> bytes:
    """That window as pgvector keeps it on disk, little-endian: float16 for `halfvec` (the column's type since
    migration 0007), float32 for `vector`."""
    comps = vector_window(conn, vec_id)
    n = len(comps)
    kind = conn.execute("SELECT format_type(atttypid, atttypmod) AS t FROM pg_attribute WHERE attrelid = %s::regclass "
                        "AND attname = 'embedding'", (f"{rc.quote_ident(SCHEMA)}.vectors",)).fetchone()["t"]
    return struct.pack(f"<{n}{'e' if kind.startswith('halfvec') else 'f'}", *(float(x) for x in comps))


def consume(led, after: int) -> tuple[list[dict], int]:
    """A consumer's read to the end of the feed from `after` (every operation), moving its cursor as it goes."""
    out, cur = [], after
    while True:
        evs = led.events(after=cur, limit=1000, ops=None)
        if not evs:
            return out, cur
        out += evs
        cur = evs[-1]["id"]


class Recorder:
    """The webhook sender: records each delivery (`webhook-id` and its events) and accepts it."""

    def __init__(self):
        self.deliveries: list[dict] = []

    def __call__(self, target, events, msg_id):
        self.deliveries.append({"webhook_id": msg_id, "events": json.loads(json.dumps(events, default=str))})
        return 200, "ok"


def webhook(sender):
    from receiptdb import webhooks
    return webhooks.Webhook(SCHEMA, webhooks.Target("http://m509.invalid/hook", (webhooks.new_secret(),), ops=None),
                            sender=sender, retry_pause=0)


def drain(hook, dsn: str) -> int:
    with raw(dsn) as c:
        n = 0
        while (r := hook.round(c, force=True)).outcome == "sent":
            n += r.sent
        return n


def cli(main, argv: list[str]) -> dict:
    """A CLI's `main(argv)` in this process: its exit code and real stdout and stderr."""
    out, err, code = io.StringIO(), io.StringIO(), 0
    with redirect_stdout(out), redirect_stderr(err):
        try:
            main(argv)
        except SystemExit as e:
            code = e.code if isinstance(e.code, int) else (0 if e.code is None else 1)
            if isinstance(e.code, str):
                err.write(e.code)
    return {"code": code, "stdout": out.getvalue(), "stderr": err.getvalue()[-4000:]}


def fillers(led, tag: str, events: int) -> int:
    """Filler sources until at least `events` events were written; how many were."""
    q = f"SELECT count(*) AS n FROM {rc.quote_ident(SCHEMA)}.events"
    start = led.conn.execute(q).fetchone()["n"]
    i = 0
    while led.conn.execute(q).fetchone()["n"] - start < events:
        led.put_source(f"m509 filler {tag} {i}", f"filler://{tag}/{i}", BASE)
        i += 1
    return led.conn.execute(q).fetchone()["n"] - start


def settle(led, timeout: float = 10.0) -> None:
    """Until the feed can show every event written (no transaction open that could still write an earlier one)."""
    last = led.conn.execute("SELECT max(txid)::text AS t FROM events").fetchone()["t"]
    deadline = time.monotonic() + timeout
    while last and time.monotonic() < deadline and not led.conn.execute(
            "SELECT pg_snapshot_xmin(pg_current_snapshot()) > %s::xid8 AS ok", (last,)).fetchone()["ok"]:
        time.sleep(0.05)


def pr_presence(conn, schema: str = SCHEMA) -> dict:
    """PR-B (the incarnation marker, `receiptdb_incarnation(text)`) and PR-C (the feed fork,
    `receiptdb_feed_fork(boolean)`), each probed by its real signature in the restored schema (and in `public`) and from
    the migration files, separately; present if either says so. `feed_start`: the fork at every PostgreSQL start
    (migration 0036's unlogged sequence in the restored schema, or its file)."""
    migrations = {p.name for p in (ROOT / "receiptdb" / "migrations").glob("*.sql")}

    def fn(sig: str) -> bool:
        return any(conn.execute("SELECT to_regprocedure(%s) IS NOT NULL AS ok", (f"{ns}.{sig}",)).fetchone()["ok"]
                   for ns in (rc.quote_ident(schema), "public"))
    out = {"pr_b_function": fn("receiptdb_incarnation(text)"), "pr_c_function": fn("receiptdb_feed_fork(boolean)"),
           "pr_b_migration": any("incarnation" in m for m in migrations),
           "pr_c_migration": any("feed_fork" in m for m in migrations)}
    out["feed_start_sequence"] = conn.execute(
        "SELECT to_regclass(%s) IS NOT NULL AS ok", (f"{rc.quote_ident(schema)}.feed_start",)).fetchone()["ok"]
    out["feed_start_migration"] = any("feed_start" in m for m in migrations)
    return {"pr_b": out["pr_b_function"] or out["pr_b_migration"], "pr_c": out["pr_c_function"] or out["pr_c_migration"],
            "feed_start": out["feed_start_sequence"] or out["feed_start_migration"], "sources": out}


def db_clock_us(stack: Stack, role: str = "keys") -> int:
    """The database clock in µs since the epoch (Docker's VM clock can lag the host's: PR-C floors on the database's)."""
    with raw(stack.dsn(role)) as c:
        return int(c.execute("SELECT (extract(epoch FROM clock_timestamp()) * 1e6)::bigint AS t").fetchone()["t"])


# ---------------------------------------------------------------------------------------------------- the live run

def watermark_present() -> bool:
    """M5-55's watermark (main): a restored unlogged copy older than the key store's destructions is withheld and
    rebuilt, so DU's copy is no longer served."""
    from receiptdb.ledger import Ledger
    return hasattr(Ledger, "_watermark_kept")


def pending_destructions(led) -> list:
    """The ledger's pending key destructions; none where the ledger has no such list (main since the keystore-erase
    change: an erasure with the key store down refuses, so nothing is ever pending)."""
    fn = getattr(led, "pending_key_destructions", None)
    return fn() if fn else []


def load_background(led, n: int, model: str, dim: int, tag: str, embeddings: bool = True, per_source: int = 20) -> dict:
    """`n` chunks about nobody under `n / per_source` sources, each chunk with its embedding when `embeddings` (a random
    unit vector of `dim` under `model`), COPY-loaded in one transaction as `bench.bench.bulk_load` does (no events);
    IDs `<tag>-s<i>`, `<tag>-c<i>`, `<tag>-e<i>`. The rows' counts."""
    import numpy as np

    from receiptdb.labels import LICENSE_RANKS, TRUST_LEVELS
    from receiptdb.ledger import _vec
    tr, rank = TRUST_LEVELS[BASE["trust"]], LICENSE_RANKS[BASE["license"]]
    rng = np.random.default_rng(509)
    n_sources = max(1, -(-n // per_source))
    counts = {"sources": 0, "chunks": 0, "embeddings": 0}
    with led.conn.transaction(), led.conn.cursor() as cur:
        edges, vecs = [], []
        with cur.copy("COPY records (id, kind, payload, uri, transform, trust, license, license_rank, ai_generated, "
                      "pii, origins, embedding_model, acl) FROM STDIN") as copy:
            for s in range(n_sources):
                uri = f"bench://{tag}/{s}"
                copy.write_row((f"{tag}-s{s}", "source", f"{tag} source {s}", uri, "source", tr, "internal", rank, False,
                                False, [uri], None, "[]"))
                counts["sources"] += 1
                for i in range(s * per_source, min(n, (s + 1) * per_source)):
                    cid = f"{tag}-c{i}"
                    copy.write_row((cid, "chunk", f"{tag} chunk {i}", None, "bench:split@1", tr, "internal", rank, False,
                                    False, [uri], None, "[]"))
                    edges.append((cid, f"{tag}-s{s}"))
                    counts["chunks"] += 1
                    if embeddings:
                        eid = f"{tag}-e{i}"
                        copy.write_row((eid, "embedding", "", None, f"embed:{model}", tr, "internal", rank, False, False,
                                        [uri], model, "[]"))
                        edges.append((eid, cid))
                        vecs.append(eid)
                        counts["embeddings"] += 1
        with cur.copy("COPY edges (child, parent) FROM STDIN") as copy:
            for e in edges:
                copy.write_row(e)
        if vecs:
            with cur.copy("COPY vectors (id, model, embedding) FROM STDIN") as copy:
                for j in range(0, len(vecs), 50_000):
                    block = rng.standard_normal((min(50_000, len(vecs) - j), dim)).astype(np.float32)
                    block /= np.linalg.norm(block, axis=1, keepdims=True)
                    for eid, v in zip(vecs[j:j + 50_000], block):
                        copy.write_row((eid, model, _vec(v.tolist())))
    for t in ("records", "edges", "vectors"):
        led.conn.execute(f"ANALYZE {t}")
    return counts


class Live:
    """The timeline on the ledger, in this process."""

    def __init__(self, stack: Stack, out: Path, progress, scale: str = "small", vectors: int = 0, wal_chunks: int = 0,
                 index: str = "none", standby: bool = False, cleancopy: bool = False):
        self.stack, self.out, self.progress, self.scale = stack, out, progress, scale
        self.with_standby, self.with_cleancopy = standby, cleancopy
        self.vectors, self.wal_chunks, self.index = vectors, wal_chunks, index
        self.ledger_dsn, self.keys_dsn = stack.dsn("ledger"), stack.dsn("keys", "keys")
        self.m: dict = {"schema": SCHEMA, "subjects": {}, "receipts": {}, "certs": {}, "anchors": [], "states": {},
                        "timings": {}, "consumer": {"seen": {}}, "webhooks": [], "controls": {}}
        self.recorder = Recorder()
        self.hook = webhook(self.recorder)
        self.led = self.ks = None

    # -- plumbing

    def timed(self, name: str, fn, *a, **kw):
        t = time.monotonic()
        r = fn(*a, **kw)
        self.m["timings"][name] = round(time.monotonic() - t, 2)
        return r

    def attach(self) -> None:
        from receiptdb import Ledger
        from receiptdb_ee import crypto
        self.led = Ledger.connect(self.ledger_dsn, SCHEMA)
        self.ks = crypto.KeyStore(self.keys_dsn)
        if self.scale == "tiny":  # F7: an erasure with the key store down waits the pool's timeout twice (30 s each)
            self.ks.pool.timeout = 2
        crypto.enable(self.led, keystore=self.ks, seal_vectors=True)

    def detach(self) -> None:
        for x in (self.led, self.ks):
            if x is not None:
                x.close()
        self.led = self.ks = None

    def save(self) -> Path:
        path = self.out / "manifest.json"
        path.write_text(json.dumps(self.m, indent=2, default=str) + "\n")
        return path

    def quiet_state(self, name: str, between=None) -> dict:
        """The state, `between()` run, the state again: unchanged, or the run is invalid."""
        with raw(self.ledger_dsn) as c:
            before = state(c)
        r = between() if between else None
        with raw(self.ledger_dsn) as c:
            after = state(c)
        if diff := rc.diff_states(before, after):
            raise RunInvalid(f"{name}: the ledger wasn't quiescent: {diff[:5]}")
        self.m["states"][name] = before
        return r

    def catch_up(self, tag: str) -> None:
        """Anchor the chain, the webhook drained, the consumer read to the end; its cursor kept as `c<tag>`."""
        from receiptdb_ee import audit_chain
        from receiptdb_ee.signing import Signer
        self.m["anchors"].append(audit_chain.anchor(self.led, Signer.from_env()))
        settle(self.led)
        drain(self.hook, self.ledger_dsn)
        self.m["webhooks"] = self.recorder.deliveries
        c = self.m["consumer"]
        got, cur = consume(self.led, c.get("cursor", 0))
        for e in got:
            c["seen"].setdefault(str(e["id"]), rc.event_identity(e))
        c["cursor"] = c[f"c{tag}"] = cur

    def subject(self, name: str) -> None:
        led, emb = self.led, _embedder()
        src = led.put_source(text_of(name), uri_of(name), {**BASE, "subjects": [SUBJ[name]]})
        chunk = led.derive("chunk", text_of(name), [src], "split@1")
        vec = led.embed(chunk, emb)
        self.m["subjects"][name] = {"source": src, "chunk": chunk, "vec": vec, "text": text_of(name), "uri": uri_of(name)}

    def answer(self, name: str, tag: str) -> None:
        s = self.m["subjects"][name]
        aid = self.led.record_answer(f"What happened to {name}'s laptop ({tag})?", f"{name.title()}'s laptop is broken.",
                                     [s["chunk"]], "m509-answer@1", asked_by="user:analyst@example.com")
        self.m["receipts"][f"{name}-{tag}"] = next(r for r in self.led.audit_answers() if r["answer_id"] == aid)

    def erase(self, name: str) -> dict:
        cert = self.led.erase(subject=SUBJ[name], reason=f"m509: {name}'s request").to_dict()
        self.m["certs"][name] = {"subject": SUBJ[name], "certificate": cert}
        return cert

    # -- the phases

    def seed(self) -> None:
        from receiptdb_ee import audit_chain
        with raw(self.stack.dsn("keys")) as c:
            c.execute("CREATE DATABASE keys")
        from receiptdb import Ledger
        led = Ledger.connect(self.ledger_dsn, SCHEMA)
        led.init_schema(reset=True)
        audit_chain.install(led)
        led.close()
        if self.vectors:  # the 1M run: the background before the subjects, sealed with the first attach
            self.background()
            self.timed("seal", self.attach)
            self.progress(f"background sealed: {self.m['timings']['seal']} s")
        else:
            self.attach()
        for n in ("alice", "bob", "carol", "erin"):
            self.subject(n)
        # Bob's older ticket, retracted: its event names its URI and a reason, which bob's erasure (t1) redacts in the
        # log; the consumer saw it first unredacted (a restore past t1 replays it "redacted").
        self.led.put_source(text_of("bob") + " (older)", uri_of("bob") + "-older", {**BASE, "subjects": [SUBJ["bob"]]})
        self.led.retract(uri_of("bob") + "-older", reason="m509: bob's older ticket, superseded")
        self.m["dumps"] = {"K_pre": self.stack.dump("keys", "keys", "keys", "K_pre")}
        self.subject("dave")
        for n in ("alice", "bob", "carol", "dave", "erin"):
            self.answer(n, "T0")
        from receiptdb import webhooks
        webhooks.start_cursor(self.led, from_start=True)
        self.catch_up("0")
        with raw(self.ledger_dsn) as c:
            self.m["bob_vector"] = vector_bytes(c, self.m["subjects"]["bob"]["vec"]).hex()
        if self.vectors and self.index == "product":  # the product's choice at this size, built once at T0
            emb = _embedder()
            self.m["index"] = self.timed("index", self.led.create_ann_index, emb.model, emb.dim, concurrently=False)
            self.progress(f"index: {self.m['timings']['index']} s, {self.m['index']}")

    def background(self) -> None:
        """The 1M run's background corpus, COPY-loaded through a codec without sealing (as `rebuild-rate` loads), so
        the first `attach()` seals it: its copies are plain (about nobody) and every restore's rebuild refills them."""
        from receiptdb import Ledger
        from receiptdb_ee import crypto
        led = Ledger.connect(self.ledger_dsn, SCHEMA)
        ks = crypto.KeyStore(self.keys_dsn)
        try:
            crypto.enable(led, keystore=ks, seal_vectors=False)
            emb = _embedder()
            self.m["background"] = self.timed("load_background", load_background, led, self.vectors, emb.model,
                                              emb.dim, "bg")
            self.m["background"].update(model=emb.model, dim=emb.dim)
            self.progress(f"background: {self.m['background']} in {self.m['timings']['load_background']} s")
        finally:
            led.close()
            ks.close()

    def backup(self) -> None:
        """A clean restart (the positive control's files), then T0 around the base backup and dumps."""
        st = self.stack
        self.detach()
        st.stop("ledger")
        needles = self.needles()
        self.m["controls"]["stopped_ledger"] = st.scan_bytes("/ledger/pgdata", needles)
        st.start("ledger", *LEDGER_ARGS, shm="4g")
        self.attach()
        settle(self.led)

        def take():
            d = self.m["dumps"]
            d["base"] = self.timed("basebackup", st.basebackup, "T0")
            d["D"] = self.timed("dump_D", st.dump, "D", "ledger", "receipt", "D", schema=SCHEMA)
            d["DU"] = self.timed("dump_DU", st.dump, "DU", "ledger", "receipt", "DU", schema=SCHEMA)
            d["keys_T0"] = self.timed("dump_keys", st.dump, "keys", "keys", "keys", "keys_T0")  # after the ledger's
        self.quiet_state("T0", take)
        d, ctl = self.m["dumps"], self.m["controls"]
        ctl["base"] = st.scan_bytes("/m509/base/T0", needles)
        for k in ("D", "DU"):
            ctl[f"dump_{k}_sql"] = {"uri": st.grep_dump(d[k]["path"], uri_of("alice")),
                                    "payload": st.grep_dump(d[k]["path"], "m509-payload-"),
                                    "bob_vector_text": st.grep_dump(d[k]["path"], self.bob_vector_text())}
        if self.with_standby:
            self.standby_up()

    def standby_up(self) -> None:
        """The standby cell's standby: cloned from the running ledger at T0 (bob's plaintext vector in its `vectors`),
        caught up, stopped cleanly and its files scanned (what a disk snapshot of the standby holds), started again to
        stream through t1 and t2."""
        st = self.stack
        sb = self.m["standby"] = {"clone": self.timed("standby_clone", st.standby, "r")}
        sb["caught_up_T0"] = st.wait_replayed("r")
        with raw(self.ledger_dsn) as c:
            serves = c.execute(f"SELECT 1 FROM {rc.quote_ident(SCHEMA)}.vectors WHERE id = %s",
                               (self.m["subjects"]["bob"]["vec"],)).fetchone() is not None
        st.stop("r")
        ctl = st.scan_bytes("/r/pgdata", self.needles())
        self.m["controls"]["standby_following"] = {**ctl, "primary_serves_bob_vector": serves}
        st.start("r", "-c", "archive_mode=off", work_ro=True, standby=True)
        self.progress(f"standby streaming: {sb['clone']}; its files at T0: {ctl}")

    def failover(self) -> None:
        """The ledger's end (after T2 and the archive's wait): its incarnation marker claimed (as a running server
        would have), the standby caught up, the ledger stopped cleanly, the standby promoted; its marker read (an
        unlogged table: empty after the promotion), then stopped cleanly, its files scanned, and its data directory kept
        for the cells (`STANDBY_COPY`)."""
        st, q = self.stack, rc.quote_ident(SCHEMA)
        sb = self.m["standby"]
        with raw(self.ledger_dsn) as c:
            sb["primary_incarnation"] = c.execute(f"SELECT {q}.receiptdb_incarnation(%s)::text AS id",
                                                  (SCHEMA,)).fetchone()["id"]
        sb["caught_up_T2"] = st.wait_replayed("r")
        st.stop("ledger")
        sb["promote"] = st.promote("r")
        with raw(st.dsn("r")) as c:
            sb["after_promotion"] = {
                "in_recovery": c.execute("SELECT pg_is_in_recovery() AS r").fetchone()["r"],
                "incarnation_rows": c.execute(f"SELECT count(*) AS n FROM {q}.incarnation").fetchone()["n"],
                "vectors": c.execute(f"SELECT count(*) AS n FROM {q}.vectors").fetchone()["n"],
                "vectors_ready": c.execute(f"SELECT count(*) AS n FROM {q}.vectors_ready").fetchone()["n"],
                "sealed_copies": c.execute(f"SELECT count(*) AS n FROM {q}.vector_store").fetchone()["n"]}
        st.stop("r")
        self.m["controls"]["standby_promoted"] = st.scan_bytes("/r/pgdata", self.needles())
        st.sidecar(f"rm -rf {STANDBY_COPY} && mkdir -p {Path(STANDBY_COPY).parent} && cp -a /r/pgdata {STANDBY_COPY}",
                   mounts=(f"{st.data('r')}:/r",))
        self.progress(f"standby promoted: {sb['promote']}, {sb['after_promotion']}; its files: "
                      f"{self.m['controls']['standby_promoted']}")

    def clean_copy(self) -> None:
        """The clean-stop copy cell's copy (in t2, after carol's erasure, before erin's): the incarnation marker claimed
        (as a running server would have: the copy and the live ledger then share it), the ledger stopped cleanly (fast),
        its data directory copied to `CLEAN_COPY` and started again, the state unchanged across them (Tc); the copy's
        files scanned for bob's vector, his URI, the payload and erin's vector (her search copy's row, which the stop
        wrote out: the positive control the start's check must act on)."""
        st, q = self.stack, rc.quote_ident(SCHEMA)
        cc = self.m["cleancopy"] = {}
        with raw(self.ledger_dsn) as c:
            cc["incarnation"] = c.execute(f"SELECT {q}.receiptdb_incarnation(%s)::text AS id",
                                          (SCHEMA,)).fetchone()["id"]
            cc["started_before"] = c.execute("SELECT pg_postmaster_start_time()::text AS t").fetchone()["t"]
            self.m["erin_vector"] = vector_bytes(c, self.m["subjects"]["erin"]["vec"]).hex()
        self.detach()

        def stop_copy_start():
            t = time.monotonic()
            st.stop("ledger")  # SIGINT: a fast shutdown, its shutdown checkpoint writing the unlogged tables out
            cc["stop_seconds"] = round(time.monotonic() - t, 2)
            t = time.monotonic()
            st.sidecar(f"rm -rf {CLEAN_COPY} && cp -a /ledger/pgdata {CLEAN_COPY}",
                       mounts=(f"{st.data('ledger')}:/ledger:ro",))
            cc["copy_seconds"] = round(time.monotonic() - t, 2)
            st.start("ledger", *LEDGER_ARGS, shm="4g")
        self.quiet_state("Tc", stop_copy_start)
        self.m["controls"]["cleancopy"] = st.scan_bytes(
            CLEAN_COPY, {**self.needles(), "erin_vector": bytes.fromhex(self.m["erin_vector"])})
        self.attach()
        self.progress(f"clean-stop copy at Tc: {cc}; its files: {self.m['controls']['cleancopy']}")

    def needles(self) -> dict:
        return {"bob_vector": bytes.fromhex(self.m["bob_vector"]), "payload": b"m509-payload-bob",
                "uri": uri_of("bob").encode()}

    def bob_vector_text(self) -> str:
        """Bob's vector as a dump's COPY text holds it: every component, as pgvector prints them."""
        with raw(self.ledger_dsn) as c:
            return ",".join(vector_window(c, self.m["subjects"]["bob"]["vec"]))

    def t1(self) -> None:
        if "T1" in self.m["states"]:
            raise RunInvalid("phase t1 already ran")
        self.erase("bob")
        self.subject("frank")
        self.m["events"] = {"t1": fillers(self.led, "t1", FILLER["t1"])}
        if self.wal_chunks:  # the 1M run: a history worth replaying between the base backup and the PITR target
            self.m["wal_chunks"] = self.timed("load_wal_chunks", load_background, self.led, self.wal_chunks,
                                              _embedder().model, 0, "t1w", embeddings=False)
        self.answer("alice", "T1")
        self.catch_up("1")

        def mark():
            with raw(self.ledger_dsn) as c:
                lsn = c.execute("SELECT pg_create_restore_point('m509_t1')::text AS l").fetchone()["l"]
                at = c.execute("SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US') "
                               "|| '+00' AS t").fetchone()["t"]
            return {"name": "m509_t1", "lsn": lsn, "time": at}
        self.m["targets"] = self.quiet_state("T1", mark)
        time.sleep(0.05)  # the first t2 commit is after the time target

    def crash(self) -> None:
        """A crash restart inside the history, between t1 and t2 (Fable's read of PR-C): SIGKILL of the ledger's
        postmaster, then a restart (crash recovery: the unlogged tables empty, so with PR-C the ledger forks its feed).
        The restores to T1 then cross a history in which IDs were handed out after a crash. Before erin: re-enabling
        crypto here (the rebuild) is safe."""
        with raw(self.ledger_dsn) as c:
            before = state(c)["max_event_id"]
        self.detach()
        self.stack.docker("kill", "-s", "SIGKILL", self.stack.name("ledger"))
        self.stack.docker("wait", self.stack.name("ledger"), check=False, timeout=60)
        t = time.monotonic()
        at_us = db_clock_us(self.stack)
        self.stack.docker("start", self.stack.name("ledger"))
        self.stack.wait_ready("ledger")
        self.m["timings"]["crash_restart_seconds"] = round(time.monotonic() - t, 2)
        with raw(self.ledger_dsn) as c:
            vectors = c.execute(f"SELECT count(*) AS n FROM {rc.quote_ident(SCHEMA)}.vectors").fetchone()["n"]
        self.attach()  # enable(): the rebuild of the emptied sealed copy
        self.led.put_source("m509 after the crash", "filler://crash/0", BASE)
        with raw(self.ledger_dsn) as c:
            first = c.execute(f"SELECT min(id) AS m FROM {rc.quote_ident(SCHEMA)}.events WHERE id > %s",
                              (before,)).fetchone()["m"]
        self.m["crash"] = {"max_before": before, "first_after": first, "gap": first - before, "at_us": at_us,
                           "vectors_after_crash": vectors}

    def t2(self) -> None:
        self.crash()
        # The first transaction after the time target that commits is carol's erasure: P-time stops before its commit,
        # but the sequence values it (and the crash restart before it) logged replay, so P-time's sequences may resume
        # up to the value logged after it (`last_value + log_cnt`), not 32 past T1 (sequence_range's extra draws).
        self.erase("carol")
        with raw(self.ledger_dsn) as c:
            logged = {k: c.execute(f"SELECT last_value + log_cnt AS v FROM {v['sequence']}").fetchone()["v"]
                      for k, v in sequences(c).items()}
        t1 = self.m["states"]["T1"]
        self.m["post_target_draws"] = max(0, logged["events.id"] - t1["max_event_id"] - rc.SEQ_CACHE,
                                          logged["status_history.seq"] - t1["max_status_seq"] - rc.SEQ_CACHE)
        self.m["events"]["t2"] = fillers(self.led, "t2", FILLER["t2"])
        self.answer("alice", "T2")
        self.catch_up("2")
        if self.with_cleancopy:
            self.clean_copy()
        # Erin, with the key store down. Before main's keystore-erase change the erasure committed with her destruction
        # pending; since, it refuses with nothing erased (KeyStoreUnavailableError: "retry shortly"), and the retry with
        # the key store back destroys her key. Either is recorded; the cells' expectations follow (`erin_refused`).
        from receiptdb.ledger import KeyStoreUnavailableError
        self.stack.stop("keys")
        t = time.monotonic()
        try:
            cert = self.erase("erin")
            refused = False
        except KeyStoreUnavailableError:
            refused = True
        self.m["timings"]["erase_keystore_down"] = round(time.monotonic() - t, 2)
        self.stack.start("keys")
        self.m["erin_refused"] = refused
        if refused:
            self.progress("erin's erasure with the key store down: refused, nothing erased; retried with it back")
            cert = self.erase("erin")
        self.m["erin_key_destroyed"] = cert["scope"].get("key_destroyed")
        codec = self.led.codec
        rows = {n: codec.key_row(SUBJ[n]) for n in ("bob", "carol", "erin")}
        pending = {r["key_row"] for r in pending_destructions(self.led)}
        self.detach()  # nothing touches the live ledger's codec again
        with raw(self.keys_dsn) as k:
            wrapped = {n: k.execute(f"SELECT bool_or(wrapped IS NOT NULL) AS w FROM {rc.quote_ident(SCHEMA)}.ee_subject_keys "
                                    "WHERE subject_hash = %s", (row,)).fetchone()["w"] for n, row in rows.items()}
        pre = {"erin_pending": rows["erin"] in pending, "erin_wrapped": wrapped["erin"],
               "bob_wrapped": wrapped["bob"], "carol_wrapped": wrapped["carol"]}
        self.m["preconditions"] = pre
        want = {"erin_pending": not refused, "erin_wrapped": not refused, "bob_wrapped": False, "carol_wrapped": False}
        if pre != want:
            raise RunInvalid(f"erin's key isn't as the cells need ({'destroyed' if refused else 'pending'}): {pre}")
        with raw(self.ledger_dsn) as c:
            self.m["states"]["T2"] = state(c)
        points = [k for k in rc.POINTS if k in self.m["states"]]
        if not rc.distinct_states(*(self.m["states"][k] for k in points)):
            raise RunInvalid(f"{', '.join(points)} don't differ")
        self.m["archive"] = self.stack.wait_archived()
        if self.with_standby:
            self.failover()  # stops the ledger
        else:
            self.stack.stop("ledger")
        self.m["controls"]["archive"] = self.stack.scan_bytes("/m509/archive", self.needles())
        # The key stores the cells start from, frozen.
        st = self.stack
        st.create_db("keys", KEY_TEMPLATES["live"], template="keys")
        st.restore_into("keys", KEY_TEMPLATES["t0"], self.m["dumps"]["keys_T0"]["path"])
        st.restore_into("keys", KEY_TEMPLATES["pre"], self.m["dumps"]["K_pre"]["path"])


# ---------------------------------------------------------------------------------------------------------- a cell

def prepare_cell(stack: Stack, m: dict, cell: rc.Cell) -> tuple[str, dict]:
    """The cell's restored ledger (fresh) and key store (from its template); the ledger's DSN and the timings."""
    t: dict = {}
    if cell.restore in ("S", "C"):  # the promoted standby's own files, or the clean-stop copy's, put in place
        r = stack.restore_physical("standby" if cell.restore == "S" else "cleancopy", None,
                                   source=STANDBY_COPY if cell.restore == "S" else CLEAN_COPY)
        t.update(copy_seconds=r["copy_seconds"], ready_seconds=r["ready_seconds"])
        t["facts"] = r["facts"]
        db = "receipt"
    elif cell.restore in ("D", "DU", "F"):
        dump = m["dumps"]["DU" if cell.restore == "DU" else "D"]["path"]
        r = stack.restore_dump(dump, "cell")
        t["pg_restore_seconds"] = r["restore_seconds"]
        db = "cell"
    else:
        kind = RESTORE_TARGET.get(cell.restore, "B")
        target = None if cell.restore == "B" else ({} if kind is None else {kind: m["targets"][kind]})
        r = stack.restore_physical("T0", target)
        t.update(copy_seconds=r["copy_seconds"], ready_seconds=r["ready_seconds"])
        t["facts"] = r["facts"]
        db = "receipt"
    stack.create_db("keys", "cell_keys", template=KEY_TEMPLATES[cell.keys])
    return stack.dsn("r", db), t


def run_cell(stack: Stack, run: Path, manifest: Path, cell: rc.Cell, progress, timeout: float = 1800) -> dict:
    m = json.loads(manifest.read_text())
    out = run / "cells" / cell.id
    out.mkdir(parents=True, exist_ok=True)
    t0 = time.monotonic()
    restore_us = db_clock_us(stack)
    dsn, prep = prepare_cell(stack, m, cell)
    keys_dsn = stack.dsn("keys", "cell_keys")
    env = {**os.environ, "RECEIPTDB_DSN": dsn, "RECEIPTDB_KEYSTORE_DSN": keys_dsn, "RECEIPTDB_SCHEMA": SCHEMA,
           "PYTHONPATH": os.pathsep.join([str(ROOT), str(ROOT / "ee"), os.environ.get("PYTHONPATH", "")])}
    env.pop("RECEIPTDB_LICENSE", None)  # the subprocess issues its own
    argv = [sys.executable, "-m", "bench.restore", "verify", "--cell", cell.restore, "--keys", cell.keys,
            "--manifest", str(manifest), "--ledger-dsn", dsn, "--keys-dsn", keys_dsn, "--out", str(out),
            "--port-base", str(stack.port_base), "--restore-us", str(restore_us)]
    r = subprocess.run(argv, capture_output=True, text=True, env=env, cwd=ROOT, timeout=timeout)
    (out / "verify.stdout").write_text(r.stdout)
    (out / "verify.stderr").write_text(r.stderr)
    if r.returncode != 0 or not (out / "verify.json").exists():
        progress(f"{cell.id}: verify failed ({r.returncode}): {r.stderr.strip()[-600:]}")
        return {"target": rc.TARGET[cell.restore], "error": r.stderr.strip()[-2000:], "verdicts": {"verify": "finding"}}
    res = json.loads((out / "verify.json").read_text())
    res["timings"].update({k: v for k, v in prep.items() if k != "facts"})
    res["recovery_facts"] = prep.get("facts")
    if cell.restore in ("D", "DU"):  # the restored files after a clean stop: does bob's vector sit there?
        with raw(stack.dsn("r", "cell")) as c:  # each relation's file, to attribute a match (heap, HNSW, other)
            rels = {r["path"]: f"{r['relname']} ({r['relkind']})" for r in c.execute(
                """SELECT c.relname, c.relkind::text AS relkind, pg_relation_filepath(c.oid) AS path FROM pg_class c
                   JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname IN (%s, 'pg_toast')
                   AND pg_relation_filepath(c.oid) IS NOT NULL""", (SCHEMA,))}
        stack.stop("r")
        where: dict = {}
        res["files"] = stack.scan_bytes("/r/pgdata", {"bob_vector": bytes.fromhex(m["bob_vector"])}, where=where)

        def owner(name: str) -> str:
            base = name.removeprefix("./")
            stem = base.split(".")[0].split("_")[0] if "/" in base else base
            return rels.get(stem, "other")
        res["files"]["where"] = {f: owner(f) for f in where.get("bob_vector", [])}
        res["observed"]["bob_vector_in_files"] = res["files"]["bob_vector"] > 0
    res["timings"]["cell_seconds"] = round(time.monotonic() - t0, 2)
    prs = res["prs"]
    kw = {"pr_b": prs["pr_b"], "pr_c": prs["pr_c"], "feed_start": prs.get("feed_start", False),
          "erin_refused": m.get("erin_refused", False),
          "watermark": watermark_present(),
          "post_target_draws": m.get("post_target_draws", 0) if cell.restore == "P-time" else 0,
          # Fable's S3: a fork whose clock was behind the restored IDs is a warning only, not also a sequence finding
          "fork_floor_offset": 0 if res["notes"].get("clock_behind") else
          restore_us - (res["notes"]["feed"]["restored_max"] or 0)}
    res["verdicts"] = rc.judge(cell, res["observed"], **kw)
    if res["notes"].get("clock_behind"):
        res["verdicts"]["clock_behind"] = "warning"
    res["expected"] = rc.expected(cell, **kw)
    res["target"] = rc.TARGET[cell.restore]
    (out / "cell.json").write_text(json.dumps(res, indent=2, default=str) + "\n")
    return res


def _until_served(c, auth: dict, body: dict, limit: float) -> tuple[float, list[int]]:
    """Searches through the app until one answers 200 or `limit` seconds pass; the seconds and every answer."""
    start, codes = time.monotonic(), []
    while time.monotonic() - start < limit:
        codes.append(c.post("/v1/search", headers=auth, json=body).status_code)
        if codes[-1] == 200:
            break
        time.sleep(0.5)
    return round(time.monotonic() - start, 2), codes


def failover_cell(stack: Stack, m: dict, out: Path, progress, wait: float = 60, serve: float = 120) -> dict:
    """The standby cell's server (`S-server`): the old primary (the live ledger as it stopped at T2, archiving off)
    serves an in-process app through a VIP (`CutProxy` on the port base + 3, `bench/faults/proxy.py`) over a copy of the
    live key store; the promoted standby's kept files go on the restore instance; then the primary is stopped and the
    VIP moved to the standby with its live connections reset (`failover.py`'s repoint). `vectors_ready` polled on a
    connection of its own, no search, for `wait` s; then searches until one answers, three retractions through the
    API, `GET /v1/events?after=c2`; the standby's incarnation marker against the primary's."""
    import logging

    from fastapi.testclient import TestClient

    from bench.faults.proxy import CutProxy
    from receiptdb.server import create_app
    stack.create_db("keys", "cell_keys", template=KEY_TEMPLATES["live"])
    os.environ["RECEIPTDB_KEYSTORE_DSN"] = stack.dsn("keys", "cell_keys")
    os.environ["RECEIPTDB_AUTO_INDEX"] = "off"  # the restore's own timings: no background index build (GH-14's default)
    t: dict = {}
    r = stack.restore_physical("standby", None, source=STANDBY_COPY)
    t.update(standby_copy_seconds=r["copy_seconds"], standby_ready_seconds=r["ready_seconds"])
    stack.start("ledger", "-c", "archive_mode=off", work_ro=True)
    q = rc.quote_ident(SCHEMA)
    with raw(stack.dsn("ledger")) as conn:
        old = conn.execute(f"SELECT id::text AS id FROM {q}.incarnation").fetchone()
    obs: dict = {}
    notes: dict = {"primary_incarnation": old["id"] if old else None}
    auth = {"Authorization": "Bearer m509"}
    emb = _embedder()
    body = {"vector": emb.embed("laptop broken"), "model": emb.model}
    warned: list[str] = []

    class Catch(logging.Handler):
        def emit(self, record):
            warned.append(record.getMessage())
    catch = Catch(logging.WARNING)
    logging.getLogger("receiptdb.incarnation").addHandler(catch)
    vip = CutProxy(stack.ports["vip"], ("127.0.0.1", stack.ports["ledger"]))
    rdsn = stack.dsn("r")
    try:
        with TestClient(create_app(stack.dsn("vip"), SCHEMA, api_key="m509")) as c:
            t["primary_serving_seconds"], _ = _until_served(c, auth, body, 60)
            stack.stop("ledger")  # the primary goes
            notes["vip_sockets_reset"] = vip.repoint(("127.0.0.1", stack.ports["r"]), cut=True)
            start, ready = time.monotonic(), False
            while time.monotonic() - start < wait:
                with raw(rdsn) as conn:
                    if conn.execute(f"SELECT 1 FROM {q}.vectors_ready").fetchone():
                        ready = True
                        break
                time.sleep(1)
            obs["ready_without_search"] = ready
            t["ready_poll_seconds"] = round(time.monotonic() - start, 1)
            t["time_to_ready_seconds"], codes = _until_served(c, auth, body, serve)
            obs["first_search"], obs["ready_after_search"] = codes[0], codes[-1] == 200
            t["searches_until_ready"] = len(codes)
            obs["retractions"] = [c.post("/v1/retract", headers=auth, json={
                "uri": f"filler://t1/{i}", "reason": "m509: retracted through the API after the failover"}).status_code
                for i in range(3)]
            c2 = m["consumer"]["c2"]
            events = c.get("/v1/events", headers=auth, params={"after": c2, "ops": "all", "limit": 1000}).json()["events"]
    finally:
        vip.close()
        logging.getLogger("receiptdb.incarnation").removeHandler(catch)
    with raw(rdsn) as conn:
        new_marker = conn.execute(f"SELECT id::text AS id FROM {q}.incarnation").fetchone()
        first_id = conn.execute(f"SELECT min(id) AS m FROM {q}.events").fetchone()["m"]
        new = [x["id"] for x in conn.execute(f"SELECT id FROM {q}.events WHERE id > %s",
                                             (m["states"]["T2"]["max_event_id"],))]
        row = conn.execute(f"SELECT value FROM {q}.settings WHERE key = 'feed_forks'").fetchone()
    notes["standby_incarnation"] = new_marker["id"] if new_marker else None
    obs["incarnation_changed"] = bool(old and new_marker and old["id"] != new_marker["id"])
    notes["watch_warned"] = any("new incarnation" in w for w in warned)
    forks = [f for f in (json.loads(row["value"]) if row and row["value"] else []) if isinstance(f, dict)]
    floor = max((f.get("floor") or 0 for f in forks), default=None)
    # The standby kept the whole history: a cursor it holds resumes after itself (the events after c2, erin's erasure
    # among them, come first); from the feed's first event or the fork's floor would mean the cursor was lost
    obs["events_after_c2"] = ("from_start" if events and events[0]["id"] == first_id else
                              "after_cursor" if events and events[0]["id"] > c2 and
                              (floor is None or events[0]["id"] < floor) else
                              "from_fork" if events else "none")
    seen_max = max(int(k) for k in m["consumer"]["seen"])
    obs["api_id_reuse"] = bool(new) and min(new) <= seen_max
    res = {"target": "T2", "observed": obs, "timings": t,
           "notes": {**notes, "events_returned": len(events), "first_event": events[0]["id"] if events else None,
                     "fork_floor": floor, "new_ids": new[:20], "search_codes": codes}}
    (out / "cells").mkdir(exist_ok=True)
    (out / "cells" / "S-server.json").write_text(json.dumps(res, indent=2, default=str) + "\n")
    return res


def cleancopy_server_cell(stack: Stack, m: dict, out: Path, progress, wait: float = 60, serve: float = 120) -> dict:
    """The clean-stop copy's server (`C-server`): the live ledger at its end (archiving off; erin erased, her vector
    gone) serves an in-process app over a copy of the live key store; then PostgreSQL is stopped, the clean-stop copy
    (`CLEAN_COPY`, taken before erin's erasure) put in its data directory and started on the same port, under the
    running app, as an operator restores a file copy or snapshot. The copy keeps the incarnation marker, so only
    PostgreSQL's start time differs (GC-4). Polled on a connection of its own, no search, for `wait` s: until
    `vectors_ready` holds a row and erin's vector is in neither `vectors` nor `vector_store` (the copy had both: the
    start's check rebuilt it). Then searches until one answers, erin's chunk not among the results; the marker and the
    start time against the live ledger's."""
    import logging

    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    stack.create_db("keys", "cell_keys", template=KEY_TEMPLATES["live"])
    os.environ["RECEIPTDB_KEYSTORE_DSN"] = stack.dsn("keys", "cell_keys")
    os.environ["RECEIPTDB_AUTO_INDEX"] = "off"  # the restore's own timings: no background index build (GH-14's default)
    stack.start("ledger", "-c", "archive_mode=off", work_ro=True)
    dsn, q = stack.dsn("ledger"), rc.quote_ident(SCHEMA)
    erin = m["subjects"]["erin"]
    marker = f"SELECT (SELECT id::text FROM {q}.incarnation LIMIT 1) AS id, pg_postmaster_start_time()::text AS up"
    with raw(dsn) as conn:
        live = conn.execute(marker).fetchone()
        live_top = conn.execute(f"SELECT coalesce(max(id), 0) AS m FROM {q}.events").fetchone()["m"]
    obs: dict = {}
    t: dict = {}
    notes: dict = {"live_incarnation": live["id"], "live_started": live["up"],
                   "copy_incarnation": m["cleancopy"]["incarnation"]}
    auth = {"Authorization": "Bearer m509"}
    emb = _embedder()
    body = {"vector": emb.embed("laptop broken"), "model": emb.model, "k": 20}
    warned: list[str] = []

    class Catch(logging.Handler):
        def emit(self, record):
            warned.append(record.getMessage())
    catch = Catch(logging.WARNING)
    logging.getLogger("receiptdb.incarnation").addHandler(catch)

    def erin_where(conn) -> dict:
        return {t: conn.execute(f"SELECT 1 FROM {q}.{t} WHERE id = %s", (erin["vec"],)).fetchone() is not None
                for t in ("vectors", "vector_store")}
    try:
        with TestClient(create_app(dsn, SCHEMA, api_key="m509")) as c:
            t["live_serving_seconds"], _ = _until_served(c, auth, body, 60)
            r = stack.restore_physical("cleancopy", None, role="ledger", source=CLEAN_COPY)
            t.update(swap_copy_seconds=r["copy_seconds"], swap_ready_seconds=r["ready_seconds"])
            with raw(dsn) as conn:  # racy by design (the watch may already have acted): a note, not a verdict
                notes["erin_at_start"] = erin_where(conn)
            start, ready = time.monotonic(), False
            while time.monotonic() - start < wait:
                with raw(dsn) as conn:
                    if conn.execute(f"SELECT 1 FROM {q}.vectors_ready").fetchone() and \
                            not any(erin_where(conn).values()):
                        ready = True
                        break
                time.sleep(1)
            obs["ready_without_search"] = ready
            t["ready_poll_seconds"] = round(time.monotonic() - start, 1)
            t["time_to_ready_seconds"], codes = _until_served(c, auth, body, serve)
            obs["first_search"], obs["ready_after_search"] = codes[0], codes[-1] == 200
            t["searches_until_ready"] = len(codes)
            hits = c.post("/v1/search", headers=auth, json=body).json() if codes[-1] == 200 else {}
    finally:
        logging.getLogger("receiptdb.incarnation").removeHandler(catch)
    with raw(dsn) as conn:
        now = conn.execute(marker).fetchone()
        where = erin_where(conn)
        # What the copy wrote under the server (the rebuild's event, the fork's): no ID the live ledger handed out
        # after the copy, which a consumer of the live feed may hold
        wrote = [dict(r) for r in conn.execute(f"SELECT id, op FROM {q}.events WHERE id > %s ORDER BY id LIMIT 5",
                                               (m["states"]["Tc"]["max_event_id"],))]
    obs["ids_past_lost_history"] = bool(wrote) and wrote[0]["id"] > live_top
    notes.update(lost_history_ids=[m["states"]["Tc"]["max_event_id"], live_top], first_new_events=wrote)
    stack.stop("ledger")  # as S-server leaves it: the next cell (13-API) starts it on the same files
    found = json.dumps(hits, default=str)
    obs["erased_since_copy_served"] = any(where.values()) or erin["chunk"] in found or erin["vec"] in found
    obs["incarnation_changed"] = now["id"] != live["id"]
    obs["restart_noticed"] = any("has started again" in w for w in warned)
    notes.update(copy_started=now["up"], incarnation=now["id"], erin_after=where, search_codes=codes,
                 warnings=[w[:160] for w in warned])
    res = {"target": "Tc", "observed": obs, "timings": t, "notes": notes}
    (out / "cells").mkdir(exist_ok=True)
    (out / "cells" / "C-server.json").write_text(json.dumps(res, indent=2, default=str) + "\n")
    return res


def api_cell(stack: Stack, m: dict, out: Path, progress, wait: float = 60, serve: float = 120) -> dict:
    """Cell 13: the API in place. The live ledger (its end, archiving off) serves an in-process app over a copy of the
    live key store (never the live one: the app's start completes erin's pending destruction); then the ledger is
    stopped and P-name restored into its volume and started on the same port, under the running app. `vectors_ready`
    polled 60 s on a connection of its own, no search; then one search (its status), searches until one answers
    (the time to ready), three retractions through the API, and `GET /v1/events?after=c2`. At 1M the rebuild takes
    minutes, not seconds: `wait` (the poll, when PR-B is present: it rebuilds without a search) and `serve` (searches
    until one answers) are the run's rebuild cap there."""
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    stack.create_db("keys", "cell_keys", template=KEY_TEMPLATES["live"])
    os.environ["RECEIPTDB_KEYSTORE_DSN"] = stack.dsn("keys", "cell_keys")
    os.environ["RECEIPTDB_AUTO_INDEX"] = "off"  # the restore's own timings: no background index build (GH-14's default)
    stack.start("ledger", "-c", "archive_mode=off", work_ro=True)
    dsn, q = stack.dsn("ledger"), rc.quote_ident(SCHEMA)
    obs: dict = {}
    t: dict = {}
    auth = {"Authorization": "Bearer m509"}
    emb = _embedder()
    body = {"vector": emb.embed("laptop broken"), "model": emb.model}

    def until_served(c, limit: float) -> tuple[float, list[int]]:
        return _until_served(c, auth, body, limit)

    with TestClient(create_app(dsn, SCHEMA, api_key="m509")) as c:
        t["live_serving_seconds"], _ = until_served(c, 60)
        r = stack.restore_physical("T0", {"name": m["targets"]["name"]}, role="ledger")
        t.update(swap_copy_seconds=r["copy_seconds"], swap_ready_seconds=r["ready_seconds"])
        start, ready = time.monotonic(), False
        while time.monotonic() - start < wait:
            with raw(dsn) as conn:
                if conn.execute(f"SELECT 1 FROM {q}.vectors_ready").fetchone():
                    ready = True
                    break
            time.sleep(1)
        obs["ready_without_search"] = ready
        t["ready_poll_seconds"] = round(time.monotonic() - start, 1)
        t["time_to_ready_seconds"], codes = until_served(c, serve)
        obs["first_search"], obs["ready_after_search"] = codes[0], codes[-1] == 200
        t["searches_until_ready"] = len(codes)
        obs["retractions"] = [c.post("/v1/retract", headers=auth, json={
            "uri": f"filler://t1/{i}", "reason": "m509: retracted through the API after the restore"}).status_code
            for i in range(3)]
        c2 = m["consumer"]["c2"]
        events = c.get("/v1/events", headers=auth, params={"after": c2, "ops": "all", "limit": 1000}).json()["events"]
    with raw(dsn) as conn:
        first_id = conn.execute(f"SELECT min(id) AS m FROM {q}.events").fetchone()["m"]
        new = [x["id"] for x in conn.execute(f"SELECT id FROM {q}.events WHERE id > %s",
                                             (m["states"]["T1"]["max_event_id"],))]
        row = conn.execute(f"SELECT value FROM {q}.settings WHERE key = 'feed_forks'").fetchone()
    # The restored database's own fork (PR-C), recorded with its floor: checked before `after_cursor`, since c2 itself
    # is a clock-based ID when the live history forked at its crash, so the fork's IDs are above c2 too
    forks = [f for f in (json.loads(row["value"]) if row and row["value"] else []) if isinstance(f, dict)]
    floor = max((f.get("floor") or 0 for f in forks), default=None)
    obs["events_after_c2"] = ("from_start" if events and events[0]["id"] == first_id else
                              "from_fork" if events and floor is not None and events[0]["id"] >= floor else
                              "after_cursor" if events and events[0]["id"] > c2 else "from_fork" if events else "none")
    seen_max = max(int(k) for k in m["consumer"]["seen"])
    obs["api_id_reuse"] = bool(new) and min(new) <= seen_max
    res = {"target": "T1", "observed": obs, "timings": t, "notes": {"events_returned": len(events),
                                                                     "first_event": events[0]["id"] if events else None,
                                                                     "new_ids": new[:20], "search_codes": codes}}
    (out / "cells").mkdir(exist_ok=True)
    (out / "cells" / "13-API.json").write_text(json.dumps(res, indent=2, default=str) + "\n")
    return res


def verify(a) -> int:
    """One cell's checks, in this (fresh) process."""
    import psycopg

    from receiptdb import Ledger, Policy, VectorsUnavailableError
    from receiptdb import cli as core_cli
    from receiptdb_ee import cli as ee_cli
    from receiptdb_ee import crypto

    out = Path(a.out)
    m = json.loads(Path(a.manifest).read_text())
    cell = rc.Cell(a.cell, a.keys)
    stack = Stack(port_base=a.port_base)
    for d in (a.ledger_dsn, a.keys_dsn):  # never a database outside the stack's ports
        stack.check_port(int(psycopg.conninfo.conninfo_to_dict(d).get("port") or 0))
    licensed(*FEATURES)
    obs: dict = {}
    timings: dict = {}
    notes: dict = {}
    subjects = m["subjects"]
    emb = _embedder()
    base_args = ["--dsn", a.ledger_dsn, "--schema", SCHEMA]

    def run_cli(main, name: str, *args: str) -> dict:
        r = cli(main, [*base_args, *args])
        (out / f"{name}.out").write_text(f"exit {r['code']}\n{r['stdout']}\n--- stderr\n{r['stderr']}")
        return r

    # 1. Fingerprints before anything attaches; the manual fork (F) before any write.
    t = time.monotonic()
    with raw(a.ledger_dsn) as c:
        st = state(c)
        seqs = sequences(c)
        prs = pr_presence(c)
        if cell.restore == "F":
            seq = seqs["events.id"]["sequence"]
            c.execute(f"SELECT setval(%s, greatest((SELECT last_value FROM {seq}), "
                      f"(SELECT coalesce(max(id), 0) FROM {rc.quote_ident(SCHEMA)}.events)) + %s)", (seq, rc.FORK_GAP))
    timings["fingerprint_seconds"] = round(time.monotonic() - t, 2)
    matches = [k for k in rc.POINTS if k in m["states"] and not rc.diff_states(st, m["states"][k])]
    obs["target"] = matches[0] if len(matches) == 1 else "none"
    notes["diff_from_target"] = rc.diff_states(st, m["states"][rc.TARGET[cell.restore]])[:20]
    notes["sequences_restored"] = seqs
    restored_max, restored_status, restored_chain = st["max_event_id"], st["max_status_seq"], st.get("chain_seq") or 0
    with raw(a.ledger_dsn) as c:
        restored_ids = [r["id"] for r in c.execute(f"SELECT id FROM {rc.quote_ident(SCHEMA)}.events")]
    floor_us = a.restore_us or None

    # 2. The sealed copy before the rebuild, through a codec without enable().
    led = Ledger.connect(a.ledger_dsn, SCHEMA)
    codec = crypto.SubjectKeyCodec(led.conn, crypto.master_key_from_env(), crypto.KeyStore(a.keys_dsn))
    led.codec, led.hasher = codec, codec.hasher
    vstate = led.vectors_state()
    nvec = led.conn.execute("SELECT count(*) AS n FROM vectors").fetchone()["n"]
    bob_vec = subjects["bob"]["vec"]
    bob_served = led.conn.execute("SELECT 1 FROM vectors WHERE id = %s", (bob_vec,)).fetchone() is not None
    try:
        led.search("laptop broken", emb, Policy(), k=5)
        search = "served"
    except VectorsUnavailableError:
        search = "unavailable"
    notes["before_rebuild"] = {"vectors_state": vstate, "vectors": nvec, "search": search}
    obs["vectors_before_rebuild"] = ("empty" if nvec == 0 and vstate == "rebuilding" and search == "unavailable" else
                                     "restored" if nvec > 0 and search == "served" else
                                     "withheld" if nvec > 0 and vstate == "checking" and search == "unavailable" else
                                     f"{vstate}/{nvec}/{search}")
    obs["plaintext_vector_served"] = bob_served and search == "served"
    in_store = lambda: {n: led.conn.execute("SELECT 1 FROM vector_store WHERE id = %s", (s["vec"],)).fetchone()  # noqa: E731
                        is not None for n, s in subjects.items()}
    store_before = in_store()
    codec.keystore.close()
    led.close()

    # 3. The rebuild (enable: pending key destructions first, then the sealed copy), timed.
    led = Ledger.connect(a.ledger_dsn, SCHEMA)
    ks = crypto.KeyStore(a.keys_dsn)
    t = time.monotonic()
    crypto.enable(led, keystore=ks, seal_vectors=True)
    timings["enable_rebuild_seconds"] = round(time.monotonic() - t, 2)
    nvec_after = led.conn.execute("SELECT count(*) AS n FROM vectors").fetchone()["n"]
    timings["vectors_rebuilt"] = nvec_after
    store_after = in_store()
    obs["gone"] = sorted(n for n in subjects if store_before[n] and not store_after[n])
    with raw(a.keys_dsn) as k:
        wrapped = k.execute(f"SELECT bool_or(wrapped IS NOT NULL) AS w FROM {rc.quote_ident(SCHEMA)}.ee_subject_keys "
                            "WHERE subject_hash = %s", (ks_row := led.codec.key_row(SUBJ["erin"]),)).fetchone()["w"]
    obs["erin_key_destroyed"] = wrapped is False
    obs["pending_destructions"] = len(pending_destructions(led))
    notes["erin_key_row"] = ks_row
    if cell.restore == "C" and not prs.get("feed_start"):  # before 0036: the copy kept the feed's marker, forked by hand
        r = run_cli(core_cli.main, "feed-fork", "feed", "fork", "--json")
        obs["feed_fork"] = r["code"]
        notes["feed_fork"] = json.loads(r["stdout"]) if r["code"] == 0 else r["stderr"][-600:]

    # 4. Readability per subject in the ledger, and its vector.
    def payload(rid: str):
        try:
            return led.get(rid)["payload"]
        except Exception as e:  # noqa: BLE001 - an erased record may not be served at all: not readable
            return f"[{type(e).__name__}]"

    def readability() -> tuple[dict, dict, dict]:
        present = {n: s for n, s in subjects.items()
                   if led.conn.execute("SELECT 1 FROM records WHERE id = %s", (s["source"],)).fetchone()}
        readable = {n: payload(s["source"]) == s["text"] for n, s in sorted(present.items())}
        kept = {n: led.conn.execute("SELECT 1 FROM vectors WHERE id = %s", (s["vec"],)).fetchone() is not None
                for n, s in sorted(present.items())}
        uris = {n: led.conn.execute("SELECT uri FROM records WHERE id = %s", (s["source"],)).fetchone()["uri"] == s["uri"]
                for n, s in sorted(present.items())}
        return readable, kept, uris
    obs["readable"], obs["vectors_kept"], obs["uris"] = readability()

    # 5. verify-erasure per kept certificate, with its subject.
    def erasure_checks(certs: dict, tag: str) -> dict:
        codes = {}
        for n, c in certs.items():
            path = out / f"cert-{n}{tag}.json"
            path.write_text(json.dumps(c["certificate"], indent=2))
            codes[n] = run_cli(core_cli.main, f"verify-erasure-{n}{tag}", "verify-erasure", str(path),
                               "--subject", c["subject"], "--json")["code"]
        return codes
    obs["erasure_verify"] = erasure_checks(m["certs"], "")

    # 6. verify-receipt per saved receipt.
    def receipt_checks(tag: str) -> dict:
        codes = {}
        for name, rec in m["receipts"].items():
            if name not in ("alice-T0", "bob-T0", "alice-T1", "alice-T2"):
                continue
            path = out / f"receipt-{name}.json"
            path.write_text(json.dumps(rec))
            codes[name] = run_cli(core_cli.main, f"verify-receipt-{name}{tag}", "verify-receipt", str(path),
                                  "--json")["code"]
        return codes
    obs["receipts"] = receipt_checks("")

    # 7a. The chain, read-only: every anchor, then those up to the restored position.
    anchors = m["anchors"]
    kept, lost = rc.anchors_upto(anchors, restored_chain)
    (out / "anchors-all.jsonl").write_text("".join(json.dumps(x) + "\n" for x in anchors))
    (out / "anchors-kept.jsonl").write_text("".join(json.dumps(x) + "\n" for x in kept))
    pub = anchors[0]["signature"]["public_key"]
    r = run_cli(ee_cli.main, "verify-log-all", "verify-log", f"--public-key={pub}", "--read-only",
                "--anchors", str(out / "anchors-all.jsonl"))
    obs["anchors_all"] = rc.classify_log(r["stdout"], r["code"])
    r = run_cli(ee_cli.main, "verify-log-kept", "verify-log", f"--public-key={pub}", "--read-only",
                "--anchors", str(out / "anchors-kept.jsonl"))
    obs["anchors_filtered"] = rc.classify_log(r["stdout"], r["code"])
    notes["anchors"] = {"restored_chain_seq": restored_chain, "kept": [x["chain_seq"] for x in kept],
                        "lost": [x["chain_seq"] for x in lost]}

    # 8. The change feed: 5 new events, the consumer resumed from c2; then enough to pass c2's ID and the last lost
    # anchor's position (derived from the restored state), and the consumer resumed from c2 again.
    seen = {int(k): v for k, v in m["consumer"]["seen"].items()}
    c2 = m["consumer"]["c2"]
    t = time.monotonic()
    fillers(led, "after-a", FIRST_NEW)
    led.retract("filler://after-a/0", reason="m509: a status change after the restore")
    settle(led)
    new_ids = lambda: [x["id"] for x in led.conn.execute(  # noqa: E731
        "SELECT id FROM events WHERE id > %s ORDER BY id", (restored_max,))]
    delivered_a, _ = consume(led, c2)
    feed_a = rc.classify_feed(seen, delivered_a, new_ids(), restored_max, restored_ids, floor_us)
    # 9 (first round). The webhook's restored cursor: write up to the last ID of the batch the live history sent from
    # that cursor, then one round. Where IDs are reused, the batch's `webhook-id` (its cursor key and first and last IDs)
    # is the lost batch's, over other events: what a receiver de-duplicating by message ID drops.
    rec = Recorder()
    hook = webhook(rec)
    cursor = int(led.conn.execute("SELECT value FROM settings WHERE key = 'webhook_cursor'").fetchone()["value"])
    lost_batch = next((d for d in m["webhooks"] if d["events"] and d["events"][0]["id"] > cursor), None)
    top = lambda: led.conn.execute("SELECT coalesce(max(id), 0) AS m FROM events").fetchone()["m"]  # noqa: E731
    gap = lost_batch["events"][-1]["id"] - top() if lost_batch else 0
    if 0 < gap <= REACH_LIMIT:  # a fork (manual or PR-C) puts new IDs past the lost batch: nothing to align
        i = 0
        while top() < lost_batch["events"][-1]["id"] and i <= REACH_LIMIT:
            led.put_source(f"m509 aligned {i}", f"filler://aligned/{i}", BASE)
            i += 1
        settle(led)
        notes["webhook_aligned"] = {"cursor": cursor, "lost_batch": lost_batch["webhook_id"], "top": top()}
        with raw(a.ledger_dsn) as c:
            hook.round(c, force=True)
    # Enough new events to pass c2's ID (when the restore's IDs can reach it: not past a fork, where c2 may be ~1.8e15
    # after the live crash forked with PR-C) and the last lost anchor's position.
    reach = c2 - top()
    notes["c2_unreachable"] = reach > REACH_LIMIT
    need = max(reach if 0 < reach <= REACH_LIMIT else 0,
               max([x["chain_seq"] for x in lost], default=0) - restored_chain, 0) + 10
    notes["events_written_b"] = fillers(led, "after-b", need)
    settle(led)
    delivered_b, _ = consume(led, c2)
    ids = new_ids()
    feed_b = rc.classify_feed(seen, delivered_b, ids, restored_max, restored_ids, floor_us)
    timings["feed_seconds"] = round(time.monotonic() - t, 2)
    # 9. The webhook: the restored cursor's rounds through the recording sender, to the end of the feed.
    drain(hook, a.ledger_dsn)
    hooks = rc.classify_webhooks(m["webhooks"], rec.deliveries, ids, restored_max, restored_ids, floor_us)
    early = {}
    for tag in ("c0", "c1"):  # Fable's S5: a consumer that stopped earlier, its log cut to its cursor
        cur = m["consumer"][tag]
        cut = {i: v for i, v in seen.items() if i <= cur}
        got, _ = consume(led, cur)
        early[tag] = rc.classify_feed(cut, got, ids, restored_max, restored_ids, floor_us)
    notes["feed"] = {"a": feed_a, "b": feed_b, "webhooks": hooks, "c2": c2, "restored_max": restored_max, **early}
    obs["unseen_skipped"] = sum(x["unseen_skipped"] for x in (feed_a, feed_b, hooks, *early.values()))
    max_seen = max(seen) if seen else 0
    obs["id_reuse"] = bool(ids) and min(ids) <= max_seen
    obs["w4_holds"] = feed_a["w4_holds"] and feed_b["w4_holds"] and hooks["w4_holds"]
    obs["skips"] = feed_b["skipped"] > 0
    status_new = led.conn.execute("SELECT min(seq) AS s FROM status_history WHERE seq > %s",
                                  (restored_status or 0,)).fetchone()["s"]
    if cell.restore == "C":  # the live history's events after the copy (erin's erasure's) keep IDs nobody reuses
        obs["ids_past_lost_history"] = bool(ids) and min(ids) > m["states"]["T2"]["max_event_id"]
        notes["lost_history_ids"] = [m["states"]["Tc"]["max_event_id"], m["states"]["T2"]["max_event_id"]]
        notes["first_new_events"] = [dict(r) for r in led.conn.execute(
            "SELECT id, op FROM events WHERE id > %s ORDER BY id LIMIT 5", (restored_max,))]
    obs["sequences"] = {"events.id": (min(ids) - restored_max) if ids else None,
                        "status_history.seq": (status_new - (restored_status or 0)) if status_new else None}

    # 7b. The chain after the new writes (chaining first), then a new anchor.
    r = run_cli(ee_cli.main, "verify-log-after", "verify-log", f"--public-key={pub}",
                "--anchors", str(out / "anchors-all.jsonl"))
    obs["anchors_after_writes"] = rc.classify_log(r["stdout"], r["code"])
    obs["anchor_log"] = run_cli(ee_cli.main, "anchor-log", "anchor-log")["code"]

    # 11. Remediation: each live erasure the restore undid, run again from its kept subject; then 4 to 6 again.
    # Undone: its certificate no longer verifies against the restored ledger (step 5's exit 1), as an operator finds it.
    obs["remediated"] = sorted((n for n, code in obs["erasure_verify"].items() if code == 1), key=rc.LIVE_ERASED.index)
    again = {}
    for n in obs["remediated"]:
        # compact=True (VACUUM FULL of records, vectors and vector_store): a plain erasure deletes the rows and leaves
        # their bytes, and compact runs only when the erasure erases something (ledger.py `and ids`), so the first pass.
        cert = led.erase(subject=SUBJ[n], reason="m509: re-run after the restore", compact=True)
        again[n] = {"subject": SUBJ[n], "certificate": cert.to_dict()}
        notes.setdefault("compacted", {})[n] = getattr(cert, "compacted", None)
    obs["remediation_verify"] = erasure_checks(again, "-again")
    (obs["readable_after_remediation"], obs["vectors_kept_after_remediation"],
     obs["uris_after_remediation"]) = readability()
    obs["receipts_after_remediation"] = receipt_checks("-again")
    led.close()
    ks.close()

    # PR-C's record of its forks: one whose clock was behind the restored IDs is judged a warning, not a pass.
    with raw(a.ledger_dsn) as c:
        row = c.execute(f"SELECT value FROM {rc.quote_ident(SCHEMA)}.settings WHERE key = 'feed_forks'").fetchone()
    forks = json.loads(row["value"]) if row and row["value"] else []
    notes["feed_forks"] = forks
    notes["clock_behind"] = any(isinstance(f, dict) and f.get("clock_behind") for f in forks)
    res = {"cell": cell.id, "observed": obs, "notes": notes, "timings": timings, "prs": prs}
    (out / "verify.json").write_text(json.dumps(res, indent=2, default=str) + "\n")
    return 0


# ------------------------------------------------------------------------------------------------------------ run

def commit() -> str:
    r = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, cwd=ROOT)
    return r.stdout.strip() or "nogit"


def run(a) -> int:
    import shutil
    free = shutil.disk_usage(RUNS.parent if RUNS.exists() else ROOT).free / 1e9
    plan = rc.plan(a.scale, free_gb=free)
    big = a.scale == "1m"
    vectors = a.vectors if a.vectors is not None else SCALE_1M["vectors"] if big else 0
    wal_chunks = a.wal_chunks if a.wal_chunks is not None else SCALE_1M["wal_chunks"] if big else 0
    if a.cells:
        servers = ["13-API", "S-server", "C-server"]
        unknown = sorted(set(a.cells) - set(plan["cells"]) - set(servers))
        if unknown:
            raise SystemExit(f"--cells: {unknown} aren't in the {a.scale} plan's {plan['cells'] + servers}")
        if "13-API" not in a.cells:
            plan["checks"] = [c for c in plan["checks"] if c != "api"]
        plan["cells"] = [c for c in plan["cells"] if c in a.cells or (c == "Sxlive" and "S-server" in a.cells)
                         or (c == "Cxlive" and "C-server" in a.cells)]
    cap_s = plan["rebuild_cap_min"] * 60
    plan.update(vectors=vectors, wal_chunks=wal_chunks, index=a.index, pg_args=list(PG_1M) if big else [])
    name = run_name(f"{date.today().isoformat()}-{commit()}-restore-{a.scale}")
    out = RUNS / name
    out.mkdir(parents=True, exist_ok=True)
    progress_log = RUNS / f"{name}-progress.log"

    def progress(msg: str) -> None:
        line = f"{datetime.now(timezone.utc).isoformat(timespec='seconds')} {msg}"
        print(line, flush=True)
        with progress_log.open("a") as f:
            f.write(line + "\n")

    licensed(*FEATURES)
    from receiptdb_ee.signing import keygen
    os.environ["RECEIPTDB_SIGNING_KEY"] = str(out / "signing.pem")
    keygen(out / "signing.pem")
    os.environ["RECEIPTDB_MASTER_KEY"] = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()
    os.environ["RECEIPTDB_SEAL_VECTORS"] = "on"
    # The cells' apps and verify processes get the stack's DSNs as arguments: a database or a pooler mode the caller's
    # shell names (a suite's RECEIPTDB_DSN and RECEIPTDB_DIRECT_DSN) is never this run's, and a direct DSN left in
    # place stopped `S-server`'s app at its start ("RECEIPTDB_DIRECT_DSN reaches a different database")
    for var in ("RECEIPTDB_DSN", "RECEIPTDB_DIRECT_DSN", "RECEIPTDB_POOLER"):  # not `name`: the run's, below
        os.environ.pop(var, None)
    os.environ.setdefault("RECEIPTDB_LOG_LEVEL", "warning")
    stack = Stack(a.prefix, a.port_base, a.image, log=out / "commands.log", pg_args=PG_1M if big else (),
                  shm="8g" if big else None, timeout=max(1800, cap_s) if big else 1800)
    results: dict = {"run": name, "scale": a.scale, "plan": plan, "image": None, "cells": {}, "timings": {}}
    t_run = time.monotonic()
    with run_lock():
        try:
            progress(f"up: {a.prefix} on {a.port_base}")
            stack.up()
            results["image"] = stack.image_digest()
            standby, cleancopy = "Sxlive" in plan["cells"], "Cxlive" in plan["cells"]
            live = Live(stack, out, progress, a.scale, vectors=vectors, wal_chunks=wal_chunks, index=a.index,
                        standby=standby, cleancopy=cleancopy)
            for phase in ("seed", "backup", "t1", "t2"):
                t = time.monotonic()
                getattr(live, phase)()
                results["timings"][f"phase_{phase}"] = round(time.monotonic() - t, 2)
                progress(f"phase {phase}: {results['timings'][f'phase_{phase}']} s")
            manifest = live.save()
            results["timings"].update(live.m["timings"])
            results["controls"] = live.m["controls"]
            results["controls_verdicts"] = rc.judge_controls(live.m["controls"])
            results["tree"] = describe_tree()
            results["preconditions"] = live.m["preconditions"]
            for k in ("background", "wal_chunks", "index"):
                if k in live.m:
                    results[k] = live.m[k]
            results["erin_key_destroyed"] = live.m["erin_key_destroyed"]
            results["erin_refused"] = live.m.get("erin_refused", False)
            results["crash"] = crash_verdict(live.m["crash"], pr_presence_files())
            for cid in plan["cells"]:
                restore, keys = cid.split("x")
                cell = rc.Cell(restore, keys)
                res = run_cell(stack, out, manifest, cell, progress, timeout=cap_s + 1800 if big else 1800)
                results["cells"][cid] = res
                bad = sorted(k for k, v in res["verdicts"].items() if v == "finding")
                progress(f"cell {cid}: {res.get('timings', {}).get('cell_seconds', '?')} s; findings: {bad or 'none'}")
            results["prs"] = next((c["prs"] for c in results["cells"].values() if "prs" in c), {})
            if standby:
                results["standby"] = live.m["standby"]
                fo = failover_cell(stack, live.m, out, progress, wait=cap_s if big else 60, serve=cap_s if big else 120)
                flags = {k: results["prs"].get(k, False) for k in ("pr_b", "pr_c")}
                fo["verdicts"] = rc.judge_failover(fo["observed"], **flags)
                fo["expected"] = rc.expected_failover(**flags)
                results["cells"]["S-server"] = fo
                bad = sorted(k for k, v in fo["verdicts"].items() if v == "finding")
                progress(f"cell S-server: {fo['timings']}; findings: {bad or 'none'}")
            if cleancopy:  # before 13-API, which puts P-name over the ledger's files
                results["cleancopy"] = live.m["cleancopy"]
                cs = cleancopy_server_cell(stack, live.m, out, progress, wait=cap_s if big else 60,
                                           serve=cap_s if big else 120)
                flags = {k: results["prs"].get(k, False) for k in ("pr_b", "pr_c", "feed_start")}
                cs["verdicts"] = rc.judge_cleancopy_server(cs["observed"], **flags)
                cs["expected"] = rc.expected_cleancopy_server(**flags)
                results["cells"]["C-server"] = cs
                bad = sorted(k for k, v in cs["verdicts"].items() if v == "finding")
                progress(f"cell C-server: {cs['timings']}; findings: {bad or 'none'}")
            if "api" in plan["checks"]:
                wait = cap_s if big and results["prs"].get("pr_b") else 60
                api = api_cell(stack, live.m, out, progress, wait=wait, serve=cap_s if big else 120)
                flags = {k: results["prs"].get(k, False) for k in ("pr_b", "pr_c")}
                api["verdicts"] = rc.judge_api(api["observed"], **flags)
                api["expected"] = rc.expected_api(**flags)
                results["cells"]["13-API"] = api
                bad = sorted(k for k, v in api["verdicts"].items() if v == "finding")
                progress(f"cell 13-API: {api['timings']}; findings: {bad or 'none'}")
            results["timings"]["run_seconds"] = round(time.monotonic() - t_run, 1)
            results["classifications"] = classifications(results["cells"])
            (out / "results-restore.json").write_text(json.dumps(results, indent=2, default=str) + "\n")
            (out / "summary.md").write_text(rc.render_summary(results))
            progress(f"done: {out}")
        finally:
            if not a.keep:
                progress(f"down: {stack.down()}")
    return 0


def pr_presence_files() -> dict:
    migrations = {p.name for p in (ROOT / "receiptdb" / "migrations").glob("*.sql")}
    return {"pr_b": any("incarnation" in m for m in migrations), "pr_c": any("feed_fork" in m for m in migrations),
            "feed_start": any("feed_start" in m for m in migrations)}


def crash_verdict(crash: dict, prs: dict) -> dict:
    """The live crash restart's first new ID: today up to 32 past the last (no fork); with PR-C above the clock in
    microseconds at the restart and the last ID (its fork's floor, `greatest(clock_us, greatest(last_value, max) + 1)`).
    The unlogged copy empties either way."""
    gap, first = crash["gap"], crash["first_after"]
    ok_today = 1 <= gap <= rc.SEQ_CACHE + 1
    ok_c = gap >= 2 and first > crash["at_us"]
    want = ok_c if prs["pr_c"] else ok_today
    return {**crash, "verdict": ("as expected after the PR" if prs["pr_c"] else "as expected") if want and
            crash["vectors_after_crash"] == 0 else "finding"}


PG_BENCH = ("-c", "shared_buffers=1GB", "-c", "maintenance_work_mem=1GB", "-c", "max_wal_size=8GB")


def rebuild_rate(a) -> int:
    """The local rebuild rehearsal (build order: the rebuild rate before the 1M session): `--vectors` 384-dimension
    vectors, `--personal` of them about data subjects (sealed under one of `--subjects` keys), the rest public (kept
    as plain copies), sealed and HNSW-indexed (the product's defaults) on the ledger; a base backup restored alone
    (B) on the restore instance, where `enable()` rebuilds the unlogged copy into the indexed table, timed, its
    progress logged every 30 s; the rate, and the 1M extrapolation against `--rebuild-cap-min`."""
    import math
    import threading

    import numpy as np

    from bench.bench import MODEL, Data, bulk_load
    from receiptdb import Ledger
    from receiptdb.ledger import record_id
    from receiptdb_ee import crypto

    name = run_name(f"{date.today().isoformat()}-{commit()}-restore-rebuild-{a.vectors}")
    out = RUNS / name
    out.mkdir(parents=True, exist_ok=True)
    log = RUNS / f"{name}-progress.log"

    def progress(msg: str) -> None:
        line = f"{datetime.now(timezone.utc).isoformat(timespec='seconds')} {msg}"
        print(line, flush=True)
        with log.open("a") as f:
            f.write(line + "\n")

    licensed(*FEATURES)
    os.environ["RECEIPTDB_MASTER_KEY"] = base64.urlsafe_b64encode(secrets.token_bytes(32)).decode()
    stack = Stack(a.prefix, a.port_base, a.image, log=out / "commands.log")
    res: dict = {"run": name, "vectors": a.vectors, "personal": a.personal, "subjects": a.subjects, "pg_args": PG_BENCH,
                 "tree": describe_tree(), "timings": {}}
    tm = res["timings"]

    def timed(key, fn, *args, **kw):
        t = time.monotonic()
        r = fn(*args, **kw)
        tm[key] = round(time.monotonic() - t, 1)
        progress(f"{key}: {tm[key]} s")
        return r

    with run_lock():
        try:
            stack.up(pg_args=PG_BENCH)
            res["image"] = stack.image_digest()
            with raw(stack.dsn("keys")) as c:
                c.execute("CREATE DATABASE keys")
            keys_dsn = stack.dsn("keys", "keys")
            led = Ledger.connect(stack.dsn("ledger"), SCHEMA)
            led.init_schema(reset=True)
            ks = crypto.KeyStore(keys_dsn)
            crypto.enable(led, keystore=ks, seal_vectors=False)
            data = Data("clustered", 384, np.random.default_rng(509))
            n_personal = int(a.vectors * a.personal)
            timed("load_public", bulk_load, led, data, a.vectors - n_personal)

            def personal():
                per = max(1, n_personal // a.subjects)
                vecs, i = data.sample(n_personal), 0
                for j in range(a.subjects):
                    if i >= n_personal:
                        break
                    src = led.put_source(f"m509 ticket {j}", f"ticket://rebuild/{j}",
                                         {**BASE, "subjects": [f"person:rb{j}@example.com"]})
                    items = []
                    for _ in range(min(per, n_personal - i)):
                        text = f"m509 personal chunk {i}"
                        cid = record_id("chunk", text, [src], "bench:split@1", None)
                        items += [{"kind": "chunk", "payload": text, "inputs": [src], "transform": "bench:split@1"},
                                  {"kind": "embedding", "payload": "", "inputs": [cid], "transform": f"embed:{MODEL}",
                                   "embedding": vecs[i].tolist(), "embedding_model": MODEL}]
                        i += 1
                    led.derive_many(items)
            timed("load_personal", personal)
            timed("seal", led.seal_vectors)
            res["index"] = timed("index", led.create_ann_index, MODEL, 384, concurrently=False)
            row = led.conn.execute("SELECT count(*) AS n, count(*) FILTER (WHERE data LIKE 'enc:v1:%%') AS sealed "
                                   "FROM vector_store").fetchone()
            res["store"] = {"copies": row["n"], "sealed": row["sealed"]}
            led.close()
            ks.close()
            res["basebackup"] = timed("basebackup", stack.basebackup, "T0")
            stack.stop("ledger")
            r = timed("restore_B", stack.restore_physical, "T0", None, pg_args=PG_BENCH)
            res["restore_facts"] = {k: r["facts"].get(k) for k in ("redo_done", "ready", "errors")}
            led = Ledger.connect(stack.dsn("r"), SCHEMA)
            ks = crypto.KeyStore(keys_dsn)
            done = threading.Event()
            samples: list = []

            def watch():
                with raw(stack.dsn("r")) as c:
                    t0 = time.monotonic()
                    while not done.wait(30):
                        n = c.execute(f"SELECT count(*) AS n FROM {rc.quote_ident(SCHEMA)}.vectors").fetchone()["n"]
                        samples.append((round(time.monotonic() - t0), n))
                        progress(f"rebuild: {n} vectors after {samples[-1][0]} s")
            threading.Thread(target=watch, daemon=True).start()
            timed("rebuild", crypto.enable, led, keystore=ks, seal_vectors=True)
            done.set()
            n = led.conn.execute("SELECT count(*) AS n FROM vectors").fetchone()["n"]
            led.close()
            ks.close()
            rate = n / tm["rebuild"] if tm["rebuild"] else None
            # HNSW insertion costs about log(n) per vector: 1M is 10x the vectors at log(1e6)/log(n) the cost each.
            scale = (1_000_000 / n) * (math.log(1_000_000) / math.log(n)) if n > 1 else None
            res.update(rebuilt=n, vectors_per_s=round(rate, 1) if rate else None, samples=samples,
                       extrapolated_1m_min=round(tm["rebuild"] * scale / 60, 1) if scale else None)
            res["cap_holds"] = res["extrapolated_1m_min"] is not None and res["extrapolated_1m_min"] < a.rebuild_cap_min
            (out / "results-rebuild.json").write_text(json.dumps(res, indent=2, default=str) + "\n")
            progress(f"done: {out}: {n} vectors in {tm['rebuild']} s ({res['vectors_per_s']}/s); 1M ~"
                     f"{res['extrapolated_1m_min']} min (cap {a.rebuild_cap_min}: {'holds' if res['cap_holds'] else 'exceeded'})")
        finally:
            progress(f"down: {stack.down()}")
    return 0


def classifications(cells: dict) -> dict:
    """Which cells showed each feed classification (Fable: each non-zero in a named cell, or the check is vacuous)."""
    out: dict = {}
    for cid, c in cells.items():
        feed = c.get("notes", {}).get("feed")
        if not feed:
            continue
        for part in ("a", "b", "webhooks"):
            for k in ("replay", "redacted", "w4_violation", "duplicate", "skipped", "unseen_skipped", "new",
                      "webhook_id_reuse"):
                if feed[part].get(k):
                    out.setdefault(k, []).append(f"{cid}:{part}")
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--scale", choices=("tiny", "small", "1m"), default="small")
    r.add_argument("--vectors", type=int, default=None,
                   help="background chunks with embeddings, loaded before the subjects (default: 1,000,000 at 1m, else 0)")
    r.add_argument("--wal-chunks", type=int, default=None,
                   help="chunks loaded in t1, the PITRs' history (default: 100,000 at 1m, else 0)")
    r.add_argument("--index", choices=("none", "product"), default="none",
                   help="product: the product's HNSW index on the background, built at T0 (every rebuild inserts into it)")
    r.add_argument("--cells", type=lambda v: [c for c in v.split(",") if c], default=None,
                   help="only these cells, comma-separated (e.g. Dxlive,P-namexlive,13-API); default: the plan's")
    r.add_argument("--prefix", default=PREFIX)
    r.add_argument("--port-base", type=int, default=PORT_BASE)
    r.add_argument("--image", default=IMAGE)
    r.add_argument("--keep", action="store_true", help="leave the stack up afterwards")
    rb = sub.add_parser("rebuild-rate")
    rb.add_argument("--vectors", type=int, default=100_000)
    rb.add_argument("--personal", type=float, default=0.1, help="the share of vectors about data subjects (sealed)")
    rb.add_argument("--subjects", type=int, default=1000)
    rb.add_argument("--rebuild-cap-min", type=float, default=90)
    rb.add_argument("--prefix", default=PREFIX)
    rb.add_argument("--port-base", type=int, default=PORT_BASE)
    rb.add_argument("--image", default=IMAGE)
    v = sub.add_parser("verify")
    v.add_argument("--cell", required=True, choices=rc.RESTORES)
    v.add_argument("--keys", required=True, choices=rc.KEY_STORES)
    v.add_argument("--manifest", required=True)
    v.add_argument("--ledger-dsn", required=True)
    v.add_argument("--keys-dsn", required=True)
    v.add_argument("--out", required=True)
    v.add_argument("--port-base", type=int, default=PORT_BASE)
    v.add_argument("--restore-us", type=int, default=0, help="when the restore began, in µs since the epoch (PR-C's floor)")
    a = ap.parse_args(argv)
    try:
        return run(a) if a.cmd == "run" else rebuild_rate(a) if a.cmd == "rebuild-rate" else verify(a)
    except (RunInvalid, StackError) as e:
        print(f"restore run stopped: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
