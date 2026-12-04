"""How long an upgrade takes at scale (roadmap M1-05): a ledger written and filled by an earlier release, then
brought up to date by this code. Usage:
    python -m bench.upgrade [--release 0.3.1] [--chunks 1000000] [--events N]
The release's own code (from git history, or pinned in tests/releases/ by scripts/release-archives.sh)
creates the schema and bulk-loads the corpus in a subprocess, so the starting point is the real old
schema; `--events` then adds that many events to its log (a bulk load writes almost none, and several migrations
scan or index `events`; from 1M chunks it defaults to one event per ten chunks, so those migrations run with data, and
to none below). Then, timed separately:
  migrations_s        `Ledger.init_schema()`: the baseline and every migration the schema hasn't seen
  steps               each of them on its own (each commits on its own, roadmap M4-12), from the migration log
  waits               meanwhile, the longest each probe waited, polled on connections of its own every 20 ms: what
                      traffic sees of the migrations' locks. A read of `records`, a write to `records` and to
                      `events` (each rolled back), and a search of `vectors` (nearest neighbours among a few
                      hundred rows: the table's locks, not an exact scan's time); `probe_errors` counts the polls
                      that failed (a table being replaced), and `failed_waits` keeps the longest of those, by
                      probe: a poll that waited on a lock and then failed still waited
  hash_conversion_s   `upgrade_hashes()` with a secret set: what the first start with
                      RECEIPTDB_SUBJECT_SECRET does (ADR-0011): `records` on its indexes since 0042 (GK-7), the
                      other tables once
  restart_s           a second `init_schema()`: the one query a current schema costs
Writes bench/results-upgrade.json.
"""

import argparse
import json
import logging
import os
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

from receiptdb import Ledger, migrate
from receiptdb.hashing import Hasher

from .harness import preflight, run_lock

SCHEMA = "receipt_bench_upgrade"
OUT = Path(__file__).parent / "results-upgrade.json"

LOAD_WITH_RELEASE = r"""
import json, sys, time
import numpy as np
from receiptdb import Ledger, __version__
from bench.bench import Data, bulk_load
assert __version__ == sys.argv[2], __version__
led = Ledger.connect(schema=sys.argv[1])
led.init_schema(reset=True)
t = time.perf_counter()
bulk_load(led, Data("clustered", 384, np.random.default_rng(0)), int(sys.argv[3]))
load_s = time.perf_counter() - t
led.put_source("Rae's ticket", "tickets://rae", {"trust": "verified", "license": "internal", "subjects": ["person:rae"]})
led.erase(subject="person:rae", reason="an erasure the release wrote: its hashes are converted by the upgrade")
n_events = int(sys.argv[4])
t = time.perf_counter()
if n_events:  # as an ordinary log's: one per record changed, a reason and a URI each, and every 50th by a signed-in user
    stamped = led.conn.execute("SELECT 1 FROM information_schema.columns WHERE table_schema = current_schema() "
                               "AND table_name = 'events' AND column_name = 'feed_seq'").fetchone()
    seq = ", feed_seq" if stamped else ""
    seq_value = ", coalesce((SELECT max(feed_seq) FROM events), 0) + g" if stamped else ""
    with led.conn.transaction():
        led.conn.execute(
            "INSERT INTO events (op, record_id, detail" + seq + ") "
            "SELECT (ARRAY['retract', 'supersede', 'stale', 'relabel'])[1 + mod(g, 4)], md5(g::text) || md5((g + 1)::text), "
            "jsonb_build_object('reason', 'policy review ' || g, 'uri', 'wiki://page/' || mod(g, 50000)) "
            "|| CASE WHEN mod(g, 50) = 0 THEN jsonb_build_object('by', 'user:u' || mod(g, 997)) ELSE '{}' END" + seq_value
            + " FROM generate_series(1, %s) g", (n_events,))
events_s = time.perf_counter() - t
n = led.conn.execute("SELECT count(*) AS n FROM records").fetchone()["n"]
e = led.conn.execute("SELECT count(*) AS n FROM events").fetchone()["n"]
print(json.dumps({"load_s": round(load_s, 1), "records": n, "events": e, "events_load_s": round(events_s, 1)}))
"""


class Steps(logging.Handler):
    """The migration log's steps (receiptdb.migrate): each one's name, version and seconds."""

    def __init__(self):
        super().__init__(logging.INFO)
        self.steps = []

    def emit(self, record):
        if hasattr(record, "migration"):
            self.steps.append(record.migration)


# The probes polled through the migrations (`waits`): each statement's longest wait, by key. The writes are rolled back.
# Every column they name is in the 0.3.1 schema (NOT NULL ones without a default included), so they run before and
# after every migration. The search reads the vectors' table as a search does, its nearest neighbours among the first
# few hundred rows: what it times is the table's locks, not a scan of every vector.
PROBES = {
    "read_records_s": "SELECT 1 FROM records LIMIT 1",
    "write_records_s": "INSERT INTO records (id, kind, payload, transform, trust, license, license_rank, ai_generated, pii, "
                       "origins) VALUES (md5(random()::text) || md5(random()::text), 'chunk', 'probe', 'probe@1', 1, "
                       "'internal', 0, false, false, '{}')",
    "write_events_s": "INSERT INTO events (op, detail) VALUES ('probe', '{}')",
    "search_vectors_s": "SELECT v.id FROM (SELECT id, embedding FROM vectors LIMIT 500) v "
                        "ORDER BY v.embedding <-> (SELECT embedding FROM vectors LIMIT 1) LIMIT 10",
}


def default_events(chunks: int, events: int | None) -> int:
    """`--events` as given, else one per ten chunks from 1M chunks (several migrations scan or index the log, and a bulk
    load writes almost none), and none below."""
    if events is not None:
        return events
    return chunks // 10 if chunks >= 1_000_000 else 0


def probe(sql_text: str, stop: threading.Event, worst: dict, key: str, errors: dict | None = None, conn=None,
          failed: dict | None = None) -> None:
    """Run `sql_text` every 20 ms on a connection of its own (in a transaction rolled back), keeping the longest wait in
    `worst[key]`, counting the polls that failed in `errors[key]` and keeping the longest of those in `failed[key]`: a
    poll that queued behind a migration's lock and then failed (the table replaced under it) waited all the same, and
    kept apart, a probe that only fails still reports what it waited."""
    import psycopg
    from psycopg import sql
    from receiptdb.ledger import DEFAULT_DSN
    own = conn is None
    if own:
        conn = psycopg.connect(os.environ.get("RECEIPTDB_DSN", DEFAULT_DSN), autocommit=True)
        conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(SCHEMA)))
    errors = {} if errors is None else errors
    failed = {} if failed is None else failed
    errors.setdefault(key, 0)
    while not stop.is_set():
        t = time.perf_counter()
        try:
            with conn.transaction(force_rollback=True):
                conn.execute(sql_text)
        except psycopg.Error:
            errors[key] += 1  # a table the migration is changing under it: the next poll sees the new one
            failed[key] = max(failed.get(key, 0.0), time.perf_counter() - t)
        else:
            worst[key] = max(worst.get(key, 0.0), time.perf_counter() - t)
        stop.wait(0.02)
    if own:
        conn.close()


def main() -> None:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from tests.releases import RELEASES, release_tree, unavailable

    ap = argparse.ArgumentParser()
    ap.add_argument("--release", default="0.3.1", choices=sorted(RELEASES))
    ap.add_argument("--chunks", type=int, default=1_000_000)
    ap.add_argument("--events", type=int, default=None,
                    help="events to add to the release's log before upgrading (default: chunks/10 from 1M chunks, else 0)")
    args = ap.parse_args()
    args.events = default_events(args.chunks, args.events)
    with run_lock():
        versions = preflight(need=("numpy",))
        with tempfile.TemporaryDirectory() as tmp:
            if release_tree(args.release, Path(tmp)) is None:
                raise SystemExit(unavailable(args.release))
            env = {**os.environ, "PYTHONPATH": tmp, "RECEIPTDB_DSN": os.environ.get("RECEIPTDB_DSN", "")}
            env.pop("RECEIPTDB_SUBJECT_SECRET", None)  # the release knew no secret
            if not env["RECEIPTDB_DSN"]:
                del env["RECEIPTDB_DSN"]
            run = subprocess.run([sys.executable, "-c", LOAD_WITH_RELEASE, SCHEMA, args.release, str(args.chunks),
                                  str(args.events)],
                                 env=env, capture_output=True, text=True, cwd=tmp)
            if run.returncode != 0:
                raise SystemExit(f"loading with release {args.release} failed:\n{run.stderr[-3000:]}")
            loaded = json.loads(run.stdout.strip().splitlines()[-1])
        print(json.dumps({"release": args.release, **loaded}), flush=True)

        led = Ledger.connect(schema=SCHEMA)
        led.hasher = Hasher()  # first the migrations alone, as a start without a secret runs them
        before = migrate.version(led.conn)
        steps, stop, worst, errors, failed = Steps(), threading.Event(), {}, {}, {}
        logging.getLogger("receiptdb.migrate").addHandler(steps)
        logging.getLogger("receiptdb.migrate").setLevel(logging.INFO)
        probes = [threading.Thread(target=probe, args=(q, stop, worst, k, errors, None, failed)) for k, q in PROBES.items()]
        for p in probes:
            p.start()
        time.sleep(0.5)
        worst.clear()  # what the probes cost alone isn't a wait
        errors.update(dict.fromkeys(errors, 0))
        failed.clear()
        t = time.perf_counter()
        led.init_schema()
        migrations_s = time.perf_counter() - t
        stop.set()
        for p in probes:
            p.join()
        after = migrate.version(led.conn)
        led.hasher = Hasher((b"bench-upgrade-secret",))
        t = time.perf_counter()
        converted = led.upgrade_hashes()
        hash_conversion_s = time.perf_counter() - t
        t = time.perf_counter()
        led.init_schema()
        restart_s = time.perf_counter() - t
        led.close()
    out = {"release": args.release, "chunks": args.chunks, "records": loaded["records"], "load_s": loaded["load_s"],
           "events": loaded.get("events"), "schema_version": {"before": before, "after": after},
           "migrations_s": round(migrations_s, 2),
           "steps": [{k: s[k] for k in ("step", "version", "seconds")} for s in steps.steps],
           "waits": {k: round(v, 3) for k, v in sorted(worst.items())}, "probe_errors": dict(sorted(errors.items())),
           "failed_waits": {k: round(v, 3) for k, v in sorted(failed.items())},
           "hash_conversion_s": round(hash_conversion_s, 2),
           "hash_conversion_rows": converted, "restart_s": round(restart_s, 3),
           "postgres": versions["postgres"], "pgvector": versions["pgvector"]}
    print(json.dumps(out, indent=2), flush=True)
    OUT.write_text(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
