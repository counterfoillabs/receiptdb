"""Validate ReceiptDB against a managed PostgreSQL: RDS or Aurora, Cloud SQL, Azure Flexible
Server, or any instance you're given a DSN for. Usage:
    RECEIPTDB_VALIDATION_DSN='postgresql://user:pass@host:5432/db?sslmode=require' \
        python scripts/validate-managed.py --service rds [--out rds-<date>.json]
What it checks, in order, and records as evidence (never the DSN or password, nor a public IP address):
  1. the connection and its versions (PostgreSQL, pgvector available and installed), the user's role;
  2. `CREATE EXTENSION vector` as that user (managed services grant it to the master user, not a superuser);
  3. the schema: `init_schema` (baseline, migrations, versions) in a schema of its own, then a restart (one query);
  4. the ledger end to end: sources with subjects, derivation, embeddings, filtered search, retraction, an
     erasure whose tombstones are keyed hashes, the change feed, a search index built CONCURRENTLY;
  5. the server: `receipt serve` against the DSN, /health, /ready, /v1/status (versions and index state), a
     search and a write over HTTP; the session-pooling check (a transaction-mode proxy is refused without
     RECEIPTDB_POOLER=transaction);
  6. round trips: the connect time and a write's and a search's p50 from here, so the guide can say what
     distance from the database costs.
Exit code 0 when every step passed. The schema `receipt_validation` is dropped at the end.
"""

import argparse
import http.client
import ipaddress
import json
import os
import platform
import re
import statistics
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from receiptdb import HashEmbedder, Ledger, Policy, __version__, migrate  # noqa: E402
from receiptdb.hashing import Hasher  # noqa: E402
from receiptdb.ledger import check_session_pooling  # noqa: E402

SCHEMA = "receipt_validation"
EMB = HashEmbedder()
L = {"trust": "verified", "license": "internal"}


class Report:
    def __init__(self):
        self.steps: list[dict] = []

    def step(self, name: str, ok: bool, **detail):
        self.steps.append({"step": name, "ok": ok, **detail})
        print(f"{'ok  ' if ok else 'FAIL'} {name}" + (f": {detail}" if detail else ""), flush=True)
        return ok


def start_server(port: int, env: dict) -> subprocess.Popen:
    """The server under validation: this interpreter as an argument list, no shell, on the operator's port. A function
    of its own so Semgrep reads the call the same way every scan (inside main() its taint rule timed out on some runs)."""
    return subprocess.Popen([sys.executable, "-m", "receiptdb", "--schema", SCHEMA, "serve", "--port", str(port)],
                            env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)


def timed(fn, n: int = 20) -> dict:
    lat = []
    for _ in range(n):
        t = time.perf_counter()
        fn()
        lat.append((time.perf_counter() - t) * 1000)
    return {"p50_ms": round(statistics.median(lat), 1), "max_ms": round(max(lat), 1), "n": n}


def redacted_host(dsn: str) -> str:
    """The DSN's host, port and database, without the credentials; a public IP address becomes a documentation one
    (`203.0.113.10`, or `2001:db8::10` for IPv6), since the evidence is public and the exports refuse one (M6-19, EM-2)."""
    host = dsn.split("@")[-1].split("?")[0] if "@" in dsn else "?"
    return ADDRESS.sub(_documentation_address, host)


# a dotted quad, or hex groups with two colons or more (IPv6, bare or between brackets), as scripts/export_checks.py
ADDRESS = re.compile(r"(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])|(?<![\w:.])(?:[0-9A-Fa-f]{0,4}:){2,7}[0-9A-Fa-f.]*(?![\w:])")


def _documentation_address(m: re.Match) -> str:
    try:
        address = ipaddress.ip_address(m.group(0))
    except ValueError:
        return m.group(0)
    if not address.is_global:
        return m.group(0)
    return "203.0.113.10" if address.version == 4 else "2001:db8::10"


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--service", required=True, help="rds, aurora, cloudsql, azure, or a name of your own")
    ap.add_argument("--out", default=None, help="evidence file (default: <service>-<date>.json in the current directory)")
    ap.add_argument("--port", type=int, default=8397)
    args = ap.parse_args()
    dsn = os.environ.get("RECEIPTDB_VALIDATION_DSN")
    if not dsn:
        raise SystemExit("set RECEIPTDB_VALIDATION_DSN (postgresql://user:pass@host:5432/db?sslmode=require)")
    r = Report()
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    out = Path(args.out or f"{args.service}-{today}.json")
    evidence = {"service": args.service, "date": today, "receiptdb": __version__, "host": redacted_host(dsn),
                "client": f"{platform.system()} {platform.machine()}, Python {platform.python_version()}, psycopg {psycopg.__version__}"}

    # 1. connection, versions, role
    t = time.perf_counter()
    try:
        conn = psycopg.connect(dsn, autocommit=True, row_factory=dict_row, connect_timeout=15)
    except psycopg.OperationalError as e:
        r.step("connect", False, error=str(e).strip()[:300])
        return finish(r, evidence, out)
    evidence["connect_ms"] = round((time.perf_counter() - t) * 1000)
    info = conn.execute("""SELECT version() AS version, current_setting('server_version') AS pg, current_user AS "user",
                           (SELECT rolsuper FROM pg_roles WHERE rolname = current_user) AS superuser,
                           current_setting('ssl', true) AS ssl,
                           (SELECT default_version FROM pg_available_extensions WHERE name = 'vector') AS vector_available,
                           (SELECT extversion FROM pg_extension WHERE extname = 'vector') AS vector_installed""").fetchone()
    ssl_in_use = conn.execute("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()").fetchone()["ssl"]
    evidence.update({"postgres": info["pg"], "version_string": info["version"], "user_is_superuser": info["superuser"],
                     "pgvector_available": info["vector_available"], "ssl": ssl_in_use})
    r.step("connect", True, postgres=info["pg"], user=info["user"], superuser=info["superuser"], ssl=ssl_in_use,
           connect_ms=evidence["connect_ms"])
    if not info["vector_available"]:
        r.step("pgvector available", False, note="the service's PostgreSQL version doesn't offer pgvector")
        return finish(r, evidence, out)
    r.step("pgvector available", True, version=info["vector_available"])

    # 2. the extension as this user
    try:
        conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
        installed = conn.execute("SELECT extversion FROM pg_extension WHERE extname = 'vector'").fetchone()["extversion"]
        evidence["pgvector"] = installed
        r.step("CREATE EXTENSION vector as a non-superuser" if not info["superuser"] else "CREATE EXTENSION vector",
               True, installed=installed)
    except psycopg.Error as e:
        r.step("CREATE EXTENSION vector", False, error=str(e).strip()[:300])
        return finish(r, evidence, out)
    conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(SCHEMA)))

    # 3. the schema
    try:
        led = Ledger.connect(dsn, SCHEMA)
        t = time.perf_counter()
        led.init_schema()
        first = time.perf_counter() - t
        t = time.perf_counter()
        led.init_schema()
        again = time.perf_counter() - t
        r.step("schema", True, version=migrate.version(led.conn), first_start_s=round(first, 2), restart_ms=round(again * 1000))
        evidence["schema_version"] = migrate.version(led.conn)
    except Exception as e:  # noqa: BLE001
        r.step("schema", False, error=f"{type(e).__name__}: {e}"[:300])
        return finish(r, evidence, out)

    # 4. the ledger end to end
    try:
        led.hasher = Hasher((b"validation-secret",))
        src = led.put_source("Alice Example's HR note: on leave in May.", "hr://alice", {**L, "subjects": ["person:alice"],
                                                                                        "readers": ["group:hr"]})
        pub = led.put_source("The expense policy: receipts over 25 need approval.", "wiki://expenses", L)
        chunk = led.derive("chunk", "receipts over 25 need approval", [pub], "split@1")
        led.embed(chunk, EMB)
        hr_chunk = led.derive("chunk", "on leave in May", [src], "split@1")
        led.embed(hr_chunk, EMB)
        hits = led.search("expense approval", EMB, Policy(), k=3)
        ok = [h.record_id for h in hits] == [chunk]
        hr = [h.record_id for h in led.search("leave in May", EMB, Policy(principals=("group:hr",)), k=3)]
        anon = [h.record_id for h in led.search("leave in May", EMB, Policy(), k=3)]
        r.step("write, derive, embed, filtered search", ok and hr_chunk in hr and hr_chunk not in anon,
               public_hit=ok, hr_reads_hr=hr_chunk in hr, anonymous_cannot=hr_chunk not in anon)
        write = timed(lambda: led.put_source(f"note {uuid.uuid4()}", f"wiki://n/{uuid.uuid4()}", L))
        search = timed(lambda: led.search("expense approval", EMB, Policy(), k=3))
        evidence["round_trips"] = {"write_p50_ms": write["p50_ms"], "search_p50_ms": search["p50_ms"]}
        r.step("round trips from here", True, **evidence["round_trips"])
        impact = led.retract("wiki://expenses", "policy replaced")
        r.step("retraction cascades", len(impact.records) >= 2, records=len(impact.records))
        cert = led.erase(subject="person:alice", reason="left the company")
        row = led.conn.execute("SELECT uri, subjects FROM records WHERE id = %s", (src,)).fetchone()
        keyed = row["uri"].startswith("hmac1:") and all(s.startswith("hmac1:") for s in row["subjects"])
        r.step("erasure leaves keyed tombstones", cert.committed and keyed, records=len(cert.records), uri=row["uri"][:12] + "…")
        events = [e["op"] for e in led.events()]
        r.step("change feed", "retract" in events and "erase" in events, ops=sorted(set(events)))
        for i in range(300):  # enough rows for an index build; CONCURRENTLY, outside a transaction
            c = led.derive("chunk", f"filler {i} {uuid.uuid4()}", [led.put_source(f"doc {i}", f"wiki://d/{i}", L)], "split@1")
            led.embed(c, EMB)
        t = time.perf_counter()
        built = led.create_ann_index(EMB.model)
        r.step("search index built CONCURRENTLY", built.get("state") == "ready", seconds=round(time.perf_counter() - t, 1),
               m=built.get("m"), ef_construction=built.get("ef_construction"))
        led.close()
    except Exception as e:  # noqa: BLE001
        r.step("ledger", False, error=f"{type(e).__name__}: {e}"[:300])
        return finish(r, evidence, out)

    # 5. the server
    try:
        check_session_pooling(dsn)
        r.step("session pooling (no transaction-mode proxy on the DSN)", True)
    except Exception as e:  # noqa: BLE001
        r.step("session pooling", False, error=str(e)[:300], hint="RDS Proxy: set RECEIPTDB_POOLER=transaction and RECEIPTDB_DIRECT_DSN")
    key = "validation-" + uuid.uuid4().hex
    env = {**os.environ, "RECEIPTDB_DSN": dsn, "RECEIPTDB_SCHEMA": SCHEMA, "RECEIPTDB_API_KEY": key,
           "RECEIPTDB_SUBJECT_SECRET": "validation-secret", "RECEIPTDB_LOG_LEVEL": "warning"}
    server = start_server(args.port, env)
    try:
        def get(path, headers=None, body=None, method="GET"):
            c = http.client.HTTPConnection("127.0.0.1", args.port, timeout=30)
            c.request(method, path, body=body, headers={"Authorization": f"Bearer {key}", "Content-Type": "application/json", **(headers or {})})
            resp = c.getresponse()
            return resp.status, json.loads(resp.read() or b"null")
        for _ in range(150):
            try:
                if get("/health")[0] == 200:
                    break
            except OSError:
                time.sleep(0.2)
        else:
            raise RuntimeError("the server didn't start: " + server.stderr.read().decode()[-1500:])
        ready = get("/ready")
        status = get("/v1/status")[1]
        r.step("server /ready and /v1/status", ready[0] == 200 and status["database"]["pgvector"] == evidence["pgvector"],
               ready=ready[0], database=status["database"], ann_index=status.get("ann_index"))
        evidence["status"] = {"database": status["database"], "ann_index": status.get("ann_index")}
        code, body = get("/v1/search", body=json.dumps({"vector": EMB.embed("filler 7"), "model": EMB.model, "k": 3}), method="POST")
        r.step("search over HTTP", code == 200 and len(body["hits"]) == 3, status=code)
        code, body = get("/v1/sources", body=json.dumps({"uri": "wiki://http", "text": "written over HTTP", "labels": L}), method="POST")
        r.step("write over HTTP", code == 200 and "id" in body, status=code)
    except Exception as e:  # noqa: BLE001
        r.step("server", False, error=f"{type(e).__name__}: {e}"[:300])
    finally:
        server.terminate()
        try:
            server.wait(timeout=20)
        except subprocess.TimeoutExpired:
            server.kill()
    conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(SCHEMA)))
    conn.close()
    return finish(r, evidence, out)


def finish(r: Report, evidence: dict, out: Path) -> int:
    evidence["steps"] = r.steps
    evidence["passed"] = all(s["ok"] for s in r.steps)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(evidence, indent=2))
    print(f"\n{'PASSED' if evidence['passed'] else 'FAILED'}: {sum(s['ok'] for s in r.steps)} of {len(r.steps)} steps; evidence in {out}")
    return 0 if evidence["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
