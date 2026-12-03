"""Area 1: cost of content-derived IDs (64-character hex SHA-256, random order) as B-tree keys, against
ordered keys of the same type and against bigint. Inserts N rows in batches of 1,000 (like derive_many)
after an existing N rows, with a checkpoint first so full-page writes count, and reports index size,
WAL bytes and time. Uses a scratch schema; nothing of ReceiptDB's.
    RECEIPTDB_HUNT=1 python -m tests.hunt.probe_random_ids [N]
Unconfirmed, laptop."""

import hashlib
import sys
import time

import psycopg

from tests.helpers import DSN
from tests import isolation

SCHEMA = isolation.scoped("receipt_test_hunt_ids")


def run(conn, kind: str, n: int) -> dict:
    conn.execute(f"DROP TABLE IF EXISTS t_{kind}")
    col = "bigint" if kind == "bigint" else "text"
    conn.execute(f"CREATE TABLE t_{kind} (id {col} PRIMARY KEY, pad text)")

    def key(i):
        if kind == "bigint":
            return i
        h = hashlib.sha256(str(i).encode()).hexdigest()
        return h if kind == "random_hex" else f"{i:016x}" + h[16:]  # ordered: same length, increasing
    for phase in ("existing", "measured"):
        if phase == "measured":
            conn.execute("CHECKPOINT")
            lsn0 = conn.execute("SELECT pg_current_wal_lsn() AS l").fetchone()[0]
            t = time.perf_counter()
        base = 0 if phase == "existing" else n
        for start in range(base, base + n, 1000):
            with conn.transaction(), conn.cursor() as cur:
                with cur.copy(f"COPY t_{kind} (id, pad) FROM STDIN") as copy:
                    for i in range(start, start + 1000):
                        copy.write_row((key(i), "x" * 40))
    secs = time.perf_counter() - t
    wal = conn.execute("SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), %s) AS b", (lsn0,)).fetchone()[0]
    idx = conn.execute(f"SELECT pg_relation_size('t_{kind}_pkey') AS b").fetchone()[0]
    return {"kind": kind, "insert_s": round(secs, 2), "wal_mb": round(float(wal) / 1e6, 1), "pkey_mb": round(idx / 1e6, 1)}


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 500_000
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
        conn.execute(f"SET search_path TO {SCHEMA}")
        for kind in ("bigint", "ordered_hex", "random_hex"):
            print(run(conn, kind, n), flush=True)
        conn.execute(f"DROP SCHEMA {SCHEMA} CASCADE")


if __name__ == "__main__":
    main()
