"""Drop the schemas a laptop's test database collects, so a suite starts on a database like CI's (M4-22, PA-5).

`receipt` (the default ledger), `receipt_demo_acme`, `receipt_probe_*` from review sessions and any `receipt_test*`
a killed run left: a test that locks a row in a leftover `receipt` schema passes without testing anything (BB-1).
Only the test database: it refuses a DSN that isn't on this machine.
"""

import os
import sys

import psycopg
from psycopg import sql

DSN = os.environ.get("RECEIPTDB_DSN", "postgresql://receipt:receipt@localhost:54329/receipt")


def main() -> int:
    host = psycopg.conninfo.conninfo_to_dict(DSN).get("host", "localhost")
    if host not in ("localhost", "127.0.0.1", "::1"):
        print(f"refusing to drop schemas on {host}: this is for the local test database", file=sys.stderr)
        return 1
    with psycopg.connect(DSN, autocommit=True) as conn:
        names = [r[0] for r in conn.execute(
            r"""SELECT nspname FROM pg_namespace WHERE nspname = 'receipt' OR nspname LIKE 'receipt\_%'""")]
        for name in names:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))
    print(f"dropped {len(names)} schemas" + (f": {', '.join(sorted(names))}" if names else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
