"""`pg_stat_statements` at schema-per-tenant scale (GH-6): how many entries a deployment needs, whether the setting
holds them, and how often the extension has had to make room.

PostgreSQL's query ID hashes the relations' OIDs, so each tenant's copy of a statement is an entry of its own (the
default schema's ledger and each tenant's). When the entries outgrow `pg_stat_statements.max` (5,000 by default, a
server-start setting, for the whole server) the extension deallocates the least used, about 5% of the setting a pass,
so its statistics undercount and the passes cost the workload. The size docs/ops/scaling.md gives is

    HEADROOM x (BASE + ENTRIES_PER_LEDGER x (tenants + 1 + tenants removed since the last reset))

removed tenants because their entries linger until evicted or `pg_stat_statements_reset()`. The server's start and
`receipt config check` warn, with tenants (Enterprise), when the setting is under the figure without the headroom
(`warning`), and a tenant's creation does once, when it crosses it (`crossed`). The database watch reads the
extension's deallocation passes once a minute where it is installed in this database (`deallocations`):
`receiptdb_statements_deallocations_total`.

ENTRIES_PER_LEDGER and BASE are provisional: the harness's estimate from the 1,000-tenant run, until the tenant-scale
design's piece 0 measures them; the docs give the formula and how to measure your own."""

from __future__ import annotations

import math

from psycopg import sql

# E, provisional: the entries a ledger takes, the upper end of the harness's 160 to 200 estimate on the 1,000-tenant run
# (bench/tenants.py, 2026-12-02); piece 0 measures it.
ENTRIES_PER_LEDGER = 200
# B, provisional: the server's statements outside the ledgers (the control schema's, the database watch's, the
# operator's own, other databases' on the same server).
BASE = 1_000
HEADROOM = 1.5

SETTING = "SELECT current_setting('pg_stat_statements.max', true) AS max"
# The extension's schema in this database, where its library is loaded too (its views fail without it)
EXTENSION = """SELECT n.nspname AS schema FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace
                WHERE e.extname = 'pg_stat_statements' AND current_setting('pg_stat_statements.max', true) IS NOT NULL"""


def needed(ledgers: int, removed: int = 0, headroom: float = HEADROOM) -> int:
    """The entries `ledgers` ledgers (the default schema's and each tenant's) and `removed` tenants' leftovers take,
    with `headroom` (1: the bare figure)."""
    return math.ceil(headroom * (BASE + ENTRIES_PER_LEDGER * (ledgers + removed)))


def _value(row, key: str):
    return row[key] if isinstance(row, dict) else row[0]


def setting(conn) -> int | None:
    """`pg_stat_statements.max`, or None when the library isn't loaded (the setting doesn't exist then)."""
    value = _value(conn.execute(SETTING).fetchone(), "max")
    return int(value) if value else None


def warning(maximum: int | None, tenants: int) -> str | None:
    """The warning for a setting of `maximum` with `tenants` tenants, or None: no library, or enough entries."""
    if maximum is None or maximum >= (floor := needed(tenants + 1, headroom=1)):
        return None
    return (f"pg_stat_statements.max is {maximum:,}, under the {floor:,} entries ReceiptDB's provisional estimate "
            f"gives the default schema and {tenants:,} tenants ({BASE:,} + {ENTRIES_PER_LEDGER} a ledger): if their "
            "statements outgrow it, the extension deallocates entries, its statistics undercount and the passes cost "
            f"the workload. Measure the entries a ledger takes on your load, or set it to {needed(tenants + 1):,} or "
            "more (with headroom, and more for tenants removed since its last reset; a restart) (docs/ops/scaling.md)")


def crossed(maximum: int | None, tenants: int) -> str | None:
    """The warning when the tenant just created, the `tenants`th, took the setting past what it holds; None before
    and after that one (the start and `receipt config check` say it again)."""
    if maximum is None or tenants < 1 or warning(maximum, tenants - 1) is not None:
        return None
    return warning(maximum, tenants)


def deallocations(conn, schema: str | None) -> tuple[str | None, int | None]:
    """The extension's schema in this database (found when `schema` is None) and its deallocation passes since its
    last reset (`pg_stat_statements_info.dealloc`, for the whole server; each pass drops about 5% of the setting):
    (None, None) where the extension isn't installed here or the setting doesn't exist. One statement once the schema
    is known. Raises psycopg.errors.ObjectNotInPrerequisiteState when the setting is a placeholder and the library isn't
    loaded."""
    if schema is None:
        row = conn.execute(EXTENSION).fetchone()
        if row is None:
            return None, None
        schema = _value(row, "schema")
    row = conn.execute(sql.SQL("SELECT dealloc FROM {}.pg_stat_statements_info").format(sql.Identifier(schema))).fetchone()
    return schema, int(_value(row, "dealloc"))
