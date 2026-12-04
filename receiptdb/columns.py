"""The columns a statement reads from a table whose rows the code returns whole (GK-1).

A prepared statement keeps its result type: `SELECT *` from a table that a migration then extends fails with 0A000
("cached plan must not change result type") on every connection that prepared it, so a replica still running the
release before answered 500 through a rolling upgrade. These statements name their columns instead, from here: a
migration that adds a column to one of these tables adds it here in the same change (`tests/test_rolling_upgrade.py`
compares each list with the schema the migrations make), and the release before reads the columns it knows.

`columns` is the list as text, for a statement already built in code; `select_sql` is the same list as a psycopg
`sql.SQL`, for a literal template (`sql.SQL("SELECT {} FROM records ...").format(select_sql("records"))`): the
names are this module's constants, never input.
"""

from psycopg import sql

COLUMNS: dict[str, tuple[str, ...]] = {
    "records": ("id", "kind", "payload", "uri", "transform", "own_labels", "trust", "license", "license_rank",
                "ai_generated", "pii", "origins", "status", "status_reason", "embedding_model", "created_at", "subjects",
                "valid_from", "valid_to", "status_changed_at", "content_hash", "acl", "egress", "meta", "fts",
                "unknown_provenance", "detected", "version_tag", "search_retired"),
    "events": ("id", "at", "op", "record_id", "detail", "txid", "feed_seq"),
    "status_history": ("seq", "record_id", "old_status", "new_status", "reason", "at", "kind"),
    "subject_candidates": ("record_id", "subject", "entity_type", "score", "status", "decided_by", "decided_at",
                           "reason", "found_at"),
    "retention_requirements": ("id", "kind", "keep_days", "authority", "reason", "created_by", "created_at",
                               "retired_at", "retired_by", "retire_reason"),
    "holds": ("id", "matter", "uri", "subject", "reason", "placed_by", "placed_at", "released_at", "release_reason"),
}


def listed(names: tuple[str, ...], alias: str | None = None) -> str:
    """`names` as a select list, each qualified by `alias` if given."""
    return ", ".join(f"{alias}.{n}" if alias else n for n in names)


def columns(table: str, alias: str | None = None) -> str:
    """`table`'s columns as a select list (`COLUMNS`), each qualified by `alias` if given: in place of `*` or `alias.*`."""
    return listed(COLUMNS[table], alias)


def select_sql(table: str, alias: str | None = None) -> sql.SQL:
    """`columns(table, alias)` as an `sql.SQL`, to format into a literal template."""
    return sql.SQL(columns(table, alias))


RECORDS = columns("records")
RECORDS_SQL = select_sql("records")
