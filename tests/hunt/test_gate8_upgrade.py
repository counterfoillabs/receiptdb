"""The RC1 gate's hunt (2026-11-30, Fable), the upgrade path: migrations 0021 to 0036 as an upgrade from 0.6.0 (schema
version 20), their renumbering on the merge train, and what the HA status reads. RECEIPTDB_HUNT=1; none needs a
database. A probe that passes holds; one that fails is a finding (`internal/findings.md`, section GA)."""

import re
from importlib import resources
from pathlib import Path

from receiptdb import incarnation, migrate, replication

ROOT = Path(__file__).resolve().parents[2]


def _migration(version: int) -> str:
    return next(sql for v, _, sql in migrate.migrations() if v == version)


def test_the_migrations_from_0_6_are_numbered_without_a_gap_and_the_upgrade_notes_name_the_last():
    """Holds: 0.6.0 is schema version 20; every version from 21 to the latest has one file, and
    `docs/ops/upgrading.md` names the latest as the recorded schema version."""
    versions = [v for v, _, _ in migrate.migrations()]
    assert versions == list(range(2, migrate.latest_version() + 1)), versions
    assert migrate.latest_version() == 36
    notes = (ROOT / "docs" / "ops" / "upgrading.md").read_text()
    assert f"`schema_version` ({migrate.latest_version()} in 1.0)" in notes  # FZ-2: named for the release


def test_no_migration_after_0_6_names_a_table_through_another_schema():
    """Holds: migrations run with `search_path = <schema>, public`; none of 0021 to 0036 qualifies a name with
    `public.` or reads a relation the upgrade's own schema can lack at that point (read with the files: 0031's
    `to_regclass('key_destructions')` is the one conditional, and 0011 always made the table first)."""
    for version in range(21, migrate.latest_version() + 1):
        assert "public." not in _migration(version), version


def test_migration_0033_and_the_watch_cite_the_migrations_by_their_numbers():
    """GA-9: the train renumbered the incarnation marker's migration 0031 -> 0032 and the feed fork's 0032 -> 0033
    (`f94b215d`, `06ba586a`). 0033's own comments still call the marker's migration 0031 (which is now the key
    destruction queue's removal), and `receiptdb/incarnation.py` still calls the feed fork's 0032 in five places, one
    of them the rule for which errors skip a ledger. A migration's text is its fingerprint, so 0033 is corrected
    before the first candidate ships it or never."""
    fork = resources.files("receiptdb").joinpath("migrations/0033_feed_fork.sql").read_text()
    assert "marker (0031)" not in fork and "0031's comment" not in fork, "0033 cites the marker's migration as 0031"
    source = Path(incarnation.__file__).read_text()
    wrong = [line for line in source.split("\n")
             if re.search(r"(change feed|fork).{0,40}\b0032\b|before (migration )?0032 \(no function\)|before 0032, or gone",
                          line)]
    assert not wrong, wrong


def test_the_replication_status_counts_only_standbys_that_stream():
    """GA-10: `replication.QUERY` counts every physical walsender as a standby, whatever its `state`: a
    `pg_basebackup` (state `backup`, and its WAL stream) and `pg_receivewal` are rows of `pg_stat_replication` too. On
    a single node, during the nightly base backup, `receipt config check`, the server's start and `/v1/status` report
    one or two "streaming standbys, none synchronous" and warn that a failover can lose writes."""
    assert "state = 'streaming'" in replication.QUERY or "application_name" in replication.QUERY, \
        "every walsender on a physical connection is counted as a standby, a base backup's included"
