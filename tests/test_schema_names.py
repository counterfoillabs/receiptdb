"""A schema name is a lowercase Postgres identifier (M4-62, decision 73, DY-7): `--schema` and `Ledger.connect` refuse
any other, as RECEIPTDB_SCHEMA does, and the SQL that turns a schema's name into its namespace quotes it, so a
mixed-case schema reached around the refusal (a search_path set by hand) is still the schema it names."""

import pathlib
import re

import psycopg
import pytest
from psycopg import sql
from psycopg.rows import dict_row

from receiptdb import Ledger, cli, migrate
from receiptdb.webhooks import Webhook
from tests.helpers import DSN
from tests import isolation

MIXED = "Receipt_Test_M462"  # not `receipt_test...`, so isolation leaves it as it is: the refusal comes first
ROOT = pathlib.Path(__file__).resolve().parent.parent


def _conn():
    try:
        return psycopg.connect(DSN, autocommit=True, row_factory=dict_row)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")


def _schemas_like(conn, name: str) -> list[str]:
    return [r["n"] for r in conn.execute("SELECT nspname AS n FROM pg_namespace WHERE lower(nspname) = lower(%s)",
                                         (name,))]


@pytest.mark.parametrize("name", [MIXED, "receipt-test", "r" * 64])
def test_a_schema_name_that_isnt_a_lowercase_identifier_is_refused_before_anything_is_made(name, capsys):
    conn = _conn()
    try:
        with pytest.raises(SystemExit) as exit_:
            cli.main(["--schema", name, "migrate"])
        assert exit_.value.code == 2 and "argument --schema" in capsys.readouterr().err
        with pytest.raises(ValueError, match="expected a lowercase Postgres identifier"):
            Ledger.connect(schema=name)
        assert _schemas_like(conn, name[:63]) == []  # on main: `MySchema` made, then stuck at migration 0007
    finally:
        for n in _schemas_like(conn, name[:63]):
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(n)))
        conn.close()


def test_the_refusal_says_which_argument_and_what_it_expects(capsys):
    with pytest.raises(SystemExit):
        cli.main(["--schema", MIXED, "migrate"])
    err = capsys.readouterr().err
    assert f"argument --schema: {MIXED!r}: expected a lowercase Postgres identifier (letters, digits and _)" in err


@pytest.fixture
def mixed():
    """A ledger in a mixed-case schema reached around the refusal (made by hand, its search_path set), migrated: on
    `main` its `init_schema` fails at 0007 (DY-7: `current_schema()::regnamespace` folds the case)."""
    schema = f"{MIXED}_{isolation.RUN}"
    conn = _conn()
    conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
    conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
    try:
        yield Ledger(conn, schema)
    finally:
        conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))
        conn.close()


def test_a_mixed_case_schema_reached_by_hand_migrates_and_names_what_holds_its_locks(mixed):
    """DY-7: migration 0007 and `migrate._blocker` cast `current_schema()` to `regnamespace`, which folds its case."""
    mixed.init_schema()  # on main: InvalidSchemaName at 0007, `schema "receipt_test_m462_..." does not exist`
    assert migrate.version(mixed.conn) == migrate.latest_version()
    holder = _conn()
    try:
        holder.execute(sql.SQL("BEGIN; LOCK TABLE {} IN ACCESS SHARE MODE").format(sql.Identifier(mixed.schema(), "records")))
        with mixed.conn.transaction():
            named = migrate._blocker(mixed.conn)  # on main: InvalidSchemaName
        assert f"backend pid {holder.info.backend_pid}" in named and "records" in named
    finally:
        holder.close()


def test_a_mixed_case_schema_is_not_read_as_dropped(mixed):
    """ED-3: the checks for a dropped schema (`to_regnamespace`) answered NULL for a mixed-case name, not an error: a
    webhook round said `gone` for a schema that is there. `removed` here: the schema is found, its endpoint isn't."""
    mixed.init_schema()
    assert Webhook(mixed.schema(), lambda conn: None).round(mixed.conn, force=True).outcome == "removed"  # main: gone


# A cast of text to a namespace or a relation parses the text as a name: unquoted, a mixed-case one is another or none.
_CAST = re.compile(r"to_reg(?:namespace|class)\(|::reg(?:namespace|class)\b")
_SAFE_ARG = re.compile(r"\s*(?:quote_ident\(|format\('%%?I|'[^']*'\))")      # quoted, built with %I, or a literal
_SAFE_BEFORE = re.compile(r"(?:quote_ident\((?:[^()]|\([^()]*\))*\)|format\('%%?I(?:[^()]|\([^()]*\))*\)|'[^']*')$")  # the same, before a `::` cast


def test_every_name_cast_to_a_namespace_or_relation_is_quoted():
    """ED-3: `'Name'::regnamespace`, `to_regnamespace('Name')` and the `regclass` forms parse the text as a name, so a
    mixed-case schema's reads as another schema, or as none (a webhook round `gone`, a tenant refused, `crypto.sql`'s
    key swap never done). Each such cast in the shipped code takes a literal, `quote_ident(...)` or `format('%I...')`."""
    unquoted = []
    for folder in ("receiptdb", "ee/receiptdb_ee"):
        for path in sorted((ROOT / folder).rglob("*")):
            if path.suffix not in (".py", ".sql"):
                continue
            for n, line in enumerate(path.read_text().splitlines(), 1):
                for m in _CAST.finditer(line):
                    ok = (_SAFE_ARG.match(line, m.end()) if m.group().startswith("to_")
                          else _SAFE_BEFORE.search(line[:m.start()]))
                    if not ok:
                        unquoted.append(f"{path.relative_to(ROOT)}:{n}: {line.strip()}")
    assert unquoted == []
