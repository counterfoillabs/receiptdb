"""GK-1's guard: the shipped code reads no table with `*`. A prepared `SELECT *` (or `RETURNING *`, or `alias.*`) from a
table fails with 0A000 on every connection that prepared it once a migration adds a column, so statements name their
columns (`receiptdb/columns.py`, `receiptdb_ee/columns.py`).

The statements are read as Python joins them (`ast`: adjacent literals one string, an f-string's or a `+` chain's code
parts as `{...}`), so a statement split across lines is one text. `*` may still read a shape the statement fixes itself:
a subquery's or a CTE's whose outer select names its columns, a function's (`FROM unnest(...)`), and what an
`INSERT ... SELECT *` copies (no result returned). A subquery or CTE that reads a table with `*` makes its own name a
table for the select around it: `WITH x AS (SELECT * FROM records) SELECT * FROM x` goes stale like the table. A
relation the code puts in (`FROM {}`, `FROM {table}`) counts as a table."""

import ast
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SHIPPED = [ROOT / "receiptdb", ROOT / "ee" / "receiptdb_ee"]
_CREATE = re.compile(r"CREATE\s+(?:UNLOGGED\s+|TEMP(?:ORARY)?\s+)?(?:TABLE|VIEW)\s+(?:IF\s+NOT\s+EXISTS\s+)?"
                     r"(?:[\w\"{}]+\.)?\"?(\w+)", re.I)
_IDENT = r'(?:"[^"]+"|\{[^{}]*\}|\w+)'
_REL = re.compile(rf"(?:{_IDENT}\.)?{_IDENT}")
_ALIAS = re.compile(rf"\s+(?:AS\s+)?({_IDENT})", re.I)
_LEAD = re.compile(r"\s*(?:,|(?:(?:NATURAL|CROSS|LEFT|RIGHT|FULL|INNER|OUTER)\s+)*JOIN\b|FROM\b)?\s*(?:LATERAL\s+|ONLY\s+)?",
                   re.I)
_END = re.compile(r"(?:WHERE|GROUP|ORDER|LIMIT|OFFSET|UNION|EXCEPT|INTERSECT|HAVING|WINDOW|FOR|RETURNING|ON\s+CONFLICT)\b",
                  re.I)
_NEXT = re.compile(r"(?:,|(?:(?:NATURAL|CROSS|LEFT|RIGHT|FULL|INNER|OUTER)\s+)*JOIN\b)", re.I)
_KEYWORDS = {"on", "using", "where", "join", "left", "right", "inner", "outer", "full", "cross", "lateral", "natural",
             "group", "order", "limit", "offset", "union", "as", "with", "ordinality", "tablesample", "for", "having",
             "window", "except", "intersect", "returning"}


def tables() -> set[str]:
    names = set()
    for base in SHIPPED:
        for f in [*base.rglob("*.sql"), *base.rglob("*.py")]:
            names |= {m.group(1).lower() for m in _CREATE.finditer(f.read_text())}
    return names


def _text(node) -> str | None:
    """A string node's text as Python builds it: an f-string's code parts and a `+` chain's non-literals as `{...}`."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return "".join(v.value if isinstance(v, ast.Constant) else "{" + ast.unparse(v.value) + "}" for v in node.values)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = _text(node.left), _text(node.right)
        if left is None and right is None:
            return None
        return ((left if left is not None else "{" + ast.unparse(node.left) + "}")
                + (right if right is not None else "{" + ast.unparse(node.right) + "}"))
    return None


def statements(source: str) -> list[str]:
    """Every string the module builds, outermost only (a `+` chain once, not each part)."""
    out, inner = [], set()
    for node in ast.walk(ast.parse(source)):
        if id(node) in inner:
            continue
        text = _text(node)
        if text is not None:
            out.append(text)
            inner |= {id(n) for n in ast.walk(node)}
    return out


def _name(rel: str) -> str:
    """A relation's own name: the schema dropped, unquoted, lowercase; `{}` for one the code puts in."""
    last = re.findall(_IDENT, rel)[-1]
    return "{}" if last.startswith("{") else last.strip('"').lower()


def _alias(text: str, k: int) -> tuple[str | None, int]:
    a = _ALIAS.match(text, k)
    if a and a.group(1).strip('"').lower() not in _KEYWORDS and not a.group(1).startswith("{"):
        return a.group(1).strip('"').lower(), a.end()
    return None, k


def _close(text: str, i: int) -> int:
    """The index after the parenthesis that closes the one at `i`."""
    depth = 0
    for j in range(i, len(text)):
        depth += {"(": 1, ")": -1}.get(text[j], 0)
        if depth == 0:
            return j + 1
    return len(text)


def _level(text: str, start: int, end: int):
    """The positions in text[start:end] outside parentheses."""
    depth = 0
    for j in range(start, end):
        c = text[j]
        if c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
        elif depth == 0:
            yield j


def _word_at(text: str, j: int, pattern: re.Pattern) -> bool:
    return (j == 0 or not (text[j - 1].isalnum() or text[j - 1] == "_")) and bool(pattern.match(text, j))


def _from_items(text: str, start: int, end: int) -> list[tuple[str, str | None]]:
    """(relation, alias) for each FROM item and JOIN at the top level of text[start:end]; a subquery's relation is
    `(sub)`, a function's `fn()`."""
    items, j = [], start
    while j < end:
        j = _LEAD.match(text, j).end()
        if j >= end:
            break
        if text[j] == "(":
            k, rel = _close(text, j), "(sub)"
        else:
            r = _REL.match(text, j)
            if not r:
                j += 1
                continue
            k, rel = r.end(), r.group(0)
            p = re.compile(r"\s*\(").match(text, k)
            if p:  # a function
                k, rel = _close(text, p.end() - 1), "fn()"
        alias, k = _alias(text, k)
        items.append((rel, alias))
        # on to the next item, past an ON or USING condition at this level
        j = next((x for x in _level(text, k, end) if _word_at(text, x, _NEXT)), end)
    return items


def _selects(text: str):
    """(select start, list start, FROM index or None, end of its level) of each SELECT in `text`."""
    for m in re.finditer(r"\bSELECT\b", text, re.I):
        depth, end = 0, len(text)
        for j in range(m.end(), len(text)):
            if text[j] == "(":
                depth += 1
            elif text[j] == ")":
                if depth == 0:
                    end = j
                    break
                depth -= 1
        frm = next((j for j in _level(text, m.end(), end) if _word_at(text, j, re.compile(r"FROM\b", re.I))), None)
        yield m.start(), m.end(), frm, end


def _star_hits(text: str, list_start: int, frm: int, end: int, stale: set[str]) -> list[str]:
    stop = next((j for j in _level(text, frm + 4, end) if _word_at(text, j, _END)), end)
    rels: dict[str, str] = {}
    for rel, alias in _from_items(text, frm + 4, stop):
        if rel == "fn()":
            continue
        name = alias if rel == "(sub)" else _name(rel)
        if name:
            rels[alias or name] = name
    hits, select_list = [], text[list_start:frm]
    if re.search(r"(?:^\s*(?:ALL\s+|DISTINCT\s+(?:ON\s*\([^()]*\)\s*)?)?|,\s*)\*\s*(?:,|$)", select_list, re.I):
        hits += [f"* FROM {r}" for r in rels.values() if r in stale]
    for m in re.finditer(r'(?<![\w."])(?:\(\s*("[^"]+"|\w+)\s*\)|("[^"]+"|\w+))\.\*', select_list):
        alias = (m.group(1) or m.group(2)).strip('"').lower()
        source = rels.get(alias, alias)
        if source in stale:
            hits.append(f"{m.group(0)} FROM {source}")
    # a whole row: an item that is a relation's name or alias (`SELECT r FROM records r`), a composite of every column
    body = re.sub(r"^\s*(?:ALL\s+|DISTINCT\s+(?:ON\s*\([^()]*\)\s*)?)?", "", select_list, flags=re.I)
    starts = [0, *(j + 1 for j in _level(body, 0, len(body)) if body[j] == ",")]
    for a, b in zip(starts, [*starts[1:], len(body) + 1]):
        item = body[a:b - 1].strip()
        m = re.fullmatch(r'\(?\s*("[^"]+"|\w+)\s*\)?', item)
        if m and m.group(1).strip('"').lower() in rels and rels[m.group(1).strip('"').lower()] in stale:
            hits.append(f"{item} (a whole row) FROM {rels[m.group(1).strip(chr(34)).lower()]}")
    return hits


def _reads_star(sub: str, stale: set[str]) -> bool:
    """Whether a subquery's or CTE's body returns a stale relation's columns through `*`."""
    sub = sub.strip()
    if not re.match(r"SELECT\b", sub, re.I):
        return False
    return any(frm is not None and not sub[:s].rstrip().endswith("(") and _star_hits(sub, ls, frm, end, stale)
               for s, ls, frm, end in _selects(sub))


def stars(text: str, known: set[str]) -> list[str]:
    """Each `*` in `text` that reads a table whole into the statement's result."""
    text = re.sub(r"/\*.*?\*/", " ", text, flags=re.S)  # comments: `SELECT /* c */ *` is `SELECT *`
    text = re.sub(r"--[^\n]*", " ", text)
    found = [m.group(0) for m in re.finditer(r'RETURNING\s+(?:\*|\(?\s*(?:"[^"]+"|\w+)\s*\)?\.\*)', text, re.I)]
    stale = set(known) | {"{}"}
    # `TABLE records`: SELECT * FROM records, as a statement or a set operation's arm
    found += [m.group(0) for m in re.finditer(
        rf"(?:^|[(;]|\bUNION(?:\s+ALL)?|\bEXCEPT|\bINTERSECT)\s*TABLE\s+(?:ONLY\s+)?({_REL.pattern})", text, re.I)
        if _name(m.group(1)) in stale]
    for _ in range(3):  # names that go stale like a table: a CTE or subquery alias whose body reads one with `*`
        for m in re.finditer(rf"({_IDENT})\s+AS\s+(?:NOT\s+)?(?:MATERIALIZED\s+)?\(", text, re.I):
            i = m.end() - 1
            if _reads_star(text[i + 1:_close(text, i) - 1], stale):
                stale.add(m.group(1).strip('"').lower())
        for m in re.finditer(r"\(", text):
            k = _close(text, m.start())
            alias, _ = _alias(text, k)
            if alias and _reads_star(text[m.start() + 1:k - 1], stale):
                stale.add(alias)
    for s, list_start, frm, end in _selects(text):
        if frm is None or text[:s].rstrip().endswith("("):
            continue  # a subquery's or CTE's select: its name carries the shape (`stale`, above)
        if re.search(r"INSERT\s+INTO\s+" + _REL.pattern + r"(?:\s*\([^)]*\))?\s*$", text[:s], re.I):
            continue  # INSERT ... SELECT *: nothing returned
        found += _star_hits(text, list_start, frm, end, stale)
    return found


CAUGHT = [
    "SELECT * FROM records WHERE id = %s",
    "SELECT *, 1 AS x FROM records",
    "SELECT *, extract(epoch FROM now() - at) AS age FROM records WHERE",
    "UPDATE records SET a = 1 RETURNING *",
    "SELECT s.* FROM ee_sync_state s WHERE",
    "SELECT r.*, 1 FROM records AS r",
    "SELECT * FROM {schema}.records",
    'SELECT * FROM "records"',
    "SELECT * FROM {}",
    "SELECT 1, * FROM records",
    "SELECT ALL * FROM records",
    "SELECT records.* FROM records",
    'SELECT "r".* FROM records r',
    "SELECT * FROM unnest(%s::text[]) u JOIN records r ON r.id = u",
    "WITH x AS (SELECT * FROM records) SELECT * FROM x",
    "WITH x AS (SELECT * FROM records) SELECT x.* FROM x",
    "SELECT * FROM (SELECT * FROM records) s",
    "SELECT t.* FROM (SELECT r.* FROM records r) t",
    "UPDATE records r SET a = 1 RETURNING r.*",
    "DELETE FROM records RETURNING records.*",
    "SELECT DISTINCT ON (id) * FROM records",
    "SELECT (r).* FROM records r",
    "SELECT r FROM records r",
    "SELECT r.id, r FROM records r",
    "SELECT /* c */ * FROM records",
    "SELECT -- c\n * FROM records",
    "TABLE records",
    "SELECT 1 UNION ALL TABLE records",
]
SPARED = [
    "SELECT x FROM a CROSS JOIN LATERAL (SELECT * FROM records r WHERE r.id = a.id) r",
    "SELECT * FROM unnest(%s::text[])",
    "INSERT INTO records SELECT * FROM records_stage",
    "INSERT INTO records (id, kind) SELECT * FROM unnest(%s::text[], %s::text[])",
    "WITH readable AS (SELECT p.id FROM records p) SELECT r.* FROM readable r",
    "SELECT * FROM (SELECT id FROM records) s",
    "SELECT count(*) FROM records",
    "SELECT a, count(*) AS n FROM records GROUP BY a",
    "WITH x AS (SELECT * FROM records) SELECT x.id FROM x",
    "SELECT r.id, to_jsonb(r) AS doc FROM records r",
    "SELECT id FROM records",
    "LOCK TABLE records IN SHARE MODE",
    "ALTER TABLE records ADD COLUMN x text",
    "CREATE TABLE IF NOT EXISTS records (id text)",
    "SELECT * FROM unnest(%s::text[]) AS t(r)",
]


def test_the_guard_catches_what_it_should_and_spares_the_rest():
    known = {"records", "ee_sync_state", "records_stage"}
    assert [s for s in CAUGHT if not stars(s, known)] == []
    assert {s: stars(s, known) for s in SPARED if stars(s, known)} == {}


def test_the_guard_reads_a_statement_as_python_joins_it():
    source = '''conn.execute("SELECT * "
             "FROM records WHERE id = %s", (rid,))
conn.execute("SELECT " + cols + " FROM records")
conn.execute(f"SELECT * FROM {schema}.records")'''
    found = [s for t in statements(source) for s in stars(t, {"records"})]
    assert len(found) == 2, found  # the split literal and the f-string; the `+` chain names its columns


def test_no_shipped_statement_reads_a_table_with_a_star():
    known = tables()
    assert {"records", "events"} <= known
    if (ROOT / "ee" / "receiptdb_ee").is_dir():  # the Community export carries no Enterprise tree
        assert {"ee_users", "ee_sync_state"} <= known
    found = {f"{f.relative_to(ROOT)}: {s}" for base in SHIPPED for f in base.rglob("*.py")
             for t in statements(f.read_text()) for s in stars(t, known)}
    assert not found, "name the columns (receiptdb/columns.py, receiptdb_ee/columns.py; GK-1):\n" + "\n".join(sorted(found))
