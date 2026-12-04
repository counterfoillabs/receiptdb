"""The runbooks' drills (M5-22, ADR-0035 point 6, decided 6): each page's marked fences, run for real.

A page marks a fence it shows with `<!-- drill: <step> -->` on the line before it. In the fence, `$ ` starts a command
and the lines up to the next one are what it printed. `receipt …` runs in-process (`cli.main`, the drill's schema
added); `curl … "$RECEIPTDB_URL/v1/…"` runs through the drill's test client, `| jq .a.b` picking a field as jq prints
it. Both sides go through one normaliser (`normalise`), and a line holding only `…` stands for lines left out. A fence
marked `<!-- drill: manual -->` (kubectl, PromQL) is shown and never run.

`RECEIPTDB_DRILL_WRITE=1` writes a real run's output into the page's fences instead of comparing: how a page's output
is made, then read by a person before it is committed.
"""

import json
import os
import re
import shlex
from dataclasses import dataclass, field
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
PAGES = ROOT / "docs" / "runbooks"
VALUES = ROOT / "deploy" / "helm" / "receiptdb" / "values.yaml"
MARK = re.compile(r"^<!-- drill: ([a-z0-9-]+) -->\n```console\n(.*?)^```\n", re.M | re.S)
ELIDED = "…"
WRITE = os.environ.get("RECEIPTDB_DRILL_WRITE") == "1"

_TS = re.compile(r"\d{4}-\d\d-\d\d[T ]\d\d:\d\d:\d\d(?:\.\d+)?(?:Z|[+-]\d\d:?\d\d)?")
# A hold's or retention requirement's ID (`hold_`/`ret_` and 16 random hex digits, ledger.py) whatever its digits: one
# of all decimal digits read as a number to `_ID` and became `hold_<n>` against the page's `hold_<id>` (1 in about 1,850
# holds, (10/16)^16: test_legal_holds on CI, 2026-12-04), and one of all letters stayed itself.
_PREFIXED_ID = re.compile(r"\b(hold|ret)_[0-9a-f]{16}\b")
_ID = re.compile(r"(?<![0-9a-f])(?=[0-9a-f]*[a-f])(?=[0-9a-f]*\d)[0-9a-f]{10,}(?![0-9a-f])")
_D = re.compile(r"\b\d+(?:\.\d+)?\s?(?:ms|s|m|h|d|seconds?|minutes?|hours?|days?)\b")
_N = re.compile(r"\d+(?:\.\d+)?")


# Kept as printed: schema versions and migration files, so a page written before the latest migration fails its drill
# rather than showing an operator numbers no release printed (FR-7); `RECEIPTDB_DRILL_WRITE=1` writes it again.
_LITERAL = re.compile(r"\bversion \d+(?: (?:to|of) \d+)?|\b\d{4}_[a-z0-9_]+\.sql\b")


def normalise(text: str) -> str:
    """Times to `<ts>`, long hex to `<id>`, durations to `<d>`, other numbers to `<n>` (schema versions and migration
    files kept: `_LITERAL`); trailing space dropped."""
    kept: list[str] = []
    text = _LITERAL.sub(lambda m: kept.append(m.group()) or f"\x00{'x' * len(kept)}\x00", text)
    text = _TS.sub("<ts>", text)
    text = _PREFIXED_ID.sub(r"\1_<id>", text)
    text = _ID.sub("<id>", text)
    text = _D.sub("<d>", text)
    text = _N.sub("<n>", text)
    text = re.sub(r"\x00(x+)\x00", lambda m: kept[len(m.group(1)) - 1], text)
    return "\n".join(line.rstrip() for line in text.strip("\n").split("\n"))


def address(dsn: str) -> str:
    """A DSN's `host:port` as the CLI prints it (`receipt config check`, an import's prefix), for `Drill.shown`: a page
    shows a deployment's address (`db.internal:5432`), never the database the drill ran on (FR-3)."""
    import psycopg
    info = psycopg.conninfo.conninfo_to_dict(dsn)
    return f"{info.get('host') or 'localhost'}:{info.get('port') or 5432}"


def threshold(name: str):
    """A value of the chart's `prometheusRule`, so the page's number, the chart's and the drill's are one."""
    return yaml.safe_load(VALUES.read_text())["prometheusRule"][name]


@dataclass
class Command:
    line: str
    expected: str


@dataclass
class Fence:
    step: str
    commands: list[Command] = field(default_factory=list)
    span: tuple[int, int] = (0, 0)


def fences(slug: str) -> list[Fence]:
    text = (PAGES / f"{slug}.md").read_text()
    out = []
    for m in MARK.finditer(text):
        fence = Fence(m.group(1), span=m.span(2))
        for chunk in re.split(r"^(?=\$ )", m.group(2), flags=re.M):
            if chunk.startswith("$ "):
                line, _, rest = chunk.partition("\n")
                fence.commands.append(Command(line[2:], rest.rstrip("\n")))
        out.append(fence)
    return out


def matches(expected: str, actual: str) -> bool:
    """`expected` (the page's) against `actual` (the run's), normalised; a line `…` matches any run of lines."""
    want, got = normalise(expected).split("\n"), normalise(actual).split("\n")
    pattern = "".join(".*?" if w == ELIDED else re.escape(w + "\n") for w in want)
    return re.fullmatch(pattern, "\n".join(got) + "\n", re.S) is not None


_CURL = re.compile(r'^curl -s (?:-H "Authorization: Bearer \$RECEIPTDB_API_KEY" )?"\$RECEIPTDB_URL(/v1/[^"]*)"'
                   r"(?: \| jq (\.[A-Za-z0-9_.]*|-c '\.[a-z_]+\[\] \| \{[a-z_, ]+\}'))?$")


class Drill:
    """Runs a page's fences: `receipt` against `schema`, `curl` through `client` (a TestClient, with `key`)."""

    def __init__(self, slug: str, schema: str, capsys, client=None, key: str | None = None, values=None, shown=None):
        self.slug, self.schema, self.capsys, self.client, self.key = slug, schema, capsys, client, key
        self.values = dict(values or {})  # a page's placeholders (`<hold-id>`) and what the drill made for them
        # what the drill's run names (its own schema, a per-run table, a database's `address`) and the name the page
        # shows for it
        self.shown = {schema: "receipt", **(shown or {})}
        self.fences = {f.step: f for f in fences(slug)}
        self.written: dict[str, list[str]] = {}

    def run_line(self, line: str) -> str:
        for k, v in self.values.items():
            line = line.replace(k, v)
        words = shlex.split(line)
        env = {}
        while words and re.fullmatch(r"RECEIPTDB_[A-Z_]+=\S*", words[0]):  # `NAME=value receipt …`: for this run only
            k, _, v = words.pop(0).partition("=")
            env[k] = v
        if words[:1] == ["receipt"]:  # the drill's schema shows as the default one, `receipt`, an operator's
            saved = {k: os.environ.get(k) for k in env}
            os.environ.update(env)
            try:
                return self._show(self._receipt(words[1:]))
            finally:
                for k, v in saved.items():
                    os.environ.pop(k, None) if v is None else os.environ.__setitem__(k, v)
        if m := _CURL.match(line):
            return self._show(self._curl(m.group(1), m.group(2)))
        raise AssertionError(f"{self.slug}: a drill can't run {line!r}")

    def _show(self, text: str) -> str:
        for actual, page in sorted(self.shown.items(), key=lambda kv: -len(kv[0])):
            text = text.replace(actual, page)
        return text

    def _receipt(self, argv: list[str]) -> str:
        from receiptdb import cli

        self.capsys.readouterr()
        code = None
        try:
            cli.main(["--schema", self.schema, *argv])
        except SystemExit as e:
            code = e.code
        out, err = self.capsys.readouterr()  # the log (stderr) as it went, then what the command printed, then its error
        return err + out + (code + "\n" if isinstance(code, str) else "")

    def _curl(self, path: str, pick: str | None) -> str:
        assert self.client is not None, f"{self.slug}: a curl line needs the drill's client"
        r = self.client.get(path, headers={"Authorization": f"Bearer {self.key}"} if self.key else {})
        body = r.json()
        if pick and pick.startswith("-c "):  # jq -c '.list[] | {a, b}': one compact object per item
            key, fields = re.fullmatch(r"-c '\.([a-z_]+)\[\] \| \{([a-z_, ]+)\}'", pick).groups()
            names = [f.strip() for f in fields.split(",")]
            return "".join(json.dumps({n: item.get(n) for n in names}, separators=(",", ":")) + "\n"
                           for item in body.get(key) or [])
        for k in (pick or ".").strip(".").split("."):
            if k:
                body = body.get(k) if isinstance(body, dict) else None
        return json.dumps(body, indent=2) + "\n"

    def step(self, name: str) -> list[str]:
        """Run the fence `name`'s commands, assert each printed what the page shows (or note it, in write mode)."""
        fence = self.fences.get(name)
        assert fence is not None, f"docs/runbooks/{self.slug}.md has no fence marked <!-- drill: {name} -->"
        outs = []
        for c in fence.commands:
            actual = self.run_line(c.line)
            outs.append(actual)
            if not WRITE:
                assert matches(c.expected, actual), (
                    f"docs/runbooks/{self.slug}.md, step {name}, `{c.line}`:\n--- the page shows\n{c.expected}\n"
                    f"--- the run printed\n{actual}")
        self.written[name] = outs
        return outs

    def finish(self) -> None:
        """In write mode, write each run step's output into the page; otherwise check every non-manual step ran."""
        if not WRITE:
            unrun = set(self.fences) - set(self.written) - {"manual"}
            assert not unrun, f"docs/runbooks/{self.slug}.md: fences the drill never ran: {sorted(unrun)}"
            return
        path = PAGES / f"{self.slug}.md"
        text = path.read_text()
        for f in sorted(self.fences.values(), key=lambda f: f.span[0], reverse=True):
            if f.step not in self.written:
                continue
            body = "".join(f"$ {c.line}\n{o.rstrip()}\n" if o.strip() else f"$ {c.line}\n"
                           for c, o in zip(f.commands, self.written[f.step]))
            text = text[:f.span[0]] + body + text[f.span[1]:]
        path.write_text(text)
