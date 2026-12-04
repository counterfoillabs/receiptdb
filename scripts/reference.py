"""Render the command-line, HTTP and configuration references from the code, so they can't drift (roadmap M1-13, docs
audit D-1): `docs/cli.md` from the argparse parsers of `receipt` and `receipt-ee`, by task (`TASKS`), `docs/http-api.md`
from the server's routes, their scopes and their request models, `docs/dsr-openapi.json`, the DSR
target's published OpenAPI document (roadmap M3-09), and `docs/configuration.md` from `receiptdb.config`'s registry,
one table per area (M6-24 piece 6). `tests/test_reference.py` fails when a
committed file differs from what this renders; then run

    python scripts/reference.py

and commit the result. Needs `receiptdb[server]` (FastAPI) and, for the Enterprise sections, receiptdb_ee.
"""

import re
import argparse
import os
import sys
import types
import typing
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "ee"))

HEADER = "<!-- Rendered by scripts/reference.py from the code; edit the code, then re-run it. -->"


def clean_environment() -> None:
    """Render with the defaults, whatever this shell has set (a parser default may come from a setting)."""
    for name in list(os.environ):
        if name.startswith("RECEIPTDB_") or name in ("USER", "ANTHROPIC_API_KEY", "OPENAI_API_KEY"):
            del os.environ[name]


# ---------------------------------------------------------------------- command line


def _cell(text) -> str:
    return str(text).replace("|", "\\|").replace("\n", " ")


def _prose(text) -> str:
    """A table cell of prose: `<` outside a code span becomes `&lt;`, or GitHub takes `<model>` for a tag and drops the
    words (roadmap M6-04: `docs/cli.md` lost eight placeholders that way)."""
    parts = _cell(text).split("`")
    return "`".join(p if i % 2 else p.replace("<", "&lt;") for i, p in enumerate(parts))


def _help(action) -> str:
    text = action.help or ""
    try:
        text = text % {"default": action.default, "choices": ", ".join(map(str, action.choices or ())), "prog": ""}
    except (KeyError, TypeError, ValueError):
        pass
    return text


def _default(action) -> str:
    if action.default in (None, False, argparse.SUPPRESS) or action.nargs == 0:
        return ""
    if isinstance(action.default, (list, tuple)):
        return ", ".join(map(str, action.default))
    if action.default == "":
        return "empty"
    return f"`{action.default}`"


def _name(action) -> str:
    if action.option_strings:
        name = ", ".join(action.option_strings)
        if action.nargs != 0 and not isinstance(action, argparse._VersionAction):
            metavar = action.metavar or action.dest.upper()
            name += f" {metavar}"
        return f"`{name}`"
    return f"`{action.metavar or action.dest}`"


def _arguments(parser) -> list[str]:
    rows = []
    for action in parser._actions:
        if isinstance(action, (argparse._HelpAction, argparse._SubParsersAction)):
            continue
        meaning = _help(action)
        if action.choices and not isinstance(action, argparse._SubParsersAction):
            meaning += (": " if meaning else "") + "one of " + ", ".join(f"`{c}`" for c in action.choices)
        if action.required and action.option_strings:
            meaning += " (required)"
        rows.append(f"| {_name(action)} | {_cell(_default(action))} | {_prose(meaning)} |")
    if not rows:
        return []
    return ["| Argument | Default | Meaning |", "|---|---|---|", *rows, ""]


def _usage(parser) -> str:
    """The usage line on one line: argparse wraps long ones differently from one Python version to the next."""
    formatter = argparse.HelpFormatter(parser.prog, width=10_000)
    formatter.add_usage(parser.usage, parser._actions, parser._mutually_exclusive_groups)
    return formatter.format_help().strip().removeprefix("usage: ")


def _subcommands(parser) -> dict:
    """A parser's commands, name to parser, in declaration order, with each one's help line."""
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            helps = {a.dest: a.help for a in action._choices_actions}
            return {name: (sub, helps.get(name)) for name, sub in action.choices.items()}
    return {}


def _command(sub, path: str, help_text, shared: tuple = ()) -> list[str]:
    """One command's section and its own commands' (`receipt index build`), nested ones flattened. The arguments every
    one of its commands takes alike (three or more: `receipt import`'s) are listed once, here, and not under each."""
    out = [f"### `{path}`", ""]
    if help_text:
        text = help_text.rstrip(".")
        out += [text[0].upper() + text[1:] + ".", ""]
    out += [f"    {_usage(sub)}", ""]
    rows = [r for r in _arguments(sub)[2:-1] if r not in shared]
    if rows:
        out += ["| Argument | Default | Meaning |", "|---|---|---|", *rows, ""]
    if sub.epilog:  # what the command's result rests on, after its arguments (`-h` prints it there too)
        out += [sub.epilog, ""]
    children = _subcommands(sub)
    common: tuple = ()
    if len(children) > 1:
        tables = [_arguments(child)[2:-1] for child, _ in children.values()]
        common = tuple(r for r in tables[0] if all(r in t for t in tables[1:]))
        if len(common) >= 3:
            out += [f"Every `{path}` command takes these:", "", "| Argument | Default | Meaning |", "|---|---|---|",
                    *common, ""]
        else:
            common = ()
    for name, (child, child_help) in children.items():
        out += _command(child, f"{path} {name}", child_help, common)
    return out


def _parser_section(parser, prog: str) -> list[str]:
    out = [f"## `{prog}`", ""]
    if parser.description:
        out += [parser.description, ""]
    out += [f"    {_usage(parser)}", ""]
    own = _arguments(parser)
    if own:
        out += ["Options before the command:", "", *own]
    return out


# The commands by what they're for (M6-24 piece 6): every top-level command of both CLIs in one task, in this order
# (tests/test_reference.py checks the list against the parsers).
TASKS = [
    ("Set up and run", ["receipt serve", "receipt migrate", "receipt status", "receipt config", "receipt support-bundle",
                        "receipt mcp", "receipt completion", "receipt-ee license", "receipt-ee completion"]),
    ("Load content", ["receipt ingest", "receipt import", "receipt-ee sync", "receipt-ee connectors"]),
    ("Search and answer", ["receipt search", "receipt ask", "receipt explain", "receipt follow-up", "receipt approve",
                           "receipt approvals", "receipt answers"]),
    ("The embedding model and the search index", ["receipt embed-model", "receipt index"]),
    ("Withdraw, release and relabel", ["receipt impact", "receipt retract", "receipt release", "receipt relabel"]),
    ("Erasure, holds and personal data", ["receipt erase", "receipt verify-erasure", "receipt hold", "receipt retention",
                                          "receipt dsr", "receipt pii", "receipt hashes", "receipt ledger", "receipt-ee master-key",
                                          "receipt-ee keys"]),
    ("Audit, events and evidence", ["receipt audit", "receipt verify-receipt", "receipt events", "receipt feed", "receipt archive-events", "receipt webhook",
                                    "receipt-ee verify-log", "receipt-ee anchor-log", "receipt-ee archive-log",
                                    "receipt-ee export-audit", "receipt-ee verify-export", "receipt-ee report",
                                    "receipt-ee keygen"]),
    ("Tenants, keys and directories", ["receipt-ee tenant", "receipt-ee key", "receipt-ee scim-token",
                                       "receipt-ee groups", "receipt-ee authz", "receipt-ee webhook", "receipt-ee quota",
                                       "receipt-ee usage"]),
]


def render_cli() -> str:
    from receiptdb.cli import build_parser

    lines = [HEADER, "# Command-line reference", "",
             "Every command and flag of `receipt` (ReceiptDB) and `receipt-ee` (ReceiptDB Enterprise), from the",
             "code. Settings both read from the environment are in [configuration.md](configuration.md); `--dsn`",
             "and `--schema` override `RECEIPTDB_DSN` and `RECEIPTDB_SCHEMA` for one command. A default shown",
             "here is the one with no setting set.", "",
             "## Scripting", "",
             "- **`--json`**: every command that prints a result takes it and prints that result as JSON on stdout (an",
             "  object, an array, or for `index` and the `webhook dead-letters` list of both CLIs one",
             "  object per line); progress and notes go to stderr. `audit` and `events` always print JSON Lines; `serve`,",
             "  `mcp` and `completion` print no result;",
             "  `receipt-ee anchor-log`, `quota` and the `webhook` endpoint commands always print JSON.",
             "- **Exit status**: `0` the command did what it was asked; `1` it ran and couldn't (a check failed, such as",
             "  `verify-erasure` (a leftover, a listed record that isn't a tombstone, or a tool that refused), `verify-receipt`,",
             "  `receipt-ee verify-log` or `config check`; a request was refused; `prune` refused over",
             "  its limit; an `ingest` or `import` held files or points, its report written all the same; a deferred erasure",
             "  `retention` couldn't complete, the others completed all the same (over HTTP, `POST /v1/retention/complete`",
             "  answers 500 with `completed_erasures` and `failed`); the database or a model couldn't be",
             "  reached; `--schema` or `--tenant` names a schema nothing has written to, refused before anything reads or",
             "  writes there: only `ingest`, `import`, `migrate`, `embed-model set`, `receipt-ee sync` and the server create a ledger); `2` a usage error (an unknown command or flag,",
             "  an argument missing); `3` `verify-receipt` found nothing changed but couldn't re-hash all of the lineage (a",
             "  record erased, one sealed that can't be opened here, or a source its content hash can't vouch for (unkeyed,",
             "  or keyed under a secret this process doesn't have); its notes say which, an erased one with its erasure's time",
             "  and, for a single erasure at that time while the log keeps its event, its certificate), `verify-erasure` found",
             "  no leftovers but the erasure isn't complete (a tool's deletion of traces, a held-back completion or a record a",
             "  detector linked and nobody has confirmed, each listed as not yet done and counted on its first line), and",
             "  `receipt-ee sync` had retractions refused; `75` a retract, relabel or erasure of more than 20,000 records",
             "  found no large-cascade slot (`--no-wait`, or none within `RECEIPTDB_CASCADE_TIMEOUT`, 600 s unset, while",
             "  it waited for one), or an erasure by subject (`erase`, `hold release`, `retention`'s completions) whose",
             "  separate key store (`RECEIPTDB_KEYSTORE_DSN`, Enterprise) didn't answer within 5 s: nothing changed, retry;",
             "  `4` `index prune` took part of what is no longer active out of what search reads and left the rest to",
             "  another run holding a ledger (the server's worker), after waiting 600 s for it: work is left, whether or not",
             "  this run took any out (0 included); it says how much is left, and goes on with the indexes and the other",
             "  schemas;",
             "  `130` interrupted.",
             "- **Errors**: one line on stderr, `receipt: error: <what went wrong>` (`receipt-ee: error: ...`), and no",
             "  traceback; a traceback is a bug.",
             "- **Completion**: `source <(receipt completion bash)` in bash, the same under `zsh` after",
             "  `autoload -U compinit && compinit`; `receipt-ee completion` likewise. The script is generated from the",
             "  commands below, so it is never behind them: commands, options and their fixed values are completed, and",
             "  anywhere else (a path, `--out`) the shell completes file names.",
             "- **Tenants**: `--tenant NAME` on `ingest`, `import`, `search`, `ask`, `embed-model` and `pii candidates`,",
             "  `promote`, `dismiss` and `scan` is the same as `--schema` with the tenant's schema (Enterprise;",
             "  `receipt-ee tenant list` shows both).", ""]
    parsers = {"receipt": build_parser()}
    try:
        from receiptdb_ee.cli import build_parser as build_ee_parser
        parsers["receipt-ee"] = build_ee_parser()
    except ImportError:
        pass
    commands = {f"{prog} {name}": entry for prog, parser in parsers.items()
                for name, entry in _subcommands(parser).items()}
    placed = [c for _, names in TASKS for c in names]
    unplaced = [c for c in commands if c not in placed]
    assert not unplaced, f"commands in no task of scripts/reference.py's TASKS: {unplaced}"
    tasks = [(title, [c for c in names if c in commands]) for title, names in TASKS]
    tasks = [(title, names) for title, names in tasks if names]
    index = ["## Commands by task", ""]
    for title, names in tasks:
        index.append(f"- **[{title}](#{_slug(title)})**: " + ", ".join(f"[`{c}`](#{_slug(f'`{c}`')})" for c in names))
    lines[8:8] = [*index, ""]  # after the opening paragraph
    for prog, parser in parsers.items():
        lines += _parser_section(parser, prog)
    for title, names in tasks:
        lines += [f"## {title}", ""]
        for c in names:
            sub, help_text = commands[c]
            lines += _command(sub, c, help_text)
    return "\n".join(lines).rstrip() + "\n"


# ---------------------------------------------------------------------- configuration


CONFIG_INTRO = """Everything is configured with environment variables. In the quick-start kit they live in
`deploy/quickstart/.env`, and every `RECEIPTDB_*` line there reaches the server (the compose file loads it as `env_file`).
Four are the kit's own, read by Docker Compose and never by the server: `RECEIPTDB_IMAGE` and `RECEIPTDB_VERSION`
(the image `setup.sh` chose) and `RECEIPTDB_PORT` and `RECEIPTDB_PG_PORT` (the host ports, 8321 and 54329);
`receipt config check` leaves them alone.

Every variable below is defined once, in `receiptdb.config`, and read through it by the server, the CLI,
the MCP server and Enterprise, so a setting means the same thing wherever it is read. The rules: an
empty value counts as unset (the default applies); switches take `on` or `off` (also `1`/`0`,
`true`/`false`, `yes`/`no`); choices and switches are case-insensitive; a value that doesn't parse
(`RECEIPTDB_POOL_SIZE=ten`, `RECEIPTDB_POOLER=statement`) stops the start with a message naming the
variable, rather than silently meaning its default.

**Secrets from files.** Every secret setting can be read from a file instead: `NAME_FILE` holding a path
means the value is the file's contents, without its trailing newline (the Docker and Kubernetes convention, and
what Vault Agent and the Secrets Store CSI driver write; [ops/security.md](ops/security.md#secrets-from-vault)). It
holds for every variable this page calls a secret, Community's and Enterprise's and the other services' alike
(`RECEIPTDB_DSN_FILE`, `RECEIPTDB_API_KEY_FILE`, `RECEIPTDB_LICENSE_FILE`, `RECEIPTDB_MASTER_KEY_FILE`,
`ANTHROPIC_API_KEY_FILE`, `VAULT_TOKEN_FILE`, ...), and for no other: `RECEIPTDB_SIGNING_KEY` is a path already.
Setting both a variable and its `_FILE` is an error. The connection strings (`RECEIPTDB_DSN`,
`RECEIPTDB_DIRECT_DSN`, `RECEIPTDB_KEYSTORE_DSN`) are read from their file at each new connection, so a password
rotated in the file reaches the next connection without a restart; the Enterprise connectors' tokens
(`GOOGLE_ACCESS_TOKEN`, `GRAPH_ACCESS_TOKEN`, `SHAREPOINT_ACCESS_TOKEN`, `SLACK_BOT_TOKEN`, `CONFLUENCE_API_TOKEN`, `AZURE_STORAGE_ACCESS_TOKEN`) are read from their file again
whenever the source answers 401 (Slack: says the token is invalid), and the object stores' keys (`AWS_*`,
`AZURE_STORAGE_SAS_TOKEN`, `AZURE_STORAGE_KEY`) at every request, so a rotated token reaches a running sync; every other file is read when the value
is, which for the server means at its start (a rotated API key or licence still needs a rollout). `--dsn` on the
command line wins over `RECEIPTDB_DSN_FILE`.

## Checking the configuration

    receipt config check              # every setting, secrets redacted, plus the database
    receipt config check --offline    # without connecting
    receipt config check --json

`receipt config check` parses every setting, prints each with its source (set, file or default) and secrets
redacted (a DSN keeps everything but its password), and reports the combinations that don't work
together: a transaction pooler without `RECEIPTDB_DIRECT_DSN`, a webhook URL without its secret, an
OIDC issuer without an audience, a signing key file that doesn't exist, a `RECEIPTDB_*` name that isn't
a setting (a typo would otherwise mean its default), a `_FILE` that can't be read or is set beside its variable, a
`_FILE` for a setting that has none (`AWS_REGION_FILE`: not read),
the Vault settings a Vault-held master key needs ([enterprise/key-management.md](enterprise/key-management.md#hashicorp-vault)), and the warnings the server logs at start (no API
key, no subject secret). Unless `--offline`, it then connects to `RECEIPTDB_DSN` as the server would
and reports the PostgreSQL and pgvector versions, the schema's version against this release's, and the
pooler probe the server runs at start ([ops/postgres.md](ops/postgres.md#connection-poolers)), and whether a
synchronous standby confirms each commit (`replication`; it warns, as the server's start does, when commits don't wait
for one: `synchronous_commit` off or local, or streaming standbys none of which is synchronous,
[ops/postgres.md](ops/postgres.md#high-availability)); it warns on a live
retention requirement with no records of its kind yet (a misnamed kind defers nothing); it creates
nothing. Exit status 1 when anything is an error, so it can gate a deployment.

A URL setting is printed cut to its scheme, host and port, its path as a number of segments, and `?…` or `#…` for a
query or a fragment (`https://hec.example:8088/…(2 segments)?…`): a receiver's credential rides in the user part, the
query or the path (a Slack webhook's), and this output is pasted into tickets too. A value that isn't an `http`,
`https`, `tcp`, `tls` or `udp` URL with a host (`user:pass@host:8088`) is printed as `set (not shown: …)`."""

# What a table's area says before and after its rows, the page's prose that isn't one setting's (keyed by
# receiptdb.config.AREAS).
AREA_BEFORE = {
    "model": """The model-backed features (`receipt ask` and `--reanswer`, grounding with `RECEIPTDB_GROUNDING=model`, the
model injection scanner) use one configured model, `RECEIPTDB_MODEL`. Memory extraction for `/v1/memory`
has its own setting, `RECEIPTDB_MEMORY_MODEL`, and runs only when it is set: an embedder alone never
calls a model. Nobody needs an Anthropic key unless they choose Claude. What each feature sends where is
listed in [ops/security.md](ops/security.md#what-leaves-your-network).""",
    "mcp": """Over stdio (`receipt mcp`), or over streamable HTTP at `POST /mcp` on the API whenever
`RECEIPTDB_EMBED_MODEL` is set (`RECEIPTDB_MCP=off` removes it). The endpoint is authenticated like `/v1`
(the API key, an Enterprise scoped key or an SSO token) and each tool acts as that caller: a signed-in
user searches as themselves; a key without a fixed identity acts as `RECEIPTDB_MCP_PRINCIPALS`.""",
}
AREA_AFTER = {
    "server": """Port and bind address are `receipt serve --host --port` (default `127.0.0.1:8321`; the images use
`0.0.0.0:8321` inside the container).""",
    "model": """Content sent to a model is filtered by its egress labels. The destination is `anthropic`, `openai` or `aws`; `local`
for an endpoint whose host is this machine's loopback (`localhost`, `127.0.0.1`, `::1`), an `ollama:` model's by
default; and `ollama` for an `ollama:` model elsewhere. An `ollama:` model or embedder never takes `OPENAI_BASE_URL` or
`OPENAI_API_KEY`, which belong to OpenAI's tools. `receipt ask` retrieves only passages the model may be sent. A
grounding model (`RECEIPTDB_GROUNDING=model`) is sent nothing when the answer's or a passage's labels don't allow it: the
answer is checked in the process (`lexical@1`) and the verdict's `withheld` names the destination and those records.
The memory model is shown only memories it may be sent, and a `/v1/memory/add` whose labels don't allow it, or the
embedder, is refused (400, `EgressError`) before either is called. An embedder that calls an endpoint has a
destination too (`openai`, `ollama`, or `local` on this machine): a record whose labels don't allow it is never sent
to it, and `receipt ingest` with such labels and embedder stops before reading a file; one in the process
(sentence-transformers, `hash`) sends nothing. The scanners have destinations too: `lakera`, an `http`
service's `RECEIPTDB_SCAN_HTTP_DESTINATION` (`scanner`), `pii`'s `RECEIPTDB_PII_DESTINATION` (`presidio`) for the
analyzer service, and `local` for `heuristics`, `prompt-guard` and `pii` in the process
([guides/content-safety.md](guides/content-safety.md#scanning-new-sources)).""",
    "development": """The test suites' own variables (the `RECEIPTDB_TEST_` and hunt switches) are described in
the Makefile (the test runner reads them, not the product).""",
}


def _config_default(members) -> str:
    """The Default column: the row's own text when it has one, else the registered default (`none` when unset); a
    row of several settings gives each one's, in the order they are named."""
    head = members[0]
    if head.shown_default is not None:
        return head.shown_default
    shown = [f"`{m.default}`" if m.default is not None else "none" for m in members]
    return shown[0] if len(set(shown)) == 1 else ", ".join(shown)


def _config_secret(members) -> str:
    secret = [m for m in members if m.secret]
    if len(secret) == len(members):
        return "yes"
    return ", ".join(f"`{m.name}`" for m in secret)


def _config_table(area: str) -> list[str]:
    from receiptdb import config

    rows = ["| Variable | Default | Secret | Edition | Meaning |", "|---|---|---|---|---|"]
    for head in config.SETTINGS.values():
        if head.area != area or head.row:
            continue
        members = [head] + [s for s in config.SETTINGS.values() if s.row == head.name]
        assert len({m.edition for m in members} | {m.area for m in members}) == 2, f"{head.name}'s row: one area and edition"
        rows.append(f"| {', '.join(f'`{m.name}`' for m in members)} | {_cell(_config_default(members))} | "
                    f"{_config_secret(members)} | {config.EDITIONS[head.edition]} | {_prose(head.description)} |")
    return rows


def render_configuration() -> str:
    """docs/configuration.md from receiptdb.config (M6-24 piece 6): the rules, then one table per area, in the
    registry's order, each setting's default, whether it is a secret, its edition and what it means."""
    from receiptdb import config

    unknown = {s.name: s.area for s in config.SETTINGS.values() if s.area not in config.AREAS}
    assert not unknown, f"settings whose area receiptdb.config.AREAS doesn't name: {unknown}"
    classes = {cls: ", ".join(f"`{n}`" for n in sorted(s.name for s in config.SETTINGS.values()
                                                        if not s.secret and config.show_class(s) == cls))
               for cls in ("present", "url")}
    lines = [HEADER, "# Configuration reference", "", CONFIG_INTRO, "",
             "## What the support bundle shows of each setting", "",
             "The support bundle ([ops/monitoring.md](ops/monitoring.md#the-support-bundle)) shows every setting by a "
             "class written beside", "it in `receiptdb.config`, which a new setting can't be added without:", "",
             "- **present**: only whether it is set, where from (`environment`, `file`, `default`) and whether the value "
             "ends in", "  whitespace (a `_FILE`'s common fault); a list that isn't secret, its item count; never the "
             "value nor its length. Every secret on this page,",
             f"  and these, which name a person, an account or a group: {classes['present']}.",
             "- **url**: the scheme, the host and the port, the path as its number of segments, and whether a query and "
             "a fragment", "  are there, as `config check` prints them above; a value that isn't such a URL is shown as "
             f"**present**: {classes['url']}.",
             "- **value**: as configured: every other setting.", "",
             "## The settings by area", "",
             "One table per area. **Secret**: keep it in a secrets manager rather than an image or a chart's values "
             "([ops/security.md](ops/security.md#secrets-and-configuration)),",
             "as you would the file `RECEIPTDB_SIGNING_KEY` names; a row naming several settings lists those that are. "
             "**Edition**: `Enterprise` settings apply only to",
             "ReceiptDB Enterprise ([enterprise/README.md](enterprise/README.md) says how each feature behaves); "
             "Community's apply in both. See [ops/deploy.md](ops/deploy.md) for production sizing, TLS and backups.", "",
             *(f"- [{title}](#{_slug(title)})" for title in config.AREAS.values()), ""]
    for area, title in config.AREAS.items():
        lines += [f"## {title}", ""]
        if area in AREA_BEFORE:
            lines += [AREA_BEFORE[area], ""]
        lines += [*_config_table(area), ""]
        if area in AREA_AFTER:
            lines += [AREA_AFTER[area], ""]
    return "\n".join(lines).rstrip() + "\n"


def _slug(heading: str) -> str:
    """GitHub's anchor for a heading: lowercased, punctuation but `-` and `_` dropped, spaces as `-`."""
    return re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-")


# ---------------------------------------------------------------------- HTTP


def _type(annotation) -> str:
    if typing.get_origin(annotation) in (typing.Union, types.UnionType):  # `X | None` reads alike on every Python (3.12 reprs it `Optional[X]`)
        args = [x for x in typing.get_args(annotation) if x is not type(None)]
        if len(args) == 1 and len(typing.get_args(annotation)) == 2:
            inner = repr(args[0])  # a class keeps its module (`datetime.datetime`), as the repr of the whole union does
            for junk in ("typing.", "<class '", "'>", "receiptdb.server.", "receiptdb_ee.scim."):
                inner = inner.replace(junk, "")
            return f"{inner} | None"
    text = getattr(annotation, "__name__", None) if not hasattr(annotation, "__args__") else None
    text = text or repr(annotation)
    for junk in ("typing.", "<class '", "'>", "receiptdb.server.", "receiptdb_ee.scim.", "NoneType"):
        text = text.replace(junk, "None" if junk == "NoneType" else "")
    return text.replace(" | None", "?").replace("Optional[", "").replace("Union[", "").rstrip("]") if "?" in text or "Optional" in text else text


def _models(fields_of) -> list[str]:
    """One table per request model: field, type, required, meaning (from `Field(description=...)`)."""
    out = []
    for model in fields_of:
        out += [f"### `{model.__name__}`", "", "| Field | Type | Required | Meaning |", "|---|---|---|---|"]
        for name, field in model.model_fields.items():
            required = "yes" if field.is_required() else ("" if field.default is None else f"default `{field.default}`")
            out.append(f"| `{name}` | `{_cell(_type(field.annotation))}` | {required} | {_prose(field.description or '')} |")
        out.append("")
    return out


def _routes(app, scopes: dict, default_scope: str, auth_note) -> tuple[list[str], list]:
    from fastapi.routing import APIRoute
    from starlette.routing import Route

    rows, models = [], []
    for route in app.routes:
        if getattr(route, "path", "").startswith(("/docs", "/redoc", "/openapi.json")):  # FastAPI's own
            continue
        if isinstance(route, APIRoute):
            methods = sorted(m for m in route.methods if m != "HEAD")
            body = None
            if route.body_field is not None:  # fastapi's compat ModelField: `type_` in some releases, `field_info` in others
                body = getattr(route.body_field, "type_", None) or getattr(route.body_field.field_info, "annotation", None)
            # An optional body (`ReplayIn | None`) is its model. The union itself is named `Union` on Python 3.14
            # and has no name on 3.12, so the reference rendered differently locally and in CI (2026-10-03).
            if typing.get_origin(body) in (typing.Union, types.UnionType):
                args = [a for a in typing.get_args(body) if a is not type(None)]
                body = args[0] if len(args) == 1 else None
            if body is not None and body not in models and hasattr(body, "model_fields"):
                models.append(body)
            params = [p.name for p in route.dependant.query_params if p.name not in ("authorization",)]
            for method in methods:
                scope = scopes.get((method, route.path), default_scope) if callable(auth_note) is False else auth_note(method, route.path, scopes, default_scope)
                body_text = f"`{body.__name__}`" if body is not None and hasattr(body, "__name__") else ""
                rows.append(f"| `{method}` | `{route.path}` | {scope} | {body_text} | {', '.join(f'`{p}`' for p in params)} | {_tier(method, route.path)} |")
        elif isinstance(route, Route) and route.methods:
            for method in sorted(m for m in route.methods if m != "HEAD"):
                scope = auth_note(method, route.path, scopes, default_scope)
                rows.append(f"| `{method}` | `{route.path}` | {scope} | | | {_tier(method, route.path)} |")
    return rows, models


def _tier(method: str, path: str) -> str:
    """The route's tier (ADR-0013, M6-01), from receiptdb/stability.py; a route without one is a build error."""
    from receiptdb.stability import route_tier

    return route_tier(method, path) or "unmarked"


def _with_tier(row: str) -> str:
    """A hand-written table row with the Tier cell appended (its first method and path decide)."""
    m = re.match(r"\| `(\w+)` \| `([^`]+)`", row)
    return row + f" {_tier(m.group(1), m.group(2))} |"


def _core_scope(method: str, path: str, scopes: dict, default: str) -> str:
    if path in ("/health", "/ready"):
        return "none (probes)"
    if path == "/metrics":
        return "`RECEIPTDB_METRICS_TOKEN` (401 without it when the API is authenticated, unless `RECEIPTDB_METRICS_PUBLIC`)"
    if path.startswith(("/v1", "/mcp")):
        return f"`{scopes.get((method, path), default)}`"
    return "API key"


def render_http() -> str:
    return _quietly(_render_http)


def render_dsr_openapi() -> str:
    return _quietly(_render_dsr_openapi)


def _quietly(render) -> str:
    import logging

    # The app is built with an embedder so the memory endpoints and /mcp exist, and quietly; both are
    # undone afterwards, since the test suite renders this in-process.
    disabled, previous = logging.root.manager.disable, os.environ.get("RECEIPTDB_EMBED_MODEL")
    logging.disable(logging.CRITICAL)
    os.environ["RECEIPTDB_EMBED_MODEL"] = "hash"
    try:
        return render()
    finally:
        logging.disable(disabled)
        if previous is None:
            del os.environ["RECEIPTDB_EMBED_MODEL"]
        else:
            os.environ["RECEIPTDB_EMBED_MODEL"] = previous


def _render_http() -> str:
    from receiptdb.server import ROUTE_SCOPES, create_app

    lines = [HEADER, "# HTTP API reference", "",
             "Every route the server exposes, from the code, with the scope a request needs and its request",
             "body. `/docs` on a running server is the interactive version (OpenAPI; off with `RECEIPTDB_API_DOCS=off`",
             "and, unless it is `on`, beside the Enterprise explorer, when `/openapi.json` needs the key or `read`).",
             "Authentication: the API",
             "key (`RECEIPTDB_API_KEY`, full access to the default schema; `RECEIPTDB_API_KEY_PREVIOUS` too while it is",
             "rotated out), or in Enterprise a scoped key or",
             "an SSO token, whose scopes are `read`, `write`, `audit` and `admin`; a route not listed with a",
             "scope needs `admin`. Errors are JSON with `error` (the type, e.g. `TaintedInputError`) and",
             "`detail`; a 409 `Conflict` or `CascadeContention`, a 429 (`RECEIPTDB_RATE_LIMIT`,",
             "`RECEIPTDB_AUTH_FAILURES_PER_MINUTE`) and a 503 from an API route (the readiness probes' carry none) carry",
             "`Retry-After`; a 504 `CascadeTimeout` does not ([ops/postgres.md](ops/postgres.md#high-availability)).",
             "A retract, supersede, quarantine, erasure or relabel of more than 20,000 records that finds every",
             "database-wide slot taken (`RECEIPTDB_CASCADE_SLOTS`) is refused at once with nothing changed: 503",
             "`CascadeBusy`, its `Retry-After` 5 to 60 seconds from how long the running ones have run, and `slots` and",
             "`held` beside `detail` ([limitations.md](limitations.md#scope)).",
             "Enterprise crypto-shredding with a separate key store adds two 503s, nothing changed by either: an erasure",
             "whose key store didn't answer in time, `KeyStoreUnavailable` (`Retry-After` 5: send it again), and a write",
             "that would create or use a subject key the key store lacks, restored to an earlier point than the ledger,",
             "`KeyStoreBehind` (`Retry-After` 30; it needs an operator:",
             "[ops/backup-restore.md](ops/backup-restore.md#a-key-store-behind-the-ledger)).",
             "A point-in-time keyword or hybrid search (`policy.point_in_time`) whose moment has no replay checkpoint",
             "near enough yet answers 503 `ReplayNotReady` (`Retry-After` 300, the server's next background step; a",
             "ledger no server runs against gets them from `receipt index checkpoints`), having read nothing past its",
             "bound ([ops/scaling.md](ops/scaling.md#point-in-time-keyword-search)).",
             "A 503 after a lost connection may follow a commit: the server can't tell a connection lost before the",
             "commit from one lost after it, so the operation may be done. This holds for every lifecycle write, and",
             "retrying one is safe: a retried `POST /v1/retract`, `/v1/supersede`, `/v1/quarantine` or `/v1/release`",
             "finds nothing left to change and lists no records; a retried `POST /v1/relabel` rewrites its scope again,",
             "the same labels (idempotent in effect), and logs a second event; a retried `POST /v1/erase` answers a",
             "certificate with no records and `already_erased`, the erasure that happened: its event in the change",
             "feed, its certificate's ID, when, and what it erased, so it is found in `GET /v1/events` by that ID (the",
             "erase event's `certificate`). Only the erasure has that pointer. A retried `POST /v1/answers` may record",
             "the answer twice: each call is its own record.",
             "A path parameter is percent-encoded by the caller (the clients do it). A memory user's ID is any text",
             "`POST /v1/memory/add` took, `/` included: the user routes (`/v1/memory/users/{user_id}`, `.../delete`,",
             "`.../forget`) take the whole ID, `org%2Falice` as `org/alice`.",
             "The reads that take whom to read as carry `principals` as one comma-separated query parameter: the",
             "server splits it at every comma and trims each name, so a principal can't hold a comma or begin or end",
             "with a space (`user:a,b` is read as `user:a` and `b`; the clients refuse such a principal before anything",
             "is sent). A search's `policy.principals` is a JSON list and isn't affected. A read that carries",
             "`principals` (empty too) or `user` reads as what they come to, nobody included: what everyone may read;",
             "only a read with neither is the key's own.", ""]
    rows, models = _routes(create_app(), ROUTE_SCOPES, "admin", _core_scope)
    rows += [_with_tier(f"| `{m}` | `{p}` | `{scope}` | | |") for (m, p), scope in ROUTE_SCOPES.items() if p.startswith("/mcp")]
    rows.append(_with_tier("| `POST` | `/v1/dsr/transcend` | none: Sombra's signed `x-sombra-token` (only when "
                           "`RECEIPTDB_TRANSCEND_SOMBRA_URL` is set) | Transcend's webhook | |"))
    lines += ["## Routes", "", "| Method | Path | Scope | Body | Query | Tier |", "|---|---|---|---|---|---|", *rows, "",
              "The tier ([stability.md](stability.md)): `stable` routes keep their contract within 1.x, `beta` ones may change in",
              "a minor release, `experimental` ones at any time.", ""]
    lines += ["`/mcp` is the MCP server over streamable HTTP (whenever `RECEIPTDB_EMBED_MODEL` is set and",
              "`RECEIPTDB_MCP` isn't `off`): reaching it needs `read`; each tool checks its own scope.", ""]
    lines += ["`GET /v1/audit/answers` and `receipt audit`: an erased answer is listed too, as a tombstone: its ID, times,",
              "status (`erased`) and lineage IDs, its content (`question`, `answer`, `asked_by`) null; its erasure",
              "certificate is its record. The listing keeps tombstones so an export is complete, and `since`, `until` and",
              "`limit` page over them as over any answer.", ""]
    lines += ["## Request bodies", ""] + _models(models)
    try:
        from fastapi import FastAPI

        from receiptdb_ee import scim
    except ImportError:
        return "\n".join(lines).rstrip() + "\n"
    ee = FastAPI()
    ee.include_router(scim.router(lambda: None))
    ee_rows, ee_models = _routes(ee, {}, "", lambda m, p, s, d: "`RECEIPTDB_SCIM_TOKEN` or a tenant's SCIM token")
    lines += ["## Enterprise routes", "",
              "With a licence (`RECEIPTDB_LICENSE`) whose features include them ([enterprise/README.md](enterprise/README.md)).", "",
              "| Method | Path | Scope | Body | Query | Tier |", "|---|---|---|---|---|---|",
              _with_tier("| `GET` | `/v1/usage` | a tenant's key, any scope | | `days` |"),
              _with_tier("| `GET` | `/v1/principals/names` | `read` | | `principals` (comma-separated `group:id:…`; the names behind them) |"),
              _with_tier("| `GET` | `/v1/tenants/{name}/ready` | `admin` (a tenant's own; the API key or a default-schema admin for any) | | |"),
              _with_tier("| `PUT` | `/v1/tenants/{name}/webhook` | `admin` (the API key or a default-schema admin; a tenant's is 403) | `WebhookIn` | |"),
              _with_tier("| `GET` | `/v1/tenants/{name}/webhook` | `admin` (a tenant's own; the API key or a default-schema admin for any) | | |"),
              _with_tier("| `DELETE` | `/v1/tenants/{name}/webhook` | `admin` (the API key or a default-schema admin; a tenant's is 403) | | |"),
              _with_tier("| `POST` | `/v1/tenants/{name}/webhook/rotate` | `admin` (a tenant's own; the API key or a default-schema admin for any) | `RotateIn` | |"),
              _with_tier("| `GET` | `/v1/tenants` | `admin` (the API key or a default-schema admin: every tenant; a tenant's: its own) | | |"),
              _with_tier("| `POST` | `/v1/tenants/{name}/disable`, `/v1/tenants/{name}/enable` | `admin` (the API key or a default-schema admin; a tenant's is 403) | `LifecycleIn` (`reason`, optional) | |"),
              _with_tier("| `DELETE` | `/v1/tenants/{name}` | `admin` (the API key or a default-schema admin; a tenant's is 403): a disabled tenant without an active hold, else 409 | | `reason` |"),
              _with_tier("| `GET` | `/v1/tenants/{name}/keys` | `admin` (the API key or a default-schema admin; a tenant's is 403) | | |"),
              _with_tier("| `POST` | `/v1/tenants/{name}/keys` | `admin` (the API key or a default-schema admin; a tenant's is 403) | `KeyIn` (`name`, `scopes`, `principals`, `max_trust`, `labels_floor`; the key in the answer once) | |"),
              _with_tier("| `POST` | `/v1/tenants/{name}/keys/{key_id}/revoke` | `admin` (the API key or a default-schema admin; a tenant's is 403) | | |"),
              _with_tier("| `GET` | `/v1/tenants/{name}/scim-tokens` | `admin` (the API key or a default-schema admin; a tenant's is 403) | | |"),
              _with_tier("| `POST` | `/v1/tenants/{name}/scim-tokens` | `admin` (the API key or a default-schema admin; a tenant's is 403) | | |"),
              _with_tier("| `POST` | `/v1/tenants/{name}/scim-tokens/{token_id}/revoke` | `admin` (the API key or a default-schema admin; a tenant's is 403) | | |"),
              _with_tier("| `GET` | `/ui` | none (the explorer signs in with SSO) | | |"),
              _with_tier("| `GET` | `/ui/explorer.js`, `/ui/explorer.css`, `/ui/favicon.svg` | none (the explorer's files) | | |"),
              _with_tier("| `GET` | `/ui/config` | none (SSO's issuer and client, the idle timeout) | | |"),
              *ee_rows, ""]
    lines += ["SCIM 2.0 (`/scim/v2`, the `scim` feature) is what an identity provider calls; its bodies are the",
              "SCIM `User` and `Group` resources, not models of this API.", ""]
    return "\n".join(lines).rstrip() + "\n"


DSR_PATHS = ("/v1/dsr/erasure", "/v1/dsr/access")


def _render_dsr_openapi() -> str:
    """The DSR target's published contract (roadmap M3-09): the two routes a DSR platform calls, from the server's own
    OpenAPI document, with only the schemas they use. Its version is the contract's, not the release's."""
    import json
    import re

    from receiptdb.server import create_app

    full = create_app().openapi()
    paths = {p: full["paths"][p] for p in DSR_PATHS}
    for ops in paths.values():
        for op in ops.values():
            op["parameters"] = [x for x in op.get("parameters", []) if x.get("name") != "authorization"]
            if not op["parameters"]:
                del op["parameters"]
            op["security"] = [{"bearer": []}]
            op["description"] = op.get("description", "").rstrip() + "\n\nNeeds the `admin` scope."
    schemas, wanted, seen = full["components"]["schemas"], [json.dumps(paths)], set()
    while wanted:
        for ref in sorted(set(re.findall(r'#/components/schemas/([A-Za-z0-9_.-]+)', wanted.pop()))):
            if ref not in seen:
                seen.add(ref)
                wanted.append(json.dumps(schemas[ref]))
    doc = {
        "openapi": full["openapi"],
        "info": {"title": "ReceiptDB DSR target", "version": "1",
                 "description": "Erasure and access for data-subject requests, as a DSR platform calls them. Both "
                                "answer 204 when nothing names the subject (never stored, or erased already), so a "
                                "retry is harmless. Both need a key with the `admin` scope, and act in that key's "
                                "ledger: the deployment's key in its default schema, an Enterprise tenant's admin key "
                                "in that tenant only (a platform that should reach every tenant is configured once "
                                "per tenant, with each tenant's key; OneTrust and Transcend, built in, reach every "
                                "tenant themselves). Rendered by scripts/reference.py from the server's routes; "
                                "docs/compliance/dsr.md, \"Data-subject requests\", says how to connect a platform."},
        "servers": [{"url": "https://receiptdb.example.com"}],
        "paths": paths,
        "components": {"schemas": {k: schemas[k] for k in sorted(seen)},
                       "securitySchemes": {"bearer": {"type": "http", "scheme": "bearer",
                                                      "description": "The API key, or an Enterprise key with the "
                                                                     "admin scope (a tenant's reaches that tenant "
                                                                     "only)"}}},
    }
    return json.dumps(doc, indent=2) + "\n"


def main() -> None:
    clean_environment()
    (ROOT / "docs" / "cli.md").write_text(render_cli())
    (ROOT / "docs" / "http-api.md").write_text(render_http())
    (ROOT / "docs" / "dsr-openapi.json").write_text(render_dsr_openapi())
    (ROOT / "docs" / "configuration.md").write_text(render_configuration())
    print("wrote docs/cli.md, docs/http-api.md, docs/dsr-openapi.json and docs/configuration.md")


if __name__ == "__main__":
    main()
