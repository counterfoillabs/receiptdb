"""`receipt` CLI: inspect and operate on a ledger."""

import argparse
import dataclasses
import json
import os
import sys
from collections import Counter
from collections.abc import Callable

from . import config, stability
from ._version import __version__
from .completion import SHELLS
from .completion import script as completion_script
from .ledger import (HOLD_OUTCOMES, LIFECYCLE_OPS, PASSAGE_RETIRABLE, RECORD_KINDS, CascadeBusyError,
                     DeferredErasureError, KeyStoreUnavailableError, Ledger, NotFoundError, ReceiptError,
                     attach_extensions, counted, plural)


# Exit codes (docs/cli.md): 0 the command did what it was asked; 1 it ran and couldn't (a check failed, a request was
# refused, the database or a model was unreachable, `config check` found an error); 2 a usage error (argparse's);
# 3 `verify-receipt` found nothing changed but couldn't re-hash all of the lineage (a record erased, one sealed that
# can't be opened here, or a source its content hash can't vouch for (unkeyed, or keyed under a secret this process
# doesn't have)), `verify-erasure` found no leftovers but the erasure isn't complete (something not yet done),
# and `receipt-ee sync` had retractions refused; 75 (EX_TEMPFAIL) a large cascade found no slot (M5-49: `--no-wait`, or
# none within RECEIPTDB_CASCADE_TIMEOUT), or a separate key store didn't answer (M5-09 F2 B), nothing changed; 4
# `index prune` did part of its work and left the rest to another run holding a ledger (GH-12): changed, not finished.
EXIT_OK, EXIT_FAILED, EXIT_USAGE, EXIT_UNVERIFIED, EXIT_PARTIAL = 0, 1, 2, 3, 4
EXIT_TEMPFAIL = 75
NO_WAIT_HELP = ("exit 75 at once, nothing changed, when a cascade of more than 20,000 records finds every "
                "RECEIPTDB_CASCADE_SLOTS slot taken, instead of waiting for one")


RETIRE_LOCK_WAIT = 600.0  # seconds `receipt index prune` waits for another run holding a ledger's search retirement


def _retire_all(led, full: bool, schema: str) -> tuple[dict, int | None]:
    """`Ledger.retire_for_search` until it is no longer capped, waiting (and saying so once) while another run holds the
    ledger, up to RETIRE_LOCK_WAIT. Returns the totals, and, when the lock was still held then, how many passages are
    left (None: none left behind); the caller says so, goes on, and exits 4 (EXIT_PARTIAL) at the end."""
    import time
    total: dict = {"retired": 0, "vectors_retired": 0, "read": 0}
    deadline, told = time.monotonic() + RETIRE_LOCK_WAIT, False
    while True:
        ft = led.retire_for_search(full=full)
        for k in total:
            total[k] += ft.get(k, 0)
        if ft.get("busy"):
            if time.monotonic() >= deadline:
                left = led.conn.execute(
                    "SELECT count(*) AS n FROM records WHERE fts IS NOT NULL AND NOT search_retired AND status = ANY(%s)",
                    (list(PASSAGE_RETIRABLE),)).fetchone()["n"]
                print(f"receipt: error: {schema}: retired {total['retired']:,} passages and {total['vectors_retired']:,} "
                      f"vectors; {left:,} passages still to take out of what search reads; another run (the server's "
                      f"worker) holds this ledger and will continue", file=sys.stderr)
                return {**ft, **total, "left": left}, left
            if not told:
                print(f"{schema}: waiting for another run that holds this ledger's search retirement (the server's "
                      f"worker), up to {RETIRE_LOCK_WAIT:.0f} s", file=sys.stderr)
                told = True
            time.sleep(2.0)
            continue
        if not ft.get("capped"):
            return {**ft, **total}, None


def slotted(args, call: Callable):
    """A cascade command's call, waiting for a large-cascade slot (M5-49): a cascade of more than 20,000 records that
    finds every RECEIPTDB_CASCADE_SLOTS slot taken is refused with nothing changed and nothing held, so this tries again
    at each `Retry-After`, in a new transaction, saying once that it waits, until RECEIPTDB_CASCADE_TIMEOUT (600 s
    unset). `--no-wait`, or no slot by then: exit 75, nothing changed."""
    import time
    deadline = time.monotonic() + (config.get("RECEIPTDB_CASCADE_TIMEOUT") or 600)
    told = False
    while True:
        try:
            return call()
        except CascadeBusyError as e:
            if getattr(args, "no_wait", False) or time.monotonic() + e.retry_after > deadline:
                print(f"receipt: error: {e}", file=sys.stderr)
                raise SystemExit(EXIT_TEMPFAIL) from None
            if not told:
                print(f"waiting for a cascade slot: {plural(e.held, 'large cascade')} running "
                      f"(RECEIPTDB_CASCADE_SLOTS={e.slots})", file=sys.stderr)
                told = True
            time.sleep(e.retry_after)


NO_LEDGER = ("--schema or --tenant names a schema nothing has written to; the server, `receipt ingest` or "
             "`receipt embed-model set` creates its tables")


def existing(led: Ledger) -> Ledger:
    """`led`, when its schema holds a ledger; else it is closed and the command refused (AY-23), before anything reads
    there or attaches Enterprise to it (which would write its tables into a mistyped schema)."""
    if not led.exists():
        schema = led.schema()
        led.close()
        sys.exit(f"no ledger in schema {schema!r}: {NO_LEDGER}")
    return led


class Usage(Exception):
    """A usage error the parser can't express (an option another makes necessary, a positional an action needs):
    `guarded` reports it as argparse reports its own, `<prog>: error: ...` on stderr and exit status 2."""


def _emit(data) -> None:
    """A command's result as JSON on stdout, for scripts (`--json`)."""
    print(json.dumps(data, indent=2, default=str))


def _plain(line: str) -> str:
    """One line of a verdict for the terminal, its control and format characters shown as escapes, never sent (GB-23):
    `verify-receipt` and `verify-erasure` print text from the file they were handed and from the ledger (a URI, a
    reason, a tool's name), and an escape sequence or a line break in it would redraw or forge the lines that say what
    was found. `--json` is escaped by its encoder."""
    return "".join(ch if ch.isprintable() else ch.encode("unicode_escape").decode() for ch in line)


REPORT_NAMES = 1000  # an ingest's or import's `--json` keeps this many items of each list, as a sync's does (BZ-31)


def _report_dict(report) -> dict:
    """An ingest or import report as plain data, small whatever the run's size (BZ-31), in a connector sync's shape
    (`receipt-ee sync --json`, M4-28): each list keeps its first REPORT_NAMES items, `counts` gives every list's exact
    size (an unmapped item once, whatever its reasons) and `names_capped` whether a list was cut; and how many earlier
    answers it flagged."""
    from .importers import counts

    out: dict = {}
    capped = False
    for f in dataclasses.fields(report):
        value = getattr(report, f.name)
        if f.name == "impacts":
            continue
        if isinstance(value, list):
            capped |= len(value) > REPORT_NAMES
            value = value[:REPORT_NAMES]
            if f.name in ("skipped", "unmapped"):
                value = [{"item": item, "why": why} for item, why in value]
        out[f.name] = value
    out.update(counts=counts(report), names_capped=capped, answers_affected=report.answers_affected)
    return out


def _listed(items, what: str) -> None:
    """A report's skipped or unmapped items, one line each, at most REPORT_NAMES of them, then how many more (BZ-31)."""
    for item, why in items[:REPORT_NAMES]:
        print(f"  {what} {item}: {why}")
    if len(items) > REPORT_NAMES:
        print(f"  … and {len(items) - REPORT_NAMES} more ({what}; `--json` counts them)")


def leaf_parsers(parser: argparse.ArgumentParser, path: tuple[str, ...] = ()):
    """Every command that runs something, as (its words, its parser): the leaves of the command tree."""
    subs = [a for a in parser._actions if isinstance(a, argparse._SubParsersAction)]
    if not subs:
        yield path, parser
        return
    for name, child in subs[0].choices.items():
        yield from leaf_parsers(child, (*path, name))


def _json_arg(p, help_: str = "the result as JSON, for scripts", inherit: bool = False) -> None:
    """`--json`. `inherit`: the parent command takes `--json` too (`receipt retention --json list`); left out here, the
    parent's value stands, where a subcommand's own default would overwrite it (review AU-4)."""
    p.add_argument("--json", action="store_true", help=help_, **({"default": argparse.SUPPRESS} if inherit else {}))


def schema_arg(value: str) -> str:
    """`--schema`'s type: the rule RECEIPTDB_SCHEMA's (M4-62), so a mixed-case name is refused before anything connects."""
    if not config.is_identifier(value):
        raise argparse.ArgumentTypeError(f"{value!r}: expected {config.identifier_expected(value)}")
    return value


def _tenant_arg(p) -> None:
    p.add_argument("--tenant", metavar="NAME", help="a tenant of this deployment (Enterprise): the same as --schema with "
                                                    "the tenant's schema, which `receipt-ee tenant list` shows")


def _resolve_tenant(args) -> None:
    """`--tenant NAME` means the tenant's schema, looked up (connecting to a schema creates it, audit review X-1)."""
    if not getattr(args, "tenant", None):
        return
    try:
        from receiptdb_ee.control import checked_schema, tenant_schema_of
    except ImportError:
        sys.exit("--tenant needs ReceiptDB Enterprise (docs/enterprise/README.md)")
    led = Ledger.connect(args.dsn, args.schema)
    try:
        schema = tenant_schema_of(led.conn, args.tenant)
    finally:
        led.close()
    if schema is None:
        sys.exit(f"no tenant called {args.tenant!r} (`receipt-ee tenant list` names them)")
    args.schema = checked_schema(args.tenant, schema)  # one Postgres cuts at 63 bytes refused by name (ED-1)


def _refuse_removed_tenant(args, builds: bool = False) -> None:
    """With Enterprise installed, a schema with the tenants' prefix that no tenant names (a removed tenant's) is refused
    before the command connects, which would create it again (BZ-1, CC-4, CC-7). A command that `builds` a whole ledger
    (`migrate`, `ingest`, `import`, `mcp`, `hashes upgrade`, `embed-model set`) is also refused a schema that doesn't
    exist and is neither a tenant's nor the deployment's (CC-3); the others say there is no ledger there."""
    try:
        from receiptdb_ee.control import TenantGone, check_ledger_schema
    except ImportError:
        return
    try:
        check_ledger_schema(args.dsn, args.schema, args.deployment_schema if builds else None)
    except TenantGone as e:
        sys.exit(str(e))


# The wordmark `receipt serve` prints above its start line, for a person at a terminal only.
WORDMARK = r"""
 /$$$$$$$                                /$$             /$$     /$$$$$$$  /$$$$$$$
| $$__  $$                              |__/            | $$    | $$__  $$| $$__  $$
| $$  \ $$  /$$$$$$   /$$$$$$$  /$$$$$$  /$$  /$$$$$$  /$$$$$$  | $$  \ $$| $$  \ $$
| $$$$$$$/ /$$__  $$ /$$_____/ /$$__  $$| $$ /$$__  $$|_  $$_/  | $$  | $$| $$$$$$$
| $$__  $$| $$$$$$$$| $$      | $$$$$$$$| $$| $$  \ $$  | $$    | $$  | $$| $$__  $$
| $$  \ $$| $$_____/| $$      | $$_____/| $$| $$  | $$  | $$ /$$| $$  | $$| $$  \ $$
| $$  | $$|  $$$$$$$|  $$$$$$$|  $$$$$$$| $$| $$$$$$$/  |  $$$$/| $$$$$$$/| $$$$$$$/
|__/  |__/ \_______/ \_______/ \_______/|__/| $$____/    \___/  |_______/ |_______/
                                            | $$
                                            | $$
                                            |__/
"""


def _edition(app) -> tuple[str, dict]:
    """The edition `receipt serve` runs, in words and as fields: Enterprise when a licence is installed."""
    try:
        lic = app.state.license_status() if app.state.license_status is not None else None
    except Exception:  # noqa: BLE001 - the start line never stops a start
        return "Enterprise edition", {"edition": "enterprise"}
    if not lic:
        return "Community edition", {"edition": "community"}
    status = lic.get("status", "active")
    term = {"grace": f"expired on {lic['expires']}, in its grace period until {lic.get('grace_until')}",
            "lapsed": f"expired on {lic['expires']}, past its grace period"}.get(status, f"until {lic['expires']}")
    return (f"Enterprise edition, licensed to {lic['licensee']} {term}",
            {"edition": "enterprise", "licensee": lic["licensee"], "license_expires": lic["expires"],
             "license_status": status})


def _start_banner(app, host: str, port: int, workers: int, stream=None) -> None:
    """The start line, through the log (a structured event in JSON logs), with the wordmark above it when a person is
    watching: stderr a terminal, the log in text and at INFO. It comes before the bind: uvicorn's "running on" line
    follows once the port is open."""
    import logging
    logger = logging.getLogger("receiptdb.server")
    stream = stream or sys.stderr
    text = config.get("RECEIPTDB_LOG_FORMAT").lower() == "text"
    if text and stream.isatty() and logger.isEnabledFor(logging.INFO):
        import shutil
        if shutil.get_terminal_size((100, 24)).columns >= max(map(len, WORDMARK.splitlines())):  # never wrapped
            print(WORDMARK, file=stream, flush=True)
    edition, fields = _edition(app)
    pooler = config.get("RECEIPTDB_POOLER")
    address = f"[{host}]:{port}" if ":" in host else f"{host}:{port}"  # an IPv6 address bracketed, as uvicorn does
    logger.info(
        "ReceiptDB %s, %s, starting on %s with %s%s", __version__, edition, address,
        f"{workers} workers" if workers > 1 else "1 worker",
        f", behind a {pooler}-mode pooler" if pooler and pooler != "session" else "",
        # The fields for JSON logs; a text line says them already.
        extra=None if text else {"event": "start", "version": __version__, **fields, "host": host, "port": port,
                                 "workers": workers, **({"pooler": pooler} if pooler else {})})


def _authenticated(app, host: str) -> bool:
    """Serving beyond this machine needs some form of authentication, unless explicitly waived."""
    loopback = host in ("127.0.0.1", "localhost", "::1")
    return (loopback or bool(config.get("RECEIPTDB_API_KEY")) or app.state.key_authenticator is not None
            or config.get("RECEIPTDB_ALLOW_UNAUTHENTICATED"))


# The top-level packages each extra a command imports at its start brings: one missing is the extra not installed.
EXTRA_PACKAGES = {
    "server": {"uvicorn", "fastapi", "starlette", "pydantic", "pydantic_core", "psycopg_pool", "prometheus_client",
               "httpx", "mcp", "jwt"},
    "mcp": {"mcp"},
}


def _missing_extra(command: str, extra: str, e: ModuleNotFoundError) -> None:
    """A command whose extra isn't installed ends in one line naming the install, as the demos do, not a traceback.
    Only the package itself missing is that: a submodule of one (`mcp.server.mcpserver`, `pydantic_core._pydantic_core`)
    is the package installed but broken or at a version this release doesn't take, said as such; a module the extra
    doesn't bring is a bug, re-raised."""
    name = e.name or ""
    package = name.partition(".")[0]
    if package not in EXTRA_PACKAGES[extra]:
        raise e
    if name == package:
        sys.exit(f"`receipt {command}` needs the {extra} extra: pip install 'receiptdb[{extra}]' (no module {name!r})")
    sys.exit(f"`receipt {command}`: {package} is installed but has no module {name!r}, so it is broken or a version this "
             f"release doesn't take: pip install --force-reinstall 'receiptdb[{extra}]'")


def _embedder(name: str | None, led: Ledger | None = None):
    from .embedders import embedder_from_spec

    os.environ.setdefault("HF_HUB_DISABLE_PROGRESS_BARS", "1")  # keep CLI output readable
    os.environ.setdefault("TRANSFORMERS_VERBOSITY", "error")

    name = name or config.get("RECEIPTDB_EMBED_MODEL")
    if name is None and led is not None and (led.active_model() or "").startswith("hash"):
        name = "hash"  # match an index built with the offline embedder
    try:
        return embedder_from_spec(name)
    except (ImportError, RuntimeError) as e:
        sys.exit(str(e))


def _chat(spec: str | None):
    """The model `ask`, `--reanswer` and `--grounding model` use (see receiptdb.llm)."""
    from .llm import ModelError, chat_from_spec
    try:
        return chat_from_spec(spec)
    except ModelError as e:
        sys.exit(str(e))


def _import(led: Ledger, args) -> None:
    from . import importers
    from .embedders import model_name

    access_map = None  # loaded first: a map that doesn't parse stops the import before any store is asked
    if args.readers_key or args.subjects_key or args.access_map:
        if not args.access_map:
            sys.exit("--readers-key and --subjects-key need --access-map, naming what each value means")
        try:
            access_map = importers.AccessMap.load(args.access_map)
        except ValueError as e:
            sys.exit(str(e))
    if args.batch is not None and args.batch < 1:
        sys.exit("--batch takes a number of points, 1 or more")
    key = config.get("RECEIPTDB_IMPORT_API_KEY")
    try:
        if args.store == "qdrant":
            reader = importers.QdrantReader(args.location, args.collection, api_key=key, vector=args.vector)
        elif args.store == "weaviate":
            reader = importers.WeaviateReader(args.location, args.collection, api_key=key, vector=args.vector,
                                              tenant=args.weaviate_tenant)
        elif args.store == "pinecone":
            reader = importers.PineconeReader(args.location, args.namespace, api_key=key)
        elif args.store == "elasticsearch":
            reader = importers.ElasticsearchReader(args.location, args.index, api_key=key, vector=args.vector)
        elif args.store == "opensearch":
            reader = importers.OpenSearchReader(args.location, args.index, api_key=key, vector=args.vector)
        elif args.store == "chroma":
            reader = importers.ChromaReader(args.location, args.collection, api_key=key, tenant=args.chroma_tenant,
                                            database=args.chroma_database)
        else:
            dsn = config.resolve(config.conninfo("RECEIPTDB_IMPORT_DSN"))
            if not dsn:
                sys.exit("set RECEIPTDB_IMPORT_DSN to the database holding the table")
            reader = importers.PgvectorReader(dsn, args.table, id_column=args.id_column, vector=args.vector_column,
                                              text=args.text_column, metadata=args.metadata_column or None)
    except (RuntimeError, ValueError) as e:
        sys.exit(str(e))
    labels = {"trust": args.trust, "license": args.license_label}
    for name in ("readers", "subjects", "egress"):
        if getattr(args, name):
            labels[name] = getattr(args, name)

    def progress(r):
        print(f"  {plural(len(r.added) + len(r.changed) + len(r.unchanged), 'point')} so far", file=sys.stderr)
    try:
        # The vectors are stored under the name searches will use: RECEIPTDB_EMBED_MODEL's spelling, resolved as the
        # embedder resolves it (BAAI/bge-small-en-v1.5 is `st:bge-small-en-v1.5` to every search).
        report = importers.import_points(led, reader, model_name(args.model), labels, text_key=getattr(args, "text_key", None),
                                         ignore_keys=tuple(args.ignore_key), readers_key=args.readers_key,
                                         subjects_key=args.subjects_key, access_map=access_map,
                                         prune=args.prune, prune_limit=args.prune_limit, rescan=args.rescan,
                                         **({"batch": args.batch} if args.batch else {}),
                                         progress=progress if sys.stderr.isatty() else None)
    except (ReceiptError, ValueError) as e:
        sys.exit(str(e))
    finally:
        reader.close()
    if args.json:
        _emit({"source": reader.prefix, **_report_dict(report), "summary": report.summary()})
    else:
        print(f"{reader.prefix}: {report.summary()}")
        _listed(report.skipped, "skipped")
        _listed(report.unmapped, "readable by nobody")
    if report.prune_refused or report.held:
        sys.exit(EXIT_FAILED)  # a scheduled job should hear about it (M3-33: points held by a scanner's outage, too)


def _content(led: Ledger, args) -> None:
    from .ledger import ModelMismatchError, Policy

    if args.cmd == "ingest":
        from .ingest import ingest_path

        embedder = _embedder(args.embed_model, led)
        led.detect = args.pii != "off"
        labels = {"trust": args.trust, "license": args.license_label}
        if args.readers:
            labels["readers"] = args.readers
        if args.subjects:
            labels["subjects"] = args.subjects
        if args.egress:
            labels["egress"] = args.egress
        reports = []
        for path in args.paths:
            try:
                report = ingest_path(led, path, embedder, labels, prune=args.prune,
                                     follow_hard_links=args.follow_hard_links)
            except FileNotFoundError as e:
                sys.exit(f"no such file or folder: {e}")
            reports.append({"path": path, **_report_dict(report), "summary": report.summary()})
            if not args.json:
                print(f"{path}: {report.summary()}")
                _listed(report.skipped, "skipped")
        if args.json:
            _emit(reports)
        if any(r["held"] for r in reports):
            sys.exit(EXIT_FAILED)  # a scheduled job should hear about it (M3-33: files held by a scanner's outage)
        return

    if args.cmd == "import":
        _import(led, args)
        return

    # `ask` sends the passages to a model: only content whose egress labels allow that may be retrieved.
    chat = _chat(args.model) if args.cmd == "ask" else None
    destination = args.destination or (chat.destination if chat is not None else None)
    as_of = None
    if args.as_of:
        from datetime import datetime

        from .labels import LabelError, _ts
        try:
            as_of = datetime.fromisoformat(_ts(args.as_of))
        except LabelError as e:
            sys.exit(str(e))
    policy = Policy(min_trust=args.min_trust, commercial_use=args.commercial,
                    principals=tuple(args.principals) if args.principals else None, destination=destination,
                    as_of=as_of, point_in_time=as_of is not None)
    embedder = _embedder(args.embed_model, led)
    try:
        hits = led.search(args.query, embedder, policy, k=max(1, min(args.k, 50)), mode=args.mode)
    except ModelMismatchError as e:
        sys.exit(f"{e}\n(pass --embed-model with the model the index was built with)")
    if not hits:
        sys.exit("no passages found that this caller may see (try --as with your principals)")
    if args.cmd == "search":
        if args.json:
            _emit([{"record_id": h.record_id, "score": 1 - h.distance, "trust": h.labels.trust_name,
                    "license": h.labels.license, "origins": list(h.labels.origins), "payload": h.payload}
                   for h in hits])
            return
        for n, h in enumerate(hits, 1):
            lab = h.labels
            print(f"[{n}] {h.record_id[:12]}  {1 - h.distance:.3f}  trust={lab.trust_name} license={lab.license}"
                  f"  from {', '.join(lab.origins)}")
            print("    " + h.payload[:300].replace("\n", " ") + ("…" if len(h.payload) > 300 else ""))
        return
    answer, used = _ask(chat, args.query, hits)
    if as_of is not None:  # a replay isn't an answer anyone was given: nothing is recorded
        if args.json:
            _emit({"answer": answer, "recorded": False, "as_of": as_of.isoformat(),
                   "sources": [{"record_id": h.record_id, "origins": list(h.labels.origins),
                                "status": led.get(h.record_id)["status"]} for h in used]})
            return
        print(answer)
        print(f"\nSources, as they were at {as_of.isoformat()}:")
        for h in used:
            print(f"  {', '.join(h.labels.origins)}  (passage {h.record_id[:12]}, now {led.get(h.record_id)['status']})")
        print("\nReplay: not recorded as an answer.")
        return
    # The receipt records every passage the model was shown, not only the ones it cited: a model that
    # read a restricted passage can leak it without citing it, so the answer must inherit its
    # restrictions (and be flagged if it's retracted). "Sources" lists what the answer relies on.
    checker = _grounding_checker(args.grounding, chat)
    rid = led.record_answer(args.query, answer, [h.record_id for h in hits], f"cli:ask:{chat.served_by}@a1",
                            asked_by=args.asked_by, destination=destination, grounding=checker)
    g = led.get(rid)["meta"].get("grounding")
    if args.json:
        _emit({"answer": answer, "recorded": True, "receipt": rid, "grounding": g,
               "sources": [{"record_id": h.record_id, "origins": list(h.labels.origins)} for h in used]})
        return
    print(answer)
    print("\nSources:")
    for h in used:
        print(f"  {', '.join(h.labels.origins)}  (passage {h.record_id[:12]})")
    if g:
        if g["unsupported"]:
            print(f"\nGrounding ({g['method']}): {len(g['unsupported'])} of {plural(g['sentences'], 'sentence')} "
                  "not supported by the sources:")
            for s, e in g["unsupported"]:
                print(f"  - {answer[s:e]}")
        else:
            print(f"\nGrounding ({g['method']}): every sentence is supported by the sources")
    print(f"\nAnswer receipt: {rid[:12]}   (receipt explain {rid[:12]})")


def _grounding_checker(mode: str, chat):
    if mode == "off":
        return None
    if mode in ("model", "claude"):  # `claude` is the pre-0.4 name
        from .llm import ModelGrounding
        return ModelGrounding(chat)
    from .grounding import LexicalGrounding
    return LexicalGrounding()


def _ask(chat, question: str, hits):
    """The answer from the configured model, and the hits it relied on (every hit if it named none)."""
    from .llm import ModelError, answer_question
    try:
        result = answer_question(chat, question, [h.payload for h in hits])
    except ModelError as e:
        sys.exit(str(e))
    except Exception as e:  # noqa: BLE001 - the provider's own errors (authentication, network): say which
        sys.exit(f"{chat.name}: {type(e).__name__}: {e}")
    return result.text, [hits[n - 1] for n in result.used]


def _pii(led: Ledger, args) -> None:
    """`receipt pii`: candidates, promote, dismiss, scan (ADR-0032)."""
    if args.pii_cmd == "candidates":
        found = led.subject_candidates(subject=args.subject, prefix=args.prefix, id=args.id,
                                       status=None if args.status == "all" else args.status, limit=args.limit,
                                       records=args.records, since=args.since)
        if args.json:
            _emit(found)
        elif not found:
            print(f"no {'' if args.status == 'all' else args.status + ' '}candidates")
        for c in found if not args.json else []:
            print(f"{c['subject']}  {c['status']}  {c['entity_type']}  {plural(c['count'], 'record')}")
            for r in c["records"]:
                handle = r.get("meta") or {}
                print(f"  {r['id'][:12]}  {r['uri']}" + (f"  ({r['kind']} {json.dumps(handle, sort_keys=True)})"
                                                         if r.get("kind") else ""))
            if c["records_truncated"]:
                print(f"  … {c['count'] - len(c['records'])} more (--records, or --prefix to narrow)")
    elif args.pii_cmd == "promote":
        out = led.promote_candidate(args.subject, reason=args.reason, uri=args.uri, prefix=args.prefix, by=args.by,
                                    id=args.id)
        if args.json:
            _emit(out)
        elif not out["promoted"]:
            print(f"already promoted on {plural(out['already_promoted'], 'record')}: nothing to do")
        else:
            print(f"promoted on {plural(out['promoted'], 'record')}; {plural(out['records'], 'record')} relabelled, "
                  f"{plural(out['approvals_lapsed'], 'approval')} lapsed"
                  + (f"; {out['batches']} batches, each committed" if out["batches"] > 1 else ""))
    elif args.pii_cmd == "dismiss":
        if sum(x is not None for x in (args.uri, args.id, args.prefix)) + args.everywhere != 1 or (
                args.everywhere and args.subject is None):
            raise Usage("give a URI, --id or --prefix, one of them, or --subject with --everywhere")
        out = led.dismiss_detection(args.uri, subject=args.subject, label=args.label, reason=args.reason, by=args.by,
                                    id=args.id, prefix=args.prefix, everywhere=args.everywhere)
        if args.json:
            _emit(out)
        else:
            print(f"dismissed {out['dismissed']}: {plural(out['records'], 'record')} relabelled"
                  + (f", {plural(out['candidates'], 'candidate row')}" if out["candidates"] else "")
                  + (f"; {out['batches']} batches, each committed" if out["batches"] > 1 else ""))
            if out.get("hint"):
                print(out["hint"])
    else:
        out = led.pii_scan(prefix=args.prefix, since=args.since, limit=args.limit, dry_run=args.dry_run,
                           batch=args.batch, rescan=args.rescan)
        if args.json:
            _emit(out)
        else:
            print(f"{'would analyse' if args.dry_run else 'analysed'} {plural(out['scanned'], 'record')}"
                  + (" again" if args.rescan else "") + f": {out['raised']} with "
                  f"personal data, {plural(out['candidates'], 'candidate')}; {plural(out['relabelled'], 'record')} "
                  f"relabelled, {plural(out['approvals_lapsed'], 'approval')} lapsed"
                  + (f"; {out['cleared']} cleared of what the detector no longer finds, "
                     f"{plural(out['candidates_removed'], 'candidate row')} removed" if args.rescan else "")
                  + (f"; {plural(out['rule_changed'], 'candidate row')} moved by the promotion rule in force now"
                     if out.get("rule_changed") else "")
                  + (f"; {out['skipped']} skipped (their egress labels)" if out["skipped"] else "")
                  + (f"; {out['errors']} couldn't be analysed (run again)" if out["errors"] else "")
                  + (f"; {out['unreadable']} sealed and unreadable here" if out["unreadable"] else ""))
        if out["errors"]:
            sys.exit(EXIT_FAILED)


def _print_held(cert) -> None:
    if cert.held:
        matters = sorted({h["matter"] for r in cert.held for h in r["holds"]})
        rules = sorted({q["authority"] for r in cert.held for q in r.get("retention", [])})
        why = ([f"under legal hold: {', '.join(matters)}"] if matters else []) + \
              ([f"under a retention requirement: {'; '.join(rules)}"] if rules else [])
        print(f"kept {plural(len(cert.held), 'record')} {'; '.join(why)}")


def _replay(args, led: Ledger) -> None:
    """`receipt erase --replay CERTIFICATE…` (roadmap M5-09 F3): each saved certificate's erasure run again in this
    ledger, after a restore (`receiptdb.replay`), then one compaction if any of them was compacted. Each certificate's
    outcome is reported (`--json`: all of them, whatever happened); exit 1 when any is refused or `live`, 75 when a
    large cascade found no slot (`--no-wait`) or a separate key store didn't answer (M5-09 F2 B) and nothing else
    failed. After a key store that didn't answer, the certificates left aren't tried: each would wait for it again (F7)."""
    from . import replay

    for opt, given in (("--promote-candidates", args.promote_candidates), ("--compact", args.compact)):
        if given:
            raise Usage(f"{opt}: --replay runs each erasure as it ran (its candidates' promotion, its compaction)")
    for opt, given in (("--certificate", args.certificate), ("--subject-certificate", args.subject_certificate)):
        if given:
            raise Usage(f"{opt}: with --replay, --json prints each replay's certificates")
    for opt, given in (("--force", args.force), ("--this-ledger", args.this_ledger)):
        if given and len(args.replay) != 1:
            raise Usage(f"{opt} replays one certificate at a time: name the one whose refusal you have checked")
    certs = []
    for path in args.replay:
        try:
            certs.append((path, replay.load(path)))
        except (OSError, ValueError, ReceiptError) as e:
            raise Usage(f"{path}: {e}") from None
    index = replay.HashIndex(led.conn, led.hasher)  # one map for the command, not one per certificate
    reports = []
    down = False  # a separate key store didn't answer: nothing after it is tried (one wait for the command)
    try:
        for path, cert in certs:
            if down:
                done = replay.Replay(certificate=str(cert.get("id") or ""), kind="", outcome="refused",
                                     unavailable=True,
                                     why="not tried: the key store (RECEIPTDB_KEYSTORE_DSN) didn't answer for a "
                                         "certificate before it; nothing changed; run it again")
                reports.append((path, done))
                if not args.json:
                    _print_replay(path, done, args)
                continue
            # What a replay committed before a later cascade of its own found no slot (a completion's earlier batches):
            # those certificates are issued once, so they are kept across the waits and reported whatever the outcome.
            kept: list = []

            def one(cert=cert, kept=kept):
                try:
                    return replay.replay(led, cert, dry_run=args.dry_run, force=args.force,
                                         this_ledger=args.this_ledger, reason=args.reason, by=args.by, index=index,
                                         compact=False)
                except CascadeBusyError as e:
                    kept.extend(e.completed)
                    raise
            try:
                done = slotted(args, one)
            except SystemExit as e:  # no cascade slot (exit 75): this one refused, the others still run
                if e.code != EXIT_TEMPFAIL:
                    raise
                done = replay.Replay(
                    certificate=str(cert.get("id") or ""), kind="", outcome="refused", busy=True,
                    why="no cascade slot (RECEIPTDB_CASCADE_SLOTS): nothing changed; run it again" if not kept else
                        "no cascade slot (RECEIPTDB_CASCADE_SLOTS) for the rest of it: what it erased before that "
                        "stays erased (the certificates here); run it again for the rest")
            done.erasures[:0] = kept
            down = done.unavailable
            reports.append((path, done))
            if not args.json:
                _print_replay(path, done, args)
        owed = [done for _, done in reports if done.compact]
        if owed:  # once, after every erasure: the originals compacted, so the replay does
            led.compact_tables()
            for done in owed:
                for c in done.erasures:
                    c.compacted = True
            if not args.json:
                print("compacted the records and vectors tables once, as the compacted erasures among them did")
    finally:
        if args.json:
            _emit({"dry_run": args.dry_run, "replays": [{"file": path, **done.to_dict(plaintext=args.show_identifiers)}
                                                        for path, done in reports]})
    failed = [done for _, done in reports if not done.ok]
    if failed:
        sys.exit(EXIT_TEMPFAIL if all(done.retry for done in failed) else EXIT_FAILED)


def _ledger(led: Ledger, args) -> None:
    """`receipt ledger id` and `receipt ledger new-id` (GA-2): the identity erasure certificates name."""
    schema = led.schema()
    if args.ledger_cmd == "id":
        lid = led.ledger_id()
        _emit({"schema": schema, "id": lid}) if args.json else print(f"{schema}: ledger ID {lid or '(none)'}")
        return
    if args.schema == args.deployment_schema and not (args.schema_named or getattr(args, "tenant", None)):
        raise Usage(f"new-id: {args.schema} is the deployment's own ledger (RECEIPTDB_SCHEMA): name it with --schema "
                    f"{args.schema} to give it a new ID")
    old = led.ledger_id()
    if not args.yes:
        if not sys.stdin.isatty():
            raise Usage("new-id: --yes, or run it at a terminal to confirm")
        answer = input(f"give {schema} a new ledger ID? Certificates it issued name {old}, and will need --this-ledger "
                       "to replay or verify here [y/N] ")
        if answer.strip().lower() not in ("y", "yes"):
            print("nothing changed")
            return
    old, new = led.new_ledger_id(args.reason)
    if args.json:
        _emit({"schema": schema, "was": old, "id": new})
    else:
        print(f"{schema}: ledger ID {new} (was {old or 'none'}); certificates issued here before name the old ID: "
              "replay and verify them with --this-ledger")


def _print_replay(path: str, done, args) -> None:
    """One certificate's replay: its outcome on the first line, then what it maps to (counted, with the certificate's
    hash; the identifiers only with --show-identifiers) and what it erased or would."""
    named = f"certificate {done.certificate}" if done.certificate else "a certificate from before 0.6"
    head = f"{path} ({named}" + (f", an erasure by {'subject' if done.kind == 'subject' else 'URI'})" if done.kind else ")")
    if done.listed:
        head += f", {done.present} of {plural(done.listed, 'listed record')} here"
    said = {"refused": f"refused: {done.why}", "nothing": f"nothing to replay: {done.why}",
            "live": f"not complete: {done.why}: {', '.join(r[:12] for r in done.live)}",
            "already_erased": "already erased: every record it lists here is a tombstone or still held back from "
                              "it, and nothing under its hash is live or in plaintext where the erasure redacts it",
            "would_replay": "would replay", "replayed": "replayed",
            "owed_completed": f"completed what it owed: {done.why}",
            "would_complete_owed": f"would complete what it owed: {done.why}"}[done.outcome]
    print(f"{head}: {said}")
    if matched := done.subjects or done.uris:
        print(f"  maps to {plural(len(matched), 'identifier')} here (hash {done.hash})"
              + (f": {', '.join(matched)}" if args.show_identifiers else ""))
    verb = "would erase" if args.dry_run else "erased"
    for c in done.erasures:
        print(f"  {verb} {plural(sum(c.by_kind.values()), 'record')}: {counted(c.by_kind, by_count=True) or 'none'}"
              + ("" if args.dry_run else f" (certificate {c.id})"))
        _print_held(c)
    if done.forced:
        print(f"  --force: {plural(len(done.forced), 'record')} it lists as held, kept by nothing here, "
              f"{'would be' if args.dry_run else 'were'} erased (the erasure's reason says so)")
    if done.sources_only:
        print("  --this-ledger: replayed though only its sources are here (the erasure's reason says so)")
    if done.other_ledger:
        print(f"  --this-ledger: replayed though it names {done.other_ledger} (the erasure's reason says so)")
    if done.renamed_from:
        print(f"  this ledger by its ID, though the certificate names schema {done.renamed_from}: restored or renamed "
              "under another name")


def _retention_everywhere(args) -> None:
    """`receipt retention --all-tenants ...`: the command in this schema and every Enterprise tenant's."""
    _everywhere(args, lambda led: _retention(led, args, skip_placed=True))


def _pii_scan_everywhere(args) -> None:
    """`receipt pii scan --all-tenants ...` (BZ-23): the scan in this schema and every Enterprise tenant's, each with the
    scanners RECEIPTDB_SCAN names; a tenant nothing has written to yet is skipped (nothing to analyse)."""
    from . import scanners

    def scan(led: Ledger) -> None:
        scanners.attach(led)
        _pii(led, args)
    _everywhere(args, scan, missing="no ledger here yet (nothing to analyse)")


def _tenant_schemas(conn) -> list[str]:
    """Every Enterprise tenant's schema; none on a Community install, where `--all-tenants` is this schema alone (so
    the Helm chart's Jobs, which pass it, run on either edition's image: M6-06)."""
    try:
        from receiptdb_ee.control import tenant_schemas
    except ImportError:
        return []
    return tenant_schemas(conn)


def _everywhere(args, run: Callable[[Ledger], None], missing: str | None = None) -> None:
    """`run` in this schema and every Enterprise tenant's (`--all-tenants`), one failing schema not stopping the rest (its
    error is printed and the exit status is 1); with `--json`, one object per schema. `missing`: what is said of a schema
    with no ledger, which is then skipped (else `run` meets it)."""
    import contextlib
    import io

    if getattr(args, "tenant", None):
        raise Usage("--all-tenants and --tenant: one of them")
    led = Ledger.connect(args.dsn, args.schema)
    try:
        schemas = [args.schema, *_tenant_schemas(led.conn)]
    finally:
        led.close()
    failed = False
    for schema in schemas:
        out = io.StringIO()
        led = None
        try:
            led = Ledger.connect(args.dsn, schema)
            if missing is not None and not led.exists():
                print(json.dumps({"schema": schema, "result": None, "message": missing}) if args.json
                      else f"{schema}:\n  {missing}")
                continue
            led = attach_extensions(led)
            with contextlib.redirect_stdout(out):
                run(led)
        except (SystemExit, Exception) as e:  # noqa: BLE001 -- a schema's failure is reported; the others still run
            failed = True
            if not (isinstance(e, SystemExit) and e.code == EXIT_FAILED):  # else it ran and reported what failed (AY-8)
                print(f"{schema}: error: {e.code if isinstance(e, SystemExit) else e}", file=sys.stderr)
                continue
        finally:
            if led is not None:
                led.close()
        if args.json:
            print(json.dumps({"schema": schema, "result": json.loads(out.getvalue())}))
        else:
            print(f"{schema}:\n" + "".join(f"  {line}\n" for line in out.getvalue().splitlines()), end="")
    if failed:
        sys.exit(1)


def _retention(led, args, skip_placed: bool = False) -> None:
    """`receipt retention`: requirements (ADR-0026), then deferred erasures completed, then the age limit applied.
    `skip_placed`: `require` places nothing the schema already holds (same kind, days and authority), so that
    `--all-tenants` can be run again after a tenant is created."""

    if args.retention_cmd == "require":
        if skip_placed:
            for q in led.retention_requirements():
                if (q["kind"], q["keep_days"], q["authority"]) == (args.req_kind, args.keep_days, args.authority):
                    print(json.dumps(q, indent=2) if args.json else
                          f"already placed {q['id']}: {q['kind']} kept {plural(q['keep_days'], 'day')} ({q['authority']})")
                    return
        q = led.place_retention_requirement(args.req_kind, args.keep_days, authority=args.authority, reason=args.reason,
                                            created_by=args.created_by)
        if args.json:
            _emit(q)
            return
        print(f"placed {q['id']}: {q['kind']} kept {plural(q['keep_days'], 'day')} ({q['authority']})")
        return
    if args.retention_cmd == "retire":
        try:
            q = led.retire_retention_requirement(args.id, args.reason, args.retired_by)
        except NotFoundError:
            sys.exit(f"no retention requirement {args.id} (`receipt retention list --all` shows every requirement)")
        if args.json:
            _emit(q)
            return
        print(f"retired {q['id']} ({q['kind']}, {q['authority']}): what it kept is erased by the next `receipt retention`")
        return
    if args.retention_cmd == "list":
        found = led.retention_requirements(include_retired=args.all)
        if args.json:
            print(json.dumps(found, indent=2))
        elif not found:
            print("no retention requirements")
        for q in found if not args.json else []:
            state = f"retired {q['retired_at'][:10]}" if q["retired_at"] else f"keeps {plural(q['held'], 'record')}"
            if not q["retired_at"] and not q["records"]:
                state += f"; warning: no record of kind {q['kind']!r} exists yet"
            print(f"{q['id']}  {q['kind']}  {plural(q['keep_days'], 'day')}  {q['authority']!r}  {state}  ({q['reason']})")
        return
    if args.older_than_days is None and not args.complete_only:
        raise Usage("give --older-than-days, or --complete-only (or a subcommand: require, list, retire)")
    try:  # what completes is committed batch by batch; an erasure that can't stays deferred, and the run fails (AY-8)
        done, failed, unavailable = led.complete_deferred_erasures(dry_run=args.dry_run), [], False
    except DeferredErasureError as e:
        done, failed, unavailable = e.completed, e.failed, e.key_store_unavailable
    where = f"{led.schema()}: " if skip_placed else ""  # under --all-tenants stderr isn't redirected: say whose (BH-2)
    for f in failed if not args.json else []:
        print(f"{where}error: {plural(f['records'], 'record')} held back from the erasure {f['reason']!r} "
              f"{'stays' if f['records'] == 1 else 'stay'} held: {f['error']}", file=sys.stderr)
    out = {"dry_run": args.dry_run, "completed": [c.to_dict() for c in done], "failed": failed}
    if args.complete_only and args.json:
        _emit(out)
    elif done and not args.json:
        erased = sum(sum(c.by_kind.values()) for c in done)  # each record once: a certificate counts its own (FF-10)
        before = sum(len(c.records) for c in done) - erased
        print(f"{'would complete' if args.dry_run else 'completed'} {plural(len(done), 'deferred erasure')}: "
              f"{plural(erased, 'record')}"
              + (f" ({before} more listed, erased first by another erasure)" if before > 0 else ""))
    if args.complete_only:
        if not done and not failed and not args.json:
            print("no deferred erasures are due")
    else:
        cert = led.apply_retention(args.kind, args.older_than_days, dry_run=args.dry_run)
        if args.json:
            _emit({**out, "erased": cert.to_dict()})
        else:
            print(f"{'would erase' if args.dry_run else 'erased'} {plural(len(cert.records), 'record')}: "
                  f"{counted(cert.by_kind, by_count=True) or 'none'}")
            _print_held(cert)
    if failed:  # 75 when only a key store that didn't answer failed them: nothing changed for those, retry (F2 B)
        sys.exit(EXIT_TEMPFAIL if unavailable else EXIT_FAILED)


def _index(args) -> None:
    """`receipt index build|status|prune|checkpoints`, for one schema or (Enterprise) every tenant's too."""
    import time

    if getattr(args, "probe", False) and not args.dry_run:
        sys.exit("--probe goes with --dry-run: it asks the server for a build's memory and builds nothing")
    probed: dict[int, dict] = {}  # --probe's answers by memory
    schemas = [args.schema]
    if args.all_tenants:
        led = Ledger.connect(args.dsn, args.schema)
        try:
            schemas += _tenant_schemas(led.conn)
        finally:
            led.close()
    failed = partial = False

    def say(schema, message, **data):  # one line per schema: text, or with --json one object
        if args.json:
            print(json.dumps({"schema": schema, "message": message, **data}, default=str))
        else:
            print(f"{schema}: {message}")
    for schema in schemas:
        led = Ledger.connect(args.dsn, schema)
        if not led.exists():  # a tenant nothing has written to yet; the schema named alone is refused (AY-23)
            if not args.all_tenants:
                existing(led)
            led.close()
            say(schema, "no ledger here yet (nothing to index)", state="none")
            continue
        led = attach_extensions(led)
        try:
            if args.index_cmd == "checkpoints":
                from .checkpoints import Settle
                settled = Settle.wait(led.conn, args.wait)
                if settled is None:
                    s = Settle()
                    s.marks.append(s.mark(led.conn))
                    print(f"{schema}: no moment settled within {args.wait:g} s: held back by {s.holding(led.conn)}",
                          file=sys.stderr)
                    failed = True
                    continue
                r = led.checkpoint_passages(settled)
                if r["skipped"]:
                    say(schema, f"replay checkpoints not written: {r['skipped']}", written=0, skipped=r["skipped"])
                else:
                    say(schema, f"{plural(len(r['written']), 'replay checkpoint')} written"
                                + (f", up to {r['written'][-1].isoformat()}" if r["written"] else " (up to date)"),
                        written=len(r["written"]), last=r["written"][-1] if r["written"] else None)
                continue
            state = led.ann_index_state(args.model)
            if args.index_cmd == "prune":
                # What search reads (GH-12): retired passages, and vectors of models with no index, first; then the
                # indexes' prune. As text a line of its own; with --json in each model's object (`search_retirement`),
                # so a schema's lines stay one per model, or alone where nothing is embedded.
                # Run after run while capped (RECEIPTDB_SEARCH_RETIRE_MAX_ROWS a run, paced), and waiting while another
                # run (the server's worker) holds the ledger, up to RETIRE_LOCK_WAIT: the command does it all, or says
                # what it left and, after the rest, exits 4 (EXIT_PARTIAL).
                ft, left = _retire_all(led, args.full, schema)
                partial = partial or left is not None  # said; the index's prune and the other schemas go on
                pruned = led.prune_index(args.model, args.min_share)
                if not args.json or not pruned:
                    say(schema, f"search retirement: {plural(ft['retired'], 'passage')} and "
                                f"{plural(ft['vectors_retired'], 'vector')} no longer active taken out of what search "
                                f"reads{' (every live passage checked)' if ft['full'] else ''}", search_retirement=ft)
                for model, r in pruned.items():
                    if args.json:
                        r = {**r, "search_retirement": ft}
                    if r["retired"]:
                        say(schema, f"{model}: {plural(r['retired'], 'vector')} of retracted or superseded embeddings taken out "
                                    f"of the search index{', rebuilt' if r['rebuilt'] else ''}", model=model, **r)
                    else:
                        say(schema, f"{model}: {r['dead']} of its index entries are for retracted or superseded "
                                    f"embeddings ({100 * r['share']:.1f}%): nothing to do", model=model, **r)
                continue
            if args.index_cmd == "status":
                if args.json:
                    print(json.dumps({"schema": schema, **led.ann_index_state(args.model, count=True)}))
                else:
                    print(f"{schema}: {_describe_index(state)}")
                continue
            if state["model"] is None:
                say(schema, "nothing embedded yet (nothing to index)", state="none")
                continue
            if getattr(args, "dry_run", False):  # the plan, nothing built (GH-7); --probe asks the server for the memory, for a moment
                plan = led.ann_build_plan(state["model"], m=args.m, ef_construction=args.ef_construction,
                                          maintenance_work_mem=args.maintenance_work_mem)
                if args.probe:  # once per size, so once for every tenant under the same cap: one database's memory
                    if plan["memory_mb"] not in probed:
                        probed[plan["memory_mb"]] = led.probe_build_memory(plan["memory_mb"])
                    plan["probe"] = probed[plan["memory_mb"]]
                say(schema, _describe_plan(plan), dry_run=True, **plan)
                continue
            rebuild = args.rebuild and state["state"] in ("ready", "invalid")  # an unrecorded index is rebuilt too
            if state["state"] == "ready" and not rebuild and not state["leftover"] and not state["building"]:
                say(schema, f"the {state['model']} index is ready{_outgrown_line(state)}", **state)
                continue
            started = time.monotonic()

            def in_turn(**more) -> tuple[dict | None, dict | None]:
                """A build in the database's build turn (GH-14): every ReceiptDB build takes it, one at a time. The
                state is read again once the turn is ours: a build that ran while this waited (a server's, of this
                ledger) may have left the index ready, and then nothing is built here: (None, that state)."""
                from .ledger import build_turn

                def waiting(so_far: float) -> None:  # said at once, then once a minute
                    print(f"{schema}: another ReceiptDB index build holds the database's build turn; waiting"
                          f"{f' ({so_far:.0f} s so far)' if so_far >= 1 else ''}", file=sys.stderr)
                with build_turn(led.conn, waiting):
                    now = led.ann_index_state(state["model"])
                    if (now["state"] == "ready" and not now["leftover"] and not now["building"]
                            and not more.get("rebuild")):
                        return None, now
                    return led.create_ann_index(state["model"], args.dim, m=args.m, ef_construction=args.ef_construction,
                                                ef_search=args.ef_search, maintenance_work_mem=args.maintenance_work_mem,
                                                parallel_workers=args.parallel_workers, **more), None
            try:
                result, ready = in_turn(rebuild=rebuild)
            except Exception as e:  # noqa: BLE001 - report, go on with the other schemas, exit non-zero at the end
                print(f"{schema}: building the {state['model']} index failed: {e}", file=sys.stderr)
                failed = True
                continue
            if ready is not None:  # built by another while this waited for the turn: said as the ready one above
                say(schema, f"the {ready['model']} index is ready{_outgrown_line(ready)}", **ready)
                continue
            # Another process is building it: wait for that build, as long as it takes (as our own would: PostgreSQL
            # frees the lock when the build ends or its session does, and the Helm Job's deadline bounds a Job).
            waited, said = False, 0.0
            while result["state"] == "building":
                if not waited or time.monotonic() - said >= 60:  # said at once, then once a minute
                    so_far = "" if not waited else f" ({time.monotonic() - started:.0f} s so far)"
                    print(f"{schema}: the {state['model']} index is being {'rebuilt' if state['state'] == 'ready' else 'built'} "
                          f"by another process; waiting{so_far}", file=sys.stderr)
                    said = time.monotonic()
                waited = True
                time.sleep(5)
                state = led.ann_index_state(state["model"])
                if state["building"]:  # still running (a rebuild elsewhere: ready, still building): nothing to ask yet
                    continue
                if state["state"] == "ready" and not state["leftover"]:
                    result = state
                else:  # that build failed or was stopped: ours replaces or clears what it left
                    # the same build as ours above, the operator's flags included (they were dropped here before M5-42)
                    result, ready = in_turn()
                    if ready is not None:  # another build left it ready meanwhile: as the branch above
                        state = result = ready
            if result is state and rebuild:  # the other process's build ended: said as it is, not as a build of ours
                say(schema, f"the {state['model']} index is ready{_outgrown_line(state)}: another process's build ended "
                            f"after {time.monotonic() - started:.0f} s of waiting, and nothing was rebuilt here (if that "
                            "build was not a rebuild, run `receipt index build --rebuild` again)", **state)
                continue
            cleared = (f"; dropped {', '.join(result['cleared'])}, left by an interrupted rebuild"
                       if result.get("cleared") else "")
            if state["state"] == "ready" and not rebuild and not result.get("adopted"):  # only a leftover to clear
                say(schema, f"the {state['model']} index is ready{_outgrown_line(state)}{cleared}",
                    **{**state, "leftover": False, "cleared": result.get("cleared", [])})
                continue
            done = ("finished the interrupted rebuild of" if result.get("replaced") and result.get("adopted") else
                    "rebuilt" if result.get("replaced") else "adopted" if result.get("adopted") else "built")
            say(schema, f"{done} the {result['model']} index over "
                        f"{result.get('vectors', '?')} vectors in {time.monotonic() - started:.0f} s "
                        f"(m={result.get('m')}, ef_construction={result.get('ef_construction')}){cleared}",
                seconds=round(time.monotonic() - started, 1), **result)
        finally:
            led.close()
    if failed:
        sys.exit(1)
    if partial:
        sys.exit(EXIT_PARTIAL)


def _embed_model(args) -> None:
    """`receipt embed-model show|set`: the active model, named before a writer's first embedding picks it (F-31)."""
    from .embedders import model_name

    _resolve_tenant(args)
    _refuse_removed_tenant(args, builds=args.embed_model_cmd == "set")
    led = Ledger.connect(args.dsn, args.schema)
    try:
        if args.embed_model_cmd == "set":
            led.init_schema()
            try:
                model = led.set_active_model(model_name(args.name))
            except ReceiptError as e:
                sys.exit(str(e))
            _emit({"active_embedding_model": model}) if args.json else print(f"active embedding model: {model}")
            return
        model = existing(led).active_model()  # `show` writes nothing, a ledger least of all (AY-23)
        if args.json:
            _emit({"active_embedding_model": model})
        else:
            print(f"active embedding model: {model or 'none yet (the first model a writer sends will become it: `receipt embed-model set`)'}")
    finally:
        led.close()


def _config_check(args) -> None:
    """`receipt config check`: every setting parsed and validated against receiptdb.config, printed with
    secrets redacted, the combinations that don't work together, and (unless --offline) the database the
    server would use: reachable, its versions, the schema's version, and the pooler check the server runs
    at start, and whether the connecting role owns RECEIPTDB_SCHEMA's ACL index, so batch writes can merge its
    pending list (M5-43; that schema only: tenants' schemas are owned by the same migrating role in practice).
    Exit status 1 when anything is an error."""

    report = config.check()
    database: dict = {}
    if not args.offline:
        database = _config_database(report)
    pinning = _config_pinning() if report.ok else None
    if args.json:
        print(json.dumps({**report.as_dict(), "database": database, "pinning": pinning}, indent=2, default=str))
    else:
        width = max(len(name) for name in config.SETTINGS) + 2
        for section, title in config.SECTIONS.items():
            rows = [r for r in report.rows if r.section == section]
            if section in (config.SERVICES, config.DEVELOPMENT):
                rows = [r for r in rows if r.source == "set"]  # other services' variables: only what's set
            if not rows:
                continue
            print(title)
            for r in rows:
                if r.error:
                    shown = f"INVALID: {r.error}"
                elif r.source == "unset":
                    shown = "(unset)"
                elif r.source == "default":
                    shown = f"{r.value} (default)"
                else:
                    shown = r.value
                print(f"  {r.name:<{width}}{shown}")
        if pinning:
            print("Workers' CPUs (receipt serve, M5-41)")
            print(f"  {'plan':<{width}}{pinning['plan']}")
            print(f"  {'workers this machine fits':<{width}}{pinning['fits']}")
        if database:
            print("Database")
            for k, v in database.items():
                print(f"  {k:<{width}}{v}")
        for w in report.warnings:
            print(f"warning: {w}")
        for e in report.errors:
            print(f"error: {e}")
        print("ok: every setting parses and the combinations work together" if report.ok
              else f"{plural(len(report.errors), 'error')}: fix {'it' if len(report.errors) == 1 else 'them'} before "
                   "starting the server")
    if not report.ok:
        sys.exit(1)


def _feed_fork(led: Ledger, args) -> None:
    """`receipt feed fork`: fork the change feed by hand (migration 0033, roadmap M5-10). A crash, failover or physical
    restore forks it by itself, at the first write or feed read, and so does every PostgreSQL start (0036: a copy of a
    cleanly stopped data directory, a dump with its unlogged data loaded into another server); a dump that carried the
    feed's unlogged markers (`feed_floor`, `feed_start`), loaded into the running server it was taken from, doesn't,
    since nothing tells its history from the one consumers saw."""
    from .incarnation import FEED_ID_WARN
    if led.conn.execute("SELECT to_regprocedure(quote_ident(%s) || '.receiptdb_feed_fork(boolean,boolean)') IS NULL AS missing",
                        (led.schema(),)).fetchone()["missing"]:
        sys.exit(f"schema {led.schema()!r} is older than this release: `receipt migrate` first")
    fork = led.fork_feed(force=True)
    if args.json:
        _emit({"schema": led.schema(), **fork})
    else:
        print(f"forked the change feed of schema {led.schema()}: event IDs continue from {fork['floor'] + 1:,}, and a "
              f"cursor naming an event this database doesn't hold resumes after position {fork['before_seq']:,}, the "
              f"last one before the fork (consumers see some events again; only an event that committed in the "
              f"instant of the restore point, out of ID order, can be missed)")
    if fork.get("clock_behind"):
        print("warning: the database clock is behind the event IDs this schema holds: the fork continues past them, "
              "but a later restore of the same backup can reuse IDs; restore and promote onto hosts with synchronised "
              "clocks", file=sys.stderr)
    if fork["floor"] >= FEED_ID_WARN:
        print(f"warning: event IDs are at or past 2^52 ({fork['floor']:,}): JavaScript and other JSON parsers that "
              f"read numbers as doubles stop being exact at 2^53", file=sys.stderr)


def _config_pinning() -> dict:
    """What `receipt serve` would pin for RECEIPTDB_WORKERS on this machine, without pinning anything (M5-41)."""
    from . import pinning
    p = pinning.machine_plan(config.get("RECEIPTDB_WORKERS"))
    return {"plan": pinning.describe(p), "pinned": not p.reason, "reason": p.reason,
            "slots": [pinning._ranges(s) for s in p.slots], "cores": len(p.cores),
            # one worker per vCPU (docs/ops/scaling.md, "Sizing"): SMT siblings count, whatever a slot's width
            "fits": max(1, int(p.quota) if p.reason == "quota" else len(p.cpus))}


_ACL_NOT_OWNED = ("the connecting role {role} doesn't own records_acl_principals_idx (owner {owner}): batch writes "
                  "can't merge its pending list, so restricted searches after one read it until autovacuum does; "
                  "connect as {owner}, or grant {owner} to {role} (RECEIPTDB_SCHEMA's index; tenants' schemas aren't checked)")
_NO_RECORDS_OF_KIND = ("a retention requirement names the kind {kind!r}, and no record of that kind exists yet: "
                       "right if none has been written, a mistake if the kind is misnamed")


def _same_database(dsn, direct, schema: str, report) -> str:
    """FZ-5: whether RECEIPTDB_DIRECT_DSN reaches the database RECEIPTDB_DSN does, by the database's incarnation (one
    row in `schema`'s unlogged marker, read, never claimed); a mismatch is an error, as the server's start refuses it."""
    import psycopg
    from psycopg import sql

    from . import dbwatch, pooling

    def read(conn) -> str | None:
        if conn.execute("SELECT to_regclass(format('%%I.incarnation', %s::text)) IS NULL", (schema,)).fetchone()[0]:
            return None
        row = conn.execute(sql.SQL("SELECT id::text FROM {}.incarnation LIMIT 1").format(sql.Identifier(schema))
                           ).fetchone()
        return row[0] if row else None
    try:
        with psycopg.connect(config.resolve(dsn), autocommit=True, prepare_threshold=None,
                             connect_timeout=pooling.CONNECT_TIMEOUT) as through:
            pooled = read(through)
        with pooling.connect(direct, autocommit=True) as around:
            ours = read(around)
    except psycopg.Error as e:
        report.errors.append(f"RECEIPTDB_DIRECT_DSN: can't read the database through it: {str(e).strip().splitlines()[0]}")
        return "failed"
    if pooled is None or ours is None:
        return "not compared (no incarnation recorded yet: the server's first start records one)"
    if pooled != ours:
        report.errors.append(dbwatch.mismatch_message(pooled, ours))
        return "a different database from RECEIPTDB_DSN"
    return "the same database as RECEIPTDB_DSN"


def _config_database(report) -> dict:
    """What the database the server would pool says, without creating or changing anything."""
    import psycopg
    from psycopg import sql
    from psycopg.rows import dict_row

    from . import migrate, pooling
    from .ledger import check_session_pooling, database_versions

    dsn = config.get("RECEIPTDB_DSN")
    transactional = config.get("RECEIPTDB_POOLER") == "transaction"
    schema = config.get("RECEIPTDB_SCHEMA")
    out: dict = {"dsn": config.redact_dsn(dsn)}
    try:
        # As the server connects (a primary only, M5-10): a DSN that reaches a standby fails here as it would there
        with pooling.connect(dsn, connect_timeout=10, row_factory=dict_row, autocommit=True) as conn:
            versions = database_versions(conn)
            out["postgres"] = versions["postgres"]
            out["pgvector"] = versions["pgvector"] or "not installed"
            from . import replication  # synchronous replication is the supported HA configuration (M5-10)
            seen = replication.read(conn)
            out["replication"] = replication.describe(seen)
            report.warnings.extend(replication.assess(seen))
            if tenants := _tenant_schemas(conn):  # GH-6, Enterprise: each tenant's statements are entries of their own
                from . import statements
                maximum = statements.setting(conn)
                if maximum is not None:
                    out["pg_stat_statements.max"] = (f"{maximum:,} ({statements.needed(len(tenants) + 1):,} advised for "
                                                     f"{plural(len(tenants), 'tenant')}, with headroom)")
                    if said := statements.warning(maximum, len(tenants)):
                        report.warnings.append(said)
            exists = conn.execute("SELECT EXISTS (SELECT 1 FROM information_schema.schemata WHERE schema_name = %s) AS e",
                                  (schema,)).fetchone()["e"]
            if exists:
                conn.execute(sql.SQL("SET search_path TO {}, public").format(sql.Identifier(schema)))
                current = migrate.version(conn)
                latest = migrate.latest_version()
                out["schema"] = (f"{schema}: version {current} of {latest}" if current is not None
                                 else f"{schema}: exists, no ReceiptDB tables yet")
                if current is not None and current <= latest:
                    for q in conn.execute(
                            """SELECT kind FROM retention_requirements q WHERE retired_at IS NULL
                               AND NOT EXISTS (SELECT 1 FROM records r WHERE r.kind = q.kind)""").fetchall() \
                            if conn.execute("SELECT to_regclass('retention_requirements') AS t").fetchone()["t"] else []:
                        report.warnings.append(_NO_RECORDS_OF_KIND.format(kind=q["kind"]))
                    from .ledger import Ledger, acl_index_owner
                    acl = acl_index_owner(conn, schema)  # M5-43: who may merge the ACL index's pending list
                    if acl is not None and not acl["owns"]:
                        report.warnings.append(_ACL_NOT_OWNED.format(**acl))
                    ann = Ledger(conn, schema).ann_index_state()  # M5-42: a graph the corpus has outgrown
                    if ann.get("outgrown"):
                        report.warnings.append(f"the {ann['model']} search index{_outgrown_line(ann)}")
                if current is not None and current > latest:
                    report.errors.append(f"the schema is at version {current}, newer than this release's {latest}: "
                                         "run a release that knows it")
            else:
                out["schema"] = f"{schema}: not created yet (the first start creates it)"
    except psycopg.Error as e:
        out["error"] = str(e).strip().splitlines()[0]
        report.errors.append(f"RECEIPTDB_DSN: can't connect: {out['error']}")
        return out
    try:  # the check the server runs at start: session state must stay with the connection (audit F-5)
        if transactional:
            direct = config.get("RECEIPTDB_DIRECT_DSN")
            if direct:
                check_session_pooling(direct, what="RECEIPTDB_DIRECT_DSN")
                out["pooling"] = "transaction (RECEIPTDB_DIRECT_DSN gives sessions of their own)"
                out["direct"] = _same_database(dsn, direct, schema, report)
            if config.get("RECEIPTDB_SEARCH_IMPLICIT"):  # pipelined searches are tested with one PgBouncer (FZ-15)
                version, why = pooling.pooler_version(dsn)
                tested = ".".join(map(str, pooling.TESTED_PGBOUNCER))
                out["pooler"] = (f"PgBouncer {version} (searches tested with {tested})" if version else
                                 f"version unreadable ({why}); searches tested with PgBouncer {tested}")
                if warning := pooling.pooler_warning(version):
                    report.warnings.append(warning)
        else:
            check_session_pooling(dsn)
            out["pooling"] = "session (direct connections or a session-mode pooler)"
            if (direct := config.get("RECEIPTDB_DIRECT_DSN")) and config.resolve(direct) != config.resolve(dsn):
                out["direct"] = _same_database(dsn, direct, schema, report)
    except Exception as e:  # ReceiptError from the probe, or a connection error on the direct DSN
        out["pooling"] = "failed"
        report.errors.append(str(e))
    timeouts = pooling.timeouts_from_env(pooling.SERVER_DEFAULTS)
    out["timeouts"] = (f"statement {timeouts.statement:g}s, lock {timeouts.lock:g}s, idle {timeouts.idle:g}s, "
                       f"cascade {timeouts.cascade:g}s (the server's; the CLI has none unless set)")
    return out


def _outgrown_line(state: dict) -> str:
    """For a ready index whose corpus has outgrown its graph (M5-42): what it was built at and the rebuild to run."""
    if not state.get("outgrown"):
        return ""
    from .ledger import _ann_pick
    m, efc, _ = _ann_pick(state["vectors_estimate"])
    built = (f"{state['built_vectors']:,} vectors" if state.get("built_vectors") is not None
             else "a size not recorded (before M5-42)")
    return (f"; built at {built} with m={state['m']}, the corpus is now about {state['vectors_estimate']:,}: "
            f"`receipt index build --rebuild` picks m={m}, ef_construction={efc} (about 4 minutes per million vectors "
            f"on 8 cores, estimated; concurrently: searches and writes go on). Search breadth follows the corpus: "
            f"{state['ef_search']} ({state['ef_source']})")


def _describe_plan(plan: dict) -> str:
    """`receipt index build --dry-run`: what a build would be given and do (GH-7), and with --probe what the server said."""
    from .annbuild import CAP_NAMES, mb
    share = plan["in_memory_share"]
    where = ("all of it in memory" if share >= 1 else
             f"about {round(100 * (1 - share))}% of it on disk, several times slower: give it {mb(plan['needed_mb'])} "
             "(RECEIPTDB_INDEX_BUILD_MEMORY_MB) if the database server has that much free")
    par = plan["parallel"]
    if not par["workers"]:
        shm = "no parallel workers (max_parallel_maintenance_workers is 0): no shared memory for the graph"
    else:
        shm = (f"a parallel build (up to {par['workers']} workers) reserves all {mb(par['shm_mb'])} as dynamic shared "
               f"memory at its start ({par['dynamic_shared_memory_type']}"
               f"{': /dev/shm' if par['dynamic_shared_memory_type'] == 'posix' else ''})")
        if par["pool_may_cover"]:
            shm += (f", which min_dynamic_shared_memory ({mb(par['min_dynamic_shared_memory_mb'])}) may cover "
                    "(shared with every parallel query)")
        shm += "; short of it, the build runs on one core"
    out = (f"the {plan['model']} index would be built over {plan['vectors']:,} vectors (m={plan['m']}, "
           f"ef_construction={plan['ef_construction']}): it needs {mb(plan['needed_mb'])} to build in memory and "
           f"would get {mb(plan['memory_mb'])} ({CAP_NAMES[plan['cap']]}), {where}; {shm}. Nothing built (--dry-run)")
    probe = plan.get("probe")
    if probe is not None:
        if probe["granted"] is None:
            out += f". Probe: {probe['error']}"
        elif probe["granted"]:
            out += f". Probe: the server granted a parallel build {mb(probe['memory_mb'])}"
        elif probe["shared_memory"] == "short":
            out += (f". Probe: the server could not give a parallel build {mb(probe['memory_mb'])} of shared memory "
                    "(/dev/shm too small: docs/ops/scaling.md); a build would run on one core")
        else:
            out += f". Probe: the server refused it ({probe['sqlstate']}: {probe['error']})"
    return out


def _describe_index(state: dict) -> str:
    if state["model"] is None:
        return "nothing embedded yet"
    what = f"the {state['model']} index is {state['state']}"
    if state["state"] == "ready" and state.get("building"):
        what += (" (a rebuild, or the clearing of what an interrupted one left, is running: search uses this index "
                 "until it ends)")
    if state.get("leftover"):
        what += " (an interrupted rebuild left an index beside it: `receipt index build` finishes or clears it)"
    if state["state"] == "ready":
        from .annbuild import describe_build
        return what + _outgrown_line(state) + describe_build(state.get("build"))
    if state["needed"]:
        return f"{what} and needed: at least {state['threshold']} vectors, so search is exact and grows with the corpus"
    return f"{what} (fewer than {state['threshold']} vectors: exact search is fine for now)"


def _migrate(args) -> None:
    """`receipt migrate`: what a server's start upgrades, before it (roadmap M4-12, finding AY-7): the schema's
    migrations, each in its own transaction and reported as it ends; with Enterprise licensed, every tenant's schema
    too and the licensed components in each. A server started afterwards finds every schema current in one query."""
    import logging
    import time

    import psycopg

    from . import migrate, pooling

    steps: list[dict] = []
    hashes: list[dict] = []  # the one-time conversion to keyed hashes the start also runs (ADR-0011), per schema

    class Report(logging.Handler):
        def emit(self, record):
            step = getattr(record, "migration", None)
            if step is not None:
                steps.append(step)
            if not args.json or record.levelno >= logging.WARNING:  # waiting for another process's lock, a failure
                print(record.getMessage(), file=sys.stderr, flush=True)

    class Converted(logging.Handler):
        def emit(self, record):
            if getattr(record, "hashes", None) is not None:
                hashes.append(record.hashes)

    logger, handler = logging.getLogger("receiptdb.migrate"), Report()
    ledger_log, converted = logging.getLogger("receiptdb.ledger"), Converted()
    level, propagate, ledger_level = logger.level, logger.propagate, ledger_log.level
    logger.addHandler(handler)
    logger.setLevel(logging.INFO)
    logger.propagate = False
    ledger_log.addHandler(converted)
    ledger_log.setLevel(min(ledger_log.getEffectiveLevel(), logging.INFO))
    started = time.monotonic()
    try:
        schemas = None
        try:
            import receiptdb_ee
            everywhere = getattr(receiptdb_ee, "migrate", None)
        except ImportError:
            everywhere = None
        if everywhere is not None:
            schemas = everywhere(args.dsn, args.schema)  # None: Enterprise is off here, so the server would do this
        if schemas is None:
            led = Ledger.connect(args.dsn, args.schema)
            try:
                led.init_schema()
            finally:
                led.close()
            schemas = [args.schema]
    except migrate.SchemaTooNewError as e:
        sys.exit(str(e))
    except psycopg.Error as e:  # the step that failed was logged above, with the version the schema stays at
        if pooling.lost(e):
            raise  # no database to upgrade: said as every command says it
        sys.exit(f"the upgrade stopped: {str(e).strip().splitlines()[0] if str(e).strip() else type(e).__name__}; "
                 "the migrations before it are kept, and running `receipt migrate` again continues from there")
    finally:
        logger.removeHandler(handler)
        logger.setLevel(level)
        logger.propagate = propagate
        ledger_log.removeHandler(converted)
        ledger_log.setLevel(ledger_level)
    seconds = round(time.monotonic() - started, 3)
    if args.json:
        _emit({"schemas": schemas, "steps": steps, "hashes": hashes, "seconds": seconds})
        return
    for h in hashes:
        print(f"{h['schema']}: stored hashes converted to the secret ({plural(h['layers'], 'layer')}) in {h['seconds']:.2f} s: "
              + ", ".join(f"{n} {table}" for table, n in h["converted"].items()))
    applied = [s for s in steps if s["step"] != "baseline"]
    current = f"{len(schemas)} schemas are current" if len(schemas) > 1 else f"schema {schemas[0]} is current"
    done = [f"{plural(len(applied), 'migration')} applied"] if applied else []
    done += [f"hashes converted in {plural(len(hashes), 'schema')}"] if hashes else []
    print(f"{' and '.join(done)} in {seconds:.1f} s; {current}" if done else f"nothing to do: {current}")


def _support_bundle(args) -> None:
    """`receipt support-bundle` (ADR-0034 point 7): the CLI process's bundle on one connection, `RECEIPTDB_DIRECT_DSN`'s
    when set and otherwise `RECEIPTDB_DSN`'s, each check scoped to its transaction so a transaction pooler in the path
    copes; never creating a schema, the deployment's ledgers one at a time."""
    from contextlib import contextmanager

    from psycopg.rows import dict_row

    from . import pooling, support

    dsn = args.dsn or config.conninfo("RECEIPTDB_DIRECT_DSN") or config.conninfo("RECEIPTDB_DSN")
    conn = None

    @contextmanager
    def connection():
        nonlocal conn
        if conn is None or conn.closed:
            # A standby too: the bundle only reads, and is wanted most when something is wrong (a VIP left on one)
            conn = pooling.connect(dsn, row_factory=dict_row, autocommit=True, connect_timeout=int(support.CONNECT_SECONDS),
                                   target_session_attrs="any")
        yield conn

    try:
        name, data, manifest = support.bundle(support.Source("cli", args.schema, connection, transactional=True,
                                                             hooks=support.enterprise_hooks()))
    finally:
        if conn is not None:
            conn.close()
    out = args.out or name
    if out == "-":
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()
    else:
        with open(out, "wb") as f:
            f.write(data)
    if args.json:
        print(json.dumps(manifest, indent=2, default=str), file=sys.stderr if out == "-" else sys.stdout)
    elif out != "-":
        print(f"wrote {out} ({len(data)} bytes): read each file before sending it", file=sys.stderr)


class _NamedSchema(argparse.Action):
    """`--schema`, noting that the command line named it (`schema_named`): a default from RECEIPTDB_SCHEMA doesn't, and
    `receipt ledger new-id` asks for the deployment's own schema by name. Set by the parser itself, so an abbreviation
    (`--sch`) counts as it parses."""

    def __call__(self, parser, namespace, values, option_string=None):
        namespace.schema, namespace.schema_named = values, True


def build_parser() -> argparse.ArgumentParser:
    """The `receipt` command line (docs/cli.md is rendered from it by scripts/reference.py)."""
    ap = argparse.ArgumentParser(prog="receipt", description="Inspect and operate on a ReceiptDB ledger.")
    ap.add_argument("--version", action="version", version=f"receipt {__version__}")
    ap.add_argument("--dsn", help="Postgres DSN (default: $RECEIPTDB_DSN or local docker)")
    ap.add_argument("--schema", default=config.get("RECEIPTDB_SCHEMA"), type=schema_arg, action=_NamedSchema,
                    help="Postgres schema, a lowercase identifier (default: $RECEIPTDB_SCHEMA or receipt)")
    ap.set_defaults(schema_named=False)
    sub = ap.add_subparsers(dest="cmd", required=True)
    _json_arg(sub.add_parser("status", help="record counts by status and kind, and the active embedding model"))
    p = sub.add_parser("config", help="the configuration: every setting read from the environment (docs/configuration.md)")
    cfg = p.add_subparsers(dest="config_cmd", required=True)
    c = cfg.add_parser("check", help="validate every setting, print them with secrets redacted, and check the database "
                                     "the server would use (the ACL index's owner in RECEIPTDB_SCHEMA only, not tenants'); "
                                     "exit 1 on any error")
    c.add_argument("--offline", action="store_true", help="don't connect to the database")
    c.add_argument("--json", action="store_true", help="the same as JSON, for scripts")
    p = sub.add_parser("migrate", help="upgrade the schema now, as the server's start would: each pending migration in its "
                                       "own transaction, each reported as it ends, and the one-time conversion to keyed hashes "
                                       "a new RECEIPTDB_SUBJECT_SECRET calls for; with Enterprise, every tenant's schema "
                                       "too. Run it before starting a release (the Helm chart does); running it again after "
                                       "a failure continues from the first migration not done")
    _json_arg(p)
    p = sub.add_parser("support-bundle", help="write one archive of this installation's diagnostics for a support ticket: "
                                              "versions, the database, the settings by their redaction class, each "
                                              "ledger's schema, readiness and queues, and this process's last warnings "
                                              "and errors, without record content or secrets (docs/ops/monitoring.md, \"The "
                                              "support bundle\"); it never contacts the server")
    p.add_argument("--out", metavar="FILE", help="where to write it (default: the archive's own name in the current "
                                                 "directory; - writes it to stdout)")
    _json_arg(p, "print the manifest as JSON")
    sub.add_parser("mcp", help="run the MCP server over stdio (needs receiptdb[mcp])")
    p = sub.add_parser("completion", help="print the shell's completion script: source <(receipt completion bash)")
    p.add_argument("shell", choices=SHELLS)
    p = sub.add_parser("embed-model", help="the embedding model the ledger searches with: show it, or name it before "
                                           "anything is written (otherwise the first model any writer sends becomes it)")
    em = p.add_subparsers(dest="embed_model_cmd", required=True)
    e = em.add_parser("show", help="the active model, or none yet")
    _json_arg(e)
    _tenant_arg(e)
    e = em.add_parser("set", help="name the active model; another name is taken while nothing is embedded under it, "
                                  "and after that is a backfill and a cutover")
    e.add_argument("name", help="as RECEIPTDB_EMBED_MODEL names one: BAAI/bge-small-en-v1.5, openai:text-embedding-3-small, "
                                "ollama:nomic-embed-text, hash")
    _json_arg(e)
    _tenant_arg(e)
    p = sub.add_parser("serve", help="run the HTTP API (needs receiptdb[server])")
    p.add_argument("--host", default="127.0.0.1", help="the address to listen on; beyond localhost needs authentication")
    p.add_argument("--port", type=int, default=8321, help="the port to listen on")
    p.add_argument("--workers", type=int, default=config.get("RECEIPTDB_WORKERS"),
                   help="server processes, one per vCPU (default $RECEIPTDB_WORKERS or 1). Each holds its own "
                        "connection pool: size Postgres max_connections for workers x RECEIPTDB_POOL_SIZE x replicas")
    p.add_argument("--forwarded-allow-ips", default=config.get("RECEIPTDB_FORWARDED_ALLOW_IPS") or "", metavar="IPS",
                   help="the proxies' own addresses or networks, comma-separated, whose X-Forwarded-For names the client; no client "
                        "may be among them (docs/ops/security.md, \"Rate limits\"; default: loopback only)")
    p.add_argument("--root-path", default=config.get("RECEIPTDB_ROOT_PATH") or "", metavar="PREFIX",
                   help="the path prefix a reverse proxy serves the API under and strips, e.g. /receiptdb "
                        "(default $RECEIPTDB_ROOT_PATH)")
    p = sub.add_parser("audit", help="export answer receipts as JSON Lines",
                       epilog="An erased answer is listed too, as a tombstone: its ID, times, status (`erased`) and "
                              "lineage IDs, its content (`question`, `answer`, `asked_by`) null; its erasure "
                              "certificate is its record.")
    p.add_argument("--since", help="ISO 8601 start (inclusive)")
    p.add_argument("--until", help="ISO 8601 end (exclusive)")
    p.add_argument("--asked-by", help="only answers this user asked")
    p.add_argument("--source", help="only answers whose lineage includes this source URI")
    p.add_argument("--out", help="output file (default: stdout)")
    p = sub.add_parser("retention", help="erase content of old records, keeping tombstones; first completes the "
                                         "erasures holds and retention requirements deferred, where nothing keeps them now")
    p.add_argument("--kind", default="answer", help="the record kind to erase content of")
    p.add_argument("--older-than-days", type=int, help="erase records of --kind older than this (needed unless "
                                                       "--complete-only or a subcommand)")
    p.add_argument("--complete-only", action="store_true", help="only complete deferred erasures")
    p.add_argument("--dry-run", action="store_true", help="show what would be erased; change nothing")
    _json_arg(p, "the result as JSON: `dry_run`; `completed`, the certificates of the deferred erasures completed; "
                 "`failed`, those that stay deferred (`reason`, `scope`, `records`, `error`; exit status 1); and "
                 "without --complete-only `erased`, the age limit's certificate")
    p.add_argument("--all-tenants", action="store_true",
                   help="this schema and every ReceiptDB Enterprise tenant's (the Helm retention CronJob uses this); "
                        "`require` skips a schema that already holds the requirement")
    req = p.add_subparsers(dest="retention_cmd")
    r = req.add_parser("require", help="keep records of a kind at least this long, deferring erasure")
    r.add_argument("--kind", dest="req_kind", required=True, choices=RECORD_KINDS, help="the record kind kept")
    r.add_argument("--keep-days", type=int, required=True, help="days from each record's creation")
    r.add_argument("--authority", required=True, help="the obligation, e.g. 'FINRA 4511, SEC 17a-4(b)(4)'")
    r.add_argument("--reason", required=True, help="kept with the requirement and in the log for good: name no one")
    r.add_argument("--created-by", default=os.environ.get("USER"), help="who placed it (default: $USER)")
    r.add_argument("--all-tenants", action="store_true", default=argparse.SUPPRESS,
                   help="in this schema and every ReceiptDB Enterprise tenant's, where not already placed")
    _json_arg(r, inherit=True)
    r = req.add_parser("list", help="retention requirements and how many records each keeps now")
    r.add_argument("--all", action="store_true", help="include retired requirements")
    r.add_argument("--all-tenants", action="store_true", default=argparse.SUPPRESS,
                   help="this schema and every ReceiptDB Enterprise tenant's")
    _json_arg(r, "the requirements as a JSON array", inherit=True)
    r = req.add_parser("retire", help="retire a requirement; the next run erases what it kept, unless something else keeps it")
    r.add_argument("id", help="the requirement's ID (`receipt retention list`)")
    _json_arg(r, inherit=True)
    r.add_argument("--reason", required=True, help="kept with the requirement and in the log for good: name no one")
    r.add_argument("--retired-by", default=os.environ.get("USER"), help="who retired it (default: $USER)")
    p = sub.add_parser("explain", help="show the derivation tree of a record")
    p.add_argument("id", help="record id or unique prefix")
    _json_arg(p, "the tree as text inside a JSON object")
    p = sub.add_parser("index", help="the search index (HNSW) of the active embedding model: part of setup, since "
                                     "without it search is exact and slows down as the corpus grows")
    index = p.add_subparsers(dest="index_cmd", required=True)
    b = index.add_parser("build", help="build it if it's missing; writes and searches keep working meanwhile. "
                                       "Waits for a build already running elsewhere. Safe to re-run")
    b.add_argument("--model", help="an embedding model (default: the active one)")
    b.add_argument("--dim", type=int, help="vector dimension: the model's (the default); another is refused")
    b.add_argument("--m", type=int, help="HNSW m (default: from the corpus size)")
    b.add_argument("--ef-construction", type=int, help="HNSW ef_construction (default: from the corpus size)")
    b.add_argument("--ef-search", type=int, help="search breadth stored for the model (default: from the corpus size)")
    b.add_argument("--maintenance-work-mem", metavar="SIZE",
                   help="Postgres maintenance_work_mem for the build, e.g. 2GB: large builds are much faster when "
                        "the whole graph fits in memory")
    b.add_argument("--parallel-workers", type=int, help="Postgres max_parallel_maintenance_workers for the build")
    b.add_argument("--rebuild", action="store_true",
                   help="replace a ready index with a new build (built beside it, so search keeps its index "
                        "meanwhile); `receipt index prune` does this by itself when it's worth it")
    b.add_argument("--dry-run", action="store_true",
                   help="build nothing: print the plan (vectors, m and ef_construction, the memory the graph needs "
                        "and the memory it would get, and where from, the share built in memory, the /dev/shm a "
                        "parallel build takes), from arithmetic and pg_settings only")
    b.add_argument("--probe", action="store_true",
                   help="with --dry-run: also ask the server for that memory with a ten-row parallel build, rolled "
                        "back, and say whether it was granted. It really takes the memory for a moment: past the "
                        "database's memory limit (a container's) that can end the database, so ask only knowing that")
    st = index.add_parser("status", help="whether the index exists, is being built (or rebuilt: ready, with "
                                         "a build running), or is missing and needed; for a ready one, the search breadth in effect and whether the corpus has outgrown "
                                         "its graph (outgrown: rebuild with `receipt index build --rebuild`)")
    st.add_argument("--model", help="an embedding model (default: the active one)")
    st.add_argument("--json", action="store_true", help="the state as JSON, with the vector counts: retired (out of "
                                                         "the index) and to_retire (what prune would take out); "
                                                         "building (a build holds the lock, ready or not); "
                                                         "a ready index's parameters, ef_search, ef_source and outgrown")
    pr = index.add_parser("prune", help="once retracted and superseded embeddings are a share of the index's entries "
                                        "(RECEIPTDB_INDEX_PRUNE_SHARE), take their vectors out and rebuild it beside "
                                        "the old one; first, take retracted, superseded, stale and held passages out "
                                        "of the full-text index search reads (and such vectors, for a model with no "
                                        "index), as the server does in the background. The vectors and passages stay "
                                        "stored, for point-in-time replay and restores. Safe to run any time, e.g. daily")
    pr.add_argument("--model", help="an embedding model (default: every model)")
    pr.add_argument("--min-share", type=float, help="the share that triggers it (default: $RECEIPTDB_INDEX_PRUNE_SHARE "
                                                    "or 0.1); 0 prunes whenever there's anything to prune")
    pr.add_argument("--full", action="store_true", help="check every live passage for one to take out of the full-text "
                                                        "index, not only the status changes since the last run")
    ck = index.add_parser("checkpoints", help="write the replay checkpoints (the exact passage count at each settled "
                                             "hour) that point-in-time keyword and hybrid search read, up to now: what "
                                             "the server does in the background, for a ledger no server runs against. "
                                             "Safe to run any time")
    ck.add_argument("--wait", type=float, default=60.0, metavar="SECONDS",
                    help="how long to wait for the transactions open now to end, so that now is settled (default 60)")
    for sp in (b, pr, ck):
        _json_arg(sp, "one JSON object per schema, for scripts")
    for sp in (b, st, pr, ck):
        sp.add_argument("--all-tenants", action="store_true",
                        help="this schema and every ReceiptDB Enterprise tenant's (the Helm job uses this)")
    embed_help = ("sentence-transformers model (default: $RECEIPTDB_EMBED_MODEL or BAAI/bge-small-en-v1.5; "
                  "needs receiptdb[live]); 'hash' for an offline, low-quality embedder")
    p = sub.add_parser("hashes", help="the keyed hashes erasure keeps (RECEIPTDB_SUBJECT_SECRET): whether every stored "
                                      "hash is under the current secret, and bring them there")
    hashes = p.add_subparsers(dest="hashes_cmd", required=True)
    _json_arg(hashes.add_parser("status", help="the secret's layers, and how many stored hashes are behind it"))
    _json_arg(hashes.add_parser("upgrade", help="bring every stored hash to the current secret (a start does this too)"))
    p = sub.add_parser("ledger", help="this ledger's identity: the schema and the ID its erasure certificates name")
    lg = p.add_subparsers(dest="ledger_cmd", required=True)
    s = lg.add_parser("id", help="the schema and the ledger's ID")
    _tenant_arg(s)
    _json_arg(s)
    s = lg.add_parser("new-id", help="give this ledger a new ID, for a copy that lives on as a ledger of its own (a "
                                     "staging database loaded from production's dump, a tenant's schema dumped into a "
                                     "new one), before it erases anything: a copy carries the original's ID, so each "
                                     "one's erasure certificates replay in the other. The certificates it issued before "
                                     "then name the old ID (replay and verify those with --this-ledger). Logged as a "
                                     "`ledger_id` event. The deployment's own schema only when --schema or --tenant names "
                                     "it")
    s.add_argument("--yes", action="store_true", help="don't ask for confirmation (needed when not at a terminal)")
    s.add_argument("--reason", help="why, kept in the event (name no one)")
    _tenant_arg(s)
    _json_arg(s)
    p = sub.add_parser("answers", help="answer receipts: maintenance")
    answers = p.add_subparsers(dest="answers_cmd", required=True)
    a = answers.add_parser("claim-askers", help="make each earlier answer's asker one of its data subjects, so erasing "
                                                "them erases their questions and answers (needed once, for answers recorded before askers were made subjects)")
    a.add_argument("--dry-run", action="store_true", help="count the answers it would change")
    _json_arg(a)
    p = sub.add_parser("ingest", help="ingest files or a folder (Word, PowerPoint, PDF, text): re-run any time; "
                                      "changed files supersede old versions")
    p.add_argument("paths", nargs="+", help="files or folders to ingest")
    p.add_argument("--embed-model", help=embed_help)
    p.add_argument("--trust", default="verified", choices=["untrusted", "low", "medium", "verified"])
    p.add_argument("--license", dest="license_label", default="internal",
                   choices=["public", "internal", "cc-by-nc", "restricted"])
    p.add_argument("--readers", nargs="+", metavar="PRINCIPAL",
                   help="who may read these files, e.g. group:legal user:dana@acme.com (default: everyone)")
    p.add_argument("--subjects", nargs="+", metavar="SUBJECT", help="people the files are about, for erasure")
    p.add_argument("--egress", nargs="+", metavar="DESTINATION",
                   help="where the content may be sent, e.g. local anthropic:eu (default: anywhere)")
    p.add_argument("--prune", action="store_true", help="retract files that were ingested before but are now gone (a file that is there and couldn't "
                                                          "be read is skipped, never retracted)")
    p.add_argument("--follow-hard-links", action="store_true",
                   help="read a file with more than one name (a hard link) too (by default it is skipped, never pruned: "
                        "another of its names may be outside the folder, and whoever may write in the folder could "
                        "otherwise link a file they can't read and have it ingested as you)")
    p.add_argument("--pii", choices=["on", "off"], default="on",
                   help="off: this run skips the personal-data detector (RECEIPTDB_SCAN=pii); the other scanners still run")
    _json_arg(p, "one JSON array, an object per path, for scripts")
    _tenant_arg(p)
    p = sub.add_parser("import", help="import points and their vectors from Pinecone, Weaviate, Qdrant, Elasticsearch, "
                                      "OpenSearch, Chroma or a pgvector table, "
                                      "labelled unknown provenance: re-run any time; changed points supersede old versions")
    stores = p.add_subparsers(dest="store", required=True)
    for store, where, help_ in (
            ("qdrant", "URL", "a Qdrant collection (its API key in RECEIPTDB_IMPORT_API_KEY)"),
            ("weaviate", "URL", "a Weaviate collection (its API key in RECEIPTDB_IMPORT_API_KEY)"),
            ("pinecone", "HOST", "a namespace of a Pinecone serverless index, by the index's host (its API key in "
                                 "RECEIPTDB_IMPORT_API_KEY)"),
            ("elasticsearch", "URL", "an Elasticsearch index with a dense_vector field (its API key in "
                                     "RECEIPTDB_IMPORT_API_KEY)"),
            ("opensearch", "URL", "an OpenSearch index with a knn_vector field (user:password in RECEIPTDB_IMPORT_API_KEY)"),
            ("chroma", "URL", "a Chroma collection (its token in RECEIPTDB_IMPORT_API_KEY)"),
            ("pgvector", None, "a table with a pgvector column, in the database RECEIPTDB_IMPORT_DSN names")):
        s = stores.add_parser(store, help=help_)
        if where:
            s.add_argument("location", metavar=where, help="the index's host" if store == "pinecone" else "the API's URL")
        if store in ("qdrant", "weaviate", "chroma"):
            s.add_argument("--collection", required=True, help="the collection to import")
        if store in ("qdrant", "weaviate"):
            s.add_argument("--vector", help="which named vector to import, when points have several")
        if store in ("elasticsearch", "opensearch"):
            s.add_argument("--index", required=True, help="the index to import (one index, or an alias of one)")
            s.add_argument("--vector", help="which vector field to import, when the mapping has several (a dotted path "
                                            "for one inside an object)")
        if store == "chroma":
            s.add_argument("--chroma-tenant", default="default_tenant", help="the collection's tenant (default: %(default)s)")
            s.add_argument("--chroma-database", default="default_database",
                           help="the collection's database (default: %(default)s)")
        if store == "weaviate":
            s.add_argument("--weaviate-tenant", help="the tenant of a multi-tenant Weaviate collection")
        if store == "pinecone":
            s.add_argument("--namespace", default="", help="the namespace (default: the default namespace)")
        if store == "pgvector":
            s.add_argument("--table", required=True, help="the table, as name or schema.name")
            s.add_argument("--id-column", default="id", help="the key column, read in its order: each row's point ID")
            s.add_argument("--vector-column", default="embedding", help="the vector or halfvec column")
            s.add_argument("--text-column", default="text", help="the column holding each row's text "
                                                                 "(LangChain's langchain_pg_embedding: document)")
            s.add_argument("--metadata-column", default="metadata", help="a json or jsonb column, or '' for none")
        else:
            s.add_argument("--text-key", help="the metadata key holding the text (default: the first of text, "
                                              "page_content, content, document, chunk; LlamaIndex's node)")
        s.add_argument("--ignore-key", action="append", default=[], metavar="KEY",
                       help="a metadata key not to keep, and not to count as a change (e.g. a sync timestamp); repeatable")
        s.add_argument("--model", required=True,
                       help="the model that made these vectors, as RECEIPTDB_EMBED_MODEL names one (BAAI/bge-small-en-v1.5, "
                            "openai:text-embedding-3-small, ollama:nomic-embed-text): searches must embed queries with it")
        s.add_argument("--trust", default="untrusted", choices=["untrusted", "low", "medium", "verified"])
        s.add_argument("--license", dest="license_label", default="restricted",
                       choices=["public", "internal", "cc-by-nc", "restricted"])
        s.add_argument("--readers", nargs="+", metavar="PRINCIPAL",
                       help="who may read what's imported, e.g. group:legal (default: everyone)")
        s.add_argument("--subjects", nargs="+", metavar="SUBJECT", help="people the content is about, for erasure")
        s.add_argument("--egress", nargs="+", metavar="DESTINATION",
                       help="where the content may be sent, e.g. local anthropic:eu (default: anywhere)")
        s.add_argument("--readers-key", metavar="KEY",
                       help="a metadata key (a tenant, a group, a user) whose value --access-map maps to each point's "
                            "readers, on top of --readers; a value the map doesn't name makes the point readable by nobody")
        s.add_argument("--subjects-key", metavar="KEY",
                       help="a metadata key whose value --access-map maps to the people each point is about, for "
                            "erasure; a value the map doesn't name makes the point readable by nobody")
        s.add_argument("--access-map", metavar="FILE",
                       help='a JSON file: {"readers": {value: [principal, ...]}, "subjects": {value: [subject, ...]}}, '
                            'with "*" as a template for other values (user:{}, person:{})')
        s.add_argument("--prune", action="store_true", help="retract points imported before but gone from the store now")
        s.add_argument("--batch", type=int, metavar="N",
                       help="points read and imported at a time (default 256); smaller when screening a page outlasts "
                            "Elasticsearch's or OpenSearch's point in time")
        _json_arg(s, "the report as JSON, for scripts")
        _tenant_arg(s)
        s.add_argument("--prune-limit", type=float, default=0.5, metavar="SHARE",
                       help="refuse to prune when more than this share of the imported points is gone (default 0.5; "
                            "1 allows any): a retracted point is never imported again")
        s.add_argument("--rescan", action="store_true",
                       help="screen the points already in again with RECEIPTDB_SCAN's scanners (after adding one, say): "
                            "one a scanner flags now is held. A point a scanner couldn't screen is screened again on "
                            "every run without it")
    model_help = ("the model, as provider:model: anthropic:claude-opus-5-5 (default; needs ANTHROPIC_API_KEY), "
                  "openai:<model> (any OpenAI-compatible endpoint, with RECEIPTDB_MODEL_BASE_URL), ollama:<model>, "
                  "bedrock:<model id>; default $RECEIPTDB_MODEL")
    for name, help_ in (("search", "search, showing each passage's receipt"),
                        ("ask", "answer a question with a model and record its receipt (Anthropic by default; "
                                "--model or RECEIPTDB_MODEL for others)")):
        p = sub.add_parser(name, help=help_)
        p.add_argument("query", help="the question or search terms")
        p.add_argument("-k", type=int, default=5, help="how many passages to retrieve")
        p.add_argument("--embed-model", help=embed_help)
        p.add_argument("--as", dest="principals", nargs="+", metavar="PRINCIPAL",
                       help="search as these principals, e.g. user:dana@acme.com group:legal (default: anonymous, "
                            "which sees only content readable by everyone)")
        p.add_argument("--commercial", action="store_true", help="exclude content whose license forbids commercial use")
        p.add_argument("--min-trust", default="untrusted", choices=["untrusted", "low", "medium", "verified"])
        p.add_argument("--destination", help="where results go, e.g. 'anthropic:eu' or 'local': only content whose "
                       "egress labels allow it is returned (default for ask: anthropic)")
        p.add_argument("--as-of", help="replay: search the content as it was at this ISO 8601 time (status then, "
                       "nothing added since); for ask, the answer is shown but not recorded")
        p.add_argument("--mode", default="hybrid", choices=["hybrid", "vector", "keyword"],
                       help="hybrid (default): meaning and exact terms together")
        _json_arg(p, "the passages (search) or the answer, its sources and its receipt (ask) as JSON, for scripts")
        _tenant_arg(p)
    p.add_argument("--model", default=config.raw("RECEIPTDB_MODEL"), help=model_help)
    p.add_argument("--grounding", default="lexical", choices=["lexical", "model", "claude", "off"],
                   help="check the answer against its sources: lexical (default, offline), model (ask the same "
                        "model), or off")
    p.add_argument("--asked-by", default=os.environ.get("USER", "cli"), help="recorded as the asker (default: $USER)")
    p = sub.add_parser("events", help="the change feed: retractions, supersessions, erasures, quarantine and the "
                                         "like, and its forks (feed_fork)")
    p.add_argument("--after", type=int, default=0, help="only events with a greater ID")
    p.add_argument("--all", action="store_true", help="every operation, writes included")
    p.add_argument("--follow", action="store_true", help="keep watching for new events")
    p = sub.add_parser("feed", help="the change feed's history: fork it by hand after a logical restore")
    feed = p.add_subparsers(dest="feed_cmd", required=True)
    p = feed.add_parser("fork", help="fork the change feed now: event IDs continue past the old history's, to at "
                                     "least the database clock in microseconds, and a cursor naming an event the "
                                     "restore lost resumes from the last shared one (after a pg_dump that carried "
                                     "unlogged tables, loaded into the running server it was taken from; a crash, "
                                     "failover, physical restore or PostgreSQL start forks by itself)")
    _tenant_arg(p)
    _json_arg(p)
    p = sub.add_parser("archive-events", help="write the event log and status history older than a date to a file "
                                              "and delete them (at least six months old)")
    p.add_argument("--before", required=True, help="an ISO 8601 date at least 183 days ago")
    p.add_argument("--out", required=True, help="the JSON Lines file to write (keep it as long as your policy says)")
    p.add_argument("--dry-run", action="store_true", help="count what would be archived; change nothing")
    _json_arg(p)
    p = sub.add_parser("follow-up", help="answers no longer valid, with who asked them and what changed")
    p.add_argument("--since", help="only answers whose status changed since this ISO 8601 time")
    p.add_argument("--json", action="store_true", help="the answers as a JSON array (with --reanswer, the report)")
    p.add_argument("--include-resolved", action="store_true",
                   help="also list answers already re-answered, with the answer that replaced them")
    p.add_argument("--reanswer", action="store_true",
                   help="ask each question again with the model, from the current sources, and show only what changed")
    p.add_argument("--model", default=config.raw("RECEIPTDB_MODEL"), help=model_help)
    p = sub.add_parser("erase", help="erase a source or a data subject from everything derived from it (GDPR Art. 17)")
    target = p.add_mutually_exclusive_group(required=True)
    target.add_argument("--subject", help="a data subject given at ingest, e.g. person:jane.doe@example.com")
    target.add_argument("--uri", help="a source URI")
    target.add_argument("--replay", nargs="+", metavar="CERTIFICATE",
                        help="after a restore: erase again what each saved erasure certificate (either form) erased, "
                             "matching its keyed hashes to this ledger's subjects and URIs, as the erasure ran then; "
                             "with --dry-run, what each maps to and what it would erase or refuse")
    p.add_argument("--reason", help="the legal basis or ticket, kept in the certificate and the event for good: name no "
                                    "one (required; with --replay, optional: it replaces each certificate's own)")
    p.add_argument("--force", action="store_true",
                   help="with --replay of one certificate: erase records it lists as kept by a legal hold or a "
                        "retention requirement though nothing keeps them here now (place the holds again first "
                        "instead); the erasure's reason records it")
    p.add_argument("--this-ledger", action="store_true",
                   help="with --replay of one certificate: replay it though it names another ledger's ID (this one's "
                        "ID didn't come back with the restore, or `receipt ledger new-id` changed it since) or, for a certificate that names none, though only its sources are "
                        "found here (a record's ID is its content, so the same document in another tenant has it); "
                        "the erasure's reason records it")
    p.add_argument("--show-identifiers", action="store_true",
                   help="with --replay: name the subjects and URIs each certificate maps to, in plaintext (by default "
                        "only their count and the certificate's hash: the report may go to logs)")
    p.add_argument("--dry-run", action="store_true", help="show what would be erased; change nothing")
    p.add_argument("--compact", action="store_true",
                   help="then rewrite the records, vectors and vector_store tables (VACUUM FULL: an exclusive lock for the rewrite)")
    p.add_argument("--promote-candidates", action="store_true",
                   help="with --subject: first promote the subject's proposed candidates (personal data a detector found; "
                        "`receipt pii candidates --subject`), in the erasure's transaction, so it reaches those records too")
    p.add_argument("--by", default=os.environ.get("USER"),
                   help="with --promote-candidates (or --replay of an erasure that promoted them): who decided the "
                        "promotion (default: $USER)")
    p.add_argument("--certificate", help="write the erasure certificate (JSON) to this file (default: "
                   "erasure-<its ID>.json in RECEIPTDB_CERTIFICATE_DIR, the current directory unless set; `off` there "
                   "writes none); printed instead when the file can't be written")
    p.add_argument("--subject-certificate",
                   help="write the data subject's form of the certificate (JSON) to this file: it names no one else")
    p.add_argument("--no-wait", action="store_true", help=NO_WAIT_HELP)
    _json_arg(p, "print the erasure certificate as JSON")
    p = sub.add_parser("verify-erasure", help="check an erasure certificate against the database: every record it lists "
                                              "is a tombstone, and the erased identifiers are left nowhere; a "
                                              "certificate of another ledger (its ID, or its schema) is a problem")
    p.add_argument("certificate", help="the certificate (JSON), as `receipt erase --certificate` wrote it or the API returned it")
    p.add_argument("--subject", action="append", default=[],
                   help="the erased data subject, in plaintext (repeatable); without it, the subjects this ledger holds "
                        "whose keyed hash the certificate carries")
    p.add_argument("--uri", action="append", default=[], help="an erased URI, in plaintext (repeatable; an erasure by "
                                                              "URI names it in the certificate already)")
    p.add_argument("--this-ledger", action="store_true",
                   help="check it here though it names another ledger's ID: this ledger's ID didn't come back with a "
                        "restore and the certificate was replayed with --this-ledger, or `receipt ledger new-id` "
                        "changed it since (noted, not a problem)")
    p.add_argument("--json", action="store_true", help="print the result as JSON")
    p = sub.add_parser("verify-receipt", help="check a saved answer receipt against the database: its text hashes to its "
                                              "answer ID, and the ledger holds that answer and its lineage unchanged",
                       epilog="An erased record's note names its erasure (reason `erased`), or the check fails when the "
                              "log has no erasure for it (`erased_unlogged`) or the records erased at its time aren't "
                              "the ones its erase event names by digest (`erased_mismatch`). An answer ID the ledger "
                              "doesn't hold fails, with a note that says so (`not_in_ledger`); an erased answer's own "
                              "receipt has nothing to hash, so its first check is unverified (`tombstone`), not failed. The check is as strong as "
                              "the erase event it reads, which the Enterprise audit chain fixes once chained, and as "
                              "the archive's watermark it trusts for an erasure archived out of the log. A source "
                              "re-hashes from its text and the version tag it was written with; one with no tag stored "
                              "(written before the ledger kept tags, or by an older release during an upgrade) that "
                              "doesn't re-hash without one is matched by its content hash instead: a keyed hash passes "
                              "(`tag_keyed`); an unkeyed one leaves the check unverified (`tag_unkeyed`, exit 3), since "
                              "whoever can write the database can remake it, and so does one keyed under a secret this "
                              "process doesn't have (`tag_unchecked`). A source the ledger names at another URI than the "
                              "receipt does fails the check (`uri_moved`), whichever way its ID matched: the receipt, held "
                              "outside the database, is what binds the URI where the check falls back to the content "
                              "hash. The answer ID hashes the asker, question, answer and time as one line, so each is "
                              "also compared with the field the ledger stored: a receipt that divides the same text "
                              "between its fields at other places fails (`field_moved`), and one of an answer erased "
                              "since, which keeps no field, or whose question and answer are sealed and can't be opened "
                              "here, is unverified when its text could be divided between them at more than one place "
                              "(`field_unchecked`).")
    p.add_argument("receipt", help="the receipt (JSON): one answer as `receipt audit` exports it (a line of its output) "
                                   "or `GET /v1/audit/answers` lists it")
    p.add_argument("--json", action="store_true", help="print the result as JSON")
    p = sub.add_parser("approve", help="approve an answer; the cache can serve only approved answers")
    p.add_argument("id", help="answer id or unique prefix")
    p.add_argument("--by", default=os.environ.get("USER"), help="the reviewer (default: $USER)")
    p.add_argument("--note", help="why, or where the answer is used (kept with the approval)")
    p.add_argument("--revoke", metavar="REASON", help="revoke the approval instead")
    _json_arg(p)
    p = sub.add_parser("approvals", help="approved answers, or those whose approval lapsed")
    p.add_argument("--lapsed", action="store_true", help="approvals a source change or expiry ended, for re-review")
    p.add_argument("--json", action="store_true", help="the approvals as a JSON array")
    p = sub.add_parser("hold", help="legal holds: keep content through erasure and retention")
    hold = p.add_subparsers(dest="hold_cmd", required=True)
    h = hold.add_parser("place", help="hold a source URI or a data subject, and everything derived from it")
    h.add_argument("--matter", required=True, help="the case or inquiry, e.g. 'Doe v. Acme'")
    target = h.add_mutually_exclusive_group(required=True)
    target.add_argument("--uri", help="a source URI (every version is held)")
    target.add_argument("--subject", help="a data subject, e.g. person:jane.doe@example.com")
    h.add_argument("--reason", required=True, help="why the hold is placed (kept with it and in the log for good: name no one)")
    h.add_argument("--placed-by", default=os.environ.get("USER"), help="who placed it (default: $USER)")
    _json_arg(h)
    h = hold.add_parser("release", help="release a hold, completing the erasures it held back")
    h.add_argument("id", help="the hold's ID (`receipt hold list`)")
    h.add_argument("--reason", required=True, help="why it is released (kept with the hold and in the log for good: name no one)")
    h.add_argument("--released-by", default=os.environ.get("USER"), help="who released it (default: $USER)")
    _json_arg(h)
    h = hold.add_parser("list", help="active holds and how many records each covers")
    h.add_argument("--matter", help="only holds for this matter")
    h.add_argument("--all", action="store_true", help="include released holds")
    h.add_argument("--json", action="store_true", help="the holds as a JSON array")
    p = sub.add_parser("dsr", help="DSR platform requests (OneTrust, Transcend, POST /v1/dsr/erasure)")
    dsr = p.add_subparsers(dest="dsr_cmd", required=True)
    d = dsr.add_parser("pending", help="requests whose erasure a legal hold or a retention requirement deferred: the "
                                       "platform isn't told they are done until nothing is held")
    d.add_argument("--all", action="store_true", help="include the requests completed since")
    d.add_argument("--json", action="store_true", help="the requests as a JSON array")
    p = sub.add_parser("pii", help="personal data a detector found (RECEIPTDB_SCAN=pii): the data subjects it "
                                   "proposed, promoting or dismissing them, and analysing stored sources")
    pii_ = p.add_subparsers(dest="pii_cmd", required=True)
    c = pii_.add_parser("candidates", help="the data subjects detectors proposed, by subject, with the records that carry "
                                          "each (in plaintext: for the operator)")
    c.add_argument("--subject", help="one subject, e.g. person:jane@example.com")
    c.add_argument("--prefix", metavar="URI", help="only records whose URI (a framework document's: its source's) starts "
                                                   "with this")
    c.add_argument("--id", help="only this record's (a framework document, as its adapter's warning names it)")
    c.add_argument("--status", choices=["proposed", "promoted", "dismissed", "all"], default="proposed")
    c.add_argument("--limit", type=int, default=500, help="subjects listed at most")
    c.add_argument("--records", type=int, default=100, help="records listed per subject at most (the count is whole)")
    c.add_argument("--since", help="only what the detector found since then (ISO 8601)")
    _json_arg(c)
    _tenant_arg(c)
    c = pii_.add_parser("promote", help="make a proposed candidate a data subject of the records that carry it: an erasure "
                                       "by it then reaches them and everything derived from them")
    c.add_argument("subject", help="the candidate, e.g. person:jane@example.com")
    where = c.add_mutually_exclusive_group()
    where.add_argument("--uri", help="only the records at this URI (a framework document's: its source's)")
    where.add_argument("--prefix", metavar="URI", help="only records whose URI starts with this")
    where.add_argument("--id", help="only this record (a framework document, as `pii candidates` lists it)")
    c.add_argument("--reason", required=True, help="why (kept with the candidate and in the log for good: name no one)")
    c.add_argument("--by", default=os.environ.get("USER"), help="who decided (default: $USER)")
    _json_arg(c)
    _tenant_arg(c)
    c = pii_.add_parser("dismiss", help="clear what a detector raised on the sources at a URI, on one record, under a "
                                       "prefix, or a subject everywhere: its pii label, or a subject (audited; the "
                                       "caller's own labels are never touched; a batch of records a transaction)")
    c.add_argument("uri", nargs="?", help="the source's URI")
    c.add_argument("--id", help="instead of a URI, this record (a framework document, as `pii candidates` lists it)")
    c.add_argument("--prefix", metavar="URI", help="instead of a URI, every record whose URI (a framework document's: "
                                                   "its source's) starts with this")
    c.add_argument("--everywhere", action="store_true", help="instead of a URI, every record where --subject is a "
                                                             "candidate or a detected subject (for good on each)")
    what = c.add_mutually_exclusive_group(required=True)
    what.add_argument("--subject", help="a subject the detector proposed or that was promoted")
    what.add_argument("--label", choices=["pii"], help="the pii label the detector raised")
    c.add_argument("--reason", required=True, help="why (kept on the record and in the log for good: name no one)")
    c.add_argument("--by", default=os.environ.get("USER"), help="who decided (default: $USER)")
    _json_arg(c)
    _tenant_arg(c)
    c = pii_.add_parser("scan", help="run the detector over stored active sources it hasn't analysed, and the framework "
                                    "documents written under references (their chunks): how a deployment that turns it on "
                                    "reaches what it holds (approvals of answers built on one it raises on lapse)")
    c.add_argument("--prefix", metavar="URI", help="only sources whose URI starts with this")
    c.add_argument("--since", help="only sources written since then (ISO 8601)")
    c.add_argument("--limit", type=int, help="at most this many sources")
    c.add_argument("--batch", type=int, default=100, help="sources read at a time (default 100)")
    c.add_argument("--dry-run", action="store_true", help="analyse and count; change nothing")
    c.add_argument("--rescan", action="store_true",
                   help="analyse again the records the detector raised on, under the lists and thresholds in force now: "
                        "what it no longer finds (an allow-list entry added since) is cleared, its labels and its "
                        "candidates; a person's promotion or dismissal stands")
    c.add_argument("--all-tenants", action="store_true",
                   help="this schema and every ReceiptDB Enterprise tenant's (the Helm pii-scan Job uses this)")
    _json_arg(c)
    _tenant_arg(c)
    p = sub.add_parser("webhook", help="webhooks: a new signing secret, and the endpoint's refused events")
    wh = p.add_subparsers(dest="webhook_cmd", required=True)
    _json_arg(wh.add_parser("secret", help="print a new signing secret in Standard Webhooks' form (whsec_ and base64), for "
                                           "RECEIPTDB_WEBHOOK_SECRET"))
    dead_letter_args(wh.add_parser("dead-letters", help="the endpoint's refused events: pending while they are retried, "
                                                        "dead once they no longer are; replay, discard, or add by hand"))
    for name, help_, reason_help in (
            ("impact", "dry-run a retraction", "the reason the retraction would carry; a dry run records nothing"),
            ("retract", "retract a source and its descendants",
             "recorded with the retraction and its event for good: name no one")):
        p = sub.add_parser(name, help=help_)
        p.add_argument("uri", help="the source's URI")
        p.add_argument("--reason", default="retracted via CLI", help=reason_help)
        p.add_argument("--no-wait", action="store_true", help=NO_WAIT_HELP)
        _json_arg(p)
    p = sub.add_parser("release", help="release quarantined sources after review, and what derives from them once none of "
                                       "their inputs is held: one URI, every URI under a prefix, one record, or those the "
                                       "ingestion scanners held with an outcome; a framework document a scanner held is "
                                       "released by its source's URI or its record ID")
    p.add_argument("uri", nargs="?", help="the source's URI")
    p.add_argument("--id", help="one held record by its ID: a framework document among several at a URI (the adapter's "
                                "warning names it)")
    p.add_argument("--prefix", metavar="URI", help="every held source whose URI starts with this (an import's "
                                                   "qdrant://host/collection/, a folder's file:///docs/)")
    p.add_argument("--outcome", choices=HOLD_OUTCOMES,
                   help="only what a scanner held with this outcome: error (one couldn't screen it: a defence's leaves it "
                        "unscreened, where a re-run of the import screens it; the detector's leaves it screened by the "
                        "defences, unanalysed) or flagged; with no URI or prefix, anywhere. A source quarantined by hand "
                        "has no outcome")
    p.add_argument("--note", default="reviewed via CLI", help="recorded with the release and its event for good: name no one")
    _json_arg(p)
    p = sub.add_parser("relabel", help="change the labels of the sources at a URI, or of every source under a prefix in "
                                       "one cascade, and of everything derived from them; an approval lapses where an "
                                       "answer's labels become stricter, not where they only loosen")
    p.add_argument("uri", nargs="?", help="the source's URI")
    p.add_argument("--prefix", metavar="URI", help="every source whose URI starts with this (an import's "
                                                   "qdrant://host/collection/, a folder's file:///docs/)")
    p.add_argument("--labels", required=True, metavar="JSON",
                   help='the labels to set, merged into each source\'s own, e.g. \'{"unknown_provenance": false}\' once '
                        "an import's origin is confirmed, or '{\"readers\": [\"group:legal\"]}'")
    p.add_argument("--reason", required=True, help="recorded with the relabel and its event for good: name no one")
    p.add_argument("--no-wait", action="store_true", help=NO_WAIT_HELP)
    _json_arg(p)
    _mark_tiers(sub, stability.CLI)
    return ap


def _mark_tiers(sub: argparse._SubParsersAction, tiers: dict[str, str] | str, program: str = "receipt") -> None:
    """Each command's tier after its description in `--help` (ADR-0013, M6-01: `[beta]`, `[experimental]`; nothing
    for stable). `tiers` is a name-to-tier map, or one tier for every command (`receipt-ee`)."""
    for action in sub._choices_actions:  # argparse's list of (name, help) for the commands shown in --help
        tier = tiers if isinstance(tiers, str) else tiers.get(action.dest)
        if action.help and action.help is not argparse.SUPPRESS:
            action.help += stability.tier_suffix(tier) + stability.deprecation_suffix(stability.DEPRECATED_CLI.get(f"{program} {action.dest}"))


def dead_letter_args(p) -> None:
    """The options of `receipt webhook dead-letters` (and of `receipt-ee webhook dead-letters`)."""
    act = p.add_mutually_exclusive_group()
    act.add_argument("--replay", nargs="?", const="all", metavar="ID,ID",
                     help="send dead letters again (all, or these event IDs): the endpoint's next round does it")
    act.add_argument("--discard", nargs="?", const="all", metavar="ID,ID",
                     help="drop dead letters (all, or these event IDs): they won't be sent")
    act.add_argument("--add", type=int, metavar="ID", help="dead-letter by hand the refused event waiting at the head "
                                                          "of the feed, which nothing after it can prove refused for its content")
    p.add_argument("--sink", choices=("splunk", "otlp", "syslog", "langfuse", "phoenix", "openlineage"),
                   help="a SIEM sink's, an answer-span sink's or the OpenLineage export's "
                        "refused events instead of the webhook endpoint's")
    p.add_argument("--limit", type=int, default=500, metavar="N",
                   help="list at most N refused events, oldest first (default 500, at most 5000)")
    p.add_argument("--after", type=int, metavar="ID", help="list those after this event ID: the next page")
    p.add_argument("--json", action="store_true", help="one JSON object per line")


def dead_letters_command(led: Ledger, args) -> None:
    """`receipt webhook dead-letters` in `led`'s schema (the default's, or a tenant's from `receipt-ee`)."""

    from . import webhooks
    from . import answer_spans, openlineage, siem
    sink = getattr(args, "sink", None)
    spans = sink in answer_spans.SINKS
    if sink == openlineage.SINK:
        key, who = openlineage.CURSOR_KEY, "the OpenLineage export"
    elif sink:
        key = answer_spans.cursor_key(sink) if spans else siem.cursor_key(sink)
        who = f"the answer-span sink {sink}" if spans else f"the SIEM sink {sink}"
    else:
        key, who = webhooks.CURSOR_KEY, "the endpoint"

    def ids(value):
        try:
            return None if value == "all" else [int(x) for x in value.split(",") if x.strip()]
        except ValueError:
            sys.exit("event IDs are comma-separated integers")
    if args.replay:
        n = webhooks.replay(led, ids(args.replay), key)
        _emit({"replay_asked": n}) if args.json else print(f"{plural(n, 'dead letter')} will be sent again by {who}'s next round")
    elif args.discard:
        n = webhooks.discard(led, ids(args.discard), key)
        _emit({"discarded": n}) if args.json else print(f"{plural(n, 'dead letter')} discarded")
    elif args.add is not None:
        if not webhooks.add_dead_letter(led, args.add, key):
            sys.exit(f"event {args.add} isn't the refused event waiting at the head of the feed")
        _emit({"dead_lettered": args.add}) if args.json else print(
            f"event {args.add} dead-lettered; {who}'s next round moves past it")
    else:
        # A caller building its own Namespace (receipt-ee, the tests) may leave the page out: the first page, then.
        after = getattr(args, "after", None)
        limit = min(max(getattr(args, "limit", webhooks.DEAD_LETTERS_PAGE), 1), webhooks.DEAD_LETTERS_MAX)
        rows = webhooks.dead_letters(led, key, limit, after)
        for r in rows:
            if args.json:
                print(json.dumps(r, default=str))
            else:
                waits = " (replay asked)" if r["replay_requested_at"] else ""
                print(f"{r['event_id']}  {r['op']:<14} {r['state']:<8} {plural(r['attempts'], 'refusal')}, last "
                      f"{webhooks.refusal_name(r['last_status'])}: {r['last_error'] or ''}{waits}")
        if not rows and not args.json:
            print("no refused events" + (f" after event {after}" if after is not None else ""))
        if len(rows) == limit:  # on stderr, so `--json` stays one row per line (AY-15)
            counts = webhooks.dead_letter_counts(led, key)
            print(f"{counts['pending']} pending and {counts['dead']} dead in all; the next {limit}: "
                  f"--after {rows[-1]['event_id']}", file=sys.stderr)


def guarded(run, prog: str = "receipt") -> None:
    """Run a command so every failure reads the same: `<prog>: error: <what went wrong>` on stderr and exit status 1
    (EXIT_FAILED). A message from `sys.exit`, a refusal from the ledger, a transaction to run again, a database that
    can't be reached, and Ctrl-C (130) all end this way; usage errors keep argparse's 2; a traceback means a bug."""
    import psycopg

    from .scanners import ScannerUnavailable

    try:
        run()
    except SystemExit as e:
        if isinstance(e.code, str) and not e.code.startswith(f"{prog}: "):
            raise SystemExit(f"{prog}: error: {e.code}") from None
        raise
    except Usage as e:
        print(f"{prog}: error: {e}", file=sys.stderr)
        raise SystemExit(EXIT_USAGE) from None
    except KeyboardInterrupt:
        raise SystemExit(130) from None
    except KeyStoreUnavailableError as e:  # nothing changed: run it again (M5-09 F2 B)
        print(f"{prog}: error: {e}", file=sys.stderr)
        raise SystemExit(EXIT_TEMPFAIL) from None
    except (ReceiptError, config.ConfigError, ScannerUnavailable) as e:
        # a refusal; a setting that doesn't parse or is missing its pair; a scanner whose extra or model isn't installed
        raise SystemExit(f"{prog}: error: {e}") from None
    except (psycopg.errors.DeadlockDetected, psycopg.errors.SerializationFailure,
            psycopg.errors.LockNotAvailable, psycopg.errors.QueryCanceled) as e:
        # The statement's, the database fine (EA-4): classed as the server's `operational` handler does, 409 and 503
        what = e.diag.message_primary or str(e).strip()
        if isinstance(e, psycopg.errors.QueryCanceled):  # statement_timeout, an operator or a shutdown
            raise SystemExit(f"{prog}: error: the database cancelled the command ({what}); "
                             "its open transaction was rolled back") from None
        if isinstance(e, psycopg.errors.LockNotAvailable):  # lock_timeout
            raise SystemExit(f"{prog}: error: waited too long for a lock held by another transaction ({what}): "
                             "run the command again") from None
        raise SystemExit(f"{prog}: error: conflicted with another transaction and was rolled back ({what}): "
                         "run the command again") from None
    except psycopg.OperationalError as e:
        raise SystemExit(f"{prog}: error: can't use the database: {str(e).strip()}") from None
    except psycopg.errors.UndefinedTable as e:  # connecting to a schema creates it, empty (review X-1): say so
        raise SystemExit(f"{prog}: error: no ledger here yet, or one not upgraded ({e.diag.message_primary}): "
                         f"{NO_LEDGER}") from None
    except OSError as e:  # a file that can't be read or written: a certificate, an export, --out
        raise SystemExit(f"{prog}: error: {e.strerror or e}" + (f": {e.filename}" if e.filename else "")) from None


def main(argv: list[str] | None = None) -> None:
    guarded(lambda: _main(argv))


def _main(argv: list[str] | None = None) -> None:
    args = build_parser().parse_args(argv)
    if args.dsn:  # the same setting for every command, the check and the worker processes `serve` starts
        os.environ["RECEIPTDB_DSN"] = args.dsn
        os.environ.pop("RECEIPTDB_DSN_FILE", None)  # the command line wins over a file-backed DSN
    args.deployment_schema = config.get("RECEIPTDB_SCHEMA")  # the deployment's own, before --schema stands in for it
    if args.schema != args.deployment_schema:
        os.environ["RECEIPTDB_SCHEMA"] = args.schema

    if args.cmd == "config":  # before logging is configured: a bad RECEIPTDB_LOG_FORMAT is one of its findings
        _config_check(args)
        return

    from . import logs
    logs.configure(level=None if args.cmd == "serve" else (config.get("RECEIPTDB_LOG_LEVEL")
                                                            if config.is_set("RECEIPTDB_LOG_LEVEL") else "warning"))

    if args.cmd in ("mcp", "hashes"):  # both connect, and `mcp` and `hashes upgrade` build a ledger (CC-4)
        _refuse_removed_tenant(args, builds=args.cmd == "mcp" or args.hashes_cmd == "upgrade")
    if args.cmd == "mcp":
        try:
            from .mcp_server import main as mcp_main
        except ModuleNotFoundError as e:
            _missing_extra("mcp", "mcp", e)

        mcp_main()
        return

    if args.cmd == "serve":
        try:
            import uvicorn

            from .server import create_app
        except ModuleNotFoundError as e:
            _missing_extra("serve", "server", e)

        try:
            app = create_app(args.dsn, args.schema)
        except Exception as e:
            # Enterprise misconfigured (a licence that needs a master key, none set; Vault named without VAULT_ADDR): one
            # line. Its LicenseError or a subclass (VaultError), matched by name: core doesn't import Enterprise (AY-26).
            if any(c.__name__ == "LicenseError" for c in type(e).__mro__):
                sys.exit(str(e))
            raise
        if not _authenticated(app, args.host):
            sys.exit(f"refusing to serve on {args.host} without authentication: set RECEIPTDB_API_KEY, or use "
                     "Enterprise scoped keys or SSO. (On a trusted private network only: "
                     "RECEIPTDB_ALLOW_UNAUTHENTICATED=1.)")
        # The proxies whose X-Forwarded-For names the client (ADR-0033): what the failed-authentication throttle keys on.
        # uvicorn trusts only loopback by default; behind an ingress, every client otherwise has the ingress's address.
        forwarded = {"forwarded_allow_ips": args.forwarded_allow_ips} if args.forwarded_allow_ips else {}
        _start_banner(app, args.host, args.port, args.workers)
        # Each worker pins itself to its own core, or cores (M5-41): the count reaches the workers through the environment,
        # set only now, after this process's own create_app, so the supervisor never takes a slot.
        # These writes stay before anything connects (the lifespan starts the pool and the threads): a new variable
        # added while libpq connects in another thread can crash the process on glibc before 2.41 (EZ-12).
        from . import pinning
        os.environ[pinning.SLOTS] = str(args.workers)
        os.environ["RECEIPTDB_PIN_PORT"] = f"{args.host}:{args.port}"
        # uvicorn's loggers write through ReceiptDB's handler (log_config=None), and its access log gives way
        # to the server's own access line, which carries the route template, the tenant and the request ID.
        if args.workers > 1:
            uvicorn.run("receiptdb.server:create_app", factory=True, workers=args.workers, host=args.host, port=args.port,
                        log_config=None, access_log=False, root_path=args.root_path.rstrip("/"), **forwarded)
        else:
            pinning.start()  # the one process is the worker: its threads so far are moved too
            uvicorn.run(app, host=args.host, port=args.port, log_config=None, access_log=False,
                        root_path=args.root_path.rstrip("/"), **forwarded)
        return

    if args.cmd == "hashes":
        led = Ledger.connect(args.dsn, args.schema)
        if not led.hasher.enabled:
            if args.json:
                _emit({"keyed": False, "layers": 0})
            else:
                print("RECEIPTDB_SUBJECT_SECRET is not set: stored hashes are unkeyed (sha256:); set it and run `receipt hashes upgrade`")
            return
        if args.hashes_cmd == "upgrade":
            led.init_schema()  # refused against a newer database
            counts = led.upgrade_hashes(force=True)  # also hashes a process without the secret wrote since
            if args.json:
                _emit({"keyed": True, "layers": led.hasher.layers, "converted": counts})
            else:
                print(f"stored hashes are under the current secret ({plural(led.hasher.layers, 'layer')})"
                      + ("; converted " + ", ".join(f"{n} {table}" for table, n in counts.items()) if counts
                         else "; nothing to convert"))
            return
        stale = existing(led).stale_hashes()
        if args.json:
            _emit({"keyed": True, "layers": led.hasher.layers, "stale": stale})
            return
        print(f"secret layers configured: {led.hasher.layers}; rows with a hash behind it: {stale or 'none'}"
              + ("" if not stale else " (run `receipt hashes upgrade`)"))
        return
    if args.cmd == "index":
        _index(args)
        return
    if args.cmd == "completion":
        print(completion_script(build_parser(), "receipt", args.shell), end="")
        return
    if args.cmd == "webhook" and args.webhook_cmd == "secret":
        from .webhooks import new_secret
        secret = new_secret()
        _emit({"secret": secret}) if args.json else print(secret)
        return

    if args.cmd == "embed-model":
        _embed_model(args)
        return
    if args.cmd == "support-bundle":
        _support_bundle(args)
        return
    if args.cmd == "migrate":
        _refuse_removed_tenant(args, builds=True)  # it builds the schema whole, with every licensed component (CC-7)
        _migrate(args)
        return
    if args.cmd == "pii" and args.pii_cmd == "scan" and args.all_tenants:
        _pii_scan_everywhere(args)
        return
    if args.cmd in ("ingest", "import", "search", "ask", "pii", "feed", "ledger"):
        _resolve_tenant(args)
    _refuse_removed_tenant(args, builds=args.cmd in ("ingest", "import"))
    led = Ledger.connect(args.dsn, args.schema)
    if args.cmd in ("ingest", "import"):  # those two create the tables, core's before the extensions read them (CC-8)
        led.init_schema()
    led = attach_extensions(led if args.cmd in ("ingest", "import") else existing(led))
    if args.cmd in ("ingest", "import") or (args.cmd == "pii" and args.pii_cmd == "scan"):
        from . import scanners
        scanners.attach(led)  # RECEIPTDB_SCAN screens what the command line writes, as it does the API's (M3-33)
    if args.cmd in ("ingest", "import", "search", "ask"):
        _content(led, args)
        return
    if args.cmd == "ledger":
        _ledger(led, args)
        return
    if args.cmd == "status":
        if args.json:
            _emit({"records": led.stats(), "active_embedding_model": led.active_model()})
            return
        for status, kinds in sorted(led.stats().items()):
            print(f"{status:>9}: {counted(kinds)}")
        print(f"active embedding model: {led.active_model()}")
    elif args.cmd == "audit":

        out = open(args.out, "w") if args.out else sys.stdout
        n = 0
        for rec in led.audit_answers(args.since, args.until, args.asked_by, args.source):
            out.write(json.dumps(rec) + "\n")
            n += 1
        if args.out:
            out.close()
            print(f"wrote {plural(n, 'answer receipt')} to {args.out}", file=sys.stderr)
    elif args.cmd == "retention":
        _retention_everywhere(args) if args.all_tenants else _retention(led, args)
    elif args.cmd == "approve":
        rid = led.get(args.id)["id"]
        if args.revoke:
            led.revoke_approval(rid, args.by, args.revoke)
            if args.json:
                _emit({"id": rid, "revoked": True, "by": args.by, "reason": args.revoke})
            else:
                print(f"revoked the approval of {rid[:12]}")
        else:
            led.approve_answer(rid, args.by, args.note)
            if args.json:
                _emit({"id": rid, "approved": True, "by": args.by, "note": args.note})
            else:
                print(f"approved {rid[:12]} as {args.by}")
    elif args.cmd == "approvals":

        found = led.approvals(lapsed=args.lapsed)
        if args.json:
            print(json.dumps(found, indent=2, default=str))
        elif not found:
            print("no lapsed approvals" if args.lapsed else "no approved answers")
        for a in found if not args.json else []:
            by = f"{a['approval']['approved_by']} {a['approval']['approved_at'][:10]}"
            question = f"(unavailable: {a['unavailable']})" if a["question"] is None and "unavailable" in a else repr(a["question"])
            print(f"{a['answer_id'][:12]}  {question}  approved by {by}"
                  + (f"; lapsed: {a['lapsed_because']}" if args.lapsed else ""))
    elif args.cmd == "hold":

        if args.hold_cmd == "place":
            h = led.place_hold(args.matter, uri=args.uri, subject=args.subject, reason=args.reason,
                               placed_by=args.placed_by)
            if args.json:
                _emit(h)
                return
            print(f"placed {h['id']} ({h['matter']}): covers {plural(h['records'], 'record')}")
        elif args.hold_cmd == "release":
            try:
                h = led.release_hold(args.id, args.reason, args.released_by)
            except NotFoundError:
                sys.exit(f"no hold {args.id} (`receipt hold list --all` shows every hold)")
            done = h.get("completed_erasures", [])
            if args.json:
                _emit(h)
                return
            n = sum(sum(c["counts"].values()) for c in done)  # each record once: a certificate counts its own (FF-13)
            before = sum(c.get("erased_before", 0) for c in done)
            print(f"released {h['id']} ({h['matter']})" + (f": completed {plural(len(done), 'held-back erasure')}, "
                                                           f"{plural(n, 'record')} erased" if done else "")
                  + (f" ({before} more listed, erased first by another erasure)" if before else ""))
        else:
            found = led.holds(include_released=args.all, matter=args.matter)
            if args.json:
                print(json.dumps(found, indent=2))
            elif not found:
                print("no holds")
            for h in found if not args.json else []:
                state = f"released {h['released_at'][:10]}" if h["released_at"] else plural(h["records"], "record")
                print(f"{h['id']}  {h['matter']!r}  {h['uri'] or h['subject']}  {state}  ({h['reason']})")
    elif args.cmd == "dsr":
        found = led.dsr_requests(include_completed=args.all)
        if args.json:
            print(json.dumps(found, indent=2))
        elif not found:
            print("no DSR requests waiting on held records")
        for r in found if not args.json else []:
            if r["completed_at"]:
                state = f"completed {r['completed_at'][:10]}" + ("" if r["reported_at"] or not r["platform"]
                                                                  else ", not yet reported")
            else:
                keepers = [h["id"] for h in r["holds"]] + [f"{q['authority']} until {q['until'][:10]}"
                                                           for q in r["retention"]]
                state = f"{plural(r['records'], 'record')} held ({', '.join(keepers) or 'nothing'}" + \
                    (f"; {r['due']} erased at the next `receipt retention`" if r["due"] else "") + \
                    (f"; {plural(r['owed'], 'completion')} owed: the next `receipt retention` run destroys the key"
                     if r.get("owed") else "") + ")"
            print(f"{r['request_id']}  {r['platform'] or '-'}  {r['subject_hash'][:20]}  "
                  f"deferred {r['deferred_at'][:10]}  {state}")
    elif args.cmd == "webhook":
        dead_letters_command(led, args)
    elif args.cmd == "pii":
        _pii(led, args)
    elif args.cmd == "archive-events":
        try:
            done = led.archive_events(args.before, args.out, dry_run=args.dry_run)
        except ReceiptError as e:
            sys.exit(str(e))
        if args.json:
            _emit({"dry_run": args.dry_run, "out": None if args.dry_run else args.out, **done})
            return
        verb = "would archive" if args.dry_run else f"archived to {args.out} and deleted"
        print(f"{verb} {plural(done['events'], 'event')} and {plural(done['status_history'], 'status change')}"
              + (f", with {plural(done['webhook_dead_letters'], 'webhook row')} of those events (refusals and dead letters)"
                 if done.get("webhook_dead_letters") else ""))
    elif args.cmd == "feed":
        _feed_fork(led, args)
    elif args.cmd == "events":
        import time

        after = args.after
        while True:
            for e in led.events(after, 100, None if args.all else LIFECYCLE_OPS):
                print(json.dumps(e, default=str))
                after = e["id"]
            if not args.follow:
                break
            time.sleep(2)
    elif args.cmd == "follow-up" and args.reanswer:
        from types import SimpleNamespace

        from .answerdiff import readable
        from .grounding import LexicalGrounding
        from .llm import ModelSameAnswer

        chat = _chat(args.model)

        def again(question, passages):  # passages are records: the same prompt as `receipt ask`
            answer, _ = _ask(chat, question, [SimpleNamespace(payload=p["payload"]) for p in passages])
            return answer

        report = led.reanswer_followups(again, f"cli:ask:{chat.served_by}@a1", same=ModelSameAnswer(chat),
                                        destination=chat.destination, grounding=LexicalGrounding())
        if args.json:
            print(json.dumps(report, indent=2, default=str))
            return
        for r in report["changed"]:
            print(f"CHANGED   {r['asked_by'] or '?':<22} {r['question']!r}")
            for line in readable(r["old_answer"], r["new_answer"], r["diff"]).split("\n"):
                print(f"          {line}")
        for r in report["unchanged"]:
            print(f"unchanged {r['asked_by'] or '?':<22} {r['question']!r}")
        for f in report["withdrawn"]:
            print(f"withdrawn {f['asked_by'] or '?':<22} {f['question']!r}: its sources are gone; tell them it no longer holds")
        for f in report["failed"]:
            print(f"failed    {f['asked_by'] or '?':<22} {f['question']!r}: {f['error']}")
        print(f"\n{len(report['changed'])} changed (tell those people), {len(report['unchanged'])} unchanged, "
              f"{len(report['withdrawn'])} withdrawn, {len(report['failed'])} failed")
    elif args.cmd == "follow-up":

        items = led.followups(args.since, include_resolved=args.include_resolved)
        if args.json:
            print(json.dumps(items, indent=2, default=str))
        elif not items:
            print("no answers need following up")
        for f in items if not args.json else []:
            n = len(f["current_inputs"])
            now = (f"can be asked again against {plural(n, 'current passage')}" if n
                   else "its sources were withdrawn")
            replaced = [v for v in led.current_versions(f["answer_id"]) if v != f["answer_id"]]
            if replaced:  # already re-answered (only with --include-resolved)
                now = f"re-answered: {', '.join(v[:12] for v in replaced)}"
            question = f"(unavailable: {f['unavailable']})" if f["question"] is None and "unavailable" in f else repr(f["question"])
            print(f"{f['status']:<10} {f['asked_by'] or '?':<22} {question}")
            print(f"           {f['reason']}; {now}")
    elif args.cmd == "answers":
        done = led.claim_askers(dry_run=args.dry_run)
        if args.json:
            _emit({"dry_run": args.dry_run, **done})
        elif args.dry_run:
            print(f"would claim {plural(done['answers'], 'answer')} for their askers")
        else:
            print(f"claimed {plural(done['answers'], 'answer')} for their askers; {plural(done['records'], 'record')} relabelled")
    elif args.cmd == "verify-erasure":

        from .verify import verify_erasure
        with open(args.certificate) as f:
            cert = json.load(f)
        result = verify_erasure(led.conn, cert, led.hasher, args.subject, args.uri, this_ledger=args.this_ledger)
        if args.json:
            print(json.dumps(result.to_dict(), indent=2))
        else:
            print(f"checked {plural(result.records_checked, 'erased record')}: " + (
                plural(len(result.problems), "problem") if not result.ok else "no leftovers" if result.complete else
                f"no leftovers; {len(result.outstanding)} not yet done"))
            for line in result.problems:
                print(_plain(f"  problem: {line}"))
            for line in result.kept:
                print(_plain(f"  kept by a legal hold or a retention requirement: {line}"))
            for line in result.outstanding:
                print(_plain(f"  not yet done: {line}"))
            for line in result.elsewhere:
                print(_plain(f"  beyond the ledger: {line}"))
            for line in result.notes:
                print(_plain(f"  note: {line}"))
        if not result.complete:  # a problem; or none, but the erasure still waits for something it lists
            sys.exit(EXIT_FAILED if not result.ok else EXIT_UNVERIFIED)
    elif args.cmd == "verify-receipt":

        from .verify import verify_receipt
        with open(args.receipt) as f:
            text = f.read()
        try:
            receipt = json.loads(text)
            if not isinstance(receipt, dict):
                raise ValueError("expected one answer receipt, a JSON object")
            result = verify_receipt(led.conn, receipt, led.hasher, led.open_text)
        except ValueError as e:  # a JSON error is one too: several lines of `receipt audit` are several receipts
            raise Usage(f"{args.receipt}: {e}") from None
        if args.json:
            _emit(result.to_dict())
        else:
            for (passed, what), notes, unverified in zip(result.checks, result.notes, result.unverified):
                why = Counter(n.reason for n in notes if n.reason in ("erased", "sealed", "tombstone", "field_unchecked"))
                print(f"couldn't verify ({', '.join(f'{n} {r}' for r, n in sorted(why.items()))}): {what}" if unverified
                      else f"{'ok' if passed else 'FAILED'}: {what}")
                for note in notes:
                    print(_plain(f"  note: {note}"))
            if result.status is not None:
                print(_plain(f"its status today: {result.status}" + (f" ({result.status_reason})" if result.status_reason else "")))
        if result.outcome != "verified":  # a mismatch; or nothing found changed, but not all of it could be re-hashed
            sys.exit(EXIT_UNVERIFIED if result.outcome == "unverified" else EXIT_FAILED)
    elif args.cmd == "erase" and args.replay:
        _replay(args, led)
    elif args.cmd == "erase":

        if not args.reason:
            raise Usage("the following arguments are required: --reason")
        for opt in ("force", "this_ledger", "show_identifiers"):
            if getattr(args, opt):
                raise Usage(f"--{opt.replace('_', '-')} is for --replay")
        if args.promote_candidates and not args.subject:
            raise Usage("--promote-candidates erases a data subject: give --subject")
        cert = slotted(args, lambda: led.erase(uri=args.uri, subject=args.subject, reason=args.reason,
                                               dry_run=args.dry_run, compact=args.compact,
                                               promote_candidates=args.promote_candidates, by=args.by))
        verb = "would erase" if args.dry_run else "erased"
        if not args.json:
            erased = sum(cert.by_kind.values())  # its own; a completed held-back erasure lists more (FF-12)
            before = len(cert.records) - erased
            print(f"{verb} {plural(erased, 'record')}: {counted(cert.by_kind, by_count=True) or 'none'}"
                  + (f" ({before} more listed, erased first by another erasure)" if before > 0 else "") + "; "
                  f"{plural(len(cert.answers), 'answer')} already given had used this data")
            _print_held(cert)
            if (prior := cert.already_erased) is not None:
                print(f"already erased: certificate {prior['certificate'] or '(none recorded)'}, {prior['erased_at']}, "
                      f"{plural(prior['count'], 'record')} (event {prior['event']} in the change feed)")
            if missed := cert.scope.get("candidates", {}).get("records_not_reached"):
                print(f"not reached: {plural(missed, 'record')} where a detector proposed this subject and nobody "
                      f"promoted it (receipt pii candidates --subject; --promote-candidates erases "
                      f"{'it' if missed == 1 else 'them'} too)")
        # The certificate is what replays this erasure after a restore, and nothing can issue it again (FZ-7): written
        # by default, to RECEIPTDB_CERTIFICATE_DIR, unless --certificate names the file or the setting is `off`
        target, unwritten = args.certificate, None
        if not target and not args.dry_run and cert.id and (folder := config.get("RECEIPTDB_CERTIFICATE_DIR")) \
                and folder.lower() != "off":
            target = os.path.join(folder, f"erasure-{cert.id}.json")
        if target:
            # The erasure has committed: a file that can't be written (the image's /app, a read-only root file
            # system, a full disk) must not cost the certificate, so it is printed instead. 0600: it holds the
            # subject's hash and the erased records' IDs.
            try:
                if not args.certificate:
                    os.makedirs(os.path.dirname(target) or ".", exist_ok=True)
                with open(os.open(target, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as f:
                    json.dump(cert.to_dict(), f, indent=2)
            except OSError as e:
                unwritten = e
                print(f"the certificate could not be written to {target} ({e.strerror or e}): the erasure is done, and "
                      "its certificate " + ("is in the output" if args.json else "follows") + "; keep it outside the "
                      "database, it replays this erasure after a restore (set RECEIPTDB_CERTIFICATE_DIR to a "
                      "directory that can be written, or pass --certificate)", file=sys.stderr)
                if not args.json:
                    _emit(cert.to_dict())
            else:
                if not args.json:
                    print(f"certificate written to {target}" + ("" if args.certificate else
                          ": keep it outside the database; it replays this erasure after a restore"))
        if args.subject_certificate:
            with open(args.subject_certificate, "w") as f:
                json.dump(cert.to_dict(for_subject=True), f, indent=2)
            if not args.json:
                print(f"the data subject's certificate written to {args.subject_certificate}")
        if args.json:
            _emit({"dry_run": args.dry_run, **cert.to_dict()})
        if unwritten is not None and args.certificate:  # the file asked for wasn't written: say so to a script too
            sys.exit(EXIT_FAILED)
    elif args.cmd == "release":
        if sum(bool(x) for x in (args.uri, args.prefix, args.id)) > 1:
            raise Usage("give a URI, --prefix or --id, one of them")
        if not (args.uri or args.prefix or args.outcome or args.id):
            raise Usage("name what to release: a URI, --prefix, --id or --outcome")
        impact = led.release(args.uri, args.note, prefix=args.prefix, outcome=args.outcome, id=args.id)
        if args.json:
            _emit({"op": impact.op, "committed": impact.committed, "total": impact.count,
                   "by_kind": dict(impact.by_kind)})
        elif not impact.count:
            print("nothing held there to release")
        else:
            print(f"released {plural(impact.count, 'record')}: {counted(impact.by_kind, by_count=True)}")
    elif args.cmd == "relabel":
        if bool(args.uri) == bool(args.prefix):
            raise Usage("give a URI or --prefix, not both" if args.uri else "name what to relabel: a URI or --prefix")
        try:
            labels = json.loads(args.labels)
        except json.JSONDecodeError as e:
            raise Usage(f"--labels is a JSON object: {e}") from None
        if not isinstance(labels, dict):
            raise Usage("--labels is a JSON object, e.g. '{\"unknown_provenance\": false}'")
        from .labels import LabelError
        try:
            impact = slotted(args, lambda: led.relabel(args.uri, labels, args.reason, prefix=args.prefix))
        except LabelError as e:
            raise Usage(f"--labels: {e}") from None
        if args.json:
            _emit({"op": impact.op, "committed": impact.committed, "total": impact.count,
                   "by_kind": dict(impact.by_kind)})
        else:
            print(f"relabelled {plural(impact.count, 'record')}: {counted(impact.by_kind, by_count=True)}")
    elif args.cmd == "explain":
        tree = led.explain(args.id)
        _emit({"id": led.get(args.id)["id"], "tree": tree}) if args.json else print(tree)
    else:
        impact = slotted(args, lambda: led.retract(args.uri, args.reason, dry_run=args.cmd == "impact"))
        if args.json:
            _emit({"op": impact.op, "committed": impact.committed, "total": impact.count,
                   "by_kind": dict(impact.by_kind)})
        else:
            print("\n".join(impact_lines(led, impact)))


def impact_lines(led: Ledger, impact) -> list[str]:
    """`receipt impact` and `receipt retract`: what the cascade reaches, by kind, with what happens to each,
    and how many people were given the answers it flags."""
    verbs = {"embedding": "remove from index", "answer": "flag"}
    lines = ["impact (nothing changed yet)" if not impact.committed else f"{impact.op}: {plural(impact.count, 'record')}"]
    for kind, n in sorted(impact.by_kind.items(), key=lambda kv: (-kv[1], kv[0])):
        verb = verbs.get(kind, "retract")
        if kind == "answer" and impact.askers is not None:  # counted in the cascade's transaction (M5-45)
            verb += f" · {plural(impact.askers, 'asker')}"
        lines.append(f"  {kind:<12}{n:>5}   {verb}")
    if not impact.count:
        lines.append("  nothing derives from it")
    if impact.committed:
        lines.append("✓ committed in one transaction")
    return lines


if __name__ == "__main__":
    main()
