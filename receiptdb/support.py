"""The support bundle (roadmap M5-21; ADR-0034 as decided by decision 90): one archive an operator attaches to a
ticket, taken by `receipt support-bundle` or `GET /v1/support-bundle`, both through `bundle()`.

A gzipped tar of UTF-8 JSON files and a README: the versions; the database's versions, extensions and the server
settings that decide behaviour; every registered setting by its class (`config.described`: as configured, a URL's
scheme, host and port, or only whether it is set) and the names of `RECEIPTDB_*` variables nobody reads; each ledger's
schema components, readiness, search index and queues, the queues through an allowlist by path (`QUEUES`); and the
process's last warnings and errors without their data (`logs.RING`). Nothing is read from a record: no content, no
metadata, no source URI, no subject identifier or its hash, no question or answer, no user name. The names the
operator gave are in it, in clear (decided point 1): tenants, connectors, import prefixes, sinks, schemas, models,
file paths, the host.

Bounded (decided point 3): each ledger's check within LEDGER_SECONDS (a transaction-local statement and lock timeout,
and a cancel), the server's at most `min(2, pool size // 4)` at a time, every check started within BUDGET_SECONDS of
the first; a ledger the budget doesn't reach is `unchecked`; past DETAIL_LEDGERS ledgers the rest are counted.
"""

import hashlib
import io
import json
import logging
import os
import platform
import socket
import sys
import tarfile
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from functools import lru_cache
from importlib import metadata, resources
from pathlib import Path

import psycopg

from . import __version__, config, logs, migrate, pooling

log = logging.getLogger("receiptdb.support")

FORMAT = 1
DETAIL_LEDGERS = 1000
BUDGET_SECONDS = 60.0
LEDGER_SECONDS = 5.0
CONNECT_SECONDS = 2.0
STRING_CHARS = 200  # a taken string (a state, a model's name, a time) is cut here

# The packages that decide behaviour (`versions.json`), by distribution name.
PACKAGES = ("receiptdb-ee", "psycopg", "psycopg-binary", "psycopg-c", "psycopg-pool", "pgvector", "fastapi", "starlette",
            "uvicorn", "pydantic", "httpx", "mcp")
# The server settings that decide behaviour (`database.json`), read from pg_settings (decided point 13): `reset_val`
# is the session's default, not a timeout ReceiptDB set for its transaction, and `source` says who set it.
PG_SETTINGS = ("max_connections", "shared_buffers", "work_mem", "maintenance_work_mem", "statement_timeout",
               "lock_timeout", "idle_in_transaction_session_timeout", "default_transaction_isolation", "hnsw.ef_search",
               "hnsw.iterative_scan", "autovacuum", "max_parallel_maintenance_workers", "server_encoding", "TimeZone")

# What the bundle takes of `Ledger.operational_stats()` and `ann_index_state()` (decided point 11): a schema by path.
# TAKE is a scalar kept (a number, a boolean, None, or a string cut at STRING_CHARS: a state, a model, a time);
# NUMBERS a map whose numbers are kept by their keys (a report's counts); LEAVE a field left out, named so the test
# tells "refused" from "not yet classed" (free text, patterns, a source's report); a dict a nested map; {"*": ...} a
# map keyed by data (a connector's name, an import's prefix, a sink's), its keys kept in clear.
TAKE, NUMBERS, LEAVE = "take", "numbers", "leave"
_SINK = {"pending": TAKE, "lag_seconds": TAKE, "dead_letters": TAKE, "retry_seconds": TAKE}
QUEUES = {
    "rederive_pending": TAKE, "rederive_oldest_seconds": TAKE,
    "vectors_unopened": TAKE,
    "webhook_pending": TAKE, "webhook_lag_seconds": TAKE, "webhook_dead_letters": TAKE, "webhook_retry_seconds": TAKE,
    "siem": {"*": _SINK},
    "answer_spans": {"*": {**_SINK, "erasures_refused": TAKE}},
    "openlineage": _SINK,
    "chain_pending": TAKE, "chain_lag_seconds": TAKE,
    "connectors": {"*": {
        "running": TAKE, "outcome": TAKE, "interval_seconds": TAKE, "success_age_seconds": TAKE,
        "intervals_since_success": TAKE, "succeeded_at": TAKE, "caught_up_at": TAKE, "started_at": TAKE,
        "finished_at": TAKE, "last": LEAVE, "engine_readers": TAKE, "site_groups": {"groups": TAKE, "read_at": TAKE},
        "mode": TAKE, "last_full": LEAVE, "full_every_seconds": TAKE, "lapses": TAKE, "last_full_at": TAKE,
        "full_sync_age_seconds": TAKE, "cursor_age_seconds": TAKE, "dirty_items": TAKE, "parked_items": TAKE,
        "dirty_oldest_seconds": TAKE}},
    "authz": {
        "engine": TAKE, "cursor_age_seconds": TAKE, "poll_seconds": TAKE, "dirty_objects": TAKE,
        "dirty_oldest_seconds": TAKE, "waiting_on_sync": TAKE, "lapses": TAKE, "reconcile_due": TAKE,
        "last_reconcile_at": TAKE, "last_reconcile_seconds": TAKE, "reconcile_every_seconds": TAKE,
        "exclusions": LEAVE, "reach": LEAVE, "changes": LEAVE},
    "pii": {"candidates_proposed": TAKE, "candidates_oldest_seconds": TAKE},
    "scanner_held_oldest_seconds": TAKE,
    "dsr": {"due": TAKE, "due_oldest_seconds": TAKE, "unreported": TAKE, "unreported_oldest_seconds": TAKE},
    "imports": {"*": {
        "store": LEAVE, "outcome": TAKE, "at": TAKE, "age_seconds": TAKE, "success_age_seconds": TAKE,
        "last_ok_at": TAKE, "counts": NUMBERS, "answers_affected": TAKE, "model": TAKE, "seconds": TAKE,
        "error": LEAVE}},
}
SEARCH_INDEX = {"model": TAKE, "state": TAKE, "needed": TAKE, "leftover": TAKE, "building": TAKE, "threshold": TAKE, "dim": TAKE, "vectors": TAKE,
                "retired": TAKE, "to_retire": TAKE, "index_bytes": TAKE,
                # M5-42: the index's parameters against its corpus
                "built_vectors": TAKE, "vectors_estimate": TAKE, "m": TAKE, "ef_construction": TAKE,
                "ef_search": TAKE, "ef_source": TAKE, "outgrown": TAKE,
                # GH-7: how the index's build went
                "build": {"memory_mb": TAKE, "needed_mb": TAKE, "cap": TAKE, "in_memory": TAKE, "spilled_after": TAKE,
                          "serial_retry": TAKE, "seconds": TAKE}}

README = """ReceiptDB support bundle
========================

Made by `receipt support-bundle` or `GET /v1/support-bundle` (docs/ops/monitoring.md, "The support bundle"). Every file
but this one is JSON: read each before sending it.

What each file holds:
- manifest.json: the bundle's format, when and by which process it was made (the CLI or the server, the host name, the process ID, the number of workers), how many ledgers were checked, left unchecked or only counted, and each file's SHA-256.
- versions.json: ReceiptDB's, Python's and the platform's versions, the packages that decide behaviour, psycopg's implementation and libpq's version, and with Enterprise the licence's features, status and expiry (never the licence key) or, with no licence in force, why: absent, invalid or a version mismatch.
- database.json: PostgreSQL's and pgvector's versions, the extensions installed, the server settings that decide behaviour (each with its default and who set it), the pooler mode, and whether a direct connection is configured (never the connection string).
- settings.json: every ReceiptDB setting by its class (as configured; a URL's scheme, host and port only; or only whether it is set), where its value came from, and the names (never the values) of RECEIPTDB_ variables that ReceiptDB doesn't read.
- ledgers.json: per ledger (the default schema, and with Enterprise the control schema and each tenant), its schema's components (the version, the version this release expects, whether its DDL is current, which release applied it and when), its readiness, its search index's state, and its queues' counts and ages. With sealed vectors and a separate key store, only the server's bundle sees whether a ledger's vectors are checked against the key store (`checking`); `receipt support-bundle` can't and says `sealed`, so ask `GET /v1/tenants/{name}/ready` for a tenant whose searches answer 503.
- errors.json: this process's last 200 warnings and errors: the time, the level, the logger, ReceiptDB's message template with only its numbers kept, the request ID and route, and an exception's type and code location; never a message's values, an exception's message or another library's message.

What it never holds: a record's content or metadata, a source's URI, a subject's identifier or its hash, a question or an answer, a user's name, an API key, a token, a password, a secret, a licence key, a connection string, a URL's path, query or user part, an exception's message, or another library's log message.

What it does hold, in clear, because the operator named them: the host name, tenant names, schema names, connector names, import prefixes, export sink names, embedding model names, file paths in settings, and the settings shown as configured.

The process's ring of errors is its own: with several workers or replicas, take a bundle from each (each request is answered by one worker; repeat it until each process ID has answered), or `receipt support-bundle` for the settings and the database. A bundle made by `receipt support-bundle` holds the CLI's own errors, not the server's.
"""


@dataclass
class Source:
    """Where a bundle is made: `made_by` (`cli` or `server`), the deployment's default schema, a connection for one
    ledger's check at a time (`connection()`: the server's pool with a 2-second wait, the CLI's one direct connection),
    whether a transaction pooler is in the path, how many ledgers are checked at once, Enterprise's hooks
    (`receiptdb_ee.support.hooks`: the licence, the components per ledger, the tenants, the control schema) and, from
    the server, the ledgers whose preparation waits on a retry."""
    made_by: str
    schema: str
    connection: Callable[[], AbstractContextManager]
    transactional: bool = False
    concurrency: int = 1
    hooks: dict | None = None
    not_ready: Callable[[], list[str]] | None = None


def enterprise_hooks() -> dict | None:
    """Enterprise's hooks for a bundle made outside the server (`receipt support-bundle`); None without the package,
    and with it but no licence in force, only why (`{"licence": {"licence": "absent"}}`, FN-7)."""
    try:
        import receiptdb_ee
    except ImportError:
        return None
    hooks = getattr(receiptdb_ee, "support_hooks", None)
    return hooks() if hooks is not None else None


@lru_cache(maxsize=1)
def core_components() -> dict[str, tuple[int, str]]:
    """The core component this release expects in every ledger: {component: (version, fingerprint)}."""
    ddl = resources.files("receiptdb").joinpath("schema.sql").read_text()
    return {"core": (migrate.latest_version(), migrate.fingerprint(ddl))}


def readiness(conn, schema: str, components: dict[str, tuple[int, str]] | None = None,
              codec: Callable | None = None) -> dict:
    """A ledger's readiness, with no side effect (decided point 10): what its schema records of each component
    (`migrate.component_state`) beside what this release expects, a trivial query in it, and its vectors' state.
    `failed` is the query's error (None when it ran); a lost connection raises. The connection is in `schema` already.
    `GET /v1/tenants/{name}/ready` (Enterprise) and the bundle both call it; only the route asks for a preparation.
    `codec(conn)`, where given, is the key codec the server's requests attach (Enterprise's crypto-shredding): with
    a separate key store, the vectors' state then sees the check a search waits for (`checking`, M5-55, M5-57)."""
    from .ledger import Ledger
    states = {c: migrate.component_state(conn, c, version, fp)
              for c, (version, fp) in (components or core_components()).items()}
    failed, vectors = None, None
    try:
        with conn.transaction():  # a savepoint: in transaction mode the block goes on after a failure
            conn.execute("SELECT 1 FROM records LIMIT 1")
            led = Ledger(conn, schema)
            if codec is not None:
                led.codec = codec(conn)
            vectors = led.vectors_state()
    except psycopg.OperationalError:
        raise
    except psycopg.Error as e:
        failed = e
    return {"components": states, "failed": failed, "vectors": vectors}


class Unclassed(Exception):
    """A field `project` met that its schema doesn't class (the test's strict mode)."""


def project(schema: dict, value, path: str = "", unclassed: list | None = None, strict: bool = False):
    """`value` through `schema` (see QUEUES): what it takes, nothing it leaves; a field the schema doesn't class is
    dropped and its path (code's names, a wildcard's key as `*`) added to `unclassed`, or raises in `strict` mode."""
    if not isinstance(value, dict):
        return None
    out = {}
    for key, item in value.items():
        rule = schema.get(key, schema.get("*"))
        name = key if key in schema or "*" not in schema else "*"  # a wildcard's key is data: its path says `*`
        where = f"{path}.{name}" if path else name
        if rule is None:
            if strict:
                raise Unclassed(where)
            if unclassed is not None:
                unclassed.append(where)
            continue
        if rule == LEAVE:
            continue
        if rule == TAKE:
            if item is None or isinstance(item, (bool, int, float)):
                out[key] = item
            elif isinstance(item, str):
                out[key] = item[:STRING_CHARS]
            elif strict:
                raise Unclassed(f"{where} (a {type(item).__name__}, classed as a scalar)")
            elif unclassed is not None:
                unclassed.append(where)
        elif rule == NUMBERS:
            out[key] = {k: v for k, v in (item or {}).items() if isinstance(v, (int, float)) and not isinstance(v, bool)} \
                if isinstance(item, dict) else None
        else:
            out[key] = None if item is None else project(rule, item, where, unclassed, strict)
    return out


def _versions(hooks: dict | None) -> dict:
    def version(dist: str) -> str | None:
        try:
            return metadata.version(dist)
        except metadata.PackageNotFoundError:
            return None
    libpq = psycopg.pq.version()  # major * 10000 + minor, since PostgreSQL 10
    out = {"receiptdb": __version__, "python": sys.version.split()[0], "platform": platform.platform(),
           "packages": {d: version(d) for d in PACKAGES},
           "psycopg": {"implementation": psycopg.pq.__impl__, "libpq": f"{libpq // 10000}.{libpq % 10000}"}}
    if hooks is not None:
        out["enterprise"] = hooks.get("licence")
    return out


def _settings(env) -> dict:
    unknown = sorted(name for name in env if name.startswith("RECEIPTDB_") and name not in config.SETTINGS
                     and not name.startswith("RECEIPTDB_TEST_")
                     and not (name.endswith(config.FILE_SUFFIX) and name.removesuffix(config.FILE_SUFFIX) in config.SETTINGS))
    return {"settings": {s.name: {"section": s.section, **config.described(s, env)} for s in config.SETTINGS.values()},
            "unknown_variables": unknown}


def _error(e: BaseException) -> dict:
    """An error as the bundle says it: its type, and a database error's SQLSTATE; never its message."""
    return {"error": type(e).__name__, **({"sqlstate": e.sqlstate} if isinstance(e, psycopg.Error) and e.sqlstate else {})}


@contextmanager
def _bounded(source: Source, schema: str, local_timeouts: bool = True):
    """One connection in `schema`, inside a transaction whose statements and lock waits stop at LEDGER_SECONDS (set
    for the transaction, never the session a pooler drops), and a cancel at LEDGER_SECONDS for the whole check.
    `local_timeouts=False` leaves the connection's own timeouts readable (`database.json`), the cancel bounding it.
    The timer is joined before the connection goes back: a cancel already in flight lands on this check, never on the
    next borrower's statement (FN-5)."""
    with source.connection() as conn:
        # the cancel's own wait bounded too: psycopg's default is 30 s against a server that stopped answering (FN-9)
        timer = threading.Timer(LEDGER_SECONDS, conn.cancel_safe, kwargs={"timeout": LEDGER_SECONDS})
        timer.daemon = True
        timer.start()
        try:
            with pooling.scoped(conn, schema, source.transactional, source.schema), conn.transaction():
                if local_timeouts:
                    ms = f"{int(LEDGER_SECONDS * 1000)}ms"
                    conn.execute("SELECT set_config('statement_timeout', %s, true), set_config('lock_timeout', %s, true)",
                                 (ms, ms))
                yield conn
        finally:
            timer.cancel()
            timer.join()  # at once when it never fired


def _database(source: Source) -> dict:
    out: dict = {"pooler": config.get("RECEIPTDB_POOLER"), "direct_dsn_set": config.is_set("RECEIPTDB_DIRECT_DSN")}
    try:
        with _bounded(source, source.schema, local_timeouts=False) as conn:
            from .ledger import database_versions
            out.update(database_versions(conn))
            out["extensions"] = {r["extname"]: r["extversion"] for r in conn.execute(
                "SELECT extname, extversion FROM pg_extension ORDER BY extname")}
            out["settings"] = {r["name"]: {"setting": r["setting"], "unit": r["unit"], "reset_val": r["reset_val"],
                                           "source": r["source"]} for r in conn.execute(
                "SELECT name, setting, unit, reset_val, source FROM pg_settings WHERE name = ANY(%s) ORDER BY name",
                (list(PG_SETTINGS),))}
    except Exception as e:  # noqa: BLE001 - a bundle is for the incident: the database unreachable is a finding
        out.update(_error(e))
    return out


def _section(conn, read: Callable, *args):
    """One part of a ledger's check in a savepoint, so one failing part doesn't lose the others; a timeout or a lost
    connection ends the ledger's check (`unchecked`)."""
    try:
        with conn.transaction():
            return read(*args)
    except (psycopg.errors.QueryCanceled, psycopg.errors.LockNotAvailable, psycopg.OperationalError):
        raise
    except psycopg.Error as e:
        return _error(e)


def _check(source: Source, name: str, schema: str, deadline: float, unclassed: list) -> dict:
    from .ledger import Ledger
    entry: dict = {"name": name, "schema": schema}
    if time.monotonic() >= deadline:
        return {**entry, "state": "unchecked", "reason": "budget"}
    components = (source.hooks or {}).get("components")
    try:
        with _bounded(source, schema) as conn:
            led = Ledger(conn, schema)
            # The server's key codec where Enterprise gives one (M5-57): the vectors' state then sees the key-store check
            # its searches wait for. The CLI's bundle has none, so it can't (docs/ops/monitoring.md).
            ready = _section(conn, readiness, conn, schema, components() if components else None,
                             (source.hooks or {}).get("key_codec"))
            index = _section(conn, led.ann_index_state)
            queues = _section(conn, led.operational_stats)
    except (psycopg.errors.QueryCanceled, psycopg.errors.LockNotAvailable):
        return {**entry, "state": "unchecked", "reason": "timeout"}
    except Exception as e:  # noqa: BLE001 - the pool's wait, the database gone: this ledger unchecked, not the bundle
        return {**entry, "state": "unchecked", "reason": "error", **_error(e)}
    if "components" in ready:
        failed = ready["failed"]
        ok = failed is None and all(c["version"] is not None and c["version"] >= c["expected"]
                                    for c in ready["components"].values())
        entry["readiness"] = {"ok": ok, "components": ready["components"], "vectors": ready["vectors"],
                              **({"query": _error(failed)} if failed is not None else {})}
    else:
        entry["readiness"] = ready
    entry["search_index"] = project(SEARCH_INDEX, index, "search_index", unclassed) if "error" not in index else index
    entry["queues"] = project(QUEUES, queues, "", unclassed) if "error" not in queues else queues
    entry["state"] = "checked"
    return entry


def _ledgers(source: Source, deadline: float, detail: int) -> tuple[dict, dict]:
    hooks = source.hooks or {}
    ledgers: list[tuple[str, str]] = [("default", source.schema)]
    out: dict = {"ledgers": []}
    if hooks.get("tenants") is not None:
        try:
            with _bounded(source, source.schema) as conn:
                ledgers += hooks["tenants"](conn)
        except Exception as e:  # noqa: BLE001
            out["tenants"] = _error(e)
    if hooks.get("control") is not None:
        control_schema, control = hooks["control"]
        try:
            with _bounded(source, control_schema) as conn:
                out["control"] = {"schema": control_schema, "components": {
                    c: migrate.component_state(conn, c, version, fp) for c, (version, fp) in control().items()}}
        except Exception as e:  # noqa: BLE001
            out["control"] = {"schema": control_schema, **_error(e)}
    waiting = set(source.not_ready()) if source.not_ready is not None else None
    detailed, counted = ledgers[:detail], ledgers[detail:]
    unclassed: list[str] = []
    with ThreadPoolExecutor(max_workers=max(1, source.concurrency), thread_name_prefix="support-bundle") as pool:
        entries = list(pool.map(lambda pair: _check(source, pair[0], pair[1], deadline, unclassed), detailed))
    for entry in entries:
        if waiting is not None:
            entry["preparation_waits_retry"] = entry["name"] in waiting
    out["ledgers"] = entries
    if counted:
        out["counted"] = {"ledgers": len(counted),
                          **({"preparation_waits_retry": sum(1 for n, _ in counted if n in waiting)}
                             if waiting is not None else {})}
    if unclassed:
        out["unclassed_fields"] = sorted(set(unclassed))  # a field a later release added: left out until classed
    stats = {"ledgers_checked": sum(e["state"] == "checked" for e in entries),
             "ledgers_unchecked": sum(e["state"] != "checked" for e in entries), "ledgers_counted": len(counted)}
    return out, stats


def _shown(value) -> str:
    """What `_dump` writes for a value JSON has no form for: a date, a time or a path as its text, anything else as its
    type's name, never its `str()`, which for an exception or a report holds its message (FN-4)."""
    if isinstance(value, (date, Path)):  # datetime is a date
        return str(value)
    return f"<{type(value).__name__}>"


def _dump(value) -> bytes:
    return json.dumps(value, ensure_ascii=False, indent=2, default=_shown).encode()  # non-ASCII as itself (FM-7)


def bundle(source: Source, *, env=None, ring: logs.Ring | None = None) -> tuple[str, bytes, dict]:
    """Make the bundle: (the archive's file name, its bytes, its manifest)."""
    env = os.environ if env is None else env
    budget, detail = BUDGET_SECONDS, DETAIL_LEDGERS  # read now: a test shortens them
    started, made = time.monotonic(), datetime.now(timezone.utc)
    stamp = made.strftime("%Y%m%dT%H%M%SZ")
    folder = f"receiptdb-support-{stamp}"
    ring = ring or logs.RING
    files: dict[str, bytes] = {"versions.json": _dump(_versions(source.hooks)), "settings.json": _dump(_settings(env)),
                               "database.json": _dump(_database(source))}
    ledgers, stats = _ledgers(source, started + budget, detail)
    files["ledgers.json"] = _dump(ledgers)
    files["errors.json"] = _dump({"process": os.getpid(), **ring.snapshot()})
    files["README.txt"] = README.encode()
    manifest = {"format": FORMAT, "made_at": made.isoformat(timespec="seconds"), "made_by": source.made_by,
                "host": socket.gethostname(), "pid": os.getpid(), "workers": config.get("RECEIPTDB_WORKERS"),
                **stats, "budget_seconds": budget, "seconds": round(time.monotonic() - started, 3),
                "files": {name: hashlib.sha256(data).hexdigest() for name, data in files.items()}}
    files = {"manifest.json": _dump(manifest), **files}
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for name, data in files.items():
            info = tarfile.TarInfo(f"{folder}/{name}")
            info.size, info.mtime, info.mode = len(data), int(made.timestamp()), 0o644
            tar.addfile(info, io.BytesIO(data))
    return f"{folder}.tar.gz", buffer.getvalue(), manifest
