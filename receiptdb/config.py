"""Every setting ReceiptDB reads from the environment, defined once (roadmap M1-13).

The registry below is the one list: each setting's kind, default, whether it is a secret, and what it means (its
area, edition and description, from which scripts/reference.py renders `docs/configuration.md`). Modules
read through `get(name)`, which parses and validates against the registry, so the server, the CLI, the
MCP server and the Enterprise extension read the same definition of every setting; `receipt config
check` (`check()`) validates the whole environment at once, prints it with secrets redacted, and says
which combinations don't work together. `tests/test_reference.py` keeps the page in step with this registry, and
`tests/test_config.py` this registry with every read in the code.

Rules: an empty value counts as unset (the default applies); booleans take on/off, 1/0, true/false,
yes/no; choices and booleans are case-insensitive; a value that doesn't parse raises `ConfigError`
(a `ValueError`) naming the variable, so a mistyped setting stops a start rather than silently meaning
its default.

Every secret setting can be read from a file (ADR-0029): `NAME_FILE` holding a path means the value is the
file's contents, without a trailing newline (the Docker and Kubernetes convention, what Vault Agent and the
Secrets Store CSI driver write). Setting both is an error. The file is read at every `get`, nothing is cached:
what a caller captures when it starts is the caller's choice: the DSNs are read at each connection
(`conninfo`), and the connectors' tokens again whenever their source answers 401 or, Slack, says the token is invalid (`secret`).
"""

import os
import re
from collections.abc import Callable
from dataclasses import dataclass, field

_TRUE = ("on", "1", "true", "yes")
_FALSE = ("off", "0", "false", "no")
_IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]{0,62}")
IDENTIFIER = "a lowercase Postgres identifier (letters, digits and _)"  # what a schema name must be, and says it is

SERVER = "server"
MODEL = "model"
MCP = "mcp"
ENTERPRISE = "enterprise"
SERVICES = "services"       # other services' own variables that ReceiptDB reads
DEVELOPMENT = "development"
SECTIONS = {SERVER: "Server", MODEL: "The model", MCP: "MCP server", ENTERPRISE: "Enterprise",
            SERVICES: "Other services", DEVELOPMENT: "Development"}
# What each setting is about, in docs/configuration.md's order: one table per area there, rendered from this registry
# by scripts/reference.py (M6-24 piece 6). `section` is `receipt config check`'s grouping; `area` is the reference's.
AREAS = {"database": "Database and connections", "server": "The server process",
         "access": "Authentication and rate limits", "authz": "Groups from an authorization engine",
         "model": "The model", "search": "Embeddings and the search index", "importing": "Importing",
         "scanning": "Scanning new sources", "pii": "Personal-data detection", "erasure": "Erasure and its keys",
         "vault": "HashiCorp Vault", "observability": "Logs, metrics and tracing", "audit": "The audit log",
         "webhooks": "Webhooks", "spans": "Answers in Langfuse and Phoenix", "lineage": "Lineage in a data catalog",
         "dsr": "Data-subject requests", "mcp": "MCP server", "connectors": "Connectors and the live recheck",
         "development": "Development"}
COMMUNITY = "community"
EDITIONS = {COMMUNITY: "Community", ENTERPRISE: "Enterprise"}  # Community's settings apply in both editions


class ConfigError(ValueError):
    """A setting that doesn't parse: the message names the variable, the value and what was expected."""

    def __init__(self, name: str, raw: str | None, expected: str, message: str | None = None):
        super().__init__(message or f"{name}={raw!r}: expected {expected}")
        self.name = name


CORS_WILDCARD_REFUSAL = ("RECEIPTDB_CORS_ORIGINS=* is refused while an API key or Enterprise authentication is set: "
                         "list the origins that may call the API")


CORS_ORIGIN_FORM = "scheme://host[:port] with an http or https scheme and nothing after the host or port"


def cors_origin(item: str) -> str:
    """One RECEIPTDB_CORS_ORIGINS item as the browser sends it in `Origin` (M6-22, EO-1): `*` stays; the scheme and host
    are lowercased and a default port (80 for http, 443 for https) dropped; a path, query, fragment, trailing slash,
    userinfo, missing scheme or any other scheme raises ConfigError, one line naming the item and the form expected."""
    from urllib.parse import urlsplit
    if item == "*":
        return item
    refusal = ConfigError("RECEIPTDB_CORS_ORIGINS", item, CORS_ORIGIN_FORM)
    if "://" not in item or any(c in item for c in "?#@ \\") or item.endswith("/"):
        raise refusal
    try:
        parts = urlsplit(item)
        port = parts.port
    except ValueError:
        raise refusal from None
    scheme, host = parts.scheme.lower(), (parts.hostname or "")
    if scheme not in ("http", "https") or not host or parts.path or parts.query or parts.fragment or parts.username:
        raise refusal
    if ":" in host:
        host = f"[{host}]"
    default = {"http": 80, "https": 443}[scheme]
    return f"{scheme}://{host}" + (f":{port}" if port is not None and port != default else "")


def cors_origins(items) -> tuple[str, ...]:
    """The setting's items, each through `cors_origin` (raises on the first that isn't an origin)."""
    return tuple(cors_origin(i) for i in items or ())


def is_identifier(value: str) -> bool:
    """Whether `value` is a lowercase Postgres identifier, the one form a schema name takes (RECEIPTDB_SCHEMA, `--schema`,
    `Ledger.connect`; M4-62, decision 73): unquoted it means itself, and at 63 bytes Postgres doesn't truncate it."""
    return _IDENTIFIER.fullmatch(value) is not None


def identifier_expected(value: str) -> str:
    """What a schema name that isn't `is_identifier` is told it should be, after "expected" (`--schema`, the identifier
    settings, `Ledger.connect`, Enterprise's recorded tenant schema: one wording, M4-67, EH-1): the rule, and the byte
    bound only when the name passes it, counted in bytes as Postgres counts."""
    size = len(value.encode())
    past = (f" ({size} bytes: Postgres cuts a name past 63 without an error, so another name with the same first 63 "
            "would be the same schema)") if size > 63 else ""
    return f"{IDENTIFIER}{past}"


@dataclass(frozen=True)
class Setting:
    name: str
    kind: str = "str"                     # str, int, float, bool, enum, list, dsn, path, identifier, time
    default: str | None = None            # in the environment's own form; None means unset
    secret: bool = False                  # redacted by `check`
    choices: tuple[str, ...] = ()         # for enum, and a list whose items are choices
    aliases: dict = field(default_factory=dict)  # accepted spellings (lower-cased) -> canonical value
    # A list setting is comma-separated and never None: unset means empty.
    minimum: float | None = None          # for int and float
    section: str = SERVER
    # What the support bundle shows of the value (ADR-0034, decision 90): `value` as configured, `url` its scheme,
    # host and port only (`url_shape`), `present` only whether it is set (`present`). A secret is `present` whatever
    # this says; the closed kinds default to `value`; an open kind's non-secret row must say (tests/test_config.py).
    show: str | None = None
    # The reference (docs/configuration.md): the area whose table lists it, the edition it applies to, what it means
    # (Markdown, links relative to docs/), and, where the registered default doesn't say it, the Default column's text.
    # `row` names the setting whose row it shares (one description for a family, e.g. the OIDC group settings).
    area: str = ""
    edition: str = COMMUNITY
    description: str = ""
    row: str | None = None
    shown_default: str | None = None

    def parse(self, raw: str):
        value = raw.strip()
        if self.kind == "str" or self.kind == "path":
            return value
        if self.kind == "dsn":
            return value
        if self.kind == "list":
            items = tuple(item.strip() for item in value.split(",") if item.strip())
            if self.choices:  # a list of choices: each item one of them, aliases applied
                items = tuple(self.aliases.get(i.lower(), i.lower()) for i in items)
                if any(i not in self.choices for i in items):
                    raise ConfigError(self.name, raw, "a comma-separated list of " + ", ".join(self.choices))
            return items
        lowered = value.lower()
        if self.kind == "bool":
            if lowered in _TRUE:
                return True
            if lowered in _FALSE:
                return False
            raise ConfigError(self.name, raw, "on or off (1/0, true/false, yes/no)")
        if self.kind == "enum":
            lowered = self.aliases.get(lowered, lowered)
            if lowered in self.choices:
                return lowered
            raise ConfigError(self.name, raw, "one of " + ", ".join(self.choices))
        if self.kind == "identifier":
            if not is_identifier(value):
                raise ConfigError(self.name, raw, identifier_expected(value))
            return value
        if self.kind == "time":  # an RFC 3339 time with its offset: a time without one means a different instant per host
            from datetime import datetime
            try:
                parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
            except ValueError:
                raise ConfigError(self.name, raw, "an RFC 3339 time, such as 2026-11-01T12:00:00Z") from None
            if parsed.tzinfo is None:
                raise ConfigError(self.name, raw, "a time with its offset (Z or +01:00): without one each host reads it "
                                                  "in its own zone")
            return parsed
        if self.kind in ("int", "float"):
            try:
                number = int(value) if self.kind == "int" else float(value)
            except ValueError:
                raise ConfigError(self.name, raw, "an integer" if self.kind == "int" else "a number") from None
            if self.minimum is not None and number < self.minimum:
                raise ConfigError(self.name, raw, f"a number of at least {self.minimum:g}")
            return number
        raise AssertionError(self.kind)


def _s(name, kind="str", default=None, *, secret=False, choices=(), aliases=None, minimum=None, section=SERVER,
       show=None, area="", edition=None, description="", row=None, shown_default=None):
    """A registry row. The edition is Enterprise for the Enterprise section unless the row says (other services'
    variables that only Enterprise reads say so)."""
    edition = edition or (ENTERPRISE if section == ENTERPRISE else COMMUNITY)
    return Setting(name, kind, default, secret, tuple(choices), dict(aliases or {}), minimum, section, show, area,
                   edition, description, row, shown_default)


def description(name: str) -> str:
    """What a setting means, as docs/configuration.md says: its own description, or that of the row it shares."""
    setting = SETTINGS[name]
    return SETTINGS[setting.row].description if setting.row else setting.description


_BOOL_OFF = dict(kind="bool", default="off")
SETTINGS: dict[str, Setting] = {s.name: s for s in [
    # -- the server (`receipt serve`), and what the CLI and the integrations share with it
    _s("RECEIPTDB_DSN", "dsn", "postgresql://receipt:receipt@localhost:54329/receipt", secret=True,
       area="database",
       description="PostgreSQL (16 or 17, with pgvector 0.8.2 or later; "
                   "[ops/deploy.md](ops/deploy.md#supported-versions)) connection string. Every connection asks for "
                   "`target_session_attrs=read-write`, `connect_timeout=5` and `tcp_user_timeout=120000` unless it sets "
                   "them ([ops/postgres.md](ops/postgres.md#high-availability))"),
    _s("RECEIPTDB_DIRECT_DSN", "dsn", secret=True,
       area="database",
       description="A connection that bypasses the pooler, for the work that needs a session of its own (the list: "
                   "[ops/postgres.md](ops/postgres.md#connection-poolers)). Required with "
                   "`RECEIPTDB_POOLER=transaction`. It must reach the database `RECEIPTDB_DSN` does and follow it "
                   "through a failover or a restore (the HA manager's read-write service, or every node with "
                   "`target_session_attrs=read-write`): the server refuses to start when it reaches another, and "
                   "checks again every 15 s (`receiptdb_database_direct_dsn_matches`)"),
    _s("RECEIPTDB_SCHEMA", "identifier", "receipt",
       area="database",
       description="Postgres schema holding the tables, a lowercase identifier (letters, digits and `_`, at most "
                   "63). `receipt` and `receipt-ee` read it too (`--schema` overrides it, under the same rule)"),
    _s("RECEIPTDB_API_KEY", secret=True,
       area="access",
       description="Bearer key with full access to the default schema. Required to serve beyond `localhost` unless "
                   "Enterprise scoped keys or SSO are set up. At least 32 characters (`openssl rand -hex 32`): a "
                   "shorter one is a warning"),
    # The key being rotated out, accepted beside RECEIPTDB_API_KEY until _UNTIL (ADR-0033, decision 89)
    _s("RECEIPTDB_API_KEY_PREVIOUS", secret=True,
       area="access",
       description="The key being rotated out: accepted beside `RECEIPTDB_API_KEY` until `_UNTIL`, acting as the API "
                   "key does. Needs `RECEIPTDB_API_KEY` and `_UNTIL`, and must differ from the key. A "
                   "rotation: set the new key and this one, roll the replicas, move the clients, remove this and "
                   "roll again ([ops/security.md](ops/security.md#rotating-the-api-key))"),
    _s("RECEIPTDB_API_KEY_PREVIOUS_UNTIL", "time",
       area="access",
       description="When the previous key stops being accepted: an RFC 3339 time with its offset "
                   "(`2026-11-01T12:00:00Z`), at most 7 days ahead. A start after it starts and warns, the previous "
                   "key refused"),
    # Requests a second per caller and process (0: off), and the burst a caller may spend at once (ADR-0033)
    _s("RECEIPTDB_RATE_LIMIT", "float", "0", minimum=0,
       area="access", shown_default="`0` (off)",
       description="Requests a second each caller may make per server process: the API key (its previous "
                   "form counted with it), each Enterprise key, signed-in user and SCIM token, and on a server "
                   "without authentication (loopback only) every caller as one, `anonymous`. `/v1`, `/mcp` and SCIM "
                   "are limited; `/health`, `/ready`, `/metrics` and the DSR webhooks (OneTrust and Transcend, "
                   "authenticated by their own signatures) are not. Over it: 429 with `Retry-After`, counted in "
                   "`receiptdb_rate_limited_total`, never in the audit log. Per process: with N replicas of W "
                   "workers a caller may make N x W times it. A request refused here isn't counted against an "
                   "Enterprise tenant's quotas"),
    _s("RECEIPTDB_RATE_BURST", "float", minimum=1,
       area="access", shown_default="twice the rate",
       description="Requests a caller may spend at once before the rate applies"),
    # Failed authentications a minute per client address before it gets 429 (0: off; ADR-0033, decision 89 (2)), and
    # the proxies whose X-Forwarded-For names the client (`receipt serve --forwarded-allow-ips`, uvicorn's setting)
    _s("RECEIPTDB_AUTH_FAILURES_PER_MINUTE", "int", "0", minimum=0,
       area="access", shown_default="`0` (off)",
       description="Failed authentications a minute per client address; past them the address gets 429 for any "
                   "request, the right key included, until it refills (IPv6 by /64). Behind a proxy, set "
                   "`RECEIPTDB_FORWARDED_ALLOW_IPS` first, or every client shares the proxy's address and one "
                   "client's failures lock out all; `receipt config check` warns"),
    _s("RECEIPTDB_FORWARDED_ALLOW_IPS", show="value",
       area="access", shown_default="none (loopback)",
       description="The proxies whose `X-Forwarded-For` names the client (comma-separated addresses or networks "
                   "holding the proxy's own addresses and no client's: the server skips trusted addresses from the "
                   "right, so a client inside the set, or any client under `*` behind a proxy that appends to the "
                   "header, chooses its address; [ops/security.md](ops/security.md#rate-limits)); `receipt serve "
                   "--forwarded-allow-ips` overrides it. What the failed-authentication throttle and the access log "
                   "see as the client"),
    _s("RECEIPTDB_ALLOW_UNAUTHENTICATED", **_BOOL_OFF,
       area="access",
       description="`1` lets `receipt serve` listen beyond `localhost` with no authentication. Only for a trusted "
                   "private network"),
    _s("RECEIPTDB_ALLOWED_HOSTS", "list", show="value",
       area="access", shown_default="`localhost`, `127.0.0.1` and `::1`",
       description="Comma-separated host names a server with no `RECEIPTDB_API_KEY` and no Enterprise "
                   "authentication answers for, the `Host` a request names (`*`: any); others get 421, so a web page "
                   "whose name is re-pointed at this machine can't call it. A server run with "
                   "`RECEIPTDB_ALLOW_UNAUTHENTICATED` lists the names it is reached by, its probes' too. With "
                   "authentication, any name is answered"),  # GB-5
    _s("RECEIPTDB_CORS_ORIGINS", "list", show="value",
       area="server",
       description="Comma-separated origins a browser page may call the API from, e.g. `https://app.example.com`. "
                   "Unset sets no `Access-Control-*` header. A listed origin gets its preflights answered and the "
                   "header on its responses (no credentials: the API takes a bearer header only). `*` is refused at "
                   "start while `RECEIPTDB_API_KEY` or Enterprise authentication is set. The key still must not live "
                   "in a browser ([building-on-the-api.md](building-on-the-api.md#calling-from-another-origin))"),  # origins a browser may call the API from (M6-22); `*` refused with a key
    _s("RECEIPTDB_GROUNDING", "enum", "lexical", choices=("lexical", "model", "off"),
       aliases={"claude": "model", "0": "off", "false": "off"},
       area="model",
       description="Check every answer recorded through the API against its sources: `lexical` (offline word and "
                   "number overlap), `model` (asks a model; `claude` still means the same), or `off`"),
    _s("RECEIPTDB_GROUNDING_MODEL", show="value",
       area="model", shown_default="the configured model",
       description="The model grounding checks use, as `provider:model`, when it should differ from "
                   "`RECEIPTDB_MODEL`"),
    _s("RECEIPTDB_WORKERS", "int", "1", minimum=1,
       area="server",
       description="Server processes started by `receipt serve` (`--workers` overrides it): one per vCPU. Each has "
                   "its own pool, so size `max_connections` for workers × pool × replicas "
                   "([ops/scaling.md](ops/scaling.md#sizing))"),
    # Each worker pinned to its own core (RECEIPTDB_PIN_CORES) under `receipt serve` (M5-41): auto, or off; the cores a worker
    _s("RECEIPTDB_PIN_WORKERS", "enum", "auto", choices=("auto", "off"),
       area="server",
       description="Under `receipt serve`, each worker pins itself to its own `RECEIPTDB_PIN_CORES` cores of the "
                   "CPUs the server was given, SMT siblings together. Nothing is pinned when the set is that small "
                   "already (one core, at the default), under a CPU quota on the whole machine (a container limited "
                   "by `--cpus` or a Kubernetes CPU limit without the static CPU manager), or off Linux. `off` "
                   "leaves the workers wherever the kernel puts them: for several servers or other busy processes on "
                   "one host without cpusets ([ops/scaling.md](ops/scaling.md#sizing))"),
    _s("RECEIPTDB_PIN_CORES", "int", "1", minimum=1,
       area="server",
       description="Cores per worker when `RECEIPTDB_PIN_WORKERS` pins them; fewer when the CPUs don't stretch to "
                   "every worker"),  # 1: scenario 7's grid (2026-10-31)
    _s("RECEIPTDB_ROOT_PATH", show="value",
       area="server",
       description="The path prefix a reverse proxy serves the API under and strips before forwarding, e.g. "
                   "`/receiptdb` (`receipt serve --root-path` overrides it): the API's own links and the explorer "
                   "use it ([ops/deploy.md](ops/deploy.md#behind-a-path-prefix))"),  # `receipt serve --root-path`: behind a proxy that strips a path prefix (AY-22)
    _s("RECEIPTDB_POOL_SIZE", "int", "10", minimum=1,
       area="database",
       description="Database connections per server process, and how many requests it serves at once; more wait "
                   "their turn. Requests that write (and the change feed's `GET /v1/events`) take at most all but a "
                   "fifth of them, at least one where the pool is two or more, so reads still answer while writes "
                   "wait on the database ([ops/postgres.md](ops/postgres.md#high-availability)): a pool of 2 serves "
                   "one write at a time"),  # pinned, 10 serves search best (M5-41's grid); writes peak at 4
    _s("RECEIPTDB_POOL_TIMEOUT", "float", "10", minimum=0,
       area="database",
       description="Seconds a request waits for its turn before a 503 with `Retry-After`"),
    _s("RECEIPTDB_POOL_MAX_LIFETIME", "float", "3600", minimum=1,
       area="database",
       description="Seconds a pooled connection (the server's, the key store's) is kept before it is replaced by a "
                   "new one, which reads a file-backed DSN afresh"),  # a pooled connection is replaced after this
    _s("RECEIPTDB_POOLER", "enum", "session", choices=("session", "transaction"), aliases={"none": "session"},
       area="database",
       description="How `RECEIPTDB_DSN` is pooled: `session` (or `none`) for direct connections or a session-mode "
                   "pooler; `transaction` behind a transaction-mode pooler, which needs `RECEIPTDB_DIRECT_DSN` too. "
                   "What each mode does and costs: [ops/postgres.md](ops/postgres.md#connection-poolers)"),
    _s("RECEIPTDB_STATUS_COUNTS_INTERVAL", "float", "300", minimum=0,
       area="database",
       description="Seconds between the exact counts `GET /v1/status` serves (records by status and kind, the search "
                   "index's `vectors`, `retired` and `to_retire`) once a ledger's records or vectors table is past "
                   "16 MB: each count scans its tables, so a status call serves the last one (`counted_at`, "
                   "`counts_age_s`) and queues the next when it is older than this. "
                   "`RECEIPTDB_STATUS_COUNTS_WORKERS` count the queue, one tenant at a time each, and nothing is "
                   "counted while nobody polls status. Each server process counts on its own, so `counted_at` can "
                   "differ between workers and replicas. Before a ledger's first count is in, `counts` is `pending`, "
                   "with the planner's row estimates. Under 16 MB, or with `0`, every status call counts "
                   "([ops/monitoring.md](ops/monitoring.md))"),  # status_counts.StatusCounts (GH-16)
    _s("RECEIPTDB_STATUS_COUNTS_WORKERS", "int", "1", minimum=1,
       area="database",
       description="Background counts for `GET /v1/status` (`RECEIPTDB_STATUS_COUNTS_INTERVAL`) each server process "
                   "runs at once, each on a direct connection of its own with a 60 s statement timeout and a 5 s "
                   "lock timeout (`RECEIPTDB_STATEMENT_TIMEOUT` and `RECEIPTDB_LOCK_TIMEOUT` where higher), each a "
                   "statement's: a count is two scans, so it can take about twice that; a count "
                   "that fails is reported in `counts_error` and tried again at the next poll a minute later"),
    _s("RECEIPTDB_INCARNATION_CHECK_SECONDS", "float", "5", minimum=0.1,
       area="database",
       description="Seconds between the server's reads of the database's incarnation (one row, through the pool): a "
                   "crash restart, failover or physical restore makes a new one, and every sealed ledger's search copy "
                   "is then rebuilt without waiting for a search "
                   "([ops/postgres.md](ops/postgres.md#after-a-crash-failover-or-restore))"),  # incarnation.IncarnationWatch (M5-10)
    _s("RECEIPTDB_PREPARE_WORKERS", "int", "2", minimum=1,
       area="database",
       description="Ledgers each server process prepares at once in the background, each on a connection of its own: "
                   "converting one to sealed vectors, or rebuilding its search copy after a crash, failover or "
                   "restore"),  # incarnation.PrepareQueue (M3-03, M5-10)
    _s("RECEIPTDB_STATEMENT_TIMEOUT", "float", minimum=0,
       area="database", shown_default="`30` (server)",
       description="Seconds one statement may run in a request; over it, 503 `StatementTimeout` with `Retry-After`. "
                   "The CLI, scripts and the server's own session work (`Ledger.connect`) have no limit unless this "
                   "is set, except `receipt-ee sync`, whose connection starts at 300; `0` means none"),          # the server's defaults: pooling.SERVER_DEFAULTS
    _s("RECEIPTDB_LOCK_TIMEOUT", "float", minimum=0,
       area="database", shown_default="`5` (server)",
       description="Seconds a statement waits for a lock another request holds; over it, 503 `Busy` with "
                   "`Retry-After`. `receipt-ee sync`'s connection starts at 30: over it, that document fails and is "
                   "retried next pass"),
    _s("RECEIPTDB_IDLE_IN_TRANSACTION_TIMEOUT", "float", minimum=0,
       area="database", shown_default="`60` (server)",
       description="Seconds a session may sit idle inside a transaction before Postgres ends it (a request stuck "
                   "between statements); the request gets a 503 and the pool replaces the connection"),
    _s("RECEIPTDB_CASCADE_TIMEOUT", "float", minimum=0,
       area="database", shown_default="`600` (server)",
       description="The separate ceiling for the operations that walk the derivation graph (retract, supersede, "
                   "quarantine, `mark_stale`, erase, relabel): they may outlast a statement. Each of the cascade's "
                   "statements has it as its timeout, and a batched cascade (a retraction's, a large relabel's) also "
                   "checks the time since it began between its batches, so a cascade of many statements stops at it "
                   "too. Over it, the cascade rolls back and the request gets 504 `CascadeTimeout` saying so. "
                   "`receipt-ee sync`'s relabels and retractions have it too, at 600 unless this is set: over it, "
                   "that document fails and is retried next pass"),
    _s("RECEIPTDB_CASCADE_SLOTS", "int", "4", minimum=1, show="value",
       area="database",
       description="Large cascades (a retract, supersede, quarantine, `mark_stale`, erase or relabel of more than "
                   "20,000 records) running against the database at once, across every process and replica: each "
                   "takes a slot (a transaction-scoped advisory lock) for its transaction. Beyond it a large cascade "
                   "is refused at once with nothing changed, 503 `CascadeBusy` with `Retry-After`; the CLI waits for "
                   "a slot. Set it the same everywhere (the bound is the largest setting) and below "
                   "`RECEIPTDB_POOL_SIZE`, so large cascades never hold a worker's whole pool "
                   "([ops/scaling.md](ops/scaling.md#sizing))"),  # provisional: the CCX53 pair sets it (M5-49)
    _s("RECEIPTDB_RELABEL_INLINE", "int", "20000", minimum=20000, show="value",
       area="database",
       description="The most descendants a relabel labels in memory, which is faster than the staged path but holds "
                   "every one's labels in the process while it runs; a relabel of more than 20,000 needs "
                   "an inline slot too (`RECEIPTDB_RELABEL_INLINE_SLOTS`). Larger ones, and those that find no slot, "
                   "take the staged path (bounded memory) at once"),  # 20,000: today's; the pair sets it (M5-49)
    _s("RECEIPTDB_RELABEL_INLINE_SLOTS", "int", "1", minimum=1, show="value",
       area="database",
       description="Relabels of more than 20,000 descendants one process labels in memory at once; the rest take "
                   "the staged path at once. Worst case a process holds `RECEIPTDB_RELABEL_INLINE` × this descendants' labels in memory"),
    _s("RECEIPTDB_RELABEL_TEMP_BUFFERS", "int", "256", minimum=0, show="value",
       area="database",
       description="Megabytes of Postgres `temp_buffers` a staged relabel gives its session, at most, so the stage "
                   "of its descendants stays in the database server's memory (about 300 bytes a descendant): raised "
                   "only where the session hasn't used a temporary table yet, never behind "
                   "`RECEIPTDB_POOLER=transaction`; "
                   "the server holds it until that session ends. `0` leaves Postgres's setting "
                   "([ops/postgres.md](ops/postgres.md#temp-buffers))"),  # M5-54: 256 MB holds a 2M stage of short IDs
    _s("RECEIPTDB_MODEL_TIMEOUT", "float", "60", minimum=0,
       area="model",
       description="Seconds a call to the configured model may take (grounding, memory extraction, `ask`)"),
    _s("RECEIPTDB_TENANT_SHARE", "int", minimum=1,
       area="server", shown_default="half the pool size",
       description="Most requests one Enterprise tenant may have in flight per process; beyond it the tenant's "
                   "requests get 503 with `Retry-After` at once, so a tenant whose requests are blocked never holds "
                   "every gate slot. The default schema's key isn't a tenant"),                  # default: half the pool size
    _s("RECEIPTDB_MAX_BODY_BYTES", "int", str(16 * 1024 * 1024), minimum=1,
       area="server", shown_default="`16777216` (16 MiB)",
       description="Largest request body; bigger ones get 413 before anything reads them. Fixed caps besides: "
                   "vectors of at most 16,000 floats, batches (`/v1/records/batch`, `/v1/embeddings`) of at most "
                   "1,000 items, `descendants` pages of at most 500 records, answers (`/v1/answers`, "
                   "`/v1/followups/{answer_id}/reanswer`, `/v1/cache/store`, the MCP tool `record_answer`) of at most "
                   "250,000 characters (422 beyond)"),
    _s("RECEIPTDB_BODY_TIMEOUT", "float", "60", minimum=1,
       area="server",
       description="Seconds a request's body may take to arrive whole, from the request's arrival; a slower one gets "
                   "408. A request takes its turn (a database connection) only once its body is whole, so a client "
                   "that sends its body slowly or never finishes it holds no turn. The whole body, not each read: a "
                   "body of `RECEIPTDB_MAX_BODY_BYTES` needs about 2.2 Mbit/s at the defaults, so raise the two "
                   "together for large bodies over slow links. A proxy that buffers a request before it forwards it "
                   "sends the body at once"),  # GB-4
    _s("RECEIPTDB_BODY_BUFFERS", "int", "128", minimum=1,
       area="server",
       description="Most request bodies one process reads at once, before their requests take a turn. A newcomer "
                   "past it is not turned away: a body still arriving gets 408 instead, so slow uploads can't keep "
                   "out requests that send their bodies promptly. The one that gives way is the oldest of the client "
                   "address holding the most places, so a flood from one address displaces itself, not another "
                   "client's large upload"),  # GB-4
    _s("RECEIPTDB_BODY_BUFFER_BYTES", "int", str(128 * 1024 * 1024), minimum=1,
       area="server", shown_default="`134217728` (128 MiB)",
       description="Most bytes one process holds in request bodies that are still arriving or are whole and waiting "
                   "their turn (never less than `RECEIPTDB_MAX_BODY_BYTES`); the bodies of the `RECEIPTDB_POOL_SIZE` "
                   "requests being served come on top. Past it bodies still arriving get 408, the oldest of the "
                   "client address holding the most bytes first; when the bytes are held by whole bodies waiting "
                   "their turn, the newcomer gets 503 with `Retry-After`"),  # GB-4
    _s("RECEIPTDB_SUBJECT_SECRET", secret=True,
       area="erasure",
       description="The secret for the keyed hashes erasure keeps of subjects, URIs, content and reasons "
                   "(tombstones, events, the status history, holds). Without it those are plain SHA-256 digests, "
                   "which anyone with the database can confirm a guess against; the server warns at startup. Keep it "
                   "outside the database, like any secret; the first start after setting it converts existing hashes "
                   "(`receipt hashes`). ReceiptDB Enterprise with crypto-shredding derives the secret from the "
                   "master key and ignores this ([limitations.md](limitations.md), "
                   "[enterprise/crypto-shredding.md](enterprise/crypto-shredding.md#keyed-hashes))"),
    _s("RECEIPTDB_SUBJECT_SECRET_PREVIOUS", "list", secret=True,
       area="erasure",
       description="After a rotation: the earlier secrets, comma-separated, oldest first. Stored hashes get a layer "
                   "per secret and are brought to the current one by the next start or `receipt hashes upgrade`; "
                   "every earlier secret stays needed for lookups, so rotate rarely"),
    _s("RECEIPTDB_CERTIFICATE_DIR", "str", ".", show="value",
       area="erasure",
       description="Where `receipt erase` writes each erasure's certificate when `--certificate` isn't given "
                   "(`erasure-<its ID>.json`, readable by its owner only; the current directory by default; `off` "
                   "writes none). Where the file can't be written (the container image's working directory, a "
                   "read-only file system), the command prints the certificate instead: point this at a mounted "
                   "volume there. After a restore "
                   "the certificates are what replays the erasures since the backup, and the database can't issue one "
                   "again: archive them outside the database "
                   "([ops/backup-restore.md](ops/backup-restore.md#keeping-the-certificates))"),
    _s("RECEIPTDB_REASON_CHECK", "bool", "on",
       area="erasure",
       description="Refuse a reason (for a retraction, quarantine, relabel, erasure, retention or hold, and an "
                   "approval's or a release's note) that "
                   "contains an email address or a `person:` / `user:` identifier, since reasons are kept in the "
                   "audit log "
                   "([compliance/erasure.md](compliance/erasure.md#what-the-log-and-certificates-may-contain)). "
                   "`off` for deployments whose ordinary identifiers look like these"),                       # ADR-0019: no names in reasons
    _s("RECEIPTDB_SCAN", "list", "off", choices=("off", "heuristics", "model", "prompt-guard", "lakera", "http", "pii"),
       aliases={"1": "heuristics", "true": "heuristics", "promptguard": "prompt-guard"}, show="value",
       area="scanning",
       description="The scanners that screen each new source, comma-separated, run in this order until one flags it: "
                   "`heuristics` (regular expressions, offline), `model` (asks `RECEIPTDB_MODEL`), `prompt-guard` "
                   "(Meta's Prompt Guard 2 in the process; needs `receiptdb[promptguard]`), `lakera` (Lakera Guard), "
                   "`http` (your own service) and `pii` (personal-data detection with Presidio or built-in patterns: it labels a source "
                   "`pii` and proposes data subjects, never holds it; put it first, "
                   "[guides/content-safety.md](guides/content-safety.md#personal-data-detection)). A flagged source "
                   "is quarantined with its derivatives until reviewed, and the verdicts are kept on it (`GET "
                   "/v1/records/{id}/verdicts`). A source whose egress labels don't allow a scanner's destination is "
                   "not sent to it ([guides/content-safety.md](guides/content-safety.md#scanning-new-sources))"),  # receiptdb.scanners (M3-11)
    _s("RECEIPTDB_SCAN_ON_ERROR", "enum", "quarantine", choices=("quarantine", "allow"),
       area="scanning",
       description="What a defence (every scanner but the personal-data detector) that can't decide (unreachable, "
                   "timed out, an answer that doesn't parse) does to the source: `quarantine` holds it for review, "
                   "`allow` lets it in and goes on to the next scanner. The detector's failures are "
                   "`RECEIPTDB_PII_ON_ERROR`'s"),
    _s("RECEIPTDB_SCAN_TIMEOUT", "float", "10", minimum=0.1,
       area="scanning",
       description="Seconds one request to `lakera` or `http` may take before it counts as an error; after three "
                   "errors in a row a scanner isn't asked for 60 s "
                   "([guides/content-safety.md](guides/content-safety.md#scanning-new-sources))"),
    _s("RECEIPTDB_SCAN_CONCURRENCY", "int", "8", minimum=1,
       area="scanning",
       description="How many of the batches' new sources (`POST /v1/sources/batch`, an import, a connector's sync) "
                   "the process screens at once, across every batch it writes at the same time; 1 screens one at a "
                   "time. A write of one source isn't counted. A scanner of your own must be safe to call from "
                   "several threads, or run at 1 "
                   "([guides/content-safety.md](guides/content-safety.md#scanning-new-sources))"),  # batches' new sources screened at once, process-wide (BZ-28, CI-2)
    _s("RECEIPTDB_PROMPT_GUARD_MODEL", default="meta-llama/Llama-Prompt-Guard-2-22M", show="value",
       area="scanning",
       description="The classifier `prompt-guard` loads at start: a Hugging Face ID (the weights are gated: accept "
                   "the Llama licence and set `HF_TOKEN`) or a local directory holding them"),
    _s("RECEIPTDB_PROMPT_GUARD_THRESHOLD", "float", "0.5", minimum=0.01,
       area="scanning",
       description="The malicious-class probability, in any 512-token segment, from which `prompt-guard` flags a "
                   "source"),
    _s("RECEIPTDB_LAKERA_API_KEY", secret=True,
       area="scanning",
       description="Lakera Guard's API key, needed by `lakera`"),
    _s("RECEIPTDB_LAKERA_URL", default="https://api.lakera.ai", show="url",
       area="scanning",
       description="Lakera Guard's endpoint; a regional one such as `https://eu.api.lakera.ai`"),
    _s("RECEIPTDB_LAKERA_PROJECT_ID", show="present",
       area="scanning",
       description="The Lakera project whose policy decides what is flagged (the account's default policy otherwise)"),
    _s("RECEIPTDB_SCAN_HTTP_URL", show="url",
       area="scanning",
       description="Your scanner's endpoint for `http`: it receives `{\"text\": ...}` and answers `{\"flagged\": "
                   "true|false}`, optionally with `reason`, `score` and `categories` "
                   "([guides/content-safety.md](guides/content-safety.md#your-own-scanner-over-http))"),
    _s("RECEIPTDB_SCAN_HTTP_TOKEN", secret=True,
       area="scanning",
       description="Sent to it as `Authorization: Bearer <token>`"),
    _s("RECEIPTDB_SCAN_HTTP_DESTINATION", default="scanner", show="value",
       area="scanning",
       description="Its destination name for egress labels; set `local` only if the service runs inside the boundary "
                   "that `local` means to you"),
    # RECEIPTDB_SCAN=pii: personal-data detection with Presidio or built-in patterns (receiptdb.pii, M4-16, ADR-0032;
    # receiptdb.pii_patterns, M6-30)
    _s("RECEIPTDB_PII_ENGINE", "enum", "presidio", choices=("presidio", "patterns"),
       area="pii",
       description="`pii`'s analysis: `presidio` (Microsoft Presidio, in the process or its service: identifiers, and "
                   "names with a spaCy model) or `patterns` (built in: email addresses, phone numbers, card numbers, "
                   "IBANs and the national identifiers you add, by pattern and checksum, in the process with no extra "
                   "and no model; no names or postal addresses). With `patterns`, `RECEIPTDB_PII_URL`, `_MODEL`, "
                   "`_DESTINATION` and `_LANGUAGE` have no effect "
                   "([guides/content-safety.md](guides/content-safety.md#personal-data-detection))"),
    _s("RECEIPTDB_PII_URL", show="url",
       area="pii",
       description="`pii`: Presidio's analyzer service (`http://presidio-analyzer:3000`). Unset, Presidio runs in "
                   "the process (`pip install 'receiptdb[pii]'` and a spaCy model). Asked at start: one that doesn't "
                   "answer is a warning, not a refusal (the detector starts with its breaker open and asks again "
                   "within a minute); `receipt config check` refuses it"),                              # unset: Presidio in this process (receiptdb[pii])
    _s("RECEIPTDB_PII_DESTINATION", default="presidio", show="value",
       area="pii",
       description="The service's destination name for egress labels (in the process it is `local`): a source "
                   "labelled `egress: [local]` isn't sent to it, and is let in as declared"),
    _s("RECEIPTDB_PII_MODEL", default="en_core_web_lg", show="value",
       area="pii",
       description="The spaCy model Presidio loads in the process (`python -m spacy download en_core_web_lg`)"),  # the spaCy model, in process
    _s("RECEIPTDB_PII_LANGUAGE", default="en", show="value",
       area="pii",
       description="The language text is analysed as: one per deployment. Text in another language is analysed as "
                   "this one: identifiers are still found, names mostly not, and some words are taken for names "
                   "([compliance/erasure.md](compliance/erasure.md#personal-data-the-detector-doesnt-find))"),
    _s("RECEIPTDB_PII_ENTITIES", "list", "EMAIL_ADDRESS,PHONE_NUMBER,CREDIT_CARD,IBAN_CODE,PERSON", show="value",
       area="pii",
       description="The entity types looked for, comma-separated, among the engine's recognisers (an unknown one "
                   "stops the start). Presidio's: `PERSON`, `US_SSN`, `UK_NHS`, `IP_ADDRESS`...; remove `PERSON` to "
                   "look for identifiers only. Unset under `patterns`, its four: `EMAIL_ADDRESS`, `PHONE_NUMBER`, "
                   "`CREDIT_CARD`, `IBAN_CODE`. Under either engine `US_SSN`, `US_ITIN`, `UK_NHS` and `UK_NINO` are "
                   "opt-in: add the national identifiers of the countries your records come from"),
    _s("RECEIPTDB_PII_THRESHOLD", "float", "0.5", minimum=0.01,
       area="pii",
       description="The score a finding needs to count, from 0 to 1"),
    _s("RECEIPTDB_PII_THRESHOLDS", "list", "PHONE_NUMBER=0.4", show="value",
       area="pii",
       description="Per entity type, above the default: `PERSON=0.9,PHONE_NUMBER=0.4`. Setting it replaces the whole "
                   "default, so keep `PHONE_NUMBER=0.4` in it unless you mean to change it. Calibrated on the "
                   "fixture corpus with Presidio: a phone number with no context word scores 0.4, with one "
                   "(\"phone\", \"call\") 0.75; a name scores 0.85 whatever it names, so a threshold can't tell a "
                   "person from a product called like one (the allow list does). Under `patterns` the same, but a "
                   "phone number written without `+` and with no context word scores 0.3 and doesn't count"),
    _s("RECEIPTDB_PII_ALLOW_FILE", "path", show="value",
       area="pii",
       description="Terms never counted, one a line, matched exactly and case-folded, or `@domain` for every address "
                   "at a domain: your role addresses, product names, the people who run the deployment. Read at "
                   "start and again when the file changes (`receipt pii scan --rescan` clears what it raised before)"),
    _s("RECEIPTDB_PII_DENY_FILE", "path", show="value",
       area="pii",
       description="Terms always counted, one a line as `ENTITY_TYPE: term` or `ENTITY_TYPE: /regex/` (your "
                   "customer-ID format, say). Read at start and again when the file changes"),
    _s("RECEIPTDB_PII_PROMOTE", "list", choices=("email_address",), show="value",
       area="pii",
       description="`EMAIL_ADDRESS`: every email address found is a data subject of the source at once (sealed under "
                   "it in Enterprise), not a proposal a person promotes. The one value accepted"),
    _s("RECEIPTDB_PII_PROMOTE_MAX", "int", "20", minimum=0,
       area="pii",
       description="With `RECEIPTDB_PII_PROMOTE`: a source with more addresses than this gets none promoted (a "
                   "directory or a mailing-list archive, not a document about each of them); they stay proposals"),
    _s("RECEIPTDB_PII_EXEMPT", "list", show="value",
       area="pii",
       description="URI prefixes the detector skips, comma-separated (its verdict says `skipped`)"),
    _s("RECEIPTDB_PII_ON_ERROR", "enum", "quarantine", choices=("quarantine", "allow"),
       area="pii",
       description="What a source does when the detector can't analyse it (the analyzer unreachable, timed out, its "
                   "breaker open). The scanners after it run and decide either way. `quarantine`: held for review "
                   "when none of them flagged it, released by `receipt release --outcome error` or analysed at its "
                   "next write; `allow`: let in as declared with the detector's `error` kept, counted as "
                   "`unanalysed` in the writer's report, and analysed later by `receipt pii scan`"),  # the detector's own (M4-30)
    _s("RECEIPTDB_AUTO_INDEX", kind="bool", default="on",
       area="search",
       description="The server builds the search index (HNSW) by itself, in the background, once a ledger has 5,000 "
                   "vectors and no index (checked at startup and after searches; every tenant's ledger). Every "
                   "ReceiptDB build (these, `POST /v1/ann-index`, `receipt index build` and so the Helm job, `receipt "
                   "index prune`'s rebuild, a model cutover's) runs one at a time in the database, whatever the "
                   "workers and replicas, each with the memory its graph needs, up to the larger of "
                   "`RECEIPTDB_INDEX_BUILD_MEMORY_MB` and the server's `maintenance_work_mem`. A ledger whose build "
                   "failed waits a minute before the next try, "
                   "doubling to about an hour (`/v1/status` shows the failure and the next try). `off` if you choose "
                   "when builds run (`receipt index build`, the Helm job): the server then only warns (see "
                   "[ops/scaling.md](ops/scaling.md#the-search-index))"),
    # A search's settings and statement in one pipeline. Off: with the server pinning itself it gained in every arm,
    # but the whole run under taskset on CPUs 0-3 and 0-7 lost 30% at 1 worker and 13% at 2 (+20% at 4; the maintainers'
    # runs of 2026-10-31). Since 2026-11-05 RECEIPTDB_SEARCH_FEWER_MESSAGES (on by default) takes the pipeline whatever
    # this says, so this matters only with that switch off
    _s("RECEIPTDB_ANN_PIPELINE", kind="bool", default="off",
       area="search",
       description="`on` sends an indexed search's settings and its statement to the database together, in one round "
                   "trip, on a connection with no transaction open (session pooling, direct connections), instead of "
                   "a transaction block of their own (four round trips). It paid where a server has cores to spare "
                   "(four processes and more in the server A/B, measured together with the pool's idle check; pinned "
                   "at four, +20% for both); with one or two processes on few cores it costs up to a quarter, "
                   "because each search gives up Python's lock more often. Leave it off behind a pooler or proxy "
                   "that mishandles pipelined statements. Behind `RECEIPTDB_POOLER=transaction` the API's searches "
                   "always send them together (no transaction is open there), and anything searching inside a "
                   "transaction uses the block. `RECEIPTDB_SEARCH_FEWER_MESSAGES` (on by default) takes the pipeline "
                   "whatever this says, so this setting matters only with that one `off`: then `on` here pipelines "
                   "the search's settings alone, without the cached settings"),
    # Fewer messages per search (2026-11-04: the database host was the limit at 10.1k searches/s, five statements per
    # search). On by default since the server A/Bs of 2026-11-05 (bench/results/2026-11-05-ccx53-levers and
    # -ccx33-levers); read once per process (`ledger._fewer_messages`).
    _s("RECEIPTDB_SEARCH_FEWER_MESSAGES", kind="bool", default="on",
       area="search",
       description="`on` (the default) cuts the statements an indexed search "
                   "sends from five to two, in one round trip: each API process keeps a search's settings (the "
                   "active model, the index's dimension and breadth, its size estimate, whether vectors are sealed) "
                   "for up to a second per schema and model, and the search's transaction-local settings travel "
                   "with its statement in one pipeline whatever `RECEIPTDB_ANN_PIPELINE` says. Set it `off` behind a "
                   "pooler or proxy that mishandles pipelined statements. With both search switches on, the server "
                   "benchmarks of 2026-11-05 served 21 to 27% more searches a second at 1, 2, 4 and 8 processes on "
                   "8 vCPUs and about 40% more at 32 processes on 32 (docs/benchmarks.md). Behind "
                   "`RECEIPTDB_POOLER=transaction` the API's searches send the settings and the statement together "
                   "whether this is on or off; on, they also keep the search's settings, so an indexed search is one "
                   "round trip there too. A change another process makes (a seal, a cutover, an index built or "
                   "dropped, `receipt index build --rebuild --ef-search`, an ANALYZE) reaches this process's searches "
                   "within a second; this process's own as soon as it commits, and within the same second behind "
                   "`RECEIPTDB_POOLER=transaction`, where it commits with the request. A sealed ledger's readiness "
                   "after a crash or restore is still read on every search (three statements in two round trips "
                   "there). Results and access checks are the same either way; what a second of staleness can do "
                   "(fewer hits or a refusal, never wider access) is in docs/ops/scaling.md. Read once, at start"),
    # M6-34 (b): prepared statements through a transaction pooler that tracks them.
    _s("RECEIPTDB_POOLER_PREPARED", kind="bool", default="off",
       area="search",
       description="`on` keeps psycopg's prepared statements behind `RECEIPTDB_POOLER=transaction`, so an "
                   "indexed search is prepared and `RECEIPTDB_SEARCH_GENERIC_PLAN` applies there: planned once per "
                   "database backend and schema (Postgres plans again when a search runs under another tenant's "
                   "schema than the last). Only that statement is prepared; writes and every other statement are "
                   "sent as they are with it off. Only with a pooler that tracks protocol-level prepared statements in "
                   "transaction mode: PgBouncer 1.22 or later with `max_prepared_statements` above 0 (our compose "
                   "files and CI set 200). Never on without one: each connection's statement names are unique, so a "
                   "pooler that loses one fails it (26000, or 42P05 for a duplicate name), and then the process turns "
                   "prepared statements off and logs it once; a search is sent again unprepared, and any other "
                   "request that hit it fails, once per connection at most. Off by default: PgBouncer before 1.22 "
                   "doesn't track them through a rollback, and RDS Proxy pins the session on one. Read once, at start"),
    # M6-34 (a): the search routes in implicit transactions behind a transaction pooler; off is the way back.
    _s("RECEIPTDB_SEARCH_IMPLICIT", kind="bool", default="on",
       area="search",
       description="`off` makes the search routes behind `RECEIPTDB_POOLER=transaction` run in a transaction of their own, as every other route does, instead of each statement carrying the request's settings in an implicit transaction: the way back for a pooler or proxy that mishandles pipelined statements, since on there every statement of a search is sent in a pipeline with its settings. PgBouncer 1.24.1 in transaction mode is tested (the server warns at start about an older one it can read); older versions, RDS Proxy and other poolers are not yet. Read once, at start. On, a warm indexed search is one round trip with `RECEIPTDB_SEARCH_FEWER_MESSAGES` on, two with it off; off, five and nine. Elsewhere it changes nothing"),
    # A generic plan for the prepared search (planning it again on every execution was a large share of a search's
    # database CPU; the measurement is in the internal performance notes, not a public figure). On by default since the server A/Bs of 2026-11-05; read once (`ledger._generic_plan`).
    _s("RECEIPTDB_SEARCH_GENERIC_PLAN", kind="bool", default="on",
       area="search",
       description="`on` (the default) runs an indexed search's statement "
                   "prepared under one generic plan (`plan_cache_mode = force_generic_plan`, set transaction-locally "
                   "with the search's other settings, so no other statement sees it) instead of planning it again on "
                   "every execution, which was a large share of the database CPU a search cost. "
                   "The search's `k`, rounded up to 5, 10, 20, 50, 100, 200, 400 or 800 (an outer `LIMIT k` on the server "
                   "cuts the rows to `k`, so no more cross the wire), goes "
                   "into the statement's text, so the plan is costed for about `k` rows (a parameter is costed as a "
                   "tenth of the table, and that is why Postgres kept planning afresh): at most eight prepared "
                   "statements per filter shape and connection (past 800, a power of two), each generic plan held in the "
                   "database backend's memory, so up to eight plans per shape per connection (sizing: "
                   "docs/ops/scaling.md). psycopg keeps 100 prepared statements per connection "
                   "and evicts the least recently used, so a workload with more filter shapes than about a dozen "
                   "prepares some searches again (a statement more, no saving for them). The plan keeps the HNSW index for every caller who takes it "
                   "(reading everything or a share, with trust, licence, `as_of`, kind and `meta` filters, in each "
                   "tenant's schema); a caller who reads few embeddings searches exactly as before. The trade-off: "
                   "the plan never sees a query's values, so a value that would change the best plan doesn't; in "
                   "ReceiptDB's tests no shape's plan changed, and tenants alternating on one connection are planned "
                   "again at each change of schema (no saving there). It needs a prepared search: "
                   "`RECEIPTDB_SEARCH_FEWER_MESSAGES=on` (the default; or `RECEIPTDB_ANN_PIPELINE=on`) on a direct or "
                   "session-pooled connection, or behind `RECEIPTDB_POOLER=transaction` with `RECEIPTDB_POOLER_PREPARED=on`. "
                   "Inside a transaction, and behind `RECEIPTDB_POOLER=transaction` without it (which prepares nothing), it "
                   "sends nothing, and the server warns at start when it was set `on` explicitly. Results are the same either "
                   "way. Read once, at start"),
    # GH-15: the Memoize node over a search's passage lookup never hit (0 hits, 10 misses in every sampled plan at 10M)
    # and cost 0.58-0.62 ms of a 3.3 ms search; off by default; read once (`ledger._search_memoize`).
    _s("RECEIPTDB_SEARCH_MEMOIZE", **_BOOL_OFF,
       area="search",
       description="`off` (the default) plans an indexed search without a Memoize node (`enable_memoize = off`, set "
                   "transaction-locally with the search's other settings, so no other statement sees it): the passage "
                   "of each hit is read through its primary key in a nested loop instead. A cache in front of that "
                   "lookup can never hit, since each passage appears once in a result, and on a large corpus the "
                   "planner sizes it for the rows it expects before the search's limit. `on` lets the planner choose Memoize again, the "
                   "behaviour before 1.0.0-rc.2. Results are the same either way. Read once, at start"),
    # GH-17: the filter-first threshold scales with the corpus; the share is a setting because server runs tune it.
    _s("RECEIPTDB_SEARCH_SELECTIVE_SHARE", "float", "0.002", minimum=0,
       area="search",
       description="The share of a model's vectors under which a caller's search runs filter-first (the readable "
                   "embeddings first, then exact distances for those) instead of through the search index: a "
                   "caller who can read fewer than 5,000 embeddings, or fewer than this share of the model's "
                   "vectors where that is more (0.002, 0.2%), up to `RECEIPTDB_SEARCH_SELECTIVE_MAX`, is searched "
                   "exactly and gets the true nearest k; a filtered index scan finds fewer of them the less a caller reads. Higher sends "
                   "more callers filter-first, whose cost grows with what they can read. `0` keeps the fixed 5,000. The vector count is the index's own estimate "
                   "([ops/scaling.md](ops/scaling.md#the-search-index)). Read once, at start"),
    _s("RECEIPTDB_SEARCH_SELECTIVE_MAX", "int", "20000", minimum=0,
       area="search",
       description="The most readable embeddings a caller may have and still be searched filter-first, whatever "
                   "`RECEIPTDB_SEARCH_SELECTIVE_SHARE` gives: filter-first is exact, and its cost grows with every "
                   "embedding the caller can read, so this bounds its slowest search. Under it the choice is recall "
                   "first; over it the search index serves the caller. Never below 5,000. Read once, at start"),
    _s("RECEIPTDB_INDEX_BUILD_MEMORY_MB", "int", "2048", minimum=0,
       area="search",
       description="The most memory (`maintenance_work_mem`) a search-index build may take. Every build path "
                   "(`receipt index build`, the Helm job, `RECEIPTDB_AUTO_INDEX`, `POST /v1/ann-index`, a model "
                   "cutover) gives the build what its HNSW graph needs, up to this or the server's own setting, "
                   "whichever is larger, and never more than the graph needs: in memory a build is several times "
                   "faster (a 1M-vector build took 20.5 min on stock Postgres's 64 MB, 6.1 min with this setting on "
                   "default Postgres: "
                   "[benchmarks.md](benchmarks.md#one-million-chunks-access-data-shapes-and-the-provenance-tax)). A "
                   "build that won't fit is said before it starts and recorded (`ann_index.build` in `/v1/status`). "
                   "A build short of shared memory (a container's `/dev/shm`) is retried without parallel workers, "
                   "and recorded too. `0` leaves the server's setting. Set it below the database server's free "
                   "memory (`receipt index build --dry-run` shows what a build needs)"),
    _s("RECEIPTDB_INDEX_PRUNE_SHARE", "float", "0.1", minimum=0,
       area="search",
       description="`receipt index prune` (and `Ledger.prune_index`) rebuilds a model's search index once retracted "
                   "and superseded embeddings are at least this share of its entries, leaving them out; below it, it "
                   "does nothing. `0` prunes whenever there's one "
                   "([ops/scaling.md](ops/scaling.md#the-search-index))."),     # Ledger.prune_index, `receipt index prune`
    _s("RECEIPTDB_SEARCH_RETIRE_INTERVAL", "float", "300", minimum=0,
       area="search",
       description="Seconds: the server takes retracted, superseded, stale and held passages out of the full-text "
                   "index search reads, and the vectors of such embeddings out of an exact search when their model has "
                   "no index, in the background, a few seconds after a status change and at most once in this many "
                   "seconds a ledger, one ledger at a time a process (`Ledger.retire_for_search`; nothing is built). "
                   "`0` turns it off: then only `receipt index prune` does it "
                   "([ops/scaling.md](ops/scaling.md#the-search-index)). It runs on a direct connection of its own "
                   "(RECEIPTDB_DIRECT_DSN), one a process at most"),  # server.py, receiptdb/search_retirement.py
    _s("RECEIPTDB_SEARCH_RETIRE_MAX_ROWS", "int", "100000", minimum=0,
       area="search",
       description="The most passages and vectors one background run (RECEIPTDB_SEARCH_RETIRE_INTERVAL) or `receipt "
                   "index prune` takes out of what search reads; the rest go to the next run, which comes after a short "
                   "backoff. Each is about 4 KB of WAL with its vector, so this bounds a run's WAL (about 400 MB at the "
                   "default); `0`: no bound"),
    _s("RECEIPTDB_SEARCH_RETIRE_PAUSE", "float", "0.05", minimum=0,
       area="search",
       description="Seconds the background run (RECEIPTDB_SEARCH_RETIRE_INTERVAL) and `receipt index prune` pause "
                   "after each batch of 5,000 records they mark, so the WAL and the I/O come paced; `0`: no pause"),
    _s("RECEIPTDB_SEARCH_RETIRE_FULL_INTERVAL", "float", "86400", minimum=0,
       area="search",
       description="Seconds: how often the server's background run (RECEIPTDB_SEARCH_RETIRE_INTERVAL) walks every "
                   "live passage of a ledger instead of only the status changes since the last run, a safety net; "
                   "timed by the ledger, from its first run. `0`: never (`receipt index prune --full` still does)"),
    _s("RECEIPTDB_EMBED_MODEL", show="value",
       area="search", shown_default="none for the server (`BAAI/bge-small-en-v1.5` for the CLI)",
       description="The embedder for the `/mcp` endpoint's searches and the server-side `/v1/memory` endpoints "
                   "(which also need `RECEIPTDB_MEMORY_MODEL`), and the default for `receipt ingest/search/ask`: a "
                   "sentence-transformers model name (needs `receiptdb[live]`; its weights are downloaded from "
                   "Hugging Face once, and the log says so before it happens), or `openai:<model>` / "
                   "`ollama:<model>` for an OpenAI-compatible embeddings endpoint, which the API image can use "
                   "without local weights"),
    _s("RECEIPTDB_EMBED_BASE_URL", show="url",
       area="search", shown_default="the model endpoint's (above)",
       description="The embeddings endpoint and key for an `openai:` or `ollama:` embedder"),
    _s("RECEIPTDB_EMBED_API_KEY", secret=True,
       area="search", row="RECEIPTDB_EMBED_BASE_URL"),
    _s("RECEIPTDB_IMPORT_API_KEY", secret=True,
       area="importing",
       description="`receipt import qdrant`, `weaviate`, `pinecone`, `elasticsearch`, `opensearch` or `chroma`: the "
                   "store's API key (Qdrant's `api-key` header, Weaviate's bearer token, Pinecone's `Api-Key`, "
                   "Elasticsearch's encoded API key sent as `ApiKey`, OpenSearch's `user:password` sent as basic "
                   "authentication, Chroma's token sent as `x-chroma-token` and as a bearer token), kept out of the "
                   "command line ([guides/importing.md](guides/importing.md#importing-from-another-vector-store))"),                      # `receipt import` (M3-16, M4-17, receiptdb.importers)
    _s("RECEIPTDB_IMPORT_DSN", "dsn", secret=True,
       area="importing",
       description="`receipt import pgvector`: the database holding the table to import, a libpq connection string"),
    _s("RECEIPTDB_LOG_FORMAT", "enum", "text", choices=("text", "json"),
       area="observability", shown_default="`text` (`json` in the `receiptdb-ee` image)",
       description="Log lines as text or JSON; the fields are in [ops/monitoring.md](ops/monitoring.md#logs)"),
    _s("RECEIPTDB_LOG_LEVEL", "enum", "info", choices=("debug", "info", "warning", "error"),
       area="observability", shown_default="`info` (`warning` for CLI commands other than `serve`)",
       description="`debug`, `info`, `warning` or `error`"),
    _s("RECEIPTDB_METRICS", "bool", "on",
       area="observability",
       description="`off` removes `GET /metrics`"),
    _s("RECEIPTDB_METRICS_TOKEN", secret=True,
       area="observability",
       description="If set, `/metrics` requires `Authorization: Bearer <token>`. When the API is authenticated (an "
                   "API key, or Enterprise's scoped keys or sign-in) and this isn't set, `/metrics` answers 401: "
                   "give the scraper this token. Use at least 32 characters; a wrong one counts against "
                   "`RECEIPTDB_AUTH_FAILURES_PER_MINUTE` as a wrong key does"),
    # /docs, /redoc and /openapi.json without a key (decision 89 (3)); unset: on, off beside Enterprise's explorer
    _s("RECEIPTDB_API_DOCS", "bool",
       area="server", shown_default="on; off beside Enterprise's explorer",
       description="FastAPI's `/docs` and `/redoc`, and `/openapi.json` without a key. `off` removes the two pages "
                   "and puts `/openapi.json` behind the API's authentication (a key with `read` in Enterprise): they "
                   "hold the API's shape, no data, and [http-api.md](http-api.md) is the reference. Unset, they are "
                   "on, except with Enterprise's explorer (`ui`) licensed, which turns them off because the pages "
                   "load Swagger from a CDN onto the origin whose tabs hold the token; `on` brings them back there"),
    _s("RECEIPTDB_METRICS_PUBLIC", **_BOOL_OFF,
       area="observability",
       description="`1` serves `/metrics` without a token though the API is authenticated, for a deployment whose "
                   "network already keeps the endpoint private"),  # /metrics open though the API is authenticated (ADR-0033)
    _s("RECEIPTDB_METRICS_TENANTS", "int", "100", minimum=0,
       area="observability",
       description="How many distinct tenants get their own label in per-tenant metrics; the rest are counted as "
                   "`other` ([ops/monitoring.md](ops/monitoring.md))"),
    _s("RECEIPTDB_TRACING", **_BOOL_OFF,
       area="observability",
       description="`on` exports OpenTelemetry spans for requests, database statements and cascades (`pip install "
                   "'receiptdb[otel]'`); the exporter is configured by the SDK's own `OTEL_*` variables "
                   "([ops/monitoring.md](ops/monitoring.md#tracing)), of which ReceiptDB reads `OTEL_SERVICE_NAME` "
                   "(default `receiptdb`) and `OTEL_EXPORTER_OTLP_PROTOCOL` (`http/protobuf`, or `grpc`) itself"),
    _s("RECEIPTDB_TRACING_STATEMENTS", **_BOOL_OFF,
       area="observability",
       description="`on` puts the SQL text (200 characters) on database spans; off because a few statements carry "
                   "literals"),
    _s("RECEIPTDB_WEBHOOK_URL", show="url",
       area="webhooks",
       description="POST the default schema's lifecycle events (retractions, supersessions, erasures, quarantine, "
                   "relabels, and `feed_fork` after a crash, failover, restore or PostgreSQL restart) here, as Standard Webhooks "
                   "([ops/integrations.md](ops/integrations.md#reacting-to-changes-the-change-feed-and-webhooks)). A "
                   "tenant's endpoint is set with `receipt-ee webhook set` instead "
                   "([enterprise/tenants.md](enterprise/tenants.md#webhooks-per-tenant))"),
    _s("RECEIPTDB_WEBHOOK_SECRET", secret=True,
       area="webhooks",
       description="Required with a webhook URL: the signing secret in Standard Webhooks' form, `whsec_` and base64 "
                   "(`receipt webhook secret` prints one). Anything else stops the start"),
    _s("RECEIPTDB_WEBHOOK_SECRET_PREVIOUS", secret=True,
       area="webhooks",
       description="During a rotation, the previous secret: it also signs every delivery while it is set, so the "
                   "receiver can move to the new one; remove it once it has"),
    _s("RECEIPTDB_WEBHOOK_OPS", "list", show="value",
       area="webhooks", shown_default="every lifecycle operation, and `feed_fork`",
       description="Comma-separated operations to send, e.g. `retract,supersede_parts,erase`. The default also sends "
                   "`feed_fork`, the change feed forking after a crash, failover, restore or PostgreSQL restart "
                   "([ops/integrations.md](ops/integrations.md#reacting-to-changes-the-change-feed-and-webhooks)); a "
                   "list that leaves it out drops that notice"),
    _s("RECEIPTDB_WEBHOOK_FROM", "enum", "now", choices=("now", "start"),
       area="webhooks",
       description="`start` also sends events from before the webhook was configured"),
    _s("RECEIPTDB_WEBHOOK_WORKERS", "int", "4", minimum=1,
       area="webhooks",
       description="Threads delivering webhooks for the default schema's endpoint and every tenant's, each with a "
                   "direct connection of its own, opened when it first has work"),
    _s("RECEIPTDB_WEBHOOK_MAX_ATTEMPTS", "int", "5", minimum=1,
       area="webhooks",
       description="How many times a receiver may refuse one event as content (a 4xx other than 401, 403, 404, 408, "
                   "410 and 429), while accepting others, before the event is dead-lettered"),
    _s("RECEIPTDB_DENIALS_PER_MINUTE", "int", "60", minimum=0,
       area="audit",
       description="Access denials (every 401 and 403) recorded as `access_denied` events, per schema and process "
                   "per minute; a refusal before the caller is known also by its address and its key's ID: that burst, "
                   "then one a minute. Past it they are counted "
                   "(`receiptdb_access_denials_total`) and the next one recorded says how many were not. 0 records "
                   "none; the metric counts them still "
                   "([ops/integrations.md](ops/integrations.md#exporting-the-audit-log-to-a-siem))"),   # access denials recorded per schema and process
    _s("RECEIPTDB_SIEM_SPLUNK_URL", show="url",
       area="audit",
       description="Send the audit log of the default schema and every tenant to Splunk's HTTP Event Collector, e.g. "
                   "`https://splunk:8088` (HEC's path, `/services/collector/event`, is added to a bare host) "
                   "([ops/integrations.md](ops/integrations.md#exporting-the-audit-log-to-a-siem))"),                     # the SIEM export (roadmap M3-22, receiptdb.siem)
    _s("RECEIPTDB_SIEM_SPLUNK_TOKEN", secret=True,
       area="audit",
       description="Required with a Splunk URL: the HEC token"),
    _s("RECEIPTDB_SIEM_SPLUNK_INDEX", show="value",
       area="audit", shown_default="the token's default",
       description="The Splunk index to write to"),
    _s("RECEIPTDB_SIEM_SPLUNK_SOURCETYPE", default="receiptdb:audit", show="value",
       area="audit",
       description="The events' sourcetype"),
    _s("RECEIPTDB_SIEM_OTLP_URL", show="url",
       area="audit",
       description="Send the audit log as OpenTelemetry logs, OTLP over HTTP in JSON, e.g. "
                   "`http://otel-collector:4318` (`/v1/logs` is added to a bare host)"),
    _s("RECEIPTDB_SIEM_OTLP_HEADERS", "list", secret=True,
       area="audit",
       description="Headers for the OTLP endpoint, `name=value` pairs separated by commas, values percent-encoded "
                   "(OTEL_EXPORTER_OTLP_HEADERS' form), e.g. `authorization=Bearer%20abc`"),
    _s("RECEIPTDB_SIEM_SYSLOG_URL", show="url",
       area="audit",
       description="Send the audit log as RFC 5424 syslog: `tls://host:6514` or `tcp://host:514` (octet counting, "
                   "RFC 6587), or `udp://host:514` (unacknowledged)"),
    _s("RECEIPTDB_SIEM_SYSLOG_FACILITY", "int", "13", minimum=0,
       area="audit",
       description="The syslog facility, 0 to 23 (13 is log audit)"),
    _s("RECEIPTDB_SIEM_OPS", "list", show="value",
       area="audit", shown_default="every operation",
       description="Comma-separated operations to send to every sink, e.g. `erase,relabel,access_denied`"),
    _s("RECEIPTDB_SIEM_FROM", "enum", "now", choices=("now", "start"),
       area="audit",
       description="`start` also sends what the log held before a sink was first configured (a schema that appears "
                   "later, a new tenant, is always sent from its start)"),
    _s("RECEIPTDB_LANGFUSE_URL", show="url",
       area="spans",
       description="Send the default schema's answers to a self-hosted Langfuse as OpenTelemetry spans, e.g. "
                   "`http://langfuse:3000` (needs `receiptdb[otel]`) "
                   "([ops/integrations.md](ops/integrations.md#answers-in-langfuse-and-phoenix))"),                        # answer receipts as spans (roadmap M3-07, receiptdb.answer_spans)
    _s("RECEIPTDB_LANGFUSE_PUBLIC_KEY", show="present",
       area="spans",
       description="Required with a Langfuse URL: the project's public key (`pk-lf-…`)"),
    _s("RECEIPTDB_LANGFUSE_SECRET_KEY", secret=True,
       area="spans",
       description="Required with a Langfuse URL: the project's secret key (`sk-lf-…`)"),
    _s("RECEIPTDB_PHOENIX_URL", show="url",
       area="spans",
       description="Send the default schema's answers to Arize Phoenix as OpenTelemetry spans, e.g. "
                   "`http://phoenix:6006` (needs `receiptdb[otel]`)"),
    _s("RECEIPTDB_PHOENIX_API_KEY", secret=True,
       area="spans",
       description="A Phoenix API key, when its authentication is on"),
    _s("RECEIPTDB_PHOENIX_PROJECT", default="receiptdb", show="value",
       area="spans",
       description="The Phoenix project the spans go to"),
    _s("RECEIPTDB_ANSWER_SPANS_CONTENT", "enum", "unrestricted", choices=("unrestricted", "all", "off"),
       area="spans",
       description="What the spans say of an answer beside its IDs: `unrestricted` sends the question, the answer "
                   "and the asker of an active answer anyone may read whose egress labels allow the tool "
                   "(`langfuse`, `phoenix`); `all` drops the readers condition; `off` sends no text, only the IDs "
                   "and the receipt's own facts (transform, destination, grounding verdict)"),
    _s("RECEIPTDB_ANSWER_SPANS_ERASE", "bool", "on",
       area="spans",
       description="Delete an erased answer's trace in each tool"),
    _s("RECEIPTDB_ANSWER_SPANS_FROM", "enum", "now", choices=("now", "start"),
       area="spans",
       description="`start` also sends the answers recorded before a tool was first configured"),
    _s("RECEIPTDB_OPENLINEAGE_URL", show="url",
       area="lineage",
       description="Send the default schema's log to a data catalog as OpenLineage runs: a base URL "
                   "(`http://marquez:5000` gets `/api/v1/lineage`) or the endpoint itself (DataHub's "
                   "`/openapi/openlineage/api/v1/lineage`) "
                   "([ops/integrations.md](ops/integrations.md#lineage-in-a-data-catalog-openlineage))"),                     # the OpenLineage export (roadmap M3-08, receiptdb.openlineage)
    _s("RECEIPTDB_OPENLINEAGE_API_KEY", secret=True,
       area="lineage",
       description="Sent as a bearer token (a DataHub access token)"),
    _s("RECEIPTDB_OPENLINEAGE_NAMESPACE", show="value",
       area="lineage", shown_default="`receiptdb://<database host>:<port>`",
       description="The jobs' and datasets' namespace in the catalog; set it where the database host may change (a "
                   "new host is a new namespace, so new datasets and runs)"),
    _s("RECEIPTDB_OPENLINEAGE_OWNERS", "list", show="present",
       area="lineage",
       description="Comma-separated owners of the jobs and datasets, e.g. `team:data,user:jdoe`"),
    _s("RECEIPTDB_OPENLINEAGE_FROM", "enum", "now", choices=("now", "start"),
       area="lineage",
       description="`start` also sends what the log held before the catalog was first configured"),
    _s("RECEIPTDB_TRANSCEND_SOMBRA_URL", show="url",
       area="dsr",
       description="Answer Transcend's DSR webhook at `POST /v1/dsr/transcend`: your organisation's Sombra gateway, "
                   "e.g. `https://multi-tenant.sombra.transcend.io` "
                   "([compliance/dsr.md](compliance/dsr.md#data-subject-requests))"),              # Transcend's DSR webhook (roadmap M3-09, receiptdb.dsr)
    _s("RECEIPTDB_TRANSCEND_API_KEY", secret=True,
       area="dsr",
       description="Required with a Sombra URL: the data silo's API key, which reports each request's result to "
                   "Sombra and fetches its signing key"),
    _s("RECEIPTDB_TRANSCEND_SOMBRA_KEY", secret=True,
       area="dsr",
       description="A self-hosted Sombra's internal key, sent as `x-sombra-authorization`"),
    _s("RECEIPTDB_TRANSCEND_PUBLIC_KEY", show="present",
       area="dsr", shown_default="fetched from Sombra",
       description="Sombra's signing key (PEM), to pin it instead of fetching it from "
                   "`/public-keys/sombra-general-signing-key`"),
    _s("RECEIPTDB_TRANSCEND_SUBJECT", default="person:{value}", show="value",
       area="dsr",
       description="The data-subject identifier for Transcend's core identifier: a template with `{value}` once"),
    _s("RECEIPTDB_TRANSCEND_REQUIRE_TENANT", **_BOOL_OFF,
       area="dsr",
       description="With a data silo per tenant: refuse (400) a webhook at the URL without `?tenant=`, which would "
                   "reach every ledger. The tenant name isn't under Sombra's signature, so a webhook captured from "
                   "one tenant's silo could otherwise be replayed there "
                   "([compliance/dsr.md](compliance/dsr.md#data-subject-requests))"),  # refuse the URL without ?tenant= (BI-4, decision 38)
    _s("RECEIPTDB_ONETRUST_URL", show="url",
       area="dsr",
       description="Poll OneTrust for data-subject requests: your OneTrust host, e.g. `https://app-eu.onetrust.com` "
                   "([compliance/dsr.md](compliance/dsr.md#data-subject-requests))"),                        # OneTrust's DSR subtasks (roadmap M3-24, receiptdb.onetrust)
    _s("RECEIPTDB_ONETRUST_CLIENT_ID", show="present",
       area="dsr",
       description="Required with a OneTrust URL: an OAuth client (client credentials) with the `DSAR_WRITE` and "
                   "`ATTACHMENT` scopes"),
    _s("RECEIPTDB_ONETRUST_CLIENT_SECRET", secret=True,
       area="dsr",
       description="That client's secret"),
    _s("RECEIPTDB_ONETRUST_SUBTASK", default="ReceiptDB", show="value",
       area="dsr",
       description="The name of the subtask your request workflows add for ReceiptDB; only open subtasks with "
                   "exactly this name are taken"),
    _s("RECEIPTDB_ONETRUST_ERASURE_TYPES", show="value",
       area="dsr",
       description="Your OneTrust request types ReceiptDB erases for, comma-separated, compared without case (e.g. "
                   "`Delete My Data`); this or the access types is required"),
    _s("RECEIPTDB_ONETRUST_ACCESS_TYPES", show="value",
       area="dsr",
       description="Your OneTrust request types ReceiptDB exports the subject's records for, comma-separated"),
    _s("RECEIPTDB_ONETRUST_SUBJECT", default="person:{value}", show="value",
       area="dsr",
       description="The data-subject identifier for the request's email: a template with `{value}` once"),
    _s("RECEIPTDB_ONETRUST_POLL_SECONDS", "float", "300", minimum=10,
       area="dsr",
       description="How often one replica asks OneTrust for open subtasks (at least 10)"),
    # -- the model
    _s("RECEIPTDB_MODEL", default="anthropic:claude-opus-5-5", section=MODEL, show="value",
       area="model",
       description="`provider:model` (both images ship the Anthropic SDK; a sentence-transformers embedder needs a "
                   "custom image with the `live` extra). Providers: `anthropic` (the official SDK; "
                   "`ANTHROPIC_API_KEY`), `openai` (OpenAI, or any OpenAI-compatible endpoint: Azure OpenAI, vLLM, "
                   "LiteLLM, ...), `ollama` (a local Ollama; endpoint defaults to `http://127.0.0.1:11434/v1`), "
                   "`bedrock` (AWS Bedrock through the Converse API, any model, with the usual AWS credentials). "
                   "`receipt ask --model` overrides it"),
    _s("RECEIPTDB_MODEL_BASE_URL", section=MODEL, show="url",
       area="model", shown_default="OpenAI's",
       description="The OpenAI-compatible endpoint, e.g. `https://<resource>.openai.azure.com/openai/v1` or "
                   "`http://vllm:8000/v1` (`OPENAI_BASE_URL` is read too for an `openai:` model); for an `ollama:` "
                   "model, an Ollama elsewhere than this machine (its destination is then `ollama`, not `local`)"),
    _s("RECEIPTDB_MODEL_API_KEY", secret=True, section=MODEL,
       area="model",
       description="Its key (`OPENAI_API_KEY` is read too); local servers usually need none"),
    _s("RECEIPTDB_MODEL_REGION", section=MODEL, show="value",
       area="model", shown_default="`AWS_REGION`",
       description="The Bedrock region"),
    _s("RECEIPTDB_MEMORY_MODEL", section=MODEL, show="value",
       area="model",
       description="The model that extracts memories and decides updates for the `/v1/memory` endpoints, as "
                   "`provider:model` (the same endpoint, key and region settings apply). Unset, the memory endpoints "
                   "answer 501 and no model is called; `RECEIPTDB_EMBED_MODEL` is needed too"),  # the /v1/memory endpoints exist only when this names a model
    _s("RECEIPTDB_MEMORY_EMBED_MODEL", section=MODEL, show="value",
       area="model",
       description="An embedding model for memories only (the same forms as `RECEIPTDB_EMBED_MODEL`), when they "
                   "should be embedded differently from documents: their vectors go to that model's side index, "
                   "outside the documents' search index, and memory search reads it. Unset: memories use "
                   "`RECEIPTDB_EMBED_MODEL`."),  # memories' own embedding model, in a side index (default: the documents')
    # -- the MCP server
    _s("RECEIPTDB_MCP", "bool", "on", section=MCP,
       area="mcp",
       description="`off` removes the `/mcp` endpoint from the API (it exists whenever `RECEIPTDB_EMBED_MODEL` is "
                   "set)"),
    _s("RECEIPTDB_MCP_PRINCIPALS", "list", section=MCP, show="present",
       area="mcp",
       description="Who the agent searches as, e.g. `user:alice@acme.com,group:support`. Fixed by the operator: the "
                   "model can't widen it"),
    _s("RECEIPTDB_MCP_USER", default="agent", section=MCP, show="present",
       area="mcp",
       description="Recorded as the asker of answers (default `agent`)"),  # the asker of answers: can be a person (FN-1)
    _s("RECEIPTDB_MCP_ALLOW_ADMIN", **_BOOL_OFF, section=MCP,
       area="mcp",
       description="`1` also exposes the `retract_source` tool"),
    _s("RECEIPTDB_MCP_DESTINATION", section=MCP, show="value",
       area="mcp",
       description="Where the agent's results go, i.e. its model provider (e.g. `anthropic`): only content whose "
                   "`egress` labels allow it is returned, and answers record it"),
    # The lowest trust the MCP `search` tool returns: its `min_trust` argument can raise it, not lower it (FS-2, M5-02)
    _s("RECEIPTDB_MCP_MIN_TRUST", "enum", "untrusted", choices=("untrusted", "low", "medium", "verified"), section=MCP,
       area="mcp",
       description="The lowest trust the `search` tool returns (default `untrusted`: everything): `untrusted`, "
                   "`low`, `medium` or `verified`. The agent's own `min_trust` can raise it, not lower it, and "
                   "`record_answer` won't cite a passage below it, so an agent that acts on the world can be held to "
                   "`medium` passages and above"),
    # -- Enterprise
    _s("RECEIPTDB_LICENSE", secret=True, section=ENTERPRISE,
       area="server",
       description="Licence key. Without it, Enterprise installs but only Community features run"),
    _s("RECEIPTDB_SCIM_TOKEN", secret=True, section=ENTERPRISE,
       area="access",
       description="Bearer token your identity provider uses for SCIM provisioning at `/scim/v2`"),
    _s("RECEIPTDB_OIDC_ISSUER", section=ENTERPRISE, show="url",
       area="access",
       description="OIDC issuer URL (Okta, Entra ID, Keycloak, ...) to accept SSO tokens"),
    _s("RECEIPTDB_OIDC_CLIENT_ID", section=ENTERPRISE, show="present",
       area="access",
       description="OIDC client ID (for the explorer's sign-in and as the default audience)"),
    _s("RECEIPTDB_OIDC_AUDIENCE", section=ENTERPRISE, show="present",
       area="access",
       description="Accept access tokens for this audience instead of ID tokens"),  # the client ID more often than not (FN-1)
    _s("RECEIPTDB_OIDC_MATCH", "enum", "email", choices=("email", "sub", "oid"), section=ENTERPRISE,
       area="access",
       description="How tokens map to directory users: `email` (default; requires `email_verified`), `sub` or `oid` "
                   "(matched against SCIM `externalId`)"),
    _s("RECEIPTDB_OIDC_ADMIN_GROUPS", "list", section=ENTERPRISE, show="present",
       area="access",
       description="Comma-separated directory groups granted those scopes, by display name or as `id:<externalId>` "
                   "(with an authorization engine, `id:<object id>`). Everyone gets `read`. An `admin` of the "
                   "default directory is the deployment: it manages every tenant's keys, SCIM tokens and webhooks"),
    _s("RECEIPTDB_OIDC_WRITE_GROUPS", "list", section=ENTERPRISE, show="present",
       area="access", row="RECEIPTDB_OIDC_ADMIN_GROUPS"),
    _s("RECEIPTDB_OIDC_AUDIT_GROUPS", "list", section=ENTERPRISE, show="present",
       area="access", row="RECEIPTDB_OIDC_ADMIN_GROUPS"),
    _s("RECEIPTDB_OIDC_TENANT_CLAIM", section=ENTERPRISE, show="value",
       area="access",
       description="Optional: a token claim naming the tenant a user signs in to (`default` for the default schema's "
                   "directory). It only chooses among the directories that provision the user; when set, a token "
                   "without it is refused. Unset, a user provisioned in one directory signs in to it, and one in "
                   "several chooses with the `X-ReceiptDB-Tenant` header "
                   "([enterprise/identity.md](enterprise/identity.md#single-sign-on-oidc))"),
    _s("RECEIPTDB_UI_IDLE_TIMEOUT", "float", "1800", minimum=60, section=ENTERPRISE,
       area="server",
       description="Seconds the explorer keeps a signed-in tab's key without a click, a key press or a request "
                   "(default 1800, at least 60); then it forgets the key and asks again. The key is kept in that tab "
                   "only ([enterprise/explorer.md](enterprise/explorer.md))"),  # the explorer's (M3-13, FB-14)
    _s("RECEIPTDB_AUTHZ_ENGINE", "enum", choices=("spicedb", "openfga"), section=ENTERPRISE,
       area="authz",
       description="`spicedb` or `openfga`: users' groups come from that authorization engine instead of the SCIM "
                   "directory, which still says who the users are. Unset (the default), the directory's groups "
                   "([enterprise/identity.md](enterprise/identity.md#groups-from-spicedb-or-openfga))"),  # ADR-0025
    _s("RECEIPTDB_AUTHZ_URL", section=ENTERPRISE, show="url",
       area="authz",
       description="The engine's HTTP API: SpiceDB's REST gateway (`spicedb serve --http-enabled`, port 8443 by "
                   "default), OpenFGA's HTTP endpoint (port 8080)"),
    _s("RECEIPTDB_AUTHZ_TOKEN", secret=True, section=ENTERPRISE,
       area="authz",
       description="The bearer token the engine is called with: SpiceDB's preshared key, an OpenFGA API token. A "
                   "secret"),
    _s("RECEIPTDB_AUTHZ_STORE", section=ENTERPRISE, show="value",
       area="authz",
       description="OpenFGA's store ID (required) and authorization model ID (optional: the store's latest when "
                   "unset)"),
    _s("RECEIPTDB_AUTHZ_MODEL", section=ENTERPRISE, show="value",
       area="authz", row="RECEIPTDB_AUTHZ_STORE"),
    _s("RECEIPTDB_AUTHZ_USER_TYPE", default="user", section=ENTERPRISE, show="value",
       area="authz",
       description="The engine's object type for users (default `user`) and which of the directory's facts is their "
                   "ID there: `user_name` (default; an email lowercased) or `external_id` (the SCIM `externalId`, "
                   "the identity provider's ID for the user). A SpiceDB object ID holds only letters, digits and "
                   "`/_|-=+`, so neither an email nor a dotted name can be one: a user whose ID the engine can't "
                   "hold holds no groups (`no_id`)"),
    _s("RECEIPTDB_AUTHZ_USER_ID", "enum", "user_name", choices=("user_name", "external_id"), section=ENTERPRISE,
       area="authz", row="RECEIPTDB_AUTHZ_USER_TYPE"),
    _s("RECEIPTDB_AUTHZ_GROUP_TYPE", default="group", section=ENTERPRISE, show="value",
       area="authz",
       description="The object type whose objects are the user's groups (default `group`) and the relation or "
                   "permission the user holds on them (default `member`): SpiceDB's LookupResources, OpenFGA's "
                   "ListObjects"),
    _s("RECEIPTDB_AUTHZ_GROUP_RELATION", default="member", section=ENTERPRISE, show="value",
       area="authz", row="RECEIPTDB_AUTHZ_GROUP_TYPE"),
    _s("RECEIPTDB_AUTHZ_CACHE_SECONDS", "float", "10", minimum=0, section=ENTERPRISE,
       area="authz",
       description="How long a process keeps a user's groups (default 10; 0 asks on every request): the bound on how "
                   "long a removed membership keeps working"),
    _s("RECEIPTDB_AUTHZ_TIMEOUT_SECONDS", "float", "2", minimum=0.1, section=ENTERPRISE,
       area="authz",
       description="How long a request waits for the engine (default 2) before the user resolves to no groups"),
    # A document's readers from the engine (M4-06): an OpenFGA user list this long or longer is a sample (its users
    # are dropped, its groups kept); OpenFGA's own OPENFGA_LIST_USERS_MAX_RESULTS is 1000 by default.
    _s("RECEIPTDB_AUTHZ_LIST_LIMIT", "int", "1000", minimum=1, section=ENTERPRISE,
       area="authz",
       description="Default 1000, OpenFGA's own `OPENFGA_LIST_USERS_MAX_RESULTS`: a document's readers from the "
                   "engine at this many users or more keep only their groups, so raise both together "
                   "([enterprise/engine-readers.md](enterprise/engine-readers.md))"),
    # The engine watcher (M4-34, BZ-34): an OpenFGA ListObjects answer this long may be cut (OpenFGA's own
    # OPENFGA_LIST_OBJECTS_MAX_RESULTS, 1000 by default), so it owes a reconcile of its document type.
    _s("RECEIPTDB_AUTHZ_OBJECTS_LIMIT", "int", "1000", minimum=1, section=ENTERPRISE,
       area="authz",
       description="The engine watcher (`receipt-ee authz watch`): an OpenFGA ListObjects answer of this many "
                   "objects or more (default 1000, OpenFGA's own `OPENFGA_LIST_OBJECTS_MAX_RESULTS`) may be cut "
                   "short, so a change whose answer is that long owes a reconcile of its document type. Set it to "
                   "the server's value when you raise that. SpiceDB's answers are never cut "
                   "([enterprise/engine-readers.md](enterprise/engine-readers.md))"),
    _s("RECEIPTDB_SIGNING_KEY", "path", section=ENTERPRISE, show="value",
       area="audit",
       description="Path to the Ed25519 key that signs certificates and audit exports (`receipt-ee keygen`)"),
    _s("RECEIPTDB_SOURCE_LABELS", "path", section=ENTERPRISE, show="value",
       area="connectors",
       description="Path to the label map `receipt-ee sync` reads for Google Drive and SharePoint: what each "
                   "sensitivity label at the source means in ReceiptDB (readers, egress, `pii`, trust, licence). A "
                   "document carrying a label the map doesn't name is readable by nobody until it does. Unset, no "
                   "labels are read "
                   "([enterprise/connectors/sensitivity-labels.md](enterprise/connectors/sensitivity-labels.md)). "
                   "The API server applies its own copy to the live recheck at the source"),  # receipt-ee sync's label map (M3-23); the recheck's too
    # The live recheck at the source (M4-03, ADR-0031): each request's deadline (and each source request's timeout),
    # the source reads in flight per process, and how long a source's answer is kept.
    _s("RECEIPTDB_RECHECK_TIMEOUT", "float", "2", minimum=0.05, section=ENTERPRISE,
       area="connectors",
       description="The live recheck at the source: seconds a request waits for every source it rechecks, and each "
                   "source request's timeout (default 2). A source unanswered by then drops its records "
                   "([enterprise/live-recheck.md](enterprise/live-recheck.md))"),
    _s("RECEIPTDB_RECHECK_CONCURRENCY", "int", "32", minimum=1, section=ENTERPRISE,
       area="connectors",
       description="Default 32: the live recheck's document reads in flight per server process; past it, a request "
                   "answers 503 with `Retry-After` ([enterprise/live-recheck.md](enterprise/live-recheck.md), \"What "
                   "it costs\")"),
    _s("RECEIPTDB_RECHECK_CACHE_SECONDS", "float", "10", minimum=0, section=ENTERPRISE,
       area="connectors",
       description="How long a server process keeps a source's answer to a recheck (a document's readers, or that it "
                   "is gone) for every caller (default 10; 0 asks on every request): with "
                   "`RECEIPTDB_AUTHZ_CACHE_SECONDS`, the bound on a revocation at the source. No answer is never "
                   "kept"),
    _s("RECEIPTDB_CHAIN_INTERVAL", "float", "1", minimum=0.05, section=ENTERPRISE,
       area="audit",
       description="Seconds between the server's rounds appending new events to the tamper-evident event chain "
                   "(default 1). An event is tamper-evident once chained; `receiptdb_chain_lag_seconds` reports how "
                   "far behind the chain is ([enterprise/audit-log.md](enterprise/audit-log.md))"),  # audit_chain.Chainer (ADR-0009)
    _s("RECEIPTDB_MASTER_KEY_KMS_CIPHERTEXT", secret=True, section=ENTERPRISE,
       area="erasure",
       description="Crypto-shredding master key: base64 of a data key encrypted by AWS KMS, decrypted at startup "
                   "with `kms:Decrypt` (envelope encryption; `aws kms generate-data-key`). The plaintext never "
                   "leaves process memory"),
    _s("RECEIPTDB_MASTER_KEY_KMS_KEY_ID", section=ENTERPRISE, show="present",
       area="erasure",
       description="Optional: pins the KMS key the ciphertext must come from"),
    _s("RECEIPTDB_MASTER_KEY_GCP_KMS_CIPHERTEXT", secret=True, section=ENTERPRISE,
       area="erasure",
       description="The same with Google Cloud KMS: the ciphertext (`gcloud kms encrypt`) and the key's resource "
                   "name"),
    _s("RECEIPTDB_MASTER_KEY_GCP_KMS_KEY", section=ENTERPRISE, show="present",
       area="erasure", row="RECEIPTDB_MASTER_KEY_GCP_KMS_CIPHERTEXT"),
    _s("RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT", secret=True, section=ENTERPRISE,
       area="erasure",
       description="The same with an Azure Key Vault key: the wrapped key, the key's ID, and the wrapping algorithm "
                   "(`RSA-OAEP-256` by default)"),
    _s("RECEIPTDB_MASTER_KEY_AZURE_KEY_ID", section=ENTERPRISE, show="present",
       area="erasure", row="RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT"),
    _s("RECEIPTDB_MASTER_KEY_AZURE_ALGORITHM", default="RSA-OAEP-256", section=ENTERPRISE, show="value",
       area="erasure", row="RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT"),
    _s("RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT", secret=True, section=ENTERPRISE,
       area="erasure",
       description="The same with HashiCorp Vault's Transit engine: the ciphertext in Transit's own form, "
                   "`vault:v<n>:…` (`vault write -f transit/datakey/wrapped/<key> bits=256`), and the Transit key's "
                   "name. Needs `VAULT_ADDR` and an authentication method, below "
                   "([enterprise/key-management.md](enterprise/key-management.md#hashicorp-vault))"),  # Transit's vault:v<n>:… (ADR-0029)
    _s("RECEIPTDB_MASTER_KEY_VAULT_KEY", section=ENTERPRISE, show="present",
       area="erasure", row="RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT"),
    _s("RECEIPTDB_MASTER_KEY", secret=True, section=ENTERPRISE,
       area="erasure",
       description="The master key itself, base64 of 32 bytes: from a mounted file as `RECEIPTDB_MASTER_KEY_FILE`, "
                   "or inline (development only). The sources are tried in this table's order, and the first one set "
                   "is used; one that fails stops the start"),  # RECEIPTDB_MASTER_KEY_FILE by the _FILE rule
    _s("RECEIPTDB_MASTER_KEY_STARTUP_SECONDS", "float", "30", minimum=0, section=ENTERPRISE,
       area="erasure",
       description="Default 30: how long a start waits for the master key from AWS KMS, Google Cloud KMS, Azure Key "
                   "Vault or Vault ([enterprise/crypto-shredding.md](enterprise/crypto-shredding.md))"),  # BN-1: every remote source
    _s("RECEIPTDB_VAULT_TRANSIT_MOUNT", default="transit", section=ENTERPRISE, show="value",
       area="vault",
       description="Where Transit is mounted (default `transit`)"),
    _s("RECEIPTDB_VAULT_AUTH", "enum", "token", choices=("token", "kubernetes", "approle", "agent"), section=ENTERPRISE,
       area="vault",
       description="How the Transit call authenticates (default `token`): `agent` (no credential: `VAULT_ADDR` is "
                   "Vault Agent's listener, which adds its own token; the pod holds no Vault credential), "
                   "`kubernetes` (logs in with the pod's service account), `approle`, or `token` (`VAULT_TOKEN`, or "
                   "`VAULT_TOKEN_FILE`, e.g. the Agent's token sink). A login's token is revoked after the one call"),
    _s("RECEIPTDB_VAULT_AUTH_MOUNT", section=ENTERPRISE, show="value",
       area="vault",
       description="Where the login method is mounted (default its name: `auth/kubernetes`, `auth/approle`)"),  # default: the method's name
    _s("RECEIPTDB_VAULT_ROLE", section=ENTERPRISE, show="value",
       area="vault",
       description="The Vault role `kubernetes` logs in as"),
    _s("RECEIPTDB_VAULT_JWT_FILE", "path", "/var/run/secrets/kubernetes.io/serviceaccount/token", section=ENTERPRISE, show="value",
       area="vault",
       description="The service account token `kubernetes` logs in with (default "
                   "`/var/run/secrets/kubernetes.io/serviceaccount/token`)"),
    _s("RECEIPTDB_VAULT_ROLE_ID", section=ENTERPRISE, show="present",
       area="vault",
       description="AppRole's role ID and secret ID (a secret: `RECEIPTDB_VAULT_SECRET_ID_FILE`). The secret ID is "
                   "used at every start, so the role must allow reuse "
                   "([enterprise/key-management.md](enterprise/key-management.md#hashicorp-vault))"),
    _s("RECEIPTDB_VAULT_SECRET_ID", secret=True, section=ENTERPRISE,
       area="vault", row="RECEIPTDB_VAULT_ROLE_ID"),
    _s("RECEIPTDB_SEAL_VECTORS", **_BOOL_OFF, section=ENTERPRISE,
       area="erasure",
       description="`on`: vectors about data subjects are kept durably only sealed, and the searchable copy is "
                   "unlogged, rebuilt after a crash, failover or restore (see "
                   "[enterprise/crypto-shredding.md](enterprise/crypto-shredding.md)). One-way. Default off"),
    _s("RECEIPTDB_KEYSTORE_DSN", "dsn", secret=True, section=ENTERPRISE,
       area="erasure",
       description="A separate PostgreSQL instance for crypto-shredding's subject keys (not just another database on "
                   "the ledger's instance), so the ledger's backups hold no keys (recommended; see "
                   "[ops/backup-restore.md](ops/backup-restore.md#backups-and-erasure))"),
    _s("RECEIPTDB_CONTROL_SCHEMA", "identifier", "receipt_control", section=ENTERPRISE,
       area="database",
       description="Schema for tenants, API keys, SCIM tokens, quotas and usage (default `receipt_control`). Set it "
                   "before the first start; changing it later starts an empty control plane"),
    _s("RECEIPTDB_TENANT_SCHEMA_PREFIX", "identifier", "t_", section=ENTERPRISE,
       area="database",
       description="Default `t_`, so tenant `acme` is `t_acme`: the prefix of each tenant's schema, for tenants "
                   "created afterwards "
                   "([enterprise/tenants.md](enterprise/tenants.md#a-tenants-schema-past-63-bytes), [ending a "
                   "tenant](enterprise/tenants.md#ending-a-tenant))"),
    # -- other services' variables that ReceiptDB reads (their own meaning; listed so `check` shows them)
    _s("ANTHROPIC_API_KEY", secret=True, section=SERVICES,
       area="model",
       description="Needed when a configured model is `anthropic:` (the default for `RECEIPTDB_MODEL`): `receipt "
                   "ask`, model grounding, the model injection scanner, and the memory endpoints when "
                   "`RECEIPTDB_MEMORY_MODEL` names an Anthropic model"),
    _s("OPENAI_API_KEY", secret=True, section=SERVICES,
       area="model",
       description="The key of an `openai:` model's endpoint when `RECEIPTDB_MODEL_API_KEY` is unset; an `openai:` "
                   "embedder's too, after `RECEIPTDB_EMBED_API_KEY` and then `RECEIPTDB_MODEL_API_KEY`. Never an "
                   "`ollama:` model's or embedder's"),
    _s("OPENAI_BASE_URL", section=SERVICES, show="url",
       area="model",
       description="An `openai:` model's endpoint when `RECEIPTDB_MODEL_BASE_URL` is unset; an `openai:` embedder's "
                   "too, after `RECEIPTDB_EMBED_BASE_URL` and then `RECEIPTDB_MODEL_BASE_URL`. Never an `ollama:` "
                   "model's or embedder's: theirs is Ollama's own, `http://127.0.0.1:11434/v1`, unless a `RECEIPTDB_` "
                   "setting names another"),
    _s("AWS_REGION", section=SERVICES, show="value",
       area="model",
       description="The Bedrock region when `RECEIPTDB_MODEL_REGION` is unset, the AWS KMS master key's region "
                   "(Enterprise), and the `s3` connector's (default `us-east-1`)"),
    _s("OTEL_SERVICE_NAME", default="receiptdb", section=SERVICES, show="value",
       area="observability",
       description="The OpenTelemetry SDK's own variables that ReceiptDB reads itself when `RECEIPTDB_TRACING` is "
                   "on: the service name and the exporter's protocol (`http/protobuf`, or `grpc`). The SDK's other "
                   "`OTEL_*` variables configure the exporter ([ops/monitoring.md](ops/monitoring.md#tracing))"),
    _s("OTEL_EXPORTER_OTLP_PROTOCOL", default="http/protobuf", section=SERVICES, show="value",
       area="observability", row="OTEL_SERVICE_NAME"),
    _s("GOOGLE_ACCESS_TOKEN", secret=True, section=SERVICES,
       area="connectors", edition=ENTERPRISE,
       description="Credentials for `receipt-ee sync` with the Drive, SharePoint, Slack and Confluence connectors, "
                   "and, on the API server, for the live recheck at the source of the connector types it rechecks "
                   "(read-only; one per type; never chosen by a database row). `GOOGLE_ACCESS_TOKEN` is the `gcs` "
                   "connector's too (`devstorage.read_only`, and `pubsub` with `--events`)"),
    _s("GRAPH_ACCESS_TOKEN", secret=True, section=SERVICES,
       area="connectors", edition=ENTERPRISE, row="GOOGLE_ACCESS_TOKEN"),
    _s("SHAREPOINT_ACCESS_TOKEN", secret=True, section=SERVICES,
       area="connectors", edition=ENTERPRISE,
       description="The SharePoint connector's second token, for SharePoint's own audience "
                   "(`https://<tenant>.sharepoint.com/.default`, the SharePoint API's `Sites.Read.All` or "
                   "`Sites.Selected`): it reads each site group's members at every pass, so a document granted to a "
                   "team site's Members is read by them. App-only, it must be minted with a certificate credential "
                   "(SharePoint refuses a client secret's for its audience). Sync only: the live recheck stays on "
                   "`GRAPH_ACCESS_TOKEN`. Without it, site groups match nobody and the sync warns once "
                   "([enterprise/connectors/sharepoint.md](enterprise/connectors/sharepoint.md#sharepoints-site-groups))"),  # SharePoint's audience: site groups' members (M4-38)
    _s("SLACK_BOT_TOKEN", secret=True, section=SERVICES,
       area="connectors", edition=ENTERPRISE, row="GOOGLE_ACCESS_TOKEN"),
    _s("CONFLUENCE_URL", section=SERVICES, show="url",
       area="connectors", edition=ENTERPRISE, row="GOOGLE_ACCESS_TOKEN"),
    _s("CONFLUENCE_EMAIL", section=SERVICES, show="present",
       area="connectors", edition=ENTERPRISE, row="GOOGLE_ACCESS_TOKEN"),
    _s("CONFLUENCE_API_TOKEN", secret=True, section=SERVICES,
       area="connectors", edition=ENTERPRISE, row="GOOGLE_ACCESS_TOKEN"),
    _s("AWS_ACCESS_KEY_ID", secret=True, section=SERVICES,
       area="connectors", edition=ENTERPRISE,
       description="The `s3` connector's credentials (`s3:ListBucket` and `s3:GetObject` on the bucket; "
                   "`sqs:ReceiveMessage` and `sqs:DeleteMessage` on its queue), with `AWS_REGION` (default "
                   "`us-east-1`); `AWS_SESSION_TOKEN` for temporary ones. All three are secrets, the key ID included "
                   "(STS and IRSA rotate it with the secret), read at every request, so a pair rotated in their "
                   "`_FILE`s reaches the next one "
                   "([enterprise/connectors/object-storage.md](enterprise/connectors/object-storage.md))"),  # rotated with the secret: its _FILE is read again (BZ-8)
    _s("AWS_SECRET_ACCESS_KEY", secret=True, section=SERVICES,
       area="connectors", edition=ENTERPRISE, row="AWS_ACCESS_KEY_ID"),
    _s("AWS_SESSION_TOKEN", secret=True, section=SERVICES,
       area="connectors", edition=ENTERPRISE, row="AWS_ACCESS_KEY_ID"),
    _s("AZURE_STORAGE_ACCESS_TOKEN", secret=True, section=SERVICES,
       area="connectors", edition=ENTERPRISE,
       description="The `azure-blob` connector's credential, exactly one: an Entra token for "
                   "`https://storage.azure.com/` (Storage Blob Data Reader; Storage Queue Data Message Processor "
                   "with `--events`), a SAS token, or the account key (Shared Key: every right on the account, the "
                   "last choice)"),
    _s("AZURE_STORAGE_SAS_TOKEN", secret=True, section=SERVICES,
       area="connectors", edition=ENTERPRISE, row="AZURE_STORAGE_ACCESS_TOKEN"),
    _s("AZURE_STORAGE_KEY", secret=True, section=SERVICES,
       area="connectors", edition=ENTERPRISE, row="AZURE_STORAGE_ACCESS_TOKEN"),
    _s("VAULT_ADDR", section=SERVICES, show="url",
       area="vault", edition=ENTERPRISE,
       description="Vault's own variables, read as Vault's tools read them: the address, the namespace (Vault "
                   "Enterprise and HCP), a CA bundle for a private CA, the token. TLS is always verified: "
                   "`VAULT_SKIP_VERIFY` is not read"),
    _s("VAULT_NAMESPACE", section=SERVICES, show="value",
       area="vault", edition=ENTERPRISE, row="VAULT_ADDR"),
    _s("VAULT_CACERT", "path", section=SERVICES, show="value",
       area="vault", edition=ENTERPRISE, row="VAULT_ADDR"),
    _s("VAULT_TOKEN", secret=True, section=SERVICES,
       area="vault", edition=ENTERPRISE, row="VAULT_ADDR"),
    # -- development only
    _s("RECEIPTDB_EE_PUBLIC_KEY", section=DEVELOPMENT, show="present",
       area="development", edition=ENTERPRISE,
       description="Replaces the licence verification key in a development build of Enterprise (one without a "
                   "production key embedded), so a locally generated licence verifies; a production build ignores it"),
]}

MASTER_KEY_SOURCES = ("RECEIPTDB_MASTER_KEY_KMS_CIPHERTEXT", "RECEIPTDB_MASTER_KEY_GCP_KMS_CIPHERTEXT",
                      "RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT", "RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT",
                      "RECEIPTDB_MASTER_KEY")

FILE_SUFFIX = "_FILE"
# The quick-start kit's own variables: Docker Compose reads them (the image, its version, the host ports) and the server
# never does, but the kit's .env holds them beside the settings and `env_file` passes them in, so `check` leaves them
# alone (G-37: a fresh kit's `receipt config check` warned "a typo?" on the two setup.sh writes).
KIT_VARIABLES = frozenset({"RECEIPTDB_IMAGE", "RECEIPTDB_VERSION", "RECEIPTDB_PORT", "RECEIPTDB_PG_PORT"})
Dsn = str | Callable[[], str]  # psycopg_pool's ConninfoParam: a connection string, or a function returning one


def _set(env, name: str) -> str | None:
    value = env.get(name)
    return None if value is None or value.strip() == "" else value


def file_of(name: str, env=None) -> str | None:
    """The path in `NAME_FILE` when `name` is a secret setting and it is set, else None."""
    setting = SETTINGS.get(name)
    if setting is None or not setting.secret:
        return None
    return _set(os.environ if env is None else env, name + FILE_SUFFIX)


def raw(name: str, env=None) -> str | None:
    """The variable's value as set, or from the file `NAME_FILE` names (secret settings), or None when unset or
    empty. Raises ConfigError when both are set or the file can't be read."""
    env = os.environ if env is None else env
    value = _set(env, name)
    path = file_of(name, env)
    if path is None:
        return value
    if value is not None:
        raise ConfigError(name, None, "", f"{name} and {name}{FILE_SUFFIX} are both set: keep one")
    try:
        with open(path) as f:
            contents = f.read()
    except OSError as e:
        raise ConfigError(name, None, "", f"{name}{FILE_SUFFIX} names a file that can't be read: {e.strerror}: "
                                          f"{path}") from None
    contents = contents.removesuffix("\n").removesuffix("\r")
    return None if contents.strip() == "" else contents


def is_set(name: str, env=None) -> bool:
    return raw(name, env) is not None


def default(name: str):
    """The registered default, parsed: None when there is none, except a list, which is empty."""
    setting = SETTINGS[name]
    if setting.default is None:
        return () if setting.kind == "list" else None
    return setting.parse(setting.default)


def get(name: str, env=None):
    """The setting's value from the environment, parsed against the registry, or its default."""
    setting = SETTINGS[name]
    value = raw(name, env)
    if value is None:
        return default(name)
    return setting.parse(value)


def secret(name: str, env=None) -> str | Callable[[], str] | None:
    """A secret setting as its user goes on reading it: a function that reads the file at each call when the setting
    is file-backed (a password or token rotated in the file reaches the next use, ADR-0029), else the value."""
    if file_of(name, env) is None:
        return get(name, env)
    get(name, env)  # both set, or the file unreadable: say so now, not at the first use
    return lambda: get(name, env)


def conninfo(name: str, env=None) -> Dsn | None:
    """A DSN setting as a connection goes on reading it (`secret`): a password Vault rotates reaches the next
    connection."""
    return secret(name, env)


def resolve(dsn: Dsn | None) -> str | None:
    """The connection string a DSN means now."""
    return dsn() if callable(dsn) else dsn


# A key-value password as libpq reads it (GB-18): a quoted value runs to the closing quote, `\'` and `\\` inside it
# escaped; an unquoted one runs to whitespace, `\ ` escaped; a quote left open runs to the end of the string.
_DSN_PASSWORD = re.compile(r"""(password\s*=\s*)('(?:[^'\\]|\\.)*'|'.*|(?:\\.|\\$|[^\s\\])+)""", re.DOTALL)


def redact_dsn(dsn: str) -> str:
    """A DSN with its password replaced, in URL form (`user:***@host`, and a `password=` parameter) or key-value form
    (`password=***`), the whole password whatever escapes it carries."""
    dsn = re.sub(r"(//[^/@:]*):[^/]*@", r"\1:***@", dsn)
    return _DSN_PASSWORD.sub(r"\1***", dsn)


OPEN_KINDS = ("str", "list", "path")  # what can carry a secret or a name: each non-secret row says `show=`
SHOW_CLASSES = ("value", "url", "present")
URL_SCHEMES = ("http", "https", "tcp", "tls", "udp")  # the syslog forms too; anything else is shown as `present`


def show_class(setting: Setting) -> str:
    """What the support bundle shows of a setting (ADR-0034, decision 90): a secret is `present` whatever its row says,
    a DSN `present` by its kind (it carries the password; FN-3), another closed kind `value` unless its row says
    otherwise. An open kind's row without a class is an error of the registry, which `tests/test_config.py` fails on;
    here it is `present`, the class that shows least."""
    if setting.secret or setting.kind == "dsn":
        return "present"
    if setting.show is not None:
        return setting.show
    return "present" if setting.kind in OPEN_KINDS else "value"


def url_shape(value: str) -> dict | None:
    """A URL's scheme, host and port, and of the rest only the path's number of segments and whether a query and a
    fragment are there: a receiver's credential rides in the user part, the query or the path (Slack's, Teams' and
    Discord's webhooks). None when the scheme isn't one of URL_SCHEMES or no host parsed (`user:pass@host:8088/x`
    parses as scheme `user`, its password the path; FM-2), which is then shown as `present`."""
    from urllib.parse import urlsplit
    try:
        parts = urlsplit(value.strip())
        host, port = parts.hostname, parts.port
    except ValueError:  # an unbalanced bracket, a port that isn't a number
        return None
    if parts.scheme.lower() not in URL_SCHEMES or not host:
        return None
    return {"scheme": parts.scheme.lower(), "host": f"[{host}]" if ":" in host else host, "port": port,
            "path_segments": len([s for s in parts.path.split("/") if s]), "query": bool(parts.query),
            "fragment": bool(parts.fragment)}


def cut_url(value: str) -> str:
    """How `check` prints a `url` setting (decided point 4): `url_shape` as text, `https://splunk:8088/…(2)?…`; a value
    that isn't such a URL as `set (not shown: …)`."""
    shape = url_shape(value)
    if shape is None:
        return "set (not shown: not an http, https, tcp, tls or udp URL with a host)"
    out = f"{shape['scheme']}://{shape['host']}" + (f":{shape['port']}" if shape["port"] is not None else "")
    if shape["path_segments"]:
        out += f"/…({shape['path_segments']} segments)"
    return out + ("?…" if shape["query"] else "") + ("#…" if shape["fragment"] else "")


def described(setting: Setting, env=None) -> dict:
    """A setting as the support bundle shows it, by its class (`show_class`), with where its value came from
    (`environment`, `file` for NAME_FILE, `default`). `present` says only whether it is set and whether the value ends
    in whitespace (the _FILE form's common fault), never its length; a non-secret list its item count. A `url` value
    that isn't one (`url_shape` None) is shown as `present`. A value that doesn't parse is `valid: false`, never the
    value nor the parser's message, which quotes it."""
    env = os.environ if env is None else env
    cls = show_class(setting)
    try:
        value = raw(setting.name, env)
    except ConfigError:  # both forms set, or the file unreadable
        return {"class": cls, "source": "file", "set": True, "valid": False}
    source = "default" if value is None else "file" if file_of(setting.name, env) is not None else "environment"
    shape = None
    if cls != "present":
        try:
            parsed = default(setting.name) if value is None else setting.parse(value)
        except ConfigError:
            return {"class": cls, "source": source, "set": True, "valid": False}
        if cls == "value":
            return {"class": cls, "source": source, "value": list(parsed) if isinstance(parsed, tuple) else parsed}
        if parsed is None:
            return {"class": cls, "source": source, "set": False}
        shape = url_shape(parsed)
        if shape is not None:
            return {"class": cls, "source": source, "set": True, **shape}
    out: dict = {"class": "present", "source": source, "set": value is not None}
    if value is not None:
        out["trailing_whitespace"] = value != value.rstrip()
        if setting.kind == "list" and not setting.secret:
            out["items"] = len([i for i in value.split(",") if i.strip()])
    return out


def shown(setting: Setting, value) -> str:
    """How `check` prints a value: secrets redacted (DSNs keep everything but the password), a `url` setting cut to
    its scheme, host and port (`cut_url`, decided point 4 of ADR-0034)."""
    if setting.kind == "dsn":
        return redact_dsn(str(value))
    if setting.secret:
        return "set (redacted)"
    if show_class(setting) == "url" and isinstance(value, str):
        return cut_url(value)
    if isinstance(value, bool):
        return "on" if value else "off"
    if isinstance(value, tuple):
        return ",".join(value)
    if isinstance(value, float):
        return f"{value:g}"
    return str(value)


@dataclass
class Row:
    name: str
    section: str
    value: str          # as printed
    source: str         # "set", "default" or "unset"
    error: str | None = None


@dataclass
class Report:
    rows: list[Row] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors

    def as_dict(self) -> dict:
        return {"ok": self.ok, "settings": {r.name: {"value": r.value, "source": r.source, **({"error": r.error} if r.error else {})}
                                             for r in self.rows},
                "errors": list(self.errors), "warnings": list(self.warnings)}


PII_SETTINGS = ("RECEIPTDB_PII_URL", "RECEIPTDB_PII_ALLOW_FILE", "RECEIPTDB_PII_DENY_FILE", "RECEIPTDB_PII_PROMOTE",
                "RECEIPTDB_PII_EXEMPT")


def _given(name: str, env) -> bool:
    """`name` is set in `env` (its file form unreadable counts as set: the row says so)."""
    try:
        return is_set(name, env)
    except ConfigError:
        return True


def _check_pii(v: dict, scan, report: "Report", env=None) -> None:
    """RECEIPTDB_SCAN=pii's settings (ADR-0032), without starting the analyzer: the thresholds, the lists, the extra or
    the service, its entity types, and the order (a scanner that can flag before the detector holds a source unanalysed)."""
    if "pii" not in scan:
        for name in PII_SETTINGS:
            if v[name]:
                report.warnings.append(f"{name} has no effect without pii in RECEIPTDB_SCAN")
        return
    from . import pii
    if (v["RECEIPTDB_PII_THRESHOLD"] or 0) > 1:
        report.errors.append("RECEIPTDB_PII_THRESHOLD is a probability: at most 1")
    try:
        pii.parse_thresholds(v["RECEIPTDB_PII_THRESHOLDS"] or ())
    except ValueError as e:
        report.errors.append(f"RECEIPTDB_PII_THRESHOLDS: {e}")
    deny: dict = {}
    for name, read in (("RECEIPTDB_PII_ALLOW_FILE", pii.read_allow), ("RECEIPTDB_PII_DENY_FILE", pii.read_deny)):
        if v[name]:
            try:
                got = read(v[name])
                deny = got if name == "RECEIPTDB_PII_DENY_FILE" else deny
            except pii.ListError as e:
                report.errors.append(f"{name}: {e}")
    flags_first = [k for k in scan[:scan.index("pii")] if k != "off"]
    if flags_first:
        report.warnings.append(f"RECEIPTDB_SCAN runs {', '.join(flags_first)} before pii: a source "
                               f"{'it flags' if len(flags_first) == 1 else 'they flag'} is held before it is analysed "
                               "for personal data; put pii first")
    entities = {e.upper() for e in v["RECEIPTDB_PII_ENTITIES"] or ()} - set(deny)
    if v["RECEIPTDB_PII_ENGINE"] == "patterns":  # in the process, no extra: neither the service nor Presidio is asked
        from . import pii_patterns
        for name in ("RECEIPTDB_PII_URL", "RECEIPTDB_PII_MODEL", "RECEIPTDB_PII_DESTINATION", "RECEIPTDB_PII_LANGUAGE"):
            if _given(name, env):
                report.warnings.append(f"{name} has no effect with RECEIPTDB_PII_ENGINE=patterns")
        if _given("RECEIPTDB_PII_ENTITIES", env) and (unknown := entities - set(pii_patterns.SUPPORTED_ENTITIES)):
            report.errors.append(pii_patterns.no_recogniser(unknown))
        return
    url = v["RECEIPTDB_PII_URL"]
    if url:
        try:
            import httpx

            from .outbound import call  # GB-16
            with httpx.Client(timeout=v["RECEIPTDB_SCAN_TIMEOUT"] or 10) as client:
                r = call(client, "GET", url.rstrip("/") + "/supportedentities",
                         params={"language": v["RECEIPTDB_PII_LANGUAGE"]})
            r.raise_for_status()
            if unknown := entities - set(r.json() or []):
                report.errors.append(f"RECEIPTDB_PII_ENTITIES: the analyzer has no recogniser for {', '.join(sorted(unknown))}")
        except Exception as e:  # noqa: BLE001 - whatever stops it answering is the finding
            report.errors.append(f"RECEIPTDB_PII_URL: {cut_url(url)} doesn't answer "  # cut, as the row is
                                 f"({type(e).__name__}: {str(e).replace(url.rstrip('/'), cut_url(url))})")
        return
    from importlib.util import find_spec  # not imported: spaCy takes seconds to load
    if find_spec("presidio_analyzer") is None:
        report.errors.append("RECEIPTDB_SCAN=pii without RECEIPTDB_PII_URL needs Presidio in this process: pip install "
                             "'receiptdb[pii]' and a spaCy model, or set RECEIPTDB_PII_URL to an analyzer service")
    elif find_spec(v["RECEIPTDB_PII_MODEL"]) is None:
        report.errors.append(f"RECEIPTDB_PII_MODEL: the spaCy model {v['RECEIPTDB_PII_MODEL']} isn't installed "
                             f"(python -m spacy download {v['RECEIPTDB_PII_MODEL']})")
    elif unknown := entities - _PRESIDIO_DEFAULT_ENTITIES:
        report.warnings.append(f"RECEIPTDB_PII_ENTITIES: {', '.join(sorted(unknown))} isn't among Presidio's default "
                               "recognisers; the start checks it against the installed registry")


# Presidio 2.2's default registry in English (checked against the service's /supportedentities, 2026-10-09), and
# UK_NINO, disabled there, which ReceiptDB enables in the process when the entity list names it (M6-30). In the
# process only: the service branch asks /supportedentities, where UK_NINO needs the service's own registry.
_PRESIDIO_DEFAULT_ENTITIES = frozenset({
    "CREDIT_CARD", "CRYPTO", "DATE_TIME", "EMAIL_ADDRESS", "IBAN_CODE", "IP_ADDRESS", "LOCATION", "MAC_ADDRESS",
    "MEDICAL_LICENSE", "NRP", "PERSON", "PHONE_NUMBER", "UK_NHS", "UK_NINO", "URL", "US_BANK_NUMBER",
    "US_DRIVER_LICENSE", "US_ITIN", "US_PASSPORT", "US_SSN"})


def check(env=None, enterprise: bool | None = None) -> Report:
    """Parse every registered setting from `env` (the process environment by default), and check the
    combinations: what a value needs from another, what only warns, and RECEIPTDB_* names nobody reads.
    `enterprise` says whether ReceiptDB Enterprise is installed (detected when None); without it the
    Enterprise settings are listed but their combinations aren't checked."""
    env = os.environ if env is None else env
    if enterprise is None:
        try:
            import receiptdb_ee  # noqa: F401
            enterprise = True
        except ImportError:
            enterprise = False
    report = Report()
    values: dict[str, object] = {}
    invalid: set[str] = set()  # the settings that didn't parse, whose own error is enough
    for setting in SETTINGS.values():
        try:
            value = raw(setting.name, env)
        except ConfigError as e:
            values[setting.name] = None
            invalid.add(setting.name)
            report.rows.append(Row(setting.name, setting.section, "invalid", "file", str(e)))
            report.errors.append(str(e))
            continue
        from_file = file_of(setting.name, env) is not None
        if value is None:
            values[setting.name] = default(setting.name)
            source = "unset" if setting.default is None else "default"
            printed = "" if setting.default is None else shown(setting, values[setting.name])
            report.rows.append(Row(setting.name, setting.section, printed, source))
            continue
        try:
            values[setting.name] = setting.parse(value)
        except ConfigError as e:
            values[setting.name] = None
            invalid.add(setting.name)
            msg = f"{setting.name}{FILE_SUFFIX}: the file's contents don't parse ({e.args[0].split(': expected ')[-1]} " \
                  "expected)" if from_file else str(e)  # never the file's contents
            report.rows.append(Row(setting.name, setting.section, "invalid", "file" if from_file else "set", msg))
            report.errors.append(msg)
            continue
        report.rows.append(Row(setting.name, setting.section, shown(setting, values[setting.name]),
                               "file" if from_file else "set"))
        if setting.kind == "path" and not os.path.exists(values[setting.name]):
            msg = f"{setting.name} names a file that doesn't exist: {values[setting.name]}"
            report.errors.append(msg)
            report.rows[-1].error = msg
        if setting.kind == "dsn":
            try:
                from psycopg.conninfo import conninfo_to_dict
                conninfo_to_dict(values[setting.name])
            except Exception as e:  # psycopg's ProgrammingError; the message names what's wrong, never the value
                msg = f"{setting.name} is not a PostgreSQL connection string: {str(e).strip()}"
                report.errors.append(msg)
                report.rows[-1].error = msg
                report.rows[-1].value = "invalid"  # a malformed DSN can't be redacted, so it isn't shown

    v = values
    for name in env:  # a misspelt RECEIPTDB_* variable would silently mean its default
        base = name.removesuffix(FILE_SUFFIX)
        if name.endswith(FILE_SUFFIX) and base in SETTINGS and name not in SETTINGS:
            # Any registered setting's, other services' included (AWS_REGION_FILE): read only for a secret (BZ-8)
            if not SETTINGS[base].secret:
                report.warnings.append(f"{name} is not read: only secret settings have a {FILE_SUFFIX} form, and "
                                       f"{base} isn't one")
            continue
        if (name.startswith("RECEIPTDB_") and name not in SETTINGS and name not in KIT_VARIABLES
                and not name.startswith("RECEIPTDB_TEST_")):
            report.warnings.append(f"{name} is not a ReceiptDB setting (a typo?); docs/configuration.md lists them")

    if v["RECEIPTDB_POOLER"] == "transaction" and not v["RECEIPTDB_DIRECT_DSN"]:
        report.errors.append("RECEIPTDB_POOLER=transaction needs RECEIPTDB_DIRECT_DSN: a connection that bypasses "
                             "the pooler, for the schema setup, webhook delivery, index builds and vector rebuilds")
    if v["RECEIPTDB_WEBHOOK_URL"] and not v["RECEIPTDB_WEBHOOK_SECRET"]:
        report.errors.append("RECEIPTDB_WEBHOOK_URL needs RECEIPTDB_WEBHOOK_SECRET: the signing secret, whsec_ and base64 "
                             "(`receipt webhook secret` prints one)")
    for name in ("RECEIPTDB_WEBHOOK_SECRET", "RECEIPTDB_WEBHOOK_SECRET_PREVIOUS"):
        if v[name]:
            from .webhooks import secret_key
            try:
                secret_key(v[name])
            except ValueError as e:
                report.errors.append(f"{name}: {e}")
    if v["RECEIPTDB_WEBHOOK_SECRET_PREVIOUS"] and not v["RECEIPTDB_WEBHOOK_SECRET"]:
        report.errors.append("RECEIPTDB_WEBHOOK_SECRET_PREVIOUS is set but RECEIPTDB_WEBHOOK_SECRET is not: the previous "
                             "secret only signs beside the current one")
    if v["RECEIPTDB_WEBHOOK_OPS"]:
        from .ledger import LIFECYCLE_OPS
        unknown = [op for op in v["RECEIPTDB_WEBHOOK_OPS"] if op not in LIFECYCLE_OPS]
        if unknown:
            report.errors.append(f"RECEIPTDB_WEBHOOK_OPS names operations the change feed doesn't have: "
                                 f"{', '.join(unknown)} (it has {', '.join(LIFECYCLE_OPS)})")
    from .siem import config_errors
    report.errors.extend(config_errors(v))
    from .dsr import config_errors as dsr_errors
    report.errors.extend(dsr_errors(v))
    from .onetrust import config_errors as onetrust_errors
    report.errors.extend(onetrust_errors(v))
    from .answer_spans import config_errors as span_errors
    report.errors.extend(span_errors(v))
    from .openlineage import config_errors as lineage_errors
    report.errors.extend(lineage_errors(v))
    if v["RECEIPTDB_SUBJECT_SECRET_PREVIOUS"] and not v["RECEIPTDB_SUBJECT_SECRET"]:
        report.errors.append("RECEIPTDB_SUBJECT_SECRET_PREVIOUS is set but RECEIPTDB_SUBJECT_SECRET is not: the "
                             "earlier secrets only matter next to the current one")
    if v["RECEIPTDB_MODEL"]:
        try:
            from .llm import ModelError, parse_spec
            parse_spec(v["RECEIPTDB_MODEL"])
        except ModelError as e:
            report.errors.append(f"RECEIPTDB_MODEL: {e}")
    if v["RECEIPTDB_GROUNDING_MODEL"]:
        try:
            from .llm import ModelError, parse_spec
            parse_spec(v["RECEIPTDB_GROUNDING_MODEL"])
        except ModelError as e:
            report.errors.append(f"RECEIPTDB_GROUNDING_MODEL: {e}")
    if v["RECEIPTDB_MEMORY_MODEL"]:
        try:
            from .llm import ModelError, parse_spec
            parse_spec(v["RECEIPTDB_MEMORY_MODEL"])
        except ModelError as e:
            report.errors.append(f"RECEIPTDB_MEMORY_MODEL: {e}")
        if not v["RECEIPTDB_EMBED_MODEL"]:
            report.errors.append("RECEIPTDB_MEMORY_MODEL needs an embedder for the memory endpoints: RECEIPTDB_EMBED_MODEL")
    if v["RECEIPTDB_GROUNDING"] == "model" and not v["RECEIPTDB_GROUNDING_MODEL"] and not v["RECEIPTDB_MODEL"]:
        report.errors.append("RECEIPTDB_GROUNDING=model needs a model: RECEIPTDB_MODEL or RECEIPTDB_GROUNDING_MODEL")
    if v["RECEIPTDB_MCP_ALLOW_ADMIN"] and not v["RECEIPTDB_EMBED_MODEL"]:
        report.warnings.append("RECEIPTDB_MCP_ALLOW_ADMIN is set but the MCP server needs RECEIPTDB_EMBED_MODEL to run")
    if not v["RECEIPTDB_API_KEY"]:
        report.warnings.append("RECEIPTDB_API_KEY is not set: the API is unauthenticated, and `receipt serve` refuses "
                               "to listen beyond localhost unless Enterprise scoped keys or SSO are set up")
    from .apikeys import key_rules, limit_rules, metrics_rule
    errors, warnings = key_rules(v, invalid=invalid)
    warnings += limit_rules(v)
    report.errors.extend(errors)
    report.warnings.extend(warnings)
    # Enterprise's authenticators make the API authenticated without a key; `config check` sees them by their settings
    authenticated = bool(v["RECEIPTDB_API_KEY"]) or bool(enterprise and v.get("RECEIPTDB_LICENSE"))
    report.warnings.extend(metrics_rule(v, authenticated))
    for item in v["RECEIPTDB_CORS_ORIGINS"] or ():
        try:
            cors_origin(item)
        except ConfigError as e:
            report.errors.append(str(e))
    if "*" in (v["RECEIPTDB_CORS_ORIGINS"] or ()) and v["RECEIPTDB_API_KEY"]:
        report.errors.append(CORS_WILDCARD_REFUSAL)
    master_key = any(v[name] for name in MASTER_KEY_SOURCES)
    if not v["RECEIPTDB_SUBJECT_SECRET"] and not master_key:
        report.warnings.append("RECEIPTDB_SUBJECT_SECRET is not set: what erasure keeps of subjects, URIs and content "
                               "are unkeyed hashes, which anyone with the database can confirm a guess against")
    if v["RECEIPTDB_SUBJECT_SECRET"] and master_key:
        report.warnings.append("RECEIPTDB_SUBJECT_SECRET is ignored while crypto-shredding derives the secret from "
                               "the master key")
    scan = v["RECEIPTDB_SCAN"] or ()
    if "off" in scan and len(scan) > 1:
        report.errors.append("RECEIPTDB_SCAN names off with scanners: keep one")
    if "lakera" in scan and not v["RECEIPTDB_LAKERA_API_KEY"]:
        report.errors.append("RECEIPTDB_SCAN=lakera needs RECEIPTDB_LAKERA_API_KEY")
    if "http" in scan and not v["RECEIPTDB_SCAN_HTTP_URL"]:
        report.errors.append("RECEIPTDB_SCAN=http needs RECEIPTDB_SCAN_HTTP_URL (your scanner's endpoint)")
    if (v["RECEIPTDB_PROMPT_GUARD_THRESHOLD"] or 0) > 1:
        report.errors.append("RECEIPTDB_PROMPT_GUARD_THRESHOLD is a probability: at most 1")
    for kind, names in (("lakera", ("RECEIPTDB_LAKERA_API_KEY", "RECEIPTDB_LAKERA_PROJECT_ID")),
                        ("http", ("RECEIPTDB_SCAN_HTTP_URL", "RECEIPTDB_SCAN_HTTP_TOKEN"))):
        for name in names:
            if v[name] and kind not in scan:
                report.warnings.append(f"{name} has no effect without {kind} in RECEIPTDB_SCAN")
    _check_pii(v, scan, report, env)
    if "prompt-guard" in scan:
        from importlib.util import find_spec  # not imported: torch takes seconds to load
        if find_spec("torch") is None or find_spec("transformers") is None:
            report.errors.append("RECEIPTDB_SCAN=prompt-guard needs transformers and torch: pip install "
                                 "'receiptdb[promptguard]'")
    if v["RECEIPTDB_TRANSCEND_REQUIRE_TENANT"] and not v["RECEIPTDB_TRANSCEND_SOMBRA_URL"]:
        report.warnings.append("RECEIPTDB_TRANSCEND_REQUIRE_TENANT has no effect without RECEIPTDB_TRANSCEND_SOMBRA_URL")
    elif v["RECEIPTDB_TRANSCEND_REQUIRE_TENANT"] and not enterprise:  # BM-5
        report.warnings.append("RECEIPTDB_TRANSCEND_REQUIRE_TENANT=on refuses every Transcend webhook without "
                               "Enterprise: there are no tenants to name")
    if v["RECEIPTDB_TRACING_STATEMENTS"] and not v["RECEIPTDB_TRACING"]:
        report.warnings.append("RECEIPTDB_TRACING_STATEMENTS has no effect without RECEIPTDB_TRACING=on")
    if v["RECEIPTDB_METRICS_TOKEN"] and not v["RECEIPTDB_METRICS"]:
        report.warnings.append("RECEIPTDB_METRICS_TOKEN has no effect with RECEIPTDB_METRICS=off")
    if v["RECEIPTDB_TENANT_SHARE"] and v["RECEIPTDB_POOL_SIZE"] and v["RECEIPTDB_TENANT_SHARE"] > v["RECEIPTDB_POOL_SIZE"]:
        report.warnings.append("RECEIPTDB_TENANT_SHARE is larger than RECEIPTDB_POOL_SIZE, so it never limits a tenant")
    if v["RECEIPTDB_CASCADE_SLOTS"] and v["RECEIPTDB_POOL_SIZE"] and v["RECEIPTDB_CASCADE_SLOTS"] >= v["RECEIPTDB_POOL_SIZE"]:
        report.warnings.append("RECEIPTDB_CASCADE_SLOTS is not below RECEIPTDB_POOL_SIZE: large cascades can hold every "
                               "connection of a worker's pool")
    if v["RECEIPTDB_RELABEL_INLINE"] and v["RECEIPTDB_RELABEL_INLINE"] > 20000:  # the inline relabels' worst case (M5-49)
        each = v["RECEIPTDB_RELABEL_INLINE"] * (v["RECEIPTDB_RELABEL_INLINE_SLOTS"] or 1)
        workers = v["RECEIPTDB_WORKERS"] or 1
        report.warnings.append(f"RECEIPTDB_RELABEL_INLINE={v['RECEIPTDB_RELABEL_INLINE']} with "
                               f"RECEIPTDB_RELABEL_INLINE_SLOTS={v['RECEIPTDB_RELABEL_INLINE_SLOTS'] or 1}: inline relabels "
                               f"can hold up to {each:,} descendants' labels in memory a process while they run, "
                               f"{each * workers:,} a host at RECEIPTDB_WORKERS={workers}")

    if enterprise:
        sources = [name for name in MASTER_KEY_SOURCES if v[name]]
        if len(sources) > 1:
            report.warnings.append("several master key sources are set (" + ", ".join(sources) + "); the first "
                                   "in that order wins")
        if v["RECEIPTDB_MASTER_KEY_KMS_KEY_ID"] and not v["RECEIPTDB_MASTER_KEY_KMS_CIPHERTEXT"]:
            report.warnings.append("RECEIPTDB_MASTER_KEY_KMS_KEY_ID has no effect without RECEIPTDB_MASTER_KEY_KMS_CIPHERTEXT")
        if v["RECEIPTDB_MASTER_KEY_GCP_KMS_CIPHERTEXT"] and not v["RECEIPTDB_MASTER_KEY_GCP_KMS_KEY"]:
            report.errors.append("RECEIPTDB_MASTER_KEY_GCP_KMS_CIPHERTEXT needs RECEIPTDB_MASTER_KEY_GCP_KMS_KEY")
        if v["RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT"] and not v["RECEIPTDB_MASTER_KEY_AZURE_KEY_ID"]:
            report.errors.append("RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT needs RECEIPTDB_MASTER_KEY_AZURE_KEY_ID")
        if v["RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT"]:
            if not v["RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT"].strip().startswith("vault:v"):
                report.errors.append("RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT is Transit's own form, vault:v<n>:… "
                                     "(not base64 of it)")
            if not v["RECEIPTDB_MASTER_KEY_VAULT_KEY"]:
                report.errors.append("RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT needs RECEIPTDB_MASTER_KEY_VAULT_KEY (the "
                                     "Transit key's name)")
            if not v["VAULT_ADDR"]:
                report.errors.append("RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT needs VAULT_ADDR (Vault, or Vault Agent's "
                                     "listener)")
            auth = v["RECEIPTDB_VAULT_AUTH"]
            if auth == "token" and not v["VAULT_TOKEN"]:
                report.errors.append("RECEIPTDB_VAULT_AUTH=token needs VAULT_TOKEN (or VAULT_TOKEN_FILE); with Vault "
                                     "Agent's listener at VAULT_ADDR, RECEIPTDB_VAULT_AUTH=agent needs none")
            if auth == "kubernetes" and not v["RECEIPTDB_VAULT_ROLE"]:
                report.errors.append("RECEIPTDB_VAULT_AUTH=kubernetes needs RECEIPTDB_VAULT_ROLE")
            if auth == "approle" and not (v["RECEIPTDB_VAULT_ROLE_ID"] and v["RECEIPTDB_VAULT_SECRET_ID"]):
                report.errors.append("RECEIPTDB_VAULT_AUTH=approle needs RECEIPTDB_VAULT_ROLE_ID and "
                                     "RECEIPTDB_VAULT_SECRET_ID (or RECEIPTDB_VAULT_SECRET_ID_FILE)")
        elif v["RECEIPTDB_MASTER_KEY_VAULT_KEY"]:
            report.warnings.append("RECEIPTDB_MASTER_KEY_VAULT_KEY has no effect without "
                                   "RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT")
        if v["RECEIPTDB_SEAL_VECTORS"] and not master_key:
            report.errors.append("RECEIPTDB_SEAL_VECTORS=on needs crypto-shredding, so a master key")
        if v["RECEIPTDB_KEYSTORE_DSN"] and not master_key:
            report.warnings.append("RECEIPTDB_KEYSTORE_DSN has no effect without a master key (crypto-shredding)")
        if v["RECEIPTDB_OIDC_ISSUER"] and not (v["RECEIPTDB_OIDC_AUDIENCE"] or v["RECEIPTDB_OIDC_CLIENT_ID"]):
            report.errors.append("RECEIPTDB_OIDC_ISSUER needs RECEIPTDB_OIDC_AUDIENCE or RECEIPTDB_OIDC_CLIENT_ID")
        for name in ("RECEIPTDB_OIDC_CLIENT_ID", "RECEIPTDB_OIDC_AUDIENCE", "RECEIPTDB_OIDC_ADMIN_GROUPS",
                     "RECEIPTDB_OIDC_WRITE_GROUPS", "RECEIPTDB_OIDC_AUDIT_GROUPS"):
            if v[name] and not v["RECEIPTDB_OIDC_ISSUER"]:
                report.warnings.append(f"{name} has no effect without RECEIPTDB_OIDC_ISSUER")
        engine = v["RECEIPTDB_AUTHZ_ENGINE"]
        if engine and not v["RECEIPTDB_AUTHZ_URL"]:
            report.errors.append(f"RECEIPTDB_AUTHZ_ENGINE={engine} needs RECEIPTDB_AUTHZ_URL (the engine's HTTP API)")
        if engine == "openfga" and not v["RECEIPTDB_AUTHZ_STORE"]:
            report.errors.append("RECEIPTDB_AUTHZ_ENGINE=openfga needs RECEIPTDB_AUTHZ_STORE (the store's ID)")
        if engine and not v["RECEIPTDB_SCIM_TOKEN"]:
            report.warnings.append("RECEIPTDB_AUTHZ_ENGINE gives users' groups, but who the users are comes from the "
                                   "SCIM directory: without RECEIPTDB_SCIM_TOKEN the default schema's has nobody")
        if engine == "spicedb" and (v["RECEIPTDB_AUTHZ_STORE"] or v["RECEIPTDB_AUTHZ_MODEL"]):
            report.warnings.append("RECEIPTDB_AUTHZ_STORE and RECEIPTDB_AUTHZ_MODEL are OpenFGA's; SpiceDB ignores them")
        if engine == "spicedb" and v["RECEIPTDB_AUTHZ_USER_ID"] == "user_name":
            report.warnings.append("RECEIPTDB_AUTHZ_USER_ID=user_name asks SpiceDB by the SCIM userName, and a SpiceDB object "
                                   "ID holds only letters, digits and /_|-=+: a user whose userName is an email (or holds a "
                                   "dot) holds no groups. Set external_id unless user names are plain")
        for name in ("RECEIPTDB_OIDC_ADMIN_GROUPS", "RECEIPTDB_OIDC_WRITE_GROUPS", "RECEIPTDB_OIDC_AUDIT_GROUPS"):
            by_name = [g for g in (v[name] or []) if not g.startswith("id:")]
            if by_name and engine:
                report.warnings.append(f"{name} names {', '.join(repr(g) for g in by_name)} by display name, which no "
                                       f"user holds with RECEIPTDB_AUTHZ_ENGINE set: the engine's groups match as "
                                       f"id:<object id>")
            elif by_name and v["RECEIPTDB_OIDC_ISSUER"]:  # the admin case of audit E6 (M4-07)
                report.warnings.append(f"{name} names {', '.join(repr(g) for g in by_name)} by display name: a group "
                                       "renamed to one in the identity provider takes the scope. Write each as "
                                       "id:<externalId> (the server logs each one's ID at start)")
        if not engine:
            for name in ("RECEIPTDB_AUTHZ_URL", "RECEIPTDB_AUTHZ_TOKEN", "RECEIPTDB_AUTHZ_STORE", "RECEIPTDB_AUTHZ_MODEL"):
                if v[name]:
                    report.warnings.append(f"{name} has no effect without RECEIPTDB_AUTHZ_ENGINE")
        if v["RECEIPTDB_LICENSE"]:
            try:
                from receiptdb_ee.license import LicenseError, verify
                verify(v["RECEIPTDB_LICENSE"])
            except LicenseError as e:
                report.errors.append(f"RECEIPTDB_LICENSE: {e}")
            except ImportError:
                pass
        elif any(v[name] for name in ("RECEIPTDB_SCIM_TOKEN", "RECEIPTDB_OIDC_ISSUER", "RECEIPTDB_SIGNING_KEY")) or master_key:
            report.warnings.append("Enterprise settings are set but RECEIPTDB_LICENSE is not: only Community features run")
    elif any(raw(name, env) for name, s in SETTINGS.items() if s.section == ENTERPRISE):
        report.warnings.append("Enterprise settings are set but ReceiptDB Enterprise (receiptdb_ee) isn't installed")
    return report
