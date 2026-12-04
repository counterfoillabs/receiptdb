"""Prometheus metrics for the HTTP API (`GET /metrics`). Needs prometheus_client (in receiptdb[server]).

Labels are route templates (``/v1/records/{rid}``), methods, status codes, lifecycle operations and
record kinds: never IDs, URIs or users, so the series count stays bounded and the endpoint reveals
nothing about the data. Tenant labels (Enterprise) are bounded too: at most RECEIPTDB_METRICS_TENANTS
distinct tenants (100), the rest under ``other``. Set RECEIPTDB_METRICS_TOKEN to require
``Authorization: Bearer <token>``, or RECEIPTDB_METRICS=off to disable the endpoint.

Operational metrics (roadmap M1-10): the re-derivation queue's depth and oldest age, the change-feed
events not yet delivered by webhooks and their lag, webhook deliveries, failures and dead letters per endpoint,
how long an endpoint has been failing and whether the webhook scheduler runs (ADR-0028), the same for each SIEM sink
and the access denials this process refused (M3-22), new sources screened by each scanner and how long it took
(M3-11), users' groups asked of an authorization engine (M3-10) and its watcher's feed (M4-06), the live recheck at the source's outcomes and
times (Enterprise, ADR-0031), cascade duration and size per operation, and the pool's wait time.
"""

import threading

from prometheus_client import (CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Gauge, Histogram, generate_latest)
from prometheus_client.core import CounterMetricFamily

from . import config
from ._version import __version__

REGISTRY = CollectorRegistry()

REQUESTS = Counter("receiptdb_http_requests_total", "HTTP requests", ["method", "route", "status"], registry=REGISTRY)
LATENCY = Histogram("receiptdb_http_request_duration_seconds", "HTTP request latency", ["method", "route"],
                    buckets=(.002, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10), registry=REGISTRY)
# The deployment's API key by form while one is rotated out (ADR-0033): what a dashboard sums across replicas to see who
# hasn't moved off the previous key.
API_KEY_REQUESTS = Counter("receiptdb_api_key_requests_total", "Requests with the deployment's API key, by form",
                           ["form"], registry=REGISTRY)
RATE_LIMITED = Counter("receiptdb_rate_limited_total", "Requests refused 429 by the rate limit per caller (ADR-0033)",
                       ["caller_kind", "tenant"], registry=REGISTRY)
TENANT_REQUESTS = Counter("receiptdb_tenant_requests_total", "HTTP requests per tenant (bounded: the rest are 'other')",
                          ["tenant", "status"], registry=REGISTRY)
LIFECYCLE = Counter("receiptdb_lifecycle_records_total",
                    "Records changed by committed lifecycle operations (retract, supersede, erase, ...)",
                    ["op", "kind"], registry=REGISTRY)
CASCADE_SECONDS = Histogram("receiptdb_cascade_duration_seconds",
                            "How long a committed cascade's transaction took (retract, supersede, quarantine, erase, relabel, ...)",
                            ["op"], buckets=(.01, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 300, 600), registry=REGISTRY)
CASCADE_RECORDS = Histogram("receiptdb_cascade_records", "Records a committed cascade changed", ["op"],
                            buckets=(1, 10, 100, 1000, 10000, 100000, 1000000), registry=REGISTRY)
CASCADE_IN_PROGRESS = Gauge("receiptdb_cascade_in_progress_records",
                            "Records the cascade this process is running has changed so far (0 when none runs)",
                            ["op"], registry=REGISTRY)
CASCADE_ADMISSION = Counter("receiptdb_cascade_admission_total",
                            "Large cascades (over 20,000 records) by this process: admitted to a database-wide slot or "
                            "refused (RECEIPTDB_CASCADE_SLOTS), and a relabel's path once admitted (inline, staged)",
                            ["op", "outcome"], registry=REGISTRY)
KEY_STORE_UNAVAILABLE = Counter("receiptdb_key_store_unavailable_total",
                                "Erasures by subject this process failed, nothing erased, because the separate key store "
                                "(RECEIPTDB_KEYSTORE_DSN, Enterprise) didn't answer within 5 s", registry=REGISTRY)
POOL = Gauge("receiptdb_db_pool_connections", "Database connection pool", ["state"], registry=REGISTRY)
GATE = Counter("receiptdb_gate_requests_total",
               "Requests at the concurrency gate: admitted at once, queued for a slot, shed (503 after waiting), "
               "dropped (the client disconnected while waiting), or tenant_limited (over the tenant's share); and "
               "before it, while the body arrives: body_late (408, RECEIPTDB_BODY_TIMEOUT), body_displaced (408, "
               "gave way to other requests) or body_busy (503, RECEIPTDB_BODY_BUFFER_BYTES held by whole bodies "
               "waiting for a slot)",
               ["outcome"], registry=REGISTRY)
REDERIVE_PENDING = Gauge("receiptdb_rederive_queue_pending", "Derivatives waiting to be rebuilt", ["tenant"], registry=REGISTRY)
REDERIVE_OLDEST = Gauge("receiptdb_rederive_queue_oldest_seconds", "Age of the oldest pending re-derivation", ["tenant"],
                        registry=REGISTRY)
SEARCH_RETIRE_HELD = Gauge("receiptdb_search_retire_held_seconds",
                           "How long a ledger's search retirement has waited on a transaction left open (0: not waiting)",
                           ["tenant"], registry=REGISTRY)
VECTORS_KEPT_OUT = Gauge("receiptdb_sealed_vectors_kept_out",
                         "Sealed vectors the last rebuild kept out of search because it couldn't open them (a key the "
                         "key store doesn't hold, or a copy that doesn't decrypt); added back at a start once they open",
                         ["tenant"], registry=REGISTRY)
SEARCH_HITS_LEFT_OUT = Counter("receiptdb_search_hits_left_out_total",
                               "Search hits left out because their sealed content couldn't be opened (a key the key "
                               "store doesn't hold, or a value that doesn't decrypt), as each search's warning counts "
                               "them (M5-56)", registry=REGISTRY)
KEY_STORE_BEHIND = Gauge("receiptdb_key_store_behind",
                         "Subject key generations this ledger's content is sealed under that the separate key store "
                         "doesn't hold (or holds alive after this ledger destroyed them), as the last check found them; "
                         "while above 0, writes that would create or use such a key are refused (KeyStoreBehind, M5-58)",
                         ["schema"], registry=REGISTRY)
WEBHOOK_PENDING = Gauge("receiptdb_webhook_pending_events", "Change-feed events not yet delivered by webhooks", ["tenant"],
                        registry=REGISTRY)
WEBHOOK_LAG = Gauge("receiptdb_webhook_lag_seconds", "Age of the oldest change-feed event not yet delivered by webhooks",
                    ["tenant"], registry=REGISTRY)
WEBHOOKS = Counter("receiptdb_webhook_events_total", "Webhook deliveries by this process: events delivered, failed "
                   "rounds, events dead-lettered, rounds another session's lock kept waiting (busy)", ["tenant", "outcome"],
                   registry=REGISTRY)
WEBHOOK_DEAD = Gauge("receiptdb_webhook_dead_letters", "Events a webhook receiver refused and that are no longer retried "
                     "(pending refusals apart)", ["tenant"], registry=REGISTRY)
WEBHOOK_RETRY = Gauge("receiptdb_webhook_retry_seconds", "How long a webhook endpoint's current failure streak has lasted "
                      "(0 while it delivers)", ["tenant"], registry=REGISTRY)
WEBHOOK_UP = Gauge("receiptdb_webhook_deliverer_up", "1 while this process's webhook scheduler runs", ["role"],
                   registry=REGISTRY)
CONNECTOR_SUCCESS_AGE = Gauge(
    "receiptdb_connector_success_age_seconds", "Seconds since an Enterprise connector's copy was last known current: a "
    "pass that ended ok or partial, or a full sync's interleaved pass that read the change feed to its end; held while "
    "retractions are parked over the limit or the last full sync didn't complete; since its first sync started when "
    "never", ["tenant", "connector"], registry=REGISTRY)
CONNECTOR_INTERVAL = Gauge("receiptdb_connector_interval_seconds", "How often the connector is meant to sync "
                           "(`receipt-ee sync --interval`)", ["tenant", "connector"], registry=REGISTRY)
CONNECTOR_OK = Gauge("receiptdb_connector_last_sync_ok", "1 when the connector's last finished sync was ok, 0 when some "
                     "documents failed (partial), it was incomplete, refused retractions or failed", ["tenant", "connector"],
                     registry=REGISTRY)
CONNECTOR_ITEMS = Gauge("receiptdb_connector_last_sync_items", "Documents the connector's last finished sync added, updated, "
                        "relabelled (permissions_changed), retracted, refused to retract, or failed on (errors)",
                        ["tenant", "connector", "kind"], registry=REGISTRY)
CONNECTOR_KINDS = ("added", "updated", "permissions_changed", "retracted", "refused", "errors")
# A connector with a change feed (M4-02, ADR-0030): set only for one that has a cursor row.
CONNECTOR_CURSOR_AGE = Gauge("receiptdb_connector_cursor_age_seconds", "Seconds since a connector's change feed was last "
                             "read to its end", ["tenant", "connector"], registry=REGISTRY)
CONNECTOR_LAPSES = Gauge("receiptdb_connector_cursor_lapses", "Change-feed cursors the source refused (Graph's 410, "
                         "its resync after a folder's sharing change included; Drive's 400 or 404), each repaired by a "
                         "full sync: a count kept in the database",
                         ["tenant", "connector"], registry=REGISTRY)
CONNECTOR_DIRTY = Gauge("receiptdb_connector_dirty_items", "Items a change feed marked and the drain hasn't applied yet "
                        "(failed ones included, retried each pass)", ["tenant", "connector"], registry=REGISTRY)
CONNECTOR_PARKED = Gauge("receiptdb_connector_parked_items", "Items gone at the source whose retraction the limit "
                         "held back (a mass deletion over `--retract-limit`): they hold the connector's clock until a "
                         "pass with --retract-limit 1, or a full sync under the limit, retracts them",
                         ["tenant", "connector"], registry=REGISTRY)
CONNECTOR_DIRTY_OLDEST = Gauge("receiptdb_connector_dirty_oldest_seconds", "Age of the oldest item still to apply: one "
                               "that fails every pass grows it", ["tenant", "connector"], registry=REGISTRY)
CONNECTOR_FULL_EVERY = Gauge("receiptdb_connector_full_every_seconds", "How often the connector runs a full sync, the "
                             "backstop (`receipt-ee sync --full-every`)", ["tenant", "connector"], registry=REGISTRY)
CONNECTOR_FULL_AGE = Gauge("receiptdb_connector_full_sync_age_seconds", "Seconds since the connector's last full sync "
                           "ran to its end", ["tenant", "connector"], registry=REGISTRY)
# A connector whose change feed is a queue (the object stores', BZ-18): set only once a pass has read it.
CONNECTOR_FEED_MESSAGES = Gauge("receiptdb_connector_feed_messages", "Messages the connector's last pass read from its event "
                                "queue (received), and of those the ones naming no object of the store (unnamed)",
                                ["tenant", "connector", "kind"], registry=REGISTRY)
FEED_KINDS = ("received", "unnamed")
CONNECTOR_FEED_CAPPED = Gauge("receiptdb_connector_feed_capped", "1 when the connector's last pass stopped reading its event "
                              "queue at the read's time cap with messages still coming (a backlog), else 0",
                              ["tenant", "connector"], registry=REGISTRY)
CONNECTOR_FEED_MISSED = Gauge("receiptdb_connector_feed_missed", "Changes the connector's last full sync found that its "
                              "event queue never delivered: above 0, the store's notifications aren't all reaching it",
                              ["tenant", "connector"], registry=REGISTRY)
SIEM_PENDING = Gauge("receiptdb_siem_pending_events", "Events of the audit log not yet delivered to a SIEM sink",
                     ["tenant", "sink"], registry=REGISTRY)
SIEM_LAG = Gauge("receiptdb_siem_lag_seconds", "Age of the oldest event not yet delivered to a SIEM sink", ["tenant", "sink"],
                 registry=REGISTRY)
SIEM = Counter("receiptdb_siem_events_total", "SIEM deliveries by this process: events delivered, failed rounds, events "
               "dead-lettered, rounds another session's lock kept waiting (busy)", ["tenant", "sink", "outcome"], registry=REGISTRY)
SIEM_DEAD = Gauge("receiptdb_siem_dead_letters", "Events a SIEM sink refused and that are no longer retried",
                  ["tenant", "sink"], registry=REGISTRY)
SIEM_RETRY = Gauge("receiptdb_siem_retry_seconds", "How long a SIEM sink's current failure streak has lasted (0 while it "
                   "delivers)", ["tenant", "sink"], registry=REGISTRY)
SPANS_PENDING = Gauge("receiptdb_answer_spans_pending_events", "Events of the default schema's log an answer-span sink "
                      "hasn't passed yet", ["sink"], registry=REGISTRY)
SPANS_LAG = Gauge("receiptdb_answer_spans_lag_seconds", "Age of the oldest event an answer-span sink hasn't passed yet",
                  ["sink"], registry=REGISTRY)
SPANS = Counter("receiptdb_answer_spans_events_total", "Answer-span deliveries by this process: events passed, failed "
                "rounds, events dead-lettered, rounds another session's lock kept waiting (busy)", ["sink", "outcome"], registry=REGISTRY)
SPANS_DEAD = Gauge("receiptdb_answer_spans_dead_letters", "Events an answer-span sink refused and that are no longer "
                   "retried", ["sink"], registry=REGISTRY)
SPANS_ERASURES_REFUSED = Gauge("receiptdb_answer_spans_erasures_refused", "Erasures an answer-span sink refused to "
                               "apply (the erased answers' traces are still in the tool): pending refusals and dead "
                               "letters of erase events, and those behind a 401, 403, 404 or 410 failure streak", ["sink"], registry=REGISTRY)
SPANS_RETRY = Gauge("receiptdb_answer_spans_retry_seconds", "How long an answer-span sink's current failure streak has "
                    "lasted (0 while it delivers)", ["sink"], registry=REGISTRY)
LINEAGE_PENDING = Gauge("receiptdb_openlineage_pending_events", "Events of the default schema's log the OpenLineage "
                        "export hasn't passed yet", registry=REGISTRY)
LINEAGE_LAG = Gauge("receiptdb_openlineage_lag_seconds", "Age of the oldest event the OpenLineage export hasn't passed yet",
                    registry=REGISTRY)
LINEAGE = Counter("receiptdb_openlineage_events_total", "OpenLineage deliveries by this process: events passed, failed "
                  "rounds, events dead-lettered, rounds another session's lock kept waiting (busy)", ["outcome"], registry=REGISTRY)
LINEAGE_DEAD = Gauge("receiptdb_openlineage_dead_letters", "Events the catalog refused and that are no longer retried",
                     registry=REGISTRY)
LINEAGE_RETRY = Gauge("receiptdb_openlineage_retry_seconds", "How long the OpenLineage export's current failure streak "
                      "has lasted (0 while it delivers)", registry=REGISTRY)
DENIALS = Counter("receiptdb_access_denials_total", "Requests this process refused with a 401 or a 403: recorded as "
                  "access_denied events, or suppressed over RECEIPTDB_DENIALS_PER_MINUTE", ["tenant", "status", "outcome"],
                  registry=REGISTRY)
AUTHZ = Counter("receiptdb_authz_lookups_total", "Users' groups asked of an authorization engine (Enterprise): "
                "answered (ok), from the cache (cached), no answer so no groups (error), or no ID to ask by (no_id)",
                ["engine", "outcome"], registry=REGISTRY)
SCANS = Counter("receiptdb_scans_total", "New sources screened by an ingestion scanner: passed, flagged "
                "(quarantined), raised (a detector labelled it personal data), error (couldn't decide) or "
                "skipped (egress labels kept the text from it, or an exempt prefix)",
                ["scanner", "outcome"], registry=REGISTRY)
SCAN_SECONDS = Histogram("receiptdb_scan_duration_seconds", "How long an ingestion scanner took on one source", ["scanner"],
                         buckets=(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30), registry=REGISTRY)
PII_FINDINGS = Counter("receiptdb_pii_findings_total", "Personal data a detector found in new sources, by entity "
                       "type, after thresholds and the allow list", ["entity_type"], registry=REGISTRY)
PII_CANDIDATES = Counter("receiptdb_pii_candidates_total", "Data subjects a detector proposed (proposed), and those a rule "
                         "or a person promoted (promoted) or a person dismissed (dismissed)", ["status"], registry=REGISTRY)
PII_PROPOSED = Gauge("receiptdb_pii_candidates_proposed", "Data subjects a personal-data detector proposed and nobody has "
                     "promoted or dismissed yet (`receipt pii candidates`)", ["tenant"], registry=REGISTRY)
PII_PROPOSED_OLDEST = Gauge("receiptdb_pii_candidates_oldest_seconds", "Age of the oldest proposal awaiting a decision "
                            "(0 when there is none)", ["tenant"], registry=REGISTRY)
SCANNER_HELD_OLDEST = Gauge("receiptdb_scanner_held_oldest_seconds", "Age of the oldest source an ingestion scanner "
                            "holds for review (quarantined, `receipt release`; 0 with none)", ["tenant"], registry=REGISTRY)
DSR_DUE_OLDEST = Gauge("receiptdb_dsr_requests_due_oldest_seconds", "How long the oldest deferred DSR request with a "
                       "record nothing keeps any more has waited for `receipt retention` (0 with none)", ["tenant"],
                       registry=REGISTRY)
DSR_UNREPORTED_OLDEST = Gauge("receiptdb_dsr_requests_unreported_oldest_seconds", "Age of the oldest DSR request whose "
                              "platform hasn't been told its deferral or its completion (0 with none)", ["tenant"],
                              registry=REGISTRY)
IMPORT_SUCCESS_AGE = Gauge("receiptdb_import_success_age_seconds", "Seconds since an import (`receipt import`) of this "
                           "source last ended ok; since its first run when none has", ["tenant", "source"],
                           registry=REGISTRY)
IMPORT_OK = Gauge("receiptdb_import_last_run_ok", "1 when the import's last run ended ok, 0 when it held points, refused "
                  "a prune or failed", ["tenant", "source"], registry=REGISTRY)
CHAIN_PENDING = Gauge("receiptdb_chain_pending_events", "Events not yet appended to the Enterprise tamper-evident chain",
                      ["tenant"], registry=REGISTRY)
CHAIN_LAG = Gauge("receiptdb_chain_lag_seconds", "How far behind the Enterprise tamper-evident chain is (an event isn't "
                  "tamper-evident until chained): the lesser of the oldest unchained event's age and the time since every "
                  "event committed before it was chained; 0 when nothing waits", ["tenant"], registry=REGISTRY)
ONETRUST_SUCCESS_AGE = Gauge("receiptdb_onetrust_success_age_seconds", "Seconds since a OneTrust poll last succeeded "
                             "(listed the subtasks and handled every one), on any replica; since the poller first "
                             "started when none has", registry=REGISTRY)
ONETRUST_INTERVAL = Gauge("receiptdb_onetrust_interval_seconds", "How often the OneTrust poller is meant to run "
                          "(RECEIPTDB_ONETRUST_POLL_SECONDS)", registry=REGISTRY)
ONETRUST_PASSES = Counter("receiptdb_onetrust_polls_total", "OneTrust polls this process ran: ok, partial (a subtask "
                          "not done), unavailable, refused (the client's credentials or scopes)", ["outcome"],
                          registry=REGISTRY)
ONETRUST_SUBTASKS = Counter("receiptdb_onetrust_subtasks_total", "OneTrust subtasks this process handled: completed, "
                            "deferred (records held), failed (marked FAILED), rejected (OneTrust refused the result), "
                            "errored (a ledger's part failed)", ["outcome"], registry=REGISTRY)
CHAIN_SWEPT = Counter("receiptdb_chain_sweep_chained_total", "Events the Enterprise chainer's slow sweep chained: a "
                      "round run in a ledger its probe didn't find due (every ledger gets one every five minutes). "
                      "Nothing but events that committed during a pass; more says the probe missed them",
                      registry=REGISTRY)
BACKGROUND_FAILURES = Counter("receiptdb_background_failures_total", "Background work that failed in one ledger and is "
                              "tried again: preparing it (prepare), chaining its events (chain), building its search "
                              "index (index), taking retired records out of what search reads (search_retirement)", ["tenant", "task"], registry=REGISTRY)
INCARNATIONS = Counter("receiptdb_database_incarnations_total", "New database incarnations this process saw (a crash "
                       "restart, failover or physical restore emptied the unlogged tables), each followed by the "
                       "rebuild of every sealed ledger's search copy", registry=REGISTRY)
SYNCHRONOUS_REPLICATION = Gauge(
    "receiptdb_database_synchronous_replication", "1 when a synchronous standby confirms each commit (the supported HA "
    "configuration), 0 when none does (no standby streams, none is synchronous, or synchronous_commit is off or local), "
    "-1 when standbys stream but their state can't be read without pg_monitor, or before the first read; read once a "
    "minute", registry=REGISTRY)
SYNCHRONOUS_REPLICATION.set(-1)  # unknown until the sampler's first read, not "not synchronous" (Fable N9)
COMMITS_WAITING = Gauge(
    "receiptdb_database_commits_waiting_for_standby", "Sessions of this database whose commit has waited 10 s or more "
    "for a synchronous standby to confirm it (wait event SyncRep), read by the server's database watch every 15 s: "
    "above 0, synchronous_standby_names is set and no standby confirms, so writes block", registry=REGISTRY)
DIRECT_DSN_MATCHES = Gauge(
    "receiptdb_database_direct_dsn_matches", "1 when RECEIPTDB_DIRECT_DSN reaches the same database as RECEIPTDB_DSN "
    "(the same incarnation), 0 when it reaches another or fails while RECEIPTDB_DSN answers, -1 when not checked (no "
    "direct DSN of its own, or the pool busy); read by the server's database watch every 15 s", registry=REGISTRY)
DIRECT_DSN_MATCHES.set(-1)
PREPARE_QUEUE = Gauge("receiptdb_prepare_queue_ledgers", "Ledgers this process has queued for preparation and no worker "
                      "has started (RECEIPTDB_PREPARE_WORKERS run at once): after a new database incarnation, the "
                      "sealed ledgers still waiting for their rebuild", registry=REGISTRY)
NOT_READY = Gauge("receiptdb_tenants_not_ready", "Ledgers (the default schema's, each tenant's) whose preparation "
                  "failed and waits for its retry; `/v1/status` names them", registry=REGISTRY)
RECHECK = Counter("receiptdb_recheck_total", "Sources the live recheck at the source decided for a request (Enterprise): "
                  "allowed, denied (the source's readers refuse the caller), gone, error, timeout, throttled "
                  "(the source answered 429, or a hold it opened), unconfigured (the server lacks the connector's "
                  "credential or directory), overloaded (the server's own slots were busy past the deadline: the "
                  "request answered 503)", ["tenant", "connector", "outcome"], registry=REGISTRY)
RECHECK_SECONDS = Histogram("receiptdb_recheck_seconds", "How long one source read of the live recheck took",
                            ["tenant", "connector"], buckets=(.01, .025, .05, .1, .25, .5, 1, 2, 5), registry=REGISTRY)
RECHECK_REQUEST_SECONDS = Histogram("receiptdb_recheck_request_seconds", "The time the live recheck added to a request "
                                    "(its source reads, at once, within the deadline)",
                                    buckets=(.005, .01, .025, .05, .1, .25, .5, 1, 2, 5), registry=REGISTRY)
RECHECK_QUEUE_SECONDS = Histogram("receiptdb_recheck_queue_seconds", "How long a source read of the live recheck waited "
                                  "for a free slot (RECEIPTDB_RECHECK_CONCURRENCY); the wait counts against the deadline",
                                  buckets=(.001, .005, .01, .05, .1, .25, .5, 1, 2), registry=REGISTRY)
METRICS_SAMPLE_AGE = Gauge("receiptdb_metrics_sample_age_seconds", "Age of the operational sample this scrape was "
                           "served (the ledgers' queues, lags and connector series): a thread takes it every 10 s while "
                           "the process is scraped, and the scrape never queries the database; -1 before the first "
                           "sample after a start", registry=REGISTRY)
METRICS_SAMPLE_AGE.set(-1)
METRICS_SAMPLE_OVERDUE = Gauge("receiptdb_metrics_sample_overdue_seconds", "How far the operational sampler furthest "
                               "behind its 10 s timer is, among this process and the other workers behind its `receipt "
                               "serve` address, while scraped: 0 while they keep up, and on the first scrape after an "
                               "idle spell; it grows while one's samples fail or one hangs", registry=REGISTRY)
METRICS_SAMPLE_FAILURES = Counter("receiptdb_metrics_sample_failures_total", "Operational samples that failed (the "
                                  "database unreachable, a ledger's statement raising): the last sample is served on, "
                                  "and ages", registry=REGISTRY)
BUILD = Gauge("receiptdb_build_info", "Build information", ["version"], registry=REGISTRY)
BUILD.labels(__version__).set(1)

# The authorization engine's watcher (Enterprise M4-06, ADR-0025): one feed per deployment, in the default schema.
AUTHZ_CURSOR_AGE = Gauge("receiptdb_authz_watch_cursor_age_seconds", "Seconds since the authorization engine's change "
                         "feed was last read to its end (SpiceDB: a quiet stream whose head the engine confirmed, or a "
                         "checkpoint after --poll seconds of a stream never quiet; OpenFGA: an unchanged token)",
                         ["engine"], registry=REGISTRY)
AUTHZ_POLL = Gauge("receiptdb_authz_watch_poll_seconds", "The watcher's --poll", ["engine"], registry=REGISTRY)
AUTHZ_DIRTY = Gauge("receiptdb_authz_watch_dirty_objects", "Engine objects the watcher has marked and not yet applied "
                    "(failed ones included, retried each drain)", ["engine"], registry=REGISTRY)
AUTHZ_DIRTY_OLDEST = Gauge("receiptdb_authz_watch_dirty_oldest_seconds", "Age of the oldest engine object still to "
                           "apply: one that fails every drain grows it", ["engine"], registry=REGISTRY)
AUTHZ_LAPSES = Gauge("receiptdb_authz_watch_lapses", "Feed cursors the engine refused (SpiceDB's past its garbage "
                     "collection window, OpenFGA's token), each followed by a reconcile", ["engine"], registry=REGISTRY)
AUTHZ_RECONCILE_SECONDS = Gauge("receiptdb_authz_watch_reconcile_seconds", "How long the last reconcile took",
                                ["engine"], registry=REGISTRY)
AUTHZ_MISSING = Gauge("receiptdb_authz_watch_missing", "1 when a connector's readers come from the authorization engine "
                      "and no watcher has ever run for the deployment (`receipt-ee authz watch`: no row in the default "
                      "schema), else 0", ["tenant", "connector"], registry=REGISTRY)
AUTHZ_CHANGES_KINDS = ("document", "group", "other", "unrelated", "reconcile_scheduled")


MAX_TENANTS = config.get("RECEIPTDB_METRICS_TENANTS")
_TENANTS: set[str] = set()
_TENANTS_LOCK = threading.Lock()


def tenant_label(tenant: str | None) -> str:
    """A bounded tenant label: the first MAX_TENANTS tenants seen by this process, then 'other'."""
    if not tenant:
        return "default"
    with _TENANTS_LOCK:
        if tenant in _TENANTS:
            return tenant
        if len(_TENANTS) < MAX_TENANTS:
            _TENANTS.add(tenant)
            return tenant
    return "other"


def observe_database_watch(state: dict) -> None:
    """The database watch's reading (receiptdb/dbwatch.py): what it couldn't read keeps its last value."""
    if state.get("synchronous") is not None:
        SYNCHRONOUS_REPLICATION.set(state["synchronous"])
    if state.get("waiting") is not None:
        COMMITS_WAITING.set(state["waiting"])
    DIRECT_DSN_MATCHES.set(state.get("direct", -1))
    _STATEMENTS_COLLECTOR.deallocations = state.get("statements_deallocations")


def observe_search_retire_held(tenant: str, seconds: float) -> None:
    SEARCH_RETIRE_HELD.labels(tenant).set(seconds)


def forget_search_retire_held(tenant: str) -> None:
    try:
        SEARCH_RETIRE_HELD.remove(tenant)
    except KeyError:  # never set for it
        pass


def observe_gate(outcome: str) -> None:
    GATE.labels(outcome).inc()


def observe_request(tenant: str | None, status: int) -> None:
    TENANT_REQUESTS.labels(tenant_label(tenant), str(status)).inc()


def observe_impact(op: str, by_kind: dict[str, int], seconds: float | None = None) -> None:
    total = 0
    for kind, n in by_kind.items():
        LIFECYCLE.labels(op, kind).inc(n)
        total += n
    if seconds is not None:
        CASCADE_SECONDS.labels(op).observe(seconds)
        CASCADE_RECORDS.labels(op).observe(total)


def observe_webhook(outcome: str, n: int = 1, tenant: str | None = None) -> None:
    WEBHOOKS.labels(tenant_label(tenant if tenant != "default" else None), outcome).inc(n)


def observe_siem(sink: str, outcome: str, n: int = 1, tenant: str | None = None) -> None:
    SIEM.labels(tenant_label(tenant if tenant != "default" else None), sink, outcome).inc(n)


def observe_answer_spans(sink: str, outcome: str, n: int = 1) -> None:
    SPANS.labels(sink, outcome).inc(n)


def observe_openlineage(outcome: str, n: int = 1) -> None:
    LINEAGE.labels(outcome).inc(n)


def observe_authz(engine: str, outcome: str) -> None:
    AUTHZ.labels(engine, outcome).inc()


def observe_scan(scanner: str, outcome: str, seconds: float | None = None) -> None:
    SCANS.labels(scanner, outcome).inc()
    if seconds is not None:
        SCAN_SECONDS.labels(scanner).observe(seconds)


def observe_pii_findings(counts: dict[str, int]) -> None:
    for entity, n in counts.items():
        PII_FINDINGS.labels(entity).inc(n)


def observe_hits_left_out(n: int) -> None:
    SEARCH_HITS_LEFT_OUT.inc(n)


_BEHIND_SCHEMAS: set[str] = set()


def observe_key_store_behind(schema: str, missing: int) -> None:
    """M5-58: what a key-store check found missing for `schema`; bounded as tenant labels are (the rest `other`)."""
    with _TENANTS_LOCK:
        if schema not in _BEHIND_SCHEMAS and len(_BEHIND_SCHEMAS) >= MAX_TENANTS:
            schema = "other"
        else:
            _BEHIND_SCHEMAS.add(schema)
    KEY_STORE_BEHIND.labels(schema).set(missing)


def observe_candidate(status: str, n: int = 1) -> None:
    PII_CANDIDATES.labels(status).inc(n)


def observe_chain_swept(n: int) -> None:
    CHAIN_SWEPT.inc(n)


def observe_background_failure(task: str, tenant: str | None) -> None:
    BACKGROUND_FAILURES.labels(tenant_label(tenant if tenant != "default" else None), task).inc()


def observe_onetrust(out) -> None:
    """A OneTrust pass this process ran (`onetrust.Outcome`)."""
    ONETRUST_PASSES.labels("refused" if out.refused else "unavailable" if out.unavailable
                           else "partial" if out.rejected or out.errored else "ok").inc()
    for outcome in ("completed", "deferred", "failed", "rejected", "errored"):
        if n := len(getattr(out, outcome)):
            ONETRUST_SUBTASKS.labels(outcome).inc(n)


def observe_recheck(tenant: str, connector: str, outcome: str) -> None:
    RECHECK.labels(tenant, connector, outcome).inc()


def observe_recheck_seconds(tenant: str, connector: str, seconds: float) -> None:
    RECHECK_SECONDS.labels(tenant, connector).observe(seconds)


def observe_recheck_request(seconds: float) -> None:
    RECHECK_REQUEST_SECONDS.observe(seconds)


def observe_recheck_queue(seconds: float) -> None:
    RECHECK_QUEUE_SECONDS.observe(max(0.0, seconds))


def observe_denial(tenant: str | None, status: int, outcome: str) -> None:
    DENIALS.labels(tenant_label(tenant if tenant != "default" else None), str(status), outcome).inc()


class _PoolCollector:
    """The pool's cumulative statistics as counters: requests served, requests that waited, the time
    spent waiting for a connection and using one, and connections opened (psycopg_pool.get_stats)."""

    def __init__(self):
        self.stats = None

    def collect(self):
        s = self.stats or {}
        for name, key, doc, scale in (
                ("receiptdb_db_pool_requests_total", "requests_num", "Connection requests served by the pool", 1),
                ("receiptdb_db_pool_requests_queued_total", "requests_queued", "Connection requests that had to wait", 1),
                ("receiptdb_db_pool_wait_seconds_total", "requests_wait_ms", "Time requests spent waiting for a connection", 0.001),
                ("receiptdb_db_pool_usage_seconds_total", "usage_ms", "Time connections were checked out", 0.001),
                ("receiptdb_db_pool_connections_opened_total", "connections_num", "Connections the pool opened", 1)):
            yield CounterMetricFamily(name, doc, value=s.get(key, 0) * scale)


_POOL_COLLECTOR = _PoolCollector()
REGISTRY.register(_POOL_COLLECTOR)


class _AuthzCollector:
    """The authorization engine's watcher's changes by kind (its row's counts, kept across its restarts) as a
    counter: `receiptdb_authz_watch_changes_total{engine,kind}`, kind one of AUTHZ_CHANGES_KINDS."""

    def __init__(self):
        self.changes: dict[str, dict] = {}

    def collect(self):
        family = CounterMetricFamily("receiptdb_authz_watch_changes", "Relationship changes the authorization engine's "
                                     "watcher read, by kind: on a document type, on the group type (the caller's side), "
                                     "on another type (found through LookupResources), on a type no document's permission "
                                     "reads (OpenFGA's, passed over), and reconciles it scheduled for what its mapping "
                                     "can't place", labels=["engine", "kind"])
        for engine, counts in sorted(self.changes.items()):
            for kind in AUTHZ_CHANGES_KINDS:
                family.add_metric([engine, kind], (counts or {}).get(kind, 0))
        yield family


_AUTHZ_COLLECTOR = _AuthzCollector()
REGISTRY.register(_AUTHZ_COLLECTOR)


class _StatementsCollector:
    """`pg_stat_statements`' deallocation passes (GH-6) as a counter, `receiptdb_statements_deallocations_total`: the
    server's count since the extension's last reset, as the database watch last read it; absent without the extension
    in this database."""

    def __init__(self):
        self.deallocations: int | None = None

    def collect(self):
        if self.deallocations is not None:
            yield CounterMetricFamily("receiptdb_statements_deallocations", "pg_stat_statements' deallocation passes "
                                      "since its last reset (pg_stat_statements_info.dealloc); each drops about 5% of "
                                      "pg_stat_statements.max. For the whole database server, not this database, and "
                                      "the same in every process; read by the server's database watch once a minute. "
                                      "Rising, pg_stat_statements.max is too small (each tenant's statements are "
                                      "entries of their own)", value=self.deallocations)


_STATEMENTS_COLLECTOR = _StatementsCollector()
REGISTRY.register(_STATEMENTS_COLLECTOR)


_CONNECTOR_GAUGES = (CONNECTOR_SUCCESS_AGE, CONNECTOR_INTERVAL, CONNECTOR_OK, CONNECTOR_CURSOR_AGE, CONNECTOR_LAPSES,
                     CONNECTOR_DIRTY, CONNECTOR_PARKED, CONNECTOR_DIRTY_OLDEST, CONNECTOR_FULL_EVERY, CONNECTOR_FULL_AGE, AUTHZ_MISSING,
                     CONNECTOR_FEED_CAPPED, CONNECTOR_FEED_MISSED)
_CONNECTOR_SERIES: dict[str, set[str]] = {}  # each sampled tenant's connectors as the last render set their series


_IMPORT_SERIES: dict[str, set[str]] = {}  # each sampled tenant's import sources as the last render set their series


def _forget_import(tenant: str, source: str) -> None:
    """An import source a tenant's sample no longer lists (a removed tenant's): its series go."""
    for gauge in (IMPORT_SUCCESS_AGE, IMPORT_OK):
        try:
            gauge.remove(tenant, source)
        except KeyError:
            pass


def _forget_connector(tenant: str, name: str) -> None:
    """A connector a tenant's sample no longer lists (a disabled tenant's, CC-2; one whose status row went): its
    series go, rather than holding their last value, an overdue one included, until the process restarts. Most were
    never set (a connector with no engine readers, outcome or change feed), and prometheus_client before 0.22 raises
    `KeyError` removing those (CC-9)."""
    for gauge, labels in [*((g, (tenant, name)) for g in _CONNECTOR_GAUGES),
                          *((CONNECTOR_ITEMS, (tenant, name, kind)) for kind in CONNECTOR_KINDS),
                          *((CONNECTOR_FEED_MESSAGES, (tenant, name, kind)) for kind in FEED_KINDS)]:
        try:
            gauge.remove(*labels)
        except KeyError:
            pass


def render(pool=None, sample=None) -> tuple[bytes, str]:
    """`sample()` (the server) returns {"queues": {tenant_label: Ledger.operational_stats()},
    "webhooks": Scheduler.describe() or None, "onetrust": onetrust.status() or None, "not_ready": [tenant names],
    "queued": ledgers waiting to be prepared, "sample_age": seconds since the database part was sampled, None before
    the first}, so scrape-time gauges reflect the database and the scheduler."""
    if pool is not None:
        stats = pool.get_stats()
        _POOL_COLLECTOR.stats = stats
        POOL.labels("size").set(stats.get("pool_size", 0))
        POOL.labels("available").set(stats.get("pool_available", 0))
        POOL.labels("waiting").set(stats.get("requests_waiting", 0))
    if sample is not None:
        sampled = sample()
        if "sample_age" in sampled:
            METRICS_SAMPLE_AGE.set(-1 if sampled["sample_age"] is None else sampled["sample_age"])
        if sampled.get("sample_overdue") is not None:
            METRICS_SAMPLE_OVERDUE.set(sampled["sample_overdue"])
        if (ot := sampled.get("onetrust")) is not None and ot["success_age_seconds"] is not None:
            ONETRUST_SUCCESS_AGE.set(ot["success_age_seconds"])
            ONETRUST_INTERVAL.set(ot["interval_seconds"])
        queues = sampled.get("queues") or {}
        watched = any(stats.get("authz") is not None for stats in queues.values())  # one watcher row per deployment
        for tenant in _CONNECTOR_SERIES.keys() - queues.keys():  # a removed tenant's, no longer sampled
            for name in _CONNECTOR_SERIES.pop(tenant):
                _forget_connector(tenant, name)
        for tenant in _IMPORT_SERIES.keys() - queues.keys():
            for source in _IMPORT_SERIES.pop(tenant):
                _forget_import(tenant, source)
        for tenant, stats in queues.items():
            imports = stats.get("imports") or {}
            for source in _IMPORT_SERIES.get(tenant, set()) - imports.keys():
                _forget_import(tenant, source)
            _IMPORT_SERIES[tenant] = set(imports)
            for source, run in imports.items():
                IMPORT_SUCCESS_AGE.labels(tenant, source).set(run["success_age_seconds"])
                IMPORT_OK.labels(tenant, source).set(1 if run["outcome"] == "ok" else 0)
            listed = set(stats.get("connectors") or {})
            for name in _CONNECTOR_SERIES.get(tenant, set()) - listed:
                _forget_connector(tenant, name)
            _CONNECTOR_SERIES[tenant] = listed
            for name, c in (stats.get("connectors") or {}).items():
                if c.get("engine_readers"):
                    AUTHZ_MISSING.labels(tenant, name).set(0 if watched else 1)
                CONNECTOR_SUCCESS_AGE.labels(tenant, name).set(c["success_age_seconds"])
                CONNECTOR_INTERVAL.labels(tenant, name).set(c["interval_seconds"])
                if c["outcome"] is not None:
                    CONNECTOR_OK.labels(tenant, name).set(1 if c["outcome"] == "ok" else 0)
                    for kind in CONNECTOR_KINDS:
                        CONNECTOR_ITEMS.labels(tenant, name, kind).set((c["last"] or {}).get(kind) or 0)
                if c.get("cursor_age_seconds") is not None:
                    CONNECTOR_CURSOR_AGE.labels(tenant, name).set(c["cursor_age_seconds"])
                    CONNECTOR_LAPSES.labels(tenant, name).set(c["lapses"])
                    CONNECTOR_DIRTY.labels(tenant, name).set(c["dirty_items"])
                    if c.get("parked_items") is not None:
                        CONNECTOR_PARKED.labels(tenant, name).set(c["parked_items"])
                    CONNECTOR_DIRTY_OLDEST.labels(tenant, name).set(c["dirty_oldest_seconds"])
                    if c.get("full_every_seconds"):
                        CONNECTOR_FULL_EVERY.labels(tenant, name).set(c["full_every_seconds"])
                    if c.get("full_sync_age_seconds") is not None:
                        CONNECTOR_FULL_AGE.labels(tenant, name).set(c["full_sync_age_seconds"])
                    last = c.get("last") or {}
                    if last.get("feed_received") is not None:  # a report from before BZ-18 has none of these
                        CONNECTOR_FEED_MESSAGES.labels(tenant, name, "received").set(last["feed_received"])
                        CONNECTOR_FEED_MESSAGES.labels(tenant, name, "unnamed").set(last.get("feed_unnamed") or 0)
                        CONNECTOR_FEED_CAPPED.labels(tenant, name).set(1 if last.get("feed_end") == "time" else 0)
                    if (c.get("last_full") or {}).get("feed_missed") is not None:
                        CONNECTOR_FEED_MISSED.labels(tenant, name).set(c["last_full"]["feed_missed"])
                    else:  # a full sync that didn't count (CD-3): absent, as after a restart, not the last count
                        try:
                            CONNECTOR_FEED_MISSED.remove(tenant, name)
                        except KeyError:  # never set, on prometheus_client before 0.22 (CC-9)
                            pass
            if (w := stats.get("authz")) is not None:
                AUTHZ_CURSOR_AGE.labels(w["engine"]).set(w["cursor_age_seconds"])
                AUTHZ_POLL.labels(w["engine"]).set(w["poll_seconds"])
                AUTHZ_DIRTY.labels(w["engine"]).set(w["dirty_objects"])
                AUTHZ_DIRTY_OLDEST.labels(w["engine"]).set(w["dirty_oldest_seconds"])
                AUTHZ_LAPSES.labels(w["engine"]).set(w["lapses"])
                if w["last_reconcile_seconds"] is not None:
                    AUTHZ_RECONCILE_SECONDS.labels(w["engine"]).set(w["last_reconcile_seconds"])
                _AUTHZ_COLLECTOR.changes[w["engine"]] = dict(w["changes"])
            if (p := stats.get("pii")) is not None:
                PII_PROPOSED.labels(tenant).set(p["candidates_proposed"])
                PII_PROPOSED_OLDEST.labels(tenant).set(p["candidates_oldest_seconds"])
            if (held := stats.get("scanner_held_oldest_seconds")) is not None:
                SCANNER_HELD_OLDEST.labels(tenant).set(held)
            if (d := stats.get("dsr")) is not None:
                DSR_DUE_OLDEST.labels(tenant).set(d["due_oldest_seconds"])
                DSR_UNREPORTED_OLDEST.labels(tenant).set(d["unreported_oldest_seconds"])
            REDERIVE_PENDING.labels(tenant).set(stats["rederive_pending"])
            REDERIVE_OLDEST.labels(tenant).set(stats["rederive_oldest_seconds"])
            VECTORS_KEPT_OUT.labels(tenant).set(stats.get("vectors_unopened") or 0)
            if stats.get("webhook_pending") is not None:
                WEBHOOK_PENDING.labels(tenant).set(stats["webhook_pending"])
                WEBHOOK_LAG.labels(tenant).set(stats["webhook_lag_seconds"])
            if stats.get("chain_pending") is not None:
                CHAIN_PENDING.labels(tenant).set(stats["chain_pending"])
                CHAIN_LAG.labels(tenant).set(stats["chain_lag_seconds"])
            if stats.get("webhook_dead_letters") is not None:
                WEBHOOK_DEAD.labels(tenant).set(stats["webhook_dead_letters"])
                WEBHOOK_RETRY.labels(tenant).set(stats["webhook_retry_seconds"])
            for sink, s in (stats.get("siem") or {}).items():
                SIEM_PENDING.labels(tenant, sink).set(s["pending"])
                SIEM_LAG.labels(tenant, sink).set(s["lag_seconds"])
                SIEM_DEAD.labels(tenant, sink).set(s["dead_letters"])
                SIEM_RETRY.labels(tenant, sink).set(s["retry_seconds"])
            for sink, s in (stats.get("answer_spans") or {}).items():  # the default schema's only
                SPANS_PENDING.labels(sink).set(s["pending"])
                SPANS_LAG.labels(sink).set(s["lag_seconds"])
                SPANS_DEAD.labels(sink).set(s["dead_letters"])
                SPANS_RETRY.labels(sink).set(s["retry_seconds"])
                SPANS_ERASURES_REFUSED.labels(sink).set(s.get("erasures_refused", 0))
            lineage = stats.get("openlineage")  # the default schema's only
            if lineage:
                LINEAGE_PENDING.set(lineage["pending"])
                LINEAGE_LAG.set(lineage["lag_seconds"])
                LINEAGE_DEAD.set(lineage["dead_letters"])
                LINEAGE_RETRY.set(lineage["retry_seconds"])
        if (not_ready := sampled.get("not_ready")) is not None:
            NOT_READY.set(len(not_ready))
        if (synchronous := sampled.get("replication")) is not None:
            SYNCHRONOUS_REPLICATION.set(synchronous)
        if (queued := sampled.get("queued")) is not None:
            PREPARE_QUEUE.set(queued)
        hooks = sampled.get("webhooks")
        if hooks is not None:
            WEBHOOK_UP.labels("scheduler").set(1 if hooks["alive"] else 0)
    return generate_latest(REGISTRY), CONTENT_TYPE_LATEST
