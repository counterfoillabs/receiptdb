"""The Helm chart renders, and its Service and PDB select only the API pods."""

import hashlib
import re
import shutil
import subprocess
import textwrap
from pathlib import Path

import pytest

yaml = pytest.importorskip("yaml")
CHART = Path(__file__).resolve().parent.parent / "deploy" / "helm" / "receiptdb"


def render(*sets: str) -> dict:
    if not shutil.which("helm"):
        pytest.skip("helm not installed")
    args = [a for s in sets for a in ("--set", s)]
    out = subprocess.run(["helm", "template", "t", str(CHART), *args], check=True, capture_output=True, text=True).stdout
    return {(d["kind"], d["metadata"]["name"]): d for d in yaml.safe_load_all(out) if d}


def test_api_and_jobs():
    docs = render("jobs[0].name=retention", "jobs[0].schedule=0 3 * * *",
                  "jobs[0].args={receipt,retention,--kind,answer,--older-than-days,365}")
    deploy, svc = docs["Deployment", "t-receiptdb"], docs["Service", "t-receiptdb"]
    pdb, job = docs["PodDisruptionBudget", "t-receiptdb"], docs["CronJob", "t-receiptdb-retention"]
    api_labels = deploy["spec"]["template"]["metadata"]["labels"]
    job_labels = job["spec"]["jobTemplate"]["spec"]["template"]["metadata"]["labels"]
    for selector in (svc["spec"]["selector"], pdb["spec"]["selector"]["matchLabels"],
                     deploy["spec"]["selector"]["matchLabels"]):
        assert selector.items() <= api_labels.items() and not selector.items() <= job_labels.items()
    command = job["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]["command"]
    assert command[-1] == "365" and all(isinstance(c, str) for c in command)
    container = deploy["spec"]["template"]["spec"]["containers"][0]
    assert container["envFrom"] == [{"secretRef": {"name": "receiptdb"}}]
    assert container["securityContext"]["runAsUser"] == 10001
    assert container["readinessProbe"]["httpGet"]["path"] == "/ready"      # the database answers
    # FZ-10: /ready waits up to 2 s for a connection and retries once; the kubelet's default 1 s would cut it short
    assert container["readinessProbe"]["timeoutSeconds"] == 5
    assert container["livenessProbe"]["httpGet"]["path"] == "/health"      # an outage doesn't restart pods


def test_each_connector_with_a_feed_runs_as_a_watcher_deployment():
    """M4-02 (ADR-0030): a `connectors:` entry is a Deployment of one replica running `receipt-ee sync … --watch`, with
    the jobs' env (jobEnv over env), a grace period for one batch, and labels the API's Service and PDB don't select."""
    docs = render("connectors[0].name=drive-eng", "connectors[0].args={receipt-ee,sync,gdrive,--folder-ids,F1,--name,drive-eng}",
                  "connectors[1].name=sp-legal", "connectors[1].args={receipt-ee,sync,sharepoint,d1,--watch}",
                  "connectors[1].terminationGracePeriodSeconds=300", "connectors[1].livenessSeconds=1800",
                  "connectors[1].resources.requests.memory=2Gi", "jobEnv.RECEIPTDB_LOG_FORMAT=json")
    drive = docs["Deployment", "t-receiptdb-drive-eng"]
    assert drive["spec"]["replicas"] == 1 and drive["spec"]["strategy"]["type"] == "Recreate"
    pod = drive["spec"]["template"]["spec"]
    (c,) = pod["containers"]
    assert c["command"] == ["receipt-ee", "sync", "gdrive", "--folder-ids", "F1", "--name", "drive-eng", "--watch",
                            "--alive-file", "/tmp/receiptdb-alive"]
    # BZ-16: a pass stuck on one call is restarted once the file it touches is older than livenessSeconds (900)
    probe = c["livenessProbe"]
    assert probe["exec"]["command"][:2] == ["python", "-c"] and "'/tmp/receiptdb-alive') > 900)" in probe["exec"]["command"][2]
    assert probe["initialDelaySeconds"] == 900 and probe["failureThreshold"] == 1
    assert {"name": "RECEIPTDB_LOG_FORMAT", "value": "json"} in c["env"] and pod["terminationGracePeriodSeconds"] == 120
    # M4-28 (BZ-6): connectorResources unless the entry sets its own; requests only, from the measured model and pass
    assert c["resources"] == {"requests": {"cpu": "100m", "memory": "768Mi"}}
    labels = drive["spec"]["template"]["metadata"]["labels"]
    assert labels["app.kubernetes.io/component"] == "connector" and labels["receiptdb.io/connector"] == "drive-eng"
    sp = docs["Deployment", "t-receiptdb-sp-legal"]
    assert sp["spec"]["template"]["spec"]["containers"][0]["command"].count("--watch") == 1
    assert sp["spec"]["template"]["spec"]["terminationGracePeriodSeconds"] == 300
    assert sp["spec"]["template"]["spec"]["containers"][0]["resources"] == {"requests": {"memory": "2Gi"}}
    assert "> 1800)" in sp["spec"]["template"]["spec"]["containers"][0]["livenessProbe"]["exec"]["command"][2]
    api = docs["Service", "t-receiptdb"]["spec"]["selector"]
    assert api["app.kubernetes.io/component"] == "api"  # never a watcher's pod
    assert not any(n.endswith(("drive-eng", "sp-legal")) for k, n in render() if k == "Deployment")


def test_the_authz_watcher_is_one_deployment_when_enabled():
    """M4-06 (ADR-0025): `authzWatch.enabled` runs `receipt-ee authz watch` as one replica (Recreate), with the API's
    secret and env (RECEIPTDB_AUTHZ_ENGINE and its settings) and its own args; off by default."""
    assert not any(k[0] == "Deployment" and k[1].endswith("authz-watch") for k in render())
    docs = render("authzWatch.enabled=true", "authzWatch.args={--poll,30}", "authzWatch.resources.requests.cpu=50m")
    dep = docs["Deployment", "t-receiptdb-authz-watch"]
    assert dep["spec"]["replicas"] == 1 and dep["spec"]["strategy"]["type"] == "Recreate"
    pod = dep["spec"]["template"]["spec"]
    (container,) = pod["containers"]
    assert container["command"] == ["receipt-ee", "authz", "watch", "--poll", "30"]
    assert container["resources"]["requests"]["cpu"] == "50m" and pod["terminationGracePeriodSeconds"] == 60
    assert [e["secretRef"]["name"] for e in container["envFrom"]] == ["receiptdb"]


def test_the_api_pods_hold_source_tokens_only_while_a_connector_is_rechecked():
    """M4-03 (ADR-0031): `connectorSecret` reaches the watchers and the `receipt-ee sync` CronJobs always, and the API
    pods only while a `connectors:` entry sets `recheck` (which passes --recheck) or recheckInApi says a CronJob does."""
    def env_from(doc, job=False):
        pod = doc["spec"]["jobTemplate"]["spec"]["template"]["spec"] if job else doc["spec"]["template"]["spec"]
        return [e["secretRef"]["name"] for e in pod["containers"][0]["envFrom"]]
    sets = ("connectorSecret=sources", "connectors[0].name=sp", "connectors[0].args={receipt-ee,sync,sharepoint,d1}",
            "jobs[0].name=sync-conf", "jobs[0].schedule=*/15 * * * *",
            "jobs[0].args={receipt-ee,sync,confluence,S,--space-principal,group:eng}",
            "jobs[1].name=retention", "jobs[1].schedule=0 3 * * *", "jobs[1].args={receipt,retention}")
    docs = render(*sets)
    assert env_from(docs["Deployment", "t-receiptdb"]) == ["receiptdb"]
    assert env_from(docs["Deployment", "t-receiptdb-sp"]) == ["receiptdb", "sources"]
    assert env_from(docs["CronJob", "t-receiptdb-sync-conf"], job=True) == ["receiptdb", "sources"]
    assert env_from(docs["CronJob", "t-receiptdb-retention"], job=True) == ["receiptdb"]  # housekeeping holds none
    assert "--recheck" not in docs["Deployment", "t-receiptdb-sp"]["spec"]["template"]["spec"]["containers"][0]["command"]
    docs = render(*sets, "connectors[0].recheck=behind")
    api = docs["Deployment", "t-receiptdb"]["spec"]["template"]["spec"]
    assert env_from(docs["Deployment", "t-receiptdb"]) == ["receiptdb", "sources"]
    assert [e["secretRef"]["name"] for e in api["initContainers"][0]["envFrom"]] == ["receiptdb"]  # the migration's
    assert docs["Deployment", "t-receiptdb-sp"]["spec"]["template"]["spec"]["containers"][0]["command"][-2:] == \
        ["--recheck", "behind"]
    assert env_from(render(*sets, "recheckInApi=true")["Deployment", "t-receiptdb"]) == ["receiptdb", "sources"]
    assert env_from(render("connectors[0].name=sp", "connectors[0].args={receipt-ee,sync,sharepoint,d1}",
                           "connectors[0].recheck=always")["Deployment", "t-receiptdb"]) == ["receiptdb"]  # none set


def test_version_matches_the_release():
    from receiptdb import __version__
    chart = yaml.safe_load((CHART / "Chart.yaml").read_text())
    assert chart["appVersion"] == chart["version"] == __version__


def test_the_index_job_runs_at_each_install_and_upgrade_without_holding_the_release():
    """FZ-9: a plain Job per revision, not a hook, so `helm upgrade` never waits for a long first build (and
    `--atomic` never rolls back over one); kept when the next revision drops it, so no upgrade interrupts a build,
    and removed by its TTL; the schema brought to this release's version first; Argo CD's PostSync hook."""
    docs = render()
    job = docs["Job", "t-receiptdb-index-1"]
    notes = job["metadata"]["annotations"]
    assert not any(k.startswith("helm.sh/hook") for k in notes)
    assert notes["helm.sh/resource-policy"] == "keep"
    assert notes["argocd.argoproj.io/hook"] == "PostSync"
    assert notes["argocd.argoproj.io/hook-delete-policy"] == "BeforeHookCreation"
    assert job["spec"]["ttlSecondsAfterFinished"] == 86400
    assert job["spec"]["activeDeadlineSeconds"] == 21600  # one that never finishes is stopped, then removed by its TTL
    unbounded = render("indexJob.activeDeadlineSeconds=0")["Job", "t-receiptdb-index-1"]
    assert "activeDeadlineSeconds" not in unbounded["spec"]
    pod = job["spec"]["template"]
    assert pod["spec"]["containers"][0]["command"] == ["receipt", "index", "build", "--all-tenants"]
    assert pod["spec"]["containers"][0]["envFrom"] == [{"secretRef": {"name": "receiptdb"}}]
    assert [c["command"] for c in pod["spec"]["initContainers"]] == [["receipt", "migrate"]]
    assert "initContainers" not in render("migrate.initContainer=false")["Job", "t-receiptdb-index-1"]["spec"]["template"]["spec"]
    svc = docs["Service", "t-receiptdb"]
    assert not svc["spec"]["selector"].items() <= pod["metadata"]["labels"].items()   # never gets traffic
    assert ("Job", "t-receiptdb-index-1") not in render("indexJob.enabled=false")


def test_an_init_container_upgrades_the_schema_before_the_api_starts():
    """M4-12 (AY-7): `receipt migrate` in an init container, which no probe times; the API's own env and secret."""
    pod = render()["Deployment", "t-receiptdb"]["spec"]["template"]["spec"]
    (init,) = pod["initContainers"]
    assert init["name"] == "migrate" and init["command"] == ["receipt", "migrate"]
    assert init["envFrom"] == pod["containers"][0]["envFrom"] and init["env"] == pod["containers"][0]["env"]
    assert not {"startupProbe", "livenessProbe", "readinessProbe"} & init.keys()
    assert "initContainers" not in render("migrate.initContainer=false")["Deployment", "t-receiptdb"]["spec"]["template"]["spec"]


def test_the_alerts_are_opt_in():
    """M3-26: a PrometheusRule (the Prometheus Operator's CRD) only when asked for (its key-destruction alert gone with
    the pending path, M5-09 F2 B); M4-01: alerting on a connector that hasn't synced for N of its intervals; M4-11:
    and on a OneTrust poller that hasn't succeeded for N of its intervals; M4-13 (AY-17): and on a tenant's chain lag, a
    webhook's lag, and a ledger whose preparation keeps failing; M4-03: a live recheck at the source that fails, or can't
    be built; M4-26 (BZ-25): an erasure an LLM observability tool refused, and an answer-span sink's lag; M4-29 (BZ-18):
    an object store's queue missing changes at two full syncs in a row; M4-31 (BZ-26): a detector's proposal nobody has
    decided."""
    assert not any(kind == "PrometheusRule" for kind, _ in render())
    docs = render("prometheusRule.enabled=true", "prometheusRule.labels.release=kps",
                  "prometheusRule.connectorMissedIntervals=5",
                  "prometheusRule.onetrustMissedIntervals=4", "prometheusRule.chainLagSeconds=120",
                  "prometheusRule.webhookLagSeconds=900", "prometheusRule.recheckFailingShare=0.1",
                  "prometheusRule.answerSpansLagSeconds=1800", "prometheusRule.connectorErrorsFor=12h")
    rule = docs["PrometheusRule", "t-receiptdb"]
    assert rule["metadata"]["labels"]["release"] == "kps"
    by_name = {r["alert"]: r for r in rule["spec"]["groups"][0]["rules"]}
    sync, errors, stuck, missed, authz_overdue, authz_stuck, authz_missing, failing, unconfigured, overloaded, onetrust, chain, \
        webhook, not_applied, spans_lag, not_ready, candidates = (by_name["ReceiptDB" + n] for n in (
            "ConnectorSyncOverdue", "ConnectorSyncErrors", "ConnectorDirtyStuck",
            "ConnectorFeedMissed", "AuthzWatchOverdue", "AuthzDirtyStuck", "AuthzWatchMissing", "RecheckFailing",
            "RecheckUnconfigured", "RecheckOverloaded", "OneTrustPollOverdue", "ChainLagging", "WebhookLagging",
            "ErasureNotApplied", "AnswerSpansLagging", "TenantNotReady", "PiiCandidatesWaiting"))
    assert len(by_name) == 28  # these seventeen, M5-22's five, M5-58's and FZ-4/5/8's four, GH-4's stale sample; the import and re-derivation alerts when set
    assert "ReceiptDBKeyDestructionPending" not in by_name  # no key destruction waits (M5-09 F2 B)
    behind = by_name["ReceiptDBKeyStoreBehind"]  # M5-58: writes refused until the key store is restored
    assert behind["expr"] == "max by (namespace, schema) (receiptdb_key_store_behind) > 0" and behind["for"] == "1m"
    assert behind["labels"]["severity"] == "critical" and "accept-loss" in behind["annotations"]["description"]
    assert "runbook_url" not in behind["annotations"]  # the Enterprise key-store page comes with its drill
    assert sync["alert"] == "ReceiptDBConnectorSyncOverdue"
    assert sync["expr"] == ("max by (namespace, tenant, connector) (receiptdb_connector_success_age_seconds / "
                            "receiptdb_connector_interval_seconds) > 5")
    assert "{{ $labels.connector }}" in sync["annotations"]["summary"]
    # Review CE-4: the outcomes M4-35 added, a full sync whose every document failed and a pass waiting on the backstop
    assert "every document failed" in sync["annotations"]["description"]
    assert "backstop_due" in sync["annotations"]["description"]
    # M4-28: what moves the clock, and what holds it until someone acts (CB-1)
    assert "interleaved passes" in sync["annotations"]["description"] and "parked_items" in sync["annotations"]["description"]
    assert errors["alert"] == "ReceiptDBConnectorSyncErrors" and errors["for"] == "12h"  # M4-35, BZ-12
    assert errors["expr"] == ('max by (namespace, tenant, connector) (receiptdb_connector_last_sync_items{kind="errors"}) '
                              "> 0")
    assert stuck["alert"] == "ReceiptDBConnectorDirtyStuck"  # M4-02: an item a change feed marked, failing for N full syncs
    assert stuck["expr"] == ("max by (namespace, tenant, connector) (receiptdb_connector_dirty_oldest_seconds / "
                             "receiptdb_connector_full_every_seconds) > 5")
    assert missed["alert"] == "ReceiptDBConnectorFeedMissed" and missed["for"] == "25h"
    assert missed["expr"] == "max by (namespace, tenant, connector) (receiptdb_connector_feed_missed) > 0"
    assert authz_overdue["alert"] == "ReceiptDBAuthzWatchOverdue" and authz_overdue["for"] == "5m"  # M4-06
    assert authz_overdue["expr"] == ("max by (namespace, engine) (receiptdb_authz_watch_cursor_age_seconds / "
                                     "receiptdb_authz_watch_poll_seconds) > 5")
    assert authz_stuck["alert"] == "ReceiptDBAuthzDirtyStuck" and authz_stuck["for"] == "15m"
    assert authz_stuck["expr"] == ("max by (namespace, engine) (receiptdb_authz_watch_dirty_oldest_seconds / "
                                   "receiptdb_authz_watch_poll_seconds) > 5")
    assert "waiting_on_sync" in authz_stuck["annotations"]["description"]
    assert authz_missing["alert"] == "ReceiptDBAuthzWatchMissing" and authz_missing["for"] == "15m"  # review BR-10
    assert authz_missing["expr"] == "max by (namespace, tenant, connector) (receiptdb_authz_watch_missing) > 0"
    assert failing["alert"] == "ReceiptDBRecheckFailing" and failing["for"] == "10m"  # M4-03: no answer from a source
    assert failing["expr"] == ('sum by (namespace, tenant, connector) (rate(receiptdb_recheck_total{outcome=~"error|timeout|'
                               'throttled"}[5m])) / sum by (namespace, tenant, connector) (rate(receiptdb_recheck_total[5m])) > 0.1')
    assert unconfigured["alert"] == "ReceiptDBRecheckUnconfigured" and "for" not in unconfigured  # at once
    assert unconfigured["expr"] == ('sum by (namespace, tenant, connector) (increase(receiptdb_recheck_total{outcome='
                                    '"unconfigured"}[5m])) > 0')
    assert overloaded["alert"] == "ReceiptDBRecheckOverloaded" and overloaded["for"] == "5m"  # decision 42: 503s at capacity
    assert overloaded["expr"] == 'sum by (namespace) (rate(receiptdb_recheck_total{outcome="overloaded"}[5m])) > 0'
    assert "RECEIPTDB_RECHECK_CONCURRENCY" in overloaded["annotations"]["description"]
    assert "waits its Retry-After" not in failing["annotations"]["description"]
    assert onetrust["alert"] == "ReceiptDBOneTrustPollOverdue"
    assert onetrust["expr"] == ("max by (namespace) (receiptdb_onetrust_success_age_seconds / "
                                "receiptdb_onetrust_interval_seconds) > 4")
    assert chain["alert"] == "ReceiptDBChainLagging"
    assert chain["expr"] == "max by (namespace, tenant) (receiptdb_chain_lag_seconds) > 120"
    assert webhook["alert"] == "ReceiptDBWebhookLagging"
    assert webhook["expr"] == "max by (namespace, tenant) (receiptdb_webhook_lag_seconds) > 900"
    assert "{{ $labels.tenant }}" in chain["annotations"]["summary"] and "{{ $labels.tenant }}" in webhook["annotations"]["summary"]
    # The 0.7 gate, BZ-25: an erasure a tool refused to apply, and a sink whose erasures wait behind its lag.
    assert not_applied["alert"] == "ReceiptDBErasureNotApplied" and not_applied["for"] == "5m"
    assert not_applied["expr"] == "max by (namespace, sink) (receiptdb_answer_spans_erasures_refused) > 0"
    assert spans_lag["alert"] == "ReceiptDBAnswerSpansLagging" and spans_lag["for"] == "5m"
    assert spans_lag["expr"] == "max by (namespace, sink) (receiptdb_answer_spans_lag_seconds) > 1800"
    assert "{{ $labels.sink }}" in not_applied["annotations"]["summary"] and "{{ $labels.sink }}" in spans_lag["annotations"]["summary"]
    assert not_ready["alert"] == "ReceiptDBTenantNotReady"
    assert not_ready["expr"] == "max by (namespace) (receiptdb_tenants_not_ready) > 0"
    # M4-31, BZ-26: a detector's proposal nobody has decided for a week (the default).
    assert candidates["alert"] == "ReceiptDBPiiCandidatesWaiting" and candidates["for"] == "1h"
    assert candidates["expr"] == "max by (namespace, tenant) (receiptdb_pii_candidates_oldest_seconds) > 604800"


def test_the_import_alert_renders_only_when_set():
    """BZ-30: a scheduled import whose last ok run is too old alerts, only when `importSuccessAgeSeconds` is set (a
    one-off import, with no next run, would otherwise alert for ever)."""
    rules = render("prometheusRule.enabled=true")["PrometheusRule", "t-receiptdb"]["spec"]["groups"][0]["rules"]
    assert not any(r["alert"] == "ReceiptDBImportOverdue" for r in rules)
    rules = render("prometheusRule.enabled=true", "prometheusRule.importSuccessAgeSeconds=172800")[
        "PrometheusRule", "t-receiptdb"]["spec"]["groups"][0]["rules"]
    [rule] = [r for r in rules if r["alert"] == "ReceiptDBImportOverdue"]
    assert rule["expr"] == "max by (namespace, tenant, source) (receiptdb_import_success_age_seconds) > 172800"
    assert "{{ $labels.source }}" in rule["annotations"]["summary"]
    assert rule["annotations"]["runbook_url"].endswith("/imports.md")  # the steps are the page's (M5-22)


def test_the_rederive_alert_renders_only_when_set():
    """M5-22 (FO-6): the re-derivation queue is drained by the deployment's own worker, which most don't run, so its
    alert renders only when `rederiveOldestSeconds` is set, as the import alert does."""
    rules = render("prometheusRule.enabled=true")["PrometheusRule", "t-receiptdb"]["spec"]["groups"][0]["rules"]
    assert not any(r["alert"] == "ReceiptDBRederiveBacklog" for r in rules)
    rules = render("prometheusRule.enabled=true", "prometheusRule.rederiveOldestSeconds=3600")[
        "PrometheusRule", "t-receiptdb"]["spec"]["groups"][0]["rules"]
    [rule] = [r for r in rules if r["alert"] == "ReceiptDBRederiveBacklog"]
    assert rule["expr"] == "max by (namespace, tenant) (receiptdb_rederive_queue_oldest_seconds) > 3600"
    assert rule["for"] == "15m" and rule["labels"]["severity"] == "warning"
    assert rule["annotations"]["runbook_url"].endswith("/rederive.md")


def test_m5_22s_alerts():
    """M5-22 (decided 4, FO-1, FO-2, FO-7, FO-13): webhook dead letters, every replica's delivery thread down (no
    `absent`: the gauge exists only where a source runs), a scanner's oldest hold, and deferred DSRs that can lose their
    deadline; each severity and `for` as decided, each threshold the values'."""
    rules = {r["alert"]: r for r in render(
        "prometheusRule.enabled=true", "prometheusRule.scannerHoldsSeconds=7200", "prometheusRule.dsrDueSeconds=86400",
        "prometheusRule.dsrUnreportedSeconds=600")["PrometheusRule", "t-receiptdb"]["spec"]["groups"][0]["rules"]}
    want = {
        "ReceiptDBWebhookDeadLetters": ("max by (namespace, tenant) (receiptdb_webhook_dead_letters) > 0", "15m",
                                        "warning", "webhooks"),
        "ReceiptDBWebhookDelivererDown": ("max by (namespace) (receiptdb_webhook_deliverer_up) == 0", "10m",
                                          "critical", "webhooks"),
        "ReceiptDBScannerHolds": ("max by (namespace, tenant) (receiptdb_scanner_held_oldest_seconds) > 7200", "15m",
                                  "warning", "quarantine"),
        "ReceiptDBDsrDue": ("max by (namespace, tenant) (receiptdb_dsr_requests_due_oldest_seconds) > 86400", "15m",
                            "warning", "dsr-deferred"),
        "ReceiptDBMetricsSampleStale": (
            "max by (namespace) (receiptdb_metrics_sample_overdue_seconds) > 240", "1m", "warning",
            "database-failover"),
        "ReceiptDBDsrUnreported": ("max by (namespace, tenant) (receiptdb_dsr_requests_unreported_oldest_seconds) > 600",
                                   "15m", "warning", "dsr-deferred"),
    }
    for name, (expr, for_, severity, slug) in want.items():
        r = rules[name]
        assert (r["expr"], r["for"], r["labels"]["severity"]) == (expr, for_, severity), name
        assert r["annotations"]["runbook_url"].endswith(f"/{slug}.md"), name
    defaults = yaml.safe_load((CHART / "values.yaml").read_text())["prometheusRule"]
    assert (defaults["scannerHoldsSeconds"], defaults["dsrDueSeconds"], defaults["dsrUnreportedSeconds"],
            defaults["rederiveOldestSeconds"]) == (86400, 172800, 3600, 0)


def test_runbook_urls_default_to_the_release_and_take_an_override():
    """M5-22 (decided 7, FO-9): the release's own pages by default (the chart's appVersion, which values can't carry);
    an override, a mirror behind the firewall, as given."""
    version = yaml.safe_load((CHART / "Chart.yaml").read_text())["appVersion"]
    rules = render("prometheusRule.enabled=true")["PrometheusRule", "t-receiptdb"]["spec"]["groups"][0]["rules"]
    urls = {r["alert"]: r["annotations"]["runbook_url"] for r in rules if "runbook_url" in r["annotations"]}
    assert urls["ReceiptDBWebhookLagging"] == (
        f"https://github.com/counterfoillabs/receiptdb/blob/v{version}/docs/runbooks/webhooks.md")
    rules = render("prometheusRule.enabled=true", "prometheusRule.runbookBaseUrl=https://wiki.corp.example/runbooks/")[
        "PrometheusRule", "t-receiptdb"]["spec"]["groups"][0]["rules"]
    urls = {r["alert"]: r["annotations"]["runbook_url"] for r in rules if "runbook_url" in r["annotations"]}
    assert urls["ReceiptDBWebhookLagging"] == "https://wiki.corp.example/runbooks/webhooks.md"
    assert all(version not in u for u in urls.values())


def test_community_descriptions_are_the_meaning():
    """M5-22 (decided 8, FO-11): an alert with a page says what it means in its description, and its page holds the
    steps: no command, at most 240 characters, so the steps can't creep back into the chart."""
    rules = render("prometheusRule.enabled=true", "prometheusRule.importSuccessAgeSeconds=1",
                   "prometheusRule.rederiveOldestSeconds=1")["PrometheusRule", "t-receiptdb"]["spec"]["groups"][0]["rules"]
    linked = [r for r in rules if "runbook_url" in r["annotations"]]
    assert len(linked) == 18
    for r in linked:
        d = r["annotations"]["description"]
        assert len(d) <= 240 and "`" not in d and "receipt-ee" not in d, r["alert"]


def render_file(values: Path, *sets: str) -> dict:
    """`render` with a values file."""
    if not shutil.which("helm"):
        pytest.skip("helm not installed")
    args = [a for s in sets for a in ("--set", s)]
    out = subprocess.run(["helm", "template", "t", str(CHART), "-f", str(values), *args], check=True,
                         capture_output=True, text=True).stdout
    return {(d["kind"], d["metadata"]["name"]): d for d in yaml.safe_load_all(out) if d}


EXAMPLES = CHART.parent / "examples"
JOB = "jobs[0].name=anchor-log", "jobs[0].schedule=0 * * * *", "jobs[0].args={receipt-ee,anchor-log}"
# What a read-only root leaves writable (GB-19): every ReceiptDB pod's, and the Presidio analyzer's.
WRITABLE_VOLUMES = [{"name": "receiptdb-tmp", "emptyDir": {}}, {"name": "receiptdb-cache", "emptyDir": {}}]
WRITABLE_MOUNTS = [{"name": "receiptdb-tmp", "mountPath": "/tmp"},
                   {"name": "receiptdb-cache", "mountPath": "/home/receipt/.cache"}]
PRESIDIO_VOLUMES = [{"name": "tmp", "emptyDir": {}}, {"name": "home", "emptyDir": {}}]
PRESIDIO_MOUNTS = [{"name": "tmp", "mountPath": "/tmp"}, {"name": "home", "mountPath": "/home/presidio"}]


def pods(docs: dict) -> dict:
    """The API's, the index Job's and a CronJob's pod templates."""
    return {"api": docs["Deployment", "t-receiptdb"]["spec"]["template"],
            "index": docs["Job", "t-receiptdb-index-1"]["spec"]["template"],
            "cron": docs["CronJob", "t-receiptdb-anchor-log"]["spec"]["jobTemplate"]["spec"]["template"]}


def env_of(pod: dict) -> dict:
    return {e["name"]: e.get("value", e.get("valueFrom")) for e in pod["spec"]["containers"][0]["env"]}


WATCHERS = "connectors[0].name=drive", "connectors[0].args={receipt-ee,sync,gdrive}", "authzWatch.enabled=true"


def watcher_pods(docs: dict) -> dict:
    """The connector watcher's and the authorization watcher's pod templates (rendered with WATCHERS)."""
    return {"connector": docs["Deployment", "t-receiptdb-drive"]["spec"]["template"],
            "authz": docs["Deployment", "t-receiptdb-authz-watch"]["spec"]["template"]}


def test_the_vault_agent_values_render_files_and_never_a_sidecar_beside_a_job():
    """ADR-0029 point 7 (D-2): every secret from files the Agent renders, no envFrom; the API pods run the Agent as a
    sidecar and call its listener (agent auth), the Jobs run it as an init container only (V-5) and log in themselves.
    The watchers run it as a sidecar (M4-36, CE-7): an init container would render a rotated DSN once."""
    docs = render_file(EXAMPLES / "vault-agent.yaml", *JOB, *WATCHERS)
    assert docs["ServiceAccount", "receiptdb"]
    p = pods(docs) | watcher_pods(docs)
    for name, pod in p.items():
        container = pod["spec"]["containers"][0]
        assert pod["spec"]["serviceAccountName"] == "receiptdb" and "envFrom" not in container, name
        assert pod["spec"]["automountServiceAccountToken"] is True, name   # the Agent logs in with it
        assert env_of(pod)["RECEIPTDB_DSN_FILE"] == "/vault/secrets/dsn", name
        assert pod["metadata"]["annotations"]["vault.hashicorp.com/agent-inject"] == "true", name
    assert "vault.hashicorp.com/agent-pre-populate-only" not in p["api"]["metadata"]["annotations"]
    assert env_of(p["api"])["RECEIPTDB_VAULT_AUTH"] == "agent"
    for job in ("index", "cron"):
        assert p[job]["metadata"]["annotations"]["vault.hashicorp.com/agent-pre-populate-only"] == "true"
        assert env_of(p[job])["RECEIPTDB_VAULT_AUTH"] == "kubernetes" and env_of(p[job])["VAULT_ADDR"].startswith("https://")
    for watcher in ("connector", "authz"):
        annotations = p[watcher]["metadata"]["annotations"]
        assert "vault.hashicorp.com/agent-pre-populate-only" not in annotations, watcher
        assert annotations == p["api"]["metadata"]["annotations"], watcher   # the DSN template included
        assert env_of(p[watcher])["RECEIPTDB_VAULT_AUTH"] == "kubernetes", watcher   # jobEnv: no listener call


def test_the_csi_values_mount_one_volume_in_every_pod():
    docs = render_file(EXAMPLES / "vault-csi.yaml", *JOB)
    for name, pod in pods(docs).items():
        assert pod["spec"]["automountServiceAccountToken"] is True, name   # the Kubernetes login reads the token
        (volume,) = [v for v in pod["spec"]["volumes"] if v not in WRITABLE_VOLUMES]
        assert volume["csi"]["volumeAttributes"]["secretProviderClass"] == "receiptdb-vault", name
        (mount,) = [m for m in pod["spec"]["containers"][0]["volumeMounts"] if m not in WRITABLE_MOUNTS]
        assert mount["mountPath"] == "/mnt/secrets" and "envFrom" not in pod["spec"]["containers"][0], name
        assert env_of(pod)["RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT_FILE"] == "/mnt/secrets/master-key-ciphertext", name
    spc = yaml.safe_load((EXAMPLES / "vault-csi-secretproviderclass.yaml").read_text())
    assert {o["objectName"] for o in yaml.safe_load(spc["spec"]["parameters"]["objects"])} == {
        "dsn", "api-key", "license", "master-key-ciphertext"}


def test_the_watchers_take_the_jobs_annotations_until_their_own_are_set(tmp_path):
    """M4-36: watcherPodAnnotations unset renders the watchers as before it existed (jobPodAnnotations), set replaces
    them, {} gives none; the Jobs and the API keep their own either way."""
    before = render(*JOB, *WATCHERS, "jobPodAnnotations.j=x")
    assert all(pod["metadata"]["annotations"] == {"j": "x"} for pod in watcher_pods(before).values())
    assert "annotations" not in watcher_pods(render(*JOB, *WATCHERS))["connector"]["metadata"]
    own = render(*JOB, *WATCHERS, "jobPodAnnotations.j=x", "watcherPodAnnotations.w=y")
    assert all(pod["metadata"]["annotations"] == {"w": "y"} for pod in watcher_pods(own).values())
    assert pods(own)["index"]["metadata"]["annotations"] == pods(own)["cron"]["metadata"]["annotations"] == {"j": "x"}
    assert "annotations" not in pods(own)["api"]["metadata"]
    (empty := tmp_path / "values.yaml").write_text("watcherPodAnnotations: {}\n")   # --set can't say {}
    none = render_file(empty, *JOB, *WATCHERS, "jobPodAnnotations.j=x")
    assert all("annotations" not in pod["metadata"] for pod in watcher_pods(none).values())
    assert pods(none)["index"]["metadata"]["annotations"] == {"j": "x"}


def test_the_new_values_are_off_by_default_and_job_annotations_are_never_copied():
    docs = render(*JOB, "podAnnotations.a=b")
    assert not any(kind == "ServiceAccount" for kind, _ in docs)
    p = pods(docs)
    for name, pod in p.items():
        assert "serviceAccountName" not in pod["spec"] and pod["spec"]["volumes"] == WRITABLE_VOLUMES, name
        assert pod["spec"]["containers"][0]["envFrom"] == [{"secretRef": {"name": "receiptdb"}}], name
    assert p["api"]["metadata"]["annotations"] == {"a": "b"}
    assert "annotations" not in p["index"]["metadata"] and "annotations" not in p["cron"]["metadata"]
    named = pods(render(*JOB, "serviceAccount.name=existing"))
    assert all(pod["spec"]["serviceAccountName"] == "existing" for pod in named.values())


def test_the_retention_cronjob_completes_deferred_erasures_in_every_tenant_by_default():
    """M3-35 (AY-3): nothing but `receipt retention` completes an erasure a hold or a requirement deferred, so the chart
    schedules it, daily, without an age limit; `jobs:` stays the place for one."""
    docs = render()
    job = docs["CronJob", "t-receiptdb-retention-complete"]
    assert job["spec"]["schedule"] == "0 3 * * *" and job["spec"]["concurrencyPolicy"] == "Forbid"
    pod = job["spec"]["jobTemplate"]["spec"]["template"]
    container = pod["spec"]["containers"][0]
    assert container["command"] == ["receipt", "retention", "--complete-only", "--all-tenants"]
    assert container["envFrom"] == [{"secretRef": {"name": "receiptdb"}}]
    assert not docs["Service", "t-receiptdb"]["spec"]["selector"].items() <= pod["metadata"]["labels"].items()
    assert ("CronJob", "t-receiptdb-retention-complete") not in render("retentionJob.enabled=false")
    assert render("retentionJob.schedule=15 2 * * *")["CronJob", "t-receiptdb-retention-complete"]["spec"]["schedule"] == "15 2 * * *"


def test_the_presidio_analyzer_and_the_pii_scan_job():
    """M4-16: the optional analyzer at a pinned tag, every ReceiptDB container pointed at it unless env says otherwise,
    and the API's Service and PDB don't select its pods; the scan Job is off unless asked for."""
    assert not any(k[1].endswith(("-presidio", "-pii-scan")) for k in render())
    docs = render("pii.analyzer.enabled=true", "pii.scanJob.enabled=true", "pii.scanJob.args={--prefix,s3://b/}")
    analyzer, svc = docs["Deployment", "t-receiptdb-presidio"], docs["Service", "t-receiptdb-presidio"]
    image = analyzer["spec"]["template"]["spec"]["containers"][0]["image"]
    assert re.fullmatch(r"ghcr\.io/data-privacy-stack/presidio-analyzer:2\.2\.364@sha256:[0-9a-f]{64}", image), image  # GB-20
    unpinned = render("pii.analyzer.enabled=true", "pii.analyzer.image.digest=")["Deployment", "t-receiptdb-presidio"]
    assert unpinned["spec"]["template"]["spec"]["containers"][0]["image"] == "ghcr.io/data-privacy-stack/presidio-analyzer:2.2.364"
    bad = subprocess.run(["helm", "template", "t", str(CHART), "--set", "pii.analyzer.enabled=true", "--set",
                          "pii.analyzer.image.digest=2.2.364"], capture_output=True, text=True)
    assert bad.returncode != 0 and "pii.analyzer.image.digest must be sha256:" in bad.stderr
    # A rollout leaves no gap (M4-30, ADR-0032's amendment, B): ready before the old pod stops.
    assert analyzer["spec"]["strategy"]["rollingUpdate"]["maxUnavailable"] == 0
    assert analyzer["spec"]["template"]["spec"]["containers"][0]["readinessProbe"]["httpGet"]["path"] == "/health"
    labels = analyzer["spec"]["template"]["metadata"]["labels"]
    assert svc["spec"]["selector"].items() <= labels.items()
    for api in (docs["Service", "t-receiptdb"]["spec"]["selector"],
                docs["PodDisruptionBudget", "t-receiptdb"]["spec"]["selector"]["matchLabels"]):
        assert not api.items() <= labels.items()
    for name in (("Deployment", "t-receiptdb"), ("Job", "t-receiptdb-pii-scan")):
        spec = docs[name]["spec"]["template"]["spec"]
        env = {e["name"]: e.get("value") for e in spec["containers"][0]["env"]}
        assert env["RECEIPTDB_PII_URL"] == "http://t-receiptdb-presidio:3000"
    command = docs["Job", "t-receiptdb-pii-scan"]["spec"]["template"]["spec"]["containers"][0]["command"]
    assert command == ["receipt", "pii", "scan", "--all-tenants", "--prefix", "s3://b/"]  # every tenant's too (BZ-23)
    own = render("pii.analyzer.enabled=true", "env.RECEIPTDB_PII_URL=http://elsewhere:3000")
    env = [e for e in own["Deployment", "t-receiptdb"]["spec"]["template"]["spec"]["containers"][0]["env"]
           if e["name"] == "RECEIPTDB_PII_URL"]
    assert env == [{"name": "RECEIPTDB_PII_URL", "value": "http://elsewhere:3000"}]


RECOGNIZERS = CHART / "files" / "presidio-recognizers.yaml"
UK_NINO_OFF = "  - name: UkNinoRecognizer\n    supported_languages:\n    - en\n    type: predefined\n    enabled: false\n"


def test_the_analyzer_mounts_a_registry_with_uk_nino_only_when_asked():
    """M6-31: `pii.analyzer.ukNino` mounts the chart's registry file (a ConfigMap) into the analyzer and points the
    image's RECOGNIZER_REGISTRY_CONF_FILE at it, with a checksum that rolls the pod when it changes. Unset, the analyzer
    is as before: no ConfigMap, no env, no volume; on its own (no analyzer) it renders nothing; with an image tag the
    file isn't for, the render stops."""
    plain = render("pii.analyzer.enabled=true")
    assert not any(k[0] == "ConfigMap" for k in plain)
    pod = plain["Deployment", "t-receiptdb-presidio"]["spec"]["template"]
    assert "annotations" not in pod["metadata"] and pod["spec"]["volumes"] == PRESIDIO_VOLUMES
    assert "env" not in pod["spec"]["containers"][0] and pod["spec"]["containers"][0]["volumeMounts"] == PRESIDIO_MOUNTS
    assert render("pii.analyzer.ukNino=true") == render()
    docs = render("pii.analyzer.enabled=true", "pii.analyzer.ukNino=true")
    cm = docs["ConfigMap", "t-receiptdb-presidio-recognizers"]
    assert cm["data"] == {"recognizers.yaml": RECOGNIZERS.read_text()}   # byte for byte
    pod = docs["Deployment", "t-receiptdb-presidio"]["spec"]["template"]
    (c,) = pod["spec"]["containers"]
    assert c["env"] == [{"name": "RECOGNIZER_REGISTRY_CONF_FILE", "value": "/etc/presidio/recognizers.yaml"}]
    assert c["volumeMounts"] == [*PRESIDIO_MOUNTS, {"name": "recognizers", "mountPath": "/etc/presidio", "readOnly": True}]
    assert pod["spec"]["volumes"] == [*PRESIDIO_VOLUMES,
                                      {"name": "recognizers", "configMap": {"name": "t-receiptdb-presidio-recognizers"}}]
    digest = hashlib.sha256(RECOGNIZERS.read_bytes()).hexdigest()
    assert pod["metadata"]["annotations"] == {"receiptdb.io/presidio-recognizers": digest}
    # The file is the pinned tag's registry: with another tag the render stops, naming the file and the way out
    out = subprocess.run(["helm", "template", "t", str(CHART), "--set", "pii.analyzer.enabled=true", "--set",
                          "pii.analyzer.ukNino=true", "--set", "pii.analyzer.image.tag=2.2.365"], capture_output=True, text=True)
    assert out.returncode != 0
    assert ("pii.analyzer.ukNino: files/presidio-recognizers.yaml is Presidio 2.2.364's registry, not 2.2.365's: set "
            'pii.analyzer.image.tag to "2.2.364", or regenerate the file') in out.stderr
    assert render("pii.analyzer.enabled=true", "pii.analyzer.image.tag=2.2.365")   # without ukNino, any tag


def test_the_registry_file_is_presidios_default_with_uk_nino_enabled():
    """The chart's file is the installed presidio-analyzer's `conf/default_recognizers.yaml` at the tag values.yaml
    pins, with only `UkNinoRecognizer`'s `enabled: false` turned true; loaded as the image's app.py loads it, the
    registry knows Presidio's default entity types and `UK_NINO`, so the analyzer's /supportedentities lists it."""
    presidio = pytest.importorskip("presidio_analyzer")
    from importlib.metadata import version

    from presidio_analyzer.recognizer_registry import RecognizerRegistryProvider
    tag = yaml.safe_load((CHART / "values.yaml").read_text())["pii"]["analyzer"]["image"]["tag"]
    assert version("presidio-analyzer") == tag
    default = Path(presidio.__file__).parent / "conf" / "default_recognizers.yaml"
    header, sep, body = RECOGNIZERS.read_text().partition("supported_languages:\n")
    assert all(line.startswith("# ") for line in header.splitlines()) and header.startswith(f"# Presidio {tag}'s ")
    assert default.read_text().count(UK_NINO_OFF) == 1
    assert sep + body == default.read_text().replace(UK_NINO_OFF, UK_NINO_OFF.replace("false", "true"))

    def entities(conf: Path) -> set[str]:
        return set(RecognizerRegistryProvider(conf_file=conf).create_recognizer_registry().get_supported_entities(["en"]))
    assert entities(RECOGNIZERS) == entities(default) | {"UK_NINO"} and "UK_NINO" not in entities(default)


def test_the_service_monitor_is_opt_in_and_carries_the_metrics_token():
    """M5-02 (decision 89 (5), FJ-5): a ServiceMonitor only when enabled, scraping /metrics with the token from the
    secret, and without an `authorization` block when the token key is empty (a deployment with /metrics public)."""
    assert not any(kind == "ServiceMonitor" for kind, _ in render())
    (endpoint,) = render("serviceMonitor.enabled=true")["ServiceMonitor", "t-receiptdb"]["spec"]["endpoints"]
    assert endpoint["path"] == "/metrics" and endpoint["authorization"] == {
        "type": "Bearer", "credentials": {"name": "receiptdb", "key": "RECEIPTDB_METRICS_TOKEN"}}
    (endpoint,) = render("serviceMonitor.enabled=true", "serviceMonitor.tokenSecretKey=")[
        "ServiceMonitor", "t-receiptdb"]["spec"]["endpoints"]
    assert "authorization" not in endpoint


# The deployment recipes in docs/ops/deploy.md (M4-21, inside M6-24): each one's values rendered against the chart, so
# a recipe can only name values the chart takes and say what the rendered chart does.
RECIPES = (CHART.parents[2] / "docs" / "ops" / "deploy.md").read_text()


def recipe(heading: str, language: str) -> list[str]:
    """The fenced blocks of one language under a `## ` heading of docs/ops/deploy.md."""
    section = RECIPES.split(f"\n## {heading}\n", 1)[1].split("\n## ", 1)[0]
    return re.findall(rf"```{language}\n(.*?)```", section, flags=re.S)


def render_release(release: str, values: str, *sets: str, tmp_path: Path) -> dict:
    if not shutil.which("helm"):
        pytest.skip("helm not installed")
    (tmp_path / "values.yaml").write_text(values)
    args = [a for s in sets for a in ("--set", s)]
    out = subprocess.run(["helm", "template", release, str(CHART), "-f", str(tmp_path / "values.yaml"), *args],
                         check=True, capture_output=True, text=True).stdout
    return {(d["kind"], d["metadata"]["name"]): d for d in yaml.safe_load_all(out) if d}


def pod_templates(docs: dict) -> dict:
    out = {}
    for (kind, name), d in docs.items():
        if kind in ("Deployment", "Job"):
            out[name] = d["spec"]["template"]["spec"]
        elif kind == "CronJob":
            out[name] = d["spec"]["jobTemplate"]["spec"]["template"]["spec"]
    return out


EVERYTHING = (*JOB, *WATCHERS, "pii.analyzer.enabled=true", "pii.scanJob.enabled=true")


def test_the_argo_cd_recipe_names_the_chart_and_values_it_takes(tmp_path):
    (app,) = recipe("Running the chart from Argo CD", "yaml")
    app = yaml.safe_load(app)
    source = app["spec"]["source"]
    assert source["repoURL"] == "https://github.com/counterfoillabs/receiptdb.git"
    assert (CHART.parents[2] / source["path"] / "Chart.yaml").is_file() and source["targetRevision"] == "v<version>"
    docs = render_release(app["metadata"]["name"], yaml.safe_dump(source["helm"]["valuesObject"]), tmp_path=tmp_path)
    assert docs["Ingress", "receiptdb"]["spec"]["rules"][0]["host"] == "receiptdb.example.com"
    secret = docs["Deployment", "receiptdb"]["spec"]["template"]["spec"]["containers"][0]["envFrom"]
    assert secret == [{"secretRef": {"name": "receiptdb"}}]
    # What the recipe says Argo CD runs as hooks: the pii scan Job as Helm's, the index Job as Argo CD's own PostSync
    docs = render_release("receiptdb", "", *EVERYTHING, tmp_path=tmp_path)
    hooks = {name: d["metadata"]["annotations"] for (kind, name), d in docs.items()
             if "helm.sh/hook" in d["metadata"].get("annotations", {})}
    assert set(hooks) == {"receiptdb-pii-scan"}
    for a in hooks.values():
        assert a["helm.sh/hook"] == "post-install,post-upgrade" and "hook-succeeded" in a["helm.sh/hook-delete-policy"]
    argo = {name: d["metadata"]["annotations"] for (kind, name), d in docs.items()
            if "argocd.argoproj.io/hook" in d["metadata"].get("annotations", {})}
    assert set(argo) == {"receiptdb-index-1"} and argo["receiptdb-index-1"]["argocd.argoproj.io/hook"] == "PostSync"


def test_the_openshift_recipe_runs_every_pod_but_the_analyzer_as_the_release_account(tmp_path):
    (values,) = recipe("Running the chart on OpenShift", "yaml")
    (command,) = recipe("Running the chart on OpenShift", "bash")
    assert "add-scc-to-user nonroot-v2 -z receiptdb " in command
    docs = render_release("receiptdb", values, *EVERYTHING, tmp_path=tmp_path)
    assert docs["ServiceAccount", "receiptdb"]
    assert docs["Service", "receiptdb"]["spec"]["ports"][0]["name"] == "http"
    templates = pod_templates(docs)
    assert {"receiptdb", "receiptdb-index-1", "receiptdb-anchor-log", "receiptdb-drive", "receiptdb-authz-watch",
            "receiptdb-retention-complete", "receiptdb-pii-scan", "receiptdb-presidio"} <= set(templates)
    for name, spec in templates.items():
        (c,) = spec["containers"]
        assert c["securityContext"]["runAsNonRoot"] and c["securityContext"]["capabilities"] == {"drop": ["ALL"]}
        assert c["securityContext"]["allowPrivilegeEscalation"] is False
        if name == "receiptdb-presidio":  # the namespace's default account, UID 1001
            assert "serviceAccountName" not in spec and c["securityContext"]["runAsUser"] == 1001
        else:
            assert spec["serviceAccountName"] == "receiptdb" and c["securityContext"]["runAsUser"] == 10001, name


def test_the_terraform_recipe_renders_and_names_the_secret_it_creates(tmp_path):
    (hcl,) = recipe("Installing the chart with Terraform", "hcl")
    assert hcl.count("{") == hcl.count("}") and hcl.count("[") == hcl.count("]")
    secret = re.search(r'resource "kubernetes_secret" "receiptdb" \{\s*metadata \{\s*name\s*= "([^"]+)"', hcl).group(1)
    release = re.search(r'resource "helm_release" "receiptdb" \{\s*name\s*= "([^"]+)"', hcl).group(1)
    # the published chart (M6-35): the registry the Community release pushes to, the chart's name, a release's version
    assert re.search(r'repository\s*= "([^"]+)"', hcl).group(1) == "oci://ghcr.io/counterfoillabs/charts"
    assert re.search(r'chart\s*= "([^"]+)"', hcl).group(1) == yaml.safe_load((CHART / "Chart.yaml").read_text())["name"]
    assert re.search(r'version\s*= "([^"]+)"', hcl).group(1) == "<version>"
    values = textwrap.dedent(re.search(r"<<-EOT\n(.*?)\n\s*EOT", hcl, flags=re.S).group(1))
    docs = render_release(release, values, tmp_path=tmp_path)
    api = docs["Deployment", "receiptdb"]
    assert api["spec"]["template"]["spec"]["containers"][0]["envFrom"] == [{"secretRef": {"name": secret}}]
    assert api["spec"]["replicas"] == 2
    keys = set(re.findall(r"^\s+(RECEIPTDB_\w+)\s*=", hcl, flags=re.M))
    assert keys == {"RECEIPTDB_DSN", "RECEIPTDB_API_KEY", "RECEIPTDB_SUBJECT_SECRET"}  # the secret settings, in the Secret only
    assert not keys & set(re.findall(r"RECEIPTDB_\w+", values))


def test_the_runbook_links_default_to_the_releases_tag_in_the_repository_the_values_name():
    template = (CHART / "templates" / "prometheusrule.yaml").read_text()
    values = (CHART / "values.yaml").read_text()
    repo = "https://github.com/counterfoillabs/receiptdb/blob/v"
    assert f'"{repo}%s/docs/runbooks" .Chart.AppVersion' in template
    assert f"({repo}<appVersion>/docs/runbooks)" in values


EVERY_PART = ("jobs[0].name=retention", "jobs[0].schedule=0 3 * * *", "jobs[0].args={receipt,retention}",
              "connectors[0].name=sp", "connectors[0].args={receipt-ee,sync,sharepoint,d1}", "authzWatch.enabled=true",
              "pii.analyzer.enabled=true", "pii.scanJob.enabled=true", "ingress.enabled=true", "autoscaling.enabled=true",
              "serviceMonitor.enabled=true", "prometheusRule.enabled=true")


def containers(doc: dict):
    """Every container and init container of a rendered workload, at any depth (a CronJob's job template's pod too)."""
    if isinstance(doc, dict):
        for key, value in doc.items():
            if key in ("containers", "initContainers"):
                yield from value
            else:
                yield from containers(value)
    elif isinstance(doc, list):
        for item in doc:
            yield from containers(item)


def test_every_container_sets_the_runtime_default_seccomp_profile():
    """M6-06 (finding b): with every optional part on, each container the chart can render sets
    `seccompProfile: RuntimeDefault` beside the rest of the `restricted` Pod Security Standard, which a namespace that
    enforces it requires (the kind job's install proves it by admission; this names a container that would be refused)."""
    docs = render(*EVERY_PART)
    seen = set()
    for (kind, name), doc in docs.items():
        for c in containers(doc):
            seen.add((kind, name, c["name"]))
            ctx = c.get("securityContext", {})
            assert ctx.get("seccompProfile") == {"type": "RuntimeDefault"}, (kind, name, c["name"])
            assert ctx.get("runAsNonRoot") is True and ctx.get("allowPrivilegeEscalation") is False, (kind, name, c["name"])
            assert ctx.get("capabilities") == {"drop": ["ALL"]}, (kind, name, c["name"])
    kinds = {k for k, _, _ in seen}
    assert {"Deployment", "Job", "CronJob"} <= kinds and len(seen) >= 8, seen  # the API and its init container,
    # the watchers, Presidio, the index and pii-scan Jobs, the retention CronJobs


def test_no_pod_mounts_a_token_and_every_root_is_read_only_by_default():
    """GB-19: with every optional part on, no pod mounts the service account's token (ReceiptDB never calls the
    Kubernetes API) and every container's root is read-only, with /tmp (and ReceiptDB's cache, Presidio's home)
    writable; serviceAccount.automountToken and readOnlyRootFilesystem turn each back."""
    def workloads(docs):
        for (kind, name), doc in docs.items():
            spec = doc.get("spec", {})
            spec = spec["jobTemplate"]["spec"] if kind == "CronJob" else spec
            if "template" in spec:
                yield (kind, name), spec["template"]["spec"]

    seen = 0
    for name, pod in workloads(render(*EVERY_PART)):
        assert pod["automountServiceAccountToken"] is False, name
        presidio = name[1].endswith("-presidio")
        volumes, mounts = (PRESIDIO_VOLUMES, PRESIDIO_MOUNTS) if presidio else (WRITABLE_VOLUMES, WRITABLE_MOUNTS)
        assert pod["volumes"][:len(volumes)] == volumes, name
        for c in pod.get("initContainers", []) + pod["containers"]:
            assert c["securityContext"]["readOnlyRootFilesystem"] is True, (name, c["name"])
            assert c["volumeMounts"][:len(mounts)] == mounts, (name, c["name"])
            seen += 1
    assert seen >= 8
    back = render(*EVERY_PART, "serviceAccount.automountToken=true", "readOnlyRootFilesystem=false")
    for name, pod in workloads(back):
        assert pod["automountServiceAccountToken"] is (not name[1].endswith("-presidio")), name
        assert all(c["securityContext"]["readOnlyRootFilesystem"] is False for c in pod["containers"]), name
    extra = pods(render(*JOB, "extraVolumes[0].name=k", "extraVolumes[0].secret.secretName=k",
                        "extraVolumeMounts[0].name=k", "extraVolumeMounts[0].mountPath=/etc/k"))
    for name, pod in extra.items():
        assert pod["spec"]["volumes"] == [*WRITABLE_VOLUMES, {"name": "k", "secret": {"secretName": "k"}}], name
        assert pod["spec"]["containers"][0]["volumeMounts"] == [*WRITABLE_MOUNTS, {"name": "k", "mountPath": "/etc/k"}]


def test_a_volume_of_the_users_at_a_writable_path_replaces_the_charts():
    """Fable's read of GB-19: extraVolumeMounts at /tmp or the cache (a trailing slash too) would collide with the
    chart's emptyDir mount at apply; the chart leaves that path to the user's volume and keeps the other."""
    mounts = lambda *paths: [s for i, p in enumerate(paths) for s in (
        f"extraVolumes[{i}].name=u{i}", f"extraVolumes[{i}].emptyDir.medium=Memory",
        f"extraVolumeMounts[{i}].name=u{i}", f"extraVolumeMounts[{i}].mountPath={p}")]
    for paths, kept in ((("/tmp",), ["/home/receipt/.cache"]), (("/home/receipt/.cache/",), ["/tmp"]),
                        (("/tmp", "/home/receipt/.cache"), [])):
        docs = render(*JOB, *WATCHERS, *mounts(*paths))
        for name, pod in (pods(docs) | watcher_pods(docs)).items():
            for c in pod["spec"].get("initContainers", []) + pod["spec"]["containers"]:
                seen = [m["mountPath"] for m in c["volumeMounts"]]
                assert seen == kept + list(paths), (name, c["name"], seen)
                assert len({p.rstrip("/") for p in seen}) == len(seen), (name, seen)   # no path mounted twice


def test_the_default_image_is_the_community_one():
    """M6-06 (finding a): the chart pulls the Community image unless image.repository says otherwise, so the Community
    export's chart starts; ReceiptDB Enterprise sets its own image (docs/deployment.md)."""
    from receiptdb import __version__
    docs = render()
    for doc in docs.values():
        for c in containers(doc):
            assert c["image"] == f"ghcr.io/counterfoillabs/receiptdb:{__version__}", c["name"]
    assert not any("receiptdb-ee" in p.read_text() for p in CHART.rglob("*") if p.is_file())
    own = render("image.repository=registry.example/receiptdb-ee", "image.tag=9.9.9")
    assert {c["image"] for d in own.values() for c in containers(d)} == {"registry.example/receiptdb-ee:9.9.9"}


def render_error(*sets: str) -> str:
    """The message of a render the chart stops."""
    if not shutil.which("helm"):
        pytest.skip("helm not installed")
    args = [a for s in sets for a in ("--set", s)]
    run = subprocess.run(["helm", "template", "t", str(CHART), *args], capture_output=True, text=True)
    assert run.returncode != 0, "the render should have stopped"
    return run.stderr


SUBJECT_REF = {"secretKeyRef": {"name": "receiptdb", "key": "RECEIPTDB_SUBJECT_SECRET"}}


def subject_secret_of(container: dict):
    (e,) = [e for e in container.get("env", []) if e["name"] == "RECEIPTDB_SUBJECT_SECRET"] or [None]
    return e and e.get("valueFrom")


def test_every_pod_requires_the_subject_secret_by_default():
    """FZ-1: a chart install gets RECEIPTDB_SUBJECT_SECRET or doesn't start. Every ReceiptDB container (the API, its
    migrate init container, which converts the hashes, the Jobs and the watchers) reads it from existingSecret's key,
    not optional, so a Secret without the key stops the pod before its first write."""
    docs = render(*EVERY_PART)
    seen = 0
    for doc in docs.values():
        for c in containers(doc):
            if c["image"].startswith("ghcr.io/counterfoillabs/receiptdb"):
                assert subject_secret_of(c) == SUBJECT_REF, c["name"]
                seen += 1
            else:   # Presidio
                assert subject_secret_of(c) is None, c["name"]
    assert seen >= 7
    # No Secret to read it from: the render stops and says how to give it
    err = render_error("existingSecret=")
    assert "RECEIPTDB_SUBJECT_SECRET has no source" in err and "requireSubjectSecret: false" in err
    # The file form takes its place, in every pod that names it (env, or jobEnv for the Jobs)
    files = render("existingSecret=", *JOB, "env.RECEIPTDB_SUBJECT_SECRET_FILE=/etc/receiptdb/subject-secret")
    for name, pod in pods(files).items():
        assert env_of(pod)["RECEIPTDB_SUBJECT_SECRET_FILE"] == "/etc/receiptdb/subject-secret", name
    # jobEnv reaches the Jobs only: the API pods would still have no source
    assert "has no source" in render_error("existingSecret=", "jobEnv.RECEIPTDB_SUBJECT_SECRET_FILE=/f")
    # The opt-out: nothing required, the Secret still loaded whole by envFrom
    off = render(*EVERY_PART, "requireSubjectSecret=false")
    assert not any(subject_secret_of(c) for d in off.values() for c in containers(d))
    assert render("existingSecret=", "requireSubjectSecret=false")


def test_the_subject_secret_is_named_wherever_the_secret_is_made():
    """FZ-1: the page's Secret, the values' example and the quick-start kit all hold RECEIPTDB_SUBJECT_SECRET; the
    page says why to set it before the first write and to keep it; the Vault examples (crypto-shredding) opt out."""
    (install,) = [b for b in recipe("Kubernetes (Helm)", "bash") if "create secret generic receiptdb" in b
                  and "RECEIPTDB_DSN" in b]
    assert 'RECEIPTDB_SUBJECT_SECRET="$(openssl rand -hex 32)"' in install
    assert "--from-literal=RECEIPTDB_SUBJECT_SECRET=" in (CHART / "values.yaml").read_text()
    section = RECIPES.split("\n### The subject secret\n", 1)[1].split("\n## ", 1)[0]
    assert "before the first write" in section and "Keep a copy" in section
    for example in ("vault-agent.yaml", "vault-csi.yaml"):
        values = yaml.safe_load((EXAMPLES / example).read_text())
        assert values["requireSubjectSecret"] is False and "MASTER_KEY" in str(values["env"]), example


def test_a_digest_pins_the_image():
    """FZ-3: the digest `cosign verify` printed goes in image.digest, and every container runs repository@digest
    (Kubernetes refuses repository@digest:tag as InvalidImageName); a digest in image.repository stops the render."""
    digest = "sha256:" + "ab" * 32
    docs = render(*EVERY_PART, f"image.digest={digest}", "image.tag=1.0.0")
    images = {c["image"] for d in docs.values() for c in containers(d) if "presidio" not in c["image"]}
    assert images == {f"ghcr.io/counterfoillabs/receiptdb@{digest}"}
    assert "image.digest" in render_error(f"image.repository=ghcr.io/counterfoillabs/receiptdb@{digest}")
    assert "must start with sha256:" in render_error("image.digest=abc")
    assert "`image.digest`" in (CHART.parents[2] / "docs" / "verifying-releases.md").read_text()


def test_the_argo_cd_recipe_says_the_git_path_is_unsigned():
    """FZ-3: the signature covers the published OCI chart; the recipe installs from the git path and says so."""
    section = RECIPES.split("\n## Running the chart from Argo CD\n", 1)[1].split("\n## ", 1)[0]
    assert "oci://ghcr.io/counterfoillabs/charts/receiptdb" in section and "nothing is signed" in section
    assert "verifying-releases.md#verify-the-chart" in section
