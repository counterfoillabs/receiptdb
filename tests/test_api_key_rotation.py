"""Rotating the API key and `/metrics` behind its token (roadmap M5-02, ADR-0033, decision 89; section FH's
scenarios 1, 2, 3 and 10)."""

from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from receiptdb import config
from receiptdb.apikeys import PreviousKey, key_rules, metrics_rule
from receiptdb.server import create_app

SCHEMA = "receipt_test_api_key_rotation"
NEW, OLD = "n" * 40, "o" * 40
NOW = datetime(2026, 10, 27, 12, tzinfo=timezone.utc)


def rules(**v):
    return key_rules({"RECEIPTDB_API_KEY": None, "RECEIPTDB_API_KEY_PREVIOUS": None,
                      "RECEIPTDB_API_KEY_PREVIOUS_UNTIL": None, **v}, now=NOW)


@pytest.mark.parametrize("settings,error,warning", [
    (dict(RECEIPTDB_API_KEY=NEW), None, None),
    (dict(RECEIPTDB_API_KEY="short"), None, "5 characters"),
    (dict(RECEIPTDB_API_KEY=NEW, RECEIPTDB_API_KEY_PREVIOUS=OLD, RECEIPTDB_API_KEY_PREVIOUS_UNTIL=NOW + timedelta(days=2)),
     None, None),
    (dict(RECEIPTDB_API_KEY_PREVIOUS=OLD, RECEIPTDB_API_KEY_PREVIOUS_UNTIL=NOW + timedelta(days=1)), "RECEIPTDB_API_KEY is not", None),
    (dict(RECEIPTDB_API_KEY=NEW, RECEIPTDB_API_KEY_PREVIOUS=NEW, RECEIPTDB_API_KEY_PREVIOUS_UNTIL=NOW + timedelta(days=1)),
     "needs a new key", None),
    (dict(RECEIPTDB_API_KEY=NEW, RECEIPTDB_API_KEY_PREVIOUS=OLD), "needs RECEIPTDB_API_KEY_PREVIOUS_UNTIL", None),
    (dict(RECEIPTDB_API_KEY=NEW, RECEIPTDB_API_KEY_PREVIOUS=OLD, RECEIPTDB_API_KEY_PREVIOUS_UNTIL=NOW + timedelta(days=8)),
     "at most 7 days", None),
    (dict(RECEIPTDB_API_KEY=NEW, RECEIPTDB_API_KEY_PREVIOUS=OLD, RECEIPTDB_API_KEY_PREVIOUS_UNTIL=NOW - timedelta(hours=3)),
     None, "passed 3.0 hours ago"),  # a start after the window: starts, warns (decision 89 (7))
    (dict(RECEIPTDB_API_KEY=NEW, RECEIPTDB_API_KEY_PREVIOUS_UNTIL=NOW + timedelta(days=1)), None, "has no effect"),
])
def test_the_previous_keys_rules(settings, error, warning):
    errors, warnings = rules(**settings)
    assert (error is None) == (not errors) and (error is None or error in errors[0])
    assert (warning is None) == (not warnings) and (warning is None or warning in warnings[0])


@pytest.mark.parametrize("raw,ok", [("2026-11-01T12:00:00Z", True), ("2026-11-01T12:00:00+01:00", True),
                                    ("2026-11-01T12:00:00", False), ("next tuesday", False)])
def test_the_end_is_a_time_with_its_offset(raw, ok):
    setting = config.SETTINGS["RECEIPTDB_API_KEY_PREVIOUS_UNTIL"]
    if ok:
        assert setting.parse(raw).tzinfo is not None
    else:
        with pytest.raises(config.ConfigError):
            setting.parse(raw)


def test_config_check_runs_the_same_rules_and_keeps_both_keys_secret(tmp_path, monkeypatch):
    """Scenario 2: `receipt config check` and the server's start run one validator; neither key is ever shown, and the
    previous one may come from a file."""
    (tmp_path / "old").write_text(OLD)
    env = {"RECEIPTDB_API_KEY": NEW, "RECEIPTDB_API_KEY_PREVIOUS_FILE": str(tmp_path / "old"),
           "RECEIPTDB_METRICS_TOKEN": "t" * 40}
    report = config.check(env, enterprise=False)
    assert any("needs RECEIPTDB_API_KEY_PREVIOUS_UNTIL" in e for e in report.errors)
    rows = {r.name: r for r in report.rows}
    assert OLD not in rows["RECEIPTDB_API_KEY_PREVIOUS"].value and NEW not in rows["RECEIPTDB_API_KEY"].value
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    with pytest.raises(config.ConfigError, match="RECEIPTDB_API_KEY_PREVIOUS_UNTIL"):
        create_app(schema=SCHEMA)  # the same rule refuses the server's start


def app_with(monkeypatch, until, **env):
    monkeypatch.setenv("RECEIPTDB_API_KEY_PREVIOUS", OLD)
    monkeypatch.setenv("RECEIPTDB_API_KEY_PREVIOUS_UNTIL", until.isoformat())
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    return create_app(schema=SCHEMA, api_key=NEW)


def test_both_keys_work_before_the_end_and_the_previous_one_stops_at_it(monkeypatch, caplog):
    """Scenario 1: either key until UNTIL, both acting as `api-key`; the previous key's use counted and warned once;
    past UNTIL (an injected clock) the previous key is a wrong key."""
    app = app_with(monkeypatch, datetime.now(timezone.utc) + timedelta(hours=2))
    with TestClient(app) as c:
        for key in (NEW, OLD, OLD):
            assert c.get("/v1/holds", headers={"Authorization": f"Bearer {key}"}).status_code == 200
        assert sum("RECEIPTDB_API_KEY_PREVIOUS" in r.getMessage() and "accepted for" in r.getMessage()
                   for r in caplog.records) == 1  # warned once a process
        metrics = c.get("/metrics").text
        assert 'receiptdb_api_key_requests_total{form="previous"}' in metrics
        assert c.get("/v1/holds", headers={"Authorization": "Bearer wrong"}).status_code == 401


def test_the_previous_key_is_refused_after_its_end():
    later = PreviousKey(OLD, NOW, log=None, clock=lambda: NOW + timedelta(seconds=1))
    before = PreviousKey(OLD, NOW, log=None, clock=lambda: NOW - timedelta(seconds=1))
    assert not later.accepts() and before.accepts()


def test_a_start_after_the_end_starts_and_refuses_the_previous_key(monkeypatch):
    """Scenario 1 and decision 89 (7): a replica restarted after the window comes up; the previous key is refused."""
    with TestClient(app_with(monkeypatch, datetime.now(timezone.utc) - timedelta(hours=1))) as c:
        assert c.get("/v1/holds", headers={"Authorization": f"Bearer {OLD}"}).status_code == 401
        assert c.get("/v1/holds", headers={"Authorization": f"Bearer {NEW}"}).status_code == 200


def test_the_previous_key_opens_nothing_the_key_doesnt(monkeypatch):
    """Scenario 3: not a metrics token."""
    monkeypatch.delenv("RECEIPTDB_METRICS_PUBLIC", raising=False)
    with TestClient(app_with(monkeypatch, datetime.now(timezone.utc) + timedelta(hours=1),
                             RECEIPTDB_METRICS_TOKEN="m" * 40)) as c:
        assert c.get("/metrics", headers={"Authorization": f"Bearer {OLD}"}).status_code == 401


@pytest.mark.parametrize("api_key,token,public,auth,status", [
    ("k" * 40, None, None, None, 401),                   # authenticated, no token: closed (F-32)
    ("k" * 40, None, "1", None, 200),                    # declared public
    ("k" * 40, "m" * 40, None, f"Bearer {'m' * 40}", 200),  # the scraper's token
    ("k" * 40, "m" * 40, None, f"Bearer {'k' * 40}", 401),  # the API key isn't the metrics token
    (None, None, None, None, 200),                       # an unauthenticated server: unchanged
])
def test_metrics_behind_their_token_when_the_api_is_authenticated(monkeypatch, api_key, token, public, auth, status):
    """Scenario 10 (Community's states; Enterprise's authenticator alone is `ee/tests`'): 401, not a refusal to start."""
    monkeypatch.delenv("RECEIPTDB_METRICS_PUBLIC", raising=False)
    for name, value in (("RECEIPTDB_METRICS_TOKEN", token), ("RECEIPTDB_METRICS_PUBLIC", public)):
        if value is None:
            monkeypatch.delenv(name, raising=False)
        else:
            monkeypatch.setenv(name, value)
    with TestClient(create_app(schema=SCHEMA, api_key=api_key or "")) as c:
        r = c.get("/metrics", headers={"Authorization": auth} if auth else {})
        assert r.status_code == status, r.text


def test_the_metrics_warning():
    assert metrics_rule({"RECEIPTDB_METRICS": True}, authenticated=True)
    assert not metrics_rule({"RECEIPTDB_METRICS": True, "RECEIPTDB_METRICS_TOKEN": "t" * 32}, authenticated=True)


def test_a_short_metrics_token_is_warned_of():
    """GB-12: the metrics token is a secret a scan can reach as it can a short API key."""
    [warning] = metrics_rule({"RECEIPTDB_METRICS": True, "RECEIPTDB_METRICS_TOKEN": "t" * 12}, authenticated=False)
    assert "RECEIPTDB_METRICS_TOKEN is 12 characters" in warning
    assert not metrics_rule({"RECEIPTDB_METRICS": False, "RECEIPTDB_METRICS_TOKEN": "t"}, authenticated=True)


def test_wrong_metrics_tokens_are_throttled(monkeypatch):
    """GB-12: a wrong metrics token is a failed authentication: with RECEIPTDB_AUTH_FAILURES_PER_MINUTE=2 the third
    from one address is 429, its token not compared, and the right token from another address still answers."""
    for name, value in (("RECEIPTDB_AUTH_FAILURES_PER_MINUTE", "2"), ("RECEIPTDB_METRICS_TOKEN", "m" * 40)):
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("RECEIPTDB_METRICS_PUBLIC", raising=False)
    app = create_app(dsn="postgresql://nobody@127.0.0.1:1/none", schema=SCHEMA, api_key="k" * 40)
    guesser = TestClient(app, client=("203.0.113.7", 50000))
    statuses = [guesser.get("/metrics", headers={"Authorization": f"Bearer wrong-{i}"}).status_code for i in range(4)]
    assert statuses == [401, 401, 429, 429], statuses
    assert guesser.get("/metrics", headers={"Authorization": "Bearer " + "m" * 40}).status_code == 429
    scraper = TestClient(app, client=("203.0.113.8", 50000))
    assert scraper.get("/metrics", headers={"Authorization": "Bearer " + "m" * 40}).status_code == 200
    assert not metrics_rule({"RECEIPTDB_METRICS": True, "RECEIPTDB_METRICS_PUBLIC": True}, authenticated=True)
    assert not metrics_rule({"RECEIPTDB_METRICS": True}, authenticated=False)
