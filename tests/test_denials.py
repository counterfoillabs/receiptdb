"""The access denials' limits and log lines (tenant-scale design piece 1): the warning when suppression starts, then a
summary at most once a minute, flushed at the stop (GH-5); a denial by no known key limited by its source too, its
burst then one event a minute, each carrying the exact count not recorded (GJ-6). An injected clock throughout; the
server's own path at the end."""

import logging

import psycopg
import pytest

from receiptdb.denials import Limiter, sources

PER_MINUTE = 60


def clocked(per_minute=PER_MINUTE):
    now = [0.0]
    return Limiter(per_minute, clock=lambda: now[0]), now


def flood(lim, now, admit, seconds: int, per_second: int, schema="s"):
    """`per_second` denials a second for `seconds` through `admit`: (recorded's carried counts, suppressed, lines)."""
    carried, suppressed, lines = [], 0, []
    for _ in range(seconds):
        for i in range(per_second):
            now[0] += 1.0 / per_second
            got = admit()
            if got is None:
                suppressed += 1
                lines += lim.report(schema)
            else:
                carried.append(got)
    return carried, suppressed, lines


def summaries(lines):
    return [int(line.split()[0]) for line in lines if "were counted and not recorded" in line]


def transitions(lines):
    return [line for line in lines if line.startswith("over RECEIPTDB_DENIALS_PER_MINUTE")]


# ------------------------------------------------------------------------------------------------ the log (GH-5)

def test_a_flood_logs_one_warning_then_at_most_a_summary_a_minute_adding_up_to_the_suppressed():
    lim, now = clocked()
    _, suppressed, lines = flood(lim, now, lambda: lim.admit("s"), seconds=600, per_second=5)
    assert suppressed == 3000 - 60 - 600 + 1  # the burst, then a token a second (the first second's refill in the burst)
    assert len(transitions(lines)) == 1 and lines[0] == transitions(lines)[0]
    assert len(summaries(lines)) <= 10 and len(lines) <= 11
    tail = lim.flush()
    assert len(tail) == 1 and sum(summaries(lines + tail)) == suppressed  # exact, the stop's flush included
    assert lim.flush() == []


def test_a_client_under_the_limit_logs_nothing():
    lim, now = clocked()
    _, suppressed, lines = flood(lim, now, lambda: lim.admit("s"), seconds=600, per_second=1)
    assert suppressed == 0 and lines == [] and lim.flush() == []


def test_a_burst_a_quiet_two_minutes_and_a_burst_log_two_warnings_and_the_first_ones_tail():
    lim, now = clocked()
    _, first, lines = flood(lim, now, lambda: lim.admit("s"), seconds=20, per_second=10)
    now[0] += 120
    _, second, more = flood(lim, now, lambda: lim.admit("s"), seconds=20, per_second=10)
    lines += more + lim.flush()
    assert len(transitions(lines)) == 2
    assert sum(summaries(lines)) == first + second
    # the first episode's tail is logged when the second starts, before its warning, over its own 20 s
    assert lines[0] == lines[2] == transitions(lines)[0] and "were counted" in lines[1]


def test_two_schemas_are_independent():
    lim, now = clocked()
    for _ in range(61):
        lim.admit("a")
    assert len(lim.report("a")) == 1 and lim.report("b") == []
    for _ in range(61):
        lim.admit("b")
    assert len(lim.report("b")) == 1 and lim.report("a") == []


def test_a_stop_mid_minute_logs_the_pending_summary():
    lim, now = clocked()
    for _ in range(70):
        lim.admit("s")
    assert len(lim.report("s")) == 1
    now[0] += 0.5                                             # half a token: still suppressed
    assert lim.admit("s") is None and lim.report("s") == []  # no summary within the minute
    now[0] += 20
    assert lim.flush() == ["11 access denials in s were counted and not recorded as events in 1 s"]


# ------------------------------------------------------------------------------------------------ the events (GJ-6)

def test_an_unknown_key_flood_records_the_burst_then_an_event_a_minute_with_exact_counts():
    lim, now = clocked()
    carried, suppressed, lines = flood(lim, now, lambda: lim.admit_source("s", "address:10.0.0.1", "key:rdb_k1"), seconds=600, per_second=5)
    # the burst (spent in 12 s, so its first minute's refill comes at 72 s), then one a minute: 9 by 600 s
    assert len(carried) == 60 + 9 and carried[:60] == [0] * 60
    assert suppressed == 3000 - 69                 # every denial not recorded: carried by an event, or still owed
    assert carried[61:] == [299] * 8              # a minute's 300 denials less the one recorded
    lines += lim.flush()
    assert len(transitions(lines)) == 1 and sum(summaries(lines)) == suppressed and len(lines) <= 11
    now[0] += 60
    assert lim.admit_source("s", "address:10.0.0.1", "key:rdb_k1") == suppressed - sum(carried)  # the rest


def test_two_sources_are_independent_and_share_the_schemas_limit():
    lim, now = clocked()
    assert [lim.admit_source("s", "address:10.0.0.9") for _ in range(30)] == [0] * 30
    assert [lim.admit_source("s", "address:10.0.0.1") for _ in range(30)] == [0] * 30
    assert lim.admit_source("s", "address:10.0.0.2") is None  # the schema's 60 are spent: counted on its source
    now[0] += 1                                               # one schema token back
    assert lim.admit_source("s", "address:10.0.0.2") == 1     # the first of its own burst, carrying its one


def test_a_sources_token_is_spent_only_when_recorded():
    """A denial the schema's limit suppressed leaves the source's token: it records at the schema's next token."""
    lim, now = clocked(per_minute=2)
    assert [lim.admit("s"), lim.admit("s")] == [0, 0]         # a known key spends the schema's bucket
    assert lim.admit_source("s", "address:10.0.0.1") is None
    now[0] += 30
    assert lim.admit_source("s", "address:10.0.0.1") == 1     # its own burst was untouched


def test_the_sources_tables_are_capped():
    lim = Limiter(2, cap=100)
    for i in range(150):
        lim.admit_source("s", f"address:10.0.{i // 256}.{i % 256}", f"key:rdb_{i}")
    assert len(lim._addresses) == 100 and len(lim._keys) <= 100


def test_key_id_churn_from_a_spent_address_never_evicts_another_address():
    """Fable's second attack: address B, spent, rotates key IDs at 200 a second for an hour, so that address A, the
    least recently used entry of a shared table, is evicted and earns a fresh burst. Refused key IDs aren't stored and
    addresses have a table of their own: A and B stay at one stale client's count each."""
    lim, now = clocked()
    events = 0
    for second in range(3600):
        for i in range(200):
            now[0] += 1 / 200
            events += lim.admit_source("s", "address:10.0.0.2", f"key:rdb_{second}_{i}") is not None
        if second % 60 == 0:  # A: 60 at once each minute, long enough for 12,000 new IDs to pass through
            events += sum(lim.admit_source("s", "address:10.0.0.1", "key:rdb_stale") is not None for _ in range(60))
    assert events <= 2 * (60 + 60)                            # two bursts and one a minute each, not ~3,600
    assert len(lim._keys) <= 200 and len(lim._addresses) == 2


def test_rotating_key_ids_from_one_address_records_no_more_than_one_stale_key():
    """Fable's attack on the first cut (a fresh burst per key ID): 20 a second for an hour, a new ID each time."""
    def hour(lim, now, key):
        n = [0]

        def admit():
            n[0] += 1
            return lim.admit_source("s", "address:10.0.0.1", key(n[0]))
        carried, suppressed, _ = flood(lim, now, admit, seconds=3600, per_second=20)
        return len(carried), suppressed
    stale = hour(*clocked(), lambda i: "key:rdb_stale")
    rotating = hour(*clocked(), lambda i: f"key:rdb_{i}")
    assert stale == rotating and stale[0] == 60 + 59          # the burst, then one a minute
    assert sum(stale) == 72_000


def test_rotating_addresses_is_held_to_the_schemas_limit():
    lim, now = clocked()
    n = [0]

    def admit():
        n[0] += 1
        return lim.admit_source("s", f"address:10.{n[0] // 65536 % 256}.{n[0] // 256 % 256}.{n[0] % 256}")
    carried, _, _ = flood(lim, now, admit, seconds=3600, per_second=20)
    assert len(carried) <= 60 + 3600                          # the schema's burst and refill: 60 a minute


def test_a_key_seen_from_many_addresses_is_one_a_minute_past_its_burst():
    lim, now = clocked()
    recorded = [lim.admit_source("s", f"address:10.0.0.{i % 200}", "key:rdb_k") for i in range(200)]
    assert sum(r is not None for r in recorded) == 60         # the key's burst; the addresses' are untouched


def test_a_quiet_minute_logs_the_episodes_last_summary_without_a_flood_or_a_stop():
    lim, now = clocked()
    for _ in range(70):
        lim.admit("s")
    lim.report("s")
    now[0] += 30
    assert lim.due() == []                                    # not quiet for a minute yet
    now[0] += 30
    assert lim.due() == ["10 access denials in s were counted and not recorded as events in 1 s"]
    assert lim.due() == [] and lim.flush() == []              # said once


def test_the_sources_are_the_address_and_the_keys_id():
    assert sources("Bearer rdb_abc123_secretpart", "10.0.0.1") == ("address:10.0.0.1", "key:rdb_abc123")
    assert sources("Bearer rdb_abc123_other", "10.0.0.9")[1] == "key:rdb_abc123"  # never the secret
    assert sources("Bearer wrong", "10.0.0.1") == ("address:10.0.0.1", None)
    assert sources("Bearer rdb_nosecret", "2001:db8::1") == ("address:2001:db8::/64", None)
    assert sources(None, None) == ("address:none", None)


# ------------------------------------------------------------------------------------------------ through the server

SCHEMA = "receipt_test_denials"


@pytest.fixture
def led():
    from receiptdb import Ledger
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def test_a_flood_of_unknown_keys_writes_a_bounded_number_of_events_and_log_lines(led, monkeypatch, caplog):
    """GJ-6 and GH-5 end to end: 200 requests with a wrong key at once, one half a minute later, 30 a minute later,
    and the stop."""
    pytest.importorskip("fastapi")
    from fastapi.testclient import TestClient

    from receiptdb import server
    from tests.helpers import DSN, settle
    now = [0.0]
    monkeypatch.setattr(server, "Limiter", lambda n: Limiter(n, clock=lambda: now[0]))
    monkeypatch.setenv("RECEIPTDB_DENIALS_PER_MINUTE", "3")
    wrong = {"Authorization": "Bearer wrong"}
    with caplog.at_level(logging.WARNING, logger="receiptdb.server"), \
            TestClient(server.create_app(dsn=DSN, schema=SCHEMA, api_key="k")) as c:
        for _ in range(200):
            assert c.get("/v1/status", headers=wrong).status_code == 401
        now[0] += 30
        assert c.get("/v1/status", headers=wrong).status_code == 401
        now[0] += 30
        for _ in range(30):
            assert c.get("/v1/status", headers=wrong).status_code == 401
        during = [r.getMessage() for r in caplog.records if "access denials in" in r.getMessage()]
    settle(led)
    denied = [e["detail"] for e in led.events(ops=None) if e["op"] == "access_denied"]
    assert len(denied) == 4                                   # the burst of 3, then one a minute later
    assert [d.get("suppressed", 0) for d in denied] == [0, 0, 0, 198]
    lines = [r.getMessage() for r in caplog.records if "access denials in" in r.getMessage()]
    assert len(transitions(during)) == 1 and len(summaries(during)) == 1  # the warning, the minute's summary
    assert sum(summaries(lines)) == 198 + 29 and len(lines) == 3  # the stop flushed the rest
