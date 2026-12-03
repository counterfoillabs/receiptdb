"""The fence before each webhook POST (roadmap M5-10 PR-A), without a database: every send follows one committed pin of
exactly its events (halving and retries included), a fence that raises, blocks or comes back with a WARNING sends
nothing, and a stale pin is never resumed. The resumes themselves, on a real schema, are in tests/test_webhooks.py."""

import json
import threading
import time
from types import SimpleNamespace

import psycopg
import pytest

from receiptdb import pooling, webhooks
from receiptdb.webhooks import Target, Unfenced, Webhook, _feed_pin, _pinned, _resumed_name, _Round

CANCELLED_WAIT = SimpleNamespace(severity_nonlocalized="WARNING",
                                 message_primary="canceling wait for synchronous replication due to user request")


class FakeConn:
    """The round's connection as the fence uses it: each fence statement is logged as ("fence", key, pin), a cursor
    written before it as ("cursor", key, position), and the sender logs ("send", ids, msg_id) beside them. `fail` raises from the statement; `warn` sends its notice first;
    `block` waits for a cancel, which raises as Postgres's does; `block="commits"` waits for it and then returns as
    a cancel inside the synchronous wait does (committed locally), with `warn`'s notice or, hidden, none."""

    autocommit = True

    def __init__(self, fail: Exception | None = None, warn=None, block: bool | str = False):
        self.fail, self.warn, self.block = fail, warn, block
        self.log: list[tuple] = []
        self.handlers: list = []
        self.cancelled = threading.Event()

    def add_notice_handler(self, h):
        self.handlers.append(h)

    def remove_notice_handler(self, h):
        self.handlers.remove(h)

    def cancel_safe(self):
        self.cancelled.set()

    def execute(self, query, params):
        assert query.lstrip().startswith("INSERT INTO settings")
        key, value = params
        if self.fail is not None:
            raise self.fail
        if self.block:
            assert self.cancelled.wait(5)
            if self.block != "commits":
                raise psycopg.errors.QueryCanceled("canceling statement due to user request")
        if self.warn is not None:
            for h in list(self.handlers):
                h(self.warn)
        self.log.append(("cursor" if key == webhooks.CURSOR_KEY else "fence", key, json.loads(value)))


def events(*ids):
    return [{"id": i, "op": "retract"} for i in ids]


def hook_and_round(conn, refuse=(), cursor=0):
    def send(target, evs, msg_id):
        conn.log.append(("send", [e["id"] for e in evs], msg_id))
        return (422, "no") if set(refuse) & {e["id"] for e in evs} else (204, "")
    hook = Webhook("s", Target("http://hooks.test/", ("whsec_x",)), sender=send, retry_pause=0, max_attempts=5)
    return hook, _Round(hook._target, cursor, conn)


def pairs(log):
    """The log as (pin, send) pairs; fails unless each send directly follows a fence for its own events."""
    out = []
    log = [x for x in log if x[0] != "cursor"]
    for i in range(0, len(log), 2):
        fence, send = log[i], log[i + 1]
        assert fence[0] == "fence" and send[0] == "send"
        out.append((fence[2], send))
    return out


def test_every_send_follows_a_fence_for_exactly_its_events_through_retries_and_halving():
    conn = FakeConn()
    hook, r = hook_and_round(conn, refuse={6})
    moved = []

    def accepted(evs):  # as the feed's: the cursor moves past each accepted part
        hook._move(None, r, evs[-1]["id"])
        moved.append(r.cursor)
    assert hook._deliver(r, events(*range(1, 9)), accepted, kind="feed")["id"] == 6
    sent = pairs(conn.log)
    assert [s[1] for _, s in sent] == [list(range(1, 9))] * 2 + [[1, 2, 3, 4], [5, 6, 7, 8], [5, 6, 7, 8], [5, 6],
                                                                [5, 6], [5], [6], [6]]
    for pin, (_, ids, msg_id) in sent:
        assert (pin["first_id"], pin["last_id"], pin["msg_id"], pin["kind"]) == (ids[0], ids[-1], msg_id, "feed")
        assert pin["digest"] == webhooks._digest(events(*ids)) and msg_id == f"msg_s_webhook_cursor_{ids[0]}_{ids[-1]}"
    # Each part is pinned at the cursor it was sent from: past every part accepted before it.
    assert [p["cursor"] for p, _ in sent] == [0, 0, 0, 4, 4, 4, 4, 4, 5, 5] and moved == [4, 5]
    # ... and that cursor committed before the part's fence: written once, right after the move, before the next POST.
    order = [(x[0], x[2] if x[0] == "cursor" else None) for x in conn.log if x[0] != "send"]
    assert [x for x in order if x[0] == "cursor"] == [("cursor", 4), ("cursor", 5)]
    assert order[3:5] == [("cursor", 4), ("fence", None)] and order[9:11] == [("cursor", 5), ("fence", None)]
    assert conn.handlers == []  # the notice handler lives for the fence statement only


def test_a_fence_that_raises_sends_nothing_and_ends_the_posts_of_a_refused_batch():
    """D4: before the fence a refused batch went on POSTing after the database was lost (halving: about 14 POSTs for
    a batch of 100). Now the next POST's fence fails first."""
    conn = FakeConn(fail=psycopg.OperationalError("server closed the connection unexpectedly"))
    hook, r = hook_and_round(conn)
    with pytest.raises(psycopg.OperationalError):
        hook._attempt(r, events(1, 2, 3), tries=2, kind="feed")
    assert conn.log == []
    conn = FakeConn()
    hook, r = hook_and_round(conn, refuse={1})
    real = conn.execute
    calls = []

    def dies_after_one(query, params):
        calls.append(1)
        if len(calls) > 1:
            raise psycopg.OperationalError("the database went away")
        return real(query, params)
    conn.execute = dies_after_one
    with pytest.raises(psycopg.OperationalError):
        hook._deliver(r, events(*range(1, 101)), lambda evs: None, kind="feed")
    assert [x[0] for x in conn.log] == ["fence", "send"]  # one POST, then no more


def test_a_cancelled_synchronous_wait_fails_the_fence_whatever_its_language():
    """A cancelled or terminated synchronous-replication wait returns success with a WARNING: the commit is local only.
    D1: any WARNING counts, since the text follows lc_messages and there is no SQLSTATE of its own."""
    for warning in (CANCELLED_WAIT, SimpleNamespace(severity_nonlocalized="WARNING",
                                                    message_primary="annulation de l'attente ...")):
        conn = FakeConn(warn=warning)
        hook, r = hook_and_round(conn)
        with pytest.raises(Unfenced, match="committed with a warning"):
            hook._attempt(r, events(1), tries=1, kind="feed")
        assert [x[0] for x in conn.log] == ["fence"] and conn.handlers == []
    conn = FakeConn(warn=SimpleNamespace(severity_nonlocalized="NOTICE", message_primary="just so you know"))
    hook, r = hook_and_round(conn)
    assert hook._attempt(r, events(1), tries=1, kind="feed")  # a NOTICE isn't a lost acknowledgement
    assert isinstance(Unfenced("x"), psycopg.Error)  # the scheduler closes the connection, as on any database error


def test_a_blocked_fence_is_cancelled_by_its_watchdog_and_sends_nothing(monkeypatch):
    monkeypatch.setattr(webhooks, "FENCE_TIMEOUT", 0.05)
    conn = FakeConn(block=True)
    hook, r = hook_and_round(conn)
    started = time.monotonic()
    with pytest.raises(Unfenced, match="cancelled"):
        hook._attempt(r, events(1, 2), tries=1, kind="feed")
    assert conn.cancelled.is_set() and conn.log == [] and time.monotonic() - started < 2
    for notice in (CANCELLED_WAIT, None):  # S1: the cancel lands in the synchronous wait: success, committed locally,
        conn = FakeConn(block="commits", warn=notice)  # its WARNING shown or hidden (client_min_messages = error)
        hook, r = hook_and_round(conn)
        with pytest.raises(Unfenced):
            hook._attempt(r, events(1, 2), tries=1, kind="feed")
        assert conn.cancelled.is_set() and [x[0] for x in conn.log] == ["fence"]
    conn = FakeConn()
    webhooks.fence(conn, "k", "{}", timeout=0.05)  # done in time: the watchdog never fires
    time.sleep(0.1)
    assert not conn.cancelled.is_set()


def test_a_stale_pin_is_ignored():
    feed = events(11, 12, 13, 14)
    pin = {"cursor": 10, "first_id": 11, "last_id": 13, "msg_id": "m", "kind": "feed", "digest": "d"}
    assert _pinned(pin, 10, feed) is pin
    assert _pinned(pin, 11, feed) is None                                   # the cursor moved since
    assert _pinned({**pin, "last_id": 99}, 10, feed) is None                # D2: an event it names is gone
    assert _pinned({**pin, "first_id": 9}, 10, feed) is None
    assert _pinned({**pin, "first_id": 13, "last_id": 11}, 10, feed) is None
    assert _pinned(None, 10, feed) is None
    # Only a feed batch's pin is resumed; another kind's send keeps one nested; garbage is no pin.
    assert _feed_pin(json.dumps(pin)) == pin
    assert _feed_pin(json.dumps({**pin, "kind": "pending"})) is None
    assert _feed_pin(json.dumps({**pin, "kind": "pending", "feed": pin})) == pin
    assert _feed_pin(None) is None and _feed_pin("not json") is None and _feed_pin("[1]") is None


def test_another_kind_of_send_keeps_the_feed_pin_at_its_cursor():
    conn = FakeConn()
    hook, r = hook_and_round(conn, cursor=10)
    r.pin = {"cursor": 10, "first_id": 11, "last_id": 13, "msg_id": "m", "kind": "feed", "digest": "d"}
    hook._attempt(r, events(4), tries=1, kind="pending")
    assert conn.log[0][2]["kind"] == "pending" and conn.log[0][2]["feed"] == r.pin
    hook._move(None, r, 13)                                                 # moved past it: no longer kept
    hook._attempt(r, events(5), tries=1, kind="replay")
    assert [x[0] for x in conn.log[2:]] == ["cursor", "fence", "send"]     # the move committed before the POST
    assert conn.log[2][2] == 13 and "feed" not in conn.log[3][2]


def test_a_resumed_batch_keeps_its_name_only_for_the_same_events():
    same = events(11, 12, 13)
    pin = {"msg_id": "msg_s_k_11_13", "digest": webhooks._digest(same)}
    assert _resumed_name(pin, same, "msg_s_k_11_13") == "msg_s_k_11_13"
    fewer = events(11, 13)                                                  # a filter now declines 12: same bounds
    assert _resumed_name(pin, fewer, "msg_s_k_11_13") == "msg_s_k_11_13_" + webhooks._digest(fewer)[:12]
    other = events(12, 13)                                                  # other bounds: still named by content
    assert _resumed_name(pin, other, "msg_s_k_12_13") == "msg_s_k_12_13_" + webhooks._digest(other)[:12]


def test_a_replay_of_several_dead_letters_is_named_by_its_content():
    conn = FakeConn()
    hook, r = hook_and_round(conn)
    hook._attempt(r, events(3, 9), tries=1, kind="replay")
    hook._attempt(r, events(3, 5, 9), tries=1, kind="replay")
    hook._attempt(r, events(9), tries=1, kind="replay")
    names = [x[2] for x in conn.log if x[0] == "send"]
    assert names[0] == "msg_s_webhook_cursor_3_9_" + webhooks._digest(events(3, 9))[:12] != names[1]
    assert names[2] == "msg_s_webhook_cursor_9_9"


def test_scheduler_connections_ask_for_synchronous_commit_in_their_setup_statement(monkeypatch):
    seen = {}
    monkeypatch.setattr(pooling, "connect", lambda dsn, **kw: seen.update(kw) or "conn")
    assert webhooks.Scheduler("postgresql://x/y", [])._connect() == "conn" and seen["synchronous"] is True
    # One statement with the keepalives: no extra round trip; raised from off or local only.
    assert pooling._SYNCHRONOUS_SQL.startswith(pooling._KEEPALIVES_SQL) and pooling._SYNCHRONOUS_SQL.count("SELECT") == 3
    assert "IN ('off', 'local')" in pooling._SYNCHRONOUS_SQL
    assert "set_config('client_min_messages', 'warning', false)" in pooling._SYNCHRONOUS_SQL
