"""The incarnation watch's decisions and the prepare queue's order (roadmap M5-10, gap 5): no database."""

import threading

import pytest

from receiptdb.incarnation import BUSY, IncarnationWatch, PrepareQueue

SIZES = {"t_big": 1e6, "receipt": 10.0, "t_mid": 5e4, "t_small": 100.0}


class Ledgers:
    """Stand-in ledgers: each records the incarnation it was prepared for, as `prepare_now` does."""

    def __init__(self):
        self.recorded: dict[str, str] = {}
        self.prepared: list[str] = []
        self.current = None

    def survey(self, now):
        return [(s, size) for s, size in SIZES.items() if self.recorded.get(s) != now]

    def prepare(self, schema):
        self.prepared.append(schema)
        self.recorded[schema] = self.current


def test_a_new_incarnation_rebuilds_every_ledger_once_smallest_first():
    """A, A, B, B: the first check queues what the start hasn't done (a crash before it), quietly; A again does nothing;
    B is one change: a warning, one count, every ledger once, smallest search copy first; B again does nothing."""
    ledgers, seen, changes = Ledgers(), iter(["A", "A", "B", "B"]), []

    def check():
        ledgers.current = next(seen)
        return ledgers.current
    watch = IncarnationWatch(check, ledgers.survey, ledgers.prepare, changed=lambda: changes.append(1))
    order = ["receipt", "t_small", "t_mid", "t_big"]
    watch.tick()
    assert ledgers.prepared == order and not changes  # the first check: quiet
    watch.tick()
    assert ledgers.prepared == order
    watch.tick()
    assert ledgers.prepared == order * 2 and changes == [1]
    watch.tick()
    assert ledgers.prepared == order * 2 and changes == [1]


def test_the_first_check_queues_only_what_wasnt_prepared_for_it():
    ledgers = Ledgers()
    ledgers.recorded = {s: "A" for s in SIZES}
    ledgers.recorded["t_mid"] = "old"
    watch = IncarnationWatch(lambda: "A", ledgers.survey, ledgers.prepare)
    watch.tick()
    assert ledgers.prepared == ["t_mid"]


def test_a_failed_check_or_survey_leaves_the_change_to_be_seen_again(caplog):
    ledgers, answers, fail = Ledgers(), iter(["A", OSError("database away"), "B", "B"]), [True]

    def check():
        a = next(answers)
        if isinstance(a, Exception):
            raise a
        ledgers.current = a
        return a

    def survey(now):
        if now == "B" and fail[0]:
            fail[0] = False
            raise RuntimeError("the pool is busy")
        return ledgers.survey(now)
    watch = IncarnationWatch(check, survey, ledgers.prepare)
    watch.tick()
    ledgers.prepared.clear()
    watch.tick()  # the database away: nothing, said once
    watch.tick()  # B, its survey fails: seen stays A
    assert ledgers.prepared == [] and watch.seen == "A"
    watch.tick()  # B again: surveyed now
    assert ledgers.prepared == ["receipt", "t_small", "t_mid", "t_big"] and watch.seen == "B"


def test_no_marker_yet_is_no_change():
    ledgers = Ledgers()
    watch = IncarnationWatch(lambda: None, ledgers.survey, ledgers.prepare)
    watch.tick()
    assert ledgers.prepared == [] and watch.seen is None


def test_a_postgres_start_in_the_same_incarnation_is_told_once_and_rebuilds_nothing(caplog):
    """GC-4's residual: a copy of a cleanly stopped database keeps its unlogged tables, the marker among them, so
    restoring one taken in the incarnation the server last saw shows no new incarnation. The watch's read carries when
    PostgreSQL started too: a start since the last read calls `restarted` (the server forgets its key-store watermark
    checks), once, with no rebuild or count; the first read, an unchanged start and a read without one call
    nothing. A new incarnation with a new start (a crash, a failover) is both. The copy keeps the feed's `feed_floor`
    too, so the feeds are forked at the start (migration 0036), before `restarted` queues a rebuild that logs an
    event; a new incarnation's own fork isn't made twice."""
    ledgers, changes, restarts, order = Ledgers(), [], [], []
    reads = iter([("A", "t1"), ("A", "t1"), ("A", "t2"), ("A", "t2"), ("A", None), ("B", "t3"), (None, "t4")])

    def check():
        now = next(reads)
        ledgers.current = now[0]
        return now
    watch = IncarnationWatch(check, ledgers.survey, ledgers.prepare, changed=lambda: changes.append(1),
                             restarted=lambda: (restarts.append(1), order.append("restarted")),
                             fork=lambda: order.append("fork"))
    watch.tick()  # the first read: nothing to compare (its quiet fork, as at every first read)
    watch.tick()
    prepared = list(ledgers.prepared)
    assert restarts == [] and changes == [] and watch.started == "t1" and order == ["fork"]
    with caplog.at_level("WARNING", logger="receiptdb.incarnation"):
        watch.tick()  # the same incarnation, PostgreSQL started again
    assert restarts == [1] and changes == [] and ledgers.prepared == prepared and watch.seen == "A"
    assert "started again" in caplog.text and order == ["fork", "fork", "restarted"]  # the feeds first
    watch.tick()
    watch.tick()  # a read without the start time keeps the last one
    assert restarts == [1] and watch.started == "t2" and len(order) == 3
    watch.tick()  # a crash restart: a new incarnation and a new start
    assert restarts == [1, 1] and changes == [1] and watch.seen == "B"
    assert order[3:] == ["restarted", "fork"]  # one fork, the new incarnation's
    watch.tick()  # before the marker's migration the start is still read
    assert restarts == [1, 1, 1] and watch.seen == "B"


def test_a_restarted_that_fails_leaves_the_watch_running(caplog):
    def failing():
        raise RuntimeError("the pool is busy")
    reads = iter([("A", "t1"), ("A", "t2"), ("A", "t2")])
    watch = IncarnationWatch(lambda: next(reads), lambda now: [], lambda s: None, restarted=failing)
    watch.tick()
    watch.tick()
    watch.tick()
    assert watch.started == "t2" and watch.seen == "A" and "at its next search" in caplog.text


def test_remembering_a_watermark_check_and_forgetting_it_never_interleave(monkeypatch):
    """GC-4: the watch's thread forgets every ledger's check while request threads remember theirs. The comparison and
    the add are one step under the lock each forget takes: without it a forget landing between the two would leave a
    check from before it standing. The window is a few bytecodes, so the lock is asserted held at every change of the
    set, not raced for."""
    from receiptdb import ledger as ledger_module

    class Guarded(set):
        unlocked: list[str] = []

        def _note(self, what):
            if not ledger_module._WATERMARK_LOCK.locked():
                self.unlocked.append(what)

        def add(self, key):
            self._note("add")
            super().add(key)

        def discard(self, key):
            self._note("discard")
            super().discard(key)

        def clear(self):
            self._note("clear")
            super().clear()
    checked = Guarded()
    monkeypatch.setattr(ledger_module, "_WATERMARK_CHECKED", checked)
    key = ("receipt_test_race", 1)
    read = ledger_module._watermark_forgets(key)
    ledger_module._remember_watermark_check(key, read)
    assert key in checked
    ledger_module.forget_watermark_checks()
    ledger_module._remember_watermark_check(key, read)  # read before the forget: not remembered after it
    assert key not in checked
    read = ledger_module._watermark_forgets(key)
    ledger_module._remember_watermark_check(key, read)
    ledger_module._forget_watermark_check(key)
    ledger_module._remember_watermark_check(key, read)
    assert key not in checked and Guarded.unlocked == []


def queue_with(workers=2):
    """A queue whose workers are started by hand, so the test decides when each runs."""
    started, ran = [], []

    def run(schema):
        ran.append(schema)
        return True
    q = PrepareQueue(run, workers=workers, start=started.append)
    return q, started, ran


def test_a_searchs_503_jumps_the_queue():
    """The watch queues smallest first; a search's 503 for a ledger still waiting moves it to the front, and one not
    queued goes in at the front. Two workers at most, and one ask per queued ledger."""
    q, started, ran = queue_with(workers=2)
    for schema in ["receipt", "t_small", "t_mid", "t_big", "t_small"]:
        q.ask(schema)
    assert len(started) == 2 and list(q.waiting) == ["receipt", "t_small", "t_mid", "t_big"]
    q.ask("t_big", urgent=True)
    q.ask("t_new", urgent=True)
    assert list(q.waiting) == ["t_new", "t_big", "receipt", "t_small", "t_mid"]
    started[0]()  # one worker drains everything
    assert ran == ["t_new", "t_big", "receipt", "t_small", "t_mid"] and q.running == 1 and not q.preparing
    started[1]()
    assert q.running == 0


def test_workers_follow_the_setting():
    q, started, _ = queue_with(workers=4)
    for i in range(10):
        q.ask(f"t_{i}")
    assert len(started) == 4


def test_a_failed_ledger_waits_for_its_retry_even_when_a_503_asks(monkeypatch):
    timers = []

    class Timer:
        def __init__(self, wait, fn, args):
            timers.append((wait, fn, args))
            self.daemon = False

        def start(self):
            pass
    monkeypatch.setattr(threading, "Timer", Timer)
    started, ran = [], []

    def run(schema):
        ran.append(schema)
        return len(ran) > 1
    q = PrepareQueue(run, workers=1, retry_seconds=60.0, start=started.append)
    q.ask("t_a")
    started.pop()()
    assert q.not_ready() == ["t_a"] and timers[0][0] == 60.0
    q.ask("t_a", urgent=True)  # a 503 meanwhile doesn't bring the retry forward (review AC-2)
    assert not started
    wait, fn, args = timers[0]
    fn(*args)  # the retry
    started.pop()()
    assert ran == ["t_a", "t_a"] and q.not_ready() == []


def test_a_new_incarnation_brings_a_failed_ledgers_retry_forward(monkeypatch):
    """The watch's ask (`again`: a new incarnation, a PostgreSQL start) is an event, not a poll: a ledger whose
    preparation failed, as one does when the crash ends its connection, is prepared at once, not after its retry, while
    a 503's ask still waits for the retry (review AC-2)."""
    timers = Timers(monkeypatch).made
    started, ran = [], []

    def run(schema):
        ran.append(schema)
        return len(ran) > 1
    q = PrepareQueue(run, workers=1, retry_seconds=60.0, start=started.append)
    q.ask("t_a")
    started.pop()()
    assert q.not_ready() == ["t_a"] and len(timers) == 1
    q.ask("t_a", urgent=True)
    assert not started
    q.ask("t_a", again=True)
    started.pop()()
    assert ran == ["t_a", "t_a"] and q.not_ready() == [] and not q.preparing and len(timers) == 1
    _, fn, args = timers[0]
    fn(*args)  # the retry the ask brought forward: its timer still fires, and starts nothing
    assert not started and not q.preparing and ran == ["t_a", "t_a"]


def test_a_retry_brought_forward_leaves_a_failing_ledger_one_retry_not_two(monkeypatch):
    """Fable on the nightly's fix: a ledger that keeps failing runs once per event and once per `retry_seconds`,
    however many events brought its retry forward. The timer of each wait an `again` ask ended does nothing when it
    fires, even while the ledger waits for a later retry: only that retry's own timer runs it. Without this each
    event left a failing ledger one more timer, each a run every `retry_seconds` for as long as it failed."""
    timers = Timers(monkeypatch).made
    started, ran = [], []
    q = PrepareQueue(lambda schema: bool(ran.append(schema)), workers=1, retry_seconds=60.0, start=started.append)
    q.ask("t_a")
    started.pop()()
    for event in range(3):  # three events (a new incarnation, a start, ...), each run failing
        q.ask("t_a", again=True)
        started.pop()()
    assert len(ran) == 4 and len(timers) == 4 and q.not_ready() == ["t_a"]
    for _, fn, args in timers[:3]:  # the three waits brought forward: their timers fire into the fourth wait
        fn(*args)
    assert not started and len(ran) == 4 and q.not_ready() == ["t_a"]
    _, fn, args = timers[3]
    fn(*args)  # the wait that stands
    started.pop()()
    assert len(ran) == 5 and len(timers) == 5 and q.not_ready() == ["t_a"]
    fn(*args)  # fired twice, a timer counts once
    assert not started


def test_a_run_again_that_fails_waits_for_its_retry(monkeypatch):
    """The bound on `again`: the run it adds is an ordinary one. Failing, it waits for the retry (one timer), and
    isn't run a third time."""
    timers = Timers(monkeypatch).made
    started, ran = [], []

    def run(schema):
        ran.append(schema)
        if len(ran) == 1:
            q.ask(schema, again=True)
        return False
    q = PrepareQueue(run, workers=1, retry_seconds=60.0, start=started.append)
    q.ask("t_a")
    started.pop()()
    assert ran == ["t_a", "t_a"] and not started and len(timers) == 1
    assert q.not_ready() == ["t_a"] and not q.preparing and not q.again and q.running == 0


@pytest.mark.parametrize("answer", [False, True, BUSY], ids=["died", "finished", "busy"])
def test_a_ledger_running_at_a_new_incarnation_runs_once_more(monkeypatch, answer):
    """The nightly of 2026-12-01: a ledger's preparation was running when the database became a new incarnation, so
    the watch's ask for it found it `preparing` and was dropped. Its run had read the old incarnation: cut short by the
    crash (died), the ledger waited the 60 s retry with its searches answering 503; finished, it recorded the old
    incarnation over an emptied search copy, and nothing rebuilt it until a search. Asked `again` while it runs, it runs
    once more when it ends, at once and whatever it answered; a plain or urgent ask meanwhile still doesn't."""
    timers = Timers(monkeypatch).made
    started, ran = [], []
    q = PrepareQueue(lambda schema: ran.append(schema) or (asks() if len(ran) == 1 else True), workers=1,
                     retry_seconds=60.0, start=started.append)

    def asks():
        q.ask("t_a")
        q.ask("t_a", urgent=True)
        assert q.again == set() and list(q.waiting) == []  # a plain ask while it runs: no second run
        q.ask("t_a", again=True)
        q.ask("t_a", again=True)  # the watch and a restart both: one more run, not two
        return answer
    q.ask("t_a")
    started.pop()()
    assert ran == ["t_a", "t_a"] and not started and timers == []
    assert q.not_ready() == [] and not q.preparing and not q.again and q.running == 0


def test_a_stopped_queue_forgets_its_again_asks():
    started, ran = [], []
    q = PrepareQueue(lambda schema: ran.append(schema) or q.ask(schema, again=True) or q.stop() or True, workers=1,
                     start=started.append)
    q.ask("t_a")
    started.pop()()
    assert ran == ["t_a"] and not q.again and not q.preparing


def test_a_stopped_queue_takes_nothing():
    q, started, ran = queue_with()
    q.ask("t_a")
    q.ask("t_b")
    q.ask("t_c")
    q.stop()
    q.ask("t_d")
    for s in started:
        s()
    assert ran == [] and not q.preparing


def test_the_watch_forks_the_feeds_before_the_rebuilds_at_the_first_check_and_each_change(caplog):
    """M5-10, gap 4: on the first check and on each new incarnation the watch forks every ledger's change feed (off the
    requests' path), before queuing the rebuilds; the same incarnation again forks nothing. A fork that fails is
    logged and the rebuilds go on: each ledger's first write or feed read forks it anyway."""
    ledgers, seen, calls = Ledgers(), iter(["A", "A", "B", "C"]), []

    def check():
        ledgers.current = next(seen)
        return ledgers.current

    def fork():
        calls.append(("fork", ledgers.current))
        if ledgers.current == "C":
            raise RuntimeError("the pool is busy")

    def prepare(schema):
        calls.append(("prepare", schema))
        ledgers.prepare(schema)
    watch = IncarnationWatch(check, ledgers.survey, prepare, fork=fork)
    for _ in range(4):
        watch.tick()
    forks = [c for c in calls if c[0] == "fork"]
    assert forks == [("fork", "A"), ("fork", "B"), ("fork", "C")]
    for f in forks:  # each fork before that incarnation's first rebuild
        assert calls.index(f) < calls.index(("prepare", "receipt"), calls.index(f))
    assert watch.seen == "C" and calls[-1] == ("prepare", "t_big")  # C's rebuilds queued despite its failed fork
    assert any("forking the ledgers' change feeds" in r.getMessage() for r in caplog.records)


class _Conn:
    """A connection whose statement forks the named schemas: `behind` ones (before migration 0033) fail it, with
    `error` (a missing function by default)."""

    def __init__(self, log, behind, floors, error=None):
        self.log, self.behind, self.floors = log, behind, floors
        self.error = error

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, statement):
        text = statement.as_string(None)
        assert "set_config('synchronous_commit', 'local', true)" in text  # D8: the watch's forks commit locally
        # GA-4: `wait` false, so a ledger whose feed lock another session holds is left to it, never waited for
        names = [s for s in ("t1", "t2", "t3", "t4", "t5") if f'"{s}".receiptdb_feed_fork(false, false)' in text]
        self.log.append(names)
        if self.behind & set(names):
            import psycopg
            raise self.error or psycopg.errors.UndefinedFunction("function receiptdb_feed_fork(boolean, boolean) does "
                                                                 "not exist")
        forks = [None if self.floors.get(s) is None else {"floor": self.floors[s], "before_seq": 7} for s in names]

        class Row:
            def fetchone(self_):
                return {"forks": forks}
        return Row()


def test_fork_feeds_batches_and_reads_a_failing_batch_one_ledger_at_a_time(caplog):
    from receiptdb.incarnation import FEED_ID_WARN, fork_feeds
    statements: list = []
    floors = {"t1": 2 ** 32 + 10, "t3": FEED_ID_WARN + 1, "t5": 2 ** 32 + 99}  # t2, t4: forked already (None)
    with caplog.at_level("INFO", logger="receiptdb.incarnation"):
        n = fork_feeds(lambda: _Conn(statements, {"t4"}, floors), ["t1", "t2", "t3", "t4", "t5"], batch=2)
    assert statements == [["t1", "t2"], ["t3", "t4"], ["t3"], ["t4"], ["t5"]]
    assert n == 3
    messages = [r.getMessage() for r in caplog.records]
    assert any("schema t1 forked" in m and f"continue from {2 ** 32 + 11}" in m for m in messages)
    assert any("schema t3 are at or past 2^52" in m for m in messages) and not any("t1 are at" in m for m in messages)
    assert any("schema t4 wasn't forked by the watch" in m for m in messages)


@pytest.mark.parametrize("error", ["LockNotAvailable", "QueryCanceled", "DeadlockDetected"])
def test_a_batch_stopped_by_one_ledgers_lock_or_timeout_is_read_one_ledger_at_a_time(error, caplog):
    """GA-4: one ledger of a batch whose statement fails on a lock, a statement timeout or a deadlock doesn't cost the
    watch the other ledgers of the batch: the batch is read again one ledger at a time."""
    import psycopg

    from receiptdb.incarnation import fork_feeds
    statements: list = []
    floors = {"t1": 2 ** 32 + 10, "t2": 2 ** 32 + 20, "t3": 2 ** 32 + 30}
    exc = getattr(psycopg.errors, error)("canceling statement due to lock timeout")
    with caplog.at_level("INFO", logger="receiptdb.incarnation"):
        n = fork_feeds(lambda: _Conn(statements, {"t2"}, floors, exc), ["t1", "t2", "t3"], batch=3)
    assert statements == [["t1", "t2", "t3"], ["t1"], ["t2"], ["t3"]]
    assert n == 2
    assert any("schema t2 wasn't forked by the watch" in r.getMessage() for r in caplog.records)


class Timers:
    """threading.Timer, recorded and never started: the test fires a retry by hand."""

    def __init__(self, monkeypatch):
        self.made = []
        made = self.made

        class Timer:
            def __init__(self, wait, fn, args):
                made.append((wait, fn, args))
                self.daemon = False

            def start(self):
                pass
        monkeypatch.setattr(threading, "Timer", Timer)


def test_a_survey_that_cant_get_a_connection_keeps_what_was_seen():
    """Fable S1: only a ledger gone (UndefinedTable, InvalidSchemaName) is skipped inside the survey; a pool timeout
    reaches the watch, which keeps `seen` and surveys again at its next tick."""
    from contextlib import contextmanager

    from psycopg_pool import PoolTimeout

    from receiptdb import incarnation

    @contextmanager
    def connect():
        raise PoolTimeout("couldn't get a connection after 2.00 sec")
        yield
    ledgers, seen = Ledgers(), iter(["B", "B"])
    watch = IncarnationWatch(lambda: next(seen), lambda now: incarnation.survey(connect, list(SIZES), now),
                             ledgers.prepare)
    watch.seen = "A"
    watch.tick()
    watch.tick()
    assert watch.seen == "A" and ledgers.prepared == []


def test_a_gone_ledger_is_skipped_and_the_rest_surveyed():
    from contextlib import contextmanager

    import psycopg

    from receiptdb import incarnation

    class Conn:
        connection = None  # what `as_string` reads for the encoding

        def execute(self, query):
            text = query.as_string(None)
            if "t_gone" in text:
                raise psycopg.errors.UndefinedTable('relation "t_gone.settings" does not exist')
            names = [s for s in SIZES if f"'{s}'" in text]
            rows = [{"schema": s, "kept": True, "seen": None, "size": SIZES[s]} for s in names]
            return type("Rows", (), {"fetchall": lambda self: rows})()

    @contextmanager
    def connect():
        yield Conn()
    got = incarnation.survey(connect, ["receipt", "t_gone", "t_small"], "B")
    assert sorted(got) == [("receipt", 10.0), ("t_small", 100.0)]


def test_the_survey_asks_for_a_ledger_whose_conversion_is_under_way():
    """Fable on the sealed-rebuild fix: a ledger being converted to sealed vectors (`vectors_sealing`, not yet
    `vectors_sealed`) is surveyed as a sealed one is, so a conversion the crash cut short resumes at the event's ask,
    not after its 60 s retry. An unsealed ledger, and one already prepared for the incarnation, aren't asked. The stand-in
    database counts a ledger's marker only where the survey's statement names it."""
    from contextlib import contextmanager

    from receiptdb import incarnation

    settings = {"receipt": {"vectors_sealed": "x", "incarnation": "A"}, "t_mid": {"vectors_sealing": "x"},
                "t_small": {}, "t_big": {"vectors_sealed": "x", "incarnation": "B"}}

    class Conn:
        connection = None  # what `as_string` reads for the encoding

        def execute(self, query):
            text = query.as_string(None)
            rows = [(s, any(f"'{k}'" in text for k in settings[s] if k.startswith("vectors_")),
                     settings[s].get("incarnation"), SIZES[s]) for s in SIZES if f"'{s}'" in text]  # tuples, by position
            return type("Rows", (), {"fetchall": lambda self: rows})()

    @contextmanager
    def connect():
        yield Conn()
    assert sorted(incarnation.survey(connect, list(SIZES), "B")) == [("receipt", 10.0), ("t_mid", 5e4)]
    # a PostgreSQL start's survey (the server passes "") asks for both kinds whatever they recorded
    assert sorted(incarnation.survey(connect, list(SIZES), "")) == [("receipt", 10.0), ("t_big", 1e6), ("t_mid", 5e4)]


def test_a_burst_of_pokes_is_one_extra_tick():
    """Fable S2: 100 searches' 503s within a second of a tick read the marker no more; after it, once more."""
    import time

    from tests.helpers import wait_for
    ticks = []
    watch = IncarnationWatch(lambda: ticks.append(1) or "A", lambda now: [], lambda s: None, interval=3600)
    watch.start()
    try:
        wait_for(lambda: ticks and watch._ticked > float("-inf"), "the first tick")
        for _ in range(100):
            watch.poke()
        time.sleep(0.2)
        assert len(ticks) == 1
        watch._ticked -= 2  # as if two seconds had passed
        for _ in range(100):
            watch.poke()
        wait_for(lambda: len(ticks) == 2, "the poked tick")
        time.sleep(0.2)
        assert len(ticks) == 2
    finally:
        watch.stop()


def test_the_watch_outlives_a_tick_that_raises():
    """Fable S3: an error out of a tick (here the queue's) is logged, and the next tick runs."""
    from tests.helpers import wait_for
    seen, ticks = iter("ABCDE"), []

    def check():
        ticks.append(1)
        return next(seen, "E")

    def prepare(schema):
        raise RuntimeError("the queue failed")
    watch = IncarnationWatch(check, lambda now: [("receipt", 1.0)], prepare, interval=0.01)
    watch.start()
    try:
        wait_for(lambda: len(ticks) >= 3, "ticks after one raised")
        assert watch._thread.is_alive()
    finally:
        watch.stop()


def test_a_run_that_raises_is_not_done_and_retried(monkeypatch):
    """Fable S3: the worker doesn't leak (`running` back to 0), the retry timer is set, the ledger is not ready."""
    timers, started = Timers(monkeypatch), []

    def run(schema):
        raise RuntimeError("boom")
    q = PrepareQueue(run, workers=1, start=started.append)
    q.ask("t_a")
    started.pop()()
    assert q.running == 0 and [args[:2] for _, _, args in timers.made] == [["t_a", True]] and q.not_ready() == ["t_a"]


def test_another_replicas_rebuild_is_retried_but_not_listed_as_not_ready(monkeypatch):
    """Fable S4: at a failover every replica but one finds a ledger's rebuild lock held; the ledger is looked at again
    later, as a failure is, without counting in `tenants_not_ready` (whose alert would fire at every failover)."""
    timers, started, answers = Timers(monkeypatch), [], iter([BUSY, True])
    q = PrepareQueue(lambda schema: next(answers), workers=1, start=started.append)
    q.ask("t_a")
    started.pop()()
    assert q.not_ready() == [] and len(timers.made) == 1 and q.queued() == 0
    q.ask("t_a", urgent=True)  # a 503 meanwhile: the retry stays where it is
    assert not started
    _, fn, args = timers.made[0]
    fn(*args)
    started.pop()()
    assert q.not_ready() == [] and not q.elsewhere and len(timers.made) == 1


def test_fork_feeds_logs_a_batch_it_cant_reach_and_goes_on(caplog):
    """Fable S7: a pool timeout on one batch is logged; the next batch is still forked."""
    from psycopg_pool import PoolTimeout

    from receiptdb.incarnation import fork_feeds
    statements: list = []
    calls = iter([PoolTimeout("couldn't get a connection after 2.00 sec"), None])

    def connect():
        if next(calls) is not None:
            raise PoolTimeout("couldn't get a connection after 2.00 sec")
        return _Conn(statements, set(), {"t3": 2 ** 40})
    with caplog.at_level("INFO", logger="receiptdb.incarnation"):
        n = fork_feeds(connect, ["t1", "t2", "t3"], batch=2)
    assert n == 1 and statements == [["t3"]]
    assert any("2 ledgers weren't forked by the watch" in r.getMessage() for r in caplog.records)


def test_a_fork_with_the_clock_behind_the_ids_is_logged(caplog):
    from receiptdb.incarnation import _fork

    class Conn:
        def execute(self, statement):
            return type("Row", (), {"fetchone": lambda self: {"forks": [
                {"floor": 2 ** 51, "before_seq": 3, "clock_behind": True}]}})()
    with caplog.at_level("WARNING", logger="receiptdb.incarnation"):
        assert _fork(Conn(), ["t1"]) == 1
    assert any("clock is behind the event IDs schema t1 holds" in r.getMessage() for r in caplog.records)
