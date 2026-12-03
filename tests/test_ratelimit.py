"""Token buckets by key, bounded in memory (roadmap M5-02, ADR-0033; section FH's scenario 7)."""

import pytest

from receiptdb.ratelimit import KeyedBuckets, address_key


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def test_a_burst_then_the_rate():
    clock = Clock()
    b = KeyedBuckets(rate=2, burst=3, clock=clock)
    assert [b.take("a") for _ in range(3)] == [0.0, 0.0, 0.0]
    assert b.take("a") == pytest.approx(0.5)  # half a second to the next token at 2 a second
    clock.t = 0.5
    assert b.take("a") == 0.0 and b.take("a") > 0
    assert b.take("b") == 0.0  # another key, its own bucket


def test_the_table_is_capped_and_an_evicted_key_starts_full():
    """100,000 keys never hold more than the cap; the least recently used goes first, and comes back full."""
    clock = Clock()
    b = KeyedBuckets(rate=1, burst=1, cap=1_000, clock=clock)
    b.take("first")
    assert b.take("first") > 0  # empty
    for i in range(100_000):
        b.take(f"k{i}")
    assert len(b) == 1_000
    assert b.take("first") == 0.0  # evicted, so full again: errs toward letting a request through


def test_a_recent_key_outlives_older_ones():
    b = KeyedBuckets(rate=1, burst=5, cap=3, clock=Clock())
    for k in ("a", "b", "c"):
        b.take(k)
    b.take("a")  # a used again: b is now the oldest
    b.take("d")
    assert b.take("a") == 0.0 and len(b) == 3
    assert [k for k in b._buckets] == ["c", "d", "a"]


def test_a_token_given_back_is_there_again_up_to_the_burst():
    """GA-7: the failed-authentication throttle spends first and gives back what wasn't a failure."""
    b = KeyedBuckets(rate=1, burst=2, clock=Clock())
    assert b.take("a") == 0.0 and b.take("a") == 0.0 and b.take("a") > 0
    b.give_back("a")
    assert b.take("a") == 0.0 and b.take("a") > 0
    b.give_back("a"), b.give_back("a"), b.give_back("a")  # never past the burst
    assert [b.take("a") == 0.0 for _ in range(3)] == [True, True, False]
    b.give_back("never-taken")  # a key evicted (or never seen) starts full anyway: nothing kept for it
    assert "never-taken" not in b._buckets


def test_the_failure_throttle_keeps_a_failures_token_and_returns_any_other():
    """GA-7: a comparison takes its token first; a failure keeps it spent, anything else gives it back."""
    from receiptdb.ratelimit import FailureThrottle
    t = FailureThrottle(KeyedBuckets(rate=1, burst=2, clock=Clock()))
    for _ in range(5):  # verified: costs nothing
        assert t.enter("a") == 0.0
        t.leave("a", failed=False)
    for _ in range(2):
        assert t.enter("a") == 0.0
        t.leave("a", failed=True)
    assert t.enter("a") == 1.0 and t.enter("b") == 0.0  # no token, no comparison under way: refused at once
    assert t._held == {"b": 1}
    t.leave("b", failed=False)
    assert t._held == {}  # nothing kept for an address with no comparison under way


def test_the_failure_throttle_waits_for_the_comparisons_that_hold_the_tokens():
    """A request that finds no token while comparisons from its address are under way waits for them: admitted when
    one gives its token back, refused when they failed, and refused after `patience` when they never end."""
    import threading

    from receiptdb.ratelimit import FailureThrottle
    for failed, expected in ((False, 0.0), (True, 1.0)):
        t = FailureThrottle(KeyedBuckets(rate=1, burst=1, clock=Clock()), patience=30)
        assert t.enter("a") == 0.0
        got: list[float] = []
        waiter = threading.Thread(target=lambda: got.append(t.enter("a")), daemon=True)  # noqa: B023
        waiter.start()
        waiter.join(0.05)
        assert waiter.is_alive() and got == []  # waiting, not refused
        t.leave("a", failed=failed)
        waiter.join(10)
        assert got == [expected], (failed, got)
    t = FailureThrottle(KeyedBuckets(rate=0.01, burst=1, clock=Clock()), patience=0.05)
    assert t.enter("a") == 0.0
    assert t.enter("a") == 1.0  # the comparison never ended: "retry in a second", not the bucket's 100 s


@pytest.mark.parametrize("rate,burst", [(0, 1), (-1, 1), (1, 0.5)])
def test_a_bucket_that_could_never_admit_is_refused(rate, burst):
    with pytest.raises(ValueError):
        KeyedBuckets(rate=rate, burst=burst)


@pytest.mark.parametrize("host,key", [
    ("192.0.2.7", "192.0.2.7"),
    ("2001:db8::1", "2001:db8::/64"), ("2001:db8::ffff:1234", "2001:db8::/64"),  # one /64, one key
    ("2001:db8:0:1::1", "2001:db8:0:1::/64"),
    ("::ffff:192.0.2.7", "192.0.2.7"),  # an IPv4 client on a dual-stack socket
    ("testclient", "invalid"), ("forged-string", "invalid"),  # no IP address: one bounded key, not the client's choice
])
def test_an_address_key(host, key):
    assert address_key(host) == key
