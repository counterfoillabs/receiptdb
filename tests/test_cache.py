"""Answer cache: hits only while every source is valid and readable by the caller."""

from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy
from receiptdb.cache import AnswerCache

EMB = HashEmbedder()


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_cache")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def setup(led, readers=None, valid_to=None):
    labels = {"trust": "verified", "license": "internal"}
    if readers:
        labels["readers"] = readers
    if valid_to:
        labels["valid_to"] = valid_to
    src = led.put_source("Monitors up to $300.", "wiki://policy", labels)
    chunk = led.derive("chunk", "Monitors up to $300.", [src], "split@1")
    cache = AnswerCache(led, EMB, threshold=0.8)
    cached = cache.store("how much can I expense for a monitor", "$300", [chunk], "agent@1", asked_by="alice")
    return cache, cached


def test_hit_is_recorded_and_invalidated_with_its_source(led):
    cache, cached = setup(led)
    hit = cache.lookup("how much can I expense for a monitor?", asked_by="bob")
    assert hit and hit.answer == "$300" and hit.cached_answer_id == cached
    assert cache.lookup("what is the vpn address") is None                  # dissimilar question
    assert led.search("monitor", EMB, k=5) == []                            # side index: not in document search
    impact = led.retract("wiki://policy", "superseded")
    assert impact.by_kind["answer"] == 2                                    # the cached answer and the served one
    assert cache.lookup("how much can I expense for a monitor") is None


def test_access_and_expiry_are_enforced(led):
    soon = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
    cache, _ = setup(led, readers=["group:finance"], valid_to=soon)
    q = "how much can I expense for a monitor"
    assert cache.lookup(q, Policy(principals=("group:eng",))) is None
    assert cache.lookup(q, Policy(principals=("group:finance",)))
    later = datetime.now(timezone.utc) + timedelta(days=2)
    assert cache.lookup(q, Policy(principals=("group:finance",), as_of=later)) is None


# ------------------------------------------------------------------ the invalidation matrix (M2-08)
# A cached answer built from two sources, wiki://a and wiki://b. Each event happens to b only, after
# the answer was cached; the answer must stop being served to every caller (including one that bypasses
# access checks), or, for a relabel, be served exactly to the callers the new labels allow (ADR-0022).

Q = "how much can I expense for a monitor"
BASE = {"trust": "verified", "license": "internal"}
FIN = Policy(principals=("group:finance",))
EVERYONE = (Policy(), FIN, Policy(bypass_acl=True))


def two_sources(led, b_labels=None, cache=None):
    a = led.put_source("Monitors up to $300.", "wiki://a", BASE)
    b = led.put_source("Ask your manager first.", "wiki://b", {**BASE, **(b_labels or {})})
    ca = led.derive("chunk", "Monitors up to $300.", [a], "split@1")
    cb = led.derive("chunk", "Ask your manager first.", [b], "split@1")
    cache = cache or AnswerCache(led, EMB, threshold=0.8)
    cached = cache.store(Q, "$300, ask first", [ca, cb], "agent@1", asked_by="alice")
    return cache, cached, cb


def served(cache, policy=None, **kw):
    hit = cache.lookup(Q, policy, **kw)
    return hit is not None and hit.answer == "$300, ask first"


INVALIDATING = {
    "retract": lambda led, cb: led.retract("wiki://b", "withdrawn"),
    "retract the input chunk": lambda led, cb: led.retract_ids([cb], "bad chunk"),
    "quarantine": lambda led, cb: led.quarantine("wiki://b", "review"),
    "supersede": lambda led, cb: led.supersede("wiki://b", led.put_source("Ask finance first.", "wiki://b", BASE)),
    "erase by URI": lambda led, cb: led.erase(uri="wiki://b", reason="retention"),
    "erase by subject": lambda led, cb: led.erase(subject="person:x", reason="GDPR Art. 17"),
    "expire (a past valid_to)": lambda led, cb: led.relabel("wiki://b", {"valid_to": "2020-01-01T00:00:00+00:00"},
                                                            "expired"),
}


@pytest.mark.parametrize("event", sorted(INVALIDATING))
def test_an_event_on_one_source_stops_the_cached_answer_for_everyone(led, event):
    cache, cached, cb = two_sources(led, {"subjects": ["person:x"]} if event == "erase by subject" else None)
    assert all(served(cache, p) for p in EVERYONE)
    INVALIDATING[event](led, cb)
    assert not any(served(cache, p) for p in EVERYONE)
    assert led.get(cached, exact=True)["status"] != "active" or event.startswith("expire")


def test_a_released_quarantine_serves_the_cached_answer_again(led):
    cache, _, _ = two_sources(led)
    led.quarantine("wiki://b", "review")
    assert not served(cache)
    led.release("wiki://b")
    assert served(cache)


def test_a_source_expiring_later_stops_the_answer_then(led):
    soon = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
    cache, _, _ = two_sources(led, {"valid_to": soon})
    assert served(cache)
    assert not served(cache, Policy(as_of=datetime.now(timezone.utc) + timedelta(days=2)))


@pytest.mark.parametrize("withdraw", ["quarantine", "retract"])
def test_replaying_the_past_never_serves_a_withdrawn_answer(led, withdraw):
    """Point-in-time replay shows records as they were; the cache serves only what is active now."""
    cache, cached, _ = two_sources(led)
    before = led.conn.execute("SELECT clock_timestamp() AS t").fetchone()["t"]  # the database's clock, not ours
    getattr(led, withdraw)("wiki://b", "withdrawn")
    replay = Policy(as_of=before, point_in_time=True, bypass_acl=True)
    # The replay itself does see the answer as it was (so the check below isn't vacuous)...
    assert [h.record_id for h in led.search_vector(cache._qvec(Q), cache.model, replay, side_index=True)] == [cached]
    # ...but the cache doesn't serve it.
    assert not served(cache, replay)
    assert not served(cache, Policy(as_of=before, point_in_time=True))


# A relabel re-filters (ADR-0022): the cached answer's labels are recomputed in the relabel's transaction,
# so it is served to exactly the callers the new labels allow, and a reviewer's approval lapses when they became
# stricter; a loosening keeps it (AY-13).
RELABELS = [  # (b's labels before, the relabel, a policy served before and not after, one served after)
    ({}, {"readers": ["group:finance"]}, Policy(), FIN),
    ({"readers": ["group:finance"]}, {"readers": ["*"]}, None, Policy()),  # loosening widens who gets it
    ({}, {"trust": "low"}, Policy(min_trust="verified"), Policy()),
    ({}, {"pii": True}, Policy(allow_pii=False), Policy()),
    ({}, {"egress": ["local"]}, Policy(destination="anthropic"), Policy(destination="local")),
    ({}, {"license": "cc-by-nc"}, Policy(commercial_use=True), Policy()),
]


@pytest.mark.parametrize("before, relabel, lost, kept", RELABELS, ids=[str(r[1]) for r in RELABELS])
def test_a_relabel_re_filters_the_cached_answer(led, before, relabel, lost, kept):
    cache, cached, _ = two_sources(led, before)
    led.approve_answer(cached, "reviewer")
    if lost is not None:
        assert served(cache, lost)
    if relabel.get("readers") == ["*"]:
        assert not served(cache, kept)  # not yet readable by everyone
    led.relabel("wiki://b", relabel, "reclassified")
    if lost is not None:
        assert not served(cache, lost)
    assert served(cache, kept)
    loosened = relabel.get("readers") == ["*"]
    assert served(cache, kept, approved_only=True) == loosened  # the approval lapsed with a tightening, not a loosening
    assert led.get(cached, exact=True)["status"] == "active"  # re-filtered, not invalidated


def test_an_answer_cached_again_after_invalidation_is_served(led):
    cache, _, _ = two_sources(led)
    led.retract("wiki://b", "withdrawn")
    a2 = led.put_source("Monitors up to $450.", "wiki://c", BASE)
    fresh = cache.store(Q, "$450", [led.derive("chunk", "Monitors up to $450.", [a2], "split@1")], "agent@1")
    hit = cache.lookup(Q)
    assert hit and hit.cached_answer_id == fresh and hit.answer == "$450"
