"""Races between lifecycle operations and the features built on them (roadmap M2-07): holds vs erase, the answer
cache and approvals vs retract, the same URI ingested twice at once. Each test opens a transaction on one
connection, starts the other operation on a second, waits until it is blocked on a lock (an explicit barrier,
`tests.helpers.wait_until_blocked`), then commits the first; the outcome must be what one order or the other gives.
Pairs of every lifecycle operation at once: `tests/hunt/test_gate_pairs.py` (the 0.5 gate)."""

import threading

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger
from receiptdb.cache import AnswerCache
from tests.helpers import wait_until_blocked

SCHEMA = "receipt_test_races"
L = {"trust": "verified", "license": "internal"}
DANA = "person:dana@example.com"
EMB = HashEmbedder()


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def while_open(led, first, second):
    """Run `first(a)` in an open transaction on connection a; start `second(b)` on b, wait until it's blocked, then
    commit a. Returns what `second` returned or raised."""
    a, b = Ledger.connect(schema=SCHEMA), Ledger.connect(schema=SCHEMA)
    out = {}

    def run():
        try:
            out["r"] = second(b)
        except Exception as e:  # noqa: BLE001
            out["r"] = e

    try:
        with a.conn.transaction():
            first(a)
            t = threading.Thread(target=run)
            t.start()
            wait_until_blocked(led)
            assert t.is_alive()
        t.join(30)
    finally:
        a.close(), b.close()
    return out["r"]


def status(led, rid):
    return led.conn.execute("SELECT status FROM records WHERE id = %s", (rid,)).fetchone()["status"]


def test_a_hold_placed_while_an_erasure_starts_keeps_what_it_covers(led):
    src = led.put_source("Dana's contract", "hr://dana", {**L, "subjects": [DANA]})
    chunk = led.derive("chunk", "contract terms", [src], "split@1")
    cert = while_open(led, lambda a: a.place_hold("Doe v. Acme", uri="hr://dana", reason="litigation"),
                      lambda b: b.erase(subject=DANA, reason="GDPR"))
    assert not cert.records and {h["id"] for h in cert.held} == {src, chunk}   # the erasure saw the hold
    assert status(led, src) == "held" and status(led, chunk) == "held"


def test_a_hold_released_while_an_erasure_starts_lets_it_erase(led):
    src = led.put_source("Dana's contract", "hr://dana", {**L, "subjects": [DANA]})
    hold = led.place_hold("Doe v. Acme", uri="hr://dana", reason="litigation")
    cert = while_open(led, lambda a: a.release_hold(hold["id"], "settled"),
                      lambda b: b.erase(subject=DANA, reason="GDPR"))
    assert [rid for rid, _ in cert.records] == [src] and not cert.held and status(led, src) == "erased"


def test_an_answer_cached_while_its_source_is_retracted_is_never_served(led):
    src = led.put_source("Monitors up to $300.", "wiki://policy", L)
    chunk = led.derive("chunk", "Monitors up to $300.", [src], "split@1")
    cache = AnswerCache(led, EMB, threshold=0.8)
    impact = while_open(led, lambda a: AnswerCache(a, EMB, threshold=0.8).store(
                            "how much for a monitor", "$300", [chunk], "agent@1", asked_by="eli"),
                        lambda b: b.retract("wiki://policy", "withdrawn"))
    assert impact.by_kind["answer"] == 1                                       # the retraction caught the new answer
    assert cache.lookup("how much for a monitor?") is None


def test_an_answer_approved_while_its_source_is_retracted_is_never_served_as_approved(led):
    src = led.put_source("Monitors up to $300.", "wiki://policy", L)
    chunk = led.derive("chunk", "Monitors up to $300.", [src], "split@1")
    cache = AnswerCache(led, EMB, threshold=0.8)
    answer = cache.store("how much for a monitor", "$300", [chunk], "agent@1", asked_by="eli")
    while_open(led, lambda a: a.approve_answer(answer, "reviewer", "checked"),
               lambda b: b.retract("wiki://policy", "withdrawn"))
    assert status(led, answer) == "retracted"
    assert cache.lookup("how much for a monitor?", approved_only=True) is None
    assert led.approval(answer) is None                                        # the approval doesn't hold


def test_the_same_document_ingested_twice_at_once_is_one_record(led):
    barrier, out = threading.Barrier(2), []

    def ingest():
        c = Ledger.connect(schema=SCHEMA)
        try:
            barrier.wait()
            out.append(c.put_source("the travel policy", "wiki://policy", L))
        finally:
            c.close()

    ts = [threading.Thread(target=ingest) for _ in range(2)]
    for t in ts:
        t.start()
    for t in ts:
        t.join(30)
    assert len(out) == 2 and out[0] == out[1]
    assert led.conn.execute("SELECT count(*) AS n FROM records WHERE uri = 'wiki://policy'").fetchone()["n"] == 1


# --- a relabel waiting on an erasure of the same source (the 0.7 gate, BY-1) --------------------------------------------

def tombstone_untouched(led, rid):
    """The tombstone as the erasure left it: no own labels, access closed, every subject a hash."""
    from receiptdb.hashing import Hasher
    row = led.conn.execute("SELECT status, own_labels, acl, subjects FROM records WHERE id = %s", (rid,)).fetchone()
    return (row["status"] == "erased" and row["own_labels"] == {} and row["acl"] == [["receiptdb:erased"]]
            and all(Hasher.is_hashed(s) for s in row["subjects"]))


def test_a_relabel_waiting_on_an_erasure_is_refused_as_erased(led, relabel_path):
    from receiptdb import ErasedSourceError
    src = led.put_source("Dana's HR note", "hr://dana", {**L, "subjects": [DANA]})
    chunk = led.derive("chunk", "Dana's HR note text", [src], "split@1")
    out = while_open(led, lambda a: a.erase(subject=DANA, reason="GDPR"),
                     lambda b: b.relabel("hr://dana", {"readers": ["group:hr"]}, "restricted"))
    assert isinstance(out, ErasedSourceError), out
    assert tombstone_untouched(led, src) and tombstone_untouched(led, chunk)
    assert not led.holds_subject(DANA)


def test_a_prefix_relabel_waiting_on_an_erasure_leaves_the_tombstone(led, relabel_path):
    src = led.put_source("Dana's HR note", "hr://dana", {**L, "subjects": [DANA]})
    handbook = led.put_source("the HR handbook", "hr://handbook", L)
    part = led.derive("chunk", "the handbook's first part", [handbook], "split@1")  # a cascade below it, either path
    impact = while_open(led, lambda a: a.erase(uri="hr://dana", reason="request"),
                        lambda b: b.relabel(None, {"readers": ["group:hr"]}, "restricted", prefix="hr://"))
    assert [rid for rid, _ in impact.records] == [handbook, part]
    assert tombstone_untouched(led, src)
    assert led.get(handbook)["acl"] == led.get(part)["acl"] == [["group:hr"]]


def test_a_relabel_waiting_on_an_erasure_of_one_version_relabels_the_other(led, relabel_path):
    """An erasure by subject reaches the version that names them, not the later one at the same URI that doesn't."""
    old = led.put_source("Dana's HR note", "hr://note", {**L, "subjects": [DANA]})
    new = led.put_source("The HR note, anonymised", "hr://note", L)
    part = led.derive("chunk", "the anonymised note's text", [new], "split@1")
    impact = while_open(led, lambda a: a.erase(subject=DANA, reason="GDPR"),
                        lambda b: b.relabel("hr://note", {"readers": ["group:hr"]}, "restricted"))
    assert [rid for rid, _ in impact.records] == [new, part]
    assert tombstone_untouched(led, old) and led.get(new)["acl"] == led.get(part)["acl"] == [["group:hr"]]


def test_a_repeated_write_with_stricter_labels_waiting_on_an_erasure(led):
    """The path a connector sync's permission change takes (M4-08): the batch item is refused as erased, the batch's
    other items are written, nothing is left in plaintext and a second erasure has nothing to do; the single write
    raises it."""
    from receiptdb import ErasedSourceError
    src = led.put_source("Dana's HR note", "hr://dana", {**L, "subjects": [DANA]})
    stricter = {**L, "subjects": [DANA], "readers": ["group:hr"]}
    out = while_open(led, lambda a: a.erase(subject=DANA, reason="GDPR"),
                     lambda b: b.put_sources([{"uri": "hr://dana", "text": "Dana's HR note", "labels": stricter},
                                              {"uri": "wiki://other", "text": "Another page", "labels": L}]))
    assert isinstance(out[0], ErasedSourceError) and isinstance(out[1], str), out
    assert led.get(out[1])["status"] == "active"
    assert tombstone_untouched(led, src) and not led.holds_subject(DANA)
    assert not led.erase(subject=DANA, reason="again").records

    src = led.put_source("Erin's HR note", "hr://erin", {**L, "subjects": ["person:erin@example.com"]})
    out = while_open(led, lambda a: a.erase(uri="hr://erin", reason="request"),
                     lambda b: b.put_source("Erin's HR note", "hr://erin", {**L, "subjects": ["person:erin@example.com"],
                                                                            "readers": ["group:hr"]}))
    assert isinstance(out, ErasedSourceError), out
    assert tombstone_untouched(led, src)


def test_a_repeated_write_of_a_version_erased_while_it_waited_is_refused_whole(led):
    """The version a batch item repeats is erased (it names the subject) while the later version at its URI isn't: the
    item is refused as erased, as a write of erased content is, and its stricter labels reach no version."""
    from receiptdb import ErasedSourceError
    old = led.put_source("Dana's HR note", "hr://note", {**L, "subjects": [DANA]})
    new = led.put_source("The HR note, anonymised", "hr://note", L)
    out = while_open(led, lambda a: a.erase(subject=DANA, reason="GDPR"),
                     lambda b: b.put_sources([{"uri": "hr://note", "text": "Dana's HR note",
                                               "labels": {**L, "subjects": [DANA], "readers": ["group:hr"]}}]))
    assert isinstance(out[0], ErasedSourceError), out
    assert tombstone_untouched(led, old) and led.get(new)["acl"] != [["group:hr"]]
    assert not led.conn.execute("SELECT 1 FROM events WHERE op = 'relabel'").fetchone()


# --- a repeated write waiting on an erasure, a retraction or a supersession of its version (FV-7) ---------------------

POLICY = "Staff may work from home two days a week."


def pre_0030(led, rid):
    """The version as a release before migration 0030 left it: no tag kept, so a repeat tagged write backfills it (and
    its transaction writes, and locks what it repeats)."""
    led.conn.execute("UPDATE records SET version_tag = NULL WHERE id = %s", (rid,))


def test_a_repeat_write_waiting_on_an_erasure_is_refused_as_erased(led):
    from receiptdb import ErasedSourceError
    rid = led.put_source(POLICY, "hr://policy", L, version_tag="3")
    pre_0030(led, rid)
    out = while_open(led, lambda a: a.erase(uri="hr://policy", reason="request"),
                     lambda b: b.put_source(POLICY, "hr://policy", L, version_tag="3"))
    assert isinstance(out, ErasedSourceError) and "was erased while this was written" in str(out), out
    row = led.conn.execute("SELECT status, version_tag FROM records WHERE id = %s", (rid,)).fetchone()
    assert row["status"] == "erased" and row["version_tag"] is None          # and no tag on the tombstone (FV-1)


def test_a_batchs_repeat_beside_a_new_version_waiting_on_an_erasure_is_refused_too(led):
    """The new version's lock waits for the erasure, and the repeat's answer agrees with the new version's."""
    from receiptdb import ErasedSourceError
    rid = led.put_source(POLICY, "hr://policy", L, version_tag="3")
    out = while_open(led, lambda a: a.erase(uri="hr://policy", reason="request"),
                     lambda b: b.put_sources([{"uri": "hr://policy", "text": "A new version, same URI."},
                                              {"uri": "hr://policy", "text": POLICY, "labels": L, "version_tag": "3"}]))
    assert all(isinstance(r, ErasedSourceError) for r in out), out
    assert status(led, rid) == "erased"


def test_a_repeat_write_waiting_on_a_retraction_is_refused_as_retracted(led):
    from receiptdb import RetractedSourceError
    rid = led.put_source(POLICY, "hr://policy", L, version_tag="3")
    pre_0030(led, rid)
    out = while_open(led, lambda a: a.retract("hr://policy", "withdrawn"),
                     lambda b: b.put_source(POLICY, "hr://policy", L, version_tag="3"))
    assert isinstance(out, RetractedSourceError) and "was retracted while this was written" in str(out), out
    assert status(led, rid) == "retracted"


def test_a_repeat_write_waiting_on_a_supersession_is_refused_as_superseded(led):
    from receiptdb import SupersededSourceError
    rid = led.put_source(POLICY, "hr://policy", L, version_tag="3")
    pre_0030(led, rid)
    new = led.put_source("Staff may work from home three days a week.", "hr://policy", L, version_tag="4")
    led.conn.execute("UPDATE records SET status = 'active', status_reason = NULL WHERE id = %s", (rid,))  # both live
    out = while_open(led, lambda a: a.supersede("hr://policy", new, reason="the new policy"),
                     lambda b: b.put_source(POLICY, "hr://policy", L, version_tag="3"))
    assert isinstance(out, SupersededSourceError), out
    assert status(led, rid) == "superseded"


def test_a_repeat_write_whose_rescreen_waits_on_an_erasure_is_refused(led):
    """A version a scanner couldn't screen is screened again by the next write (M3-33); the write waits for an erasure
    of it under the URI's lock, and is refused rather than reporting the tombstone written."""
    from receiptdb import ErasedSourceError
    from tests.test_scanners import Switch
    s = Switch()
    led.scanners = [s]
    rid = led.put_source(POLICY, "wiki://held", L)
    assert status(led, rid) == "quarantined"
    s.up = True

    def repeat(b):
        b.scanners = [s]
        return b.put_source(POLICY, "wiki://held", L)
    out = while_open(led, lambda a: a.erase(uri="wiki://held", reason="request"), repeat)
    assert isinstance(out, ErasedSourceError), out
    assert status(led, rid) == "erased"
    assert [v["outcome"] for v in led.verdicts(rid)] == ["error"]           # the rescreen changed nothing on the tombstone


def test_a_plain_repeat_during_an_erasure_returns_before_it_commits(led):
    """Section 2 of `internal/roadmap/fv7-design.md`: a repeat that writes nothing takes no lock and doesn't wait. It
    returns the ID while the erasure is still open, and the erasure, committing after it, erases the version and lists
    it in the certificate."""
    rid = led.put_source(POLICY, "hr://policy", L, version_tag="3")
    a, b = Ledger.connect(schema=SCHEMA), Ledger.connect(schema=SCHEMA)
    reached, release, out = threading.Event(), threading.Event(), {}
    a.erase_hooks.append(lambda ledger, ids: (reached.set(), release.wait(30)))  # inside the erasure's transaction

    def erase():
        out["cert"] = a.erase(uri="hr://policy", reason="request")
    t = threading.Thread(target=erase)
    try:
        t.start()
        assert reached.wait(30), "the erasure never reached its hooks"
        out["repeat"] = b.put_source(POLICY, "hr://policy", L, version_tag="3")   # returns: no lock waited for
        assert t.is_alive()                                                         # the erasure still open
        release.set()
        t.join(30)
    finally:
        release.set()
        a.close(), b.close()
    assert out["repeat"] == rid
    assert (rid, "source") in out["cert"].records and status(led, rid) == "erased"


def test_a_repeat_with_nothing_to_write_takes_no_lock(led):
    """The steady state of a re-run (an import, an ingest, a store put back) stays the read-only transaction it was:
    no row lock, which would set the row's xmax (and write WAL, and dirty the page)."""
    rids = led.put_sources([{"uri": f"doc://{i}", "text": f"page {i}", "labels": L, "version_tag": "v1"} for i in range(3)])

    def xmax():
        return [r["x"] for r in led.conn.execute("SELECT xmax::text AS x FROM records WHERE id = ANY(%s) ORDER BY id",
                                                 (rids,))]
    before = xmax()
    assert led.put_sources([{"uri": f"doc://{i}", "text": f"page {i}", "labels": L, "version_tag": "v1"}
                            for i in range(3)]) == rids
    assert led.put_source("page 0", "doc://0", L, version_tag="v1") == rids[0]
    assert xmax() == before


@pytest.mark.parametrize("change", ["quarantine", "release"])
def test_a_repeat_write_waiting_on_a_quarantine_or_release_still_returns_the_id(led, change):
    """Only an erasure, a retraction or a supersession refuses a repeat: a status change that leaves the version there
    (a quarantine by hand, its release) is waited for and the write returns the ID, as one call later would."""
    rid = led.put_source(POLICY, "hr://policy", L, version_tag="3")
    pre_0030(led, rid)
    if change == "release":
        led.quarantine("hr://policy", "a look first")
    first = ((lambda a: a.quarantine("hr://policy", "a look first")) if change == "quarantine"
             else (lambda a: a.release("hr://policy", "looked")))
    out = while_open(led, first, lambda b: b.put_source(POLICY, "hr://policy", L, version_tag="3"))
    assert out == rid, out
    assert status(led, rid) == ("quarantined" if change == "quarantine" else "active")
    assert led.conn.execute("SELECT version_tag FROM records WHERE id = %s", (rid,)).fetchone()["version_tag"] == "3"
