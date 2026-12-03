"""Access decisions in the ledger (roadmap M2-16, audit F-33): with `Ledger.access` set, the ledger's own read and
write methods apply the caller's access, so a route that forgets a check still can't leak or build on what the
caller can't read. Every case here calls the ledger directly, with no route in between. And erasure in steps."""

from datetime import timedelta

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, NotFoundError, Policy
from receiptdb.ledger import Access, AccessDenied
from receiptdb.memory import ReceiptMemory

SCHEMA = "receipt_test_access_in_ledger"
EMB = HashEmbedder()
L = {"trust": "verified", "license": "internal"}


class NoModel:
    name = "none"


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.access = None
    led.close()


def corpus(led) -> dict:
    hr = led.put_source("salary bands for 2027", "wiki://hr", {**L, "readers": ["group:hr"]})
    pub = led.put_source("the cafeteria menu", "wiki://menu", L)
    out = {"hr": hr, "pub": pub}
    for name, src, text in (("hr_chunk", hr, "salary bands for 2027"), ("pub_chunk", pub, "the cafeteria menu")):
        out[name] = led.derive("chunk", text, [src], "split@1")
        led.embed(out[name], EMB)
    return out


ENG = Access(principals=("group:eng",))                      # a bound key acting as group:eng


def test_a_bound_caller_reads_only_as_its_principals_whatever_the_policy_says(led):
    ids = corpus(led)
    led.access = ENG
    with pytest.raises(NotFoundError):
        led.get(ids["hr"])
    with pytest.raises(NotFoundError):
        led.get(ids["hr"], Policy(principals=("group:hr",)))  # can't claim other principals
    assert led.get(ids["pub"])["id"] == ids["pub"]
    wide = Policy(principals=("group:hr",), bypass_acl=True)
    assert {h.payload for h in led.search("salary", EMB, wide, k=10)} == {"the cafeteria menu"}
    assert {h.payload for h in led.search("salary", EMB, wide, k=10, mode="hybrid")} == {"the cafeteria menu"}
    assert {r["id"] for r in led.list_records(policy=wide)} == {ids["pub"], ids["pub_chunk"]} | {
        r["id"] for r in led.list_records(kind="embedding", policy=wide)}
    assert sum(led.impact_preview("wiki://hr", wide).values()) == 0
    assert led.passages([ids["hr_chunk"], ids["pub_chunk"]]) == ["the cafeteria menu"]


def test_expiring_is_constrained_like_every_other_read(led):
    """`expiring` applied the policy it was given, and none when given none; the review of M2-16 found the
    route then listed every expiring record's ID and kind to every caller. Constrained in the ledger now."""
    soon = (led.now() + timedelta(days=1)).isoformat()
    hr = led.put_source("the bands end", "wiki://hr-ends", {**L, "readers": ["group:hr"], "valid_to": soon})
    pub = led.put_source("the menu ends", "wiki://menu-ends", {**L, "valid_to": soon})
    week = led.now() + timedelta(days=7)
    led.access = ENG
    assert [r for r, _ in led.expiring(week).records] == [pub]
    assert [r for r, _ in led.expiring(week, policy=Policy(principals=("group:hr",), bypass_acl=True)).records] == [pub]
    led.access = Access()                                   # an unbound key without admin: what everyone may read
    assert [r for r, _ in led.expiring(week).records] == [pub]
    led.access = Access(may_bypass=True, sees_withdrawn=True, admin=True)
    assert {r for r, _ in led.expiring(week).records} == {hr, pub}


def test_a_bound_caller_cant_build_on_what_it_cant_read(led):
    ids = corpus(led)
    led.access = ENG
    with pytest.raises(NotFoundError, match="unknown inputs"):
        led.derive("summary", "the bands", [ids["hr_chunk"]], "s@1")
    with pytest.raises(NotFoundError, match="unknown inputs"):
        led.derive_many([{"kind": "summary", "payload": "x", "inputs": [ids["hr_chunk"]], "transform": "s@1"}])
    with pytest.raises(NotFoundError, match="unknown inputs"):
        led.record_answer("bands?", "secret", [ids["hr_chunk"]], "agent@1")
    with pytest.raises(NotFoundError, match="unknown inputs"):
        led.put_embedding(ids["hr_chunk"], EMB.embed("x"), EMB.model)
    assert led.derive("summary", "the menu", [ids["pub_chunk"]], "s@1")


def test_a_trust_ceiling_and_a_label_floor_apply_to_every_write(led):
    led.access = Access(principals=("group:eng",), max_trust="medium",
                        labels_floor={"readers": ["group:eng"], "egress": ["local"]})
    with pytest.raises(AccessDenied, match="medium"):
        led.put_source("an import", "wiki://imported", {**L})
    src = led.put_source("an import", "wiki://imported", {"trust": "medium", "license": "internal"})
    chunk = led.derive("chunk", "an import", [src], "split@1")
    (batch,) = led.derive_many([{"kind": "chunk", "payload": "batch", "inputs": [src], "transform": "split@1"}])
    led.relabel("wiki://imported", {"readers": ["*"]}, "open it")
    led.access = None
    for rid in (src, chunk, batch):
        row = led.get(rid)
        assert ["group:eng"] in row["acl"] and row["egress"] == [["local"]], rid


def test_bypass_withdrawn_content_and_replay_are_for_the_scopes_that_may(led):
    ids = corpus(led)
    led.retract("wiki://menu", "withdrawn")
    led.access = Access()                                   # an unbound read or write key
    with pytest.raises(NotFoundError):
        led.get(ids["hr"])                                  # no policy: what everyone may read
    assert led.get(ids["hr"], Policy(principals=("group:hr",)))["id"] == ids["hr"]  # it acts for whom it says
    assert [h.payload for h in led.search("salary", EMB, Policy(bypass_acl=True), k=10)] == []  # no bypass
    assert led.get(ids["pub"], Policy(include_withdrawn=True))["payload"] != "the cafeteria menu"  # content withheld
    with pytest.raises(AccessDenied, match="replay"):
        led.search("menu", EMB, Policy(point_in_time=True, as_of=led.now()), k=5)
    with pytest.raises(AccessDenied, match="include_expired"):
        led.search("menu", EMB, Policy(include_expired=True), k=5)
    with pytest.raises(AccessDenied):
        led.search("menu", EMB, Policy(as_of=led.now() - timedelta(days=1)), k=5)
    led.access = Access(may_bypass=True, sees_withdrawn=True, admin=True)  # admin
    assert led.get(ids["hr"])["id"] == ids["hr"]
    assert led.get(ids["pub"], Policy(include_withdrawn=True))["payload"] == "the cafeteria menu"
    assert {h.payload for h in led.search("salary", EMB, Policy(bypass_acl=True), k=10)} == {"salary bands for 2027"}


def test_memory_acts_only_for_the_signed_in_user(led):
    mem = ReceiptMemory(led, EMB, NoModel())
    src = led.put_source("ann: tea", "chat://ann", {**L, "readers": ["user:ann"], "subjects": ["user:ann"]})
    ann_memory = led.derive("memory", "Ann likes tea", [src], "memory:x@1", meta={"user_id": "ann"},
                            labels={"readers": ["user:ann"]})
    led.access = Access(principals=("user:bob",), user="bob")
    for call in (lambda: mem.get_all("ann"), lambda: mem.search("tea", "ann"), lambda: mem.delete_all("ann"),
                 lambda: mem.forget("ann")):
        with pytest.raises(AccessDenied):
            call()
    with pytest.raises(NotFoundError):                      # not readable by bob: not even its existence
        mem.update(ann_memory, "Ann likes coffee")
    led.access = Access()                                   # a service key without admin
    with pytest.raises(AccessDenied, match="admin"):
        mem.forget("ann")
    led.access = Access(principals=("user:ann",), user="ann")
    assert [m["memory"] for m in mem.get_all("ann")] == ["Ann likes tea"]


def test_deleting_a_users_memories_reaches_only_what_the_caller_may_read(led):
    """0.5 gate, G-2: `delete_all` retracted by user id with no readability check, so a bound key reached memories
    it couldn't read. It reaches what the caller may read, as `get_all` lists: a bound key nothing of another user's,
    a service key or the user themselves everything."""
    mem = ReceiptMemory(led, EMB, NoModel())
    src = led.put_source("ann: tea", "chat://ann", {**L, "readers": ["user:ann"], "subjects": ["user:ann"]})
    tea = led.derive("memory", "Ann likes tea", [src], "memory:x@1", meta={"user_id": "ann"}, labels={"readers": ["user:ann"]})
    led.access = Access(principals=("group:eng",))             # a bound service key
    status = lambda rid: led.conn.execute("SELECT status FROM records WHERE id = %s", (rid,)).fetchone()["status"]  # noqa: E731
    assert mem.delete_all("ann") == 0 and status(tea) == "active"
    led.access = Access()                                       # an unbound service key: acts for its users
    assert mem.delete_all("ann") == 1
    coffee = led.derive("memory", "Ann likes coffee", [src], "memory:x@1", meta={"user_id": "ann"}, labels={"readers": ["user:ann"]})
    led.access = Access(principals=("user:ann",), user="ann")   # the user themselves
    assert mem.delete_all("ann") == 1 and status(coffee) == "retracted"
    # The library and an admin key reach every memory of the user, one built on a restricted shared source too.
    shared = led.put_source("sales deck", "drive://deck", {**L, "readers": ["group:sales"]})
    for access in (None, Access(may_bypass=True, sees_withdrawn=True, admin=True)):
        led.access = None
        deck = led.derive("memory", f"Ann likes the deck {access}", [shared], "memory:x@1", meta={"user_id": "ann"},
                          labels={"readers": ["user:ann"]})
        led.access = access
        assert mem.delete_all("ann") == 1 and status(deck) == "retracted", access


def test_erasure_runs_in_steps_that_can_be_checked_alone(led):
    """Seed, decide, apply, log (M2-16): deciding changes nothing and splits held from erasable; applying erases
    exactly its batch; logging writes one event that never names the erased URI."""
    src = led.put_source("dana's ticket", "ticket://dana", {**L, "subjects": ["person:dana"]})
    kept = led.put_source("dana's contract", "contract://dana", {**L, "subjects": ["person:dana"]})
    led.derive("chunk", "the ticket text", [src], "split@1")
    led.place_hold("Dana v. Acme", uri="contract://dana", reason="litigation")
    seed, params = "SELECT id FROM records WHERE subjects @> ARRAY[%(v)s]", {"v": "person:dana"}
    with led.conn.transaction(force_rollback=True):
        led._erase_seed(seed, params)
        erasable, held = led._erase_decide(seed, params, [])
        assert {r["id"] for r in held} == {kept} and len(erasable) == 2
        assert {r["status"] for r in led.conn.execute("SELECT status FROM records")} == {"active"}  # nothing changed
        led._erase_apply(erasable, "request #7")
        statuses = {r["id"]: r["status"] for r in led.conn.execute("SELECT id, status FROM records")}
        assert statuses[kept] == "active" and sorted(statuses.values()).count("erased") == 2
        answers, held_back = led._erase_log(erasable, held, {"uri": "ticket://dana"}, "request #7")
        event = led.conn.execute("SELECT detail FROM events WHERE op = 'erase'").fetchone()["detail"]
        assert "ticket://dana" not in str(event) and event["held"] == 1 and held_back[0]["id"] == kept
