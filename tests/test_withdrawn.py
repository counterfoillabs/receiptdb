"""Withdrawn content (audit F-13): after a retraction, supersession or quarantine, reads under a policy
return the receipt (ID, kind, status, lineage) without the content, unless the policy includes it."""

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy
from receiptdb.cache import AnswerCache

EMB = HashEmbedder()
OPEN = {"trust": "verified", "license": "internal"}
SECRET = "the merger closes on friday"


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_withdrawn")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def withdraw(led, op):
    src = led.put_source(SECRET, "wiki://deal", OPEN)
    chunk = led.derive("chunk", SECRET, [src], "chunk@1")
    led.embed(chunk, EMB)
    answer = AnswerCache(led, EMB).store("when does the merger close?", "on friday", [chunk], "agent@1")
    if op == "retract":
        led.retract("wiki://deal", "withdrawn")
    elif op == "quarantine":
        led.quarantine("wiki://deal", "suspected injection")
    else:
        led.supersede("wiki://deal", led.put_source("the merger is off", "wiki://deal", OPEN), "new version")
    return src, chunk, answer


def everything_read(led, src, chunk, answer, policy):
    return "\n".join(map(str, [
        led.get(chunk, policy, exact=True), led.get(answer, policy, exact=True),
        led.list_records(policy=policy), led.explain(answer, policy=policy, exact=True),
        led.lineage(answer, policy=policy, exact=True), led.descendants(src, policy=policy, exact=True),
    ]))


@pytest.mark.parametrize("op", ["retract", "supersede", "quarantine"])
def test_withdrawn_content_is_withheld_under_a_policy(led, op):
    src, chunk, answer = withdraw(led, op)
    shown = everything_read(led, src, chunk, answer, Policy())
    assert "merger closes" not in shown and "on friday" not in shown
    got = led.get(chunk, Policy(), exact=True)
    assert got["payload"] == "[withdrawn]" and got["status"] != "active"      # the receipt stays
    assert led.lineage(answer, policy=Policy(), exact=True)["nodes"][src]["uri"] == "wiki://deal"


@pytest.mark.parametrize("policy", [None, Policy(include_withdrawn=True)])
def test_the_library_and_auditors_still_see_it(led, policy):
    src, chunk, answer = withdraw(led, "retract")
    assert SECRET in everything_read(led, src, chunk, answer, policy)
    assert led.get(answer, policy, exact=True)["meta"]["answer"] == "on friday"


def test_active_content_is_unaffected(led):
    src = led.put_source(SECRET, "wiki://deal", OPEN)
    chunk = led.derive("chunk", SECRET, [src], "chunk@1")
    assert led.get(chunk, Policy(), exact=True)["payload"] == SECRET
    assert SECRET in led.explain(chunk, policy=Policy(), exact=True)
