"""Permission-aware retrieval: access inherits into derived data and changes propagate."""

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy

EMB = HashEmbedder()
ENG, FIN = ("user:erin", "group:eng"), ("user:frank", "group:finance")
BOTH = ("user:cfo", "group:eng", "group:finance")


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test_acl")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def setup(led):
    eng = led.put_source("roadmap", "wiki://eng/roadmap", {"trust": "verified", "license": "internal", "readers": ["group:eng"]})
    fin = led.put_source("budget", "wiki://fin/budget", {"trust": "verified", "license": "internal", "readers": ["group:finance"]})
    pub = led.put_source("handbook", "wiki://handbook", {"trust": "verified", "license": "internal"})
    ce = led.derive("chunk", "launch plan for project apollo", [eng], "split@1")
    cf = led.derive("chunk", "apollo budget is 2 million", [fin], "split@1")
    cp = led.derive("chunk", "apollo is our flagship project", [pub], "split@1")
    summary = led.derive("summary", "apollo: launch plan and 2 million budget", [ce, cf], "summarize@1")
    for r in (ce, cf, cp, summary):
        led.embed(r, EMB)
    return {"eng": ce, "fin": cf, "pub": cp, "summary": summary}


def visible(led, principals=None, bypass=False, **kw):
    hits = led.search("apollo budget launch plan", EMB, Policy(principals=principals, bypass_acl=bypass, **kw), k=20)
    return {h.record_id for h in hits}


def test_derived_data_inherits_access_from_every_input(led):
    ids = setup(led)
    assert visible(led, ENG) == {ids["eng"], ids["pub"]}          # the summary also needs finance
    assert visible(led, FIN) == {ids["fin"], ids["pub"]}
    assert visible(led, BOTH) == set(ids.values())                # both groups: the summary too
    assert visible(led, None) == {ids["pub"]}                     # anonymous: unrestricted only
    assert visible(led, bypass=True) == set(ids.values())


def test_revoking_access_on_a_source_propagates_downstream(led):
    ids = setup(led)
    answer = led.record_answer("what's apollo?", "...", [ids["summary"], ids["pub"]], "agent@1", asked_by="cfo")
    impact = led.relabel("wiki://fin/budget", {"readers": ["user:cfo"]}, reason="budget restricted to CFO")
    assert impact.by_kind["summary"] == 1 and impact.by_kind["answer"] == 1
    assert ids["summary"] not in visible(led, BOTH[1:])          # finance group alone no longer enough
    assert ids["summary"] in visible(led, BOTH)                   # the CFO still passes every clause
    acl = led.get(answer)["acl"]
    assert ["group:eng"] in acl and ["user:cfo"] in acl           # the answer carries both requirements


def test_relabel_can_reclassify_pii_and_relax_access(led):
    ids = setup(led)
    led.relabel("wiki://eng/roadmap", {"readers": ["*"], "pii": True}, reason="published; contains names")
    assert ids["eng"] in visible(led, None)
    assert ids["eng"] not in visible(led, None, allow_pii=False)
    assert led.get(ids["summary"])["pii"] is True


def test_ann_search_respects_access(led):
    ids = setup(led)
    led.create_ann_index(EMB.model, EMB.dim)
    assert visible(led, ENG) == {ids["eng"], ids["pub"]}
    assert visible(led, BOTH) == set(ids.values())


def test_relabel_on_a_diamond_shaped_graph_is_fast_and_complete(led):
    import time
    src = led.put_source("root", "wiki://diamond", {"trust": "verified", "license": "internal"})
    layer = [led.derive("chunk", f"c{i}", [src], "t@1") for i in range(2)]
    for depth in range(18):  # each layer derives from both records of the previous one: 2^18 paths
        layer = [led.derive("summary", f"d{depth}-{i}", layer, "s@1") for i in range(2)]
    t = time.perf_counter()
    impact = led.relabel("wiki://diamond", {"readers": ["group:x"]}, reason="restrict")
    assert time.perf_counter() - t < 5 and impact.by_kind["summary"] == 36
    assert ["group:x"] in led.get(layer[0])["acl"]
