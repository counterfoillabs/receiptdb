"""M3-17: the unknown-provenance label. A source nothing vouches for is unknown by default, what is derived from it
inherits it, a read policy can leave it out, lineage shows it, and vouching for the source (a relabel) clears it
everywhere downstream."""

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy

EMB = HashEmbedder("hash-bow@v1")
KNOWN = {"trust": "verified", "license": "internal", "unknown_provenance": False}
UNSAID = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema="receipt_test")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


def _chunk(led, text, uri, labels):
    src = led.put_source(text, uri, labels)
    chunk = led.derive("chunk", text, [src], "chunker@1")
    led.embed(chunk, EMB)
    return src, chunk


def test_default_inheritance_and_the_stored_row(led):
    src, chunk = _chunk(led, "vpn setup guide", "wiki://unsaid", UNSAID)
    assert led.get(src)["unknown_provenance"] and led.get(chunk)["unknown_provenance"]
    k_src, k_chunk = _chunk(led, "vpn throughput", "wiki://known", KNOWN)
    assert not led.get(k_src)["unknown_provenance"] and not led.get(k_chunk)["unknown_provenance"]
    mixed = led.derive("summary", "both", [chunk, k_chunk], "summarize@1")
    assert led.get(mixed)["unknown_provenance"]                                  # one unknown input is enough
    batch = led.derive_many([{"kind": "summary", "payload": "x", "inputs": [k_chunk], "transform": "s@1"},
                              {"kind": "summary", "payload": "y", "inputs": [chunk], "transform": "s@1"}])
    assert [led.get(i)["unknown_provenance"] for i in batch] == [False, True]


def test_a_policy_can_leave_unknown_provenance_out_of_every_search(led):
    _chunk(led, "vpn setup guide", "wiki://unsaid", UNSAID)
    _chunk(led, "vpn throughput benchmark", "wiki://known", KNOWN)
    origins = lambda hits: {h.labels.origins[0] for h in hits}  # noqa: E731
    assert origins(led.search("vpn", EMB)) == {"wiki://unsaid", "wiki://known"}
    strict = Policy(allow_unknown_provenance=False)
    assert origins(led.search("vpn", EMB, strict)) == {"wiki://known"}
    assert origins(led.search("vpn", EMB, strict, mode="vector")) == {"wiki://known"}
    assert origins(led.search("vpn", EMB, strict, mode="keyword")) == {"wiki://known"}
    assert all(h.labels.unknown_provenance for h in led.search("vpn", EMB) if h.labels.origins[0] == "wiki://unsaid")


def test_vouching_for_a_source_clears_it_downstream_and_withdrawing_the_vouch_restores_it(led):
    src, chunk = _chunk(led, "vpn setup guide", "wiki://unsaid", UNSAID)
    answer = led.derive("summary", "gist", [chunk], "summarize@1")
    led.relabel("wiki://unsaid", {"unknown_provenance": False}, reason="the wiki's owner confirmed the origin")
    assert not led.get(answer)["unknown_provenance"] and not led.get(chunk)["unknown_provenance"]
    assert {h.labels.origins[0] for h in led.search("vpn", EMB, Policy(allow_unknown_provenance=False))} == {"wiki://unsaid"}
    led.relabel("wiki://unsaid", {"unknown_provenance": True}, reason="the owner withdrew it")
    assert led.get(answer)["unknown_provenance"]


def test_a_repeated_write_can_set_the_flag_but_only_a_relabel_clears_it(led):
    """Audit F-15 (the review's AP-2): looser labels need a relabel with a reason. Written again saying known, a source
    written without saying stays unknown, and no relabel is logged; written again saying unknown, a known one turns."""
    src, chunk = _chunk(led, "vpn setup guide", "wiki://unsaid", UNSAID)
    led.put_source("vpn setup guide", "wiki://unsaid", KNOWN)
    assert led.get(src)["unknown_provenance"] and led.get(chunk)["unknown_provenance"]
    assert not led.conn.execute("SELECT 1 FROM events WHERE op = 'relabel'").fetchone()
    k_src, k_chunk = _chunk(led, "vpn throughput", "wiki://known", KNOWN)
    led.put_source("vpn throughput", "wiki://known", {**KNOWN, "unknown_provenance": True})
    assert led.get(k_src)["unknown_provenance"] and led.get(k_chunk)["unknown_provenance"]
    led.relabel("wiki://unsaid", {"unknown_provenance": False}, reason="the wiki's owner confirmed the origin")
    assert not led.get(chunk)["unknown_provenance"]


def test_lineage_and_explain_show_it(led):
    src, chunk = _chunk(led, "vpn setup guide", "wiki://unsaid", UNSAID)
    assert "unknown-provenance" in led.explain(chunk, exact=True)
    assert all(n["labels"]["unknown_provenance"] for n in led.lineage(chunk, exact=True)["nodes"].values())
    k_src, k_chunk = _chunk(led, "vpn throughput", "wiki://known", KNOWN)
    assert "unknown-provenance" not in led.explain(k_chunk, exact=True)


def test_an_import_s_origin_is_confirmed_by_prefix_in_one_cascade_keeping_its_approvals(led):
    """AY-13: the remedy docs/guides/importing.md gives (relabel once you know) for every point of an import at once: one relabel
    event and one cascade, however many sources; approvals on them hold (a loosening); a tombstone under the prefix and
    a source outside it are left alone."""
    chunks = [_chunk(led, f"point {i}", f"qdrant://h/docs/{i}", UNSAID)[1] for i in range(30)]
    _, outside = _chunk(led, "elsewhere", "qdrant://h/docs-other/1", UNSAID)
    _chunk(led, "gone point", "qdrant://h/docs/gone", UNSAID)
    led.erase(uri="qdrant://h/docs/gone", reason="takedown")
    answer = led.record_answer("q", "a", chunks[:2], "agent@1")
    led.approve_answer(answer, "compliance@acme")
    impact = led.relabel(None, {"unknown_provenance": False}, "the store's owner confirmed the origin",
                         prefix="qdrant://h/docs/")
    assert impact.by_kind["source"] == 30 and impact.by_kind["chunk"] == 30 and impact.by_kind["answer"] == 1
    assert not any(led.get(c, exact=True)["unknown_provenance"] for c in chunks)
    assert not led.get(answer, exact=True)["unknown_provenance"] and led.approval(answer)
    assert led.get(outside, exact=True)["unknown_provenance"]
    gone = led.conn.execute("SELECT own_labels, acl FROM records WHERE kind = 'source' AND status = 'erased'").fetchone()
    assert gone == {"own_labels": {}, "acl": [["receiptdb:erased"]]}
    (event,) = led.events(ops=("relabel",))
    assert event["detail"]["prefix"] == "qdrant://h/docs/" and event["detail"]["sources"] == 30
    assert "uri" not in event["detail"] and event["detail"]["approvals_lapsed"] == 0


def test_a_prefix_relabel_is_refused_empty_beside_a_uri_or_naming_nothing(led):
    from receiptdb import NotFoundError, ReceiptError
    _chunk(led, "point", "qdrant://h/docs/1", UNSAID)
    with pytest.raises(ReceiptError, match="not both"):
        led.relabel("qdrant://h/docs/1", {"trust": "low"}, "x", prefix="qdrant://h/")
    with pytest.raises(ReceiptError, match="must not be empty"):
        led.relabel(None, {"trust": "low"}, "x", prefix="")
    with pytest.raises(ReceiptError, match="a URI or a prefix"):
        led.relabel(None, {"trust": "low"}, "x")
    with pytest.raises(NotFoundError, match="no source under"):
        led.relabel(None, {"trust": "low"}, "x", prefix="qdrant://h/nothing/")
    with pytest.raises(NotFoundError, match="no source at"):
        led.relabel("qdrant://h/docs/typo", {"trust": "low"}, "x")


def test_a_relabel_of_an_erased_uri_says_it_was_erased(led):
    # BK-5: not "no source at", which sends the operator looking for a typo; 409 at the server, as put_sources gives.
    from receiptdb import ErasedSourceError, NotFoundError
    _chunk(led, "point", "qdrant://h/docs/1", UNSAID)
    led.erase(uri="qdrant://h/docs/1", reason="takedown")
    with pytest.raises(ErasedSourceError, match="qdrant://h/docs/1 was erased"):
        led.relabel("qdrant://h/docs/1", {"trust": "low"}, "x")
    with pytest.raises(NotFoundError, match="keeps only a hash of its URI"):
        led.relabel(None, {"trust": "low"}, "x", prefix="qdrant://h/docs/")


def test_the_relabel_command(led, capsys):
    from receiptdb.cli import main
    _chunk(led, "point", "qdrant://h/docs/1", UNSAID)
    schema = led.schema()
    main(["--schema", schema, "relabel", "--prefix", "qdrant://h/docs/", "--labels", '{"unknown_provenance": false}',
          "--reason", "confirmed", "--json"])
    assert '"total": 3' in capsys.readouterr().out          # the source, its chunk and embedding
    for bad, said in ((["--labels", "[1]"], "a JSON object"), (["--labels", "{"], "a JSON object"),
                      (["--labels", '{"trust": "great"}'], "unknown trust level")):
        with pytest.raises(SystemExit):
            main(["--schema", schema, "relabel", "qdrant://h/docs/1", *bad, "--reason", "x"])
        assert said in capsys.readouterr().err
    with pytest.raises(SystemExit):
        main(["--schema", schema, "relabel", "--labels", "{}", "--reason", "x"])
    assert "a URI or --prefix" in capsys.readouterr().err
