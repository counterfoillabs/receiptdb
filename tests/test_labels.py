import pytest

from receiptdb.labels import LabelError, combine, source_labels, tighten


def test_unlabelled_source_is_most_restrictive():
    lab = source_labels(None, "s3://x")
    assert (lab.trust_name, lab.license) == ("untrusted", "restricted")


def test_trust_is_min_and_license_most_restrictive():
    a = source_labels({"trust": "verified", "license": "internal"}, "a")
    b = source_labels({"trust": "low", "license": "cc-by-nc"}, "b")
    out = combine(None, [a, b])
    assert out.trust_name == "low"
    assert out.license == "cc-by-nc"
    assert out.origins == ("a", "b")


def test_own_labels_can_tighten_but_not_loosen():
    low = source_labels({"trust": "low", "license": "cc-by-nc"}, "a")
    assert combine({"trust": "verified", "license": "public"}, [low]).trust_name == "low"
    assert combine({"license": "public"}, [low]).license == "cc-by-nc"
    assert combine({"license": "restricted"}, [low]).license == "restricted"


def test_flags_are_sticky():
    pii = source_labels({"trust": "verified", "license": "internal", "pii": True}, "a")
    out = combine({"ai_generated": True}, [pii])
    assert out.pii and out.ai_generated
    assert combine(None, [out]).ai_generated


def test_rejects_unknown_labels():
    with pytest.raises(LabelError):
        source_labels({"trust": "super-trusted"}, "a")
    with pytest.raises(LabelError):
        source_labels({"licence": "public"}, "a")
    with pytest.raises(LabelError):
        combine(None, [])


def test_stricter_labels_on_a_repeated_write_are_applied_not_dropped():
    """Audit F-15, at the ledger: a repeat put_source tightens (never loosens); a repeat derive with
    stricter labels is refused rather than returning the looser record."""
    import psycopg
    import pytest

    from receiptdb import Ledger, Policy, ReceiptError
    try:
        led = Ledger.connect(schema="receipt_test_labels_repeat")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    try:
        base = {"trust": "verified", "license": "internal"}
        src = led.put_source("Salary bands", "hr://bands", base)
        chunk = led.derive("chunk", "bands", [src], "split@1")
        assert led.put_source("Salary bands", "hr://bands", {**base, "readers": ["group:hr"], "pii": True}) == src
        row = led.get(src)
        assert row["acl"] == [["group:hr"]] and row["pii"] and led.get(chunk)["acl"] == [["group:hr"]]
        led.put_source("Salary bands", "hr://bands", {"readers": ["*"], "trust": "verified"})  # can't loosen
        assert led.get(src)["acl"] == [["group:hr"]]
        plain = led.put_source("Expense policy", "hr://expenses")  # untrusted, restricted, unknown provenance
        led.put_source("Expense policy", "hr://expenses", {"trust": "verified", "license": "public", "unknown_provenance": False})
        row = led.get(plain)  # a label named for the first time can't loosen its default either (M3-17's review, AP-2)
        assert (row["trust"], row["license"], row["unknown_provenance"]) == (0, "restricted", True)
        assert led.conn.execute("SELECT count(*) AS n FROM events WHERE op = 'relabel' AND detail->>'uri' = 'hr://expenses'"
                                ).fetchone()["n"] == 0
        with pytest.raises(ReceiptError, match="looser labels"):
            led.derive("chunk", "bands", [src], "split@1", labels={"readers": ["group:board"]})
        assert not led.search_vector([1.0], "none", Policy(), side_index=True)
    finally:
        led.close()



def test_a_roots_label_left_out_is_its_default_when_tightened():
    """Audit F-15 at the label algebra (M3-17's review, AP-2): a source's missing trust, licence or provenance is the
    strictest default, so a repeated write naming one for the first time can't loosen it, and a value that only
    restates the default isn't recorded (no relabel for it). A derived record's absent label means inherit."""
    from receiptdb.labels import tighten
    assert tighten({}, {"trust": "verified", "license": "public", "unknown_provenance": False}, root=True) == {}
    assert tighten({}, {"trust": "verified", "pii": True}, root=True) == {"pii": True}
    assert tighten({"trust": "medium"}, {"trust": "verified"}, root=True) == {"trust": "medium"}
    assert tighten({"unknown_provenance": False}, {"unknown_provenance": True}, root=True) == {"unknown_provenance": True}
    assert tighten({}, {"trust": "verified"}) == {"trust": "verified"}


def test_labels_that_mean_the_stored_ones_keep_their_spelling():
    """M3-32 at the label algebra: readers, egress and subjects in another order, with duplicates or as a list of one
    clause, and a timestamp in another offset, tighten to the stored labels unchanged; a stricter value still applies."""
    from receiptdb.labels import tighten
    own = {"trust": "verified", "readers": ["group:eng", "user:ana"], "egress": [["local"], ["anthropic", "local"]],
           "subjects": ["person:rae", "person:sam"], "valid_to": "2027-01-01T00:00:00+00:00"}
    same = {"trust": "verified", "readers": [["user:ana", "group:eng", "user:ana"]], "egress": ["local"],
            "subjects": ["person:sam", "person:rae"], "valid_to": "2027-01-01T01:00:00+01:00"}
    assert tighten(own, same, root=True) == own
    assert tighten(own, {"readers": ["group:eng"], "valid_to": "2026-12-31T23:00:00Z"}, root=True) == {
        **own, "readers": [["group:eng"]], "valid_to": "2026-12-31T23:00:00+00:00"}


def test_a_repeated_write_with_equal_labels_changes_nothing():
    """M3-32: `put_source` compared a repeated write's tightened labels with the stored ones as written, and `tighten`
    re-spelled readers as clauses, so every re-run of an import or ingest with readers relabelled every unchanged
    source (a cascade, and an event for the webhooks, the SIEM export and OpenLineage). Compared by meaning now."""
    import psycopg

    from receiptdb import Ledger
    try:
        led = Ledger.connect(schema="receipt_test_labels_equal")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    try:
        def relabels():
            return led.conn.execute("SELECT count(*) AS n FROM events WHERE op = 'relabel'").fetchone()["n"]
        labels = {"trust": "verified", "license": "internal", "readers": ["group:eng", "user:ana"],
                  "egress": ["local", "anthropic"], "subjects": ["person:rae"], "valid_to": "2027-01-01T00:00:00Z"}
        src = led.put_source("Roadmap", "doc://roadmap", labels)
        chunk = led.derive("chunk", "Roadmap", [src], "split@1")
        for again in (labels,
                      {**labels, "readers": ["user:ana", "group:eng", "group:eng"], "egress": [["anthropic", "local"]]},
                      {**labels, "subjects": ["person:rae", "person:rae"], "valid_to": "2027-01-01T02:00:00+02:00"},
                      {"readers": [["group:eng", "user:ana"]]}):
            assert led.put_source("Roadmap", "doc://roadmap", again) == src
        assert relabels() == 0 and led.get(src)["own_labels"] == labels
        led.put_source("Roadmap", "doc://roadmap", {**labels, "readers": ["group:eng"]})  # stricter: still applied (F-15)
        assert relabels() == 1 and led.get(chunk)["acl"] == [["group:eng"]]
    finally:
        led.close()


def test_a_stricter_repeated_write_tightens_every_version_and_loosens_none():
    """Review AR-1 (pre-existing, found by M3-32's review): a repeated write with stricter labels relabelled every
    version at the URI with the written version's whole tightened labels, so an earlier version with stricter labels
    of its own (untrusted, legal only) took the later one's (verified, eng only): looser trust and an audience it never
    had. Each version is tightened by what was written now."""
    import psycopg

    from receiptdb import Ledger
    try:
        led = Ledger.connect(schema="receipt_test_labels_versions")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    try:
        v1 = led.put_source("bands v1", "hr://bands", {"trust": "untrusted", "readers": ["group:legal"]})
        chunk = led.derive("chunk", "bands v1", [v1], "split@1")
        v2 = led.put_source("bands v2", "hr://bands", {"trust": "verified", "readers": ["group:eng", "group:legal"]})
        led.supersede("hr://bands", v2, reason="edited")
        led.put_source("bands v2", "hr://bands", {"readers": ["group:eng"]})  # stricter for v2: applied (F-15)
        assert led.get(v2)["acl"] == [["group:eng"]] and led.get(v2)["trust"] == 3
        for rid in (v1, chunk):  # v1 and what was derived from it: as strict as before and as the write, no looser
            row = led.get(rid)
            assert row["trust"] == 0 and row["acl"] == [["group:eng"], ["group:legal"]], row
        assert led.get(v1)["own_labels"] == {"trust": "untrusted", "readers": [["group:eng"], ["group:legal"]]}
        event = led.conn.execute("SELECT detail FROM events WHERE op = 'relabel'").fetchone()["detail"]
        assert event["labels"] == {"readers": ["group:eng"]}  # what was written, not one version's labels
    finally:
        led.close()


def test_a_source_group_named_like_an_id_matches_nobody():
    """Review finding Z-8: connectors build `group:<name>` from a source's group names, so a Confluence group called
    `id:oid-fin` would have opened its pages to the directory group whose ID is oid-fin. Such a name now matches
    nobody (fail closed); other names are unchanged."""
    from receiptdb.labels import group_by_name
    assert group_by_name("finance") == "group:finance"
    assert group_by_name("id:oid-fin") == "unmatched:group:id:oid-fin"


def test_a_source_that_says_nothing_of_its_origin_is_unknown_provenance():
    assert source_labels(None, "s3://x").unknown_provenance
    assert source_labels({"trust": "verified", "license": "internal"}, "a").unknown_provenance
    assert not source_labels({"unknown_provenance": False}, "a").unknown_provenance


def test_unknown_provenance_is_inherited_and_never_cleared_by_a_derivation():
    known = source_labels({"unknown_provenance": False}, "a")
    unknown = source_labels(None, "b")
    assert not combine(None, [known]).unknown_provenance
    assert combine(None, [known, unknown]).unknown_provenance
    assert combine({"unknown_provenance": True}, [known]).unknown_provenance      # a derivation may add it
    assert combine({"unknown_provenance": False}, [unknown]).unknown_provenance   # but never take it off
    assert "unknown-provenance" in unknown.describe()


def test_unknown_provenance_must_be_a_boolean():
    with pytest.raises(LabelError):
        source_labels({"unknown_provenance": "no"}, "a")
    with pytest.raises(LabelError):
        combine({"unknown_provenance": "no"}, [source_labels(None, "a")])


def test_no_stricter_tells_a_loosening_from_any_tightening():
    """AY-13: what lapses an approval. Every axis loosened (or equal) is no stricter; any one tightened is."""
    from receiptdb.labels import no_stricter
    base = {"trust": "medium", "license": "internal", "readers": [["group:a"], ["group:b", "group:c"]],
            "egress": ["anthropic:eu"], "subjects": ["person:x"], "valid_from": "2026-01-01T00:00:00Z",
            "valid_to": "2027-01-01T00:00:00Z", "pii": True, "unknown_provenance": False}
    old = source_labels(base, "a")
    assert no_stricter(old, old)
    for looser in ({"trust": "verified"}, {"license": "public"}, {"pii": False},
                   {"readers": [["group:a"]]}, {"readers": ["*"]}, {"readers": [["group:a", "group:z"], ["group:b", "group:c"]]},
                   {"egress": ["anthropic"]}, {"egress": ["*"]}, {"subjects": []}, {"valid_from": None},
                   {"valid_to": "2028-01-01T00:00:00Z"}, {"valid_from": "2025-06-01T00:00:00+02:00"}):
        assert no_stricter(old, source_labels({**base, **looser}, "a")), looser
    for stricter in ({"trust": "low"}, {"license": "restricted"}, {"ai_generated": True},
                     {"unknown_provenance": True, "trust": "verified"}, {"readers": [["group:a"], ["group:b"]]},
                     {"readers": [["group:z"], ["group:b", "group:c"]]}, {"egress": ["anthropic:eu:fra"]},
                     {"egress": ["local"]}, {"subjects": ["person:x", "person:y"]}, {"valid_to": "2026-06-01T00:00:00Z"},
                     {"valid_from": "2026-02-01T00:00:00Z"}):
        assert not no_stricter(old, source_labels({**base, **stricter}, "a")), stricter
    unknown = source_labels({**base, "unknown_provenance": True}, "a")
    assert no_stricter(unknown, old) and not no_stricter(old, unknown)                 # an origin confirmed, or withdrawn
    open_ = source_labels({"trust": "medium", "license": "internal", "unknown_provenance": False}, "a")
    assert not no_stricter(open_, source_labels({"trust": "medium", "license": "internal", "unknown_provenance": False,
                                                 "valid_to": "2030-01-01T00:00:00Z"}, "a"))   # an end where there was none


def test_an_unknown_licence_under_a_floor_is_a_label_error():
    """The 0.7 gate, BY-9: a key's licence floor tightened a caller's unknown licence by ranking it unchecked, a
    KeyError (500 at the API); both are checked first, so it is the LabelError (422) a key without a floor gets."""
    from receiptdb.labels import tighten
    from receiptdb.ledger import bound_labels
    with pytest.raises(LabelError, match="unknown license 'cc0'"):
        tighten({"license": "cc0"}, {"license": "internal"})
    with pytest.raises(LabelError, match="unknown license 'cc0'"):
        bound_labels({"license": "cc0"}, None, {"license": "internal"}, root=True)
    assert bound_labels({"license": "public"}, None, {"license": "internal"}, root=True) == {"license": "internal"}


@pytest.mark.parametrize("labels", [{"trust": []}, {"trust": 3}, {"license": {}}, {"readers": 5}, {"readers": True},
                                    {"readers": {"group:eng": 1}}, {"egress": 1.5}, {"subjects": 5},
                                    {"subjects": {"person:a@x.io": 1}}, {"readers": [["a"], 5]},
                                    {"valid_to": "9999-12-31T23:59:59-01:00"}, {"valid_from": "0001-01-01T00:00:00+01:00"}])
def test_a_label_of_the_wrong_type_is_a_label_error(labels):
    """GB-24: labels arrive as free JSON, and a value of the wrong type was Python's own `TypeError` (an unhashable
    list looked up as a trust level, a number iterated as readers) or `OverflowError` (a time that leaves the calendar
    in UTC): the API's 500, and a whole batch lost to one item. Each is a `LabelError`, on a new source, a derived
    record and a tightening of stored labels alike."""
    stored = {"trust": "low", "license": "public", "readers": ["a"], "subjects": ["person:a@x.io"], "egress": ["local"],
              "valid_to": "2030-01-01", "valid_from": "2020-01-01"}
    with pytest.raises(LabelError):
        source_labels(labels, "x://y")
    with pytest.raises(LabelError):
        combine(labels, [source_labels(stored, "x://y")])
    with pytest.raises(LabelError):
        source_labels(tighten(stored, labels), "x://y")
