"""The 0.7 milestone gate (2026-10-10): principal-construction probes over what 0.7 added in the core package. Each
test either passes (a probe that held) or demonstrates a finding recorded in `internal/findings.md`, section BY; the
docstring says which. RECEIPTDB_HUNT=1 to run."""

import psycopg
import pytest

from receiptdb import Ledger
from receiptdb.importers import AccessMap
from receiptdb.labels import LabelError, fold_subject
from receiptdb.scanners import Candidate, Verdict, _raise_fields

SCHEMA = "receipt_hunt_gate4_princ_core"
L = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


# ------------------------------------------------------------- the importers' access map (M4-09)


def test_an_access_maps_template_never_fills_with_another_kind():
    """A point's metadata value fills the `"*"` template only when it holds no colon and no whitespace, so a value
    can't spell `id:x` (another group's ID), `group:x` or two principals; a bool, a float, a nested list or an empty
    value maps to nothing (readable by nobody). Held, fourteen spellings."""
    m = AccessMap({"readers": {"acme": ["group:id:5f1c"], "*": ["user:{}"]},
                   "subjects": {"*": ["person:{}"], "system": []}})
    assert m.resolve("readers", "acme") == ["group:id:5f1c"]
    assert m.resolve("readers", "Ann@Acme.com") == ["user:ann@acme.com"]  # folded as a principal is
    assert m.resolve("subjects", "Ann@Acme.com") == ["person:ann@acme.com"]
    for bad in ("id:x", "group:x", "a b", "a\tb", "a\nb", "a\u00a0b", "", "*", " x", "x "):
        assert m.resolve("readers", bad) is None, bad
    for bad in (True, 1.5, [["a"]], [], None):
        assert m.resolve("readers", bad) is None, bad
    assert m.resolve("readers", 7) == ["user:7"]  # a number is its decimal spelling
    assert m.resolve("readers", ["acme", "id:x"]) is None  # one unmappable value closes the point
    assert m.resolve("readers", "{}") == ["user:{}"]  # a literal, not a template
    with pytest.raises(ValueError):
        AccessMap({"readers": {"*": ["group:id:{}"]}}) and AccessMap({"readers": {"*": ["{}"]}})
    with pytest.raises(ValueError):
        AccessMap({"readers": {"acme": ["group:id:{}"]}})  # {} fills only the template
    with pytest.raises(ValueError):
        AccessMap({"readers": {"acme": [""]}})


# ------------------------------------------------------------- an HTTP scanner's subjects (M4-16)


def test_an_http_scanners_subject_may_take_any_form():
    """`_raise_fields` checks that `labels` raises only `pii` and `subjects` and that each candidate has a non-empty
    `subject`; the form is checked where every scanner's raise passes, `scanners.run` (BY-5, fixed by M4-31): a bare
    address (no `person:`), whitespace, a `group:id:` principal or an address with a trailing newline is dropped with a
    warning naming the scanner and counted in the verdict's `detail`; a `user:` subject is a form erasure acts on
    (decision 36 folds it) and stays. Was finding BY-P1 (Low)."""
    import httpx

    from receiptdb.scanners import HttpScanner, run
    reply = {"flagged": False, "labels": {"pii": True, "subjects": ["  ", "group:eng"]},
             "candidates": [{"subject": "alice@example.com", "entity_type": "EMAIL_ADDRESS"}, {"subject": " "},
                            {"subject": "user:bob"}, {"subject": "group:id:5f1c"},
                            {"subject": "person:Carol@Example.com\n"}, {"subject": "person:Dan@Example.com"}]}
    raises, cands = _raise_fields(reply)
    assert raises["subjects"] == ["  ", "group:eng"]  # the reply's shape, before the form check
    client = httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(200, json=reply)))
    _, (v,) = run([HttpScanner("http://scanner", client=client)], "text", "memo://1", None)
    assert v["outcome"] == "raised" and v["raises"] == {"pii": True}, v
    assert [c.subject for c in v["candidates"]] == ["user:bob", "person:dan@example.com"]
    assert v["detail"]["subjects_dropped"] == 6


class Proposer:
    """A detector as an HTTP scanner's reply makes one: raises `pii` and proposes subjects in the forms a scanner
    may send (`_raise_fields` lets each through)."""
    name, destination = "proposer", "local"

    def __init__(self, candidates, subjects=()):
        self.cands, self.subs = candidates, subjects

    def scan(self, text, uri, labels):
        raises = {"pii": True, **({"subjects": list(self.subs)} if self.subs else {})}
        return Verdict(False, raises=raises, candidates=tuple(Candidate(s, "EMAIL_ADDRESS", 0.9) for s in self.cands))


def test_a_promoted_candidate_in_another_form_is_a_subject_no_dsr_reaches(led):
    """An HTTP or custom scanner proposes `alice@example.com` (no `person:`): it is dropped before it is stored, and
    `receipt pii promote` refuses the form, so no promotion reports success for a subject a DSR's `person:<email>`
    never reaches (BY-5, fixed by M4-31; was finding BY-P1, Low)."""
    from receiptdb.ledger import ReceiptError
    led.scanners = [Proposer(["alice@example.com", " ", "user:bob"])]
    rid = led.put_source("Alice's record", "memo://1", L)
    rows = led.conn.execute("SELECT subject, status FROM subject_candidates WHERE record_id = %s ORDER BY 1", (rid,)).fetchall()
    assert [r["subject"] for r in rows] == ["user:bob"], "only the form erasure acts on is stored"
    with pytest.raises(ReceiptError, match="not in the form erasure acts on"):
        led.promote_candidate("alice@example.com", reason="an operator confirmed it")
    assert "alice@example.com" not in led.get(rid)["subjects"]
    # The probe's assertion: a candidate that isn't in the erasure form is refused at the scanner or the promotion.
    assert all(r["subject"].strip() == r["subject"] and ":" in r["subject"] for r in rows)


def test_a_raised_subject_of_whitespace_is_a_label(led):
    """A scanner's `labels.subjects` reaches the effective subjects only in the form erasure acts on: `"  "` and
    `"group:eng"` are dropped (BY-5, fixed by M4-31), and a caller's own whitespace-only subject is a LabelError, as
    the empty string was. Was part of BY-P1 (Low)."""
    led.scanners = [Proposer([], subjects=["  ", "group:eng"])]
    rid = led.put_source("A memo", "memo://2", L)
    assert not {"  ", "group:eng"} & set(led.get(rid)["subjects"])
    assert not led.holds_subject("  ")
    with pytest.raises(LabelError):  # the caller's own labels
        led.put_source("A memo", "memo://3", {**L, "subjects": [""]})
    with pytest.raises(LabelError):
        led.put_source("A memo", "memo://4", {**L, "subjects": [" "]})
    assert all(s.strip() for s in led.get(rid)["subjects"]), "a raised subject is only whitespace"


# ------------------------------------------------------------- batch writes (M4-08)


def test_a_batch_with_one_items_bad_labels_writes_nothing(led):
    """`put_sources` documents that only `put_source`'s refusals (erased, retracted, superseded) come back per item
    and any other error fails the whole batch: an item whose readers hold an empty principal, or readers given as
    a string, raises the LabelError out of the batch and none of the batch's sources is written (one transaction).
    Held as documented; the labels are checked inside the transaction, after the scanners ran on every new item."""
    for bad in ({**L, "readers": ["group:x", ""]}, {**L, "readers": "group:x"}, {**L, "subjects": "person:a@x.com"}):
        with pytest.raises(LabelError):
            led.put_sources([{"uri": "b://1", "text": "one", "labels": L}, {"uri": "b://2", "text": "two", "labels": bad},
                             {"uri": "b://3", "text": "three", "labels": L}])
        assert led.conn.execute("SELECT count(*) AS n FROM records").fetchone()["n"] == 0
    out = led.put_sources([{"uri": "b://1", "text": "one", "labels": L},
                           {"uri": "b://5", "text": "five", "labels": {**L, "readers": [["group:a"], ["*"]]}}])
    assert all(isinstance(r, str) for r in out)
    assert led.get(out[1])["acl"] == [["group:a"]]  # the `*` clause adds nothing


# ------------------------------------------------------------- subjects as the platforms spell them (M4-11)


def test_fold_subject_spellings():
    """The email forms fold their case; whitespace, a trailing dot and other kinds are kept exactly. Held (decision 36)."""
    assert fold_subject("person:Alice@Example.COM") == "person:alice@example.com"
    assert fold_subject("user:Alice@Example.COM") == "user:alice@example.com"
    assert fold_subject("person:Alice") == "person:Alice"  # no `@`: not an email form
    assert fold_subject("employee:ID-7") == "employee:ID-7"
    assert fold_subject("person:alice@example.com ") == "person:alice@example.com "  # a request spelt so misses
    assert fold_subject("PERSON:alice@example.com") == "PERSON:alice@example.com"  # the kind's case isn't folded
