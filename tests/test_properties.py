"""Property-based tests: the label algebra, and lifecycle operations over random derivation graphs.

The invariants (from the design): a derived record is never more trusted, less restricted, less
flagged, valid for longer or readable by more people than any of its inputs; every lifecycle operation
reaches exactly the records it should (computed here from the graph before the operation, independently
of the ledger's SQL); search never returns a record the caller can't read, or one that isn't active.

HYPOTHESIS_PROFILE=thorough runs 1,000 programs (nightly in CI, `.github/workflows/properties-nightly.yml`).
"""

from datetime import datetime, timedelta, timezone
from itertools import combinations

import psycopg
import pytest

hypothesis = pytest.importorskip("hypothesis")
from hypothesis import HealthCheck, given, settings  # noqa: E402
from hypothesis import strategies as st  # noqa: E402

from receiptdb import HashEmbedder, Ledger, Policy  # noqa: E402
from receiptdb.labels import (LICENSE_RANKS, TRUST_LEVELS, _normalize, combine, fold, may_send, readable_by,  # noqa: E402
                              source_labels, tighten)
from receiptdb import ledger as ledger_mod  # noqa: E402
from receiptdb.hashing import Hasher  # noqa: E402
from receiptdb.ledger import (SCREEN_HOLD, ErasedSourceError, NotFoundError, TaintedInputError, _derived_own,  # noqa: E402
                              _labels, record_id)
from receiptdb.scanners import Heuristics  # noqa: E402
from tests.test_quarantine import POISON  # noqa: E402

# HYPOTHESIS_PROFILE=thorough for a longer hunt (the default keeps CI fast).
settings.register_profile("thorough", max_examples=1000, deadline=None,
                          suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])
settings.load_profile(__import__("os").environ.get("HYPOTHESIS_PROFILE", "default"))

PRINCIPALS = ["group:eng", "group:hr", "group:legal", "user:ana", "user:bo"]
SUBJECTS = ["person:rae", "person:sam"]
DESTINATIONS = ["local", "anthropic", "anthropic:eu", "openai"]
T0 = datetime(2026, 1, 1, tzinfo=timezone.utc)

readers = st.one_of(st.none(), st.just(["*"]), st.lists(st.sampled_from(PRINCIPALS), min_size=1, max_size=3),
                    st.lists(st.lists(st.sampled_from(PRINCIPALS), min_size=1, max_size=2), min_size=1, max_size=2))
moment = st.integers(0, 10**6).map(lambda s: T0 + timedelta(seconds=s, microseconds=s % 7 * 1000))


@st.composite
def own_labels(draw, source=False):
    out = {}
    if source or draw(st.booleans()):
        out["trust"] = draw(st.sampled_from(list(TRUST_LEVELS)))
    if source or draw(st.booleans()):
        out["license"] = draw(st.sampled_from(list(LICENSE_RANKS)))
    for flag in ("ai_generated", "pii"):
        if draw(st.booleans()):
            out[flag] = draw(st.booleans())
    if (r := draw(readers)) is not None:
        out["readers"] = r
    if draw(st.booleans()):
        out["subjects"] = draw(st.lists(st.sampled_from(SUBJECTS), min_size=1, max_size=2))
    if draw(st.booleans()):
        out["egress"] = draw(st.lists(st.sampled_from(DESTINATIONS), min_size=1, max_size=2))
    if draw(st.booleans()):
        a, b = sorted([draw(moment), draw(moment)])
        out["valid_from"], out["valid_to"] = a.isoformat(), (b + timedelta(seconds=1)).isoformat()
    return out


def no_looser(child, parent):
    """`child` is at most as permissive as `parent` in every dimension."""
    assert child.trust <= parent.trust
    assert child.license_rank >= parent.license_rank
    assert child.ai_generated >= parent.ai_generated and child.pii >= parent.pii
    assert set(parent.subjects) <= set(child.subjects) and set(parent.origins) <= set(child.origins)
    if parent.valid_from:
        assert child.valid_from and datetime.fromisoformat(child.valid_from) >= datetime.fromisoformat(parent.valid_from)
    if parent.valid_to:
        assert child.valid_to and datetime.fromisoformat(child.valid_to) <= datetime.fromisoformat(parent.valid_to)
    for n in range(len(PRINCIPALS) + 1):  # every caller who can read the child can read the parent
        for caller in (set(PRINCIPALS[:n]), set(PRINCIPALS[n:])):
            if readable_by(child.acl, caller):
                assert readable_by(parent.acl, caller)
    for dest in [*DESTINATIONS, "anthropic:us"]:  # wherever the child may go, the parent may too
        if may_send(child.egress, dest):
            assert may_send(parent.egress, dest), (dest, child.egress, parent.egress)


@settings(deadline=None)
@given(parents=st.lists(own_labels(source=True), min_size=1, max_size=4), own=own_labels())
def test_combining_labels_is_never_looser_than_any_input(parents, own):
    labs = [source_labels(p, f"doc://{i}") for i, p in enumerate(parents)]
    child = combine(own, labs)
    for p in labs:
        no_looser(child, p)
    assert combine(own, labs) == combine(own, list(reversed(labs)))  # order doesn't matter
    assert combine(None, [child]) == child                            # a copy keeps its labels


@st.composite
def respelled(draw, labels):
    """`labels` written another way that means the same (M3-32): readers, egress and subjects shuffled, with
    duplicates, a flat clause as a list of one clause; timestamps in another UTC offset."""
    def clause(c):
        c = draw(st.permutations(c))
        return [*c, *draw(st.lists(st.sampled_from(c), max_size=2))]
    out = {}
    for key, value in draw(st.permutations(list(labels.items()))):
        if key in ("readers", "egress") and value and isinstance(value[0], list):
            value = [clause(c) for c in draw(st.permutations(value))]
        elif key in ("readers", "egress"):
            value = [clause(value)] if "*" not in value and draw(st.booleans()) else clause(value)
        elif key == "subjects":
            value = clause(value)
        elif key in ("valid_from", "valid_to"):
            zone = timezone(timedelta(hours=draw(st.integers(-12, 14))))
            value = datetime.fromisoformat(value).astimezone(zone).isoformat()
        out[key] = value
    return out


def same_as_root(a, b):
    return source_labels(a, "doc://x") == source_labels(b, "doc://x")


@settings(deadline=None)
@given(data=st.data(), own=own_labels(source=True), new=own_labels())
def test_tightening_with_equal_labels_keeps_them_and_otherwise_never_loosens(data, own, new):
    """M3-32: labels that mean the stored ones tighten to the stored ones, spelling and all; any others tighten to labels
    no looser than both (audit F-15)."""
    assert tighten(own, data.draw(respelled(own)), root=True) == own
    out = tighten(own, new, root=True)
    no_looser(source_labels(out, "doc://x"), source_labels(own, "doc://x"))
    if same_as_root(out, own):
        assert tighten(out, new, root=True) == out  # applying it again changes nothing


@settings(deadline=None)
@given(own=own_labels(source=True), many=st.lists(own_labels(), min_size=1, max_size=6))
def test_one_write_of_the_fold_leaves_what_writing_each_in_turn_does(own, many):
    """A batch's repeats of a source are one write of their fold (`labels.fold`), which must leave what tightening by
    each in turn leaves, spelling and all."""
    one_at_a_time = own
    for labels in many:
        one_at_a_time = tighten(one_at_a_time, labels, root=True)
    assert tighten(own, fold(many), root=True) == one_at_a_time  # the same labels, spelling and all


@settings(deadline=None)
@given(st.lists(st.lists(st.sampled_from(PRINCIPALS), min_size=1, max_size=4), max_size=12))
def test_normalize_keeps_the_minimal_clauses(clauses):
    """The shortest-first absorption gives what comparing each clause with every other gives."""
    unique = {tuple(sorted(set(c))) for c in clauses}
    assert _normalize(clauses) == tuple(sorted(c for c in unique if not any(set(o) < set(c) for o in unique)))


# ------------------------------------------------------------------ against the database

SCHEMA = "receipt_test_properties"
EMB = HashEmbedder()
CALLERS = [c for n in range(len(PRINCIPALS) + 1) for c in combinations(PRINCIPALS, n)]  # all 32 caller sets
LIVE = ("active", "quarantined")  # what retract and supersede reach
REF = "ref://store"  # the reference a framework adapter's documents are written under (ADR-0032's amendment for M4-30)


@pytest.fixture(scope="module")
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


class Detects:
    """A personal-data detector (ADR-0032) that raises on some generated sources: `pii` on an odd source text, and a
    subject promoted by its rule on one divisible by three, so the programs' relabels, versions and erasures meet
    detections."""

    name, destination, detector = "pii", "local", True

    def scan(self, text, uri, labels):
        from receiptdb.scanners import Candidate, Verdict
        words = text.split()
        n = int(words[2]) if len(words) > 2 and words[2].isdigit() else 1  # "source text" alone: pii, no subject
        raises = {**({"pii": True} if n % 2 else {}), **({"subjects": [SUBJECTS[0]]} if n % 3 == 0 else {})}
        return Verdict(False, "personal data" if raises else None, raises=raises,
                       candidates=(Candidate(SUBJECTS[0], "EMAIL_ADDRESS", 1.0, True),) if n % 3 == 0 else ())


def recover(led):
    """A query a timeout interrupted (pytest-timeout's SIGALRM mid-wait) leaves the module's connection busy, and every
    later execute raises "another command is already in progress": the query cancelled and the ledger reconnected, so
    one timeout fails one test (and hypothesis's replay of it meets the database, not the stuck connection)."""
    if not led.conn.closed and led.conn.info.transaction_status == psycopg.pq.TransactionStatus.IDLE:
        return
    try:
        led.conn.cancel_safe(timeout=5)
    except Exception:  # noqa: BLE001 - a connection past cancelling is replaced all the same
        pass
    led.conn.close()
    fresh = Ledger.connect(schema=SCHEMA)
    led.__dict__.update(fresh.__dict__)  # the module's ledger object, on the new connection


def reset(led):
    recover(led)
    led.scanners = []
    led.conn.execute("TRUNCATE records, edges, vectors, events, settings, rederive_queue, supersessions, holds, "
                     "retention_requirements, status_history CASCADE")


@st.composite
def programs(draw):
    """A random derivation graph (sources, then records derived from earlier ones) and operations.

    Operations name a source by its index (its URI is doc://<index>) and a record by its index among
    the sources and derived records built first (the shape `internal/audit/repro/testgap_*.py` reuse).
    """
    n_src = draw(st.integers(1, 4))
    sources = [draw(own_labels(source=True)) for _ in range(n_src)]
    derived = []
    for i in range(draw(st.integers(1, 10))):
        pool = n_src + i
        inputs = draw(st.lists(st.integers(0, pool - 1), min_size=1, max_size=3, unique=True))
        derived.append((inputs, draw(own_labels())))
    src = st.integers(0, n_src - 1)
    ops = draw(st.lists(st.one_of(
        st.tuples(st.just("retract"), src),
        st.tuples(st.just("relabel"), src, own_labels()),
        st.tuples(st.just("quarantine"), src),
        st.tuples(st.just("release"), src),
        st.tuples(st.just("erase"), st.sampled_from(SUBJECTS)),
        st.tuples(st.just("erase_uri"), src),
        st.tuples(st.just("retract_ids"), st.integers(0, n_src + len(derived) - 1)),
        # A new version of the document at a URI: put_source with new text, then supersede the others.
        st.tuples(st.just("version"), src, own_labels(source=True)),
        # Version units: which existing parts at the URI stay current, and how many new parts to add.
        st.tuples(st.just("supersede_parts"), src, st.lists(st.booleans(), max_size=6), st.integers(0, 2)),
        st.tuples(st.just("hold_uri"), src),
        st.tuples(st.just("hold_subject"), st.sampled_from(SUBJECTS)),
        st.tuples(st.just("release_hold"), st.integers(0, 10**6)),
        # Retention requirements (ADR-0026): a kind kept for years; retiring one; completing what nothing keeps.
        st.tuples(st.just("require"), st.sampled_from(("source", "chunk", "embedding"))),
        st.tuples(st.just("retire_requirement"), st.integers(0, 10**6)),
        st.tuples(st.just("complete")),
        # A framework adapter's document under the reference (Haystack's shape: a part and its chunk in one write),
        # its text an address the detector raises on, or an injection; the reference held and released by hand (CG-7).
        st.tuples(st.just("document"), st.integers(1, 6), st.booleans()),
        st.tuples(st.just("quarantine_ref")),
        st.tuples(st.just("release_ref"), st.sampled_from(("uri", "id", "flagged"))),
    ), max_size=6))
    return sources, derived, ops


class Graph:
    """The records and edges at one moment, for computing what an operation should reach."""

    def __init__(self, led):
        self.rows = {r["id"]: r for r in led.conn.execute("SELECT * FROM records")}
        self.parents, self.children = {}, {}
        for e in led.conn.execute("SELECT child, parent FROM edges"):
            self.parents.setdefault(e["child"], []).append(e["parent"])
            self.children.setdefault(e["parent"], []).append(e["child"])
        self.status = {i: r["status"] for i, r in self.rows.items()}
        self.queued = {r["record_id"] for r in led.conn.execute("SELECT record_id FROM rederive_queue")}

    def down(self, seeds):
        """The seeds and everything derived from them, whatever their status."""
        out, todo = set(seeds), list(seeds)
        while todo:
            for c in self.children.get(todo.pop(), ()):
                if c not in out:
                    out.add(c)
                    todo.append(c)
        return out

    def sources_at(self, uri):
        return {i for i, r in self.rows.items() if r["kind"] == "source" and r["uri"] == uri}

    def parts_at(self, uri):
        return sorted(i for i, r in self.rows.items() if r["kind"] == "part" and r["meta"].get("source") == uri)


def retained(reqs, row):
    """Whether a live retention requirement keeps `row` (its kind; every period here is years, so always within it)."""
    return any(q["retired_at"] is None and q["kind"] == row["kind"] for q in reqs)


def covers(hold, row):
    """Whether an active hold keeps `row` (the ledger's rule: the hold's URI among its origins, or its subject)."""
    return bool((hold["uri"] and hold["uri"] in row["origins"]) or (hold["subject"] and hold["subject"] in row["subjects"]))


def completion(before, owed, holds, reqs):
    """What completing the held-back erasures reaches now (`release_hold`, `complete_deferred_erasures`), from the graph
    before it: the records erased, the records held (again, or for the first time), and the records the certificates
    list. `owed` is the model of `held_erasures`: a record to the subjects whose erasure was held back from it (None:
    one by URI). A row is due when nothing keeps its held record, or when its record was erased by another erasure and
    its subject's own completion is still owed (decision 87 (b)). An erasure by subject completes as a re-run of it
    would (decision 87 (a), M5-25): besides its rows' records it starts from every record that names the subject now,
    one written or relabelled after the erasure among them, and cascades; what a hold or a requirement keeps is held
    under the subject's row, the rest erased. Updates `owed`."""
    active = [h for h in holds if h["released_at"] is None]
    keeps = lambda i: any(covers(h, before.rows[i]) for h in active) or retained(reqs, before.rows[i])  # noqa: E731
    due = {(i, s) for i, subjects in owed.items() for s in subjects
           if (before.status[i] == "erased" and s is not None) or (before.status[i] == "held" and not keeps(i))}
    reach = {}
    for subject in {s for _, s in due}:
        seeds = {i for i, s in due if s == subject}
        if subject is not None:  # an erased record's subjects are hashes: only what still names them
            seeds |= {i for i, r in before.rows.items() if subject in r["subjects"]}
        reach[subject] = {i for i in before.down(seeds) if before.status[i] != "erased"}
    reached = set().union(*reach.values())
    held = {i for i in reached if keeps(i)}
    erased = reached - held
    for subject, records in reach.items():
        for i in records & held:
            hold_back(owed, i, subject)
    listed = erased | {i for i, _ in due if before.status[i] == "erased"}  # erased by it or before it (FE-6)
    for i in listed:
        owed.pop(i, None)  # every row on a record erased now was due, and its own completion settled it
    return erased, held, listed


def hold_back(owed, rid, subject):
    """`held_erasures` after an erasure was held back from a record: a row per subject; the subject-less row (an
    erasure by URI) only where no subject's is, and a subject's takes it over (`Ledger._erase_hold`)."""
    rows = owed.setdefault(rid, set())
    if subject is not None:
        rows.discard(None)
        rows.add(subject)
    elif not rows:
        rows.add(None)


def check_completion(led, before, owed, holds, reqs, kept, listed_by):
    """A completion, run since `before`, erased, held and listed (`listed_by`: the records in its certificates) exactly
    what `completion` computes, and changed nothing else."""
    erased, held, listed = completion(before, owed, holds, reqs)
    after = Graph(led)
    changed = {i for i in after.status if after.status[i] != before.status[i]}
    expected = erased | {i for i in held if before.status[i] != "held"}
    assert changed == expected, sorted(changed ^ expected)
    assert all(after.status[i] == "erased" for i in erased) and all(after.status[i] == "held" for i in held)
    assert listed_by == listed, sorted(listed_by ^ listed)
    kept |= held


def check_cascade(led, before, impact, seeds, new_status, from_statuses):
    """A cascade changed exactly the seeds and descendants in `from_statuses`, listed them, and queued
    exactly the rebuildable descendants (retract and supersede)."""
    after = Graph(led)
    expected = {i for i in before.down(seeds) if before.status[i] in from_statuses}
    changed = {i for i in after.status if after.status[i] != before.status.get(i)}
    assert changed == expected, (impact.op, sorted(changed ^ expected))
    assert all(after.status[i] == new_status for i in changed)
    assert sorted(rid for rid, _ in impact.records) == sorted(expected)  # each listed once
    if new_status in ("retracted", "superseded"):
        rebuild = {i for i in expected - set(seeds) if after.rows[i]["kind"] not in ("source", "part", "embedding", "answer")
                   and any(after.status[p] == "active" for p in after.parents.get(i, ()))}
        assert after.queued - before.queued == rebuild - before.queued
    else:
        assert after.queued == before.queued
    return after


def held_by(led, rid):
    return led.conn.execute(f"SELECT {SCREEN_HOLD} AS h FROM records r WHERE r.id = %s", (rid,)).fetchone()["h"]


def check_unchanged(led, before):
    after = Graph(led)
    assert after.status == before.status
    return after


def check_invariants(led, step=0, kept=frozenset()):
    """The label, status and search invariants. Search is checked for a quarter of the caller sets,
    rotating with `step`, so a program covers all of them in four checkpoints. `kept`: records an
    erasure held back (their certificates' `held`)."""
    g = Graph(led)
    own_holds = {r["id"] for r in led.conn.execute(  # a document record a scanner holds itself (D.4)
        f"SELECT r.id FROM records r WHERE r.kind <> 'source' AND {SCREEN_HOLD} IS NOT NULL")}
    for rid, row in g.rows.items():
        ps = g.parents.get(rid, [])
        if row["status"] == "erased":  # a tombstone, after every later operation (0.5 gate, G-1): no content,
            # every identifier a hash, access closed, no labels of its own, nothing a detector found
            assert row["payload"] == "" and row["meta"] == {} and row["own_labels"] == {} and row["detected"] == {}
            assert all(Hasher.is_hashed(s) for s in row["subjects"]) and all(Hasher.is_hashed(o) for o in row["origins"])
            assert row["uri"] is None or Hasher.is_hashed(row["uri"])
            assert row["acl"] == [["receiptdb:erased"]], (rid[:10], row["acl"])
            continue
        if row["kind"] == "source":  # a source's effective labels: its own, tightened by what detectors found (ADR-0032)
            got, expected = _labels(row), source_labels(row["own_labels"], row["uri"], row["detected"])
            assert (got.trust, got.license, got.acl, got.subjects, got.pii, got.egress) == \
                   (expected.trust, expected.license, expected.acl, expected.subjects, expected.pii, expected.egress)
        for p in ps:
            if g.rows[p]["status"] != "erased":  # erasure rewrites a tombstone's labels (hashes); skip those
                no_looser(_labels(row), _labels(g.rows[p]))
        if ps and row["status"] == "active":  # an active record has only active inputs (a record a legal hold
            # keeps through an erasure is `held`, out of retrieval: decision 12, ADR-0018; P-1 is closed)
            assert all(g.rows[p]["status"] == "active" for p in ps), (row["kind"], [g.rows[p]["status"] for p in ps])
        if rid in kept and row["status"] not in ("held", "erased"):  # held until its holds are released, then erased
            raise AssertionError((rid[:10], row["status"]))
        if ps and all(g.rows[p]["status"] != "erased" for p in ps):  # a document record's own, with what was detected
            expected = combine(_derived_own(row["own_labels"] or None, row["detected"]), [_labels(g.rows[p]) for p in ps])
            got = _labels(row)
            assert (got.trust, got.license, got.acl, got.subjects, got.pii, got.egress) == \
                   (expected.trust, expected.license, expected.acl, expected.subjects, expected.pii, expected.egress)
        if row["status"] == "quarantined" and ps:  # held only while an input is, or by its own screen
            assert rid in own_holds or any(g.rows[p]["status"] != "active" for p in ps), (row["kind"], rid[:10])
    now = datetime.now(timezone.utc)
    for caller in CALLERS[step % 4::4]:  # search never returns what the caller can't read, or anything inactive
        for mode in ("vector", "keyword", "hybrid"):
            for h in led.search("text", EMB, Policy(principals=caller or None, include_expired=True), k=50, mode=mode):
                assert readable_by(h.labels.acl, set(caller)) and h.payload
                assert g.status[h.record_id] == "active", (mode, g.status[h.record_id])
    for h in led.search("text", EMB, Policy(bypass_acl=True), k=50):  # ...nor anything outside its validity
        assert not h.labels.valid_to or datetime.fromisoformat(h.labels.valid_to) > now
    for dest in DESTINATIONS:  # ...nor anything its destination forbids
        for h in led.search("text", EMB, Policy(bypass_acl=True, include_expired=True, destination=dest), k=50):
            assert may_send(h.labels.egress, dest), (dest, h.labels.egress)


def run_op(led, op, ids, uris, holds, kept, fresh, reqs, owed):
    """Apply one operation and check it reached exactly what it should. `holds` are the holds placed
    so far, `kept` the records erasures held back, `owed` which erasures they were held back from (`completion`; all
    three updated here), `fresh` numbers new payloads."""
    kind = op[0]
    before = Graph(led)
    if kind in ("retract", "quarantine"):
        seeds = before.sources_at(uris[op[1]])
        new, frm = ("retracted", LIVE) if kind == "retract" else ("quarantined", ("active",))
        dry = getattr(led, kind)(uris[op[1]], "prop", dry_run=True)
        check_unchanged(led, before)
        impact = getattr(led, kind)(uris[op[1]], "prop")
        assert sorted(dry.records) == sorted(impact.records)
        check_cascade(led, before, impact, seeds, new, frm)
    elif kind == "retract_ids":
        rid = ids[op[1]]
        if rid is None:  # its derivation was refused
            return
        check_cascade(led, before, led.retract_ids([rid], "prop"), [rid], "retracted", LIVE)
    elif kind == "release":
        seeds = before.sources_at(uris[op[1]])
        led.release(uris[op[1]])
        after = Graph(led)
        changed = {i for i in after.status if after.status[i] != before.status[i]}
        assert all(before.status[i] == "quarantined" and after.status[i] == "active" for i in changed)
        assert changed <= before.down(seeds)
        # Every quarantined source at the URI is released; a derivative exactly when all its inputs are active.
        for i in before.down(seeds):
            if before.status[i] == "quarantined":
                free = i in seeds or all(after.status[p] == "active" for p in after.parents.get(i, ()))
                assert (after.status[i] == "active") == free, (after.rows[i]["kind"], i[:10])
    elif kind == "relabel":
        seeds = before.sources_at(uris[op[1]])
        try:
            led.relabel(uris[op[1]], op[2], "prop")
        except (ErasedSourceError, NotFoundError):  # erased: refused as erased, found by its URI's hash (BK-5)
            assert not seeds
            return
        after = check_unchanged(led, before)
        for i in set(before.rows) - before.down(seeds):  # labels change only downstream
            assert _labels(after.rows[i]) == _labels(before.rows[i])
    elif kind in ("erase", "erase_uri"):
        if kind == "erase":
            seeds = {i for i, r in before.rows.items() if op[1] in r["subjects"]}
            cert = led.erase(subject=op[1], reason="prop")
        else:
            uri = uris[op[1]]
            seeds = {i for i, r in before.rows.items() if (r["kind"] == "source" and r["uri"] == uri) or uri in r["origins"]}
            dry = led.erase(uri=uri, reason="prop", dry_run=True)
            check_unchanged(led, before)
            cert = led.erase(uri=uri, reason="prop")
            assert sorted(dry.records) == sorted(cert.records) and dry.held == cert.held
        active = [h for h in holds if h["released_at"] is None]
        reach = {i for i in before.down(seeds) if before.status[i] != "erased"}
        held = {i for i in reach if any(covers(h, before.rows[i]) for h in active) or retained(reqs, before.rows[i])}
        after = Graph(led)
        changed = {i for i in after.status if after.status[i] != before.status[i]}
        erased = {i for i in changed if after.status[i] == "erased"}
        assert erased == reach - held, sorted(erased ^ (reach - held))
        assert all(after.status[i] == "held" for i in held)       # what a hold keeps leaves retrieval
        assert changed == erased | {i for i in held if before.status[i] != "held"}
        assert sorted(rid for rid, _ in cert.records) == sorted(erased)
        assert {h["id"] for h in cert.held} == held
        kept |= held
        subject = op[1] if kind == "erase" else None
        for i in held:
            hold_back(owed, i, subject)
        for i in [i for i in owed if after.status[i] == "erased"]:  # its own rows and the subject-less ones are settled;
            owed[i] -= {None, subject}                             # another subject's stays, their key still owed (87 (b))
            if not owed[i]:
                del owed[i]
    elif kind == "version":
        uri = uris[op[1]]
        try:
            new = led.put_source(f"source text {op[1]} v{next(fresh)}", uri, op[2])
        except ErasedSourceError:  # something at this URI was erased: it can't be ingested again
            assert led.conn.execute("SELECT 1 FROM records WHERE kind = 'source' AND status = 'erased'").fetchone()
            check_unchanged(led, before)
            return
        before = Graph(led)
        seeds = before.sources_at(uri) - {new}
        impact = led.supersede(uri, new, "prop")
        after = check_cascade(led, before, impact, seeds, "superseded", LIVE)
        for rid, k in impact.records:
            if k == "source":  # the old version points to the new one
                assert led.current_versions(rid) == ([new] if after.status[new] == "active" else [])
        led.embed(led.derive("chunk", f"derived text v{next(fresh)}", [new], "t-version@1"), EMB)
    elif kind == "supersede_parts":
        uri, keep, n_new = uris[op[1]], op[2], op[3]
        live = sorted(i for i in before.sources_at(uri) if before.status[i] in LIVE)
        new = []
        for _ in range(n_new if live else 0):
            part = led.derive("part", f"part text {next(fresh)}", [live[-1]], "version:paragraph@1", meta={"source": uri})
            new.append(part)
            led.embed(led.derive("chunk", f"derived text p{next(fresh)}", [part], "t-part@1"), EMB)
        before = Graph(led)
        old = [p for p in before.parts_at(uri) if p not in new]
        current = [p for p, k in zip(old, keep) if k] + new
        seeds = set(before.parts_at(uri)) - set(current)
        impact = led.supersede_parts(uri, current, "prop", new=new)
        if any(before.status[p] == "superseded" for p in current):  # a concurrent version won (H-012): nothing happens
            check_unchanged(led, before)
            return
        after = check_cascade(led, before, impact, seeds, "superseded", LIVE)
        for rid, k in impact.records:
            if k == "part" and new:  # each replaced part points to the version's new parts
                assert set(led.current_versions(rid)) == {p for p in new if after.status[p] == "active"}
    elif kind in ("hold_uri", "hold_subject"):
        scope = {"uri": uris[op[1]]} if kind == "hold_uri" else {"subject": op[1]}
        hold = led.place_hold("matter", reason="prop", **scope)
        after = check_unchanged(led, before)
        assert hold["records"] == sum(1 for r in after.rows.values() if r["status"] != "erased" and covers(hold, r))
        holds.append(hold)
    elif kind == "release_hold":
        active = [h for h in holds if h["released_at"] is None]
        if active:
            h = active[op[1] % len(active)]
            released = led.release_hold(h["id"], "prop")
            assert released["records"] == 0 and released["released_at"]
            holds[holds.index(h)] = released
            # Releasing completes the erasures it held back (`completion`): what nothing keeps now is erased, with what
            # a re-run of a subject's erasure would reach, and nothing else changes.
            check_completion(led, before, owed, holds, reqs, kept,
                             {r["id"] for c in released["completed_erasures"] for r in c["records"]})
        else:
            check_unchanged(led, before)
    elif kind == "document":
        ref = led.conn.execute(
            "SELECT id FROM records WHERE kind = 'source' AND uri = %s", (REF,)).fetchone()["id"]
        payload = f"doc {next(fresh)}"
        part = record_id("part", payload, [ref], "haystack@1", None)
        try:
            chunk = led.derive_many([
                {"kind": "part", "payload": payload, "inputs": [ref], "transform": "haystack@1", "meta": {"source": REF}},
                {"kind": "chunk", "payload": f"doc text {op[1]}" + (f" {POISON}" if op[2] else ""), "inputs": [part],
                 "transform": "split@1"}])[1]
        except TaintedInputError:  # the reference isn't live
            assert before.status[ref] not in LIVE
            return
        led.embed(chunk, EMB)
        after = Graph(led)
        # Its own screen holds it whatever holds the reference (CG-1); otherwise it is held only with the reference.
        assert after.status[part] == ("quarantined" if op[2] or after.status[ref] != "active" else "active")
        if op[2]:
            assert held_by(led, part) == "flagged"
    elif kind == "quarantine_ref":
        led.quarantine(REF, "prop")
    elif kind == "release_ref":
        ref = led.conn.execute("SELECT id FROM records WHERE kind = 'source' AND uri = %s", (REF,)).fetchone()["id"]
        own = {i for i in before.down([ref]) if held_by(led, i) is not None}
        if op[1] == "uri":
            led.release(REF, note="prop")
        elif op[1] == "id":
            led.release(id=ref, note="prop")
        else:
            led.release(REF, outcome="flagged", note="prop")
        after = Graph(led)
        changed = {i for i in after.status if after.status[i] != before.status[i]}
        assert all(before.status[i] == "quarantined" and after.status[i] == "active" for i in changed)
        if op[1] == "id":  # a document held by its own screen is released only by naming it
            assert not changed & own
        elif op[1] == "flagged":  # what a flag holds and what is held with it: never the reference, held by hand
            assert after.status[ref] == before.status[ref]
    elif kind == "require":
        reqs.append(led.place_retention_requirement(op[1], 3650, authority="prop", reason="prop"))
        check_unchanged(led, before)
    elif kind == "retire_requirement":
        live = [q for q in reqs if q["retired_at"] is None]
        if live:
            q = live[op[1] % len(live)]
            reqs[reqs.index(q)] = led.retire_retention_requirement(q["id"], "prop")
        check_unchanged(led, before)  # retiring erases nothing by itself
    elif kind == "complete":
        done = led.complete_deferred_erasures()
        check_completion(led, before, owed, holds, reqs, kept, {r for c in done for r, _ in c.records})



@pytest.mark.parametrize("relabel_inline", [None, 0], ids=["inline", "staged"])
@settings(deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])
@given(program=programs())
def test_random_graphs_and_lifecycle_operations_keep_the_invariants(led, program, relabel_inline, monkeypatch):
    """Run again with every relabel staged (the inline bound 0, M5-31): the invariants hold on both paths."""
    with monkeypatch.context() as m:
        if relabel_inline is not None:
            m.setattr(ledger_mod, "_inline_bound", lambda: relabel_inline)
        run_program(led, program)


PLAIN = {"trust": "untrusted", "license": "public"}
RAE = {**PLAIN, "subjects": ["person:rae"]}
SAM = {**PLAIN, "subjects": ["person:sam"]}
BOTH = {**PLAIN, "subjects": ["person:rae", "person:sam"]}


@pytest.mark.parametrize("program", [
    # A hold keeps a source about Rae through her erasure; a new version about her is written; the release completes
    # her erasure, which erases the new version and its chunk with what was held (the rc1-train CI failure of
    # 2026-12-01: three records the model didn't expect, changed by `release_hold`).
    ([RAE], [([0], {})], [("hold_uri", 0), ("erase", "person:rae"), ("version", 0, RAE), ("release_hold", 0)]),
    ([RAE], [([0], {})], [("hold_subject", "person:rae"), ("erase", "person:rae"), ("version", 0, RAE), ("release_hold", 0)]),
    # Kept by a requirement instead, retired, and completed by the retention run's call.
    ([RAE], [([0], {})], [("require", "source"), ("erase", "person:rae"), ("version", 0, RAE),
                          ("retire_requirement", 0), ("complete",)]),
    # Written at another URI, and named by a relabel after the erasure; a second hold on that URI keeps them: held.
    ([RAE, PLAIN], [([0], {}), ([1], {})], [("hold_uri", 0), ("erase", "person:rae"), ("relabel", 1, RAE),
                                            ("hold_uri", 1), ("release_hold", 0), ("release_hold", 0)]),
    # An erasure by URI completes its own records only: the version about Rae written since stays.
    ([RAE], [([0], {})], [("hold_subject", "person:rae"), ("erase_uri", 0), ("version", 0, RAE), ("release_hold", 0)]),
    # Two subjects on one record, both erasures held back: the release completes both, and Sam's reaches what was
    # written about him since at another URI.
    ([BOTH, PLAIN], [([0], {})],
     [("hold_uri", 0), ("erase", "person:rae"), ("erase", "person:sam"), ("version", 1, SAM), ("release_hold", 0)]),
    # Sam's row outlives its record (decision 87 (b)): a requirement keeps the source through both erasures and is
    # retired; Rae's erasure, run again, erases it; Sam's completion is still owed, and the retention run's call
    # makes it: it lists the tombstone and erases what was written about him since.
    ([BOTH, PLAIN], [([0], {})],
     [("require", "source"), ("erase", "person:rae"), ("erase", "person:sam"), ("retire_requirement", 0),
      ("erase", "person:rae"), ("version", 1, SAM), ("complete",)]),
], ids=["version-hold-uri", "version-hold-subject", "requirement", "relabel-held-again", "by-uri", "two-subjects",
        "owed-row"])
@pytest.mark.parametrize("relabel_inline", [None, 0], ids=["inline", "staged"])
def test_a_completion_reaches_what_was_written_about_the_subject_since(led, program, relabel_inline, monkeypatch):
    """Decision 87 (a) (M5-25) in the model, as fixed programs: completing an erasure by subject (a hold's release, a
    retention run) erases what a re-run of the erasure would, a record about them written or relabelled after it
    included, or holds it again where something keeps it; an erasure by URI reaches nothing new. Random programs
    reach this rarely (a hold, an erasure it holds back, a write naming the same subject, the release: 1,000 on
    2026-12-01 didn't), so the cases are spelled out; `run_op` checks each operation's exact reach."""
    with monkeypatch.context() as m:
        if relabel_inline is not None:
            m.setattr(ledger_mod, "_inline_bound", lambda: relabel_inline)
        run_program(led, program)


def run_program(led, program):
    reset(led)
    led.scanners = [Detects(), Heuristics()]
    sources, derived, ops = program
    ids = [led.put_source(f"source text {i}", f"doc://{i}", labels) for i, labels in enumerate(sources)]
    led.put_source_ref(REF)  # outside `ids`: the operations reach it by name
    uris = [f"doc://{i}" for i in range(len(sources))]
    for j, (inputs, own) in enumerate(derived):
        try:
            rid = led.derive("chunk", f"derived text {j}", [ids[i] for i in inputs], f"t{j}@1", own or None)
        except TaintedInputError:
            rid = None
        ids.append(rid)
        if rid:
            led.embed(rid, EMB)
    check_invariants(led)
    holds, kept, fresh, reqs, owed = [], set(), iter(range(10**6)), [], {}
    for step, op in enumerate(ops, 1):
        run_op(led, op, ids, uris, holds, kept, fresh, reqs, owed)
        check_invariants(led, step, kept)


@settings(deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])
@given(data=st.data(), own=own_labels(source=True), new=own_labels())
def test_a_repeated_write_relabels_exactly_when_its_labels_mean_something_stricter(led, data, own, new):
    """M3-32 at the ledger: a repeated `put_source` with the stored labels respelled writes no relabel event and keeps
    them as stored; with other labels, it relabels exactly when the tightened labels mean something else."""
    reset(led)
    src = led.put_source("source text", "doc://0", own)
    chunk = led.derive("chunk", "derived text", [src], "t@1")
    relabels = "SELECT count(*) AS n FROM events WHERE op = 'relabel'"
    led.put_source("source text", "doc://0", data.draw(respelled(own)))
    assert led.conn.execute(relabels).fetchone()["n"] == 0 and led.get(src)["own_labels"] == own
    led.put_source("source text", "doc://0", new)
    stricter = not same_as_root(tighten(own, new, root=True), own)
    assert led.conn.execute(relabels).fetchone()["n"] == (1 if stricter and new else 0)
    no_looser(_labels(led.get(chunk)), source_labels(own, "doc://0"))
