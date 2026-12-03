"""Vectors are validated, so one bad write can't break search or poison other records."""

import math

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, Policy, ReceiptError
from receiptdb.ledger import _half  # vectors are stored as 16-bit floats (migration 0007)

SCHEMA = "receipt_test_vectors"
EMB = HashEmbedder()
LABELS = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def chunk(led, text, uri=None):
    src = led.put_source(text, uri or f"doc://{abs(hash(text))}", LABELS)
    return led.derive("chunk", text, [src], "split@1")


def test_a_wrong_dimension_vector_is_refused_and_search_keeps_working(led):
    good = chunk(led, "vpn setup guide")
    led.embed(good, EMB)
    bad = chunk(led, "something else")
    with pytest.raises(ReceiptError, match="dimension"):
        led.put_embedding(bad, [0.1, 0.2, 0.3], EMB.model)
    assert [h.payload for h in led.search("vpn", EMB, Policy(), k=5)] == ["vpn setup guide"]
    with pytest.raises(ReceiptError, match="dimension"):
        led.search_vector([0.1, 0.2], EMB.model, Policy())


@pytest.mark.parametrize("vector", [[], [math.nan] * 256, [math.inf] * 256, ["x"] * 256, [0.1] * 16001])
def test_malformed_vectors_are_refused(led, vector):
    c = chunk(led, "some text")
    with pytest.raises(ReceiptError):
        led.put_embedding(c, vector, "client-model@1")


def test_a_different_vector_for_the_same_record_isnt_silently_ignored(led):
    c = chunk(led, "some text")
    v = EMB.embed("some text")
    first = led.put_embedding(c, v, EMB.model)
    assert led.put_embedding(c, v, EMB.model) == first  # the same vector again is fine
    with pytest.raises(ReceiptError, match="different vector"):
        led.put_embedding(c, [x + 0.5 for x in v], EMB.model)


def test_a_batch_checks_every_vector_it_rewrites(led):
    """derive_many checks all its embeddings in one query; a changed vector anywhere in the batch is refused."""
    cs = [chunk(led, f"text {i}") for i in range(3)]
    items = [{"kind": "embedding", "payload": "", "inputs": [c], "transform": f"embed:{EMB.model}",
              "embedding": EMB.embed(f"text {i}"), "embedding_model": EMB.model} for i, c in enumerate(cs)]
    first = led.derive_many(items)
    assert led.derive_many(items) == first  # the same vectors again are fine
    items[2] = {**items[2], "embedding": [x + 0.5 for x in items[2]["embedding"]]}
    with pytest.raises(ReceiptError, match="different vector"):
        led.derive_many(items)


def test_a_one_item_batch_checks_its_vector(led):
    """M5-29's scenario 4: the vector check folded into derive_many's read, for a batch of one (one statement, no
    staging): a different vector for an existing embedding is refused; the same one within a 16-bit step passes."""
    import random
    rng = random.Random(11)
    for i in range(20):
        v = [rng.uniform(-0.2, 0.2) for _ in range(384)]
        c = chunk(led, f"one item {i}", f"finance://one{i}")
        item = {"kind": "embedding", "payload": "", "inputs": [c], "transform": "embed:random@384", "embedding": v,
                "embedding_model": "random@384"}
        first = led.derive_many([item])
        assert led.derive_many([item]) == first
        changed = list(v)
        changed[rng.randrange(384)] += 0.01
        with pytest.raises(ReceiptError, match="different vector"):
            led.derive_many([{**item, "embedding": changed}])


def test_a_supplied_vector_isnt_reused_for_other_records_with_the_same_text(led):
    planted = chunk(led, "Quarterly results", "attacker://copy")
    led.put_embedding(planted, [1.0] + [0.0] * (len(EMB.embed("x")) - 1), EMB.model)
    honest = chunk(led, "Quarterly results", "finance://q3")
    eid = led.embed(honest, EMB)
    stored = led.conn.execute("SELECT embedding::text AS v FROM vectors WHERE id = %s", (eid,)).fetchone()["v"]
    assert [float(x) for x in stored.strip("[]").split(",")] == pytest.approx([_half(x) for x in EMB.embed("Quarterly results")], abs=1e-7)
    [again] = led.embed_many([chunk(led, "Quarterly results", "finance://q4")], EMB)
    stored = led.conn.execute("SELECT embedding::text AS v FROM vectors WHERE id = %s", (again,)).fetchone()["v"]
    assert [float(x) for x in stored.strip("[]").split(",")] == pytest.approx([_half(x) for x in EMB.embed("Quarterly results")], abs=1e-7)


def test_the_same_vector_sent_again_is_accepted_whatever_its_values(led):
    """Stored as 16-bit floats, a vector goes through three roundings on the way in (six decimals on the wire,
    32 bits, 16 bits); the same vector sent again must match whatever those did to it, and a changed one
    must not."""
    import random
    rng = random.Random(7)
    for i in range(20):
        v = [rng.uniform(-0.2, 0.2) for _ in range(384)]
        c = chunk(led, f"same again {i}", f"finance://same{i}")
        first = led.put_embedding(c, v, "random@384")
        assert led.put_embedding(c, v, "random@384") == first
        changed = list(v)
        changed[rng.randrange(384)] += 0.01
        with pytest.raises(ReceiptError, match="different vector"):
            led.put_embedding(c, changed, "random@384")


def test_a_vector_given_as_an_iterator_is_checked_whole():
    """P4's fast path (array.array) consumes an iterator before its check fails; the slow path must not then
    accept the remainder as the vector (review of M2-15: iter([1.0, "x", 2.0]) was stored as [2.0])."""
    from receiptdb.ledger import _clean_vector
    assert _clean_vector(iter([1.0, 2.0])) == [1.0, 2.0] and _clean_vector(map(float, ["1", "2"])) == [1.0, 2.0]
    for bad in (iter([1.0, "x", 2.0]), (x for x in [1.0, float("nan")]), iter([1.0, 1e6])):
        with pytest.raises(ReceiptError):
            _clean_vector(bad)
    with pytest.raises(ReceiptError, match="list of numbers"):
        _clean_vector("abc")


def test_a_batch_stores_each_value_as_its_nearest_16_bit_float(led):
    """P4 (roadmap M2-15): derive_many sends vectors to Postgres in halfvec's binary format. What's stored is each
    value rounded once to the nearest 16-bit float, and one vector sent alone (as text) lands within a step of it."""
    import random
    rng = random.Random(3)
    src = led.put_source("doc", "doc://p4", {"trust": "verified", "license": "internal"})
    chunks = led.derive_many([{"kind": "chunk", "payload": f"p4 {i}", "inputs": [src], "transform": "split@1"} for i in range(50)])
    vectors = [[rng.uniform(-1, 1) for _ in range(384)] for _ in chunks] + [[0.0] * 383 + [65504.0]]
    vectors[0][:4] = [1e-8, -1e-8, 6.1e-5, -65504.0]                      # subnormal, the smallest normal, the limit
    extra = led.derive("chunk", "p4 extra", [src], "split@1")
    ids = led.derive_many([{"kind": "embedding", "payload": "", "inputs": [c], "transform": "embed:r@384",
                            "embedding": v, "embedding_model": "r@384"} for c, v in zip(chunks + [extra], vectors)])
    stored = {r["id"]: [float(x) for x in r["v"].strip("[]").split(",")]
              for r in led.conn.execute("SELECT id, embedding::text AS v FROM vectors WHERE id = ANY(%s)", (ids,))}
    for rid, v in zip(ids, vectors):
        assert stored[rid] == pytest.approx([_half(x) for x in v], rel=1e-3, abs=1e-7)
    alone = chunk(led, "p4 alone", "doc://p4-alone")
    text = led.put_embedding(alone, vectors[1], "r@384")                    # one vector: the text path
    one = [float(x) for x in led.conn.execute("SELECT embedding::text AS v FROM vectors WHERE id = %s",
                                              (text,)).fetchone()["v"].strip("[]").split(",")]
    assert all(abs(a - b) <= abs(b) * 2**-10 + 1e-6 for a, b in zip(one, stored[ids[1]]))


# M5-34 (P29): the vector path in numpy where it imports, the standard library's otherwise. Both must pack the same
# bytes and refuse the same inputs with the same messages; these run the two paths side by side, `_numpy` patched to
# None for the fallback (CI's main job has numpy through its mcp and LlamaIndex extras, so both run there).

def _fallback(monkeypatch):
    from receiptdb import ledger
    monkeypatch.setattr(ledger, "_numpy", lambda: None)


def _with_numpy(monkeypatch):
    from receiptdb import ledger
    np = pytest.importorskip("numpy")
    monkeypatch.setattr(ledger, "_numpy", lambda: np)


def _vector_corpus():
    """The probe's corpus, seeded: every halfway point between consecutive finite 16-bit floats and the doubles either
    side of it (subnormals to 2^15, both signs), ±65,504 and −0.0; then 3,000 vectors of 384 values: normals, normals
    × 20,000 clipped to the range, and values under 10^-6."""
    import random
    np = pytest.importorskip("numpy")
    halves = np.arange(0, 0x7C00, dtype=np.uint16).view(np.float16).astype(np.float64)  # every finite one, from +0
    mids = (halves[:-1] + halves[1:]) / 2  # exact in float64
    crafted = np.concatenate([mids, np.nextafter(mids, -np.inf), np.nextafter(mids, np.inf), halves[-1:], [-0.0]])
    crafted = np.concatenate([crafted, -crafted])
    vectors = [crafted[i:i + 16000].tolist() for i in range(0, len(crafted), 16000)]
    rng = random.Random(34)
    for _ in range(1000):
        vectors.append([rng.gauss(0, 1) for _ in range(384)])
        vectors.append([max(-65504.0, min(65504.0, rng.gauss(0, 1) * 20000)) for _ in range(384)])
        vectors.append([rng.uniform(-1e-6, 1e-6) for _ in range(384)])
    return vectors



def test_both_vector_paths_pack_the_same_bytes(monkeypatch):
    """numpy casts float64 to float16 directly, as `struct`'s `e` rounds: the same stored bytes on both paths, each
    value's two equal to `struct.pack(">e", x)`. Through float32 (P29's first sketch) would round twice: the corpus
    holds values where that changes the bytes, so a detour would fail here."""
    import struct
    import numpy as np
    from receiptdb.ledger import _checked_vector, _halfvec_binary
    corpus = _vector_corpus()
    _with_numpy(monkeypatch)
    assert sum(map(len, corpus)) > 1_000_000
    fast = [_halfvec_binary(_checked_vector(v)) for v in corpus]
    assert all(type(_checked_vector(v)).__name__ == "array" for v in corpus[:3])
    detours = 0
    for v, b in zip(corpus, fast):
        assert b[:4] == struct.pack(">hh", len(v), 0)
        assert b[4:] == b"".join(struct.pack(">e", x) for x in v)
        detours += int(np.asarray(v, np.float32).astype(">f2").tobytes() != b[4:])
    assert detours > 0  # the float32 route differs somewhere in the corpus: the test can tell the two apart
    _fallback(monkeypatch)
    slow = [_halfvec_binary(_checked_vector(v)) for v in corpus]
    assert isinstance(_checked_vector(corpus[0]), list)
    assert slow == fast


def _outcome(v):
    from receiptdb.ledger import _checked_vector, _clean_vector, _halfvec_binary
    try:
        return "ok", _clean_vector(v() if callable(v) else v), _halfvec_binary(_checked_vector(v() if callable(v) else v))
    except ReceiptError as e:
        return "refused", str(e)


def test_both_vector_paths_refuse_the_same_inputs(monkeypatch):
    """The conversion is `array('d')`'s on both paths and the range check the same predicate, so every input is
    accepted or refused alike, with the same message (the message is the API's 422 text)."""
    _with_numpy(monkeypatch)
    nan, inf = float("nan"), float("inf")
    cases = {
        "nan": [1.0, nan], "inf": [inf, 0.0], "-inf": [0.0, -inf], "max": [65504.0, -65504.0],
        "past max": [65504.0001], "65519": [65519.0], "below min": [-65505.0], "empty": [],
        "16,001": [0.5] * 16001, "16,000": [0.5] * 16000, "strings": ["1.5", "-2"], "bad string": ["1.5", "x"],
        "None": None, "None in it": [1.0, None], "nested": [[1.0, 2.0]], "complex": [1 + 2j], "bytes": b"ab",
        "a string": "abc", "an iterator": lambda: iter([1.0, 2.0]), "a bad iterator": lambda: iter([1.0, "x", 2.0]),
        "a huge int": [10**400], "bools": [True, False],
    }
    fast = {k: _outcome(v) for k, v in cases.items()}
    assert fast["max"][0] == fast["16,000"][0] == fast["strings"][0] == fast["an iterator"][0] == "ok"
    for k in ("nan", "inf", "-inf", "past max", "65519", "below min"):
        assert fast[k] == ("refused", "vector values must be finite and within ±65504: vectors are stored as 16-bit "
                                      "floats (normalised embeddings are always within range)"), k
    assert fast["empty"] == ("refused", "a vector needs 1 to 16000 dimensions, not 0")
    assert fast["16,001"] == ("refused", "a vector needs 1 to 16000 dimensions, not 16001")
    for k in ("None", "nested", "complex", "a string", "bad string", "a bad iterator"):
        assert fast[k] == ("refused", "a vector must be a list of numbers"), k
    _fallback(monkeypatch)
    slow = {k: _outcome(v) for k, v in cases.items()}
    assert slow == fast


def test_the_vector_path_taken_is_the_one_counted(monkeypatch):
    """PC-3: with numpy, a vector costs one `frombuffer` for the check and one for the pack, and Python's `sum`,
    `max` and `min` are never reached; without it, each runs once, over a list (the values boxed once, not four
    times as before M5-34)."""
    np = pytest.importorskip("numpy")
    from receiptdb import ledger
    calls = []

    class Recording:
        def __getattr__(self, name):
            attr = getattr(np, name)
            if name != "frombuffer":
                return attr
            def frombuffer(*a, **k):
                calls.append("frombuffer")
                return attr(*a, **k)
            return frombuffer

    def raiser(*_):
        raise AssertionError("a Python reduction ran on the numpy path")

    monkeypatch.setattr(ledger, "_numpy", lambda: Recording())
    for name in ("sum", "max", "min"):
        monkeypatch.setattr(ledger, name, raiser, raising=False)
    v = [0.25, -1.5, 3.0] * 128
    b = ledger._halfvec_binary(ledger._checked_vector(v))
    assert calls == ["frombuffer", "frombuffer"] and len(b) == 4 + 2 * 384

    import builtins
    seen = []
    for name in ("sum", "max", "min"):
        def counted(x, _f=getattr(builtins, name), _n=name):
            seen.append((_n, type(x)))
            return _f(x)
        monkeypatch.setattr(ledger, name, counted, raising=False)
    monkeypatch.setattr(ledger, "_numpy", lambda: None)
    calls.clear()
    assert ledger._halfvec_binary(ledger._checked_vector(v)) == b
    assert sorted(seen) == [("max", list), ("min", list), ("sum", list)] and calls == []
