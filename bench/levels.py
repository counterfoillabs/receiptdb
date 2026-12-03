"""The staged relabel's levelling on five graph shapes (P38, the frontier form C2): fixtures for the plan and
correctness tests and the `bench.realism --parts levels` arm.

Each shape is one source (`bench://levels`, the cascade's seed) with records derived below it, and, for the shapes
that need one, a corpus of other sources and their chunks outside the cascade (so `edges` is larger than the stage).
Records and edges are written by COPY, as `bench.realism`'s fan-out writes them; every derived record is a chunk.

fan-out             the realism fan-out: the source, n chunks, one record under each chunk (2 levels)
fan-out in corpus   the same fan-out beside a corpus whose edges are 10x the stage
small stage         a 20k stage (two levels and a third with diamonds) beside a corpus whose edges are 50x it
deep DAG            a random DAG about a thousand levels deep at full size: one to four parents each from a window
                    behind it (diamonds), 5% with a further parent outside the cascade
hub                 a hub with 50k parents inside the cascade (one record waiting on all of them) and its children,
                    plus a block of records each under every one of 100 shared parents
"""

import random

from receiptdb.labels import LICENSE_RANKS, TRUST_LEVELS

URI = "bench://levels"
TV, LR = TRUST_LEVELS["verified"], LICENSE_RANKS["internal"]
SHAPES = ("fan-out", "fan-out in corpus", "small stage", "deep DAG", "hub")


def _n(x: float, scale: float) -> int:
    return max(2, int(x * scale))


def graph(shape: str, scale: float = 1.0) -> tuple[list[str], list[str], list[tuple[str, str]], list[str]]:
    """(other sources, the cascade's record IDs, edges as (child, parent), the corpus's chunks outside the cascade) for
    `shape`; the seed is `s0`, always written."""
    others: list[str] = []
    derived: list[str] = []
    edges: list[tuple[str, str]] = []

    outside: set[str] = set()

    def corpus(n_edges: int, per: int = 100, fan: int = 1) -> None:
        """Sources with `per` chunks each, every chunk under `fan` of the sources (so `edges` holds n_edges for
        n_edges / fan chunks: a dense corpus is cheaper to write for the same `edges`). Its IDs sort among the
        cascade's (`c3.o`, `e3.o7`), so no plan reads past the cascade's key range by luck."""
        n_sources = max(fan, n_edges // (per * fan))
        others.extend(f"c{i}.o" for i in range(n_sources))
        for i in range(n_sources):
            for j in range(per):
                outside.add(f"e{i}.o{j}")
                derived.append(f"e{i}.o{j}")
                edges.extend((f"e{i}.o{j}", f"c{(i + f) % n_sources}.o") for f in range(fan))
    if shape in ("fan-out", "fan-out in corpus"):
        n = _n(150_000, scale)
        for i in range(n):
            derived += [f"c{i}", f"e{i}"]
            edges += [(f"c{i}", "s0"), (f"e{i}", f"c{i}")]
        if shape == "fan-out in corpus":
            corpus(10 * 2 * n, fan=10)
    elif shape == "small stage":
        n = _n(10_000, scale)
        for i in range(n):
            derived += [f"c{i}", f"e{i}"]
            edges += [(f"c{i}", "s0"), (f"e{i}", f"c{i}")]
            if i % 10 == 0 and i + 1 < n:
                edges.append((f"e{i}", f"c{i + 1}"))  # a diamond: two parents at level 0
            if i % 20 == 0:
                derived.append(f"d{i}")
                edges += [(f"d{i}", f"e{i}"), (f"d{i}", f"c{i}")]  # level 2, one parent at each level above
        corpus(50 * len(derived), fan=10)
    elif shape == "deep DAG":
        rnd = random.Random(7)
        n = _n(60_000, scale)
        corpus(100, per=100)  # the parents outside the cascade
        for i in range(n):
            derived.append(f"n{i}")
            if i == 0:
                edges.append(("n0", "s0"))
                continue
            k = rnd.choice([1, 1, 2, 2, 3, 4])
            lo = max(0, i - rnd.choice([5, 50, 2000, i]))
            for p in {rnd.randint(lo, i - 1) for _ in range(k)}:
                edges.append((f"n{i}", f"n{p}"))
            if rnd.random() < 0.05:
                edges.append((f"n{i}", f"e0.o{rnd.randrange(100)}"))
    elif shape == "hub":
        parents, shared, block, below = _n(50_000, scale), _n(100, scale), _n(20_000, scale), _n(2_000, scale)
        derived.append("hub")
        for i in range(parents):
            derived.append(f"p{i}")
            edges += [(f"p{i}", "s0"), ("hub", f"p{i}")]
        for i in range(below):
            derived.append(f"h{i}")
            edges.append((f"h{i}", "hub"))
        for q in range(shared):
            derived.append(f"q{q}")
            edges.append((f"q{q}", "s0"))
        for c in range(block):
            derived.append(f"b{c}")
            edges += [(f"b{c}", f"q{q}") for q in range(shared)]
    else:
        raise ValueError(f"unknown shape {shape!r}; one of {SHAPES}")
    return others, [d for d in derived if d not in outside], edges, sorted(outside)


def build(led, shape: str, scale: float = 1.0) -> dict:
    """Write `shape` into `led`'s (empty) schema and analyse it. Returns the cascade's size and the table's."""
    others, derived, edges, outside = graph(shape, scale)
    with led.conn.transaction(), led.conn.cursor() as cur:
        with cur.copy("COPY records (id, kind, payload, uri, transform, trust, license, license_rank, ai_generated,"
                      " pii, origins, embedding_model, acl) FROM STDIN") as copy:
            copy.write_row(("s0", "source", "the seed", URI, "source", TV, "internal", LR, False, False, [URI], None, "[]"))
            for o in others:
                copy.write_row((o, "source", o, f"bench://other/{o}", "source", TV, "internal", LR, False, False,
                                [f"bench://other/{o}"], None, "[]"))
            for d in derived + outside:
                copy.write_row((d, "chunk", d, None, "bench:split@1", TV, "internal", LR, False, False, [URI], None,
                                "[]"))
        with cur.copy("COPY edges (child, parent) FROM STDIN") as copy:
            for e in edges:
                copy.write_row(e)
    led.conn.execute("ANALYZE records; ANALYZE edges")
    return {"cascade": len(derived), "edges": len(edges), "records": 1 + len(others) + len(derived) + len(outside)}
