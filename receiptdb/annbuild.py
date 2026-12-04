"""The search index's build memory (GH-7, its design in the internal notes): what an HNSW build of ReceiptDB's index
needs to hold its graph in memory, what it is given, and how a build that left memory or fell back to one core is
recognised and said. Arithmetic and text only, no database: `Ledger.create_ann_index` and `Ledger.ann_build_plan`
read the settings and run the builds.

pgvector builds the graph in `maintenance_work_mem` and, once the graph no longer fits, finishes it on disk, several
times slower, saying so only in a NOTICE ("hnsw graph no longer fits into maintenance_work_mem after N tuples"). A
parallel build reserves its whole `maintenance_work_mem` as dynamic shared memory (`/dev/shm` with the default
`dynamic_shared_memory_type = posix`) before it reads a tuple, so a short `/dev/shm` fails it in milliseconds with
SQLSTATE 53100, raised from `dsm_impl.c`.
"""

from __future__ import annotations

import re

# The ask: the graph's own bytes and 5% (what the arithmetic can't see, e.g. a later pgvector's structs), plus 64 MB
# (the roughly 4 MB a parallel build keeps back, and small corpora). A larger margin isn't free: a parallel build
# reserves every megabyte it is given.
MARGIN = 1.05
FLOOR_MB = 64
# What a parallel build keeps back from its maintenance_work_mem before the graph (measured: about 4 MB on pgvector 0.8).
PARALLEL_KEPT_BACK_MB = 4


def _maxalign(n: float) -> int:
    return -(-int(n) // 8) * 8


def hnsw_element_bytes(dim: int, m: int, value_bytes: int = 2, serial: bool = True) -> float:
    """What pgvector's in-memory HNSW build allocates per vector (0.8: hnsw.h, hnswutils.c; each allocation
    MAXALIGNed), for vectors of `dim` dimensions at `m`: the element (128 bytes), the value (an 8-byte header and
    `value_bytes` a dimension: 2 for ReceiptDB's halfvec index, 4 for a plain `vector` one), the pointer to the base
    layer's neighbours, the base layer (an 8-byte header and 2m candidates of 16 bytes) and, for the 1 in m-1 that
    reach a layer above, its neighbours. A build on one core (`serial`, the upper bound, and what a build may end up
    as) allocates from a memory context with an 8-byte header on each of a vector's four allocations (five with a
    layer above); a parallel build's shared area counts aligned sizes only. Checked against pgvector's own NOTICE:
    1,738 bytes a vector serial and 1,705 parallel at 384 dimensions and m=24 (halfvec); 2,474 for the 10M plain
    build of 2026-12-02 (bench-scale-10m)."""
    upper = 1 / (m - 1)  # the share of vectors with a layer above the base
    out = 128 + _maxalign(8 + value_bytes * dim) + 8 + (8 + 32 * m) + (16 + 16 * m) * upper
    if serial:
        out += 8 * (4 + upper)
    return out


def build_need_mb(rows: int, dim: int, m: int, value_bytes: int = 2) -> int:
    """The memory (MB) a build of `rows` vectors asks to hold its whole graph: the serial figure, the margin and the
    floor. 1,804 MB at 1M vectors of 384 dimensions and m=24; 17,464 at 10M."""
    return int(rows * hnsw_element_bytes(dim, m, value_bytes) * MARGIN / 2**20) + FLOOR_MB


def graph_mb(rows: int, dim: int, m: int, value_bytes: int = 2, serial: bool = True) -> float:
    """The graph's own size (MB), without the margin: where a build of exactly this much would leave memory."""
    return rows * hnsw_element_bytes(dim, m, value_bytes, serial) / 2**20


def build_ask(need_mb: int, cap_mb: int, server_mb: int) -> tuple[int | None, str]:
    """The memory (MB) a build is given, and where its bound came from: `min(need, max(cap, server's))`. Never more
    than the graph needs (a parallel build reserves all it is given, in /dev/shm), never less than the server's own
    `maintenance_work_mem` where the graph needs that much. `cap_mb` is RECEIPTDB_INDEX_BUILD_MEMORY_MB; 0 leaves the
    server's setting (None: nothing is set). The source is `setting` (the cap) or `server` (the server's setting)."""
    if not cap_mb:
        return None, "server"
    return min(need_mb, max(cap_mb, server_mb)), "server" if server_mb > cap_mb else "setting"


_SPILL = re.compile(r"after (\d+) tuples")


def spilled_after(message: str | None) -> int | None:
    """The tuple count in pgvector's NOTICE that the graph left memory ("hnsw graph no longer fits into
    maintenance_work_mem after N tuples": pgvector's text, never translated); None for any other message. A NOTICE
    about maintenance_work_mem without a count reads as 0 (left memory, at a count not said)."""
    if not message or "maintenance_work_mem" not in message:
        return None
    found = _SPILL.search(message)
    return int(found.group(1)) if found else 0


def _diag(e: BaseException, field: str) -> str | None:
    diag = getattr(e, "diag", None)
    return getattr(diag, field, None) if diag is not None else None


def shared_memory_failure(e: BaseException) -> str | None:
    """What a failed build's error says about dynamic shared memory, on fields PostgreSQL never translates:
    `short` when a parallel build could not have its segment (SQLSTATE 53100 raised in `dsm_impl.c`: a short
    /dev/shm; a build on one core, in local memory, cures it), `limit` when the kernel or runtime refused the memory
    itself (53200 from `dsm_impl.c`, ENOMEM or EFBIG: a memory limit, which a retry at the same size doesn't cure),
    else None. 53100 alone is not enough (a full disk is 53100 too), nor 53200 ("out of shared memory" is the lock
    table). Without a source file (an error built in a test, a driver that drops it) the English message decides."""
    state = getattr(e, "sqlstate", None)
    if state not in ("53100", "53200"):
        return None
    source = _diag(e, "source_file")
    if source is not None:
        dsm = source == "dsm_impl.c"
    else:
        dsm = "shared memory segment" in str(e)
    if not dsm:
        return None
    return "short" if state == "53100" else "limit"


_ASKED = re.compile(r"to (\d+) bytes")


def asked_mb(e: BaseException) -> int | None:
    """The megabytes a shared-memory failure names ("could not resize shared memory segment ... to N bytes")."""
    found = _ASKED.search(str(e))
    return round(int(found.group(1)) / 2**20) if found else None


def mb(n: float | None) -> str:
    return "? MB" if n is None else f"{int(round(n)):,} MB"


CAP_NAMES = {"setting": "RECEIPTDB_INDEX_BUILD_MEMORY_MB", "server": "the database server's maintenance_work_mem",
             "caller": "the maintenance_work_mem asked for"}


def before_text(model: str, schema: str, vectors: int, need_mb: int, memory_mb: int, cap: str) -> str:
    """The warning before a build that will leave memory: what it needs, what it gets and where from, and the fix."""
    disk = max(0, round(100 * (1 - memory_mb / need_mb)))
    fix = (f"Set RECEIPTDB_INDEX_BUILD_MEMORY_MB to {need_mb}" if cap != "caller"
           else f"Give it {need_mb}MB")
    return (f"the {model} index in schema {schema} of {vectors:,} vectors needs {mb(need_mb)} to build in memory and "
            f"gets {mb(memory_mb)} ({CAP_NAMES[cap]}): about {disk}% of it will be built on disk, several times "
            f"slower. {fix} if the database server has that much free (docs/ops/scaling.md)")


def after_text(model: str, schema: str, build: dict) -> str:
    """The warning after a build that left memory, with pgvector's own count."""
    count = build.get("spilled_after")
    at = f"after {count:,} vectors" if count else "part-way"
    return (f"the {model} index in schema {schema} left memory {at} and was finished on disk "
            f"({mb(build.get('memory_mb'))} given, {mb(build.get('needed_mb'))} needed): the index is as good, only "
            f"its build was slower, and its next rebuild will be too unless the build gets "
            f"{mb(build.get('needed_mb'))} (docs/ops/scaling.md)")


def short_text(model: str, schema: str, asked: int | None) -> str:
    """The warning when a parallel build couldn't have its shared memory and is built on one core instead."""
    # Several times slower: GH-8 measured 2.7 times the rate at 10M; the complete builds' ratio comes from the
    # re-measure (R5), and the text names a figure only then.
    return (f"the database could not give a parallel build of the {model} index in schema {schema} {mb(asked)} of "
            f"shared memory (/dev/shm); building on one core instead, several times slower. To build in parallel "
            f"give the database's /dev/shm that much (Docker: --shm-size or compose's shm_size; Kubernetes: a "
            f"memory-backed emptyDir at /dev/shm), or set min_dynamic_shared_memory on the server "
            f"(docs/ops/scaling.md)")


def limit_text(model: str, schema: str, asked: int | None) -> str:
    """The error when the memory itself was refused (53200 from dsm_impl.c): not retried."""
    return (f"the database refused the {model} index build in schema {schema} {mb(asked)} of memory (its memory "
            f"limit, e.g. a container's): not retried. Lower RECEIPTDB_INDEX_BUILD_MEMORY_MB (or the "
            f"maintenance_work_mem given) below what the database has free (docs/ops/scaling.md)")


def unknown_build() -> dict:
    """The record of a build nobody saw end (an index adopted after its client died, or one built before GH-7):
    unknown is said as unknown."""
    return {"memory_mb": None, "needed_mb": None, "cap": None, "in_memory": None, "spilled_after": None,
            "serial_retry": None, "seconds": None}


def describe_build(build: dict | None) -> str:
    """For `receipt index status`: what the last build's record says, when it says anything worth a line."""
    if not build:
        return ""
    parts = []
    if build.get("in_memory") is False:
        share = (round(100 * build["memory_mb"] / build["needed_mb"])
                 if build.get("memory_mb") and build.get("needed_mb") else None)
        parts.append(f"last built with {share if share is not None else '?'}% of its graph in memory "
                     f"({mb(build.get('memory_mb'))[:-3]} of {mb(build.get('needed_mb'))}): the next rebuild "
                     f"will be as slow unless the build gets more (docs/ops/scaling.md; the index itself is no worse "
                     f"for it)")
    if build.get("serial_retry"):
        parts.append("last built on one core: the database's /dev/shm couldn't hold a parallel build's "
                     f"{mb(build.get('memory_mb'))}")
    return "".join(f"; {p}" for p in parts)
