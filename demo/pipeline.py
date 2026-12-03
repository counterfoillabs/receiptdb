"""A tiny RAG + agent-memory pipeline written against ReceiptDB.

The memory extractor and answer composer are pluggable. The defaults here are deterministic
rule-based stand-ins so the demo runs offline; `demo/live.py` provides Claude-backed versions.
Each one reports a versioned transform name, which is all ReceiptDB needs.
"""

import re
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from receiptdb import Embedder, Hit, Ledger, Policy

CORPUS = Path(__file__).parent / "corpus"

# chunk text -> (memory statements, transform name)
Extractor = Callable[[str], tuple[list[str], str]]
# (question, hits) -> (answer text, indexes of hits used, transform name)
Composer = Callable[[str, list[Hit]], tuple[str, list[int], str]]


@dataclass
class Doc:
    uri: str
    labels: dict
    topic: str
    body: str


def load_corpus(path: Path = CORPUS) -> list[Doc]:
    docs = []
    for f in sorted(path.glob("*.md")):
        header, body = f.read_text().split("\n\n", 1)
        meta = dict(line.split(": ", 1) for line in header.splitlines())
        labels = {"trust": meta["trust"], "license": meta["license"]}
        if meta.get("provenance") == "known":  # an unlabelled source is unknown provenance, so the page says it's known
            labels["unknown_provenance"] = False
        docs.append(Doc(meta["uri"], labels, meta["topic"], body.strip()))
    return docs


def first_sentence(text: str) -> str:
    return re.split(r"(?<=[.!?])\s+", text.strip(), maxsplit=1)[0]


def rule_extractor(text: str) -> tuple[list[str], str]:
    return [first_sentence(text)], "extract:rules@v1"


def rule_composer(question: str, hits: list[Hit]) -> tuple[str, list[int], str]:
    """Answer with the best hit; when another hit contains it (the chunk a memory was extracted from), with that one.
    One passage, so two unrelated ones are never glued into one answer."""
    best = next((i for i, h in enumerate(hits) if hits[0].payload in h.payload and len(h.payload) > len(hits[0].payload)), 0)
    return hits[best].payload, [best], "agent:answer@v1"


def ingest(led: Ledger, doc: Doc, embedder: Embedder, extractor: Extractor = rule_extractor) -> list[str]:
    """source -> paragraph chunks -> extracted memories; chunks and memories are embedded. Returns chunk ids."""
    src = led.put_source(doc.body, doc.uri, doc.labels)
    chunk_ids = []
    for para in (p.strip() for p in doc.body.split("\n\n") if p.strip()):
        chunk = led.derive("chunk", para, [src], "chunker:paragraph@1")
        led.embed(chunk, embedder)
        memories, transform = extractor(para)
        for text in memories:
            memory = led.derive("memory", text, [chunk], transform, labels={"ai_generated": True})
            led.embed(memory, embedder)
        chunk_ids.append(chunk)
    return chunk_ids


def summarize(led: Ledger, chunk_ids: list[str], embedder: Embedder) -> str:
    """A cached 'digest' over many chunks: exactly the kind of artifact that silently goes stale."""
    payloads = [led.get(c)["payload"] for c in chunk_ids]
    digest = "IT support digest: " + " ".join(first_sentence(p) for p in payloads)
    sid = led.derive("summary", digest, chunk_ids, "summarize:rules@v1", labels={"ai_generated": True})
    led.embed(sid, embedder)
    return sid


@dataclass
class Answer:
    text: str
    record_id: str | None
    origins: tuple[str, ...]      # sources the answer actually cites
    seen_origins: tuple[str, ...]  # sources of everything the composer was shown


def answer(
    led: Ledger,
    question: str,
    embedder: Embedder,
    policy: Policy | None = None,
    composer: Composer = rule_composer,
    k: int = 4,
    asked_by: str = "user",
) -> Answer:
    """Retrieve under `policy`, compose an answer, and record it with a receipt."""
    hits = led.search(question, embedder, policy, k=k)
    if not hits:
        return Answer("I have no sources I'm allowed to use for that.", None, (), ())
    text, used, transform = composer(question, hits)
    # The answer is derived from everything the composer saw, not just what it cited.
    # Each answer is its own record (who asked, when), so a retraction can say who was told what.
    rid = led.record_answer(question, text, [h.record_id for h in hits], transform, asked_by=asked_by)
    cited = tuple(sorted({o for i in used for o in hits[i].labels.origins}))
    seen = tuple(sorted({o for h in hits for o in h.labels.origins}))
    return Answer(text, rid, cited, seen)
