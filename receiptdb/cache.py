"""An answer cache that can't serve stale or unauthorised answers.

    cache = AnswerCache(ledger, embedder)
    hit = cache.lookup("How much can I expense for a monitor?", policy=Policy(principals=("group:eng",)))
    if hit is None:
        answer = generate(...)
        cache.store(question, answer, inputs=[chunk ids used], transform="agent:claude-opus-5@p1", asked_by="alice")

A cached answer is an answer record with a receipt, so it inherits access, trust, license and
validity from its sources. It stops being served the moment any source is retracted, superseded,
erased, quarantined or expires, and callers who couldn't read a source never get the answer. A relabel
re-filters it: it's served to exactly the callers the new labels allow, and an approval lapses (ADR-0022).
No separate invalidation logic is needed. Every hit is recorded as an answer of its own, derived
from the cached one, so audits and retraction reports include answers served from the cache.
"""

from dataclasses import dataclass

from .embedders import Embedder
from .ledger import Ledger, Policy


@dataclass
class CacheHit:
    answer: str
    cached_answer_id: str
    served_answer_id: str  # the answer record written for this hit
    question: str  # the cached question that matched
    similarity: float
    approval: dict | None = None  # approved_by, approved_at, note: set while a reviewer's approval holds


class AnswerCache:
    def __init__(self, ledger: Ledger, embedder: Embedder, threshold: float = 0.9, namespace: str = "answer-cache"):
        """`threshold` is the minimum cosine similarity between questions for a hit."""
        self.ledger, self.embedder, self.threshold = ledger, embedder, threshold
        self.model = f"{embedder.model}#{namespace}"  # a side index, separate from document search

    def _qvec(self, question: str) -> list[float]:
        return getattr(self.embedder, "embed_query", self.embedder.embed)(question)

    def store(self, question: str, answer: str, inputs: list[str], transform: str, asked_by: str = "user") -> str:
        """Record an answer (as `Ledger.record_answer` does) and make it available to the cache."""
        rid = self.ledger.record_answer(question, answer, inputs, transform, asked_by)
        self.ledger.put_embedding(rid, self._qvec(question), self.model, index=False)
        return rid

    def lookup(self, question: str, policy: Policy | None = None, asked_by: str = "user",
               approved_only: bool = False) -> CacheHit | None:
        """`approved_only`: serve only answers a reviewer approved (see `Ledger.approve_answer`), and only
        while the approval holds."""
        found = self.ledger.cached_answer(self._qvec(question), self.model, policy, self.threshold, approved_only)
        if found is None:
            return None
        cached, approval = found  # always with an answer: one whose text can't be opened is a miss (M5-56)
        served = self.ledger.record_answer(question, cached.meta["answer"], [cached.record_id], "cache:hit@1", asked_by)
        return CacheHit(cached.meta["answer"], cached.record_id, served, cached.meta.get("question", ""),
                        1.0 - cached.distance, approval)
