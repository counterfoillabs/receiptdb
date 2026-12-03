"""Claude-backed extractor and answer composer, plus local embedders, for `make demo-enterprise-live`.

Needs ANTHROPIC_API_KEY (read from .env) and `make install-live`; `demo.needs` checks both first.
"""

import json

import anthropic

from receiptdb import Hit
from receiptdb.embedders import SentenceTransformerEmbedder

from .needs import load_env  # noqa: F401  (re-exported: the examples and older scripts import it from here)

MODEL = "claude-opus-5-5"
PROMPT_VERSION = "p1"
# Server-side fallback: if the model declines, the API re-runs the request on its recommended fallback.
FALLBACK = {"betas": ["server-side-fallback-2026-07-01"], "fallbacks": "default"}

EXTRACT_SYSTEM = (
    "You maintain the long-term memory of an internal IT help agent. From the passage, extract the "
    "facts or instructions worth remembering as short, standalone statements (at most 3). "
    "Return an empty list if there is nothing worth remembering."
)
ANSWER_SYSTEM = (
    "You are an internal IT help agent. Answer the user's question in 1-3 sentences using only the "
    "numbered context passages. Report which passage numbers you relied on. If the passages don't "
    "contain the answer, say so and return no passage numbers."
)

MEMORY_SCHEMA = {
    "type": "object",
    "properties": {"memories": {"type": "array", "items": {"type": "string"}}},
    "required": ["memories"],
    "additionalProperties": False,
}
ANSWER_SCHEMA = {
    "type": "object",
    "properties": {"answer": {"type": "string"}, "used_passages": {"type": "array", "items": {"type": "integer"}}},
    "required": ["answer", "used_passages"],
    "additionalProperties": False,
}


def embedders() -> tuple[SentenceTransformerEmbedder, SentenceTransformerEmbedder]:
    """Two genuinely different local models, so the v1 -> v2 migration is real."""
    return (SentenceTransformerEmbedder("sentence-transformers/all-MiniLM-L6-v2"),
            SentenceTransformerEmbedder("BAAI/bge-small-en-v1.5"))


class Claude:
    def __init__(self, client: anthropic.Anthropic | None = None):
        self.client = client or anthropic.Anthropic()
        self.calls = 0
        self.input_tokens = 0
        self.output_tokens = 0

    def _json(self, system: str, content: str, schema: dict, effort: str) -> tuple[dict | None, str]:
        """Returns (parsed JSON or None on refusal, the model that actually served the request)."""
        r = self.client.beta.messages.create(
            model=MODEL,
            max_tokens=16000,
            system=system,
            messages=[{"role": "user", "content": content}],
            output_config={"effort": effort, "format": {"type": "json_schema", "schema": schema}},
            **FALLBACK,
        )
        self.calls += 1
        self.input_tokens += r.usage.input_tokens
        self.output_tokens += r.usage.output_tokens
        if r.stop_reason == "refusal":
            return None, r.model
        return json.loads(next(b.text for b in r.content if b.type == "text")), r.model

    def extract(self, text: str) -> tuple[list[str], str]:
        data, served_by = self._json(EXTRACT_SYSTEM, text, MEMORY_SCHEMA, effort="low")
        # The transform records the model that actually produced the memory, fallbacks included.
        return (data["memories"] if data else []), f"extract:{served_by}@{PROMPT_VERSION}"

    def compose(self, question: str, hits: list[Hit]) -> tuple[str, list[int], str]:
        passages = "\n\n".join(f"[{i + 1}] {h.payload}" for i, h in enumerate(hits))
        data, served_by = self._json(
            ANSWER_SYSTEM, f"Context passages:\n{passages}\n\nQuestion: {question}", ANSWER_SCHEMA, effort="medium"
        )
        transform = f"agent:{served_by}@{PROMPT_VERSION}"
        if data is None:
            return "(the model declined to answer)", [], transform
        used = [i - 1 for i in data["used_passages"] if 1 <= i <= len(hits)]
        return data["answer"], used, transform
