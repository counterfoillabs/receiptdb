"""Claude-backed memory model, injection scanner, grounding checker and re-answer comparator: the
provider-neutral classes in `receiptdb.llm` on `AnthropicChat` (the official SDK, `pip install anthropic`).

Stability tier: **beta** (ADR-0013, docs/stability.md).

Any provider works through `receiptdb.llm.chat_from_spec`; these names stay for existing code."""

from ..llm import (  # noqa: F401 - re-exported: the prompts and schemas used to live here
    DECIDE_SYSTEM,
    DECISION_SCHEMA,
    EXTRACT_SYSTEM,
    FACTS_SCHEMA,
    GROUNDING_SCHEMA,
    GROUNDING_SYSTEM,
    INJECTION_SCHEMA,
    INJECTION_SYSTEM,
    SAME_SCHEMA,
    SAME_SYSTEM,
    AnthropicChat,
    ModelGrounding,
    ModelInjectionScanner,
    ModelMemory,
    ModelSameAnswer,
)

DEFAULT_CLAUDE = "claude-opus-5-5"


class ClaudeMemoryModel(ModelMemory):
    def __init__(self, client=None, model: str = DEFAULT_CLAUDE, prompt_version: str = "m1"):
        super().__init__(AnthropicChat(model, client=client), prompt_version)


class ClaudeInjectionScanner(ModelInjectionScanner):
    """A `ledger.scanners` entry that asks Claude whether a new source contains prompt injection."""

    def __init__(self, client=None, model: str = DEFAULT_CLAUDE, max_chars: int = 20000, max_windows: int = 10):
        super().__init__(AnthropicChat(model, client=client), max_chars, max_windows)


class ClaudeGrounding(ModelGrounding):
    """A grounding checker (see receiptdb.grounding) that asks Claude, sentence by sentence."""

    def __init__(self, client=None, model: str = DEFAULT_CLAUDE, threshold: float = 0.8):
        super().__init__(AnthropicChat(model, client=client), threshold)


class ClaudeSameAnswer(ModelSameAnswer):
    """A comparator for `Ledger.reanswer`: does the new answer say something different?"""

    def __init__(self, client=None, model: str = DEFAULT_CLAUDE):
        super().__init__(AnthropicChat(model, client=client))
