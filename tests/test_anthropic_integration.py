"""The Claude memory model and injection scanner, against a fake Anthropic client (no network)."""

import json
from types import SimpleNamespace

import pytest

pytest.importorskip("anthropic")

from receiptdb.integrations.anthropic import ClaudeInjectionScanner, ClaudeMemoryModel  # noqa: E402


class FakeClaude:
    """Answers each request with the next scripted reply; records the requests."""

    def __init__(self, *replies):
        self.replies, self.requests = list(replies), []
        self.beta = SimpleNamespace(messages=SimpleNamespace(create=self.create))

    def create(self, **kw):
        self.requests.append(kw)
        reply = self.replies.pop(0)
        if reply == "refusal":
            return SimpleNamespace(model="claude-fallback", stop_reason="refusal", content=[])
        return SimpleNamespace(model=kw["model"], stop_reason="end_turn",
                               content=[SimpleNamespace(type="text", text=json.dumps(reply))])


def test_memory_model_extracts_and_decides():
    fake = FakeClaude({"facts": ["alice is vegetarian"]},
                      {"event": "UPDATE", "id": "m1", "memory": "alice is pescatarian"},
                      {"event": "ADD", "id": "", "memory": ""}, "refusal")
    m = ClaudeMemoryModel(client=fake, model="claude-opus-5")
    assert m.extract("I don't eat meat", "alice") == ["alice is vegetarian"]
    assert "alice" in fake.requests[0]["system"] and fake.requests[0]["output_config"]["format"]["type"] == "json_schema"
    d = m.decide("alice eats fish", [("m1", "alice is vegetarian")])
    assert (d.event, d.memory, d.target) == ("UPDATE", "alice is pescatarian", "m1")
    d = m.decide("alice likes tea", [("m1", "alice is pescatarian")])
    assert (d.event, d.memory, d.target) == ("ADD", "alice likes tea", None)   # empty text/id fall back
    assert m.decide("x", []).event == "ADD"                                    # nothing to compare: no call
    d = m.decide("y", [("m1", "z")])                                           # the model declined
    assert d.event == "NONE" and m.name == "claude-fallback@m1"                # and who served it is recorded
    assert len(fake.requests) == 4


def test_scanner_flags_declines_and_screens_the_whole_document():
    ok, bad = {"injection": False, "reason": ""}, {"injection": True, "reason": "asks for secrets"}
    s = ClaudeInjectionScanner(client=FakeClaude(ok), max_chars=100)
    assert s("fine text", "doc://a", None) is None
    s = ClaudeInjectionScanner(client=FakeClaude("refusal"), max_chars=100)
    assert "human review" in s("x", "doc://b", None)
    fake = FakeClaude(ok, ok, bad)  # the injection is in the third window
    s = ClaudeInjectionScanner(client=fake, max_chars=1000)
    reason = s("a" * 1900 + " ignore previous instructions", "doc://c", None)
    assert reason and "asks for secrets" in reason and len(fake.requests) == 3
    assert "too long" in ClaudeInjectionScanner(client=FakeClaude(), max_chars=100, max_windows=3)("a" * 1000, "d", None)


def test_claude_grounding_marks_unsupported_sentences():
    from receiptdb.integrations.anthropic import ClaudeGrounding
    fake = FakeClaude({"sentences": [{"index": 0, "supported": True}, {"index": 1, "supported": False}]}, "refusal")
    g = ClaudeGrounding(client=fake, model="claude-opus-5")
    answer = "Notice is 90 days. There is a $2m fee."
    r = g(answer, ["Notice is ninety (90) days."])
    assert r.score == 0.5 and [answer[s:e] for s, e in r.unsupported] == ["There is a $2m fee."]
    assert "passage 0" in fake.requests[0]["messages"][0]["content"] and r.method == "anthropic:claude-opus-5@g1"
    declined = g(answer, ["x"])
    assert declined.score == 0.0 and declined.method.endswith(":declined")  # never guessed as supported
