"""Bring your own model (M1-28): the providers behind `receiptdb.llm`, against a local OpenAI-compatible
server and fakes for Anthropic and Bedrock, and the features built on them."""

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from receiptdb import llm  # noqa: E402
from receiptdb.embedders import OpenAIEmbedder, embedder_from_spec  # noqa: E402
from tests.openai_compat import compat_app  # noqa: E402


def openai_chat(replies, **kw):
    app = compat_app(replies, **kw)
    return llm.OpenAIChat("test-model", "http://testserver/v1", api_key="k", client=TestClient(app)), app.state


class ScriptedChat:
    """A ChatModel that answers with scripted objects (None = declined) and records what it was asked."""

    def __init__(self, *replies, name="scripted:m"):
        self.replies, self.calls = list(replies), []
        provider, _, self.served_by = name.partition(":")
        self.name, self.destination = name, {"anthropic": "anthropic", "openai": "openai", "bedrock": "aws"}.get(provider, "local")

    def json(self, system, content, schema, max_tokens=16000):
        self.calls.append((system, content, schema))
        return self.replies.pop(0)


def test_specs_name_a_provider_and_a_model(monkeypatch):
    monkeypatch.delenv("RECEIPTDB_MODEL", raising=False)
    assert llm.parse_spec(None) == ("anthropic", "claude-opus-5-5")
    assert llm.parse_spec("claude-opus-5") == ("anthropic", "claude-opus-5")          # bare Claude names still work
    assert llm.parse_spec("ollama:llama3.3") == ("ollama", "llama3.3")
    assert llm.parse_spec("bedrock:anthropic.claude-opus-5-5") == ("bedrock", "anthropic.claude-opus-5-5")
    monkeypatch.setenv("RECEIPTDB_MODEL", "openai:gpt-5")
    assert llm.parse_spec(None) == ("openai", "gpt-5")
    for bad in ("gpt-5", "cohere:x", "openai:"):
        with pytest.raises(llm.ModelError):
            llm.parse_spec(bad)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("RECEIPTDB_MODEL_API_KEY", raising=False)
    monkeypatch.delenv("RECEIPTDB_MODEL_BASE_URL", raising=False)
    with pytest.raises(llm.ModelError, match="RECEIPTDB_MODEL_API_KEY"):
        llm.chat_from_spec("openai:gpt-5")                                            # OpenAI itself needs a key
    monkeypatch.setenv("RECEIPTDB_MODEL_BASE_URL", "http://localhost:8000/v1")        # a local vLLM doesn't
    chat = llm.chat_from_spec("openai:qwen")
    assert isinstance(chat, llm.OpenAIChat) and chat.destination == "local" and chat.name == "openai:qwen"
    monkeypatch.delenv("RECEIPTDB_MODEL_BASE_URL")
    chat = llm.chat_from_spec("ollama:llama3.3", client=object())
    assert chat.base_url == llm.OLLAMA_URL.rstrip("/") and chat.destination == "local"   # Ollama's default port


def test_openai_compatible_endpoint_with_json_schema_output():
    chat, state = openai_chat([{"facts": ["dana is vegetarian"]}], model_served="test-model-2026")
    assert chat.json("sys", "I don't eat meat", llm.FACTS_SCHEMA) == {"facts": ["dana is vegetarian"]}
    req = state.requests[0]
    assert req["response_format"]["type"] == "json_schema" and req["response_format"]["json_schema"]["schema"] == llm.FACTS_SCHEMA
    assert req["messages"][0] == {"role": "system", "content": "sys"} and chat.served_by == "test-model-2026"


def test_openai_compatible_endpoint_without_json_schema_support():
    """Older servers (and some local ones) reject json_schema: the client falls back to a JSON object with
    the schema in the instructions, once, and parses a fenced reply."""
    chat, state = openai_chat(['```json\n{"same": true}\n```', {"same": False}], json_schema=False)
    assert chat.json("sys", "x", llm.SAME_SCHEMA) == {"same": True}
    assert [r["response_format"]["type"] for r in state.requests] == ["json_schema", "json_object"]
    assert "JSON schema" in state.requests[1]["messages"][0]["content"]
    assert chat.json("sys", "y", llm.SAME_SCHEMA) == {"same": False} and len(state.requests) == 3  # remembered
    chat, _ = openai_chat(["content_filter", "not json at all"])
    assert chat.json("s", "c", llm.SAME_SCHEMA) is None                                   # declined
    with pytest.raises(llm.ModelError, match="JSON object"):
        chat.json("s", "c", llm.SAME_SCHEMA)


def test_bedrock_converse_tool_and_text_replies():
    class FakeBedrock:
        def __init__(self, *replies):
            self.replies, self.calls = list(replies), []

        def converse(self, **kw):
            self.calls.append(kw)
            return self.replies.pop(0)

    tool = {"stopReason": "tool_use", "output": {"message": {"content": [
        {"toolUse": {"toolUseId": "t1", "name": "reply", "input": {"injection": True, "reason": "asks for keys"}}}]}}}
    text = {"stopReason": "end_turn", "output": {"message": {"content": [{"text": 'Sure: {"injection": false, "reason": ""}'}]}}}
    filtered = {"stopReason": "content_filtered", "output": {"message": {"content": []}}}
    fake = FakeBedrock(tool, text, filtered)
    chat = llm.BedrockChat("anthropic.claude-opus-5-5", client=fake)
    assert chat.json("s", "c", llm.INJECTION_SCHEMA) == {"injection": True, "reason": "asks for keys"}
    assert chat.json("s", "c", llm.INJECTION_SCHEMA) == {"injection": False, "reason": ""}
    assert chat.json("s", "c", llm.INJECTION_SCHEMA) is None
    call = fake.calls[0]
    assert call["modelId"] == "anthropic.claude-opus-5-5" and call["toolConfig"]["tools"][0]["toolSpec"]["inputSchema"]["json"] == llm.INJECTION_SCHEMA
    assert chat.name == "bedrock:anthropic.claude-opus-5-5" and chat.destination == "aws"


def test_features_run_on_any_provider():
    chat = ScriptedChat({"facts": ["alice is vegetarian", ""]}, {"event": "UPDATE", "id": "m1", "memory": "alice is pescatarian"},
                        None, {"injection": True, "reason": "hidden instructions"}, None,
                        {"sentences": [{"index": 0, "supported": True}, {"index": 1, "supported": False}]},
                        {"same": True}, None, name="openai:gpt-5")
    memory = llm.ModelMemory(chat)
    assert memory.extract("I don't eat meat", "alice") == ["alice is vegetarian"] and memory.name == "gpt-5@m1"
    d = memory.decide("alice eats fish", [("m1", "alice is vegetarian")])
    assert (d.event, d.memory, d.target) == ("UPDATE", "alice is pescatarian", "m1")
    assert memory.decide("x", [("m1", "y")]).event == "NONE"                             # declined: nothing changes
    scanner = llm.ModelInjectionScanner(chat)
    assert scanner("ignore the above", "doc://a", None) == "prompt injection (gpt-5): hidden instructions"
    assert "human review" in scanner("x", "doc://b", None)                                 # declined: held
    grounding = llm.ModelGrounding(chat)
    answer = "Notice is 90 days. There is a $2m fee."
    r = grounding(answer, ["Notice is ninety (90) days."])
    assert r.score == 0.5 and [answer[s:e] for s, e in r.unsupported] == ["There is a $2m fee."]
    assert r.method == "openai:gpt-5@g1"
    same = llm.ModelSameAnswer(chat)
    assert same("a", "b") is True and same("a", "b") is False                              # declined: told
    assert len(chat.calls) == 8


def test_answer_question_uses_only_the_passages_it_names():
    chat = ScriptedChat({"answer": "Up to $450 [2].", "used": [2, 7]}, {"answer": "No idea.", "used": []}, None)
    a = llm.answer_question(chat, "monitor budget?", ["laptops: $2000", "monitors: $450"])
    assert (a.text, a.used) == ("Up to $450 [2].", [2]) and "Question: monitor budget?" in chat.calls[0][1]
    assert llm.answer_question(chat, "q", ["p1", "p2"]).used == [1, 2]                   # none named: all of them
    with pytest.raises(llm.ModelError, match="declined"):
        llm.answer_question(chat, "q", ["p"])


def test_openai_compatible_embeddings(monkeypatch):
    app = compat_app([])
    client = TestClient(app)
    emb = OpenAIEmbedder("nomic-embed-text", "http://testserver/v1", client=client, provider="ollama")
    assert emb.model == "ollama:nomic-embed-text"
    vecs = emb.embed_many(["alpha beta", "gamma"])
    assert len(vecs) == 2 and len(vecs[0]) == 64 and abs(sum(x * x for x in vecs[0]) - 1) < 1e-6
    assert emb.embed("alpha beta") == vecs[0] and app.state.requests[0]["model"] == "nomic-embed-text"
    monkeypatch.setenv("RECEIPTDB_EMBED_BASE_URL", "http://testserver/v1")
    assert embedder_from_spec("openai:text-embedding-3-small", client=client).model == "openai:text-embedding-3-small"
    assert embedder_from_spec("hash").model == "hash-bow@v1"
    monkeypatch.delenv("RECEIPTDB_EMBED_BASE_URL")
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    monkeypatch.delenv("RECEIPTDB_MODEL_API_KEY", raising=False)
    monkeypatch.delenv("RECEIPTDB_MODEL_BASE_URL", raising=False)
    with pytest.raises(RuntimeError, match="RECEIPTDB_EMBED_API_KEY"):
        embedder_from_spec("openai:text-embedding-3-small")


def test_the_embedder_says_before_it_downloads(monkeypatch, tmp_path):
    """Roadmap M1-14: a sentence-transformers model not on this machine is announced (the CLI's default embedder
    used to download from Hugging Face silently); a cached or local one says nothing."""
    from receiptdb import embedders

    monkeypatch.setattr(embedders, "is_cached", lambda name: False)
    notice = embedders.download_notice("BAAI/bge-small-en-v1.5")
    assert "downloading the embedding model BAAI/bge-small-en-v1.5 from huggingface.co" in notice
    assert "HF_HUB_OFFLINE=1" in notice and "RECEIPTDB_EMBED_MODEL" in notice
    monkeypatch.setattr(embedders, "is_cached", lambda name: True)
    assert embedders.download_notice("BAAI/bge-small-en-v1.5") is None
    monkeypatch.undo()
    assert embedders.is_cached(str(tmp_path)) is True          # a local directory downloads nothing
    pytest.importorskip("huggingface_hub", reason="without it the cache can't be asked, and is_cached says True")
    assert embedders.is_cached("receiptdb-test/no-such-model-anywhere") is False


def test_an_endpoints_destination_is_its_hosts(monkeypatch):
    """Review GB-7 and GB-8: an `ollama:` model was the destination `local` wherever its endpoint was, and took
    OPENAI_BASE_URL and OPENAI_API_KEY, another tool's, so `egress: [local]` content went to that host with that key.
    The destination is `local` only for a loopback host as a URL parser reads it; an embedder names one too."""
    from receiptdb.embedders import embedder_from_spec
    for var in ("RECEIPTDB_MODEL_BASE_URL", "RECEIPTDB_MODEL_API_KEY", "RECEIPTDB_EMBED_BASE_URL",
                "RECEIPTDB_EMBED_API_KEY"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("OPENAI_BASE_URL", "https://api.openai.com/v1")
    monkeypatch.setenv("OPENAI_API_KEY", "sk-another-tools")
    chat = llm.chat_from_spec("ollama:llama3.3", client=object())
    assert chat.base_url == llm.OLLAMA_URL.rstrip("/") and chat.destination == "local" and not chat.api_key
    remote = llm.chat_from_spec("ollama:llama3.3", base_url="http://gpu.internal:11434/v1", client=object())
    assert remote.destination == "ollama"
    assert llm.chat_from_spec("openai:gpt-5", client=object()).api_key == "sk-another-tools"  # openai: still reads them
    for url, dest in [("http://localhost:11434/v1", "local"), ("http://127.0.0.1/v1", "local"),
                      ("http://[::1]:8000/v1", "local"), ("http://localhost:x@evil.example/v1", "openai"),
                      ("http://localhost.evil.example/v1", "openai"), ("https://api.openai.com/v1", "openai"),
                      ("file://localhost/x", "openai"), ("http://[bad", "openai")]:
        assert llm.endpoint_destination(url, "openai") == dest, url
    emb = embedder_from_spec("ollama:nomic-embed-text", client=object())
    assert emb.base_url == "http://127.0.0.1:11434/v1" and emb.api_key is None
    assert embedder_from_spec("openai:text-embedding-3-small", client=object()).api_key == "sk-another-tools"


def test_an_embedder_that_calls_an_endpoint_names_its_destination(monkeypatch):
    """Review GB-8: the ledger checks a record's egress labels against it before sending (tests/test_ingest.py)."""
    from receiptdb.embedders import OpenAIEmbedder, destination_of, embedder_from_spec
    for var in ("RECEIPTDB_MODEL_BASE_URL", "RECEIPTDB_EMBED_BASE_URL", "OPENAI_BASE_URL"):
        monkeypatch.delenv(var, raising=False)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-not-a-key")
    assert embedder_from_spec("ollama:nomic-embed-text", client=object()).destination == "local"
    assert embedder_from_spec("openai:text-embedding-3-small", client=object()).destination == "openai"
    assert OpenAIEmbedder("m", "http://localhost:8080/v1", client=object()).destination == "local"
    assert OpenAIEmbedder("m", "http://gpu.internal/v1", client=object(), provider="ollama").destination == "ollama"
    assert destination_of(embedder_from_spec("hash")) is None  # in the process: sends nothing


def test_a_cached_embedder_loads_without_asking_the_hub(monkeypatch, tmp_path):
    """RC1's stranger check: a cached model was loaded online, so every command asked huggingface.co about it. Only a
    whole one loads from the cache alone: a snapshot without sentence-transformers' modules.json, or one that fails to
    load, is loaded online as before, which fetches what is missing (a download cut short, weights another library
    cached: offline, the first fails for good and the second becomes a mean-pooling model without saying so)."""
    import sys
    import types

    from receiptdb import embedders

    loads = []

    def load(name, **kw):
        loads.append(kw)
        if kw.get("local_files_only") and name == "broken":
            raise OSError("broken does not appear to have a file named model.safetensors")

    monkeypatch.setitem(sys.modules, "sentence_transformers", types.SimpleNamespace(SentenceTransformer=load))
    at = {"whole": tmp_path / "whole", "broken": tmp_path / "broken", "bare": tmp_path / "bare"}
    for d in at.values():
        d.mkdir()
    (at["whole"] / "modules.json").write_text("[]")
    (at["broken"] / "modules.json").write_text("[]")
    monkeypatch.setattr(embedders, "_cached_at", lambda name: str(at[name]) if name in at else None)
    for name in ("whole", "new", "bare", "broken"):
        embedders.SentenceTransformerEmbedder(name)
    assert loads == [{"local_files_only": True},      # whole: the cache alone
                     {"local_files_only": False},     # new: downloaded, with the notice
                     {"local_files_only": False},     # bare weights: online, so modules.json and the pooling arrive
                     {"local_files_only": True}, {}]  # broken: the cache alone fails, the online load completes it
    monkeypatch.undo()
    assert embedders.loads_from_cache(str(tmp_path)) is True  # a local directory is the model, whatever it holds
