"""Embedder interface plus a deterministic, offline stand-in.

`HashEmbedder` is feature-hashed bag-of-words. It is NOT a semantic model; it exists so the
demo and tests run with no API keys. Real embedders only need `.model` and `.embed(text)`.
`embedder_from_spec` turns a configured name (RECEIPTDB_EMBED_MODEL) into one: a sentence-transformers
model by name, `openai:<model>` or `ollama:<model>` for an embeddings endpoint, or `hash`.

An embedder that sends text out of the process names where, as `destination` (GB-8): `OpenAIEmbedder`'s is `local`
for an endpoint on this machine's loopback, else its provider (`openai`, `ollama`). The ledger refuses to embed a
record whose egress labels don't allow it (`Ledger.embed`, `Ledger.embed_many`), and `receipt ingest` refuses such an
embedder for labels that don't allow it before writing anything. An embedder in the process (`hash`,
sentence-transformers) sends nothing and has no destination.
"""

import hashlib
import logging
import math
import re
from typing import Protocol

from . import config

log = logging.getLogger("receiptdb.embedders")

DEFAULT_MODEL = "BAAI/bge-small-en-v1.5"   # the CLI's embedder when RECEIPTDB_EMBED_MODEL is unset (the server has none)

STOPWORDS = frozenset(
    "a an and are as at be by can do does for from how i in is it its me my of on or our "
    "the to we what when where which who will with you your".split()
)


class Embedder(Protocol):
    model: str

    def embed(self, text: str) -> list[float]: ...

    # Optional: `embed_many(texts) -> list[list[float]]` for one model call per batch.


def tokenize(text: str) -> list[str]:
    words = re.findall(r"[a-z0-9]+", text.lower())
    # Crude plural stemming so "resets" matches "reset".
    return [w[:-1] if len(w) > 3 and w.endswith("s") else w for w in words if w not in STOPWORDS]


HASH_MODEL = "hash-bow@v1"


class HashEmbedder:
    def __init__(self, model: str = HASH_MODEL, dim: int = 256, bigrams: bool = False):
        self.model = model
        self.dim = dim
        self.bigrams = bigrams

    def _features(self, text: str) -> list[str]:
        toks = tokenize(text)
        feats = list(toks)
        if self.bigrams:
            feats += [f"{a}_{b}" for a, b in zip(toks, toks[1:])]
        return feats

    def embed(self, text: str) -> list[float]:
        vec = [0.0] * self.dim
        for feat in self._features(text):
            # Salt with the model name so different models produce incompatible spaces, as real ones do.
            h = hashlib.blake2b(f"{self.model}:{feat}".encode(), digest_size=8).digest()
            idx = int.from_bytes(h[:4], "little") % self.dim
            vec[idx] += 1.0 if h[4] & 1 else -1.0
        norm = math.sqrt(sum(x * x for x in vec)) or 1.0
        return [x / norm for x in vec]


def _cached_at(name: str) -> str | None:
    """Where a sentence-transformers model's files are on this machine (a local path, or its snapshot in the Hugging
    Face cache), None when they aren't, and "" when huggingface_hub isn't there to say."""
    import os

    if os.path.isdir(name):
        return name
    try:
        from huggingface_hub import snapshot_download
        from huggingface_hub.errors import LocalEntryNotFoundError
    except ImportError:
        return ""
    try:
        return snapshot_download(name, local_files_only=True)
    except (LocalEntryNotFoundError, OSError, ValueError):
        return None


def is_cached(name: str) -> bool:
    """Whether a sentence-transformers model's weights are on this machine (a local path, or in the Hugging
    Face cache), so loading it downloads nothing. Without huggingface_hub the answer is unknown: True."""
    return _cached_at(name) is not None


def loads_from_cache(name: str) -> bool:
    """Whether a cached model is loaded with no call to huggingface.co: a local path, or a cached snapshot that holds
    sentence-transformers' own `modules.json`. A snapshot without it (weights another library cached, or a download
    cut short) is loaded online, which fetches the rest: loaded from the cache alone, sentence-transformers would
    wrap the bare weights in mean pooling without saying so, and store other vectors under the model's name."""
    import os

    at = _cached_at(name)
    return bool(at) and (at == name or os.path.isfile(os.path.join(at, "modules.json")))


def download_notice(name: str) -> str | None:
    """The line logged before a model is downloaded (roadmap M1-14: nothing leaves the network without
    saying so), or None when nothing will be."""
    if is_cached(name):
        return None
    return (f"downloading the embedding model {name} from huggingface.co (once; kept in the Hugging Face cache). "
            "RECEIPTDB_EMBED_MODEL chooses another, ollama:<model> or openai:<model> uses an endpoint instead, "
            "and HF_HUB_OFFLINE=1 refuses downloads (docs/ops/security.md, \"What leaves your network\")")


class SentenceTransformerEmbedder:
    """Local open-source embeddings via sentence-transformers (`pip install sentence-transformers`)."""

    def __init__(self, name: str):
        notice = download_notice(name)
        if notice:
            log.warning("%s", notice)  # a template is a constant (ADR-0034, FM-1)
        from sentence_transformers import SentenceTransformer

        self.model = model_name(name)
        # A cached model loads from the cache alone: without local_files_only, every load asks huggingface.co
        # whether the model changed (and warns about an unauthenticated request), the call the notice above and
        # docs/ops/security.md say happens only the first time (RC1's stranger check)
        cached = notice is None and loads_from_cache(name)
        try:
            self._st = SentenceTransformer(name, local_files_only=cached)
        except Exception as e:
            if not cached:
                raise
            # A snapshot with a file missing (a first download cut short): the online load fetches what is missing
            log.warning("%s", f"the cached embedding model {name} didn't load from the cache alone "
                              f"({type(e).__name__}); fetching what is missing from huggingface.co")
            self._st = SentenceTransformer(name)

    def embed(self, text: str) -> list[float]:
        return self._st.encode(text, normalize_embeddings=True).tolist()

    def embed_many(self, texts: list[str]) -> list[list[float]]:
        return self._st.encode(texts, normalize_embeddings=True).tolist()


class EmbedderError(RuntimeError):
    """An embeddings endpoint that can't be reached or doesn't answer 200: the operator's to fix."""


class OpenAIEmbedder:
    """Embeddings from any OpenAI-compatible `/embeddings` endpoint (OpenAI, Azure OpenAI, vLLM, Ollama,
    LiteLLM): no local model weights, so the API image can embed queries for the MCP and memory
    endpoints. The stored model name is `<provider>:<model>`, and vectors are normalised."""

    def __init__(self, model: str, base_url: str, api_key: str | None = None, client=None, provider: str = "openai",
                 timeout: float = 60.0):
        if client is None:
            import httpx
            client = httpx.Client(timeout=timeout)
        self.client = client
        self.timeout = timeout
        self.model = f"{provider}:{model}"
        self._model = model
        self.base_url = base_url.rstrip("/")
        self.api_key = api_key
        from .llm import endpoint_destination
        self.destination = endpoint_destination(self.base_url, provider)  # for egress labels (GB-8)

    def embed_many(self, texts: list[str]) -> list[list[float]]:
        headers = {"Authorization": f"Bearer {self.api_key}"} if self.api_key else {}
        from .outbound import EMBEDDINGS_CAP, call  # a batch of vectors, capped, within the timeout (GB-16)
        try:
            r = call(self.client, "POST", f"{self.base_url}/embeddings", cap=EMBEDDINGS_CAP, deadline=self.timeout,
                     json={"model": self._model, "input": texts}, headers=headers)
        except Exception as e:
            import httpx
            if not isinstance(e, httpx.HTTPError):
                raise
            raise EmbedderError(f"{self.model} embeddings at {self.base_url} can't be reached: {type(e).__name__}: {e}") from e
        if r.status_code != 200:
            raise EmbedderError(f"{self.model} embeddings answered {r.status_code}: {r.text[:300]}")
        rows = sorted(r.json()["data"], key=lambda d: d.get("index", 0))
        out = []
        for row in rows:
            vec = [float(x) for x in row["embedding"]]
            norm = math.sqrt(sum(x * x for x in vec)) or 1.0
            out.append([x / norm for x in vec])
        return out

    def embed(self, text: str) -> list[float]:
        return self.embed_many([text])[0]


def destination_of(embedder) -> str | None:
    """Where `embedder` sends the text it embeds, for egress labels; None for one in the process."""
    return getattr(embedder, "destination", None)


def model_name(spec: str | None = None) -> str:
    """The name the embedder `spec` (RECEIPTDB_EMBED_MODEL's spelling, as `embedder_from_spec` reads it) stores its
    vectors under, without loading it: `hash` is `hash-bow@v1`, `openai:<model>` and `ollama:<model>` are as given,
    a sentence-transformers name is `st:` and its last part (`BAAI/bge-small-en-v1.5` is `st:bge-small-en-v1.5`).
    What a search names the model, so what an import must store its vectors under."""
    spec = spec or config.get("RECEIPTDB_EMBED_MODEL") or DEFAULT_MODEL
    if spec == "hash":
        return HASH_MODEL
    provider, sep, model = spec.partition(":")
    if sep and provider in ("openai", "ollama"):
        return spec
    if sep and provider == "st":
        spec = model
    return f"st:{spec.split('/')[-1]}"


def embedder_from_spec(name: str | None = None, *, base_url: str | None = None, api_key: str | None = None,
                       client=None):
    """The embedder a configured name means (default: RECEIPTDB_EMBED_MODEL, else BAAI/bge-small-en-v1.5):
    `hash`; `openai:<model>` / `ollama:<model>` (endpoint from RECEIPTDB_EMBED_BASE_URL, then
    RECEIPTDB_MODEL_BASE_URL, then OPENAI_BASE_URL for openai and Ollama's default for ollama; key from
    RECEIPTDB_EMBED_API_KEY, then RECEIPTDB_MODEL_API_KEY, then OPENAI_API_KEY for openai only); anything else is a
    sentence-transformers model."""
    name = name or config.get("RECEIPTDB_EMBED_MODEL") or DEFAULT_MODEL
    if name == "hash":
        return HashEmbedder()
    provider, sep, model = name.partition(":")
    if sep and provider in ("openai", "ollama"):
        # OpenAI's own variables are another tool's: an `ollama:` embedder never inherits them (GB-7)
        openai = provider == "openai"
        base_url = (base_url or config.get("RECEIPTDB_EMBED_BASE_URL") or config.get("RECEIPTDB_MODEL_BASE_URL")
                    or (config.get("OPENAI_BASE_URL") if openai else None))
        api_key = (api_key or config.get("RECEIPTDB_EMBED_API_KEY") or config.get("RECEIPTDB_MODEL_API_KEY")
                   or (config.get("OPENAI_API_KEY") if openai else None))
        if provider == "ollama":
            base_url = base_url or "http://127.0.0.1:11434/v1"
        elif not base_url:
            base_url = "https://api.openai.com/v1"
            if not api_key:
                raise RuntimeError("openai embeddings need RECEIPTDB_EMBED_API_KEY (or OPENAI_API_KEY), or an "
                                   "OpenAI-compatible endpoint in RECEIPTDB_EMBED_BASE_URL")
        return OpenAIEmbedder(model, base_url, api_key, client=client, provider=provider)
    if sep and provider == "st":
        name = model
    try:
        return SentenceTransformerEmbedder(name)
    except ImportError as e:
        raise ImportError("local embeddings need sentence-transformers: pip install 'receiptdb[live]' (or set "
                          "RECEIPTDB_EMBED_MODEL to openai:<model> / ollama:<model> for an embeddings endpoint, "
                          "or hash to try offline)") from e
