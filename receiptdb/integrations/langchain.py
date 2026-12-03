"""LangChain `VectorStore` backed by ReceiptDB.

Stability tier: **stable** (ADR-0013, docs/stability.md).

A drop-in replacement for any LangChain vector store: chunks added through it get receipts,
retrieval honours ReceiptDB policies, and sources can be retracted with a full cascade.

    store = ReceiptVectorStore(embeddings, source_labels={"https://…": {"trust": "verified", "license": "internal"}})
    store.add_documents(splitter.split_documents(docs))      # each doc needs metadata["source"]
    retriever = store.as_retriever(search_kwargs={"k": 4, "policy": Policy(commercial_use=True)})
    store.retract("https://…", reason="withdrawn")

    # Re-index everything on each run: unchanged sources are no-ops, changed ones supersede
    # their previous version (and everything derived from it, answers included).
    store.add_documents(splitter.split_documents(loader.load()), replace_sources=True)

Requires `pip install langchain-core`.
"""

import hashlib
from collections import defaultdict
from collections.abc import Callable, Iterable
from typing import Any

from langchain_core.documents import Document
from langchain_core.embeddings import Embeddings
from langchain_core.vectorstores import VectorStore

from ..ledger import Hit, Impact, Ledger, Policy, SupersededSourceError, attach_extensions
from ._sources import _remote_sources, _sources, check_on_held, left_out, lock_handles, receipt_meta, report_held

SOURCE_KEY = "source"  # the metadata key LangChain document loaders use for the origin
URI_LOCK = "receiptdb:uri"  # a source's lock: the one `put_sources` and a supersession take (BY-3)


class _LangChainEmbedder:
    """Adapts a LangChain `Embeddings` object to ReceiptDB's embedder interface."""

    def __init__(self, embeddings: Embeddings, model: str):
        self._embeddings = embeddings
        self.model = model

    def embed(self, text: str) -> list[float]:
        return self._embeddings.embed_documents([text])[0]

    def embed_query(self, text: str) -> list[float]:
        return self._embeddings.embed_query(text)

    def embed_many(self, texts: list[str]) -> list[list[float]]:
        return self._embeddings.embed_documents(texts)


def _model_name(embeddings: Embeddings) -> str:
    for attr in ("model", "model_name", "model_id"):
        name = getattr(embeddings, attr, None)
        if isinstance(name, str) and name:
            return name
    raise ValueError(
        f"can't determine the model name of {type(embeddings).__name__}; pass embedding_model=... "
        "(receipts record which model produced each vector)"
    )


class ReceiptVectorStore(VectorStore):
    def __init__(
        self,
        embedding: Embeddings,
        ledger: Ledger | None = None,
        *,
        embedding_model: str | None = None,
        source_labels: dict[str, dict] | Callable[[str, dict], dict] | None = None,
        chunk_transform: str = "langchain:split@1",
        policy: Policy | None = None,
        version_by: str | Callable[[dict], Any] = "source",
        dsn: str | None = None,
        schema: str = "receipt",
        on_held: str = "warn",
    ):
        """
        Args:
            embedding: any LangChain `Embeddings`.
            ledger: an existing `Ledger`; otherwise one is opened from `dsn` / $RECEIPTDB_DSN.
            embedding_model: model identity recorded in receipts; detected from `embedding` if omitted.
            source_labels: labels per source URI, as a dict or a `(uri, metadata) -> labels` function.
                Unlabelled sources get the most restrictive defaults (untrusted, restricted).
            chunk_transform: transform name recorded for chunks (version it when your splitter changes).
            policy: default read policy; override per query with `policy=` in search kwargs.
            version_by: the unit of versioning for `replace_sources=True`: "source" (a whole source is
                one version), "page" (`metadata["page"]`, as set by PDF loaders), or a function of a
                chunk's metadata. Finer units mean a change supersedes only what used the changed part.
            on_held: what `add_texts` does with a document an ingestion scanner holds (the ledger's scanners screen
                the texts as they are written, a call's texts for one source, or one part, together): `warn` (a log
                line naming it and the reason; it is absent from searches until released) or `raise`
                (`HeldDocumentError` once the texts are written, naming them).
        """
        self.on_held = check_on_held(on_held)
        self.ledger = ledger or attach_extensions(Ledger.connect(dsn, schema))
        self.ledger.init_schema()
        self._embedding = embedding
        self.embedder = _LangChainEmbedder(embedding, embedding_model or _model_name(embedding))
        self._source_labels = source_labels or {}
        self.chunk_transform = chunk_transform
        self.policy = policy
        self.version_by = version_by
        self.last_superseded: list[Impact] = []  # impacts from the most recent replace_sources=True call

    @property
    def embeddings(self) -> Embeddings:
        return self._embedding

    def _part_of(self, metadata: dict) -> str:
        if callable(self.version_by):
            return str(self.version_by(metadata))
        if self.version_by == "page":
            return str(metadata.get("page", ""))
        if self.version_by == "source":
            return ""
        raise ValueError(f"unknown version_by {self.version_by!r}")

    def _labels_for(self, uri: str, metadata: dict) -> dict:
        if callable(self._source_labels):
            return self._source_labels(uri, metadata)
        return self._source_labels.get(uri, {})

    # ------------------------------------------------------------------ write

    def add_texts(
        self,
        texts: Iterable[str],
        metadatas: list[dict] | None = None,
        *,
        ids: list[str] | None = None,
        replace_sources: bool = False,
        **kwargs: Any,
    ) -> list[str]:
        """Add chunks. Each needs `metadata["source"]`; returned IDs are ReceiptDB record IDs.

        With `replace_sources=True`, the chunks given for each source are treated as that source's
        complete current version, split into parts by `version_by`. Unchanged parts are no-ops; a
        changed or missing part is superseded with everything derived from it (see `last_superseded`).
        The texts are screened by the ledger's scanners as they are written, on the source (or with
        `replace_sources`, the part) they belong to: one held is reported by `on_held`. Two replacements
        of one source at once write their versions one after the other. The texts of a source that was
        erased or retracted are left out (`None` at their positions, a warning naming them) and the
        others written.
        """
        texts = list(texts)
        metadatas = metadatas or [{} for _ in texts]
        by_source: dict[str, list[int]] = defaultdict(list)
        for i, metadata in enumerate(metadatas):
            uri = metadata.get(SOURCE_KEY)
            if not uri:
                raise ValueError(f"text {i} has no metadata[{SOURCE_KEY!r}]; ReceiptDB needs to know where each chunk came from")
            by_source[uri].append(i)

        record_ids: list[str | None] = [None] * len(texts)
        self.last_superseded = []
        pending: list[tuple[int, str]] = []  # (text index, parent record) for one batched write
        documents: list[str] = []  # the records the texts are screened on: each source, or each part
        sources = _sources(list(by_source), self.ledger.put_sources(  # one transaction (M4-08)
            [{"uri": uri, "labels": self._labels_for(uri, metadatas[idxs[0]])} for uri, idxs in by_source.items()]))
        # An erased or retracted source's texts are left out (None at their positions), the others written (BZ-11).
        left_out([ids[i] if ids and ids[i] else f"#{i}" for uri, idxs in by_source.items() if uri not in sources
                  for i in idxs], "text")
        for uri, idxs in by_source.items():
            if uri not in sources:
                continue
            src = sources[uri]
            if not replace_sources:
                pending += [(i, src) for i in idxs]
                documents.append(src)
                continue
            # The embeddings first, so the model's call holds no lock (CI-1): one call per source, as before.
            vectors = self.ledger.embedding_vectors([texts[i] for i in idxs], self.embedder)
            # The source's lock, held from its new version's part to the supersession, so two replacements of one
            # source at once write their versions one after the other (BY-3). The chunks' screen runs in it (D), so a
            # write of this URI waits for the scanners.
            with self.ledger.conn.transaction():
                lock_handles(self.ledger, URI_LOCK, [uri])
                parts: dict[str, list[int]] = defaultdict(list)
                for i in idxs:
                    parts[self._part_of(metadatas[i])].append(i)
                current, version = [], []
                for part, part_idxs in parts.items():
                    # A part's version is identified by the content of its chunks, in order.
                    digest = hashlib.sha256("\x00".join(texts[i] for i in part_idxs).encode()).hexdigest()
                    label = f"{uri}#{part}" if part else uri
                    pid = self.ledger.derive("part", f"{label}@{digest}", [src], "version:content@1",
                                             meta={"source": uri, "part": part})
                    if self.ledger.get(pid)["status"] == "superseded":
                        raise SupersededSourceError(f"{label} matches a superseded version; reverting isn't supported yet")
                    version += [(i, pid) for i in part_idxs]
                    current.append(pid)
                    documents.append(pid)
                # Write this source's chunks before superseding its old parts.
                self._write_chunks(version, texts, metadatas, ids, record_ids, vectors)
                impact = self.ledger.supersede_parts(uri, current)
            if impact.count:
                self.last_superseded.append(impact)
        self._write_chunks(pending, texts, metadatas, ids, record_ids)
        report_held(self.ledger.held_documents(documents), self.on_held)
        return record_ids

    def _write_chunks(self, pending, texts, metadatas, ids, record_ids, vectors=None) -> None:
        """Write chunks and their embeddings in batches (one transaction and one model call each; none with `vectors`,
        the texts' vectors computed before)."""
        if not pending:
            return
        items = []
        for i, parent in pending:
            meta = dict(metadatas[i])
            if ids and ids[i]:
                meta["langchain_id"] = ids[i]
            items.append({"kind": "chunk", "payload": texts[i], "inputs": [parent],
                          "transform": self.chunk_transform, "meta": meta})
        chunk_ids = self.ledger.derive_many(items, restore=True)  # adding after a delete brings it back
        self.ledger.embed_many(chunk_ids, self.embedder, vectors)
        for (i, _), cid in zip(pending, chunk_ids):
            record_ids[i] = cid

    def record_answer(
        self, question: str, answer: str, docs: list[Document], transform: str, asked_by: str = "user",
        destination: str | None = None, grounding=None,
    ) -> str:
        """Record an answer generated from retrieved `docs`, so later retractions can find it.

        Answers are events: each call creates its own record, even for identical text, so a
        retraction can report every time an affected answer was given.
        """
        inputs = [d.metadata["receipt_id"] for d in docs if "receipt_id" in d.metadata]
        if not inputs:
            raise ValueError("docs carry no receipt_id; pass documents returned by this store")
        return self.ledger.record_answer(question, answer, inputs, transform, asked_by, destination=destination,
                                         grounding=grounding)

    # ------------------------------------------------------------------- read

    @staticmethod
    def _to_document(hit: Hit) -> Document:
        metadata = {**hit.meta, **receipt_meta(hit.record_id, hit.kind, hit.labels)}
        return Document(page_content=hit.payload, metadata=metadata, id=hit.record_id)

    def similarity_search_with_score(
        self, query: str, k: int = 4, policy: Policy | None = None, mode: str = "vector", **kwargs: Any
    ) -> list[tuple[Document, float]]:
        """Returns (document, cosine distance) pairs; lower distance is more similar. `mode="hybrid"`
        adds keyword matching (e.g. `as_retriever(search_kwargs={"mode": "hybrid"})`)."""
        hits = self.ledger.search(query, self.embedder, policy or self.policy, k=k, mode=mode)
        return [(self._to_document(h), h.distance) for h in hits]

    def similarity_search(self, query: str, k: int = 4, policy: Policy | None = None, **kwargs: Any) -> list[Document]:
        return [doc for doc, _ in self.similarity_search_with_score(query, k, policy, **kwargs)]  # passes mode on

    def _select_relevance_score_fn(self) -> Callable[[float], float]:
        return lambda distance: 1.0 - distance

    # -------------------------------------------------------------- lifecycle

    def delete(self, ids: list[str] | None = None, **kwargs: Any) -> bool | None:
        """Retract the given records and everything derived from them (nothing is physically deleted)."""
        if not ids:
            return None
        self.ledger.retract_ids(ids, kwargs.get("reason", "deleted via LangChain"))
        return True

    def retract(self, uri: str, reason: str, dry_run: bool = False) -> Impact:
        """Retract a source and everything derived from it."""
        return self.ledger.retract(uri, reason, dry_run=dry_run)

    @classmethod
    def from_texts(
        cls,
        texts: list[str],
        embedding: Embeddings,
        metadatas: list[dict] | None = None,
        *,
        ids: list[str] | None = None,
        **kwargs: Any,
    ) -> "ReceiptVectorStore":
        store = cls(embedding, **kwargs)
        store.add_texts(texts, metadatas, ids=ids)
        return store


class RemoteReceiptVectorStore(VectorStore):
    """`ReceiptVectorStore` over the HTTP API, for apps using a shared ReceiptDB deployment.

        from receiptdb.client import ReceiptClient
        store = RemoteReceiptVectorStore(embeddings, ReceiptClient("https://receiptdb.internal", api_key=KEY),
                                         source_labels={...})

    Embeddings are computed in the app; chunks, vectors, search and lifecycle go through the API,
    so scoped tenant keys and SSO policies apply. `replace_sources=True` versions whole sources.
    """

    def __init__(self, embedding: Embeddings, client, *, embedding_model: str | None = None,
                 source_labels: dict[str, dict] | Callable[[str, dict], dict] | None = None,
                 chunk_transform: str = "langchain:split@1", policy: dict | None = None, on_held: str = "warn"):
        self.on_held = check_on_held(on_held)  # as the local store's: the server screens, its answer says what it held
        self._embedding = embedding
        self.client = client
        self.model = embedding_model or _model_name(embedding)
        self._source_labels = source_labels or {}
        self.chunk_transform = chunk_transform
        self.policy = policy
        self.last_superseded: list[dict] = []

    @property
    def embeddings(self) -> Embeddings:
        return self._embedding

    def _labels_for(self, uri: str, metadata: dict) -> dict:
        return self._source_labels(uri, metadata) if callable(self._source_labels) else self._source_labels.get(uri, {})

    def add_texts(self, texts: Iterable[str], metadatas: list[dict] | None = None, *, ids: list[str] | None = None,
                  replace_sources: bool = False, **kwargs: Any) -> list[str]:
        texts = list(texts)
        metadatas = metadatas or [{} for _ in texts]
        by_source: dict[str, list[int]] = defaultdict(list)
        for i, metadata in enumerate(metadatas):
            if not metadata.get(SOURCE_KEY):
                raise ValueError(f"text {i} has no metadata[{SOURCE_KEY!r}]; ReceiptDB needs to know where each chunk came from")
            by_source[metadata[SOURCE_KEY]].append(i)
        record_ids: list[str | None] = [None] * len(texts)
        self.last_superseded = []
        held: list[dict] = []
        results = self.client.put_sources([  # one request, one transaction (M4-08)
            {"uri": uri, "labels": self._labels_for(uri, metadatas[idxs[0]]),
             "text": f"ref:{uri}@{hashlib.sha256(chr(0).join(texts[i] for i in idxs).encode()).hexdigest()}"
             if replace_sources else None} for uri, idxs in by_source.items()])
        sources = _remote_sources(list(by_source), results)
        left_out([ids[i] if ids and ids[i] else f"#{i}" for uri, idxs in by_source.items() if uri not in sources
                  for i in idxs], "text")  # an erased or retracted source's: None at their positions (BZ-11)
        for uri, idxs in by_source.items():
            if uri not in sources:
                continue
            src = sources[uri]
            written = self.client.derive_batch([
                {"kind": "chunk", "payload": texts[i], "inputs": [src], "transform": self.chunk_transform,
                 "meta": {**metadatas[i], **({"langchain_id": ids[i]} if ids and ids[i] else {})}} for i in idxs],
                restore=True)  # adding after a delete brings it back
            chunk_ids, held = written["ids"], held + written.get("held", [])
            vectors = self._embedding.embed_documents([texts[i] for i in idxs])
            self.client.put_embeddings(self.model, list(zip(chunk_ids, vectors)))
            for i, cid in zip(idxs, chunk_ids):
                record_ids[i] = cid
            if replace_sources:  # server-side: reaches versions this key can't read, and links them to `src`
                impact = self.client.supersede(uri=uri, current=src, reason=f"superseded by a newer version of {uri}")
                if impact["count"]:
                    self.last_superseded.append(impact)
        report_held(held, self.on_held)
        return record_ids

    def similarity_search_with_score(self, query: str, k: int = 4, policy: dict | None = None, mode: str = "vector",
                                     **kwargs: Any) -> list[tuple[Document, float]]:
        hits = self.client.search(self._embedding.embed_query(query), self.model, k=k, policy=policy or self.policy,
                                  query=query, mode=mode)
        out = []
        for h in hits:
            lab = h["labels"]
            md = {**(h.get("meta") or {}), "receipt_id": h["id"], "kind": h["kind"], "trust": lab["trust"],
                  "license": lab["license"], "ai_generated": lab["ai_generated"], "pii": lab["pii"],
                  "unknown_provenance": lab["unknown_provenance"],
                  "origins": lab["origins"], "readers": lab.get("readers", [])}
            out.append((Document(page_content=h["payload"], metadata=md, id=h["id"]), h["distance"]))
        return out

    def similarity_search(self, query: str, k: int = 4, policy: dict | None = None, **kwargs: Any) -> list[Document]:
        return [d for d, _ in self.similarity_search_with_score(query, k, policy, **kwargs)]

    def _select_relevance_score_fn(self) -> Callable[[float], float]:
        return lambda distance: 1.0 - distance

    def record_answer(self, question: str, answer: str, docs: list[Document], transform: str,
                      asked_by: str = "user", destination: str | None = None) -> str:
        inputs = [d.metadata["receipt_id"] for d in docs if "receipt_id" in d.metadata]
        if not inputs:
            raise ValueError("docs carry no receipt_id; pass documents returned by this store")
        return self.client.record_answer(question, answer, inputs, transform, asked_by, destination=destination)

    def delete(self, ids: list[str] | None = None, **kwargs: Any) -> bool | None:
        if not ids:
            return None
        self.client.retract(ids=ids, reason=kwargs.get("reason", "deleted via LangChain"))
        return True

    def retract(self, uri: str, reason: str, dry_run: bool = False) -> dict:
        return self.client.retract(uri=uri, reason=reason, dry_run=dry_run)

    @classmethod
    def from_texts(cls, texts: list[str], embedding: Embeddings, metadatas: list[dict] | None = None, *,
                   ids: list[str] | None = None, **kwargs: Any) -> "RemoteReceiptVectorStore":
        store = cls(embedding, **kwargs)
        store.add_texts(texts, metadatas, ids=ids)
        return store

