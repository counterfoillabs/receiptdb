"""Haystack `DocumentStore` and retrievers backed by ReceiptDB (roadmap M4-19).

Stability tier: **beta** (ADR-0013, docs/stability.md).

    store = ReceiptDocumentStore(embedding_model="BAAI/bge-small-en-v1.5", default_source="wiki://handbook",
                                 source_labels={"wiki://handbook": {"trust": "verified", "license": "internal"}})
    store.write_documents(embedded_documents)                      # a document's source: meta["source"], else the default
    retriever = ReceiptEmbeddingRetriever(store, top_k=4, policy=Policy(commercial_use=True))
    retriever.run(query_embedding=vector)                          # documents carry their receipt and labels in meta
    store.delete_documents([doc.id])                               # a retraction, with its cascade

A store is a view of the ledger's active chunks: what any adapter wrote is there, and what a retraction or a
supersession withdrew is not. A document's ID is part of its identity: each version of an ID is a `part` record of its
source (`haystack:id@1`), the document's text a chunk of that part and its embedding an embedding of the chunk, so
the lineage reads source, document, text, and two IDs with one text are two documents. The ID is also kept in the
chunk's metadata (`haystack_id`) and returned as `Document.id`; `meta["receipt_id"]` is the record's. Vectors are kept,
not returned.

Requires `pip install haystack-ai` (tested with 3.3).
"""

import dataclasses
from collections.abc import Callable
from datetime import datetime
from typing import Any

from haystack import Document, component, default_from_dict, default_to_dict
from haystack.document_stores.errors import DuplicateDocumentError
from haystack.document_stores.types import DuplicatePolicy, FilterPolicy, apply_filter_policy
from haystack.errors import FilterError
from haystack.utils.filters import document_matches_filter

from ..ledger import Hit, Ledger, NotFoundError, Policy, ReceiptError, attach_extensions, record_id
from ..ledger import _labels as _row_labels
from ._sources import (RECEIPT_KEYS, _sources, check_on_held, left_out, lock_handles, opened, receipt_meta, report_held,
                       unopened_out, version_digest)

SOURCE_KEYS = ("source", "file_path", "url")  # metadata keys that identify where a document came from
ID_KEY = "haystack_id"  # in the chunk's and its part's metadata: Haystack's ID for it
PART_TRANSFORM = "haystack:id@1"  # a document ID's version: a part of its source, the parent of its chunk
HANDLE_LOCK = "receiptdb:handle"  # the advisory lock's space for a document ID's writes (BY-3)
_PAGE = 500
_OVERFETCH = 10  # a filtered search looks at this many times `top_k` candidates ...
_OVERFETCH_MAX = 200  # ... and at most this many


def _validate_filters(filters: dict[str, Any] | None) -> None:
    """As Haystack's own stores: a filter with neither an operator nor conditions is a syntax error, and the rest
    is checked by matching against a probe document (a malformed condition raises `FilterError`, even over an
    empty store)."""
    if not filters:
        return
    if "operator" not in filters and "conditions" not in filters and "field" not in filters:
        raise ValueError("Invalid filter syntax. See https://docs.haystack.deepset.ai/docs/metadata-filtering for details.")
    try:
        document_matches_filter(filters, Document(content=""))
    except FilterError:
        raise
    except Exception:  # a comparison the probe's empty metadata can't make; real documents decide
        pass


def _policy_to_dict(policy: Policy | None) -> dict | None:
    """The policy's non-default fields, JSON-safe (a pipeline's YAML)."""
    if policy is None:
        return None
    default = Policy()
    out = {}
    for f in dataclasses.fields(policy):
        value = getattr(policy, f.name)
        if value != getattr(default, f.name):
            out[f.name] = value.isoformat() if isinstance(value, datetime) else list(value) if isinstance(value, tuple) else value
    return out


def _policy_from_dict(data: dict | None) -> Policy | None:
    if data is None:
        return None
    data = dict(data)
    if data.get("as_of"):
        data["as_of"] = datetime.fromisoformat(data["as_of"])
    for key in ("kinds", "principals"):
        if data.get(key) is not None:
            data[key] = tuple(data[key])
    return Policy(**data)


class ReceiptDocumentStore:
    """A Haystack `DocumentStore` over a `Ledger`."""

    def __init__(
        self,
        ledger: Ledger | None = None,
        *,
        embedding_model: str | None = None,
        default_source: str | None = None,
        source_labels: dict[str, dict] | Callable[[str, dict], dict] | None = None,
        chunk_transform: str = "haystack:document@1",
        policy: Policy | None = None,
        dsn: str | None = None,
        schema: str = "receipt",
        on_held: str = "warn",
    ):
        """
        Args:
            ledger: an existing `Ledger`; otherwise one is opened from `dsn` / $RECEIPTDB_DSN, in `schema`.
            embedding_model: the model that produced the documents' embeddings, recorded in each receipt.
                Required when a document with an embedding is written.
            default_source: the source URI of a document that names none in `meta`.
            source_labels: labels per source URI, as a dict or a `(uri, meta) -> labels` function. Unlabelled
                sources get the most restrictive defaults (untrusted, restricted).
            chunk_transform: the transform recorded for documents (version it when your chunking changes).
            policy: the read policy of `count_documents`, `filter_documents` and retrieval; a retriever's own
                `policy` replaces it for that retriever.
            on_held: what a write does with a document an ingestion scanner holds (the ledger's scanners screen each
                document's text as it is written): `warn` (a log line naming its ID and the reason; the write counts
                it, and the store shows it as absent until it is released) or `raise` (`HeldDocumentError` once the
                write has committed, naming them).
        """
        self.on_held = check_on_held(on_held)
        self.ledger = ledger or attach_extensions(Ledger.connect(dsn, schema))
        self.ledger.init_schema()
        self.embedding_model = embedding_model
        self.default_source = default_source
        self.source_labels = source_labels or {}
        self.chunk_transform = chunk_transform
        self.policy = policy

    # ---------------------------------------------------------- serialisation

    def to_dict(self) -> dict[str, Any]:
        """The store's settings. The DSN is never included: `from_dict` connects from `RECEIPTDB_DSN`."""
        if callable(self.source_labels):
            raise ValueError("a source_labels function can't be serialised; pass a dict, or build the store in code")
        return default_to_dict(self, embedding_model=self.embedding_model, default_source=self.default_source,
                               source_labels=self.source_labels, chunk_transform=self.chunk_transform,
                               policy=_policy_to_dict(self.policy), schema=self.ledger.schema(), on_held=self.on_held)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ReceiptDocumentStore":
        params = data.setdefault("init_parameters", {})
        params["policy"] = _policy_from_dict(params.get("policy"))
        return default_from_dict(cls, data)

    # ------------------------------------------------------------------ write

    def _source_of(self, doc: Document, i: int) -> str:
        for key in SOURCE_KEYS:
            if doc.meta.get(key):
                return str(doc.meta[key])
        if self.default_source:
            return self.default_source
        raise ValueError(f"document {i} ({doc.id[:12]}) names no source in meta {list(SOURCE_KEYS)} and the store has no "
                         "default_source; ReceiptDB needs to know where each document came from")

    def _labels_for(self, uri: str, meta: dict) -> dict:
        return self.source_labels(uri, meta) if callable(self.source_labels) else self.source_labels.get(uri, {})

    def _active(self, kind: str, haystack_ids: list[str]) -> dict[str, list[dict]]:
        """The active records of `kind` (chunks or parts) under these Haystack IDs, in one unordered lookup."""
        out: dict[str, list[dict]] = {}
        if haystack_ids:
            for row in self.ledger.list_readable(kind, None, meta_any=[{ID_KEY: h} for h in dict.fromkeys(haystack_ids)],
                                                 limit=None, order=False):
                out.setdefault(row["meta"][ID_KEY], []).append(row)
        return out

    def _existing(self, haystack_ids: list[str]) -> dict[str, dict]:
        """The active document under each of these Haystack IDs that has one."""
        return {h: rows[0] for h, rows in self._active("chunk", haystack_ids).items()}

    def write_documents(self, documents: list[Document], policy: DuplicatePolicy = DuplicatePolicy.NONE) -> int:
        """Write documents; returns how many were written (`SKIP` doesn't count the ones it skipped, nor does any
        policy count a document whose source was erased or retracted: it is left out, with a warning naming its ID,
        and the others are written, as `receipt import` skips a withdrawn source).

        A document is identified by its ID: each ID is a `part` record of its source, the document's text a chunk of
        that part, so two IDs with one text are two documents. `NONE` is `FAIL`, as Haystack's own in-memory store has
        it. `FAIL` checks the whole batch before writing any of it. `OVERWRITE` of an existing ID with a change to its
        text, metadata or embedding supersedes the old version and everything derived from it (answers included) and
        writes the new; with none it is a no-op (a document without an embedding keeps the stored vector: the store
        doesn't return vectors, so one read and written back carries none). The write is one transaction, holding a
        lock on each of its IDs: two writes of one ID at once write their versions one after the other. Each
        document's text is screened by the ledger's scanners as it is written: one they hold is written and kept for
        review, absent from the store until released (`on_held`).
        """
        if not isinstance(documents, list) or any(not isinstance(d, Document) for d in documents):
            raise ValueError("Please provide a list of Documents.")
        if policy == DuplicatePolicy.NONE:
            policy = DuplicatePolicy.FAIL
        uris = []
        for i, doc in enumerate(documents):
            if doc.content is None:
                raise ValueError(f"document {i} ({doc.id[:12]}) has no text content; ReceiptDB stores text")
            uris.append(self._source_of(doc, i))
        with self.ledger.conn.transaction():  # sources, versions, chunks, vectors and the supersession: all or nothing
            # Each ID's lock first, then its current version read under it, so two writers of one ID write their
            # versions one after the other and each supersedes the version before its own (BY-3).
            lock_handles(self.ledger, HANDLE_LOCK, [f"haystack:{doc.id}" for doc in documents])
            written, held, out = self._write(documents, uris, policy)
        left_out(out, "document")
        report_held(held, self.on_held, ID_KEY)  # after the commit
        return written

    def _write(self, documents: list[Document], uris: list[str], policy: DuplicatePolicy) -> tuple[int, list[dict], list[str]]:
        """`write_documents`' work, in its transaction under the IDs' locks: how many it wrote, the held documents and
        the IDs it left out because their source was erased or retracted (BZ-11)."""
        existing = self._existing([doc.id for doc in documents])  # one lookup for the batch (review BV-3)
        plan: dict[str, tuple[Document, str]] = {}  # haystack id -> (doc, source)
        skipped = 0
        for doc, uri in zip(documents, uris):
            if doc.id in plan or doc.id in existing:
                if policy == DuplicatePolicy.FAIL:
                    raise DuplicateDocumentError(f"ID '{doc.id}' already exists.")
                if policy == DuplicatePolicy.SKIP:
                    skipped += 1
                    continue
            plan[doc.id] = (doc, uri)  # OVERWRITE: the last of two with one ID wins
        parts = self._active("part", list(plan))  # each ID's current version: superseded by a new one
        writing = []
        for doc, uri in plan.values():
            meta = {k: v for k, v in doc.meta.items() if k not in RECEIPT_KEYS}  # what the store adds isn't the caller's
            version = version_digest(doc.content, meta, doc.embedding)
            old = existing.get(doc.id)
            if old is not None and old["payload"] == doc.content and list(old["origins"]) == [uri] \
                    and {k: v for k, v in old["meta"].items() if k != ID_KEY} == meta \
                    and (doc.embedding is None or f"{doc.id}@{version}" in {p["payload"] for p in parts.get(doc.id, [])}):
                continue  # unchanged: nothing to write
            writing.append((doc, uri, meta, version))
        if not writing:
            return len(documents) - skipped, [], []
        embedded = [doc for doc, *_ in writing if doc.embedding is not None]
        if embedded and not self.embedding_model:
            raise ValueError("documents carry embeddings: pass embedding_model=... (receipts record which model produced "
                             "each vector)")
        if len({len(d.embedding) for d in embedded}) > 1:
            first = len(embedded[0].embedding)
            odd = next(d for d in embedded if len(d.embedding) != first)
            raise ValueError(f"document {odd.id[:12]}'s embedding has {len(odd.embedding)} dimensions where document "
                             f"{embedded[0].id[:12]}'s has {first}: one model's vectors have one dimension; nothing was written")
        by_uri: dict[str, dict] = {}
        for _, uri, meta, _ in writing:
            by_uri.setdefault(uri, {"uri": uri, "labels": self._labels_for(uri, meta)})
        sources = _sources(list(by_uri), self.ledger.put_sources(list(by_uri.values())))
        out = [doc.id for doc, uri, *_ in writing if uri not in sources]  # an erased or retracted source's: left out
        writing = [w for w in writing if w[1] in sources]
        if not writing:
            return len(documents) - skipped - len(out), [], out
        items, fresh, pids = [], set(), []
        for doc, uri, meta, version in writing:
            part = {"kind": "part", "payload": f"{doc.id}@{version}", "inputs": [sources[uri]],
                    "transform": PART_TRANSFORM, "meta": {ID_KEY: doc.id}}
            pid = record_id("part", part["payload"], part["inputs"], PART_TRANSFORM, None)
            pids.append(pid)
            cid = record_id("chunk", doc.content, [pid], self.chunk_transform, None)
            items += [part, {"kind": "chunk", "payload": doc.content, "inputs": [pid], "transform": self.chunk_transform,
                             "meta": {**meta, ID_KEY: doc.id}}]
            if doc.embedding is not None:  # what `put_embedding` derives, in the same batch
                items.append({"kind": "embedding", "payload": "", "inputs": [cid],
                              "transform": f"embed:{self.embedding_model}", "embedding": list(doc.embedding),
                              "embedding_model": self.embedding_model, "meta": {"supplied": True}})
            fresh |= {pid, cid}
        try:
            self.ledger.derive_many(items, restore=True)  # writing one back after a delete restores it
        except ReceiptError as e:
            if "dimension" not in str(e):
                raise
            raise ValueError(f"document {embedded[0].id[:12]} and the batch's other embeddings: {e}; nothing was "
                             "written") from e
        old = [r["id"] for doc, *_ in writing for r in (*parts.get(doc.id, ()), *([existing[doc.id]] if doc.id in existing else ()))
               if r["id"] not in fresh]
        if old:  # after the new versions exist, in the same transaction: two versions are never active together
            self.ledger.supersede_ids(sorted(set(old)), "overwritten by a newer document with the same ID")
        return len(documents) - skipped - len(out), self.ledger.held_documents(pids), out

    def delete_documents(self, document_ids: list[str]) -> None:
        """Retract documents (by their Haystack ID or their receipt ID) and everything derived from them. An unknown
        ID is ignored, as Haystack's own stores do."""
        found = self._existing(list(document_ids))
        ids = [row["id"] for row in found.values()]
        handles = list(found)
        for doc_id in document_ids:
            if doc_id in found:
                continue
            try:
                row = self.ledger.get(doc_id, exact=True)
            except NotFoundError:
                continue
            if row["kind"] != "chunk" or row["status"] != "active":
                continue
            ids.append(row["id"])
            if ID_KEY in row["meta"]:
                handles.append(row["meta"][ID_KEY])
        ids += [p["id"] for rows in self._active("part", handles).values() for p in rows]  # the version, with its chunk
        if ids:
            self.ledger.retract_ids(sorted(set(ids)), "deleted via Haystack")

    # ------------------------------------------------------------------- read

    def _document(self, row: dict, score: float | None = None) -> Document:
        meta = {k: v for k, v in row["meta"].items() if k != ID_KEY}
        meta.update(receipt_meta(row["id"], row["kind"], _row_labels(row)))
        return Document(id=row["meta"].get(ID_KEY, row["id"]), content=row["payload"], meta=meta, score=score)

    def _hit_document(self, hit: Hit) -> Document:
        meta = {k: v for k, v in hit.meta.items() if k != ID_KEY}
        meta.update(receipt_meta(hit.record_id, hit.kind, hit.labels))
        return Document(id=hit.meta.get(ID_KEY, hit.record_id), content=hit.payload, meta=meta, score=1.0 - hit.distance)

    def count_documents(self) -> int:
        """The active documents the store's policy lets the caller read."""
        return self.ledger.list_readable("chunk", self.policy, count=True)

    def filter_documents(self, filters: dict[str, Any] | None = None) -> list[Document]:
        """The documents that match `filters` (Haystack's metadata filters), as `Document`s without embeddings, newest
        first. The filter is evaluated here over what the policy lets the caller read: it is not pushed to the
        database, so on a large ledger narrow with a retriever or `meta` instead."""
        _validate_filters(filters)
        out: list[Document] = []
        after, unopened = None, 0
        while True:
            rows = self.ledger.list_readable("chunk", self.policy, limit=_PAGE, after=after)
            kept, n = opened(rows)  # content that can't be opened now is no document (M5-56)
            unopened += n
            for row in kept:
                doc = self._document(row)
                if not filters or document_matches_filter(filters, doc):
                    out.append(doc)
            if len(rows) < _PAGE:
                unopened_out(unopened)
                return out
            after = rows[-1]["id"]

    def search(self, *, vector: list[float], text: str | None, mode: str, top_k: int,
               filters: dict[str, Any] | None = None, policy: Policy | None = None) -> list[Document]:
        """What the retrievers call. A filter is applied after the search, over `10 * top_k` candidates (at most 200,
        and never fewer than `top_k`), so a selective filter can return fewer than `top_k` documents."""
        _validate_filters(filters)
        if top_k <= 0:
            return []
        if vector is None:
            raise ValueError("a search needs the query's embedding: every hit carries its true vector distance, keyword "
                             "hits included")
        if not self.embedding_model:
            raise ValueError("searching needs the store's embedding_model=...")
        depth = max(top_k, min(top_k * _OVERFETCH, _OVERFETCH_MAX)) if filters else top_k
        policy = policy or self.policy
        if mode == "vector":
            hits = self.ledger.search_vector(vector, self.embedding_model, policy, depth)
        else:
            hits = self.ledger.search_hybrid(text, vector, self.embedding_model, policy, depth, mode=mode)
        docs = [self._hit_document(h) for h in hits]
        if filters:
            docs = [d for d in docs if document_matches_filter(filters, d)]
        return docs[:top_k]

    # ---------------------------------------------------------------- answers

    def record_answer(self, question: str, answer: str, docs: list[Document], transform: str, asked_by: str = "user",
                      destination: str | None = None, grounding=None) -> str:
        """Record an answer generated from retrieved `docs`, so a later retraction finds it (one record per call)."""
        inputs = [d.meta["receipt_id"] for d in docs if "receipt_id" in d.meta]
        if not inputs:
            raise ValueError("docs carry no receipt_id; pass documents returned by this store")
        return self.ledger.record_answer(question, answer, inputs, transform, asked_by, destination=destination,
                                         grounding=grounding)

    def retract(self, uri: str, reason: str, dry_run: bool = False):
        """Retract a source and everything derived from it."""
        return self.ledger.retract(uri, reason, dry_run=dry_run)


@component
class ReceiptEmbeddingRetriever:
    """Retrieves the documents nearest a query embedding, under the store's policy (or this retriever's)."""

    def __init__(self, document_store: ReceiptDocumentStore, filters: dict[str, Any] | None = None, top_k: int = 10,
                 filter_policy: FilterPolicy = FilterPolicy.REPLACE, policy: Policy | None = None):
        if not isinstance(document_store, ReceiptDocumentStore):
            raise TypeError("document_store must be a ReceiptDocumentStore")
        if top_k <= 0:
            raise ValueError(f"top_k must be greater than 0, but got {top_k}")
        self.document_store = document_store
        self.filters = filters
        self.top_k = top_k
        self.filter_policy = filter_policy
        self.policy = policy

    def to_dict(self) -> dict[str, Any]:
        return default_to_dict(self, document_store=self.document_store, filters=self.filters, top_k=self.top_k,
                               filter_policy=self.filter_policy.value, policy=_policy_to_dict(self.policy))

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ReceiptEmbeddingRetriever":
        return _retriever_from_dict(cls, data)

    @component.output_types(documents=list[Document])
    def run(self, query_embedding: list[float], filters: dict[str, Any] | None = None, top_k: int | None = None,
            policy: Policy | None = None) -> dict[str, list[Document]]:
        filters = apply_filter_policy(self.filter_policy, self.filters, filters)
        top_k = self.top_k if top_k is None else top_k
        if top_k < 0:
            raise ValueError(f"top_k must be greater than or equal to 0, but got {top_k}")
        return {"documents": self.document_store.search(vector=query_embedding, text=None, mode="vector", top_k=top_k,
                                                        filters=filters, policy=policy or self.policy)}


@component
class ReceiptHybridRetriever:
    """Retrieves by keyword (`mode="keyword"`) or by keyword and meaning together (`mode="hybrid"`, merged by
    reciprocal rank fusion), or by meaning (`mode="vector"`), under the same policy. Exact terms (clause numbers,
    names, codes) are where keyword search earns its place. Every mode needs the query's embedding: each hit carries
    its true vector distance, keyword hits included."""

    def __init__(self, document_store: ReceiptDocumentStore, filters: dict[str, Any] | None = None, top_k: int = 10,
                 mode: str = "hybrid", filter_policy: FilterPolicy = FilterPolicy.REPLACE, policy: Policy | None = None):
        if not isinstance(document_store, ReceiptDocumentStore):
            raise TypeError("document_store must be a ReceiptDocumentStore")
        if top_k <= 0:
            raise ValueError(f"top_k must be greater than 0, but got {top_k}")
        if mode not in ("vector", "keyword", "hybrid"):
            raise ValueError(f"mode must be vector, keyword or hybrid, not {mode!r}")
        self.document_store = document_store
        self.filters = filters
        self.top_k = top_k
        self.mode = mode
        self.filter_policy = filter_policy
        self.policy = policy

    def to_dict(self) -> dict[str, Any]:
        return default_to_dict(self, document_store=self.document_store, filters=self.filters, top_k=self.top_k,
                               mode=self.mode, filter_policy=self.filter_policy.value, policy=_policy_to_dict(self.policy))

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ReceiptHybridRetriever":
        return _retriever_from_dict(cls, data)

    @component.output_types(documents=list[Document])
    def run(self, query: str, query_embedding: list[float], filters: dict[str, Any] | None = None,
            top_k: int | None = None, policy: Policy | None = None) -> dict[str, list[Document]]:
        filters = apply_filter_policy(self.filter_policy, self.filters, filters)
        top_k = self.top_k if top_k is None else top_k
        if top_k < 0:
            raise ValueError(f"top_k must be greater than or equal to 0, but got {top_k}")
        return {"documents": self.document_store.search(vector=query_embedding, text=query, mode=self.mode, top_k=top_k,
                                                        filters=filters, policy=policy or self.policy)}


def _retriever_from_dict(cls, data: dict[str, Any]):
    params = data.setdefault("init_parameters", {})
    if "filter_policy" in params:
        params["filter_policy"] = FilterPolicy.from_str(params["filter_policy"])
    params["policy"] = _policy_from_dict(params.get("policy"))
    store = params.get("document_store")
    if isinstance(store, dict):  # Haystack hands a store's dict over for the component to rebuild
        params["document_store"] = ReceiptDocumentStore.from_dict(store)
    return default_from_dict(cls, data)
