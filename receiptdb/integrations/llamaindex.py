"""LlamaIndex vector store backed by ReceiptDB.

Stability tier: **stable** (ADR-0013, docs/stability.md).

    store = ReceiptVectorStore(embedding_model="BAAI/bge-small-en-v1.5", source_labels={...})
    index = VectorStoreIndex.from_documents(docs, storage_context=StorageContext.from_defaults(vector_store=store))
    retriever = index.as_retriever(vector_store_kwargs={"policy": Policy(commercial_use=True)})
    index.refresh_ref_docs(updated_docs)      # changed documents supersede their old version

Each node's parent document (its ref_doc_id and content hash) becomes a versioned part under a
stable source record, so a document update or delete cascades to everything derived from the
old version, answers included.

Requires `pip install llama-index-core`.
"""

import sys
from collections import defaultdict
from collections.abc import Callable, Sequence
from typing import Any

from llama_index.core.schema import BaseNode, MetadataMode, NodeRelationship, NodeWithScore, RelatedNodeInfo, TextNode
from llama_index.core.vector_stores.types import (BasePydanticVectorStore, VectorStoreQuery, VectorStoreQueryMode,
                                                  VectorStoreQueryResult)
from pydantic import PrivateAttr

from ..ledger import Hit, Impact, Ledger, Policy, SupersededSourceError, attach_extensions
from ._sources import _remote_sources, _sources, check_on_held, left_out, lock_handles, report_held

SOURCE_KEYS = ("source", "file_path", "url")  # metadata keys that identify where a document came from
RECEIPT_KEYS = ["receipt_id", "trust", "license", "ai_generated", "pii", "unknown_provenance", "origins", "readers"]
_INTERNAL_META = ("ref_doc_id", "node_id")
URI_LOCK = "receiptdb:uri"  # a source's lock: the one `put_sources` and a supersession take (BY-3)
# LlamaIndex's query modes → ReceiptDB's: as_retriever(vector_store_query_mode="hybrid").
_MODES = {VectorStoreQueryMode.HYBRID: "hybrid", VectorStoreQueryMode.TEXT_SEARCH: "keyword"}


def _in_update() -> bool:
    """True when called from LlamaIndex's update_ref_doc (used by refresh_ref_docs), which deletes a
    document and then inserts its new version: the delete should become a supersession, not a retraction."""
    frame = sys._getframe(2)
    for _ in range(12):
        if frame is None:
            return False
        if frame.f_code.co_name in ("update_ref_doc", "aupdate_ref_doc") and \
                frame.f_globals.get("__name__", "").startswith("llama_index"):
            return True
        frame = frame.f_back
    return False


def _mode(query: VectorStoreQuery) -> str:
    mode = _MODES.get(query.mode, "vector")
    if mode != "vector" and not query.query_str:
        raise ValueError(f"{query.mode} search needs the query text")
    return mode


class ReceiptVectorStore(BasePydanticVectorStore):
    stores_text: bool = True
    is_embedding_query: bool = True
    embedding_model: str
    chunk_transform: str = "llamaindex:node@1"

    _ledger: Ledger = PrivateAttr()
    _source_labels: Any = PrivateAttr()
    _source_key: str | None = PrivateAttr()
    _policy: Policy | None = PrivateAttr()
    _last_impacts: list[Impact] = PrivateAttr(default_factory=list)
    _pending: dict[str, str] = PrivateAttr(default_factory=dict)  # documents being replaced: ref_doc_id -> reason
    _on_held: str = PrivateAttr(default="warn")

    def __init__(
        self,
        embedding_model: str | None = None,
        ledger: Ledger | None = None,
        *,
        source_labels: dict[str, dict] | Callable[[str, dict], dict] | None = None,
        source_key: str | None = None,
        policy: Policy | None = None,
        dsn: str | None = None,
        schema: str = "receipt",
        on_held: str = "warn",
        **kwargs: Any,
    ):
        """
        Args:
            embedding_model: model identity recorded in receipts; defaults to `Settings.embed_model`'s name.
            ledger: an existing `Ledger`; otherwise one is opened from `dsn` / $RECEIPTDB_DSN.
            source_labels: labels per source URI, as a dict or a `(uri, metadata) -> labels` function.
                Unlabelled sources get the most restrictive defaults (untrusted, restricted).
            source_key: metadata key holding the source URI; by default the first of
                "source", "file_path", "url" present, falling back to the node's ref_doc_id.
            policy: default read policy; override per query with `vector_store_kwargs={"policy": ...}`.
            on_held: what `add` does with a document an ingestion scanner holds (the ledger's scanners screen a
                document's nodes as they are written, together): `warn` (a log line naming it and the reason; its
                nodes are absent from queries until released) or `raise` (`HeldDocumentError` once the nodes are
                written, naming them).
        """
        check_on_held(on_held)
        if embedding_model is None:
            from llama_index.core import Settings

            embedding_model = getattr(Settings.embed_model, "model_name", None)
            if not embedding_model:
                raise ValueError("pass embedding_model=...; receipts record which model produced each vector")
        super().__init__(embedding_model=embedding_model, **kwargs)
        self._on_held = on_held
        self._ledger = ledger or attach_extensions(Ledger.connect(dsn, schema))
        self._ledger.init_schema()
        self._source_labels = source_labels or {}
        self._source_key = source_key
        self._policy = policy
        self._last_impacts = []

    @property
    def client(self) -> Ledger:
        return self._ledger

    @property
    def ledger(self) -> Ledger:
        return self._ledger

    def take_impacts(self) -> list[Impact]:
        """Return and clear the supersessions and retractions recorded since the last call.

        Impacts accumulate across calls because LlamaIndex updates are a `delete` followed by an `add`
        (e.g. `refresh_ref_docs`), and the interesting impact comes from the delete.
        """
        self._flush()
        impacts, self._last_impacts = self._last_impacts, []
        return impacts

    # ------------------------------------------------------------------ write

    def _uri(self, node: BaseNode) -> str:
        keys = (self._source_key,) if self._source_key else SOURCE_KEYS
        for key in keys:
            if node.metadata.get(key):
                return str(node.metadata[key])
        if node.ref_doc_id:
            return node.ref_doc_id
        raise ValueError(f"node {node.node_id} has no source; set metadata[{keys[0]!r}] or a ref_doc_id")

    def _labels_for(self, uri: str, metadata: dict) -> dict:
        if callable(self._source_labels):
            return self._source_labels(uri, metadata)
        return self._source_labels.get(uri, {})

    def add(self, nodes: Sequence[BaseNode], **kwargs: Any) -> list[str]:
        """Store embedded nodes. Returns ReceiptDB record IDs, which LlamaIndex uses as node IDs; `None` for a node
        whose source was erased or retracted, left out with a warning naming it while the others are written. Two adds
        of new versions of one document at once write them one after the other."""
        from ..ledger import record_id

        parts: dict[tuple[str, str, str], str] = {}
        current: dict[str, set[str]] = defaultdict(set)  # doc -> parts written in this call
        items, ids = [], []
        first: dict[str, BaseNode] = {}  # each source's first node, whose metadata its labels come from
        for node in nodes:
            first.setdefault(self._uri(node), node)
        sources = _sources(list(first), self._ledger.put_sources(  # one transaction (M4-08)
            [{"uri": uri, "labels": self._labels_for(uri, n.metadata)} for uri, n in first.items()]))
        # An erased or retracted source's nodes are left out (None at their positions), the others written (BZ-11).
        left_out([n.node_id for n in nodes if self._uri(n) not in sources], "node")
        if not sources:
            self._flush()
            return [None] * len(nodes)
        # The sources' locks, held from the new versions' parts to their supersession, so two adds of new versions of
        # one document at once write them one after the other (BY-3); one statement, in one order.
        with self._ledger.conn.transaction():
            lock_handles(self._ledger, URI_LOCK, list(sources))
            for node in nodes:
                uri = self._uri(node)
                if uri not in sources:
                    ids.append(None)
                    continue
                embedding = node.get_embedding()
                doc = node.ref_doc_id or uri
                doc_hash = node.source_node.hash if node.source_node and node.source_node.hash else ""
                key = (uri, doc, doc_hash)
                if key not in parts:
                    pid = self._ledger.derive("part", f"{doc}@{doc_hash}", [sources[uri]], "version:document@1",
                                              meta={"source": uri, "doc": doc})
                    # A version a scanner holds is this one, written again: screened again if it was held for an error.
                    if self._ledger.get(pid)["status"] not in ("active", "quarantined"):
                        raise SupersededSourceError(
                            f"document {doc} matches a {self._ledger.get(pid)['status']} version; re-adding it isn't supported yet"
                        )
                    parts[key] = pid
                    current[doc].add(pid)
                meta = {**node.metadata, "ref_doc_id": node.ref_doc_id, "node_id": node.node_id}
                text = node.get_content(metadata_mode=MetadataMode.NONE)
                chunk = record_id("chunk", text, [parts[key]], self.chunk_transform, None)
                items.append({"kind": "chunk", "payload": text, "inputs": [parts[key]],
                              "transform": self.chunk_transform, "meta": meta})
                items.append({"kind": "embedding", "payload": "", "inputs": [chunk],
                              "transform": f"embed:{self.embedding_model}", "embedding": list(embedding),
                              "embedding_model": self.embedding_model})
                ids.append(chunk)
            self._ledger.derive_many(items, restore=True)  # adding after a delete brings it back
            # A new version of a document supersedes its older versions.
            impacts = []
            for doc, pids in current.items():
                uri = next(k[0] for k in parts if k[1] == doc)
                # Each part is a whole version of the document, so the new parts replace the old ones.
                impacts.append(self._ledger.supersede_parts(uri, list(pids), doc=doc, new=list(pids),
                                                            reason=self._pending.pop(doc, None)))
        self._last_impacts += [i for i in impacts if i.count]
        self._flush()
        report_held(self._ledger.held_documents(list(parts.values())), self._on_held, "doc")
        return ids

    def _flush(self) -> None:
        """Retract documents whose deletion was the first half of an update that never inserted."""
        while self._pending:
            doc, reason = self._pending.popitem()
            impact = self._ledger.retract_parts(doc, reason)
            if impact.count:
                self._last_impacts.append(impact)

    def delete(self, ref_doc_id: str, **delete_kwargs: Any) -> None:
        """Retract a document and everything derived from it (nothing is physically deleted)."""
        reason = delete_kwargs.get("reason", "deleted or replaced via LlamaIndex")
        if _in_update():  # refresh_ref_docs / update_ref_doc: the insert that follows supersedes it
            self._pending[ref_doc_id] = delete_kwargs.get("reason", "updated via LlamaIndex")
            return
        self._flush()
        impact = self._ledger.retract_parts(ref_doc_id, reason)
        if impact.count:
            self._last_impacts.append(impact)

    def delete_nodes(self, node_ids: list[str] | None = None, filters: Any = None, **delete_kwargs: Any) -> None:
        if filters is not None:
            raise NotImplementedError("metadata filters are not supported yet")
        self._flush()
        if node_ids:
            self._ledger.retract_ids(node_ids, delete_kwargs.get("reason", "deleted via LlamaIndex"))

    def retract(self, uri: str, reason: str, dry_run: bool = False) -> Impact:
        """Retract a source and everything derived from it."""
        return self._ledger.retract(uri, reason, dry_run=dry_run)

    def record_answer(
        self,
        question: str,
        answer: str,
        source_nodes: Sequence[NodeWithScore | BaseNode],
        transform: str,
        asked_by: str = "user",
        destination: str | None = None,
        grounding=None,
    ) -> str:
        """Record an answer generated from `source_nodes` (e.g. `response.source_nodes`). `destination`:
        where they were sent (the model), recorded and flagged if their egress labels forbid it.
        `grounding`: a checker (receiptdb.grounding) run against the source passages."""
        ids = [n.node.node_id if isinstance(n, NodeWithScore) else n.node_id for n in source_nodes]
        return self._ledger.record_answer(question, answer, ids, transform, asked_by, destination=destination,
                                          grounding=grounding)

    # ------------------------------------------------------------------- read

    @staticmethod
    def _to_node(hit: Hit) -> TextNode:
        meta = {k: v for k, v in hit.meta.items() if k not in _INTERNAL_META}
        meta.update(
            receipt_id=hit.record_id, trust=hit.labels.trust_name, license=hit.labels.license,
            ai_generated=hit.labels.ai_generated, pii=hit.labels.pii, unknown_provenance=hit.labels.unknown_provenance,
            origins=list(hit.labels.origins),
            readers=[list(c) for c in hit.labels.acl],
        )
        relationships = {}
        if hit.meta.get("ref_doc_id"):
            relationships[NodeRelationship.SOURCE] = RelatedNodeInfo(node_id=hit.meta["ref_doc_id"])
        return TextNode(
            id_=hit.record_id, text=hit.payload, metadata=meta, relationships=relationships,
            # Receipt fields are for the application, not the LLM prompt or the embedding.
            excluded_llm_metadata_keys=RECEIPT_KEYS, excluded_embed_metadata_keys=RECEIPT_KEYS,
        )

    def query(self, query: VectorStoreQuery, policy: Policy | None = None, **kwargs: Any) -> VectorStoreQueryResult:
        self._flush()
        if query.filters is not None or query.doc_ids or query.node_ids:
            raise NotImplementedError("metadata, doc_id and node_id filters are not supported yet; use a Policy")
        if query.query_embedding is None:
            raise ValueError("ReceiptVectorStore needs query embeddings")
        mode = _mode(query)
        if mode == "vector":
            hits = self._ledger.search_vector(query.query_embedding, self.embedding_model, policy or self._policy,
                                              k=query.similarity_top_k)
        else:
            hits = self._ledger.search_hybrid(query.query_str, query.query_embedding, self.embedding_model,
                                              policy or self._policy, k=query.similarity_top_k, mode=mode)
        return VectorStoreQueryResult(
            nodes=[self._to_node(h) for h in hits],
            similarities=[1.0 - h.distance for h in hits],
            ids=[h.record_id for h in hits],
        )


class RemoteReceiptVectorStore(BasePydanticVectorStore):
    """`ReceiptVectorStore` over the HTTP API, for apps using a shared ReceiptDB deployment.

        from receiptdb.client import ReceiptClient
        store = RemoteReceiptVectorStore(ReceiptClient("https://receiptdb.internal", api_key=KEY),
                                         embedding_model="BAAI/bge-small-en-v1.5", source_labels={...})

    Same document versioning as the local store: each document version is a part under its source,
    and a new version supersedes the old one's chunks and answers. Embeddings are computed by
    LlamaIndex in the app. Adding needs a key with the `write` scope; updates and deletes cascade,
    so they need `admin`. Policies are dicts, as in the HTTP API (e.g. {"commercial_use": True}).
    """

    stores_text: bool = True
    is_embedding_query: bool = True
    embedding_model: str
    chunk_transform: str = "llamaindex:node@1"

    _client: Any = PrivateAttr()
    _source_labels: Any = PrivateAttr()
    _source_key: str | None = PrivateAttr()
    _policy: dict | None = PrivateAttr()
    _last_impacts: list[dict] = PrivateAttr(default_factory=list)
    _pending: dict[str, str] = PrivateAttr(default_factory=dict)
    _on_held: str = PrivateAttr(default="warn")

    def __init__(self, client, embedding_model: str, *,
                 source_labels: dict[str, dict] | Callable[[str, dict], dict] | None = None,
                 source_key: str | None = None, policy: dict | None = None, on_held: str = "warn", **kwargs: Any):
        check_on_held(on_held)
        super().__init__(embedding_model=embedding_model, **kwargs)
        self._on_held = on_held  # as the local store's: the server screens, its answer says what it held
        self._client = client
        self._source_labels = source_labels or {}
        self._source_key = source_key
        self._policy = policy
        self._last_impacts = []

    @property
    def client(self):
        return self._client

    def take_impacts(self) -> list[dict]:
        """Return and clear the supersessions and retractions (API impact dicts) since the last call."""
        self._flush()
        impacts, self._last_impacts = self._last_impacts, []
        return impacts

    _uri = ReceiptVectorStore._uri
    _labels_for = ReceiptVectorStore._labels_for

    def add(self, nodes: Sequence[BaseNode], **kwargs: Any) -> list[str]:
        groups: dict[tuple[str, str, str], list[BaseNode]] = defaultdict(list)
        for node in nodes:
            uri = self._uri(node)
            doc = node.ref_doc_id or uri
            doc_hash = node.source_node.hash if node.source_node and node.source_node.hash else ""
            groups[(uri, doc, doc_hash)].append(node)
        ids: dict[str, str] = {}
        current: dict[tuple[str, str], list[str]] = defaultdict(list)
        first: dict[str, BaseNode] = {}  # each source's first group's first node, whose metadata its labels come from
        for (uri, _, _), group in groups.items():
            first.setdefault(uri, group[0])
        sources = _remote_sources(list(first), self._client.put_sources(  # one request, one transaction (M4-08)
            [{"uri": uri, "labels": self._labels_for(uri, n.metadata)} for uri, n in first.items()]))
        # An erased or retracted source's nodes are left out (None at their positions), the others written (BZ-11).
        left_out([n.node_id for n in nodes if self._uri(n) not in sources], "node")
        held: list[dict] = []
        for (uri, doc, doc_hash), group in groups.items():
            if uri not in sources:
                continue
            src = sources[uri]
            pid = self._client.derive("part", f"{doc}@{doc_hash}", [src], "version:document@1",
                                      meta={"source": uri, "doc": doc})
            status = self._client.get(pid)["status"]
            if status not in ("active", "quarantined"):  # held: this version, screened again if held for an error
                raise SupersededSourceError(f"document {doc} matches a {status} version; re-adding it isn't supported yet")
            current[(uri, doc)].append(pid)
            written = self._client.derive_batch([
                {"kind": "chunk", "payload": n.get_content(metadata_mode=MetadataMode.NONE), "inputs": [pid],
                 "transform": self.chunk_transform, "meta": {**n.metadata, "ref_doc_id": n.ref_doc_id, "node_id": n.node_id}}
                for n in group], restore=True)
            chunk_ids, held = written["ids"], held + written.get("held", [])
            self._client.put_embeddings(self.embedding_model, [(cid, list(n.get_embedding()))
                                                               for cid, n in zip(chunk_ids, group)])
            ids.update({n.node_id: cid for n, cid in zip(group, chunk_ids)})
        for (uri, doc), pids in current.items():
            impact = self._client.supersede_parts(pids, uri=uri, doc=doc, new=pids, reason=self._pending.pop(doc, None))
            if impact["count"]:
                self._last_impacts.append(impact)
        self._flush()
        report_held(held, self._on_held, "doc")
        return [ids.get(n.node_id) for n in nodes]

    def _flush(self) -> None:
        while self._pending:
            doc, reason = self._pending.popitem()
            impact = self._client.retract_parts(doc, reason)
            if impact["count"]:
                self._last_impacts.append(impact)

    def delete(self, ref_doc_id: str, **delete_kwargs: Any) -> None:
        if _in_update():
            self._pending[ref_doc_id] = delete_kwargs.get("reason", "updated via LlamaIndex")
            return
        self._flush()
        impact = self._client.retract_parts(ref_doc_id, delete_kwargs.get("reason", "deleted or replaced via LlamaIndex"))
        if impact["count"]:
            self._last_impacts.append(impact)

    def delete_nodes(self, node_ids: list[str] | None = None, filters: Any = None, **delete_kwargs: Any) -> None:
        if filters is not None:
            raise NotImplementedError("metadata filters are not supported yet")
        self._flush()
        if node_ids:
            self._client.retract(ids=node_ids, reason=delete_kwargs.get("reason", "deleted via LlamaIndex"))

    def record_answer(self, question: str, answer: str, source_nodes: Sequence[NodeWithScore | BaseNode],
                      transform: str, asked_by: str = "user", destination: str | None = None) -> str:
        ids = [n.node.node_id if isinstance(n, NodeWithScore) else n.node_id for n in source_nodes]
        return self._client.record_answer(question, answer, ids, transform, asked_by, destination=destination)

    @staticmethod
    def _to_node(h: dict) -> TextNode:
        lab = h["labels"]
        meta = {k: v for k, v in (h.get("meta") or {}).items() if k not in _INTERNAL_META}
        meta.update(receipt_id=h["id"], trust=lab["trust"], license=lab["license"], ai_generated=lab["ai_generated"],
                    pii=lab["pii"], unknown_provenance=lab["unknown_provenance"], origins=lab["origins"],
                    readers=lab.get("readers", []))
        ref = (h.get("meta") or {}).get("ref_doc_id")
        return TextNode(id_=h["id"], text=h["payload"], metadata=meta,
                        relationships={NodeRelationship.SOURCE: RelatedNodeInfo(node_id=ref)} if ref else {},
                        excluded_llm_metadata_keys=RECEIPT_KEYS, excluded_embed_metadata_keys=RECEIPT_KEYS)

    def query(self, query: VectorStoreQuery, policy: dict | None = None, **kwargs: Any) -> VectorStoreQueryResult:
        self._flush()
        if query.filters is not None or query.doc_ids or query.node_ids:
            raise NotImplementedError("metadata, doc_id and node_id filters are not supported yet; use a policy")
        if query.query_embedding is None:
            raise ValueError("RemoteReceiptVectorStore needs query embeddings")
        hits = self._client.search(query.query_embedding, self.embedding_model, k=query.similarity_top_k,
                                   policy=policy or self._policy, query=query.query_str, mode=_mode(query))
        return VectorStoreQueryResult(nodes=[self._to_node(h) for h in hits],
                                      similarities=[1.0 - h["distance"] for h in hits], ids=[h["id"] for h in hits])
