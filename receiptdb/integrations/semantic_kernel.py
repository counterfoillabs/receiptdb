"""Semantic Kernel vector-store connector backed by ReceiptDB (roadmap M4-19).

Stability tier: **beta** (ADR-0013, docs/stability.md).

    store = ReceiptStore(embedding_generator=generator, source_labels={"wiki://handbook": {"trust": "verified"}})
    collection = store.get_collection(Note, collection_name="notes")        # Note: a record type with a source field
    await collection.upsert([Note(id="1", text="vpn setup guide", source="wiki://handbook")])
    results = await collection.search("how do I set up the vpn", top=3, policy=Policy(commercial_use=True))
    await collection.delete("1")                                             # a retraction, with its cascade

A collection is a namespace over the ledger: each (collection, key) is a `part` record of the record's source
(`semantic-kernel:key@1`, one per version) and the record's text a chunk of that part, so one text under two keys or in
two collections is two records, and one ledger serves several collections and the other adapters' chunks. The
collection's name and the key are also kept in the chunk's metadata, its text field is the chunk's payload, its
`source` field names the source (or the collection's `default_source` does), and every other data field is the chunk's
metadata. Embeddings come from the vector field's generator (or the record), and are stored under the generator's model
name; they are kept, not returned.

Requires `pip install semantic-kernel` (tested with 1.45). `MemoryStoreBase`, Semantic Kernel's older memory
interface, is deprecated there; this is its vector-store connector, which replaces it.
"""

import json
from collections.abc import Callable, Sequence
from typing import Any, ClassVar

from pydantic import Field
from semantic_kernel.connectors.ai.embedding_generator_base import EmbeddingGeneratorBase
from semantic_kernel.data.vector import (DistanceFunction, GetFilteredRecordOptions, KernelSearchResults, SearchType, TModel,
                                         VectorSearch, VectorSearchOptions, VectorSearchResult, VectorStore,
                                         VectorStoreCollection, VectorStoreCollectionDefinition)
from semantic_kernel.exceptions import VectorSearchOptionsException, VectorStoreOperationNotSupportedException

from ..ledger import Ledger, Policy, ReceiptError, attach_extensions, record_id
from ._sources import _sources, check_on_held, left_out, lock_handles, opened, report_held, unopened_out, version_digest

KEY = "sk_key"  # in the chunk's metadata: the record's key
COLLECTION = "sk_collection"  # ... and the collection's name
SCORE = "receiptdb_distance"  # a result's distance, carried through Semantic Kernel's result helpers
PART_TRANSFORM = "semantic-kernel:key@1"  # a (collection, key)'s version: a part of its source, the parent of its chunk
HANDLE_LOCK = "receiptdb:handle"  # the advisory lock's space for a (collection, key)'s writes (BY-3)
_PAGE = 500


class ReceiptCollection(VectorStoreCollection[str, TModel], VectorSearch[str, TModel]):
    """A Semantic Kernel collection over a `Ledger`."""

    supported_key_types: ClassVar[set[str] | None] = {"str", "int", "float"}
    supported_search_types: ClassVar[set[SearchType]] = {SearchType.VECTOR, SearchType.KEYWORD_HYBRID}

    ledger: Any = None
    text_field: str = "text"
    source_field: str = "source"
    default_source: str | None = None
    source_labels: Any = Field(default_factory=dict)
    chunk_transform: str = "semantic-kernel:record@1"
    embedding_model: str | None = None
    policy: Any = None
    on_held: str = "warn"

    def __init__(
        self,
        record_type: type[TModel],
        definition: VectorStoreCollectionDefinition | None = None,
        collection_name: str | None = None,
        embedding_generator: EmbeddingGeneratorBase | None = None,
        *,
        ledger: Ledger | None = None,
        text_field: str = "text",
        source_field: str = "source",
        default_source: str | None = None,
        source_labels: dict[str, dict] | Callable[[str, dict], dict] | None = None,
        chunk_transform: str = "semantic-kernel:record@1",
        embedding_model: str | None = None,
        policy: Policy | None = None,
        dsn: str | None = None,
        schema: str = "receipt",
        on_held: str = "warn",
        **kwargs: Any,
    ):
        """
        Args:
            ledger: an existing `Ledger`; otherwise one is opened from `dsn` / $RECEIPTDB_DSN, in `schema`.
            text_field: the record's data field that holds the text (the chunk's payload).
            source_field: the record's data field that names its source URI; `default_source` is used when it is empty.
            source_labels: labels per source URI, as a dict or a `(uri, meta) -> labels` function. Unlabelled sources
                get the most restrictive defaults (untrusted, restricted).
            embedding_model: the model name recorded in receipts; the vector field's generator's `ai_model_id`
                when omitted.
            policy: the read policy of `get` and `search`; a search can pass its own as `policy=`.
            on_held: what an upsert does with a record an ingestion scanner holds (the ledger's scanners screen each
                record's text as it is written): `warn` (a log line naming its collection and key and the reason; `get`
                and `search` show it as absent until it is released) or `raise` (`HeldDocumentError` once the upsert
                has committed, naming them).
        """
        check_on_held(on_held)
        ledger = ledger or attach_extensions(Ledger.connect(dsn, schema))
        ledger.init_schema()
        super().__init__(record_type=record_type, definition=definition, collection_name=collection_name,
                         embedding_generator=embedding_generator, ledger=ledger, text_field=text_field,
                         source_field=source_field, default_source=default_source, source_labels=source_labels or {},
                         chunk_transform=chunk_transform, embedding_model=embedding_model, policy=policy,
                         on_held=on_held, **kwargs)

    # ---------------------------------------------------------------- helpers

    def _storage(self, name: str) -> str:
        """The storage name of a data field, which is its name unless the definition says otherwise."""
        for field in self.definition.fields:
            if field.name == name:
                return field.storage_name or field.name
        raise VectorSearchOptionsException(f"the record type has no field {name!r}; text_field and source_field name "
                                           "fields of its data model")

    def _model_name(self) -> str:
        if self.embedding_model:
            return self.embedding_model
        for field in self.definition.vector_fields:
            generator = field.embedding_generator or self.embedding_generator
            if generator is not None and generator.ai_model_id:
                return generator.ai_model_id
        raise ValueError("can't determine the embedding model's name: pass embedding_model=... (receipts record which "
                         "model produced each vector)")

    def _labels_for(self, uri: str, meta: dict) -> dict:
        return self.source_labels(uri, meta) if callable(self.source_labels) else self.source_labels.get(uri, {})

    def _tag(self, key: Any) -> dict:
        return {COLLECTION: self.collection_name, KEY: key}

    def _active(self, kind: str, keys: Sequence[Any], policy: Policy | None = None) -> dict[Any, list[dict]]:
        """The active records of `kind` (chunks or parts) under these keys of this collection, in one unordered
        lookup."""
        out: dict[Any, list[dict]] = {}
        if keys:
            tags = list({json.dumps(t, sort_keys=True): t for t in (self._tag(k) for k in keys)}.values())
            for row in self.ledger.list_readable(kind, policy, meta_any=tags, limit=None, order=False):
                out.setdefault(row["meta"][KEY], []).append(row)
        return out

    def _find_many(self, keys: Sequence[Any], policy: Policy | None = None) -> dict[Any, dict]:
        return {k: rows[0] for k, rows in self._active("chunk", keys, policy).items()}

    def _find(self, key: Any, policy: Policy | None = None) -> dict | None:
        return self._find_many([key], policy).get(key)

    def _record_dict(self, payload: str, meta: dict) -> dict:
        """The store model Semantic Kernel deserialises: the key, the text and the other data fields."""
        out = {k: v for k, v in meta.items() if k not in (KEY, COLLECTION)}
        out[self._key_field_storage_name] = meta[KEY]
        out[self._storage(self.text_field)] = payload
        return out

    # ------------------------------------------------------------- the store

    def _deserialize_store_models_to_dicts(self, records: Sequence[Any], **kwargs: Any) -> Sequence[dict[str, Any]]:
        return records

    def _serialize_dicts_to_store_models(self, records: Sequence[dict[str, Any]], **kwargs: Any) -> Sequence[Any]:
        return records

    async def ensure_collection_exists(self, **kwargs: Any) -> None:
        """A collection is a name over the ledger: there is nothing to create."""

    async def collection_exists(self, **kwargs: Any) -> bool:
        return True

    async def ensure_collection_deleted(self, **kwargs: Any) -> None:
        """Retract every record of the collection, with everything derived from them (answers included): the ledger
        keeps the receipts. Nothing is physically deleted, and other collections' records, the same text included,
        are untouched."""
        ids: list[str] = []
        for kind in ("part", "chunk"):  # each key's version, and its text
            after = None
            while True:
                rows = self.ledger.list_readable(kind, None, meta={COLLECTION: self.collection_name}, limit=_PAGE,
                                                 after=after)
                ids += [r["id"] for r in rows]
                if len(rows) < _PAGE:
                    break
                after = rows[-1]["id"]
        if ids:
            self.ledger.retract_ids(ids, f"collection {self.collection_name!r} deleted via Semantic Kernel")

    async def _inner_upsert(self, records: Sequence[Any], **kwargs: Any) -> Sequence[Any]:
        """Each (collection, key) is a `part` record of the record's source and its text a chunk of that part, so one
        text under two keys, or in two collections, is two records. Upserting a key with a change to its text, data
        fields or vector supersedes the old version and what was derived from it; with none it is a no-op (a record
        without a vector keeps the stored one: `get` doesn't return vectors). One transaction, holding a lock on each
        key: two upserts of one key at once write their versions one after the other. A record whose source was erased
        or retracted is left out, with a warning naming its key, and the others are written."""
        key_name, text_name = self._key_field_storage_name, self._storage(self.text_field)
        source_name = self._storage(self.source_field)
        vector_names = {f.storage_name or f.name for f in self.definition.vector_fields}
        plan: dict[Any, tuple] = {}
        for rec in records:
            key, text = rec[key_name], rec.get(text_name)
            if not isinstance(text, str):
                raise ValueError(f"record {key!r}: the text field {self.text_field!r} must be a string")
            uri = rec.get(source_name) or self.default_source
            if not uri:
                raise ValueError(f"record {key!r} names no source in {self.source_field!r} and the collection has no "
                                 "default_source; ReceiptDB needs to know where each record came from")
            meta = {k: v for k, v in rec.items() if k not in (key_name, text_name) and k not in vector_names}
            vector = next((rec[n] for n in vector_names if rec.get(n) is not None), None)
            if isinstance(vector, str):
                raise ValueError(f"record {key!r}: the vector field holds text, which an embedding generator turns into a "
                                 "vector; give the collection or the field one (embedding_generator=...)")
            if vector is not None:
                vector = [float(x) for x in vector]
            plan[key] = (key, text, str(uri), meta, vector)  # the last of two with one key wins
        keys = [rec[key_name] for rec in records]
        with self.ledger.conn.transaction():  # sources, versions, chunks, vectors and the supersession: all or nothing
            # Each key's lock first, then its current version read under it, so two upserts of one key write their
            # versions one after the other and each supersedes the version before its own (BY-3).
            lock_handles(self.ledger, HANDLE_LOCK, [json.dumps(["semantic-kernel", self.collection_name, k]) for k in plan])
            held, out = self._write(plan)
        left_out([repr(k) for k in out], "record")
        report_held(held, self.on_held)  # after the commit; the handle is the part's collection and key
        return keys  # every key given, as Semantic Kernel's upsert of one record returns its key

    def _write(self, plan: dict[Any, tuple]) -> tuple[list[dict], list]:
        """`_inner_upsert`'s work, in its transaction under the keys' locks: the held records and the keys it left out
        because their source was erased or retracted (BZ-11)."""
        existing = self._find_many(list(plan))  # one lookup for the batch (review BV-3)
        parts = self._active("part", list(plan))
        writing = []
        for key, text, uri, meta, vector in plan.values():
            version = version_digest(text, meta, vector)
            payload = f"{json.dumps([self.collection_name, key])}@{version}"
            old = existing.get(key)
            if old is not None and old["payload"] == text and list(old["origins"]) == [uri] \
                    and {k: v for k, v in old["meta"].items() if k not in (KEY, COLLECTION)} == meta \
                    and (vector is None or payload in {p["payload"] for p in parts.get(key, [])}):
                continue  # unchanged
            writing.append((key, text, uri, meta, vector, payload))
        if not writing:
            return [], []
        embedded = [(key, vector) for key, _, _, _, vector, _ in writing if vector is not None]
        model = self._model_name() if embedded else None
        if len({len(v) for _, v in embedded}) > 1:
            (k0, v0), (k1, v1) = embedded[0], next(e for e in embedded if len(e[1]) != len(embedded[0][1]))
            raise ValueError(f"record {k1!r}'s vector has {len(v1)} dimensions where record {k0!r}'s has {len(v0)}: one "
                             "model's vectors have one dimension; nothing was written")
        by_uri: dict[str, dict] = {}
        for _, _, uri, meta, _, _ in writing:
            by_uri.setdefault(uri, {"uri": uri, "labels": self._labels_for(uri, meta)})
        sources = _sources(list(by_uri), self.ledger.put_sources(list(by_uri.values())))
        out = [w[0] for w in writing if w[2] not in sources]  # an erased or retracted source's: left out
        writing = [w for w in writing if w[2] in sources]
        if not writing:
            return [], out
        items, fresh, pids = [], set(), []
        for key, text, uri, meta, vector, payload in writing:
            pid = record_id("part", payload, [sources[uri]], PART_TRANSFORM, None)
            pids.append(pid)
            cid = record_id("chunk", text, [pid], self.chunk_transform, None)
            items += [{"kind": "part", "payload": payload, "inputs": [sources[uri]], "transform": PART_TRANSFORM,
                       "meta": self._tag(key)},
                      {"kind": "chunk", "payload": text, "inputs": [pid], "transform": self.chunk_transform,
                       "meta": {**meta, **self._tag(key)}}]
            if vector is not None:  # what `put_embedding` derives, in the same batch
                items.append({"kind": "embedding", "payload": "", "inputs": [cid], "transform": f"embed:{model}",
                              "embedding": vector, "embedding_model": model, "meta": {"supplied": True}})
            fresh |= {pid, cid}
        try:
            self.ledger.derive_many(items, restore=True)  # upserting after a delete brings it back
        except ReceiptError as e:
            if "dimension" not in str(e):
                raise
            raise ValueError(f"record {embedded[0][0]!r} and the batch's other vectors: {e}; nothing was written") from e
        old = [r["id"] for key, *_ in writing for r in (*parts.get(key, ()), *([existing[key]] if key in existing else ()))
               if r["id"] not in fresh]
        if old:  # after the new versions exist, in the same transaction
            self.ledger.supersede_ids(sorted(set(old)), "replaced by a newer record with the same key")
        return self.ledger.held_documents(pids), out

    async def _inner_get(self, keys: Sequence[Any] | None = None, options: GetFilteredRecordOptions | None = None,
                         **kwargs: Any) -> Any:
        if not keys:
            if options is not None:
                raise VectorStoreOperationNotSupportedException(
                    "ReceiptCollection can't get records by filter, only by key")
            return None
        found = self._find_many(keys, self.policy)  # a record the policy hides is as absent as one that never was
        kept, unopened = opened(list(found.values()))  # and so is one whose sealed content can't be opened (M5-56)
        unopened_out(unopened, "record")
        ids = {r["id"] for r in kept}
        return [self._record_dict(found[k]["payload"], found[k]["meta"]) for k in dict.fromkeys(keys)
                if k in found and found[k]["id"] in ids]

    async def _inner_delete(self, keys: Sequence[Any], **kwargs: Any) -> None:
        ids = [r["id"] for kind in ("chunk", "part") for rows in self._active(kind, keys).values() for r in rows]
        if ids:
            self.ledger.retract_ids(sorted(set(ids)), "deleted via Semantic Kernel")

    # ----------------------------------------------------------------- search

    async def _inner_search(self, search_type: SearchType, options: VectorSearchOptions, values: Any | None = None,
                            vector: Sequence[float | int] | None = None, **kwargs: Any) -> KernelSearchResults[VectorSearchResult[TModel]]:
        if options.filter:
            raise VectorSearchOptionsException("ReceiptCollection doesn't support search filters yet; narrow with the "
                                               "policy (policy=Policy(...)) or the source's labels")
        field = self.definition.try_get_vector_field(options.vector_property_name)
        if field is None:
            raise VectorSearchOptionsException(f"vector field {options.vector_property_name!r} is not in the data model")
        if field.distance_function not in (DistanceFunction.DEFAULT, DistanceFunction.COSINE_DISTANCE):
            raise VectorSearchOptionsException(
                f"ReceiptDB ranks by cosine distance, not {field.distance_function!r}: declare "
                "distance_function=DistanceFunction.COSINE_DISTANCE on the vector field")
        if not vector:
            vector = await self._generate_vector_from_values(values, options)
        if not vector:
            raise VectorSearchOptionsException("a search needs values to embed or a vector")
        model, policy = self._model_name(), kwargs.get("policy") or self.policy
        depth = options.skip + options.top
        scope = {COLLECTION: self.collection_name}
        if search_type == SearchType.KEYWORD_HYBRID:
            hits = self.ledger.search_hybrid(str(values), list(vector), model, policy, depth, scope, mode="hybrid")
        else:
            hits = self.ledger.search_vector(list(vector), model, policy, depth, scope)
        rows = [{**self._record_dict(h.payload, h.meta), SCORE: h.distance} for h in hits[options.skip:depth]]
        return KernelSearchResults(results=self._get_vector_search_results_from_results(rows, options), total_count=None)

    def _lambda_parser(self, node: Any) -> Any:
        raise VectorStoreOperationNotSupportedException(
            "ReceiptCollection doesn't support filters yet; narrow with the policy (policy=Policy(...)) or the "
            "source's labels")

    def _get_record_from_result(self, result: Any) -> Any:
        return result

    def _get_score_from_result(self, result: Any) -> float | None:
        return result.get(SCORE)

    # ---------------------------------------------------------------- answers

    def receipt_id(self, key: Any) -> str | None:
        """The ledger's record ID for a record's key (what a receipt names), or None if there is no such record."""
        row = self._find(key)
        return row["id"] if row else None

    def record_answer(self, question: str, answer: str, keys: Sequence[Any], transform: str, asked_by: str = "user",
                      destination: str | None = None, grounding=None) -> str:
        """Record an answer generated from the records with these keys (the ones a search returned), so a later
        retraction or deletion finds it. One record per call."""
        inputs = [rid for rid in (self.receipt_id(k) for k in keys) if rid]
        if not inputs:
            raise ValueError("none of the keys names a record in this collection")
        return self.ledger.record_answer(question, answer, inputs, transform, asked_by, destination=destination,
                                         grounding=grounding)

    def retract(self, uri: str, reason: str, dry_run: bool = False):
        """Retract a source and everything derived from it."""
        return self.ledger.retract(uri, reason, dry_run=dry_run)


class ReceiptStore(VectorStore):
    """A Semantic Kernel vector store over one `Ledger`; its collections are namespaces within it."""

    ledger: Any = None
    collection_options: Any = Field(default_factory=dict)

    def __init__(self, ledger: Ledger | None = None, *, embedding_generator: EmbeddingGeneratorBase | None = None,
                 dsn: str | None = None, schema: str = "receipt", **collection_options: Any):
        """`collection_options` (`source_labels`, `default_source`, `policy`, `embedding_model`, ...) are the defaults
        of every collection it gives out."""
        ledger = ledger or attach_extensions(Ledger.connect(dsn, schema))
        ledger.init_schema()
        super().__init__(embedding_generator=embedding_generator, ledger=ledger, collection_options=collection_options)

    async def list_collection_names(self, **kwargs: Any) -> Sequence[str]:
        """The collections with a record the store's policy (`policy=`, a collection option) lets the caller read, as
        its collections' `get` and `search` apply it (BY-8): a collection's name can itself say something."""
        return self.ledger.list_readable("chunk", self.collection_options.get("policy"), distinct=COLLECTION)

    def get_collection(self, record_type: type[TModel], *, definition: VectorStoreCollectionDefinition | None = None,
                       collection_name: str | None = None, embedding_generator: EmbeddingGeneratorBase | None = None,
                       **kwargs: Any) -> ReceiptCollection:
        return ReceiptCollection(record_type=record_type, definition=definition, collection_name=collection_name,
                                 embedding_generator=embedding_generator or self.embedding_generator,
                                 ledger=self.ledger, **{**self.collection_options, **kwargs})
