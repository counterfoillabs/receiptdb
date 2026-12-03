# Frameworks and agents

For developers putting ReceiptDB under an existing framework or an agent: the store each framework's code
already uses, what changes when you switch to it, and how the agent tools behave.

## LangChain

`ReceiptVectorStore` is a drop-in LangChain `VectorStore` (`pip install 'receiptdb[langchain]'`). Moving an existing RAG app from `InMemoryVectorStore` changes four lines, and the rest of the app is untouched:

```diff
-from langchain_core.vectorstores import InMemoryVectorStore
+from receiptdb.integrations.langchain import ReceiptVectorStore

-store = InMemoryVectorStore(embeddings)
+store = ReceiptVectorStore(embeddings, source_labels=source_labels())

     answer = next(b.text for b in response.content if b.type == "text")
+    store.record_answer(question, answer, docs, transform=f"agent:{response.model}@p1", asked_by=user)
     return answer
```

- Chunks are tied to their source by `metadata["source"]`, which LangChain document loaders already set.
- Labels come from a `source_labels` mapping or function. Unlabelled sources default to untrusted and restricted.
- Policies pass through the retriever: `store.as_retriever(search_kwargs={"policy": Policy(commercial_use=True)})`.
- Retrieved documents carry `receipt_id`, `trust`, `license` and `origins` in their metadata.
- `store.retract(uri, reason)` cascades to every derived chunk, embedding and recorded answer. `delete(ids)` maps to retraction.
- `store.add_documents(chunks, replace_sources=True)` makes re-indexing safe: a changed source supersedes its old version, and `store.last_superseded` reports what was affected. With `ReceiptVectorStore(..., version_by="page")`, only the changed pages are superseded, along with the answers that used them. Two re-indexes of one source at once write their versions one after the other.
- A source that was erased or retracted is never brought back: its chunks are left out of the add (`None` at their positions in the returned IDs, a warning naming them) and the rest are written, so a nightly re-index after a data-subject request keeps running. The LlamaIndex store does the same with a node.

**Tested on a third-party app.** We ported [pixegami/rag-tutorial-v2](https://github.com/pixegami/rag-tutorial-v2), a widely used LangChain tutorial, from Chroma to ReceiptDB:
- The diff was **+12 / −27 lines**.
- The app's ID-based updates had kept stale chunks when a PDF page changed. With ReceiptDB and page-level versioning, the revised page was picked up and only 4 chunks were re-embedded. Only the answers that had used that page were flagged.

See the [case study](../case-studies/rag-tutorial-v2.md).

For a shared deployment, use `RemoteReceiptVectorStore(embeddings, ReceiptClient(url, api_key=...))` from the same module. It has the same interface over HTTP, so scoped tenant keys and SSO policies apply.

The complete before-and-after example is in [`examples/langchain_rag`](../../examples/langchain_rag). Run it with `make install-examples && make example-langchain`: it runs the before app, then the after one, with Claude answering, so it needs an Anthropic API key and downloads about 130 MB of embedding model on the first run ([`examples/README.md`](../../examples/README.md)).

## LlamaIndex

`receiptdb.integrations.llamaindex.ReceiptVectorStore` plugs into any `VectorStoreIndex` through a `StorageContext` (`pip install 'receiptdb[llamaindex]'`). Moving an existing app from the default in-memory store changes six lines:

```diff
-from llama_index.core import Settings, VectorStoreIndex
+from llama_index.core import Settings, StorageContext, VectorStoreIndex
+from receiptdb.integrations.llamaindex import ReceiptVectorStore

-index = VectorStoreIndex.from_documents(load_documents())
+store = ReceiptVectorStore(source_labels=source_labels())
+index = VectorStoreIndex.from_documents(load_documents(), storage_context=StorageContext.from_defaults(vector_store=store))

+    store.record_answer(question, answer, nodes, transform=f"agent:{response.model}@p1", asked_by=user)
```

- **Versioning.** Each node's parent document (its `ref_doc_id` and content hash) becomes a versioned part.
- **Updates.** LlamaIndex's own update path works unchanged. `index.refresh_ref_docs(...)`, `insert` and `delete_ref_doc` retract or supersede the old version and everything derived from it, answers already given included. `store.take_impacts()` reports what was affected.
- **Policy.** Pass one through the retriever: `index.as_retriever(vector_store_kwargs={"policy": Policy(commercial_use=True)})`.
- **Receipts.** They appear in node metadata and are excluded from LLM prompts and embeddings.
- **Shared deployments.** `RemoteReceiptVectorStore(ReceiptClient(url, api_key=...), embedding_model=...)` from the same module does the same over HTTP, with policies as dicts. Adding needs the `write` scope; updates and deletes cascade, so they need `admin`.

See [`examples/llamaindex_rag`](../../examples/llamaindex_rag), or run `make install-examples && make example-llamaindex` (the same needs as the LangChain example).

## LangGraph

`receiptdb.integrations.langgraph.ReceiptStore` is a LangGraph `BaseStore`, the long-term memory a graph's `store` and LangMem write to (`pip install 'receiptdb[langgraph]'`). Moving from `InMemoryStore` changes two lines:

```diff
-from langgraph.store.memory import InMemoryStore
+from receiptdb.integrations.langgraph import ReceiptStore

-store = InMemoryStore(index={"embed": embeddings, "fields": ["text"]})
+store = ReceiptStore(index={"embed": embeddings, "fields": ["text"]}, embedding_model="text-embedding-3-small",
+                     labels=lambda ns, key, value: {"readers": [f"user:{ns[1]}"], "subjects": [f"user:{ns[1]}"]})
 graph = builder.compile(store=store)
```

- **Items.** Each item is a source at `langgraph://<name>/<namespace…>/<key>`. Writing a new value supersedes the old one, which is kept for history, along with what was derived from it. A delete retracts the item. Writing the same value again changes nothing.
- **Reads.** Reads honour labels and access: `ReceiptStore(..., policy=Policy(principals=...))`, or `store.with_policy(...)` for another reader. Erasing a subject (`ledger.erase(subject="user:alice")`) removes every item about them, URIs included, and closes their keys: nothing can be written at an erased key again, so a relationship that starts over needs new keys.
- **Search.** A search with a `query` ranks items by their best indexed field, as `InMemoryStore` does. `filter` takes the same operators. TTLs are not supported; a validity window is a label (`valid_to`).


## Haystack

`receiptdb.integrations.haystack.ReceiptDocumentStore` is a Haystack `DocumentStore` (`pip install 'receiptdb[haystack]'`, tested with Haystack 3.3), with `ReceiptEmbeddingRetriever` and `ReceiptHybridRetriever` to retrieve from it. It passes Haystack's own document-store test kit, with the kit's document equality relaxed to the ID, the content and the caller's metadata (the store adds receipt keys, keeps vectors at half precision and doesn't return them). Moving from `InMemoryDocumentStore` changes the store and the retriever:

```diff
-from haystack.document_stores.in_memory import InMemoryDocumentStore
-from haystack.components.retrievers.in_memory import InMemoryEmbeddingRetriever
+from receiptdb.integrations.haystack import ReceiptDocumentStore, ReceiptEmbeddingRetriever

-store = InMemoryDocumentStore()
+store = ReceiptDocumentStore(embedding_model="BAAI/bge-small-en-v1.5", source_labels=source_labels())
 ...
-retriever = InMemoryEmbeddingRetriever(store, top_k=4)
+retriever = ReceiptEmbeddingRetriever(store, top_k=4, policy=Policy(commercial_use=True))
```

- **Sources.** A document's source is `meta["source"]`, `["file_path"]` or `["url"]`, else the store's `default_source`; a document with none is refused. Labels come per source (`source_labels`, a dict or a function); an unlabelled source gets the most restrictive defaults.
- **IDs.** A document's ID is part of its record's identity: each version of an ID is a `part` record of its source and the text a chunk of that part, so two documents with one text are two records, each counted, listed and deleted by its own ID. Haystack's ID is returned as `Document.id`; `meta["receipt_id"]` is the record's, beside the labels (`trust`, `license`, `pii`, `origins`, `readers`), which are the store's and are left out when a document is written back.
- **Duplicates.** `NONE` is `FAIL`, as in Haystack's own store. `OVERWRITE` of an existing ID with a change to its text, metadata or embedding supersedes the old version and everything derived from it, answers included, and writes the new one; with no change it is a no-op. A write is one transaction, holding a lock on each of its IDs, so two writes of one ID at once write their versions one after the other: a batch whose embeddings differ in dimension is refused, naming the document, before anything is written. A document whose source was erased or retracted is left out, with a warning naming its ID, and the rest written (the returned count excludes it): a pipeline that re-indexes after a data-subject request writes the other documents.
- **Vectors.** Kept, not returned: `filter_documents` and retrieval return documents without embeddings, and a document written back without one keeps its stored vector.
- **Telemetry.** Haystack's own usage events go to deepset when a pipeline runs (the first run, then at most once a minute per pipeline) unless `HAYSTACK_TELEMETRY_ENABLED=False`; ReceiptDB sends none and leaves Haystack's setting to you ([what leaves your network](../limitations.md#what-leaves-your-network)).
- **Deleting.** `delete_documents` retracts, with the cascade; a retracted document leaves the count, the filters and retrieval.
- **Policy.** `ReceiptDocumentStore(policy=...)` applies to `count_documents`, `filter_documents` and retrieval; a retriever's own `policy`, or one passed to `run`, replaces it.
- **Retrieval.** Every mode needs the query's embedding (each hit carries its true vector distance), and finds documents that have a vector. A filter is applied after the search, over ten times `top_k` candidates (at most 200, and never fewer than `top_k`), so a selective one can return fewer than `top_k`. `filter_documents` evaluates the filter over what the policy lets the caller read, not in the database.
- **Pipelines.** `to_dict` never includes the DSN (`from_dict` reads `RECEIPTDB_DSN`). Haystack 3 refuses to load a pipeline's components from an unlisted module: add `receiptdb.integrations.haystack` to `Pipeline.loads(..., allowed_modules=[...])` or `allow_deserialization_module`.
- **Answers.** `store.record_answer(question, answer, docs, transform=..., asked_by=...)`, as for the other adapters.

## Semantic Kernel

`receiptdb.integrations.semantic_kernel.ReceiptStore` and `ReceiptCollection` are a Semantic Kernel vector store and its collections (`pip install 'receiptdb[semantic-kernel]'`, tested with 1.45), the connector that replaces Semantic Kernel's deprecated `MemoryStoreBase`. A collection is a namespace over the ledger: one text in two collections, or under two keys, is two records, and deleting a collection leaves the others'. **Semantic Kernel pins `mcp<2`, and `receiptdb[server]` and `receiptdb[mcp]` need `mcp>=2.2`**, so install this extra in an environment of its own (the adapter works in process on a `Ledger`; it needs neither the server nor the MCP server):

```python
store = ReceiptStore(embedding_generator=generator, source_labels=source_labels())
notes = store.get_collection(Note, collection_name="notes")   # Note: a @vectorstoremodel with a source field
await notes.upsert([Note(id="1", text="vpn setup guide", source="wiki://handbook", embedding="vpn setup guide")])
results = await notes.search("how do I set up the vpn", top=3, policy=Policy(commercial_use=True))
await notes.delete("1")
```

- **Records.** Each (collection, key) is a `part` record of its source and the text field a chunk of that part; the `source` field names the source (or the collection's `default_source` does), and every other data field is metadata. Upserting a key with a change to its text, data fields or vector supersedes the old version and what was derived from it; with no change it is a no-op. An upsert is one transaction, holding a lock on each key: two upserts of one key at once write their versions one after the other. A record whose source was erased or retracted is left out, with a warning naming its key, and the rest written.
- **Collections.** `list_collection_names` lists the collections with a record the store's `policy` lets the caller read, as `get` and `search` apply it.
- **Search.** `search` (by text or `vector=`) and `hybrid_search` return Semantic Kernel's results with the cosine distance as the score; the vector field must use `DistanceFunction.COSINE_DISTANCE` (or the default). `policy=` goes to a search, or to the collection for `get` as well: a record the policy hides is as absent as one that never existed.
- **Not supported.** Filters (`filter=`, `get` by filter) are refused with an error, not ignored; `ensure_collection_deleted` retracts the collection's records rather than dropping anything; vectors are kept, not returned.
- **Answers.** `notes.record_answer(question, answer, keys, transform=...)` records an answer from the records with those keys, so deleting or superseding one reaches it.

Both adapters work in process, on a `Ledger`; there is no remote form over `ReceiptClient` yet.

## MCP (agents)

The API serves an MCP server over streamable HTTP at `/mcp` (when `RECEIPTDB_EMBED_MODEL` gives it an embedder for queries), so Claude Desktop, Claude Code, Cursor, the OpenAI Agents SDK and any MCP client can use ReceiptDB as a provenance-aware knowledge tool. The agent authenticates like any API client (the API key, an Enterprise scoped key or an SSO token) and every tool acts as that caller. See [Connect your agent](../getting-started.md#5-connect-your-agent). `receipt mcp` runs the same tools over stdio (`pip install 'receiptdb[mcp]'`):

```json
{
  "mcpServers": {
    "receiptdb": {
      "command": "receipt",
      "args": ["--schema", "receipt", "mcp"],
      "env": {
        "RECEIPTDB_DSN": "postgresql://…",
        "RECEIPTDB_EMBED_MODEL": "BAAI/bge-small-en-v1.5",
        "RECEIPTDB_MCP_PRINCIPALS": "user:alice@acme.com,group:support",
        "RECEIPTDB_MCP_USER": "claude-desktop"
      }
    }
  }
}
```

| Tool | What it does |
|---|---|
| `search` | Passages with their sources, trust, license and AI-generated flag; optional `min_trust` and `commercial_use` |
| `explain` | Full derivation tree of a passage or answer |
| `record_answer` | Records the agent's answer and the passages it relied on, so it's flagged if a source changes |
| `impact_of_retracting` | Dry-run preview of what retracting a source would affect, including answers already given |
| `retract_source` | Only with `RECEIPTDB_MCP_ALLOW_ADMIN=1` |

- **The agent's identity is fixed by the operator** (`RECEIPTDB_MCP_PRINCIPALS`) or by its sign-in over HTTP, not chosen by the model. Instructions injected into retrieved content can't unlock more data, `record_answer` refuses passages the caller can't read, and destructive tools are off by default.
- **Tool annotations** mark which tools are read-only and which are destructive.
