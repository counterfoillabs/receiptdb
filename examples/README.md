# Examples

Two small RAG apps, each in two versions: `before.py` as a typical app is written today, and `after.py` the same
app on ReceiptDB. The diff between them is the whole integration. Each `scenario.py` runs the same story against
both: an IT help agent answers "How much can I expense for a home-office monitor?" from a 2024 policy ($300), then
finance replaces the policy ($450). And two on the library alone, with no model or key: `every_copy`, a walkthrough, and `demo`, the six-step
demo for a first meeting.

| Example | Framework | What the scenario shows |
|---|---|---|
| [`langchain_rag`](langchain_rag) | LangChain, `InMemoryVectorStore` → `ReceiptVectorStore` | Before: re-indexing adds the 2026 page but the 2024 one stays in the store, so the agent sees both prices, and nothing records who was told $300. After: retracting the 2024 page removes its chunks and flags the two answers already given, naming who asked; the re-ask gets $450. |
| [`llamaindex_rag`](llamaindex_rag) | LlamaIndex, the default store → `ReceiptVectorStore` | The page is edited in place and synced with LlamaIndex's own `refresh_ref_docs`. Before: the new answer is right, but nothing records who was told $300. After: the refresh supersedes the old version, and the answers given from it are listed as superseded, by who asked. |
| [`demo`](demo) | None: the core package, PostgreSQL, no model or key (`--live` for yours) | The first-meeting demo, Quillmere's internal assistant in six steps: an answer and its receipt, an employee and a contractor told different things, a changed policy and the answers that follow, a customer erased with a certificate `receipt verify-erasure` confirms, a receipt verified later, and the LangChain integration as a diff; `make demo-web` is the same story as a web page, in seven steps with a poisoned source and an evidence pack. The page: [demo](../docs/demo.md). |
| [`every_copy`](every_copy) | None: the core package, PostgreSQL, no model or key | A source is withdrawn and a person erased: every chunk, vector, summary and answer made from them follows, each step checked from the database, and `receipt verify-erasure` confirms nothing is left. The page: [worked example](../docs/worked-example.md). |

## Running them

`make demo-assistant` and `make example-every-copy` need only PostgreSQL (the targets start it); the two apps need more:

```bash
make install-examples                  # ReceiptDB with the live, LangChain and LlamaIndex extras
echo "ANTHROPIC_API_KEY=..." > .env    # git-ignored; an exported ANTHROPIC_API_KEY works too
make example-langchain
make example-llamaindex
```

What they need:

- **An Anthropic API key.** Claude writes the answers, in both versions.
- **The embedding model.** `BAAI/bge-small-en-v1.5` runs locally; the first run downloads it from Hugging Face
  (about 130 MB), then it's cached.
- **PostgreSQL.** The targets start it alone (`make up-postgres`, Docker), not the whole development stack.

A missing need is one line saying what to do, not a traceback. Each run starts from a fresh schema
(`receipt_langchain`, `receipt_llamaindex`), so it can be repeated.

The corpus is the demos' (`../demo/corpus`, `../demo/corpus_updates`): a few Markdown pages, each with a header giving
its URI, trust and licence, as a governance team would keep them (`corpus.py`, `source_labels()`).

For the destination policy, grounding checks, an erasure with its certificate and the audit export, run
`make demo-enterprise` from the repository's root: the longer walk-through, offline and with no API keys. Every scene
runs on Community; the last opens the ledger in the Enterprise explorer (`make demo-ui`, with a licence)
([README](../README.md#demo)).
