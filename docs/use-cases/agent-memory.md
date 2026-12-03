# Agent memory with erasure

## The problem

An agent's long-term memory learns from everything it reads: conversations, emails, tool results. Some of that is
wrong, some is hostile (an email crafted to rewrite what the agent believes about a user), and all of it is about
someone. Memory layers built on a plain vector store overwrite facts with no history, let any source replace any
memory, and have struggled to delete one user's data cleanly: a delete that leaves graph data behind, or a
"delete all" that removed every user's.

## How ReceiptDB handles it

- **Every memory has a source.** `ReceiptMemory` (the same shape as Mem0's API) derives each memory from the turn,
  email or tool result it came from, and the memory inherits that source's trust and licence.
- **Updates supersede.** A new fact replaces an old one in search; the old one stays in `history` with why it changed,
  and answers built on it are flagged.
- **Untrusted content can't overwrite trusted memory.** A lower-trust source that tries to change a more trusted
  memory is stored as a contesting memory, which a trust policy filters out.
- **A bad source takes its memories with it.** `retract(uri, reason)` on a phishing email removes every memory learned
  from it.
- **Users can be forgotten.** Every memory is tagged with its user; `memory.forget(user)` erases their conversations,
  memories and what was derived from them, returns a certificate, and leaves other users untouched.
- **In your framework.** The LangGraph store (`ReceiptStore`, what LangMem writes to) gives each item a receipt; an
  erasure of a subject removes every item about them ([frameworks and agents](../guides/frameworks.md#langgraph)).
  Over HTTP, the `/v1/memory` routes do the same for any language, and agents can use ReceiptDB through its MCP server.

## Run it

- `make demo-memory`: a phishing email tries to relocate a user, an update from vegetarian to pescatarian flags an
  answer built on the old fact, and a retraction removes what the email taught. It uses a real model: it needs
  `make install-live` and an Anthropic API key, and downloads about 130 MB of embedding model on the first run
  ([README](../../README.md#agent-memory)).
- `make demo`, steps 3 and 4 ([demo](../demo.md)): the same supersession and erasure on documents, offline.

## The limits

- **The extraction is a model's.** Which facts become memories, and whether a new fact updates an old one, is decided
  by the model you configure (`ClaudeMemoryModel`, or any object with `extract` and `decide`); ReceiptDB records and
  enforces what it decides.
- **Trust labels are yours to set.** A source written without a trust label is treated as untrusted; one written with
  too high a label is believed.
- **The memory routes are beta** ([stability](../stability.md)), and they stay off until `RECEIPTDB_MEMORY_MODEL`
  names a model.
- The erasure limits of [RAG under GDPR](rag-under-gdpr.md#the-limits) apply here too.
