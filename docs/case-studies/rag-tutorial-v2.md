# Case study: porting a third-party LangChain RAG app

**App:** [pixegami/rag-tutorial-v2](https://github.com/pixegami/rag-tutorial-v2), about 970 GitHub stars. It's a widely copied tutorial RAG app: PDF loader, text splitter, Chroma, an LLM answer step, and an incremental "database update" step.
**Date:** 2026-09-28
**License note:** the repository has no license, so its code is not included here. This document describes the changes and results only.

## Method

1. **Baseline commit.** The app targets 2024-era LangChain, whose imports no longer exist. The baseline changed only what was needed to run it today:
   - LangChain 1.x imports;
   - local `bge-small-en-v1.5` embeddings instead of Bedrock or Ollama;
   - Claude (`claude-opus-5`) instead of Ollama, for both answers and the app's LLM-judged tests.

   It touched 5 files (+28/−18). Both of the app's own tests pass on it.
2. **ReceiptDB commit.** Chroma was replaced with `ReceiptVectorStore`. The diff is measured against the baseline, so it counts only the ReceiptDB change.
3. **Scenario.** The publisher releases a revised edition of `monopoly.pdf`, with page 3's starting money changed from $1,500 to $2,000. The app's own update step (`populate_database.py`) is re-run, and the question is asked again.

## Finding: the app's incremental update serves stale content

The app gives each chunk an ID of the form `source:page:chunk-index` and adds only chunks whose ID isn't already in Chroma. When the revised edition arrived:

```
Number of existing documents in DB: 40
👉 Adding new documents: 1
Response: 1500
```

The revised page produced four chunks instead of three. The app added only the fourth one, `monopoly.pdf:2:3`. It kept the three old chunks, including the `$1,500` text, because IDs `2:0` to `2:2` already existed. The index now mixes both editions, and the answer is still wrong. An ID scheme based on position can't detect that content changed.

## Result with ReceiptDB

| | Baseline (Chroma) | ReceiptDB, `version_by="source"` (default) | ReceiptDB, `version_by="page"` |
|---|---|---|---|
| Adoption diff | — | 2 files, **+12 / −27** lines. The app's manual ID-diffing logic is removed. | same; one extra keyword argument |
| Unchanged re-run | Skips existing IDs | No-op: **0** chunks embedded | No-op: **0** chunks embedded |
| Revised edition | 1 chunk added, 3 stale chunks kept | Whole file superseded: 23 chunks, 23 embeddings | **Only page 3 superseded: 3 chunks, 3 embeddings** |
| Embedding work on revision | 1 chunk | 4 chunks (20 unchanged chunks reuse vectors) | 4 chunks |
| Answers flagged | none | every answer that used any page of the file | **only answers that used the changed page** |
| Answer after revision | **1500** (wrong) | **$2,000** | **$2,000** |
| App's own tests | 2 passed | 2 passed | 2 passed |

In the page-level run, the three start-money answers were superseded: two queries plus the app's own Monopoly test. They had all drawn on the changed page. A hotel-rules answer, drawn from pages 2, 6 and 7, stayed **active**, as did the Ticket to Ride answer.

(Page numbers in this document are 1-based. The app's chunk IDs use pypdf's 0-based page index, so page 3 is `monopoly.pdf:2:*`.)

## Changes this drove in ReceiptDB

- **Versioned re-ingestion.** `add_documents(..., replace_sources=True)` treats each source in the batch as its complete current version. The new `superseded` status covers older versions and everything derived from them, and `last_superseded` reports the impact.
- **Page-level versioning.** `version_by="page"` (or a function of chunk metadata) splits each source into versioned parts under a stable file-level record. A changed or removed page supersedes only its own chunks and whatever was derived from them. Retracting the file still cascades through every page.
- **Embedding reuse.** A vector already computed by the same model for identical text is reused, so revising one page of a PDF doesn't re-embed the whole file.
- **Answers are events.** `record_answer` creates a separate record per call. Before the fix, identical answers collapsed into one record because of content-hash identity, so impact reports undercounted: 1 answer instead of 3.

## Limitations surfaced

- With the default `version_by="source"`, a change anywhere in a file supersedes every answer that used any part of it. That's conservative and over-reports impact. Use `version_by="page"` where the loader provides pages.
- An answer that drew on the changed page *and* others is superseded in full, even if the part it relied on didn't change. This is intentional: the model saw the old text.
- Reverting a source to an earlier, superseded version was refused at the time. It is accepted since: `put_sources(revert=...)` writes the reverted text as a new version under a tag the caller derives, as `receipt ingest`, the importers and the connectors do; `put_source` takes a new `version_tag` for the same, and refuses the superseded text without one.
- The app computes its own chunk IDs for citations. They still work, because they are carried through as metadata.
