"""Retrieval quality: vector vs keyword vs hybrid search. Usage: python -m bench.hybrid [--passages 5000]

Task: each real SQuAD v1.1 question should retrieve the paragraph it was written about. Reports
hit@1, hit@5 and mean reciprocal rank (MRR@10) per mode, overall and for questions containing an
exact token (a number or a capitalised name inside the question), where embeddings are expected
to be weakest. Embeddings: BAAI/bge-small-en-v1.5, cached by bench.real_embeddings.
"""

import argparse
import json
import random
import re
import statistics
import time
from pathlib import Path

import pyarrow.parquet as pq
from huggingface_hub import hf_hub_download

from receiptdb import Ledger, Policy

from .real_embeddings import CachedEmbedder

OUT = Path(__file__).parent / "results-hybrid.json"
EXACT = re.compile(r"\b\d[\d,.]*\b|(?<!^)(?<![.?!] )\b[A-Z][a-z]+(?: [A-Z][a-z]+)*")


def load(n_passages: int, n_queries: int, seed: int = 7):
    table = pq.read_table(hf_hub_download("rajpurkar/squad", "plain_text/train-00000-of-00001.parquet",
                                          repo_type="dataset"), columns=["context", "question"])
    passages, index, pairs = [], {}, []
    for r in table.to_pylist():
        if r["context"] not in index:
            if len(passages) >= n_passages:
                continue
            index[r["context"]] = len(passages)
            passages.append(r["context"])
        pairs.append((r["question"], index[r["context"]]))
    random.Random(seed).shuffle(pairs)
    return passages, pairs[:n_queries]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--passages", type=int, default=5000)
    ap.add_argument("--queries", type=int, default=1000)
    args = ap.parse_args()
    passages, queries = load(args.passages, args.queries)
    emb = CachedEmbedder()
    led = Ledger.connect(schema="receipt_bench_hybrid")
    led.init_schema(reset=True)
    t0 = time.perf_counter()
    src = led.put_source("squad", "bench://squad", {"trust": "verified", "license": "public"})
    ids = []
    for i in range(0, len(passages), 1000):
        ids += led.derive_many([{"kind": "chunk", "payload": p, "inputs": [src], "transform": "squad:paragraph@1"}
                                for p in passages[i:i + 1000]])
    for i in range(0, len(ids), 1000):
        led.embed_many(ids[i:i + 1000], emb)
    print(f"ingested {len(ids)} passages in {time.perf_counter() - t0:.1f}s")
    led.create_ann_index(emb.model, 384)

    exact = [bool(EXACT.search(q)) for q, _ in queries]
    qvecs = [emb.embed_query(q) for q, _ in queries]  # encode once, reuse for every mode
    results = {}
    for mode in ("vector", "keyword", "hybrid"):
        ranks, lat = [], []
        for (q, truth), qv in zip(queries, qvecs):
            t = time.perf_counter()
            hits = (led.search_vector(qv, emb.model, Policy(), 10) if mode == "vector"
                    else led.search_hybrid(q, qv, emb.model, Policy(), 10, mode=mode))
            lat.append((time.perf_counter() - t) * 1000)
            got = [h.record_id for h in hits]
            ranks.append(got.index(ids[truth]) + 1 if ids[truth] in got else None)

        def score(sel):
            rs = [r for r, s in zip(ranks, sel) if s]
            return {"n": len(rs), "hit@1": round(sum(r == 1 for r in rs) / len(rs), 3),
                    "hit@5": round(sum(bool(r and r <= 5) for r in rs) / len(rs), 3),
                    "mrr@10": round(sum(1 / r for r in rs if r) / len(rs), 3)}
        results[mode] = {"all": score([True] * len(ranks)), "exact_terms": score(exact),
                         "p50_ms": round(statistics.median(lat), 1), "p95_ms": round(sorted(lat)[int(len(lat) * .95)], 1)}
        print(mode, json.dumps(results[mode]))
    OUT.write_text(json.dumps({"passages": len(ids), "queries": len(queries), "model": emb.model,
                               "results": results}, indent=2) + "\n")
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
