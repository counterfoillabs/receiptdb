"""HNSW recall on real embeddings. Usage: python -m bench.real_embeddings [--passages 19000]

Corpus: unique SQuAD v1.1 train paragraphs (Wikipedia). Queries: real SQuAD questions.
Embeddings: BAAI/bge-small-en-v1.5 (384 dims), computed locally and cached in bench/.cache/.
Ingest goes through ReceiptDB's public batch API (derive_many + embed_many).
"""

import argparse
import json
import statistics
import time
from pathlib import Path

import numpy as np
import pyarrow.parquet as pq
from huggingface_hub import hf_hub_download

from receiptdb import Ledger, Policy
from receiptdb.embedders import SentenceTransformerEmbedder

CACHE = Path(__file__).parent / ".cache"
MODEL_NAME = "BAAI/bge-small-en-v1.5"
QUERY_PREFIX = "Represent this sentence for searching relevant passages: "  # bge's recommended query instruction


class CachedEmbedder:
    """bge-small with a disk cache, so reruns don't recompute ~19k passage embeddings."""

    def __init__(self):
        self._st = SentenceTransformerEmbedder(MODEL_NAME)
        self.model = self._st.model
        CACHE.mkdir(exist_ok=True)
        self._path = CACHE / "bge-small-squad.npz"
        self._cache = dict(np.load(self._path, allow_pickle=True)["items"].item()) if self._path.exists() else {}

    def embed_many(self, texts):
        todo = [t for t in texts if t not in self._cache]
        if todo:
            for t, v in zip(todo, self._st.embed_many(todo)):
                self._cache[t] = v
            np.savez(self._path, items=np.array(self._cache, dtype=object))
        return [list(self._cache[t]) for t in texts]

    def embed(self, text):
        return self.embed_many([text])[0]

    def embed_query(self, text):
        return self._st.embed(QUERY_PREFIX + text)


def load_squad(n_passages: int, n_queries: int):
    table = pq.read_table(hf_hub_download("rajpurkar/squad", "plain_text/train-00000-of-00001.parquet",
                                          repo_type="dataset"), columns=["title", "context", "question"])
    rows = table.to_pylist()
    passages, titles, seen = [], [], set()
    for r in rows:
        if r["context"] not in seen:
            seen.add(r["context"])
            passages.append(r["context"])
            titles.append(r["title"])
    passages, titles = passages[:n_passages], titles[:n_passages]
    kept = set(passages)
    questions = [r["question"] for r in rows if r["context"] in kept]
    rng = np.random.default_rng(0)
    return passages, titles, [questions[i] for i in rng.choice(len(questions), n_queries, replace=False)]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--passages", type=int, default=19_000)
    ap.add_argument("--queries", type=int, default=200)
    args = ap.parse_args()

    passages, titles, queries = load_squad(args.passages, args.queries)
    emb = CachedEmbedder()
    led = Ledger.connect(schema="receipt_bench_real")
    led.init_schema(reset=True)

    embed_t = time.perf_counter()
    emb.embed_many(passages)  # warm the cache so ingest timing measures ReceiptDB, not the model
    embed_s = time.perf_counter() - embed_t
    t = time.perf_counter()
    by_title: dict[str, list[int]] = {}
    for i, title in enumerate(titles):
        by_title.setdefault(title, []).append(i)
    chunk_ids = []
    for n, (title, idxs) in enumerate(by_title.items()):
        # Every 5th Wikipedia article is licensed non-commercially and every 3rd is low trust, so filters bite.
        labels = {"trust": "low" if n % 3 == 0 else "verified", "license": "cc-by-nc" if n % 5 == 0 else "internal"}
        src = led.put_source_ref(f"wiki://{title}", labels)
        chunk_ids += led.derive_many([{"kind": "chunk", "payload": passages[i], "inputs": [src],
                                       "transform": "squad:paragraph@1"} for i in idxs])
    led.embed_many(chunk_ids, emb)
    ingest_s = time.perf_counter() - t

    policies = {"default": None, "commercial + verified-only": Policy(min_trust="verified", commercial_use=True)}
    qvecs = [emb.embed_query(q) for q in queries]
    exact = {name: [[h.record_id for h in led.search_vector(v, emb.model, pol, 10)] for v in qvecs]
             for name, pol in policies.items()}
    t = time.perf_counter()
    led.create_ann_index(emb.model, 384)
    build_s = time.perf_counter() - t

    out = {"passages": len(passages), "articles": len(by_title), "queries": len(queries),
           "embed_passages_s (first run only)": round(embed_s, 1), "ingest_s": round(ingest_s, 1),
           "index_build_s": round(build_s, 1), "results": {}}
    for ef in (40, 100):
        led.ann_ef_search = ef
        for name, pol in policies.items():
            lat, recall, counts = [], [], []
            for v, truth in zip(qvecs, exact[name]):
                s = time.perf_counter()
                got = [h.record_id for h in led.search_vector(v, emb.model, pol, 10)]
                lat.append(1000 * (time.perf_counter() - s))
                recall.append(len(set(got) & set(truth)) / max(1, len(truth)))
                counts.append(len(got))
            out["results"][f"ef_search={ef}, {name}"] = {
                "p50_ms": round(float(np.percentile(lat, 50)), 2), "p95_ms": round(float(np.percentile(lat, 95)), 2),
                "recall@10": round(statistics.mean(recall), 3), "min_results": min(counts)}
    print(json.dumps(out, indent=2))
    Path(__file__).with_name("results-real.json").write_text(json.dumps(out, indent=2))
    led.close()


if __name__ == "__main__":
    main()
