"""The hosted Pinecone index for the importer's live validation (the maintainers' record): create it, seed it, change or delete a point, tear it
down. Talks to Pinecone's REST API with `RECEIPTDB_IMPORT_API_KEY` (never printed); the index host is printed, it isn't
a secret. Not a benchmark: kept in `bench/` beside the other live-run helpers.

    python -m bench.pinecone_seed create      # a dense serverless index, 384 dimensions, cosine, aws us-east-1
    python -m bench.pinecone_seed seed        # 150 points in the default namespace, 100 in `team-a`; 3 without text
    python -m bench.pinecone_seed change ID   # a new text and vector for one point (the import's supersede check)
    python -m bench.pinecone_seed delete ID   # one point gone (the import's `--prune` check)
    python -m bench.pinecone_seed teardown    # delete the index

A point of the wrong dimension can't be seeded: Pinecone refuses it at the upsert, so the importer's skip of one is
tested against Pinecone Local only.
"""
import os
import sys
import time

import httpx

API = "https://api.pinecone.io"
VERSION = "2025-04"
INDEX = os.environ.get("PINECONE_INDEX", "receipt-validation")
DIM = 384
NAMESPACES = {"": 150, "team-a": 100}
NO_TEXT = {"doc-007", "doc-042", "team-a-013"}  # listed by the import as skipped
TOPICS = ["the merger", "the quarterly forecast", "the security review", "the hiring plan", "the office move",
          "the supplier contract", "the product launch", "the board meeting", "the audit findings", "the pricing change"]


def client(base: str) -> httpx.Client:
    key = os.environ.get("RECEIPTDB_IMPORT_API_KEY")
    if not key:
        sys.exit("RECEIPTDB_IMPORT_API_KEY is not set (source ~/.config/counterfoil/validation.env)")
    return httpx.Client(base_url=base, headers={"Api-Key": key, "X-Pinecone-API-Version": VERSION}, timeout=60)


def host() -> str:
    with client(API) as c:
        r = c.get(f"/indexes/{INDEX}")
        r.raise_for_status()
        return r.json()["host"]


def text(rid: str, n: int, version: int = 1) -> str:
    topic = TOPICS[n % len(TOPICS)]
    return f"Note {rid} (version {version}) about {topic}: owners, dates and the next step for {topic}."


def embed(texts: list[str]) -> list[list[float]]:
    from receiptdb.embedders import embedder_from_spec
    return embedder_from_spec("BAAI/bge-small-en-v1.5").embed_many(texts)


def create() -> None:
    with client(API) as c:
        if c.get(f"/indexes/{INDEX}").status_code == 404:
            c.post("/indexes", json={"name": INDEX, "dimension": DIM, "metric": "cosine", "vector_type": "dense",
                                     "spec": {"serverless": {"cloud": "aws", "region": "us-east-1"}}}).raise_for_status()
        for _ in range(60):
            d = c.get(f"/indexes/{INDEX}").json()
            if d.get("status", {}).get("ready"):
                print(f"index {INDEX} ready: dimension {d['dimension']}, {d['metric']}, host {d['host']}")
                return
            time.sleep(2)
        sys.exit("the index was not ready after two minutes")


def points(ns: str, count: int) -> list[dict]:
    prefix = "team-a" if ns else "doc"
    ids = [f"{prefix}-{i:03d}" for i in range(count)]
    vectors = embed([text(rid, i) for i, rid in enumerate(ids)])
    return [{"id": rid, "values": v, "metadata": {"topic": TOPICS[i % len(TOPICS)],
                                                   **({} if rid in NO_TEXT else {"text": text(rid, i)})}}
            for i, (rid, v) in enumerate(zip(ids, vectors))]


def seed() -> None:
    with client(f"https://{host()}") as c:
        for ns, count in NAMESPACES.items():
            ps = points(ns, count)
            for i in range(0, len(ps), 50):
                c.post("/vectors/upsert", json={"vectors": ps[i:i + 50], "namespace": ns}).raise_for_status()
            print(f"namespace {ns or '(default)'}: {count} points upserted, {sum('text' not in p['metadata'] for p in ps)} without text")
        time.sleep(10)  # serverless indexes are eventually consistent
        print(c.post("/describe_index_stats", json={}).json().get("namespaces"))


def one(rid: str, op: str) -> None:
    ns = "team-a" if rid.startswith("team-a") else ""
    with client(f"https://{host()}") as c:
        if op == "delete":
            c.post("/vectors/delete", json={"ids": [rid], "namespace": ns}).raise_for_status()
        else:
            t = text(rid, int(rid.rsplit("-", 1)[1]), version=2)
            c.post("/vectors/upsert", json={"vectors": [{"id": rid, "values": embed([t])[0], "metadata": {"text": t}}],
                                           "namespace": ns}).raise_for_status()
    print(f"{op}: {rid} in namespace {ns or '(default)'}")


def teardown() -> None:
    with client(API) as c:
        r = c.delete(f"/indexes/{INDEX}")
        print(f"delete {INDEX}: HTTP {r.status_code}")


if __name__ == "__main__":
    cmd, *rest = sys.argv[1:] or ["help"]
    if cmd == "create":
        create()
    elif cmd == "seed":
        seed()
    elif cmd in ("change", "delete") and rest:
        one(rest[0], cmd)
    elif cmd == "teardown":
        teardown()
    else:
        sys.exit(__doc__)
