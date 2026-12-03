"""Area 2 and 3: statements (round trips) per API operation, counted in-process through the real app.
Counts cursor executes, COPY blocks and transaction/savepoint begin+end (each a round trip). Also flags
statements repeated per item (N+1): the same SQL text run more than 3 times in one request.
    RECEIPTDB_HUNT=1 python -m tests.hunt.probe_round_trips
Cost column: round trips x 0.3 ms (a Postgres server on another machine)."""

from fastapi.testclient import TestClient

from receiptdb import HashEmbedder, Ledger
import receiptdb.server as server
from tests import isolation

isolation.install()

EMB = HashEmbedder()
SCHEMA = "receipt_test_hunt_rt"
H = {"Authorization": "Bearer k"}
L = {"trust": "verified", "license": "internal"}


from tests.helpers import RoundTrips as Counter  # noqa: E402


def main() -> None:
    led = Ledger.connect(schema=SCHEMA)
    led.init_schema(reset=True)
    src0 = led.put_source("warm", "doc://warm", L)
    warm = led.derive_many([{"kind": "chunk", "payload": f"warm {i}", "inputs": [src0], "transform": "t@1"} for i in range(50)])
    led.embed_many(warm, EMB)
    led.close()
    counter = Counter()
    counter.install()
    rows = []
    with TestClient(server.create_app(schema=SCHEMA, api_key="k")) as api:
        def post(path, body):
            r = api.post(path, json=body, headers=H)
            assert r.status_code == 200, (path, r.status_code, r.text[:300])
            return r.json()
        state = {}
        ops = [
            ("POST /v1/sources", lambda: state.update(src=post("/v1/sources", {"uri": "doc://a", "text": "alpha doc", "labels": L})["id"])),
            ("POST /v1/records (one chunk)", lambda: state.update(c1=post("/v1/records", {"kind": "chunk", "payload": "alpha one",
                                                                                           "inputs": [state["src"]], "transform": "t@1"})["id"])),
            ("POST /v1/embeddings (one vector)", lambda: post("/v1/embeddings", {"model": EMB.model, "items": [
                {"record_id": state["c1"], "vector": EMB.embed("alpha one")}]})),
            ("POST /v1/records/batch (50 chunks)", lambda: state.update(batch=post("/v1/records/batch", {"items": [
                {"kind": "chunk", "payload": f"alpha {i}", "inputs": [state["src"]], "transform": "t@1"} for i in range(50)]})["ids"])),
            ("POST /v1/embeddings (50 vectors)", lambda: post("/v1/embeddings", {"model": EMB.model, "items": [
                {"record_id": i, "vector": EMB.embed(f"alpha {n}")} for n, i in enumerate(state["batch"])]})),
            ("POST /v1/search (vector)", lambda: post("/v1/search", {"vector": EMB.embed("alpha"), "model": EMB.model, "k": 5})),
            ("POST /v1/search (hybrid)", lambda: post("/v1/search", {"vector": EMB.embed("alpha"), "model": EMB.model, "k": 5,
                                                                      "query": "alpha", "mode": "hybrid"})),
            ("POST /v1/answers", lambda: state.update(ans=post("/v1/answers", {"question": "q", "answer": "a", "transform": "a@1",
                                                                                "inputs": state["batch"][:2]})["id"])),
            ("GET /v1/records/{id}", lambda: api.get(f"/v1/records/{state['c1']}", headers=H).json()),
            ("GET /v1/records/{id}/explain", lambda: api.get(f"/v1/records/{state['ans']}/explain", headers=H).json()),
            ("GET /v1/records (list 50)", lambda: api.get("/v1/records", params={"limit": 50}, headers=H).json()),
            ("POST /v1/relabel", lambda: post("/v1/relabel", {"uri": "doc://a", "labels": {"readers": ["group:x"]}, "reason": "r"})),
            ("POST /v1/retract", lambda: post("/v1/retract", {"uri": "doc://a", "reason": "r"})),
            ("GET /v1/followups", lambda: api.get("/v1/followups", headers=H).json()),
            ("GET /v1/events", lambda: api.get("/v1/events", headers=H).json()),
        ]
        for name, fn in ops:
            _, n, repeated = counter.measure(fn)
            rows.append((name, n, repeated))
    print(f"{'operation':38} {'round trips':>11} {'at 0.3 ms':>9}")
    for name, n, repeated in rows:
        print(f"{name:38} {n:11} {n * 0.3:8.1f}ms" + "".join(f"\n      x{k}: {s}" for k, s in repeated))
    isolation.drop_schemas()


if __name__ == "__main__":
    main()
