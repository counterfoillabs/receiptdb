"""The authorization engine's reconcile, measured (roadmap M4-06, ADR-0025 point 5), against the local SpiceDB and
OpenFGA (`make up`). Usage:
    python -m bench.authz [--documents 1000] [--engine spicedb|openfga|both] [--out bench/results-authz.json]
Needs ReceiptDB Enterprise installed (`make install-ee`) and Postgres; it issues itself a throwaway licence, as the
Enterprise tests do, so no real key is involved.

A connector of `--documents` documents synced with `--engine-readers 'document:{remote_id}'`: each readable by one of
twenty groups and by one user of its own, the groups of five users each. The sync reads every document's readers from
the engine (two lookups a document, one expansion a group per pass); then the watcher's reconcile reads them all
again. Each row reports the sync's and the reconcile's time, per document, and the engine requests each made per
document (counted at the HTTP transport), so the daily reconcile's cost at a deployment's size is the per-document
figure times its documents. Writes bench/results-authz.json.
"""

import argparse
import hashlib
import json
import os
import sys
import time
import uuid
from pathlib import Path

import httpx

SCHEMA = "receipt_bench_authz"
OUT = Path(__file__).parent / "results-authz.json"
SPICEDB = os.environ.get("RECEIPTDB_TEST_SPICEDB_URL", "http://127.0.0.1:54443")
OPENFGA = os.environ.get("RECEIPTDB_TEST_OPENFGA_URL", "http://127.0.0.1:54480")
GROUPS, MEMBERS = 20, 5


class Counting(httpx.BaseTransport):
    def __init__(self):
        self.inner, self.n = httpx.HTTPTransport(), 0

    def handle_request(self, request):
        self.n += 1
        return self.inner.handle_request(request)


def docs(n: int, tag: str):
    from receiptdb_ee.connectors.base import Gone, RemoteDocument

    class Docs:
        name = "bench"

        def __init__(self):
            self.ids = [f"d{i}-{tag}" for i in range(n)]

        def _doc(self, rid):
            text = f"Document {rid} of the reconcile benchmark."
            return RemoteDocument(id=rid, uri=f"bench://{rid}", title=rid,
                                  version=hashlib.sha256(text.encode()).hexdigest(), readers=["*"])

        def list_documents(self):
            yield from (self._doc(r) for r in self.ids)

        def get_document(self, rid, within=None):
            return self._doc(rid) if rid in self.ids else Gone(rid)

        def fetch_text(self, doc):
            return f"Document {doc.id} of the reconcile benchmark."
    return Docs()


def relationships(kind: str, n: int, tag: str) -> None:
    """Twenty groups of five, each document readable by one group and one user of its own."""
    if kind == "spicedb":
        from ee_tests_engines import SPICEDB_SCHEMA
        http = httpx.Client(base_url=SPICEDB, headers={"Authorization": "Bearer receipt"}, timeout=30)
        http.post("/v1/schema/write", json={"schema": SPICEDB_SCHEMA}).raise_for_status()

        def rel(rt, rid, r, st, sid, srel=None):
            return {"operation": "OPERATION_TOUCH", "relationship": {
                "resource": {"objectType": rt, "objectId": rid}, "relation": r,
                "subject": {"object": {"objectType": st, "objectId": sid}, **({"optionalRelation": srel} if srel else {})}}}
        ups = [rel("group", f"g{g}-{tag}", "member", "user", f"u{g}x{m}-{tag}") for g in range(GROUPS) for m in range(MEMBERS)]
        ups += [r for i in range(n) for r in (rel("document", f"d{i}-{tag}", "viewer", "group", f"g{i % GROUPS}-{tag}", "membership"),
                                               rel("document", f"d{i}-{tag}", "viewer", "user", f"own{i}-{tag}"))]
        for k in range(0, len(ups), 500):
            http.post("/v1/relationships/write", json={"updates": ups[k:k + 500]}).raise_for_status()
        return
    from ee_tests_engines import OPENFGA_MODEL
    http = httpx.Client(base_url=OPENFGA, timeout=30)
    store = http.post("/stores", json={"name": "bench"}).json()["id"]
    model = http.post(f"/stores/{store}/authorization-models", json=OPENFGA_MODEL).json()["authorization_model_id"]
    os.environ.update(RECEIPTDB_AUTHZ_STORE=store, RECEIPTDB_AUTHZ_MODEL=model)
    tuples = [(f"user:u{g}x{m}-{tag}", "member", f"group:g{g}-{tag}") for g in range(GROUPS) for m in range(MEMBERS)]
    tuples += [t for i in range(n) for t in ((f"group:g{i % GROUPS}-{tag}#member", "view", f"document:d{i}-{tag}"),
                                              (f"user:own{i}-{tag}", "view", f"document:d{i}-{tag}"))]
    for k in range(0, len(tuples), 100):  # OpenFGA's write takes at most 100 tuples
        http.post(f"/stores/{store}/write", json={"writes": {"tuple_keys": [
            {"user": u, "relation": r, "object": o} for u, r, o in tuples[k:k + 100]]}}).raise_for_status()


def run(kind: str, n: int) -> dict:
    from receiptdb import HashEmbedder, Ledger
    from receiptdb_ee import authz, authz_watch
    from receiptdb_ee.connectors import SyncEngine
    from receiptdb_ee.engine_readers import EngineReaders, Template

    os.environ.update(RECEIPTDB_AUTHZ_ENGINE=kind, RECEIPTDB_AUTHZ_URL=SPICEDB if kind == "spicedb" else OPENFGA,
                      RECEIPTDB_AUTHZ_GROUP_RELATION="membership" if kind == "spicedb" else "member")
    if kind == "spicedb":
        os.environ["RECEIPTDB_AUTHZ_TOKEN"] = "receipt"
    tag = uuid.uuid4().hex[:6]
    relationships(kind, n, tag)
    counting = Counting()
    authz.HTTP_TRANSPORT = counting
    adapter = authz.from_env().engine
    led = Ledger.connect(schema=SCHEMA)
    led.init_schema(reset=True)
    started = time.perf_counter()
    report = SyncEngine(led, docs(n, tag), HashEmbedder(), engine=EngineReaders(adapter, "view"),
                        engine_template=Template.parse("document:{remote_id}", adapter)).sync()
    sync_s, sync_calls = time.perf_counter() - started, counting.n
    assert len(report.added) == n and not report.errors, report.summary()
    w = authz_watch.Watcher(lambda s: Ledger.connect(schema=s), led.schema(), adapter, poll=3600)
    w._begin()
    counting.n = 0
    started = time.perf_counter()
    w.reconcile("the benchmark")
    rec_s, rec_calls = time.perf_counter() - started, counting.n
    w.close()
    led.close()
    return {"engine": kind, "documents": n, "groups": GROUPS, "sync_seconds": round(sync_s, 2),
            "sync_ms_per_document": round(1000 * sync_s / n, 2), "sync_requests_per_document": round(sync_calls / n, 2),
            "reconcile_seconds": round(rec_s, 2), "reconcile_ms_per_document": round(1000 * rec_s / n, 2),
            "reconcile_requests_per_document": round(rec_calls / n, 2)}


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--documents", type=int, default=1000)
    ap.add_argument("--engine", choices=["spicedb", "openfga", "both"], default="both")
    ap.add_argument("--out", type=Path, default=OUT)
    args = ap.parse_args()
    root = Path(__file__).resolve().parents[1]
    sys.path[:0] = [str(root / "ee" / "tests"), str(root / "tests")]
    import importlib
    sys.modules["ee_tests_engines"] = importlib.import_module("engines")
    from bench.harness import licensed
    licensed("connectors")
    rows = [run(k, args.documents) for k in (["spicedb", "openfga"] if args.engine == "both" else [args.engine])]
    for r in rows:
        print(json.dumps(r))
    args.out.write_text(json.dumps({"rows": rows}, indent=2) + "\n")


if __name__ == "__main__":
    main()
