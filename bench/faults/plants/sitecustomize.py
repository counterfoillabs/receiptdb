"""Planted bugs for the fault harness (M5-46): each breaks an invariant, so a run shows the checker sees it.

**Why guarded twice.** Python imports any `sitecustomize` on the path at start, so this file acts only when the
harness puts this directory on the server's `PYTHONPATH` (a plant run, `server.ServerConfig.env`) *and* names a plant
in `RECEIPTDB_FAULTS_PLANT`; an unknown name is refused (the server exits) rather than ignored, so a typo can't make a
plant run pass as clean, and the harness checks the name against `KNOWN` before it starts the server too. Nothing in
the product imports this file, the package's wheel doesn't ship `bench/`, and CI asserts the converse: every plant's
case must fail its checker with exactly its invariants, and a plant run that passes fails the step (the design's
"What runs where"; `tests/test_fault_histories.py`).

| plant                      | what it does                                                              | breaks      |
|----------------------------|---------------------------------------------------------------------------|-------------|
| `erase_vectors_first`      | an erasure by URI deletes the family's vectors on a side connection and   | E1          |
|                            | commits, then runs the real erasure: two transactions where the product   |             |
|                            | has one, so a cut between leaves the vectors gone and the records whole;  |             |
|                            | with `RECEIPTDB_FAULTS_PLANT_HOLD` it holds that window open until a cut  |             |
|                            | lands (the randomized run's)                                              |             |
| `erase_keeps_vector_store` | the erasure puts the durable vector copies back in its own transaction    | E1, E2      |
| `erase_keeps_meta`         | the erasure puts each record's metadata back in its own transaction       | E1, E2      |
| `erase_ack_early`          | the erasure runs as a dry run (rolled back) and the API answers 200 with  | E1, E2, E6  |
|                            | its certificate                                                           |             |
| `fail_after_commit`        | the erasure commits, then the API answers 409 `CascadeContention`, which  | E3          |
|                            | says nothing changed                                                      |             |
| `stale_cache`              | the API answers record reads (get, explain, lineage) from a per-process  | E4          |
|                            | cache for 5 s, which an erasure doesn't invalidate                        |             |
| `retract_skips_memory`     | a retraction puts the memories it reached back to active in its own      | R2          |
|                            | transaction                                                               |             |
| `relabel_two_txns`         | a relabel by URI writes the source's license on a side connection and    | R2          |
|                            | commits, then runs the real relabel: two transactions where the product   |             |
|                            | has one, so a cut in the second leaves the source relabelled, the rest not |             |

E0 and E5 have no plant here: E5's is the asynchronous failover (piece 8a), E0's would be a read path that returns a
tombstone's payload, which no single change to the product makes without also breaking E1 (the unit tests show both
fire on hand-made histories). E6's lock plant, `erase_no_lock`, is piece 2's. The two R plants are the design's (it
named them for piece 2); piece 7 built them so its lifecycle cases' checker (`lifecycle.py`) is shown to catch a
partial operation on a real server too.
"""

import os

PLANT = os.environ.get("RECEIPTDB_FAULTS_PLANT", "")
KNOWN = ("erase_vectors_first", "erase_keeps_vector_store", "erase_keeps_meta", "erase_ack_early",
         "fail_after_commit", "stale_cache", "retract_skips_memory", "relabel_two_txns")

if PLANT and PLANT not in KNOWN:
    raise SystemExit(f"RECEIPTDB_FAULTS_PLANT={PLANT!r}: not a plant ({', '.join(KNOWN)})")

if PLANT == "erase_vectors_first":
    import time

    import psycopg
    from psycopg import sql

    from receiptdb import ledger as _ledger

    _erase = _ledger.Ledger.erase

    def erase(self, *, uri=None, **kw):
        if uri is not None and not kw.get("dry_run"):
            schema = os.environ.get("RECEIPTDB_SCHEMA", "receipt")
            with psycopg.connect(os.environ["RECEIPTDB_DIRECT_DSN"], autocommit=True) as c:
                c.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(schema)))
                c.execute("DELETE FROM vectors WHERE id IN (SELECT id FROM records WHERE (kind = 'source' AND uri = %(u)s)"
                          " OR origins @> ARRAY[%(u)s]::text[])", {"u": uri})
            if hold := float(os.environ.get("RECEIPTDB_FAULTS_PLANT_HOLD", "0")):
                # The randomized run's window (`erasure_cut.HELD_PLANTS`), held open until a cut lands in it: the
                # request's own connection polled until the cut breaks it, so the real erasure never starts (an
                # `info`, the vectors gone, the records whole), or for `hold` seconds at most, or until the faults
                # are over (RECEIPTDB_FAULTS_PLANT_CALM exists: the settling erases run unheld). No cut: the erasure
                # runs and makes the document whole. A fixed gap shorter than an erasure misses most cuts, and a cut
                # that misses the window leaves nothing to catch.
                end, calm = time.monotonic() + hold, os.environ.get("RECEIPTDB_FAULTS_PLANT_CALM", "")
                while time.monotonic() < end and not (calm and os.path.exists(calm)):
                    self.conn.execute("SELECT pg_sleep(0.05)")
            else:
                time.sleep(float(os.environ.get("RECEIPTDB_FAULTS_PLANT_GAP", "0.05")))  # the window a cut lands in
        return _erase(self, uri=uri, **kw)

    _ledger.Ledger.erase = erase

if PLANT == "erase_keeps_vector_store":
    from receiptdb import ledger as _ledger

    _apply = _ledger.Ledger._erase_apply

    def _erase_apply(self, batch, reason):
        ids = [r["id"] for r in batch]
        kept = self.conn.execute("SELECT id, model, data FROM vector_store WHERE id = ANY(%s)", (ids,)).fetchall()
        history = _apply(self, batch, reason)  # the status history's reasons, which the erasure collects (GB-1)
        with self.conn.cursor() as cur:
            cur.executemany("INSERT INTO vector_store (id, model, data) VALUES (%s, %s, %s)",
                            [(r["id"], r["model"], r["data"]) for r in kept])
        return history

    _ledger.Ledger._erase_apply = _erase_apply

if PLANT == "erase_keeps_meta":
    import json

    from receiptdb import ledger as _ledger

    _apply_m = _ledger.Ledger._erase_apply

    def _erase_apply_m(self, batch, reason):
        ids = [r["id"] for r in batch]
        kept = self.conn.execute("SELECT id, meta FROM records WHERE id = ANY(%s)", (ids,)).fetchall()
        history = _apply_m(self, batch, reason)
        with self.conn.cursor() as cur:
            cur.executemany("UPDATE records SET meta = %s::jsonb WHERE id = %s",
                            [(json.dumps(r["meta"]), r["id"]) for r in kept])
        return history

    _ledger.Ledger._erase_apply = _erase_apply_m

if PLANT == "erase_ack_early":
    from receiptdb import ledger as _ledger

    _erase_d = _ledger.Ledger.erase

    def erase_d(self, **kw):
        # The acknowledgement without the work: the erasure previewed and rolled back, its certificate answered 200.
        return _erase_d(self, **{**kw, "dry_run": True})

    _ledger.Ledger.erase = erase_d

if PLANT == "fail_after_commit":
    from receiptdb import ledger as _ledger

    _erase_f = _ledger.Ledger.erase

    def erase_f(self, **kw):
        if kw.get("dry_run"):
            return _erase_f(self, **kw)
        # On a connection of its own, so it commits in both pooler modes (a raise would roll back the request's own)
        side = _ledger.Ledger.connect(os.environ["RECEIPTDB_DIRECT_DSN"], os.environ.get("RECEIPTDB_SCHEMA", "receipt"))
        try:
            cert = _erase_f(side, **kw)
        finally:
            side.close()
        if cert.records:
            raise _ledger.CascadeContentionError("planted: committed, then told the caller nothing changed")
        return cert

    _ledger.Ledger.erase = erase_f

if PLANT == "stale_cache":
    import time

    from starlette.requests import Request
    from starlette.responses import Response

    from receiptdb import server as _server

    _create = _server.create_app

    def create_app(*args, **kw):
        app = _create(*args, **kw)
        cache: dict = {}

        @app.middleware("http")
        async def stale(request: Request, call_next):
            key = request.url.path
            if request.method != "GET" or not key.startswith("/v1/records/"):
                return await call_next(request)
            hit = cache.get(key)
            if hit and time.monotonic() - hit[0] < 5.0:
                return Response(hit[1], status_code=hit[2], media_type="application/json")
            response = await call_next(request)
            body = b"".join([chunk async for chunk in response.body_iterator])
            cache[key] = (time.monotonic(), body, response.status_code)
            return Response(body, status_code=response.status_code, media_type="application/json")
        return app

    _server.create_app = create_app

if PLANT == "retract_skips_memory":
    from receiptdb import ledger as _ledger

    _cascade = _ledger.Ledger._cascade

    def _cascade_r(self, seed_sql, params, new_status, reason, op, dry_run, **kw):
        if op != "retract":
            return _cascade(self, seed_sql, params, new_status, reason, op, dry_run, **kw)
        # `link` is given the IDs of the changed records of one kind (`link_kind`, M5-45). The retract passes no link
        # of its own, so the plant takes the hook with the memories' kind.
        if kw.get("link") is not None:
            raise RuntimeError("retract_skips_memory: the retract passes a link of its own now; the plant needs updating")
        kw.pop("link", None)
        kw.pop("link_kind", None)

        def put_back(memories):  # inside the cascade's transaction, after its updates: committed with them
            self.conn.execute("UPDATE records SET status = 'active', status_reason = NULL WHERE id = ANY(%s)",
                              (memories,))

        return _cascade(self, seed_sql, params, new_status, reason, op, dry_run, link=put_back, link_kind="memory",
                        **kw)

    _ledger.Ledger._cascade = _cascade_r

if PLANT == "relabel_two_txns":
    import time

    import psycopg
    from psycopg import sql

    from receiptdb import labels as _labels
    from receiptdb import ledger as _ledger

    _relabel = _ledger.Ledger.relabel

    def relabel(self, uri, labels, reason, *, prefix=None):
        if uri is not None and "license" in labels:
            schema = os.environ.get("RECEIPTDB_SCHEMA", "receipt")
            with psycopg.connect(os.environ["RECEIPTDB_DIRECT_DSN"], autocommit=True) as c:
                c.execute(sql.SQL("SET search_path = {}").format(sql.Identifier(schema)))
                c.execute("UPDATE records SET own_labels = own_labels || jsonb_build_object('license', %(l)s::text), "
                          "license = %(l)s, license_rank = %(r)s WHERE kind = 'source' AND uri = %(u)s",
                          {"l": labels["license"], "r": _labels.LICENSE_RANKS[labels["license"]], "u": uri})
            time.sleep(float(os.environ.get("RECEIPTDB_FAULTS_PLANT_GAP", "0.05")))
        return _relabel(self, uri, labels, reason, prefix=prefix)

    _ledger.Ledger.relabel = relabel
