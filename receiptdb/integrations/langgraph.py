"""LangGraph `BaseStore` backed by ReceiptDB.

Stability tier: **beta** (ADR-0013, docs/stability.md).

A drop-in for LangGraph's long-term memory store (`InMemoryStore`, `PostgresStore`), and so for what sits on
it (LangMem, a graph's `store`): every item gets a receipt, reads honour ReceiptDB's labels and access, an
update supersedes the item's earlier value (kept for history), a delete retracts it, and erasing a data subject
removes every item about them.

    store = ReceiptStore(ledger, index={"dims": 384, "embed": embeddings, "fields": ["text"]},
                         labels=lambda ns, key, value: {"readers": [f"user:{ns[1]}"], "subjects": [f"user:{ns[1]}"]},
                         policy=Policy(principals=("user:alice",)))
    store.put(("memories", "alice"), "diet", {"text": "vegetarian"})
    store.search(("memories", "alice"), query="dinner ideas", filter={"kind": "preference"})
    graph = builder.compile(store=store)

How items map onto the ledger:
- An item is a source at `langgraph://<name>/<namespace...>/<key>` (each part percent-encoded), holding its value
  as canonical JSON. Writing an equal value again changes nothing; a different one is a new version, and the
  earlier versions are superseded, with everything derived from them. A value held by an ingestion scanner is
  not served, and the earlier value stays in force until a reviewer releases it. `put` returns nothing, as
  `BaseStore`'s does, so a held value is a warning in the log; `on_held="raise"` raises `HeldValueError` after
  the batch commits instead, naming the items, so an agent (LangMem) knows the memory isn't saved (AY-19).
- A delete retracts the item (every version). A later put at the same key is a new version again: unlike an
  ingest, the store's caller writes on purpose. An erasure closes the key: nothing can be written there again
  (`ErasedSourceError`), so a relationship that starts over after one needs a new key or namespace. An erased
  value is refused at every key.
- With `index`, each indexed field's text is a chunk derived from the item, with its vector; a search with a
  `query` ranks items by their best chunk (as `InMemoryStore` does). Items with no indexed text are not returned
  by a query.
- `created_at` is the first version's time since the item was last deleted; `updated_at` the current value's.
- Labels come from `labels` (a dict, or a function of the namespace, key and value). Without them, an item is
  untrusted, restricted and of unknown provenance, as any unlabelled source. A namespace that names a person
  (`("memories", "alice@example.com")`) should label them as a subject: the URI then reaches the event log only
  as its hash, and erasing the subject erases the URI too.
- `filter` is evaluated here, after the ledger's policy, with `InMemoryStore`'s operators (`$eq`, `$ne`, `$gt`,
  `$gte`, `$lt`, `$lte`). TTLs are not supported (`supports_ttl = False`): validity windows are labels
  (`valid_to`), and a read never rewrites them.

Requires `pip install langgraph-checkpoint` (`receiptdb[langgraph]`).
"""

import asyncio
import dataclasses
import json
import logging
import threading
from collections.abc import Callable, Iterable
from datetime import datetime
from typing import Any
from urllib.parse import quote, unquote

from langgraph.store.base import (
    BaseStore,
    GetOp,
    IndexConfig,
    Item,
    ListNamespacesOp,
    MatchCondition,
    Op,
    PutOp,
    Result,
    SearchItem,
    SearchOp,
)
from langgraph.store.base.embed import ensure_embeddings, get_text_at_path, tokenize_path

from ..hashing import sha256_hex
from ..ledger import (
    ErasedSourceError,
    Ledger,
    Policy,
    ReceiptError,
    RetractedSourceError,
    SupersededSourceError,
    TaintedInputError,
    _label_where,
    attach_extensions,
    plural,
    record_id,
)

log = logging.getLogger("receiptdb.langgraph")

SCHEME = "langgraph://"
INDEX_TRANSFORM = "langgraph:index@1"
PAGE = 500  # rows read per round trip while a filter is applied here


class _Embedder:
    """A LangChain `Embeddings` (or what `ensure_embeddings` makes of a function) as ReceiptDB's embedder."""

    def __init__(self, embeddings, model: str):
        self._embeddings = embeddings
        self.model = model

    def embed(self, text: str) -> list[float]:
        return self._embeddings.embed_documents([text])[0]

    def embed_query(self, text: str) -> list[float]:
        return self._embeddings.embed_query(text)

    def embed_many(self, texts: list[str]) -> list[list[float]]:
        return self._embeddings.embed_documents(texts)


def _embedder(embed, model: str | None):
    if hasattr(embed, "embed") and isinstance(getattr(embed, "model", None), str):  # a ReceiptDB embedder
        return embed
    embeddings = ensure_embeddings(embed)
    for attr in ("model", "model_name", "model_id"):
        name = model or getattr(embeddings, attr, None)
        if isinstance(name, str) and name:
            return _Embedder(embeddings, name)
    raise ValueError("can't determine the embedding model's name; pass embedding_model=... "
                     "(receipts record which model produced each vector)")


def _canonical(value: dict) -> str:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"))


def _tag(at: datetime) -> str:
    """A version's tag from its time (`_put_again`)."""
    return f"put-{at.timestamp():.6f}"


def _matches(value: Any, cond: Any) -> bool:
    """`InMemoryStore`'s filter semantics: nested dicts match field by field, `$` keys are operators."""
    if isinstance(cond, dict):
        if any(k.startswith("$") for k in cond):
            return all(_operator(value, op, arg) for op, arg in cond.items())
        return isinstance(value, dict) and all(_matches(value.get(k), v) for k, v in cond.items())
    if isinstance(cond, (list, tuple)):
        return (isinstance(value, (list, tuple)) and len(value) == len(cond)
                and all(_matches(a, b) for a, b in zip(value, cond)))
    return value == cond


def _operator(value: Any, op: str, arg: Any) -> bool:
    if op == "$eq":
        return value == arg
    if op == "$ne":
        return value != arg
    if op not in ("$gt", "$gte", "$lt", "$lte"):
        raise ValueError(f"unsupported filter operator {op!r}")
    try:
        a, b = float(value), float(arg)
    except (TypeError, ValueError):
        return False  # a missing or non-numeric field doesn't compare (InMemoryStore raises)
    return {"$gt": a > b, "$gte": a >= b, "$lt": a < b, "$lte": a <= b}[op]


def _ns_match(cond: MatchCondition, ns: tuple[str, ...]) -> bool:
    path = tuple(cond.path)
    if len(ns) < len(path):
        return False
    pairs = zip(ns, path) if cond.match_type == "prefix" else zip(reversed(ns), reversed(path))
    return all(p == "*" or n == p for n, p in pairs)


class HeldValueError(ReceiptError):
    """A `put` whose value an ingestion scanner held (`ReceiptStore(on_held="raise")`): written and kept for review, not
    in force, so `get` returns the earlier value until someone releases it. `items` lists each as (namespace, key,
    record ID, the reason it was held)."""

    def __init__(self, items: list[tuple[tuple[str, ...], str, str, str | None]]):
        self.items = items
        named = "; ".join(f"{'/'.join(ns)}/{key} ({(reason or 'held').removeprefix('quarantine: ')})"
                          for ns, key, _, reason in items)
        super().__init__(f"held by a scanner, not in force until released: {named}")


class ReceiptStore(BaseStore):
    supports_ttl = False

    def __init__(
        self,
        ledger: Ledger | None = None,
        *,
        name: str = "default",
        index: IndexConfig | None = None,
        embedding_model: str | None = None,
        separate_index: bool = False,
        labels: dict | Callable[[tuple[str, ...], str, dict], dict] | None = None,
        policy: Policy | None = None,
        dsn: str | None = None,
        schema: str = "receipt",
        on_held: str = "warn",
    ):
        """
        Args:
            ledger: an existing `Ledger`; otherwise one is opened from `dsn` / $RECEIPTDB_DSN.
            name: the store's name in its items' URIs, so two stores can share a ledger.
            index: LangGraph's `IndexConfig` (`embed`, `fields`, `dims`): which fields are embedded for a
                `query`. `embed` may also be a ReceiptDB embedder. Without it, a search can't take a query.
            embedding_model: the model's name, recorded with each vector; detected from `embed` when it has one.
            separate_index: keep the store's vectors out of the ledger's main index (a model other than the
                documents'), as the memory API's `RECEIPTDB_MEMORY_EMBED_MODEL` does.
            labels: labels for each item, as a dict or a `(namespace, key, value) -> labels` function.
            policy: who reads, and under which label policy (default: `Policy()`, an anonymous reader).
            on_held: what a `put` whose value a scanner holds does: `warn` (a log line, as `BaseStore`'s `put` returns
                nothing) or `raise` (`HeldValueError` once the batch has committed: the held value is kept for review,
                the batch's other writes stand, and `get` still returns the earlier value).
        """
        if on_held not in ("warn", "raise"):
            raise ValueError("on_held is 'warn' or 'raise'")
        self.ledger = ledger or attach_extensions(Ledger.connect(dsn, schema))
        self.ledger.init_schema()
        if not name or "/" in name:
            raise ValueError("a store's name is one non-empty URI segment")
        self.name = name
        self.prefix = f"{SCHEME}{quote(name, safe='')}/"
        self.index_config = dict(index) if index else None
        self.embedder = _embedder(index["embed"], embedding_model) if index and index.get("embed") else None
        self.fields = [(p, tokenize_path(p) if p != "$" else p) for p in ((index or {}).get("fields") or ["$"])]
        self.separate_index = separate_index
        self._labels = labels or {}
        self.policy = policy
        self.on_held = on_held
        self._lock = threading.Lock()  # one connection: `abatch` runs `batch` on a thread, one at a time

    def with_policy(self, policy: Policy) -> "ReceiptStore":
        """The same store, read under another policy (another reader's principals, say)."""
        other = object.__new__(type(self))
        other.__dict__.update(self.__dict__)
        other.policy = policy
        return other

    # ------------------------------------------------------------------ naming

    def uri(self, namespace: tuple[str, ...], key: str) -> str:
        return self._ns_prefix(namespace) + quote(key, safe="")

    def _ns_prefix(self, namespace: tuple[str, ...]) -> str:
        return self.prefix + "".join(quote(part, safe="") + "/" for part in namespace)

    def _split(self, uri: str) -> tuple[tuple[str, ...], str]:
        parts = [unquote(p) for p in uri[len(self.prefix):].split("/")]
        return tuple(parts[:-1]), parts[-1]

    def _labels_for(self, namespace: tuple[str, ...], key: str, value: dict) -> dict:
        return dict(self._labels(namespace, key, value) if callable(self._labels) else self._labels)

    def _read_policy(self) -> Policy:
        return self.ledger._constrain(self.policy or Policy()) or Policy()

    # ------------------------------------------------------------------ batch

    def batch(self, ops: Iterable[Op]) -> list[Result]:
        """Reads first, then the writes (the last one per item wins), as LangGraph's stores order a batch: a read
        in a batch sees the store as it was before the batch's writes."""
        ops = list(ops)
        results: list[Result] = [None] * len(ops)
        puts: dict[tuple[tuple[str, ...], str], PutOp] = {}
        with self._lock:
            gets = [(i, op) for i, op in enumerate(ops) if isinstance(op, GetOp)]
            if gets:
                found = self._get_many([self.uri(op.namespace, op.key) for _, op in gets])
                for i, op in gets:
                    results[i] = found.get(self.uri(op.namespace, op.key))
            for i, op in enumerate(ops):
                if isinstance(op, SearchOp):
                    results[i] = self._search(op)
                elif isinstance(op, ListNamespacesOp):
                    results[i] = self._list_namespaces(op)
                elif isinstance(op, PutOp):
                    puts[(tuple(op.namespace), op.key)] = op
                elif not isinstance(op, GetOp):
                    raise ValueError(f"unknown operation {type(op).__name__}")
            if puts:
                self._write(list(puts.values()))
        return results

    async def abatch(self, ops: Iterable[Op]) -> list[Result]:
        return await asyncio.get_running_loop().run_in_executor(None, self.batch, list(ops))

    # ------------------------------------------------------------------ write

    def _write(self, puts: list[PutOp]) -> None:
        led = self.ledger
        indexed: list[tuple[str, str, PutOp]] = []  # (source id, uri, op) to index after the commit
        held: list[tuple[tuple[str, ...], str, str, str | None]] = []  # (namespace, key, record id, reason)
        with led.conn.transaction():
            for op in puts:
                uri = self.uri(op.namespace, op.key)
                if op.value is None:
                    if self._others(uri):  # nothing in force (never written, or deleted already): no retract event
                        led.retract(uri, "deleted from the store")
                    continue
                text = _canonical(op.value)
                labels = self._labels_for(tuple(op.namespace), op.key, op.value)
                try:
                    try:
                        rid = led.put_source(text, uri, labels)
                    except (SupersededSourceError, RetractedSourceError):
                        rid = self._put_again(text, uri, labels)
                except ErasedSourceError as e:
                    raise ErasedSourceError(f"store item {uri}: {self._erased(uri, e)}") from e
                row = led.conn.execute("SELECT status, status_reason FROM records WHERE id = %s", (rid,)).fetchone()
                status = row["status"]
                if status == "quarantined":
                    # Held by a scanner: the earlier value stays in force until a reviewer releases this one. Its
                    # index is written now, held with it, so the release makes it searchable (review AS-2).
                    log.warning("store item %s was not written: its new value is %s", rid[:10], status)
                    held.append((tuple(op.namespace), op.key, rid, row["status_reason"]))
                elif status != "active":  # held for an erasure, or stale: never served again
                    log.warning("store item %s was not written: its new value is %s", rid[:10], status)
                    continue
                elif self._others(uri, rid):
                    led.supersede(uri, rid, "updated in the store")
                if self.embedder is not None and op.index is not False:
                    indexed.append((rid, uri, op))
        if indexed:
            self._index(indexed)
        if held and self.on_held == "raise":
            raise HeldValueError(held)

    def _put_again(self, text: str, uri: str, labels: dict) -> str:
        """A value the ledger refuses as plain content at the URI (an earlier value again, or one put back after a
        delete) is a version of its own, tagged by its time. The tag is its row's `created_at` (the transaction's
        `now()`), so the same value written again finds the version in force and is the no-op or relabel a repeated
        write is, rather than a new version each time (review AS-1)."""
        led = self.ledger
        current = led.conn.execute(
            """SELECT id, created_at, version_tag FROM records WHERE kind = 'source' AND uri = %s AND status = 'active'
               AND content_hash = ANY(%s) ORDER BY created_at DESC LIMIT 1""",
            (uri, [sha256_hex(text), *led.hasher.forms(text)])).fetchone()
        if current is not None:
            # The version's own tag since migration 0030 (M6-27); its time's for one written before.
            tag = current["version_tag"] or _tag(current["created_at"])
            if record_id("source", text, [], f"source:{uri}#{tag}", None) == current["id"]:
                return led.put_source(text, uri, labels, version_tag=tag)
        return led.put_source(text, uri, labels, version_tag=_tag(led.now()))

    def _erased(self, uri: str, e: Exception) -> str:
        """Why a put was refused as erased, for the store's caller: the key is closed, or the value is."""
        closed = self.ledger.conn.execute(
            "SELECT 1 FROM records WHERE kind = 'source' AND status = 'erased' AND uri = ANY(%s) LIMIT 1",
            (self.ledger.hasher.forms(uri),)).fetchone() is not None
        if closed:
            return "its key was erased and takes no new value; write under a new key"
        return f"this value was erased and can't be written at any key ({e})"

    def _others(self, uri: str, rid: str = "") -> bool:
        """Whether a version of the item other than `rid` is one a retract or supersede changes (active or held by a
        scanner): otherwise they'd change nothing and still log an event."""
        return self.ledger.conn.execute(
            """SELECT 1 FROM records WHERE kind = 'source' AND uri = %s AND id <> %s
               AND status IN ('active', 'quarantined') LIMIT 1""", (uri, rid)).fetchone() is not None

    def _index(self, items: list[tuple[str, str, PutOp]]) -> None:
        """Each indexed field's text as a chunk of its item, with its vector. Idempotent: a chunk that exists is
        found again, and only chunks without a vector from the model are embedded, so a crash between the write and
        this step is repaired by writing the item again. Runs after the write commits: no row is locked while the
        model works."""
        led = self.ledger
        chunks: list[dict] = []
        for rid, uri, op in items:
            ns, key = tuple(op.namespace), op.key
            paths = self.fields if op.index is None else [(p, tokenize_path(p) if p != "$" else p) for p in op.index]
            meta = {"langgraph": {"store": self.name, "prefixes": [self._ns_prefix(ns[:n]) for n in range(len(ns) + 1)],
                                  "uri": uri}}
            for path, tokens in paths:
                for text in get_text_at_path(op.value, tokens):
                    if text.strip():
                        chunks.append({"kind": "chunk", "payload": text, "inputs": [rid], "transform": INDEX_TRANSFORM,
                                       "meta": {**meta, "langgraph": {**meta["langgraph"], "path": path, "key": key}}})
        if not chunks:
            return
        try:
            with led.conn.transaction():
                ids = list(dict.fromkeys(led.derive_many(chunks)))
                have = {r["parent"] for r in led.conn.execute(
                    """SELECT ed.parent FROM edges ed JOIN records e ON e.id = ed.child
                       WHERE ed.parent = ANY(%s) AND e.kind = 'embedding' AND e.embedding_model = %s
                         AND e.status IN ('active', 'quarantined')""", (ids, self.embedder.model))}
        except TaintedInputError:
            # Another writer superseded or deleted an item between its commit and this step (review AS-4): its
            # index would be withdrawn with it anyway. The others are indexed; the write itself stands.
            live = {r["id"] for r in led.conn.execute(
                "SELECT id FROM records WHERE id = ANY(%s) AND status IN ('active', 'quarantined')",
                ([rid for rid, _, _ in items],))}
            if len(live) == len(items):
                raise
            log.info("%s changed by another writer before they were indexed; skipped",
                     plural(len(items) - len(live), "store item"))
            if live:
                self._index([i for i in items if i[0] in live])
            return
        need = [i for i in ids if i not in have]
        if not need:
            return
        texts = led.opened_payloads(need)
        if any(texts.get(i) is None for i in need):  # sealed content that can't be opened: no embedding of its marker
            log.warning("%s can't be opened (a key destroyed, or not in the key store); not indexed",
                        plural(sum(texts.get(i) is None for i in need), "store item"))
            need = [i for i in need if texts.get(i) is not None]
            if not need:
                return
        many = getattr(self.embedder, "embed_many", None)  # optional on a ReceiptDB embedder
        batch = [texts[i] for i in need]
        vectors = many(batch) if many else [self.embedder.embed(t) for t in batch]  # no transaction open meanwhile
        with led.conn.transaction():
            for rid, vector in zip(need, vectors):
                led.put_embedding(rid, list(vector), self.embedder.model, index=not self.separate_index)

    # ------------------------------------------------------------------- read

    def _items(self, rows: list[dict], scores: dict[str, float] | None = None) -> dict[str, Item]:
        """Items for rows of current values (uri, payload, created_at), with each item's first-version time."""
        if not rows:
            return {}
        # A delete retracts the versions in force; earlier ones stay superseded, and don't count after it.
        first = {r["uri"]: r["first"] for r in self.ledger.conn.execute(
            """SELECT v.uri, min(v.created_at) AS first FROM records v
               CROSS JOIN LATERAL (SELECT max(d.status_changed_at) AS at FROM records d
                                   WHERE d.kind = 'source' AND d.uri = v.uri AND d.status = 'retracted') deleted
               WHERE v.kind = 'source' AND v.uri = ANY(%s) AND v.status IN ('active', 'superseded')
                 AND v.created_at > coalesce(deleted.at, '-infinity') GROUP BY v.uri""", ([r["uri"] for r in rows],))}
        out: dict[str, Item] = {}
        unopened = 0
        for r in rows:
            text = self.ledger._open(r["payload"])
            # Sealed content that can't be opened now (a key not in the key store, a value that doesn't decrypt) is
            # left out, as an item not there: its marker is no value (M5-56). Decided from the stored value.
            if self.ledger._unopened(r["payload"], text):
                unopened += 1
                continue
            try:
                value = json.loads(text)
            except ValueError:  # erased meanwhile
                log.warning("store item %s can't be read", r["id"][:10])
                continue
            ns, key = self._split(r["uri"])
            stamps = {"created_at": first.get(r["uri"], r["created_at"]), "updated_at": r["created_at"]}
            if scores is None:
                out[r["uri"]] = Item(value=value, key=key, namespace=ns, **stamps)
            else:
                out[r["uri"]] = SearchItem(ns, key, value, score=scores.get(r["uri"]), **stamps)
        if unopened:
            log.warning("%s left out of the read: their sealed value can't be opened now (a key not in the key store, "
                        "or a value that doesn't decrypt)", plural(unopened, "store item"))
        return out

    def _current_sql(self, where: str, params: dict) -> str:
        """The current value of each item matched by `where`, as the reader may see it."""
        conds = ["r.kind = 'source'", "r.status = 'active'", where, *_label_where(self._read_policy(), "r", params)]
        return f"""SELECT DISTINCT ON (r.uri) r.id, r.uri, r.payload, r.created_at FROM records r
                   WHERE {' AND '.join(conds)} ORDER BY r.uri, r.created_at DESC, r.id DESC"""

    def _get_many(self, uris: list[str]) -> dict[str, Item]:
        params = {"uris": list(dict.fromkeys(uris))}
        return self._items(self.ledger.conn.execute(self._current_sql("r.uri = ANY(%(uris)s)", params), params).fetchall())

    def _search(self, op: SearchOp) -> list[SearchItem]:
        if op.query:
            return self._query(op)
        prefix = self._ns_prefix(tuple(op.namespace_prefix))
        want = op.offset + op.limit
        kept: list[SearchItem] = []
        after: tuple[datetime, str] | None = None
        while len(kept) < want:  # newest first, a page at a time, the filter applied here
            params: dict = {"prefix": prefix, "n": PAGE}
            page = ""
            if after is not None:  # over the current values, so an item with two active versions (one held and
                page = "WHERE (cur.created_at, cur.id) < (%(at)s, %(aid)s)"  # released) is listed once (AS-3)
                params["at"], params["aid"] = after
            rows = self.ledger.conn.execute(
                f"""SELECT * FROM ({self._current_sql("starts_with(r.uri, %(prefix)s)", params)}) cur
                    {page} ORDER BY created_at DESC, id DESC LIMIT %(n)s""", params).fetchall()
            if not rows:
                break
            after = (rows[-1]["created_at"], rows[-1]["id"])
            items = self._items(rows, scores={})
            kept += [items[r["uri"]] for r in rows if r["uri"] in items
                     and (not op.filter or _matches(items[r["uri"]].value, op.filter))]
            if len(rows) < PAGE:
                break
        return kept[op.offset:want]

    def _query(self, op: SearchOp) -> list[SearchItem]:
        if self.embedder is None:
            raise ValueError("this store has no index: pass index={'embed': ..., 'fields': [...]} to search by query")
        policy = self.policy or Policy()
        meta = {"langgraph": {"store": self.name, "prefixes": [self._ns_prefix(tuple(op.namespace_prefix))]}}
        qvec = self.embedder.embed_query(op.query) if hasattr(self.embedder, "embed_query") else self.embedder.embed(op.query)
        want = op.offset + op.limit
        k = want * 2 + 5
        while True:
            hits = self.ledger.search_vector(qvec, self.embedder.model, dataclasses.replace(policy, kinds=("chunk",)),
                                             k, meta, side_index=self.separate_index)
            best: dict[str, float] = {}
            for h in hits:  # nearest first: an item's best chunk is its score (max pooling, as InMemoryStore)
                uri = (h.meta or {}).get("langgraph", {}).get("uri")
                if uri and uri not in best:
                    best[uri] = 1.0 - h.distance
            items = self._get_many(list(best))
            ranked = [SearchItem(i.namespace, i.key, i.value, i.created_at, i.updated_at, score=best[u])
                      for u, i in sorted(items.items(), key=lambda kv: -best[kv[0]])
                      if not op.filter or _matches(i.value, op.filter)]
            if len(ranked) >= want or len(hits) < k:
                return ranked[op.offset:want]
            k *= 4

    def _list_namespaces(self, op: ListNamespacesOp) -> list[tuple[str, ...]]:
        params = {"prefix": self.prefix}
        current = self._current_sql("starts_with(r.uri, %(prefix)s)", params)
        rows = self.ledger.conn.execute(
            f"SELECT DISTINCT regexp_replace(uri, '/[^/]*$', '') AS ns FROM ({current}) cur", params).fetchall()
        namespaces = set()
        for r in rows:
            ns, _ = self._split(r["ns"] + "/")
            if all(_ns_match(c, ns) for c in op.match_conditions or ()):
                namespaces.add(ns[:op.max_depth] if op.max_depth is not None else ns)
        return sorted(namespaces)[op.offset:op.offset + op.limit]

