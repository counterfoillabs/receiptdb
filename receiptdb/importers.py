"""Import from another vector store: `receipt import qdrant http://localhost:6333 --collection docs --model <name>`, or
`import_points(ledger, QdrantReader(url, "docs"), model)`. Pinecone, Weaviate, Qdrant and plain pgvector (roadmap
M3-16); Elasticsearch, OpenSearch and Chroma (M4-17).

Each point becomes what `receipt ingest` makes of a file: a source (its text, at a URI naming the point in its store),
one chunk (the same text, with the point's metadata) and the point's own vector as the chunk's embedding, stored as
supplied under the model you name (the store doesn't record which model made it; searches use the vectors of the
active model, so name the one your queries will be embedded with).

Everything imported is labelled unknown provenance (M3-17): a vector store says what a point contains, not where it
came from, and its metadata asserts nothing anyone vouches for. An import can't be told otherwise; once you know an
origin, relabel its sources (`relabel` with the import's prefix, `qdrant://host/collection/`: one cascade, with a
reason the log keeps). A later run leaves an unchanged point known; a changed one comes in as a new version, unknown
until relabelled. Other labels (trust, licence, readers, subjects,
egress) are given as for an ingest, and default to the most restrictive (untrusted, restricted).

Access and data subjects per point (M4-09): with ``readers_key`` and ``subjects_key``, each point's value under that
metadata key is looked up in an `AccessMap` (a tenant to a group, a user ID to a person) and becomes that point's
readers (a clause on top of the import's own) and subjects (beside the import's). A value the map doesn't name, or a
point without one, makes the point readable by nobody (`UNMAPPED`) and is listed in `report.unmapped`. With a key, a
point's readers and subjects are what the run says, the map's and the import's own: a changed value, a changed map or
changed ``readers``/``subjects`` relabels every version of the point, stricter or looser, with a reason the log keeps
(as a connector sync applies changed permissions, and as audit F-10 asks: an old version never keeps access its point
lost), with no new version and nothing screened or embedded again. The other labels keep a repeated write's rule
(stricter ones apply, looser ones need a relabel: audit F-15), as they do without a key.

Re-running is cheap and safe, as for an ingest:

    unchanged point   → nothing happens
    changed text      → the new version is imported and the old one superseded, with everything derived from it
    changed metadata  → the same: a new version (the metadata is what searches filter on)
    changed vector    → the same: a new version (the vector is the point's, as its text is; stored as given)
    changed access    → with a readers or subjects key: every version relabelled, no new version (``relabelled``)
    deleted point     → with ``prune=True``, retracted along with everything derived from it

New sources pass the ingestion scanners (M3-11) like any other. A point a scanner couldn't screen (unreachable, a
timeout) is held, and screened again on the next run, which lets it in if nothing flags it (M3-33); one a scanner
flagged stays held until someone reviews it (`receipt release`). With ``rescan=True`` the points already in are screened
again too: one a scanner flags now is held. The readers use each store's HTTP API (httpx, the
``receiptdb[importers]`` extra) and pgvector's tables through psycopg.
"""

import base64
import hashlib
import json
import struct
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field, fields
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit

import psycopg
from psycopg import sql

from .labels import EVERYONE, LabelError, fold_subject, source_labels, tighten
from .ledger import (SCREEN_HOLD, ErasedSourceError, Impact, Ledger, NotFoundError, ReceiptError,
                     RetractedSourceError, plural, record_id)
from .retrying import RETRIES, backoff

BATCH = 256
TRANSFORM = "import:{store}@1"
# Where stores and frameworks keep a point's text, in the order they're tried: LangChain ("page_content" in Qdrant,
# "text" in Pinecone and Weaviate), LlamaIndex (`_node_content`, a JSON document with "text"), Chroma-style "document".
TEXT_KEYS = ("text", "page_content", "content", "document", "chunk")
IMPORT_KEY = "receipt_import"  # the chunk's metadata key naming the point it came from
UNMAPPED = "restricted:unmapped"  # a readers clause no caller holds: a point whose readers or subjects the map can't name


@dataclass
class Point:
    id: str
    vector: list[float] | None
    payload: dict


@dataclass
class ImportReport:
    added: list[str] = field(default_factory=list)       # point IDs
    changed: list[str] = field(default_factory=list)
    unchanged: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)     # point IDs gone from the store, retracted by prune
    held: list[str] = field(default_factory=list)  # point IDs this run screened and a scanner held: new, or held again
    released: list[str] = field(default_factory=list)  # held points a scanner couldn't screen before, screened and let in
    unscreened: list[str] = field(default_factory=list)  # with `rescan`: active points a scanner couldn't screen, left so
    # point IDs let in as declared with the personal-data detector's error kept (RECEIPTDB_PII_ON_ERROR=allow, M4-30)
    unanalysed: list[str] = field(default_factory=list)
    unmapped: list[tuple[str, str]] = field(default_factory=list)  # (point ID, why): readable by nobody, every run
    relabelled: list[str] = field(default_factory=list)  # unchanged points whose readers or subjects changed (every version)
    skipped: list[tuple[str, str]] = field(default_factory=list)    # (point ID, why)
    impacts: list[Impact] = field(default_factory=list)
    model: str | None = None  # the name the vectors are stored under (the ledger's spelling, see `import_points`)
    active_model: str | None = None  # the ledger's, when it isn't the imported vectors' model
    prune_refused: tuple[int, int] | None = None  # (would retract, imported before): over the limit, nothing retracted

    @property
    def answers_affected(self) -> int:
        return sum(i.by_kind.get("answer", 0) for i in self.impacts)

    def summary(self) -> str:
        parts = [f"{len(self.added)} added", f"{len(self.changed)} changed", f"{len(self.unchanged)} unchanged"]
        for name, items in (("held by a scanner", self.held), ("released after screening again", self.released),
                            ("not screened again (a scanner couldn't answer; left as they were)", self.unscreened),
                            ("let in unanalysed (the personal-data detector couldn't answer; receipt pii scan "
                             "analyses them)", self.unanalysed),
                            ("readable by nobody (the access map doesn't name their value)", self.unmapped),
                            ("relabelled (their readers or subjects changed)", self.relabelled),
                            ("removed", self.removed), ("skipped", self.skipped)):
            if items:  # points, not reasons: an unmapped point may have one for each key
                parts.append(f"{len({i[0] if isinstance(i, tuple) else i for i in items})} {name}")
        line = ", ".join(parts) + "; labelled unknown provenance"
        if self.model:
            line += f"; vectors under {self.model}"
        n = self.answers_affected
        if n:
            line += f"; {plural(n, 'earlier answer')} {'was' if n == 1 else 'were'} based on an old version and flagged"
        if self.prune_refused:
            gone, total = self.prune_refused
            line += (f"; prune refused: {gone} of {plural(total, 'imported point')} {'is' if gone == 1 else 'are'} gone from "
                     "the store, more than the limit, so nothing was retracted (an emptied store? a retraction can't be "
                     "undone)")
        if self.active_model:
            line += (f"; searches use {self.active_model}, not these vectors' model, until a cutover "
                     "(docs/ops/scaling.md, model cutover)")
        return line


class AccessMap:
    """What a point's metadata value means for its access and its data subjects (M4-09): a JSON object with a
    ``readers`` section, a ``subjects`` section or both, each mapping a value to a list:

        {"readers": {"acme": ["group:id:5f1c..."], "globex": ["group:id:a07e...", "user:ops@globex.com"],
                     "public": ["*"]},
         "subjects": {"*": ["person:{}"], "system": []}}

    A readers entry is one clause (any of its principals may read; ``["*"]`` adds no restriction); a subjects entry
    is the people the point is about (``[]``: nobody). The ``"*"`` entry is a template for the values no other entry
    names: each ``{}`` is the value itself, after a literal prefix with a colon (``user:{}``, ``person:{}``), and a value
    containing a colon or whitespace never fills it (``group:{}`` filled with ``id:x`` would name another group's ID).
    A filled ``user:`` or ``person:`` email is lowercased, as principals and subjects spell one. Values are compared as
    given; a number is its decimal spelling. A point whose value is a list gets every value's entry (readers: any of
    them may read)."""

    SECTIONS = ("readers", "subjects")

    def __init__(self, data: dict, *, where: str = "access map"):
        if not isinstance(data, dict) or not data or set(data) - set(self.SECTIONS):
            raise ValueError(f"{where}: expected an object with a readers section, a subjects section, or both")
        self.sections: dict[str, dict[str, list[str]]] = {}
        for section, entries in data.items():
            if not isinstance(entries, dict):
                raise ValueError(f"{where}, {section}: expected an object of value → list")
            for value, mapped in entries.items():
                what = f"{where}, {section}, {value!r}"
                if not value or not isinstance(mapped, list) or not all(isinstance(m, str) and m for m in mapped):
                    raise ValueError(f"{what}: expected a non-empty value mapped to a list of non-empty strings")
                if section == "readers" and not mapped:
                    raise ValueError(f"{what}: readers must not be empty; [\"*\"] adds no restriction")
                if value == "*":
                    if not mapped:  # "every other value is about nobody" would undo failing closed for them all
                        raise ValueError(f"{what}: a template needs a principal or a subject to fill; a value about "
                                         "nobody is listed by name, mapped to []")
                    for m in mapped:
                        prefix = m.partition("{}")[0]
                        if m.count("{}") != 1 or ":" not in prefix:
                            raise ValueError(f"{what}: a template is a literal prefix with a colon, then {{}} "
                                             f"(user:{{}}, person:{{}}), not {m!r}")
                elif any("{}" in m for m in mapped):
                    raise ValueError(f"{what}: {{}} fills only the \"*\" template")
                try:  # the labels' own rules, a template checked as filled
                    source_labels({section: [m.replace("{}", "x") for m in mapped]}, "check")
                except LabelError as e:
                    raise ValueError(f"{what}: {e}") from e
            self.sections[section] = dict(entries)

    @classmethod
    def load(cls, path: str | Path) -> "AccessMap":
        try:
            data = json.loads(Path(path).read_text())
        except (OSError, ValueError) as e:
            raise ValueError(f"access map {path}: {e}") from None
        return cls(data, where=f"access map {path}")

    def resolve(self, section: str, value) -> list[str] | None:
        """What `value` (a point's, under the section's key) maps to; None when the map can't name it, or any of it."""
        values = value if isinstance(value, list) else [value]
        entries, out = self.sections.get(section, {}), set()
        if not values:
            return None
        for v in values:
            if isinstance(v, bool) or not isinstance(v, (str, int)) or str(v) == "":
                return None
            v = str(v)
            if v == "*":  # a point's own "*" names the template, not a value: never filled, never the entry itself
                return None
            if v in entries:
                out.update(entries[v])
            elif "*" in entries and ":" not in v and v.split() == [v]:
                out.update(fold_subject(m.replace("{}", v)) for m in entries["*"])
            else:
                return None
        return sorted(out)


@dataclass
class _Access:
    map: AccessMap
    readers_key: str | None
    subjects_key: str | None

    def of(self, meta: dict) -> tuple[dict, list[str]]:
        """A point's readers and subjects from its metadata, and why it is readable by nobody (empty: it isn't)."""
        out: dict = {}
        why = []
        for section, key in (("readers", self.readers_key), ("subjects", self.subjects_key)):
            if not key:
                continue
            value = meta.get(key)
            mapped = None if value is None else self.map.resolve(section, value)
            if mapped is None:
                why.append(f"no {section} value under {key!r}" if value in (None, []) else
                           f"the access map doesn't name its {section} value under {key!r}")
            elif mapped and not (section == "readers" and "*" in mapped):
                out[section] = mapped
        if why:
            out["readers"] = [UNMAPPED]
        return out, why


def split_payload(payload: dict, text_key: str | None = None) -> tuple[str | None, dict]:
    """A point's text and the metadata kept with its chunk. LangChain's nested ``metadata`` is unwrapped, and
    LlamaIndex's serialised node gives its text and is dropped."""
    meta = dict(payload or {})
    nested = meta.pop("metadata", None) if isinstance(meta.get("metadata"), dict) else None
    if nested:
        meta = {**nested, **meta}
    node = meta.pop("_node_content", None)
    for key in ([text_key] if text_key else TEXT_KEYS):
        if isinstance(meta.get(key), str):
            text = meta.pop(key)
            break
    else:
        text = None
        if not text_key and isinstance(node, str):
            try:
                text = json.loads(node).get("text")
            except (ValueError, AttributeError):
                text = None
            meta.pop("_node_type", None)
    return (text if isinstance(text, str) else None), meta


def _dense(vector, name: str | None, what: str) -> list[float] | None:
    """A point's dense vector: the vector itself, or the one called `name` among named vectors (the only dense one
    when there is one and no name is given)."""
    if vector is None or isinstance(vector, list):
        if name and vector is not None:
            raise ValueError(f"this {what} has one unnamed vector; leave out the vector name")
        return vector
    if isinstance(vector, dict):
        if name:
            v = vector.get(name)
            return v if isinstance(v, list) else None
        dense = {k: v for k, v in vector.items() if isinstance(v, list) and v and not isinstance(v[0], list)}
        if len(dense) == 1:
            return next(iter(dense.values()))
        raise ValueError(f"this {what} has named vectors ({', '.join(sorted(vector))}); say which to import")
    return None


def _segment(value: str) -> str:
    return quote(str(value), safe="")


def _version(meta: dict, vector: list[float]) -> str:
    """A point's version: a digest of its metadata and its vector (its text is in the source's identity already).
    The vector as the ledger will keep it, 16-bit floats, so a change below that precision is no change. What a point's
    metadata maps its readers and subjects to is not in it: labels are relabelled, not versioned (see `_import_batch`)."""
    packed = struct.pack(f"<{len(vector)}e", *vector)  # OverflowError past the 16-bit range: the caller skips the point
    return "point-" + hashlib.sha256(json.dumps(meta, sort_keys=True, default=str).encode() + packed).hexdigest()[:16]


class StoreAnswer(ReceiptError):
    """A store answered an error (after any retries): its status, for a reader that can do something about one."""

    def __init__(self, message: str, status: int):
        super().__init__(message)
        self.status = status


class _HttpReader:
    store = ""
    sleep = staticmethod(time.sleep)  # a test's to replace

    def __init__(self, url: str, headers: dict, timeout: float):
        try:
            import httpx
        except ImportError:
            raise RuntimeError("the importers need httpx: pip install 'receiptdb[importers]'") from None
        parts = urlsplit(url)
        # The host names every imported source (`prefix`), and sources' URIs reach the event log, Enterprise's hash chain
        # and every export, none of which can be edited: a URL carrying credentials is refused, never stored.
        if parts.username or parts.password or parts.query or parts.fragment:
            raise ValueError(f"give {self.store}'s URL without credentials, a query or a fragment; "
                             "its API key goes in RECEIPTDB_IMPORT_API_KEY")
        host = parts.hostname or ""
        self.host = (f"[{host}]" if ":" in host else host) + (f":{parts.port}" if parts.port else "")
        self.url = f"{parts.scheme}://{self.host}{parts.path}".rstrip("/")
        self.http = httpx.Client(base_url=self.url, headers=headers, timeout=timeout)
        self.deadline = max(120.0, 4 * timeout)  # a whole page of vectors, however steadily it arrives (GB-16)

    def _json(self, method: str, path: str, **kw) -> dict:
        import httpx

        from .outbound import EMBEDDINGS_CAP, AnswerTooLarge, call
        for attempt in range(RETRIES + 1):
            last = attempt == RETRIES
            try:
                # a page of vectors, capped, within a deadline (GB-16)
                r = call(self.http, method, path, cap=EMBEDDINGS_CAP, deadline=self.deadline, **kw)
            except AnswerTooLarge as e:
                raise ReceiptError(f"{self.store} at {self.url}: {e}; import with a smaller page") from e
            except httpx.TransportError as e:
                if last:
                    raise ReceiptError(f"couldn't reach {self.store} at {self.url}: {e}") from e
                self.sleep(backoff(attempt, None))
                continue
            if (r.status_code == 429 or r.status_code >= 500) and not last:  # rate-limited or failing: wait, then again
                self.sleep(backoff(attempt, r.headers.get("Retry-After")))
                continue
            if r.status_code >= 400:
                raise StoreAnswer(f"{self.store} answered {r.status_code} to {method} {path}: {r.text[:300]}",
                                  r.status_code)
            return r.json()

    def close(self) -> None:
        self.http.close()


class QdrantReader(_HttpReader):
    """A Qdrant collection, scrolled in ID order (`POST /collections/{name}/points/scroll`)."""

    store = "qdrant"

    def __init__(self, url: str, collection: str, *, api_key: str | None = None, vector: str | None = None,
                 timeout: float = 30):
        super().__init__(url, {"api-key": api_key} if api_key else {}, timeout)
        self.collection, self.vector = collection, vector
        self.prefix = f"qdrant://{self.host}/{_segment(collection)}"

    def batches(self, size: int = BATCH) -> Iterator[list[Point]]:
        offset = None
        while True:
            body = {"limit": size, "with_payload": True, "with_vector": [self.vector] if self.vector else True}
            if offset is not None:
                body["offset"] = offset
            res = self._json("POST", f"/collections/{_segment(self.collection)}/points/scroll", json=body)["result"]
            yield [Point(str(p["id"]), _dense(p.get("vector"), self.vector, "Qdrant collection"), p.get("payload") or {})
                   for p in res["points"]]
            offset = res.get("next_page_offset")
            if offset is None:
                return


class WeaviateReader(_HttpReader):
    """A Weaviate collection (class), listed by its cursor (`GET /v1/objects?after=`); one tenant of a multi-tenant one."""

    store = "weaviate"

    def __init__(self, url: str, collection: str, *, api_key: str | None = None, vector: str | None = None,
                 tenant: str | None = None, timeout: float = 30):
        super().__init__(url, {"Authorization": f"Bearer {api_key}"} if api_key else {}, timeout)
        self.collection, self.vector, self.tenant = collection, vector, tenant
        self.prefix = f"weaviate://{self.host}/{_segment(collection)}" + (f"/{_segment(tenant)}" if tenant else "")

    def batches(self, size: int = BATCH) -> Iterator[list[Point]]:
        after = None
        while True:
            params = {"class": self.collection, "limit": size, "include": "vector"}
            if after:
                params["after"] = after
            if self.tenant:
                params["tenant"] = self.tenant
            objects = self._json("GET", "/v1/objects", params=params).get("objects") or []
            if not objects:
                return
            yield [Point(o["id"], _dense(o.get("vector") or o.get("vectors") or None, self.vector, "Weaviate collection"),
                         o.get("properties") or {}) for o in objects]
            after = objects[-1]["id"]


class PineconeReader(_HttpReader):
    """One namespace of a Pinecone serverless index, by its index host: IDs from `GET /vectors/list`, then
    `GET /vectors/fetch` (pod-based indexes can't list their IDs)."""

    store = "pinecone"
    API_VERSION = "2025-04"

    def __init__(self, host: str, namespace: str = "", *, api_key: str | None = None, timeout: float = 30):
        url = host if "://" in host else f"https://{host}"
        headers = {"X-Pinecone-API-Version": self.API_VERSION, **({"Api-Key": api_key} if api_key else {})}
        super().__init__(url, headers, timeout)
        self.namespace = namespace
        self.prefix = f"pinecone://{self.host}/{_segment(namespace) or '__default__'}"

    def batches(self, size: int = BATCH) -> Iterator[list[Point]]:
        token = None
        while True:
            params = {"namespace": self.namespace, "limit": min(size, 100)}  # the list endpoint's maximum
            if token:
                params["paginationToken"] = token
            page = self._json("GET", "/vectors/list", params=params)
            ids = [v["id"] for v in page.get("vectors") or []]
            if ids:
                found = self._json("GET", "/vectors/fetch",
                                   params=[("namespace", self.namespace), *(("ids", i) for i in ids)]).get("vectors") or {}
                # An ID listed but gone by the fetch (deleted in between) is left out, as if listed after.
                yield [Point(i, found[i].get("values"), found[i].get("metadata") or {}) for i in ids if i in found]
            token = (page.get("pagination") or {}).get("next")
            if not token:
                return


class _IndexReader(_HttpReader):
    """An Elasticsearch or OpenSearch index, read through a point in time in index order (`_shard_doc`), a page at a
    time with `search_after`: a snapshot of the index as the import began (a point written or deleted meanwhile is the
    next run's), and a page asked again after a dropped connection is the same page. (A scroll's next page isn't: a
    retry would skip one, and prune would retract points still in the index.) The vector is the field the mapping
    types as one (`vector_types`), or the one named; every vector field is left out of the metadata."""

    vector_types: tuple[str, ...] = ()
    # How long the point in time outlives a page; each page renews it, so it bounds the ledger's work on one page
    # (screening included). It only keeps the segments it opened from being merged away, and Elasticsearch caps it at
    # `search.max_keep_alive`, a day by default.
    KEEP_ALIVE = "1h"

    def __init__(self, url: str, index: str, headers: dict, *, vector: str | None, timeout: float):
        super().__init__(url, headers, timeout)
        if not index or any(c in index for c in "*,"):
            raise ValueError(f"name one {self.store} index: a point's ID is unique in one index only")
        self.index, self.vector = index, vector
        self.prefix = f"{self.store}://{self.host}/{_segment(index)}"
        self._pit = None

    def _fields(self) -> tuple[str, list[str]]:
        """The vector field to import, and every vector field, from the index's mapping."""
        mappings = self._json("GET", f"/{_segment(self.index)}/_mapping")
        if len(mappings) != 1:  # an alias over several: their IDs can collide
            raise ValueError(f"{self.index} names {len(mappings)} indices ({', '.join(sorted(mappings))}); a point's ID "
                             "is unique in one index only, so import each on its own")
        found: dict[str, dict] = {}

        def walk(props, path):
            for name, spec in (props or {}).items():
                if spec.get("type") in self.vector_types:
                    found[path + name] = spec
                elif spec.get("type", "object") == "object":  # not `nested`: a list of vectors is a multivector
                    walk(spec.get("properties"), f"{path}{name}.")
        walk(next(iter(mappings.values())).get("mappings", {}).get("properties"), "")
        dense = sorted(f for f, spec in found.items()
                       if spec.get("element_type") != "bit" and spec.get("data_type") != "binary")
        if self.vector:
            if self.vector not in found:
                raise ValueError(f"{self.index} has no vector field {self.vector!r}"
                                 + (f" (it has {', '.join(sorted(found))})" if found else ""))
            if self.vector not in dense:
                raise ValueError(f"{self.vector} holds binary vectors, which aren't imported")
            return self.vector, sorted(found)
        if len(dense) == 1:
            return dense[0], sorted(found)
        if not dense and found:
            raise ValueError(f"{self.index}'s vector fields ({', '.join(sorted(found))}) hold binary vectors, "
                             "which aren't imported")
        if not dense:
            raise ValueError(f"{self.index} has no {' or '.join(self.vector_types)} field to import")
        raise ValueError(f"{self.index} has several vector fields ({', '.join(dense)}); say which to import")

    def batches(self, size: int = BATCH) -> Iterator[list[Point]]:
        field, vectors = self._fields()
        self._pit = self._open()
        after = None
        try:
            while True:
                body = {"size": size, "pit": {"id": self._pit, "keep_alive": self.KEEP_ALIVE}, "sort": ["_shard_doc"]}
                if after is not None:
                    body["search_after"] = after
                try:
                    res = self._search(body)
                except StoreAnswer as e:
                    if e.status != 404:
                        raise
                    raise StoreAnswer(
                        f"{self.store}'s point in time of {self.index} is gone: a page of {size} points took longer "
                        f"than its keep-alive ({self.KEEP_ALIVE}) to import, with RECEIPTDB_SCAN's screening say, or "
                        f"the index was deleted. Nothing was pruned; run the import again with a smaller --batch "
                        f"(the points already in are quick to pass). {e}", e.status) from e
                self._pit = res.get("pit_id") or self._pit  # the latest ID is the one to send
                hits = res["hits"]["hits"]
                if not hits:
                    return
                yield [_index_point(h, field, vectors) for h in hits]
                after = hits[-1]["sort"]
        finally:
            self._release()

    def _release(self) -> None:
        """Close the point in time (once, without retries: it expires anyway after KEEP_ALIVE)."""
        import httpx
        pit, self._pit = self._pit, None
        if pit:
            try:
                self._close(pit)
            except httpx.HTTPError:
                pass

    def close(self) -> None:
        self._release()
        super().close()


def _index_point(hit: dict, field: str, vectors: list[str]) -> Point:
    source, vector = dict(hit.get("_source") or {}), None
    for f in vectors:
        v = _pop_path(source, f)
        if f == field:
            vector = v
    return Point(hit["_id"], vector if isinstance(vector, list) else None, source)


def _pop_path(doc: dict, path: str):
    """A field's value, taken out of a document: a dotted path is a key as written or a path through objects (an object
    left empty goes too)."""
    if path in doc:
        return doc.pop(path)
    head, _, rest = path.partition(".")
    inner = doc.get(head)
    if not rest or not isinstance(inner, dict):
        return None
    value = _pop_path(inner, rest)
    if not inner:
        del doc[head]
    return value


class ElasticsearchReader(_IndexReader):
    """An Elasticsearch index with a `dense_vector` field (7.12 and later: a point in time and its `_shard_doc` sort).
    Elasticsearch 9 leaves vectors out of `_source` unless asked (`_source.exclude_vectors: false`); a version that
    doesn't know the option returns them anyway, and is asked again without it."""

    store = "elasticsearch"
    vector_types = ("dense_vector",)

    def __init__(self, url: str, index: str, *, api_key: str | None = None, vector: str | None = None,
                 timeout: float = 30):
        super().__init__(url, index, {"Authorization": f"ApiKey {api_key}"} if api_key else {}, vector=vector,
                         timeout=timeout)
        self._ask_for_vectors = True

    def _open(self) -> str:
        return self._json("POST", f"/{_segment(self.index)}/_pit", params={"keep_alive": self.KEEP_ALIVE})["id"]

    def _search(self, body: dict) -> dict:
        if self._ask_for_vectors:
            try:
                return self._json("POST", "/_search", json={**body, "_source": {"exclude_vectors": False}})
            except StoreAnswer as e:
                if e.status != 400 or "exclude_vectors" not in str(e):
                    raise
                self._ask_for_vectors = False
        return self._json("POST", "/_search", json=body)

    def _close(self, pit: str) -> None:
        from .outbound import call  # GB-16: nothing of the answer is kept
        call(self.http, "DELETE", "/_pit", truncate=True, json={"id": pit})


class OpenSearchReader(_IndexReader):
    """An OpenSearch index with a `knn_vector` field (2.4 and later: a point in time). OpenSearch 3's faiss indexes
    give back a cosine index's vectors normalised (they rebuild `_source` from the index), which ranks the same."""

    store = "opensearch"
    vector_types = ("knn_vector",)

    def __init__(self, url: str, index: str, *, api_key: str | None = None, vector: str | None = None,
                 timeout: float = 30):
        if api_key and ":" not in api_key:
            raise ValueError("OpenSearch takes a user and password (basic authentication): set RECEIPTDB_IMPORT_API_KEY "
                             "to user:password")
        auth = {"Authorization": "Basic " + base64.b64encode(api_key.encode()).decode()} if api_key else {}
        super().__init__(url, index, auth, vector=vector, timeout=timeout)

    def _open(self) -> str:
        return self._json("POST", f"/{_segment(self.index)}/_search/point_in_time",
                          params={"keep_alive": self.KEEP_ALIVE})["pit_id"]

    def _search(self, body: dict) -> dict:
        return self._json("POST", "/_search", json=body)

    def _close(self, pit: str) -> None:
        from .outbound import call  # GB-16: nothing of the answer is kept
        call(self.http, "DELETE", "/_search/point_in_time", truncate=True, json={"pit_id": [pit]})


class ChromaReader(_HttpReader):
    """A Chroma collection, over its HTTP API (v2): a point's document is its text, its metadata the rest. Chroma pages
    by offset, with no cursor, so a point deleted between two pages moves the next page along and a point still in
    the collection can be missed by this run (the next one reads it); `gone` tells prune which missing points really
    are, so a missed one is never retracted."""

    store = "chroma"

    def __init__(self, url: str, collection: str, *, api_key: str | None = None, tenant: str = "default_tenant",
                 database: str = "default_database", timeout: float = 30):
        # Chroma Cloud reads the token from x-chroma-token, a self-hosted server's token auth from a bearer by default.
        super().__init__(url, {"x-chroma-token": api_key, "Authorization": f"Bearer {api_key}"} if api_key else {},
                         timeout)
        self.collection, self.tenant, self.database = collection, tenant, database
        self.prefix = f"chroma://{self.host}/{_segment(tenant)}/{_segment(database)}/{_segment(collection)}"
        self._path = None

    def _get(self, body: dict) -> dict:
        if self._path is None:
            base = f"/api/v2/tenants/{_segment(self.tenant)}/databases/{_segment(self.database)}/collections"
            self._path = f"{base}/{self._json('GET', f'{base}/{_segment(self.collection)}')['id']}/get"
        return self._json("POST", self._path, json=body)

    def batches(self, size: int = BATCH) -> Iterator[list[Point]]:
        offset = 0
        while True:
            page = self._get({"limit": size, "offset": offset, "include": ["documents", "metadatas", "embeddings"]})
            ids = page.get("ids") or []
            if not ids:
                return
            n = len(ids)
            vectors = page.get("embeddings") or [None] * n
            docs = page.get("documents") or [None] * n
            metas = page.get("metadatas") or [None] * n
            # The document goes in the payload under TEXT_KEYS[0], the metadata beside it, as pgvector's text column.
            yield [Point(i, v if isinstance(v, list) else None,
                         {**(m or {}), TEXT_KEYS[0]: d} if d is not None else dict(m or {}))
                   for i, v, d, m in zip(ids, vectors, docs, metas)]
            offset += n

    def gone(self, ids: list[str]) -> list[str]:
        """Which of these point IDs the collection doesn't hold now."""
        found: set[str] = set()
        for i in range(0, len(ids), BATCH):
            found.update(self._get({"ids": ids[i:i + BATCH], "include": []}).get("ids") or [])
        return [i for i in ids if i not in found]


class PgvectorReader:
    """A table with a pgvector column (`vector` or `halfvec`), read in key order. The text, metadata (`json` or
    `jsonb`) and key columns are named; LangChain's `langchain_pg_embedding` is ``text="document", metadata="cmetadata"``."""

    store = "pgvector"

    def __init__(self, dsn: str, table: str, *, id_column: str = "id", vector: str = "embedding", text: str = "text",
                 metadata: str | None = "metadata"):
        self.conn = psycopg.connect(dsn, autocommit=True)
        self.table = sql.Identifier(*table.split(".", 1))
        self.columns = (id_column, vector, text, metadata)
        info = self.conn.info
        self.prefix = f"pgvector://{info.host}:{info.port}/{_segment(info.dbname)}/{_segment(table)}"  # no credentials

    def batches(self, size: int = BATCH) -> Iterator[list[Point]]:
        id_col, vec_col, text_col, meta_col = (sql.Identifier(c) if c else None for c in self.columns)
        query = sql.SQL("SELECT {id}, {vec}::text, {text}, {meta} FROM {table} {where} ORDER BY {id} LIMIT %s").format
        last = None
        while True:
            where = sql.SQL("WHERE {id} > %s").format(id=id_col) if last is not None else sql.SQL("")
            rows = self.conn.execute(query(id=id_col, vec=vec_col, text=text_col, meta=meta_col or sql.SQL("NULL"),
                                           table=self.table, where=where),
                                     ([last] if last is not None else []) + [size]).fetchall()
            if not rows:
                return
            # The text goes in the payload under TEXT_KEYS[0], the metadata beside it, as an HTTP store's would.
            yield [Point(str(k), json.loads(v) if v is not None else None,
                         {**(m if isinstance(m, dict) else {}), TEXT_KEYS[0]: t} if t is not None
                         else (m if isinstance(m, dict) else {}))
                   for k, v, t, m in rows]
            last = rows[-1][0]

    def close(self) -> None:
        self.conn.close()


def import_points(ledger: Ledger, reader, model: str, labels: dict | None = None, *, text_key: str | None = None,
                  ignore_keys: tuple[str, ...] = (), prune: bool = False, prune_limit: float = 0.5, batch: int = BATCH,
                  rescan: bool = False, readers_key: str | None = None, subjects_key: str | None = None,
                  access_map: "AccessMap | dict | None" = None,
                  progress: Callable[[ImportReport], None] | None = None) -> ImportReport:
    """Import every point `reader` lists, with its vector as an embedding by `model`. See the module's docstring.

    `model` is the name the ledger stores vectors under (`Embedder.model`: `st:bge-small-en-v1.5`,
    `openai:text-embedding-3-small`); the command line takes RECEIPTDB_EMBED_MODEL's spelling and resolves it
    (`embedders.model_name`). With `prune`, sources of points gone from the store are retracted, unless more than `prune_limit` of those imported
    before are gone: a retracted source is never imported again, so an emptied or misread store must not retract it
    all (`report.prune_refused` says so; 1 allows any share). `ignore_keys` are metadata keys left out of what is kept
    and of a point's version: a timestamp a store rewrites on every sync would otherwise make every run a new version.
    `rescan` screens again the points already in (after a scanner is added, say); see the module's docstring.
    `readers_key` and `subjects_key` name the metadata keys whose values `access_map` (an `AccessMap`, or the object
    one is made from) maps to each point's readers and subjects; read before `ignore_keys` are left out."""
    labels = dict(labels or {})
    access = None
    if readers_key or subjects_key:
        if access_map is None:
            raise ValueError("a readers or subjects key needs an access map naming what its values mean")
        amap = access_map if isinstance(access_map, AccessMap) else AccessMap(access_map)
        for section, key in (("readers", readers_key), ("subjects", subjects_key)):
            if key and section not in amap.sections:
                raise ValueError(f"the access map has no {section} section for the {section} key {key!r}")
        access = _Access(amap, readers_key, subjects_key)
    elif access_map is not None:
        raise ValueError("an access map needs a readers key or a subjects key to read values from")
    if labels.get("unknown_provenance") is False:
        raise ValueError("an import can't assert where its content came from; relabel the sources once you know")
    labels["unknown_provenance"] = True
    if "#" in model:
        raise ValueError("model names containing '#' are reserved for side indexes")
    transform = TRANSFORM.format(store=reader.store)
    report = ImportReport(model=model)
    started = time.perf_counter()
    try:
        _run(ledger, reader, model, labels, text_key, ignore_keys, prune, prune_limit, batch, rescan, access, progress,
             transform, report)
    except Exception as e:  # a store that failed past its retries, a refused write: the run is recorded as failed
        try:
            _record_run(ledger, reader, report, started, failed=e)
        except Exception:  # the ledger's connection is what failed: the run's own error is the one to raise
            pass
        raise
    _record_run(ledger, reader, report, started)
    return report


def _run(ledger, reader, model, labels, text_key, ignore_keys, prune, prune_limit, batch, rescan, access, progress,
         transform, report) -> None:
    """`import_points`' run, filling `report`."""
    seen: set[str] = set()
    dim = ledger._model_dim(model)
    for points in reader.batches(batch):
        dim = _import_batch(ledger, reader, points, model, labels, text_key, set(ignore_keys), transform, dim, seen,
                            report, rescan, access)
        if progress:
            progress(report)
    if prune:
        prefix = reader.prefix + "/"
        known = {r["uri"] for r in ledger.conn.execute(  # held versions too: the store deleted them as well
            "SELECT DISTINCT uri FROM records WHERE kind = 'source' AND status IN ('active', 'quarantined') "
            "AND starts_with(uri, %s)", (prefix,))}
        gone = sorted(known - seen)
        confirm = getattr(reader, "gone", None)
        if gone and confirm:  # a reader that can miss a point still in the store says which are really gone (Chroma)
            really = set(confirm([unquote(u[len(prefix):]) for u in gone]))
            gone = [u for u in gone if unquote(u[len(prefix):]) in really]
        if gone and len(gone) > prune_limit * len(known):
            report.prune_refused, gone = (len(gone), len(known)), []
        for uri in gone:
            impact = ledger.retract(uri, f"deleted from {reader.store}")
            report.removed.append(unquote(uri[len(prefix):]))
            if impact.count:
                report.impacts.append(impact)
    active = ledger.active_model()
    if active and active != model:
        report.active_model = active


def outcome(report: ImportReport) -> str:
    """A finished run's outcome, as its event and `/v1/status` give it: `prune_refused` and `held` exit 1 (a
    scheduled job should hear of them), `ok` otherwise."""
    return "prune_refused" if report.prune_refused else "held" if report.held else "ok"


def counts(report) -> dict[str, int]:
    """How many items each of a report's lists names (an import's or an ingest's; an unmapped point once, whatever its
    reasons): what an import run's event and `/v1/status` carry, and `--json` beside the lists (BZ-30, BZ-31)."""
    return {f.name: len({i[0] if isinstance(i, tuple) else i for i in getattr(report, f.name)})
            for f in fields(report) if f.name != "impacts" and isinstance(getattr(report, f.name), list)}


def _record_run(ledger, reader, report: ImportReport, started: float, failed: Exception | None = None) -> None:
    """The run as one `import_run` event and its prefix's last run, which `/v1/status` (`queues.imports`) and the
    metrics read as they read a connector's last sync (BZ-30; `Ledger.record_import_run`). A failed run names its
    error's kind, never its message: a refused write's may name a point's URI, which the log would keep after an
    erasure (the command prints the message for the job's own log)."""
    run = {"store": reader.store, "outcome": "failed" if failed else outcome(report), "counts": counts(report),
           "answers_affected": report.answers_affected, "model": report.model,
           "seconds": round(time.perf_counter() - started, 3)}
    if failed is not None:
        run["error"] = type(failed).__name__
    ledger.record_import_run(reader.prefix, run)


def _import_batch(ledger, reader, points, model, labels, text_key, ignore, transform, dim, seen, report,
                  rescan=False, access: _Access | None = None) -> int | None:
    wanted = []  # (point, uri, text, metadata)
    point_access: dict[str, tuple[dict, list[str]]] = {}  # point ID → (its readers and subjects, why readable by nobody)
    for p in points:
        uri = f"{reader.prefix}/{_segment(p.id)}"
        seen.add(uri)  # still in the store, even if skipped below: prune retracts only what the store no longer lists
        text, meta = split_payload(p.payload, text_key)
        if access is not None:  # before `ignore`: a key left out of what is kept still says who may read the point
            point_access[p.id] = access.of(meta)
        meta = {k: v for k, v in meta.items() if k not in ignore}
        if not text or not text.strip():
            report.skipped.append((p.id, f"no text under {text_key or ', '.join(TEXT_KEYS)}"))
            continue
        if not p.vector:
            report.skipped.append((p.id, "no vector"))
            continue
        if dim is None:
            dim = len(p.vector)
        if len(p.vector) != dim:
            report.skipped.append((p.id, f"{len(p.vector)} dimensions, not {model}'s {dim}"))
            continue
        wanted.append((p, uri, text, {**meta, IMPORT_KEY: {"store": reader.store, "id": p.id}}))
    if not wanted:
        return dim
    # A point's version is its text, its metadata and its vector. The text is in the source's identity; the others go
    # in its version tag: a chunk's metadata isn't part of its identity, so a change to the metadata alone would
    # otherwise leave the old values in place, served to every search that filters on them; and an embedding's ID is
    # its input and model, so a changed vector for the same text can't replace the old one (the ledger refuses it) and
    # must be a new version of the point, superseding the old, as in the store it replaced it.
    # What a point's value maps its readers and subjects to is not in its version: labels have their own operation. A
    # changed value or map relabels every version of the point below (`_align_access`), with no new version.
    tagged = []  # (point, uri, text, metadata, version tag)
    for p, uri, text, meta in wanted:
        try:
            tagged.append((p, uri, text, meta, _version(meta, p.vector)))
        except (OverflowError, struct.error):  # a value past the 16-bit range, or not a number
            report.skipped.append((p.id, "a value beyond the range of the 16-bit floats the ledger stores, or not a number"))
    if not tagged:
        return dim
    # The versions there already, in one query: active ones, and ones a scanner holds (a held version is still the
    # point's; a new text supersedes it, as it would an active one, and an unchanged re-run doesn't report it added
    # again), with whether each point's source, chunk and embedding are all there. `waiting`: the ones held because a
    # scanner couldn't screen them, which put_sources screens again; `screened` adds, with `rescan`, the active ones
    # screened again here.
    ids = {p.id: _ids(text, uri, tag, transform, model) for p, uri, text, _, tag in tagged}
    there = ledger.conn.execute(
        f"""SELECT (SELECT coalesce(jsonb_agg(jsonb_build_object('id', r.id, 'uri', r.uri, 'status', r.status,
                                                                  'own_labels', r.own_labels, 'held_by', {SCREEN_HOLD})), '[]')
                    FROM records r WHERE r.kind = 'source' AND r.status IN ('active', 'quarantined')
                      AND r.uri = ANY(%s)) AS sources,
                   (SELECT coalesce(array_agg(id), '{{}}') FROM records
                    WHERE id = ANY(%s) AND status IN ('active', 'quarantined')) AS derived""",
        ([t[1] for t in tagged], [i for src, chunk, emb in ids.values() for i in (chunk, emb)])).fetchone()
    previous: dict[str, set[str]] = {}
    own: dict[str, dict] = {}
    waiting: set[str] = set()
    for r in there["sources"]:
        previous.setdefault(r["uri"], set()).add(r["id"])
        own[r["id"]] = r["own_labels"]
        if r["held_by"] == "error" and ledger.scanners:  # with no scanner nothing is screened, so nothing is `held` now
            waiting.add(r["id"])
    derived = set(there["derived"])
    screened = set(waiting)
    of = {p.id: tighten(labels, point_access[p.id][0]) if access and point_access[p.id][0] else labels
          for p, *_ in tagged}  # each point's labels: the import's, and its own readers and subjects
    # A version whose origin a relabel confirmed (`unknown_provenance: false` in its own labels, which only a relabel
    # writes) stays known while the point is unchanged: the import's flag would tighten it back on every run, lapsing
    # the approvals the relabel kept (AY-13). A new version is new content, unknown until relabelled again.
    confirmed = {p.id for p, *_ in tagged if (own.get(ids[p.id][0]) or {}).get("unknown_provenance") is False}
    for pid in confirmed:
        of[pid] = {k: v for k, v in of[pid].items() if k != "unknown_provenance"}
    # With a key, a point's readers and subjects are what this run says (the map's and the import's own) and are
    # relabelled when they differ, both ways, after the write; the other labels keep a repeated write's rule (stricter
    # ones apply through put_sources, looser ones need a relabel: audit F-15), so they alone decide "unchanged" here.
    versioned = ({k: v for k, v in labels.items() if k not in ("readers", "subjects")} if access else labels)
    writing: dict[str, dict] = {}  # the labels as put_source will apply them, by their spelling

    def written_as(pid):
        lab = versioned if access else of[pid]
        if pid in confirmed:
            lab = {k: v for k, v in lab.items() if k != "unknown_provenance"}
        key = json.dumps(lab, sort_keys=True, default=str)
        if key not in writing:
            writing[key] = ledger._writing(lab, root=True)
        return writing[key]
    written = []  # (point, uri, source, other current versions, text, meta, already there)
    fresh = []  # the points to write: (point, uri, text, meta, tag)
    whole: set[str] = set()  # the unchanged points: their chunk and embedding are there too
    for p, uri, text, meta, tag in tagged:
        src, chunk, emb = ids[p.id]
        # Unchanged: the source, its chunk and its embedding are there, it is the point's only version, a scanner isn't
        # waiting to screen it, and this run's labels change nothing (stricter ones relabel it, through put_sources).
        if previous.get(uri) == {src} and chunk in derived and emb in derived and src not in waiting \
                and not Ledger._tightens(own[src], written_as(p.id), uri):
            written.append((p, uri, src, set(), text, meta, True))
            whole.add(p.id)
        else:
            fresh.append((p, uri, text, meta, tag))
    results = ledger.put_sources([{"text": text, "uri": uri, "labels": of[p.id], "version_tag": tag}
                                  for p, uri, text, _, tag in fresh],
                                 revert=lambda it, n: f"{it['version_tag']}-revert-{n}")
    for (p, uri, text, meta, _), src in zip(fresh, results):
        if isinstance(src, (RetractedSourceError, ErasedSourceError)):  # withdrawn on purpose: never silently re-added
            report.skipped.append((p.id, str(src)))
            continue
        if isinstance(src, ReceiptError):
            raise src
        written.append((p, uri, src, previous.get(uri, set()) - {src}, text, meta, src in previous.get(uri, set())))
    if rescan:
        for p, uri, src, _, _, _, known in written:
            if known and src not in waiting:
                outcome = ledger.rescreen(src, active=True)
                if outcome is not None:
                    screened.add(src)
                if outcome == "unscreened":
                    report.unscreened.append(p.id)
    order = {p.id: n for n, (p, *_) in enumerate(tagged)}
    written.sort(key=lambda w: order[w[0].id])  # reported in the store's order
    todo = [w for w in written if w[0].id not in whole]
    chunks = _derive(ledger, [{"kind": "chunk", "payload": text, "inputs": [src], "transform": transform, "meta": meta}
                              for _, _, src, _, text, meta, _ in todo], [w[0].id for w in todo], report)
    with_chunk = [(w, cid) for w, cid in zip(todo, chunks) if cid]
    embedded = _derive(ledger, [{"kind": "embedding", "payload": "", "inputs": [cid], "transform": f"embed:{model}",
                                 "embedding": list(w[0].vector), "embedding_model": model, "meta": {"supplied": True}}
                                for w, cid in with_chunk], [w[0].id for w, _ in with_chunk], report)
    done = {w[0].id for (w, _), eid in zip(with_chunk, embedded) if eid} | whole
    held = {r["id"] for r in there["sources"] if r["status"] == "quarantined"} if not fresh and not rescan else \
        {r["id"] for r in ledger.conn.execute("SELECT id FROM records WHERE id = ANY(%s) AND status = 'quarantined'",
                                              ([w[2] for w in written],))}  # an unchanged batch: as the first query found
    unanalysed = ledger.unanalysed([w[2] for w in written if not w[6] or w[2] in waiting])  # screened this run
    relabelled = _align_access(ledger, reader, [(p.id, uri, of[p.id], [own[v] for v in others | {src} if v in own])
                                                for p, uri, src, others, *_ in written if p.id in done],
                               report) if access is not None else set()
    for p, uri, src, others, *_, known in written:
        if p.id not in done:
            continue
        for why in point_access.get(p.id, ({}, []))[1]:
            report.unmapped.append((p.id, why))
        if src in held and (not known or src in screened):
            report.held.append(p.id)
        elif src in waiting:
            report.released.append(p.id)
        if src in unanalysed:
            report.unanalysed.append(p.id)
        if others:
            report.changed.append(p.id)
            impact = ledger.supersede(uri, src, reason=f"changed in {reader.store}")
            if impact.count:
                report.impacts.append(impact)
        elif known:
            (report.relabelled if p.id in relabelled else report.unchanged).append(p.id)
        else:
            report.added.append(p.id)
    return dim


def _align_access(ledger, reader, points: list[tuple[str, str, dict, list[dict]]], report) -> set[str]:
    """Make every version of each point carry the readers and subjects this run gives it, when any version there before
    this run doesn't already, however spelled. `points` are (point ID, URI, the labels this run gives it: the map's and
    the import's own, the own labels of its versions there before this run). The points that need it are relabelled in
    one relabel per resulting readers and subjects (BZ-27: a map that stops naming a tenant is one cascade and one event
    for the batch's points it closes, not one each), with a reason the log keeps, recomputing everything derived from
    them and lapsing the approvals of answers built on them (audit F-16); the versions this run is about to supersede
    included, so a tenant a point moved away from can't read the old version either (audit F-10). Returns the IDs of the
    points relabelled."""
    groups: dict[str, tuple[dict, list[tuple[str, str]]]] = {}
    for pid, uri, labels, stored in points:
        access = {"readers": labels.get("readers", [EVERYONE]), "subjects": labels.get("subjects", [])}
        written = ledger._writing(access, root=True) or access  # the readers' group names as the ledger resolves them
        if any(source_labels({**own, **written}, uri) != source_labels(own, uri) for own in stored):
            key = json.dumps(access, sort_keys=True, default=str)
            groups.setdefault(key, (access, []))[1].append((pid, uri))
    done: set[str] = set()
    reason = (f"readers or subjects changed: the point's value in {reader.store}, the access map or the import's own "
              "labels")
    for access, members in groups.values():
        uris = [uri for _, uri in members]
        try:  # a group of one keeps a URI's event, which an erasure's rewrite of the log finds by its `uri`
            impact = (ledger.relabel(uris[0], access, reason=reason) if len(uris) == 1 else
                      ledger._relabel(None, access, reason, uris=uris))
        except (NotFoundError, ErasedSourceError):  # erased since the batch was read: nothing left to give access to
            continue
        if impact.count:
            report.impacts.append(impact)
        done |= {pid for pid, _ in members}
    return done


def _ids(text: str, uri: str, tag: str, transform: str, model: str) -> tuple[str, str, str]:
    """The IDs of a point's source, chunk and embedding, as an import writes them (an unchanged point's are there)."""
    src = record_id("source", text, [], f"source:{uri}#{tag}", None)
    chunk = record_id("chunk", text, [src], transform, None)
    return src, chunk, record_id("embedding", "", [chunk], f"embed:{model}", model)


def _derive(ledger, items, ids, report):
    """`derive_many` for the batch, or one at a time when it fails (it writes nothing if any item is refused), so one
    refused point is reported and the rest are written. Returns the record IDs, None where refused."""
    if not items:
        return []
    try:
        return ledger.derive_many(items)
    except ReceiptError:
        out = []
        for it, pid in zip(items, ids):
            try:
                out.append(ledger.derive_many([it])[0])
            except ReceiptError as e:
                report.skipped.append((pid, str(e)))
                out.append(None)
        return out
