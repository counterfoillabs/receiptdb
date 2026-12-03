"""What the framework adapters share, importing none of the frameworks."""

import hashlib
import json
import logging

from ..ledger import ErasedSourceError, ReceiptError, RetractedSourceError

log = logging.getLogger("receiptdb.integrations")
ON_HELD = ("warn", "raise")

# The keys `receipt_meta` puts on a returned document: the store's, not the caller's, so never stored as metadata.
RECEIPT_KEYS = ("receipt_id", "kind", "trust", "license", "ai_generated", "pii", "unknown_provenance", "origins", "readers")
# The refusals that leave a source's documents out of a write rather than fail it (BZ-11): a source withdrawn on purpose,
# never silently re-added, as `receipt import` skips one.
WITHDRAWN = ("ErasedSourceError", "RetractedSourceError")
_NAMED = 10  # a left-out warning names this many documents, then counts the rest


def _sources(uris: list[str], results: list) -> dict[str, str]:
    """`put_sources`' IDs by URI, leaving out a source refused as erased or retracted (`left_out` says so); any other
    refusal (a superseded version) is raised, as `put_source` would have: nothing is derived from it."""
    out = {}
    for uri, r in zip(uris, results):
        if isinstance(r, (ErasedSourceError, RetractedSourceError)):
            continue
        if not isinstance(r, str):
            raise r
        out[uri] = r
    return out


def _remote_sources(uris: list[str], results: list[dict]) -> dict[str, str]:
    """The batch route's IDs by URI, leaving out a source refused as erased or retracted; any other refusal raised as
    `put_source`'s response would have been (409)."""
    from ..client import ApiError
    out = {}
    for uri, r in zip(uris, results):
        if r.get("error") in WITHDRAWN:
            continue
        if "error" in r:
            raise ApiError(409, r["error"], r["detail"])
        out[uri] = r["id"]
    return out


def left_out(handles: list[str], what: str = "document") -> None:
    """One warning for the documents a write left out because their source was erased or retracted (BZ-11): named by
    the framework's handle, never the source's URI (it can name a person, and the process log is never redacted)."""
    if not handles:
        return
    named = ", ".join(str(h) for h in handles[:_NAMED]) + (f" and {len(handles) - _NAMED} more" if len(handles) > _NAMED else "")
    log.warning("%d %s%s left out of the write: %s source was erased or retracted and can't be re-ingested (remove %s "
                "from the pipeline's input): %s", len(handles), what, "" if len(handles) == 1 else "s",
                "its" if len(handles) == 1 else "their", "it" if len(handles) == 1 else "them", named)


def opened(rows: list[dict]) -> tuple[list[dict], int]:
    """The rows of a read (`Ledger.list_readable`) whose content could be opened, and how many could not: a row whose
    sealed content can't be opened now carries `payload` None and `unavailable` (M5-56), and is no document."""
    kept = [r for r in rows if not (r.get("payload") is None and "unavailable" in r)]
    return kept, len(rows) - len(kept)


def unopened_out(count: int, what: str = "document") -> None:
    """One warning per read for the documents `opened` left out (M5-56)."""
    if count:
        log.warning("%d %s%s left out of the read: %s sealed content can't be opened now (a key not in the key store, or "
                    "a value that doesn't decrypt)", count, what, "" if count == 1 else "s",
                    "its" if count == 1 else "their")


def lock_handles(ledger, space: str, handles) -> None:
    """This transaction's locks on a framework's handles (BY-3), so two writers of one handle write its versions one
    after the other, each reading the current version under the lock: `receiptdb:handle` for a Haystack ID or a Semantic
    Kernel collection and key, `receiptdb:uri` for a LangChain or LlamaIndex source (the key `put_sources` and a
    supersession take). Taken in one order, the lock key's, in one statement, so two writers of overlapping handles
    can't each wait for the other."""
    ledger.conn.execute("""SELECT pg_advisory_xact_lock(hashtext(%s), k)
                           FROM (SELECT DISTINCT hashtext(current_schema() || ':' || h) AS k
                                 FROM unnest(%s::text[]) h) s ORDER BY k""", (space, sorted({str(h) for h in handles})))


def receipt_meta(record_id: str, kind: str, labels) -> dict:
    """The keys every adapter puts on a document it returns: the record's receipt and its labels as the caller
    sees them (`labels` is a `receiptdb.labels.Labels`)."""
    return {
        "receipt_id": record_id,
        "kind": kind,
        "trust": labels.trust_name,
        "license": labels.license,
        "ai_generated": labels.ai_generated,
        "pii": labels.pii,
        "unknown_provenance": labels.unknown_provenance,
        "origins": list(labels.origins),
        "readers": [list(c) for c in labels.acl],
    }


def version_digest(text: str, meta: dict, vector) -> str:
    """A digest of one version of a framework's document (its text, metadata and vector, as the caller sent them):
    what makes a handle's `part` record differ between versions, so a change of any of them is a new version."""
    blob = json.dumps([text, meta, None if vector is None else [float(x) for x in vector]], sort_keys=True,
                      separators=(",", ":"), default=str)
    return hashlib.sha256(blob.encode()).hexdigest()[:32]


class HeldDocumentError(ReceiptError):
    """A write whose documents an ingestion scanner held (`on_held="raise"`; ADR-0032's amendment for M4-30, D.4):
    written and kept for review, not served until released (`receipt release --id <record>`), the write's other documents
    standing. `documents` lists each held one as the ledger reports it (`id`, `reason`, `held_by`, `handle`)."""

    def __init__(self, documents: list[dict]):
        self.documents = documents
        named = "; ".join(f"{d['handle']} ({d['reason']}; record {d['id'][:12]})" for d in documents)
        super().__init__(f"held by a scanner, not served until released: {named}")


def check_on_held(on_held: str) -> str:
    if on_held not in ON_HELD:
        raise ValueError("on_held is 'warn' or 'raise'")
    return on_held


def report_held(held: list[dict], on_held: str, handle_key: str | None = None) -> None:
    """After a write has committed: each document a scanner held (`Ledger.held_documents`, or the derive route's `held`)
    as one log line naming its handle (`meta[handle_key]`, else its metadata, else its URI) and the reason, as a held
    source's is; with `on_held="raise"`, `HeldDocumentError` naming them. The framework sees a held document as absent:
    its reads are of active records."""
    if not held:
        return
    out = []
    for h in held:
        meta = h.get("meta") or {}
        handle = str(meta[handle_key]) if handle_key and handle_key in meta else \
            json.dumps(meta, sort_keys=True, default=str) if meta else h.get("uri") or h["id"]
        log.warning("document %s was written and is held for review, not served until released (receipt release --id "
                    "%s): %s", handle, h["id"], h["reason"])
        out.append({**h, "handle": handle})
    if on_held == "raise":
        raise HeldDocumentError(out)
