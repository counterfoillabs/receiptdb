"""Agent memory with provenance: a Mem0-style API on top of the ledger.

    memory = ReceiptMemory(ledger, embedder, ClaudeMemoryModel())
    memory.add([{"role": "user", "content": "I'm vegetarian"}], user_id="alice")
    memory.search("dinner ideas", user_id="alice", policy=Policy(min_trust="medium"))
    memory.history(memory_id)

Differences from an add-only memory layer:
- Every memory is derived from a source (a conversation turn, a tool result, a document) and
  inherits its trust and license labels, so retrieval can exclude memories learned from
  untrusted content, and retracting a source removes every memory learned from it.
- When a new fact updates or contradicts an existing memory, the old memory is *superseded*
  (kept for history, never retrieved) instead of left to contradict the new one, and anything
  derived from it, such as answers already given, is flagged.
- A source can't supersede a memory that is more trusted than itself. Its claim is stored as a
  *contesting* memory instead, which a trust policy filters out, so an untrusted web page or
  email can't overwrite what the user said.
"""

import dataclasses
import json
import logging
import uuid
from dataclasses import dataclass
from typing import Literal, Protocol

from psycopg import sql

from .columns import RECORDS_SQL
from .embedders import Embedder
from .labels import _clauses, may_send, source_labels, tighten, user_principal
from .ledger import (UNOPENED_REASONS, AccessDenied, EgressError, Ledger, NotFoundError, Policy, ReceiptError, _acl_where,
                     _label_where, plural)

log = logging.getLogger(__name__)

Event = Literal["ADD", "UPDATE", "DELETE", "NONE"]


@dataclass
class Decision:
    event: Event
    memory: str  # the text to store (ADD/UPDATE); ignored for DELETE/NONE
    target: str | None = None  # id of the existing memory affected (UPDATE/DELETE/NONE)


class MemoryModel(Protocol):
    """The LLM side of memory: what to remember, and how it relates to what's already known."""

    name: str  # recorded in each memory's transform, e.g. "claude-opus-5@m1"

    def extract(self, text: str, user_id: str) -> list[str]: ...

    def decide(self, fact: str, existing: list[tuple[str, str]]) -> Decision: ...


DEFAULT_CONVERSATION_LABELS = {"trust": "medium", "license": "internal"}


def _with_owner(readers, user_id: str) -> list[list[str]]:
    """`readers` (one clause or a list of clauses) plus a clause only the user satisfies."""
    return [list(c) for c in _clauses(readers)] + [[user_principal(user_id)]]


def _as_owner(policy: Policy | None, user_id: str) -> Policy:
    """The memory API reads a user's memories on their behalf: add the user's own principal (the
    routes check that a signed-in caller is that user)."""
    policy = policy or Policy()
    if policy.bypass_acl:
        return policy
    return dataclasses.replace(policy, principals=tuple(sorted({*(policy.principals or ()), user_principal(user_id)})))


@dataclass
class _Step:
    """One extracted fact, decided (by the model) but not yet written."""
    fact: str
    decision: Decision
    vector: list[float] | None  # for the memory text to write (ADD and UPDATE)


@dataclass
class MemoryPlan:
    """What an `add` will write, worked out without a transaction or a held connection: the facts the model
    extracted, its decisions, and the vectors of the memories to write. `ReceiptMemory.apply` writes it."""
    text: str
    uri: str
    labels: dict
    user_id: str
    transform: str
    own: dict  # the memories' own labels (readers, ai_generated, an expiry)
    steps: list[_Step]


def check_owner(access, user_id: str) -> None:
    """A signed-in user acts only on their own memories (the admin scope excepted); the ledger's caller
    (`Ledger.access`, roadmap M2-16) says who that is. No access: the library's own use, unrestricted."""
    if access is not None and access.user is not None and access.user != user_id and not access.admin:
        raise AccessDenied("you can only access your own memories")


class ReceiptMemory:
    def __init__(self, ledger: Ledger | None, embedder: Embedder, model: MemoryModel, candidates: int = 5,
                 separate_index: bool = False):
        """`separate_index=True` keeps memories' vectors out of the ledger's main search index (a memory
        embedding model that differs from the documents', RECEIPTDB_MEMORY_EMBED_MODEL): they are stored and
        searched in the side index of their own model. `ledger` may be None for `plan`, which needs none."""
        self.ledger = ledger
        self.embedder = embedder
        self.model = model
        self.candidates = candidates  # existing memories shown to the model when deciding
        self.separate_index = separate_index

    # ------------------------------------------------------------------ write

    def add(
        self,
        messages: str | list[dict],
        user_id: str,
        *,
        source: str | None = None,
        labels: dict | None = None,
        run_id: str | None = None,
        expires_at: str | None = None,
    ) -> dict:
        """Extract memories from `messages` and reconcile them with the user's existing memories.

        `source` identifies where the content came from (default: a new conversation turn), and
        `labels` its trust and license; a web page or tool result should be labelled accordingly.
        `expires_at` (an ISO 8601 time) makes the memories learned here stop being served then.
        Returns ``{"results": [{"id", "memory", "event", "previous"?, "held"?}, ...], "held"}`` like Mem0's, with
        `held` true for a memory an ingestion scanner held with the conversation (written, not served until a
        reviewer releases it) and, for the call, when any is.

        The model's work (extracting facts, deciding what each one does, embedding) runs first, with no
        transaction open; then everything is written in one transaction (`apply`), each memory it updates or
        deletes locked and re-checked, so a concurrent edit can't fork a memory (issue hunt H-013) and a
        failure part-way writes nothing (roadmap M2-11). The server runs the steps on separate connections,
        so no pooled connection waits on the model (audit F-21).
        """
        text = self.text_of(messages)
        self.check_egress(labels, source)
        facts = self.model.extract(text, user_id)
        plan = self.plan(text, facts, self.candidates_for(facts, user_id), user_id, source=source, labels=labels,
                         run_id=run_id, expires_at=expires_at)
        return self.apply(plan)

    @property
    def destination(self) -> str | None:
        """Where the memory model sends what it reads, for egress labels (`ModelMemory`'s is its chat model's); None
        for a model in the process."""
        return getattr(self.model, "destination", None)

    def check_egress(self, labels: dict | None, source: str | None = None) -> None:
        """Refuse, before anything is sent, a conversation whose egress labels don't allow the memory model's
        destination (GB-6) or the embedder's (GB-8): the model reads all of it and the memories learned from it carry
        its labels, so there is nothing to leave out."""
        from .embedders import destination_of
        egress = source_labels(labels or DEFAULT_CONVERSATION_LABELS, source or "conversation://").egress
        for what, dest in (("memory model", self.destination), ("embedder", destination_of(self.embedder))):
            if dest is not None and not may_send(egress, dest):
                raise EgressError(f"the conversation's egress labels don't allow the {what}'s destination {dest!r}: "
                                  "nothing was sent to it and nothing was remembered")

    @staticmethod
    def text_of(messages: str | list[dict]) -> str:
        return messages if isinstance(messages, str) else "\n".join(f"{m['role']}: {m['content']}" for m in messages)

    def candidates_for(self, facts: list[str], user_id: str) -> dict[str, list[tuple[str, str]]]:
        """For each fact, the user's existing memories the model sees when deciding (reads only)."""
        check_owner(self.ledger.access, user_id)
        # only memories whose egress labels allow the memory model are shown to it (GB-6)
        policy = Policy(destination=self.destination) if self.destination is not None else None
        return {fact: [(m["id"], m["memory"]) for m in self.search(fact, user_id, limit=self.candidates, policy=policy)]
                for fact in dict.fromkeys(facts)}

    def plan(self, text: str, facts: list[str], existing: dict[str, list[tuple[str, str]]], user_id: str, *,
             source: str | None = None, labels: dict | None = None, run_id: str | None = None,
             expires_at: str | None = None) -> MemoryPlan:
        """The model's decisions and the vectors to write, without touching the database."""
        # No user reference in the URI at all (an unsalted hash of an email is reversible): the link to
        # the user lives only in metadata, which erasure removes.
        uri = source or f"conversation://{run_id or uuid.uuid4()}"
        labels = dict(labels or DEFAULT_CONVERSATION_LABELS)
        if source is None:  # the conversation itself: the application recorded it, so its origin is known (M3-17)
            labels.setdefault("unknown_provenance", False)
        # Everything learned here is about this user, so `forget(user_id)` can erase it later.
        labels["subjects"] = sorted({*labels.get("subjects", []), f"user:{user_id}"})
        if source is None:  # the conversation itself is the user's; a named source (a web page) may be shared
            labels["readers"] = _with_owner(labels.get("readers"), user_id)
        own = {"ai_generated": True, "readers": [user_principal(user_id)], **({"valid_to": expires_at} if expires_at else {})}
        steps = []
        for fact in facts:
            shown = existing.get(fact, [])
            d = self.model.decide(fact, shown)
            if d.event in ("UPDATE", "DELETE") and d.target not in {mid for mid, _ in shown}:
                d = Decision("ADD", d.memory or fact)  # the model pointed at something it wasn't shown
            steps.append(_Step(fact, d, None))
        texts = [st.decision.memory or st.fact for st in steps if st.decision.event in ("ADD", "UPDATE", "DELETE")]
        # DELETE may turn into ADD in apply (a contesting claim), so its text gets a vector too.
        vectors = self._embed_many(texts)
        it = iter(vectors)
        for st in steps:
            if st.decision.event in ("ADD", "UPDATE", "DELETE"):
                st.vector = next(it)
        return MemoryPlan(text, uri, labels, user_id, f"memory:{self.model.name}", own, steps)

    def apply(self, plan: MemoryPlan) -> dict:
        """Write `plan` in one transaction: the source, then each decision, its target locked first."""
        led = self.ledger
        check_owner(led.access, plan.user_id)
        results = []
        with led.conn.transaction():
            # A memory is about its user by construction (labelled `user:<id>`): the personal-data detector analyses
            # sources, not memories (ADR-0032, question 6); the other scanners still screen it.
            detect, led.detect = led.detect, False
            try:
                src = led.put_source(plan.text, plan.uri, plan.labels)
            finally:
                led.detect = detect
            src_row = led._record(src)
            src_trust, src_held = src_row["trust"], src_row["status"] == "quarantined"
            for st in plan.steps:
                d = st.decision
                if d.event == "NONE":
                    results.append({"id": d.target, "memory": st.fact, "event": "NONE"})
                    continue
                target = self._current_version(d.target) if d.event in ("UPDATE", "DELETE") else None
                if d.event == "UPDATE" and target is None:
                    # Retracted or deleted since the model saw it: the updated text stands on its own; keep it.
                    d = Decision("ADD", d.memory or st.fact)
                if d.event == "DELETE" and target is None:
                    # The fact only contradicted a memory that is gone: nothing to delete, and the fact on its own
                    # was never judged worth keeping (the model saw it as a contradiction).
                    results.append({"id": d.target, "memory": st.fact, "event": "NONE"})
                    continue
                if d.event == "DELETE" and src_held:
                    # A conversation a scanner held changes nothing in force (BM-1): the memory stays until a reviewer
                    # releases the conversation, and the contradiction alone was never judged worth keeping.
                    results.append({"id": target["id"], "memory": st.fact, "event": "NONE", "held": True})
                    continue
                contests = None
                if target is not None and (target["trust"] > src_trust or src_held):
                    # Less trusted content may not overwrite more trusted memory, and content a scanner held isn't
                    # trusted yet (BM-1): record a competing claim.
                    contests, d = target["id"], Decision("ADD", d.memory or st.fact)
                if d.event == "DELETE":
                    led.supersede_ids([target["id"]], f"contradicted by {src[:10]}")  # the record, never the URI (ADR-0019)
                    results.append({"id": target["id"], "memory": st.fact, "event": "DELETE"})
                    continue
                meta = {"user_id": plan.user_id, "event": d.event}
                if contests:
                    meta["contests"] = contests
                if d.event == "UPDATE":
                    # Linked through metadata, not an edge: the new memory must not be superseded with the old.
                    meta["supersedes"] = target["id"]
                mid = led.derive("memory", d.memory or st.fact, [src], plan.transform, meta=meta, labels=plan.own)
                self._store_vector(mid, st.vector)
                result = {"id": mid, "memory": d.memory or st.fact, "event": d.event}
                if contests:
                    result["contests"] = contests
                if d.event == "UPDATE":
                    led.supersede_ids([target["id"]], f"updated by {mid[:10]} from {src[:10]}")
                    result["previous"] = target["id"]
                results.append(result)
            # A memory derived from a conversation a scanner held is held with it: written, not served until released
            # (AY-19). Said per memory and for the call, so the agent doesn't take an `ADD` as saved.
            written = [r["id"] for r in results if r["event"] in ("ADD", "UPDATE")]
            held = {r["id"] for r in led.conn.execute(
                "SELECT id FROM records WHERE id = ANY(%s) AND status = 'quarantined'", (written,))} if written else set()
            for r in results:
                if r["event"] in ("ADD", "UPDATE"):
                    r["held"] = r["id"] in held
        return {"results": results, "held": any(r.get("held") for r in results)}

    def _current_version(self, memory_id: str) -> dict | None:
        """The memory now in force for `memory_id`, locked for this transaction: itself if it's still active,
        else the active version that superseded it (a concurrent update got there first, so this one applies
        on top of it), else None (retracted, erased or deleted)."""
        seen = set()
        current = memory_id
        while current and current not in seen and len(seen) < 50:
            seen.add(current)
            row = self.ledger.conn.execute(
                "SELECT id, status, trust FROM records WHERE id = %s AND kind = 'memory' FOR UPDATE", (current,)).fetchone()
            if row is None:
                return None
            if row["status"] in ("active", "quarantined"):
                return row
            if row["status"] != "superseded":
                return None
            nxt = self.ledger.conn.execute(
                "SELECT id FROM records WHERE kind = 'memory' AND meta @> %s::jsonb ORDER BY created_at DESC, id LIMIT 1",
                (json.dumps({"supersedes": current}),)).fetchone()
            current = nxt["id"] if nxt else None
        return None

    def _embed_many(self, texts: list[str]) -> list[list[float]]:
        if not texts:
            return []
        many = getattr(self.embedder, "embed_many", None)
        return list(many(texts)) if many else [self.embedder.embed(t) for t in texts]

    def _store_vector(self, mid: str, vector: list[float]) -> None:
        # Not "supplied": the ledger computed it with its own embedder, so identical text may reuse it.
        self.ledger._put_embedding(mid, vector, self.embedder.model, index=not self.separate_index)

    def update(self, memory_id: str, text: str, reason: str = "edited", labels: dict | None = None,
               expires_at: str | None = None) -> str:
        """Manually replace a memory's text; the old version is superseded and kept in history. `labels`
        (a bound key's floor, say) are tightened into the new version's own labels, never loosening them.
        The new version keeps the old one's expiry unless `expires_at` sets another.

        The vector is computed first; then one transaction locks the memory, checks it's still active, and
        writes the new version: a concurrent edit of the same memory waits, then finds it replaced and is
        refused, so a memory never forks (issue hunt H-013)."""
        self.own(memory_id)  # checked before the embedder is called; again under the lock below
        vector = self.embedder.embed(text)
        led = self.ledger
        with led.conn.transaction():
            old = self.own(memory_id)
            led.conn.execute("SELECT 1 FROM records WHERE id = %s FOR UPDATE", (old["id"],))
            old = led._record(old["id"])  # after the lock: what a concurrent edit committed
            if old["kind"] != "memory" or old["status"] != "active":
                raise ReceiptError(f"{memory_id[:10]} is not an active memory (edited or deleted meanwhile?)")
            parents = [r["parent"] for r in led.conn.execute("SELECT parent FROM edges WHERE child = %s", (old["id"],))]
            meta = {**old["meta"], "event": "UPDATE", "supersedes": old["id"]}
            owner = [user_principal(old["meta"]["user_id"])] if old["meta"].get("user_id") else None
            expiry = expires_at or (old["own_labels"] or {}).get("valid_to")
            own = tighten({"ai_generated": False, **({"readers": owner} if owner else {}),
                           **({"valid_to": expiry} if expiry else {})}, labels)
            mid = led.derive("memory", text, parents, "memory:manual@1", meta=meta, labels=own)
            self._store_vector(mid, vector)
            led.supersede_ids([old["id"]], f"{reason}: replaced by {mid[:10]}")
        return mid

    def forget(self, user_id: str, reason: str = "user requested erasure", compact: bool = False):
        """Erase everything about a user: their conversations, memories, and anything derived from them.

        Returns an `ErasureCertificate`. Other users' memories are untouched. A signed-in user may forget
        themselves; a service key, which acts for anyone, needs the admin scope.
        """
        access = self.ledger.access
        check_owner(access, user_id)
        if access is not None and access.user is None and not access.admin:
            raise AccessDenied("forgetting a user needs the admin scope for a service key")
        return self.ledger.erase(subject=f"user:{user_id}", reason=reason, compact=compact)

    def delete(self, memory_id: str, reason: str = "deleted") -> None:
        """Retract a memory and everything derived from it."""
        self.ledger.retract_ids([self.own(memory_id)["id"]], reason)

    def delete_many(self, memory_ids: list[str], reason: str = "deleted") -> int:
        """Retract several memories (and everything derived from them) in one transaction. Returns how many
        records changed. Unlike `forget`, the memories stay as tombstoned history and the user isn't erased."""
        ids = [self.own(m)["id"] for m in memory_ids]
        return self.ledger.retract_ids(ids, reason).count if ids else 0

    def delete_all(self, user_id: str, reason: str = "deleted") -> int:
        """Retract every active memory of a user, in one transaction. Returns how many records changed. The library
        and a caller who may bypass access checks reach all of them; any other caller only those it may read, as
        `get_all` lists them (0.5 gate, G-2: a bound key reached memories it couldn't read)."""
        access = self.ledger.access
        check_owner(access, user_id)
        params: dict = {"meta": json.dumps({"user_id": user_id})}
        where = ["r.kind = 'memory'", "r.status = 'active'", "r.meta @> %(meta)s::jsonb"]
        if access is not None and not (access.may_bypass and access.principals is None):
            where += _acl_where(self.ledger._constrain(_as_owner(None, user_id)), "r", params)
        ids = [r["id"] for r in self.ledger.conn.execute(f"SELECT id FROM records r WHERE {' AND '.join(where)}", params)]
        return self.ledger.retract_ids(ids, reason).count if ids else 0

    def own(self, memory_id: str) -> dict:
        """A memory the caller may act on: readable by them (the ledger's access) and, for a signed-in user,
        their own. Anything else is reported as not found or forbidden."""
        rec = self.ledger.get(memory_id, exact=True)
        if rec["kind"] != "memory":
            raise NotFoundError("no memory with that id")
        check_owner(self.ledger.access, rec["meta"].get("user_id", ""))
        return rec

    # ------------------------------------------------------------------- read

    def search(self, query: str, user_id: str, limit: int = 5, policy: Policy | None = None,
               include_contested: bool = False) -> list[dict]:
        """The user's memories nearest `query`. A contesting memory (a less trusted source's claim against a
        memory it couldn't overwrite) is left out unless `include_contested`: it's kept for review, not served."""
        check_owner(self.ledger.access, user_id)
        policy = dataclasses.replace(_as_owner(policy, user_id), kinds=("memory",))
        meta = {"user_id": user_id}
        fetch = limit if include_contested else limit * 2 + 5  # room for the contesting ones left out below
        if self.separate_index:
            hits = self.ledger.search_vector(self.embedder.embed(query), self.embedder.model, policy, fetch, meta,
                                             side_index=True)
        else:
            hits = self.ledger.search(query, self.embedder, policy, k=fetch, meta=meta)
        out = [
            {"id": h.record_id, "memory": h.payload, "score": 1.0 - h.distance, "trust": h.labels.trust_name,
             "license": h.labels.license, "origins": list(h.labels.origins),
             **({"contests": h.meta["contests"]} if h.meta and h.meta.get("contests") else {})}
            for h in hits if include_contested or not (h.meta and h.meta.get("contests"))
        ]
        return out[:limit]

    def get_all(self, user_id: str, policy: Policy | None = None, include_contested: bool = False) -> list[dict]:
        """The user's active memories, oldest first, filtered by `policy` like search (default: Policy()); the
        contesting ones only with `include_contested`. A memory whose sealed text can't be opened now (its key not in
        the key store, or a value that doesn't decrypt) is left out, with a warning: an agent reads `memory` as what
        it knows, and the marker in its place isn't (M5-53)."""
        check_owner(self.ledger.access, user_id)
        params: dict = {"meta": json.dumps({"user_id": user_id})}
        where = ["r.kind = 'memory'", "r.status = 'active'", "r.meta @> %(meta)s::jsonb"]
        if not include_contested:
            where.append("NOT (r.meta ? 'contests')")
        # As the caller may read (M2-16), as search does: the ledger's access constrains the owner's policy.
        where += _label_where(self.ledger._constrain(_as_owner(policy, user_id)) or Policy(bypass_acl=True), "r", params)
        rows = self.ledger.conn.execute(
            f"SELECT id, payload, trust, license, origins, created_at FROM records r WHERE {' AND '.join(where)} "
            "ORDER BY created_at, id", params).fetchall()
        out, unopened = [], 0
        for r in rows:
            text = self.ledger._open(r["payload"])
            if self.ledger._unopened(r["payload"], text):
                unopened += 1
                continue
            out.append({"id": r["id"], "memory": text, "trust": r["trust"], "license": r["license"],
                        "origins": r["origins"], "created_at": r["created_at"].isoformat()})
        if unopened:
            log.warning("%s left out: their sealed text can't be opened (a key not in the key store, or a value that "
                        "doesn't decrypt)", plural(unopened, "memory"))
        return out

    def history(self, memory_id: str) -> list[dict]:
        """Every version of a memory, oldest first, with status and the reason it changed. A version whose sealed
        text can't be opened now keeps its place in the chain with `memory` None and `unavailable` saying why, never
        the marker as its text (M5-53)."""
        rec = self.own(memory_id)
        chain, seen = [rec], {rec["id"]}
        while chain[0]["meta"].get("supersedes") and chain[0]["meta"]["supersedes"] not in seen:  # back to the first
            prev = self.ledger._record(chain[0]["meta"]["supersedes"])
            seen.add(prev["id"])
            chain.insert(0, prev)
        while len(chain) < 1000:  # walk forward to the latest version (bounded: metadata can be written by clients)
            nxt = self.ledger._open_row(self.ledger.conn.execute(
                sql.SQL("SELECT {} FROM records WHERE kind = 'memory' AND meta->>'supersedes' = %s").format(RECORDS_SQL),
                (chain[-1]["id"],)
            ).fetchone())
            if not nxt or nxt["id"] in seen:
                break
            seen.add(nxt["id"])
            chain.append(nxt)
        stored = {r["id"]: r["payload"] for r in self.ledger.conn.execute(
            "SELECT id, payload FROM records WHERE id = ANY(%s)", ([r["id"] for r in chain],))}
        out = []
        for r in chain:
            # The version asked for came through `get`, which gives `payload` None and why (M5-56); the others carry
            # the marker `_open_row` gave, read against the stored value.
            if r["payload"] is None and "unavailable" in r:
                why = r["unavailable"]
            else:
                why = UNOPENED_REASONS[r["payload"]] if self.ledger._unopened(stored.get(r["id"]), r["payload"]) else None
            out.append({"id": r["id"], "memory": None if why else r["payload"], "status": r["status"],
                        "reason": r["status_reason"], "origins": r["origins"], "created_at": r["created_at"].isoformat(),
                        **({"unavailable": why} if why else {})})
        return out
