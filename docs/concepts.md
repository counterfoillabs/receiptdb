# Concepts

The terms the rest of these pages use, one paragraph each, for anyone new to ReceiptDB. Each entry links the page
that has the full rule.

## The core

- **Receipt.** Every chunk, embedding, agent memory, summary and answer stored in ReceiptDB carries a *receipt*. The
  receipt records what the record was derived from, which model or transform produced it, and the trust, license and
  privacy labels it inherited. ReceiptDB enforces receipts on both writes and reads
  ([README](../README.md#capabilities)).
- **Record.** What ReceiptDB stores: a source, a part (a versioned page or document of a source), or a chunk,
  embedding, memory, summary or answer derived from them.
  Records are identified by content hash. Each one links to its inputs and names the versioned transform (chunker,
  extractor, embedding model, agent) that produced it.
- **Derivation.** The link from a derived record to its inputs. The derivation graph is an ordinary table in
  PostgreSQL ([How it works](../README.md#how-it-works)), and `explain(record)` (`receipt explain`) returns the full
  derivation tree behind any answer.
- **Label inheritance.** Trust, license, PII and AI-generated labels flow from sources to everything derived from them
  under conservative, well-defined rules. Every rule fails closed: a derived record is never more trusted, or less
  restricted, than its least favourable input ([the rules](../README.md#label-inheritance-rules)).
- **Readers.** Sources carry `readers`, for example `["group:finance"]`. Derived records (summaries, memories,
  answers) inherit access from **every** input, and revoking access to a source revokes it on everything built from
  it. Searches that don't say who is asking see only unrestricted data.
- **Retraction.** Retract a source and every downstream chunk, memory, embedding, summary and answer is retracted in
  one transaction. A dry run shows the impact first.
- **Supersession.** A changed source, or with page-level versioning just the changed page, supersedes its previous
  version and everything derived from it, answers already given included. Only text that actually changed is
  re-embedded.
- **Erasure.** Tag sources with the people they're about (`subjects`). `erase(subject=...)` removes that person's
  data from every chunk, embedding, summary, memory and answer derived from it, in any status. Vectors and text are
  deleted, tombstones stay for audit, and a certificate lists the answers that had used the data.

## Enterprise: synced permissions

- **The copy.** A synced document's readers are a copy, as fresh as its connector's last pass: about a minute for a
  watcher, the schedule's interval for the others, and older when a sync has stopped (an expired token, a lapsed
  licence, a crashed watcher). For a source where that isn't good enough, the API server can read a document's
  permissions again before it returns anything built from it: the copy decides first, and the recheck only removes
  ([The live recheck at the source](enterprise/live-recheck.md)).
- **Marks.** A change feed is never trusted, only followed: it marks the items that changed, durably and with the
  cursor that follows them in one transaction; each is then read again from the source, permissions first. Nothing
  marked is lost to a crash: it is replayed, or still marked ([Change-driven syncs](enterprise/connectors/change-feeds.md)).
- **Reconcile.** The engine watcher's backstop: every `--reconcile-every` (default a day), after a lapse, and at its
  first start, it reads every document's readers again. A change the feed can't place reaches the copy only at the
  next reconcile ([A document's readers from the engine](enterprise/engine-readers.md)).
