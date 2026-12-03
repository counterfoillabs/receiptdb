# RAG under GDPR: erase a person from everything, and prove it

## The problem

A retrieval-augmented assistant copies what it reads. One customer's file becomes chunks, embeddings, a summary the
assistant keeps, and answers already given to staff. When that customer exercises the right to erasure (GDPR
Article 17), deleting the file leaves the copies, and nothing in a plain vector store links them back to it. Embeddings
can be inverted back into much of their text, so "we deleted the document" isn't the same as "we erased the person".
Regulators expect the erasure to reach every copy, and the controller to be able to show it did.

## How ReceiptDB handles it

- **Each record knows who it is about.** A source carries a `subjects` label (`person:rosa.kettleby`), and every
  record derived from it inherits it: chunks, embeddings, summaries, memories, answers, cached answers.
- **One erasure reaches every copy.** `erase(subject=...)` (or `receipt erase --subject`, or `POST /v1/erase`) removes
  the content, vectors and metadata of every record about the person, in any status, including retracted and
  superseded versions. A tombstone keeps the record's ID and place in the lineage, with the identifiers only as keyed
  hashes. A dry run shows what would go first.
- **A certificate says what was erased**, and which answers had already been given from the person's data, to whom
  and when, so you can tell those people.
- **An independent check.** `receipt verify-erasure <certificate>` reads the database as a separate process and
  confirms every listed record is a tombstone and the identifier is left nowhere.
- **Holds and retention are respected.** A legal hold or a retention requirement keeps what it names through the
  erasure, out of search; the certificate says what was held back and why, and releasing the hold completes it.
- **A target for your DSR platform.** OneTrust and Transcend can send access and erasure requests to ReceiptDB's
  data-subject-request routes ([data-subject requests](../compliance/dsr.md)).

## Run it

- `make demo`, step 4, "Forget me": a customer's file, its chunk and vector, the account summary and an answer built
  from it, erased in one call, with the certificate and the independent check ([demo](../demo.md#4-forget-me)).
- The [worked example](../worked-example.md): erase a person and check it, every step shown, no model or key.
- The [tour](../tour.md#scenario-3-erase-a-person-from-everything), scenario 3, with your own model.

## The limits

- **Backups and WAL archives** aren't reached by an erasure: re-run erasures after a restore and limit backup
  retention. With **(Enterprise)** crypto-shredding and a separate key store, erased text stays unreadable after a
  restore ([erasure](../compliance/erasure.md#erasure-doesnt-reach-backups-by-itself)).
- **Text already sent to a hosted model** is held by that provider; ReceiptDB can't erase it there.
- **Erasure rests on the labels.** Content written without the person's `subjects` label isn't found by a subject
  erasure; the optional personal-data detector helps, and doesn't find everything.
- **Tombstones and the event log remain**, as described in [erasure](../compliance/erasure.md). In Community, set
  `RECEIPTDB_SUBJECT_SECRET` so the stored identifiers are keyed hashes rather than plain digests.
- ReceiptDB gives you records and evidence; whether your processing is lawful is yours to decide
  ([GDPR](../compliance/gdpr.md), [shared responsibility](../compliance/shared-responsibility.md)).
