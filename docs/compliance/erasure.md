# Erasure, legal holds and retention

For whoever answers for a data subject's erasure: what an erasure removes and what it leaves, what it doesn't reach,
how legal holds and retention requirements keep records through it, and how to check one. Backups and restores are in
[ops/backup-restore.md](../ops/backup-restore.md#backups-and-erasure); each of these is also listed in [limitations.md](../limitations.md#erasure).

## What an erasure leaves

### Erased records leave tombstones

An erased record keeps its ID, kind, timestamps and place in
the lineage graph, and keyed hashes of its URI, its content and its data subjects (events, the
status history and released holds keep the same); the text, vectors, labels and readers are gone.
Without `RECEIPTDB_SUBJECT_SECRET` (or Enterprise crypto-shredding, which derives the secret) the
hashes are plain digests that a guess can confirm, and the server says so at startup
([configuration.md](../configuration.md)). Backups taken before the secret was set keep plain digests
until they expire.

### Embeddings and generated text

A vector,
summary, memory or answer built from data about a person is about them too: it carries their
subjects and is erased with them. The asker is a subject of each answer they got (`user:<asked_by>`,
or the identifier itself when it is already `user:…` or `person:…`; not the default `"user"`), so
erasing them erases the questions they asked and the answers, cached answers served to others from
their question included. An
erased vector's bytes stay in the table and the search index files until PostgreSQL reuses the space.
`VACUUM` (and autovacuum) clears the vector from the HNSW index but frees the table's space without
clearing it, so the bytes can stay there until new rows overwrite them; `erase(compact=True)`
(`receipt erase --compact`) rewrites the tables and their indexes (`VACUUM FULL`), which removes them
from those files at once. Text sent to a hosted
model to produce an answer is held by that provider under its terms: ReceiptDB records where it
went (egress labels, `meta.destination`) but can't erase it there.

### What the log and certificates may contain

The event log can't be cleaned except by an erasure, and a certificate leaves the system,
so three rules hold:
- *Reasons* (for a retraction, quarantine, new version, relabel, erasure, retention or hold, and an approval's or a
  release's note and a revocation's reason) are kept in the log in plaintext, for good unless what they are about is
  erased, when the log keeps only their keyed hash (Enterprise's chained log keeps a note already chained:
  [audit-log.md](../enterprise/audit-log.md)). A reason with an email
  address or a `person:` / `user:` identifier is refused (`ReasonError`, HTTP 422); say why without
  naming anyone. Deployments whose ordinary identifiers look like these can set
  `RECEIPTDB_REASON_CHECK=off`. The check can't recognise a plain name. A reason or a note that begins with
  `sha256:` or `hmac<n>:` and isn't that hash alone is refused whatever the setting: the log would take it for a
  reason already replaced by its hash, and an erasure would leave its text (put the hash after the first word).
- *Certificates* come in two forms. The operator's names who asked each answer built on the erased
  data, so they can be told, and an erased URI in plaintext. The data subject's
  (`to_dict(for_subject=True)`, `subject_certificate` in the HTTP response, `receipt erase
  --subject-certificate`) carries the answers' count and dates, the URI's keyed hash (as the erase
  event logged it) and the IDs of the holds that kept records, and names no one else. The operator's also
  carries `seconds`, how long the erasure took as the server measured it; the subject's leaves it out. Both name
  the ledger that erased (`ledger`: its schema, a tenant's with Enterprise, and the ledger's ID, a random UUID), so a
  replay after a restore refuses the certificate in another ledger; a certificate from before this field has none and
  still verifies. Each has its own digest, over everything else it carries; Enterprise signs each.
- *Staff identifiers* (who asked a question, who placed or released a hold, which key made a request)
  are the operator's accountability record and stay in plaintext in the log, the compliance reports
  and the server log, as a bank's audit trail keeps a cashier's name. Erasing a member of staff as a
  data subject removes their memories and the content about them; the log keeps the identifier.
- *Who is behind each event* (`detail.by`): an API key by its ID (`key:<id>`) or as `api-key` for the
  deployment's, a SCIM token as `scim:<id>` (a tenant's) or `scim` (the deployment's), and a signed-in person as `user:<name>` (an email lowercased, as their principal spells it), all
  in plaintext: who caused an event is a staff identifier under the rule above, and a SIEM correlates it with the
  identity provider's sign-in logs by the name. A signed-in person's events carry the name's keyed hash beside it (`by_h`). Erasing that person as a data
  subject (`user:<name>`, an asker) removes their questions, answers and memories, and leaves only that
  hash as `by` on every event they caused: they asked to be gone, so they aren't staff for those
  events. Copies a SIEM took earlier keep the name, with the same hash beside it, and so does an archive of the
  log written before the erasure (`archive-events`, `archive-log`): an archive is a copy no erasure reaches, kept
  under the policy you state; the certificate marks it (`archived_before`). Staff never erased as a subject
  stay named. An access denial (`access_denied`) carries no credential and no client address; the server's
  access log has the address.

## What it doesn't reach

### Erasure doesn't reach backups by itself

Crypto-shredding keeps erased text unreadable after a
restore only with a separate key store on its own PostgreSQL instance, and vectors only with
`RECEIPTDB_SEAL_VECTORS=on` (from a base backup; a clean-stop copy or snapshot keeps the search copy); URIs and labels are never sealed. After a restore, `receipt erase --replay` erases
again what each saved certificate erased, from the certificate alone, and limit backup retention
([ops/backup-restore.md](../ops/backup-restore.md#backups-and-erasure)). The erasure replay and the key store are
tested after a real `pg_dump`/`pg_restore`, with the key store on a second instance, and were
run after a base backup's restore and point-in-time recovery at a million records
([every restore path](../ops/backup-restore.md#every-restore-path-run-at-a-million-records)); a cloud provider's
snapshot has not been run. What a physical copy does by itself, forking the change feed, is
tested on a base backup recovered and promoted and on a crash restart (`make test-ha`).

### Personal data the detector doesn't find

`RECEIPTDB_SCAN=pii`
finds some of the personal data in a source's text, never all of it, and erasure still rests on what the
writer declares. It recognises the configured identifier types (email addresses, phone numbers, card numbers,
IBANs, the national identifiers you add) by pattern and checksum, and names with an English model (Presidio, the
default engine). With the built-in engine (`RECEIPTDB_PII_ENGINE=patterns`) it finds no names or postal addresses at
all, and also misses an address with non-ASCII characters (`josé@exämple.de`), an IBAN written in lower case or with
separators other than single spaces, a card number glued to letters before it (`ID4111111111111111`) or followed by
more digit groups, a card or phone number split across a line break, a phone number written without `+` and with no
context word ("phone", "call"...), an address run into the next sentence with no space when what follows isn't a
lower-case word (`rosa@example.com.Thanks!` is read as one address, so its candidate is wrong), or when the address
ends in a two-letter domain and the next sentence starts with a two-letter word (`rosa@example.io.We will reply`), and anything Presidio
would find by context alone. Under either engine the national identifiers are found only when
`RECEIPTDB_PII_ENTITIES` names them, or your deny file names the type, and under `patterns` an NHS number counts only with a context word ("NHS"). It
doesn't read images or scanned PDFs (there is no OCR), names in other languages (and it takes some words of other languages
for names), identifiers no recogniser knows the format of, or a person referred to by role ("the claimant"). A
finding below its threshold or on the allow list raises nothing; a source whose egress labels keep it from a remote
analyzer is let in as declared; content written before the detector was on is reached only by `receipt pii scan`.
Under `RECEIPTDB_PII_ON_ERROR=allow`, what is written while the analyzer can't answer is let in as declared until
`receipt pii scan` reaches it: in that window a reader under `allow_pii: false` may be shown a document the detector
would have labelled, and an address the promotion rule would have made a subject isn't one yet, so an erasure in the
window doesn't reach it and its certificate can't count it (the default, `quarantine`, holds those writes instead).
It labels sources and framework documents only (the text the LangChain, LlamaIndex, Haystack and Semantic Kernel
adapters write under a reference): an answer whose model named a third party its sources didn't is not analysed. A name raises
`pii` but is never a data subject (only an email address is, once promoted), and every capitalised word the model
takes for a name scores the same (a product, a tool, a building), so false positives are handled by the allow list
and by dismissal ([guides/content-safety.md](../guides/content-safety.md#personal-data-detection)). An erasure by subject doesn't reach a
record where the subject is only a proposed candidate, and a DSR platform's request (`POST /v1/dsr/erasure`, OneTrust,
Transcend) never promotes one: it erases what declares the subject and tells the platform how many records a detector
linked to them were not reached, and `receipt verify-erasure` lists them as outstanding. Promote first (`receipt pii
promote`, or `receipt erase --subject … --promote-candidates`).

## Legal holds and retention

### What a legal hold keeps through an erasure stays in the database

Held records leave search,
answers and the answer cache (status `held`) but keep their text, vectors and labels, readable with the
deployment's API key (with Enterprise's scoped keys, to the `audit` and `admin` scopes), until the last hold covering them is released; the release completes the
erasure. A retention requirement
keeps records the same way until its period ends or it is retired; that erasure completes at the next
`receipt retention` run (or `POST /v1/retention/complete`), not by itself: the Helm chart schedules it daily by default (`retentionJob`, every tenant's schema), anywhere else you do ([ops/backup-restore.md](../ops/backup-restore.md#deferred-erasures-need-receipt-retention-to-run)). A tenant has its own requirements; a tenant created later has none until you place them.

### Retention requirements match by record kind only

A requirement keeps every record of its kind (every answer,
say), not those of one application or label. Narrower selectors may come later.

## Checking an erasure

### Check an erasure independently

`receipt verify-erasure <certificate> --subject <id>` reads the database
directly, not through the erasure code, and reports any record the certificate lists that isn't a clean tombstone
(a clean one has no content, vector or plaintext identifier left, and its row in the rebuild queue, whatever its state,
keeps the reason only as its keyed hash and no worker's error) and any row of any table that still holds the identifier in plaintext, as a whole identifier (`customer:10` and
`person:jane.doe` aren't leftovers of `customer:1` and `person:jane`; what a legal hold keeps is reported apart).
The letters and digits that continue an identifier are the database locale's: any language's under a UTF-8
locale, ASCII's alone under `C`. It can't check content (the certificate doesn't carry it) or backups. It also reports the copies the
certificate names outside the ledger: each LLM observability tool still to delete the erased answers' traces
(`outstanding`) or that refused to (a problem), and an archive of the log the erasure didn't reach (`elsewhere`). It
exits 0 when the erasure is complete, 1 on a problem, and 3 when there is none but something is not yet done: its
first line then reads `no leftovers; N not yet done`.

It checks the certificate is this ledger's first, as the replay does. A certificate that names another ledger (another
ledger ID, or without IDs another schema) is a problem, exit 1: another tenant holding the same document has the same
record IDs and the same subject hash, so the rest of the check would read someone else's data; run it with that
ledger's `--tenant` or `--schema`. A certificate that names this ledger's ID under another schema name (the ledger
restored or renamed) is only noted (`note:`), and a certificate from before certificates named their ledger is checked
as before. When the ledger's own ID didn't come back with a restore, so that its earlier certificates name the old
one and were replayed with `--this-ledger`, `--this-ledger` checks them here too, and notes it.

Without `--subject`, it finds the identifier itself: the subjects (or, for the data subject's form of an erasure by
URI, the URIs) the ledger still holds in plaintext whose keyed hash the certificate carries, in any secret layer. It
looks where the ledger keeps subjects (records' subjects, a detector's candidates, holds, held-back erasures, waiting DSR
requests, a signed-in person's events), so after a complete erasure it finds none and checks the tombstones; after a restore it finds what
came back. A name written only in a record's text is found with `--subject`.

## The event log

### The event log grows until it's archived

`receipt archive-events --before <date> --out <file>` (Enterprise
with the audit chain: `receipt-ee archive-log`) writes the events and status history older than a date to a file
and deletes them in batches; nothing younger than 183 days goes (the EU AI Act's six months of logs). Deleting a
million events took 12.8 s on a CCX33 ([benchmarks.md](../benchmarks.md)); the space is reused, not returned. After
archiving, point-in-time replays and follow-ups reach back only to the cut, and a change-feed consumer whose
cursor was archived resumes from the oldest remaining event (it may see some again, never miss one). The archive
keeps the events as they stood: a later erasure can't redact what they say about the subject (a signed-in name in
`detail.by`, an asker), so its certificate says the log before the cut was archived (`archived_before`). Run it on a
schedule (the Helm chart's `jobs` value takes a command and a cron expression).
