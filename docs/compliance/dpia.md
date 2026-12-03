# DPIA template: ReceiptDB

For a data protection officer carrying out a data protection impact assessment (GDPR Art. 35) of a system built on
ReceiptDB: a template with ReceiptDB's facts filled in and every judgment left to you.

ReceiptDB gives you the evidence; how you use it determines compliance. It is not legal advice or a conformity assessment.

**Using it.** Copy the sections into your own DPIA. What ReceiptDB stores and does is filled in from its documentation
and tests; every cell marked *[your assessment]* is yours, as are the purposes, the lawful basis and the decision
whether the processing may go ahead. The parts follow Art. 35(7): (a) a description of the processing, (b) necessity
and proportionality, (c) the risks to people's rights and freedoms, (d) the measures that address them. *Edition*
reads as on [the GDPR page](gdpr.md#gdpr-what-receiptdb-records-and-what-stays-yours).

## 1. Description of the processing

**What ReceiptDB stores**, all of it in the PostgreSQL database you give it (with Enterprise crypto-shredding, the
subjects' keys also in the key store you give it). Nothing is deleted by age unless you set a retention rule.

| Data | What it holds | Removed by |
|---|---|---|
| Sources | the text you ingest, its URI, labels (readers, trust, licence, egress) and the data subjects it is about | retraction (out of use), erasure, a retention rule |
| Chunks, summaries, memories | text derived from sources, carrying their inputs' labels and data subjects | as their sources; erasure of any subject they carry |
| Embeddings | a vector per chunk or memory, in the search index and a durable copy | as their chunk; the bytes stay until overwritten or `VACUUM FULL` ([embeddings](erasure.md#embeddings-and-generated-text)) |
| Answers | the question, the answer, who asked, when, the model, and the sources used | erasure of the asker or of any subject an input carries, a retention rule |
| Tombstones | an erased record's ID, kind, timestamps and keyed hashes of its URI, content and subjects | never: they keep the lineage, and an erased URI accepts no new content; without `RECEIPTDB_SUBJECT_SECRET` the hashes are plain digests a guess can confirm ([tombstones](erasure.md#erased-records-leave-tombstones)) |
| The event log | every lifecycle change; data subjects only as keyed hashes with `RECEIPTDB_SUBJECT_SECRET` set, plain digests a guess can confirm without it ([what it may contain](erasure.md#what-the-log-and-certificates-may-contain)) | archiving, at least six months old ([the event log](erasure.md#the-event-log)) |
| Certificates | what each erasure removed and kept, the answers it affected and who asked them | kept by you |
| Holds and retention requirements | the matter or authority, the reason, who placed them | release or retirement |
| Data-subject requests | the platform's request ID, and the subject while a request waits on held records | completion |
| Personal-data detections | the category and place of each finding, no matched text (when detection is on) | erasure of the source |

**Yours to describe** *[your assessment]*: the purposes; the lawful basis for each; the categories of data subjects
(employees, customers, applicants); the categories of personal data in your sources, special categories included; the
volumes; who uses the system and with which rights; the recipients (section 2); the retention periods you set.

## 2. The data flows

Every arrow out of your network goes to a destination a setting names, and only then
([what leaves your network](../ops/security.md#what-leaves-your-network)). Nothing goes to Counterfoil Labs. The
recipients, each only when configured: the embedder and any scanner service (text of new sources); the model, which
ReceiptDB itself calls only from `receipt ask`, model grounding (`RECEIPTDB_GROUNDING=model`), the model scanner
(`RECEIPTDB_SCAN=model`) and memory extraction; Langfuse or Phoenix (answer receipts, their content too by default:
`RECEIPTDB_ANSWER_SPANS_CONTENT=unrestricted`); a SIEM, webhooks and OpenLineage (events and lineage); Transcend or
OneTrust (each request's result); with Enterprise, your KMS or Vault (key operations), your identity provider
(sign-in) and the connectors' sources. Whether each is your processor, and whether a transfer outside the EEA arises,
is yours to assess.

**Ingest.**

```mermaid
flowchart LR
  A["Your sources or connectors"] --> B["ReceiptDB API"]
  B --> C["Scanners and personal-data detection<br/>(optional; a hosted service only if set)"]
  B --> D["Chunks, labels and data subjects<br/>(your PostgreSQL)"]
  D --> E["Embedder<br/>(local, or a provider you set)"]
  E --> F["Embeddings<br/>(your PostgreSQL)"]
```

**Ask and answer.**

```mermaid
flowchart LR
  U["A user or agent"] --> APP["Your application"]
  APP --> S["ReceiptDB search, under the caller's labels<br/>(your PostgreSQL)"]
  S --> APP
  APP --> M["The model your application calls<br/>(egress labels say where results may go)"]
  M --> APP
  APP --> R["POST /v1/answers: the answer and its receipt<br/>(your PostgreSQL)"]
  APP --> U
```

The ReceiptDB server makes no model call to answer: your application does, and records the answer. ReceiptDB calls a
model itself only on the four paths above (`receipt ask`, model grounding, the model scanner, memory extraction).

**Erasure and requests.**

```mermaid
flowchart LR
  P["Your DSR platform or operator"] --> B["/v1/dsr/erasure or receipt erase"]
  B --> C["Cascade through everything derived<br/>(holds and retention requirements keep theirs)"]
  C --> K["Certificate"]
  K --> P
  C --> W["Change feed and webhooks<br/>(to the systems you connect)"]
```

**Backup and restore.**

```mermaid
flowchart LR
  D["Your PostgreSQL"] --> BK["Your backups"]
  KS["Key store (Enterprise)<br/>on a separate instance"] --> KB["Its own backups"]
  BK --> RS["A restore"]
  RS --> RE["Re-run the erasures made since,<br/>then receipt verify-erasure"]
```

## 3. Necessity and proportionality

*[your assessment]*: why an AI system answering from these sources; why each source; what a smaller set would lose.
The measures ReceiptDB offers for minimisation and storage limitation:

- personal-data detection on new sources, which labels what it finds so it can be restricted or erased (Community;
  `RECEIPTDB_SCAN=pii`, off by default; it can miss data, [what it doesn't find](erasure.md#personal-data-the-detector-doesnt-find));
- labels that restrict who may read each source and every record derived from it (Community);
- retention by record kind and age, and retention requirements for the periods you must keep (Community);
- erasure through everything derived from a person's data, with a certificate (Community);
- per-subject encryption and crypto-shredding, and sealed vectors (`RECEIPTDB_SEAL_VECTORS`), so backups and replicas
  hold ciphertext only (Enterprise).

## 4. Risks and measures

| Risk | ReceiptDB's measure | Edition | Evidence | What remains | Likelihood | Severity | Your measures |
|---|---|---|---|---|---|---|---|
| Re-identification from embeddings (section 5) | An embedding carries its text's data subjects and is erased with them; `erase(compact=True)` runs `VACUUM FULL` after the erasure | Community | `tests/test_erasure.py::test_subject_erasure_reaches_every_derivative_and_reports_answers`, `tests/test_erasure.py::test_source_erasure_with_compaction` | a deleted vector's bytes until overwritten or `VACUUM FULL`; embeddings in backups | *[your assessment]* | *[your assessment]* | *[your assessment]* |
| Re-identification from embeddings in backups | Sealed vectors: the durable copy encrypted under the subject's key, so a restore from a base backup can't bring an erased subject's vectors back | Enterprise | `ee/tests/test_sealed_vectors.py::test_a_restore_cannot_bring_back_an_erased_subjects_vectors` | held vectors survive by design; a disk or volume snapshot, or a dump with unlogged data, holds the search copy in plaintext | *[your assessment]* | *[your assessment]* | *[your assessment]* |
| Erased data back after a restore | `receipt erase --replay` erases again what each saved certificate erased, from its keyed hashes; `receipt verify-erasure` reports what a certificate's erasure left or what came back | Community | `tests/test_erasure_replay.py::test_a_replay_erases_again_what_a_restore_brought_back`, `tests/test_verify_erasure.py::test_each_kind_of_leftover_is_caught` | an erasure doesn't reach a backup: replay the certificates since the backup's point after a restore, and limit backup retention ([backups](../ops/backup-restore.md#backups-and-erasure)) | *[your assessment]* | *[your assessment]* | *[your assessment]* |
| Erased text readable in a restored backup | Erasing a person destroys their key; with a separate key store, a restored database can't read their text | Enterprise | `ee/tests/test_crypto.py::test_with_a_separate_key_store_a_restored_backup_stays_unreadable` | URIs and labels are never sealed | *[your assessment]* | *[your assessment]* | *[your assessment]* |
| Held records kept with their content | A held record leaves search, answers and the cache until the hold is released | Community | `tests/test_holds.py::test_a_held_record_leaves_retrieval_and_cant_be_brought_back`, `ee/tests/test_rbac.py::test_withdrawn_content_is_for_audit_and_admin` | the content stays in the database while held, readable with the deployment's API key (with Enterprise's scoped keys, to the `audit` and `admin` scopes only) ([holds](erasure.md#what-a-legal-hold-keeps-through-an-erasure-stays-in-the-database)) | *[your assessment]* | *[your assessment]* | *[your assessment]* |
| Personal data in the log or certificates, which an erasure can't clean | Data subjects and personal URIs only as keyed hashes in the log; a reason naming a person refused; the subject's certificate names no one else | Community | `tests/test_erasure.py::test_lifecycle_events_never_log_a_personal_uri_in_plaintext`, `tests/test_log_and_certificates.py::test_a_reason_naming_someone_is_refused_and_nothing_changes`, `tests/test_log_and_certificates.py::test_the_subject_certificate_names_no_one_else` | staff identifiers (who asked, who placed a hold, which key) stay in plaintext as the operator's accountability record; the reason check can't recognise a plain name; without `RECEIPTDB_SUBJECT_SECRET` the hashes can be confirmed by a guess ([what the log may contain](erasure.md#what-the-log-and-certificates-may-contain)) | *[your assessment]* | *[your assessment]* | *[your assessment]* |
| Personal data nobody declared | Optional detection labels it as it arrives | Community | `tests/test_pii.py::test_a_person_in_prose_raises_pii_and_clears_nothing` | the detector can miss data; off by default | *[your assessment]* | *[your assessment]* | *[your assessment]* |
| Restricted content reaching someone through an answer (prompt injection, an agent acting beyond its caller) | Access enforced in the database for every read, whatever the agent asks; suspect sources quarantined with everything derived from them | Community | `tests/test_access_in_ledger.py::test_a_bound_caller_reads_only_as_its_principals_whatever_the_policy_says`, `tests/test_quarantine.py::test_flagged_source_is_held_with_its_derivatives_and_can_be_released` | what the caller may read, an answer may contain ([prompt injection](../security.md#41-prompt-injection-through-ingested-content), [a confused-deputy agent](../security.md#43-a-confused-deputy-agent-mcp)) | *[your assessment]* | *[your assessment]* | *[your assessment]* |
| Text sent to a model or embedder provider | Egress labels keep content from destinations its inputs don't allow; each answer records where its sources went | Community | `tests/test_egress.py::test_search_returns_only_what_may_go_to_the_destination`, `tests/test_egress.py::test_an_answer_records_its_destination_and_a_violation_is_flagged` | the provider holds what it was sent under its terms; ReceiptDB can't erase it there | *[your assessment]* | *[your assessment]* | *[your assessment]* |
| Logs kept for the AI Act against erasure under the GDPR | A retention requirement keeps answers for its period through an erasure, then the erasure completes | Community | `tests/test_retention_requirements.py::test_a_deferred_erasure_completes_when_the_period_ends` | the completion needs `receipt retention` to run ([AI Act](ai-act.md)) | *[your assessment]* | *[your assessment]* | *[your assessment]* |
| The asker's own data in their questions | The asker is a data subject of their answers: erasing them erases their questions and answers | Community | `tests/test_asker_subject.py::test_erasing_the_asker_erases_their_questions_and_answers_and_leaves_the_sources` | an asker recorded only as the default `"user"` isn't a subject ([embeddings and generated text](erasure.md#embeddings-and-generated-text)) | *[your assessment]* | *[your assessment]* | *[your assessment]* |
| Wide administrative access | One API key; the server won't listen on a network without one, unless explicitly waived | Community | `tests/test_serve_auth.py::test_network_bind_needs_a_key_an_authenticator_or_an_explicit_waiver` | the key reads everything: who holds it is yours | *[your assessment]* | *[your assessment]* | *[your assessment]* |
| Wide administrative access, narrowed | Scoped keys, sign-in, and tenants that can't read each other | Enterprise | `ee/tests/test_rbac.py::test_scopes_and_tenant_isolation` | the `admin` scope still reads everything in its tenant | *[your assessment]* | *[your assessment]* | *[your assessment]* |

## 5. Embeddings: an assessment

Embeddings can be inverted. Morris, Kuleshov, Shmatikov and Rush,
[*Text Embeddings Reveal (Almost) As Much As Text*](https://arxiv.org/abs/2310.06816) (EMNLP 2023), recovered 92% of
32-token inputs exactly from their embeddings with an iterative method, and full names from embeddings of clinical
notes. ReceiptDB therefore treats an embedding as the personal data its text is: it carries the text's data subjects
and labels, is erased with them, and is read only by those who may read the text. What remains: an erased vector's
bytes in the table file, which can stay until new rows overwrite them (plain `VACUUM` frees the space without clearing it; `erase(compact=True)`, a `VACUUM FULL`, removes them at once); embeddings in backups (sealed only with
Enterprise's `RECEIPTDB_SEAL_VECTORS`); and the text a hosted embedder was sent. *[your assessment]*: the likelihood
that someone with access to the database or a backup would invert vectors, against the access they would already have
to the text.

## 6. Outcome

*[your assessment]*: the residual risk; whether the processing may go ahead; whether the supervisory authority must be
consulted (Art. 36); the DPO's advice; the review date; sign-off.
