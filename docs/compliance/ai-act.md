# EU AI Act: what ReceiptDB records, and what stays yours

For a provider or deployer of an AI system built on ReceiptDB, and their counsel: the AI Act's record-keeping
articles, what ReceiptDB records for each, the evidence, what stays yours, and when the articles apply.

ReceiptDB gives you the evidence; how you use it determines compliance. It is not legal advice or a conformity assessment.

Each row paraphrases the article; the text of [Regulation (EU) 2024/1689](https://eur-lex.europa.eu/eli/reg/2024/1689/oj),
as amended, is what applies. Whether your system is high-risk, and whether you are its provider or its deployer, is
yours to determine. The columns are read as on [the GDPR page](gdpr.md#gdpr-what-receiptdb-records-and-what-stays-yours).

## When these articles apply

Articles 12, 13, 19 and 26 are in Chapter III, Sections 2 and 3, of the AI Act. Under its Article 113 as amended by
[Regulation (EU) 2026/1744](http://data.europa.eu/eli/reg/2026/1744/oj) (the Digital Omnibus on AI, Official Journal
L series, 24 July 2026, in force since 27 July 2026), those sections apply from:

- **2 December 2027** for high-risk AI systems under Article 6(2) and Annex III;
- **2 August 2028** for high-risk AI systems under Article 6(1) and Annex I.

Article 86 is in Chapter IX and has applied since 2 August 2026, the AI Act's general date of application.

## The mapping

| Provision | What it asks | What ReceiptDB does | Edition | Evidence | What stays yours |
|---|---|---|---|---|---|
| Art. 12(1) automatic logging | a high-risk system technically allows events to be recorded automatically over its lifetime | Each answer is stored with its question, who asked, when, the model or agent that produced it and every source it used, with each source's status now; every lifecycle change (ingest, derivation, retraction, erasure, relabel, quarantine) is an event in the log | Community | `tests/test_audit.py::test_audit_record_has_lineage_status_and_filters`, `tests/test_events_webhooks.py::test_the_feed_lists_lifecycle_events_with_the_answers_they_affected` | record every answer through ReceiptDB (an answer your application doesn't record has no receipt); log what happens outside it (the prompt your application builds, the model provider's side) |
| Art. 12(2) what the logs enable | logs that help identify risks or substantial modification, support post-market monitoring and the deployer's monitoring | When a source an answer used is withdrawn, changed or erased, the answer is flagged and listed with who asked; answers whose words or numbers aren't in their sources are listed; the event log shows each change to the knowledge the system answers from | Community | `tests/test_reanswer.py::test_follow_ups_are_re_answered_and_only_changes_count`, `tests/test_grounding.py::test_answers_carry_their_grounding_and_ungrounded_ones_are_listed` | decide what counts as a risk or a substantial modification; run the post-market monitoring; the built-in grounding check is lexical ([limitations](../limitations.md#scope)) |
| Art. 12, period reports | as above | Period reports built from the records: outputs by model and by requester, answers that lost their basis, held answers, lifecycle changes and an integrity check of the event log | Enterprise | `ee/tests/test_reports.py::test_ai_act_report`, `ee/tests/test_reports.py::test_held_answers_are_preserved_under_hold_by_what_keeps_them`; [compliance reports](reports.md) | read the reports and act on them; the report is input to your documentation, not a conformity assessment |
| Art. 12, log integrity | as above | The event log hash-chained and anchored, so an edit or deletion is detected; signed exports | Enterprise | `ee/tests/test_signing.py::test_event_chain_detects_edits_and_deletions`, `ee/tests/test_signing.py::test_anchors_catch_a_rewritten_or_truncated_chain`; [the tamper-evident log](../enterprise/audit-log.md) | keep the anchors and the signing key outside the database |
| Art. 19(1) provider keeps logs | a provider keeps the logs under its control for a period suited to the purpose, at least six months | Answers are kept until erased or removed by a retention rule (a retracted answer's receipt stays); a retention requirement keeps every record of a kind (every answer) for a period, through an erasure, and says why; the event log can be archived only once at least six months old | Community | `tests/test_retention_requirements.py::test_a_requirement_keeps_its_kind_through_an_erasure_and_says_why`, `tests/test_event_retention.py::test_events_younger_than_six_months_are_kept` | choose the period, place the requirement and keep the archives; a requirement matches by record kind only ([retention requirements](erasure.md#retention-requirements-match-by-record-kind-only)) |
| Art. 26(6) deployer keeps logs | a deployer keeps the logs under its control at least six months, unless other law says otherwise | As Art. 19(1); and where a person's erasure meets the period, the requirement keeps the answers until it ends, then the erasure completes | Community | `tests/test_retention_requirements.py::test_a_deferred_erasure_completes_when_the_period_ends`, `tests/test_event_retention.py::test_the_old_log_is_archived_and_deleted_and_the_feed_carries_on` | weigh the period against the GDPR's storage limitation ([GDPR](gdpr.md)); schedule `receipt retention` so deferred erasures complete |
| Art. 26(5) deployer monitoring (*supports*) | monitor the system's operation; tell the provider of a risk; suspend use | The follow-up list and the change feed show which answers a change to a source affected; a suspect source can be quarantined, with everything derived from it, until released | Community | `tests/test_reanswer.py::test_a_follow_up_is_listed_once_and_only_while_its_latest_change_stands`, `tests/test_quarantine.py::test_flagged_source_is_held_with_its_derivatives_and_can_be_released` | the monitoring itself, informing the provider and the authority, and suspending the system |
| Art. 13 transparency to deployers (*supports*) | the provider gives deployers what they need to interpret the output | Each answer's receipt shows the sources it used, their status, labels and the model, which the provider can make available to deployers | Community | `tests/test_audit.py::test_audit_record_has_lineage_status_and_filters` | the instructions for use and everything else Art. 13 lists |
| Art. 86 explanation (*supports*) | a person affected by a decision based on a high-risk system's output can ask for an explanation | The receipt of the answer behind the decision: its sources and the model | Community | `tests/test_audit.py::test_audit_record_has_lineage_status_and_filters` | the explanation itself, and the decision process around the answer |

**Not mapped.** Article 50's transparency duties (telling people they are dealing with an AI system, marking generated
content): nothing in ReceiptDB does them; they are your application's.

**Erasure and the logs.** A person's erasure reaches the answers they asked and the answers built on their data;
the record that an answer existed stays, without its text. A retention requirement or legal hold keeps answers
through an erasure when the logs must be kept ([legal holds and retention](erasure.md#legal-holds-and-retention)).
