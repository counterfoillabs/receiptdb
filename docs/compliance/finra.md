# FINRA Regulatory Notice 24-09: what ReceiptDB records, and what stays yours

For a broker-dealer's compliance and supervision teams using generative AI built on ReceiptDB: the rules the notice
names, what ReceiptDB records for each, the evidence, and what stays yours.

ReceiptDB gives you the evidence; how you use it determines compliance. It is not legal advice or a conformity assessment.

[Regulatory Notice 24-09](https://www.finra.org/rules-guidance/notices/24-09) (27 June 2024) reminds member firms that
their existing obligations apply when they use generative AI; it creates no new requirement. It names Rule 3110
(supervision) and Rule 2210 (communications with the public). Your books-and-records obligations apply to the same
output, and are in the last row. The columns are read as on
[the GDPR page](gdpr.md#gdpr-what-receiptdb-records-and-what-stays-yours).

| Provision | What it asks | What ReceiptDB does | Edition | Evidence | What stays yours |
|---|---|---|---|---|---|
| Rule 3110 supervision | a supervisory system reasonably designed for the firm's business, the technology it uses included | An audit export per answer: what it said, who asked, when, the model and every source it relied on, with each source's status now; when a source is withdrawn or changes, the answers built on it are listed for follow-up, with who asked | Community | `tests/test_audit.py::test_audit_record_has_lineage_status_and_filters`, `tests/test_reanswer.py::test_follow_ups_are_re_answered_and_only_changes_count` | the supervisory procedures, who reviews, how often, and what is done with each follow-up |
| Rule 3110, period reports | as above | A period report of outputs by user, the answers requiring follow-up with who asked and why, and the lifecycle changes, from the same records | Enterprise | `ee/tests/test_reports.py::test_finra_report_lists_follow_ups`; [compliance reports](reports.md) | reading and acting on the reports |
| Rule 2210 communications (*supports*) | communications are fair, balanced and not misleading, whoever or whatever writes them | A lookup with `approved_only` serves a cached answer only once a reviewer approved it, and the approval lapses when a source changes; answers whose words or numbers aren't in their sources are listed; a source can be quarantined pending review | Community | `tests/test_approvals.py::test_approved_only_serves_an_approved_answer_with_its_approval`, `tests/test_approvals.py::test_approval_lapses_for_good_when_a_source_changes`, `tests/test_grounding.py::test_answers_carry_their_grounding_and_ungrounded_ones_are_listed` | the content review and principal approval Rule 2210 requires; the grounding check is lexical ([limitations](../limitations.md#scope)) |
| Books and records (Rule 4511, SEA Rule 17a-4) | keep required records for the periods the rules set, in the form they set | The audit export and the event log as files you can archive; retention requirements keep answers through an erasure for a set period | Community | `tests/test_audit.py::test_cli_export_and_retention`, `tests/test_retention_requirements.py::test_a_requirement_keeps_its_kind_through_an_erasure_and_says_why` | ReceiptDB is not a non-rewriteable, non-erasable (WORM) archive: keep the exports in your archive that meets SEA Rule 17a-4, for the periods the rules set |
