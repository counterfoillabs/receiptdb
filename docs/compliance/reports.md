# Compliance reports

For compliance teams (Enterprise, `compliance_reports`): the EU AI Act Art. 12 and FINRA RN 24-09 period reports,
what each covers, and a sample of each.


```bash
receipt-ee report --framework ai-act --since 2026-07-01 --until 2026-10-01 \
    --system-name "IT help agent" --provider "Acme Corp" --out q3-ai-act.md
receipt-ee report --framework finra --since 2026-07-01 --until 2026-10-01 --out q3-finra.md
```

Each report is Markdown plus a JSON data file, which is signed when `signed_certificates` is licensed and a signing key is set. It covers:
- outputs recorded, by model version and by user;
- how many answers relied on low-trust, non-commercial or personal data, and of those how many on a source a
  personal-data detector labelled ([guides/content-safety.md](../guides/content-safety.md#personal-data-detection));
- the sources ingested and those most used;
- **answers preserved under hold**: those an erasure reached that a legal hold or a retention requirement keeps (status `held`), counted by which keeps them (a legal hold before a requirement) and those kept by nothing now, whose erasure the next `receipt retention` run completes; not counted as no longer valid (of the answers recorded in the period, by their status now);
- **answers that lost their basis in the period**, with who asked, the question and why (FINRA: "answers requiring follow-up"), those held in the period among them with status `held`;
- retractions, supersessions, access changes, erasures, quarantines and model cutovers;
- an event-log integrity check;
- retention notes (AI Act Art. 19/26(6)).

Reports name the people and keys that used the system (who asked, who placed or released a hold), and say so at the top: they are the operator's accountability record, not something to hand a data subject ([what the log and certificates may contain](erasure.md#what-the-log-and-certificates-may-contain)).

Samples: [AI Act](../samples/ai-act-report.md), [FINRA](../samples/finra-report.md). What each framework asks, and what stays yours, is mapped in [the AI Act page](ai-act.md) (its retention notes, Art. 19 and 26(6), included) and [the FINRA page](finra.md).

ReceiptDB gives you the evidence; how you use it determines compliance. It is not legal advice or a conformity assessment.
