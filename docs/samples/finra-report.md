# GenAI supervision report (FINRA RN 24-09)

**System:** IT help agent (sample) · **Provider/deployer:** Acme Corp (fictional)
**Period:** 2026-01-01T00:00:00+00:00 to 2027-01-01T00:00:00+00:00 · **Generated:** 2026-09-28T10:50:57.408938+00:00

> This report is generated from ReceiptDB's records to support record-keeping obligations. It is not legal advice and not a conformity assessment.

> This report names the people and keys that used the system (who asked each question, who placed or released a hold): the operator's own accountability record. Share it accordingly; a data subject's erasure certificate names no one else.

## 1. Outputs recorded

- **3** answers were recorded with full provenance (inputs, sources, model, asker, time).
- **3** of them are no longer valid, because a source was retracted, superseded or erased since.
- 1 relied on low-trust content, 0 on non-commercial or restricted content, and 1 involved personal data.

**By model or agent version**

| Transform | Answers |
|---|---|
| agent:claude-opus-5@p1 | 2 |
| agent:claude-sonnet-5@p1 | 1 |

**By user**

| User | Answers |
|---|---|
| alice | 1 |
| bob | 1 |
| (erased) | 1 |

## 2. Input data

- **3** sources were ingested in the period.

| Most-used source | Answers citing it |
|---|---|
| wiki://policy-2024 | 2 |
| web://tips | 1 |
| ticket://9 | 1 |

## 3. Answers requiring follow-up

Each answer below was given to a user and later lost its basis. Supervisors should review whether the user needs a correction.

| When | Asked by | Question | Status | Reason |
|---|---|---|---|---|
| 2026-09-28T10:50:57 | alice | monitor? | retracted | superseded by 2026 policy |
| 2026-09-28T10:50:57 | bob | monitor? | retracted | superseded by 2026 policy |
| 2026-09-28T10:50:57 |  |  | erased | GDPR #7 |

## 4. Data lifecycle events

- **Retractions:** 1 · **Supersessions:** 0 · **Access changes:** 1 · **Erasures:** 1 · **Quarantines:** 0 (released: 0) · **Model cutovers:** 0

**Retractions**

| Source | Reason | Records affected |
|---|---|---|
| wiki://policy-2024 | superseded by 2026 policy | 4 |

**Access changes**

| Source | Reason | Records recomputed |
|---|---|---|
| web://tips | restricted | 2 |

**Erasures**

| Scope | Reason | Records erased |
|---|---|---|
| subject_hash=hmac1:3bcb1a8f6b3aa135315f227ff5dd88125e50636a3284ae799b0342f4fd0ca15d | GDPR #7 | 3 |

## 5. Integrity and retention

- Event log hash chain not enabled (ReceiptDB Enterprise `signed_certificates`).
- Retain GenAI communications and supervisory records per applicable books-and-records rules; export with `receipt-ee export-audit` (signed) for archiving.
