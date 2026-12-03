# Shared responsibility

For a security or privacy reviewer: who is responsible for what in a ReceiptDB deployment, split between the
software, you as its operator, and Counterfoil Labs, which makes it.

ReceiptDB gives you the evidence; how you use it determines compliance. It is not legal advice or a conformity assessment.

ReceiptDB is software you run in your own environment, on your PostgreSQL. Counterfoil Labs doesn't host it, doesn't
operate it and receives none of your data by your running it: nothing leaves your network unless a setting names a
destination, there is no telemetry, and the support bundle you may attach to a ticket holds no record content or
secrets ([what leaves your network](../ops/security.md#what-leaves-your-network),
[the support bundle](../ops/monitoring.md#the-support-bundle)). If you send Counterfoil Labs data yourself, in a ticket
or otherwise, that is covered by your agreement with Counterfoil Labs, not by this page.

| Area | ReceiptDB, as you configure it | You, the operator | Counterfoil Labs |
|---|---|---|---|
| Where data lives | In the PostgreSQL database you give it (and, with Enterprise crypto-shredding, the key store you give it) | The database, its hosting, region, encryption at rest, replicas and access | — |
| What leaves your network | Only to the destinations you set: the model, the embedder, scanners, webhooks, a SIEM, tracing, the DSR platforms ([the list](../ops/security.md#what-leaves-your-network)) | Choosing each destination; the contracts with those providers, and any transfer outside your jurisdiction | — |
| Access to records | Access labels on every record, inherited by what is derived from it; enforced in the database on every read and write; the API refuses a network listener without authentication unless you waive it | Labelling sources at ingest; who holds the API key (or, with Enterprise, users, groups and scoped keys); TLS in front of the API | — |
| Personal data in sources | Optional detection of personal data in new sources (`RECEIPTDB_SCAN=pii`), which can miss some ([what it doesn't find](erasure.md#personal-data-the-detector-doesnt-find)) | What you ingest; turning detection on; declaring the data subjects your sources are about | — |
| Erasure and access requests | Erasure through everything derived from a person's data, with a certificate and an independent check; access listing; DSR routes for your platform ([erasure](erasure.md), [data-subject requests](dsr.md)) | Validating each request and its exceptions; deadlines; erasing the copies outside ReceiptDB, the model provider's included | — |
| Retention and holds | Retention by record kind and age; legal holds and retention requirements that keep records through an erasure and say why ([legal holds and retention](erasure.md#legal-holds-and-retention)) | Setting the periods; scheduling `receipt retention`; placing and releasing holds | — |
| Backups | Nothing by itself: an erasure doesn't reach a backup; with Enterprise and a separate key store, erased text stays unreadable after a restore, and with sealed vectors so do erased embeddings restored from base backups and WAL archives (a disk or volume snapshot holds the search copy in plaintext) ([backups and erasure](../ops/backup-restore.md#backups-and-erasure)) | Taking backups, limiting how long they are kept, and re-running erasures after a restore | — |
| Keys and secrets | Reads them from the environment, files or Vault; `receipt config check` prints the settings with secrets redacted ([secrets](../ops/security.md#secrets-and-configuration)) | Generating, storing and rotating the API key, the database credentials, the hashing secret and, with Enterprise, the master key in your KMS | — |
| Evidence and logs | An event log of every lifecycle change, an audit export per answer, erasure certificates; with Enterprise, signed and hash-chained ([the tamper-evident log](../enterprise/audit-log.md)) | Keeping them as long as you need; exporting them to your archive or SIEM | — |
| Your legal duties | Records and mechanisms the [GDPR page](gdpr.md) maps to articles | Lawful basis, notices to people, the record of processing, impact assessments, breach detection and notification, staff training | — |
| The software | Its documented behaviour is what the test suites check on each release | Running a supported version and applying updates | Building and releasing it, with a software bill of materials and build provenance for each release image; handling reported vulnerabilities and fixing them in supported versions ([security policy](../../SECURITY.md)) |

Counterfoil Labs holds no SOC 2 report or ISO 27001 certification today; the release artefacts and the
[threat model](../security.md) are what it offers a security review.
