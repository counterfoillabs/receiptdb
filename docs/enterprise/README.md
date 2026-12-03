# ReceiptDB Enterprise

For anyone evaluating or running ReceiptDB Enterprise: what a licence turns on, the features and their pages, and one
table of which integrations have run against live services and which only against mocks or stand-ins.

ReceiptDB Enterprise is a commercial add-on from [Counterfoil Labs](https://counterfoillabs.com). It installs alongside this package as `receiptdb-ee`; ReceiptDB itself never depends on it.

## Activation

```bash
# receiptdb-ee installs from the link that comes with your licence (it isn't on PyPI)
export RECEIPTDB_LICENSE=...      # the license key issued to you
receipt serve                     # Enterprise features load automatically when licensed
```

- A license key is signed JSON: licensee, expiry and features. It's verified offline against an embedded Ed25519 public key.
- Each feature activates only if the key includes it. An invalid key disables Enterprise and logs why.
- **Expiry never makes data unreadable.** For 30 days after the expiry date everything keeps working,
  with a warning at every start (and reminders 60, 30 and 7 days before). After that grace period only
  new Enterprise value stops: creating tenants, connector sync and SCIM changes. Reads, decryption of
  sealed content, erasure, existing tenant keys, SSO, the audit log and SCIM reads keep working for good,
  restarts included. `GET /v1/status` reports `license` (`status`: `active`, `grace` or `lapsed`,
  `days_left`, `grace_until`), and so does `receipt-ee license`.
- Community features keep working either way.

## Features

| Feature key | What it enables | Page |
|---|---|---|
| `scim` | Identity sync from Okta or Entra ID (SCIM 2.0) and user-based retrieval policies; users' groups from SpiceDB or OpenFGA | [Identity](identity.md) |
| `connectors` | Source connectors that sync content **and permissions**: filesystem, Google Drive, SharePoint/OneDrive, Slack, Confluence, and the S3, GCS and Azure Blob object stores | [Connectors](connectors/README.md), [a document's readers from the engine](engine-readers.md), [the live recheck](live-recheck.md) |
| `signed_certificates` | Signed erasure certificates and audit exports; tamper-evident event log | [Signed evidence](audit-log.md) |
| `rbac` | Scoped API keys and multi-tenancy (schema per tenant) | [Tenants](tenants.md) |
| `compliance_reports` | EU AI Act Art. 12 and FINRA RN 24-09 period reports | [Compliance reports](../compliance/reports.md) |
| `ui` | Provenance explorer and review queue (`/ui`) | [Explorer](explorer.md) |
| `crypto_shredding` | Per-subject encryption of stored text, keys destroyed on erasure (backups: its page's "Backups: use a separate key store") | [Crypto-shredding](crypto-shredding.md), [key management](key-management.md) |
| `sso` | Sign-in with Okta, Entra ID or any OIDC provider; users always search as themselves | [Identity](identity.md#single-sign-on-oidc) |
| `metering` | Per-tenant usage counters and quotas (requests per day, records, vectors, bytes) | [Tenants](tenants.md#usage-metering-and-quotas) |

Every feature is built and tested. How far each integration with another service has been tested is the table below.

## Status of each integration

The one place this is kept: each row says what the integration is tested against in CI, whether it has run against
the live service, and links the run's evidence and the page's own status note. [Known limitations](../limitations.md)
cites this table.

| Integration | Feature | Tested against | Run live | Evidence |
|---|---|---|---|---|
| SCIM from Microsoft Entra ID | `scim` | A mock | Yes: users and groups provisioned, nested groups included (2026-10-16; a removal arrives with Entra's next provisioning cycle, about 40 minutes at most) | [Entra ID](../validation/README.md) |
| SCIM from Okta | `scim` | A mock | Not yet | |
| SSO (OIDC) with Microsoft Entra ID | `sso` | A mock identity provider with real RS256 keys | Yes: the explorer's browser sign-in (2026-10-07 and 2026-10-09), refusals of a deactivated and an unprovisioned user, a fresh process fetching Entra's signing keys; not a rollover of those keys | [Entra ID](../validation/README.md), [status](identity.md#single-sign-on-oidc) |
| SSO with Okta | `sso` | A mock identity provider | Not yet | |
| SpiceDB and OpenFGA: users' groups, a document's readers, the recheck | `scim`, `connectors` | SpiceDB 1.56 and OpenFGA 1.21, as containers in CI; probed against SpiceDB on Postgres | Not against a hosted engine (AuthZed, Auth0 FGA) | [groups](identity.md#groups-from-spicedb-or-openfga), [readers](engine-readers.md) |
| Google Drive | `connectors` | A mocked transport (Drive v3's documented shapes) | Yes: a personal account and a Google Workspace trial; not a 429 from Drive, or a tenant at production scale | [Google Drive](../validation/README.md), [status](connectors/google-drive.md) |
| SharePoint and OneDrive | `connectors` | Mocked responses (Graph v1.0's documented API) | Yes: a Microsoft 365 tenant, with SharePoint's site groups | [SharePoint](../validation/README.md), [status](connectors/sharepoint.md) |
| Slack | `connectors` | A mocked Web API | Not yet | [status](connectors/slack.md) |
| Confluence Cloud | `connectors` | Mocked REST v1/v2 responses | Not yet | [status](connectors/confluence.md) |
| Filesystem | `connectors` | Fully tested | Not applicable | |
| Amazon S3 | `connectors` | MinIO, with MinIO's event records through an SQS-compatible queue (ElasticMQ) | Not against AWS yet | [status](connectors/object-storage.md) |
| Google Cloud Storage | `connectors` | fake-gcs-server | Not against Google Cloud yet | [status](connectors/object-storage.md) |
| Azure Blob Storage | `connectors` | Azurite's blob and queue services | Yes: an Azure storage account and an Event Grid queue | [Azure Blob](../validation/README.md) |
| Change-driven syncs: the revocation bound | `connectors` | Stateful fakes of Graph and Drive | Measured against SharePoint and Google Drive, not Confluence | [the bound](connectors/change-feeds.md) |
| The live recheck: its added latency | `connectors` | Stand-ins for Graph, Drive and Confluence; SpiceDB and OpenFGA in CI | Measured against SharePoint and Google Drive; not a live Confluence site or the engines' hosted forms | [status](live-recheck.md) |
| Sensitivity labels (Purview, Drive labels) | `connectors` | Stand-ins for Graph v1.0's and Drive v3's documented shapes | Yes: a Purview label (Microsoft 365 tenant) and a Drive label (Workspace trial) read live; the rest of their handling against the documented APIs only | [status](connectors/sensitivity-labels.md) |
| Azure Key Vault (the master key) | `crypto_shredding` | A stubbed client | Yes: a disabled, deleted or rotated key, a wrong key or ciphertext, a removed permission and an outage at start all stop the start, and the server needs only the unwrap permission | [Azure Key Vault](../validation/README.md) |
| AWS KMS and Google Cloud KMS (the master key) | `crypto_shredding` | Stubbed clients only | Not yet | [key management](key-management.md) |
| HashiCorp Vault's Transit engine (the master key) | `crypto_shredding` | Vault 2.1 in CI, failures included; its Kubernetes login against a stand-in for Vault, since it needs a cluster | Not applicable (CI runs the real Vault) | [Vault](key-management.md#hashicorp-vault) |

Everything Enterprise is beta until Enterprise 1.0.0, which follows Community 1.0.0 ([stability.md](../stability.md)).

## The pages

- [Identity](identity.md): SCIM provisioning, single sign-on (OIDC, and SAML through a broker), groups from SpiceDB or
  OpenFGA.
- [Permission-syncing connectors](connectors/README.md): the overview, a page per source, change-driven syncs, running
  syncs safely, sensitivity labels and the reference.
- [A document's readers from the engine](engine-readers.md) and [the live recheck at the source](live-recheck.md).
- [Signed evidence and a tamper-evident log](audit-log.md), and the [compliance reports](../compliance/reports.md).
- [Crypto-shredding](crypto-shredding.md) and [key management](key-management.md) (KMS, Vault).
- [Tenants and scoped API keys](tenants.md), with webhooks, the SIEM export and metering per tenant.
- [The provenance explorer](explorer.md).
