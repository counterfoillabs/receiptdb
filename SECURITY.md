# Security policy

ReceiptDB holds what an organisation's agents are allowed to know, so a flaw in who can read a record, in
retraction or in erasure matters more than most. We want to hear about it, and we'll handle it as below.

## Reporting a vulnerability
**Please report security problems privately. Do not open a public issue, a discussion or a pull request.**

- **GitHub (preferred):** open the repository's **Security** tab, choose **Report a vulnerability**, and fill in the form (GitHub private vulnerability reporting). Only you and the maintainers see it, and GitHub keeps the conversation and any credit in one place.
- **Email:** hello@counterfoillabs.com, with "SECURITY" in the subject, if you can't use GitHub or the button isn't there.

Include what you found, why it matters, how to reproduce it, and the version (`receipt --version`) and how it is
deployed (the image tag, or the package and PostgreSQL versions). A short script or a failing request beats a
long description. Don't include real personal data: a synthetic record shows the same flaw.

## What happens next
| Step | Target |
|---|---|
| We acknowledge your report | within 3 working days |
| We confirm or decline it, with our reasoning, and give it a severity | within 10 working days |
| A fix, or a mitigation you can apply, for a **severity 1** report | within 14 days of confirming it |
| A fix for anything else | in a patch release, within 90 days of confirming it |

**Severity 1** is: data loss or corruption, a tenant-isolation or authorisation bypass, an erasure that leaves
data behind, or an audit chain that fails verification. Everything else is severity 2 or lower; we'll say which we
think yours is, and why, when we confirm it.

These are targets, not guarantees, and we tell you when we're going to miss one. We keep you updated at least every
two weeks until it is fixed, and agree a disclosure date with you: by default when the fix is released, and
no later than 90 days after your report unless we agree more time together because the fix is hard. We credit you in
the advisory and the changelog unless you'd rather we didn't.

## Supported versions
Each 1.x minor release gets security fixes until 6 months after the next minor release ships; the last 1.x minor
before 2.0 gets them until 12 months after 2.0.0 ships. Fixes ship as patch releases of each supported minor (a 1.4.2
after a 1.4.1); they don't wait for the next minor. A fix may change a stable behaviour within a minor only when there is no safe
fix without it; the release is then a patch, its **Security** entry and the advisory name the behaviour that changed and why. They follow the release policy ([docs/releases.md](docs/releases.md)) and are listed under **Security** in
[CHANGELOG.md](CHANGELOG.md). 1.0.0 is the first supported release.
Each release's end-of-life date is in [docs/releases.md](docs/releases.md). Each Community release image is signed;
how to check it is [docs/verifying-releases.md](docs/verifying-releases.md).

| Release | Security fixes |
|---|---|
| The latest 1.x minor | Yes |
| An earlier 1.x minor | Until 6 months after the next minor ships |
| The last 1.x minor before 2.0 | Until 12 months after 2.0.0 ships |
| 1.0.0 release candidates (1.0.0-rc.N) | No: a fix ships in the next candidate or in 1.0.0, and candidates are end of life once 1.0.0 ships |
| 0.x (before 1.0.0) | No: upgrade to the latest release |

## CVEs and advisories
For a confirmed vulnerability we open a draft **GitHub security advisory** on the repository, in which we work on the
fix with you if you wish. We request the CVE through that advisory, and publish the advisory on the day the fixed
release ships, with the affected and fixed versions, the severity, a workaround where there is one, and credit.
The fix's entry under **Security** in the changelog links the advisory. If a report turns out not to be a
vulnerability, or is a known limitation in [docs/limitations.md](docs/limitations.md), we'll say so and why.

## Scope
In scope: the ReceiptDB server and its HTTP API, the command line (`receipt`), the Python and TypeScript clients, the
framework adapters and the MCP server, the container images we publish, the Helm chart and the compose files, and the
repository's packages and release workflows.

Especially interesting: anything that lets a caller read records their principals don't allow, makes a derived
record more trusted or less restricted than its inputs, re-surfaces retracted or erased content, writes outside
a tenant, or bypasses authentication on the HTTP API.

Out of scope: the third-party services a deployment calls (the model and embedding providers, an identity provider,
a cloud's key-management service, PostgreSQL itself, a host or registry): report those to their owners. Also out of
scope: a deployment that ignores the documented warnings (listening beyond localhost with no key, a master key kept
beside the data), denial of service by volume alone, social engineering of the maintainers, and reports from
automated scanners with no demonstrated effect.

## Safe harbour
We won't pursue or support legal action against you for security research on ReceiptDB that follows this policy
in good faith: you test against your own installation (never other people's deployments or data), you stop and tell us
as soon as you reach someone's personal data or anything beyond a proof, you don't degrade a service for others,
and you give us the time above to fix the problem before you disclose it. If a third party starts action over
research that followed this policy, we'll say publicly that it was authorised.
