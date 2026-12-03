# Copilot-style oversharing: answers only from what the asker may read

## The problem

An internal assistant over SharePoint, Google Drive or a shared drive answers with whatever its index holds. The worst
leaks come from derived content: a summary, a memory or a cached answer built from a restricted document and then
served to someone who couldn't open the document itself. Permissions also change after indexing: a file is unshared,
a person leaves a group, and the index still holds the old access. Oversharing is one of the main reasons
organisations delay assistant rollouts.

ReceiptDB is for an assistant you build or run on your own retrieval stack; it doesn't change how Microsoft 365
Copilot or another vendor's assistant reads your tenant.

## How ReceiptDB handles it

- **Access follows the data.** Each source carries its readers; every record derived from it (chunk, embedding,
  summary, memory, cached answer, answer) inherits one clause per input, so a summary of an engineering-only and a
  finance-only document is readable only by someone in both groups.
- **Fail closed.** A search that doesn't say who is asking sees only unrestricted records. Your app authenticates the
  user and passes their principals; ReceiptDB applies the readers on every search, inside the vector index scan, so a
  caller who can read little still gets a full set of results.
- **A permission change reaches the copies.** `relabel(uri, {"readers": [...]})` recomputes access for everything
  derived from the source in one step, cached answers included.
- **The receipt shows why.** An answer's receipt names the sources it used and who may read each, so "why did they
  see that?" has an answer.
- **(Enterprise)** Connectors sync content and permissions from SharePoint and OneDrive, Google Drive, Confluence,
  Slack and object storage; SCIM brings users and groups from Okta or Entra ID; single sign-on means the principals
  come from the directory, not the request; and the live recheck asks the source again before returning anything
  built from a document ([connectors](../enterprise/connectors/README.md), [identity](../enterprise/identity.md),
  [the live recheck](../enterprise/live-recheck.md)).

## Run it

- `make demo`, step 2, "Access follows the data": an employee and a contractor ask the same question and get different
  answers, and the receipt shows why ([demo](../demo.md#2-access-follows-the-data)).
- The [tour](../tour.md#scenario-2-access-follows-the-data), scenario 2, on the command line.

## The limits

- **In Community, your app is trusted to say who is asking.** One API key carries every scope, and the principals are
  whatever the request names, so the key belongs to your app, never to its users ([security](../security.md)).
- **A revocation at the source takes time to arrive.** A connector's change-driven sync applies it within the
  source's own feed lag plus a poll, about a minute at the defaults by design, run live against SharePoint and Google
  Drive (a SharePoint folder's takes a full sync, so longer); the live recheck closes that window for the sources it
  covers, at a cost on each read it rechecks ([change-driven syncs](../enterprise/connectors/change-feeds.md)).
- **The source's permissions are the ones enforced.** If a document is overshared at the source, it is overshared in
  ReceiptDB too; ReceiptDB carries access forward, it doesn't decide it.
- Several connectors are tested only against mocks or stand-ins so far
  ([status of each integration](../enterprise/README.md#status-of-each-integration)).
