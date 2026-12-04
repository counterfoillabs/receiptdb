# Permission-syncing connectors

For whoever syncs a source's documents into ReceiptDB Enterprise with their permissions: the commands, what a sync
does with each change at the source, how groups are matched, and the pages for each source and for running them.


```bash
receipt-ee sync filesystem ./policies                               # directories with .readers.json
GOOGLE_ACCESS_TOKEN=... receipt-ee sync gdrive --folder-ids <folderId> --watch   # or --drive-id, or a query
GRAPH_ACCESS_TOKEN=... SHAREPOINT_ACCESS_TOKEN=... receipt-ee sync sharepoint <drive id> --org-domain acme.com --watch
SLACK_BOT_TOKEN=xoxb-... receipt-ee sync slack C0123,G0456
CONFLUENCE_URL=https://acme.atlassian.net CONFLUENCE_EMAIL=... CONFLUENCE_API_TOKEN=... \
    receipt-ee sync confluence <space id> --space-principal group:confluence-eng
AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... AWS_REGION=eu-west-1 receipt-ee sync s3 <bucket> \
    --readers-map readers.json --events https://sqs.eu-west-1.amazonaws.com/<account>/<queue> --watch
```

SharePoint, Google Drive (scoped by a shared drive or folders) and the object stores with an event queue
([Object storage](object-storage.md)) read a change feed: run them with
`--watch`, a long-running process that applies a revocation within the source's feed lag plus a `--poll` and the
time to apply it, about a minute at the defaults by design, measured against SharePoint and Google Drive ([Change-driven
syncs](change-feeds.md)); a 60 s bound would need change notifications, which are on the [roadmap](../../what-is-receiptdb.md#what-comes-next). Run the others on a schedule, for example every few minutes, and give it that schedule
with `--interval` (seconds, default 3600) so monitoring knows when one is overdue ([Running syncs safely](operations.md)).
Each full sync compares the source with what was last synced (an incremental pass does the same for each item the
feed says changed):

| At the source | In ReceiptDB |
|---|---|
| New document | Ingested (source → chunks → embeddings) with its readers |
| **Permissions changed** | `relabel`: access is recomputed on every chunk, summary, memory and answer derived from the document, **with no re-embedding** |
| Content changed | New version ingested; the old one superseded, and answers built from it flagged |
| Deleted | Retracted; answers flagged, and rebuilds of multi-source derivatives queued. Only from a complete listing, and no more than `--retract-limit` of the connector's documents in one sync |
| Back after a sync retracted it | Ingested again as a new version; the retracted version and the answers it flagged stay as they are |

The report lists what changed and how many answers were affected.

- **Unknown permissions fail closed.** A document whose permissions can't be read is readable by nobody (`restricted:unmapped-permissions`) until they can.
- **The sources**, a page each: [Google Drive](google-drive.md), [SharePoint and OneDrive](sharepoint.md),
  [Slack](slack.md), [Confluence Cloud](confluence.md) and [object storage](object-storage.md); what a SharePoint
  or Drive sync reads, a file's parse bounds, the status fields and the metrics: [the reference](reference.md).
- <a id="groups-from-the-sources"></a>**Groups from the sources.** Signed-in users hold their groups' IDs only, so each
  sync writes a group a source names by the directory's ID for it: an email (Drive) matches the group whose
  `externalId` it is (a directory keyed by email; case-insensitively, as addresses are), else the group whose SCIM
  `emails` record it, else the group whose display name it is; a name (Confluence, a SharePoint group without an ID)
  matches by display name only. A value holding an `@` counts as an email whichever source sent it: a Confluence
  group named like an address matches the directory group keyed by, or recording, that address first. One match is
  written as `group:id:<its key>`. **A group the directory doesn't hold** is written as the source names it, matches
  nobody signed in, and is resolved once the group is provisioned, when the document is next read: at the next full
  sync (`--full-every`, a day by default) for one untouched at the source, since an incremental pass reads only what
  the feed names; **one it holds twice** is written so
  it matches nobody, never a guess; a `group:id:` the directory doesn't hold matches nobody too (unless an
  [authorization engine](../identity.md#groups-from-spicedb-or-openfga) gives users their groups, whose IDs needn't be in the directory, and
  isn't reported). Each sync reports them
  (`unresolved_groups` in `--json`, its count in `/v1/status`) and logs them; nothing is widened. Without a directory
  (no SCIM), groups are written as the source names them, for a backend that asserts its own group names. Groups a
  sensitivity label map names resolve the same way. A source's own group whose members the sync reads, rather than
  a directory group, is the [SharePoint site group](sharepoint.md#sharepoints-site-groups).
- **Object storage** (Amazon S3 and S3-compatible stores such as MinIO, Google Cloud Storage, Azure Blob Storage):
  readers from the deployment's readers map, by key prefix; [Object storage](object-storage.md).
- **Filesystem connector:** reads permissions from `.readers.json` files, e.g. `{"*": ["group:eng"], "budget.md": ["group:finance"]}`. The nearest file up the tree applies, and a per-file entry beats `*`. A directory the sync can't list makes its listing incomplete for that directory: nothing under it is retracted, and a file deleted anywhere else is retracted as usual. A directory it can list but not search (`r--`) is held the same way, and so is a name it can't look at, which may be a directory on a filesystem whose listing gives no types. A file it can't read is skipped and retried. None of them is taken for deleted. The report names the directory, counts what it held there, and ends `incomplete` until the directory can be listed (`held_under` in the status row counts the directories held), so the overdue alert still fires: give the sync's account read access to every directory under the root, or keep one it shouldn't read (a volume's `lost+found`) out of it. The root itself unlisted holds everything. A symbolic link out of the directory isn't listed, and a file with more than one name (a hard link) isn't read, since another of its names may be outside the directory: it is skipped with the reason and retried, never retracted, unless the sync runs with `--follow-hard-links`.
- **Trust.** Synced sources are labelled `trust: medium` and `license: internal` unless you say otherwise
  (`--trust`, `--license`, or `labels=` in Python): anyone with edit rights at the source can change what they say, so
  they aren't `verified` by default. Pass `--trust verified` for a source whose content you vouch for. A sensitivity
  label's `trust` can only lower it.
- **Custom connectors** implement `list_documents()` (id, uri, version, readers) and `fetch_text()`; one that reads
  sensitivity labels also sets each document's `source_labels` (the keys of [Sensitivity labels from the source](sensitivity-labels.md)) and its own `label_map`. One that can
  tell its listing missed documents appends the reason to its `incomplete` list, and the sync then retracts nothing.
  A reason scoped to part of the source, `base.Held(reason, prefix)` (the remote IDs under a folder it couldn't
  list), holds only what is gone under that prefix; the sync retracts the rest as usual, under `--retract-limit`, and
  still ends `incomplete`. One plain reason among them holds everything, as before.
  One with a change feed implements `base.FeedConnector` too (`changes`, `get_document`, `start_cursor`,
  `listing_cursor`, `feed`, `scope`, and folders in its listing as `Container` items).
