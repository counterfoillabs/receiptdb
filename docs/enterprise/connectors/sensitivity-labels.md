# Sensitivity labels from the source

For deployments whose SharePoint or Drive documents carry Purview or Drive labels: the label map, how a label
restricts a document and its derivatives, and what reading labels costs.


SharePoint documents can carry a Microsoft Purview sensitivity label, and Drive files Drive labels. With a label map,
the Google Drive and SharePoint connectors read them on every sync and turn each into ReceiptDB labels, so a
*Highly Confidential* document is readable only by the group that label stands for, never sent to a hosted model,
and flagged as personal data, along with every chunk, summary, memory and answer derived from it.

```bash
receipt-ee sync sharepoint <drive id> --source-labels /etc/receiptdb/source-labels.json
# or once for the deployment: RECEIPTDB_SOURCE_LABELS=/etc/receiptdb/source-labels.json
```

```json
{
  "sharepoint": {
    "5feba255-812e-446a-ac59-a7044ef827b5": {"name": "Highly Confidential",
      "readers": ["group:id:<Entra object ID of Legal>"], "egress": ["local"], "pii": true},
    "fa781fdf-68c8-43ec-ae08-c4813deb2144": {"name": "General"}
  },
  "gdrive": {
    "<label ID>/<field ID>/<choice ID>": {"name": "Classification: Restricted", "readers": ["group:legal@acme.com"]},
    "<label ID>/<field ID>/<another choice ID>": {"name": "Classification: Internal"},
    "<label ID>": {"name": "Project tags"}
  }
}
```

- **A label is named by its ID**, never its display name, which can be changed or reused: for Purview, the label's
  GUID (`Get-Label | ft Name, Guid`, compared without case); for Drive, the label's ID, or
  `<label ID>/<field ID>/<choice ID>` for a choice of one of its selection fields (a classification label's
  *Restricted*). `name` is only shown in reports.
- **A label can only restrict.** `readers` adds a clause: a reader must also be allowed by the document's permissions,
  so *Highly Confidential* on a file Finance can open makes it readable by those in both Finance and Legal. `egress`
  adds a clause too; `pii` sets the flag; `trust` can only lower the connector's trust and `license` only tighten it.
  `{}` maps a label to nothing.
- **A label the map doesn't name fails closed.** The document is readable by nobody (`restricted:unmapped-label`)
  until the map names it, and the sync's report lists it (`unmapped sensitivity labels` in the summary; the
  log names the document by its ID at the source). The same holds for a Drive choice of a field the map governs
  (it names another choice of it) that it doesn't name, and for a Purview label Graph can't read: a file it can't
  open (423 Locked: double-key encryption, decryption unsupported or deferred). A Drive label used for something
  else (project tags) needs an entry too, `{}`.
- **A changed map makes the next pass a full sync**, as object storage's [changed map](object-storage.md) does. The file is
  read again at the start of each pass (a ConfigMap rewritten under a running watcher reaches the next pass), and the
  map's digest rides on the connector's change-feed cursor: a label newly named, a label's readers narrowed, a label
  mapped to `{}`, or a map turned on or off relabels every affected unchanged file at the next pass, not at the
  backstop full sync a day later, as a permission-only change with nothing re-ingested. A map that no longer reads
  (half-written, or edited into an error) fails the pass and changes nothing; the next pass reads the file again. The
  connector's section removed while files hold what it set refuses the pass, and ends a watcher, as a run without the
  map is refused (how to stop reading labels: "What is read", below).
- **A label changed at the source arrives as a relabel**, like a permission change: access, egress and flags are
  recomputed on everything derived from the document, without re-embedding, and answers built from it have their
  approvals lapse where their labels became stricter (not where a change only loosened them). A label taken off takes its restrictions with it. If the content changed too, the earlier
  versions follow the new label.
- **What is read, and what it costs.** SharePoint: Graph's `extractSensitivityLabels` (`Files.Read.All`), one request
  per Word, PowerPoint or PDF file per sync (the types a sync reads, [What a SharePoint or Drive sync reads](reference.md#what-a-sharepoint-or-drive-sync-reads):
  an Excel file can carry a label but isn't synced, so it isn't asked); other types can't carry a label and aren't asked. Drive:
  `files.listLabels` (the `drive.readonly` scope), one request per file per sync. Without a map (or without the
  connector's section in it) no label is read, but a sync that reads no labels refuses to run while
  documents hold what a map set (readers, egress or flags), since it would lift them: to stop reading labels, map each
  label to `{}`, sync once, then drop the map. A file whose permissions or label the source couldn't serve this time
  (throttled, an error) is skipped this sync and retried next time, never read as deleted.
- **Status:** built against Graph v1.0's and Drive v3's documented shapes and tested against stand-ins for them;
  SharePoint's has run live against a Microsoft 365 tenant with a Purview label (read, unnamed, named, changed in Word
  and in the map under a running watcher: [evidence](../../validation/README.md));
  Drive's has run live against a Google Workspace trial with a Drive label (read through the label map, `Level = Restricted` mapped to a reader clause: [evidence](../../validation/README.md)).
