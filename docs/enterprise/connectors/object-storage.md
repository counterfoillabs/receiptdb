# Object storage

For whoever syncs Amazon S3 (or MinIO), Google Cloud Storage or Azure Blob Storage: readers from a map the
deployment writes, versions and deletions, the event queue, credentials, and how far each store has been tested.


`receipt-ee sync s3 <bucket>`, `gcs <bucket>` and `azure-blob <container>` sync the objects under `--prefix` (default
all) whose type ReceiptDB reads (text, Markdown, HTML, JSON, CSV, PDF, Word, PowerPoint: both images install the readers
for the last three; a key ending in `/` is left out, an object of another type is left out and counted by its suffix in
each full sync's `types_not_read`, an object over `--max-bytes`, by default 26214400 (25 MiB), is reported each sync and
never retracted for it, and one no reader can open, or over a [parse bound](reference.md#parse-bounds), is counted in
`unreadable` and not read again until it changes: a new one, with no stored version, is read at each full sync, which
without `--events` is every run).

- **Readers come from a map the deployment writes, never from the store.** A bucket's permissions (IAM policies with
  their conditions and denies, ACLs, access points, Azure RBAC, SAS tokens) grant roles, service accounts and keys,
  not the people who ask questions, so no listing can say who may read an object. `--readers-map` is a JSON file of key
  prefixes, relative to the bucket or container, to readers:

  ```json
  {"": ["group:staff"], "finance/": ["group:finance"], "finance/payroll/": ["user:cfo@acme.com"],
   "public/handbook.md": ["*"]}
  ```

  **A key ending in `/` is a prefix** (and `""`, every object): the longest that begins an object's key decides, and a
  shorter one never widens it. **Any other key names one object, exactly**: `"public/handbook.md"` covers that object
  and not `public/handbook.md.bak`; a key naming no object the connector could sync (`"finance"`, a folder missing its
  slash) is refused, with the fix. `[]` is nobody. **An object under no key is readable by nobody**
  (`restricted:unmapped-permissions`): the sync warns of each and counts them (`unmapped_readers` in `--json` and
  `/v1/status`). A key starting with `/` is refused (keys never do), and so is a principal that isn't `*` or `user:`,
  `group:` (with `group:id:`) or `domain:` and a name: `"staff"` would match nobody. Groups are resolved through the
  directory as the other connectors' are ([below](README.md#groups-from-the-sources)).
- **A changed map.** The file is read once at the start of each pass (a ConfigMap rewritten under a running watcher
  reaches the next pass); a changed map makes that pass a full sync, which relabels every object whose readers changed
  in one listing, with no request per object, and a map changed while a pass runs makes the next one a full sync. A map
  that no longer reads fails the pass and changes nothing. A relabel that narrows an object's readers lapses the
  approval of every answer built on it, and restoring the map doesn't bring the approvals back. So **a full sync
  whose map would leave more than `--unmap-limit` (default 0.25) of the connector's documents readable by nobody that
  weren't is refused** before it relabels anything (an emptied map, a dropped `""` default, a renamed prefix): the
  outcome is `refused` with the counts (`unmap_refused` in `--json` and `/v1/status`), a one-off exits 3, and every
  later pass is refused the same way until the map is fixed, or one pass runs with `--unmap-limit 1` if the map means
  it. Meanwhile each pass still reads the queue and retracts what it says was deleted (a revocation needs no readers,
  within `--retract-limit`); every other change waits for the pass that applies a map. A map that only narrows readers isn't counted.
- **Versions and deletions.** An object's version is its ETag (S3, Azure) or its MD5, else its generation (GCS): an
  overwrite with new content is a new version that supersedes the old one, and the same bytes written again are no
  change. A deleted object is retracted, within `--retract-limit`. **An object in an archive storage class** (S3's
  `GLACIER` and `DEEP_ARCHIVE`, Azure's `Archive` tier) can't be read without a restore: it is counted (`archived`),
  its readers are applied and it is never retracted, but its content isn't read, so a new one waits and a changed one
  keeps its synced version until it is restored to a readable class (an S3 restore's temporary copy still lists as
  `GLACIER`: copy the object to restore it for good). GCS's Archive class reads at once. S3 Intelligent-Tiering's
  opt-in archive tiers don't show in a listing: such an object fails each sync (403), counted in `errors`.
- **Events, pulled from a queue the deployment owns.** With `--events`, the connector reads the store's event
  notifications as its [change feed](change-feeds.md) and runs under `--watch`: an SQS queue's URL for S3 (S3 →
  SQS, or through SNS without raw delivery), a Pub/Sub pull subscription (`projects/<p>/subscriptions/<s>`) for a GCS
  bucket's notifications (`JSON_API_V1`), a Storage queue's URL for an Event Grid subscription on the storage account
  (Event Grid's schema or CloudEvents). Nothing has to reach ReceiptDB: it pulls. A message only says which objects to
  read again; each is read (one HEAD) and applied, and the message is deleted only after that is committed, so a crash
  between the two delivers it again and nothing is lost. **Use one queue per connector** (two connectors on one queue
  each see half of the events), **keep messages longer than `--full-every`** (the daily full sync is the backstop for
  anything a queue lost; SQS keeps four days by default, Pub/Sub and Storage queues seven), and send it only this
  bucket's events: a message that names no object of it (another bucket's included) is deleted and counted in a
  warning. Each receive's messages are deleted once that receive's marks commit, before the next (well inside Pub/Sub's
  default 10 s ack deadline and the connector's 120 s visibility on SQS and Storage queues); a pass reads until the queue
  is empty or for 30 s, and a burst longer than that is read over the next passes. **Whether the queue delivers:**
  each pass reports the messages it received, those that named nothing, and how its read ended (`feed_received`,
  `feed_unnamed`, `feed_end`: `empty`, `time` while a backlog waits, or `failed`) in `--json` and `/v1/status`, and
  `receiptdb_connector_feed_messages{kind}` and `receiptdb_connector_feed_capped`; and the daily full sync counts the
  changes it applies that the queue never delivered (`feed_missed`, a warning, `receiptdb_connector_feed_missed`),
  only when its last read ended `empty`: after one at its time cap or failing, the unread messages may name those
  changes, so it counts nothing and says so (the metric is absent until a full sync counts again). Above 0 at two full syncs in a row (the
  chart's `ReceiptDBConnectorFeedMissed`, 25 h: two at `--full-every`'s daily default; a longer interval fires on one
  full sync's count and holds until the next), the notification isn't reaching
  the queue (the wrong bucket or event types, a prefix or suffix filter, an SNS topic the queue isn't subscribed to),
  and changes wait for the full sync. On an Azure account with a
  hierarchical namespace (ADLS Gen2), a directory deleted or renamed sends one event and none for the blobs below it:
  the connector reads again every blob it holds under the old name and lists the new one. Without `--events` there is no feed: schedule full syncs, which are
  cheap here (one listing request per 1,000 objects, or 5,000 on Azure, and no permission reads); the bound is then the
  schedule's. A prefix of millions of objects is fine for the process: a sync compares its listing with the state 500
  objects at a time, so its memory doesn't grow with the bucket ([Sizing](change-feeds.md): about 6 s of
  comparison per 200,000 unchanged objects, beside the listing's requests).
- **MinIO** serves the S3 API (`--endpoint http://minio:9000`, path-style requests) but can't deliver events to SQS
  (its targets are AMQP, Kafka, NATS, Redis, databases and webhooks): run it on a schedule, or bridge its events to an
  SQS-compatible queue.
- **Credentials.** S3: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` (and `AWS_SESSION_TOKEN`) with `s3:ListBucket` and
  `s3:GetObject` on the bucket, and `sqs:ReceiveMessage` and `sqs:DeleteMessage` on the queue; without `s3:ListBucket`
  S3 answers a missing object with 403, which is read as an error, never as a deletion. GCS: `GOOGLE_ACCESS_TOKEN`
  (Storage Object Viewer; Pub/Sub Subscriber on the subscription). Azure: one of `AZURE_STORAGE_ACCESS_TOKEN` (Entra:
  Storage Blob Data Reader, and Storage Queue Data Message Processor), `AZURE_STORAGE_SAS_TOKEN` or `AZURE_STORAGE_KEY`,
  with `--account` (or `--endpoint`). Instance roles, IRSA and workload identity aren't read directly yet: a sidecar that
  writes the `_FILE` form works today, the key ID's included (`AWS_ACCESS_KEY_ID_FILE`, read again at each request
  with the secret's, so a rotated pair reaches the next one).
- **No live recheck.** `--recheck` is refused: the readers are the map's, not the store's, so a recheck could only say
  the object still exists. The bound is the queue's: its delivery lag plus `--poll`, and for a burst the 30 s reads
  it takes to reach a message.
- **Status:** the S3 API is tested against MinIO in CI, with MinIO's own event records delivered to an SQS (ElasticMQ)
  by the test (ElasticMQ doesn't verify signatures, so SQS's signing is checked by reading only; MinIO verifies the
  S3 half); GCS against fake-gcs-server and Azure against Azurite's blob and queue services, with Pub/Sub's and Event
  Grid's messages as their documentation gives them. Azure Blob has run live against an Azure storage account and an
  Event Grid queue ([evidence](../../validation/README.md)); **S3 and GCS haven't run against AWS or Google Cloud yet.**
