# Backups and restore

For operators planning backups: how they interact with the right to erasure, where the keys live, what to re-run
after a restore, and the scheduled job that completes deferred erasures.

## Backups and erasure

Backups interact with the right to erasure. Plan for it explicitly:

1. **Crypto-shredding** (Enterprise `crypto_shredding`) encrypts content about data subjects and destroys a subject's key on erasure. **Keep the keys in a separate PostgreSQL instance** with `RECEIPTDB_KEYSTORE_DSN`: a small one, backed up on its own schedule (not a second database on the ledger's instance, whose physical backups and snapshots would hold both), with a short retention you can state in your privacy notice. The ledger's backups, WAL archives and replicas then hold only ciphertext, so restoring them doesn't bring erased text back; the key itself is gone from the key store's backups when they expire. Without a key store, the keys sit in the ledger database and its backups, and a restore undoes erasures (step 4). Never restore the key store from a backup older than your last erasure without re-running the erasures since. Restore the key store to a point at or after the ledger's before starting the server, so it holds every key the ledger's content names; if it is earlier, that content and its vectors are kept sealed and become readable again once the key store is restored to a later point and the server restarted, and writes that would create a subject key are refused meanwhile, so nothing new is sealed under a key the right key store doesn't hold ([A key store behind the ledger](#a-key-store-behind-the-ledger)).
2. **Vectors:** by default they aren't encrypted (they must stay searchable); erasure deletes them from the live database, and copies in backups remain until those backups expire. With Enterprise `RECEIPTDB_SEAL_VECTORS=on`, base backups and WAL archives hold vectors about data subjects only sealed: the searchable copy is an unlogged table, rebuilt after a crash, failover or restore (see [enterprise/crypto-shredding.md](../enterprise/crypto-shredding.md)). A disk or volume snapshot copies that table's files too, plaintext vectors included. Use `pg_dump --no-unlogged-table-data` for logical backups; with a separate key store, a restore that carries the search copy anyway is rebuilt at the first start, so an erased subject's vectors aren't served. Either way, **set backup retention to a period you can state in your privacy notice**, and document it.
3. **Master key:** use KMS envelope encryption (`RECEIPTDB_MASTER_KEY_KMS_CIPHERTEXT`) or a mounted secret. Never store the key in the database or its backups. Losing it makes all sealed content unreadable, so the KMS key (or secret) needs its own backup and access policy.

   Generate the KMS data key once:

   ```bash
   aws kms generate-data-key --key-id <key-arn> --key-spec AES_256 --query CiphertextBlob --output text
   ```

   Store the output as `RECEIPTDB_MASTER_KEY_KMS_CIPHERTEXT`. AWS KMS, GCP Cloud KMS and Azure Key Vault are supported.
   With Azure Key Vault, wrap 32 random bytes with an RSA key (`pip install azure-identity azure-keyvault-keys`; as an
   identity allowed to wrap, not the one the server runs as):

   ```python
   import base64, os
   from azure.identity import DefaultAzureCredential
   from azure.keyvault.keys.crypto import CryptographyClient, KeyWrapAlgorithm
   key_id = "https://<vault>.vault.azure.net/keys/<name>/<version>"
   wrapped = CryptographyClient(key_id, DefaultAzureCredential()).wrap_key(KeyWrapAlgorithm.rsa_oaep_256, os.urandom(32))
   print(base64.b64encode(wrapped.encrypted_key).decode())   # RECEIPTDB_MASTER_KEY_AZURE_CIPHERTEXT
   ```

   Set `RECEIPTDB_MASTER_KEY_AZURE_KEY_ID` to the same **versioned** key ID: after the key is rotated, an unversioned ID
   names the new version, which can't unwrap a ciphertext the old one made. Azure Key Vault has been run live
   (`docs/validation/README.md`); AWS KMS and GCP Cloud KMS are tested with stubbed clients only.
4. **Restores:** after restoring a backup, and before it takes traffic, erase again what the erasures since the backup's point erased, so erased data doesn't come back. With a separate key store, this is still needed for unencrypted fields (URIs, labels), and for vectors unless `RECEIPTDB_SEAL_VECTORS=on` and the restore came from a base backup or a dump made with `--no-unlogged-table-data`. What it takes is every erasure's certificate, kept outside the database ([keeping the certificates](#keeping-the-certificates)): with them, no list of erased people needs to be kept anywhere. Nothing in a deployment keeps them for you. In order:
   1. **Place the legal holds and retention requirements again** that were placed after the backup's point. A replay refuses a certificate whose held records nothing keeps in the restored ledger, so a hold is never lost to it. The one case it doesn't refuse is a ledger that already holds the erasure (a certificate from before the backup's point) with a held-back record that nothing keeps any more: that completion is due, the next `receipt retention` run would make it, and the replay makes it (`completed what it owed`, below). So place the holds first.
   2. **Replay the certificates of the erasures since the backup's point**, in either form (the operator's, or the data subject's), each in the schema or tenant it came from. A certificate from before the backup's point is refused when what its hash maps to was written after that erasure (a live record, or the person's events or a detector's candidates in plaintext); erase that with an ordinary `receipt erase`, if it is meant. The exception is one whose erasure still owes a held-back record here: completing it by subject reaches what was written about the person since, as it does in a retention run.

      ```bash
      receipt erase --replay certificates/*.json --dry-run   # what each would erase, by kind, or why it refuses
      receipt erase --replay certificates/*.json
      ```

      A certificate carries its subject only as a keyed hash; the restored ledger holds the plaintext, so it maps each hash back to its own subjects and URIs and runs the erasure again as it ran then, including for a certificate that lists no record: an erasure by subject also redacts the person's events and a detector's candidates naming them, and completes their held-back erasures on records another erasure erased since (promoting the subject's candidates when the original did; compacting once, at the end, when one was compacted). The DSR platform isn't told again. The report counts what each certificate maps to and shows its hash, never the identifiers, so it can go to a log; `--show-identifiers` names them.

      A certificate names the ledger it was issued in (`ledger`: the schema, and the ledger's ID, a random UUID the restore keeps), and the replay checks that first. It has to: a person's keyed hash is the same in every tenant of a deployment, and a record's ID comes from its content, so two tenants that hold the same document through the same pipeline share every record ID the certificate lists. A certificate run with the wrong `--tenant` or `--schema` is refused, not replayed against someone else's data. The ID decides: a ledger restored or renamed under another schema name keeps its ID, so its certificates replay there without an override, and the report says the schema differs; another ID is another ledger, whatever the schema. A certificate issued before certificates named their ledger has no `ledger`: it still verifies and replays, and its records are the check, as below. Each outcome:
      - `replayed`: its erasure ran again, and every record it lists is erased or held (a record it erased that is here only held back from another erasure counts as not yet erased, so the erasure runs);
      - `already erased`: every record it lists is a tombstone here (or still held back from this erasure, as it left it), and nothing under its hash is live or left in plaintext in the events, a detector's candidates or a held-back erasure still owed on an erased record (a certificate from before the backup's point; no `--this-ledger` needed, since nothing is erased);
      - `completed what it owed` (exit 0): the ledger already holds this erasure (a certificate from before the backup's point), and a held-back erasure of it was still owed here: a record it held back that nothing keeps now, or the person's row on a record another erasure erased since. The replay completes those as `receipt retention` would, and only this erasure's: another person's row on the same record waits for the retention run. The original isn't run again, but a completion by subject erases what a re-run would reach, the records about the person written since included, and redacts their events and candidates; `--dry-run` shows the counts (`would complete what it owed`). The ledger ends the same whichever order the certificates replay in;
      - `nothing to replay`: it lists no record, and nothing here holds its subject in plaintext (the erasure found nothing to erase, or the person's events and candidates are already redacted);
      - `not complete` (exit 1): a record it lists is neither erased nor held, because it named the subject or URI only in the history the restore lost; erase it by URI. Check the environment first: run from a host whose `RECEIPTDB_SUBJECT_SECRET` isn't the server's (with the same number of layers), the replay finds no subject under the certificate's hash and gives this outcome for records that are simply still there. Nothing is lost; set the server's secret and replay again before erasing anything by hand;
      - `refused` (exit 1): it was altered or is a dry run's; it names another ledger (another ledger ID, as another tenant's or another database's ledger of the same schema name has; or, without an ID to compare, another schema); for a certificate that names none, none of its records is here (another schema or tenant, or all written after the backup's point), or only sources (a source's ID is its content, so the same document in another tenant has it); its hash carries more secret layers than the process knows (set `RECEIPTDB_SUBJECT_SECRET_PREVIOUS` as the server has it); its held records are kept by nothing here (a hold placed after the backup's point, released since, or a retention period that has ended); it lists no record, yet records here carry its subject; the person's events or candidates are in plaintext and the ledger already holds this erasure (its erase event or a replay's is in the log, or the log was archived past the erasure's time, so they came after it), or the certificate is from before 0.6 and carries no ID to tell; or the ledger refused the erasure itself. When it finds only sources and held records nothing keeps, it names both. Each has its own override, for one certificate at a time, and each override lifts only its own refusal: `--force` erases held records nothing keeps, `--this-ledger` replays a certificate that names another ledger (this one, restored into a schema that already had a ledger's ID of its own, or from a backup taken before the ledger had its ID) or, for one that names none, a certificate found here only by its sources. The erasure's reason records whichever was used. A certificate refused only because no slot was free for a large cascade (its erasure's, or the completion of what it owed; with `--no-wait`, or none by the cascade timeout) changed nothing, unless it says otherwise: a completion commits batch by batch, so the batches before the one that found no slot stay erased, and the replay prints their certificates (keep them: they are issued once). When that is the only failure the command exits 75, so run it again: it completes the rest. A separate key store that doesn't answer (Enterprise crypto-shredding) is the same kind of refusal: the erasure fails with nothing erased (what ran before it stays erased, its certificates printed), the certificates after it aren't tried, and the command exits 75 when nothing else failed; run it again once the key store answers.

      After a pipeline change since the backup's point (records derived again, by a new splitter or model, so with new IDs), a certificate that names no ledger may find only its sources here. Check each such certificate is this ledger's, then replay it alone with `--this-ledger`. A ledger restored into a schema of another name needs nothing more: the certificates name its ID. A copy carries the ID too: a staging database loaded from production's dump, or a tenant's schema dumped into a new one, is the same ledger to this check, and each one's certificates replay in the other. Give a copy that lives on as a ledger of its own a new ID before it erases anything: `receipt --schema <its schema> ledger new-id` (`--tenant` for a tenant's; it asks first, or `--yes`, and logs a `ledger_id` event; `receipt ledger id` shows the ID). The certificates it inherited then name the old ID, as below. The ID follows the ledger's `settings` table, so a physical restore and a `pg_dump` restore keep it, into any database. Otherwise it differs from the certificates' only when that row didn't come back: data loaded into a schema `receipt migrate` had already created keeps that schema's own new ID, and a backup taken before the ledger had an ID (schema version below 34) gets a new one at the upgrade. Then every certificate issued since names the old ID: check it is this ledger's, and replay each with `--this-ledger`.

      Until the tables are rewritten, the restored bytes of what the replayed erasures removed can stay in the table files. A replay compacts once, at the end, when an erasure it replays was compacted; otherwise `VACUUM FULL` the `records`, `vectors` and `vector_store` tables after it, in each schema or tenant you replayed in (an exclusive lock for the rewrite).

      Each report says how many of the records a certificate lists are here. The certificate's digest is checked, not its Enterprise signature: the digest is unkeyed, so it catches a damaged or edited file, not a forged one. Keep the certificates where only operators can write.
   3. **Release again the holds released since the backup's point.** A hold the restore brought back keeps its records held, as it did before; releasing it settles the held erasures, as the release did the first time.
   4. **Check each:** `receipt verify-erasure <certificate>` reads the restored database directly, in the certificate's own ledger: one that names another ledger ID is a problem (exit 1), and one that names this ledger's ID under the schema it had before the restore is noted. For the certificates you replayed with `--this-ledger` because the ledger's ID didn't come back, pass `--this-ledger` here too. Without `--subject` it finds the subject by the certificate's keyed hash where the ledger keeps subjects (records' subjects, candidates, holds, held-back erasures, waiting DSR requests, a signed-in person's events), so after a replay it checks the tombstones and those places; a name written only in a record's text is found with `--subject` ([checking an erasure](../compliance/erasure.md#check-an-erasure-independently)).

### Keeping the certificates

The ledger can't issue a certificate again (its erase event holds the certificate's ID, counts and digest, not its
body), and a restore loses the event anyway. So each certificate has to be archived **outside the database**, by
whoever receives it, where only operators can write, for as long as you keep backups. A certificate carries the
subject only as a keyed hash, so the archive holds no identifiers. Where each erasure's certificate goes:

| How the erasure was asked for | Who gets the certificate | What to do |
|---|---|---|
| `receipt erase` | the command: `erasure-<its ID>.json` in `RECEIPTDB_CERTIFICATE_DIR` (the current directory unless set), or the file `--certificate` names | move the file to the archive (`RECEIPTDB_CERTIFICATE_DIR=off` writes none). The file is readable by its owner only. Where it can't be written (the container image's working directory, a read-only root file system: `kubectl exec` and `docker exec`), the command prints the certificate instead: capture the output, or set `RECEIPTDB_CERTIFICATE_DIR` to a mounted volume, never to a directory that goes with the pod |
| `POST /v1/erase`, `POST /v1/memory/users/{user_id}/forget`, `POST /v1/dsr/erasure` | the caller, as the response body | have the caller store the response's certificate in the archive |
| `Ledger.erase()`, `ReceiptMemory.forget()` (Python) | the code that called it, as the returned `ErasureCertificate` | store `certificate.to_dict()` in the archive |
| Transcend (`POST /v1/dsr/transcend`) and OneTrust (polled) | the platform's side (Transcend's Sombra, in the response; OneTrust, the outcome), never a file you hold | archive it from Sombra where you can; otherwise, after a restore, take the erasure requests made since the backup's point from the platform's own record of them and erase each subject again (`receipt erase --subject`, or the platform sending the request again where it can) |
| `receipt retention` and a hold's release (deferred erasures completing) | nobody needs it: the restored database holds the deferred erasure, and the next run completes it again | nothing |

Step 4.1 has the same need: **a legal hold or retention requirement placed after the backup's point** is recorded only
in the database the restore replaced, so keep a record of each one you place (its matter or authority, what it names,
its reason) outside the database too, as you would its paperwork.

### The change feed after a restore

A restore rewinds the event log to the backup's moment, while the consumers of the change feed (`GET /v1/events`
cursors, receivers that de-duplicate by event ID) still hold the IDs of events written after it. ReceiptDB forks the
feed so that none of those IDs is handed out again:

- **After a physical restore** (a base backup, a snapshot, point-in-time recovery, a copy of a stopped data
  directory), as after a crash restart or a failover, each ledger's feed forks itself once, at its first write or feed
  read or when the server's watch notices the new database incarnation or PostgreSQL's start, before any new event is
  numbered. Nothing needs to be run. This is tested on a base
  backup recovered and promoted, on a streaming standby promoted after its primary stopped, and on a crash restart,
  which is what a crash-consistent snapshot's first start runs; point-in-time recovery to a restore point, an LSN, a
  time and the archive's end was run too, at a million records ([every restore path, run at a million records](#every-restore-path-run-at-a-million-records)).
- **Event IDs continue far past the old history**: the next ID is at least the database clock in microseconds since 1970
  (about 1.8 × 10^15 in 2026), far above the highest the restored history could have handed out, so it never names an
  event a consumer saw in a history a restore lost, even after restoring the same backup twice or restoring to before
  an earlier fork (this assumes the new server's clock isn't behind the old one's by more than the time since the
  lost history's last event, and no history used a million sequence values a second, rolled-back inserts included). The fork is logged as an event, `feed_fork`, with the positions it
  chose: it is in the default feed (`GET /v1/events` without `ops`, and every webhook whose `RECEIPTDB_WEBHOOK_OPS`
  or endpoint filter doesn't leave it out), so a consumer learns the feed forked. Its `lost_from_id` and `floor`
  bound the IDs of the events the restore lost. An event in that range that this history kept (committed, and not
  yet read from the feed, when the database stopped) is still in the feed, just before the `feed_fork`; an event a
  receiver holds in that range that the feed no longer has is one this history doesn't have, and the receiver should
  reconcile it. After a planned restart, or a crash that lost nothing, there is none.
- **Cursors from the lost history resume from the last shared event**: a cursor naming an event the restore lost pages
  from the last position the restored history and the lost one have in common, so its consumer sees some events
  again; only an event that committed in the instant of the restore point, out of ID order, can be missed. A cursor naming an event the restore kept resumes from it, as always, and webhook and sink
  deliveries resume from the positions restored with the database. Receivers de-duplicating by event ID or
  `webhook-id` drop the repeats.
- **After a logical restore** (`pg_dump`) the feed forks itself when the dump left out unlogged tables
  (`pg_dump --no-unlogged-table-data`, as step 2 advises). A dump that carried them carries the feed's markers: loaded
  into another PostgreSQL server than the one it was taken from (or the same one after a restart), the feed forks
  itself, as after a copy of a stopped data directory (below); loaded back into the server it was taken from while that
  server kept running, nothing tells the histories apart: run `receipt feed fork` for each ledger (`--tenant` for a
  tenant's) before the API serves again. Running it where the feed had forked by itself does no harm: one more fork.
- **Restore and promote onto hosts with synchronised clocks.** If the restored server's clock is behind the event IDs
  the database holds, the fork still moves past them and logs a warning (`clock_behind` in its `feed_fork` event), but
  a second restore of the same backup can then reuse IDs that history hands out.
- **Keep the database host's clock on NTP, synchronised before PostgreSQL starts.** The feed forks at every
  PostgreSQL start and takes its floor from the clock then, so a host that boots with its clock far ahead (no time
  source yet, a wrong hardware clock) moves event IDs ahead for good: IDs never go back. Until the true time passes
  that point, every later fork finds the clock behind the IDs, logs the warning above and marks its event
  `clock_behind`, and the protection of a restore made twice is the weaker one described there. A clock that starts
  behind and is corrected costs at most that one fork's warning.
- **A copy of the data directory taken while PostgreSQL was cleanly stopped** (a file copy, a snapshot of a stopped
  volume) keeps the unlogged files, the feed's marker among them, so nothing in its data tells it from the same
  directory started again. Putting it in place takes a PostgreSQL start, so the feed forks at every PostgreSQL start:
  each ledger keeps the start time its feed last forked under, and the first statement that writes an event under
  another start moves event IDs on first. That covers the events ReceiptDB writes by itself, such as the rebuild of a
  sealed search copy that a restore's first `receipt` command or the running server starts ([sealed
  vectors](../enterprise/crypto-shredding.md)), which comes before anything an operator could run. Nothing needs to be
  run.
- **A planned restart forks the feed too**, since nothing tells it from such a copy: it loses nothing, event IDs jump
  to the clock, and the default feed carries one `feed_fork` event whose range holds no event anyone read, as after a
  crash restart that lost nothing.

### Every restore path, run at a million records

Each kind of restore this page plans for, a base backup, point-in-time recovery and `pg_dump`, has been run end to end
on a server, with Enterprise crypto-shredding, the keys in a separate key store and the vectors sealed, against a
ledger of a million chunks with their embeddings (2.05 million records), with 100,000 more chunks written between the
base backup and the recovery targets so each point-in-time recovery replays them. Thirteen restores: the base backup; point-in-time recovery from the WAL archive to
a named restore point, an LSN, a time and the archive's end; a `pg_dump --no-unlogged-table-data`; a dump that carried
the unlogged tables; a dump with the feed forked before its first write; each with the live key store, and the base
backup, the dump and the named restore point again with the key store as it was at the backup, the dump with one from
before it; and the named restore point put in place under a running server. After each of the first twelve, the checks
a careful operator would run: the restored tables against the state at the restore's target, exactly; every person's text and vectors;
`receipt verify-erasure` for every erasure; `receipt verify-receipt` for every saved receipt; the audit chain with its
anchors; the change feed's consumers and a webhook; then the erasures since the backup's point run again (step 4) and
the checks repeated; the restore in place was checked through the running server instead (the last point below). Every
check came out as this page describes, in all 13 restores, and seven controls confirmed the checks can see what they
look for.

- **Erasures hold.** With the live key store, nobody erased after the backup's point could be read after any restore,
  text or vectors: the search copy came back empty (from the dump that carried it, withheld until the start's check
  rebuilt it) and was refilled without them. The controls found the erased person's vector bytes in the stopped
  database's files and in the dump with unlogged tables, and in none of the base backup, the WAL archive or the
  `--no-unlogged-table-data` dump; the content's text was in plaintext in none of them, while the URIs, which aren't
  sealed, were found in all.
- **`receipt verify-erasure` shows what is left to do.** It flagged every erasure a restore had undone on the fields that
  aren't sealed (step 4), and passed for every one once those erasures were run again.
- **The key store's order matters, as item 1 says.** A key store restored to the backup's point brought the people
  erased since back to readable until their erasures were run again; one from before a person's key existed kept that
  person's content sealed.
- **Receipts and the audit chain tell a restored history from a lost one.** Saved receipts verified, a receipt of an
  answer the restore lost failed as not in the ledger, and an erased person's read as unverified. The audit chain
  verified up to the restored point, and reported the anchors taken after it as past the chain's end.
- **The change feed forked by itself** after every physical restore and every dump made without its unlogged tables
  (and the dump forked by hand did the same): no event ID a consumer or webhook had seen was handed out again, and
  every consumer resumed and read only new events. The dump that carried the unlogged tables, restored without `receipt feed fork`,
  reused IDs in that run. Since it, the feed forks at every PostgreSQL start, so such a dump loaded into another server
  forks by itself, as a copy of a stopped data directory does (both run on the same harness at a small scale: the
  copy's first event, its search copy's rebuild, took an ID past every one the lost history had used);
  [the change feed after a restore](#the-change-feed-after-a-restore) still asks for the command where a dump is
  loaded back into the running server it came from.
- **In place, under a running server**, the server noticed the new incarnation and refilled the search copy before
  anyone searched; its first search answered 200, retractions through the API succeeded, and a feed cursor from the
  lost history read the forked feed's new events.

How long each step took on one Hetzner CCX53 (32 dedicated vCPUs, 128 GB), PostgreSQL 17 with pgvector in Docker
(`shared_buffers` 4 GB), the database, the key store and each restore on the same host:

| Step | Time |
|---|---|
| Base backup (`pg_basebackup`) | 10.3 s |
| `pg_dump --no-unlogged-table-data` | 156 s |
| `pg_dump` with the unlogged tables | 321 s |
| `pg_restore` of a dump | 26–28 s |
| A physical restore: the copy, then recovery until it accepts connections (WAL replay included) | 3.5–5.3 s, then 0.8–6.3 s |
| The search copy refilled (1,000,002 to 1,000,005 vectors, no HNSW index): after the base backup or a dump | 126–169 s |
| The same, after a point-in-time recovery | 353–375 s on the tree before the release candidate; on the release candidate the same recovery's refill, timed in the next row, ended in 132 s |
| In place under a running server: from PostgreSQL answering again to the refill's end, no search asked | 132 s on the release candidate (361 s on the tree before it) |

The full matrix ran on the tree before the 1.0 release candidate
(`bench/results/2026-12-01-ccx53-left-on-db/2026-12-01-nogit-restore-1m/results-restore.json`); the release
candidate's code ran the dump and the in-place restore again, with every check as expected and all seven controls
(`bench/results/2026-12-01-ccx53-restore-1m-rc1/2026-12-01-nogit-restore-1m.2/results-restore.json`: `pg_restore`
26.5 s, 1,000,002 vectors refilled in 167.5 s, and the in-place figure above). `python -m bench.restore run --scale 1m`
runs it again.

**Plan the restore window for the index.** Those refills wrote no HNSW index. With the index ReceiptDB builds at this
size (`m=24, ef_construction=256`), every vector refilled goes into it too: after a base backup's restore, 1,000,000
vectors of 384 dimensions took 60 minutes on an 8-vCPU server (a Hetzner CCX33, 32 GB, `shared_buffers` 1 GB, about 280
a second, on the code the full matrix ran;
`bench/results/2026-11-30-ccx33-m5-left-on-db/2026-11-30-nogit-restore-rebuild-1000000/results-rebuild.json`). Until a
ledger's refill ends its searches answer 503 with `Retry-After`; reads and writes go on.

### Deferred erasures need `receipt retention` to run

An erasure that a legal hold or a retention requirement keeps is deferred, and **only `receipt retention` (or `POST /v1/retention/complete`) completes it**, once the hold is released, the requirement's period is over or it is retired: nothing in the server does. Until then the records stay in the database, and a DSR platform's request about them waits ([a request whose records are held](../compliance/dsr.md#a-request-whose-records-are-held)). Run it on a schedule:

- **The Helm chart** does, by default: the CronJob `<release>-retention-complete` runs `receipt retention --complete-only --all-tenants` daily at 03:00 (`retentionJob.schedule`; `retentionJob.enabled=false` turns it off). It applies no age limit; that is your policy, a `jobs:` entry such as the one in [the chart's example](deploy.md#kubernetes-helm) (`--all-tenants` runs it in every tenant's schema too, since a retention requirement and the erasures it defers live in one schema).
- **Elsewhere**, a cron entry for `receipt retention --complete-only --all-tenants` (without `--all-tenants` it runs in the one schema `--schema` names).
- **What one run does.** Each deferred erasure completes in batches of 1,000 held records, each its own committed
  transaction (a completion by a person also reaches any record about them written after their erasure, as running the
  erasure again would, so one batch can erase more than its 1,000), so a large one (a retired requirement that kept half a million answers) makes progress under the
  server's cascade ceiling and holds and requirements wait for a batch, not the run. An erasure that can't complete
  (one by subject on a host without the master key, a key store that fails) stays deferred and the others complete;
  the run lists it (`failed` in `--json`, a 500 from the route with the same body; a key store that didn't answer stops the run there, the rest listed as not tried, and the route answers 503 with `Retry-After` when that is the only failure) and exits 1, so the job reports
  it every night until it is fixed. A `--schema` nothing has written to (a typo) is refused with exit 1, not run
  against an empty schema.
- **A tenant created later has no retention requirements.** Run `receipt retention require --all-tenants --kind … --keep-days … --authority … --reason …` again with the same values: it places the requirement in each schema that doesn't hold it and says "already placed" for the others.

What to do when a run is missing or a deferred request has waited too long (`ReceiptDBDsrDue`):
[dsr-deferred](../runbooks/dsr-deferred.md); for what a hold keeps: [legal-holds](../runbooks/legal-holds.md).

### A key store behind the ledger

With a separate key store (Enterprise crypto-shredding), the ledger records which subject keys its content is sealed
under, with the content, so a restore brings that record back with it. A key store restored to an earlier point than
the ledger lacks some of those keys. Creating them again would give the same key number a new key, and whatever is
sealed under it would be lost when the right key store comes back. So while the key store is behind:

- **Writes that would create a subject key are refused, with nothing written**: for a subject whose key the key store
  lacks, and for every new subject while it lacks any of the ledger's newest keys. The same goes for writes that would
  use a key this ledger's erasure destroyed and the key store holds again (one restored to before that erasure). The
  API answers 503 `{"error": "KeyStoreBehind", "detail": ...}` with `Retry-After: 30`; the CLI exits 1; the library
  raises `KeyStoreBehindError`. Reads and other writes go on; content under the missing keys reads as unavailable.
- **What you see**: one error line per ledger, "the key store is behind schema …", with how many keys it lacks, and
  the gauge `receiptdb_key_store_behind{schema}` above 0 ([monitoring](monitoring.md)).

What to do:

1. **Restore the key store to a point at least as new as the ledger**: a newer backup, or point-in-time recovery to
   the ledger's point. Or merge the missing rows into the live key store from a backup that has them
   (`INSERT INTO <schema>.ee_subject_keys SELECT * FROM <the backup's copy> ON CONFLICT DO NOTHING`). Nothing was
   created in between, so either loses nothing. Writes go ahead at once, with no restart; restart the server so the
   sealed vectors kept out of search are read again.
2. **A key the ledger destroyed is alive again** (the key store restored to before an erasure): erase that subject
   again. `receipt-ee keys accept-loss` lists these apart.
3. **Only if no backup of the key store holds the missing keys**, run `receipt-ee keys accept-loss --schema <schema>`.
   It lists the missing keys (by the key store's keyed lookup and number, never a subject) and changes nothing; run it
   again with `--yes --expect <the number listed>` (and `--reason`) to record them lost. It refuses when the number
   missing has changed since the listing, and against a key store that holds no keys at all (most likely the wrong
   one, or one still restoring) unless you add `--empty-key-store`. It first logs `key_loss_accepted` events naming
   the keys (10,000 to an event), then records them and logs `key_loss_recorded` with how many it wrote. Writes then go ahead, creating the next key past each lost one, and the content sealed
   under a lost key can't be opened, for good: it reads as erased. A merge from a backup found later still fills a lost
   key, unless the person has been erased since.
