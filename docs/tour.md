# A tour of ReceiptDB

Four short scenarios, about 15 minutes each, using only the CLI. Set up first with
[getting-started.md](getting-started.md).

## Scenario 1: an edited document takes its answers with it

Stale answers are the problem most teams recognise first: a document changes, and the AI keeps
serving the old version.

```bash
mkdir -p demo-docs
printf 'Remote work policy\n\nStaff may work remotely up to 2 days a week.' > demo-docs/remote.md
receipt ingest demo-docs
receipt ask "How many days a week can staff work remotely?"          # note the receipt ID it prints
```

Now the policy changes:

```bash
printf 'Remote work policy\n\nStaff may work remotely up to 3 days a week.' > demo-docs/remote.md
receipt ingest demo-docs
```

**What to check:**
- The ingest report says `1 changed` and that an earlier answer is now flagged.
- `receipt explain <receipt id>` shows the old answer, the passage it used and that passage's source
  all marked `SUPERSEDED`.
- Asking again gives the new answer from the new text only.
- `receipt impact file://$PWD/demo-docs/remote.md` previews what retracting the file would touch,
  without changing anything.

## Scenario 2: access follows the data

```bash
mkdir -p legal-docs
printf 'Globex MSA 2025\n\n14.2 Either party may terminate with 90 days written notice.' > legal-docs/globex.md
receipt ingest legal-docs --readers group:legal --license restricted
receipt search "termination notice"                          # as nobody in particular: the contract never appears
receipt search "termination notice" --as group:legal         # as a member of legal: found
receipt ask "What is the Globex notice period?" --as group:legal
```

**What to check:**
- Content restricted to `group:legal` is invisible to anyone else, including through search. (You'll
  still see scenario 1's unrestricted policy: it's readable by everyone.)
- `receipt explain <receipt id>` on the answer shows it inherited `readers: group:legal` and
  `license: restricted` from its source, so the answer is restricted too.
- ReceiptDB Enterprise does the same with real users and groups synced from Okta or Entra ID over
  SCIM ([enterprise/identity.md](enterprise/identity.md)).

## Scenario 3: erase a person from everything

```bash
mkdir -p hr-docs
printf 'Jane Doe joined in 2021.\n\nHer salary review is due in March.' > hr-docs/jane.md
receipt ingest hr-docs --subjects person:jane
receipt ask "When is Jane Doe's salary review?"
receipt erase --subject person:jane --reason "DSR-2026-001" --dry-run
receipt erase --subject person:jane --reason "DSR-2026-001" --certificate jane-erasure.json
receipt ask "When is Jane Doe's salary review?"
```

**What to check:**
- The dry run lists what would go: the source, its chunks, their vectors, and the answer already given.
- After erasing, the content is unfindable. `jane-erasure.json` records what was removed and which
  answers had used the data. Through the HTTP API (`POST /v1/erase`), ReceiptDB Enterprise signs
  the certificate when a signing key is configured.

## Scenario 4: follow up on stale answers, and check answers against their sources

Carry on from Scenario 1, after the remote-work policy changed from 2 to 3 days:

```bash
receipt follow-up                 # the old answer, who was given it, and why it's stale
receipt follow-up --reanswer      # asks it again with your model and shows what changed: 2 → 3 days
receipt follow-up                 # now empty: the old answer points to the new one
```

Then keep a document away from hosted models:

```bash
printf 'Board minutes\n\nThe acquisition price is confidential.' > demo-docs/board.md
receipt ingest demo-docs/board.md --egress local
receipt ask "What is the acquisition price?"       # the model never sees the minutes
receipt search "acquisition price"                 # a local search still finds them
```

**What to check:**
- `--reanswer` reports "changed" only when the answer actually says something different.
- Every `receipt ask` prints a grounding line. An answer claiming something its sources don't say
  lists the unsupported sentence.
- The minutes never appear in `ask`, but appear in `search` (which sends nothing anywhere).

Report bugs and request features on [GitHub Issues](https://github.com/counterfoillabs/receiptdb/issues).
Anything unexpected in labels, access, retraction or erasure is a bug, and we treat it as one. If it could expose data,
report it privately: [SECURITY.md](../SECURITY.md).
