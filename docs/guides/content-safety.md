# Content safety: scanners and personal data

For anyone deciding what ReceiptDB lets in: the scanners that screen each new source before it can be retrieved,
what happens to what they flag or can't screen, and the personal-data detector that finds who a source is about.

## Scanning new sources

`RECEIPTDB_SCAN` names the scanners that screen each new source before it can be retrieved, in the order they run.
The first that flags a source quarantines it, and everything later derived from it is held with it, until someone
releases it (`receipt release`, `POST /v1/release`) or retracts it. Repeated writes of a source already stored
aren't screened again, unless a scanner couldn't screen it ([below](#a-scanner-that-cant-answer)). A reference
(`put_source_ref`) has no text of its own; the text written under it as chunks, which is how the LangChain, LlamaIndex,
Haystack and Semantic Kernel adapters write a document, is screened as it is written, on the record that stands for the
document ([below](#framework-documents)). The command line's `ingest`, `import` and `receipt-ee sync` run the same
scanners as the server.

```bash
RECEIPTDB_SCAN=heuristics,prompt-guard            # offline: regular expressions, then a local classifier
RECEIPTDB_SCAN=heuristics,lakera                  # or a hosted one
RECEIPTDB_LAKERA_API_KEY=...
```

| Scanner | What it is | Destination for egress labels |
|---|---|---|
| `heuristics` | Regular expressions for common injection phrasing. Cheap, and easy to get past: a first line only | `local` |
| `model` | Asks `RECEIPTDB_MODEL` whether the text holds instructions aimed at a model, in overlapping windows | the model's (`anthropic`, `openai`, `aws`, or `local` for Ollama) |
| `prompt-guard` | Meta's Llama Prompt Guard 2 (22M), a classifier run in the server's process on the CPU, in overlapping 512-token segments; flagged when any segment reaches `RECEIPTDB_PROMPT_GUARD_THRESHOLD` | `local` |
| `lakera` | Lakera Guard's `/v2/guard`, each window of the source as a user message (Lakera's guidance for reference documents); what counts as flagged is your Lakera project's policy in Enforce mode, and the detectors that fired are kept. A project in Detect mode reports detections but never flags, so any detector that detected flags the source | `lakera` |
| `http` | Your own service ([below](#your-own-scanner-over-http)) | `RECEIPTDB_SCAN_HTTP_DESTINATION` (`scanner`) |
| `pii` | Personal-data detection with Microsoft Presidio or built-in patterns: labels a source `pii` and proposes data subjects; never holds it ([below](#personal-data-detection)) | `local` in the process (Presidio or the patterns), `RECEIPTDB_PII_DESTINATION` (`presidio`) for the analyzer service |

**What is kept.** A quarantined source keeps every scanner's verdict up to the one that flagged it: the scanner, the
outcome (`flagged`, `passed`, `error`, or `skipped` when the egress labels kept the text from it), the score, the
reason, the categories detected and what isn't the content (the destination, the time it took, Lakera's request
IDs). `POST /v1/sources` returns them with a quarantined source; `GET /v1/records/{id}/verdicts` (read scope,
`client.verdicts(id)`) returns them later. The text is never copied into them, and erasing the source hashes their
reasons, as the status history's are. A source that passes keeps no verdicts but the personal-data detector's
([below](#personal-data-detection)); `receiptdb_scans_total` counts every outcome per scanner and
`receiptdb_scan_duration_seconds` how long each took.

**Egress labels apply.** A source labelled `egress: [local]` is never sent to Lakera, a hosted model or an `http`
service with another destination: its verdict says `skipped` and the next scanner runs. A source every scanner
skipped is let in unscreened, so put a local scanner (`heuristics`, `prompt-guard`) in the list if your labels keep
content local.

**Failures hold the source.** A scanner that can't decide (Lakera unreachable or over its quota, a timeout after
`RECEIPTDB_SCAN_TIMEOUT`, a reply that doesn't parse, a model that refuses the document) quarantines the source with a reason saying so;
`RECEIPTDB_SCAN_ON_ERROR=allow` lets it in instead and asks the next scanner. That setting is the defences'. The
personal-data detector's failure is its own matter: it never stops the scanners after it, and
`RECEIPTDB_PII_ON_ERROR` decides whether it holds the source ([below](#personal-data-detection)). A write's new
sources are screened before its transaction, a batch's (`POST /v1/sources/batch`, `put_sources`, an import's, a
connector's) up to `RECEIPTDB_SCAN_CONCURRENCY` (8) at a time across every batch the process screens at once (a
write of one source takes no slot), so a batch alone takes about its new items ÷ 8 × the scanner's latency: 1,000 new items at 1 s a call is about two minutes, behind most proxies' 60 s timeout. With a
hosted scanner, send batches of a hundred or so; a client that times out and retries screens its items again (the
first request hadn't committed), so a retry costs the scanner bill twice. Lower the setting for a scanner with a tight
rate limit (1 screens one at a time); a scanner of your own must be safe to call from several threads, or run at 1.
A scanner that doesn't answer would cost `RECEIPTDB_SCAN_TIMEOUT` (10 s) for every point of an import:
after three failures in a row (no answer, an HTTP error, a reply that doesn't parse; a model's refusal of a
document is an answer) a scanner isn't asked for 60 seconds (its verdict is an `error` at once, saying so,
and the setting above decides), then one write asks it again, and an answer closes the gap (a batch asks with its
first new item alone and screens the rest after the answer, so a scanner that is back holds none of them). An unreachable hosted
scanner costs one timeout a minute per process, not one per source, and what it held is screened again by the next
run ([below](#a-scanner-that-cant-answer)). A source too long to screen fully
(more than 128 overlapping segments for Prompt Guard, about 57,000 tokens; ten windows of 32,000 characters for Lakera and of
20,000 for the model) is held for review too. A missing key or an uninstalled extra stops the start, and `receipt
config check` says which.

### A scanner that can't answer

A source held because a scanner couldn't screen it (its verdicts have an `error` and no flag) is screened again the
next time it is written: a re-run of the import or the ingest, or the next sync, which screens it from what is stored
even when the document hasn't changed. If nothing flags it then, it is released with what derives from it, and keeps
no verdicts (the events keep the hold and the release); if a scanner flags it, or still can't answer, it stays held
with the new verdicts. A source a scanner flagged stays held until someone reviews it, and one quarantined by hand is
never screened again. The reason says which kind of scanner held it: "lakera could not screen this source (…)" for a
defence, "pii could not analyse this source (…)" for the detector, whose hold comes after the defences ran and passed
it, so releasing it lets in nothing unscreened for injection. An `ingest` or `import` that held anything says how many (`held` in its report and `--json`,
beside `added`; `released` for what it let in after screening again) and exits with status 1, so a scheduled job hears
about it. So after an outage, re-run what wrote the sources. To let them in without screening instead, or to release
what was reviewed, release them in bulk (what to check first, and what not to release: [quarantine](../runbooks/quarantine.md)):

```bash
receipt release --prefix qdrant://qdrant:6333/docs/ --outcome error --note "Lakera outage, unscreened"
receipt release --outcome flagged --prefix file:///srv/wiki/ --note "reviewed: false positives of the new threshold"
receipt release https://wiki/policy                    # one source, as POST /v1/release {"uri": ...}
```

`--outcome` takes only what a scanner held (`error`, `flagged`), anywhere when no URI or prefix is given; `--id`
releases one held record by its ID (a framework document, [below](#framework-documents)). `POST /v1/release` takes the
same `uri`, `prefix`, `id`, `outcome` and `note`. A release locks and walks only the held records and what derives
from them, so one under a large import's prefix doesn't wait for, or stall, the import's writes. In the library,
`ledger.rescreen(id)` screens one stored source or framework document again, and `rescreen(id, active=True)` an
active one too.

### Framework documents

The LangChain, LlamaIndex, Haystack and Semantic Kernel adapters write each document's source as a reference and the
document's text as chunks under it: of a `part` that stands for the document (a Haystack document ID or a Semantic
Kernel collection and key at a version, a LlamaIndex document at a hash, a LangChain source's part with
`replace_sources=True`), or of the reference itself (LangChain without `replace_sources`, where the source is the
document). The ledger screens that text as it is written, on that record, the document record:

- **What is screened.** A write's new chunks for one document, their texts joined in order with a blank line between:
  one screen per document per write, at a source's cost (windows over the document, not a call per chunk), and an
  injection split across two chunks of one write is seen whole. A document indexed over two writes has each write's
  new chunks screened, and what the detector finds merged into what the document already carries; an injection split
  across two writes isn't seen whole ([limitations.md](../limitations.md#what-the-scanners-see)). Chunks under a source
  with text (`ingest`, `import`, a connector) aren't screened again: the source's text was screened whole.
- **What a hold holds.** The document record, with its chunks and embeddings, those already there included; never
  the reference or the store's other documents (Haystack puts every document under one default source). The framework
  sees a held document as absent: its reads are of active records. The document record keeps the verdicts, what the
  detector raised (its chunks and embeddings carry `pii` and promoted subjects, as a source's derivatives do) and its
  candidates. A document is held by its own screen whatever holds its reference: under a reference quarantined by
  hand, a document the scanners flag is held for the flag, reported as below, and stays held when the reference is
  released by `--id` or by `--outcome` (a release by the reference's URI names it, and releases it too). A further
  flag on a document already held for one adds its verdicts to the first's.
- **What the adapter says.** Each takes `on_held`: `warn` (the default) logs one line per held document naming its
  handle, the record ID and the reason, and the write otherwise does what the framework's contract says; `raise`
  raises `HeldDocumentError` once the write has committed, naming them. The derive routes (`POST /v1/records`,
  `/v1/records/batch`) return `held`, each with its reason and verdicts, so the remote adapters report the same.
- **Releasing and rescreening.** `receipt release <uri>` releases the held documents from that source, and
  `--prefix` those under a prefix; `receipt release --id <record>` one among several, as the adapter's warning names
  it. A document held because a scanner couldn't screen it is screened again, its chunks joined, the next time it is
  written (the adapters' "unchanged" check doesn't skip it) or by `ledger.rescreen(id)`.
- **Personal data.** `receipt pii candidates` lists a document's candidates with its source URI and the framework's
  handle, `--id <record>` that one document's; `receipt pii promote … --id <record>` and `receipt pii dismiss --id <record>` act on that one document, and a
  promotion reaches its chunks and embeddings and nothing else from the source. `receipt pii scan` analyses the active
  documents written before the detector was on, from their chunks.
- **The log.** The `derive_batch` event lists the document records screened (`screened`, by ID) and how many the
  detector raised on (`detected`); a hold's `quarantine` event names the record (`record`) and the source URI, hashed
  where it names a data subject. No text enters either.

Where an adapter's write holds its document's lock, the screen runs under it: Haystack and Semantic Kernel write all
or nothing in one transaction, and LangChain's replacement (`add_texts(replace_sources=True)`) and LlamaIndex's `add`
write a source's new version, its chunks and the old version's supersession in one, so two new versions of one
document written at once go one after the other. While that transaction screens, another write of the same document
(its Haystack ID, Semantic Kernel key or source URI: a sync, an ingest, a relabel, a supersession) and an erasure or a
retraction of the source wait for the scanners; nothing else does. LangChain asks its embedding model before the
transaction, and a plain `add_texts` screens before the chunks' transaction, holding nothing.

**Cost.** Outside the adapters' writes above, scanners run before the write's transaction, so no lock is held while
one works. Behind a transaction-mode
pooler the request is one transaction, so its connection is held for the scan; a hosted scanner adds its round
trip to every new source's write, and a bulk ingest of new documents pays it per document. A framework document costs
what a source of its text does, once per write ([above](#framework-documents)).

**Prompt Guard.** The stock images don't carry PyTorch. Build on them with `receiptdb[promptguard]`
([Building on the images](../ops/deploy.md#building-on-the-images), which installs the CPU wheels), and give the server the weights: accept the
Llama licence for `meta-llama/Llama-Prompt-Guard-2-22M` on Hugging Face and set `HF_TOKEN`, or download them into
the image and point `RECEIPTDB_PROMPT_GUARD_MODEL` at the directory. The model loads at start. Meta trained it on
explicit jailbreak and injection techniques; instructions phrased as ordinary prose are better caught by `model`.

### Your own scanner over HTTP

`RECEIPTDB_SCAN=http` POSTs each new source's text to `RECEIPTDB_SCAN_HTTP_URL`, with `RECEIPTDB_SCAN_HTTP_TOKEN` as a
bearer token if set:

```json
{"text": "the source's text"}
```

and expects 200 with:

```json
{"flagged": true, "reason": "jailbreak pattern", "score": 0.93, "categories": ["jailbreak"]}
```

Only `flagged` is required. `reason` is kept on the record and in the audit log, so it shouldn't quote the text.
The source's URI and labels are not sent. Any other status, or a body without a boolean `flagged`, is an error
verdict. A service that detects personal data may also answer `"labels": {"pii": true, "subjects": [...]}` and
`"candidates": [{"subject": "person:...", "entity_type": "EMAIL_ADDRESS", "score": 0.9}]`: a raise, kept as the
`pii` detector's is ([below](#personal-data-detection)), with outcome `raised`. Any other label in `labels` is an
error verdict: a scanner may only raise. In the library, a scanner is any object with `name`, `destination` and `scan(text, uri, labels) ->
Verdict` (`receiptdb.scanners`), assigned to `ledger.scanners`; a function returning a reason or None still works.

## Personal-data detection

`RECEIPTDB_SCAN=pii` analyses each new source's text for personal data with the engine `RECEIPTDB_PII_ENGINE` names.
`presidio` (the default) is Microsoft Presidio, in the process or as its analyzer service: identifiers by pattern,
checksum and context words (email addresses, phone numbers, card numbers, IBANs, and the national identifiers you
add), and names with a spaCy model. `patterns` is built in: the same identifiers by pattern, checksum and context
words, in the process with no extra, no model and no service, and no names or postal addresses. A source where it
finds any, at or above its entity type's
threshold and not on your allow list, is labelled `pii: true`; an email address it finds is a proposed data subject,
`person:<address>`. It never holds a source, never clears a label, and never keeps what it matched. Erasure still
rests on what the writer declares (`subjects`); the detector widens its reach to what it finds and a person, or your
rule, promotes ([compliance/erasure.md](../compliance/erasure.md#personal-data-the-detector-doesnt-find)).

```bash
RECEIPTDB_SCAN=pii,heuristics                      # pii first: a source a scanner flags isn't analysed until released
RECEIPTDB_PII_URL=http://presidio-analyzer:3000    # the analyzer service; unset, Presidio runs in the process
RECEIPTDB_PII_ENTITIES=EMAIL_ADDRESS,PHONE_NUMBER,CREDIT_CARD,IBAN_CODE,PERSON,UK_NHS
RECEIPTDB_PII_ALLOW_FILE=/etc/receiptdb/pii-allow.txt   # role addresses, product names: never counted
RECEIPTDB_PII_PROMOTE=EMAIL_ADDRESS                # every address found is a subject at once (default: proposed)
```

Or with nothing to install:

```bash
RECEIPTDB_SCAN=pii,heuristics
RECEIPTDB_PII_ENGINE=patterns                      # built in; RECEIPTDB_PII_ENTITIES unset is its four types
```

**What each engine finds.** The entity types are Presidio's names under either engine, so one entity list means the
same under both:

| Entity type | `presidio` | `patterns` |
|---|---|---|
| `EMAIL_ADDRESS`, `CREDIT_CARD`, `IBAN_CODE` | yes (checksums for cards and IBANs) | yes, by the same checksums |
| `PHONE_NUMBER` | yes, against each region's numbering plan | yes; a number written without `+` counts only with a context word ("phone", "call", "tel", "mobile"...) |
| `PERSON` | yes, with the model (default list) | no: names need a model, and an entity list naming `PERSON` stops the start |
| `LOCATION`, `IP_ADDRESS` and Presidio's other types | when the entity list names them | no, unless your deny file adds the type as a pattern |
| `US_SSN`, `US_ITIN` | opt-in: add to `RECEIPTDB_PII_ENTITIES` | opt-in: add to `RECEIPTDB_PII_ENTITIES` |
| `UK_NHS` | opt-in: add to `RECEIPTDB_PII_ENTITIES`; a bare number that passes the check digit counts | opt-in: add to `RECEIPTDB_PII_ENTITIES`; counts only with a context word ("NHS"), since about one ten-digit number in eleven passes the check digit |
| `UK_NINO` | opt-in: add to `RECEIPTDB_PII_ENTITIES`; the Helm chart's analyzer also needs `pii.analyzer.ukNino: true` | opt-in: add to `RECEIPTDB_PII_ENTITIES` |

`UK_NINO` is the UK National Insurance number: two letters, six digits and a suffix letter A to D (a suffix letter is
required); found by `patterns`, and by Presidio in the process, where ReceiptDB enables Presidio's recogniser when the
entity list names it; a Presidio service needs it enabled in its own registry. The Helm chart's analyzer has it with
`pii.analyzer.ukNino: true`; an analyzer you run yourself reads the registry file `RECOGNIZER_REGISTRY_CONF_FILE` names,
and the chart's `deploy/helm/receiptdb/files/presidio-recognizers.yaml` is a ready one for the image's pinned tag
(Presidio's default with `UkNinoRecognizer` on). Neither engine's default list has the
national identifiers: they are found only when the entity list names them, or your deny file names the type (a deny
file naming a type turns its recogniser on, under either engine); add those of the countries your records come from. Under `patterns`, `RECEIPTDB_PII_URL`,
`RECEIPTDB_PII_MODEL`, `RECEIPTDB_PII_DESTINATION` and `RECEIPTDB_PII_LANGUAGE` have no effect (`receipt config
check` warns when one is set): the patterns don't depend on the language, and the analysis never leaves the process,
so its destination for egress labels is `local`. Switching from Presidio to `patterns` stops finding names; each
verdict's `detail.engine` says which engine raised it.

**Where the findings live.** Beside the caller's labels, not among them: `records.detected` holds what was raised,
and a source's labels are its own tightened by it. So nothing that writes the caller's labels clears a detection: not
`receipt relabel` (which replaces `subjects`), not a connector's label map that stops setting `pii`, not a repeated
write with `pii: false`. Everything derived from the source carries it, as it carries any label. The `put_source`
event keeps the caller's `labels` and, beside them, `detected` (`pii`, the subjects as keyed hashes, which detector),
so the log tells a declaration from a detection.

**What is kept.** The detector's verdict is kept for every source it analysed, active ones too (`GET
/v1/records/{id}/verdicts`): outcome `raised` (it found personal data), `passed` or `skipped` (an exempt prefix, or
egress labels that keep the text from the service), the entity types found as categories, the highest score, a
reason that counts them ("personal data: 3 EMAIL_ADDRESS, 1 PERSON"), and in `detail` the engine, the counts and
highest score per type, the windows analysed and the candidates recorded and promoted. Never the matched text or where it was. A raise
doesn't stop the scanners after it. `receiptdb_pii_findings_total{entity_type}` and
`receiptdb_pii_candidates_total{status}` count what it found and proposed; `receiptdb_pii_candidates_proposed{tenant}`
and `receiptdb_pii_candidates_oldest_seconds{tenant}` are the backlog, the subjects proposed that nobody has promoted or
dismissed and the age of the oldest proposal (`GET /v1/status`, `queues.pii`): each is a person a DSR by that address
doesn't reach yet, so alert on the age where nothing promotes by rule.

**Candidates and promotion.** An email address found is a candidate (`subject_candidates`, in plaintext while the
record lives, as `records.subjects` is), `proposed` until a rule or a person decides. Names aren't candidates (two
people share one, and a name alone is nothing an erasure can act on), nor are numbers (a card or account number
mustn't sit in a table as a proposal nobody acted on); they raise `pii` and are counted. With
`RECEIPTDB_PII_PROMOTE=EMAIL_ADDRESS` every address found is a subject at once: in Enterprise the source is sealed
under each, a key per address, so a source with more than `RECEIPTDB_PII_PROMOTE_MAX` (20) gets none promoted (a
directory or a mailing-list archive). Without the rule, a person looks and promotes:

```bash
receipt pii candidates                                   # proposed subjects, with the records that carry each
receipt pii candidates --subject person:jane@example.com
receipt pii candidates --since 2026-10-06                # what it proposed this week
receipt pii promote person:jane@example.com --reason "DPO review 2026-10-09"     # every record that carries it
receipt pii promote person:jane@example.com --uri mail://inbox/123 --reason "..."
receipt pii dismiss mail://inbox/123 --subject person:support@example.com --reason "a role address"
receipt pii dismiss --subject person:support@example.com --everywhere --reason "a role address"   # wherever it was found
receipt pii dismiss --prefix https://wiki/products/ --label pii --reason "product names, not people"
```

`GET /v1/pii/candidates`, `POST /v1/pii/promote` and `POST /v1/pii/dismiss` do the same (admin scope); `--id` (`id`)
names one framework document ([above](#framework-documents)). A dismissal of a subject everywhere is asked for by name
(`--everywhere`, `everywhere: true`): a dismissal with no URI, `--id` or `--prefix` is refused. A promotion
adds the subject to the source's findings (never its own labels, which the writer's relabel replaces), relabels it
with everything derived from it (re-sealed in Enterprise), and lapses the approvals of answers built on it, as any
stricter relabel does; it says how many. A dismissal is the audited loosening: the subject or `pii` comes off the
source's findings, the labels fall back to what the writer declared (a declared `pii` or subject is never touched),
and a later analysis of the same content doesn't raise it again. A new version of the document is analysed afresh.
A promotion or a dismissal over many records (a subject on every ticket, a prefix) commits 500 records at a time, each
batch a `relabel` event, so it doesn't hold their locks for one long transaction; one stopped part-way is finished by
running it again (`already_promoted` counts the rest). Inside `receipt erase --subject S --promote-candidates` the
promotion is the erasure's own transaction, under its cascade ceiling (`RECEIPTDB_CASCADE_TIMEOUT`): for a subject on
hundreds of thousands of records, promote first (`--prefix` narrows it), then erase. To stop counting a term
everywhere, put it on the allow list, then clear what the detector raised before with `receipt pii scan --rescan`
(below). A subject a scanner names must be in the form erasure acts on (a kind, a colon and an identifier with no
whitespace, as `person:<address>`; not a `group:`): an HTTP or custom scanner's subject in another form is dropped with
a warning naming the scanner, counted in its verdict's `detail.subjects_dropped`, and `receipt pii promote` refuses one.

**Erasure.** `receipt erase --subject S` reaches the records whose subjects carry S: declared, inherited, or promoted.
A record where S is only a proposed candidate isn't reached; the certificate counts them (`candidates.records_not_reached`)
and the command says so. `receipt erase --subject S --promote-candidates` promotes S's candidates and erases in one
transaction, for the operator who looked first (`receipt pii candidates --subject S`). Either way the erasure deletes
the candidate rows of what it erased and keeps the others with S as its keyed hash (`candidates.hashed`), so no row
names S in plaintext and the gap can still be closed after a DSR platform's erasure: `receipt pii candidates --subject
S` lists those records, and `receipt pii promote S` then `receipt erase --subject S` reaches them. A DSR platform's request (`POST /v1/dsr/erasure`, the
OneTrust and Transcend targets) never promotes, and never answers 204 while a proposed candidate of the subject remains:
it erases what declares them and its message to the platform names the records not reached ("N records where a detector
found the subject were not reached"); `POST /v1/dsr/access` answers with `candidates_not_reached`; `receipt
verify-erasure` lists them under `outstanding` until they are promoted and erased, or dismissed. An access request
through OneTrust or Transcend exports the subject's records, not these: OneTrust's subtask comment names their count
("N records where a detector found the subject aren't in the export"), and both log it as a warning (Transcend's
upload has no message field).

**Content written before.** Turning the detector on labels what is written from then on. `receipt pii scan` analyses
the stored active sources it hasn't analysed, then the framework documents it hasn't, each from its active chunks
(`--prefix`, `--since`, `--limit`, `--dry-run` to count first), one transaction a record, resumable: it relabels each
one it raises on, which lapses the approvals of answers built on them, so run it deliberately. One a scanner holds is
left to the scanners' rescreen. It also catches up after an outage under `RECEIPTDB_PII_ON_ERROR=allow`: it selects
what a detector has no `raised` or `passed` on, which a kept `error` isn't, and runs the detectors that haven't (with
two in `RECEIPTDB_SCAN`, one that analysed a source while the other was down doesn't stand for both; a prefix a
detector exempts isn't selected for it). A run during an outage writes nothing
(the `error` count says how many it couldn't analyse), and a rescan (`receipt import --rescan`) during one leaves what
the detector said before. `--all-tenants` runs it in the default schema and every Enterprise tenant's (a tenant's
content needs it, or `--tenant`); the Helm chart has it as an optional Job (`pii.scanJob`), which passes it.

**After the lists change.** The allow and deny lists are read again when their files change (a ConfigMap or a secret
updated in place), from the next source on, with no restart; a file that no longer reads keeps the lists in force and
logs an `ERROR`. What the detector raised before stays until `receipt pii scan --rescan`, which analyses again the
records it raised on, under the lists and thresholds in force now: what it no longer finds comes off (`pii`, the
subjects its rule promoted, the candidates it proposed), one `relabel` event a record changed; what a person decided
stands (a promotion by hand, a dismissal). The promotion rule is among what it applies: a candidate
`RECEIPTDB_PII_PROMOTE` (or `RECEIPTDB_PII_PROMOTE_MAX`) no longer promotes goes back to proposed, one it now promotes
is promoted (`rule_changed` counts them). A record a detector couldn't analyse in the rescan is left as it was, counted
in `errors`, for the next one. So a role address on 50,000 sources is one allow-list line and one command.

A deny file's patterns are yours and run on every source under either engine: a nested quantifier in one (`(a+)+`)
can make each write slow. Its terms match whole words, case-insensitively, under both engines.

**Exemptions are the operator's.** `RECEIPTDB_PII_EXEMPT` names URI prefixes it skips, and `receipt ingest --pii off`
and `receipt-ee sync --pii off` skip it for one run. There is no field for a writer to opt a write out: the detector
exists for the writer who didn't declare.

**Failures** are the detector's own. Unreachable, a non-200, a timeout or a reply that doesn't parse is an `error`
verdict, and it never stops the scanners after it: the defences run and decide, and a source one of them flags is held
for the flag. When none flagged it, `RECEIPTDB_PII_ON_ERROR` decides:

- `quarantine` (the default) holds it, with every verdict ("pii could not analyse this source (…)"). The defences
  screened it, so `receipt release --outcome error` lets in nothing unscreened for injection; the next write of it,
  or a re-run of the import, analyses it and releases it.
- `allow` lets it in as declared with the detector's `error` kept, so `GET /v1/records/{id}/verdicts` shows the outage
  and `receipt pii scan` catches it up later. The writers' reports count these as `unanalysed` (`ingest`, `import`,
  `receipt-ee sync`, and `unanalysed: true` on a `POST /v1/sources` or `/v1/sources/batch` result).

Which to pick: a deployment with `allow_pii: false` policies or the promotion rule runs `quarantine`, because in the
window under `allow` a reader barred from personal data may be shown a document the detector would have labelled, and
an address the rule would have promoted isn't a subject yet, so an erasure in the window doesn't reach it
([compliance/erasure.md](../compliance/erasure.md#personal-data-the-detector-doesnt-find)). One that prefers to keep ingesting runs
`allow` and the scan Job after an outage.

The analyzer service doesn't gate the start. One that doesn't answer is a warning naming `RECEIPTDB_PII_URL`, and the
detector starts with its breaker open, so the first writes get the `error` at once rather than a timeout each; within a
minute a write asks the service again, and an answer closes the breaker. An entity type the service has no recogniser
for is an `ERROR` line naming `RECEIPTDB_PII_ENTITIES`, and every verdict an error saying so until the setting is
fixed. `receipt config check` refuses both, so check before deploying. A missing extra or model in the process, an
unknown entity type in the process, a threshold above 1 or an unreadable list stops the start. The chart's analyzer
Deployment has a readiness probe and rolls out with `maxUnavailable: 0`, so a rollout of one replica leaves no gap.

**Thresholds** were calibrated on a corpus of thirty short documents (`tests/fixtures/pii_corpus.json`) with Presidio
2.2.364 and `en_core_web_lg`: email addresses, card numbers and IBANs score 1.0; a phone number scores 0.4 without a
context word and 0.75 with one, so `PHONE_NUMBER=0.4` counts a bare number; every name scores 0.85, whatever it names.
So no threshold tells "Alice Jones" from a product called "Alexa" or a tool called "Jenkins": with `PERSON` in the
set, expect such words to raise `pii`, and list them in the allow file. The patterns engine's scores are chosen so
these defaults behave the same: email addresses, cards and IBANs 1.0, a phone number 0.75 with a context word among
the five words before it, 0.4 without one when it starts with `+`, and 0.3 (not counted) when it doesn't; `US_SSN` and
`US_ITIN` 0.6 formatted (`536-90-4399`) and 0.85 with a context word ("SSN", "ITIN"), so nine bare digits count only
with one; `UK_NINO` 0.6, 0.85 with "national insurance" or "NI number"; `UK_NHS` 0.4, 0.85 with "NHS". A policy with `allow_pii: false` hides what
the detector labels as it hides what writers do, so with `PERSON` in the set it hides most prose that names anyone;
remove `PERSON` to look for identifiers only.

**Cost.** A short document takes milliseconds in either mode; a long one more, and less through the service than in
the process. Text is analysed in overlapping
windows of 20,000 characters, every one of them: the cost is linear in the length. The service is sent at most four
windows a request (80,000 characters), the requests one after another, so a 200 KB document is three requests, each
under `RECEIPTDB_SCAN_TIMEOUT`, and a request that times out says the analyzer is unhealthy rather than that a
document is long. It runs before the write's transaction, as the scanners do; a bulk import of new documents pays it
per document, and a framework document once per write. Measure on your hardware before a large import.

**Running Presidio.** In the process: `pip install 'receiptdb[pii]'` and `python -m spacy download en_core_web_lg`
(about 600 MB with its dependencies; the stock images carry neither, so build on them: [Building on the
images](../ops/deploy.md#building-on-the-images), with `pip` added to that environment for the model's download). As a service: the Helm chart's
optional analyzer (`pii.analyzer.enabled`) runs `ghcr.io/data-privacy-stack/presidio-analyzer` at a pinned tag and
sets `RECEIPTDB_PII_URL`. The project moved to the Data Privacy Stack organisation: the `mcr.microsoft.com/presidio-*`
images are no longer updated, so don't use them. The analyzer service has no allow list of its own; ReceiptDB applies
yours to its results, and sends your deny list with each request.
