# Connector reference

For whoever operates the connectors and needs the details: what a SharePoint or Drive sync reads, the bounds on a
file's parse cost, and the status fields and metrics each connector reports.

## What a SharePoint or Drive sync reads

Text files (Markdown, plain text, HTML, JSON, CSV, XML, YAML) as they are, and **Word (`.docx`), PowerPoint (`.pptx`) and PDF** through
ReceiptDB's readers, as `receipt ingest` does (both images install them; a PDF's text layer only, no OCR); Drive's
Google Docs, Slides and Sheets are exported as text, and its uploaded Word, PowerPoint and PDF files are known by
their MIME type. **Excel isn't read** (no reader takes it), nor are images or other types: each full sync counts the
files its listing left out by type (`types_not_read` in `--json` and in `/v1/status`'s `last_full`, the last full
sync's report; the summary's "12 files of types not read: .xlsx 9, .png 3"; one log line); an incremental pass
counts none. A file over **`--max-bytes`** (25 MiB by default, from the listing's size, and on the read itself) isn't
read: it is skipped with a reason each sync and never retracted for it, and a permission change on it still
applies. A file no reader can open (an Office file **encrypted by a sensitivity label with protection**, or by IRM;
a PDF with a password; a damaged file) isn't read either: its permissions apply, the pass that reads it
counts it (`unreadable`, with the reader's reason; one log line), and it isn't read again until it changes (a new
one, with no stored version, or, in SharePoint, a moved one, at each full sync), so a library of protected files doesn't fail its passes.
A reader's package missing from a custom install fails the file with the line to install it (`pip install
'receiptdb[pdf]'`), skipped and retried. In Python, a connector reads text only unless given `extractors` (a suffix,
or a Drive MIME type, to a function from bytes to text); `receiptdb_ee.connectors.extract.by_suffix()` and `by_mime()`
are the CLI's: give them the connector's own byte bound (`by_suffix(max_bytes)`), which the unpacked bound multiplies;
without it, 25 MiB's.

## Parse bounds

A file's parse cost is bounded, not only its size: a small file can unpack to far more than it weighs (a 0.2 MB Word
file can hold two million empty paragraphs), so before a Word or PowerPoint file is
parsed its zip's directory and its XML's tags are counted (no parse), and a PDF is counted page by page as it is read.
One over a bound is counted in `unreadable` as above, the bound named ("too costly to read: XML tags (or more)
1,000,001, over the reader's limit of 1,000,000"), never truncated and never retracted for it:

| File | Bound | Limit |
|---|---|---|
| Word, PowerPoint | Unpacked size (pictures included) | Four times `--max-bytes` (100 MiB by default) |
| Word, PowerPoint | XML | 16 MiB |
| Word, PowerPoint | XML tags | 1,000,000 |
| Word, PowerPoint | Zip entries | 10,000 |
| PDF | Pages | 10,000 |
| PDF | Content on one page (its forms included) | 1 MiB |
| PDF | Content parsed across the file (each page's, its fonts' character maps, and a form's each time it is drawn) | 128 MiB |
| PDF | Streams decompressed to count them | 128 MiB |
| PDF | Content tokens (an operator and each of its operands, an array's elements each, with each font built and form drawn counted at its cost) | 20,000,000 |
| PDF | What its object streams decode to (counted before any is parsed) | `--max-bytes` (25 MiB by default) |
| PDF | Fonts built at once (a page's, and those of the chain of forms it draws that names the most: a form drawn is read inside its page, and a form inside a form) | 2,000 |
| Any | Text (each string a PDF shows counted before it is extracted, at the most its font's character maps make of it) | 16 million characters |

An Office file's XML parts are the ones its content types declare XML, whatever their names (`+xml`, `application/xml`
or `text/xml`), so an embedded font, OLE object or workbook counts in the unpacked size only; a zip with two entries of
one name is damaged. A 600-page PDF of word-by-word positioned text, as an OCR layer is, has about 4.5 million content
tokens, and a 733-page standard, NIST SP 800-53A, about 15 million. A font's map can take a byte to hundreds of
characters, and a CJK file's two-byte codes count as two.

**What a file at its bounds costs.** The bounds cap a parse's time and memory whatever a file claims
(`bench/parse_bounds.py` measures each shape at its bound): a PDF at its token or text bound costs the most, an Office
file much less, its pictures aside. One shape costs more: a PDF of objects packed in object streams, which pypdf
parses whole when it reads any object in one; its streams' decoded size is bounded at `--max-bytes`, so a small file
of that shape can cost as much as the largest the bound lets through. Tagged PDFs measured decode their object streams
to 0.45 to 3.75 times the file, so a dense one larger than about 7 MiB can need `--max-bytes` raised. Ordinary long
documents (a 733-page standard, thousands of plain pages) read well within the bounds.

A file refused for its unpacked size or its object streams is read again when it changes, not when `--max-bytes` is
raised; and a PDF's bounds are counted as it is read, so a new one over a bound, with no stored version, is parsed up
to the bound at each full sync.

## Status fields

`GET /v1/status` reports each connector under `queues.connectors.<connector>`, from `ee_sync_status` (counts and
reasons, never a document's URI; a reason's URLs are cut to their host):

| Field | What it says |
|---|---|
| `running` | Whether one is running (a session holds its lock) |
| `outcome`, `last` | The last outcome and its counts |
| `interval_seconds` | The interval |
| `started_at`, `finished_at` | When the last sync started, and when it finished (`null` until it does) |
| `engine_readers` | Whether the connector takes its documents' readers from an authorization engine ([A document's readers from the engine](../engine-readers.md)) |
| `succeeded_at` | When a sync last succeeded |
| `caught_up_at` | When the connector's copy was last known current: a pass that ended `ok` or `partial`, or a full sync's interleaved pass that read the feed to its end, held while retractions are parked or the last full sync didn't complete |
| `success_age_seconds`, `intervals_since_success` | How long since then, in seconds and in intervals: the alert's and a `behind` recheck's clock |
| `mode` | For a connector with a change feed: the last pass's mode |
| `last_full`, `last_full_at` | For a change feed: the last full sync's report and time |
| `full_every_seconds`, `full_sync_age_seconds` | For a change feed: how often a full sync runs (`--full-every`), and how long since the last one |
| `cursor_age_seconds` | For a change feed: the cursor's age |
| `lapses` | For a change feed: the cursor's lapses |
| `dirty_items`, `dirty_oldest_seconds` | For a change feed: the marked items still to apply |
| `parked_items` | For a change feed: those of them parked over the retraction limit |
| `site_groups` | For a SharePoint connector that reads its site groups: how many it holds, and the oldest row's `read_at` (a read that keeps failing shows here and in the pass's `site_groups_failed`) |

## Metrics

`/metrics` has these, by tenant and connector; the alerts on them are in [Running syncs safely](operations.md) and the
chart's full list in [ops/monitoring.md](../../ops/monitoring.md#monitoring-and-safe-defaults):

| Metric | For |
|---|---|
| `receiptdb_connector_success_age_seconds` | Every connector |
| `receiptdb_connector_interval_seconds` | Every connector |
| `receiptdb_connector_last_sync_ok` | Every connector: 1 only for `ok` |
| `receiptdb_connector_last_sync_items{kind}` | Every connector: added, updated, permissions_changed, retracted, refused, errors (`kind="errors"` counts a sync's failed documents) |
| `receiptdb_connector_cursor_age_seconds`, `_cursor_lapses`, `_dirty_items`, `_parked_items`, `_dirty_oldest_seconds`, `_full_every_seconds`, `_full_sync_age_seconds` | A change feed |
| `receiptdb_connector_feed_messages{kind}` (received, unnamed), `_feed_capped`, `_feed_missed` | An object store's queue ([Object storage](object-storage.md)) |
