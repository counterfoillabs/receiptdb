# Data-subject requests

For anyone connecting a DSR platform (Transcend, OneTrust, Ketch or your own workflow) to ReceiptDB: the erasure and
access routes it calls, what each answers, and what happens to a request whose records are held.

ReceiptDB is an erasure and access target for a DSR platform (Transcend, OneTrust, Ketch, or your own workflow). The
contract is published as an OpenAPI document, [`dsr-openapi.json`](../dsr-openapi.json): two routes, each needing the
`admin` scope, each answering 204 when nothing names the subject (never stored, or erased already), so a platform's
retry is harmless. A third, `GET /v1/dsr/pending` (`audit` scope, or `receipt dsr pending`), lists the requests whose
erasure a legal hold or a retention requirement deferred.

- `POST /v1/dsr/erasure` with `{"subject": "person:alice@example.com", "reason": "data subject request",
  "request_id": "<the platform's request ID>"}` erases everything about the subject and everything derived from it,
  as `/v1/erase` does, and answers with the certificate in both forms; the request ID is in both (`scope.dsr_request`).
  Records a legal hold or a retention requirement keeps are listed in `held`, and the request waits until they are
  erased ([below](#a-request-whose-records-are-held)). Asked again while everything that names the subject is held,
  it answers 202 with what keeps the records (`records`, `holds`, `retention`, `due`) and writes no certificate or
  event. A subject's key is destroyed with Enterprise crypto-shredding, once nothing about them is held.
- `POST /v1/dsr/access` with `{"subject": …}` answers with what the ledger holds about the subject, oldest first, up
  to 1,000 records a page (`limit`, then `after` = `next`): each record's content, kind, status, dates, labels and
  sources, in the subject's form: another subject's identifier, a URI whose source names someone else (its keyed
  hash instead), readers, the asker of an answer someone else asked, an approval (the approver and the reviewer's note), another user's memory `user_id` and the URI and namespace of a LangGraph item whose URI is hashed are left out. The `meta` keys a writer sets are returned as stored: what a writer puts there (an import's metadata, a connector's) is the subject's to read. A record whose sealed content can't be opened now (Enterprise crypto-shredding with a key store restored to an earlier point than the ledger) is still listed, its `content` empty and `unavailable` saying why: restore the right key store and ask again for the content.

The subject is the identifier your records carry in `subjects` (and an answer's asker, `user:<asked_by>`). An email
form (`person:<email>` or `user:<email>`: an `@` in the identifier) is stored lowercased and compared lowercased, at
the DSR routes, `/v1/erase`, holds and both platforms' templates, so a request spelt as the platform's system of
record spells the address reaches records a writer spelt otherwise. Every other form is compared exactly
(`person:A-17` isn't `person:a-17`): choose the platform's subject template with that in mind. Both run in the
caller's schema: a tenant's admin key reaches its tenant only. Two erasures of one subject at once (a platform's
retry, two replicas) give one certificate: the second answers 204 (or 202) as a retry would. An access `after` that
names no record about the subject (an erasure since the last page, or a mangled cursor) is a 400, never an empty last
page.

**Enterprise tenants.** OneTrust and Transcend, below, reach every ledger: the default schema and each tenant's, in
name order, each in a transaction of its own (a Transcend data silo can name one tenant instead). A request is
reported done only when it is done in every one: a tenant whose part fails (a lost connection, a cascade timeout)
leaves the request open, with the other ledgers' parts done and committed. OneTrust is told at once what those did
(the access export, their certificates, and which ledger isn't done), the subtask left open; the next poll finishes
it and cites the earlier erasures. Transcend's webhook answers 500 (400, in the ledger's own words, when the ledger
refused it: a tenant without the master key), records the part as owed so no completion is reported meanwhile, and
its retry finishes it, Sombra's message citing the earlier erase events. Each ledger that erased something adds its own
certificate, and the platform's message names each by its ledger ("tenant acme: erasure certificate …"). A record
from a tenant's ledger in an access export carries `tenant`. A platform of your own reaches a tenant through
`/v1/dsr/*` with that tenant's admin key.

**Transcend.** Set `RECEIPTDB_TRANSCEND_SOMBRA_URL` (your Sombra gateway) and `RECEIPTDB_TRANSCEND_API_KEY` (the
data silo's API key), and in Transcend add a server-webhook data silo whose URL is `https://<receiptdb>/v1/dsr/transcend`,
with a datapoint named `records` and the access and erasure actions. The webhook needs no ReceiptDB key: its
`x-sombra-token` is verified with ES384 against Sombra's signing key (fetched from Sombra once, again when a token
doesn't verify, at most once a minute, or pinned with `RECEIPTDB_TRANSCEND_PUBLIC_KEY`), its `scope` must be
`coreIdentifier`, and its `value` must be the core identifier the job is about (the body's must agree): a token is
good for one subject. The job's type isn't under Sombra's signature, so a token must carry an expiry (`exp`, no more
than 24 hours away), and it is bound to the type of the first job it came with until then, in the default schema, so
every replica agrees: a captured access webhook sent again as an erasure answers 401 and erases nothing, while the
same job sent again (Transcend's retry) is answered as before. Transcend's core identifier becomes the subject through `RECEIPTDB_TRANSCEND_SUBJECT` (default
`person:{value}`).

| Transcend sends | ReceiptDB does | Answers |
|---|---|---|
| `ERASURE` | erases the subject, then `PUT /v1/data-silo` to Sombra with the job's nonce, the message naming the certificate's digest | 200 with the certificate |
| `ERASURE`, records held | erases the rest; Sombra is told nothing until the held records are erased ([below](#a-request-whose-records-are-held)) | 200 with the certificate, or what keeps the records |
| `ACCESS` | `POST /v1/data-silo` with one profile, the `records` datapoint the subject's records as above; an upload that would pass Sombra's 50 MB limit stops under it, oldest records first, with `status: ACTION_REQUIRED` (the rest is at `POST /v1/dsr/access`) | 200 |
| either, for a subject nothing names | nothing (Transcend marks the silo skipped) | 204 |
| `isTest: true` with `ERASURE` | a dry run: nothing is erased, the certificate says `committed: false` | 200 |
| any other type (opt-outs, rectification…) | nothing | 204 |
| a token that doesn't verify, has no expiry or came first with another type, an unknown type | nothing (an `access_denied` event) | 401 |

The result is sent to Sombra after the erasure commits. If Sombra can't take it now (unreachable, a 429, a 5xx), the
answer is 502 and Transcend sends the webhook again (up to five times, once an hour): an erasure then finds nothing
left and answers 204, an access request is answered again. If Sombra refuses it for good (a 400, a 401 for the API
key, a 413), the answer is 500 and the server's error log names the request and the erasure certificate's digest or
the record count, for the operator to finish the request in Transcend by hand; a 409 means the request is closed in
Transcend, and nothing is reported. The events are by `service:transcend`. With Enterprise tenants the webhook reaches
every ledger and answers `{"ledgers": [{"tenant": …, …the certificate}]}` (the default schema's `tenant` is null);
a silo whose URL is `https://<receiptdb>/v1/dsr/transcend?tenant=<name>` reaches that tenant only (one silo per
tenant; a deferred erasure's completion is reported to the silo that sent it), and a name no tenant has is a 404, with
an error in the log. The tenant name in the URL isn't covered by Sombra's signature: keep the silos' URLs as private
as their API keys. With a silo for every tenant, set `RECEIPTDB_TRANSCEND_REQUIRE_TENANT=on`: the URL without
`?tenant=` then answers 400 (an error in the log and an `access_denied` event, nothing erased), so a webhook captured
from one tenant's silo and replayed there can't reach every ledger. The default schema then takes no Transcend request;
without Enterprise none is taken, and `receipt config check` warns.

**OneTrust.** OneTrust doesn't call a data system with a signed webhook; ReceiptDB polls its DSR API instead. In
OneTrust, create an OAuth client (client credentials) with the `DSAR_WRITE` and `ATTACHMENT` scopes, and add a subtask named
`ReceiptDB` (or `RECEIPTDB_ONETRUST_SUBTASK`) to the stages of your request workflows where ReceiptDB's part is due.
Set `RECEIPTDB_ONETRUST_URL` (your OneTrust host), `_CLIENT_ID`, `_CLIENT_SECRET`, and the names of your request types
that ReceiptDB acts on: `RECEIPTDB_ONETRUST_ERASURE_TYPES` and `_ACCESS_TYPES`, comma-separated (OneTrust's request
types are your organisation's own names). Every `RECEIPTDB_ONETRUST_POLL_SECONDS` (300) one replica asks OneTrust for
the open subtasks with that name, reads each one's request, and identifies the data subject by the request's email
through `RECEIPTDB_ONETRUST_SUBJECT` (default `person:{value}`).

| The request's types | ReceiptDB does | The subtask |
|---|---|---|
| an erasure type | erases the subject (the request's reference ID in the certificate's `dsr_request`) and attaches the certificate, both forms, as `receiptdb-erasure-certificate-<ref>.txt` | completed, the comment naming the certificate's digest and what was erased |
| an erasure type, records held | the same | left open, the comment naming what keeps the records; completed once they are erased ([below](#a-request-whose-records-are-held)) |
| an access type | attaches the subject's records, in the form `POST /v1/dsr/access` gives them, as `receiptdb-access-<ref>-<n>.txt` (JSON, split under OneTrust's 64 MB file limit) | completed, the comment saying how many records |
| both | the export first, then the erasure | completed, with both |
| either, for a subject nothing names | nothing | completed, the comment saying so |
| a test request with an erasure type | a dry run: the certificate says `committed: false` | completed |
| none of the configured types, or no email | nothing | marked `FAILED`, the comment saying why |

A request whose types aren't configured is marked `FAILED`, never completed: a wrong mapping must not report a deletion
as done. The attachments are linked to the request as DSAR files and are internal: your privacy team decides what
reaches the subject. The files are JSON in `.txt` files, since OneTrust's Documents API lists no JSON type. If OneTrust
can't be reached (a 429 or a 5xx too) the pass stops and the next one tries again; an erasure whose report failed that
way is reported by the next pass with the same certificate, and after a restart the comment cites the erase event in
the audit log instead (`receipt events`, its `dsr_request`). If OneTrust refuses a call for good (a 4xx), the subtask
stays open and the error log names the request (and, for an erasure, the certificate's digest) for the operator to
finish it in OneTrust. The events are by `service:onetrust`. With Enterprise tenants a request reaches every ledger
([above](#data-subject-requests)): one certificate file per ledger that erased something
(`receiptdb-erasure-certificate-<ref>-<tenant>.txt` for a tenant's).

**Watching the poller.** The replica that runs a poll records it in the default schema, so `GET /v1/status` (to the
deployment's callers) gives the same `onetrust` entry from every replica: `last_pass_at`, `outcome` (`ok`;
`partial`, a subtask not done, the error log naming its request; `unavailable`, OneTrust unreachable or answering a
429 or a 5xx; `refused`, OneTrust refused ReceiptDB's client: a rotated secret, or the client lost a scope), `error`,
`last` (the subtasks completed, deferred, failed, rejected and errored), `last_success_at` and `success_age_seconds`,
and whether this replica's poller thread runs. A refusal is logged as an error on every poll until the credentials are
fixed. `receiptdb_onetrust_success_age_seconds` counts from the last successful poll (from the poller's first start
until there is one), so the chart's alert (`prometheusRule.onetrustMissedIntervals`) also fires when no replica gets
the poller's lock.

### A request whose records are held

A legal hold or a retention requirement (an SEC 17a-4 period, say) keeps records an erasure reaches: they leave
retrieval (status `held`) but stay in the database until the hold is released, or the requirement's period ends or it
is retired, and `receipt retention` runs ([deferred erasures need `receipt retention` to run](../ops/backup-restore.md#deferred-erasures-need-receipt-retention-to-run)). Until then the
platform isn't told the request is done:

| Stage | OneTrust's subtask | Transcend's silo | `receipt dsr pending` |
|---|---|---|---|
| the erasure: what nothing keeps is erased, the rest held | left open (`markAsComplete: false`), the certificate attached, the comment naming the holds by ID and the requirements with their authority and date | unresolved: the webhook answers 200 and nothing goes to Sombra | the request, its subject's hash, the held records' count, the holds and requirements, `due`, and `owed` (a completion of theirs still to run because another erasure erased their record first: the next `receipt retention` run destroys the key) |
| later polls, or the platform's retries | nothing: no certificate, no event, no call to the subtask | a resend answers 200 and writes nothing; its nonce is kept | as above |
| the hold released, or the requirement's period over and `receipt retention` run | completed by the next poll, the comment naming the certificate(s) that completed the erasure (their `dsr_request` is the request's) and the audit events | resolved within a minute by the server (`PUT /v1/data-silo` with the latest job's nonce), the message naming the same certificates | gone; `--all` shows it completed, and whether the platform was told |

A request's subject is kept in plaintext while it waits (as an active hold's is), and only its keyed hash once nothing
about them is held; `receipt verify-erasure` reports the waiting request as kept, not as a leftover. A record held for
an erasure by URI that a subject's erasure reaches again is completed as that subject's erasure, so their request and
their key go with it. If Sombra can't be reached when the erasure completes, the server tries again each minute; a
refusal for good (a 4xx), or a request closed in Transcend, is logged with what to finish by hand and not tried again.
