"""OneTrust's data-subject requests through ReceiptDB's DSR target (roadmap M3-24).

OneTrust sends no signed webhook to a data system as Transcend does: its documented integration API is pull-shaped.
So the server polls. Every `RECEIPTDB_ONETRUST_POLL_SECONDS` one replica (an advisory lock) asks OneTrust for the open
subtasks named `RECEIPTDB_ONETRUST_SUBTASK` (a subtask the privacy team adds to its request workflows), reads each
one's request, and acts on the request's types as `RECEIPTDB_ONETRUST_ERASURE_TYPES` and `_ACCESS_TYPES` name them
(OneTrust's request types are each organisation's own names): the access export first, then the erasure, through the
same handlers as `POST /v1/dsr/access` and `/v1/dsr/erasure`, in every ledger: the default schema and each Enterprise
tenant's (M4-11, AY-5), each in a transaction of its own. The result is uploaded as DSAR attachments (each ledger's
erasure certificate, the subject's records) and the subtask completed with a comment naming the certificates'
digests; one ledger whose part fails leaves the subtask open, never completed. A request whose types this deployment
doesn't map is marked FAILED, never completed: a misconfigured mapping must not report a deletion as done. What each
pass did is recorded (`Poller.observe`) for `/v1/status` and the metrics (AY-6).

OneTrust's contract, from its OpenAPI documents on developer.onetrust.com (read 2026-10-04: "Privacy Automation - Data
Subject Request (DSR) Automation" and "Platform - Documents"):

- OAuth 2.0 client credentials at `POST /api/access/v1/oauth/token`, scopes `DSAR_WRITE` and `ATTACHMENT` (the
  document lists `DSAR_READ` or `DSAR_WRITE` for the v3 subtask list, `DSAR` or `DSAR_WRITE` for the request, the
  completion and the status, `ATTACHMENT` for the upload: `DSAR_WRITE` is the one scope on every DSR call);
- `POST /api/datasubject/v3/subtasks` lists subtasks by criteria (500 a page; `GET /api/datasubject/v2/subtasks` is
  deprecated since 2026-01-01);
- `GET /api/datasubject/v2/requestqueues/{requestQueueRefId}/language/{language}` is the request: its `email`, its
  `requestTypes`, its `requestQueueId`;
- `POST /api/document/v2/attachments` takes a file of up to 64 MB (multipart: `file` and `attachment`, a JSON object
  with `FileName`, `Type` 30 for DSAR, `RefIds` the request's ID) and answers with its `Id`;
- `PUT /api/datasubject/v2/subtasks/{subtaskID}/complete` with `comment`, `markAsComplete` and `attachments`
  (`fileId`, `fileName`); `PUT /api/datasubject/v2/subtasks/{subtaskId}/status` with `FAILED` and a comment;
- 429 carries `Retry-After`.
"""

import json
import logging
import threading
import time
from dataclasses import dataclass, field
from urllib.parse import quote, urlsplit

from . import config, pooling
from .dsr import (completion_message, deferral_message, ledger_name, ledgers_message, merge_requests, not_done,
                  refusal, subject_of, unconfirmed_message)
from .ledger import REQUEST_ID, plural

log = logging.getLogger("receiptdb.onetrust")

HTTP_TIMEOUT = 30.0
TOKEN_PATH = "/api/access/v1/oauth/token"
SUBTASKS_PATH = "/api/datasubject/v3/subtasks"
REQUEST_PATH = "/api/datasubject/v2/requestqueues/{ref}/language/en-us"
ATTACHMENTS_PATH = "/api/document/v2/attachments"
COMPLETE_PATH = "/api/datasubject/v2/subtasks/{id}/complete"
STATUS_PATH = "/api/datasubject/v2/subtasks/{id}/status"
PAGE_SIZE = 500  # the largest page OneTrust serves
# The subtask statuses still waiting for this target, as the criteria ask for them (the list answers in capitals).
WAITING = ["Open", "Assigned", "Unassigned", "In Progress"]
DONE = ("COMPLETED", "FAILED", "REJECTED", "DELETED")
ATTACHMENT_TYPE = 30  # DSAR, in the Documents API's content types
# OneTrust takes a file of up to 64 MB: an access export is split into files under it.
FILE_LIMIT = 60_000_000
# The file type: the Documents API lists pdf, doc, docx, txt, png, jpg, jpeg and csv, not json, so the JSON goes in
# a .txt file rather than risk a refusal OneTrust would repeat on every poll.
FILE_SUFFIX = ".txt"
LOCK = "receiptdb:onetrust"
# The default schema's `settings` row where the replica holding the lock records each pass (AY-6).
STATE_KEY = "onetrust_poller"


class Unavailable(Exception):
    """OneTrust couldn't be reached, or answered as an outage would (a 429, a 5xx): the pass stops, the next tries."""


class Rejected(Exception):
    """OneTrust refused a call for good (a 4xx other than 429): logged as an error with what the operator needs."""


class Refused(Rejected):
    """OneTrust refused ReceiptDB's client: its credentials (a rotated secret) or its scopes. Nothing can be done until
    the operator fixes them, so the pass stops and says so (AY-6)."""


class LedgerFailed(Exception):
    """A ledger's part of a request failed (a cascade timeout, a lost connection, a tenant that can't be reached): the
    other ledgers' parts are done and committed, and the subtask stays open for the next pass."""


def config_errors(v: dict) -> list[str]:
    """What `receipt config check` says about the OneTrust settings (`v`: the parsed environment)."""
    errors = []
    url = v.get("RECEIPTDB_ONETRUST_URL")
    if url:
        u = urlsplit(url)
        if u.scheme not in ("http", "https") or not u.hostname:
            errors.append(f"RECEIPTDB_ONETRUST_URL: http:// or https:// and a host, not {url!r}")
        if not v.get("RECEIPTDB_ONETRUST_CLIENT_ID") or not v.get("RECEIPTDB_ONETRUST_CLIENT_SECRET"):
            errors.append("RECEIPTDB_ONETRUST_URL needs RECEIPTDB_ONETRUST_CLIENT_ID and _CLIENT_SECRET: an OAuth "
                          "client with the DSAR_WRITE and ATTACHMENT scopes")
        if not (v.get("RECEIPTDB_ONETRUST_ERASURE_TYPES") or v.get("RECEIPTDB_ONETRUST_ACCESS_TYPES")):
            errors.append("RECEIPTDB_ONETRUST_URL needs RECEIPTDB_ONETRUST_ERASURE_TYPES or _ACCESS_TYPES: the names "
                          "of your OneTrust request types that ReceiptDB acts on, comma-separated")
    template = v.get("RECEIPTDB_ONETRUST_SUBJECT")
    if template is not None and template.count("{value}") != 1:
        errors.append("RECEIPTDB_ONETRUST_SUBJECT: a template with {value} once, e.g. person:{value}")
    return errors


def _names(value: str | None) -> frozenset[str]:
    """A comma-separated list of request-type names, compared without case or surrounding spaces."""
    return frozenset(n.strip().casefold() for n in (value or "").split(",") if n.strip())


@dataclass
class Task:
    """An open subtask, once its request has been read: what to do, about whom, or why it can't be done."""
    subtask_id: str
    ref: str  # the request's reference ID (10 characters), kept in the certificate as `dsr_request`
    request_id: str  # the request's UUID, which attachments are linked to
    identifier: str | None = None  # the data subject's email
    access: bool = False
    erasure: bool = False
    test: bool = False
    refusal: str | None = None  # set when the subtask is to be marked FAILED instead


@dataclass
class Outcome:
    """What a pass did, for the log and the tests."""
    completed: list[str] = field(default_factory=list)
    deferred: list[str] = field(default_factory=list)  # left open: records are held (M3-34)
    failed: list[str] = field(default_factory=list)
    rejected: list[str] = field(default_factory=list)
    errored: list[str] = field(default_factory=list)  # the ledger's side failed (a cascade timeout): tried next pass
    unavailable: str | None = None
    refused: str | None = None  # OneTrust refused the client's credentials or scopes: nothing is done until fixed

    @property
    def ok(self) -> bool:
        """Whether the pass listed the subtasks and handled every one: a pass that did is a success (AY-6)."""
        return not (self.unavailable or self.refused or self.rejected or self.errored)


class OneTrust:
    """OneTrust's DSR Automation and Documents APIs, for one deployment (every ledger it holds)."""

    def __init__(self, url: str, client_id: str, client_secret: str, *, subtask: str = "ReceiptDB",
                 erasure_types: str | None = None, access_types: str | None = None,
                 subject: str = "person:{value}", client=None):
        self.url = url.rstrip("/")
        self.client_id, self.client_secret = client_id, client_secret
        self.subtask = subtask
        self.erasure_types, self.access_types = _names(erasure_types), _names(access_types)
        self.subject_template = subject
        self._client = client
        self._token: str | None = None
        self._expires = 0.0  # monotonic

    @classmethod
    def from_env(cls) -> "OneTrust | None":
        names = ("RECEIPTDB_ONETRUST_URL", "RECEIPTDB_ONETRUST_CLIENT_ID", "RECEIPTDB_ONETRUST_CLIENT_SECRET",
                 "RECEIPTDB_ONETRUST_ERASURE_TYPES", "RECEIPTDB_ONETRUST_ACCESS_TYPES", "RECEIPTDB_ONETRUST_SUBJECT")
        v = {n: config.get(n) for n in names}
        if not v["RECEIPTDB_ONETRUST_URL"]:
            return None
        errors = config_errors(v)
        if errors:
            raise ValueError("; ".join(errors))
        return cls(v["RECEIPTDB_ONETRUST_URL"], v["RECEIPTDB_ONETRUST_CLIENT_ID"],
                   v["RECEIPTDB_ONETRUST_CLIENT_SECRET"], subtask=config.get("RECEIPTDB_ONETRUST_SUBTASK"),
                   erasure_types=v["RECEIPTDB_ONETRUST_ERASURE_TYPES"],
                   access_types=v["RECEIPTDB_ONETRUST_ACCESS_TYPES"], subject=v["RECEIPTDB_ONETRUST_SUBJECT"])

    def subject(self, task: Task) -> str:
        return subject_of(self.subject_template, task.identifier)

    # ------------------------------------------------------------------ HTTP

    def _http(self):
        if self._client is None:
            import httpx
            self._client = httpx.Client(timeout=HTTP_TIMEOUT, follow_redirects=False)
        return self._client

    def _bearer(self, renew: bool = False) -> str:
        """An access token from the client credentials, kept until a minute before it expires."""
        if renew or self._token is None or time.monotonic() >= self._expires:
            try:
                from .outbound import call  # GB-16
                r = call(self._http(), "POST", self.url + TOKEN_PATH, data={
                    "grant_type": "client_credentials", "client_id": self.client_id,
                    "client_secret": self.client_secret})
            except Exception as e:  # httpx's errors: unreachable, timed out
                raise Unavailable(f"OneTrust's token endpoint: {type(e).__name__}") from e
            if r.status_code != 200:
                _raise(r, "POST", TOKEN_PATH, refused=r.status_code in (400, 401, 403))
            try:
                body = r.json()
                token, ttl = body["access_token"], float(body.get("expires_in") or 3600)
            except (ValueError, KeyError, TypeError) as e:
                raise Unavailable(f"OneTrust's token endpoint: not a token ({type(e).__name__})") from None
            self._token, self._expires = token, time.monotonic() + max(ttl - 60, 0)
        return self._token

    def _call(self, method: str, path: str, **kw):
        """One API call with the bearer token; a 401 has the token renewed once (revoked, or a clock apart)."""
        for renew in (False, True):
            headers = {"authorization": f"Bearer {self._bearer(renew)}", "accept": "application/json"}
            try:
                from .outbound import JSON_CAP, call  # a page of requests: JSON, capped (GB-16)
                r = call(self._http(), method, self.url + path, cap=JSON_CAP, headers=headers, **kw)
            except Exception as e:
                raise Unavailable(f"OneTrust: {type(e).__name__}") from e
            if r.status_code != 401:
                break
        if r.status_code >= 300:
            _raise(r, method, path, refused=r.status_code in (401, 403))  # a fresh token refused: the client's scopes
        return r

    # ------------------------------------------------------------------ reading

    def open_subtasks(self) -> list[dict]:
        """The open subtasks named for this target, on open requests, oldest first. The criteria can't name a manual
        subtask, so the name is matched here, exactly."""
        found, page = [], 0
        while True:
            r = self._call("POST", f"{SUBTASKS_PATH}?page={page}&size={PAGE_SIZE}&sort=subtaskDateCreated,asc",
                           json={"SubtaskStatus": WAITING, "OpenRequests": True})
            rows = r.json()
            rows = rows if isinstance(rows, list) else (rows.get("content") or [])  # a page object, if one comes
            found += [s for s in rows if isinstance(s, dict) and s.get("subTaskName") == self.subtask
                      and str(s.get("subTaskStatus") or "").upper() not in DONE]
            if len(rows) < PAGE_SIZE:
                return found
            page += 1

    def task(self, subtask: dict) -> Task:
        """The subtask's request, read and decided: what to do about whom, or why it can't be done."""
        ref = str(subtask.get("requestQueueRefId") or "")
        t = Task(subtask_id=str(subtask["subTaskId"]), ref=ref, request_id=str(subtask.get("requestQueueId") or ""))
        if not REQUEST_ID.match(ref):
            t.refusal = f"the request's reference ID {ref[:40]!r} isn't one ReceiptDB can keep"
            return t
        req = self._call("GET", REQUEST_PATH.format(ref=quote(ref, safe=""))).json()
        t.request_id = str(req.get("requestQueueId") or t.request_id)
        types = [str(x) for x in (req.get("requestTypes") or subtask.get("requestTypes") or [])]
        names = {x.strip().casefold() for x in types}
        t.erasure, t.access = bool(names & self.erasure_types), bool(names & self.access_types)
        deadline = req.get("legalDeadLineInfo") if isinstance(req.get("legalDeadLineInfo"), dict) else {}
        t.test = req.get("testRequest") is True or deadline.get("testRequest") is True
        email = req.get("email")
        t.identifier = email.strip() if isinstance(email, str) and email.strip() else None
        if not (t.erasure or t.access):
            t.refusal = (f"ReceiptDB acts on the request types {_listed(self.erasure_types, 'erasure')}"
                         f"{_listed(self.access_types, 'access')}; this request's are {', '.join(types) or 'none'} "
                         "(RECEIPTDB_ONETRUST_ERASURE_TYPES, RECEIPTDB_ONETRUST_ACCESS_TYPES)")
        elif t.identifier is None:
            t.refusal = "the request has no email, which ReceiptDB identifies the data subject by"
        return t

    # ------------------------------------------------------------------ writing

    def upload(self, task: Task, file_name: str, content: bytes, comment: str) -> dict:
        """A file attached to the request (internal: the privacy team decides what reaches the subject); the
        subtask's completion names it."""
        meta = {"FileName": file_name, "Name": file_name, "Type": ATTACHMENT_TYPE, "IsInternal": True,
                "Comments": comment, **({"RefIds": [task.request_id]} if task.request_id else {})}
        r = self._call("POST", ATTACHMENTS_PATH, files={
            "file": (file_name, content, "application/octet-stream"),
            "attachment": (None, json.dumps(meta), "application/json")})
        try:
            file_id = r.json()["Id"]
        except (ValueError, KeyError, TypeError):
            raise Unavailable("OneTrust's attachment upload answered without an Id") from None
        return {"fileId": file_id, "fileName": file_name}

    def complete(self, task: Task, comment: str, attachments: list[dict], done: bool = True) -> None:
        """The subtask's comment and attachments; completed unless `done` is false (records are held, M3-34)."""
        self._call("PUT", COMPLETE_PATH.format(id=quote(task.subtask_id, safe="")),
                   json={"comment": comment, "markAsComplete": done, "attachments": attachments})

    def fail(self, task: Task, comment: str) -> None:
        self._call("PUT", STATUS_PATH.format(id=quote(task.subtask_id, safe="")),
                   json={"status": "FAILED", "comment": comment})


def _listed(names: frozenset[str], what: str) -> str:
    return f"{', '.join(sorted(names))} ({what}) " if names else ""


def _raise(r, method: str, path: str, refused: bool = False):
    what = f"OneTrust answered {r.status_code} to {method} {path.split('?')[0]}: {r.text[:200]}"
    if refused:
        raise Refused(f"{what} (check RECEIPTDB_ONETRUST_CLIENT_ID and _CLIENT_SECRET, and that the client has the "
                      "DSAR_WRITE and ATTACHMENT scopes)")
    if 400 <= r.status_code < 500 and r.status_code != 429:
        raise Rejected(what)
    raise Unavailable(what)


def record(conn, out: "Outcome | None", seconds: float = 0.0) -> None:
    """Record a pass (`out`) in the default schema's `settings` (`conn` in it, dict rows), so every replica's
    `/v1/status` and `/metrics` say the same (AY-6): when it ran, how it ended, how many subtasks each way, and when a
    pass last succeeded (listed the subtasks and handled every one). `out` None notes only when the poller started,
    once: until a pass succeeds, the success age counts from then, so a lock no replica gets still raises the alert."""
    now = conn.execute("SELECT now() AS t").fetchone()["t"].isoformat()
    if out is None:
        conn.execute("INSERT INTO settings (key, value) VALUES (%s, %s) ON CONFLICT (key) DO NOTHING",
                     (STATE_KEY, json.dumps({"since": now})))
        return
    row = conn.execute("SELECT value FROM settings WHERE key = %s FOR UPDATE", (STATE_KEY,)).fetchone()
    st = json.loads(row["value"]) if row else {"since": now}
    not_done = len(out.rejected) + len(out.errored)
    st.update(last_pass_at=now, seconds=round(seconds, 3),
              outcome=("refused" if out.refused else "unavailable" if out.unavailable else "partial" if not_done
                       else "ok"),
              error=out.refused or out.unavailable or (
                  f"{plural(not_done, 'subtask')} not done (the server's log says why); tried again next "
                  "poll" if not_done else None),
              last={k: len(getattr(out, k)) for k in ("completed", "deferred", "failed", "rejected", "errored")})
    if out.ok:
        st["last_success_at"] = now
    conn.execute("INSERT INTO settings (key, value) VALUES (%s, %s) ON CONFLICT (key) DO UPDATE SET value = "
                 "EXCLUDED.value", (STATE_KEY, json.dumps(st)))


def status(conn, interval: float) -> dict:
    """The poller as `/v1/status` gives it (`conn` in the default schema, dict rows): the last pass recorded by any
    replica (`last_pass_at`, `outcome`: ok, partial, unavailable or refused, its `error`, `last`: the subtasks
    completed, deferred, failed, rejected and errored), and how long since a pass last succeeded
    (`success_age_seconds`, counted from when the poller first started until one has; None before it has)."""
    row = conn.execute("SELECT value FROM settings WHERE key = %s", (STATE_KEY,)).fetchone()
    st = json.loads(row["value"]) if row else {}
    since = st.get("last_success_at") or st.get("since")
    age = None
    if since is not None:
        age = max(0.0, float(conn.execute("SELECT extract(epoch FROM now() - %s::timestamptz) AS a",
                                          (since,)).fetchone()["a"]))
    return {"interval_seconds": interval, "last_pass_at": st.get("last_pass_at"),
            "last_success_at": st.get("last_success_at"), "success_age_seconds": age,
            "outcome": st.get("outcome"), "error": st.get("error"), "last": st.get("last")}


def export_files(task: Task, records: list[dict]) -> list[tuple[str, bytes]]:
    """The subject's records as JSON files under OneTrust's size limit, oldest first, each a list of records."""
    files, part, size = [], [], 2

    def flush():
        n = len(files) + 1
        files.append((f"receiptdb-access-{task.ref}-{n}{FILE_SUFFIX}",
                      json.dumps(part, ensure_ascii=False, separators=(",", ":")).encode()))

    for r in records:
        n = len(json.dumps(r, ensure_ascii=False, separators=(",", ":")).encode()) + 1
        if part and size + n > FILE_LIMIT:
            flush()
            part, size = [], 2
        part.append(r)
        size += n
    if part:
        flush()
    return files


class Poller:
    """The server's OneTrust poller: a thread that runs a pass every `interval` seconds, on the replica that holds the
    lock. A request reaches every ledger `ledgers()` lists, (tenant or None for the default schema, schema) in order
    (M4-11, AY-5). The DSR target's handlers take the ledger first, each in a transaction of its own that has committed
    when it returns: `erase(ledger, subject, reason, request_id, dry_run)` answers (status, body) as the erasure route
    does (204 when nothing names the subject, and `previous(ledger, request_id)` then says whether an earlier pass
    erased it: its erase event) and `access(ledger, subject)` the subject's records and the count of records a detector
    linked to the subject that nobody confirmed (CH-6), which the export leaves out and its note names. `request(ledger, request_id)` is
    the request when its erasure was deferred there (M3-34): a hold or a retention requirement keeps records, so its
    subtask stays open, with a comment saying why, and is completed on the pass after nothing is held in any ledger;
    `told(ledger, request_id, done)` records that OneTrust was told. `lock()` is a context manager yielding whether
    this replica holds the poller's lock; `observe(outcome, seconds)` records each pass this replica ran (AY-6)."""

    def __init__(self, onetrust: OneTrust, *, ledgers, erase, access, previous, request, told, lock, interval: float,
                 observe=None):
        self.onetrust, self.erase, self.access, self.previous, self.lock = onetrust, erase, access, previous, lock
        self.ledgers, self.request, self.told, self.observe = ledgers, request, told, observe
        self.interval = interval
        # A result whose report to OneTrust failed for want of OneTrust, by subtask: the next pass sends it rather
        # than the nothing a second erasure would find; and whether it completes the subtask. Lost with the process;
        # the comment then cites the event.
        self.unreported: dict[str, tuple[str, list[tuple[str, bytes]], bool]] = {}
        # The subtasks whose access export went to OneTrust with a pass that left a ledger's erasure undone (BI-1):
        # the next pass doesn't export again what the others' erasures left. Lost with the process; the export is
        # then made again from what is still held.
        self.progressed: set[str] = set()
        self.stopping = threading.Event()
        self.thread = threading.Thread(target=self.run, name="onetrust-poller", daemon=True)

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.stopping.set()
        self.thread.join(timeout=10)

    def run(self) -> None:
        if self.observe is not None:
            try:
                self.observe(None, 0.0)  # the success age counts from here until a pass succeeds
            except Exception as e:  # noqa: BLE001 - a database blip: the first pass records itself anyway
                pooling.log_failure(log, e, "recording the OneTrust poller's start failed")
        while not self.stopping.is_set():
            try:
                with self.lock() as held:
                    if held:
                        started = time.monotonic()
                        out = self.pass_once()
                        if out.refused:
                            log.error("OneTrust refused ReceiptDB's client: %s; no request is acted on until this is "
                                      "fixed", out.refused)
                        elif out.unavailable:
                            log.warning("OneTrust: %s; trying again in %ds", out.unavailable, self.interval)
                        if self.observe is not None:
                            self.observe(out, time.monotonic() - started)
            except Exception as e:  # noqa: BLE001 - the next pass tries again
                pooling.log_failure(log, e, "the OneTrust poll failed")
            self.stopping.wait(self.interval)

    def pass_once(self) -> Outcome:
        out = Outcome()
        try:
            subtasks = self.onetrust.open_subtasks()
        except Refused as e:
            out.refused = str(e)
            return out
        except (Unavailable, Rejected) as e:
            out.unavailable = str(e)
            return out
        # A result kept for a subtask no longer open (completed by another replica after a restart, or by hand) is
        # never asked for again: dropped, or its files would stay in memory for the process's life (AJ-2).
        listed = {str(st.get("subTaskId")) for st in subtasks}
        for sid in [s for s in self.unreported if s not in listed]:
            del self.unreported[sid]
        self.progressed &= listed
        ledgers = None
        for st in subtasks:
            if self.stopping.is_set():
                break
            try:
                if ledgers is None:
                    ledgers = self.ledgers()  # once a pass: a tenant created meanwhile is reached by the next
                self._one(st, out, ledgers)
            except Refused as e:
                out.refused = str(e)
                return out
            except Unavailable as e:
                out.unavailable = str(e)
                return out
            except Rejected as e:
                out.rejected.append(str(st.get("subTaskId")))
                log.error("OneTrust request %s: OneTrust refused a call (%s); the subtask stays open and is tried "
                          "again next poll", st.get("requestQueueRefId"), e)
            except LedgerFailed as e:
                out.errored.append(str(st.get("subTaskId")))
                log.error("OneTrust request %s: not done in %s; the subtask stays open and is tried again next poll",
                          st.get("requestQueueRefId"), e)
            except Exception as e:  # noqa: BLE001 - the ledger's side (a cascade timeout, a lost connection): this
                # subtask is tried again next pass; the ones after it, oldest first, aren't held behind it (AJ-1)
                out.errored.append(str(st.get("subTaskId")))
                pooling.log_failure(log, e, "OneTrust request %s: not done; the subtask stays open and is tried again "
                                    "next poll", st.get("requestQueueRefId"))
        return out

    def _state(self, ledgers: list, ref: str) -> dict | None:
        """The request's state across the ledgers (`dsr.merge_requests`): None unless one deferred its erasure."""
        return merge_requests([(led[0], r) for led in ledgers if (r := self.request(led, ref)) is not None])

    def _each(self, ledgers: list, ref: str, act) -> tuple[list, list]:
        """`act(ledger)` in every ledger, each in its own transaction: (the answers of those that succeeded, in order,
        and those that failed as (tenant or None, `dsr.refusal`)). One that fails doesn't stop the others."""
        done, failed = [], []
        for led in ledgers:
            try:
                done.append((led, act(led)))
            except Exception as e:  # noqa: BLE001 - this ledger's part is tried again next pass
                if (why := refusal(e)) is None:
                    pooling.log_failure(log, e, "OneTrust request %s: %s failed", ref, ledger_name(led[0]))
                else:
                    log.error("OneTrust request %s: %s refused it: %s", ref, ledger_name(led[0]), why)
                failed.append((led[0], why))
        return done, failed

    def _one(self, st: dict, out: Outcome, ledgers: list) -> None:
        sid = str(st.get("subTaskId"))
        if sid in self.unreported:
            comment, files, done = self.unreported[sid]
            task = Task(subtask_id=sid, ref=str(st.get("requestQueueRefId") or ""),
                        request_id=str(st.get("requestQueueId") or ""))
            self._report(task, comment, files, done, ledgers)
            (out.completed if done else out.deferred).append(sid)
            return
        task = self.onetrust.task(st)
        if task.refusal:
            self.onetrust.fail(task, f"ReceiptDB: {task.refusal}.")
            log.warning("OneTrust request %s: marked FAILED: %s", task.ref, task.refusal)
            out.failed.append(sid)
            return
        subject = self.onetrust.subject(task)
        # A request whose erasure was deferred on an earlier pass (M3-34): its export went with the deferral note, not
        # again. A note lost with the process (`notified_at` unset) took the export with it: exported again (AZ-1).
        waiting = self._state(ledgers, task.ref) if task.erasure and not task.test else None
        notes, files, state, failed = [], [], None, []
        if task.access and sid not in self.progressed and (waiting is None or waiting["notified_at"] is None):
            pages, failed = self._each(ledgers, task.ref, lambda led: self.access(led, subject))
            if failed:  # nothing erased yet: the next pass exports and erases it all
                raise LedgerFailed(not_done(failed))
            records = [{**r, "tenant": led[0]} if led[0] is not None else r  # a tenant's records say whose they are
                       for led, (page, _) in pages for r in page]
            exported = export_files(task, records)
            files += exported
            notes.append(f"{plural(len(records), 'record')} exported in {plural(len(exported), 'file')}"
                         if records else "nothing held about the subject to export")
            if unconfirmed := sum(n for _, (_, n) in pages):
                log.warning("OneTrust request %s: %s", task.ref, unconfirmed_message(unconfirmed))
                notes.append(unconfirmed_message(unconfirmed))
        if task.erasure:
            reason = f"OneTrust erasure request {task.ref}"
            answers, failed = self._each(
                ledgers, task.ref, lambda led: self.erase(led, subject, reason, task.ref, task.test))
            results = [(led[0], *answer) for led, answer in answers]
            state = None if task.test else self._state(ledgers, task.ref)
            # What was erased now (a test request's dry runs and what they found held too): each ledger's certificate.
            told = [(t, body) for t, status, body in results if status == 200 or (status == 202 and task.test)]
            for t, body in told:
                if body.get("digest"):
                    files.append((f"receiptdb-erasure-certificate-{task.ref}{'-' + t if t else ''}{FILE_SUFFIX}",
                                  json.dumps(body, ensure_ascii=False, indent=1).encode()))
            if failed and not files:  # nothing new to tell OneTrust: the next pass does it all
                raise LedgerFailed(not_done(failed))
            if told:
                notes.append(ledgers_message(told))
                # A retry after a ledger's part failed: the others erased on an earlier pass, whose certificates went
                # with its comment, and are cited here too, so the completion names every erasure (BI-1).
                answered = {t for t, _ in told}
                if not task.test and (earlier := self._previous(
                        [led for led in ledgers if led[0] not in answered], task.ref, len(ledgers) > 1)):
                    notes.append(f"erased earlier: {earlier}")
            elif failed:
                pass
            elif state is not None:
                if state["completed_at"] is None and state["notified_at"] is not None:
                    return  # it waits, and the subtask's comment says so already: nothing to write, here or there
                if state["completed_at"] is None and (events := self._previous(ledgers, task.ref)):
                    notes.append(f"erasure in {events}")
            elif events := self._previous(ledgers, task.ref):
                notes.append(f"erased by an earlier run ({events}): nothing names the subject now")
            else:
                notes.append("nothing names the subject (never stored, or erased already)")
        done = not failed and (state is None or state["completed_at"] is not None)
        if state is not None and (state["completed_at"] is None or not failed):
            notes.append(completion_message(state) if done else deferral_message(state))
        if failed:
            # What the ledgers that succeeded did goes to OneTrust now, with the subtask left open: their export and
            # certificates would otherwise go with the exception, and the next pass finds nothing left there (BI-1).
            notes.append(f"not done in {not_done(failed)}: the subtask stays open and is tried again at the next poll")
            self.progressed.add(sid)
        comment = "ReceiptDB: " + "; ".join(notes) + "."
        try:
            self._report(task, comment, files, done, ledgers if state is not None else None)
        except Unavailable:
            self.unreported[sid] = (comment, files, done)
            raise
        except Rejected:
            if task.erasure:
                log.error("OneTrust request %s: the erasure is done but OneTrust refused the result; finish the "
                          "subtask by hand: %s", task.ref, comment)
            raise
        if failed:
            raise LedgerFailed(not_done(failed) + "; what the other ledgers did is reported")
        (out.completed if done else out.deferred).append(sid)

    def _previous(self, ledgers: list, ref: str, several: bool | None = None) -> str:
        """The erase events that earlier passes wrote for the request in `ledgers`, as a comment cites them ("" when
        none), each naming its ledger when the request reaches `several`."""
        several = len(ledgers) > 1 if several is None else several
        return ", ".join(f"audit event {e['id']}{' in ' + ledger_name(led[0]) if several else ''} ({e['at']})"
                         for led in ledgers if (e := self.previous(led, ref)) is not None)

    def _report(self, task: Task, comment: str, files: list[tuple[str, bytes]], done: bool = True,
                ledgers: list | None = None) -> None:
        """Attach the files and complete the subtask (or leave it open with the comment); `ledgers`, when the request
        is tracked (deferred somewhere), are told OneTrust was (every one that has a row for it)."""
        attachments = [self.onetrust.upload(task, name, content, comment[:1000]) for name, content in files]
        self.onetrust.complete(task, comment, attachments, done)
        self.unreported.pop(task.subtask_id, None)
        for led in ledgers or []:
            self.told(led, task.ref, done)
