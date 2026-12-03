"""ReceiptDB as the erasure and access target of a DSR platform (roadmap M3-09).

The platform-neutral target is two routes in `receiptdb.server`, `POST /v1/dsr/erasure` and `POST /v1/dsr/access`,
published as `docs/dsr-openapi.json`: 204 when nothing names the subject (never stored, or erased already), so a
retried request is harmless. This module is Transcend's side of it: its server webhook ("new privacy request job")
arrives at `POST /v1/dsr/transcend`, signed by the organisation's Sombra gateway, and the result goes back to Sombra
(`PUT /v1/data-silo` for an erasure, `POST /v1/data-silo` with the records for an access request). Transcend's
contract (docs.transcend.io, "Server Webhook", "Verify Webhook Signature", "Respond to a DSR via API"):

- the `x-sombra-token` header is a JWT signed with ES384 by the key Sombra serves at
  `/public-keys/sombra-general-signing-key`, whose `scope` claim is `coreIdentifier` and whose `value` claim is the
  core identifier the job is about (Transcend's own example reads the identifier from the token, so a token is good
  for one subject and a replayed one can't be pointed at another);
- `x-transcend-nonce` names the job, and is sent back with the result;
- the token carries an expiry (`exp`), and nothing else the job says is under the signature, its type included. So a
  token without `exp`, or one whose expiry is more than MAX_TOKEN_SECONDS away, is refused, and a token is bound to
  the type of the first job it came with until it expires (`TokenMemory`, the server's in the default schema): sent
  again with another type, a captured ACCESS webhook can't erase its subject (GB-10). The same job sent again (a
  retry) is answered as before;
- the webhook answers 200 when the job will be completed by a call to Sombra, 204 when there is nothing to do (the
  silo is marked skipped), 401 when the token doesn't verify or the type is unknown; any 400 or above is sent again,
  up to five times, once an hour.
"""

import hashlib
import json
import logging
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from urllib.parse import urlsplit

from . import config, pooling
from .labels import fold_subject
from .ledger import (REQUEST_ID, CascadeBusyError, CascadeContentionError, CascadeTimeoutError, KeyStoreUnavailableError,
                     ReceiptError, VectorsUnavailableError,
                     plural)

log = logging.getLogger("receiptdb.dsr")

HTTP_TIMEOUT = 10.0
PUBLIC_KEY_PATH = "/public-keys/sombra-general-signing-key"
DATA_SILO_PATH = "/v1/data-silo"
REPORT_SECONDS = 60  # how often a completed deferred erasure is looked for, to report to Sombra (M3-34)
REPORT_LOCK = "receiptdb:transcend-report"
# The default schema's `settings` keys naming the ledgers whose part of a Transcend request a silo's job left
# undone (BI-2): "<prefix><silo>:<request ID>", the silo a tenant's name or empty for every ledger.
OWED_PREFIX = "transcend_owed:"
KEY_REFRESH_SECONDS = 60  # a token that doesn't verify has the key fetched again at most this often (AI-3)
# The furthest away a token's expiry may be (GB-10): Transcend sends a job again once an hour, up to five times, so a
# token reused by its retries lives some hours; the type a token came with is remembered until it expires.
MAX_TOKEN_SECONDS = 24 * 3600
TOKEN_PREFIX = "transcend_token:"  # the default schema's `settings` keys binding a token to its job's type (GB-10)
# Sombra refuses a request body over 50 MB (413): an access upload stops under it, and says the rest is held (AI-2).
UPLOAD_LIMIT = 45_000_000
# Transcend's request types this target acts on; every other one (opt-outs, rectification...) is a 204: no data
# here is affected, and the silo is marked skipped rather than left waiting.
ACTED_ON = ("ACCESS", "ERASURE")
TYPES = ACTED_ON + (
    "RECTIFICATION", "RESTRICTION", "BUSINESS_PURPOSE", "PLACE_ON_LEGAL_HOLD", "REMOVE_FROM_LEGAL_HOLD",
    "AUTOMATED_DECISION_MAKING_OPT_OUT", "USE_OF_SENSITIVE_INFORMATION_OPT_OUT", "CONTACT_OPT_OUT", "SALE_OPT_OUT",
    "TRACKING_OPT_OUT", "CUSTOM_OPT_OUT", "AUTOMATED_DECISION_MAKING_OPT_IN", "USE_OF_SENSITIVE_INFORMATION_OPT_IN",
    "SALE_OPT_IN", "TRACKING_OPT_IN", "CONTACT_OPT_IN", "CUSTOM_OPT_IN")


class Refused(Exception):
    """The webhook isn't Transcend's, or isn't one this target can read: 401, as Transcend's contract has it."""


class Unavailable(Exception):
    """Sombra couldn't be reached, or answered as an outage would (a 429, a 5xx): 502, so Transcend sends the webhook
    again and the result is reported then."""


class Rejected(Exception):
    """Sombra refused the result for good (a 400, 401, 403 or 413): sending it again can't help. Logged as an error
    with what the operator needs to finish the request by hand; the webhook answers 500 (AI-2)."""


class Closed(Exception):
    """Sombra's 409: the request is no longer in a state that takes a result (cancelled, or completed already), so
    there is nothing left to report (AI-2)."""


class LedgerDisabled(ReceiptError):
    """A request reached an Enterprise tenant that is disabled (M4-13, AY-11): its part isn't done, so the request stays
    open (`refusal` gives these words) until the tenant is enabled again or removed, never reported done. What then
    finishes it differs (BJ-3): OneTrust's next poll does it, while a Transcend job answered 400 isn't sent again, so it
    is restarted in Transcend; a removed tenant's part is nothing, and the request completes without it."""

    def __init__(self, tenant: str):
        super().__init__(f"tenant {tenant} is disabled: enable it (`receipt-ee tenant enable {tenant}`) or remove it; "
                         "then OneTrust's next poll finishes the request, and a Transcend job needs restarting in "
                         "Transcend")


def config_errors(v: dict) -> list[str]:
    """What `receipt config check` says about the Transcend settings (`v`: the parsed environment)."""
    errors = []
    url = v.get("RECEIPTDB_TRANSCEND_SOMBRA_URL")
    if url:
        u = urlsplit(url)
        if u.scheme not in ("http", "https") or not u.hostname:
            errors.append(f"RECEIPTDB_TRANSCEND_SOMBRA_URL: http:// or https:// and a host, not {url!r}")
        if not v.get("RECEIPTDB_TRANSCEND_API_KEY"):
            errors.append("RECEIPTDB_TRANSCEND_SOMBRA_URL needs RECEIPTDB_TRANSCEND_API_KEY: the data silo's API key, "
                          "which reports each request's result to Sombra")
    template = v.get("RECEIPTDB_TRANSCEND_SUBJECT")
    if template is not None and template.count("{value}") != 1:
        errors.append("RECEIPTDB_TRANSCEND_SUBJECT: a template with {value} once, e.g. person:{value}")
    return errors


def subject_of(template: str, value: str) -> str:
    """The ledger's subject identifier for a platform's core identifier, e.g. `person:{value}` → `person:a@b.example`;
    an email form folded as the ledger stores it (decision 36)."""
    return fold_subject(template.replace("{value}", value))


@dataclass
class Job:
    """A verified webhook: what to do, about whom, and how to answer."""
    type: str
    identifier: str  # Transcend's core identifier (the JWT's when it carries one)
    nonce: str
    request_id: str | None
    is_test: bool
    token: str = ""  # the token's digest, which `TokenMemory` binds to the job's type
    expires: float = 0.0  # the token's `exp`


def token_digest(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


class TokenMemory:
    """Which job type each unexpired token first came with, in this process: `bind(digest, type, expires)` records it
    and returns the type recorded first. The server gives `Transcend` one kept in the database instead, so every
    replica answers alike; this one is for a `Transcend` used on its own."""

    def __init__(self):
        self._seen: dict[str, tuple[str, float]] = {}
        self._lock = threading.Lock()

    def __call__(self, digest: str, kind: str, expires: float) -> str:
        now = time.time()
        with self._lock:
            if len(self._seen) >= 1024:  # a webhook's worth each: expired ones go once there are many
                self._seen = {k: v for k, v in self._seen.items() if v[1] >= now}
            first = self._seen.setdefault(digest, (kind, expires))
        return first[0]


class Transcend:
    """Transcend's server webhook and Sombra's data-silo API, for one deployment (the default schema)."""

    def __init__(self, sombra_url: str, api_key: str, *, sombra_key: str | None = None, public_key: str | None = None,
                 subject: str = "person:{value}", client=None,
                 bind: Callable[[str, str, float], str] | None = None):
        self.sombra_url = sombra_url.rstrip("/")
        self.api_key = api_key
        self.sombra_key = sombra_key
        self.subject_template = subject
        self._public_key = public_key  # PEM; fetched from Sombra when not configured
        self._pinned = public_key is not None
        self._fetched_at: float | None = None  # when the key was last fetched (monotonic), for the refresh limit
        self._lock = threading.Lock()
        self._client = client
        # (token digest, job type, expiry) -> the type the token first came with (GB-10); the server's is in the database
        self.bind = bind or TokenMemory()

    @classmethod
    def from_env(cls) -> "Transcend | None":
        names = ("RECEIPTDB_TRANSCEND_SOMBRA_URL", "RECEIPTDB_TRANSCEND_API_KEY", "RECEIPTDB_TRANSCEND_SUBJECT")
        v = {n: config.get(n) for n in names}
        if not v["RECEIPTDB_TRANSCEND_SOMBRA_URL"]:
            return None
        errors = config_errors(v)
        if errors:
            raise ValueError("; ".join(errors))
        return cls(v["RECEIPTDB_TRANSCEND_SOMBRA_URL"], v["RECEIPTDB_TRANSCEND_API_KEY"],
                   sombra_key=config.get("RECEIPTDB_TRANSCEND_SOMBRA_KEY"),
                   public_key=config.get("RECEIPTDB_TRANSCEND_PUBLIC_KEY"),
                   subject=v["RECEIPTDB_TRANSCEND_SUBJECT"])

    def subject(self, job: Job) -> str:
        return subject_of(self.subject_template, job.identifier)

    # ------------------------------------------------------------------ the webhook

    def _http(self):
        if self._client is None:
            import httpx
            self._client = httpx.Client(timeout=HTTP_TIMEOUT, follow_redirects=False)
        return self._client

    def _headers(self, nonce: str | None = None) -> dict:
        headers = {"authorization": f"Bearer {self.api_key}"}
        if self.sombra_key:  # a self-hosted Sombra's internal key
            headers["x-sombra-authorization"] = f"Bearer {self.sombra_key}"
        if nonce is not None:
            headers["x-transcend-nonce"] = nonce
        return headers

    def public_key(self, refresh: bool = False) -> str:
        """Sombra's signing key, fetched once and kept. A token that doesn't verify has it fetched again (a rotation),
        at most once in KEY_REFRESH_SECONDS, so a flood of bad tokens costs Sombra one request a minute, not one each.
        A body that isn't a public key (a proxy's error page with a 200) is an outage, not a key: it isn't kept (AI-3)."""
        with self._lock:
            stale = refresh and not self._pinned and (
                self._fetched_at is None or time.monotonic() - self._fetched_at >= KEY_REFRESH_SECONDS)
            if self._public_key is None or stale:
                try:
                    from .outbound import call  # a key is a few hundred bytes (GB-16)
                    r = call(self._http(), "GET", self.sombra_url + PUBLIC_KEY_PATH, headers=self._headers())
                except Exception as e:  # httpx's errors: unreachable, timed out
                    raise Unavailable(f"Sombra's signing key: {type(e).__name__}") from e
                if r.status_code != 200:
                    raise Unavailable(f"Sombra's signing key: HTTP {r.status_code}")
                self._fetched_at = time.monotonic()
                self._public_key = _public_key_pem(r.text)
            return self._public_key

    def verify(self, headers, body) -> Job:
        """The webhook's job, once its token verifies against Sombra's key; Refused otherwise."""
        import jwt

        token, nonce = headers.get("x-sombra-token"), headers.get("x-transcend-nonce")
        if not token or not nonce:
            raise Refused("x-sombra-token and x-transcend-nonce are required")
        claims = None
        for refresh in (False, True):
            try:
                claims = jwt.decode(token, self.public_key(refresh), algorithms=["ES384"],
                                    options={"verify_aud": False, "require": ["exp"]})
                break
            except jwt.InvalidSignatureError:
                if refresh or self._pinned:
                    raise Refused("x-sombra-token's signature doesn't verify") from None
            except jwt.PyJWTError as e:
                raise Refused(f"x-sombra-token doesn't verify: {type(e).__name__}") from None
        # The job's type isn't under the signature: a token that lived for good could be sent again with any type.
        if claims["exp"] - time.time() > MAX_TOKEN_SECONDS:
            raise Refused(f"x-sombra-token expires more than {MAX_TOKEN_SECONDS // 3600} hours from now")
        if claims.get("scope") != "coreIdentifier":
            raise Refused("x-sombra-token's scope isn't coreIdentifier")
        # The token says whom the job is about: its `value` is the core identifier (the body's must agree). Without
        # it, a token captured once could be replayed with any identifier in the body, against anyone (AI-1).
        identifier = claims.get("value")
        if not isinstance(identifier, str) or not identifier:
            raise Refused("x-sombra-token carries no value claim: the core identifier it is for")
        if not isinstance(body, dict):
            raise Refused("the body isn't a JSON object")
        kind = body.get("type")
        if kind not in TYPES:
            raise Refused(f"unknown request type {str(kind)[:40]!r}")
        core = body.get("coreIdentifier")
        value = core.get("value") if isinstance(core, dict) else None
        if value is not None and value != identifier:
            raise Refused("coreIdentifier doesn't match the token's")
        extras = body.get("extras") if isinstance(body.get("extras"), dict) else {}
        request = extras.get("request") if isinstance(extras.get("request"), dict) else {}
        rid = request.get("id")
        job = Job(type=kind, identifier=identifier, nonce=nonce,
                  request_id=rid if isinstance(rid, str) and REQUEST_ID.match(rid) else None,
                  is_test=body.get("isTest") is True, token=token_digest(token), expires=float(claims["exp"]))
        first = self.bind(job.token, kind, job.expires)
        if first != kind:
            raise Refused(f"this x-sombra-token came with a {first[:40]} job: a token is good for its first job's type")
        return job

    # ------------------------------------------------------------------ the results, to Sombra

    def _send(self, method: str, job: Job, payload: dict) -> None:
        """One call to Sombra's data-silo API. Its answers (its API reference): 200 taken; 400 malformed, 401 the API
        key, 413 over 50 MB: for good; 409 the request takes no result any more; 429 and 5xx: again later."""
        try:
            from .outbound import call  # Sombra's answer's first 64 KiB at most (GB-16)
            r = call(self._http(), method, self.sombra_url + DATA_SILO_PATH, truncate=True,
                     headers=self._headers(job.nonce), json=payload)
        except Exception as e:
            raise Unavailable(f"Sombra: {type(e).__name__}") from e
        if r.status_code < 300:
            return
        what = f"Sombra answered {r.status_code} to {method} {DATA_SILO_PATH}: {r.text[:200]}"
        if r.status_code == 409:
            raise Closed(what)
        if 400 <= r.status_code < 500 and r.status_code != 429:
            raise Rejected(what)
        raise Unavailable(what)

    def erased(self, job: Job, results: list[tuple[str | None, dict]], earlier: str = "") -> None:
        """The erasure is done in every ledger the job reached: Sombra marks the silo resolved. The message names each
        ledger's certificate by its digest (`ledgers_message`), and the erase events an earlier job of the request
        wrote in the ledgers that had nothing left now (`earlier`, a retry after a ledger's part failed: BI-1)."""
        self._send("PUT", job, {"message": "ReceiptDB " + ledgers_message(results)
                                + (f"; erased earlier: {earlier}" if earlier else "")})

    def completed(self, request_id: str, nonce: str, request: dict) -> None:
        """An erasure deferred by a hold or a retention requirement is complete (M3-34): Sombra marks the silo
        resolved, with a message naming the erasures that completed it."""
        job = Job(type="ERASURE", identifier="", nonce=nonce, request_id=request_id, is_test=False)
        self._send("PUT", job, {"message": "ReceiptDB " + completion_message(request)})

    def accessed(self, job: Job, records: list[dict], complete: bool = True) -> None:
        """The access request's data: one profile, its `records` datapoint the subject's records. An upload that
        stopped under Sombra's size limit (`complete=False`) asks for the operator's attention: the rest is at
        `POST /v1/dsr/access`."""
        payload: dict = {"profiles": [{"profileId": job.identifier, "profileData": {"records": records}}]}
        if not complete:
            payload["status"] = "ACTION_REQUIRED"
        self._send("POST", job, payload)


class Reporter:
    """The server's report to Sombra of the erasures a hold or a retention requirement deferred, once they complete
    (M3-34): Transcend was answered 200 and waits for a call to Sombra, which only this can make. Every `interval`
    seconds one replica (an advisory lock) reads the completed requests not yet reported (`due()`, each with its job's
    nonce) and resolves each one's silo; `mark(request)` records it, the request as `due()` gave it. Sombra unreachable stops the pass, and the
    next tries again; a refusal for good, or a request closed in Transcend, is logged and not tried again."""

    def __init__(self, transcend: Transcend, *, due, mark, lock, interval: float = REPORT_SECONDS):
        self.transcend, self.due, self.mark, self.lock, self.interval = transcend, due, mark, lock, interval
        self.stopping = threading.Event()
        self.thread = threading.Thread(target=self.run, name="transcend-reporter", daemon=True)

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        self.stopping.set()
        self.thread.join(timeout=10)

    def run(self) -> None:
        while not self.stopping.is_set():
            try:
                with self.lock() as held:
                    if held:
                        self.pass_once()
            except Exception as e:  # noqa: BLE001 - the next pass tries again
                pooling.log_failure(log, e, "reporting completed erasures to Sombra failed")
            self.stopping.wait(self.interval)

    def pass_once(self) -> list[str]:
        """Report what is due; the request IDs reported (or closed in Transcend, or refused for good)."""
        done = []
        for r in self.due():
            rid, nonce = r["request_id"], (r.get("reply") or {}).get("nonce")
            try:
                if not nonce:
                    raise Rejected("no job nonce was kept for it")
                self.transcend.completed(rid, nonce, r)
            except Unavailable as e:
                log.warning("Transcend request %s: the deferred erasure is complete, but %s; trying again in %ds",
                            rid, e, self.interval)
                break
            except Closed as e:
                log.warning("Transcend request %s is closed in Transcend, nothing to report: %s", rid, e)
            except Rejected as e:
                log.error("Transcend request %s: the deferred erasure is complete but Sombra refused the report (%s); "
                          "resolve the silo in Transcend by hand: %s", rid, e, completion_message(r))
            self.mark(r)
            done.append(rid)
        return done


def erasure_message(result: dict) -> str:
    """What an erasure's result says to a DSR platform: a certificate's digest and counts, the records a detector linked
    to the subject that it didn't reach (BY-4), or what keeps the subject's records when everything that names them was
    held already (the target's 202)."""
    if result.get("deferred"):
        return (f"erasure deferred: nothing erased now, {plural(result['records'], 'record')} about the subject kept "
                f"({_keepers(result)})")
    counts = sum((result.get("counts") or {}).values())
    held = len(result.get("held") or [])
    traces = sorted(((result.get("scope") or {}).get("traces") or {}))
    missed = (((result.get("scope") or {}).get("candidates") or {}).get("records_not_reached") or 0)
    them = "it" if missed == 1 else "them"
    return (f"erasure certificate {result.get('digest')}: {plural(counts, 'record')} erased"
            + (f", {held} kept (legal hold or retention requirement)" if held else "")
            + (f"; {plural(missed, 'record')} where a detector found the subject {'was' if missed == 1 else 'were'} "
               f"not reached: nobody has confirmed {them} (`receipt pii candidates --subject` lists {them}; "
               f"`receipt pii promote` and a second erasure reach {them})" if missed else "")
            + (f"; the answers' traces in {' and '.join(traces)} are deleted after this (`receipt verify-erasure` "
               "says when)" if traces else "")
            + ("" if result.get("committed", True) else "; a test request, so nothing was erased"))


def unconfirmed_message(n: int) -> str:
    """What an access export says of the records a detector linked to the subject that nobody has confirmed (BY-4,
    CH-6): they aren't the subject's until promoted (ADR-0032 point 4), so they aren't in it, and the operator is told
    where they are."""
    them = "it" if n == 1 else "them"
    return (f"{plural(n, 'record')} where a detector found the subject {'isn' if n == 1 else 'aren'}'t in the export: "
            f"nobody has confirmed {them} (`receipt pii candidates --subject` lists {them}; `receipt pii promote` "
            f"adds {them})")


def refusal(e: Exception) -> str | None:
    """Why a ledger refused its part of a platform's request for good, a retry meeting the same (a subject's erasure
    where the master key is missing): the error's own words. None for a failure a retry may not meet: a cascade timeout
    or contention, a large cascade refused for want of a slot (M5-49), a key store that didn't answer (M5-09 F2 B), the
    database (BI-3)."""
    if isinstance(e, ReceiptError) and not isinstance(
            e, (CascadeBusyError, CascadeContentionError, CascadeTimeoutError, KeyStoreUnavailableError,
                VectorsUnavailableError)):
        return str(e)
    return None


def not_done(failed: list[tuple[str | None, str | None]]) -> str:
    """The ledgers whose part of a request failed (`failed`: (tenant or None, `refusal` or None)), as a message
    names them: a refusal in its own words, anything else to be tried again."""
    return ", ".join(f"{ledger_name(t)} (refused: {why})" if why else ledger_name(t) for t, why in failed)


def ledger_name(tenant: str | None) -> str:
    """A ledger as a platform's message names it: an Enterprise tenant, or the deployment's default schema."""
    return "the default schema" if tenant is None else f"tenant {tenant}"


def ledgers_message(results: list[tuple[str | None, dict]]) -> str:
    """`erasure_message` for each ledger that answered an erasure (`results`: (tenant or None, result)), each named by
    its ledger once a request reaches more than the default schema (M4-11, AY-5)."""
    if len(results) == 1 and results[0][0] is None:
        return erasure_message(results[0][1])
    return "; ".join(f"{ledger_name(t)}: {erasure_message(r)}" for t, r in results)


def merge_requests(found: list[tuple[str | None, dict]]) -> dict | None:
    """One DSR request's state across the ledgers it reached (M4-11, AY-5), from each ledger's `Ledger.dsr_request`
    (`found`: (tenant or None, its row) for each ledger that has one). It is complete only when it is complete in
    every one, told the deferral only when every open one was, reported only when every one was; what keeps its
    records and its erasures are those of every ledger, each holds, requirement and erasure carrying its `tenant`.
    The default schema's row alone is returned as it is. None when no ledger has a row."""
    if not found:
        return None
    if len(found) == 1 and found[0][0] is None:
        return found[0][1]
    rows = [r for _, r in found]
    open_ = [r for r in rows if r["completed_at"] is None]
    latest = lambda key, among: max(r[key] for r in among) if among and all(r[key] for r in among) else None  # noqa: E731
    tagged = lambda key: [{**x, **({"tenant": t} if t is not None else {})} for t, r in found for x in r[key]]  # noqa: E731
    return {"request_id": rows[0]["request_id"], "platform": next((r["platform"] for r in rows if r["platform"]), None),
            "subject_hash": rows[0]["subject_hash"], "ledgers": [t for t, _ in found],
            "deferred_at": min(r["deferred_at"] for r in rows),
            "notified_at": latest("notified_at", open_) if open_ else latest("notified_at", rows),
            "completed_at": None if open_ else latest("completed_at", rows),
            "reported_at": latest("reported_at", rows),
            "records": sum(r["records"] for r in rows), "due": sum(r["due"] for r in rows),
            "holds": tagged("holds"), "retention": tagged("retention"), "erasures": tagged("erasures")}


def deferral_message(request: dict) -> str:
    """What a DSR platform is told while a request waits (`Ledger.dsr_request`): what keeps its records."""
    one = request["records"] == 1
    return (f"{plural(request['records'], 'record')} about the subject {'is' if one else 'are'} kept "
            f"({_keepers(request)}); {'it is' if one else 'they are'} erased, and this request completed, when nothing "
            f"keeps {'it' if one else 'them'}")


def completion_message(request: dict) -> str:
    """What a DSR platform is told when a deferred erasure completes: the erasures since the first, by certificate."""
    later = [e for e in request["erasures"] if "after_hold" in e or "after_retention" in e]
    done = ", ".join(f"certificate {e['certificate']} ({plural(e['count'], 'record')}, audit event {e['event']}"
                     f"{' in ' + ledger_name(e['tenant']) if 'tenant' in e else ''})" for e in later)
    return ("the deferred erasure is complete: nothing about the subject is held any more"
            + (f"; erased by {done}" if done else ""))


def _keepers(d: dict) -> str:
    """The holds and retention requirements in a deferral, as the platform reads them: a hold by its ID, as the
    subject's certificate names it (a matter can name a third party, ADR-0019), a requirement by its authority."""
    where = lambda x: f" in {ledger_name(x['tenant'])}" if "tenant" in x else ""  # noqa: E731
    parts = [f"legal hold {h['id']}{where(h)}" for h in d.get("holds", [])]
    parts += [f"retention requirement {q['authority']} until {q['until'][:10]}{where(q)}" for q in d.get("retention", [])]
    if d.get("due"):
        parts.append(f"{d['due']} awaiting the next retention run")
    return "; ".join(parts) or "held"


def _public_key_pem(text: str) -> str:
    """`text` when it is a PEM public key (as Sombra serves its signing key); Unavailable otherwise."""
    from cryptography.hazmat.primitives import serialization

    try:
        serialization.load_pem_public_key(text.encode())
    except (ValueError, TypeError, UnicodeEncodeError) as e:
        raise Unavailable(f"Sombra's signing key: not a PEM public key ({type(e).__name__})") from None
    return text


def upload_size(records: list[dict]) -> int:
    """How many bytes `records` take in Sombra's request body, for the limit."""
    return len(json.dumps(records, separators=(",", ":")).encode())
