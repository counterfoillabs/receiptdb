"""The DSR target (roadmap M3-09): the platform-neutral erasure and access routes, idempotent (204 when nothing names
the subject), and Transcend's server webhook, contract-tested against a stand-in for Sombra that holds Transcend's
side of the contract: an ES384 signing key served at /public-keys/sombra-general-signing-key, and /v1/data-silo taking
the results with the job's nonce."""

import http.server
import json
import threading
import time
import uuid

import psycopg
import pytest

pytest.importorskip("fastapi")
jwt = pytest.importorskip("jwt")
from cryptography.hazmat.primitives import serialization  # noqa: E402
from cryptography.hazmat.primitives.asymmetric import ec  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from receiptdb import Ledger  # noqa: E402
from receiptdb.ledger import ReceiptError  # noqa: E402
from tests.helpers import DSN  # noqa: E402
from receiptdb.server import create_app  # noqa: E402

KEY = "test-key"
SCHEMA = "receipt_test_dsr"
ALICE, BOB = "person:alice@example.com", "person:bob@example.com"
BASE = {"trust": "verified", "license": "internal"}


def seed(led):
    a = led.put_source("Alice's support ticket: laptop broken", "ticket://1", {**BASE, "subjects": [ALICE]})
    b = led.put_source("Bob's HR note", "hr://bob", {**BASE, "subjects": [BOB]})
    kb = led.put_source("How to fix a laptop", "kb://laptop", BASE)
    summary = led.derive("summary", "tickets this week: a laptop, an HR note", [a, b, kb], "summarize@1")
    answer = led.record_answer("what broke?", "Alice's laptop", [summary], "agent@1", asked_by="manager")
    return a, b, summary, answer


@pytest.fixture
def led():
    try:
        ledger = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    ledger.init_schema(reset=True)
    yield ledger
    ledger.close()


@pytest.fixture
def api(led):
    with TestClient(create_app(schema=SCHEMA, api_key=KEY)) as client:
        client.headers["Authorization"] = f"Bearer {KEY}"
        yield client


# ------------------------------------------------------------------ the platform-neutral routes


def test_erasure_returns_the_certificate_then_204_once_nothing_names_the_subject(api, led):
    a, b, summary, answer = seed(led)
    r = api.post("/v1/dsr/erasure", json={"subject": ALICE, "reason": "data subject request", "request_id": "req-42"})
    assert r.status_code == 200
    cert = r.json()
    assert {x["id"] for x in cert["records"]} >= {a, summary, answer}
    assert cert["scope"]["dsr_request"] == "req-42" and cert["subject_certificate"]["scope"]["dsr_request"] == "req-42"
    assert "manager" not in json.dumps(cert["subject_certificate"])  # the subject's form names no one else
    assert led.get(b)["status"] == "active"
    # The platform's retry, and a subject never stored: nothing to do, nothing logged.
    events = led.conn.execute("SELECT count(*) AS n FROM events").fetchone()["n"]
    assert api.post("/v1/dsr/erasure", json={"subject": ALICE, "reason": "data subject request"}).status_code == 204
    assert api.post("/v1/dsr/erasure", json={"subject": "person:nobody@example.com", "reason": "dsr"}).status_code == 204
    assert led.conn.execute("SELECT count(*) AS n FROM events").fetchone()["n"] == events
    assert api.post("/v1/dsr/access", json={"subject": ALICE}).status_code == 204


def test_erasure_of_a_held_subject_says_what_was_kept_then_writes_nothing_again(api, led):
    """M3-34 (AY-2): the first erasure's certificate lists what the hold keeps; a retry, with everything that names the
    subject held already, is a 202 saying what keeps it, and writes no certificate or event."""
    seed(led)
    hold = led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    r = api.post("/v1/dsr/erasure", json={"subject": ALICE, "reason": "data subject request", "request_id": "req-7"})
    assert r.status_code == 200 and r.json()["held"]
    events = led.conn.execute("SELECT count(*) AS n FROM events").fetchone()["n"]
    for _ in range(2):  # still named by what the hold keeps: not a 204
        r = api.post("/v1/dsr/erasure", json={"subject": ALICE, "reason": "data subject request", "request_id": "req-7"})
        assert r.status_code == 202, r.text
        body = r.json()
        assert body["deferred"] is True and body["request_id"] == "req-7" and body["records"] >= 1
        assert body["holds"] == [{"id": hold["id"], "matter": "Doe v. Acme"}] and body["due"] == 0
        assert body["subject_hash"] == led.hasher.keyed(ALICE)
    assert led.conn.execute("SELECT count(*) AS n FROM events").fetchone()["n"] == events


def test_a_request_id_is_checked_and_a_reason_naming_someone_refused(api, led):
    seed(led)
    assert api.post("/v1/dsr/erasure", json={"subject": ALICE, "reason": "dsr", "request_id": "a b"}).status_code == 422
    r = api.post("/v1/dsr/erasure", json={"subject": ALICE, "reason": "asked by alice@example.com"})
    assert r.status_code == 422 and "ReasonError" in r.text and led.holds_subject(ALICE)


def test_access_lists_the_subjects_records_in_their_form(api, led):
    a, b, summary, answer = seed(led)
    r = api.post("/v1/dsr/access", json={"subject": ALICE})
    assert r.status_code == 200
    body = r.json()
    assert body["subject_hash"] == led.hasher.keyed(ALICE) and body["next"] is None
    by_id = {x["id"]: x for x in body["records"]}
    assert set(by_id) == {a, summary, answer}
    assert by_id[a]["content"] == "Alice's support ticket: laptop broken" and by_id[a]["uri"] == "ticket://1"
    # Bob's source is named by its hash, an ordinary document in plaintext; nobody else's identifier or asker appears.
    origins = by_id[summary]["origins"]
    assert "ticket://1" in origins and "kb://laptop" in origins and "hr://bob" not in origins
    assert led.hasher.keyed("hr://bob") in origins
    assert "asked_by" not in by_id[answer]["meta"]
    text = json.dumps(body)
    assert BOB not in text and "manager" not in text and "acl" not in text
    assert b not in by_id


def test_access_pages_oldest_first(api, led):
    ids = [led.put_source(f"note {i}", f"note://{i}", {**BASE, "subjects": [ALICE]}) for i in range(5)]
    seen, after = [], None
    while True:
        body = api.post("/v1/dsr/access", json={"subject": ALICE, "limit": 2, "after": after}).json()
        seen += [x["id"] for x in body["records"]]
        if (after := body["next"]) is None:
            break
    assert seen == ids


def test_an_after_that_names_no_record_about_the_subject_is_refused(api, led):
    """AY-18: a mangled cursor answered 200 with no records and no `next`, which a platform reads as the end of a
    complete export. It is refused, as is a record about someone else; a real one still pages."""
    ids = [led.put_source(f"note {i}", f"note://{i}", {**BASE, "subjects": [ALICE]}) for i in range(3)]
    bob = led.put_source("Bob's note", "note://bob", {**BASE, "subjects": [BOB]})
    for after in ("rec_mangled", bob):
        r = api.post("/v1/dsr/access", json={"subject": ALICE, "after": after})
        assert r.status_code == 400 and "start again without it" in r.json()["detail"], r.text
    body = api.post("/v1/dsr/access", json={"subject": ALICE, "after": ids[0]}).json()
    assert [x["id"] for x in body["records"]] == ids[1:]


def test_two_erasures_of_one_subject_at_once_answer_as_a_retry_would(api, led):
    """AY-18: the second of two erasures at once (a platform's retry, two replicas) waited on the first's lock and then
    wrote a certificate of its own with nothing in it, which a platform read as the erasure, and OneTrust's "erased
    earlier" lookup cited. Under the lock it now finds the subject gone: a 204, and one erase event."""
    seed(led)
    schema = led.schema()
    blocker = psycopg.connect(DSN, autocommit=True)
    statuses, threads = [], []
    try:
        with blocker.transaction():
            blocker.execute(f"LOCK TABLE {schema}.holds IN SHARE ROW EXCLUSIVE MODE")  # both erasures wait behind it
            threads = [threading.Thread(target=lambda rid=rid: statuses.append(api.post(
                "/v1/dsr/erasure", json={"subject": ALICE, "reason": "data subject request", "request_id": rid}
            ).status_code)) for rid in ("req-1", "req-1-retry")]
            for t in threads:
                t.start()
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and blocker.execute(
                    "SELECT count(*) FROM pg_locks WHERE NOT granted AND relation = %s::regclass",
                    (f"{schema}.holds",)).fetchone()[0] < 2:
                time.sleep(0.05)
    finally:
        for t in threads:
            t.join(timeout=30)
        blocker.close()
    assert sorted(statuses) == [200, 204]
    assert led.conn.execute("SELECT count(*) AS n FROM events WHERE op = 'erase'").fetchone()["n"] == 1


def test_an_askers_own_answers_name_them(api, led):
    src = led.put_source("Leave policy: 25 days", "wiki://leave", BASE)
    answer = led.record_answer("how many days?", "25", [src], "agent@1", asked_by="alice@example.com")
    records = api.post("/v1/dsr/access", json={"subject": "user:alice@example.com"}).json()["records"]
    assert [(x["id"], x["meta"]["asked_by"]) for x in records] == [(answer, "alice@example.com")]


# ------------------------------------------------------------------ Transcend


class Sombra:
    """Transcend's side: the signing key and the data-silo API, recording every call."""

    def __init__(self):
        self.key = ec.generate_private_key(ec.SECP384R1())
        self.calls: list[dict] = []
        self.result_status = 200  # what /v1/data-silo answers
        self.key_body: str | None = None  # what /public-keys serves instead of the PEM (a proxy's error page)
        sombra = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _record(self):
                n = int(self.headers.get("content-length") or 0)
                body = json.loads(self.rfile.read(n)) if n else None
                sombra.calls.append({"method": self.command, "path": self.path, "headers": dict(self.headers),
                                     "body": body})

            def do_GET(self):
                self._record()
                if self.path != "/public-keys/sombra-general-signing-key":
                    self.send_response(404), self.end_headers()
                    return
                pem = sombra.key_body if sombra.key_body is not None else sombra.public_pem()
                self.send_response(200), self.send_header("content-type", "text/plain"), self.end_headers()
                self.wfile.write(pem.encode())

            def do_PUT(self):
                self._record()
                self.send_response(sombra.result_status), self.end_headers()

            do_POST = do_PUT

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def public_pem(self) -> str:
        return self.key.public_key().public_bytes(serialization.Encoding.PEM,
                                                  serialization.PublicFormat.SubjectPublicKeyInfo).decode()

    def token(self, value: str | None = "alice@example.com", scope="coreIdentifier", key=None,
              exp: float | None = 300) -> str:
        """A webhook's token; `exp` seconds from now (None: no expiry, which is refused, GB-10)."""
        now = int(time.time())
        claims = ({"scope": scope, "jti": uuid.uuid4().hex, "iat": now} | ({"value": value} if value is not None else {})
                  | ({"exp": now + exp} if exp is not None else {}))
        return jwt.encode(claims, key or self.key, algorithm="ES384")

    def results(self) -> list[dict]:
        return [c for c in self.calls if c["path"] == "/v1/data-silo"]


def job(kind="ERASURE", value="alice@example.com", test=False) -> dict:
    """A "new privacy request job" body, as Transcend's webhook reference gives it."""
    return {"type": kind, "coreIdentifier": {"value": value}, "dataSubject": {"type": "customer"}, "isTest": test,
            "extras": {"profile": {"identifier": value, "type": "email"}, "dataSilo": {"id": "silo-1"},
                       "request": {"id": "2f1b0c1e-7c1f-4a4e-9a57-3f8d2a1c9b10", "link": "https://app.transcend.io/x"},
                       "organization": {"id": "org-1"}}}


@pytest.fixture
def sombra():
    s = Sombra()
    yield s
    s.server.shutdown()


@pytest.fixture
def transcend(led, sombra, monkeypatch):
    monkeypatch.setenv("RECEIPTDB_TRANSCEND_SOMBRA_URL", sombra.url)
    monkeypatch.setenv("RECEIPTDB_TRANSCEND_API_KEY", "silo-api-key")
    with TestClient(create_app(schema=SCHEMA, api_key=KEY)) as client:  # no API key on the webhook: Sombra signs it
        yield client


def post(client, sombra, body, token=None, nonce="nonce-1"):
    headers = {"x-sombra-token": token or sombra.token(), **({"x-transcend-nonce": nonce} if nonce else {})}
    return client.post("/v1/dsr/transcend", json=body, headers=headers)


def test_a_transcend_erasure_is_done_reported_to_sombra_and_idempotent(transcend, sombra, led):
    a, b, summary, answer = seed(led)
    r = post(transcend, sombra, job())
    assert r.status_code == 200
    cert = r.json()
    assert a in {x["id"] for x in cert["records"]}
    assert cert["scope"]["dsr_request"] == "2f1b0c1e-7c1f-4a4e-9a57-3f8d2a1c9b10"
    assert not led.holds_subject(ALICE) and led.get(b)["status"] == "active"
    [put] = sombra.results()
    assert put["method"] == "PUT" and put["headers"]["x-transcend-nonce"] == "nonce-1"
    assert put["headers"]["authorization"] == "Bearer silo-api-key" and "x-sombra-authorization" not in put["headers"]
    assert cert["digest"] in put["body"]["message"]
    event = led.conn.execute("SELECT detail FROM events WHERE op = 'erase' ORDER BY id DESC LIMIT 1").fetchone()
    assert event["detail"]["by"] == "service:transcend"
    # Transcend's retry finds nothing: 204, the silo marked skipped, nothing sent.
    assert post(transcend, sombra, job()).status_code == 204
    assert len(sombra.results()) == 1


def test_a_transcend_access_request_uploads_the_records(transcend, sombra, led):
    a, b, summary, answer = seed(led)
    r = post(transcend, sombra, job("ACCESS"), nonce="nonce-2")
    assert r.status_code == 200 and r.json() == {"records": 3, "complete": True}
    [upload] = sombra.results()
    assert upload["method"] == "POST" and upload["headers"]["x-transcend-nonce"] == "nonce-2"
    [profile] = upload["body"]["profiles"]
    assert profile["profileId"] == "alice@example.com"
    assert {x["id"] for x in profile["profileData"]["records"]} == {a, summary, answer}
    assert BOB not in json.dumps(upload["body"])
    nobody = job("ACCESS", value="nobody@example.com")
    assert post(transcend, sombra, nobody, token=sombra.token("nobody@example.com")).status_code == 204


def unconfirmed(led, subject=ALICE) -> str:
    """A record where a detector proposed `subject` and nobody confirmed it: not the subject's, so not in an export."""
    rid = led.put_source(f"Write to {subject.removeprefix('person:')}.", "mail://unconfirmed", BASE)
    led.conn.execute("INSERT INTO subject_candidates (record_id, subject, entity_type) VALUES (%s, %s, 'EMAIL_ADDRESS')",
                     (rid, subject))
    return rid


def test_a_transcend_access_upload_logs_the_unconfirmed_records(transcend, sombra, led, caplog):
    """CH-6: Sombra's profile upload has no message field, so the records a detector linked to the subject that nobody
    confirmed are named in the log, as `POST /v1/dsr/access` counts them."""
    import logging
    a, b, summary, answer = seed(led)
    unconfirmed(led)
    with caplog.at_level(logging.WARNING, logger="receiptdb.server"):
        r = post(transcend, sombra, job("ACCESS"), nonce="nonce-u")
    assert r.status_code == 200 and r.json() == {"records": 3, "complete": True}
    (line,) = [m.getMessage() for m in caplog.records if "detector found the subject" in m.getMessage()]
    assert line.startswith("Transcend request") and "1 record where" in line and "receipt pii candidates" in line
    assert "alice" not in line, "the log names the subject"


def test_a_transcend_test_request_erases_nothing(transcend, sombra, led):
    seed(led)
    r = post(transcend, sombra, job(test=True))
    assert r.status_code == 200 and r.json()["committed"] is False
    assert led.holds_subject(ALICE)
    assert "a test request" in sombra.results()[0]["body"]["message"]


def test_a_captured_access_webhook_sent_again_as_an_erasure_is_401(transcend, sombra, led):
    """Review GB-10: the job's type isn't under Sombra's signature. A token is bound to the type of the first job it
    came with, in the database (every replica alike), until it expires: the same job sent again is answered as before
    (Transcend's retry), the token with another type is refused and nothing is erased."""
    seed(led)
    token = sombra.token()
    assert post(transcend, sombra, job("ACCESS"), token=token, nonce="n-a").status_code == 200
    assert post(transcend, sombra, job("ACCESS"), token=token, nonce="n-a").status_code == 200  # a retry
    r = post(transcend, sombra, job("ERASURE"), token=token, nonce="n-a")
    assert r.status_code == 401 and "first job's type" in r.json()["detail"]
    assert led.holds_subject(ALICE)
    row = led.conn.execute("SELECT value FROM settings WHERE starts_with(key, 'transcend_token:')").fetchone()
    assert json.loads(row["value"])["type"] == "ACCESS" and token not in row["value"]  # its digest is the key
    # An expired entry goes as the next webhook arrives
    led.conn.execute("UPDATE settings SET value = %s WHERE starts_with(key, 'transcend_token:')",
                     (json.dumps({"type": "ACCESS", "expires": time.time() - 1}),))
    post(transcend, sombra, job("RECTIFICATION"), nonce="n-b")
    assert [json.loads(r["value"])["type"] for r in led.conn.execute(
        "SELECT value FROM settings WHERE starts_with(key, 'transcend_token:')")] == ["RECTIFICATION"]


def test_a_transcend_on_its_own_binds_a_token_to_its_first_type_in_memory(sombra):
    """GB-10, without the server: `TokenMemory`, the default binding."""
    from receiptdb.dsr import Refused, Transcend
    t = Transcend(sombra.url, "k", public_key=sombra.public_pem())
    headers = {"x-sombra-token": sombra.token(), "x-transcend-nonce": "n"}
    assert t.verify(headers, job("ACCESS")).type == "ACCESS"
    assert t.verify(headers, job("ACCESS")).type == "ACCESS"
    with pytest.raises(Refused, match="first job's type"):
        t.verify(headers, job("ERASURE"))
    assert t.verify({**headers, "x-sombra-token": sombra.token()}, job("ERASURE")).type == "ERASURE"


def test_transcend_webhooks_that_dont_verify_are_401(transcend, sombra, led):
    seed(led)
    other = ec.generate_private_key(ec.SECP384R1())
    for token, body, nonce in [
        (sombra.token(key=other), job(), "n"),                      # not Sombra's key
        (sombra.token(scope="other"), job(), "n"),                  # not a webhook token
        (sombra.token(value="mallory@example.com"), job(), "n"),    # the token is for someone else
        (sombra.token(value=None), job(), "n"),                     # the token names nobody: replayable (AI-1)
        (sombra.token(), job(), None),                              # no nonce
        (sombra.token(), {**job(), "type": "NOT_A_TYPE"}, "n"),     # unknown type
        ("not-a-jwt", job(), "n"),
        (sombra.token(exp=None), job(), "n"),                       # no expiry: good for ever (GB-10)
        (sombra.token(exp=-120), job(), "n"),                       # expired
        (sombra.token(exp=3 * 24 * 3600), job(), "n"),              # an expiry days away
    ]:
        assert post(transcend, sombra, body, token=token, nonce=nonce).status_code == 401
    assert led.holds_subject(ALICE) and sombra.results() == []
    denials = led.conn.execute("SELECT count(*) AS n FROM events WHERE op = 'access_denied'").fetchone()["n"]
    assert denials == 10


def test_transcend_types_this_target_doesnt_act_on_are_skipped(transcend, sombra, led):
    seed(led)
    assert post(transcend, sombra, job("SALE_OPT_OUT")).status_code == 204
    assert led.holds_subject(ALICE) and sombra.results() == []


def test_sombra_down_is_a_502_and_the_retry_completes(transcend, sombra, led):
    seed(led)
    sombra.result_status = 503
    assert post(transcend, sombra, job()).status_code == 502
    assert not led.holds_subject(ALICE)  # the erasure committed before Sombra was told
    sombra.result_status = 200
    assert post(transcend, sombra, job()).status_code == 204


REQUEST = job()["extras"]["request"]["id"]


def reporter(client):
    """The server's report to Sombra, its thread stopped after its first pass, run a pass at a time."""
    r = client.app.state.transcend_reporter
    r.stop()
    return r


def test_a_held_transcend_erasure_resolves_the_silo_only_once_the_hold_is_released(transcend, sombra, led):
    """M3-34 (AY-2): with records held, the webhook answers 200 (a call to Sombra will complete the job) and Sombra
    hears nothing; the hold's release completes the erasure, and the reporter then resolves the silo with the job's
    nonce, naming the certificate that completed it, once."""
    seed(led)
    hold = led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    rep = reporter(transcend)
    r = post(transcend, sombra, job(), nonce="nonce-held")
    assert r.status_code == 200 and r.json()["held"] and sombra.results() == []
    [waiting] = led.dsr_requests()
    assert waiting["request_id"] == REQUEST and waiting["platform"] == "transcend"
    assert rep.pass_once() == [] and sombra.results() == []
    erases = led.conn.execute("SELECT count(*) AS n FROM events WHERE op = 'erase'").fetchone()["n"]
    assert post(transcend, sombra, job(), nonce="nonce-again").status_code == 200  # a resend: nothing written
    assert led.conn.execute("SELECT count(*) AS n FROM events WHERE op = 'erase'").fetchone()["n"] == erases
    assert sombra.results() == []

    [done] = led.release_hold(hold["id"], "matter closed")["completed_erasures"]
    sombra.result_status = 503
    assert rep.pass_once() == []  # Sombra down: tried again next pass
    sombra.result_status = 200
    assert rep.pass_once() == [REQUEST]
    put = sombra.results()[-1]
    assert put["method"] == "PUT" and put["headers"]["x-transcend-nonce"] == "nonce-again"  # the latest job's
    assert f"certificate {done['id']}" in put["body"]["message"]
    assert rep.pass_once() == [] and led.dsr_request(REQUEST)["reported_at"]


def test_a_completed_deferral_closed_in_transcend_is_not_reported_again(transcend, sombra, led, caplog):
    seed(led)
    hold = led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    rep = reporter(transcend)
    post(transcend, sombra, job())
    led.release_hold(hold["id"], "matter closed")
    sombra.result_status = 409
    assert rep.pass_once() == [REQUEST] and "closed in Transcend" in caplog.text
    assert rep.pass_once() == []


def test_sombras_refusals_are_told_apart_from_outages(transcend, sombra, led, caplog):
    """Sombra's API reference (AI-2): 429 and 5xx are outages (502, Transcend retries); 409 means the request takes
    no result any more (nothing to report: 200); 400, 401 and 413 are for good (500, and the error log says what the
    operator needs to finish by hand)."""
    seed(led)
    sombra.result_status = 429
    assert post(transcend, sombra, job("ACCESS")).status_code == 502
    sombra.result_status = 409
    assert post(transcend, sombra, job("ACCESS")).status_code == 200
    assert post(transcend, sombra, job("ACCESS")).json() == {"closed": True}
    sombra.result_status = 413
    with caplog.at_level("ERROR", logger="receiptdb.server"):
        assert post(transcend, sombra, job("ACCESS")).status_code == 500
        assert "3 records" in caplog.text and "by hand" in caplog.text
        caplog.clear()
        sombra.result_status = 401
        r = post(transcend, sombra, job())
        assert r.status_code == 500 and not led.holds_subject(ALICE)  # erased; the log names the certificate
        assert "erasure certificate " in caplog.text and "by hand" in caplog.text


def test_an_access_upload_stops_under_sombras_size_limit_and_asks_for_attention(transcend, sombra, led, monkeypatch):
    from receiptdb import dsr
    ids = [led.put_source(f"note {i}: " + "x" * 200, f"note://{i}", {**BASE, "subjects": [ALICE]}) for i in range(5)]
    monkeypatch.setattr(dsr, "UPLOAD_LIMIT", dsr.upload_size([{"id": ids[0]}]) * 3)  # room for about two records
    r = post(transcend, sombra, job("ACCESS"))
    assert r.status_code == 200 and r.json()["complete"] is False and 0 < r.json()["records"] < 5
    [upload] = sombra.results()
    assert upload["body"]["status"] == "ACTION_REQUIRED"
    uploaded = [x["id"] for x in upload["body"]["profiles"][0]["profileData"]["records"]]
    assert uploaded == ids[:len(uploaded)]  # oldest first, so the rest is the tail at POST /v1/dsr/access
    monkeypatch.setattr(dsr, "UPLOAD_LIMIT", 45_000_000)
    assert post(transcend, sombra, job("ACCESS")).json() == {"records": 5, "complete": True}
    assert "status" not in sombra.results()[1]["body"]


def test_a_rotated_signing_key_is_fetched_again_at_most_once_a_minute(transcend, sombra, led, monkeypatch):
    from receiptdb import dsr
    seed(led)
    clock, offset = dsr.time.monotonic, [0.0]
    monkeypatch.setattr(dsr.time, "monotonic", lambda: clock() + offset[0])
    assert post(transcend, sombra, job("ACCESS")).status_code == 200  # fetched
    offset[0] += dsr.KEY_REFRESH_SECONDS  # a minute on, Sombra rotates its key
    sombra.key = ec.generate_private_key(ec.SECP384R1())
    other = ec.generate_private_key(ec.SECP384R1())
    assert post(transcend, sombra, job("ACCESS"), token=sombra.token(key=other)).status_code == 401  # fetched again
    for _ in range(3):  # a flood of bad tokens within the minute: no fetch for each (AI-3)
        assert post(transcend, sombra, job("ACCESS"), token=sombra.token(key=other)).status_code == 401
    assert post(transcend, sombra, job("ACCESS")).status_code == 200  # the rotated key, fetched a moment ago
    fetches = [c for c in sombra.calls if c["method"] == "GET"]
    assert len(fetches) == 2 and all(f["headers"]["authorization"] == "Bearer silo-api-key" for f in fetches)


def test_a_key_endpoint_answering_something_else_doesnt_poison_the_cache(led, sombra, monkeypatch):
    seed(led)
    monkeypatch.setenv("RECEIPTDB_TRANSCEND_SOMBRA_URL", sombra.url)
    monkeypatch.setenv("RECEIPTDB_TRANSCEND_API_KEY", "silo-api-key")
    sombra.key_body = "<html>502 Bad Gateway</html>"  # a proxy's page, with a 200
    with TestClient(create_app(schema=SCHEMA, api_key=KEY)) as client:
        assert post(client, sombra, job("ACCESS")).status_code == 502  # an outage, not a 401
        assert led.holds_subject(ALICE)
        sombra.key_body = None
        assert post(client, sombra, job("ACCESS")).status_code == 200  # fetched again, not stuck on the page


def test_a_self_hosted_sombra_gets_its_internal_key_and_a_pinned_key_is_not_fetched(led, sombra, monkeypatch):
    seed(led)
    monkeypatch.setenv("RECEIPTDB_TRANSCEND_SOMBRA_URL", sombra.url)
    monkeypatch.setenv("RECEIPTDB_TRANSCEND_API_KEY", "silo-api-key")
    monkeypatch.setenv("RECEIPTDB_TRANSCEND_SOMBRA_KEY", "internal")
    monkeypatch.setenv("RECEIPTDB_TRANSCEND_PUBLIC_KEY", sombra.public_pem())
    monkeypatch.setenv("RECEIPTDB_TRANSCEND_SUBJECT", "person:{value}")
    with TestClient(create_app(schema=SCHEMA, api_key=KEY)) as client:
        assert post(client, sombra, job()).status_code == 200
    assert [c["method"] for c in sombra.calls] == ["PUT"]
    assert sombra.calls[0]["headers"]["x-sombra-authorization"] == "Bearer internal"


def test_the_webhook_is_absent_without_configuration(api):
    assert api.post("/v1/dsr/transcend", json=job()).status_code in (404, 405)


def test_transcend_settings_are_checked(monkeypatch):
    from receiptdb import config
    report = config.check({"RECEIPTDB_TRANSCEND_SOMBRA_URL": "ftp://x", "RECEIPTDB_TRANSCEND_SUBJECT": "person:"})
    text = " ".join(report.errors)
    assert "RECEIPTDB_TRANSCEND_API_KEY" in text and "http:// or https://" in text and "{value}" in text


def test_a_request_spelt_in_another_case_reaches_the_subject(api, led):
    """Decision 36 (the 0.6 gate, AV-4): the platform sends the email as its system of record spells it; the target
    folds it as the writer's was folded, so the request is done, not answered 204 with the data in place."""
    a = led.put_source("Alice's ticket", "ticket://1", {**BASE, "subjects": ["person:Alice@Example.com"]})
    access = api.post("/v1/dsr/access", json={"subject": ALICE.upper().replace("PERSON", "person")}).json()
    assert [x["id"] for x in access["records"]] == [a]
    r = api.post("/v1/dsr/erasure", json={"subject": ALICE, "reason": "data subject request"})
    assert r.status_code == 200 and led.get(a)["status"] == "erased"
    # The access response's hash is the one the erasure certificate carries, whatever the request's spelling (AW-2).
    assert access["subject_hash"] == r.json()["scope"]["subject_hash"] == led.hasher.keyed(ALICE)


def test_the_subject_template_folds_an_email_form_only():
    from receiptdb.dsr import subject_of
    assert subject_of("person:{value}", "Alice@Example.COM") == ALICE
    assert subject_of("user:{value}", "Dana@Example.com") == "user:dana@example.com"
    assert subject_of("crm:{value}", "AbC@1") == "crm:AbC@1" and subject_of("person:{value}", "AbC-1") == "person:AbC-1"


def test_access_leaves_out_an_approval_and_keeps_the_rest_of_meta(led):
    """An approval names a reviewer and carries their note: a third party's (AV-3). Other `meta` is the writer's and
    comes back as stored."""
    a = led.put_source("Alice's FAQ", "faq://1", {**BASE, "subjects": [ALICE]})
    answer = led.record_answer("what is it?", "Alice's FAQ", [a], "agent@1", asked_by="user:alice@example.com",
                               extra_meta={"channel": "web"})
    led.approve_answer(answer, "reviewer-x", "note-y")
    rec = next(x for x in led.subject_access(ALICE) if x["id"] == answer)
    assert "approval" not in rec["meta"] and rec["meta"]["channel"] == "web"
    text = json.dumps(led.subject_access(ALICE))
    assert "reviewer-x" not in text and "note-y" not in text
    assert "approval" in led.get(answer)["meta"]  # the ledger itself keeps it


def test_access_brings_what_the_ledger_writes_into_meta_to_the_subjects_form(led):
    """A memory's `user_id` and a LangGraph chunk's item URI name another subject (AX-1, AX-2); a non-object `meta` is
    refused at write, where it could not be read back (AX-3)."""
    src = led.put_source("Bob prefers tea", "langgraph://default/memories/alice/diet", {**BASE, "subjects": [ALICE, BOB]})
    lg = {"store": "default", "path": "text", "uri": "langgraph://default/memories/alice/diet",
          "prefixes": ["langgraph://default/memories/alice/"], "key": "diet"}
    chunk = led.derive("chunk", "Bob prefers tea", [src], "split@1", {**BASE, "subjects": [ALICE, BOB]},
                       meta={"user_id": "alice", "event": "ADD", "langgraph": lg})
    bobs = {x["id"]: x for x in led.subject_access(BOB)}
    assert bobs[chunk]["meta"] == {"event": "ADD", "langgraph": {"store": "default", "path": "text"}}
    text = json.dumps(list(bobs.values()))
    assert "alice" not in text.lower()
    # a memory of the user is the user's to read, spelt as the principal is
    mem = led.derive("chunk", "Alice's own", [src], "split@1", {**BASE, "subjects": ["user:alice@example.com"]},
                     meta={"user_id": "Alice@Example.com"})
    own = {x["id"]: x for x in led.subject_access("user:alice@example.com")}
    assert own[mem]["meta"] == {"user_id": "Alice@Example.com"}
    for bad in (["a"], "str", 7):
        with pytest.raises(ReceiptError):
            led.derive("chunk", "x", [src], "split@1", {**BASE, "subjects": [ALICE]}, meta=bad)


# ------------------------------------------------------------------ the requests waiting on held records (M3-34)


def test_pending_lists_the_requests_waiting_on_held_records(api, led):
    seed(led)
    hold = led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    q = led.place_retention_requirement("source", 30, authority="SEC 17a-4", reason="books and records")
    api.post("/v1/dsr/erasure", json={"subject": ALICE, "reason": "dsr", "request_id": "req-1"})
    api.post("/v1/dsr/erasure", json={"subject": BOB, "reason": "dsr", "request_id": "req-2"})
    assert api.post("/v1/dsr/erasure", json={"subject": BOB, "reason": "dsr"}).status_code == 202
    r = api.get("/v1/dsr/pending")
    assert r.status_code == 200
    alice, bob = r.json()["requests"]
    assert (alice["request_id"], bob["request_id"]) == ("req-1", "req-2")
    assert alice["subject_hash"] == led.hasher.keyed(ALICE) and alice["platform"] is None
    assert alice["holds"] == [{"id": hold["id"], "matter": "Doe v. Acme"}]
    # Bob's HR note is retained; the summary and the answer name him too, and Alice's hold keeps them: his request
    # waits on all three.
    assert [x["authority"] for x in bob["retention"]] == ["SEC 17a-4"] and bob["holds"] == alice["holds"]
    assert alice["records"] == bob["records"] == 3 and [e["held"] for e in bob["erasures"]] == [3]
    assert ALICE not in r.text and BOB not in r.text  # hashes only
    led.release_hold(hold["id"], "matter closed")
    led.retire_retention_requirement(q["id"], "placed on the wrong kind", retired_by="compliance")
    led.complete_deferred_erasures()
    assert api.get("/v1/dsr/pending").json() == {"requests": []}
    done = api.get("/v1/dsr/pending", params={"include_completed": True}).json()["requests"]
    assert [d["request_id"] for d in done] == ["req-1", "req-2"] and all(d["completed_at"] for d in done)
    # Alice's ticket was retained too: the release erased the rest, the retention run the ticket.
    assert [k for e in done[0]["erasures"] for k in e if k.startswith("after_")] == ["after_hold", "after_retention"]
    assert done[1]["erasures"][-1]["after_retention"] is True


def test_a_subject_erasure_takes_over_a_record_held_for_an_erasure_by_uri(led):
    """A record a hold kept from an erasure by URI, reached again by a DSR erasure of a subject it names: completing it
    is that subject's erasure (their DSR request, their key), so the request waits on it and completes with it."""
    a, *_ = seed(led)
    hold = led.place_hold("Doe v. Acme", uri="ticket://1", reason="litigation")
    led.erase(uri="ticket://1", reason="source withdrawn")
    assert led.deferred_subject(ALICE) is None  # held, but for the URI's erasure: the subject's erasure still runs
    led.erase(subject=ALICE, reason="dsr", request_id="req-9")
    assert led.deferred_subject(ALICE)["holds"] == [{"id": hold["id"], "matter": "Doe v. Acme"}]
    row = led.conn.execute("SELECT subject, scope FROM held_erasures WHERE record_id = %s", (a,)).fetchone()
    assert row["subject"] == ALICE and row["scope"]["dsr_request"] == "req-9"
    [waiting] = led.dsr_requests()
    assert waiting["request_id"] == "req-9" and waiting["records"] >= 1
    done = led.release_hold(hold["id"], "matter closed")["completed_erasures"]
    assert [c["scope"].get("dsr_request") for c in done] == ["req-9"]
    assert led.dsr_requests() == [] and led.dsr_request("req-9")["completed_at"]
    from receiptdb.verify import verify_erasure  # nothing names Alice in plaintext any more: dsr_requests neither
    cert = led.conn.execute("SELECT detail FROM events WHERE op = 'erase' ORDER BY id DESC LIMIT 1").fetchone()
    check = verify_erasure(led.conn, done[0], led.hasher, subjects=[ALICE])
    assert check.ok, check.problems
    assert cert["detail"]["after_hold"] == hold["id"]


def test_a_waiting_requests_subject_is_kept_only_while_it_waits(led):
    from receiptdb.verify import verify_erasure
    seed(led)
    hold = led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    first = led.erase(subject=ALICE, reason="dsr", request_id="req-3").to_dict()
    check = verify_erasure(led.conn, first, led.hasher, subjects=[ALICE])
    assert any(k.startswith("dsr_requests:") for k in check.kept), check.kept
    done = led.release_hold(hold["id"], "matter closed")["completed_erasures"]
    assert verify_erasure(led.conn, done[0], led.hasher, subjects=[ALICE]).ok


def test_a_request_id_is_checked_where_a_request_is_noted(led):
    with pytest.raises(ReceiptError):
        led.defer_dsr_request("a b", ALICE)


def test_a_retry_that_races_the_release_leaves_the_request_complete(led):
    """Review AZ-2: the 202 path reads the records as held, the hold's release completes the request meanwhile, and
    the retry's note would reopen it with nothing held, where only the next erasure of anything would complete it
    again (and Transcend's silo waited until then). The note completes it there and then."""
    seed(led)
    hold = led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    led.erase(subject=ALICE, reason="dsr", request_id="req-1")
    assert led.deferred_subject(ALICE) is not None  # what the retry read
    led.release_hold(hold["id"], "matter closed")  # the release completed the request meanwhile
    led.defer_dsr_request("req-1", ALICE, "transcend", {"nonce": "n-2"})  # the retry's note
    assert led.dsr_requests() == []
    done = led.dsr_request("req-1")
    assert done["completed_at"] and done["records"] == 0 and done["subject_hash"] == led.hasher.keyed(ALICE)
    assert [r["request_id"] for r in led.dsr_replies_due("transcend")] == ["req-1"]  # with the latest nonce


def test_an_erasure_notes_the_platform_in_its_own_transaction(led, monkeypatch):
    """Review AZ-3: the platform and what telling it needs (Transcend's nonce) go into `dsr_requests` with the
    erasure, not by a second statement after its commit, which a connection lost between the two left out: a
    request the reporter never finds (`platform` NULL), so the silo was never resolved."""
    seed(led)
    led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    noted = []
    original = led.defer_dsr_request
    monkeypatch.setattr(led, "defer_dsr_request", lambda *a, **k: (noted.append(led.conn.info.transaction_status),
                                                                   original(*a, **k)))
    led.erase(subject=ALICE, reason="dsr", request_id="req-1", platform="transcend", reply={"nonce": "n-1"})
    assert noted == [psycopg.pq.TransactionStatus.INTRANS]  # inside the erasure's transaction
    [waiting] = led.dsr_requests()
    assert waiting["platform"] == "transcend"
    assert led.conn.execute("SELECT reply FROM dsr_requests").fetchone()["reply"] == {"nonce": "n-1"}


def test_the_published_contract_lists_every_answer_and_the_scope(api):
    """AY-24: docs/dsr-openapi.json described 200, 204 and 422 only, with no word on the scope or on tenants, so a
    platform team configuring from it alone met 401s it didn't explain."""
    from pathlib import Path
    doc = json.loads((Path(__file__).resolve().parents[1] / "docs" / "dsr-openapi.json").read_text())
    for path, codes in (("/v1/dsr/erasure", {"200", "202", "204", "400", "401", "403", "409", "422", "429", "503", "504"}),
                        ("/v1/dsr/access", {"200", "204", "400", "401", "403", "422", "429", "503"})):
        op = doc["paths"][path]["post"]
        assert set(op["responses"]) == codes and "`admin` scope" in op["description"]
        assert op["security"] == [{"bearer": []}]
        assert api.post(path, json={"subject": ALICE, "reason": "dsr"}, headers={"Authorization": "Bearer no"}
                        ).status_code == 401
    assert "tenant" in doc["info"]["description"] and "admin" in doc["components"]["securitySchemes"]["bearer"]["description"]


# ------------------------------------------------------------------ the DSR gauges (M5-22, decided 4, FO-1)


def _dsr(led) -> dict:
    return led.operational_stats()["dsr"]


def _aged(led, days: int = 5) -> None:
    """The open requests deferred `days` ago, so an age since their deferral shows."""
    led.conn.execute("UPDATE dsr_requests SET deferred_at = now() - make_interval(days => %s)", (days,))


def test_the_dsr_due_gauge(led):
    """Scenario 9 (FR-5): an open request counts as due only when it waits on `receipt retention` alone: a held record
    nothing keeps any more, its age since that became due. A standing hold's deferral is lawful and counts nothing,
    however old; a retention requirement's until it is retired; a request over two records with one still held
    counts once the other is due; completing it clears the gauge."""
    assert _dsr(led) == {"due": 0, "due_oldest_seconds": 0.0, "unreported": 0, "unreported_oldest_seconds": 0.0}
    led.put_source("Alice's ticket", "ticket://1", {**BASE, "subjects": [ALICE]})
    led.put_source("Alice's trade", "trade://1", {**BASE, "subjects": [ALICE]})
    led.place_hold("Doe v. Acme", uri="ticket://1", reason="litigation")
    q = led.place_retention_requirement("source", 30, authority="SEC 17a-4", reason="broker-dealer records")
    led.erase(subject=ALICE, reason="dsr", request_id="req-1")
    _aged(led, 40)
    assert _dsr(led)["due"] == 0  # both records lawfully kept: the hold on one, the requirement on both
    led.retire_retention_requirement(q["id"], "the wrong kind", retired_by="c")
    led.conn.execute("UPDATE retention_requirements SET retired_at = now() - interval '3 days'")
    d = _dsr(led)  # the trade is due since the requirement's end; the ticket's hold still stands
    assert d["due"] == 1 and 3 * 86400 - 60 < d["due_oldest_seconds"] < 3 * 86400 + 60
    led.complete_deferred_erasures()  # `receipt retention`: the trade erased, the ticket still held
    assert _dsr(led)["due"] == 0 and len(led.dsr_requests()) == 1


def test_the_dsr_due_gauge_under_a_standing_subject_hold_counts_nothing(led):
    """The ADR's "a deferral by a hold is lawful and never alerts": a hold on the subject keeps every record of theirs,
    so a request deferred a year ago by it is not due."""
    seed(led)
    led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    led.erase(subject=ALICE, reason="dsr", request_id="req-1")
    _aged(led, 365)
    assert len(led.dsr_requests()) == 1 and _dsr(led)["due"] == 0


def test_the_dsr_due_gauge_counts_a_request_owed_only_its_completion(led):
    """FR-1 (Fable's design read (f), decision 87 (b)): a record held for Alice's erasure, then erased by Bob's once
    nothing kept it, keeps Alice's row: her completion and her key are still owed, `receipt retention` runs it and the
    request stays open until then. It waits on that run alone, so it is due, since the record's erasure."""
    led.put_source("Alice and Bob's joint ticket", "ticket://joint", {**BASE, "subjects": [ALICE, BOB]})
    q = led.place_retention_requirement("source", 30, authority="SEC 17a-4", reason="broker-dealer records")
    led.erase(subject=ALICE, reason="dsr", request_id="req-a")
    led.retire_retention_requirement(q["id"], "the wrong kind", retired_by="c")
    led.erase(subject=BOB, reason="dsr")  # erases the record nothing keeps now: Alice's row stays on it
    assert led.conn.execute("SELECT r.status FROM held_erasures he JOIN records r ON r.id = he.record_id "
                            "WHERE he.subject = %s", (ALICE,)).fetchone()["status"] == "erased"
    led.conn.execute("UPDATE records SET status_changed_at = now() - interval '2 days' WHERE status = 'erased'")
    _aged(led, 5)
    d = _dsr(led)
    assert len(led.dsr_requests()) == 1  # open: the completion owed
    assert d["due"] == 1 and 2 * 86400 - 60 < d["due_oldest_seconds"] < 2 * 86400 + 60  # since the erasure, not the deferral
    led.complete_deferred_erasures()
    assert led.dsr_requests() == [] and _dsr(led)["due"] == 0


def test_the_dsr_due_gauge_finds_an_unfolded_subject(api, led):
    """FR-1 (Fable's design read (2)): the 202 route records the request with the subject folded, as `erase()` does
    (`defer_dsr_request`, decision 36), so a request spelt with capitals reaches the records and counts when due."""
    seed(led)
    led.place_retention_requirement("source", 30, authority="SEC 17a-4", reason="broker-dealer records")
    led.place_retention_requirement("summary", 30, authority="SEC 17a-4", reason="broker-dealer records")
    led.place_retention_requirement("answer", 30, authority="SEC 17a-4", reason="broker-dealer records")
    led.erase(subject=ALICE, reason="dsr")  # everything of Alice's held: the request below is a 202
    r = api.post("/v1/dsr/erasure", json={"subject": "person:Alice@Example.COM", "reason": "dsr", "request_id": "req-9"})
    assert r.status_code == 202
    assert led.conn.execute("SELECT subject FROM dsr_requests").fetchone()["subject"] == ALICE
    [req] = led.dsr_requests()
    assert req["request_id"] == "req-9" and req["records"] > 0 and _dsr(led)["due"] == 0  # its records found
    for row in led.conn.execute("SELECT id FROM retention_requirements").fetchall():
        led.retire_retention_requirement(row["id"], "the wrong kind", retired_by="c")
    assert _dsr(led)["due"] == 1


def test_the_dsr_due_gauge_exits_early_with_no_request_open(led, monkeypatch):
    """FR-1: with no request open the due query isn't run, whatever is held (the retention shape keeps half a million
    records with no request at all)."""
    from receiptdb import ledger
    seed(led)
    q = led.place_retention_requirement("source", 30, authority="SEC 17a-4", reason="broker-dealer records")
    led.erase(uri="ticket://1", reason="retention")  # held, by no request
    led.retire_retention_requirement(q["id"], "the wrong kind", retired_by="c")
    monkeypatch.setattr(ledger, "DSR_DUE_SQL", "SELECT 1 / 0")
    assert _dsr(led)["due"] == 0
    led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    led.erase(subject=ALICE, reason="dsr", request_id="req-1")
    with pytest.raises(psycopg.errors.DivisionByZero):  # a request open: the query runs
        _dsr(led)


def test_the_dsr_due_gauge_reads_by_index(led):
    """FR-4: the statement the gauge runs (`DSR_DUE_SQL`) finds each request's records through the subjects' partial
    index and 0025's indexes on `held_erasures`, and each record by its key: never a scan of `records` or of
    `held_erasures`, whose rows grow with every record a retention requirement keeps."""
    from receiptdb.ledger import DSR_DUE_SQL
    seed(led)
    led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    led.erase(subject=ALICE, reason="dsr", request_id="req-1")
    with led.conn.transaction(force_rollback=True):
        led.conn.execute("SET LOCAL enable_seqscan = off")  # the plan a large table gets, on a small one
        plan = "\n".join(r["QUERY PLAN"] for r in led.conn.execute("EXPLAIN " + DSR_DUE_SQL))
    assert "Seq Scan on records" not in plan and "Seq Scan on held_erasures" not in plan, plan
    for idx in ("records_subjects_present_idx", "held_erasures_dsr_request_idx", "held_erasures_subject_idx",
                "records_pkey"):
        assert idx in plan, (idx, plan)


def test_the_dsr_unreported_gauge(led):
    """Scenario 9 (FR-5): a request of a platform not yet told. OneTrust is told a deferral, so an open request it
    wasn't told counts from its deferral; Transcend asks, so an open Transcend request never counts; a completed
    request of either not reported counts from its completion; the platform-neutral route's never count (no one to
    tell)."""
    seed(led)
    hold = led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    led.erase(subject=ALICE, reason="dsr", request_id="ot-1", platform="onetrust")
    led.erase(subject=ALICE, reason="dsr", request_id="tr-1", platform="transcend", reply={"nonce": "n"})
    led.erase(subject=ALICE, reason="dsr", request_id="neutral-1")
    assert {r["request_id"]: r["platform"] for r in led.dsr_requests()} == {
        "ot-1": "onetrust", "tr-1": "transcend", "neutral-1": None}
    _aged(led, 2)
    d = _dsr(led)
    assert d["unreported"] == 1 and 2 * 86400 - 60 < d["unreported_oldest_seconds"] < 2 * 86400 + 60  # OneTrust's
    led.mark_dsr_request("ot-1", notified=True)
    assert _dsr(led)["unreported"] == 0  # told; Transcend's and the neutral one never count while open
    led.release_hold(hold["id"], "settled")  # all three complete
    d = _dsr(led)
    assert d["unreported"] == 2 and d["unreported_oldest_seconds"] < 60  # OneTrust's and Transcend's, since completion
    led.mark_dsr_request("ot-1", reported=True)
    led.mark_dsr_request("tr-1", reported=True)
    assert _dsr(led)["unreported"] == 0  # the neutral one, completed, has no one to tell


def test_the_dsr_gauges_before_migration_0020(led):
    """A schema an upgrade hasn't reached (a tenant's): no `dsr_requests`, no figure, and `metrics.render` sets no
    series for it; the other keys stand."""
    from receiptdb import metrics
    led.conn.execute("DROP TABLE dsr_requests")
    stats = led.operational_stats()
    assert stats["dsr"] is None and stats["rederive_pending"] == 0
    metrics.DSR_DUE_OLDEST.clear()
    body = metrics.render(sample=lambda: {"queues": {"pre20": stats}})[0].decode()
    assert 'receiptdb_dsr_requests_due_oldest_seconds{tenant="pre20"}' not in body


def test_the_platform_messages_agree_with_one_record():
    """A DSR platform's messages read as English for one record as for many: "1 record … was … it", not "them"."""
    from receiptdb.dsr import completion_message, deferral_message, erasure_message, unconfirmed_message

    assert erasure_message({"digest": "d1", "counts": {"source": 1},
                            "scope": {"candidates": {"records_not_reached": 1}}}) == (
        "erasure certificate d1: 1 record erased; 1 record where a detector found the subject was not reached: nobody "
        "has confirmed it (`receipt pii candidates --subject` lists it; `receipt pii promote` and a second erasure "
        "reach it)")
    assert unconfirmed_message(1) == (
        "1 record where a detector found the subject isn't in the export: nobody has confirmed it (`receipt pii "
        "candidates --subject` lists it; `receipt pii promote` adds it)")
    assert deferral_message({"records": 1, "holds": [{"id": "h1"}]}) == (
        "1 record about the subject is kept (legal hold h1); it is erased, and this request completed, when nothing "
        "keeps it")
    assert completion_message({"erasures": [{"certificate": "c1", "count": 1, "event": 7, "after_hold": "h1"}]}) == (
        "the deferred erasure is complete: nothing about the subject is held any more; erased by certificate c1 "
        "(1 record, audit event 7)")
