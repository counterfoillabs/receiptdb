"""OneTrust through the DSR target (roadmap M3-24), contract-tested against a stand-in for OneTrust that holds its side
of the documented API (developer.onetrust.com's OpenAPI documents "Privacy Automation - Data Subject Request (DSR)
Automation" and "Platform - Documents", read 2026-10-04): OAuth client credentials, subtasks listed by criteria, the
request read by its reference ID, files uploaded as DSAR attachments linked to the request, the subtask completed with
a comment and those attachments, or marked FAILED."""

import email.parser
import email.policy
import http.server
import json
import threading
import time
import uuid
from urllib.parse import parse_qs, urlsplit

import psycopg
import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from receiptdb import Ledger, onetrust  # noqa: E402
from receiptdb.onetrust import OneTrust, Task, config_errors, export_files  # noqa: E402
from receiptdb.server import create_app  # noqa: E402
from tests.test_dsr import ALICE, BOB, seed, unconfirmed  # noqa: E402

KEY = "test-key"
SCHEMA = "receipt_test_onetrust"
ERASE, ACCESS = "Delete My Data", "Access My Data"
# The documented values the stand-in holds the client to.
CRITERIA = {"RequestType", "SubjectType", "Organization", "SystemName", "SubtaskStatus", "SubtaskType", "OpenRequests",
            "SubtaskDateCreated", "SubtaskDateUpdated", "RequestDeadline", "RequestDateCreated", "currentRequestStage",
            "subtaskCreatedStage", "language", "IncludeChildOrgs", "ExactSystemNameMatch"}
CRITERIA_STATUSES = {"Open", "Not Run", "Assigned", "Unassigned", "In Progress", "Processing", "Ready for Review",
                     "Completed", "Failed", "Deleted", "Rejected"}
STATUSES = {"IN_PROGRESS", "FAILED", "COMPLETED", "REJECTED"}
FILE_LIMIT = 64 * 1024 * 1024


class OneTrustStandIn:
    """OneTrust's side: the token endpoint, the subtasks and requests, the attachments; every call recorded."""

    def __init__(self):
        self.calls: list[dict] = []
        self.subtasks: dict[str, dict] = {}
        self.requests: dict[str, dict] = {}  # by reference ID
        self.files: dict[str, dict] = {}  # by Id: name, meta, content
        self.tokens: set[str] = set()
        self.down = False  # every API call but the token's answers 503
        self.refuse: dict[str, int] = {}  # a path's prefix → the status it answers
        ot = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def _answer(self, status, body=None):
                data = b"" if body is None else json.dumps(body).encode()
                self.send_response(status)
                self.send_header("content-type", "application/json")
                self.send_header("content-length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def _handle(self):
                n = int(self.headers.get("content-length") or 0)
                raw = self.rfile.read(n) if n else b""
                u = urlsplit(self.path)
                call = {"method": self.command, "path": u.path, "query": parse_qs(u.query),
                        "headers": dict(self.headers), "raw": raw}
                ot.calls.append(call)
                if u.path == "/api/access/v1/oauth/token" and self.command == "POST":
                    form = parse_qs(raw.decode())
                    assert self.headers["content-type"].startswith("application/x-www-form-urlencoded")
                    if form != {"grant_type": ["client_credentials"], "client_id": ["cid"],
                                "client_secret": ["csecret"]}:
                        return self._answer(401, {"error": "invalid_client"})
                    token = uuid.uuid4().hex
                    ot.tokens.add(token)
                    return self._answer(200, {"access_token": token, "token_type": "bearer", "expires_in": 3599,
                                              "scope": "DSAR_WRITE ATTACHMENT"})
                if self.headers.get("authorization", "").removeprefix("Bearer ") not in ot.tokens:
                    return self._answer(401)
                if ot.down:
                    return self._answer(503)
                for prefix, status in ot.refuse.items():
                    if u.path.startswith(prefix):
                        return self._answer(status, {"message": "refused"})
                return self._route(call, u.path)

            def _route(self, call, path):
                parts = path.strip("/").split("/")
                if self.command == "POST" and path == "/api/datasubject/v3/subtasks":
                    criteria = json.loads(call["raw"])
                    assert set(criteria) <= CRITERIA, set(criteria) - CRITERIA
                    assert set(criteria.get("SubtaskStatus", [])) <= CRITERIA_STATUSES
                    page, size = int(call["query"]["page"][0]), int(call["query"]["size"][0])
                    assert 1 <= size <= 500
                    wanted = {s.upper().replace(" ", "_") for s in criteria.get("SubtaskStatus", [])}
                    rows = [s for s in ot.subtasks.values() if not wanted or s["subTaskStatus"] in wanted
                            or (s["subTaskStatus"] == "UNASSIGNED" and "UNASSIGNED" in wanted)]
                    return self._answer(200, rows[page * size:(page + 1) * size])
                if self.command == "GET" and parts[:4] == ["api", "datasubject", "v2", "requestqueues"] \
                        and parts[5:6] == ["language"]:
                    req = ot.requests.get(parts[4])
                    return self._answer(200, req) if req else self._answer(404)
                if self.command == "POST" and path == "/api/document/v2/attachments":
                    msg = email.parser.BytesParser(policy=email.policy.default).parsebytes(
                        b"content-type: " + self.headers["content-type"].encode() + b"\r\n\r\n" + call["raw"])
                    parts_ = {p.get_param("name", header="content-disposition"): p for p in msg.iter_parts()}
                    assert set(parts_) == {"file", "attachment"}
                    meta = json.loads(parts_["attachment"].get_content())
                    content = parts_["file"].get_payload(decode=True)
                    assert len(content) <= FILE_LIMIT
                    assert meta["Type"] == 30 and len(meta.get("RefIds", [])) <= 1
                    assert meta["FileName"].rsplit(".", 1)[1] in ("pdf", "doc", "docx", "txt", "png", "jpg", "jpeg",
                                                                   "csv")
                    fid = str(uuid.uuid4())
                    ot.files[fid] = {"name": meta["FileName"], "meta": meta, "content": content}
                    return self._answer(201, {"Id": fid, "Name": meta.get("Name"), "FileName": meta["FileName"],
                                              "FileSize": len(content), "FileType": "txt"})
                if self.command == "PUT" and parts[:4] == ["api", "datasubject", "v2", "subtasks"]:
                    st = ot.subtasks.get(parts[4])
                    if st is None:
                        return self._answer(404)
                    body = json.loads(call["raw"])
                    if parts[5:] == ["complete"]:
                        assert isinstance(body["comment"], str) and 1 <= len(body["comment"]) <= 1_500_000
                        for a in body.get("attachments", []):
                            assert a["fileId"] in ot.files and ot.files[a["fileId"]]["name"] == a["fileName"]
                        st["subTaskStatus"] = "COMPLETED" if body.get("markAsComplete") else st["subTaskStatus"]
                        st["completion"] = body
                        return self._answer(200)
                    if parts[5:] == ["status"]:
                        assert body["status"] in STATUSES
                        st["subTaskStatus"], st["completion"] = body["status"], body
                        return self._answer(200, True)
                return self._answer(404)

            do_GET = do_POST = do_PUT = _handle

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def add(self, types=(ERASE,), email_="alice@example.com", name="ReceiptDB", test=False) -> dict:
        """A request with an open subtask on it, as the documents give them (a 10-character reference ID)."""
        ref = uuid.uuid4().hex[:10].upper()
        rid, sid = str(uuid.uuid4()), str(uuid.uuid4())
        self.requests[ref] = {"requestQueueRefId": ref, "requestQueueId": rid, "firstName": "Alice",
                              "email": email_, "requestTypes": list(types), "subjectTypes": ["Customer"],
                              "status": "In Progress", "legalDeadLineInfo": {"testRequest": test}}
        self.subtasks[sid] = {"subTaskId": sid, "subTaskName": name, "subTaskStatus": "OPEN",
                              "subTaskType": "MANUAL", "requestQueueRefId": ref, "requestQueueId": rid,
                              "requestTypes": list(types), "subjectTypes": ["Customer"]}
        return self.subtasks[sid]

    def attachments(self, st: dict) -> list[dict]:
        return [self.files[a["fileId"]] for a in st.get("completion", {}).get("attachments", [])]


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
def ot():
    s = OneTrustStandIn()
    yield s
    s.server.shutdown()


def _env(monkeypatch, ot):
    monkeypatch.setenv("RECEIPTDB_ONETRUST_URL", ot.url)
    monkeypatch.setenv("RECEIPTDB_ONETRUST_CLIENT_ID", "cid")
    monkeypatch.setenv("RECEIPTDB_ONETRUST_CLIENT_SECRET", "csecret")
    monkeypatch.setenv("RECEIPTDB_ONETRUST_ERASURE_TYPES", f"{ERASE}, Right to be Forgotten")
    monkeypatch.setenv("RECEIPTDB_ONETRUST_ACCESS_TYPES", ACCESS)


@pytest.fixture
def poller(led, ot, monkeypatch):
    """The server's poller, its thread stopped (it may have passed once first: nothing waits then), run a pass at a
    time."""
    _env(monkeypatch, ot)
    app = create_app(schema=SCHEMA, api_key=KEY)
    with TestClient(app):
        p = app.state.onetrust
        p.stop()
        p.stopping.clear()
        yield p


def events(led, op):
    return led.conn.execute("SELECT id, detail FROM events WHERE op = %s ORDER BY id", (op,)).fetchall()


# ------------------------------------------------------------------ erasure and access


def test_an_erasure_is_done_its_certificate_attached_and_the_subtask_completed(poller, ot, led):
    a, b, summary, answer = seed(led)
    st = ot.add()
    out = poller.pass_once()
    assert out.completed == [st["subTaskId"]] and not out.unavailable
    assert st["subTaskStatus"] == "COMPLETED"
    [cert_file] = ot.attachments(st)
    assert cert_file["meta"]["RefIds"] == [st["requestQueueId"]] and cert_file["meta"]["IsInternal"] is True
    cert = json.loads(cert_file["content"])
    assert cert["scope"]["dsr_request"] == st["requestQueueRefId"]
    assert cert["subject_certificate"]["scope"]["dsr_request"] == st["requestQueueRefId"]
    assert cert["digest"] in st["completion"]["comment"]
    assert not led.holds_subject(ALICE) and led.holds_subject(BOB)
    [erase] = events(led, "erase")
    assert erase["detail"]["by"] == "service:onetrust" and erase["detail"]["dsr_request"] == st["requestQueueRefId"]
    # A completed subtask isn't listed again: the next pass does nothing.
    assert poller.pass_once().completed == []


def test_an_access_request_attaches_the_subjects_records(poller, ot, led):
    seed(led)
    st = ot.add(types=(ACCESS,))
    poller.pass_once()
    assert st["subTaskStatus"] == "COMPLETED"
    [export] = ot.attachments(st)
    records = json.loads(export["content"])
    contents = json.dumps(records)
    assert "Alice's support ticket" in contents and "Bob's HR note" not in contents
    assert "bob@example.com" not in contents
    assert f"{len(records)} records exported in 1 file" in st["completion"]["comment"]
    assert led.holds_subject(ALICE)  # access erases nothing


def test_an_access_export_names_the_unconfirmed_records(poller, ot, led, caplog):
    """CH-6: the records a detector linked to the subject that nobody confirmed aren't in the export; the subtask's
    comment and the log say how many, and where they are listed."""
    import logging
    seed(led)
    rid = unconfirmed(led)
    st = ot.add(types=(ACCESS,))
    with caplog.at_level(logging.WARNING, logger="receiptdb.onetrust"):
        poller.pass_once()
    assert st["subTaskStatus"] == "COMPLETED"
    assert rid not in json.dumps(json.loads(ot.attachments(st)[0]["content"]))
    comment = st["completion"]["comment"]
    assert "1 record where a detector found the subject isn't in the export" in comment
    assert "receipt pii candidates --subject" in comment
    assert any("detector found the subject" in m.getMessage() for m in caplog.records)


def test_a_request_of_both_types_exports_then_erases(poller, ot, led):
    seed(led)
    st = ot.add(types=(ACCESS, "right to be forgotten"))  # names compared without case
    poller.pass_once()
    export, cert_file = ot.attachments(st)
    assert "Alice's support ticket" in export["content"].decode()
    assert json.loads(cert_file["content"])["committed"] is True
    assert not led.holds_subject(ALICE)


def test_a_test_request_erases_nothing(poller, ot, led):
    seed(led)
    st = ot.add(test=True)
    poller.pass_once()
    assert json.loads(ot.attachments(st)[0]["content"])["committed"] is False
    assert "a test request, so nothing was erased" in st["completion"]["comment"]
    assert led.holds_subject(ALICE)


def test_a_subject_nothing_names_completes_with_nothing_attached(poller, ot, led):
    seed(led)
    st = ot.add(email_="nobody@example.com", types=(ERASE, ACCESS))
    poller.pass_once()
    assert st["subTaskStatus"] == "COMPLETED" and ot.attachments(st) == []
    comment = st["completion"]["comment"]
    assert "nothing held about the subject to export" in comment and "nothing names the subject" in comment
    assert events(led, "erase") == []


# ------------------------------------------------------------------ an erasure a hold or a retention requirement defers


def subtask_calls(ot, st) -> list[dict]:
    return [c for c in ot.calls if c["path"].startswith(f"/api/datasubject/v2/subtasks/{st['subTaskId']}")]


def test_a_held_erasure_leaves_the_subtask_open_until_the_hold_is_released(poller, ot, led):
    """M3-34 (AY-2): OneTrust isn't told "done" while records are held. The subtask keeps the certificate and a
    comment naming what keeps the records, stays open, and later passes write nothing (no certificate, no event, no
    call to the subtask); once the hold's release completes the erasure, the next pass completes the subtask, naming
    the certificate that did it."""
    a, b, summary, answer = seed(led)
    hold = led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    st = ot.add()
    ref = st["requestQueueRefId"]
    out = poller.pass_once()
    assert out.deferred == [st["subTaskId"]] and out.completed == []
    assert st["subTaskStatus"] == "OPEN" and st["completion"]["markAsComplete"] is False
    [cert_file] = ot.attachments(st)
    cert = json.loads(cert_file["content"])
    assert cert["held"] and cert["scope"]["dsr_request"] == ref
    comment = st["completion"]["comment"]
    assert cert["digest"] in comment and f"legal hold {hold['id']}" in comment and "Doe v. Acme" not in comment
    assert "completed, when nothing keeps them" in comment
    [waiting] = led.dsr_requests()
    assert waiting["request_id"] == ref and waiting["platform"] == "onetrust" and waiting["notified_at"]
    assert waiting["subject_hash"] == led.hasher.keyed(ALICE) and waiting["records"] == len(cert["held"])

    calls, erases = len(subtask_calls(ot, st)), len(events(led, "erase"))
    for _ in range(2):
        out = poller.pass_once()
        assert out.deferred == out.completed == [] and not out.errored
    assert len(subtask_calls(ot, st)) == calls and len(events(led, "erase")) == erases

    released = led.release_hold(hold["id"], "matter closed")
    [done] = released["completed_erasures"]
    assert done["scope"]["dsr_request"] == ref and done["scope"]["after_hold"] == hold["id"]
    assert led.dsr_requests() == []
    assert poller.pass_once().completed == [st["subTaskId"]]
    assert st["subTaskStatus"] == "COMPLETED" and st["completion"]["markAsComplete"] is True
    assert f"certificate {done['id']}" in st["completion"]["comment"]
    assert "nothing about the subject is held any more" in st["completion"]["comment"]
    request = led.dsr_request(ref)
    assert request["completed_at"] and request["reported_at"]
    assert [e["certificate"] for e in request["erasures"]] == [cert["id"], done["id"]]
    # Once complete, the request keeps only the subject's hash.
    assert led.conn.execute("SELECT subject FROM dsr_requests").fetchone()["subject"] == led.hasher.keyed(ALICE)
    assert poller.pass_once().completed == []


def test_a_retention_deferral_completes_when_the_requirement_no_longer_keeps_the_records(poller, ot, led):
    seed(led)
    q = led.place_retention_requirement("source", 30, authority="SEC 17a-4", reason="books and records")
    st = ot.add()
    assert poller.pass_once().deferred == [st["subTaskId"]]
    assert "retention requirement SEC 17a-4 until" in st["completion"]["comment"]
    [waiting] = led.dsr_requests()
    assert waiting["retention"][0]["id"] == q["id"] and waiting["due"] == 0
    led.retire_retention_requirement(q["id"], "placed on the wrong kind", retired_by="compliance")
    assert led.dsr_requests()[0]["due"] == waiting["records"]  # nothing keeps them: the next run erases them
    assert poller.pass_once().completed == []  # still held until `receipt retention` runs
    [done] = led.complete_deferred_erasures()
    assert done.scope["dsr_request"] == st["requestQueueRefId"] and done.scope["after_retention"] is True
    assert poller.pass_once().completed == [st["subTaskId"]]
    assert f"certificate {done.id}" in st["completion"]["comment"]


def test_a_deferred_request_of_both_types_exports_once(poller, ot, led):
    seed(led)
    hold = led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    st = ot.add(types=(ACCESS, ERASE))
    poller.pass_once()
    export, cert_file = ot.attachments(st)
    assert "Alice's support ticket" in export["content"].decode()
    led.release_hold(hold["id"], "matter closed")
    poller.pass_once()
    assert st["subTaskStatus"] == "COMPLETED" and ot.attachments(st) == []  # no second export
    assert "records exported" not in st["completion"]["comment"]


def test_a_deferral_note_lost_with_the_process_is_written_on_the_next_pass(poller, ot, led):
    seed(led)
    led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    st = ot.add()
    ot.refuse["/api/document/v2/attachments"] = 503
    assert poller.pass_once().unavailable
    poller.unreported.clear()  # a restart
    del ot.refuse["/api/document/v2/attachments"]
    assert poller.pass_once().deferred == [st["subTaskId"]]
    [erase] = events(led, "erase")  # erased once: the second pass found everything held already
    assert st["subTaskStatus"] == "OPEN" and f"audit event {erase['id']}" in st["completion"]["comment"]
    assert led.dsr_request(st["requestQueueRefId"])["notified_at"]


def test_a_test_request_against_a_held_subject_completes(poller, ot, led):
    seed(led)
    led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    st = ot.add(test=True)
    poller.pass_once()
    assert st["subTaskStatus"] == "COMPLETED" and led.dsr_requests() == []


def test_a_both_types_request_whose_deferral_note_was_lost_is_exported_on_the_next_pass(poller, ot, led):
    """Review AZ-1: the export is skipped on the passes after the one that told OneTrust of the deferral, not after
    one whose report was lost with the process: OneTrust had got nothing, and the subtask would have completed later
    with no export at all."""
    seed(led)
    hold = led.place_hold("Doe v. Acme", subject=ALICE, reason="litigation")
    st = ot.add(types=(ACCESS, ERASE))
    ot.refuse["/api/document/v2/attachments"] = 503
    assert poller.pass_once().unavailable
    poller.unreported.clear()  # a restart
    del ot.refuse["/api/document/v2/attachments"]
    assert poller.pass_once().deferred == [st["subTaskId"]]
    [export] = ot.attachments(st)
    assert export["name"].startswith("receiptdb-access-") and "Alice's support ticket" in export["content"].decode()
    assert "records exported" in st["completion"]["comment"] and "audit event" in st["completion"]["comment"]
    led.release_hold(hold["id"], "matter closed")
    assert poller.pass_once().completed == [st["subTaskId"]]
    assert ot.attachments(st) == []  # told once: no second export


# ------------------------------------------------------------------ what isn't done


def test_an_unmapped_request_type_is_marked_failed_never_completed(poller, ot, led):
    seed(led)
    st = ot.add(types=("Do Not Sell",))
    out = poller.pass_once()
    assert out.failed == [st["subTaskId"]] and st["subTaskStatus"] == "FAILED"
    assert "Do Not Sell" in st["completion"]["comment"] and "RECEIPTDB_ONETRUST_ERASURE_TYPES" in \
        st["completion"]["comment"]
    assert led.holds_subject(ALICE)
    assert poller.pass_once().failed == []  # a FAILED subtask isn't listed again


def test_a_request_without_an_email_is_marked_failed(poller, ot, led):
    seed(led)
    st = ot.add(email_="")
    poller.pass_once()
    assert st["subTaskStatus"] == "FAILED" and "no email" in st["completion"]["comment"]


def test_only_subtasks_with_the_configured_name_are_taken_across_pages(poller, ot, led, monkeypatch):
    monkeypatch.setattr(onetrust, "PAGE_SIZE", 2)
    seed(led)
    ours = [ot.add(types=(ACCESS,)) for _ in range(3)]
    other = ot.add(name="Salesforce deletion")
    ot.calls.clear()  # the server thread's first pass, before the fixture stopped it
    assert sorted(poller.pass_once().completed) == sorted(s["subTaskId"] for s in ours)
    assert other["subTaskStatus"] == "OPEN"
    pages = [c["query"]["page"] for c in ot.calls if c["path"] == "/api/datasubject/v3/subtasks"]
    assert pages == [["0"], ["1"], ["2"]]


# ------------------------------------------------------------------ OneTrust's failures


def test_onetrust_down_after_an_erasure_reports_the_same_certificate_next_pass(poller, ot, led):
    seed(led)
    st = ot.add()
    ot.refuse["/api/document/v2/attachments"] = 503
    out = poller.pass_once()
    assert out.unavailable and "503" in out.unavailable and st["subTaskStatus"] == "OPEN"
    assert not led.holds_subject(ALICE)  # the erasure committed before the report
    del ot.refuse["/api/document/v2/attachments"]
    assert poller.pass_once().completed == [st["subTaskId"]]
    cert = json.loads(ot.attachments(st)[0]["content"])
    assert cert["digest"] in st["completion"]["comment"]
    assert len(events(led, "erase")) == 1  # erased once


def test_a_report_lost_with_the_process_cites_the_erase_event(poller, ot, led):
    seed(led)
    st = ot.add()
    ot.refuse["/api/document/v2/attachments"] = 503
    poller.pass_once()
    assert not led.holds_subject(ALICE)
    poller.unreported.clear()  # a restart
    del ot.refuse["/api/document/v2/attachments"]
    poller.pass_once()
    [erase] = events(led, "erase")
    assert st["subTaskStatus"] == "COMPLETED" and ot.attachments(st) == []
    assert f"audit event {erase['id']}" in st["completion"]["comment"]


def test_a_result_for_a_subtask_closed_elsewhere_is_dropped(poller, ot, led):
    """AJ-2: a result kept for the next pass, whose subtask another replica (or a hand in OneTrust) completed
    meanwhile, is never asked for again: dropped, not held in memory for the process's life."""
    seed(led)
    st = ot.add(types=(ACCESS, ERASE))
    ot.refuse["/api/document/v2/attachments"] = 503
    poller.pass_once()
    assert set(poller.unreported) == {st["subTaskId"]}
    del ot.refuse["/api/document/v2/attachments"]
    st["subTaskStatus"] = "COMPLETED"  # by hand, in OneTrust
    out = poller.pass_once()
    assert poller.unreported == {} and out.completed == [] and ot.attachments(st) == []


def test_a_handler_error_on_one_subtask_doesnt_hold_the_later_ones(poller, ot, led, caplog, monkeypatch):
    """AJ-1: the ledger's side failing for one request (a cascade timeout, say) leaves that subtask for the next pass
    and goes on to the next; before, it ended the pass, and since the list is oldest first, the same request stopped
    every later one on every poll."""
    seed(led)
    first, second = ot.add(email_="alice@example.com"), ot.add(email_="bob@example.com")
    erase, failing = poller.erase, [True]

    def flaky(ledger, subject, reason, request_id, dry_run):
        if subject == ALICE and failing[0]:
            raise RuntimeError("erase exceeded the cascade ceiling")
        return erase(ledger, subject, reason, request_id, dry_run)

    monkeypatch.setattr(poller, "erase", flaky)
    out = poller.pass_once()
    assert out.errored == [first["subTaskId"]] and out.completed == [second["subTaskId"]]
    assert first["subTaskStatus"] == "OPEN" and second["subTaskStatus"] == "COMPLETED"
    assert led.holds_subject(ALICE) and not led.holds_subject(BOB)
    assert "cascade ceiling" in caplog.text and "tried again next poll" in caplog.text
    failing[0] = False
    assert poller.pass_once().completed == [first["subTaskId"]]
    assert not led.holds_subject(ALICE)


def test_a_refused_completion_leaves_the_subtask_and_goes_on_to_the_next(poller, ot, led, caplog):
    seed(led)
    first = ot.add(types=(ACCESS,))
    second = ot.add(types=(ACCESS,))
    ot.refuse[f"/api/datasubject/v2/subtasks/{first['subTaskId']}/complete"] = 400
    out = poller.pass_once()
    assert out.rejected == [first["subTaskId"]] and out.completed == [second["subTaskId"]]
    assert first["subTaskStatus"] == "OPEN"
    assert "OneTrust refused a call" in caplog.text


def test_a_revoked_token_is_renewed_once(poller, ot, led):
    seed(led)
    poller.pass_once()
    ot.tokens.clear()  # revoked
    st = ot.add(types=(ACCESS,))
    assert poller.pass_once().completed == [st["subTaskId"]]
    assert len([c for c in ot.calls if c["path"] == "/api/access/v1/oauth/token"]) == 2


def test_bad_client_credentials_stop_the_pass(poller, ot, led):
    poller.onetrust.client_secret = "wrong"
    poller.onetrust._token = None
    out = poller.pass_once()
    assert out.refused and "401" in out.refused and "_CLIENT_SECRET" in out.refused
    assert not out.unavailable and not out.ok  # told apart from an outage (AY-6)


# ------------------------------------------------------------------ the server's thread, the lock, the settings


def test_the_servers_poller_completes_a_waiting_subtask(led, ot, monkeypatch):
    seed(led)
    st = ot.add()
    _env(monkeypatch, ot)
    with TestClient(create_app(schema=SCHEMA, api_key=KEY)):
        deadline = time.monotonic() + 15
        while st["subTaskStatus"] != "COMPLETED" and time.monotonic() < deadline:
            time.sleep(0.1)
    assert st["subTaskStatus"] == "COMPLETED"


def test_the_poller_is_in_status_and_metrics_and_says_when_its_credentials_are_refused(led, ot, monkeypatch, caplog):
    """AY-6: a rotated client secret made every pass log "trying again in 60s" and nothing else, with no metric and
    nothing in /v1/status. The pass is now recorded in the default schema (every replica reads the same), a refusal of
    the client is logged as an error and named, and the success age is a metric the chart alerts on."""
    seed(led)
    _env(monkeypatch, ot)
    monkeypatch.setenv("RECEIPTDB_ONETRUST_CLIENT_SECRET", "rotated")
    app = create_app(schema=SCHEMA, api_key=KEY)
    with TestClient(app) as client:
        client.headers["Authorization"] = f"Bearer {KEY}"
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline and (client.get("/v1/status").json()["onetrust"]["outcome"] != "refused"):
            time.sleep(0.1)
        p = app.state.onetrust
        p.stop()
        p.stopping.clear()  # run a pass at a time from here
        st = client.get("/v1/status").json()["onetrust"]
        assert st["outcome"] == "refused" and "401" in st["error"] and "_CLIENT_SECRET" in st["error"]
        assert st["last_success_at"] is None and st["success_age_seconds"] >= 0 and st["running"] is False
        assert st["interval_seconds"] == p.interval
        assert "OneTrust refused ReceiptDB's client" in caplog.text
        metrics = client.get("/metrics").text
        assert "receiptdb_onetrust_success_age_seconds " in metrics and 'receiptdb_onetrust_polls_total{outcome="refused"}' in metrics

        p.onetrust.client_secret, p.onetrust._token = "csecret", None  # the secret fixed
        sub = ot.add()
        out = p.pass_once()
        p.observe(out, 0.01)
        st = client.get("/v1/status").json()["onetrust"]
        assert st["outcome"] == "ok" and st["error"] is None and st["last_success_at"] == st["last_pass_at"]
        assert st["last"] == {"completed": 1, "deferred": 0, "failed": 0, "rejected": 0, "errored": 0}
        assert sub["subTaskStatus"] == "COMPLETED"
        assert 'receiptdb_onetrust_subtasks_total{outcome="completed"}' in client.get("/metrics").text

        ot.down = True  # OneTrust down: told apart from a refusal, and not a success
        p.observe(p.pass_once(), 0.01)
        st2 = client.get("/v1/status").json()["onetrust"]
        assert st2["outcome"] == "unavailable" and "503" in st2["error"]
        assert st2["last_success_at"] == st["last_success_at"]


def test_a_subtask_not_done_makes_a_partial_pass_not_a_success(poller, ot, led, monkeypatch):
    seed(led)
    ot.add()

    def failing(*a):
        raise RuntimeError("erase exceeded the cascade ceiling")

    monkeypatch.setattr(poller, "erase", failing)
    # The server's thread may have passed once (no subtask then: a success) before the fixture stopped it, so this
    # pass leaves `last_success_at` where it was, not necessarily unset (G-21).
    before = onetrust.status(led.conn, poller.interval)["last_success_at"]
    out = poller.pass_once()
    assert out.errored and not out.ok
    poller.observe(out, 0.01)
    st = onetrust.status(led.conn, poller.interval)
    assert st["outcome"] == "partial" and "1 subtask not done" in st["error"] and st["last_success_at"] == before


def test_one_replica_polls_at_a_time(poller, led):
    with poller.lock() as held:
        assert held
        with poller.lock() as second:
            assert not second


def test_export_files_stay_under_the_limit(monkeypatch):
    monkeypatch.setattr(onetrust, "FILE_LIMIT", 200)
    records = [{"id": str(i), "content": "x" * 60} for i in range(7)]
    files = export_files(Task(subtask_id="s", ref="ABC", request_id="r"), records)
    assert len(files) > 1 and all(len(c) <= 200 for _, c in files)
    assert [r for _, c in files for r in json.loads(c)] == records
    assert files[0][0] == "receiptdb-access-ABC-1.txt"


def test_config_errors():
    assert config_errors({}) == []
    errors = config_errors({"RECEIPTDB_ONETRUST_URL": "app.onetrust.com", "RECEIPTDB_ONETRUST_SUBJECT": "x"})
    assert any("http:// or https://" in e for e in errors)
    assert any("CLIENT_ID" in e for e in errors) and any("ERASURE_TYPES" in e for e in errors)
    assert any("{value}" in e for e in errors)
    ok = {"RECEIPTDB_ONETRUST_URL": "https://app-eu.onetrust.com", "RECEIPTDB_ONETRUST_CLIENT_ID": "a",
          "RECEIPTDB_ONETRUST_CLIENT_SECRET": "b", "RECEIPTDB_ONETRUST_ACCESS_TYPES": ACCESS}
    assert config_errors(ok) == []
    assert OneTrust("https://x.example/", "a", "b", access_types=ACCESS).url == "https://x.example"
