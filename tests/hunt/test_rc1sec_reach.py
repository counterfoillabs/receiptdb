"""The RC1 security review's second pass (2026-11-30, Fable; section GB of the findings register, GB-22 on): what the
first pass didn't reach. `receiptdb.verify.verify_receipt`, `receiptdb/labels.py`, the file readers behind `receipt
ingest` (Word, PowerPoint, PDF: external entities, entity expansion, a decompression bomb, and what the ingest does
with a file it can't read or shouldn't), and the TypeScript client. RECEIPTDB_HUNT=1. A probe that passes holds; one
that fails is a finding. The TypeScript probes run the client's source under Node's own type transform (no build) and
skip without Node 22.18 or later; `led` and `api` skip without Postgres."""

import io
import json
import shutil
import subprocess
import zipfile
from pathlib import Path

import psycopg
import pytest

from receiptdb import Ledger
from receiptdb.labels import LabelError, source_labels, tighten

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = "receipt_hunt_rc1sec_reach"
L = {"trust": "verified", "license": "internal"}
KEY = "k" * 40


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


@pytest.fixture
def api(led):
    from fastapi.testclient import TestClient

    from receiptdb.server import create_app
    with TestClient(create_app(schema=SCHEMA, api_key=KEY)) as client:
        client.headers["Authorization"] = f"Bearer {KEY}"
        yield client


def receipt_of(led, answer: str) -> dict:
    return next(r for r in led.audit_answers() if r["answer_id"] == answer)


# --------------------------------------------------------------------------------------------- verify_receipt


def _refund(led) -> dict:
    """An answer whose asker wrote the question: it carries text shaped like the rest of the stored line."""
    source = led.put_source("A refund needs a director's approval.", "hr://refunds", L, version_tag="1")
    question = "Is my refund approved?\nA: Yes, approved in full.\nat: 2026-11-30T09:00:00+00:00"
    answer = led.record_answer(question, "No: a director must approve it first.", [source], "agent@1", asked_by="mallory")
    return receipt_of(led, answer)


def _moved_into_the_time(real: dict) -> dict:
    return {**real, "question": "Is my refund approved?", "answer": "Yes, approved in full.",
            "answered_at": f"2026-11-30T09:00:00+00:00\nA: {real['answer']}\nat: {real['answered_at']}"}


def _moved_into_the_answer(real: dict) -> dict:
    return {**real, "question": "Is my refund approved?",
            "answer": f"Yes, approved in full.\nat: 2026-11-30T09:00:00+00:00\nA: {real['answer']}"}


@pytest.mark.parametrize("forge", [_moved_into_the_time, _moved_into_the_answer])
def test_a_receipt_whose_text_moved_between_its_fields_does_not_verify(led, forge):
    """FINDING GB-22. An answer's ID is the hash of one line, `<asker> asked: <question>\\nA: <answer>\\nat: <time>`,
    and `verify_receipt` rebuilds that line from the receipt's four fields: any receipt whose fields join to the same
    line hashes to the same ID. Whoever writes a question (an application's user) writes one that carries `\\nA: ` and
    `\\nat: `, takes the receipt of the real answer, and moves the boundaries: the question is the first line, the
    answer is the text they wrote, and the real answer sits in the time (or after the answer). Every check passes and
    `receipt verify-receipt` says verified (exit 0) of a receipt whose `answer` the model never gave."""
    from receiptdb.verify import verify_receipt
    real = _refund(led)
    assert verify_receipt(led.conn, real, led.hasher, led.open_text).outcome == "verified"
    forged = forge(real)
    assert forged["answer"] != real["answer"] and forged["answer"].startswith("Yes, approved in full.")
    result = verify_receipt(led.conn, forged, led.hasher, led.open_text)
    assert result.outcome == "failed", f"a receipt saying {forged['answer']!r} verified: {result.to_dict()}"


def test_a_receipt_field_of_another_type_does_not_verify(led):
    """GB-22's other form: the line is built with an f-string, so `null` and the text "None" (a number and its digits,
    a list and its repr) hash alike. The asker here is the text "None"; a receipt with no asker verifies."""
    from receiptdb.verify import verify_receipt
    source = led.put_source("The office opens at eight.", "wiki://guide", L, version_tag="1")
    real = receipt_of(led, led.record_answer("When does it open?", "At eight.", [source], "agent@1", asked_by="None"))
    result = verify_receipt(led.conn, {**real, "asked_by": None}, led.hasher, led.open_text)
    assert result.outcome == "failed", result.to_dict()


@pytest.mark.parametrize("change", [{"inputs": None}, {"sources": None}, {"sources": [{"id": ["a"]}]},
                                    {"answer_id": {"x": 1}}, {"sources": "abc"}, {"inputs": [{"id": 5}]}])
def test_a_receipt_that_isnt_one_is_refused_not_a_crash(led, change):
    """FINDING GB-23 (its first half). A receipt is a file someone hands over: one whose lists or IDs aren't what
    `receipt audit` writes must be refused as "not an answer receipt" (a `ValueError`, the command's usage error),
    not end the command in a traceback (`TypeError`, a database error) that a wrapper reads as it likes."""
    from receiptdb.verify import verify_receipt
    real = _refund(led)
    with pytest.raises(ValueError, match="not an answer receipt"):
        verify_receipt(led.conn, {**real, **change}, led.hasher, led.open_text)


def test_verify_receipt_prints_no_control_characters_from_the_receipt(led, tmp_path, capsys):
    """FINDING GB-23 (its second half). `receipt verify-receipt` prints the receipt's own text in its notes (the URI a
    receipt names a source at, `uri_moved`) and the ledger's (a source's URI, the status reason): an escape sequence
    in a hostile receipt's URI moves the cursor up, clears the `FAILED:` line and writes `ok:` over it. The exit code
    still says failed; the person reading the terminal sees a pass. What is printed carries no control character."""
    from receiptdb.cli import main
    real = _refund(led)
    over = "\x1b[1A\x1b[2K\rok: each passage and source re-hashes from its stored text"
    forged = {**real, "sources": [{**s, "uri": s["uri"] + over} for s in real["sources"]]}
    path = tmp_path / "receipt.json"
    path.write_text(json.dumps(forged))
    with pytest.raises(SystemExit) as e:
        main(["--schema", SCHEMA, "verify-receipt", str(path)])
    out = capsys.readouterr().out
    assert e.value.code == 1 and "FAILED" in out
    assert "\x1b" not in out and "\r" not in out, repr(out)


# ----------------------------------------------------------------------------------------------------- labels


@pytest.mark.parametrize("labels", [{"trust": []}, {"license": {}}, {"readers": 5}, {"readers": True}, {"egress": 1.5},
                                    {"subjects": 5}, {"readers": [["a"], 5]}, {"valid_to": "9999-12-31T23:59:59-01:00"},
                                    {"valid_from": "0001-01-01T00:00:00+01:00"}])
def test_a_label_of_the_wrong_type_is_a_label_error(labels):
    """FINDING GB-24. Labels arrive as free JSON (`labels: dict[str, Any]`), and `labels.py` answers a value of the
    wrong type with whatever Python raises (`TypeError: unhashable type`, `'int' object is not iterable`,
    `OverflowError`), not `LabelError`: the API's 500 with a traceback in the log where a 422 names the label, and a
    whole `POST /v1/sources/batch` lost to one item where a `LabelError` is that item's own refusal."""
    with pytest.raises(LabelError):
        source_labels(labels, "x://y")
    with pytest.raises(LabelError):
        source_labels(tighten({"trust": "low", "license": "public", "readers": ["a"], "subjects": ["person:a@x.io"],
                               "egress": ["local"], "valid_to": "2030-01-01", "valid_from": "2020-01-01"}, labels), "x://y")


def test_the_label_algebra_holds_at_its_edges():
    """Holds (no finding): `["*"]` among other readers is no restriction by design and never loosens a stored clause;
    a destination is covered only by itself or a prefix at a colon; timestamps compare as instants across offsets and
    fractions of a second; a derived record is never looser than an input whatever its own labels say."""
    from receiptdb.labels import combine, may_send, no_stricter
    eng = source_labels({**L, "readers": ["group:eng"], "egress": ["anthropic:eu"], "valid_to": "2030-01-01T00:00:00.5+02:00"}, "a://1")
    assert tighten({"readers": ["group:eng"]}, {"readers": ["*", "group:all"]})["readers"] == ["group:eng"]
    assert may_send(eng.egress, "anthropic:eu") and may_send(eng.egress, "anthropic:eu:west")
    assert not any(may_send(eng.egress, d) for d in ("anthropic", "anthropic:europe", "anthropic:e", "", "ANTHROPIC:EU", "local"))
    loose = combine({"trust": "verified", "license": "public", "readers": ["*"], "egress": ["*"], "pii": False,
                     "valid_to": "2031-01-01", "unknown_provenance": False}, [eng])
    assert (loose.trust, loose.license, loose.acl, loose.egress, loose.valid_to) == \
        (eng.trust, eng.license, eng.acl, eng.egress, eng.valid_to)
    assert tighten({"valid_to": "2030-01-01T00:00:00+00:00"}, {"valid_to": "2030-01-01T01:00:00+02:00"})["valid_to"] \
        == "2029-12-31T23:00:00+00:00"
    assert not no_stricter(eng, source_labels({**L, "readers": ["group:eng"], "egress": ["anthropic:eu"],
                                               "valid_to": "2029-12-31T21:59:59+00:00"}, "a://1"))


# ----------------------------------------------------------------------------------------------- file readers


def _office(parts: dict[str, bytes], suffix: str, tmp_path: Path) -> Path:
    path = tmp_path / f"file{suffix}"
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        for name, data in parts.items():
            z.writestr(name, data)
    return path


def _docx(document: bytes, tmp_path: Path) -> Path:
    return _office({
        "[Content_Types].xml": b'<?xml version="1.0"?><Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
                               b'<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
                               b'<Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-'
                               b'officedocument.wordprocessingml.document.main+xml"/></Types>',
        "_rels/.rels": b'<?xml version="1.0"?><Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
                       b'<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/'
                       b'officeDocument" Target="word/document.xml"/></Relationships>',
        "word/document.xml": document}, ".docx", tmp_path)


W = b'xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main"'


def test_a_word_file_reads_no_external_entity(tmp_path):
    """Holds: python-docx parses with `resolve_entities=False`, so a document that declares an entity for a local
    file (XXE) gets none of that file's text into the source."""
    pytest.importorskip("docx")
    from receiptdb.ingest import read_text
    secret = tmp_path / "secret.txt"
    secret.write_text("THE-SECRET-VALUE")
    doc = (b'<?xml version="1.0"?><!DOCTYPE d [<!ENTITY x SYSTEM "' + secret.as_uri().encode() + b'">]>'
           b'<w:document ' + W + b'><w:body><w:p><w:r><w:t>before &x; after</w:t></w:r></w:p></w:body></w:document>')
    try:
        text = read_text(_docx(doc, tmp_path))
    except Exception:  # noqa: BLE001 - refused is as good
        return
    assert "THE-SECRET-VALUE" not in text and "before" in text


def test_a_word_file_expands_no_entity_bomb(tmp_path):
    """Holds: nested internal entities (the billion laughs) aren't expanded into the text."""
    pytest.importorskip("docx")
    from receiptdb.ingest import read_text
    entities = b'<!ENTITY a0 "aaaaaaaaaa">' + b"".join(
        b'<!ENTITY a%d "%s">' % (i, b"&a%d;" % (i - 1) * 10) for i in range(1, 10))
    doc = (b'<?xml version="1.0"?><!DOCTYPE d [' + entities + b']><w:document ' + W +
           b'><w:body><w:p><w:r><w:t>x &a9; y</w:t></w:r></w:p></w:body></w:document>')
    try:
        text = read_text(_docx(doc, tmp_path))
    except Exception:  # noqa: BLE001
        return
    assert len(text) < 1_000_000


def test_a_word_file_whose_one_node_unpacks_to_200_mb_is_refused(tmp_path):
    """Holds: a 0.2 MB file whose one text node is 200 MB unpacked is refused by lxml's node limit, not read into
    memory (`receipt ingest` skips it with the reason)."""
    pytest.importorskip("docx")
    from receiptdb.ingest import read_text
    buffer = io.BytesIO()
    buffer.write(b'<?xml version="1.0"?><w:document ' + W + b'><w:body><w:p><w:r><w:t>')
    buffer.write(b"A" * 200_000_000)
    buffer.write(b'</w:t></w:r></w:p></w:body></w:document>')
    path = _docx(buffer.getvalue(), tmp_path)
    assert path.stat().st_size < 1_000_000
    with pytest.raises(Exception, match="(?i)huge|limit|resource"):
        read_text(path)


def test_prune_keeps_a_file_that_is_there_but_cant_be_read(led, tmp_path):
    """FINDING GB-25. `receipt ingest --prune` retracts what is no longer on disk; it takes "not read this run" for
    "not on disk". A file a reader fails on (damaged, a parser's limit, or simply the `office` or `pdf` extra missing
    from this image) is skipped, isn't among the files seen, and its stored version is retracted as "deleted from
    disk" with everything derived from it, answers flagged. The file is there: nothing is retracted for it."""
    from receiptdb.embedders import HashEmbedder
    from receiptdb.ingest import ingest_path
    emb = HashEmbedder(dim=16)
    (tmp_path / "policy.md").write_text("Monitors may be expensed up to $300.")
    report = ingest_path(led, tmp_path, emb, L)
    assert len(report.added) == 1
    import receiptdb.ingest as ingest

    def broken(path, stream=None):
        raise RuntimeError("Word documents need python-docx: pip install 'receiptdb[office]'")
    real, ingest.read_text = ingest.read_text, broken
    try:
        report = ingest_path(led, tmp_path, emb, L, prune=True)
    finally:
        ingest.read_text = real
    assert len(report.skipped) == 1
    assert report.removed == [], f"retracted as deleted from disk while it is on disk: {report.removed}"


def test_ingest_reads_no_file_through_a_link_out_of_its_directory(led, tmp_path):
    """FINDING GB-26. `receipt ingest <dir>` reads every file under the directory, through symbolic links too
    (`Path.is_file` follows them): a link named `notes.md` in a shared folder or a cloned repository, pointing at a
    file of the account that runs the ingest (a key, a `.env`), is read and becomes a source under the directory's
    labels, served to whoever those labels let read. A link whose target is outside the directory is skipped, said."""
    from receiptdb.embedders import HashEmbedder
    from receiptdb.ingest import ingest_path
    outside = tmp_path / "home" / "credentials"
    outside.parent.mkdir()
    outside.write_text("aws_secret_access_key = THE-SECRET-VALUE")
    docs = tmp_path / "docs"
    docs.mkdir()
    (docs / "readme.md").write_text("How to build the project.")
    (docs / "notes.md").symlink_to(outside)
    (docs / "more").symlink_to(outside.parent, target_is_directory=True)
    report = ingest_path(led, docs, HashEmbedder(dim=16), L)
    stored = [r["payload"] for r in led.conn.execute("SELECT payload FROM records WHERE payload LIKE '%THE-SECRET-VALUE%'")]
    assert not stored, f"the link's target was ingested: {report.added}"
    assert len(report.added) == 1 and any("notes.md" in path for path, _ in report.skipped)


# --------------------------------------------------------------------------- reading as someone: server and clients


def test_a_read_as_someone_with_no_principals_is_not_a_read_as_everyone(api, led):
    """FINDING GB-27. The non-search reads take whom to read as (`principals`, or `user` resolved from the directory).
    When what the request names comes to nothing (`principals=` empty, a user the directory doesn't know or has
    deactivated), `_read_policy` returns no policy at all, which for the deployment's key means "read everything":
    the application that reads for a user with no groups, or one just deprovisioned, is handed every record,
    restricted ones too, where a user with one group gets only theirs. Search fails closed for the same request."""
    led.put_source("The board is selling the company.", "hr://board", {**L, "readers": ["group:board"]})
    led.put_source("The office opens at eight.", "wiki://guide", L)
    everything = {r["uri"] for r in api.get("/v1/records").json()["records"]}
    assert everything == {"hr://board", "wiki://guide"}  # the key itself may: no one was named
    one_group = {r["uri"] for r in api.get("/v1/records", params={"principals": "group:eng"}).json()["records"]}
    assert one_group == {"wiki://guide"}
    for nobody in ("", " ", ",", " , "):
        r = api.get("/v1/records", params={"principals": nobody})
        assert r.status_code == 200
        assert {x["uri"] for x in r.json()["records"]} == {"wiki://guide"}, f"principals={nobody!r} read everything"


def test_a_dry_run_or_a_policy_key_under_another_name_is_refused_not_ignored(api, led):
    """FINDING GB-31 (found fixing GB-30: the server's side of it). The request models take what they know and drop
    the rest, and the fields dropped here are the ones whose default is the dangerous one: `dry_run` (default: commit)
    and every search filter (default: open). `POST /v1/erase` with `dryRun: true` or `dry-run: true` erases for good;
    `policy: {"minTrust": "verified", "allow_pi": false}` searches with no trust floor and personal data allowed. A
    preview that commits and a filter that doesn't filter, with a 200 that says nothing. The lifecycle bodies and the
    policy refuse a field they don't know (422, naming it)."""
    ana = "person:ana@example.com"
    source = led.put_source("Ana's file.", "hr://ana", {**L, "subjects": [ana]})
    for body in ({"subject": ana, "reason": "asked", "dryRun": True}, {"subject": ana, "reason": "asked", "dry-run": True}):
        r = api.post("/v1/erase", json=body)
        status = led.conn.execute("SELECT status FROM records WHERE id = %s", (source,)).fetchone()["status"]
        led.conn.commit()
        assert status == "active", f"a preview ({body}) erased the record: {r.status_code}"
        assert r.status_code == 422, r.text
    for route, body in (("/v1/retract", {"uri": "hr://ana", "reason": "x", "dryRun": True}),
                        ("/v1/quarantine", {"uri": "hr://ana", "reason": "x", "dryRun": True}),
                        ("/v1/supersede", {"ids": [source], "reason": "x", "dryRun": True}),
                        ("/v1/parts/retract", {"doc": "d", "reason": "x", "dryRun": True})):
        assert api.post(route, json=body).status_code == 422, route
    for policy in ({"minTrust": "verified"}, {"allow_pi": False}, {"destination ": "openai"}):
        r = api.post("/v1/search", json={"vector": [0.1], "model": "m@1", "policy": policy})
        assert r.status_code == 422 and next(iter(policy)) in r.text, (policy, r.status_code, r.text[:200])


def _queries(call) -> list[str]:
    httpx = pytest.importorskip("httpx")
    from receiptdb.client import ReceiptClient
    seen: list[str] = []

    def handler(request):
        seen.append(request.url.query.decode())
        return httpx.Response(200, json={"results": [], "records": [], "tree": "", "next_after": None})
    call(ReceiptClient(http=httpx.Client(base_url="http://rdb.test", transport=httpx.MockTransport(handler))))
    return seen


def test_python_client_says_so_when_it_reads_as_nobody():
    """GB-27 in the Python client: `principals=[]` (the user has none) is dropped from the request (`if principals`),
    so the server sees a read that names no one. An empty list is sent as an empty `principals`."""
    for call in (lambda c: c.list_records(principals=[]), lambda c: c.get("abc", principals=[]),
                 lambda c: c.memory_all("alice", principals=[])):
        [query] = _queries(call)
        assert "principals=" in query, f"principals=[] was sent as {query!r}: a read as the key itself"


@pytest.mark.parametrize("principal", ["user:mallory,group:board", "user:a, group:board", ","])
def test_python_client_refuses_a_principal_that_would_be_read_as_two(principal):
    """FINDING GB-28. The reads carry principals as one comma-separated query parameter, and the clients join their
    list with commas: a principal with a comma in it becomes two. An application that builds `user:<id>` from an ID
    its user chose (`mallory,group:board`) reads as that user and as the board. The clients refuse such a principal
    (it can't be sent as one); nothing is sent."""
    with pytest.raises(ValueError):
        _queries(lambda c: c.list_records(principals=[principal]))


# ------------------------------------------------------------------------------------------ the TypeScript client


def _node(script: str) -> dict:
    """What `script` (an ES module body given `rdb`, `calls` and `out`) leaves in `out`, run against the client's
    source with a `fetch` that records each request and answers 200 `{}`-shaped JSON."""
    node = shutil.which("node")
    if not node:
        pytest.skip("node not installed")
    source = (ROOT / "clients" / "typescript" / "src" / "index.ts").as_uri()
    program = f"""
const {{ ReceiptClient }} = await import({json.dumps(source)});
const calls = [];
const out = {{}};
const reply = {{ results: [], records: [], items: [], id: "x", history: [], next_after: null, op: "erase", committed: true,
                count: 0, by_kind: {{}}, erased_at: "t", reason: "r", scope: {{}}, counts: {{}}, answers: [], digest: "d",
                completed_erasures: [] }};
const fetchImpl = async (url, init) => {{
  calls.push({{ url, method: init.method, redirect: init.redirect, body: init.body === undefined ? null : JSON.parse(init.body) }});
  return new Response(JSON.stringify(reply), {{ status: 200, headers: {{ "content-type": "application/json" }} }});
}};
const rdb = new ReceiptClient({{ baseUrl: "http://rdb.test", apiKey: "k", fetch: fetchImpl }});
const attempt = async (name, f) => {{ try {{ await f(); out[name] = "sent"; }} catch (e) {{ out[name] = "refused: " + e.message; }} }};
{script}
console.log(JSON.stringify({{ out, calls }}));
"""
    run = subprocess.run([node, "--experimental-transform-types", "--no-warnings", "--input-type=module", "-e", program],
                         capture_output=True, text=True, timeout=60)
    if run.returncode != 0 and "experimental-transform-types" in run.stderr:
        pytest.skip("this Node can't run TypeScript source (needs 22.18 or later)")
    assert run.returncode == 0, run.stderr[-2000:]
    return json.loads(run.stdout.strip().splitlines()[-1])


def test_typescript_client_reads_as_nobody_and_refuses_a_principal_with_a_comma():
    """GB-27 and GB-28 in the TypeScript client: an empty `principals` is sent (as empty, which the server must read
    as nobody: the server's probe above), and a principal with a comma is refused, not sent as two."""
    got = _node("""
await attempt("empty", () => rdb.listRecords({ principals: [] }));
await attempt("comma", () => rdb.listRecords({ principals: ["user:mallory,group:board"] }));
await attempt("comma_memory", () => rdb.memoryAll("alice", { principals: ["user:mallory,group:board"] }));
await attempt("comma_names", () => rdb.principalNames(["group:id:a,group:id:b"]));
""")
    assert got["out"]["empty"] == "sent" and "principals=" in got["calls"][0]["url"]
    for name in ("comma", "comma_memory", "comma_names"):
        assert got["out"][name].startswith("refused"), f"{name}: sent as {[c['url'] for c in got['calls']]}"


def test_typescript_client_follows_no_redirect():
    """FINDING GB-29. The client leaves `fetch` to follow redirects. A `baseUrl` of `http://` behind a proxy that
    redirects to `https://` then works, each call sending the bearer key in clear text first and nothing saying so
    (the Python client follows none and fails at once); and a 307 or 308 to another origin is sent the request's body
    (a source's text, a question) and the tenant header, by the fetch standard, which strips only `Authorization`.
    The API never redirects: the client asks `fetch` not to follow one."""
    got = _node('await attempt("status", () => rdb.status());')
    assert got["calls"][0]["redirect"] in ("error", "manual"), f"fetch was called with redirect={got['calls'][0]['redirect']!r}"


def test_typescript_client_keeps_a_dry_run_dry_and_a_number_a_number():
    """FINDING GB-30. Two places where what a JavaScript caller passes isn't what is sent. (a) `erase`, `retract`,
    `quarantine`, `supersede` and the parts calls take `dryRun` and send `dry_run: r.dryRun ?? false` over whatever the
    caller gave: the API's own name, `dry_run: true` (as `docs/http-api.md` spells it, and as the Python client's
    keyword), is replaced by `false` and the erasure is committed. Types catch it in a TypeScript literal, nothing does
    in JavaScript or for an object built elsewhere. (b) `pendingRederive(limit, { lease })` writes both into the query
    string as they are: a value from a request (`"1&claim=true&lease=86400"`) adds parameters, here a day's claim on
    the rebuild queue from a call that asked for a listing. (c) Found fixing it: a search policy's keys under the API's
    names (`min_trust`, `allow_pii`, `destination`) are dropped by `toPolicy`, and every filter's default is the open
    one: no trust floor, personal data allowed, no egress filter, where the caller asked for all three."""
    got = _node("""
await attempt("erase", () => rdb.erase({ subject: "person:a@x.io", reason: "asked", dry_run: true }));
await attempt("retract", () => rdb.retract({ uri: "a://b", reason: "asked", dry_run: true }));
await attempt("quarantine", () => rdb.quarantine({ uri: "a://b", reason: "asked", dry_run: true }));
await attempt("complete", () => rdb.completeDeferredErasures({ dry_run: true }));
await attempt("rederive", () => rdb.pendingRederive("1&claim=true&lease=86400"));
await attempt("policy", () => rdb.search({ vector: [0.1], model: "m@1",
                                           policy: { min_trust: "verified", allow_pii: false, destination: "openai" } }));
""")
    sent = {c["url"].split("/v1/")[1].split("?")[0]: c for c in got["calls"]}
    for route in ("erase", "retract", "quarantine"):
        if route in sent:  # sent: then as a dry run; refused is as good
            assert sent[route]["body"]["dry_run"] is True, f"{route}: dry_run: true was sent as a commit"
    if "retention/complete" in sent:
        assert "dry_run=true" in sent["retention/complete"]["url"]
    if "rederive" in sent:
        assert "claim=true" not in sent["rederive"]["url"].replace("%3D", "="), sent["rederive"]["url"]
    if "search" in sent:
        policy = sent["search"]["body"]["policy"]
        assert (policy["min_trust"], policy["allow_pii"], policy.get("destination")) == ("verified", False, "openai"), \
            f"the policy asked for was sent as {policy}"
    assert got["out"]["rederive"].startswith("refused") and got["out"]["policy"].startswith("refused")
