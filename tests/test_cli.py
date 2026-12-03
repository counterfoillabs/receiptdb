"""The `receipt` command line, end to end against the docker Postgres: every operator command."""

import json

import psycopg
import pytest

from receiptdb import Ledger, cli
from tests import isolation

SCHEMA = "receipt_test_cli"
L = {"trust": "verified", "license": "internal"}


@pytest.fixture
def led():
    try:
        led = Ledger.connect(schema=SCHEMA)
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    yield led
    led.close()


def run(capsys, *argv) -> str:
    cli.main(["--schema", isolation.scoped(SCHEMA), *argv])
    return capsys.readouterr().out


def test_operator_commands(led, capsys, tmp_path):
    src = led.put_source("Expenses up to $300.", "wiki://expenses", L)
    chunk = led.derive("chunk", "up to $300", [src], "split@1")
    answer = led.record_answer("limit?", "$300", [chunk], "agent@1", asked_by="dana")
    rae = led.put_source("Rae's ticket", "tickets://rae", {**L, "subjects": ["person:rae"]})

    assert "2 source" in run(capsys, "status")
    assert src[:10] in run(capsys, "explain", chunk[:12])
    out = tmp_path / "audit.jsonl"
    run(capsys, "audit", "--out", str(out), "--asked-by", "dana")
    assert json.loads(out.read_text().splitlines()[0])["answer_id"] == answer
    assert "chunk" in run(capsys, "impact", "wiki://expenses")          # a dry run...
    assert led.get(chunk)["status"] == "active"                          # ...changes nothing
    run(capsys, "retract", "wiki://expenses", "--reason", "replaced by the 2027 policy")
    assert led.get(answer)["status"] == "retracted"
    feed = [json.loads(line) for line in run(capsys, "events").splitlines()]
    assert [e["op"] for e in feed] == ["retract"]
    assert len(run(capsys, "events", "--all").splitlines()) > 1
    follow = run(capsys, "follow-up")
    assert "dana" in follow and "withdrawn" in follow
    assert json.loads(run(capsys, "follow-up", "--json"))[0]["answer_id"] == answer
    assert "would erase 1 record" in run(capsys, "erase", "--subject", "person:rae", "--reason", "DSR-1", "--dry-run")
    cert = tmp_path / "cert.json"
    assert "erased 1 record" in run(capsys, "erase", "--subject", "person:rae", "--reason", "DSR-1",
                                     "--certificate", str(cert))
    assert json.loads(cert.read_text())["reason"] == "DSR-1" and led.get(rae)["status"] == "erased"
    assert "would erase" in run(capsys, "retention", "--kind", "answer", "--older-than-days", "0", "--dry-run")


def test_erase_writes_its_certificate_by_default_and_off_writes_none(led, capsys, tmp_path, monkeypatch):
    """FZ-7: the certificate is what replays an erasure after a restore and nothing issues it again, so `receipt erase`
    writes it without being asked: `erasure-<ID>.json` in RECEIPTDB_CERTIFICATE_DIR; never for a dry run; `off`
    writes none; `--certificate` names the file instead."""
    folder = tmp_path / "certificates"
    monkeypatch.setenv("RECEIPTDB_CERTIFICATE_DIR", str(folder))
    for who in ("ana", "bo", "cy"):
        led.put_source(f"{who}'s ticket", f"tickets://{who}", {**L, "subjects": [f"person:{who}"]})
    run(capsys, "erase", "--subject", "person:ana", "--reason", "DSR-1", "--dry-run")
    assert not folder.exists()
    out = run(capsys, "erase", "--subject", "person:ana", "--reason", "DSR-1")
    (written,) = folder.iterdir()
    cert = json.loads(written.read_text())
    assert written.name == f"erasure-{cert['id']}.json" and cert["reason"] == "DSR-1"
    assert f"certificate written to {written}" in out and "outside the database" in out
    named = tmp_path / "bo.json"
    run(capsys, "erase", "--subject", "person:bo", "--reason", "DSR-2", "--certificate", str(named))
    assert named.exists() and len(list(folder.iterdir())) == 1
    monkeypatch.setenv("RECEIPTDB_CERTIFICATE_DIR", "off")
    assert "certificate written" not in run(capsys, "erase", "--subject", "person:cy", "--reason", "DSR-3")
    assert len(list(folder.iterdir())) == 1


def test_erase_prints_the_certificate_when_its_file_cannot_be_written(led, capsys, tmp_path, monkeypatch):
    """FZ-7 (Fable's review): the erasure has committed when the certificate is written, and the image's working
    directory (/app) and a read-only root file system can't be written. The certificate is printed then, never lost
    to a traceback; a written one is the owner's alone (0600: the subject's hash and the erased records' IDs)."""
    import stat
    folder = tmp_path / "certificates"
    monkeypatch.setenv("RECEIPTDB_CERTIFICATE_DIR", str(folder))
    for who in ("dee", "eli", "fay"):
        led.put_source(f"{who}'s ticket", f"tickets://{who}", {**L, "subjects": [f"person:{who}"]})
    run(capsys, "erase", "--subject", "person:dee", "--reason", "DSR-4")
    (written,) = folder.iterdir()
    assert stat.S_IMODE(written.stat().st_mode) == 0o600
    blocked = tmp_path / "a-file"
    blocked.write_text("")  # a directory can't be made under a file: unwritable for any user, root included
    monkeypatch.setenv("RECEIPTDB_CERTIFICATE_DIR", str(blocked / "certificates"))
    cli.main(["--schema", isolation.scoped(SCHEMA), "erase", "--subject", "person:eli", "--reason", "DSR-5"])
    out, err = capsys.readouterr()
    assert "erased 1 record" in out and "could not be written" in err and "the erasure is done" in err
    cert = json.loads(out[out.index("{"):])
    assert cert["reason"] == "DSR-5" and cert["id"]
    with pytest.raises(SystemExit) as e:  # a file the caller named: the certificate still printed, and exit 1
        cli.main(["--schema", isolation.scoped(SCHEMA), "erase", "--subject", "person:fay", "--reason", "DSR-6", "--json",
                  "--certificate", str(blocked / "fay.json")])
    assert e.value.code == 1
    out, err = capsys.readouterr()
    assert json.loads(out)["reason"] == "DSR-6" and "is in the output" in err


def test_serve_refuses_to_expose_an_unauthenticated_api(monkeypatch):
    pytest.importorskip("fastapi")
    monkeypatch.delenv("RECEIPTDB_API_KEY", raising=False)
    monkeypatch.delenv("RECEIPTDB_ALLOW_UNAUTHENTICATED", raising=False)
    with pytest.raises(SystemExit, match="refusing to serve"):
        cli.main(["--schema", isolation.scoped(SCHEMA), "serve", "--host", "0.0.0.0"])


def test_serve_with_enterprise_misconfigured_is_one_error_not_a_traceback(monkeypatch, capsys):
    """A licence that needs a master key, with none set, makes create_app raise Enterprise's LicenseError (seen 2026-10-05)."""
    pytest.importorskip("fastapi")

    class LicenseError(Exception):
        pass

    def refuse(*a, **k):
        raise LicenseError("this licence includes crypto-shredding: set RECEIPTDB_MASTER_KEY")

    monkeypatch.setattr("receiptdb.server.create_app", refuse)
    with pytest.raises(SystemExit) as e:
        cli.guarded(lambda: cli.main(["--schema", isolation.scoped(SCHEMA), "serve"]))
    assert "receipt: error: this licence includes crypto-shredding" in str(e.value)


def test_tenant_on_a_community_install_is_one_error(monkeypatch, capsys):
    """AY-26: `--tenant` without Enterprise reads as every other failure does, `receipt: error: …` and exit status 1."""
    import sys
    monkeypatch.setitem(sys.modules, "receiptdb_ee.control", None)       # as on a Community install: not importable
    with pytest.raises(SystemExit) as e:
        cli.main(["--schema", isolation.scoped(SCHEMA), "search", "x", "--tenant", "acme"])
    assert str(e.value) == "receipt: error: --tenant needs ReceiptDB Enterprise (docs/enterprise/README.md)"


def test_hold_commands(led, capsys):
    led.put_source("Rae's ticket", "tickets://rae", {**L, "subjects": ["person:rae"]})
    out = run(capsys, "hold", "place", "--matter", "Doe v. Acme", "--subject", "person:rae", "--reason", "litigation")
    hold_id = out.split()[1]
    assert "covers 1 record" in out
    assert "Doe v. Acme" in run(capsys, "hold", "list")
    out = run(capsys, "erase", "--subject", "person:rae", "--reason", "GDPR")
    assert "erased 0 records" in out and "kept 1 record under legal hold: Doe v. Acme" in out
    # Releasing completes the erasure it held back (ADR-0018): nothing is left to erase again.
    assert "completed 1 held-back erasure, 1 record erased" in run(capsys, "hold", "release", hold_id,
                                                                         "--reason", "settled")
    assert run(capsys, "hold", "list") == "no holds\n"
    assert json.loads(run(capsys, "hold", "list", "--all", "--json"))[0]["release_reason"] == "settled"
    out = run(capsys, "erase", "--subject", "person:rae", "--reason", "GDPR")
    assert "erased 0 records" in out
    # M5-47: nothing left, so the erasure that took it is named: the completion the release ran
    completion = led.conn.execute("SELECT id, detail->>'certificate' AS c FROM events WHERE op = 'erase' "
                                  "AND (detail->>'count')::int > 0 ORDER BY id DESC LIMIT 1").fetchone()
    assert f"already erased: certificate {completion['c']}, " in out and f"(event {completion['id']} in the change feed)" in out


def test_dsr_pending(led, capsys):
    """M3-34: the DSR requests a hold keeps waiting, until its release completes them."""
    led.put_source("Rae's ticket", "tickets://rae", {**L, "subjects": ["person:rae"]})
    hold = led.place_hold("Doe v. Acme", subject="person:rae", reason="litigation")
    assert run(capsys, "dsr", "pending") == "no DSR requests waiting on held records\n"
    led.erase(subject="person:rae", reason="GDPR", request_id="OT-1001")
    out = run(capsys, "dsr", "pending")
    assert out.startswith("OT-1001  -  ") and f"1 record held ({hold['id']})" in out and "person:rae" not in out
    [r] = json.loads(run(capsys, "dsr", "pending", "--json"))
    assert r["request_id"] == "OT-1001" and r["holds"][0]["matter"] == "Doe v. Acme"
    led.release_hold(hold["id"], "settled")
    assert run(capsys, "dsr", "pending") == "no DSR requests waiting on held records\n"
    assert "OT-1001  -  " in run(capsys, "dsr", "pending", "--all") and "completed " in run(capsys, "dsr", "pending",
                                                                                           "--all")


def test_approval_commands(led, capsys):
    src = led.put_source("Monitors up to $300.", "wiki://faq", L)
    answer = led.record_answer("monitor limit?", "$300", [led.derive("chunk", "300", [src], "split@1")], "agent@1")
    assert "approved" in run(capsys, "approve", answer[:12], "--by", "compliance", "--note", "FAQ 1")
    assert "'monitor limit?'  approved by compliance" in run(capsys, "approvals")
    led.retract("wiki://faq", "replaced")
    assert run(capsys, "approvals") == "no approved answers\n"
    assert "lapsed: replaced" in run(capsys, "approvals", "--lapsed")


def test_search_as_of(led, capsys):
    from receiptdb import HashEmbedder

    src = led.put_source("The notice period is 90 days.", "contract://x", L)
    led.embed(led.derive("chunk", "The notice period is 90 days.", [src], "split@1"), HashEmbedder())
    then = led.conn.execute("SELECT clock_timestamp() AS t").fetchone()["t"].isoformat()
    led.retract("contract://x", "withdrawn")
    with pytest.raises(SystemExit):
        run(capsys, "search", "notice period", "--embed-model", "hash")
    assert "90 days" in run(capsys, "search", "notice period", "--embed-model", "hash", "--as-of", then)


def test_index_commands(led, capsys):
    from receiptdb import HashEmbedder
    assert "nothing embedded yet" in run(capsys, "index", "status")
    assert "nothing to index" in run(capsys, "index", "build")
    src = led.put_source("Expenses up to $300.", "wiki://expenses", L)
    led.embed(led.derive("chunk", "up to $300", [src], "split@1"), HashEmbedder())
    assert "is missing" in run(capsys, "index", "status")
    assert "built the" in run(capsys, "index", "build")
    assert "is ready" in run(capsys, "index", "status")
    assert "is ready" in run(capsys, "index", "build")                     # safe to re-run
    assert json.loads(run(capsys, "index", "status", "--json"))["state"] == "ready"
    assert "is ready" in run(capsys, "index", "status", "--all-tenants")  # either edition: Community has this schema alone


def test_all_tenants_on_a_community_install_is_this_schema(led, capsys, monkeypatch):
    """M6-06: the Helm chart's Jobs pass `--all-tenants` whatever the image; without Enterprise there are no tenants, so
    it is this schema alone (it was refused, and the chart's index Job failed on the Community image)."""
    import sys

    from receiptdb import HashEmbedder
    monkeypatch.setitem(sys.modules, "receiptdb_ee.control", None)       # as on a Community install: not importable
    src = led.put_source("Expenses up to $300.", "wiki://expenses", L)
    led.embed(led.derive("chunk", "up to $300", [src], "split@1"), HashEmbedder())
    assert run(capsys, "index", "build", "--all-tenants").count(": ") == 1      # one schema's line
    assert "is ready" in run(capsys, "index", "status", "--all-tenants")
    assert json.loads(run(capsys, "retention", "--complete-only", "--all-tenants", "--json"))


def test_ask_answers_with_the_configured_model_and_records_a_receipt(led, capsys, monkeypatch):
    from receiptdb import cli
    from tests.test_llm import ScriptedChat
    src = led.put_source("Monitors may be expensed up to $450.", "wiki://expenses", {**L, "egress": ["local"]})
    led.embed(led.derive("chunk", "Monitors may be expensed up to $450.", [src], "split@1"), __import__("receiptdb").HashEmbedder())
    chat = ScriptedChat({"answer": "Up to $450 [1].", "used": [1]}, name="ollama:llama3.3")   # a local model: egress `local`
    monkeypatch.setattr(cli, "_chat", lambda spec: chat)
    out = run(capsys, "ask", "monitor budget?", "--embed-model", "hash", "--model", "ollama:llama3.3")
    assert "Up to $450 [1]." in out and "wiki://expenses" in out and "Answer receipt" in out
    answer = led.conn.execute("SELECT * FROM records WHERE kind = 'answer'").fetchone()
    assert answer["transform"] == "cli:ask:llama3.3@a1" and answer["meta"]["destination"] == "local"
    monkeypatch.setattr(cli, "_chat", lambda spec: ScriptedChat(name="anthropic:claude-opus-5-5"))
    with pytest.raises(SystemExit, match="no passages"):                      # egress `local` only: nothing goes to Anthropic
        run(capsys, "ask", "monitor budget?", "--embed-model", "hash")


def test_retention_requirement_commands(led, capsys):
    """M3-15 (ADR-0026): `receipt retention require|list|retire`, and the run that completes what nothing keeps."""
    src = led.put_source("Rae's ticket", "tickets://rae", {**L, "subjects": ["person:rae"]})
    answer = led.record_answer("status?", "resolved", [led.derive("chunk", "ticket", [src], "split@1")], "agent@1")
    out = run(capsys, "retention", "require", "--kind", "answer", "--keep-days", "2190", "--authority", "FINRA 4511",
              "--reason", "communications")
    req_id = out.split()[1].rstrip(":")
    assert req_id.startswith("ret_") and "2190 days" in out
    assert "keeps 0 records" in run(capsys, "retention", "list")
    assert "warning" not in run(capsys, "retention", "list")  # an answer exists
    assert "kept 1 record under a retention requirement: FINRA 4511" in run(
        capsys, "erase", "--subject", "person:rae", "--reason", "DSR-2")
    assert led.get(answer)["status"] == "held" and "keeps 1 record" in run(capsys, "retention", "list")
    assert "no deferred erasures are due" in run(capsys, "retention", "--complete-only")
    assert "retired" in run(capsys, "retention", "retire", req_id, "--reason", "obligation ended")
    assert "no retention requirements" in run(capsys, "retention", "list")
    assert "completed 1 deferred erasure: 1 record" in run(capsys, "retention", "--complete-only")
    assert led.get(answer)["status"] == "erased"
    with pytest.raises(SystemExit):
        run(capsys, "retention")  # neither an age limit nor --complete-only


def test_retention_list_warns_on_a_kind_with_no_records(led, capsys):
    run(capsys, "retention", "require", "--kind", "summary", "--keep-days", "30", "--authority", "policy", "--reason", "r")
    assert "warning: no record of kind 'summary' exists yet" in run(capsys, "retention", "list")


def test_retention_require_offers_the_kinds(led, capsys):
    with pytest.raises(SystemExit) as e:
        cli.main(["retention", "require", "--kind", "answers", "--keep-days", "5", "--authority", "p", "--reason", "r"])
    assert e.value.code == 2 and "answer" in capsys.readouterr().err
