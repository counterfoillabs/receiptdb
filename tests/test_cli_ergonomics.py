"""The command line's manners (M3-14): `--json` on every command, one error format and stable exit codes, shell
completion generated from the parser, and the active embedding model named rather than whichever writer came first."""

import json
import shutil
import subprocess
import sys

import psycopg
import pytest

from receiptdb import HashEmbedder, Ledger, ReceiptError, cli
from receiptdb.completion import script
from tests import isolation

SCHEMA = "receipt_test_cli_ergonomics"
L = {"trust": "verified", "license": "internal"}

# Commands that print JSON whatever the flags (a stream of JSON Lines), or run a service or print a script.
JSON_ALWAYS = {("audit",), ("events",), ("serve",), ("mcp",), ("completion",)}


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


def test_every_command_takes_json_or_says_why_not():
    for path, leaf in cli.leaf_parsers(cli.build_parser()):
        has = any("--json" in a.option_strings for a in leaf._actions)
        assert has != (path in JSON_ALWAYS), f"`receipt {' '.join(path)}`: add --json, or list it in JSON_ALWAYS"


def test_json_results_parse(led, capsys, tmp_path):
    src = led.put_source("Expenses up to $300.", "wiki://expenses", L)
    chunk = led.derive("chunk", "up to $300", [src], "split@1")
    led.embed(chunk, HashEmbedder())
    rae = led.put_source("Rae's ticket", "tickets://rae", {**L, "subjects": ["person:rae"]})
    answer = led.record_answer("limit?", "$300", [chunk], "agent@1", asked_by="dana")

    status = json.loads(run(capsys, "status", "--json"))
    assert status["records"]["active"]["source"] == 2 and status["active_embedding_model"] == "hash-bow@v1"
    hits = json.loads(run(capsys, "search", "expenses", "--embed-model", "hash", "--json"))
    assert hits[0]["record_id"] == chunk and hits[0]["origins"] == ["wiki://expenses"] and "$300" in hits[0]["payload"]
    assert json.loads(run(capsys, "explain", chunk[:12], "--json"))["id"] == chunk
    impact = json.loads(run(capsys, "impact", "wiki://expenses", "--json"))
    assert impact["committed"] is False and impact["by_kind"]["answer"] == 1 and led.get(answer)["status"] == "active"

    hold = json.loads(run(capsys, "hold", "place", "--matter", "Doe", "--uri", "tickets://rae", "--reason", "case", "--json"))
    assert hold["matter"] == "Doe" and hold["records"] == 1
    erased = json.loads(run(capsys, "erase", "--uri", "tickets://rae", "--reason", "DSR-1", "--dry-run", "--json"))
    assert erased["dry_run"] is True and erased["reason"] == "DSR-1"
    released = json.loads(run(capsys, "hold", "release", hold["id"], "--reason", "settled", "--json"))
    assert released["id"] == hold["id"]
    cert = json.loads(run(capsys, "erase", "--uri", "tickets://rae", "--reason", "DSR-1", "--json"))
    assert cert["dry_run"] is False and led.get(rae)["status"] == "erased"

    approved = json.loads(run(capsys, "approve", answer[:12], "--by", "compliance", "--json"))
    assert approved == {"id": answer, "approved": True, "by": "compliance", "note": None}
    req = json.loads(run(capsys, "retention", "require", "--kind", "answer", "--keep-days", "30",
                         "--authority", "policy", "--reason", "records", "--json"))
    assert req["keep_days"] == 30
    assert json.loads(run(capsys, "retention", "--kind", "answer", "--older-than-days", "0", "--dry-run", "--json"))["dry_run"]
    assert json.loads(run(capsys, "retention", "--complete-only", "--json"))["completed"] == []
    done = json.loads(run(capsys, "retract", "wiki://expenses", "--json"))
    assert done["committed"] is True and done["total"] >= 2
    assert json.loads(run(capsys, "answers", "claim-askers", "--dry-run", "--json"))["dry_run"] is True
    assert json.loads(run(capsys, "hashes", "status", "--json"))["keyed"] in (True, False)
    assert json.loads(run(capsys, "webhook", "secret", "--json"))["secret"].startswith("whsec_")
    out = tmp_path / "ingest"
    out.mkdir()
    (out / "a.md").write_text("The notice period is 90 days.")
    ingested = json.loads(run(capsys, "ingest", str(out), "--embed-model", "hash", "--json"))
    assert ingested[0]["path"] == str(out) and len(ingested[0]["added"]) == 1


def test_ask_json(led, capsys, monkeypatch):
    from tests.test_llm import ScriptedChat
    src = led.put_source("Monitors may be expensed up to $450.", "wiki://expenses", {**L, "egress": ["local"]})
    led.embed(led.derive("chunk", "Monitors may be expensed up to $450.", [src], "split@1"), HashEmbedder())
    monkeypatch.setattr(cli, "_chat", lambda spec: ScriptedChat({"answer": "Up to $450 [1].", "used": [1]}, name="ollama:llama3.3"))
    out = json.loads(run(capsys, "ask", "monitor budget?", "--embed-model", "hash", "--model", "ollama:llama3.3", "--json"))
    assert out["answer"] == "Up to $450 [1]." and out["recorded"] is True
    assert out["sources"][0]["origins"] == ["wiki://expenses"]
    assert led.get(out["receipt"])["kind"] == "answer"


def test_index_json_is_a_line_per_schema(led, capsys):
    src = led.put_source("Expenses up to $300.", "wiki://expenses", L)
    led.embed(led.derive("chunk", "up to $300", [src], "split@1"), HashEmbedder())
    built = json.loads(run(capsys, "index", "build", "--json"))
    assert built["schema"] == isolation.scoped(SCHEMA) and built["state"] == "ready"
    assert json.loads(run(capsys, "index", "build", "--json"))["message"].endswith("index is ready")
    assert json.loads(run(capsys, "index", "prune", "--json"))["dead"] == 0


def test_errors_read_alike_and_exit_with_the_documented_codes(led, capsys):
    with pytest.raises(SystemExit) as e:  # a refusal from the command: `<prog>: error: ...`, status 1
        run(capsys, "hold", "release", "999999", "--reason", "x")
    assert e.value.code == "receipt: error: no hold 999999 (`receipt hold list --all` shows every hold)"
    with pytest.raises(SystemExit) as e:
        run(capsys, "retention", "retire", "999999", "--reason", "x")
    assert e.value.code.startswith("receipt: error: no retention requirement 999999")
    with pytest.raises(SystemExit) as e:  # a usage error the parser can't express is a usage error all the same (AU-3)
        cli.main(["retention"])
    assert e.value.code == cli.EXIT_USAGE
    assert capsys.readouterr().err == "receipt: error: give --older-than-days, or --complete-only (or a subcommand: require, list, retire)\n"
    with pytest.raises(SystemExit) as e:  # a usage error keeps argparse's status
        cli.main(["no-such-command"])
    assert e.value.code == cli.EXIT_USAGE
    capsys.readouterr()


def test_a_missing_file_and_an_empty_schema_are_errors_not_tracebacks(led, capsys):
    """Review AU-2: `guarded` catches what the first mistakes raise."""
    with pytest.raises(SystemExit) as e:
        run(capsys, "verify-erasure", "/nonexistent/certificate.json")
    assert e.value.code == "receipt: error: No such file or directory: /nonexistent/certificate.json"
    with pytest.raises(SystemExit) as e:
        run(capsys, "archive-events", "--before", "2020-01-01", "--out", "/nonexistent/dir/events.jsonl")
    assert e.value.code.startswith("receipt: error: No such file or directory: /nonexistent/dir/")
    empty = isolation.scoped(SCHEMA + "_empty")  # connecting to a schema creates it, with no tables (X-1)
    try:
        with pytest.raises(SystemExit) as e:
            cli.main(["--schema", empty, "status"])
        assert e.value.code == f"receipt: error: no ledger in schema {empty!r}: {cli.NO_LEDGER}"
    finally:
        led.conn.execute(f"DROP SCHEMA IF EXISTS {empty} CASCADE")
    capsys.readouterr()


@pytest.mark.parametrize("argv", [
    ["retention", "--complete-only", "--json"], ["retention", "--kind", "answer", "--older-than-days", "30"],
    ["retention", "list"], ["hold", "list"], ["dsr", "pending"], ["events"], ["webhook", "dead-letters"],
    ["approvals"], ["embed-model", "show"], ["hashes", "status"], ["index", "status"], ["index", "build"],
    ["erase", "--subject", "person:a", "--reason", "r", "--dry-run"],
])
def test_a_command_on_a_schema_nothing_wrote_to_fails_and_writes_nothing(led, capsys, monkeypatch, argv):
    """Review AY-23: each command found a mistyped schema out on its own (`events` printed a traceback, `index status`
    exited 0, `embed-model show` created a ledger there). Every one now refuses it first, and the schema stays empty."""
    monkeypatch.setenv("RECEIPTDB_SUBJECT_SECRET", "s" * 32)  # `hashes status` reads only with a secret
    empty = isolation.scoped(SCHEMA + "_typo")
    try:
        with pytest.raises(SystemExit) as e:
            cli.main(["--schema", empty, *argv])
        assert e.value.code == f"receipt: error: no ledger in schema {empty!r}: {cli.NO_LEDGER}"
        assert capsys.readouterr().out == ""
        assert led.conn.execute("SELECT count(*) AS n FROM pg_tables WHERE schemaname = %s", (empty,)).fetchone()["n"] == 0
    finally:
        led.conn.execute(f"DROP SCHEMA IF EXISTS {empty} CASCADE")


def test_json_before_a_retention_subcommand_counts(led, capsys):
    """Review AU-4: a subcommand's own `--json` default no longer overwrites the parent's flag."""
    assert json.loads(run(capsys, "retention", "--json", "list")) == []
    assert json.loads(run(capsys, "retention", "list", "--json")) == []
    assert run(capsys, "retention", "list") == "no retention requirements\n"


def test_the_entry_point_prints_the_error_and_exits_1():
    r = subprocess.run([sys.executable, "-m", "receiptdb.cli", "--dsn", "postgresql://u:p@127.0.0.1:1/none", "status"],
                       capture_output=True, text=True, timeout=60)
    assert r.returncode == cli.EXIT_FAILED and r.stdout == ""
    assert r.stderr.startswith("receipt: error: can't use the database") and "Traceback" not in r.stderr
    r = subprocess.run([sys.executable, "-m", "receiptdb.cli", "retention", "--bogus"], capture_output=True, text=True, timeout=60)
    assert r.returncode == cli.EXIT_USAGE and "usage:" in r.stderr


@pytest.mark.parametrize("error, says", [
    (psycopg.errors.DeadlockDetected("deadlock detected"),
     "conflicted with another transaction and was rolled back (deadlock detected): run the command again"),
    (psycopg.errors.SerializationFailure("could not serialize access"),
     "conflicted with another transaction and was rolled back (could not serialize access): run the command again"),
    (psycopg.errors.LockNotAvailable("canceling statement due to lock timeout"),
     "waited too long for a lock held by another transaction (canceling statement due to lock timeout): "
     "run the command again"),
    (psycopg.errors.QueryCanceled("canceling statement due to statement timeout"),
     "the database cancelled the command (canceling statement due to statement timeout); "
     "its open transaction was rolled back"),
    (psycopg.OperationalError("server closed the connection unexpectedly"),
     "can't use the database: server closed the connection unexpectedly"),
])
def test_a_transaction_error_says_run_it_again_not_cant_use_the_database(led, capsys, monkeypatch, error, says):
    """EA-4: the top level answered every `OperationalError` with "can't use the database", so an erasure that lost a
    deadlock said the database was unusable where running it again works. A lost connection still says so."""
    def erase(*a, **k):
        raise error
    monkeypatch.setattr(Ledger, "erase", erase)
    with pytest.raises(SystemExit) as e:
        run(capsys, "erase", "--subject", "person:a", "--reason", "r")
    assert e.value.code == f"receipt: error: {says}"


def test_a_ledger_refusal_is_an_error_not_a_traceback(led, capsys):
    src = led.put_source("Expenses up to $300.", "wiki://expenses", L)
    led.embed(led.derive("chunk", "up to $300", [src], "split@1"), HashEmbedder())  # names hash-bow@v1, with a vector under it
    with pytest.raises(SystemExit) as e:
        run(capsys, "embed-model", "set", "openai:text-embedding-3-small")
    assert str(e.value).startswith("receipt: error: the active embedding model is 'hash-bow@v1'")


# ---------------------------------------------------------------------------------------------- completion

BASH = shutil.which("bash")


def complete(path, *words):
    """What bash offers after `receipt <words>`, running the generated script."""
    code = (f"source {path}\nCOMP_WORDS=(receipt {' '.join(repr(w) for w in words)}); COMP_CWORD=$((${{#COMP_WORDS[@]}}-1)); "
            "COMPREPLY=(); _receipt_complete; echo \"${COMPREPLY[*]}\"")
    return subprocess.run([BASH, "-c", code], capture_output=True, text=True, timeout=30, check=True).stdout.split()


@pytest.mark.skipif(BASH is None, reason="bash")
def test_bash_completion_follows_the_parser(tmp_path):
    f = tmp_path / "receipt.bash"
    f.write_text(script(cli.build_parser(), "receipt", "bash"))
    assert subprocess.run([BASH, "-n", str(f)], capture_output=True).returncode == 0
    top = complete(f, "")
    for path, _ in cli.leaf_parsers(cli.build_parser()):
        assert path[0] in top, path
    assert complete(f, "ho") == ["hold"]
    assert set(complete(f, "hold", "")) >= {"place", "release", "list", "--help"}
    assert complete(f, "--schema", "x", "hold", "pl") == ["place"]
    assert complete(f, "--schema", "hold", "") == complete(f, "")  # an option's value is never a subcommand (AU-5)
    assert set(complete(f, "ingest", "--trust", "")) == {"untrusted", "low", "medium", "verified"}
    assert "--json" in complete(f, "status", "--j")
    assert "--tenant" in complete(f, "search", "--t")
    assert complete(f, "completion", "") == ["bash", "zsh", "--help"]  # a positional's choices (AU-5)
    # Where anything goes (a path, --out, --schema's value), the script offers nothing and `-o default` completes files.
    assert complete(f, "ingest", "") == [] and complete(f, "--schema", "") == [] and complete(f, "erase", "--certificate", "") == []
    assert "--prune" in complete(f, "ingest", "-")


def test_the_completion_command_prints_the_script(capsys):
    out = run(capsys, "completion", "bash")
    assert out.startswith("_receipt_complete()") and out.endswith("complete -o default -F _receipt_complete receipt\n")
    assert "bashcompinit" in run(capsys, "completion", "zsh")


# ---------------------------------------------------------------------------------- the active embedding model


def test_the_active_model_can_be_named_before_any_writer(led, capsys):
    assert json.loads(run(capsys, "embed-model", "show", "--json")) == {"active_embedding_model": None}
    assert "none yet" in run(capsys, "embed-model", "show")
    assert run(capsys, "embed-model", "set", "BAAI/bge-small-en-v1.5") == "active embedding model: st:bge-small-en-v1.5\n"
    # A writer with another model no longer takes the name (F-31): its vectors wait in a side index.
    src = led.put_source("Expenses up to $300.", "wiki://expenses", L)
    led.embed(led.derive("chunk", "up to $300", [src], "split@1"), HashEmbedder())
    assert led.active_model() == "st:bge-small-en-v1.5"
    assert json.loads(run(capsys, "status", "--json"))["active_embedding_model"] == "st:bge-small-en-v1.5"
    assert led.set_active_model("st:bge-small-en-v1.5") == "st:bge-small-en-v1.5"  # again: nothing to do
    # Nothing is embedded under the named model, so a slip is corrected by naming again (review AU-1)...
    assert run(capsys, "embed-model", "set", "hash") == "active embedding model: hash-bow@v1\n"
    assert led.active_model() == "hash-bow@v1"
    # ...and once something is, another name is the cutover.
    with pytest.raises(ReceiptError, match="has embeddings: changing it is a backfill and a cutover"):
        led.set_active_model("st:bge-small-en-v1.5")
    with pytest.raises(SystemExit, match="receipt: error: the active embedding model is 'hash-bow@v1' and has embeddings"):
        run(capsys, "embed-model", "set", "openai:text-embedding-3-small")
    events = [e for e in led.events(0, 100, None) if e["op"] == "set_embed_model"]
    assert [(e["detail"]["model"], e["detail"].get("was")) for e in events] == \
        [("st:bge-small-en-v1.5", None), ("hash-bow@v1", "st:bge-small-en-v1.5")]  # each naming logged, the change with what it was
