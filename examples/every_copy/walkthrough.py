"""Withdraw a source, erase a person: every copy follows, checked from the database.

Needs Python 3.12, `pip install receiptdb==1.0.0rc1` and a PostgreSQL 16 or 17 with pgvector (RECEIPTDB_DSN). No model and no
API key: the vectors come from `HashEmbedder`, and the two answers are written by this script where an app's model
would write them. Docs: docs/worked-example.md.

It works in its own schema, `receipt_example_every_copy` (RECEIPTDB_EXAMPLE_SCHEMA overrides it), which it drops and
makes again at the start; it refuses a schema of that name that it didn't make. It writes the erasure certificate to
`jane-erasure.json` in the current directory. Each step prints what it did, the `receipt` command that does the same,
and its checks, each read back from the database: `✓` holds, `✗` doesn't, and any `✗` ends the run with exit 1.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

from psycopg import sql

from receiptdb import HashEmbedder, Ledger, Policy
from receiptdb.ledger import counted, plural

HERE = Path(__file__).resolve().parent
SCHEMA = os.environ.get("RECEIPTDB_EXAMPLE_SCHEMA", "receipt_example_every_copy")
MARKER = "receiptdb worked example: every_copy (dropped and made again by each run)"
CERTIFICATE = "jane-erasure.json"
JANE = "person:jane.doe"
EMB = HashEmbedder()

POLICY_URI, CONTRACT_URI, NOTE_URI = "policies://remote-work", "contracts://globex", "hr://jane-doe/review-note"
KNOWN = {"trust": "verified", "unknown_provenance": False}  # the company's own documents: it knows where they came from
DOCUMENTS = [  # (file, URI, labels): who may read it, its licence and, for the note, whom it is about
    ("remote-work-policy.md", POLICY_URI, {**KNOWN, "license": "internal"}),
    ("globex-contract.md", CONTRACT_URI, {**KNOWN, "license": "restricted", "readers": ["group:legal"]}),
    ("hr-note-jane-doe.md", NOTE_URI, {**KNOWN, "license": "internal", "readers": ["group:hr"], "subjects": [JANE]}),
]
DANA = Policy(principals=("user:dana", "group:legal"))
PRIYA = Policy(principals=("user:priya", "group:hr"))


# The every-table search: the same two functions as the test suite's (tests/helpers.py), which a test keeps equal.
def schema_text(led) -> dict[str, str]:
    """Every row of every table in the ledger's schema, as text: for checking what erasure leaves."""
    schema = led.conn.execute("SELECT current_schema() AS s").fetchone()["s"]
    tables = [r["t"] for r in led.conn.execute(
        "SELECT table_name AS t FROM information_schema.tables WHERE table_schema = %s AND table_type = 'BASE TABLE'",
        (schema,))]
    return {t: " ".join(str(r) for r in led.conn.execute(sql.SQL("SELECT * FROM {}").format(sql.Identifier(t))))
            for t in tables}


def tables_containing(led, *needles: str) -> dict[str, list[str]]:
    """Which tables still contain any of `needles` (case-insensitive): {} when none do."""
    found = {}
    for table, text in schema_text(led).items():
        hits = [n for n in needles if n.lower() in text.lower()]
        if hits:
            found[table] = hits
    return found


class Failed(Exception):
    """A step's check didn't hold."""


class Step:
    def __init__(self, number: int, title: str):
        self.failed = False
        print(f"\n{number}. {title}")

    def did(self, text: str) -> None:
        print(f"   {text}")

    def cli(self, command: str) -> None:
        print(f"   $ {command}")

    def check(self, ok: bool, what: str) -> None:
        print(f"   {'✓' if ok else '✗'} {what}")
        self.failed |= not ok

    def end(self) -> None:
        if self.failed:
            raise Failed


def run_command(command: list[str]) -> subprocess.CompletedProcess:
    """A command of the walkthrough's own (this interpreter and its constants) as an argument list, no shell."""
    return subprocess.run(command, capture_output=True, text=True)


def short(rid: str) -> str:
    return rid[:10]


def paragraphs(text: str) -> list[str]:
    return [p.strip() for p in text.split("\n\n") if p.strip() and not p.lstrip().startswith("#")]


def fresh_schema() -> Ledger:
    led = Ledger.connect(schema=SCHEMA)
    row = led.conn.execute(
        """SELECT obj_description(n.oid, 'pg_namespace') AS note,
                  (SELECT count(*) FROM information_schema.tables t WHERE t.table_schema = n.nspname) AS tables
           FROM pg_namespace n WHERE n.nspname = %s""", (SCHEMA,)).fetchone()
    if row["tables"] and row["note"] != MARKER:
        led.close()
        sys.exit(f"schema {SCHEMA} holds tables this example didn't make; set RECEIPTDB_EXAMPLE_SCHEMA to another name")
    led.init_schema(reset=True)
    led.conn.execute(sql.SQL("COMMENT ON SCHEMA {} IS {}").format(sql.Identifier(SCHEMA), sql.Literal(MARKER)))
    return led


def passages(led, query: str, policy: Policy) -> list[str]:
    return [h.payload for h in led.search(query, EMB, policy, k=10)]


def answer_status(led, rid: str) -> str:
    return led.get(rid)["status"]


def run(led) -> None:
    ids: dict[str, str] = {}
    chunks: dict[str, list[str]] = {}

    s = Step(1, "Ingest three documents, each with its labels")
    for name, uri, labels in DOCUMENTS:
        text = (HERE / "files" / name).read_text()
        ids[uri] = led.put_source(text, uri, labels)
        chunks[uri] = [led.derive("chunk", p, [ids[uri]], "split:paragraph@1") for p in paragraphs(text)]
        for c in chunks[uri]:
            led.embed(c, EMB)
        s.did(f"{uri}: 1 source, {plural(len(chunks[uri]), 'chunk')}, {plural(len(chunks[uri]), 'vector')}")
    s.cli("receipt ingest files/globex-contract.md --embed-model hash --trust verified --license restricted "
          "--readers group:legal")
    s.cli("receipt ingest files/hr-note-jane-doe.md --embed-model hash --trust verified --readers group:hr "
          f"--subjects {JANE}")
    s.check(any("ninety days" in p for p in passages(led, "notice to end the Globex agreement", DANA)),
            "dana (group:legal) finds the contract's passages")
    s.check(not any("Globex" in p for p in passages(led, "notice to end the Globex agreement", Policy(principals=("user:priya",)))),
            "someone outside group:legal doesn't")
    s.end()

    s = Step(2, "The app builds a weekly digest from the HR note and the policy")
    inputs = chunks[NOTE_URI] + chunks[POLICY_URI][:1]
    digest_text = "Weekly HR digest: " + " ".join(led.get(c)["payload"] for c in inputs)
    digest = led.derive("summary", digest_text, inputs, "weekly-digest@1")
    s.did(f"summary {short(digest)} from {len(inputs)} chunks of two sources")
    s.check(led.get(digest)["acl"] == [["group:hr"]], "the digest inherits readers group:hr from the note")
    s.end()

    s = Step(3, "Two answers, recorded as an app records them")
    asked = {}
    for who, policy, question, query in (
            ("dana", DANA, "What is the notice period in the Globex contract?", "notice to end the agreement"),
            ("priya", PRIYA, "When is Jane Doe's annual review?", "Jane Doe annual review")):
        top = led.search(query, EMB, policy, k=1)[0]
        asked[who] = led.record_answer(question, top.payload, [top.record_id], "example-app@1", asked_by=who)
        s.did(f"{who} asks {question!r}: answer {short(asked[who])}")
    s.did(f"explain {short(asked['dana'])}:")
    for line in led.explain(asked["dana"]).splitlines():
        s.did("  " + line)
    s.cli("receipt explain <answer id>")
    tree = led.lineage(asked["dana"])
    s.check({n["kind"] for n in tree["nodes"].values()} >= {"answer", "chunk", "source"},
            "dana's answer traces to a chunk and to the contract's source")
    s.end()

    s = Step(4, "The contract is withdrawn")
    preview = led.retract(CONTRACT_URI, "contract terminated", dry_run=True)
    s.did("preview: " + preview.summary())
    s.cli(f"receipt impact {CONTRACT_URI}")
    s.check(not preview.committed and any("ninety days" in p for p in passages(led, "notice to end the Globex agreement", DANA)),
            "the preview changed nothing: the contract is still found")
    done = led.retract(CONTRACT_URI, "contract terminated")
    s.did("retraction: " + done.summary())
    s.cli(f"receipt retract {CONTRACT_URI} --reason \"contract terminated\"")
    s.cli("receipt follow-up    # beta: the answers to look at again, and who asked")
    s.check(not any("Globex" in p or "ninety days" in p for p in passages(led, "notice to end the Globex agreement", DANA)),
            "a search as group:legal finds no passage of the contract")
    audit = {a["answer_id"]: a for a in led.audit_answers(source_uri=CONTRACT_URI)}
    s.check(audit.get(asked["dana"], {}).get("status") == "retracted" and audit[asked["dana"]]["asked_by"] == "dana",
            "dana's answer is flagged (retracted), naming her as who asked")
    s.check(answer_status(led, asked["priya"]) == "active", "priya's answer, from other sources, is untouched")
    s.end()

    s = Step(5, "Jane Doe asks to be erased")
    dry = led.erase(subject=JANE, reason="erasure request 2026-001", dry_run=True)
    s.did("dry run: " + counted(dry.by_kind))
    s.cli(f"receipt erase --subject {JANE} --reason \"erasure request 2026-001\" --dry-run")
    s.check(not dry.committed and any("Jane Doe" in p for p in passages(led, "Jane Doe annual review", PRIYA)),
            "the dry run changed nothing: her note is still found")
    cert = led.erase(subject=JANE, reason="erasure request 2026-001")
    Path(CERTIFICATE).write_text(json.dumps(cert.to_dict(), indent=2) + "\n")
    s.did("erased: " + counted(cert.by_kind))
    s.did(f"answers built on her data: asked by {', '.join(a['asked_by'] for a in cert.answers) or 'no one'}")
    s.did(f"certificate written to {CERTIFICATE}")
    s.cli(f"receipt erase --subject {JANE} --reason \"erasure request 2026-001\" --certificate {CERTIFICATE}")
    s.check(not any("Jane" in p for p in passages(led, "Jane Doe annual review", PRIYA)),
            "a search as group:hr finds nothing about her")
    s.check(led.get(digest)["status"] == "erased" and led.get(digest)["payload"] == "",
            "the digest built partly from her note is erased with it")
    s.check(led.get(ids[POLICY_URI])["status"] == "active"
            and any("three days" in p for p in passages(led, "work from home", PRIYA)),
            "the policy, the digest's other input, stays")
    left = tables_containing(led, "annual review is on 14 November", "14 November", "Jane Doe", "jane.doe", "jane-doe")
    s.check(left == {}, "no table in the schema holds her text, her name or her identifier"
            + ("" if not left else f": {left}"))
    s.check(bool(tables_containing(led, "work from home")), "the same search does see what stays")
    s.end()

    s = Step(6, "A separate reader checks the certificate against the database")
    command = [sys.executable, "-m", "receiptdb.cli", "--schema", SCHEMA, "verify-erasure", CERTIFICATE,
               "--subject", JANE]
    out = run_command(command)
    s.cli(f"receipt verify-erasure {CERTIFICATE} --subject {JANE}")
    for line in (out.stdout + out.stderr).strip().splitlines():
        s.did(line)
    s.check(out.returncode == 0 and "no leftovers" in out.stdout, "verify-erasure finds nothing left")
    s.end()


def main() -> int:
    print(f"ReceiptDB worked example: withdraw a source, erase a person (schema {SCHEMA})")
    led = fresh_schema()
    try:
        run(led)
    except Failed:
        print("\na check failed: the run stops here")
        return 1
    finally:
        led.close()
    print("\nevery check held")
    return 0


if __name__ == "__main__":
    sys.exit(main())
