"""The AI assistant that shows its work: Quillmere's internal assistant, in six steps (about five minutes presented).

    make demo-assistant                    offline and deterministic: no model, no API key
    make demo-assistant ARGS=--pause       presenter mode: Enter between steps
    make demo-assistant ARGS="--step 4"    jump to step 4 (the earlier steps run silently first)
    make demo-assistant ARGS=--live        the model RECEIPTDB_MODEL names writes the answers (docs/getting-started.md)

Quillmere is a fictional company; every document, person and number here is synthetic. Community edition only: no
licence key and no Enterprise feature. Docs: docs/demo.md.

1. Every answer has a receipt        the exact sources, their versions, who could see them
2. Access follows the data           an employee and a contractor ask the same question
3. When the facts change             the policy changes: the old answer and a digest built on it follow
4. "Forget me"                       a customer erased from every copy, a certificate, an independent check; then
                                     the support ticket a detector found her address in, confirmed and erased
5. Proof later                       step 1's saved receipt checked against the ledger
6. This small in your stack          the whole integration into a LangChain app, as a diff

Offline, the answers are written by `extractive` below, a stand-in for the model that answers with the passage
sharing the most words with the question: everything else (search, labels, receipts, staleness, erasure) is the
library's, the same in both modes. The vectors come from `HashEmbedder` in both modes, so retrieval is deterministic.

It works in its own schema, `receipt_demo_quillmere` (RECEIPTDB_DEMO_SCHEMA overrides it), which it drops and makes
again at the start; it refuses a schema of that name that it didn't make. It writes `rosa-erasure.json` and
`rosa-erasure-2.json` (step 4) and `receipt-mina-1.json` (step 1) to the current directory.

Each new source is screened by the personal-data detector on the built-in pattern engine
(`PiiDetector(engine="patterns")`, what `RECEIPTDB_SCAN=pii` with `RECEIPTDB_PII_ENGINE=patterns` builds): offline,
no model. It raises the support ticket (`TICKET`), which names Rosa's email address and carries no subject label.
"""

import argparse
import contextlib
import difflib
import io
import json
import os
import re
import subprocess
import sys
import textwrap
from datetime import datetime
from pathlib import Path

from psycopg import sql

from receiptdb import HashEmbedder, Hit, Ledger, NotFoundError, Policy
from receiptdb.ledger import counted
from receiptdb.pii import PiiDetector
from receiptdb.verify import verify_receipt

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
FILES = HERE / "files"
SCHEMA = os.environ.get("RECEIPTDB_DEMO_SCHEMA", "receipt_demo_quillmere")
MARKER = "receiptdb demo: the AI assistant that shows its work (dropped and made again by each run)"
RECEIPT_FILE, CERTIFICATE, SECOND = "receipt-mina-1.json", "rosa-erasure.json", "rosa-erasure-2.json"
EMB = HashEmbedder()

POLICY = "hr://policies/hybrid-working"
BOARD = "board://papers/bp-2026-11-leeds"
GUIDE = "wiki://office-guide"
CUSTOMER = "crm://customers/fernhollow-labs/rosa-kettleby"
# her email address, what a detector's candidate names (.example is reserved, RFC 2606: fictional by construction)
ROSA = "person:rosa.kettleby@fernhollow.example"
ERASURE = "erasure request ER-2026-031"
CONFIRMED = "erasure request ER-2026-031: the support ticket a detector found her address in, confirmed hers"
OWN = {"trust": "verified", "unknown_provenance": False}  # Quillmere's own documents
DOCUMENTS = [  # (file, URI, labels): who may read it and, for the customer file, whom it is about
    ("hybrid-working-policy.md", POLICY, {**OWN, "license": "internal"}),
    ("office-guide.md", GUIDE, {**OWN, "license": "internal"}),
    ("board-paper-leeds.md", BOARD, {**OWN, "license": "restricted", "readers": ["group:employees"]}),
    ("customer-rosa-kettleby.md", CUSTOMER, {**OWN, "license": "restricted", "readers": ["group:employees"],
                                             "subjects": [ROSA]}),
]
# A support ticket naming her email address, labelled for who may read it (support) but not for whom it is about: the
# detector raises it at ingest and proposes her address as a candidate. Apart from the address, its words avoid the
# other steps' questions; its readers keep it out of every search here.
TICKET = "mail://support/inbox/2026-10-14-rotor"
TICKET_LABELS = {**OWN, "license": "internal", "readers": ["group:support"]}
TICKET_TEXT = ("# Support ticket, 14 October 2026: a rotor replacement\n\nA customer wrote from "
               "rosa.kettleby@fernhollow.example about a centrifuge rotor that arrived cracked. Support sent a "
               "replacement by courier the next morning.\n")
# Who is asking: Community takes the caller's principals as given (your app authenticates them; docs/demo.md)
PEOPLE = {"mina": ("user:mina", "group:employees"), "theo": ("user:theo", "group:contractors")}
ROLE = {"mina": "employee", "theo": "contractor"}

COLOUR = sys.stdout.isatty() and not os.environ.get("NO_COLOR")
B, D, Y, G, R, X = (("\033[1m", "\033[2m", "\033[33m", "\033[32m", "\033[31m", "\033[0m") if COLOUR
                    else ("",) * 6)


class Failed(Exception):
    """A step's key fact didn't hold."""


def check(ok: bool, what: str) -> None:
    print(f"  {G + '✓' if ok else R + '✗'}{X} {what}")
    if not ok:
        raise Failed(what)


def say(text: str = "", indent: int = 2) -> None:
    print(textwrap.fill(text, 110, initial_indent=" " * indent, subsequent_indent=" " * (indent + 2)) if text else "")


def short(rid: str) -> str:
    return rid[:10]


def when(iso: str) -> str:
    return datetime.fromisoformat(iso).astimezone().strftime("%H:%M:%S %Z")


def readers(acl) -> str:
    return " AND ".join(" or ".join(c) for c in acl) or "everyone"


# ------------------------------------------------------------------ the offline answerer (a stand-in for the model)

STOP = {"what", "when", "with", "does", "have", "from", "that", "this", "much", "there", "which", "about", "your",
        "their", "the", "and", "for", "plan", "many", "week", "days", "work"}


def words(text: str) -> set[str]:
    return {w for w in re.findall(r"[a-z0-9-]+", text.lower().replace("'s", "")) if len(w) >= 4 and w not in STOP}


def relevant(question: str, hits: list[Hit]) -> list[Hit]:
    """The passages worth showing the answerer: those sharing the most words with the question (none if none do)."""
    q = words(question)
    scored = [(len(q & words(h.payload)), h) for h in hits]
    best = max((n for n, _ in scored), default=0)
    return [h for n, h in scored if n and n == best]


def extractive(question: str, passages: list[str]) -> str:
    """Offline stand-in for the model, for the demo only: the answer is the best passage, quoted."""
    return passages[0]


class Assistant:
    """Search as the caller, answer, record the receipt: what an app on ReceiptDB does for every question."""

    def __init__(self, led: Ledger, live: bool):
        self.led = led
        if live:
            from receiptdb.llm import answer_question, chat_from_spec
            chat = chat_from_spec()  # RECEIPTDB_MODEL, RECEIPTDB_MODEL_BASE_URL, ... (docs/getting-started.md)
            self.destination, self.transform = chat.destination, f"assistant:{chat.name}@1"
            self.compose = lambda q, ps: answer_question(chat, q, ps).text
            self.mode = f"live: {chat.name} writes the answers"
        else:
            self.destination, self.transform = "local", "assistant:extractive@1"
            self.compose, self.mode = extractive, "offline: an extractive stand-in writes the answers, no API key"

    def ask(self, who: str, question: str) -> str | None:
        policy = Policy(principals=PEOPLE[who], kinds=("chunk",), destination=self.destination)
        hits = relevant(question, self.led.search(question, EMB, policy, k=5))
        print(f"\n  {B}{who}{X} {D}({ROLE[who]}){X} asks: {question}")
        if not hits:
            say(f"{B}assistant:{X} I have no sources you may see for that.")
            return None
        answer = self.compose(question, [h.payload for h in hits])
        rid = self.led.record_answer(question, answer, [h.record_id for h in hits], self.transform, asked_by=who,
                                     destination=self.destination)
        say(f"{B}assistant:{X} {answer}")
        return rid

    def audit(self, rid: str) -> dict:
        """The answer's audit record: what `receipt audit` exports for it."""
        asked_by = self.led.get(rid)["meta"]["asked_by"]
        return next(r for r in self.led.audit_answers(asked_by=asked_by) if r["answer_id"] == rid)

    def receipt(self, rid: str) -> dict:
        """Print the answer's receipt: each source behind it, its version and who may read it; return the record."""
        a = self.audit(rid)
        print(f"  {D}receipt {short(rid)} · asked by {a['asked_by']} at {when(a['answered_at'])} · "
              f"{a['produced_by']} · status {a['status']}{X}")
        for s in a["sources"]:
            src = self.led.get(s["id"])
            print(f"  {D}  source {s['uri']}  version {short(s['id'])} ({src['payload'].splitlines()[0].lstrip('# ')})"
                  f"  readers {readers(src['acl'])}  {s['status']}{X}")
        print(f"  {D}  the answer itself may be read by: {readers(a['labels']['readers'])}{X}")
        return a


# ------------------------------------------------------------------------------------------------ the steps

def paragraphs(text: str) -> list[str]:
    return [p.strip() for p in text.split("\n\n") if p.strip() and not p.lstrip().startswith("#")]


def ingest(led: Ledger, name: str | None, uri: str, labels: dict, text: str | None = None) -> str:
    """A source, its paragraphs as chunks, their vectors: what `receipt ingest` does for a file."""
    text = (FILES / name).read_text() if text is None else text
    src = led.put_source(text, uri, labels)
    chunks = [led.derive("chunk", p, [src], "split:paragraph@1") for p in paragraphs(text)]
    led.embed_many(chunks, EMB)
    return src


def step1(led, bot, state):
    for name, uri, labels in DOCUMENTS:
        ingest(led, name, uri, labels)
        about = f", about {labels['subjects'][0]}" if "subjects" in labels else ""
        print(f"  {D}ingested {uri:<46} readers {readers([labels.get('readers', [])] if 'readers' in labels else [])}"
              f"{about}{X}")
    ticket = ingest(led, None, TICKET, TICKET_LABELS, TICKET_TEXT)
    raised = [v for v in led.verdicts(ticket) if v["outcome"] == "raised"]
    print(f"  {D}ingested {TICKET:<46} readers {readers([TICKET_LABELS['readers']])}, about nobody: "
          f"the detector raised it ({'; '.join(v['reason'] for v in raised) or 'nothing'}){X}")
    state["ticket"] = ticket
    rid = bot.ask("mina", "How many days a week can I work from home?")
    a = bot.receipt(rid)
    Path(RECEIPT_FILE).write_text(json.dumps(a, indent=2) + "\n")
    print(f"  {D}receipt saved to {RECEIPT_FILE}: the same record `receipt audit` exports{X}")
    check([s["uri"] for s in a["sources"]] == [POLICY], "the receipt names its source, at its exact version")
    check(led.get(ticket)["status"] == "active" and [v["reason"] for v in raised] == ["personal data: 1 EMAIL_ADDRESS"],
          "the detector raised the support ticket, and left it active")
    state["first"] = rid


def step2(led, bot, state):
    q = "What is the plan for the Leeds office?"
    mina = bot.ask("mina", q)
    bot.receipt(mina)
    theo = bot.ask("theo", q)
    t = bot.receipt(theo)
    say(f"{D}theo searched as {', '.join(PEOPLE['theo'])}; the board paper's readers are group:employees, so the "
        f"search never returned it, and the model never saw it{X}")
    try:
        led.get(mina, Policy(principals=PEOPLE["theo"]))
        opened = True
    except NotFoundError:  # for him it doesn't exist: it inherited the board paper's readers
        opened = False
    say(f"{D}theo can't open mina's answer either: it inherited readers group:employees from the board paper{X}")
    check(BOARD in led.get(mina)["origins"], "mina's answer comes from the board paper")
    check(BOARD not in [s["uri"] for s in t["sources"]] and "April 2027" not in led.get(theo)["meta"]["answer"],
          "theo's answer excludes the board paper")
    check(not opened, "theo can't read mina's answer")


def people_digest(sources: list[dict]) -> str:
    """The assistant's weekly digest of two sources: here their first paragraphs (an app's model would write it)."""
    return "Weekly people digest: " + " ".join(paragraphs(s["payload"])[0] for s in sorted(sources, key=lambda s: s["payload"]))


def step3(led, bot, state):
    inputs = [led.list_records(kind="source", uri=uri, status="active", limit=1)[0] for uri in (POLICY, GUIDE)]
    digest = led.derive("summary", people_digest(inputs), [i["id"] for i in inputs], "digest:weekly@1",
                        labels={"ai_generated": True})
    say(f"{D}earlier this week the assistant wrote a digest from the policy and the office guide: summary "
        f"{short(digest)}{X}")
    say("HR publishes version 4 of the policy: three days a week, not two.")
    new = ingest(led, "hybrid-working-policy-v4.md", POLICY, DOCUMENTS[0][2])
    impact = led.supersede(POLICY, new, reason="HR-07 version 4")
    say(f"{Y}superseded: {counted(impact.by_kind)}{X}")
    for row in led.audit_answers(source_uri=POLICY):
        if row["status"] == "superseded":
            say(f"{Y}stale:{X} the answer given to {B}{row['asked_by']}{X} at {when(row['answered_at'])}: "
                f"\"{row['question']}\", to follow up")
    rebuilt = led.rederive({"digest:": lambda old, inputs: people_digest(inputs)}, embedder=EMB)
    fresh = led.get(rebuilt["done"][0]) if rebuilt["done"] else None
    say(f"the digest was superseded with it, then rebuilt on version 4: {D}{fresh['payload'] if fresh else '(not rebuilt)'}{X}")
    again = bot.ask("mina", "How many days a week can I work from home?")
    r = bot.receipt(again)
    check(led.get(state["first"])["status"] == "superseded", "the old answer is flagged stale (superseded)")
    check(led.get(digest)["status"] == "superseded" and fresh is not None and "three days" in fresh["payload"],
          "the digest built from the old version followed, and was rebuilt")
    check("three days" in r["answer"] and [s["id"] for s in r["sources"]] == [new],
          "asking again gives the new answer, and its receipt cites version 4")


def step4(led, bot, state):
    q = "What did Rosa Kettleby order last quarter?"
    rid = bot.ask("mina", q)
    chunks = [r["id"] for r in led.list_records(kind="chunk", uri=CUSTOMER, limit=100)]
    summary = led.derive("summary", "Account summary, Fernhollow Labs: " + led.get(chunks[0])["payload"], chunks,
                         "summary:account@1", labels={"ai_generated": True})
    say(f"{D}the assistant also keeps an account summary built from her file: summary {short(summary)}{X}")
    say("Rosa Kettleby asks Quillmere to forget her (GDPR Art. 17).")
    cert = led.erase(subject=ROSA, reason=ERASURE)
    Path(CERTIFICATE).write_text(json.dumps(cert.to_dict(), indent=2) + "\n")
    say(f"{G}erased:{X} {counted(cert.by_kind)}; tombstones kept for audit")
    say(f"the certificate lists the answers already given from her data: "
        f"{', '.join(a['asked_by'] + ' at ' + when(a['answered_at']) for a in cert.answers)}")
    first = cert.to_dict()["scope"].get("candidates", {})
    say(f"{Y}not reached:{X} {first.get('records_not_reached', 0)} record a detector linked to her: nobody has "
        "confirmed it is hers, so the certificate counts it rather than erasing it")
    say(f"{D}certificate written to {CERTIFICATE} (digest {cert.to_dict()['digest'][:16]}…){X}")
    after = bot.ask("mina", q)
    print(f"\n  {D}an independent check, from the database, by a separate process:{X}")
    one = verify_erasure_json(led, CERTIFICATE)
    say(f"the privacy team opens the record: the support ticket, {TICKET}, names her email address. They confirm "
        "it is hers and erase it, the confirmation and the erasure in one transaction:")
    print(f"  {D}led.erase(subject=ROSA, reason=..., promote_candidates=True){X}")
    second = led.erase(subject=ROSA, reason=CONFIRMED, promote_candidates=True)
    Path(SECOND).write_text(json.dumps(second.to_dict(), indent=2) + "\n")
    closed = second.to_dict()["scope"].get("candidates", {})
    say(f"{G}erased:{X} {counted(second.by_kind)}; promoted {closed.get('promoted', 0)}, "
        f"{closed.get('records_not_reached', 0)} not reached")
    both = [verify_erasure_json(led, f) for f in (CERTIFICATE, SECOND)]
    check(set(cert.by_kind) >= {"chunk", "embedding", "summary", "answer"},
          "her chunks, vectors, summary and answer are erased with her file")
    check(after is None and led.get(summary)["status"] == "erased" and led.get(rid)["status"] == "erased",
          "nothing about her is found or kept")
    check(first.get("records_not_reached") == 1 and one["ok"] and not one["complete"] and one["outstanding"],
          "the first certificate counts the ticket not reached, and the check says not yet done")
    check(closed.get("promoted") == 1 and closed.get("records_not_reached") == 0
          and led.get(state["ticket"])["status"] == "erased", "confirmed hers, the ticket is erased: none left unreached")
    check(all(r["ok"] and r["complete"] for r in both), "verify-erasure confirms both certificates: complete")


def verify_erasure_json(led: Ledger, certificate: str) -> dict:
    """`receipt verify-erasure --json` on a certificate, a separate process; its result printed, and returned."""
    print(f"  {D}$ receipt verify-erasure {certificate} --subject {ROSA} --json{X}")
    schema = led.conn.execute("SELECT current_schema() AS s").fetchone()["s"]
    out = subprocess.run([sys.executable, "-m", "receiptdb.cli", "--schema", schema, "verify-erasure", certificate,
                          "--subject", ROSA, "--json"], capture_output=True, text=True)
    try:
        result = json.loads(out.stdout)
    except ValueError:
        for line in (out.stdout + out.stderr).strip().splitlines():
            say(line, 4)
        return {"ok": False, "complete": False, "outstanding": []}
    n = result["records_checked"]
    say(f"checked {n} erased {'record' if n == 1 else 'records'}: ok {str(result['ok']).lower()}, complete "
        f"{str(result['complete']).lower()}", 4)
    for kind in ("problems", "outstanding"):
        for line in result[kind]:
            say(f"{'problem' if kind == 'problems' else 'not yet done'}: {line}", 4)
    return result


def step5(led, bot, state):
    saved = json.loads(Path(RECEIPT_FILE).read_text())
    say(f"weeks later, someone asks what mina was told at {when(saved['answered_at'])}. The receipt saved in "
        f"step 1 ({RECEIPT_FILE}):")
    say(f"{D}\"{saved['answer']}\"  from {saved['sources'][0]['uri']} version {short(saved['sources'][0]['id'])}{X}")
    # The library's check (receiptdb.verify.verify_receipt; `receipt verify-receipt` in the CLI), by content address:
    # the receipt's text hashes to its answer ID, and down the lineage each stored record's text to its own.
    good = verify_receipt(led.conn, saved).checks
    for ok, what in good:
        check(ok, what)
    now = led.get(saved["answer_id"])
    say(f"its status today: {Y}{now['status']}{X} ({now['status_reason']}): right when given, stale since step 3")
    forged = {**saved, "answer": saved["answer"] + " Directors may approve a fourth day."}
    bad = verify_receipt(led.conn, forged).checks
    say(f"a copy with one sentence added (\"Directors may approve a fourth day.\"): {R}doesn't verify{X} "
        f"({sum(not ok for ok, _ in bad)} check fails)")
    check(all(ok for ok, _ in good) and not all(ok for ok, _ in bad), "the earlier receipt verifies; an edited copy doesn't")


def step6(led, bot, state):
    before, after = (ROOT / "examples/langchain_rag" / f for f in ("before.py", "after.py"))
    say(f"{D}examples/langchain_rag: a LangChain RAG app before and after ReceiptDB (run it with make "
        f"example-langchain; it needs a model key){X}")
    print()
    diff = difflib.unified_diff(before.read_text().splitlines(), after.read_text().splitlines(),
                                "before.py", "after.py", lineterm="", n=0)
    removed = added = 0
    for line in diff:
        if line.startswith(("---", "+++", "@@")):
            continue
        colour = G if line.startswith("+") else R if line.startswith("-") else D
        if line[1:].strip() and not line[1:].lstrip().startswith(('"""', "#")):  # code only: not the docstring
            removed += line[:1] == "-"
            added += line[:1] == "+"
        print(f"    {colour}{line}{X}")
    changed = min(removed, added)
    print()
    say(f"You swap the vector store and record each answer; the app, its retriever and its model stay. "
        f"{D}({changed} lines of code changed, {added - changed} added){X}")
    check(changed > 0, "the diff is the whole integration")


STEPS = [
    (step1, "Every answer has a receipt",
     "Quillmere's internal assistant answers from four documents, each ingested with its labels."),
    (step2, "Access follows the data",
     "An employee and a contractor ask the same question. The board paper is for employees only."),
    (step3, "When the facts change, the answers follow", "The hybrid-working policy is updated."),
    (step4, "\"Forget me\"", "A customer named in Quillmere's files asks to be erased."),
    (step5, "Proof later", "Verify an earlier receipt against the ledger."),
    (step6, "This small in your stack", "The whole integration, in an app you already run."),
]


def fresh_schema() -> Ledger:
    led = Ledger.connect(schema=SCHEMA)
    row = led.conn.execute(
        """SELECT obj_description(n.oid, 'pg_namespace') AS note,
                  (SELECT count(*) FROM information_schema.tables t WHERE t.table_schema = n.nspname) AS tables
           FROM pg_namespace n WHERE n.nspname = %s""", (SCHEMA,)).fetchone()
    if row and row["tables"] and row["note"] != MARKER:
        led.close()
        sys.exit(f"schema {SCHEMA} holds tables this demo didn't make; set RECEIPTDB_DEMO_SCHEMA to another name")
    led.init_schema(reset=True)
    led.conn.execute(sql.SQL("COMMENT ON SCHEMA {} IS {}").format(sql.Identifier(SCHEMA), sql.Literal(MARKER)))
    led.scanners = [PiiDetector(engine="patterns")]  # each new source screened for personal data, offline
    return led


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--pause", action="store_true", help="presenter mode: wait for Enter between steps")
    ap.add_argument("--step", type=int, default=1, choices=range(1, len(STEPS) + 1), metavar="N",
                    help="start at step N (1-6); the earlier steps run first, silently")
    ap.add_argument("--beat", dest="step", type=int, choices=range(1, len(STEPS) + 1), help=argparse.SUPPRESS)  # the old name
    ap.add_argument("--live", action="store_true", help="the model RECEIPTDB_MODEL names writes the answers")
    args = ap.parse_args(argv)
    try:
        if args.live:
            sys.path.insert(0, str(ROOT))
            from demo.needs import load_env
            load_env()  # the repository's .env (ANTHROPIC_API_KEY=...), as the other live demos read it
            from receiptdb.llm import chat_from_spec
            chat_from_spec()  # a missing key or SDK is one line, before the schema is reset
    except Exception as e:  # noqa: BLE001 - receiptdb.llm.ModelError, or the provider's own
        sys.exit(f"--live: {e} (set RECEIPTDB_MODEL and its settings: docs/getting-started.md)")
    led = fresh_schema()
    try:
        bot = Assistant(led, args.live)
        print(f"{B}Quillmere's AI assistant, on ReceiptDB: the assistant that shows its work{X}  {D}({bot.mode}){X}")
        state: dict = {}
        for n, (step, title, lede) in enumerate(STEPS, 1):
            if n < args.step:
                with contextlib.redirect_stdout(io.StringIO()):
                    step(led, bot, state)
                continue
            if args.pause and n > args.step:
                try:
                    input(f"\n{D}[Enter for step {n}]{X}")
                except EOFError:  # no input to read Enter from (a script, a tool's shell): carry on without pausing
                    print(f"\n{D}(no input to read Enter from: running the rest without pausing){X}")
                    args.pause = False
            print(f"\n{B}── {n}. {title} {'─' * (70 - len(title))}{X}")
            say(f"{D}{lede}{X}")
            step(led, bot, state)
    except Failed as e:
        print(f"\n{R}a key fact didn't hold: {e}{X}")
        return 1
    finally:
        led.close()
    print(f"\n{G}every step's key fact held{X}  {D}(ledger: schema {SCHEMA}){X}")
    return 0


if __name__ == "__main__":
    sys.path.insert(0, str(ROOT))
    from demo import needs
    needs.run(lambda: sys.exit(main()))
