"""The first-meeting demo, "the AI assistant that shows its work": `examples/demo/assistant.py`, page docs/demo.md.

It runs end to end with no model or key, and each step's key fact holds: the receipt names its source, the contractor's
answer leaves out the board paper, the old answer goes stale, the erasure certificate verifies (counting the support
ticket the detector found her address in as not reached, until the privacy team confirms it is hers and a second
erasure takes it), and step 1's receipt verifies later while an edited copy doesn't. Each run uses `receipt_test_demo_assistant`, never the demo's schema.
"""

import importlib.util
import json
import os
import re
import subprocess
import sys
from pathlib import Path

import psycopg
import pytest

from receiptdb import Ledger

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "examples/demo/assistant.py"
SCHEMA = "receipt_test_demo_assistant"


@pytest.fixture(scope="module", autouse=True)
def postgres():
    try:
        Ledger.connect(schema=SCHEMA).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")


def run(cwd: Path, *args: str, stdin: str = "") -> subprocess.CompletedProcess:
    env = {**os.environ, "RECEIPTDB_DEMO_SCHEMA": SCHEMA, "NO_COLOR": "1"}
    return subprocess.run([sys.executable, str(SCRIPT), *args], cwd=cwd, env=env, input=stdin, capture_output=True,
                          text=True, timeout=120)


def steps(out: str) -> dict[int, str]:
    return {int(m.group(1)): m.group(2) for m in re.finditer(r"^── (\d)\. .*?\n(.*?)(?=^── \d\. |\Z)", out, re.S | re.M)}


def test_the_demo_runs_offline_and_each_step_shows_its_fact(tmp_path):
    r = run(tmp_path)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "offline" in r.stdout.splitlines()[0] and "✗" not in r.stdout
    assert r.stdout.rstrip().endswith("(ledger: schema receipt_test_demo_assistant)")
    b = steps(r.stdout)
    assert sorted(b) == [1, 2, 3, 4, 5, 6] and all("✓" in body for body in b.values())

    # 1: the answer and its receipt: the source, its version, who may read it
    assert "up to two days a week" in b[1]
    assert re.search(r"source hr://policies/hybrid-working  version [0-9a-f]{10} \(Hybrid working policy \(HR-07, "
                     r"version 3\)\)  readers everyone", b[1])
    assert re.search(r"ingested mail://support/inbox/2026-10-14-rotor +readers group:support, about nobody: the "
                     r"detector raised it \(personal data: 1 EMAIL_ADDRESS\)", b[1])
    assert "about person:rosa.kettleby@fernhollow.example" in b[1]
    receipt = json.loads((tmp_path / "receipt-mina-1.json").read_text())
    assert [s["uri"] for s in receipt["sources"]] == ["hr://policies/hybrid-working"]

    # 2: the same question; the contractor never sees the board paper, and the receipt says why
    mina, theo = b[2].split("theo (contractor) asks")
    assert "April 2027" in mina and "board://papers/bp-2026-11-leeds" in mina and "readers group:employees" in mina
    assert "April 2027" not in theo and "board://" not in theo.split("theo searched as")[0]
    assert "the board paper's readers are group:employees" in theo

    # 3: the old answer is flagged stale, the digest built on it follows, and the re-ask has the new answer
    assert "superseded: 1 answer, 2 chunks, 2 embeddings, 1 source, 1 summary" in b[3]
    assert "stale: the answer given to mina" in b[3]
    assert re.search(r"rebuilt on version 4: Weekly people digest: .*three days", b[3], re.S)
    assert "up to three days a week" in b[3] and "(HR-07, version 4)" in b[3]

    # 4: erased from chunks, vectors, summaries and answers; the certificate; the independent check
    assert "erased: 1 answer, 1 chunk, 1 embedding, 1 source, 1 summary" in b[4]
    assert "I have no sources you may see for that." in b[4]
    # the first erasure counts the ticket not reached, and its check says not yet done, not "complete"
    assert "not reached: 1 record a detector linked to her" in b[4]
    first, second = b[4].split("promote_candidates=True)")
    assert re.search(r"^ *checked 5 erased records: ok true, complete false$", first, re.M)
    assert re.search(r"^ *not yet done: 1 record where a detector found the subject", first, re.M)
    # confirmed hers: one erasure with promote_candidates, then both certificates check complete
    assert "erased: 1 chunk, 1 embedding, 1 source; promoted 1, 0 not reached" in second
    assert re.findall(r"^ *checked (\d) erased records: ok true, complete true$", second, re.M) == ["5", "3"]
    assert not re.search(r"^ *not yet done:", second, re.M)
    cert = json.loads((tmp_path / "rosa-erasure.json").read_text())
    assert cert["counts"] == {"answer": 1, "chunk": 1, "embedding": 1, "source": 1, "summary": 1}
    assert cert["scope"]["candidates"] == {"removed": 0, "records_not_reached": 1, "hashed": 1}
    cert2 = json.loads((tmp_path / "rosa-erasure-2.json").read_text())
    assert cert2["counts"] == {"chunk": 1, "embedding": 1, "source": 1}
    assert cert2["scope"]["candidates"] == {"promoted": 1, "removed": 1, "records_not_reached": 0, "hashed": 0}
    led = Ledger.connect(schema=SCHEMA)
    try:
        hits = led.conn.execute(f"SELECT count(*) AS n FROM {SCHEMA}.records WHERE payload ILIKE '%Kettleby%' "
                                "OR meta::text ILIKE '%Kettleby%' OR subjects::text ILIKE '%Kettleby%'").fetchone()["n"]
        cands = led.conn.execute(f"SELECT count(*) AS n FROM {SCHEMA}.subject_candidates").fetchone()["n"]
    finally:
        led.close()
    assert hits == 0 and cands == 0  # the ticket's text too, and no candidate left proposed

    # 5: step 1's receipt verifies against the ledger; an edited copy doesn't
    assert "✓ the receipt's question, answer, asker and time hash to its answer ID" in b[5]
    assert "its status today: superseded" in b[5] and "doesn't verify" in b[5]

    # 6: the LangChain diff, printed, not run
    assert "+from receiptdb.integrations.langchain import ReceiptVectorStore" in b[6]
    assert "-from langchain_core.vectorstores import InMemoryVectorStore" in b[6]
    assert re.search(r"\(3 lines of\s+code changed, 1 added\)", b[6])  # the docstring isn't counted

    again = run(tmp_path)  # deterministic: the same output but for the IDs and times
    norm = lambda s: re.sub(r"\b[0-9a-f]{10,16}\b|\d\d:\d\d:\d\d \w+", "…", s)  # noqa: E731
    assert norm(again.stdout) == norm(r.stdout)


def test_step_jumps_and_pause_waits(tmp_path):
    r = run(tmp_path, "--step", "4")
    assert r.returncode == 0, r.stdout + r.stderr
    assert sorted(steps(r.stdout)) == [4, 5, 6]  # 1 to 3 ran silently first, so 5 still has step 1's receipt
    paused = run(tmp_path, "--pause", "--beat", "5", stdin="\n")  # --beat, the old name, still works
    assert paused.returncode == 0, paused.stdout + paused.stderr
    assert "[Enter for step 6]" in paused.stdout and "[Enter for step 5]" not in paused.stdout


def test_pause_with_no_input_runs_through(tmp_path):
    """`--pause` where nothing can press Enter (a script, a tool's shell) finishes every step instead of failing."""
    r = run(tmp_path, "--pause")
    assert r.returncode == 0, r.stdout + r.stderr
    assert sorted(steps(r.stdout)) == [1, 2, 3, 4, 5, 6]
    assert "running the rest without pausing" in r.stdout


def test_live_mode_uses_the_configured_model(monkeypatch, tmp_path, capsys):
    """--live answers through receiptdb.llm's `answer_question` with the model `chat_from_spec` gives; a stub here."""
    class Stub:
        name, served_by, destination = "stub:model", "stub:model", "local"

        def json(self, system, content, schema, max_tokens=16000):
            first = re.search(r"\[1\] (.*?)(?:\n\n\[2\]|\n\nQuestion:)", content, re.S).group(1)
            return {"answer": f"Per [1]: {first}", "used": [1]}

    monkeypatch.setenv("RECEIPTDB_DEMO_SCHEMA", SCHEMA)
    monkeypatch.chdir(tmp_path)
    spec = importlib.util.spec_from_file_location("demo_assistant", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    import receiptdb.llm
    monkeypatch.setattr(receiptdb.llm, "chat_from_spec", lambda *a, **k: Stub())
    assert mod.main(["--live"]) == 0
    out = capsys.readouterr().out
    assert "live: stub:model writes the answers" in out and "Per [1]: Everyone at Quillmere" in out
    assert "assistant:stub:model@1" in out
