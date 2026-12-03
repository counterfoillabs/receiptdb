"""The flagship demo runs offline and each scene shows what it claims."""

import re

import psycopg
import pytest

from tests.helpers import DSN


def test_flagship_demo_scenes(capsys, monkeypatch, tmp_path):
    from demo import flagship
    try:
        psycopg.connect(DSN).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    monkeypatch.chdir(tmp_path)  # the audit export is written to the working directory
    monkeypatch.setattr(flagship, "SCHEMA", "receipt_test_flagship")  # never reset the demo's own schema
    monkeypatch.setattr("sys.argv", ["flagship"])
    flagship.main()
    out = re.sub(r"\x1b\[[0-9;]*m", "", capsys.readouterr().out)
    scene = lambda n: out.split(f"── {n}.")[1].split(f"── {n + 1}.")[0]  # noqa: E731

    s1 = scene(1)
    assert "ninety (90) days" in s1.split("sam (sales) asks")[0]
    assert "I don't have any sources you're allowed to see" in s1.split("sam (sales) asks")[1]
    assert "0 digests visible to sam" in s1 and "readers group:legal" in s1
    # the digest is built from every chunk not about Jane, however many the corpus has (EN-2)
    passages = sum(len(d.paragraphs) for d in flagship.DOCS if d.uri != flagship.JANE)
    assert f"weekly digest built from {passages} passages" in s1
    assert "email://legal-inbox/globex-renewal-offer" in s1 and "quarantined: possible prompt injection" in s1
    assert "7 days" not in s1.split("dana (legal) asks")[1].split("sam (sales) asks")[0]  # the injection never lands

    s2 = scene(2)
    assert "2 answers given from the old clause" in s2
    assert "dana@acme.com" in s2 and "omar@acme.com" in s2
    assert "lee's liability answer stays valid" in s2 and "(active)" in s2
    followup = s2.split("following up:")[1]  # the flagged questions are re-answered on the amendment
    assert "changed for dana@acme.com" in followup and "[-ninety-]{+sixty+}" in followup
    assert "2 people to tell" in followup
    assert "rebuilt on the current version" in s2 and "sixty (60) days" in s2.split("rebuilt on the current version")[1]

    s3 = scene(3)  # egress and grounding
    hosted = s3.split("asks the hosted assistant")[1].split("asks the on-premises assistant")[0]
    assert "I don't have any sources" in hosted and "€400,000" not in hosted          # the memo never goes to Claude
    assert "settle below €400,000" in s3.split("asks the on-premises assistant")[1]   # it's fine on-premises
    assert "flagged: egress violation (1 passage" in s3 and "egress_violation event" in s3
    assert "1 of 2 sentences not supported" in s3 and "early-termination fee of €250,000" in s3
    assert "1 ungrounded answer" in s3

    s4 = scene(4)
    assert "1 memory" in s4.split("dry run:")[1].split("\n")[0]
    assert "certificate lists the answer already given: priya@acme.com" in s4
    assert s4.rstrip().endswith("I don't have any sources you're allowed to see for that.")

    s5 = scene(5)
    # 3 before the amendment, 2 re-answered after, and the embellished one (flagged by grounding)
    assert "6 answers used dms://legal/globex-msa-2025" in s5
    assert s5.count("superseded") == 2 and "1 erased answer is still accounted for" in s5
    assert (tmp_path / "demo-audit.jsonl").read_text().count("\n") == 9
