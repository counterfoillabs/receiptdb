"""The runbooks' format (M5-22, ADR-0035 point 7 and decided 1 to 8): every alert the chart can render has its page
or is on the named list of Enterprise pages to come; every page has the six headings, a footer naming a real commit
and its drill, commands that parse, and is reachable; the export carries them. The drills are tests/runbooks/."""

import ast
import re
import shlex
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
PAGES = ROOT / "docs" / "runbooks"
CHART = ROOT / "deploy" / "helm" / "receiptdb"
DRILLS = ROOT / "tests" / "runbooks" / "test_drills.py"

# Community's pages (decided 1): those the chart's alerts link and those an operator finds by a symptom.
COMMUNITY = ["webhooks", "answer-spans", "onetrust", "tenant-not-ready", "pii-candidates", "imports", "quarantine",
             "dsr-deferred", "rederive", "legal-holds", "cascade", "failed-migration", "transaction-pooler",
             "search-index", "database-failover", "read-only-database"]
# Enterprise's, written to the same shape for Enterprise 1.0.0 (decided 1): until then these alerts keep their long
# descriptions and carry no runbook_url. An alert on neither list fails.
ENTERPRISE_PAGES_TO_COME = {
    "ReceiptDBConnectorSyncOverdue": "connectors",
    "ReceiptDBConnectorSyncErrors": "connectors", "ReceiptDBConnectorDirtyStuck": "connectors",
    "ReceiptDBConnectorFeedMissed": "connectors", "ReceiptDBAuthzWatchOverdue": "authz-watch",
    "ReceiptDBAuthzDirtyStuck": "authz-watch", "ReceiptDBAuthzWatchMissing": "authz-watch",
    "ReceiptDBRecheckFailing": "recheck", "ReceiptDBRecheckUnconfigured": "recheck",
    "ReceiptDBRecheckOverloaded": "recheck", "ReceiptDBChainLagging": "chain", "ReceiptDBKeyStoreBehind": "key-store",
}
ENTERPRISE_FAILURES_TO_COME = ["key-store", "vault", "licence-grace"]
HEADINGS = ["What it means", "What is at risk", "Confirm", "Fix", "Don't", "When to call us"]
# the footer names the drill, then when it was walked through and at which commit (no reviewer's name: M6-25)
FOOTER = re.compile(r"^\*\*Verified by\*\* `tests/runbooks/test_drills\.py::(test_[a-z_]+)`, walked through on "
                    r"(\d{4}-\d\d-\d\d) at commit ([0-9a-f]{7,40})\.$", re.M)
FENCE = re.compile(r"^```(\w*)\n(.*?)^```\n", re.M | re.S)


def page(slug: str) -> str:
    return (PAGES / f"{slug}.md").read_text()


def rules(*sets: str) -> list[dict]:
    yaml = pytest.importorskip("yaml")
    if not shutil.which("helm"):
        pytest.skip("helm not installed")
    args = [a for s in ("prometheusRule.enabled=true", *sets) for a in ("--set", s)]
    out = subprocess.run(["helm", "template", "t", str(CHART), *args], check=True, capture_output=True, text=True).stdout
    [rule] = [d for d in yaml.safe_load_all(out) if d and d["kind"] == "PrometheusRule"]
    return rule["spec"]["groups"][0]["rules"]


def every_rule() -> list[dict]:
    """Every value that renders an alert set (decided 7, point 7)."""
    return rules("prometheusRule.importSuccessAgeSeconds=172800", "prometheusRule.rederiveOldestSeconds=3600")


def test_the_pages_are_the_listed_ones():
    assert sorted(p.stem for p in PAGES.glob("*.md") if p.name != "README.md") == sorted(COMMUNITY)
    assert {"quarantine", "legal-holds", "dsr-deferred"} <= set(COMMUNITY)  # "held" is three things (FO-3)


@pytest.mark.parametrize("slug", COMMUNITY)
def test_every_page_has_the_shape(slug):
    text = page(slug)
    found = re.findall(r"^## (.+)$", text, re.M)
    assert found == HEADINGS, f"docs/runbooks/{slug}.md: the headings are {found}, not {HEADINGS}"
    assert text.startswith("# ") and len(FOOTER.findall(text)) == 1, f"docs/runbooks/{slug}.md: one footer"


@pytest.mark.parametrize("slug", COMMUNITY)
def test_the_footer_names_a_real_commit_and_drill(slug):
    [(test, _, commit)] = FOOTER.findall(page(slug))
    assert test == "test_" + slug.replace("-", "_")
    assert re.search(rf"^def {test}\(", DRILLS.read_text(), re.M), f"{test} isn't in tests/runbooks/test_drills.py"
    if not (ROOT / ".git").exists() or not (ROOT / "internal").exists():
        # An export (no internal/: the Community and preview exports both drop it) is a git checkout without the
        # private history the footers name: the commit is checked in the private tree (the export suite, 2026-12-03).
        pytest.skip("no history here (an export): the commit is checked in the private tree")
    r = subprocess.run(["git", "merge-base", "--is-ancestor", commit, "HEAD"], cwd=ROOT, capture_output=True)
    assert r.returncode == 0, f"docs/runbooks/{slug}.md: commit {commit} isn't an ancestor of HEAD"


@pytest.mark.parametrize("slug", COMMUNITY)
def test_every_fence_is_marked_and_at_most_one_manual(slug):
    text = page(slug)
    marks = []
    for m in FENCE.finditer(text):
        before = text[:m.start()].rstrip("\n").rsplit("\n", 1)[-1]
        mark = re.fullmatch(r"<!-- drill: ([a-z0-9-]+) -->", before)
        assert mark and m.group(1) == "console", f"docs/runbooks/{slug}.md: an unmarked fence: {m.group(2)[:60]!r}"
        marks.append(mark.group(1))
    assert marks.count("manual") <= 1, f"docs/runbooks/{slug}.md: more than one manual fence"
    assert len(marks) == len(set(marks)), f"docs/runbooks/{slug}.md: two fences share a step name"
    assert any(m != "manual" for m in marks), f"docs/runbooks/{slug}.md: nothing the drill runs"


@pytest.mark.parametrize("slug", COMMUNITY)
def test_every_command_in_a_page_parses(slug):
    """FO-10: a page names commands this release's CLI takes; Community pages name no `receipt-ee`."""
    from receiptdb import cli

    text = page(slug)
    assert "receipt-ee" not in text, f"docs/runbooks/{slug}.md names receipt-ee"
    lines = [re.sub(r"^(RECEIPTDB_[A-Z_]+=\S* )+", "", line[2:]) for m in FENCE.finditer(text)
             for line in m.group(2).split("\n") if line.startswith("$ ")]
    for line in [line for line in lines if line.startswith("receipt ")]:  # a command shown run: it parses whole
        try:
            cli.build_parser().parse_args(shlex.split(line)[1:])
        except SystemExit as e:
            pytest.fail(f"docs/runbooks/{slug}.md: `{line}` doesn't parse ({e.code})")
    for line in re.findall(r"`(receipt [^`]+)`", text):  # one named in prose: its subcommands and options exist
        parser, words = cli.build_parser(), shlex.split(line.replace("…", "x"))[1:]
        while words and not words[0].startswith("-"):
            subs = [a for a in parser._actions if a.__class__.__name__ == "_SubParsersAction"]
            if not subs:
                break
            assert words[0] in subs[0].choices, f"docs/runbooks/{slug}.md: `{line}`: no subcommand {words[0]!r}"
            parser = subs[0].choices[words.pop(0)]
        known = {o for a in parser._actions for o in a.option_strings}
        for w in words:
            if w.startswith("-"):
                assert w in known, f"docs/runbooks/{slug}.md: `{line}`: no option {w}"


def test_held_always_has_its_kind():
    """FO-3: "held" is three things (a scanner's quarantine, a legal hold's or a retention requirement's keep, the DSR
    waiting on them); prose says which. Only the two pages about legal holds' and retention's keep use the bare word."""
    for slug in COMMUNITY:
        if slug in ("legal-holds", "dsr-deferred"):
            continue
        prose = re.sub(r"`[^`]*`", "", FENCE.sub("", page(slug)))
        assert not re.search(r"\bheld\b", prose, re.I), f"docs/runbooks/{slug}.md says \"held\" without its kind"
    for r in every_rule():
        if "runbook_url" in r["annotations"]:
            words = r["alert"] + " " + r["annotations"]["summary"] + " " + r["annotations"]["description"]
            assert not re.search(r"\bheld\b", words, re.I), r["alert"]


def test_every_alert_has_its_page():
    for r in every_rule():
        url = r["annotations"].get("runbook_url")
        if r["alert"] in ENTERPRISE_PAGES_TO_COME:
            assert url is None, f"{r['alert']} links a page Enterprise 1.0.0 writes"
            continue
        assert url, f"{r['alert']}: no runbook_url, and not on the list of Enterprise pages to come"
        slug = url.rsplit("/", 1)[1].removesuffix(".md")
        assert slug in COMMUNITY and (PAGES / f"{slug}.md").exists(), f"{r['alert']} links {url}"
        assert f"`{r['alert']}`" in page(slug), f"docs/runbooks/{slug}.md doesn't name {r['alert']}"
    assert {r["alert"] for r in every_rule()} >= set(ENTERPRISE_PAGES_TO_COME)  # the list names alerts that exist


def test_every_page_is_reachable():
    readme = (PAGES / "README.md").read_text()
    linked = {r["annotations"]["runbook_url"].rsplit("/", 1)[1].removesuffix(".md")
              for r in every_rule() if "runbook_url" in r["annotations"]}
    symptoms = readme.split("## By symptom", 1)[1]
    for slug in COMMUNITY:
        assert slug in linked or f"({slug}.md)" in symptoms, f"docs/runbooks/{slug}.md: no alert links it, and the " \
                                                             "README's symptom index doesn't"
        assert f"({slug}.md)" in readme, f"docs/runbooks/README.md doesn't list {slug}.md"
    for name in ENTERPRISE_FAILURES_TO_COME + sorted(set(ENTERPRISE_PAGES_TO_COME.values())):
        assert f"({name}.md)" not in readme  # not written yet


def test_the_monitoring_table_links_each_page():
    table = (ROOT / "docs" / "ops" / "monitoring.md").read_text()
    for r in every_rule():
        if url := r["annotations"].get("runbook_url"):
            slug = url.rsplit("/", 1)[1]
            row = next((line for line in table.splitlines()
                        if line.lstrip().startswith(f"| `{r['alert']}`")), None)
            assert row is not None, f"docs/ops/monitoring.md's alert table has no row for {r['alert']}"
            assert f"(../runbooks/{slug})" in row, f"docs/ops/monitoring.md: {r['alert']}'s row doesn't link runbooks/{slug}"


# The operations pages' failure paragraphs that hold steps (decided 3, FR-8): each keeps how the feature works and
# links the page for what to do. By the paragraph's heading or its bold lead-in, its page, and the runbook.
FAILURE_PARAGRAPHS = {"### Deferred erasures need `receipt retention` to run": ("ops/backup-restore.md", "dsr-deferred"),
                      "### A scanner that can't answer": ("guides/content-safety.md", "quarantine"),
                      "**Refusals and dead letters.**": ("ops/integrations.md", "webhooks")}


def test_the_failure_paragraphs_link_their_pages():
    for start, (page, slug) in FAILURE_PARAGRAPHS.items():
        text = (ROOT / "docs" / page).read_text()
        rest = text[text.index(start) + len(start):]
        end = re.search(r"\n#{2,3} " if start.startswith("#") else r"\n\n", rest)
        section = rest[:end.start() if end else len(rest)]  # to the next section, or the page's end
        up = "../" * page.count("/")
        assert f"({up}runbooks/{slug}.md)" in section, f"docs/{page}: {start} doesn't link runbooks/{slug}.md"


def test_the_monitoring_metrics_name_the_new_gauges_and_their_cost():
    """Scenario 9 (FR-8): the metrics list names each gauge the new alerts read, and says what a sample costs."""
    text = (ROOT / "docs" / "ops" / "monitoring.md").read_text()
    metrics = text[text.index("- **Metrics:**"):text.index("| Alert | Fires when |")]
    for gauge in ("receiptdb_scanner_held_oldest_seconds", "receiptdb_dsr_requests_due_oldest_seconds",
                  "receiptdb_dsr_requests_unreported_oldest_seconds"):
        assert f"`{gauge}`" in metrics, f"docs/ops/monitoring.md's metrics list doesn't name {gauge}"
    assert "What a sample costs" in metrics and "once a minute" in metrics and "`jit` off" in metrics
    assert "after a bulk write of subjects" in metrics  # FR-10: the steady state isn't the only state


def test_the_export_carries_the_runbooks():
    """FO-11: the Community export keeps the pages, this test and the drills, and no page links what it leaves out.
    The export has no dry run (a real one needs a clean tree), so its removal lists are read; in the Community edition,
    which the export script isn't part of, the pages' links are still checked."""
    script = ROOT / "scripts" / "export-community.py"
    if script.exists():
        tree = ast.parse(script.read_text())
        removed = []
        for node in tree.body:
            if isinstance(node, ast.Assign) and any(getattr(t, "id", "") in ("REMOVE", "PREVIEW_PATTERNS")
                                                    for t in node.targets):
                removed += ast.literal_eval(node.value)
        assert removed, "the export's removal lists moved"
        for kept in ("docs/runbooks/webhooks.md", "tests/test_runbooks.py", "tests/runbooks/test_drills.py",
                     "tests/runbooks/drill.py"):
            assert not any(kept == r or kept.startswith(r.rstrip("/") + "/") for r in removed), kept
    for slug in COMMUNITY + ["README"]:
        for target in re.findall(r"\]\(([^)]+)\)", page(slug)):
            assert not re.match(r"(\.\./)*(ee|internal|research|site)/", target), f"{slug}.md links {target}"
