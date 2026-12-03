"""The compliance pages (docs/compliance/) keep their rows true and their wording careful.

Each framework page is one table: Provision | What it asks | What ReceiptDB does | Edition | Evidence | What stays
yours. Every row's evidence cites a test as `path::test`, which must exist; every row says what stays the
operator's; an Enterprise row cites an Enterprise test. The disclaimer has two forms, defined here once: the site's
short sentence and the docs' full one; each surface carries its own, word for word. No page claims a certification
or "compliance" for the product: a phrase list, checked as whole words over every public surface (both sites included, when the
tree has them). Public pages name no internal IDs and cite no line numbers.
"""
import html
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs" / "compliance"


def _internal_ids():
    """The export's rule for internal IDs (scripts/export_checks.py, INTERNAL_ID: one definition), or None where the
    scripts aren't shipped (the Community export runs the check itself as it builds)."""
    import importlib.util
    path = ROOT / "scripts" / "export_checks.py"
    if not path.exists():
        return None
    spec = importlib.util.spec_from_file_location("export_checks", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.INTERNAL_ID

SITE_FORM = "ReceiptDB gives you the evidence; how you use it determines compliance."
DOCS_FORM = SITE_FORM + " It is not legal advice or a conformity assessment."

# The framework pages, each one table of mapped rows.
MAPPINGS = ["gdpr.md", "ai-act.md", "finra.md"]
# Pages that carry the docs' form of the disclaimer.
DISCLAIMED = ["README.md", "shared-responsibility.md", "reports.md", "dpia.md", *MAPPINGS]
# Site pages that carry the site's form (the site's text is Joel's to change; this pins what it says).
SITE_PAGES = ["site/receiptdb/index.html", "site/receiptdb/security/index.html",
              "site/counterfoil/index.html", "site/counterfoil/security/index.html"]

COLUMNS = ["Provision", "What it asks", "What ReceiptDB does", "Edition", "Evidence", "What stays yours"]
EDITIONS = {"Community", "Enterprise"}
CITE = r"`((?:[A-Za-z0-9_.-]+/)+[A-Za-z0-9_.-]+\.py)::(\w+)`"

# Wording a public page must not use about the product (case-insensitive, matched as whole words). The bare word
# "compliance" is allowed: the disclaimer and the section's headings use it.
BANNED = [
    "compliant", "gdpr compliant", "gdpr-compliant", "compliant with", "ai act compliant", "ai-act compliant",
    "compliance-ready", "compliance ready", "gdpr-ready", "gdpr ready", "ai act ready", "ensures compliance",
    "guarantees compliance", "supports gdpr compliance", "helps you comply", "comply with", "complies with",
    "certified", "certification", "soc 2 compliant", "iso 27001 compliant", "hipaa compliant", "fully compliant",
    "regulator-approved",
]
# Whole sentences allowed despite a phrase above, by page: each states that a certification is not held.
ALLOWED = {
    ("docs/compliance/README.md", "SOC 2 and ISO 27001 cover a vendor's own controls, not a product's features: "
     "Counterfoil Labs holds no SOC 2 report or ISO 27001 certification today."),
    ("docs/compliance/shared-responsibility.md", "Counterfoil Labs holds no SOC 2 report or ISO 27001 certification "
     "today; the release artefacts and the [threat model](../security.md) are what it offers a security review."),
}


def _banned_in(sentence):
    low = sentence.lower()
    return [p for p in BANNED if re.search(rf"(?<![\w-]){re.escape(p)}(?![\w-])", low)]


def _public_texts():
    """(path, text) for every public surface the wording rule covers; HTML reduced to its visible text."""
    files = [*sorted((ROOT / "docs" / "compliance").glob("**/*.md")), *sorted((ROOT / "docs" / "enterprise").glob("**/*.md")),
             *sorted((ROOT / "docs" / "samples").glob("*.md")), ROOT / "README.md", ROOT / "docs" / "README.md"]
    for site in ("site/receiptdb", "site/counterfoil"):
        files += sorted((ROOT / site).glob("**/*.html"))
    for f in files:
        text = f.read_text()
        if f.suffix == ".html":
            text = re.sub(r"<(script|style)\b.*?</\1>", " ", text, flags=re.S | re.I)
            text = html.unescape(re.sub(r"<[^>]+>", " ", text))
        else:  # a table row and a paragraph each end a sentence, so a row never runs into the text after it
            text = "\x00".join(b for para in text.split("\n\n")
                               for b in (para.split("\n") if para.lstrip().startswith("|") else [para]))
        yield f.relative_to(ROOT), re.sub(r"[ \t\n\r]+", " ", text)


def _rows(page):
    """The mapping table's rows, each a dict by column."""
    lines = (DOCS / page).read_text().split("\n")
    head = next(i for i, line in enumerate(lines) if line.startswith("| Provision |"))
    cells = [c.strip() for c in lines[head].strip("|").split("|")]
    assert cells == COLUMNS, f"{page}: the table's columns are {cells}"
    rows = []
    for line in lines[head + 2:]:
        if not line.startswith("|"):
            break
        parts = [c.strip() for c in line.strip().strip("|").split("|")]
        assert len(parts) == len(COLUMNS), f"{page}: a row with {len(parts)} cells: {line[:80]}"
        rows.append(dict(zip(COLUMNS, parts)))
    assert rows, f"{page}: no rows"
    return rows


def _absent(path):
    return path.startswith("ee/") and not (ROOT / "ee").exists()  # the Community export has no Enterprise tree


def _defines(path, name):
    return re.search(rf"^\s*(?:async def|def|class)\s+{re.escape(name)}\b", (ROOT / path).read_text(), re.M)


def test_every_row_has_an_edition_evidence_and_the_operators_part():
    for page in MAPPINGS:
        for row in _rows(page):
            where = f"{page}, {row['Provision']}"
            assert row["Edition"] in EDITIONS, f"{where}: edition {row['Edition']!r}"
            cites = re.findall(CITE, row["Evidence"])
            assert cites, f"{where}: no test cited (a row with no test states a gap, not a feature)"
            if row["Edition"] == "Enterprise":
                assert any(p.startswith("ee/") for p, _ in cites), f"{where}: an Enterprise row cites no Enterprise test"
            assert row["What stays yours"] not in ("", "—", "-"), f"{where}: nothing stays the operator's"
            assert row["What it asks"] and row["What ReceiptDB does"], where


def test_every_cited_test_exists():
    missing = []
    for page in MAPPINGS:
        for row in _rows(page):
            for path, name in re.findall(CITE, row["Evidence"]):
                if _absent(path):
                    continue
                if not (ROOT / path).is_file() or not _defines(path, name):
                    missing.append(f"{page}: {path}::{name}")
    assert not missing, "cited tests that don't exist: " + ", ".join(missing)


def test_no_line_numbers_or_internal_ids():
    rule = _internal_ids()
    for page in sorted(DOCS.glob("*.md")):
        text = page.read_text()
        assert not re.search(r"`[\w/.-]+\.\w+:\d+`", text), f"{page.name}: cite a name, not a line"
        ids = [m.group(0) for m in rule.finditer(text)] if rule else []
        assert not ids, f"{page.name}: a public page names internal IDs: {sorted(set(ids))}"


def test_each_docs_page_carries_the_docs_disclaimer():
    for page in DISCLAIMED:
        assert DOCS_FORM in (DOCS / page).read_text(), f"{page}: the docs' disclaimer, word for word"


def test_each_site_page_carries_the_sites_disclaimer():
    pages = [p for p in SITE_PAGES if (ROOT / p).is_file()]
    if not (ROOT / "site").is_dir():
        return  # the Community export ships no site
    assert len(pages) == len(SITE_PAGES), f"site pages gone: {set(SITE_PAGES) - set(pages)}"
    for p in pages:
        text = re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", (ROOT / p).read_text())))
        assert SITE_FORM in text, f"{p}: the site's disclaimer, word for word"


def test_no_public_page_claims_compliance_or_a_certification():
    hits = []
    for path, text in _public_texts():
        for sentence in re.split(r"(?<=[.!?])\s+|\s*\x00\s*", text):
            if (str(path), sentence.strip()) in ALLOWED:
                continue
            hits += [f"{path}: {phrase!r} in {sentence.strip()[:120]!r}" for phrase in _banned_in(sentence)]
    assert not hits, "\n".join(hits)


def test_the_wording_rule_catches_each_phrase():
    for phrase in BANNED:
        assert phrase in _banned_in(f"ReceiptDB {phrase.upper()} the regulation."), phrase
    assert _banned_in("Compliance reports, and how you use it determines compliance.") == []


def test_each_mapping_page_has_a_claims_row():
    matrix = ROOT / "internal" / "roadmap" / "07-claims-matrix.md"
    if not matrix.is_file():
        return  # an export without internal/
    text = matrix.read_text()
    for page in MAPPINGS:
        assert f"docs/compliance/{page}" in text, f"07-claims-matrix.md has no row citing docs/compliance/{page}"


def test_the_ai_acts_dates_have_one_home():
    """The application dates are stated on ai-act.md, with the amending regulation; a docs page that repeats one links
    the page's "When these articles apply" (the dates come from the Official Journal, so a change is one edit)."""
    dates = re.compile(r"2 December 2027|2027-12-02|2 August 2028|2028-08-02")
    home = DOCS / "ai-act.md"
    assert "Regulation (EU) 2026/1744" in home.read_text() and dates.search(home.read_text())
    for page in sorted((ROOT / "docs").glob("**/*.md")):
        if page == home:
            continue
        text = page.read_text()
        if dates.search(text):
            assert "ai-act.md#when-these-articles-apply" in text, f"{page.relative_to(ROOT)} states the dates without linking their home"


DPIA_COLUMNS = ["Risk", "ReceiptDB's measure", "Edition", "Evidence", "What remains", "Likelihood", "Severity",
                "Your measures"]


def test_the_dpias_risks_cite_their_evidence_and_leave_the_judgment_blank():
    lines = (DOCS / "dpia.md").read_text().split("\n")
    head = next(i for i, line in enumerate(lines) if line.startswith("| Risk |"))
    assert [c.strip() for c in lines[head].strip("|").split("|")] == DPIA_COLUMNS
    rows = []
    for line in lines[head + 2:]:
        if not line.startswith("|"):
            break
        rows.append(dict(zip(DPIA_COLUMNS, (c.strip() for c in line.strip().strip("|").split("|")))))
    assert len(rows) >= 10
    for row in rows:
        where = f"dpia.md, {row['Risk']}"
        assert row["Edition"] in EDITIONS, where
        cites = re.findall(CITE, row["Evidence"])
        assert cites, f"{where}: no test cited"
        for path, name in cites:
            assert _absent(path) or ((ROOT / path).is_file() and _defines(path, name)), f"{where}: {path}::{name}"
        if row["Edition"] == "Enterprise":
            assert any(p.startswith("ee/") for p, _ in cites), f"{where}: an Enterprise row cites no Enterprise test"
        assert row["What remains"], f"{where}: nothing remains (every measure leaves something)"
        for col in ("Likelihood", "Severity", "Your measures"):
            assert row[col] == "*[your assessment]*", f"{where}: {col} is the DPO's to fill in"
