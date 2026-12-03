"""SECURITY.md (M5-05): the disclosure policy at the repository root, one text for the source and the Community export.
No database. The export's own checks are in `tests/test_exports.py`."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TEXT = (ROOT / "SECURITY.md").read_text()
FLAT = " ".join(TEXT.split())


def section(name: str) -> str:
    m = re.search(rf"^## {re.escape(name)}\n(.*?)(?=^## |\Z)", TEXT, re.M | re.S)
    assert m, name
    return " ".join(m.group(1).split())


def test_the_sections_are_there():
    assert re.findall(r"^## (.*)$", TEXT, re.M) == [
        "Reporting a vulnerability", "What happens next", "Supported versions", "CVEs and advisories", "Scope",
        "Safe harbour"]


def test_how_to_report():
    s = section("Reporting a vulnerability")
    assert "Report a vulnerability" in s and "private vulnerability reporting" in s
    assert "hello@counterfoillabs.com" in s and '"SECURITY" in the subject' in s
    assert "Do not open a public issue" in s and "`receipt --version`" in s


def test_response_times_and_severity_one():
    s = section("What happens next")
    assert "within 3 working days" in s  # the acknowledgement the Community copy already promised
    assert "in a patch release, within 90 days of confirming it" in s and "scheduled" not in s  # ADR-0015: patch releases as needed
    # decision 80 (f)'s definition of severity 1
    assert ("data loss or corruption, a tenant-isolation or authorisation bypass, an erasure that leaves data behind, or "
            "an audit chain that fails verification") in s
    assert "Everything else is severity 2 or lower" in s


def test_supported_versions_follow_adr_0015():
    s = section("Supported versions")
    assert "until 6 months after the next minor release ships" in s
    assert "last 1.x minor before 2.0 gets them until 12 months after 2.0.0 ships" in s
    assert "they don't wait for the next minor" in s and "change of behaviour" not in s
    assert "only when there is no safe fix without it" in s and "name the behaviour that changed and why" in s
    assert "patch releases" in s and "1.0.0 is the first supported release" in s
    rows = [r.strip() for r in s.split("|") if r.strip()]
    for cell in ("The latest 1.x minor", "An earlier 1.x minor", "The last 1.x minor before 2.0",
                 "Until 12 months after 2.0.0 ships", "1.0.0 release candidates (1.0.0-rc.N)", "0.x (before 1.0.0)"):
        assert cell in rows, cell


def test_cve_process_and_scope_and_safe_harbour():
    s = section("CVEs and advisories")
    assert "GitHub security advisory" in s and "request the CVE" in s and "**Security** in the changelog" in s
    assert "CHANGELOG.md" in TEXT
    scope = section("Scope")
    for named in ("HTTP API", "`receipt`", "Python and TypeScript clients", "MCP server", "container images", "Out of scope",
                  "third-party services a deployment calls"):
        assert named in scope, named
    assert "legal action" in section("Safe harbour")


def test_links_resolve_and_the_text_stays_publishable():
    for link in re.findall(r"\]\(([^)#\s]+)(?:#[^)]*)?\)", TEXT):
        assert link.startswith("http") or (ROOT / link).exists(), link  # the exports drop internal/
    assert "internal/" not in TEXT
    # both exports refuse these words in any file (the preview any mention of the Community licence, the Community
    # one the preview's wording); they're built here so this file, which the preview ships, doesn't contain them
    banned = ["F" + "SL", "Functional " + "Source", "evaluation " + "only", "receiptdb-" + "preview", "design " + "partner"]
    assert not re.search("|".join(banned), TEXT, re.I)
    assert not re.search(r"\b\d{1,3}(\.\d{1,3}){3}\b", TEXT)  # no address of any host (risk K-19)
