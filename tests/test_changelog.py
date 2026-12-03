"""The CHANGELOG's shape and the release policy's table (roadmap M6-07, ADR-0015, decision 98; `docs/releases.md`).

Run in the python legs and in `reference` (a docs-only push), on no database. The pull-request half of the rule, a line
for every change to shipped code, is ci.yml's `changelog` job (`tests/test_workflows.py`).
"""

import calendar
import datetime as dt
import re
from pathlib import Path

import pytest

import receiptdb

ROOT = Path(__file__).resolve().parents[1]
CHANGELOG = ROOT / "CHANGELOG.md"
RELEASES_PAGE = ROOT / "docs" / "releases.md"
VERSION = r"\d+\.\d+\.\d+(?:-rc\.\d+)?"
HEADING = re.compile(rf"^## \[({VERSION})\] — (\d{{4}}-\d{{2}}-\d{{2}})$")
SECTIONS = {"Security", "Changed", "Deprecated", "Removed", "Added", "Fixed", "Performance", "Licence"}
PREVIEW_SECTIONS = {"Core", "Enterprise"}  # the 0.1.0 preview's two halves, never again


def key(v: str) -> tuple:
    """Order versions as semver does: 1.0.0-rc.1 < 1.0.0-rc.2 < 1.0.0 < 1.0.1."""
    m = re.fullmatch(r"(\d+)\.(\d+)\.(\d+)(?:-rc\.(\d+))?", v)
    major, minor, patch, rc = m.groups()
    return int(major), int(minor), int(patch), int(rc) if rc else float("inf")


def released(text: str) -> list[tuple[str, dt.date | None, str]]:
    """(version, date, body) per released section, in file order. A 0.x heading may lack a date (0.1.0's)."""
    out = []
    parts = re.split(r"^(## \[[^\]]+\][^\n]*)$", text, flags=re.M)
    for heading, body in zip(parts[1::2], parts[2::2]):
        if heading == "## [Unreleased]":
            continue
        m = HEADING.match(heading)
        if m:
            out.append((m.group(1), dt.date.fromisoformat(m.group(2)), body))
            continue
        legacy = re.match(r"^## \[(0\.\d+\.\d+)\] — .+$", heading)
        assert legacy, f"CHANGELOG heading {heading!r} is not `## [X.Y.Z] — YYYY-MM-DD` (or `X.Y.Z-rc.N`)"
        out.append((legacy.group(1), None, body))
    return out


def add_months(d: dt.date, months: int) -> dt.date:
    y, m = divmod(d.month - 1 + months, 12)
    y, m = d.year + y, m + 1
    return d.replace(year=y, month=m, day=min(d.day, calendar.monthrange(y, m)[1]))


def expected_table(sections) -> list[tuple[str, str, str]]:
    """docs/releases.md's rows from the CHANGELOG and SECURITY.md's terms: each 1.x minor until 6 months after the
    next minor ships, the last minor of a major until 12 months after the next major ships; newest first (1.0.0 is the
    first supported release: the previews before it have no row)."""
    minors = sorted({(v, d) for v, d, _ in sections if "-rc." not in v and v.endswith(".0") and key(v)[0] >= 1},
                    key=lambda vd: key(vd[0]))
    rows = []
    if not minors:
        rows.append(("1.0", "not yet", "6 months after 1.1.0 ships"))
    for i, (v, d) in enumerate(minors):
        major, minor = key(v)[:2]
        if i + 1 < len(minors):
            nv, nd = minors[i + 1]
            until = add_months(nd, 12 if key(nv)[0] > major else 6).isoformat()
        else:
            until = f"6 months after {major}.{minor + 1}.0 ships"
        rows.append((f"{major}.{minor}", d.isoformat(), until))
    rows.reverse()
    return rows


def page_table() -> list[tuple[str, str, str]]:
    text = RELEASES_PAGE.read_text()
    table = text.split("| Release | Released | Security fixes until |\n|---|---|---|\n", 1)[1].split("\n\n", 1)[0]
    return [tuple(c.strip() for c in line.strip("|").split("|")) for line in table.splitlines()]


def test_every_heading_has_the_form_and_the_order():
    text = CHANGELOG.read_text()
    assert text.split("\n## ", 1)[1].startswith("[Unreleased]\n"), "the first section is [Unreleased]"
    sections = released(text)
    versions = [v for v, _, _ in sections]
    assert versions == sorted(versions, key=key, reverse=True), "sections run newest first"
    assert len(set(versions)) == len(versions)
    dates = [d for _, d, _ in sections if d]
    assert dates == sorted(dates, reverse=True)
    for v, d, _ in sections:
        assert d or key(v)[0] == 0, f"{v}: from 1.0.0 every section is dated"


def test_sections_use_the_policy_headings_only():
    for v, _, body in released(CHANGELOG.read_text()) + [("Unreleased", None, CHANGELOG.read_text().split("\n## [Unreleased]\n", 1)[1].split("\n## [", 1)[0])]:
        allowed = SECTIONS | (PREVIEW_SECTIONS if v.startswith("0.") else set())
        bad = set(re.findall(r"^### (.+)$", body, re.M)) - allowed
        assert not bad, f"{v}: headings {bad} are not among {sorted(SECTIONS)}"


def test_nothing_is_removed_outside_a_major():
    """ADR-0015 and docs/versioning.md: a stable thing goes only in a major; a minor or a patch deprecates."""
    for v, _, body in released(CHANGELOG.read_text()):
        major, minor, patch, _ = key(v)
        if major >= 1 and (minor, patch) != (0, 0):
            assert "\n### Removed\n" not in body, f"{v} removes something: only X.0.0 may"


def test_every_release_from_1_0_has_a_link_and_every_link_a_section():
    text = CHANGELOG.read_text()
    versions = {v for v, _, _ in released(text)}
    links = set(re.findall(rf"^\[({VERSION})\]: \S+$", text, re.M))
    assert links <= versions, f"links without a section: {links - versions}"
    missing = {v for v in versions if key(v)[0] >= 1} - links
    assert not missing, f"sections without a link reference: {missing}"
    newest = max(versions, key=key, default="0.0.0")
    if key(newest)[0] >= 1:  # the Community export drops the 0.x links, the public repository having no 0.x tag
        assert re.search(rf"^\[Unreleased\]: \S+/compare/v{re.escape(newest)}\.\.\.HEAD$", text, re.M)


def test_the_support_table_is_the_changelogs_dates_and_security_mds_terms():
    assert page_table() == expected_table(released(CHANGELOG.read_text()))
    security = " ".join((ROOT / "SECURITY.md").read_text().split())
    for words in ("until 6 months after the next minor release ships", "until 12 months after 2.0.0 ships",
                  "docs/releases.md"):
        assert words in security, words


@pytest.mark.parametrize("changelog,rows", [
    ("## [Unreleased]\n", [("1.0", "not yet", "6 months after 1.1.0 ships")]),
    ("## [1.0.0] — 2027-01-15\n## [1.0.0-rc.2] — 2026-12-11\n", [("1.0", "2027-01-15", "6 months after 1.1.0 ships")]),
    ("## [1.1.0] — 2027-03-01\n## [1.0.1] — 2027-02-01\n## [1.0.0] — 2027-01-15\n",
     [("1.1", "2027-03-01", "6 months after 1.2.0 ships"), ("1.0", "2027-01-15", "2027-09-01")]),
    ("## [2.0.0] — 2028-08-31\n## [1.9.0] — 2028-06-01\n",
     [("2.0", "2028-08-31", "6 months after 2.1.0 ships"), ("1.9", "2028-06-01", "2029-08-31")]),
    ("## [1.1.0] — 2027-08-31\n## [1.0.0] — 2027-06-01\n", [("1.1", "2027-08-31", "6 months after 1.2.0 ships"),
                                                           ("1.0", "2027-06-01", "2028-02-29")]),  # the month's last day
])
def test_the_table_rule(changelog, rows):
    assert expected_table(released(changelog)) == rows


def test_the_last_candidate_stays_an_upgrade_source_through_its_release():
    """Decision 98 (A): a candidate upgrades to the next one and the last to 1.0.0 in place, so while the version is a
    candidate's or any patch of the minor it led to (1.0.0 to 1.0.x), every earlier candidate of that minor is in
    `tests/releases.py`'s list."""
    from tests.releases import RELEASES

    v = receiptdb.__version__
    major, minor = key(v)[:2]
    candidates = {c for c, _, _ in released(CHANGELOG.read_text()) if c.startswith(f"{major}.{minor}.0-rc.") and c != v}
    missing = candidates - set(RELEASES)
    assert not missing, f"{v}: the candidates {missing} are not in tests/releases.py, so nothing tests their upgrade"


def test_the_page_states_the_decided_terms():
    page = " ".join(RELEASES_PAGE.read_text().split())
    for words in ("at least two release candidates, at least two weeks apart",
                  "two weeks with no open severity-1 issue",
                  "Any change to shipped code after a candidate, a dependency update included, makes a new candidate",
                  "The last candidate upgrades to 1.0.0 in place",
                  "as a patch of every supported minor, whether or not it is a security issue",
                  "Other bug fixes ship in the latest minor only",
                  "`1.0.0rc1`", "npm's `next` tag",
                  "Support for a PostgreSQL major version ends only in a minor release",
                  "SECURITY.md#supported-versions"):
        assert words in page, words
    assert "roughly every 6 to 8 weeks" in page
    assert "roughly every 6 to 8 weeks" not in (ROOT / "docs" / "versioning.md").read_text()  # one home
    assert "releases.md" in (ROOT / "docs" / "versioning.md").read_text()
    assert "releases.md" in (ROOT / "docs" / "README.md").read_text()
