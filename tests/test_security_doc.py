"""docs/security.md maps every control to the code or test that holds it.

A citation is `path::symbol` (a continuation is `::symbol`, after the last path on the page). A line number drifts with
every edit to the file, so the page cites by name and these tests fail when a cited file or name is gone, or when a
line-number citation or an internal roadmap ID comes back. (Found by the 0.7 claims pass, FS-1 and FS-3.)
"""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PAGE = (ROOT / "docs" / "security.md").read_text()
FILE = r"(?:[A-Za-z0-9_.-]+/)+[A-Za-z0-9_.-]+\.(?:py|yaml|sh|toml)"


def _citations():
    last = None
    for m in re.finditer(rf"`({FILE})(::\w+)?`|`(::\w+)`", PAGE):
        if m.group(1):
            last = m.group(1)
            if m.group(2):
                yield last, m.group(2)[2:]
        else:
            assert last, f"a '{m.group(3)}' continuation with no path before it"
            yield last, m.group(3)[2:]


def _absent(path):
    return path.startswith("ee/") and not (ROOT / "ee").exists()  # the Community export has no Enterprise tree


def _defines(text, name):
    n = re.escape(name)
    return re.search(rf'^\s*(?:async def|def|class)\s+{n}\b|^\s*{n}\s*[:=]|"{n}"', text, re.M)


def test_every_cited_file_and_name_exists():
    cites = list(_citations())
    assert len(cites) > 80, "the parser found too few citations"
    missing = []
    for path, name in cites:
        if _absent(path):
            continue
        f = ROOT / path
        if not f.is_file() or not _defines(f.read_text(), name):
            missing.append(f"{path}::{name}")
    assert not missing, "cited names that no longer exist: " + ", ".join(sorted(set(missing)))


def test_every_cited_path_exists():
    for m in re.finditer(rf"`({FILE})`", PAGE):
        assert _absent(m.group(1)) or (ROOT / m.group(1)).is_file(), m.group(1)


def test_no_citation_is_a_line_number():
    assert not re.search(rf"`{FILE}:\d+`|`:\d+`", PAGE), "cite a name (path::name), not a line"


def test_no_roadmap_id_on_the_page():
    import importlib.util
    path = ROOT / "scripts" / "export_checks.py"  # the export's rule, one definition; absent from the export itself
    if not path.exists():
        return
    spec = importlib.util.spec_from_file_location("export_checks", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    ids = [m.group(0) for m in mod.INTERNAL_ID.finditer(PAGE)]
    assert not ids, f"a public page names internal IDs: {sorted(set(ids))}"
