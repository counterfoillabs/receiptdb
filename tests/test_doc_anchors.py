"""A Markdown link's #anchor names a heading (or an <a id>) that exists in the file it points to."""

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_every_doc_anchor_resolves():
    out = subprocess.run([sys.executable, str(ROOT / "scripts" / "check-anchors.py")], cwd=ROOT, capture_output=True, text=True)
    assert out.returncode == 0, out.stdout


def test_a_heading_in_a_comment_is_no_anchor(tmp_path):
    """GitHub doesn't render a multi-line HTML comment (a Community-only block, scripts/editions.py), so a heading
    in one is no anchor, and the same heading after it keeps the unnumbered slug."""
    import importlib.util
    spec = importlib.util.spec_from_file_location("check_anchors", ROOT / "scripts" / "check-anchors.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    page = tmp_path / "p.md"
    page.write_text("# Top\n\n<!-- community only:\n## Hidden\n## Install\nend community only -->\n## Install\n"
                    "<!-- one line -->\n## After\n```\n<!--\n```\n## Fenced after\n")
    assert mod.anchors(page) == {"top", "install", "after", "fenced-after"}


def test_a_capital_in_an_anchor_fails_and_prep_copies_are_skipped(tmp_path):
    """GitHub's slugs and the docs site's (docs-site/prep.py) are lowercase and a browser matches a fragment by case, so
    `#Install` fails; docs-site/'s generated copies of docs/ aren't checked, its other Markdown is."""
    (tmp_path / "a.md").write_text("# A\n\n## Install\n\n[ok](#install) [caps](b.md#Install)\n")
    (tmp_path / "b.md").write_text("# B\n\n## Install\n")
    for rel in ("docs-site/src/content/docs/c.md", "docs-site/generated/c.md", "docs-site/notes.md"):
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text("[gone](#nowhere)\n")
    out = subprocess.run([sys.executable, str(ROOT / "scripts" / "check-anchors.py")], cwd=tmp_path, capture_output=True,
                         text=True)
    assert out.returncode == 1
    assert sorted(out.stdout.splitlines()) == ["a.md: b.md#Install (an anchor with a capital)", "docs-site/notes.md: #nowhere"]
