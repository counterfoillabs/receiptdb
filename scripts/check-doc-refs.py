#!/usr/bin/env python3
"""Fail on a reference to the docs that doesn't resolve, anywhere in the shipped trees, so a page or a heading can move
only with every reference to it. Run from the repository root (`python scripts/check-doc-refs.py`); standard library only.

Three forms, each checked against the tree as it is:
  1. a Markdown link in a `.md` file (`[text](path)`, `[text](path#anchor)`, `[text](#anchor)`): the file exists and
     the anchor names one of its headings (GitHub's slugs, as `scripts/check-anchors.py` computes them);
  2. a docs path written out, in any file (`docs/ops/deploy.md`, `docs/ops/scaling.md#the-search-index`, a link to the
     public repository's `blob/<ref>/docs/...`): the page exists under `docs/`, and the anchor, if any, resolves;
  3. a heading named in quotes after its page and a comma (`docs/enterprise/tenants.md, "Ending a tenant"`), the form help
     strings, error messages and the chart's comments use; only this comma form is checked (`"X" in docs/...` is not):
     the page has that heading, an `<a id>` of that slug, or a paragraph or list item that opens with that label in
     bold (`- **Metrics:**`). The quote may wrap onto the next line of a comment or into the next piece of a Python
     string. Links and paths inside a Markdown file's code (fenced or inline) aren't links, so form 1 skips them.
A Community export template (scripts/community/) is checked from the place the export copies it to, with the
templates beside it.

The shipped trees: receiptdb/, ee/, deploy/, site/, clients/, examples/, scripts/, docs/ and the root's `.md` files.
Not internal/ or research/ (history, left as written), and not tests/ (fixtures name made-up paths). CHANGELOG.md is
history too: its links must resolve, and a page it names in plain text is left as written; so is a migration's text,
which its fingerprint freezes. (The validation runs' recorded output lives in internal/validation/records/.)
"""

import importlib.util
import pathlib
import re
import subprocess
import sys

TREES = ("receiptdb", "ee", "deploy", "site", "clients", "examples", "scripts", "docs")
SKIP_PARTS = {"tests", "node_modules", ".venv", "__pycache__"}
TEXT = {".md", ".py", ".yml", ".yaml", ".toml", ".json", ".sh", ".html", ".txt", ".tpl", ".ts", ".js", ".sql", ".cfg",
        ".ini", ".j2", ""}
HISTORY = {"CHANGELOG.md"}  # links checked, plain text not
# A migration's text is frozen: its fingerprint (receiptdb/migrate.py) covers its comments, so a docs path in one is
# left as written. So is a validation run's recorded output, should one land in docs/validation/ (the records are in
# internal/validation/records/ since M6-25): the evidence of what the code printed on that day.
FROZEN = re.compile(r"(?:^|/)migrations/.+\.sql$|^docs/validation/[^/]+\.json$")
# The Community export's templates, whose links resolve from where the export puts them
TEMPLATE_HOME = {"scripts/community/CONTRIBUTING.md": "CONTRIBUTING.md",
                 "scripts/community/CODE_OF_CONDUCT.md": "CODE_OF_CONDUCT.md"}
REPO_URL = r"https://github\.com/counterfoillabs/receiptdb/(?:blob|tree)/[^/\s]+/"

_spec = importlib.util.spec_from_file_location("check_anchors", pathlib.Path(__file__).with_name("check-anchors.py"))
_anchors = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_anchors)
slug, anchors = _anchors.slug, _anchors.anchors

MD_LINK = re.compile(r"\]\(([^)\s]*)(?:\s+\"[^\"]*\")?\)")  # a link, with or without its title
# a docs path at a word boundary (not the tail of another path, so not another site's docs/), not a Markdown link's target
DOCS_REF = re.compile(r"(?<!\]\()(?<![\w./-])(docs/[\w./-]*?\.md)(?:#([\w-]+))?(?:,\s*[\"“]([^\"”\n]{1,120})[\"”])?")


def shipped(root: pathlib.Path) -> list[pathlib.Path]:
    try:
        listed = subprocess.run(["git", "ls-files", "-z"], cwd=root, capture_output=True, text=True, check=True).stdout
        paths = [root / p for p in listed.split("\0") if p]
    except (OSError, subprocess.CalledProcessError):  # not a clone: every file on disk
        paths = [p for p in root.rglob("*") if p.is_file()]
    out = []
    for p in paths:
        rel = p.relative_to(root)
        top = rel.parts[0]
        if len(rel.parts) == 1 and rel.suffix == ".md" or top in TREES:
            if not SKIP_PARTS & set(rel.parts) and p.suffix in TEXT and p.is_file():
                out.append(p)
    return out


def joined(text: str) -> str:
    """The text with a wrapped reference put back on one line: escaped quotes unescaped, a Python string's next piece
    joined to it, a comment's next line joined to it, every line break a space."""
    text = text.replace('\\"', '"')
    text = re.sub(r"\"[ \t]*\n\s*[rbfuRBFU]{0,2}\"", "", text)
    text = re.sub(r"\n[ \t]*(?:#+|//|--|\*)(?![\w#])[ \t]?", " ", text)
    text = re.sub(REPO_URL, " ", text)  # a link to the public repository's page names the page in this tree
    return re.sub(r"\s*\n\s*", " ", text)


def prose(text: str) -> str:
    """A Markdown file without its fenced blocks and inline code, which GitHub doesn't render as links."""
    lines, fenced = [], False
    for line in text.splitlines():
        if line.lstrip().startswith(("```", "~~~")):
            fenced = not fenced
            continue
        if not fenced:
            lines.append(re.sub(r"(`+).*?\1", "", line))
    return "\n".join(lines)


def labels(path: pathlib.Path) -> set[str]:
    """The slugs of the bold labels that open a paragraph or a list item (`- **Metrics:** ...`, `**Running it.**`)."""
    found = re.findall(r"^\s*(?:[-*]\s+)?\*\*([^*\n]+?)[.:]?\*\*", path.read_text(errors="replace"), flags=re.M)
    return {slug(label) for label in found}


def check(root: pathlib.Path, files: list[pathlib.Path] | None = None) -> list[str]:
    cache: dict[pathlib.Path, set[str]] = {}
    named: dict[pathlib.Path, set[str]] = {}

    def has(target: pathlib.Path, frag: str) -> bool:
        if target not in cache:
            cache[target] = anchors(target)
        return frag.lower() in cache[target]

    def names(target: pathlib.Path, heading: str) -> bool:
        if target not in named:
            named[target] = labels(target)
        return has(target, slug(heading)) or slug(heading) in named[target]

    bad = []
    for f in files if files is not None else shipped(root):
        rel = f.relative_to(root)
        try:
            text = f.read_text()
        except (UnicodeDecodeError, OSError):
            continue
        home = root / TEMPLATE_HOME.get(rel.as_posix(), rel)  # where the file's relative links start
        if f.suffix == ".md":
            for link in MD_LINK.findall(prose(text)):
                if re.match(r"[a-z][a-z0-9+.-]*:|/|<", link):
                    continue  # a URL, a site path, or not a link
                path, _, frag = link.partition("#")
                target = (home.parent / path) if path else f
                if not target.exists() and home != root / rel and (f.parent / path).exists():
                    continue  # a template's sibling, which the export copies beside it (LICENSE, CODE_OF_CONDUCT.md)
                if not target.exists():
                    bad.append(f"{rel}: links {link}, which doesn't exist")
                elif frag and target.suffix == ".md" and not has(target, frag):
                    bad.append(f"{rel}: links {link}, and {path or rel.name} has no heading #{frag}")
        frozen = rel.as_posix() in HISTORY or FROZEN.search(rel.as_posix())
        for page, frag, heading in [] if frozen else DOCS_REF.findall(joined(text)):
            target = root / page
            if not target.exists():
                bad.append(f"{rel}: names {page}, which doesn't exist")
                continue
            if frag and not has(target, frag):
                bad.append(f"{rel}: names {page}#{frag}, and {page} has no such heading")
            if heading and not names(target, heading):
                bad.append(f'{rel}: names {page}, "{heading}", and {page} has no such heading')
    return sorted(set(bad))


if __name__ == "__main__":
    problems = check(pathlib.Path.cwd())
    print("\n".join(problems))
    sys.exit(1 if problems else 0)
