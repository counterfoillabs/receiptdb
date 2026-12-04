#!/usr/bin/env python3
"""Fail on a Markdown link whose #anchor names no heading in the file it points to (GitHub's slugs), or has a capital
(GitHub's slugs and the docs site's are lowercase, and a browser matches a fragment by case). Run from the tree to check:
the export runs it on its copy, `python scripts/check-anchors.py` checks the repository."""
import pathlib
import re
import sys


def slug(heading: str) -> str:
    text = re.sub(r"`|\*|_(?=\w)|\[|\]\([^)]*\)", "", heading.strip().lower())
    return re.sub(r"[^\w\- ]", "", text).replace(" ", "-")


def anchors(path: pathlib.Path) -> set[str]:
    """The page's anchors as GitHub renders it: a heading inside a multi-line HTML comment (a Community-only block,
    scripts/editions.py) isn't rendered, so it is none."""
    seen, out, fenced, comment = {}, set(), False, False
    for line in path.read_text(errors="replace").splitlines():
        if comment or (not fenced and line.startswith("<!--") and "-->" not in line):
            comment = "-->" not in line
            continue
        out.update(a.lower() for a in re.findall(r'<a (?:id|name)="([^"]+)"', line))
        if line.startswith("```"):
            fenced = not fenced
        m = None if fenced else re.match(r"#{1,6}\s+(.*?)\s*#*$", line)
        if m:
            s = slug(re.sub(r"<[^>]+>", "", m.group(1)))
            n = seen.get(s, 0)
            seen[s] = n + 1
            out.add(s if n == 0 else f"{s}-{n}")
    return out


def main() -> int:
    bad, cache = [], {}
    for f in pathlib.Path(".").rglob("*.md"):
        if {"node_modules", ".venv", "internal", "research", "site"} & set(f.parts):
            continue
        if f.parts[:3] == ("docs-site", "src", "content") or f.parts[:2] in {("docs-site", "generated"), ("docs-site", "dist")}:
            continue  # docs-site/prep.py's copies of docs/ and the build's output
        for link, frag in re.findall(r"\]\(([^)#\s]*)#([^)\s]+)\)", f.read_text(errors="replace")):
            if link.startswith(("http://", "https://", "mailto:")):
                continue
            target = f if not link else (f.parent / link)
            if target.suffix != ".md" or not target.exists():
                continue  # a missing file is the other check's
            if target not in cache:
                cache[target] = anchors(target)
            if frag != frag.lower():  # GitHub's slugs and the docs site's are lowercase; a browser matches by case
                bad.append(f"{f}: {link}#{frag} (an anchor with a capital)")
            elif frag not in cache[target]:
                bad.append(f"{f}: {link}#{frag}")
    print("\n".join(bad))
    return 1 if bad else 0


if __name__ == "__main__":  # scripts/check-doc-refs.py imports slug() and anchors()
    sys.exit(main())
