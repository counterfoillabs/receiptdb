#!/usr/bin/env python3
"""Turn a `docs/` tree into the Starlight project's content (roadmap M6-04, decision 124).

    python docs-site/prep.py                                   # docs/ of this tree, version 1.0, links to main
    python docs-site/prep.py --docs DOCS --version 1.0 --ref v1.0.0
    python docs-site/prep.py --docs DOCS --version 0.9 --ref v0.9.0 --lenient   # an older tag's docs: guards warn

The pages stay the Markdown GitHub renders; this adds what Starlight needs and changes no text:
- each page's H1 becomes its `title` frontmatter and leaves the body (Starlight renders the title);
- each page gets an explicit `slug`, its path without `.md` (`what-1.0-means` stays as it is, where Starlight's default
  would make it `what-10-means`), and a `README.md` is its directory's index;
- the sidebar is `docs/README.md`'s groups, in order, the first expanded and the others collapsed: each bullet that
  opens with a link is an item, labelled with that link's text starting with a capital (a file outside docs/, the
  changelog, links to the repository); a bullet that opens with text is a collapsed sub-group of the indented bullets
  under it; a directory's README whose own pages the index doesn't list (the runbooks) becomes a collapsed group of
  them; a merged or moved page's old URL redirects to where it went, keeping its #anchor (`REDIRECTS`; the pages
  are written by astro.config.mjs's `receiptdb-redirects`);
- a relative link to a page becomes its URL under the version base (`/1.0/ops/postgres/#anchor`); a link to a page's own
  H1 anchor loses the fragment (the H1 is now the title; within the page it becomes Starlight's `#_top`); a link to an
  image under `docs/` stays relative (the image is copied); any other link leaving `docs/` goes to the public
  repository's file at `--ref`. An anchor with a capital is refused: GitHub's slugs and the site's are lowercase, and a
  browser matches a fragment by case (`scripts/check-anchors.py` refuses it too);
- `docs/openapi-stable.json` is copied with `info.version` set, for starlight-openapi, which needs it, its
  `info.description`'s links (absolute ones to docs.receiptdb.ai, or relative to docs/) put under this version's
  base, and its operations' tags dropped (the plugin would group the two DSR routes apart, under their tag "DSR
  target"); the frozen document itself is unchanged.
  The index's "HTTP API" sub-group (the full route list) joins the plugin's group as `apiPages`.

The guards (a page without an H1, a page the index doesn't reach, a heading that repeats the H1, an anchor with a
capital) fail the version being released. `--lenient` turns them into warnings for an older tag's docs, which a guard
added since couldn't have known (`assemble.py` builds every published minor with the current prep): a page without an H1
takes its title from its file name, and the build skips the links validator (`site.json`'s `strict`).

Writes `src/content/docs/` (the pages and images), `generated/site.json` (version, base, sidebar) and
`generated/openapi.json`, all under `--out` (this directory by default). Needs no Node.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import posixpath
import re
import shutil
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
REPO = "https://github.com/counterfoillabs/receiptdb"
IMAGES = (".png", ".jpg", ".jpeg", ".gif", ".svg", ".webp")
H1 = re.compile(r"^# +(.+?)\s*#*\s*$")
LINK = re.compile(r"(\]\()([^)\s]+)(\))")
FENCE = re.compile(r"^\s*(```|~~~)")
# A merged or moved page's old slug and where it went (the menu of 2026-12-04): Astro serves a redirect at the old URL.
# One applies only where its old page is gone and its new one exists, so an older tag's docs keep their own pages.
REDIRECTS = {
    "roadmap": "what-is-receiptdb",
    "vs-vector-store": "what-is-receiptdb#receiptdb-vs-a-plain-vector-store",
    "what-1.0-means": "what-is-receiptdb#what-10-means",
    "ops/helm": "ops/deploy#kubernetes-helm",
    "versioning": "stability#versioning-and-deprecation",
}

# GitHub's heading slugs, the one rule the link checks use (scripts/check-anchors.py)
_spec = importlib.util.spec_from_file_location("check_anchors", ROOT / "scripts/check-anchors.py")
_anchors = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_anchors)
github_slug = _anchors.slug


class PrepError(Exception):
    pass


def slug_of(rel: str) -> str:
    """A page's slug from its path under docs/: `ops/postgres.md` -> `ops/postgres`, `compliance/README.md` ->
    `compliance`, the top README -> `index`."""
    path = rel.removesuffix(".md")
    if posixpath.basename(path) == "README":
        path = posixpath.dirname(path)
    return path or "index"


def url_of(rel: str, base: str) -> str:
    slug = slug_of(rel)
    return f"{base}/" if slug == "index" else f"{base}/{slug}/"


def split_h1(text: str, rel: str) -> tuple[str, str]:
    """The page's H1 (outside code and multi-line HTML comments, as `check-anchors.py` reads them) and the text without
    it."""
    lines, fenced, comment = text.splitlines(keepends=True), False, False
    for i, line in enumerate(lines):
        if comment or (not fenced and line.startswith("<!--") and "-->" not in line):
            comment = "-->" not in line
        elif FENCE.match(line):
            fenced = not fenced
        elif not fenced and (m := H1.match(line.rstrip("\n"))):
            body = lines[:i] + lines[i + 1:]
            if i + 1 < len(lines) and not lines[i + 1].strip():  # the blank line under it
                body = lines[:i] + lines[i + 2:]
            return m.group(1), "".join(body)
    raise PrepError(f"{rel}: no H1")


def outside_code(text: str, fix) -> str:
    """Apply `fix` to the text outside fenced blocks and inline code spans."""
    out, fenced = [], False
    for line in text.splitlines(keepends=True):
        if FENCE.match(line):
            fenced = not fenced
            out.append(line)
        elif fenced:
            out.append(line)
        else:
            parts = re.split(r"(`+[^`]*`+)", line)
            out.append("".join(p if i % 2 else fix(p) for i, p in enumerate(parts)))
    return "".join(out)


class Tree:
    def __init__(self, docs: Path, base: str, ref: str, lenient: bool = False):
        self.docs, self.base, self.ref, self.lenient = docs, base, ref, lenient
        self.warnings: list[str] = []
        self.pages = sorted(p.relative_to(docs).as_posix() for p in docs.rglob("*.md"))
        self.titles = {rel: self.split((docs / rel).read_text(), rel)[0] for rel in self.pages}
        for rel, title in self.titles.items():
            # GitHub numbers a heading that repeats the H1 (`-1`); with the H1 gone the site wouldn't, so its links break
            if f"{github_slug(title)}-1" in _anchors.anchors(docs / rel):
                self.guard(f"{rel}: a heading repeats the H1 ({title!r}); its anchor would differ on the site")
        self.self_anchors_dropped = 0

    def guard(self, problem: str) -> None:
        """A guard's finding: a failure, or under `--lenient` (an older tag's docs) a warning."""
        if not self.lenient:
            raise PrepError(problem)
        self.warnings.append(problem)

    def split(self, text: str, rel: str) -> tuple[str, str]:
        try:
            return split_h1(text, rel)
        except PrepError as e:
            self.guard(str(e))
            return posixpath.basename(slug_of(rel)).replace("-", " ").capitalize() or "Index", text

    def rewrite(self, rel: str, href: str) -> str:
        if href.startswith("#") and href[1:] == github_slug(self.titles[rel]):
            self.self_anchors_dropped += 1
            return "#_top"  # this page's own H1, now the title, whose anchor is Starlight's `_top`
        if re.match(r"[a-zA-Z][\w+.-]*:", href):
            return href  # a URL
        path, sep, frag = href.partition("#")
        target = posixpath.normpath(posixpath.join(posixpath.dirname(rel), path)) if path else rel
        if target in self.titles and frag != frag.lower():  # a heading's anchor in a page; a file's #L10 is GitHub's
            self.guard(f"{rel}: {href}: an anchor with a capital (GitHub's and the site's anchors are lowercase)")
        if not path:
            return href  # an anchor in this page
        if target in self.titles:
            if frag and frag == github_slug(self.titles[target]):
                self.self_anchors_dropped += 1
                sep = frag = ""
            return url_of(target, self.base) + sep + frag
        if not target.startswith("../") and target.lower().endswith(IMAGES) and (self.docs / target).is_file():
            return href  # copied beside the page
        repo_path = posixpath.normpath(posixpath.join("docs", target))
        if repo_path.startswith("../"):
            raise PrepError(f"{rel}: {href} leaves the repository")
        return f"{REPO}/blob/{self.ref}/{repo_path}{sep}{frag}"

    def page(self, rel: str) -> str:
        title, body = self.split((self.docs / rel).read_text(), rel)
        body = outside_code(body, lambda s: LINK.sub(lambda m: m.group(1) + self.rewrite(rel, m.group(2)) + m.group(3), s))
        return f"---\ntitle: {json.dumps(title)}\nslug: {json.dumps(slug_of(rel))}\n---\n{body}"

    def links(self, rel: str) -> list[tuple[str, str]]:
        """The (text, page) of each link from `rel` to a page, in order."""
        out = []
        for label, href in re.findall(r"\[([^\]]+)\]\(([^)#\s]+\.md)(?:#[^)\s]*)?\)", (self.docs / rel).read_text()):
            target = posixpath.normpath(posixpath.join(posixpath.dirname(rel), href))
            if target in self.titles:
                out.append((label, target))
        return out

    def item(self, line: str) -> dict | None:
        """A bullet's sidebar item: its first link, when the bullet opens with one. A page is a slug, labelled with the
        link's text capitalised; a file leaving docs/ (the changelog) a link to the repository's file at the ref;
        anything else (a JSON document) no item."""
        m = re.match(r"\[([^\]]+)\]\(([^)#\s]+)(?:#[^)\s]*)?\)", line)
        if not m:
            return None
        label, href = m.group(1)[:1].upper() + m.group(1)[1:], m.group(2)
        target = posixpath.normpath(href)
        if target in self.titles:
            return {"label": label, "slug": slug_of(target), "page": target}
        if target.startswith("../") and target.endswith(".md"):
            return {"label": label, "link": f"{REPO}/blob/{self.ref}/{posixpath.normpath(posixpath.join('docs', target))}"}
        return None

    def sidebar(self) -> list[dict]:
        """docs/README.md's `##` groups, in order: the first expanded, the others collapsed. In a group, each bullet
        that opens with a link is an item (its first link, label capitalised; the bullet's other links stay in the
        index only); a bullet that opens with text is a collapsed sub-group, labelled with that text up to its colon,
        of the indented bullets under it. A directory's README whose directory holds pages the index doesn't list
        (the runbooks) becomes a collapsed group: its overview, then those pages as it links them, by their titles."""
        groups: list[dict] = []
        sub: dict | None = None
        for line in (self.docs / "README.md").read_text().splitlines():
            if line.startswith("## "):
                groups.append({"label": line[3:].strip(), "collapsed": bool(groups), "items": []})
                sub = None
            elif not groups:
                continue
            elif line.startswith("- "):
                text = line[2:].strip()
                if text.startswith("["):
                    sub = None
                    if (item := self.item(text)) is not None:
                        groups[-1]["items"].append(item)
                else:
                    label = re.split(r"[:,(]", text, maxsplit=1)[0].strip().rstrip(".")
                    sub = {"label": label[:1].upper() + label[1:], "collapsed": True, "items": []}
                    groups[-1]["items"].append(sub)
            elif sub is not None and (m := re.match(r"\s+- (.*)", line)):
                if (item := self.item(m.group(1).strip())) is not None:
                    sub["items"].append(item)

        def walk(items):
            for item in items:
                if "items" in item:
                    yield from walk(item["items"])
                else:
                    yield item

        listed = {i["page"] for g in groups for i in walk(g["items"]) if "page" in i}
        seen: set[str] = set()  # each page once in the whole sidebar, where the index first lists it

        def finish(items: list[dict]) -> list[dict]:
            out = []
            for item in items:
                if "items" in item:
                    item["items"] = finish(item["items"])
                    if item["items"]:
                        out.append(item)
                    continue
                key = item.get("slug") or item.get("link")
                if key in seen:
                    continue
                seen.add(key)
                page = item.pop("page", None)
                if page and posixpath.basename(page) == "README.md" and page != "README.md":
                    home = posixpath.dirname(page)  # its own directory's pages; a subdirectory's are its README's
                    own = list(dict.fromkeys(t for _, t in self.links(page)
                                             if posixpath.dirname(t) == home and t not in listed))
                    if own:
                        listed.update(own)
                        item = {"label": item["label"], "collapsed": True,
                                "items": [{"label": "Overview", "slug": item["slug"]},
                                          *({"label": self.titles[t], "slug": slug_of(t)} for t in own)]}
                out.append(item)
            return out

        for g in groups:
            g["items"] = finish(g["items"])
        return [g for g in groups if g["items"]]

    @staticmethod
    def api_pages(sidebar: list[dict]) -> list[dict]:
        """Take the "HTTP API" sub-group out of the sidebar: its pages go into the OpenAPI plugin's group of that name
        (src/routeData.ts), so the API has one place in the menu."""
        for g in sidebar:
            for n, item in enumerate(g["items"]):
                if item.get("label") == "HTTP API" and "items" in item:
                    del g["items"][n]
                    return [i for i in item["items"] if "slug" in i]
        return []

    def reachable(self) -> set[str]:
        """The pages the index reaches through relative links, transitively."""
        seen, todo = set(), ["README.md"]
        while todo:
            rel = todo.pop()
            if rel in seen:
                continue
            seen.add(rel)
            for href in LINK.findall((self.docs / rel).read_text()):
                path = href[1].partition("#")[0]
                if path and not re.match(r"[a-zA-Z][\w+.-]*:", path):
                    target = posixpath.normpath(posixpath.join(posixpath.dirname(rel), path))
                    if target in self.titles:
                        todo.append(target)
        return seen


def prep(docs: Path, out: Path, version: str, ref: str, lenient: bool = False) -> dict:
    base = f"/{version}"
    tree = Tree(docs, base, ref, lenient)
    if missing := sorted(set(tree.pages) - tree.reachable()):
        tree.guard(f"pages the index doesn't reach: {', '.join(missing)}")
    content = out / "src/content/docs"
    shutil.rmtree(content, ignore_errors=True)
    for rel in tree.pages:
        dst = content / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_text(tree.page(rel))
    for f in docs.rglob("*"):
        if f.is_file() and f.suffix.lower() in IMAGES:
            dst = content / f.relative_to(docs)
            dst.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(f, dst)
    generated = out / "generated"
    generated.mkdir(parents=True, exist_ok=True)
    sidebar = tree.sidebar()
    api_pages = tree.api_pages(sidebar)
    slugs = {slug_of(rel) for rel in tree.pages}
    redirects = {f"/{old}/": f"{base}/{new.replace('#', '/#', 1) if '#' in new else new + '/'}"
                 for old, new in REDIRECTS.items() if old not in slugs and new.partition("#")[0] in slugs}
    (generated / "site.json").write_text(json.dumps({"version": version, "base": base, "strict": not lenient, "sidebar": sidebar,
                                                   "apiPages": api_pages, "redirects": redirects}, indent=1) + "\n")
    spec = json.loads((docs / "openapi-stable.json").read_text())
    spec["info"]["version"] = version
    for operations in spec.get("paths", {}).values():  # one Operations list on the site: the plugin groups by tag
        for operation in operations.values():
            if isinstance(operation, dict):
                operation.pop("tags", None)
    if description := spec["info"].get("description"):
        # its links are the docs site's own absolute URLs (the frozen document is read off the site too): under this
        # build's base, so the links validator checks them; a relative one (to docs/) is rewritten as a page's is
        description = LINK.sub(lambda m: m.group(1) + tree.rewrite("README.md", m.group(2)) + m.group(3), description)
        spec["info"]["description"] = re.sub(r"\]\(https://docs\.receiptdb\.ai/\d+\.\d+/", f"]({base}/", description)
    (generated / "openapi.json").write_text(json.dumps(spec, indent=1) + "\n")
    return {"pages": len(tree.pages), "groups": len(sidebar), "items": sum(len(g["items"]) for g in sidebar),
            "self_anchors_dropped": tree.self_anchors_dropped, "warnings": tree.warnings}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--docs", type=Path, default=ROOT / "docs")
    ap.add_argument("--out", type=Path, default=HERE)
    ap.add_argument("--version", default="1.0", help="the minor the site is built for; its base is /<version>")
    ap.add_argument("--ref", default="main", help="the git ref links leaving docs/ point at")
    ap.add_argument("--lenient", action="store_true", help="the guards warn instead of failing (an older tag's docs)")
    args = ap.parse_args(argv)
    if not re.fullmatch(r"\d+\.\d+", args.version):
        ap.error("--version is a minor, like 1.0")
    try:
        stats = prep(args.docs, args.out, args.version, args.ref, args.lenient)
    except PrepError as e:
        print(f"prep: {e}", file=sys.stderr)
        return 1
    for w in stats["warnings"]:
        print(f"prep: warning: {w}", file=sys.stderr)
    print("prep: {pages} pages, sidebar {groups} groups and {items} items, {self_anchors_dropped} H1 anchors "
          "dropped".format(**stats))
    return 0


if __name__ == "__main__":
    sys.exit(main())
