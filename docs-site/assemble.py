#!/usr/bin/env python3
"""Build every published minor of the docs site into one tree for GitHub Pages (`.github/workflows/docs-site.yml`).

    python docs-site/assemble.py --out _site                          # each versions.json entry from its tag's docs/
    python docs-site/assemble.py --out _site --release-tag v1.0.1 --previous _previous   # what the deploy runs
    python docs-site/assemble.py --out _site --docs 1.0=docs --docs 0.9=docs   # these trees instead (a local dry run)
    python docs-site/assemble.py --out _site --docs docs              # this tree's docs/ as the latest version (a PR)

`versions.json` lists the published minors, each with its newest tag; one entry is `"latest": true`. For each version:
that tag's `docs/` (`git archive`, so the repository needs its tags fetched), `prep.py` with the base `/<x.y>`, then
`astro build` with Astro's caches (`.astro/`, `node_modules/.astro/`) and `dist/` cleaned first, and `dist/` moved to
`<out>/<x.y>/`.

Strict and lenient: the latest version is always built strict, and so is the release tag's (`--release-tag`). Every
other version is an older tag's docs: prep runs `--lenient` (a guard added since warns) and the links validator is off.
If an older version's build fails anyway (an Astro or OpenAPI change its docs predate), it doesn't block the release:
its tree from the last deploy (`--previous`, or `--fetch-previous`: the newest successful deploy run's Pages artifact
that still downloads, by gh) is kept, with a warning; with no previous tree it is left out, with a warning. A strict version's failure fails the run.

The release tag: the workflow runs this from the default branch, whose versions.json lists every minor. A tag newer
than its minor's line (a patch tagged on its release branch before the line names it) replaces the line's tag; an older
one (a rerun of an old release) builds the line's tag instead, so a minor is never downgraded; a final tag of a minor
the file doesn't list fails. A release candidate never replaces a published final: a candidate of a minor whose line
names a final tag (v1.0.1-rc.1 beside v1.0.0) deploys nothing, nor does a candidate of an unlisted minor (v1.1.0-rc.1:
the minor publishes once its release adds the line), each with a notice (`deploy=false` for the workflow); a candidate
of a listed minor with no final yet (v1.0.0-rc.2 beside v1.0.0-rc.1) deploys as any newer tag does. With `--docs`, those versions come from those directories, strict; a version versions.json
doesn't list is added (its links point at `main`).

At the root: `index.html` and `latest/index.html` refresh to the latest version, `404.html` is the latest version's
(Pages serves the root one for every missing path), `sitemap-index.xml` lists every version's sitemaps, and
`robots.txt` names it. No `CNAME`: a deploy by GitHub Actions ignores one; the custom domain is the repository's Pages
setting. `--skip-build` writes stand-in pages instead of running Astro (the tests); `--work` builds in a copy of this
project elsewhere (prep's output, Astro's caches and its own `npm ci` there).
"""

from __future__ import annotations

import argparse
import html
import importlib.util
import io
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
SITE = "https://docs.receiptdb.ai"
TAG = re.compile(r"v(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.]+))?")
# what --work copies of this project: not prep's output, Astro's caches or the build
NOT_PROJECT = shutil.ignore_patterns("node_modules", "dist", ".astro", "generated", "__pycache__")

_spec = importlib.util.spec_from_file_location("docs_site_prep", HERE / "prep.py")
prep = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(prep)


class AssembleError(Exception):
    pass


class Skip(Exception):
    """Nothing to deploy for this tag (a release candidate the published docs don't take): a notice, not a failure."""


DEPLOY_EVENTS = ("workflow_run", "workflow_dispatch")  # the docs-site.yml runs that deploy; its pull_request runs don't


def tag_key(tag: str) -> tuple:
    """A release tag's order: v1.0.0-rc.2 < v1.0.0-rc.10 < v1.0.0 < v1.0.1."""
    m = TAG.fullmatch(tag)
    if not m:
        raise AssembleError(f"{tag!r} isn't a release tag (v1.0.0, v1.0.0-rc.1)")
    pre = m.group(4)
    parts = tuple((0, int(p), "") if p.isdigit() else (1, 0, p) for p in pre.split(".")) if pre else ()
    return (int(m.group(1)), int(m.group(2)), int(m.group(3)), 0 if pre else 1, parts)


def minor_of(tag: str) -> str:
    return ".".join(str(n) for n in tag_key(tag)[:2])


def load_versions(path: Path) -> list[dict]:
    entries = json.loads(path.read_text())
    if not isinstance(entries, list) or not entries:
        raise AssembleError(f"{path.name}: a non-empty list of {{version, tag}}")
    seen = set()
    for e in entries:
        if not re.fullmatch(r"\d+\.\d+", str(e.get("version", ""))) or not TAG.fullmatch(str(e.get("tag", ""))):
            raise AssembleError(f"{path.name}: {e!r}: version is a minor (1.0) and tag a v-tag (v1.0.0)")
        if minor_of(e["tag"]) != e["version"]:
            raise AssembleError(f"{path.name}: {e['tag']} isn't a {e['version']} tag")
        if e["version"] in seen:
            raise AssembleError(f"{path.name}: {e['version']} twice")
        seen.add(e["version"])
    if sum(1 for e in entries if e.get("latest")) != 1:
        raise AssembleError(f"{path.name}: exactly one entry is \"latest\": true")
    return entries


def docs_at(tag: str, into: Path) -> Path:
    """`docs/` as the tag has it, written under `into`."""
    run = subprocess.run(["git", "archive", "--format=tar", tag, "docs"], cwd=ROOT, capture_output=True)
    if run.returncode:
        raise AssembleError(f"git archive {tag} docs: {run.stderr.decode().strip()} (are the tags fetched?)")
    with tarfile.open(fileobj=io.BytesIO(run.stdout)) as tar:
        tar.extractall(into, filter="data")
    return into / "docs"


def build(version: str, docs: Path, ref: str, strict: bool, dest: Path, skip_build: bool, work: Path = HERE) -> None:
    stats = prep.prep(docs, work, version, ref, lenient=not strict)
    for w in stats["warnings"]:
        print(f"assemble: {version}: warning: {w}", file=sys.stderr)
    print(f"assemble: {version} ({ref}, {'strict' if strict else 'lenient'}): {stats['pages']} pages", flush=True)
    for d in (".astro", "node_modules/.astro", "dist"):  # Astro's caches (its content data store) and the last build
        shutil.rmtree(work / d, ignore_errors=True)
    if skip_build:
        stand_in(version, work / "dist")
    else:
        subprocess.run(["npx", "--no-install", "astro", "build"], cwd=work, check=True,
                       env={**os.environ, "ASTRO_TELEMETRY_DISABLED": "1"})
    shutil.move(str(work / "dist"), dest)


def stand_in(version: str, dist: Path) -> None:
    """What a build writes, as far as the assembly reads it: a page, a 404 and the sitemaps."""
    dist.mkdir(parents=True)
    (dist / "index.html").write_text(f"<!doctype html><title>ReceiptDB {version}</title>\n")
    (dist / "404.html").write_text(f'<!doctype html><title>Not found</title><link href="/{version}/_astro/a.css">\n')
    (dist / "sitemap-index.xml").write_text(f"<sitemapindex><sitemap><loc>{SITE}/{version}/sitemap-0.xml</loc></sitemap></sitemapindex>\n")
    (dist / "sitemap-0.xml").write_text(f"<urlset><url><loc>{SITE}/{version}/</loc></url></urlset>\n")


def refresh(target: str) -> str:
    t = html.escape(target)
    return ("<!doctype html>\n<html lang=\"en\">\n<head>\n<meta charset=\"utf-8\">\n<title>ReceiptDB docs</title>\n"
            f"<meta http-equiv=\"refresh\" content=\"0; url={t}\">\n<link rel=\"canonical\" href=\"{SITE}{t}\">\n"
            f"<meta name=\"robots\" content=\"noindex\">\n</head>\n<body>\n<p><a href=\"{t}\">ReceiptDB documentation</a></p>\n"
            "</body>\n</html>\n")


def root_files(out: Path, versions: list[str], latest: str) -> None:
    (out / "index.html").write_text(refresh(f"/{latest}/"))
    (out / "latest").mkdir()
    (out / "latest/index.html").write_text(refresh(f"/{latest}/"))
    shutil.copyfile(out / latest / "404.html", out / "404.html")  # its assets are under /<latest>/, absolute
    maps = sorted(f"{SITE}/{v}/{p.name}" for v in versions for p in (out / v).glob("sitemap-*.xml")
                  if p.name != "sitemap-index.xml")
    (out / "sitemap-index.xml").write_text(
        '<?xml version="1.0" encoding="UTF-8"?>\n<sitemapindex xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n'
        + "".join(f"<sitemap><loc>{html.escape(m)}</loc></sitemap>\n" for m in maps) + "</sitemapindex>\n")
    (out / "robots.txt").write_text(f"User-agent: *\nAllow: /\n\nSitemap: {SITE}/sitemap-index.xml\n")


def project(work: Path) -> None:
    """A copy of this Starlight project in `work`, for a build outside this directory, with its own `npm ci` (Astro
    refuses a linked node_modules: its compiled-module cache keys on the real path)."""
    shutil.copytree(HERE, work, ignore=NOT_PROJECT, dirs_exist_ok=True)
    shutil.rmtree(work / "src/content/docs", ignore_errors=True)  # prep writes it
    if (work / "node_modules").is_symlink():
        (work / "node_modules").unlink()
    if not (work / "node_modules").is_dir():
        subprocess.run(["npm", "ci", "--prefer-offline", "--no-audit", "--no-fund"], cwd=work, check=True)


def fetch_previous(dest: Path, repo: str | None = None) -> bool:
    """The last deploy's tree into `dest`: docs-site.yml's successful deploy runs (never its pull request checks),
    newest first, until one's `github-pages` artifact downloads (an expired or missing one is passed over)."""
    dest.mkdir(parents=True, exist_ok=True)
    where = ["-R", repo] if repo else []
    runs = []
    for event in DEPLOY_EVENTS:
        got = subprocess.run(["gh", "run", "list", *where, "--workflow", "docs-site.yml", "--event", event,
                              "--status", "success", "--limit", "20", "--json", "databaseId,createdAt"],
                             capture_output=True, text=True)
        if got.returncode == 0 and got.stdout.strip():
            runs += json.loads(got.stdout)
    for run in sorted(runs, key=lambda r: r["createdAt"], reverse=True):
        with tempfile.TemporaryDirectory() as tmp:
            got = subprocess.run(["gh", "run", "download", str(run["databaseId"]), *where, "-n", "github-pages",
                                  "-D", tmp], capture_output=True, text=True)
            if got.returncode or not (Path(tmp) / "artifact.tar").is_file():
                continue
            with tarfile.open(Path(tmp) / "artifact.tar") as tar:
                tar.extractall(dest, filter="data")
            print(f"assemble: the last deploy's tree from run {run['databaseId']}", flush=True)
            return True
    warn("no earlier deploy's tree: an older version whose build fails is left out")
    return False


def warn(message: str) -> None:
    print(f"::warning::assemble: {message}", file=sys.stderr, flush=True)


def assemble(out: Path, versions_file: Path, release_tag: str | None, docs: dict[str, Path],
             skip_build: bool = False, work: Path = HERE, previous: Path | None = None) -> list[str]:
    """Build the versions into `out` and return those it holds; `work` is the Starlight project prep writes into."""
    entries = load_versions(versions_file)
    latest = next(e for e in entries if e.get("latest"))
    if docs:
        listed = {e["version"]: e for e in entries}
        plan = [(v, d.resolve(), listed[v]["tag"] if v in listed else "main", True) for v, d in docs.items()]
        if latest["version"] not in docs:
            latest = {"version": plan[0][0]}
    else:
        strict = {latest["version"]}
        if release_tag:
            minor = next((e for e in entries if e["version"] == minor_of(release_tag)), None)
            candidate = tag_key(release_tag)[3] == 0
            if minor is None and candidate:
                raise Skip(f"{release_tag}: a candidate of {minor_of(release_tag)}, which {versions_file.name} doesn't "
                           "list yet; the minor publishes once its release adds the line")
            if minor is None:
                raise AssembleError(f"{release_tag}: no line for its minor in {versions_file.name}; a new minor's "
                                    "release adds one")
            if candidate and tag_key(minor["tag"])[3] == 1:
                raise Skip(f"{release_tag}: a candidate; {minor['version']} is published from the final "
                           f"{minor['tag']}, which a candidate never replaces")
            strict.add(minor["version"])
            if tag_key(release_tag) > tag_key(minor["tag"]):  # a patch the default branch's line doesn't name yet
                print(f"assemble: {minor['version']} from {release_tag}, newer than {minor['tag']}", flush=True)
                minor["tag"] = release_tag
            elif release_tag != minor["tag"]:  # a rerun of an older release: its minor stays at its newest tag
                print(f"assemble: {release_tag} is older than {minor['version']}'s {minor['tag']}: building that",
                      flush=True)
        plan = [(e["version"], None, e["tag"], e["version"] in strict) for e in entries]
    if out.exists():
        shutil.rmtree(out)
    out.mkdir(parents=True)
    if work != HERE and not skip_build:
        project(work)
    built = []
    with tempfile.TemporaryDirectory() as tmp:
        for version, tree, ref, strict_ in plan:
            try:
                build(version, tree or docs_at(ref, Path(tmp) / version), ref, strict_, out / version, skip_build, work)
            except (prep.PrepError, AssembleError, subprocess.CalledProcessError) as e:
                if strict_:
                    raise
                shutil.rmtree(out / version, ignore_errors=True)
                kept = previous / version if previous else None
                if kept and kept.is_dir():
                    shutil.copytree(kept, out / version)
                    warn(f"{version} ({ref}) didn't build ({e}): the last deploy's {version} is kept")
                else:
                    warn(f"{version} ({ref}) didn't build ({e}) and the last deploy has no {version}: left out")
                    continue
            built.append(version)
    root_files(out, built, latest["version"])
    return built


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--versions", type=Path, default=HERE / "versions.json")
    ap.add_argument("--release-tag", help="the tag being released: its version is built strict (default: latest's tag)")
    ap.add_argument("--docs", action="append", default=[], metavar="[X.Y=]DIR",
                    help="build version X.Y (by default the latest's) from DIR instead of a tag (repeatable)")
    ap.add_argument("--skip-build", action="store_true", help="stand-in pages instead of astro build (tests)")
    ap.add_argument("--work", type=Path, default=HERE.resolve(),
                    help="build in a copy of this project there (default: here)")
    ap.add_argument("--previous", type=Path, help="the last deploy's tree: an older version that fails keeps its copy")
    ap.add_argument("--fetch-previous", type=Path, metavar="DIR",
                    help="download the last deploy's tree into DIR with gh, and use it as --previous")
    args = ap.parse_args(argv)
    if args.fetch_previous:
        fetch_previous(args.fetch_previous, os.environ.get("GITHUB_REPOSITORY"))
        args.previous = args.fetch_previous
    docs = {}
    try:
        for item in args.docs:
            version, sep, path = item.partition("=")
            if not sep:
                version, path = next(e for e in load_versions(args.versions) if e.get("latest"))["version"], item
            elif not re.fullmatch(r"\d+\.\d+", version):
                ap.error(f"--docs {item}: X.Y=DIR")
            docs[version] = Path(path)
        built = assemble(args.out, args.versions, args.release_tag, docs, args.skip_build, args.work.resolve(),
                         args.previous)
    except Skip as e:
        print(f"::notice::assemble: {e}: nothing deployed", flush=True)
        output("deploy", "false")
        return 0
    except (AssembleError, prep.PrepError) as e:
        print(f"assemble: {e}", file=sys.stderr)
        return 1
    print(f"assemble: {', '.join(built)} into {args.out}")
    output("deploy", "true")
    return 0


def output(name: str, value: str) -> None:
    """A step output for the workflow (`GITHUB_OUTPUT`), when there is one."""
    if path := os.environ.get("GITHUB_OUTPUT"):
        with open(path, "a") as f:
            f.write(f"{name}={value}\n")


if __name__ == "__main__":
    sys.exit(main())
