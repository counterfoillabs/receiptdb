"""The docs site's prep step (`docs-site/prep.py`, roadmap M6-04 piece 1, decision 124): titles and slugs, the sidebar
from the index, links rewritten under the version base, the H1 anchors, the OpenAPI copy, and the rule over the real
docs/ that every page has an H1 and the index reaches every page; its guards' warnings for an older tag (`--lenient`).
And the assembly of every version into one tree for Pages (`docs-site/assemble.py`, piece 2), with stand-in builds.
No Node: the Astro build is `make docs-site`'s and the Docs site workflow's."""

import importlib.util
import json
import os
import subprocess
import tarfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
if not (ROOT / "docs-site/prep.py").exists():
    pytest.skip("no docs-site/ here", allow_module_level=True)
_spec = importlib.util.spec_from_file_location("docs_site_prep", ROOT / "docs-site/prep.py")
prep = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(prep)
_spec = importlib.util.spec_from_file_location("docs_site_assemble", ROOT / "docs-site/assemble.py")
assemble = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(assemble)

REPO = "https://github.com/counterfoillabs/receiptdb/blob/v1.0.0"
OPENAPI = {"openapi": "3.1.0", "info": {"title": "ReceiptDB", "stability": "stable"}, "paths": {}}
INDEX = ("# Docs\n\nIntro, [a page outside](../SECURITY.md).\n\n## Evaluate\n\n"
         "- [What 1.0 means](what-1.0-means.md): the promise, and [one](use-cases/one.md) in passing.\n"
         "- Use cases, each a problem:\n  - [one](use-cases/one.md): a case,\n    on two lines.\n"
         "  - [What 1.0 means again](what-1.0-means.md): a repeat.\n"
         "- [Changelog](../CHANGELOG.md): the repository's file.\n"
         "- Nothing under it:\n\n## Operate\n\n"
         "- [Runbooks](runbooks/README.md#runbooks): failures.\n\n## Empty\n\nNo links here.\n")
PAGES = {
    "README.md": INDEX,
    "what-1.0-means.md": "# What 1.0 means\n\nSee [the runbook](runbooks/fix.md#steps), [its index](runbooks/README.md), "
                         "[the top](README.md), [a case](use-cases/one.md#one-use-case) and [here](#what-10-means).\n\n"
                         "![shot](images/shot.png) [code](../receiptdb/cli.py#L10) [web](https://example.com/a.md)\n\n"
                         "```\n[fenced](runbooks/fix.md)\n```\n\nAnd `[inline](runbooks/fix.md)`.\n",
    "use-cases/one.md": "# One use case\n\nBack to [the promise](../what-1.0-means.md#what-10-means).\n",
    "runbooks/README.md": "# Runbooks\n\n- [A fix](fix.md)\n",
    "runbooks/fix.md": "<!-- generated -->\n<!-- a block:\n# Not the title\n-->\n# A fix\n\n## Steps\n\n"
                       "See [the steps](#steps).\n",
}


def tree(tmp_path: Path, pages: dict[str, str] = PAGES) -> Path:
    docs = tmp_path / "docs"
    for rel, text in pages.items():
        p = docs / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text)
    (docs / "images").mkdir(exist_ok=True)
    (docs / "images/shot.png").write_bytes(b"\x89PNG")
    (docs / "openapi-stable.json").write_text(json.dumps(OPENAPI))
    return docs


def run(tmp_path: Path, pages: dict[str, str] = PAGES) -> tuple[Path, dict]:
    docs = tree(tmp_path, pages)
    out = tmp_path / "site"
    return out, prep.prep(docs, out, "1.0", "v1.0.0")


def page(out: Path, rel: str) -> str:
    return (out / "src/content/docs" / rel).read_text()


def test_the_h1_becomes_the_title_and_the_slug_is_explicit(tmp_path):
    out, stats = run(tmp_path)
    assert stats["pages"] == 5
    text = page(out, "what-1.0-means.md")
    assert text.startswith('---\ntitle: "What 1.0 means"\nslug: "what-1.0-means"\n---\nSee ')  # the dot kept
    assert "# What 1.0 means" not in text
    assert page(out, "README.md").startswith('---\ntitle: "Docs"\nslug: "index"\n---\n')
    assert page(out, "runbooks/README.md").startswith('---\ntitle: "Runbooks"\nslug: "runbooks"\n---\n')
    fix = page(out, "runbooks/fix.md")
    # after a comment, and not the H1 inside a multi-line one
    assert fix.startswith('---\ntitle: "A fix"\nslug: "runbooks/fix"\n---\n<!-- generated -->\n<!-- a block:\n# Not the')
    assert "\n## Steps\n" in fix  # only the H1 goes


def test_links_are_rewritten_under_the_version_base(tmp_path):
    out, _ = run(tmp_path)
    text = page(out, "what-1.0-means.md")
    for want in ("[the runbook](/1.0/runbooks/fix/#steps)",
                 "[its index](/1.0/runbooks/)", "[the top](/1.0/)",
                 "![shot](images/shot.png)",  # an image under docs/ stays relative, and is copied
                 f"[code]({REPO}/receiptdb/cli.py#L10)",  # leaving docs/: the repository's file at the ref
                 "[web](https://example.com/a.md)",
                 "```\n[fenced](runbooks/fix.md)\n```", "`[inline](runbooks/fix.md)`"):  # code isn't touched
        assert want in text
    assert (out / "src/content/docs/images/shot.png").read_bytes() == b"\x89PNG"
    assert f"[a page outside]({REPO}/SECURITY.md)" in page(out, "README.md")


def test_a_link_to_a_pages_own_h1_loses_the_fragment(tmp_path):
    out, stats = run(tmp_path)
    text = page(out, "what-1.0-means.md")
    assert "[a case](/1.0/use-cases/one/)" in text  # another page's H1
    assert "[here](#_top)" in text  # this page's own H1: Starlight's title anchor
    assert "[the promise](/1.0/what-1.0-means/)" in page(out, "use-cases/one.md")
    assert "[the steps](#steps)" in page(out, "runbooks/fix.md")  # a heading that isn't the H1 keeps it
    assert "[Runbooks](/1.0/runbooks/)" in page(out, "README.md")
    assert stats["self_anchors_dropped"] == 4


def test_the_sidebar_is_the_indexs_groups_in_order(tmp_path):
    out, stats = run(tmp_path)
    site = json.loads((out / "generated/site.json").read_text())
    assert site["version"] == "1.0" and site["base"] == "/1.0"
    assert site["sidebar"] == [
        # the first group expanded; a bullet's first link is its item, its other links the index's only
        {"label": "Evaluate", "collapsed": False, "items": [
            {"label": "What 1.0 means", "slug": "what-1.0-means"},
            # a bullet that opens with text: a collapsed sub-group of the bullets under it, each page once, capitalised
            {"label": "Use cases", "collapsed": True, "items": [{"label": "One", "slug": "use-cases/one"}]},
            {"label": "Changelog", "link": f"{REPO}/CHANGELOG.md"}]},  # leaving docs/: the repository's file
        # a README whose own pages the index doesn't list: a collapsed group of them, by their titles
        {"label": "Operate", "collapsed": True, "items": [{"label": "Runbooks", "collapsed": True, "items": [
            {"label": "Overview", "slug": "runbooks"}, {"label": "A fix", "slug": "runbooks/fix"}]}]},
    ]  # a group or sub-group with no pages is left out
    assert (stats["groups"], stats["items"]) == (2, 4)
    assert site["redirects"] == {}  # no page here was merged away


def test_a_merged_pages_old_url_redirects_where_its_new_page_exists(tmp_path):
    pages = {**PAGES, "what-is-receiptdb.md": "# What is ReceiptDB\n\n## What 1.0 means\n",
             "README.md": INDEX + "- [What is ReceiptDB](what-is-receiptdb.md): all of it.\n"}
    pages["what-1.0-means.md"] = pages["what-1.0-means.md"].replace("[here](#what-10-means)", "here")
    out, _ = run(tmp_path, pages)
    redirects = json.loads((out / "generated/site.json").read_text())["redirects"]
    assert redirects["/roadmap/"] == "/1.0/what-is-receiptdb/"
    assert "/what-1.0-means/" not in redirects  # its page still exists here (an older tag's docs): no redirect
    assert "/ops/helm/" not in redirects  # nor where the new page doesn't exist
    out, _ = run(tmp_path / "gone", {rel: text for rel, text in pages.items() if rel != "what-1.0-means.md"})
    redirects = json.loads((out / "generated/site.json").read_text())["redirects"]
    assert redirects["/what-1.0-means/"] == "/1.0/what-is-receiptdb/#what-10-means"


def test_the_openapi_copy_carries_the_version_and_the_source_stays(tmp_path):
    out, _ = run(tmp_path)
    assert json.loads((out / "generated/openapi.json").read_text())["info"] == {**OPENAPI["info"], "version": "1.0"}
    assert json.loads((tmp_path / "docs/openapi-stable.json").read_text()) == OPENAPI


def test_the_openapi_descriptions_links_are_rewritten_as_a_pages(tmp_path):
    docs = tree(tmp_path)
    described = {**OPENAPI, "info": {**OPENAPI["info"], "description": "See [the fix](runbooks/fix.md#steps), "
                                     "[code](../receiptdb/cli.py) and [one](https://docs.receiptdb.ai/1.0/use-cases/one/#x)."}}
    (docs / "openapi-stable.json").write_text(json.dumps(described))
    prep.prep(docs, tmp_path / "site", "1.0", "v1.0.0")
    info = json.loads((tmp_path / "site/generated/openapi.json").read_text())["info"]
    prep.prep(docs, tmp_path / "site2", "1.1", "v1.1.0")  # the frozen document's 1.0 URLs follow each build's version
    info2 = json.loads((tmp_path / "site2/generated/openapi.json").read_text())["info"]
    assert info["description"] == f"See [the fix](/1.0/runbooks/fix/#steps), [code]({REPO}/receiptdb/cli.py) and [one](/1.0/use-cases/one/#x)."
    assert "[one](/1.1/use-cases/one/#x)" in info2["description"]


def test_the_real_openapi_document_introduces_the_api():
    # the API reference's landing page: what the API is, the base URL, authentication, and where to read on
    info = json.loads((ROOT / "docs/openapi-stable.json").read_text())["info"]
    for words in ("Base URL", "Authorization: Bearer", "prometheus_client", "(https://docs.receiptdb.ai/1.0/building-on-the-api/)",
                  "(https://docs.receiptdb.ai/1.0/stability/)", "(https://docs.receiptdb.ai/1.0/http-api/)"):
        assert words in info["description"], words


def test_the_http_api_sub_group_joins_the_plugins_group_and_tags_go(tmp_path):
    docs = tree(tmp_path, {**PAGES, "routes.md": "# Routes\n", "README.md": INDEX + "\n## Reference\n\n"
                           "- HTTP API: the reference, beside\n  - [All routes](routes.md): every one.\n"
                           "- [Fix](runbooks/fix.md): a page.\n"})
    tagged = {**OPENAPI, "paths": {"/v1/x": {"post": {"tags": ["DSR target"], "summary": "X"}}}}
    (docs / "openapi-stable.json").write_text(json.dumps(tagged))
    prep.prep(docs, tmp_path / "site", "1.0", "v1.0.0")
    site = json.loads((tmp_path / "site/generated/site.json").read_text())
    assert site["apiPages"] == [{"label": "All routes", "slug": "routes"}]
    assert "HTTP API" not in json.dumps(site["sidebar"])  # out of the index's groups: the plugin's group holds it
    spec = json.loads((tmp_path / "site/generated/openapi.json").read_text())
    assert spec["paths"]["/v1/x"]["post"] == {"summary": "X"}  # one Operations list on the site
    assert json.loads((docs / "openapi-stable.json").read_text()) == tagged  # the contract keeps its tags


def test_a_page_without_an_h1_fails(tmp_path):
    with pytest.raises(prep.PrepError, match="runbooks/fix.md: no H1"):
        run(tmp_path, {**PAGES, "runbooks/fix.md": "```\n# a comment in code\n```\n\n## Only an H2\n"})


def test_a_heading_that_repeats_the_h1_fails(tmp_path):
    # GitHub's anchor for it is `a-fix-1`; on the site, with the H1 gone, it would be `a-fix`
    with pytest.raises(prep.PrepError, match="runbooks/fix.md: a heading repeats the H1"):
        run(tmp_path, {**PAGES, "runbooks/fix.md": "# A fix\n\n## A fix\n"})


def test_an_anchor_with_a_capital_fails(tmp_path):
    # GitHub's slugs and the site's are lowercase, and a browser matches a fragment by case
    with pytest.raises(prep.PrepError, match="an anchor with a capital"):
        run(tmp_path, {**PAGES, "use-cases/one.md": "# One use case\n\n[x](../runbooks/fix.md#Steps)\n"})
    with pytest.raises(prep.PrepError, match="an anchor with a capital"):
        run(tmp_path, {**PAGES, "use-cases/one.md": "# One use case\n\n## Here\n\n[x](#Here)\n"})


def test_a_rerun_gives_the_same_output_and_leaves_docs_alone(tmp_path):
    docs = tree(tmp_path)
    before = {p: p.read_bytes() for p in docs.rglob("*") if p.is_file()}
    out = tmp_path / "site"
    prep.prep(docs, out, "1.0", "v1.0.0")
    first = {p.relative_to(out): p.read_bytes() for p in out.rglob("*") if p.is_file()}
    prep.prep(docs, out, "1.0", "v1.0.0")
    assert {p.relative_to(out): p.read_bytes() for p in out.rglob("*") if p.is_file()} == first
    assert {p: p.read_bytes() for p in docs.rglob("*") if p.is_file()} == before  # prep never writes docs/


def test_a_page_gone_from_docs_goes_from_the_site(tmp_path):
    docs = tree(tmp_path)
    out = tmp_path / "site"
    prep.prep(docs, out, "1.0", "v1.0.0")
    assert (out / "src/content/docs/use-cases/one.md").exists()
    (docs / "use-cases/one.md").unlink()
    (docs / "what-1.0-means.md").write_text(PAGES["what-1.0-means.md"].replace("[a case](use-cases/one.md#one-use-case)", ""))
    (docs / "README.md").write_text(INDEX.replace("[one](use-cases/one.md)", "one"))
    prep.prep(docs, out, "1.0", "v1.0.0")
    assert not (out / "src/content/docs/use-cases/one.md").exists()


def test_a_page_the_index_doesnt_reach_fails(tmp_path):
    with pytest.raises(prep.PrepError, match="doesn't reach: orphan.md"):
        run(tmp_path, {**PAGES, "orphan.md": "# Orphan\n"})


def test_a_link_leaving_the_repository_fails(tmp_path):
    with pytest.raises(prep.PrepError, match=r"\.\./\.\./\.\./x.md leaves the repository"):
        run(tmp_path, {**PAGES, "use-cases/one.md": "# One use case\n\n[out](../../../x.md)\n"})


def test_the_cli_refuses_a_version_that_isnt_a_minor(capsys):
    with pytest.raises(SystemExit):
        prep.main(["--version", "1.0.0"])
    assert "--version is a minor" in capsys.readouterr().err


def test_every_real_page_has_an_h1_and_the_index_reaches_it(tmp_path):
    docs = ROOT / "docs"
    t = prep.Tree(docs, "/1.0", "main")  # every page's H1, or PrepError
    assert set(t.pages) == {p.relative_to(docs).as_posix() for p in docs.rglob("*.md")}
    assert sorted(set(t.pages) - t.reachable()) == []
    before = {p: p.read_bytes() for p in docs.rglob("*") if p.is_file()}
    stats = prep.prep(docs, tmp_path, "1.0", "main")
    assert {p: p.read_bytes() for p in docs.rglob("*") if p.is_file()} == before  # docs/ unchanged
    groups = [line for line in (docs / "README.md").read_text().splitlines() if line.startswith("## ")]
    assert stats["pages"] == len(t.pages) and stats["groups"] == len(groups)
    for rel in t.pages:
        text = (tmp_path / "src/content/docs" / rel).read_text()
        assert text.startswith('---\ntitle: "') and f'\nslug: "{prep.slug_of(rel)}"\n---\n' in text, rel
        # no relative .md link survives outside code: each became a URL under the base or the repository's
        hrefs: list[str] = []
        prep.outside_code(text, lambda s: hrefs.extend(m[1] for m in prep.LINK.findall(s)) or s)
        left = [h for h in hrefs if h.partition("#")[0].endswith(".md") and not h.startswith(("http://", "https://"))]
        assert left == [], (rel, left)


# --- an older tag's docs (prep --lenient)

GUARDED = {  # each guard's case, as in the tests above
    "no H1": {**PAGES, "runbooks/fix.md": "## Only an H2\n"},
    "a heading repeats the H1": {**PAGES, "runbooks/fix.md": "# A fix\n\n## A fix\n"},
    "an anchor with a capital": {**PAGES, "use-cases/one.md": "# One use case\n\n[x](../runbooks/fix.md#Steps)\n"},
    "doesn't reach: orphan.md": {**PAGES, "orphan.md": "# Orphan\n"},
}


@pytest.mark.parametrize("problem", GUARDED)
def test_lenient_turns_each_guard_into_a_warning(tmp_path, problem):
    docs = tree(tmp_path, GUARDED[problem])
    with pytest.raises(prep.PrepError, match=problem):
        prep.prep(docs, tmp_path / "strict", "1.0", "v1.0.0")
    stats = prep.prep(docs, tmp_path / "site", "0.9", "v0.9.0", lenient=True)
    assert [w for w in stats["warnings"] if problem in w], stats["warnings"]
    site = json.loads((tmp_path / "site/generated/site.json").read_text())
    assert site["strict"] is False and (tmp_path / "site/src/content/docs/runbooks/fix.md").exists()


def test_a_page_without_an_h1_takes_its_title_from_its_name_when_lenient(tmp_path):
    out = tmp_path / "site"
    prep.prep(tree(tmp_path, {**PAGES, "runbooks/fix.md": "Text.\n"}), out, "0.9", "v0.9.0", lenient=True)
    assert page(out, "runbooks/fix.md") == '---\ntitle: "Fix"\nslug: "runbooks/fix"\n---\nText.\n'


def test_a_strict_build_says_so_and_warns_of_nothing(tmp_path):
    out, stats = run(tmp_path)
    assert stats["warnings"] == [] and json.loads((out / "generated/site.json").read_text())["strict"] is True


def test_the_cli_prints_lenient_warnings_and_succeeds(tmp_path, capsys):
    docs = tree(tmp_path, GUARDED["no H1"])
    assert prep.main(["--docs", str(docs), "--out", str(tmp_path / "site"), "--version", "0.9"]) == 1
    assert prep.main(["--docs", str(docs), "--out", str(tmp_path / "site"), "--version", "0.9", "--lenient"]) == 0
    assert "prep: warning: runbooks/fix.md: no H1" in capsys.readouterr().err


# --- the versions in one tree (assemble.py)

def versions(tmp_path: Path, entries: list[dict]) -> Path:
    f = tmp_path / "versions.json"
    f.write_text(json.dumps(entries))
    return f


def test_the_repositorys_versions_json_names_one_latest_minor_by_its_tag():
    entries = assemble.load_versions(ROOT / "docs-site/versions.json")
    (latest,) = [e for e in entries if e.get("latest")]
    assert latest["version"] == max((e["version"] for e in entries), key=lambda v: tuple(map(int, v.split("."))))
    for e in entries:
        assert e["tag"].startswith(f"v{e['version']}."), e


@pytest.mark.parametrize("entries,problem", [
    ([], "non-empty"),
    ([{"version": "1.0.0", "tag": "v1.0.0", "latest": True}], "a minor"),
    ([{"version": "1.0", "tag": "1.0.0", "latest": True}], "a v-tag"),
    ([{"version": "1.0", "tag": "v1.0.0"}], "exactly one"),
    ([{"version": "1.0", "tag": "v1.0.0", "latest": True}, {"version": "1.0", "tag": "v1.0.1"}], "1.0 twice"),
    ([{"version": "1.0", "tag": "v1.1.0", "latest": True}], "isn't a 1.0 tag"),
    ([{"version": "1.0", "tag": "v1.0", "latest": True}], "a v-tag"),
])
def test_versions_json_is_refused_when_malformed(tmp_path, entries, problem):
    with pytest.raises(assemble.AssembleError, match=problem):
        assemble.load_versions(versions(tmp_path, entries))


def test_two_versions_assemble_into_one_tree_with_the_root_files(tmp_path):
    docs = tree(tmp_path)
    out = tmp_path / "out"
    vf = versions(tmp_path, [{"version": "1.0", "tag": "v1.0.0", "latest": True}])
    built = assemble.assemble(out, vf, None, {"1.0": docs, "0.9": docs}, skip_build=True, work=tmp_path / "work")
    assert built == ["1.0", "0.9"]
    # no CNAME: a deploy by GitHub Actions ignores it; the domain is the repository's Pages setting
    assert sorted(p.name for p in out.iterdir()) == ["0.9", "1.0", "404.html", "index.html", "latest", "robots.txt",
                                                     "sitemap-index.xml"]
    for f in ("index.html", "latest/index.html"):
        assert '<meta http-equiv="refresh" content="0; url=/1.0/">' in (out / f).read_text()
    assert (out / "404.html").read_bytes() == (out / "1.0/404.html").read_bytes()
    index = (out / "sitemap-index.xml").read_text()
    assert ("<loc>https://docs.receiptdb.ai/0.9/sitemap-0.xml</loc>" in index
            and "<loc>https://docs.receiptdb.ai/1.0/sitemap-0.xml</loc>" in index and "/sitemap-index.xml</loc>" not in index)
    assert "Sitemap: https://docs.receiptdb.ai/sitemap-index.xml" in (out / "robots.txt").read_text()
    # each version was prepped under its own base, and the work tree holds the last one's
    assert json.loads((tmp_path / "work/generated/site.json").read_text())["base"] == "/0.9"


def git(repo: Path, *args: str) -> None:
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args], cwd=repo, check=True,
                   capture_output=True)


def tagged_repo(tmp_path: Path) -> Path:
    """A repository whose v0.9.0 has a page without an H1 (a guard it predates) and whose v1.0.0 is clean."""
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    tree(repo, GUARDED["no H1"])
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "0.9")
    git(repo, "tag", "v0.9.0")
    tree(repo, PAGES)
    git(repo, "commit", "-qam", "1.0")
    git(repo, "tag", "v1.0.0")
    return repo


ENTRIES = [{"version": "1.0", "tag": "v1.0.0", "latest": True}, {"version": "0.9", "tag": "v0.9.0"}]


def test_tags_order_as_releases_do():
    order = ["v0.9.0", "v1.0.0-rc.1", "v1.0.0-rc.2", "v1.0.0-rc.10", "v1.0.0", "v1.0.1", "v1.0.10", "v1.1.0", "v2.0.0"]
    assert sorted(reversed(order), key=assemble.tag_key) == order
    with pytest.raises(assemble.AssembleError, match="isn't a release tag"):
        assemble.tag_key("v1.0")


def test_each_version_comes_from_its_tag_and_only_latest_and_the_released_one_are_strict(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(assemble, "ROOT", tagged_repo(tmp_path))
    out, work = tmp_path / "out", tmp_path / "work"
    assert assemble.assemble(out, versions(tmp_path, ENTRIES), "v1.0.0", {}, True, work) == ["1.0", "0.9"]
    assert "assemble: 0.9: warning: runbooks/fix.md: no H1" in capsys.readouterr().err
    assert json.loads((work / "generated/site.json").read_text())["strict"] is False  # 0.9, built last
    # a run by hand, no release tag: latest strict, the rest lenient
    assert assemble.assemble(out, versions(tmp_path, ENTRIES), None, {}, True, work) == ["1.0", "0.9"]


def test_an_older_minors_patch_builds_it_and_latest_strict(tmp_path, monkeypatch, capsys):
    repo = tagged_repo(tmp_path)
    (repo / "docs/runbooks/fix.md").write_text("# A fix\n")  # the patch fixes the old minor's page
    git(repo, "commit", "-qam", "0.9.1")
    git(repo, "tag", "v0.9.1")
    monkeypatch.setattr(assemble, "ROOT", repo)
    assemble.assemble(tmp_path / "out", versions(tmp_path, ENTRIES), "v0.9.1", {}, True, tmp_path / "work")
    got = capsys.readouterr().out
    assert "assemble: 1.0 (v1.0.0, strict)" in got and "assemble: 0.9 (v0.9.1, strict)" in got


def test_the_released_tag_is_strict_and_its_failure_fails_the_run(tmp_path, monkeypatch):
    repo = tagged_repo(tmp_path)
    (repo / "docs/runbooks/fix.md").write_text("No H1.\n")
    git(repo, "commit", "-qam", "0.9.1")
    git(repo, "tag", "v0.9.1")
    monkeypatch.setattr(assemble, "ROOT", repo)
    with pytest.raises(assemble.prep.PrepError, match="no H1"):  # assemble.py's own load of prep.py
        assemble.assemble(tmp_path / "out", versions(tmp_path, ENTRIES), "v0.9.1", {}, True, tmp_path / "work")


def test_a_patch_tag_versions_json_doesnt_name_yet_builds_its_minor(tmp_path, monkeypatch, capsys):
    repo = tagged_repo(tmp_path)
    git(repo, "tag", "v1.0.1")  # tagged on its release branch; the default branch's versions.json still says v1.0.0
    monkeypatch.setattr(assemble, "ROOT", repo)
    assemble.assemble(tmp_path / "out", versions(tmp_path, ENTRIES), "v1.0.1", {}, True, tmp_path / "work")
    assert "assemble: 1.0 (v1.0.1, strict)" in capsys.readouterr().out


def test_a_rerun_of_an_older_release_never_downgrades_its_minor(tmp_path, monkeypatch, capsys):
    repo = tagged_repo(tmp_path)
    git(repo, "tag", "v1.0.1")
    monkeypatch.setattr(assemble, "ROOT", repo)
    entries = [{"version": "1.0", "tag": "v1.0.1", "latest": True}, {"version": "0.9", "tag": "v0.9.0"}]
    assemble.assemble(tmp_path / "out", versions(tmp_path, entries), "v1.0.0", {}, True, tmp_path / "work")
    got = capsys.readouterr().out
    assert "v1.0.0 is older than 1.0's v1.0.1" in got and "assemble: 1.0 (v1.0.1, strict)" in got


def test_a_candidate_never_replaces_a_published_final(tmp_path, monkeypatch):
    repo = tagged_repo(tmp_path)
    git(repo, "tag", "v1.0.1-rc.1")
    monkeypatch.setattr(assemble, "ROOT", repo)
    with pytest.raises(assemble.Skip, match="v1.0.1-rc.1: a candidate; 1.0 is published from the final v1.0.0"):
        assemble.assemble(tmp_path / "out", versions(tmp_path, ENTRIES), "v1.0.1-rc.1", {}, True, tmp_path / "work")


def test_a_candidate_of_an_unlisted_minor_deploys_nothing_with_a_notice(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(assemble, "ROOT", tagged_repo(tmp_path))
    out = tmp_path / "gh-output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(out))
    vf = versions(tmp_path, ENTRIES)
    assert assemble.main(["--out", str(tmp_path / "site"), "--versions", str(vf), "--release-tag", "v1.1.0-rc.1",
                          "--skip-build", "--work", str(tmp_path / "work")]) == 0
    assert "::notice::assemble: v1.1.0-rc.1: a candidate of 1.1" in capsys.readouterr().out
    assert out.read_text() == "deploy=false\n" and not (tmp_path / "site").exists()


def test_a_candidate_of_a_minor_with_no_final_yet_deploys(tmp_path, monkeypatch, capsys):
    repo = tagged_repo(tmp_path)
    git(repo, "tag", "v1.0.0-rc.1", "v0.9.0")
    git(repo, "tag", "v1.0.0-rc.2", "v1.0.0")
    monkeypatch.setattr(assemble, "ROOT", repo)
    out = tmp_path / "gh-output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(out))
    vf = versions(tmp_path, [{"version": "1.0", "tag": "v1.0.0-rc.1", "latest": True}])
    assert assemble.main(["--out", str(tmp_path / "site"), "--versions", str(vf), "--release-tag", "v1.0.0-rc.2",
                          "--skip-build", "--work", str(tmp_path / "work")]) == 0
    assert "assemble: 1.0 (v1.0.0-rc.2, strict)" in capsys.readouterr().out
    assert out.read_text() == "deploy=true\n" and (tmp_path / "site/1.0/index.html").exists()


def stub_gh(tmp_path: Path, runs: dict[str, list[dict]], artifacts: dict[int, dict[str, str]]) -> Path:
    """A gh on PATH: `run list --event E` answers runs[E]; `run download ID` writes artifact.tar from artifacts[ID]
    (path -> text) or fails; every call is logged."""
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    data = tmp_path / "gh-data"
    data.mkdir()
    (data / "runs.json").write_text(json.dumps(runs))
    for run, files in artifacts.items():
        src = data / f"src-{run}"
        for rel, text in files.items():
            (src / rel).parent.mkdir(parents=True, exist_ok=True)
            (src / rel).write_text(text)
        with tarfile.open(data / f"{run}.tar", "w") as tar:
            tar.add(src, arcname=".")
    (bin_ / "gh").write_text(f"""#!/usr/bin/env python3
import json, shutil, sys
args = sys.argv[1:]
open({str(data / "calls.log")!r}, "a").write(" ".join(args) + "\\n")
if args[:2] == ["run", "list"]:
    print(json.dumps(json.load(open({str(data / "runs.json")!r})).get(args[args.index("--event") + 1], [])))
elif args[:2] == ["run", "download"]:
    try:
        shutil.copyfile({str(data)!r} + "/" + args[2] + ".tar", args[args.index("-D") + 1] + "/artifact.tar")
    except FileNotFoundError:
        sys.exit("no artifact")
""")
    (bin_ / "gh").chmod(0o755)
    return data


def test_the_previous_tree_is_the_newest_deploy_run_whose_artifact_still_downloads(tmp_path, monkeypatch):
    data = stub_gh(tmp_path, {
        "workflow_run": [{"databaseId": 30, "createdAt": "2027-03-01T00:00:00Z"},
                         {"databaseId": 10, "createdAt": "2027-01-01T00:00:00Z"}],
        "workflow_dispatch": [{"databaseId": 20, "createdAt": "2027-02-01T00:00:00Z"}],
    }, {20: {"0.9/index.html": "0.9 from run 20"}, 10: {"0.9/index.html": "0.9 from run 10"}})  # run 30's expired
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}")
    assert assemble.fetch_previous(tmp_path / "previous", "o/r")
    assert (tmp_path / "previous/0.9/index.html").read_text() == "0.9 from run 20"
    calls = (data / "calls.log").read_text().splitlines()
    assert [c.split()[2] for c in calls if c.startswith("run download")] == ["30", "20"]  # newest first, until one downloads
    lists = [c for c in calls if c.startswith("run list")]
    assert {c.split("--event ")[1].split()[0] for c in lists} == {"workflow_run", "workflow_dispatch"}  # never pull_request
    assert all("--workflow docs-site.yml" in c and "--status success" in c and "-R o/r" in c for c in lists)


def test_no_downloadable_previous_tree_warns(tmp_path, monkeypatch, capsys):
    stub_gh(tmp_path, {"workflow_run": [{"databaseId": 30, "createdAt": "2027-03-01T00:00:00Z"}]}, {})
    monkeypatch.setenv("PATH", f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}")
    assert not assemble.fetch_previous(tmp_path / "previous")
    assert "no earlier deploy's tree" in capsys.readouterr().err


def test_a_release_tag_of_a_minor_versions_json_doesnt_list_fails(tmp_path, monkeypatch):
    monkeypatch.setattr(assemble, "ROOT", tagged_repo(tmp_path))
    with pytest.raises(assemble.AssembleError, match="v1.1.0: no line for its minor in versions.json"):
        assemble.assemble(tmp_path / "out", versions(tmp_path, ENTRIES), "v1.1.0", {}, True, tmp_path / "work")


def test_an_older_version_that_fails_keeps_the_last_deploys_copy_or_is_left_out(tmp_path, monkeypatch, capsys):
    """An old tag whose build fails (here: its tag is gone, as an Astro failure would) doesn't block the release."""
    monkeypatch.setattr(assemble, "ROOT", tagged_repo(tmp_path))
    entries = [*ENTRIES, {"version": "0.8", "tag": "v0.8.0"}]
    previous = tmp_path / "previous"
    (previous / "0.8").mkdir(parents=True)
    (previous / "0.8/index.html").write_text("the 0.8 published before")
    out, work = tmp_path / "out", tmp_path / "work"
    assert assemble.assemble(out, versions(tmp_path, entries), "v1.0.0", {}, True, work, previous) == ["1.0", "0.9", "0.8"]
    assert (out / "0.8/index.html").read_text() == "the 0.8 published before"
    assert "::warning::assemble: 0.8 (v0.8.0) didn't build" in capsys.readouterr().err
    assert "/0.8/" not in (out / "sitemap-index.xml").read_text()  # the kept copy has no sitemap here; a real one would
    assert assemble.assemble(out, versions(tmp_path, entries), "v1.0.0", {}, True, work) == ["1.0", "0.9"]
    assert not (out / "0.8").exists() and "left out" in capsys.readouterr().err


def test_a_tag_that_isnt_there_says_so(tmp_path, monkeypatch):
    monkeypatch.setattr(assemble, "ROOT", tagged_repo(tmp_path))
    entries = [{"version": "1.1", "tag": "v1.1.0", "latest": True}]
    with pytest.raises(assemble.AssembleError, match="git archive v1.1.0 docs"):
        assemble.assemble(tmp_path / "out", versions(tmp_path, entries), None, {}, True, tmp_path / "work")


def test_the_cli_builds_this_trees_docs_as_the_latest_version(tmp_path, capsys):
    vf = versions(tmp_path, [{"version": "1.2", "tag": "v1.2.0", "latest": True}])
    docs = tree(tmp_path)
    assert assemble.main(["--out", str(tmp_path / "out"), "--versions", str(vf), "--docs", str(docs), "--skip-build",
                          "--work", str(tmp_path / "work")]) == 0
    assert (tmp_path / "out/1.2/index.html").exists()
    assert "assemble: 1.2 (v1.2.0, strict)" in capsys.readouterr().out
