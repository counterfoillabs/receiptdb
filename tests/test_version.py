"""One version number across the core, Enterprise, the TypeScript client and the changelog."""

import json
import re
from pathlib import Path

import receiptdb

ROOT = Path(__file__).resolve().parents[1]


def test_versions_agree():
    ts = json.loads((ROOT / "clients/typescript/package.json").read_text())["version"]
    assert receiptdb.__version__ == ts
    ee_version = ROOT / "ee/receiptdb_ee/_version.py"
    if ee_version.exists():  # absent in the Community edition
        assert re.search(r'__version__ = "([^"]+)"', ee_version.read_text()).group(1) == receiptdb.__version__


def test_changelog_has_an_entry_for_this_version():
    assert f"## [{receiptdb.__version__}]" in (ROOT / "CHANGELOG.md").read_text()


def test_health_and_cli_report_the_version(capsys):
    import pytest
    from receiptdb.cli import main
    with pytest.raises(SystemExit):
        main(["--version"])
    assert capsys.readouterr().out.strip() == f"receipt {receiptdb.__version__}"


def test_users_are_told_to_run_this_version():
    """The quick-start kit's default image and the install instructions name the current release. The preview
    repository's `receiptdb-preview@v…` pins count while the release is a 0.x one: it gets no `-rc` tag (decision 61),
    so from 1.0.0-rc.1 they keep the last preview's tag and `bump-version.sh` leaves them alone."""
    v = receiptdb.__version__
    preview = r"receiptdb-preview@v|" if v.startswith("0.") else ""
    setup = ROOT / "deploy/quickstart/setup.sh"
    if setup.exists():  # absent in the Community edition
        assert f"VERSION=${{1:-{v}}}" in setup.read_text()
    for doc in ("docs/getting-started.md", "docs/ops/deploy.md", "docs/verifying-releases.md"):
        text = (ROOT / doc).read_text()
        stale = set(re.findall(r"(?:" + preview + r"receiptdb(?:-ee)?:|\"version\":\")(\d+\.\d+\.\d+(?:-rc\.\d+)?)", text)) - {v}
        assert not stale, f"{doc} names {stale}, not {v}"


# A PyPI install line that names the package's version or could: double-quoted or bare. `pip install 'receiptdb[extra]'`
# adds an extra to an install, and `… @ git+…` installs a preview's tag (scripts/bump-version.sh, "The install pin").
INSTALL = re.compile(r'pip install (--pre )?(?P<q>\\?"|&quot;|)receiptdb(?:\[[a-z,-]+\])?(==[^"&`<\s]+)?(?P=q)(?![\w\[=@-])')


def install_pins(text: str) -> list[str]:
    """Each install line's pin: "" for none, `==X`, and `--pre` for a line that asks for any pre-release."""
    return [m.group(1).strip() if m.group(1) else m.group(3) or "" for m in INSTALL.finditer(text)]


def test_the_install_lines_pin_a_candidate_and_nothing_else():
    """RC1's stranger rehearsal: `pip install --pre` took pre-releases of four dependencies too. Wherever the docs, the
    README, the site and /start tell someone to install from PyPI, a candidate is named exactly (`==1.0.0rcN`, the
    wheel's spelling) and a release carries no pin; `scripts/bump-version.sh` moves them, and this sweeps for a line it
    doesn't know."""
    v = receiptdb.__version__
    want = "==" + v.replace("-rc.", "rc") if "-rc." in v else ""
    assert install_pins('pip install "receiptdb[live]==1.0.0rc1" `pip install receiptdb` pip install --pre "receiptdb[a,b]" '
                        "pip install 'receiptdb[otel]' pip install receiptdb-ee pip install &quot;receiptdb[live]&quot; "
                        'pip install "receiptdb[live] @ git+https://x@v0.6.0"') == ["==1.0.0rc1", "", "--pre", ""]
    files = [ROOT / "README.md", *sorted((ROOT / "docs").rglob("*.md")), *sorted((ROOT / "examples").rglob("*.py")),
             *sorted((ROOT / "site/receiptdb").glob("**/index.html"))]
    found = {str(f.relative_to(ROOT)): pins for f in files if f.exists() and (pins := install_pins(f.read_text()))}
    assert "docs/getting-started.md" in found
    wrong = {f: pins for f, pins in found.items() if set(pins) != {want}}
    assert not wrong, f"install lines that should read {want or 'no pin'}: {wrong}"
    export = ROOT / "scripts/export-community.py"
    if export.exists():  # the README line the Community export adds takes its pin from the version
        assert '"receiptdb[live]{pin}\\"' in export.read_text()


def test_the_schema_version_is_the_one_the_upgrade_notes_name():
    """A release's schema number is written in the upgrade notes, which nothing else ties to the migrations folder:
    "The schema version is recorded" names it (on `main` between releases, the release's once bumped), and a release
    section that says the schema moves names the same number."""
    from receiptdb.migrate import latest_version
    n = latest_version()
    minor = ".".join(receiptdb.__version__.split(".")[:2])
    if minor.startswith("0."):  # before 1.0 the notes name the release they are written for (FZ-2: no "on `main`")
        minor = "1.0"
    upgrading = (ROOT / "docs/ops/upgrading.md").read_text()
    assert f"`schema_version` ({n} on `main`)" in upgrading or f"`schema_version` ({n} in {minor})" in upgrading
    for section in re.findall(r"^## Upgrading (?:to|from) .*?(?=^## |\Z)", upgrading, re.M | re.S):
        for moved in re.findall(r"The schema version goes to (\d+)\.", section):
            assert int(moved) <= n, f"docs/ops/upgrading.md names schema version {moved}, past the code's {n}"


BUMPED = ("receiptdb/_version.py", "ee/receiptdb_ee/_version.py", "clients/typescript/package.json",
          "clients/typescript/package-lock.json", "deploy/quickstart/setup.sh", "docs/getting-started.md",
          "docs/enterprise/README.md", "docs/ops/deploy.md", "README.md", "deploy/helm/receiptdb/Chart.yaml", "CHANGELOG.md",
          "docs/worked-example.md", "examples/every_copy/walkthrough.py", "site/receiptdb/index.html",
          "site/receiptdb/start/index.html", "docs/verifying-releases.md")
START = ("scripts/build-start.py", "scripts/editions.py", "site/receiptdb/security/index.html")  # what rebuilds /start
INSTALLS = ("docs/getting-started.md", "docs/worked-example.md", "examples/every_copy/walkthrough.py",
            "site/receiptdb/index.html", "site/receiptdb/start/index.html")


def test_bump_version_takes_a_candidate_and_replaces_its_suffix(tmp_path):
    """Decision 98 (D): `1.0.0-rc.N` everywhere, one string; a second candidate and then the release replace the
    whole of the first, `-rc.1` included."""
    import shutil
    import subprocess

    import pytest
    import os
    import sys
    if shutil.which("bash") is None or not all((ROOT / f).exists() for f in BUMPED + START + ("scripts/bump-version.sh",)):
        pytest.skip("needs bash and the files the script bumps (the preview's tree)")
    pytest.importorskip("markdown_it")  # /start is rebuilt from the guide (scripts/build-start.py)
    for f in BUMPED + START + ("scripts/bump-version.sh",):
        (tmp_path / f).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(ROOT / f, tmp_path / f)
    run = lambda v: subprocess.run(["bash", str(tmp_path / "scripts/bump-version.sh"), v], capture_output=True, text=True,  # noqa: E731
                                   env={**os.environ, "PYTHON": sys.executable})
    unpinned = {f: INSTALL.sub(lambda m: m.group(0).replace(m.group(3) or "\0", ""), (ROOT / f).read_text()) for f in INSTALLS}
    assert run("1.0.0rc1").returncode != 0  # the source string is semver; the wheel's PEP 440 spelling is setuptools'
    pins = {f: re.findall(r"receiptdb-preview@v\S+", (ROOT / f).read_text()) for f in ("docs/getting-started.md", "docs/enterprise/README.md")}
    for v in ("1.0.0-rc.1", "1.0.0-rc.2", "1.0.0"):
        r = run(v)
        assert r.returncode == 0, r.stderr
        for f, before in pins.items():  # the preview's tags: it gets no `-rc` tag (decision 61), so its pins stay
            assert re.findall(r"receiptdb-preview@v\S+", (tmp_path / f).read_text()) == before, f
        for f in BUMPED:
            text = (tmp_path / f).read_text()
            if v != "1.0.0-rc.1" and f != "CHANGELOG.md":  # the CHANGELOG keeps each candidate's section
                assert "-rc.1" not in text and "rc.1-rc" not in text, f"{f} keeps -rc.1 after bumping to {v}"
        # The install pin: a candidate's lines name it exactly, in the wheel's spelling, and the release's name none
        want = "==" + v.replace("-rc.", "rc") if "-rc." in v else ""
        assert "NOT rebuilt" not in r.stderr, r.stderr
        assert f"this release is `--version {v}`" in (tmp_path / "docs/ops/deploy.md").read_text()  # the Helm example moves
        for f in INSTALLS:
            text = (tmp_path / f).read_text()
            assert install_pins(text) and set(install_pins(text)) == {want}, (f, v, install_pins(text))
            if not want and f != "site/receiptdb/start/index.html":  # nothing else moved (the page's header holds hashes)
                expected = unpinned[f]
                if f == "site/receiptdb/index.html":  # but the home page's links at a tag and its npm line, which follow v
                    expected = re.sub(r"(counterfoillabs/receiptdb/(?:releases/tag|blob)/v)[^/\"]+", rf"\g<1>{v}",
                                      expected).replace("@receiptdb/client@next", "@receiptdb/client")
                assert text == expected, f
        guide = (tmp_path / "docs/getting-started.md").read_text()
        assert f'pip install "receiptdb[live,server,client,pdf,office]{want}"\n' in guide
        assert f"`pip install receiptdb{want}` is enough" in guide
        home = (tmp_path / "site/receiptdb/index.html").read_text()
        assert f'<span id="pip-cmd">pip install "receiptdb[live]{want}"</span>' in home
        assert f"<code>npm install @receiptdb/client{'@next' if want else ''}</code>" in home  # npm's `next` for a candidate
        tagged = set(re.findall(r"counterfoillabs/receiptdb/(?:releases/tag|blob)/(v[^/\"]+)", home))
        assert tagged <= {f"v{v}"}, tagged  # the site's links at a tag name the release's
        assert f"pip install &quot;receiptdb[live,server,client,pdf,office]{want}&quot;" in (tmp_path / "site/receiptdb/start/index.html").read_text()
        check = subprocess.run([sys.executable, str(tmp_path / "scripts/build-start.py"), "--check"], capture_output=True, text=True)
        assert check.returncode == 0, check.stdout + check.stderr  # /start is the bumped guide rendered
        assert f'__version__ = "{v}"' in (tmp_path / "receiptdb/_version.py").read_text()
        chart = (tmp_path / "deploy/helm/receiptdb/Chart.yaml").read_text()
        assert f"\nversion: {v}\n" in chart and f'appVersion: "{v}"' in chart
        changelog = (tmp_path / "CHANGELOG.md").read_text()
        assert f"## [{v}]" in changelog
        unreleased = changelog.split("\n## [Unreleased]\n", 1)[1].split("\n## [", 1)[0]
        assert "\n### Deprecated\n- Nothing is deprecated.\n" in unreleased  # the template stays (test_stability)
    from packaging.version import Version
    assert str(Version("1.0.0-rc.1")) == "1.0.0rc1"  # what the wheel is called
