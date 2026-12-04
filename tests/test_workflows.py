"""The GitHub Actions workflows install from the lock and run pinned code (M5-04 piece 2; the design
notes' sections 1, 4 and 6). No database, no network.

What it holds: no workflow resolves a package at run time (every Python install is `uv sync --frozen`, Enterprise and
the spaCy model on top with `--no-deps`, the model by hash; `npm ci` with no fallback); every setup-uv step installs the
uv the Dockerfiles copy, by checksum; every `uses:` is a commit SHA with its version (`scripts/check-actions-pinned.py`,
and its refusals on fixtures); the Community release template pins what the private workflows pin; CI's `docker` job
checks both images against the lock; the supply-chain job runs the lock and pins checks; Dependabot's configuration;
the schedules (decision 82); the `changes` job's `only` and `deps` outputs, its script run against scratch
repositories; the Community release signs its image by digest and verifies the signature with the identity the docs
give (piece 5). The Community export carries this file: there the Enterprise and template parts skip, and the schedules
read nightly. `tests/test_exports.py` checks the exported workflows' structure.
"""

import datetime
import hashlib
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml  # in dev and the supply-chain group, so these never skip (EU-2)

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github/workflows"
TEMPLATE = ROOT / "scripts/community/release.yml"  # the Community release workflow (not in the Community export)
HAS_EE = (ROOT / "ee/pyproject.toml").exists()


def all_workflows() -> list[Path]:
    return sorted(WORKFLOWS.glob("*.yml")) + ([TEMPLATE] if TEMPLATE.exists() else [])


def load(path: Path) -> dict:
    wf = yaml.safe_load(path.read_text())
    wf["on"] = wf.pop(True, wf.get("on"))  # YAML 1.1 reads the key `on` as true
    return wf


def steps(path: Path):
    for name, job in load(path)["jobs"].items():
        for step in job.get("steps", []):
            yield name, step


def code_lines(path: Path) -> list[tuple[int, str]]:
    """The lines that aren't comments, with the comment after a command cut off."""
    out = []
    for i, line in enumerate(path.read_text().splitlines(), 1):
        if not line.lstrip().startswith("#"):
            out.append((i, re.sub(r"\s+#\s.*$", "", line)))
    return out


def load_pins_check():
    spec = importlib.util.spec_from_file_location("check_actions_pinned", ROOT / "scripts/check-actions-pinned.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.parametrize("path", all_workflows(), ids=lambda p: p.name if p != TEMPLATE else "community-release.yml")
def test_no_workflow_installs_outside_the_lock(path):
    for i, line in code_lines(path):
        where = f"{path.name}:{i}: {line.strip()}"
        if re.match(r"\s*(?:echo|printf) ", line):  # the release notes' install lines, for a user: text, not a command
            continue
        if "pip install" in line:  # only something outside the lock, on top of its set, resolving nothing
            assert re.search(r"\buv pip install (?:--python \S+ )?--no-deps\b", line), where
            assert "--require-hashes" in line or re.search(r"--no-deps (?:-e )?\./ee\b", line), where
        assert not re.search(r"\bpip3? install\b", line.replace("uv pip install", "")), where
        assert "download.pytorch.org" not in line, where  # torch comes from the lock's CPU index (G-17)
        assert "spacy download" not in line, where  # it resolves the model with pip
        assert not re.search(r"\bnpm (?:install|i)\b", line), where  # npm ci only: the lock, no fallback
        assert not re.search(r"\buv (?:run|tool run) .*--with\b|\buvx\b", line), where
        if re.search(r"\buv (?:sync|export)\b", line):
            assert "--frozen" in line, where
        if "pip-audit" in line:
            assert "--disable-pip" in line and "--require-hashes" in line, where  # the lock's export, not a resolution
        if "pip-licenses" in line:  # the tools run from the job's environment, pointed at the shipped set's (EU-3)
            assert "--python " in line, where
        if "UV_PROJECT_ENVIRONMENT" in line and "uv sync" in line:
            assert "--group" not in line, where  # a scratch environment holds what it reports on and nothing else
    for _, step in steps(path):  # the model's requirement is pinned by hash in the step's environment
        for value in (step.get("env") or {}).values():
            if " @ " in str(value):
                assert re.search(r" @ https://\S+ --hash=sha256:[0-9a-f]{64}$", str(value)), value


def uv_image_version() -> str:
    return re.search(r"ghcr\.io/astral-sh/uv:(\S+)@sha256:", (ROOT / "Dockerfile").read_text()).group(1)


def test_every_setup_uv_installs_the_images_uv_by_checksum():
    bench = (ROOT / "bench/setup-server.sh").read_text()
    sha = re.search(r"x86_64\) uv_arch=x86_64 uv_sha=([0-9a-f]{64})", bench).group(1)
    assert re.search(r"UV_VERSION=(\S+)", bench).group(1) == uv_image_version()
    found = 0
    for path in all_workflows():
        for job, step in steps(path):
            if str(step.get("uses", "")).startswith("astral-sh/setup-uv@"):
                found += 1
                w = step["with"]
                assert str(w["version"]) == uv_image_version(), (path.name, job)
                assert w["checksum"] == sha, (path.name, job)  # every runner here is x86_64
                assert str(w["python-version"]) == "3.12" and w["enable-cache"] is False, (path.name, job)
    assert found >= 10, found


@pytest.mark.parametrize("path", all_workflows(), ids=lambda p: p.name if p != TEMPLATE else "community-release.yml")
def test_uv_runs_only_after_setup_uv_and_python_after_the_sync(path):
    for name, job in load(path)["jobs"].items():
        has_uv = False
        for step in job.get("steps", []):
            uses, run = str(step.get("uses", "")), str(step.get("run", ""))
            if uses.startswith("astral-sh/setup-uv@"):
                has_uv = True
                activated = step["with"].get("activate-environment") is True
            if re.search(r"(?:^|[\s;&|(])uv ", run):
                assert has_uv, (path.name, name, run[:80])
            if "uv sync" in run and "UV_PROJECT_ENVIRONMENT" not in run:  # its Python is the activated .venv's
                assert activated, (path.name, name)


def test_the_pins_check_passes_on_the_tree():
    r = subprocess.run(["python3" if shutil.which("python3") else "python", str(ROOT / "scripts/check-actions-pinned.py")],
                       cwd=ROOT, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "pinned by SHA with a version comment" in r.stdout


SHA = "3d3c42e5aac5ba805825da76410c181273ba90b1"


@pytest.mark.parametrize("line,problem", [
    (f"      - uses: actions/checkout@{SHA} # v7.0.1", None),
    (f"      - uses: actions/checkout@{SHA}  # v7.0.1, the fetch below", None),
    (f"        uses: docker/metadata-action@{SHA} # v6.2.0", None),
    (f"      - uses: github/codeql-action/init@{SHA} # v4.1.0", None),
    ("      - uses: ./.github/actions/local", None),
    ("      - uses: docker://alpine@sha256:" + "a" * 64, None),
    ("      # - uses: actions/checkout@v4   (a comment)", None),
    ("    runs-on: ubuntu-24.04", None),
    ("    runs-on: ${{ matrix.os }}", None),
    ("    runs-on: ${{ vars.RUNNER || 'ubuntu-24.04' }}", None),
    ("      - uses: actions/checkout@v4", "pinned by a tag or branch"),
    ("      - uses: pypa/gh-action-pypi-publish@release/v1", "pinned by a tag or branch"),
    ("      - uses: actions/checkout@3d3c42e", "pinned by a tag or branch"),
    (f"      - uses: actions/checkout@{SHA}", "no version comment"),
    (f"      - uses: actions/checkout@{SHA} # the checkout", "no version comment"),
    ("      - uses: docker://alpine:3.20", "by digest"),
    (f"      - {{ uses: actions/checkout@{SHA} }}", "can't read"),
    ("    runs-on: ubuntu-latest", "moves under the jobs"),
    ("    runs-on: [self-hosted, ubuntu-latest]", "moves under the jobs"),
])
def test_the_pins_check_refuses_a_moving_reference(tmp_path, line, problem):
    wf = tmp_path / "wf.yml"
    wf.write_text(f"jobs:\n  a:\n    steps:\n{line}\n")
    mod = load_pins_check()
    found, _ = mod.problems(wf)
    if problem is None:
        assert found == [], found
    else:
        assert len(found) == 1 and problem in found[0] and "wf.yml:4" in found[0], found
    assert mod.main([str(tmp_path)]) == (0 if problem is None else 1)


@pytest.mark.skipif(not TEMPLATE.exists(), reason="no scripts/community/ in this tree (the Community export)")
def test_the_community_release_pins_what_the_private_workflows_pin():
    """Dependabot updates .github/workflows/ only; the template must follow it by hand, and this says when."""
    def pins(texts):
        found = {}
        for text in texts:
            for m in re.finditer(r"uses: ([\w.-]+/[\w.-]+)@([0-9a-f]{40}) # (\S+)", text):
                found.setdefault(m.group(1), set()).add((m.group(2), m.group(3)))
        return found
    private, template = pins(p.read_text() for p in sorted(WORKFLOWS.glob("*.yml"))), pins([TEMPLATE.read_text()])
    assert template
    for action, pinned in template.items():
        assert len(pinned) == 1, (action, pinned)
        if action in private:
            assert private[action] == pinned, (action, private[action], pinned)


ISSUER = "https://token.actions.githubusercontent.com"


COMMUNITY_RELEASE_WRITES = {"image": {"packages", "id-token"}, "chart": {"packages", "id-token"},
                            "python": {"id-token"}, "npm": {"id-token"}, "release": {"contents"}}
RELEASE_WRITES = {  # each release workflow's jobs that may write, and what with (GB-21); every other job reads
    TEMPLATE: COMMUNITY_RELEASE_WRITES,
    # In the Community export the template is .github/workflows/release.yml, so that path holds the template's writes
    WORKFLOWS / "release.yml": ({"images": {"packages"}, "release": {"contents"}} if TEMPLATE.exists()
                                else COMMUNITY_RELEASE_WRITES),
}


@pytest.mark.parametrize("path", [p for p in RELEASE_WRITES if p.exists()], ids=lambda p: str(p.relative_to(ROOT)))
def test_the_release_jobs_hold_least_privilege(path):
    """GB-21: the workflow's token is read-only and each job that publishes declares what it publishes with; `verify`
    and `test`, which run the repository's code and the dev dependencies on a tag push, can push no commit, tag or
    image (`test` reads packages: the gitleaks mirror). No checkout leaves the token in .git/config for what runs after."""
    wf = load(path)
    assert wf["permissions"] == {"contents": "read"}, wf["permissions"]
    jobs = wf["jobs"]
    assert jobs["verify"]["permissions"] == {"contents": "read"}
    assert jobs["test"]["permissions"] == {"contents": "read", "packages": "read"}
    for name, job in jobs.items():
        held = job.get("permissions", wf["permissions"])
        writes = {scope for scope, level in held.items() if level == "write"}
        assert writes == RELEASE_WRITES[path].get(name, set()), (name, held)
        assert held.get("contents") in ("read", "write"), (name, held)   # the checkout (Enterprise's repository is private)
        for step in job["steps"]:
            if str(step.get("uses", "")).startswith("actions/checkout@"):
                assert step["with"]["persist-credentials"] is False, (name, step)


@pytest.mark.skipif(not TEMPLATE.exists(), reason="no scripts/community/ in this tree (the Community export)")
def test_the_community_release_signs_the_image_by_digest_and_verifies_it_before_anything_waits_on_it():
    """M5-04 piece 5 (design section 2, decision 116 (c)): the image job installs cosign pinned by SHA, signs the
    pushed index by the build's digest output (never a tag) with the job's keyless identity, then verifies with the
    exact identity and GitHub's issuer; no other job but the two publishers may mint an OIDC token; the GitHub release
    needs the image job, so a failed sign or verify publishes no release."""
    wf = load(TEMPLATE)
    jobs = wf["jobs"]
    assert "id-token" not in wf.get("permissions", {})
    minting = {name for name, job in jobs.items() if (job.get("permissions") or {}).get("id-token") == "write"}
    assert minting == {"image", "chart", "python", "npm"}, minting  # the image's and the chart's signatures; PyPI's and npm's publishing
    image = jobs["image"]
    assert image["permissions"] == {"contents": "read", "packages": "write", "id-token": "write"}
    assert image["outputs"]["digest"] == "${{ steps.build.outputs.digest }}"
    names = [s["uses"].split("@")[0] if "uses" in s else s.get("name", "") for s in image["steps"]]
    build = names.index("docker/build-push-action")
    assert image["steps"][build]["id"] == "build" and image["steps"][build]["with"]["push"] is True
    installer = names.index("sigstore/cosign-installer")
    assert installer > build
    assert re.fullmatch(r"sigstore/cosign-installer@[0-9a-f]{40}", image["steps"][installer]["uses"])
    assert re.search(r"uses: sigstore/cosign-installer@[0-9a-f]{40} # v\d+\.\d+\.\d+\n", TEMPLATE.read_text())
    sign, verify = image["steps"][installer + 1], image["steps"][installer + 2]
    assert sign["env"]["DIGEST"] == verify["env"]["DIGEST"] == "${{ steps.build.outputs.digest }}"
    assert 'cosign sign --yes --recursive "ghcr.io/$owner/receiptdb@$DIGEST"' in sign["run"]
    assert ":$V" not in sign["run"]  # never by tag
    run = verify["run"]
    assert f"issuer={ISSUER}" in run
    assert 'identity="https://github.com/$GITHUB_REPOSITORY/.github/workflows/release.yml@$GITHUB_REF"' in run
    assert run.count("cosign verify ") == 3 and run.count('--certificate-oidc-issuer "$issuer"') == 3
    assert run.count('--certificate-identity "$identity"') == 2 and "--certificate-identity-regexp" in run
    assert image["steps"][installer + 3:] == []  # the verify is the job's last step
    assert "continue-on-error" not in str(image)
    for name in ("python", "npm", "release"):  # nothing irreversible is published after a failed sign or verify
        assert "image" in jobs[name]["needs"], name
    assert "if" not in jobs["release"]  # an `if: always()` would run it past a failed image job
    assert jobs["release"]["permissions"] == {"contents": "write"}  # the release only; not the workflow's packages: write


@pytest.mark.skipif(not TEMPLATE.exists(), reason="no scripts/community/ in this tree (the Community export)")
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("ref,version,ok", [
    ("refs/tags/v1.0.0", "1.0.0", True),
    ("refs/tags/v1.0.0-rc.1", "1.0.0-rc.1", True),
    ("refs/heads/main", "1.0.0", False),  # a signature must carry a tag's identity
])
def test_the_sign_and_verify_steps_run_what_the_docs_say(tmp_path, ref, version, ok):
    """The two steps run under bash against a stand-in `cosign` that records its arguments: the signature by the index
    digest, a missing digest refused before cosign runs, a run off a tag refused, then three verifies whose identity,
    issuer and regexp are the ones docs/verifying-releases.md gives; the regexp matches this tag's identity and refuses
    another repository's, another workflow's, a branch's and another major's."""
    image = load(TEMPLATE)["jobs"]["image"]["steps"]
    sign, verify = (next(s for s in image if s.get("name", "").startswith(p)) for p in ("Sign the image", "Verify the signature"))
    bindir = tmp_path / "bin"
    bindir.mkdir()
    log = tmp_path / "cosign.log"
    (bindir / "cosign").write_text(f'#!/bin/bash\nprintf "%s\\037" "$@" >> "{log}"\necho >> "{log}"\n')
    (bindir / "cosign").chmod(0o755)
    digest = "sha256:" + "ab" * 32
    env = {**os.environ, "PATH": f"{bindir}:{os.environ['PATH']}", "GITHUB_REPOSITORY": "counterfoillabs/receiptdb",
           "GITHUB_REPOSITORY_OWNER": "CounterfoilLabs", "GITHUB_REF": ref, "DIGEST": digest, "V": version}

    def run(step, **extra):
        return subprocess.run(["bash", "-eo", "pipefail", "-c", step["run"]], env={**env, **extra}, capture_output=True,
                              text=True, timeout=60)

    r = run(sign, DIGEST="")
    assert r.returncode == 1 and "no image digest" in r.stdout and not log.exists()
    assert run(sign).returncode == 0
    r = run(verify)
    assert (r.returncode == 0) == ok, r.stdout + r.stderr
    calls = [line.split("\037")[:-1] for line in log.read_text().splitlines()]
    assert calls[0] == ["sign", "--yes", "--recursive", f"ghcr.io/counterfoillabs/receiptdb@{digest}"]
    if not ok:
        assert len(calls) == 1 and "not a tag" in r.stdout
        return
    identity = f"https://github.com/counterfoillabs/receiptdb/.github/workflows/release.yml@{ref}"
    assert calls[1] == ["verify", f"ghcr.io/counterfoillabs/receiptdb@{digest}", "--certificate-identity", identity,
                        "--certificate-oidc-issuer", ISSUER]
    assert calls[2] == ["verify", f"ghcr.io/counterfoillabs/receiptdb:{version}", "--certificate-identity", identity,
                        "--certificate-oidc-issuer", ISSUER]
    assert len(calls) == 4 and calls[3][:5] == ["verify", f"ghcr.io/counterfoillabs/receiptdb:{version}",
                                                "--certificate-oidc-issuer", ISSUER, "--certificate-identity-regexp"]
    pattern = calls[3][5]
    assert pattern == r"^https://github\.com/counterfoillabs/receiptdb/\.github/workflows/release\.yml@refs/tags/v1\."
    assert re.match(pattern, identity)
    for other in ("https://github.com/counterfoillabs/receiptdb-fork/.github/workflows/release.yml@refs/tags/v1.0.0",
                  "https://github.com/counterfoillabs/receiptdb/.github/workflows/ci.yml@refs/tags/v1.0.0",
                  "https://github.com/counterfoillabs/receiptdb/.github/workflows/release.yml@refs/heads/v1.0",
                  "https://github.com/counterfoillabs/receiptdb/.github/workflows/release.yml@refs/tags/v2.0.0",
                  "https://githubXcom/counterfoillabs/receiptdb/.github/workflows/release.yml@refs/tags/v1.0.0"):
        assert not re.match(pattern, other), other
    page = (ROOT / "docs/verifying-releases.md").read_text()  # its examples name the current version (bump-version.sh)
    assert (f"--certificate-identity https://github.com/counterfoillabs/receiptdb/.github/workflows/release.yml@refs/tags/v{current_version()} \\"
            in page)
    assert f"--certificate-oidc-issuer {ISSUER}" in page
    assert f"--certificate-identity-regexp '{pattern}'" in page


@pytest.mark.skipif(not TEMPLATE.exists(), reason="no scripts/community/ in this tree (the Community export)")
@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_a_failed_verify_stops_the_step_at_once(tmp_path):
    """A stand-in `cosign` that refuses every verify: the step fails, at the first verify, with no second call."""
    (verify,) = [s for s in load(TEMPLATE)["jobs"]["image"]["steps"] if s.get("name", "").startswith("Verify the signature")]
    bindir = tmp_path / "bin"
    bindir.mkdir()
    log = tmp_path / "cosign.log"
    (bindir / "cosign").write_text(f'#!/bin/bash\necho "$1" >> "{log}"\n[ "$1" != verify ]\n')
    (bindir / "cosign").chmod(0o755)
    env = {**os.environ, "PATH": f"{bindir}:{os.environ['PATH']}", "GITHUB_REPOSITORY": "counterfoillabs/receiptdb",
           "GITHUB_REPOSITORY_OWNER": "counterfoillabs", "GITHUB_REF": "refs/tags/v1.0.0",
           "DIGEST": "sha256:" + "ab" * 32, "V": "1.0.0"}
    r = subprocess.run(["bash", "-eo", "pipefail", "-c", verify["run"]], env=env, capture_output=True, text=True,
                       timeout=60)
    assert r.returncode != 0
    assert log.read_text().splitlines() == ["verify"]


def current_version() -> str:
    """The release version, read from its file rather than imported from the package."""
    return re.search(r'__version__ = "([^"]+)"', (ROOT / "receiptdb/_version.py").read_text()).group(1)


def test_the_verifying_page_names_the_release_workflow_and_githubs_issuer():
    """Runs in the Community export too (no template needed): the identity users check is the release workflow's,
    issued by GitHub Actions' OIDC provider."""
    page = (ROOT / "docs/verifying-releases.md").read_text()
    assert "--certificate-identity https://github.com/counterfoillabs/receiptdb/.github/workflows/release.yml@refs/tags/v" in page
    assert "--certificate-oidc-issuer https://token.actions.githubusercontent.com" in page


def ci() -> dict:
    return load(WORKFLOWS / "ci.yml")


def test_the_docker_job_checks_each_image_against_the_lock():
    runs = [str(s.get("run", "")) for s in ci()["jobs"]["docker"]["steps"]]
    images = [("receiptdb", "docker build -t receiptdb .", "python scripts/check-image-lock.py receiptdb")]
    if HAS_EE:
        images.append(("receiptdb-ee", "docker build -f ee/Dockerfile -t receiptdb-ee .",
                       "python scripts/check-image-lock.py receiptdb-ee --dockerfile ee/Dockerfile"))
    for image, build, check in images:
        assert build in runs and check in runs, image
        assert runs.index(build) < runs.index(check), image
    assert not any("receiptdb-ee" in r for r in runs) or HAS_EE
    assert "uv sync --frozen --only-group image-lock" in runs  # what the script imports, from the lock


def test_the_supply_chain_job_checks_the_lock_and_the_pins():
    wf = load(WORKFLOWS / "security.yml")
    assert "pull_request" in wf["on"] and wf["permissions"] == {"contents": "read"}
    runs = [str(s.get("run", "")) for s in wf["jobs"]["supply-chain"]["steps"]]
    assert any(r.startswith("uv lock --check") for r in runs)
    assert any("scripts/check-actions-pinned.py" in r for r in runs)
    # the tests that read the Dockerfiles, which ci.yml's Python legs skip on a Dockerfile-only pull request (EU-2)
    assert ("uv sync --frozen --only-group supply-chain && python -m pytest -q --noconftest tests/test_workflows.py "
            "tests/test_lockfile.py tests/test_security_ignores.py") in runs  # and the accepted findings' review (M5-04 piece 3)
    # the job runs when one of its inputs changes, not on every push (EU-1: about 900 minutes a month otherwise)
    push, pr = wf["on"]["push"]["paths"], wf["on"]["pull_request"]["paths"]
    assert push == pr and wf["on"]["push"]["branches"] == ["main"]
    assert {"**/pyproject.toml", "uv.lock", "**/Dockerfile*", ".github/**", "scripts/community/**",
            "scripts/check-actions-pinned.py", "bench/setup-server.sh", "tests/test_workflows.py",
            "tests/test_lockfile.py"} <= set(push)
    for read in ("scripts/check-image-lock.py", "Makefile"):  # what the two test modules read beside the above
        assert read in push and read in (ROOT / "tests/test_lockfile.py").read_text(), read


@pytest.mark.skipif(not (ROOT / ".github/dependabot.yml").exists(), reason="the exports remove dependabot.yml")
def test_dependabot_updates_four_ecosystems_monthly_grouped():
    cfg = yaml.safe_load((ROOT / ".github/dependabot.yml").read_text())
    # the docs site's npm entry is weekly (M6-04): Starlight and its plugins are 0.x and move together
    (site,) = [u for u in cfg["updates"] if u.get("directory") == "/docs-site"]
    assert site["package-ecosystem"] == "npm" and site["schedule"] == {"interval": "weekly"}
    assert list(site["groups"].values()) == [{"applies-to": "version-updates", "update-types": ["minor", "patch"]}]
    updates = {u["package-ecosystem"]: u for u in cfg["updates"] if u is not site}
    assert set(updates) == {"uv", "github-actions", "docker", "npm"}
    assert updates["docker"]["directories"] == ["/", "/ee"] and updates["npm"]["directory"] == "/clients/typescript"
    for eco, u in updates.items():
        assert u["schedule"] == {"interval": "monthly"}, eco
        (group,) = u["groups"].values()  # minor and patch together, each major on its own
        assert group == {"applies-to": "version-updates", "update-types": ["minor", "patch"]}, eco
    # a new Python in the images is a decision, not a monthly update
    assert updates["docker"]["ignore"] == [{"dependency-name": "python",
                                            "update-types": ["version-update:semver-major", "version-update:semver-minor"]}]
    # decision 98 (E): a Dockerfile is shipped code to the `changelog` job, so the docker updates carry its label; the
    # others touch nothing it counts (test_a_pull_request_that_changes_shipped_code_adds_a_changelog_line)
    assert updates["docker"]["labels"] == ["dependencies", "no-changelog"]
    assert all("labels" not in u for eco, u in updates.items() if eco != "docker")


def crons(name: str) -> list[str]:
    return [s["cron"] for s in load(WORKFLOWS / name)["on"].get("schedule", [])]


def test_the_schedules():
    """Nightly here (decision 117, on Ubicloud's runners) and in the Community export (decision 82): ci.yml's,
    properties-nightly.yml's, fault-histories-nightly.yml's and ha-nightly.yml's."""
    for name in ("ci.yml", "properties-nightly.yml", "fault-histories-nightly.yml", "ha-nightly.yml"):
        (cron,) = crons(name)
        assert cron.endswith(" * * *"), (name, cron)
    assert crons("bench-smoke.yml") == ["17 3 * * *"]
    # the weekly scan (M5-04 piece 3) runs in the public repository only: its job guards on the repository's name
    assert crons("security.yml") == ["17 5 * * 3"]


@pytest.mark.parametrize("path", all_workflows(), ids=lambda p: p.name if p != TEMPLATE else "community-release.yml")
def test_every_needs_names_a_job_of_its_workflow(path):
    jobs = load(path)["jobs"]
    for name, job in jobs.items():
        needs = job.get("needs", [])
        for n in [needs] if isinstance(needs, str) else needs:
            assert n in jobs, (path.name, name, n)
        # this repository's runner is a variable (Ubicloud's here, GitHub's when unset, decision 117); the Community
        # export and template name GitHub's plainly
        assert job.get("runs-on") in ("ubuntu-24.04", "${{ vars.RUNNER || 'ubuntu-24.04' }}"), (path.name, name)


def test_the_jobs_a_one_ecosystem_pull_request_runs():
    """The code jobs run when the push has code (`code`), is not a merge a green branch run tested (`tested`, M5-28) and
    is not docs-only (`docs_only`: `reference` runs instead); the ecosystem rule (#76) rides on top."""
    jobs = ci()["jobs"]
    code = ("needs.changes.outputs.code == 'true' && needs.changes.outputs.tested == '' "
            "&& needs.changes.outputs.docs_only != 'true'")
    expect = {"semantic-kernel": "only == ''", "python": "only == ''", "fault-histories": "only == ''",
              "typescript": "only != 'docker'",
              "docker": "only != 'npm'", "quickstart-kit": "only != 'npm'",
              # M6-06: here a pull request runs it when its diff touches a cluster install's inputs; every code run in
              # the Community repository, whose minutes are free
              "kind": "only != 'npm'" + ("" if community_copy() else " && needs.changes.outputs.deploy == 'true'")}
    for name, rule in expect.items():
        if name in jobs:
            assert jobs[name]["if"] == f"{code} && needs.changes.outputs.{rule}", name
    assert set(jobs) - set(expect) == {"changes", "reference", "coverage", "changelog"}
    assert jobs["coverage"]["needs"] == "python" and "if" not in jobs["coverage"]  # runs when every leg passed


def changes_script() -> str:
    (step,) = [s for s in ci()["jobs"]["changes"]["steps"] if s.get("id") == "c"]
    return step["run"]


def gh_reporting(tmp_path: Path, prior: str) -> str:
    """A PATH whose `gh` reports the earlier push's CI run as `prior` ("status conclusion"; G-40)."""
    bin_ = tmp_path / "bin"
    bin_.mkdir(exist_ok=True)
    (bin_ / "gh").write_text(f"#!/bin/sh\necho '{prior}'\n")
    (bin_ / "gh").chmod(0o755)
    return f"{bin_}:{os.environ['PATH']}"


# A scratch repository's identity: a CI runner has none configured, and a commit or merge without one fails
GIT_IDENTITY = {"GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com", "GIT_COMMITTER_NAME": "t",
                "GIT_COMMITTER_EMAIL": "t@example.com"}


def git(repo: Path, *args: str) -> str:
    env = {**os.environ, **GIT_IDENTITY}
    return subprocess.run(["git", "-c", "init.defaultBranch=main", "-c", "commit.gpgsign=false", *args], cwd=repo, env=env,
                          capture_output=True, text=True, check=True).stdout.strip()


@pytest.mark.skipif(shutil.which("git") is None or shutil.which("bash") is None, reason="needs git and bash")
@pytest.mark.parametrize("event,action,files,expected", [
    ("pull_request", "opened", ["Dockerfile", "ee/Dockerfile"], {"code": "true", "only": "docker", "deps": "true"}),
    ("pull_request", "opened", ["clients/typescript/package.json", "clients/typescript/package-lock.json"],
     {"code": "true", "only": "npm", "deps": "false"}),
    ("pull_request", "opened", ["uv.lock"], {"code": "true", "only": "", "deps": "true"}),
    ("pull_request", "opened", ["pyproject.toml", "uv.lock"], {"code": "true", "only": "", "deps": "true"}),
    ("pull_request", "opened", ["receiptdb/x.py"], {"code": "true", "only": "", "deps": "false"}),
    ("pull_request", "opened", ["Dockerfile", "README.md"], {"code": "true", "only": "", "deps": "true"}),
    ("pull_request", "opened", ["clients/typescript/src/x.ts"], {"code": "true", "only": "", "deps": "false"}),
    ("pull_request", "synchronize", ["internal/HANDOFF.md"], {"code": "false", "only": "", "deps": "false"}),
    ("pull_request", "synchronize", ["README.md"], {"code": "false", "only": "", "deps": "false"}),
    ("push", "", ["Dockerfile"], {"code": "true", "only": "", "deps": "true"}),
    ("schedule", "", [], {"code": "true", "only": "", "deps": "true"}),
])
def test_the_changes_job_says_what_a_pull_request_touches(tmp_path, event, action, files, expected):
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    for f in ("Dockerfile", "ee/Dockerfile", "README.md", "uv.lock", "pyproject.toml", "receiptdb/x.py",
              "clients/typescript/package.json", "clients/typescript/package-lock.json", "clients/typescript/src/x.ts",
              "internal/HANDOFF.md"):
        (repo / f).parent.mkdir(parents=True, exist_ok=True)
        (repo / f).write_text("base\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "base")
    base = git(repo, "rev-parse", "HEAD")
    git(repo, "commit", "-q", "--allow-empty", "-m", "earlier push on the branch")
    before = git(repo, "rev-parse", "HEAD")
    for f in files:
        (repo / f).write_text("changed\n")
    if files:
        git(repo, "commit", "-qam", "change")
    head = git(repo, "rev-parse", "HEAD")
    out = tmp_path / "out"
    env = {**os.environ, "EVENT": event, "ACTION": action, "BEFORE": before if action == "synchronize" else "",
           "BASE": base if event == "pull_request" else "", "SHA": head, "GITHUB_OUTPUT": str(out),
           "PATH": gh_reporting(tmp_path, "completed success"), "GITHUB_REPOSITORY": "o/r"}
    r = subprocess.run(["bash", "-eo", "pipefail", "-c", changes_script()], cwd=repo, env=env, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    got = dict(line.split("=", 1) for line in out.read_text().splitlines())
    if files and "internal/" in files[0] and "internal/" not in changes_script():  # the Community export's copy ignores the README only
        expected = {**expected, "code": "true"}
    assert {k: got[k] for k in expected} == expected  # the new outputs have their own tests below


def test_the_scans_run_where_the_design_puts_them(tmp_path):
    """M5-04 piece 3: gitleaks over every pull request's commits in `secrets.yml` (M5-28: on every pull request, no paths
    filter, once: not in ci.yml's changes job nor docs-parity.yml), Trivy over both images when a dependency changed,
    pip-audit and Trivy over the lock's runtime set in the supply-chain job, and the weekly job only in the public
    repository."""
    ci = load(WORKFLOWS / "ci.yml")["jobs"]
    assert not any("scan-secrets.sh" in str(s.get("run", "")) for s in ci["changes"]["steps"])  # scanned once, in secrets.yml
    if (WORKFLOWS / "docs-parity.yml").exists():
        assert not any("scan-secrets.sh" in str(s.get("run", "")) for s in load(WORKFLOWS / "docs-parity.yml")["jobs"]["parity"]["steps"])
    secrets = load(WORKFLOWS / "secrets.yml")
    # and a push to main (a merge train lands without a pull request) and by hand: a branch run outside a PR (FY-6)
    assert set(secrets["on"]) == {"pull_request", "push", "workflow_dispatch"}
    assert secrets["on"]["push"] == {"branches": ["main"]}  # no paths filter
    assert secrets["on"]["pull_request"] in (None, {}) and secrets["on"]["workflow_dispatch"] in (None, {})
    (job,) = secrets["jobs"].values()
    assert job["steps"][0]["with"]["fetch-depth"] == 0
    (scan,) = [s for s in job["steps"] if "scan-secrets.sh" in str(s.get("run", ""))]
    # logged in to ghcr.io first, for the gitleaks mirror (packages: read); a failed login warns, Docker Hub's by digest
    lines = scan["run"].splitlines()
    assert lines[0] == ('echo "$GH_TOKEN" | docker login ghcr.io -u "${{ github.actor }}" --password-stdin'
                        ' || echo "::warning::ghcr.io login failed: gitleaks from Docker Hub by digest"')
    assert lines[-1] == 'scripts/scan-secrets.sh "$RANGE"'
    assert scan["env"] == {"EVENT": "${{ github.event_name }}", "BASE": "${{ github.event.pull_request.base.sha }}",
                           "BEFORE": "${{ github.event.before }}",
                           "SHA": "${{ github.event.pull_request.head.sha || github.sha }}", "GH_TOKEN": "${{ github.token }}"}
    # the range each event scans, from the step's own lines run in a repository (FY-6)
    if shutil.which("git") and shutil.which("bash"):
        repo = tmp_path / "repo"
        repo.mkdir()
        git = lambda *a: subprocess.run(["git", "-C", str(repo), *a], capture_output=True, text=True, check=True).stdout.strip()  # noqa: E731
        git("init", "-q", "-b", "main")
        for n in range(3):
            git("-c", "user.name=t", "-c", "user.email=t@example.com", "commit", "-q", "--allow-empty", "-m", str(n))
        first, second, third = git("rev-list", "--reverse", "HEAD").splitlines()
        git("update-ref", "refs/remotes/origin/main", second)
        script = "\n".join(lines[1:-1]) + '\necho "$RANGE"'

        def scanned(**env) -> str:
            return subprocess.run(["bash", "-c", script], cwd=repo, capture_output=True, text=True, check=True,
                                  env={**os.environ, "BASE": "", "BEFORE": "", **env}).stdout.split()[-1]
        assert scanned(EVENT="pull_request", BASE=first, SHA=third) == f"{first}..{third}"
        assert scanned(EVENT="push", BEFORE=first, SHA=third) == f"{first}..{third}"
        assert scanned(EVENT="push", BEFORE="0" * 40, SHA=third) == third  # a new branch: all it reaches
        assert scanned(EVENT="push", BEFORE="f" * 40, SHA=third) == third  # a force push's `before`, gone
        assert scanned(EVENT="workflow_dispatch", SHA=third) == f"{second}..{third}"
    assert secrets["permissions"] == {"contents": "read", "packages": "read"}
    # each release's suite runs gitleaks (test_secret_scan.py, both exports keep it; the export tests here): logged in to
    # ghcr.io before it, the mirror's gitleaks, with the same warning and Docker Hub's by digest when the login fails
    releases = [p for p in (WORKFLOWS / "release.yml", TEMPLATE) if p.exists()]
    assert releases
    for path in releases:
        rel = load(path)
        steps = rel["jobs"]["test"]["steps"]
        login = next(i for i, st in enumerate(steps) if "docker login ghcr.io" in str(st.get("run", "")))
        tests = next(i for i, st in enumerate(steps) if "pytest" in str(st.get("run", "")))
        assert login < tests and steps[login]["run"].strip() == scan["run"].splitlines()[0], path
        assert steps[login]["env"] == {"GH_TOKEN": "${{ github.token }}"}, path
        assert rel["jobs"]["test"]["permissions"]["packages"] == "read", path   # the pull only (GB-21)
    trivy = [str(s["run"]) for s in ci["docker"]["steps"] if "scan-trivy.sh image" in str(s.get("run", ""))]
    images = {r.rsplit(" ", 1)[1] for r in trivy}
    assert images == ({"receiptdb", "receiptdb-ee"} if HAS_EE else {"receiptdb"})  # the export removes Enterprise's
    assert all(r.startswith('[ "${{ needs.changes.outputs.deps }}" != true ] || ') for r in trivy)  # only when deps changed
    sec = load(WORKFLOWS / "security.yml")
    runs = [str(s.get("run", "")) for s in sec["jobs"]["supply-chain"]["steps"]]
    assert "python scripts/audit-deps.py" in runs and "scripts/scan-trivy.sh fs-runtime" in runs
    assert any("tests/test_security_ignores.py" in r for r in runs)
    assert sec["jobs"]["supply-chain"]["if"] == "github.event_name != 'schedule'"
    weekly = sec["jobs"]["weekly"]
    assert weekly["if"] == "github.event_name == 'schedule' && github.repository == 'counterfoillabs/receiptdb'"
    assert any("gh issue create" in str(s.get("run", "")) for s in weekly["steps"])
    # the released image by its release's version, which the release workflow writes (no `latest`, EZ-1), and the issue
    # names each step's outcome rather than asserting a finding
    image = next(s for s in weekly["steps"] if s.get("id") == "image")
    assert "gh release list" in image["run"] and ":latest" not in image["run"] and "${tag#v}" in image["run"]
    issue = next(s for s in weekly["steps"] if "gh issue create" in str(s.get("run", "")))
    assert all(f"steps.{i}.outcome" in issue["env"]["OUTCOMES"] for i in ("audit", "lock", "image"))


def test_the_scanners_are_pinned_by_digest():
    """The gitleaks, Trivy and Semgrep images are pinned like the actions: an image digest, its version beside it.
    gitleaks is pinned once, in .github/service-images.txt (a tool, mirrored to ghcr.io): its scripts name no digest of
    their own and take the reference from `scripts/ci_services.py image`."""
    for script in ("scripts/scan-trivy.sh", "scripts/scan-semgrep.py"):
        images = re.findall(r"(?:aquasec/trivy|semgrep/semgrep(?=[@:]))[^\s\"']*", (ROOT / script).read_text())
        assert images, script
        for image in images:
            assert re.fullmatch(r"[a-z/]+@sha256:[0-9a-f]{64}", image), (script, image)
    cs = load_ci_services()
    assert cs.TOOLS == [f"{cs.GITLEAKS}:v8.30.1"] and cs.GITLEAKS == "zricethezav/gitleaks" and cs.TOOLS[0] in dict(cs.entries())
    for script, call in (("scripts/scan-secrets.sh", "$(python3 scripts/ci_services.py image zricethezav/gitleaks)"),
                         ("scripts/export_checks.py", "ci_services.image(ci_services.GITLEAKS, ")):
        path = ROOT / script
        if not path.exists():  # the exports leave export_checks.py out
            continue
        text = path.read_text()
        assert call in text and not re.search(r"gitleaks[^\s\"']*@sha256", text), script


@pytest.mark.skipif(shutil.which("bash") is None, reason="bash")
@pytest.mark.parametrize("gh,code,pulled", [
    ("echo ''", 0, None),  # no release yet: a notice (EZ-5)
    ("echo 'HTTP 401: Bad credentials' >&2; exit 1", 1, None),  # a gh failure fails the step (EZ-7)
    ("echo 'dial tcp: connection refused' >&2; exit 1", 1, None),
    ("echo v1.0.0", 0, "ghcr.io/counterfoillabs/receiptdb:1.0.0"),  # the release's version, without its v (EZ-1)
])
def test_the_weekly_image_step_by_what_gh_answers(tmp_path, gh, code, pulled):
    """The weekly job's image step run as the runner runs it (`bash -e`), with gh, docker and the scan stubbed."""
    image = next(s for s in load(WORKFLOWS / "security.yml")["jobs"]["weekly"]["steps"] if s.get("id") == "image")
    bin_ = tmp_path / "bin"
    (tmp_path / "scripts").mkdir()
    bin_.mkdir()
    for path, body in ((bin_ / "gh", gh), (bin_ / "docker", 'echo "$@" >> "$LOG"'),
                       (tmp_path / "scripts/scan-trivy.sh", 'echo scan "$@" >> "$LOG"')):
        path.write_text(f"#!/bin/sh\n{body}\n")
        path.chmod(0o755)
    log = tmp_path / "log"
    run = subprocess.run(["bash", "-e", "-c", image["run"]], cwd=tmp_path, capture_output=True, text=True,
                         env={**os.environ, "PATH": f"{bin_}:{os.environ['PATH']}", "LOG": str(log)})
    assert run.returncode == code, run.stdout + run.stderr
    done = log.read_text() if log.exists() else ""
    if pulled:
        assert f"pull -q {pulled}" in done and f"scan image {pulled}" in done
    else:
        assert done == ""
    assert ("no release yet" in run.stdout) == (gh == "echo ''")


def test_no_workflow_repeats_a_key():
    """GitHub refuses a workflow with a repeated mapping key ("a workflow file issue": nothing runs) where PyYAML keeps
    the last; a clean textual merge of two edits to one `on:` block made docs-parity.yml so, unnoticed for four hours
    (2026-10-30)."""
    class Strict(yaml.SafeLoader):
        pass

    def mapping(loader, node, deep=False):
        keys = [loader.construct_object(k, deep=deep) for k, _ in node.value]
        twice = sorted({str(k) for k in keys if keys.count(k) > 1})
        assert not twice, f"{node.start_mark.name}:{node.start_mark.line + 1}: {twice} repeated"
        return yaml.SafeLoader.construct_mapping(loader, node, deep)
    Strict.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, mapping)
    files = sorted(WORKFLOWS.glob("*.yml")) + sorted((ROOT / "scripts/community").glob("*.yml"))
    for f in files + [ROOT / ".github/dependabot.yml"]:
        if f.exists():
            yaml.load(f.read_text(), Strict)



@pytest.mark.skipif(shutil.which("git") is None or shutil.which("bash") is None, reason="needs git and bash")
@pytest.mark.parametrize("prior,code", [
    ("completed success", "false"), ("in_progress ", "false"), ("queued ", "false"),
    ("completed cancelled", "true"), ("completed failure", "true"), ("", "true"),
])
def test_an_internal_only_push_skips_the_tests_only_after_a_run_that_passed(tmp_path, prior, code):
    """G-40: a push touching only `internal/` skips the tests only when the push before it has a CI run that passed or
    is still going; #99's merge with `main` was cancelled, and the next push showed green with nothing tested."""
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    (repo / "a.py").write_text("x = 1\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "code")
    before = git(repo, "rev-parse", "HEAD")
    (repo / "internal").mkdir()
    (repo / "internal" / "n.md").write_text("note\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "notes")
    out = tmp_path / "out"
    env = {**os.environ, "PATH": gh_reporting(tmp_path, prior), "EVENT": "pull_request", "ACTION": "synchronize",
           "BEFORE": before, "BASE": before, "SHA": git(repo, "rev-parse", "HEAD"), "GITHUB_OUTPUT": str(out),
           "GITHUB_REPOSITORY": "o/r"}
    r = subprocess.run(["bash", "-eo", "pipefail", "-c", changes_script()], cwd=repo, env=env, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    expected = code if "internal/" in changes_script() else "true"  # the Community export's copy ignores the README only
    assert dict(line.split("=", 1) for line in out.read_text().splitlines())["code"] == expected


# ---------------------------------------------------------------------------------------------- M5-28: CI's cost
# Each rule of option 3 (decision 85), the `changes` step's own script run against scratch repositories with a stand-in
# `gh` that answers from fixture files through the real jq (so the step's jq filters are executed, not read).

GH_STANDIN = """#!/bin/sh
# gh run list --commit SHA [--workflow W] ... -q EXPR   |   gh run view ID ... -q EXPR  : fixtures in $GHFIX, filtered
# by the real jq; a listed run without a workflowName is CI's (`--workflow CI` or `ci.yml`)
sub=$2; id=$3; c=""; q=""; w=""
while [ $# -gt 0 ]; do case "$1" in --commit) c=$2;; --workflow) w=$2;; -q) q=$2;; esac; shift; done
if [ "$sub" = list ]; then f="$GHFIX/list-$c.json"; else f="$GHFIX/view-$id.json"; fi
[ -f "$f" ] || f="$GHFIX/empty.json"
if [ "$sub" = list ]; then
  jq --arg w "$w" 'map(.workflowName //= "CI") | if $w == "" then . else map(select(.workflowName == (if $w == "ci.yml" then "CI" else $w end))) end' "$f" | jq -r "$q"
else jq -r "$q" "$f"; fi
"""
PY17 = "python (pgvector/pgvector:pg17, session pooling)"
BASE_FILES = ["receiptdb/x.py", "receiptdb/y.py", "receiptdb/migrate.py", "receiptdb/migrations/001.sql",
              "ee/receiptdb_ee/migrations/001.sql", "docs/a.md", "CHANGELOG.md", "README.md", "internal/n.md",
              # the merge gate asks for these three by name only where main has them (the Community export has one)
              ".github/workflows/site.yml", ".github/workflows/security.yml", ".github/workflows/docs-parity.yml"]
READERS = ("Secrets", "Semgrep", "Site", "Security", "Roadmap parity")


def read_green(*names: str) -> list[dict]:
    """Green runs of the workflows the merge gate asks for by name (all five unless named)."""
    return [{"workflowName": w, "databaseId": 900 + i, "status": "completed", "conclusion": "success"}
            for i, w in enumerate(names or READERS)]
needs_tools = pytest.mark.skipif(not all(shutil.which(t) for t in ("git", "bash", "jq")), reason="needs git, bash and jq")


def scratch(tmp_path: Path) -> Path:
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    for f in BASE_FILES:
        (repo / f).parent.mkdir(parents=True, exist_ok=True)
        (repo / f).write_text("base\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "base")
    return repo


def commit(repo: Path, *files: str) -> str:
    head = git(repo, "rev-parse", "HEAD")  # once: per file it was 3,000 subprocesses in the long-list test (203 s)
    for f in files:
        (repo / f).parent.mkdir(parents=True, exist_ok=True)
        (repo / f).write_text(f"changed {head}\n")
    git(repo, "add", "-A")
    # one argument past Linux's 128 KiB MAX_ARG_STRLEN fails the exec (CI, #106's first run): name a long list by count
    git(repo, "commit", "-qm", "change " + (" ".join(files) if len(files) <= 20 else f"{len(files)} files"))
    return git(repo, "rev-parse", "HEAD")


def fixtures(tmp_path: Path, lists: dict | None = None, views: dict | None = None) -> dict:
    """The stand-in gh and its fixture directory: `lists` maps a commit to its runs (newest first), `views` a run id to
    its status and jobs. Returns the environment entries that put it first on PATH."""
    d = tmp_path / "ghfix"
    (d / "bin").mkdir(parents=True, exist_ok=True)
    (d / "empty.json").write_text("[]")
    (d / "bin" / "gh").write_text(GH_STANDIN)
    (d / "bin" / "gh").chmod(0o755)
    for sha, runs in (lists or {}).items():
        (d / f"list-{sha}.json").write_text(json.dumps(runs))
    for rid, view in (views or {}).items():
        (d / f"view-{rid}.json").write_text(json.dumps(view))
    return {"PATH": f"{d / 'bin'}:{os.environ['PATH']}", "GHFIX": str(d)}


def green(*, status="completed", python="success", other="success") -> dict:
    return {"status": status, "jobs": [{"name": "changes", "conclusion": "success"}, {"name": PY17, "conclusion": python},
                                       {"name": "docker", "conclusion": other}]}


def run_changes(repo: Path, tmp_path: Path, gh: dict, **env) -> dict:
    out = tmp_path / "out"
    out.unlink(missing_ok=True)
    full = {**os.environ, "EVENT": "", "ACTION": "", "BEFORE": "", "BASE": "", "LABELS": "", "GITHUB_OUTPUT": str(out),
            "GITHUB_REPOSITORY": "o/r", **gh, **env}
    r = subprocess.run(["bash", "-eo", "pipefail", "-c", changes_script()], cwd=repo, env=full, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, r.stderr
    got = dict(line.split("=", 1) for line in out.read_text().splitlines())
    got["log"] = r.stdout
    return got


def community_copy() -> bool:
    return "internal/" not in changes_script()  # the export's copy ignores the README alone and has no Enterprise paths


@needs_tools
@pytest.mark.parametrize("files,prior,docs_only,code", [
    (["docs/a.md"], "success", "true", "true"),
    (["CHANGELOG.md", "docs/a.md", "internal/n.md"], "success", "true", "true"),
    (["docs/a.md"], "in_progress", "true", "true"),
    (["docs/a.md"], "cancelled", "false", "true"),  # G-40 for the new skip: the push before tested nothing
    (["docs/a.md"], "failure", "false", "true"),
    (["docs/a.md"], "none", "false", "true"),
    (["docs/a.md", "receiptdb/x.py"], "success", "false", "true"),  # code in the push: the legs run
    (["docs/a.md", "README.md"], "success", "true", "true"),
    (["docs-site/package-lock.json"], "success", "false", "true"),  # a Dependabot bump: the legs (test_exports reads docs-site/)
    (["docs-site/prep.py", "docs/a.md"], "success", "false", "true"),
    (["internal/n.md"], "success", "false", "false"),  # G-40's own case, unchanged: nothing for any test to read
    (["README.md"], "success", "false", "false"),
])
def test_a_docs_only_push_runs_reference_instead_of_the_legs(tmp_path, files, prior, docs_only, code):
    """A pull request's new push (or a push to `main`) of only docs/ and CHANGELOG.md sets `docs_only`, so `reference`
    runs and the legs skip; G-40's rule holds for it: only after a run that passed or is going."""
    if community_copy() and any(f.startswith("internal/") for f in files):
        pytest.skip("the Community export ignores the README alone")
    for event, action in (("pull_request", "synchronize"), ("push", "")):
        where = tmp_path / event
        where.mkdir()
        repo = scratch(where)
        before = git(repo, "rev-parse", "HEAD")
        sha = commit(repo, *files)
        runs = {} if prior == "none" else {before: [{"databaseId": 1, "status": "in_progress" if prior == "in_progress" else "completed",
                                                      "conclusion": None if prior == "in_progress" else prior}]}
        got = run_changes(repo, where, fixtures(where, runs), EVENT=event, ACTION=action, BEFORE=before, BASE=before, SHA=sha)
        want_code = "true" if event == "push" else code  # a push to main has no `code` rule: paths-ignore skips the run
        assert (got["docs_only"], got["code"]) == (docs_only, want_code), (event, got)
        assert got["tested"] == "", event


@needs_tools
def test_a_new_pull_requests_whole_diff_decides_docs_only(tmp_path):
    repo = scratch(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    sha = commit(repo, "docs/a.md")
    got = run_changes(repo, tmp_path, fixtures(tmp_path), EVENT="pull_request", ACTION="opened", BASE=base, SHA=sha)
    assert got["docs_only"] == "true"
    sha = commit(repo, "receiptdb/x.py")
    got = run_changes(repo, tmp_path, fixtures(tmp_path), EVENT="pull_request", ACTION="opened", BASE=base, SHA=sha)
    assert got["docs_only"] == "false"


@needs_tools
@pytest.mark.parametrize("event,files,labels,legs", [
    ("pull_request", ["receiptdb/x.py"], "", "2"),
    ("pull_request", ["receiptdb/x.py", "docs/a.md"], "ci,process", "2"),
    ("pull_request", ["receiptdb/migrations/001.sql"], "", "4"),
    ("pull_request", ["receiptdb/migrate.py"], "", "4"),
    ("pull_request", ["ee/receiptdb_ee/migrations/001.sql"], "", "4"),
    ("pull_request", ["receiptdb/x.py"], "ci,full-matrix", "4"),
    ("pull_request", ["receiptdb/x.py"], "full-matrix", "4"),
    ("pull_request", ["receiptdb/x.py"], "not-full-matrix", "2"),
    ("push", ["receiptdb/x.py"], "", "4"),  # main's code pushes
    ("schedule", [], "", "4"),  # the nightly run
    ("workflow_dispatch", [], "", "4"),  # by hand, and release candidates' runs
])
def test_a_pull_request_runs_two_legs_unless_it_touches_the_migrations_or_carries_full_matrix(tmp_path, event, files, labels, legs):
    repo = scratch(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    sha = commit(repo, *files) if files else base
    if community_copy() and files and files[0].startswith("ee/"):
        legs = "2"  # the Community export has no Enterprise migrations
    got = run_changes(repo, tmp_path, fixtures(tmp_path), EVENT=event, ACTION="opened", BASE=base if event == "pull_request" else "",
                      SHA=sha, LABELS=labels)
    assert got["legs"] == legs


def test_the_python_job_takes_its_legs_from_the_changes_job():
    """The matrix is the four legs of ADR-0004 when `legs` is 4, and the first two (PostgreSQL 17, both poolers) when 2,
    each leg as six shards (tests/shard.py), every leg on the search switches' defaults (on) but the PostgreSQL 16
    floor's, which turns both off (`levers`): the shard count the matrix lists is the one the job's name and the Test
    step say, and each shard has a concurrency group of its own (a shared one would cancel its sibling)."""
    python = ci()["jobs"]["python"]
    assert python["needs"] == "changes" and python["timeout-minutes"] == 45
    matrix = python["strategy"]["matrix"]
    assert matrix["shard"] == [1, 2, 3, 4, 5, 6] and set(matrix) == {"leg", "shard"}
    assert python["name"].endswith(", shard ${{ matrix.shard }}/6)") and python["name"].startswith("python (")
    test = next(s for s in python["steps"] if str(s.get("name", "")).startswith("Test"))
    assert test["env"]["RECEIPTDB_TEST_SHARD"] == "${{ matrix.shard }}/6"
    for key in ("matrix.leg.image", "matrix.leg.pooler", "matrix.shard"):
        assert "${{ " + key + " }}" in python["concurrency"]["group"]
    expr = matrix["leg"]
    four, two = (json.loads(m) for m in re.findall(r"'(\[.*?\])'", expr))
    assert four == [{"image": "pgvector/pgvector:pg17", "pooler": "session", "levers": ""},
                    {"image": "pgvector/pgvector:pg17", "pooler": "transaction", "levers": ""},
                    {"image": "pgvector/pgvector:0.8.2-pg16", "pooler": "session", "levers": "off"},
                    {"image": "pgvector/pgvector:0.8.2-pg17", "pooler": "session", "levers": ""}]
    assert two == four[:2]
    # receiptdb/config.py by path: the supply-chain job runs this file without the package's dependencies (psycopg)
    spec = importlib.util.spec_from_file_location("receiptdb_config", ROOT / "receiptdb/config.py")
    config = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = config  # dataclasses resolve the module by name while it loads
    spec.loader.exec_module(config)
    # the search switches, on by default since 2026-11-05: empty (unset, so the defaults) in every leg but the
    # PostgreSQL 16 floor's, which runs the off path's full suite; set job-wide from the leg
    for switch in ("RECEIPTDB_SEARCH_FEWER_MESSAGES", "RECEIPTDB_SEARCH_GENERIC_PLAN"):
        assert python["env"][switch] == "${{ matrix.leg.levers }}"
        assert config.raw(switch, {switch: ""}) is None and config.get(switch, {switch: ""}) is True
    assert "needs.changes.outputs.legs == '4'" in expr and expr.index("[{") < expr.index("||")



def test_the_test_model_is_fetched_before_the_tests_on_the_shard_that_loads_it():
    """The one model a test loads for real (tests/models.py) is fetched by a step of its own, after the services step
    lists the shard's files and before the Test step, so no download runs under a test's timeout (2026-12-04: three
    legs of two runs past 120 s). It gates on the shard's files, the scanners' test among them or the collection
    failed (`ci_services.EVERY_GROUP`, which starts everything), and can fail the job: tests/models.py exits 1 on an
    error other than an unreachable Hub (a revision gone, a broken install), which a skip would hide."""
    steps = ci()["jobs"]["python"]["steps"]
    names = [str(s.get("name", "")) for s in steps]
    fetch = next(i for i, s in enumerate(steps) if "python -m tests.models" in s.get("run", ""))
    test = next(i for i, n in enumerate(names) if n.startswith("Test"))  # "Test" alone in the Community export's ci.yml
    services = next(i for i, s in enumerate(steps) if "ci_services.py prepare" in s.get("run", ""))
    assert services < fetch < test, names
    run = steps[fetch]["run"]
    assert "--files \"${{ runner.temp }}/shard-files.txt\"" in steps[services]["run"]
    assert 'files="${{ runner.temp }}/shard-files.txt"' in run
    assert "grep -qx tests/test_scanners.py \"$files\"" in run
    assert f"grep -q '^{load_ci_services().EVERY_GROUP}' \"$files\"" in run
    assert run.index("grep") < run.index("python -m tests.models")
    assert "continue-on-error" not in steps[fetch] and "|| true" not in run and "if" not in steps[fetch]
    from tests import models, skips
    assert skips.TINY_MODEL == "tests/test_scanners.py::test_prompt_guard_segments_with_a_real_tokenizer_and_model"
    assert models.UNREACHABLE.startswith("the tiny test model isn't reachable")

def load_ci_services():
    spec = importlib.util.spec_from_file_location("ci_services", ROOT / "scripts/ci_services.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_the_python_legs_run_only_mirrored_images_pinned_by_digest():
    """Every image the python job runs is a line of .github/service-images.txt, pinned by digest, and every line is one
    it runs: the legs' Postgres, and each service group's images (scripts/ci_services.py), whose `docker run` steps
    are gated on the group. No service containers (they pull from the upstream before any step); packages: read for
    the mirror. Each RECEIPTDB_TEST_ variable the job sets is a group's, or starts nothing."""
    cs = load_ci_services()
    python = ci()["jobs"]["python"]
    assert "services" not in python and python["permissions"] == {"contents": "read", "packages": "read"}
    pinned = dict(cs.entries())
    assert all(re.fullmatch(r"sha256:[0-9a-f]{64}", d) for d in pinned.values()) and len(pinned) == len(cs.entries())
    legs = {leg["image"] for m in re.findall(r"'(\[.*?\])'", python["strategy"]["matrix"]["leg"]) for leg in json.loads(m)}
    grouped = {img for imgs, _ in cs.GROUPS.values() for img in imgs}
    assert set(pinned) == legs | grouped | set(cs.TOOLS), set(pinned) ^ (legs | grouped | set(cs.TOOLS))
    prepare = next(s for s in python["steps"] if s.get("id") == "services")
    assert 'ci_services.py prepare --shard "${{ matrix.shard }}/6" --leg "${{ matrix.leg.image }}"' in prepare["run"]
    gated: dict[str, set[str]] = {}
    for s in python["steps"][python["steps"].index(prepare) + 1:]:
        run = re.sub(r"\\\n", " ", str(s.get("run", "")))
        images = {m for line in run.splitlines() if "docker run" in line
                  for m in re.findall(r"(?<=\s)((?:[\w.-]+/)*[\w.-]+:[\w.-]+)(?=\s|$)", line) if m in pinned}
        for line in run.splitlines():
            if "docker run" in line and "${{ matrix.leg.image }}" not in line:
                assert any(img in line for img in images), (s.get("name"), line)  # a pinned image, by its local name
        if m := re.fullmatch(r"steps\.services\.outputs\.(\w+) == 'true'", str(s.get("if", ""))):
            gated.setdefault(m[1], set()).update(images)
        elif images:
            gated.setdefault("postgres", set()).update(images)
    assert gated == {g: set(imgs) for g, (imgs, _) in cs.GROUPS.items()}
    for var in python["env"]:
        if var.startswith(cs.PREFIX):
            name = var.removeprefix(cs.PREFIX)
            assert name.startswith(cs.NOT_SERVICES) or any(name.startswith(p) for _, ps in cs.GROUPS.values() for p in ps), var


def test_the_test_step_stops_when_its_shard_isnt_the_one_the_services_were_started_for(tmp_path, monkeypatch):
    """FY-3: the services step collects before Postgres is up and the Test step after, so the two could pick different
    files for a shard. The services step writes its files (`prepare --files`), the Test step reads the same path
    (RECEIPTDB_TEST_SHARD_FILES) and tests/shard.py stops the run, a usage error naming the files, when they differ or
    the list is missing; a list whose collection failed (every group started) is nothing to compare."""
    from tests import shard
    cs = load_ci_services()
    python = ci()["jobs"]["python"]
    prepare = next(s for s in python["steps"] if s.get("id") == "services")
    test = next(s for s in python["steps"] if "pytest -q tests" in str(s.get("run", "")) and "RECEIPTDB_TEST_SHARD" in s.get("env", {}))
    path = test["env"]["RECEIPTDB_TEST_SHARD_FILES"]
    assert f'--files "{path}"' in prepare["run"] and python["steps"].index(prepare) < python["steps"].index(test)
    assert cs.EVERY_GROUP == shard.EVERY_GROUP
    # what prepare writes: the files its collection gave the shard, or the failed collection's line
    collected = {"tests/test_a.py", "ee/tests/test_b.py"}
    monkeypatch.setattr(cs, "shard_files", lambda shard_, dirs: sorted(collected))
    monkeypatch.setattr(cs, "pull", lambda ref, digest, owner: ref)
    monkeypatch.setattr(cs, "groups_for", lambda found, environ: (["postgres"], []))  # the groups are tested below
    out = tmp_path / "files.txt"
    assert cs.prepare("1/6", "pgvector/pgvector:pg17", "", str(out)) == 0
    assert shard.differs(out.read_text(), collected, 1, 6) is None
    problem = shard.differs(out.read_text(), {"tests/test_a.py", "tests/test_c.py"}, 1, 6)
    assert "shard 1/6" in problem and "Only here: ['tests/test_c.py']" in problem and "['ee/tests/test_b.py']" in problem
    assert "names no file" in shard.differs(None, collected, 1, 6)
    monkeypatch.setattr(cs, "shard_files", lambda shard_, dirs: None)
    cs.prepare("1/6", "pgvector/pgvector:pg17", "", str(out))
    assert out.read_text().splitlines() == [cs.EVERY_GROUP] and shard.differs(out.read_text(), collected, 1, 6) is None
    # and in a run: the plugin stops pytest before any test (exit 4, a usage error) on a list that differs
    suite = tmp_path / "suite"
    suite.mkdir()
    (suite / "conftest.py").write_text(f"import sys\nsys.path.insert(0, {str(ROOT)!r})\nfrom tests import shard\n\n"
                                       "def pytest_configure(config):\n    shard.install(config)\n")
    for name in "ab":
        (suite / f"test_{name}.py").write_text("def test_it():\n    pass\n")
    env = {k: v for k, v in os.environ.items() if not k.startswith("RECEIPTDB_TEST_SHARD")}

    def run(listed: str | None) -> subprocess.CompletedProcess:
        files = tmp_path / "listed.txt"
        files.unlink(missing_ok=True)
        if listed is not None:
            files.write_text(listed)
        return subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "."], cwd=suite,
                              capture_output=True, text=True,
                              env={**env, "RECEIPTDB_TEST_SHARD": "1/1", "RECEIPTDB_TEST_SHARD_FILES": str(files)})
    assert run("test_a.py\ntest_b.py\n").returncode == 0
    for listed in ("test_a.py\n", None):
        r = run(listed)
        assert r.returncode == 4 and "passed" not in r.stdout, r.stdout + r.stderr
        assert ("Only here: ['test_b.py']" if listed else "names no file") in r.stdout + r.stderr


def test_a_shard_needs_the_groups_its_files_name():
    """A shard's groups: Postgres always, and each group a RECEIPTDB_TEST_ name in its files claims; a name the job sets
    that no group claims is refused; a test module's imports count (ee/tests/engines.py names the engines' addresses)."""
    cs = load_ci_services()
    assert cs.groups_for(set(), {}) == (["postgres"], [])
    assert cs.groups_for({"VAULT_ADDR", "QDRANT_URL", "LANGFUSE_URL"}, {}) == (["postgres", "vault", "importers"], [])
    assert cs.groups_for({"NEW_URL", "STRICT_SKIPS"}, {"RECEIPTDB_TEST_NEW_URL": "x", "RECEIPTDB_TEST_STRICT_SKIPS": "1"}) \
        == (["postgres"], ["RECEIPTDB_TEST_NEW_URL"])
    dirs = [d for d in ("tests", "ee/tests") if (ROOT / d).is_dir()]
    assert "SIEM" not in cs.names(["tests/test_shard.py"], dirs)
    assert {"HEC_URL", "OTLP_URL"} <= cs.names(["tests/test_siem.py"], dirs)
    if HAS_EE:
        assert {"SPICEDB_URL", "OPENFGA_URL"} <= cs.names(["ee/tests/test_engine_readers.py"], dirs)  # by `from engines import`



def test_a_shard_follows_every_import_form_by_path(tmp_path):
    """A test file's imports pull in the names their modules use, by path: `from tests import x`, `from . import x`,
    `from .x import y`, each name of `import a, b`, a conftest-path module (`from engines import`), and a module
    under the same stem in two test directories is the one the import names; the package itself isn't followed."""
    cs = load_ci_services()
    for rel, text in {
        "tests/__init__.py": "", "tests/conftest.py": "", "tests/sub/__init__.py": "",
        "tests/helpers.py": "V = 'RECEIPTDB_TEST_VAULT_ADDR'\n",
        "tests/sub/rel.py": "Q = 'RECEIPTDB_TEST_QDRANT_URL'\n",
        "tests/sub/rel2.py": "M = 'RECEIPTDB_TEST_MINIO_URL'\n",
        "tests/second.py": "P = 'RECEIPTDB_TEST_PHOENIX_URL'\n",
        "tests/twin.py": "S = 'RECEIPTDB_TEST_SPICEDB_URL'\n",
        "ee/tests/conftest.py": "", "ee/tests/twin.py": "H = 'RECEIPTDB_TEST_HEC_URL'\n",
        "ee/tests/engines.py": "F = 'RECEIPTDB_TEST_OPENFGA_URL'\n",
        "receiptdb/__init__.py": "X = 'RECEIPTDB_TEST_MARQUEZ_URL'\n",
        "tests/test_a.py": "from tests import helpers\nimport os, tests.second\nimport receiptdb\n",
        "tests/sub/test_b.py": "from . import rel\nfrom .rel2 import M\n",
        "tests/test_c.py": "from tests.twin import S\n",
        "ee/tests/test_d.py": "from engines import F\n",
    }.items():
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text(text)
    dirs = ["tests", "ee/tests"]
    assert cs.names(["tests/test_a.py"], dirs, tmp_path) == {"VAULT_ADDR", "PHOENIX_URL"}
    assert cs.names(["tests/sub/test_b.py"], dirs, tmp_path) == {"QDRANT_URL", "MINIO_URL"}
    assert cs.names(["tests/test_c.py"], dirs, tmp_path) == {"SPICEDB_URL"}  # not ee/tests/twin.py's
    assert cs.names(["ee/tests/test_d.py"], dirs, tmp_path) == {"OPENFGA_URL"}


def test_a_pull_that_hangs_falls_back_to_the_upstream(monkeypatch):
    """A pull that times out is a failed attempt: the next attempt, then the upstream by the same digest."""
    cs = load_ci_services()
    calls = []

    def run(cmd, **kw):
        calls.append(cmd)
        if cmd[:2] == ["docker", "pull"] and cmd[3].startswith("ghcr.io/o/ci-mirror/"):
            raise subprocess.TimeoutExpired(cmd, kw.get("timeout"))
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(cs, "run", run)
    d = "sha256:" + "b" * 64
    assert cs.pull("qdrant/qdrant:v1.19.1", d, "o").startswith("qdrant/qdrant:v1.19.1 from docker.io")
    pulls = [c[3] for c in calls if c[:2] == ["docker", "pull"]]
    assert pulls == [f"ghcr.io/o/ci-mirror/qdrant/qdrant@{d}"] * 2 + [f"docker.io/qdrant/qdrant@{d}"]
    assert ["docker", "tag", f"docker.io/qdrant/qdrant@{d}", "qdrant/qdrant:v1.19.1"] in calls

def test_a_tool_is_a_local_image_first_then_the_mirror_then_the_upstream(monkeypatch):
    """`image` gives a tool's digest-pinned reference: one already present (no pull, so a laptop offline scans), else
    the mirror's (CI: an owner), else Docker Hub's by the same digest; without an owner (a laptop) never the mirror."""
    cs = load_ci_services()
    d = dict(cs.entries())["zricethezav/gitleaks:v8.30.1"]
    mirror, hub = f"ghcr.io/o/ci-mirror/zricethezav/gitleaks@{d}", f"docker.io/zricethezav/gitleaks@{d}"

    def runner(present, pullable):
        calls = []

        def run(cmd, **kw):
            calls.append(cmd)
            ok = cmd[-1] in present if cmd[1] == "image" else cmd[-1] in pullable
            return subprocess.CompletedProcess(cmd, 0 if ok else 1, "", "" if ok else "502 Bad Gateway")
        monkeypatch.setattr(cs, "run", run)
        return calls

    calls = runner({hub}, set())
    assert cs.image("zricethezav/gitleaks", "o") == hub and not [c for c in calls if c[1] == "pull"]
    calls = runner(set(), {mirror, hub})
    assert cs.image("zricethezav/gitleaks", "o") == mirror
    calls = runner(set(), {hub})
    assert cs.image("zricethezav/gitleaks", "o") == hub
    assert [c[-1] for c in calls if c[1] == "pull"] == [mirror, mirror, hub]
    calls = runner(set(), {mirror, hub})
    assert cs.image("zricethezav/gitleaks", "") == hub and all("ghcr.io" not in c[-1] for c in calls)
    runner(set(), set())
    with pytest.raises(RuntimeError, match="no source answered"):
        cs.image("zricethezav/gitleaks", "o")
    with pytest.raises(RuntimeError, match="not a tool"):
        cs.image("qdrant/qdrant", "o")


def test_a_tool_whose_mirror_hangs_comes_from_the_upstream(monkeypatch, tmp_path):
    """A mirror pull that hangs is given up after TOOL_PULL_TIMEOUT, once (no second try at a hung source): Docker Hub's
    by the same digest answers within secrets.yml's job (two pulls' timeouts fit its timeout-minutes). No docker is a
    named error; so is a malformed list."""
    cs = load_ci_services()
    d = dict(cs.entries())["zricethezav/gitleaks:v8.30.1"]
    mirror, hub = f"ghcr.io/o/ci-mirror/zricethezav/gitleaks@{d}", f"docker.io/zricethezav/gitleaks@{d}"
    pulls = []

    def run(cmd, **kw):
        if cmd[1] == "image":
            return subprocess.CompletedProcess(cmd, 1, "", "No such image")
        pulls.append((cmd[-1], kw.get("timeout")))
        if cmd[-1] == mirror:
            raise subprocess.TimeoutExpired(cmd, kw.get("timeout"))
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(cs, "run", run)
    assert cs.image(cs.GITLEAKS, "o") == hub
    assert pulls == [(mirror, cs.TOOL_PULL_TIMEOUT), (hub, cs.TOOL_PULL_TIMEOUT)]
    (job,) = load(WORKFLOWS / "secrets.yml")["jobs"].values()
    assert 4 * cs.TOOL_PULL_TIMEOUT < job["timeout-minutes"] * 60  # two sources, two tries each, then the scan

    def missing(cmd, **kw):
        raise FileNotFoundError(cmd[0])
    monkeypatch.setattr(cs, "run", missing)
    with pytest.raises(RuntimeError, match="docker isn't installed"):
        cs.image(cs.GITLEAKS, "o")
    bad = tmp_path / "list.txt"
    bad.write_text("zricethezav/gitleaks:v8.30.1\n")
    monkeypatch.setattr(cs, "LIST", bad)
    monkeypatch.setattr(cs.entries, "__defaults__", (bad,))
    with pytest.raises(cs.BadList, match="list.txt:1"):
        cs.image(cs.GITLEAKS, "o")


def test_the_mirror_copies_by_digest_to_the_owners_ghcr():
    """mirror-images.yml copies the list to ghcr.io/<owner>/ci-mirror/<path>:<tag> (an upstream's registry dropped, Docker
    Hub's official images under library/), on a push that changes it, weekly and by hand, with packages: write."""
    cs = load_ci_services()
    wf = load(WORKFLOWS / "mirror-images.yml")
    assert wf["permissions"] == {"contents": "read", "packages": "write"}
    assert set(wf["on"]) == {"push", "schedule", "workflow_dispatch"}
    assert ".github/service-images.txt" in wf["on"]["push"]["paths"]
    assert [s["run"] for s in wf["jobs"]["mirror"]["steps"] if "ci_services" in str(s.get("run", ""))] \
        == ["python3 scripts/ci_services.py mirror"]
    d = "sha256:" + "a" * 64
    assert cs.upstream("postgres:17-alpine", d) == f"docker.io/library/postgres@{d}"
    assert cs.upstream("cr.weaviate.io/semitechnologies/weaviate:1.39.8", d) == f"cr.weaviate.io/semitechnologies/weaviate@{d}"
    assert cs.mirror_repo("docker.elastic.co/elasticsearch/elasticsearch:9.5.5", "Owner") == \
        "ghcr.io/owner/ci-mirror/elasticsearch/elasticsearch"
    assert cs.mirror_repo("postgres:17-alpine", "o") == "ghcr.io/o/ci-mirror/postgres"


def merged_branch(tmp_path: Path, *, main_gains_code=False, merge=True):
    """main: base; the branch: a code commit `tip` and a README-only commit after it; then the merge. Returns
    (repo, before, merge, tip, last), where `before` is main's tip before the push."""
    repo = scratch(tmp_path)
    git(repo, "checkout", "-q", "-b", "feat")
    tip = commit(repo, "receiptdb/x.py")
    last = commit(repo, "README.md")
    git(repo, "checkout", "-q", "main")
    if main_gains_code:
        commit(repo, "receiptdb/y.py")
    before = git(repo, "rev-parse", "HEAD")
    if merge:
        git(repo, "merge", "-q", "--no-ff", "-m", "Merge pull request #1", "feat")
    else:
        commit(repo, "receiptdb/x.py")
    return repo, before, git(repo, "rev-parse", "HEAD"), tip, last


@needs_tools
@pytest.mark.parametrize("name,run,kw,tested", [
    ("green", green(), {}, True),
    ("a leg failed", green(python="failure"), {}, False),
    ("a leg was cancelled", green(python="cancelled"), {}, False),
    ("another job failed", green(other="failure"), {}, False),
    ("still running", green(status="in_progress", python=None), {}, False),
    ("only skipped legs", {"status": "completed", "jobs": [{"name": PY17, "conclusion": "skipped"}]}, {}, False),
    ("main gained other code", green(), {"main_gains_code": True}, False),
    ("a direct push, no merge", green(), {"merge": False}, False),
])
def test_a_merge_whose_code_tree_a_green_branch_run_tested_skips_the_tests(tmp_path, name, run, kw, tested):
    """`tested` names the branch commit whose code tree equals the push's and whose run had every leg green; the log
    says which commit and run, and the legs skip (the `if` tests above). Anything else runs the legs as before."""
    repo, before, merged, tip, last = merged_branch(tmp_path, **kw)
    lists = {tip: [{"databaseId": 7}], last: [{"databaseId": 8}]}  # the README-only push's run skipped its legs
    views = {7: run, 8: {"status": "completed", "jobs": [{"name": PY17, "conclusion": "skipped"}]}}
    got = run_changes(repo, tmp_path, fixtures(tmp_path, lists, views), EVENT="push", BEFORE=before, SHA=merged)
    assert got["tested"] == (tip if tested else ""), name
    assert (f"tested: this push's code tree is the tree of {tip}" in got["log"] and "CI run 7" in got["log"]) == tested
    assert got["docs_only"] == "false" and got["code"] == "true" and got["legs"] == "4"


@needs_tools
def test_tested_is_only_set_by_a_push_to_main(tmp_path):
    repo, before, merged, tip, _ = merged_branch(tmp_path)
    gh = fixtures(tmp_path, {tip: [{"databaseId": 7}]}, {7: green()})
    for event in ("pull_request", "schedule", "workflow_dispatch"):
        got = run_changes(repo, tmp_path, gh, EVENT=event, ACTION="synchronize", BEFORE=before, BASE=before, SHA=merged)
        assert got["tested"] == "", event


def test_the_nightly_does_not_share_a_concurrency_group_with_a_push():
    """The scheduled run on `main` was cancelled by the next push to `main` (5 of 17 nightlies, October): every group
    of ci.yml names the event."""
    for name, job in ci()["jobs"].items():
        if "concurrency" in job:
            assert "${{ github.event_name }}" in job["concurrency"]["group"], name
    assert "reference" in ci()["jobs"]


def test_no_job_level_env_reads_a_step_only_context():
    """`runner` (and `steps`, `job`'s step outputs) exist only in a step's env: a job-level env reading one makes
    GitHub reject the workflow file before any job runs (#200, run 41663859040)."""
    for path in WORKFLOWS.glob("*.yml"):
        for name, job in (load(path).get("jobs") or {}).items():
            for key, value in (job.get("env") or {}).items():
                assert "runner." not in str(value) and "steps." not in str(value), f"{path.name} {name} {key}"


def test_the_fault_harness_runs_in_a_job_of_its_own_and_nightly_in_both_modes():
    """M5-46 piece 7 (an RC1 gate): CI's `fault-histories` job runs tests/test_fault_histories.py opted in, beside the
    python legs (a step on one took it over its 60 minutes, #200), with a timeout of its own and its own containers on
    ports below the ephemeral range, every case in both pooler modes, naming each case
    and the slow ones, keeping the runs when it fails or is cancelled; the scheduled workflow runs the nightly driver,
    every case, in both pooler modes and keeps the results."""
    jobs = ci()["jobs"]
    assert not any("test_fault_histories" in str(s.get("run", "")) for s in jobs["python"]["steps"])
    job = jobs["fault-histories"]
    assert job["needs"] == "changes" and job["timeout-minutes"] <= 15 and "services" not in job
    env = job["env"]
    assert env["RECEIPTDB_FAULT_HISTORIES"] == "1" and int(env["RECEIPTDB_FAULT_PORT_BASE"]) + 4 < 32768
    assert "RECEIPTDB_FAULT_LIFECYCLE_POOLERS" not in env  # every case in both modes on each pull request (D3)
    assert env["RECEIPTDB_TEST_STRICT_SKIPS"] == "1"
    runs = [str(s.get("run", "")) for s in job["steps"]]
    assert "uv sync --frozen --extra dev --extra server" in runs
    i = next(n for n, r in enumerate(runs) if "tests/test_fault_histories.py" in r)
    assert runs[i] == "python -m pytest -v --durations=10 tests/test_fault_histories.py"
    keep = job["steps"][i + 1]
    assert keep["uses"].startswith("actions/upload-artifact@") and keep["if"] == "failure() || cancelled()"
    assert keep["with"]["path"].startswith(job["steps"][i]["env"]["RECEIPTDB_FAULT_OUT"])
    nightly = load(WORKFLOWS / "fault-histories-nightly.yml")
    job = nightly["jobs"]["faults"]
    assert job["strategy"]["matrix"]["pooler"] == ["transaction", "session"] and job["timeout-minutes"] <= 60
    run = next(s["run"] for s in job["steps"] if "bench.faults.nightly" in str(s.get("run", "")))
    assert "--pooler ${{ matrix.pooler }}" in run
    upload = next(s for s in job["steps"] if str(s.get("uses", "")).startswith("actions/upload-artifact@"))
    assert upload["if"] == "success() || failure()"
    assert nightly["jobs"]["faults-issue"]["if"] == "failure() && github.event_name == 'schedule'"


def test_the_failover_pair_runs_nightly_and_on_a_pull_request_touching_the_ha_code():
    """M5-46 piece 8a's Linux runs: ha-nightly.yml runs tests/test_failover_pair.py opted in, under the skip policy (a
    skipped case fails the job), then a short synchronous failover.py run whose reports must show no acknowledged
    write or erasure lost; the pair's ports below the ephemeral range, its project pair.py's prefix, the image the
    service list pins, read-only but for the scheduled failure's issue, the runner the variable's; on a schedule, by
    hand, and on a pull request whose diff touches the incarnation, its migrations, the pool, replication or the
    harness."""
    wf = load(WORKFLOWS / "ha-nightly.yml")
    assert wf["permissions"] == {"contents": "read"} and "workflow_dispatch" in wf["on"]
    (cron,) = crons("ha-nightly.yml")
    assert cron.endswith(" * * *")
    paths = wf["on"]["pull_request"]["paths"]
    for p in ("receiptdb/incarnation.py", "receiptdb/migrations/0032_incarnation.sql",
              "receiptdb/migrations/0033_feed_fork.sql", "receiptdb/pooling.py", "receiptdb/replication.py",
              "bench/faults/**", "tests/test_failover_pair.py", "tests/test_physical_restore.py",
              "tests/test_standby_loss.py", ".github/workflows/ha-nightly.yml"):
        assert p in paths, p
        assert p.endswith("**") or (ROOT / p).exists(), p  # a renamed file would silently drop out of the trigger
    assert set(wf["jobs"]) == {"pair", "pair-issue"}
    job = wf["jobs"]["pair"]
    assert job["runs-on"] in ("ubuntu-24.04", "${{ vars.RUNNER || 'ubuntu-24.04' }}") and "permissions" not in job and "services" not in job
    assert job["timeout-minutes"] <= 25 and "${{ github.event_name }}" in job["concurrency"]["group"]
    env = job["env"]
    assert env["RECEIPTDB_HA_TESTS"] == "1" and env["RECEIPTDB_TEST_STRICT_SKIPS"] == "1"
    assert env["RECEIPTDB_HA_PROJECT"].startswith("nsha") and int(env["RECEIPTDB_HA_PORT_BASE"]) + 5 < 32768
    runs = [str(s.get("run", "")) for s in job["steps"]]
    assert "uv sync --frozen --extra dev --extra server" in runs
    image = next(r for r in runs if "docker pull" in r)
    assert "ref=pgvector/pgvector:pg17\n" in image and ".github/service-images.txt" in image
    assert any(ref == "pgvector/pgvector:pg17" for ref, _ in load_ci_services().entries())
    assert "python -m pytest -v --durations=10 tests/test_failover_pair.py tests/test_physical_restore.py tests/test_standby_loss.py" in runs
    run = next(r for r in runs if "bench.faults.failover" in r)
    assert "--mode sync" in run and '--project "$RECEIPTDB_HA_PROJECT"' in run and '--port-base "$RECEIPTDB_HA_PORT_BASE"' in run
    assert ".lost_writes == 0" in run and ".lost_erasures == 0" in run and "jq -s -e" in run
    assert runs.index(run) > runs.index("python -m pytest -v --durations=10 tests/test_failover_pair.py tests/test_physical_restore.py tests/test_standby_loss.py")
    upload = next(s for s in job["steps"] if str(s.get("uses", "")).startswith("actions/upload-artifact@"))
    assert upload["if"] == "success() || failure()"
    issue = wf["jobs"]["pair-issue"]
    assert issue["needs"] == "pair" and issue["if"] == "failure() && github.event_name == 'schedule'"
    assert issue["permissions"] == {"issues": "write"}


def test_reference_runs_the_four_files_that_read_the_docs():
    ref = ci()["jobs"]["reference"]
    assert ref["needs"] == "changes" and ref["timeout-minutes"] <= 30
    assert ref["if"] == ("needs.changes.outputs.code == 'true' && needs.changes.outputs.tested == '' "
                         "&& needs.changes.outputs.docs_only == 'true'")
    runs = [str(s.get("run", "")) for s in ref["steps"]]
    assert ("python -m pytest -q tests/test_reference.py tests/test_version.py tests/test_config.py tests/test_changelog.py "
            "tests/test_docs_site_prep.py") in runs
    assert any(r.startswith("uv sync --frozen --extra dev --extra server") for r in runs)
    assert ref["services"]["postgres"]["image"] == "pgvector/pgvector:pg17"


def test_the_docs_site_workflow_builds_pull_requests_and_deploys_after_a_release_with_least_privilege():
    """M6-04 piece 2: a pull request touching docs/ or docs-site/ builds this tree's docs and deploys nothing (`check`).
    The deploy follows the Release workflow's successful run for a `v*` tag push, or a run by hand, in the public
    repository only, one at a time: `build` reads (contents, and actions for the last deploy's artifact) and uploads;
    `deploy` holds only pages and id-token and runs deploy-pages alone, then a clear message if it was refused."""
    wf = load(WORKFLOWS / "docs-site.yml")
    on = wf["on"]
    assert "push" not in on and "workflow_dispatch" in on  # never a bare tag push: the release must have succeeded
    assert on["workflow_run"] == {"workflows": ["Release"], "types": ["completed"]}
    assert {"docs/**", "docs-site/**", ".github/workflows/docs-site.yml"} <= set(on["pull_request"]["paths"])
    assert wf["permissions"] == {"contents": "read"} and wf["env"]["ASTRO_TELEMETRY_DISABLED"] == "1"
    assert set(wf["jobs"]) == {"check", "build", "deploy"}
    check, build, deploy = (wf["jobs"][j] for j in ("check", "build", "deploy"))
    # the jobs' concurrency, not the workflow's: a Release run whose jobs skip takes no group a real deploy waits in
    assert "concurrency" not in wf
    assert build["concurrency"] == {"group": "pages-build", "cancel-in-progress": False}
    assert deploy["concurrency"] == {"group": "pages-deploy", "cancel-in-progress": False}
    assert check["concurrency"]["cancel-in-progress"] is True and "github.ref" in check["concurrency"]["group"]
    assert check["if"] == "github.event_name == 'pull_request'" and "permissions" not in check
    for cond in ("github.repository == 'counterfoillabs/receiptdb'", "github.event.workflow_run.conclusion == 'success'",
                 "github.event.workflow_run.event == 'push'", "startsWith(github.event.workflow_run.head_branch, 'v')",
                 "github.event_name == 'workflow_dispatch'"):
        assert cond in build["if"], cond
    assert build["permissions"] == {"contents": "read", "actions": "read"}
    assert deploy["permissions"] == {"pages": "write", "id-token": "write"} and deploy["needs"] == "build"
    assert deploy["if"] == "needs.build.outputs.deploy == 'true'"  # a candidate the docs don't take deploys nothing
    assert build["outputs"]["deploy"] == "${{ steps.assemble.outputs.deploy }}"
    assert deploy["environment"]["name"] == "github-pages"
    (first, refused) = deploy["steps"]
    assert first["uses"].startswith("actions/deploy-pages@") and refused["if"] == "failure()"
    assert "::error::" in refused["run"] and "exit 1" in refused["run"]
    for job in (check, build):
        assert any(str(s.get("uses", "")).startswith("actions/setup-node@") for s in job["steps"])
        for step in job["steps"]:
            if str(step.get("uses", "")).startswith("actions/checkout@"):
                assert step["with"]["persist-credentials"] is False
    runs = [str(s.get("run", "")) for s in check["steps"]]
    assert "npm ci" in runs and any(r.startswith("python3 docs-site/assemble.py --out _site --docs docs") for r in runs)
    (checkout,) = [s for s in build["steps"] if str(s.get("uses", "")).startswith("actions/checkout@")]
    assert checkout["with"]["fetch-depth"] == 0 and "default_branch" in checkout["with"]["ref"]
    steps_ = [str(s.get("uses") or s.get("run")) for s in build["steps"]]
    order = [next(i for i, s in enumerate(steps_) if key in s) for key in
             ("npm ci", "docs-site/assemble.py --out _site --fetch-previous _previous", "actions/upload-pages-artifact@")]
    assert order == sorted(order), steps_
    (upload,) = [s for s in build["steps"] if str(s.get("uses", "")).startswith("actions/upload-pages-artifact@")]
    assert upload["with"]["retention-days"] == 90 and upload["if"] == "steps.assemble.outputs.deploy == 'true'"


@pytest.mark.skipif(not (WORKFLOWS / "docs-parity.yml").exists(), reason="the Community export has no parity workflow")
def test_the_parity_workflow_runs_on_pushes_to_main_and_on_pull_requests_with_the_same_paths():
    """ci.yml skips a pull request of only internal/, site/ or the README, so the parity workflow is what reads those
    before the merge (#295): scripts/merge-item.sh asks for its run by name when internal/, docs/ or the README changed,
    so its pull_request trigger must cover those paths, or the gate waits for a run that never starts."""
    wf = load(WORKFLOWS / "docs-parity.yml")
    on = wf["on"]
    assert set(on) == {"push", "pull_request"} and on["push"]["branches"] == ["main"]
    assert on["pull_request"] == {"paths": on["push"]["paths"]}
    assert {"internal/**", "docs/**", "README.md", "site/**", ".github/workflows/docs-parity.yml"} <= set(on["pull_request"]["paths"])
    assert wf["name"] == "Roadmap parity" and wf["permissions"] == {"contents": "read"}
    # the legs' two files that read internal/, site/ and the README run here too, on the lightest install (no extra)
    (tests,) = [s["run"] for s in wf["jobs"]["parity"]["steps"] if "pytest" in str(s.get("run", ""))]
    assert tests.startswith("uv sync --frozen --group parity && ") and "--extra" not in tests
    assert {"tests/test_roadmap_parity.py", "tests/test_version.py", "tests/test_compliance_docs.py"} <= set(tests.split())
    assert "services" not in wf["jobs"]["parity"]
    assert "reader \"Roadmap parity\" docs-parity.yml '^(internal/|docs/|README\\.md$)'" in MERGE_ITEM.read_text()


def test_the_merge_scripts_readers_are_workflows_that_run_on_the_pull_requests_it_asks_them_for():
    """Each workflow the merge gate asks for by name has that name, and a pull_request trigger that fires on the paths
    the gate asks it for: no filter (Secrets, Semgrep) or one that covers them."""
    if not MERGE_ITEM.exists():
        pytest.skip("no merge script in this tree")
    for name, file, paths in (("Secrets", "secrets.yml", None), ("Semgrep", "semgrep.yml", None), ("Site", "site.yml", {"site/**"}),
                              ("Security", "security.yml", {".github/**"}),
                              ("Roadmap parity", "docs-parity.yml", {"internal/**", "docs/**", "README.md"}),
                              ("Docs site", "docs-site.yml", {"docs/**", "docs-site/**", "scripts/check-anchors.py",
                                                              ".github/workflows/docs-site.yml"})):
        if not (WORKFLOWS / file).exists():
            continue  # the Community export has neither site.yml nor docs-parity.yml, and the gate asks for neither there
        wf = load(WORKFLOWS / file)
        assert wf["name"] == name, file
        pr = wf["on"]["pull_request"] or {}
        assert (paths is None and not pr) or (paths is not None and paths <= set(pr["paths"])), (file, pr)


@needs_tools
def test_a_failing_gh_never_kills_the_changes_step_or_skips_tests(tmp_path):
    """`gh` failing (rate limit, no token) under `bash -e` ended the step with no outputs; now it reads as no passing run."""
    bin_ = tmp_path / "failbin"
    bin_.mkdir()
    (bin_ / "gh").write_text("#!/bin/sh\nexit 1\n")
    (bin_ / "gh").chmod(0o755)
    gh = {"PATH": f"{bin_}:{os.environ['PATH']}"}
    where = tmp_path / "pr"
    where.mkdir()
    repo = scratch(where)
    before = git(repo, "rev-parse", "HEAD")
    sha = commit(repo, "README.md")
    got = run_changes(repo, where, gh, EVENT="pull_request", ACTION="synchronize", BEFORE=before, BASE=before, SHA=sha)
    assert got["code"] == "true" and got["docs_only"] == "false"
    where = tmp_path / "main"
    where.mkdir()
    repo, before, merged, tip, _ = merged_branch(where)
    got = run_changes(repo, where, gh, EVENT="push", BEFORE=before, SHA=merged)
    assert got["tested"] == "" and got["code"] == "true"


@needs_tools
def test_a_long_file_list_does_not_invert_the_tree_comparison(tmp_path):
    """Under `pipefail`, `git diff | grep -q` returned 141 once grep quit early on a list past the pipe buffer, which the
    old `if !` read as 'only ignored paths'. Three thousand changed code files (past the 64 KiB pipe buffer) must still be code."""
    repo = scratch(tmp_path)
    before = git(repo, "rev-parse", "HEAD")
    names = [f"receiptdb/gen/{'x' * 40}{i}.py" for i in range(3000)]
    sha = commit(repo, *names)
    got = run_changes(repo, tmp_path, fixtures(tmp_path), EVENT="pull_request", ACTION="synchronize", BEFORE=before, BASE=before, SHA=sha)
    assert got["code"] == "true" and got["docs_only"] == "false"



def changelog_script() -> str:
    (step,) = [s for s in ci()["jobs"]["changelog"]["steps"] if s.get("id") == "n"]
    return step["run"]


@pytest.mark.skipif(shutil.which("git") is None or shutil.which("bash") is None, reason="needs git and bash")
@pytest.mark.parametrize("files,labels,ok", [
    (["receiptdb/x.py"], "", False),
    (["receiptdb/x.py", "CHANGELOG.md"], "", True),
    (["receiptdb/x.py"], "full-matrix no-changelog", True),
    (["deploy/helm/receiptdb/values.yaml"], "", False),
    (["ee/Dockerfile"], "", False),
    (["clients/typescript/src/x.ts"], "", False),
    (["tests/test_x.py", "docs/a.md"], "", True),  # nothing shipped
    (["uv.lock"], "", True),  # a Dependabot bump is listed at release time, not by each pull request
    (["pyproject.toml", "uv.lock"], "", True),  # Dependabot's uv update
    (["clients/typescript/package.json", "clients/typescript/package-lock.json"], "", True),  # its npm update
    ([".github/workflows/ci.yml"], "", True),  # its actions update
    (["Dockerfile", "ee/Dockerfile"], "dependencies no-changelog", True),  # its docker update, labelled (dependabot.yml)
    (["Dockerfile", "ee/Dockerfile"], "dependencies", False),
])
def test_a_pull_request_that_changes_shipped_code_adds_a_changelog_line(tmp_path, files, labels, ok):
    """Decision 98 (E): a CHANGELOG line, or the `no-changelog` label read when the job runs."""
    job = ci()["jobs"]["changelog"]
    assert job["if"] == "github.event_name == 'pull_request'" and job["timeout-minutes"] <= 10
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    for f in files + ["README.md"]:
        (repo / f).parent.mkdir(parents=True, exist_ok=True)
        (repo / f).write_text("base\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "base")
    base = git(repo, "rev-parse", "HEAD")
    for f in files:
        (repo / f).write_text("changed\n")
    git(repo, "commit", "-qam", "change")
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    (bin_ / "gh").write_text("#!/bin/sh\nfor l in " + labels + "; do echo $l; done\n")
    (bin_ / "gh").chmod(0o755)
    env = {**os.environ, "BASE": base, "SHA": git(repo, "rev-parse", "HEAD"), "PR": "1", "GITHUB_REPOSITORY": "o/r",
           "PATH": f"{bin_}:{os.environ['PATH']}"}
    r = subprocess.run(["bash", "-eo", "pipefail", "-c", changelog_script()], cwd=repo, env=env, capture_output=True,
                       text=True, timeout=60)
    assert (r.returncode == 0) == ok, r.stdout + r.stderr
    assert ("::error::" in r.stdout) == (not ok)

MERGE_ITEM = ROOT / "scripts/merge-item.sh"


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
@pytest.mark.parametrize("jobs,ok", [
    ({"python (a)": "success", "reference": "skipped", "docker": "success"}, True),  # reference is skipped on a run with legs
    ({"python (a)": "skipped", "reference": "skipped", "docker": "success"}, False),  # a skipped leg is not green
    ({"python (a)": "success", "reference": "failure"}, False),
    ({"python (a)": "success", "typescript": "skipped", "reference": "skipped"}, False),
    ({"python (a)": "success", "kind": "skipped", "reference": "skipped"}, True),  # kind runs only on a deploy diff
    ({"python (a)": "success", "kind": "failure", "reference": "skipped"}, False),
    ({}, False),  # a run with no jobs at all is not "every job green"
    ({"changes": "success", "docker": "success", "reference": "skipped"}, False),  # no python leg ran
])
def test_the_merge_script_reads_a_run_with_legs_and_a_skipped_reference_as_green(tmp_path, jobs, ok):
    repo = scratch(tmp_path)
    sha = git(repo, "rev-parse", "HEAD")
    gh = fixtures(tmp_path, {sha: [{"databaseId": 5, "status": "completed", "conclusion": "success"}]},
                  {5: {"status": "completed", "jobs": [{"name": n, "conclusion": c} for n, c in jobs.items()]}})
    r = subprocess.run(["bash", str(MERGE_ITEM), "--check", sha], cwd=repo, env={**os.environ, **gh}, capture_output=True, text=True)
    assert (r.returncode == 0) == ok, r.stderr
    assert ("every job green" in r.stdout) == ok


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
@pytest.mark.parametrize("others,ok", [
    ([("Semgrep", "completed", "success"), ("Secrets", "completed", "success")], True),
    ([("Semgrep", "completed", "success"), ("Secrets", "completed", "success"), ("Site", "completed", "skipped")], True),  # no site/ change: Site isn't asked for
    ([("Semgrep", "completed", "success"), ("Secrets", "completed", "success"), ("Security", "completed", "neutral")], True),
    ([], False),  # #295: an empty list is no read, with a green CI run too
    ([("Semgrep", "completed", "success")], False),
    ([("Semgrep", "completed", "success"), ("Secrets", "completed", "skipped")], False),  # a skipped reader read nothing
    ([("Semgrep", "completed", "success"), ("Secrets", "completed", "neutral")], False),
    ([("Semgrep", "completed", "failure"), ("Secrets", "completed", "success")], False),
    ([("Secrets", "in_progress", ""), ("Semgrep", "completed", "success")], False),
    ([("Semgrep", "completed", "success"), ("Secrets", "completed", "success"), ("Security", "completed", "cancelled")], False),
    ([("Semgrep", "completed", "success"), ("Semgrep", "completed", "failure"), ("Secrets", "completed", "success")], True),  # the newest run counts
    ([("Semgrep", "completed", "failure"), ("Semgrep", "completed", "success"), ("Secrets", "completed", "success")], False),
])
def test_the_merge_script_refuses_a_tip_whose_other_checks_are_not_green(tmp_path, others, ok):
    """The tip's other workflows (Semgrep, Secrets, Security, Site) must each have finished their newest run as a
    success, skipped or neutral, as the merge queue requires (row 125); CI's own run is ci_green's."""
    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "-q", "--bare", str(remote))
    repo = scratch(tmp_path)
    git(repo, "branch", "-M", "main")
    git(repo, "remote", "add", "origin", str(remote))
    git(repo, "push", "-q", "origin", "main")
    git(repo, "checkout", "-qb", "b")
    sha = commit(repo, "receiptdb/x.py")
    git(repo, "push", "-q", "origin", "b")
    git(repo, "checkout", "-q", "main")
    runs = [{"workflowName": "CI", "databaseId": 5, "status": "completed", "conclusion": "success"}]
    runs += [{"workflowName": w, "databaseId": 10 + i, "status": st, "conclusion": c} for i, (w, st, c) in enumerate(others)]
    gh = fixtures(tmp_path, {sha: runs}, {5: green()})
    # the script ends in `git merge --no-ff --no-commit`, which needs an identity even without committing
    r = subprocess.run(["bash", str(MERGE_ITEM), "b"], cwd=repo, env={**os.environ, **GIT_IDENTITY, **gh},
                       capture_output=True, text=True, timeout=60)
    assert (r.returncode == 0) == ok, r.stdout + r.stderr
    assert ("Other checks on" in r.stdout) == ok and ("Merged b" in r.stdout) == ok
    assert ("other checks on" in r.stderr or "have not run green on its tip" in r.stderr) == (not ok), r.stderr


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
def test_the_merge_script_does_not_look_for_legs_in_a_docs_only_commit():
    text = MERGE_ITEM.read_text()
    assert "LEGS_IGNORED=(\"${IGNORED[@]}\" ':!docs' ':!CHANGELOG.md')" in text
    assert 'code=$(last_change "$base..$branch" . "${LEGS_IGNORED[@]}")' in text
    assert 'git log -1 --first-parent --format=%H "$range" -- "$@"' in text
    assert 'ci_green "$tip" docs' in text  # the docs commit's own run: `reference` green, the legs skipped


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
@pytest.mark.parametrize("shape", ["linear", "train", "train-then-docs", "train-run-only-inside"])
def test_the_merge_script_checks_the_run_of_the_commit_that_carries_the_code_on_the_first_parent_line(tmp_path, shape):
    """A merge train's code arrives through `git merge fix-x`, and CI runs on that merge only: the gate reads the merge's
    run, not the inner commit's that had none (#274, #275). A linear branch keeps its last code commit, and a docs-only
    commit after it still has its `reference` run read (M5-28)."""
    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "-q", "--bare", str(remote))
    repo = scratch(tmp_path)
    git(repo, "branch", "-M", "main")
    git(repo, "remote", "add", "origin", str(remote))
    git(repo, "push", "-q", "origin", "main")
    git(repo, "checkout", "-qb", "b")
    docs_run = {"status": "completed", "jobs": [{"name": "reference", "conclusion": "success"},
                                                 {"name": PY17, "conclusion": "skipped"}]}
    if shape == "linear":
        code = commit(repo, "receiptdb/x.py")
        docs = commit(repo, "docs/a.md")
        inner = None
    else:
        git(repo, "checkout", "-qb", "fix-x")
        inner = commit(repo, "receiptdb/x.py")
        git(repo, "checkout", "-q", "b")
        git(repo, "merge", "-q", "--no-ff", "-m", "Merge fix-x", "fix-x")
        code = git(repo, "rev-parse", "HEAD")
        docs = None
        if shape == "train-then-docs":
            git(repo, "checkout", "-qb", "fix-docs", "main")
            commit(repo, "docs/a.md")
            git(repo, "checkout", "-q", "b")
            git(repo, "merge", "-q", "--no-ff", "-m", "Merge fix-docs", "fix-docs")
            docs = git(repo, "rev-parse", "HEAD")
    git(repo, "push", "-q", "origin", "b", *(["fix-x"] if inner else []))
    git(repo, "checkout", "-q", "main")
    ci_on = inner if shape == "train-run-only-inside" else code
    lists = {ci_on: [{"databaseId": 5, "status": "completed", "conclusion": "success"}]}
    views = {5: green()}
    if docs:
        lists[docs] = [{"databaseId": 6, "status": "completed", "conclusion": "success"}]
        views[6] = docs_run
    lists.setdefault(git(repo, "rev-parse", "b"), []).extend(read_green())
    gh = fixtures(tmp_path, lists, views)
    r = subprocess.run(["bash", str(MERGE_ITEM), "b"], cwd=repo, env={**os.environ, **GIT_IDENTITY, **gh},
                       capture_output=True, text=True, timeout=60)
    if shape == "train-run-only-inside":  # the merge is what carries the code to the branch: its run is the one read
        assert r.returncode != 0 and f"no CI run for {code[:7]}" in r.stderr, r.stdout + r.stderr
        return
    assert r.returncode == 0, r.stdout + r.stderr
    assert f"CI run 5 for {code[:7]}: every job green" in r.stdout
    assert not docs or f"CI run 6 for {docs[:7]}: every job green" in r.stdout
    assert ("CI run 6" in r.stdout) == bool(docs)
    assert not inner or inner[:7] not in r.stdout + r.stderr  # the inner commit is never looked at


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
@pytest.mark.parametrize("shape,ok", [
    ("fast-forward", True),         # fix-x's commits sit on the first-parent line: the newest one's run is read
    ("octopus", True),              # one merge of two branches: the merge's run
    ("main-first-parent", True),    # the feature merged into a copy of main: the merge's run, nothing of main's
    ("main-merged-twice", True),    # the last merge of main brought code: its run, not the commit's before it
    ("ours-then-docs", False),      # main's code dropped by `merge -s ours`, then docs: no commit "has code", the tree does
    ("ours-then-docs-tip-green", True),  # the same tree, and the tip's own run has every leg green
    ("ours-alone", False),          # nothing but that merge, which has no run: not "no code commits", the tree has code
])
def test_the_merge_script_reads_a_run_of_the_tree_that_merges(tmp_path, shape, ok):
    """The tree is what merges. On the first-parent line every commit after the one read leaves the code as it was, so
    that commit's tree is the tip's; a branch whose code differs from main's with no commit to show for it (a merge of
    main that dropped main's change, which merging would take off main again) is read by its tip's own run, legs and
    all, never by a docs commit's `reference` (the review of #276)."""
    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "-q", "--bare", str(remote))
    repo = scratch(tmp_path)
    git(repo, "branch", "-M", "main")
    git(repo, "remote", "add", "origin", str(remote))
    git(repo, "checkout", "-qb", "b")
    run = {"databaseId": 5, "status": "completed", "conclusion": "success"}
    docs_run = {"status": "completed", "jobs": [{"name": "reference", "conclusion": "success"},
                                                 {"name": PY17, "conclusion": "skipped"}]}
    lists, views, unread = {}, {5: green()}, []

    def main_gains(*files):
        git(repo, "checkout", "-q", "main")
        sha = commit(repo, *files)
        git(repo, "checkout", "-q", "b")
        return sha

    if shape == "fast-forward":
        git(repo, "checkout", "-qb", "fix-x")
        unread.append(commit(repo, "receiptdb/x.py"))
        read = commit(repo, "receiptdb/y.py")
        git(repo, "checkout", "-q", "b")
        git(repo, "merge", "-q", "--ff-only", "fix-x")
    elif shape == "octopus":
        for name, f in (("fix-x", "receiptdb/x.py"), ("fix-y", "receiptdb/y.py")):
            git(repo, "checkout", "-qb", name, "main")
            unread.append(commit(repo, f))
        git(repo, "checkout", "-q", "b")
        git(repo, "merge", "-q", "--no-ff", "-m", "Merge fix-x and fix-y", "fix-x", "fix-y")
        read = git(repo, "rev-parse", "HEAD")
        assert len(git(repo, "rev-list", "--parents", "-n", "1", "HEAD").split()) == 4
    elif shape == "main-first-parent":
        unread.append(commit(repo, "receiptdb/x.py"))  # the feature, cut before main moved
        unread.append(main_gains("receiptdb/y.py"))
        git(repo, "checkout", "-q", "-B", "b", "main")  # a copy of main, the feature merged into it
        git(repo, "merge", "-q", "--no-ff", "-m", "Merge the feature", unread[0])
        read = git(repo, "rev-parse", "HEAD")
        assert git(repo, "rev-parse", "HEAD^1") == git(repo, "rev-parse", "main")
    elif shape == "main-merged-twice":
        unread.append(commit(repo, "receiptdb/x.py"))
        unread.append(main_gains("receiptdb/y.py"))
        git(repo, "merge", "-q", "--no-ff", "-m", "Merge main", "main")
        unread.append(git(repo, "rev-parse", "HEAD"))
        unread.append(main_gains("receiptdb/migrate.py"))
        git(repo, "merge", "-q", "--no-ff", "-m", "Merge main again", "main")
        read = git(repo, "rev-parse", "HEAD")
    else:
        main_gains("receiptdb/y.py")
        git(repo, "merge", "-q", "-s", "ours", "-m", "Merge main, keeping ours", "main")  # main's change is not in the tree
        assert git(repo, "diff", "--name-only", "main", "HEAD") == "receiptdb/y.py"
        read = git(repo, "rev-parse", "HEAD")
        if shape != "ours-alone":
            read = commit(repo, "docs/a.md")
            views[5] = green() if shape == "ours-then-docs-tip-green" else docs_run
    if shape != "ours-alone":
        lists[read] = [run]
    git(repo, "checkout", "-q", "main")
    git(repo, "push", "-q", "origin", "main", "b")
    lists.setdefault(git(repo, "rev-parse", "b"), []).extend(read_green())
    gh = fixtures(tmp_path, lists, views)
    r = subprocess.run(["bash", str(MERGE_ITEM), "b"], cwd=repo, env={**os.environ, **GIT_IDENTITY, **gh},
                       capture_output=True, text=True, timeout=60)
    assert (r.returncode == 0) == ok, r.stdout + r.stderr
    if ok:
        assert f"CI run 5 for {read[:7]}: every job green" in r.stdout
        assert r.stdout.count("CI run ") == 1
        assert not any(sha[:7] in r.stdout + r.stderr for sha in unread)
    else:
        assert "Merged b" not in r.stdout
        assert "differs" in r.stderr and "receiptdb/y.py" in r.stderr, r.stderr  # it says which code no commit accounts for
        assert ("no CI run for" if shape == "ours-alone" else f"{PY17}: skipped") in r.stderr, r.stderr


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
@pytest.mark.parametrize("others,ok", [
    ([("Site", "completed", "success"), ("Semgrep", "completed", "success"), ("Secrets", "completed", "success")], True),
    ([("Site", "completed", "failure"), ("Semgrep", "completed", "success"), ("Secrets", "completed", "success")], False),
    ([("Site", "in_progress", ""), ("Semgrep", "completed", "success")], False),
    ([], False),  # nothing read the tip at all: not a merge
    ([("Semgrep", "completed", "success"), ("Secrets", "completed", "success")], False),  # site/ changed and Site never ran
    ([("Site", "completed", "success")], False),  # one green run is not every reader
    ([("Site", "completed", "skipped"), ("Semgrep", "completed", "success"), ("Secrets", "completed", "success")], False),  # a skipped Site read nothing
    ([("Site", "completed", "failure"), ("Site", "completed", "success"), ("Semgrep", "completed", "success"), ("Secrets", "completed", "success")], False),  # the newest Site run decides
])
def test_the_merge_script_merges_a_site_only_branch_on_its_other_checks(tmp_path, others, ok):
    """A branch with no code commits since main (site/ alone) has no CI run: its tip's other checks (Site, Semgrep,
    Secrets) are what read it, and it merges when they are green rather than dying on "no code commits" (#287)."""
    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "-q", "--bare", str(remote))
    repo = scratch(tmp_path)
    git(repo, "branch", "-M", "main")
    git(repo, "remote", "add", "origin", str(remote))
    git(repo, "push", "-q", "origin", "main")
    git(repo, "checkout", "-qb", "b")
    commit(repo, "site/index.html")
    tip = commit(repo, "site/style.css", "internal/n.md")
    git(repo, "push", "-q", "origin", "b")
    git(repo, "checkout", "-q", "main")
    runs = [{"workflowName": w, "databaseId": 10 + i, "status": st, "conclusion": c} for i, (w, st, c) in enumerate(others)]
    runs += read_green("Roadmap parity")  # the tip changes internal/ too: the next test is about that reader
    gh = fixtures(tmp_path, {tip: runs})
    r = subprocess.run(["bash", str(MERGE_ITEM), "b"], cwd=repo, env={**os.environ, **GIT_IDENTITY, **gh},
                       capture_output=True, text=True, timeout=60)
    assert (r.returncode == 0) == ok, r.stdout + r.stderr
    assert "no code commits since main\n" not in r.stderr  # the old dead end
    assert "CI run " not in r.stdout + r.stderr  # no CI run is looked for
    assert ("Merged b" in r.stdout) == ok
    if ok:
        assert f"Other checks on {tip[:7]}: green" in r.stdout
    else:
        green_ones = {w for w, st, c in others if (st, c) == ("completed", "success")} - {w for w, st, c in others[:1] if c == "failure"}
        named = r.stderr.split("have not run green on its tip")[1].split(": ", 1)[1].splitlines()[0].split(", ")
        assert named == [w for w in ("Secrets", "Semgrep", "Site") if w not in green_ones], r.stderr


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
@pytest.mark.parametrize("files,ran,missing", [
    # no code: the readers alone decide
    ([".github/workflows/docs-parity.yml"], ("Secrets", "Semgrep", "Security"), ""),
    ([".github/workflows/docs-parity.yml"], ("Secrets", "Semgrep"), "Security"),  # the one workflow file ci.yml ignores: the pins, test_workflows.py
    ([".github/workflows/docs-parity.yml"], ("Secrets", "Semgrep", "Site"), "Security"),
    (["internal/n.md"], ("Secrets", "Semgrep", "Roadmap parity"), ""),
    (["internal/n.md"], ("Secrets", "Semgrep"), "Roadmap parity"),  # before #295 Secrets and Semgrep alone read a roadmap edit
    (["README.md"], ("Secrets", "Semgrep", "Site", "Security"), "Roadmap parity"),
    (["site/index.html", "internal/n.md"], ("Semgrep",), "Secrets, Site, Roadmap parity"),
    # code, with a green CI run of the tip: the same readers, by what else the branch changes
    (["receiptdb/x.py"], ("Secrets", "Semgrep"), ""),
    (["receiptdb/x.py"], (), "Secrets, Semgrep"),
    (["receiptdb/x.py", "site/index.html"], ("Secrets", "Semgrep"), "Site"),
    (["receiptdb/x.py", "site/index.html"], ("Secrets", "Semgrep", "Site"), ""),
    (["receiptdb/x.py", ".github/workflows/ci.yml"], ("Secrets", "Semgrep"), "Security"),
    (["receiptdb/x.py", ".github/workflows/ci.yml"], ("Secrets", "Semgrep", "Security"), ""),
    (["receiptdb/x.py", "internal/n.md"], ("Secrets", "Semgrep"), "Roadmap parity"),
    (["receiptdb/x.py", "docs/a.md"], ("Secrets", "Semgrep", "Site", "Security"), "Roadmap parity"),
    (["receiptdb/x.py", "docs/a.md", "README.md"], ("Secrets", "Semgrep", "Roadmap parity"), ""),
    (["receiptdb/x.py", "site/index.html", ".github/workflows/ci.yml", "internal/n.md"], (), "Secrets, Semgrep, Site, Security, Roadmap parity"),
    (["receiptdb/x.py", "site/index.html", ".github/workflows/ci.yml", "internal/n.md"], READERS, ""),
])
def test_the_merge_script_asks_by_name_for_each_workflow_that_reads_what_the_branch_changes(tmp_path, files, ran, missing):
    """#295: with a CI run or without one, the tip needs a green run of each workflow that reads its diff: Secrets and
    Semgrep always, Site for site/, Security for a workflow file, Roadmap parity for internal/, docs/ or the README.
    One green run, or a green CI run beside an empty list, is not that."""
    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "-q", "--bare", str(remote))
    repo = scratch(tmp_path)
    git(repo, "branch", "-M", "main")
    git(repo, "remote", "add", "origin", str(remote))
    git(repo, "push", "-q", "origin", "main")
    git(repo, "checkout", "-qb", "b")
    tip = commit(repo, *files)
    git(repo, "push", "-q", "origin", "b")
    git(repo, "checkout", "-q", "main")
    code = any(f.startswith("receiptdb/") for f in files)
    runs = [{"workflowName": "CI", "databaseId": 5, "status": "completed", "conclusion": "success"}] if code else []
    gh = fixtures(tmp_path, {tip: runs + (read_green(*ran) if ran else [])}, {5: green()})
    r = subprocess.run(["bash", str(MERGE_ITEM), "b"], cwd=repo, env={**os.environ, **GIT_IDENTITY, **gh},
                       capture_output=True, text=True, timeout=60)
    assert (r.returncode == 0) == (not missing) and ("Merged b" in r.stdout) == (not missing), r.stdout + r.stderr
    assert ("its other checks decide" in r.stdout) == (not code)
    assert (f"CI run 5 for {tip[:7]}: every job green" in r.stdout) == code
    if missing:
        assert f"have not run green on its tip {tip[:7]}: {missing}\n" in r.stderr, r.stderr


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
@pytest.mark.parametrize("ran,ok", [(("Secrets", "Semgrep"), True), (("Semgrep",), False), ((), False)])
def test_the_merge_script_asks_only_for_the_workflows_main_has(tmp_path, ran, ok):
    """The Community repository has no site.yml or docs-parity.yml: a docs change there is not held for a workflow that
    doesn't exist. What decides is main's tree, never the branch's (a branch can't drop a reader by deleting its
    workflow), and Secrets and Semgrep are asked for whatever main has."""
    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "-q", "--bare", str(remote))
    repo = scratch(tmp_path)
    git(repo, "branch", "-M", "main")
    git(repo, "rm", "-q", ".github/workflows/site.yml", ".github/workflows/docs-parity.yml")
    git(repo, "commit", "-qm", "the Community tree")
    git(repo, "remote", "add", "origin", str(remote))
    git(repo, "push", "-q", "origin", "main")
    git(repo, "checkout", "-qb", "b")
    tip = commit(repo, "receiptdb/x.py", "docs/a.md", "README.md", "site/index.html")
    git(repo, "push", "-q", "origin", "b")
    git(repo, "checkout", "-q", "main")
    runs = [{"workflowName": "CI", "databaseId": 5, "status": "completed", "conclusion": "success"}]
    gh = fixtures(tmp_path, {tip: runs + (read_green(*ran) if ran else [])}, {5: green()})
    r = subprocess.run(["bash", str(MERGE_ITEM), "b"], cwd=repo, env={**os.environ, **GIT_IDENTITY, **gh},
                       capture_output=True, text=True, timeout=60)
    assert (r.returncode == 0) == ok, r.stdout + r.stderr
    assert "Site" not in r.stderr and "Roadmap parity" not in r.stderr


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
@pytest.mark.parametrize("files,ran,missing", [
    (["docs-site/prep.py"], ("Secrets", "Semgrep"), "Docs site"),
    (["docs-site/prep.py"], ("Secrets", "Semgrep", "Docs site"), ""),
    (["receiptdb/x.py", "docs/a.md"], ("Secrets", "Semgrep", "Roadmap parity"), "Docs site"),
    (["scripts/check-anchors.py"], ("Secrets", "Semgrep"), "Docs site"),
    (["site/index.html"], ("Secrets", "Semgrep", "Site"), ""),  # the website isn't the docs site
])
def test_the_merge_script_asks_for_the_docs_site_build_where_main_has_it(tmp_path, files, ran, missing):
    """M6-04 piece 2: a branch touching docs/, docs-site/, check-anchors.py or the workflow needs a green Docs site run
    on its tip, where main has docs-site.yml."""
    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "-q", "--bare", str(remote))
    repo = scratch(tmp_path)
    git(repo, "branch", "-M", "main")
    commit(repo, ".github/workflows/docs-site.yml")
    git(repo, "remote", "add", "origin", str(remote))
    git(repo, "push", "-q", "origin", "main")
    git(repo, "checkout", "-qb", "b")
    tip = commit(repo, *files)
    git(repo, "push", "-q", "origin", "b")
    git(repo, "checkout", "-q", "main")
    code = not files[0].startswith("site/")  # site/ alone has no CI run; the rest is code to the gate
    runs = [{"workflowName": "CI", "databaseId": 5, "status": "completed", "conclusion": "success"}] if code else []
    gh = fixtures(tmp_path, {tip: runs + read_green(*ran)}, {5: green()})
    r = subprocess.run(["bash", str(MERGE_ITEM), "b"], cwd=repo, env={**os.environ, **GIT_IDENTITY, **gh},
                       capture_output=True, text=True, timeout=60)
    assert (r.returncode == 0) == (not missing), r.stdout + r.stderr
    if missing:
        assert f"have not run green on its tip {tip[:7]}: {missing}\n" in r.stderr, r.stderr


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
def test_a_branch_cannot_drop_a_reader_by_deleting_its_workflow(tmp_path):
    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "-q", "--bare", str(remote))
    repo = scratch(tmp_path)
    git(repo, "branch", "-M", "main")
    git(repo, "remote", "add", "origin", str(remote))
    git(repo, "push", "-q", "origin", "main")
    git(repo, "checkout", "-qb", "b")
    commit(repo, "site/index.html", "internal/n.md")
    git(repo, "rm", "-q", ".github/workflows/site.yml", ".github/workflows/docs-parity.yml")
    git(repo, "commit", "-qm", "drop the readers")
    tip = git(repo, "rev-parse", "HEAD")
    git(repo, "push", "-q", "origin", "b")
    git(repo, "checkout", "-q", "main")
    runs = [{"workflowName": "CI", "databaseId": 5, "status": "completed", "conclusion": "success"}]
    gh = fixtures(tmp_path, {tip: runs + read_green("Secrets", "Semgrep")}, {5: green()})
    r = subprocess.run(["bash", str(MERGE_ITEM), "b"], cwd=repo, env={**os.environ, **GIT_IDENTITY, **gh},
                       capture_output=True, text=True, timeout=60)
    assert r.returncode != 0 and f"have not run green on its tip {tip[:7]}: Site, Security, Roadmap parity\n" in r.stderr, r.stdout + r.stderr


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
@pytest.mark.parametrize("run_on,ok", [
    ("tip", True),            # #293: the merge of main on top brought site/ and docs; its run has the code's tree
    ("tip-red", False),       # the same run, a leg failed
    ("none", False),          # no run of the code's tree anywhere
    ("earlier", False),       # a green run, but of the branch's earlier code tree (the commit before the code commit)
    ("main-side", False),     # a green run, but on main's commit the merge brought in: main's code tree, not the branch's
])
def test_the_merge_script_reads_a_later_run_of_the_code_commits_tree(tmp_path, run_on, ok):
    """A code commit pushed only with a merge of main on top has no run of its own; a later commit on the first-parent
    line whose tree equals it in code (the tip, here) and whose run is green with its legs reads it. A green run of any
    other code tree does not (#293)."""
    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "-q", "--bare", str(remote))
    repo = scratch(tmp_path)
    git(repo, "branch", "-M", "main")
    git(repo, "remote", "add", "origin", str(remote))
    git(repo, "checkout", "-qb", "b")
    earlier = commit(repo, "receiptdb/x.py")
    code = commit(repo, "receiptdb/y.py")
    git(repo, "checkout", "-q", "main")
    main_side = commit(repo, "site/index.html", "docs/a.md")
    git(repo, "checkout", "-q", "b")
    git(repo, "merge", "-q", "--no-ff", "-m", "Merge main", "main")
    tip = git(repo, "rev-parse", "HEAD")
    assert git(repo, "diff", "--name-only", code, tip) == "docs/a.md\nsite/index.html"
    git(repo, "checkout", "-q", "main")
    git(repo, "push", "-q", "origin", "main", "b")
    run = {"databaseId": 5, "status": "completed", "conclusion": "success"}
    others = [{"workflowName": w, "databaseId": 20 + i, "status": "completed", "conclusion": "success"}
              for i, w in enumerate(("Site", "Semgrep", "Secrets"))]
    on = {"tip": tip, "tip-red": tip, "earlier": earlier, "main-side": main_side}.get(run_on)
    lists = {tip: list(others)}
    if on:
        lists[on] = [run] + lists.get(on, [])
    gh = fixtures(tmp_path, lists, {5: green(python="failure") if run_on == "tip-red" else green()})
    r = subprocess.run(["bash", str(MERGE_ITEM), "b"], cwd=repo, env={**os.environ, **GIT_IDENTITY, **gh},
                       capture_output=True, text=True, timeout=60)
    assert (r.returncode == 0) == ok, r.stdout + r.stderr
    assert ("Merged b" in r.stdout) == ok
    if run_on.startswith("tip"):
        assert f"{code[:7]} has no CI run; {tip[:7]} has its code tree and a run" in r.stderr, r.stderr
    if ok:
        assert f"CI run 5 for {tip[:7]}: every job green" in r.stdout
        assert r.stdout.count("CI run ") == 1  # the tip's run has legs: no separate `reference` read of the docs
    elif run_on == "tip-red":
        assert f"CI run 5 for {tip[:7]} is not green" in r.stderr and f"{PY17}: failure" in r.stderr, r.stderr
    else:
        assert f"no CI run for {code[:7]}" in r.stderr, r.stderr
        assert "CI run 5" not in r.stdout + r.stderr  # the run of another code tree is never read


KIND_TOOLS = ROOT / "scripts/kind-tools.sh"


def test_kind_tools_are_pinned_by_checksum(tmp_path):
    """M6-06 scenario 1: every download in kind-tools.sh names a pinned version, each platform's file has a 64-hex
    SHA-256 beside it, the node image is a digest, and the script's check refuses a wrong hash and passes the right one."""
    text = KIND_TOOLS.read_text()
    versions = dict(re.findall(r"^(KIND|KUBECTL|HELM)_VERSION=(v\d+\.\d+\.\d+)$", text, re.M))
    assert set(versions) == {"KIND", "KUBECTL", "HELM"} and versions["HELM"].startswith("v4."), versions
    for tool in versions:
        for plat in ("linux_amd64", "darwin_arm64"):
            assert re.search(rf"^{tool}_SHA256_{plat}=[0-9a-f]{{64}}$", text, re.M), (tool, plat)
    urls = re.findall(r'"(https://[^"]+)"', text)
    assert len(urls) == 3 and all(re.search(r"\$(KIND|KUBECTL|HELM)_VERSION", u) for u in urls), urls
    assert {re.match(r"https://([^/]+)/", u).group(1) for u in urls} == {"github.com", "dl.k8s.io", "get.helm.sh"}
    node = re.search(r"^KIND_NODE_IMAGE=(\S+)$", text, re.M).group(1)
    assert re.fullmatch(r"kindest/node:v1\.(\d+)\.\d+@sha256:[0-9a-f]{64}", node), node
    assert node.split(":")[1].rsplit(".", 1)[0] == versions["KUBECTL"].rsplit(".", 1)[0]  # kubectl is the node's minor
    f = tmp_path / "tool"
    f.write_bytes(b"a downloaded file\n")
    good = hashlib.sha256(f.read_bytes()).hexdigest()
    ok = subprocess.run(["bash", str(KIND_TOOLS), "--check", str(f), good], capture_output=True, text=True, timeout=30)
    assert ok.returncode == 0, ok.stderr
    bad = subprocess.run(["bash", str(KIND_TOOLS), "--check", str(f), "0" * 64], capture_output=True, text=True, timeout=30)
    assert bad.returncode == 1 and "checksum mismatch, refused" in bad.stderr and not f.exists()  # never left to run


def test_the_kind_job_runs_the_smoke_with_the_pinned_tools():
    """M6-06: the job installs the pinned tools, runs the chart's render tests with them, then the smoke against the
    pull request's base (a push's first parent); 20 minutes, read-only, its own concurrency group."""
    job = ci()["jobs"]["kind"]
    assert job["needs"] == "changes" and job["timeout-minutes"] == 20 and job["permissions"] == {"contents": "read"}
    for output in ("code", "only", "tested", "docs_only") + (() if community_copy() else ("deploy",)):
        assert f"needs.changes.outputs.{output}" in job["if"], output
    runs = [str(s.get("run", "")) for s in job["steps"]]
    assert 'dir=$(scripts/kind-tools.sh) && echo "$dir" >> "$GITHUB_PATH"' in runs
    assert runs.index('dir=$(scripts/kind-tools.sh) && echo "$dir" >> "$GITHUB_PATH"') < runs.index(
        "python -m pytest -q --noconftest tests/test_helm_chart.py")
    smoke = next(s for s in job["steps"] if "kind-smoke.sh" in str(s.get("run", "")))
    assert smoke["run"] == "scripts/kind-smoke.sh ${BASE:-HEAD^}"
    assert smoke["env"]["BASE"] == "${{ github.event.pull_request.base.sha }}"
    assert "deploy" in ci()["jobs"]["changes"]["outputs"]


@needs_tools
@pytest.mark.parametrize("files,deploy", [
    (["deploy/helm/receiptdb/values.yaml"], "true"),
    (["receiptdb/ledger.py"], "false"),
    (["receiptdb/ledger.py", "docs/a.md"], "false"),
    (["receiptdb/migrations/0099_x.sql"], "true"),
    (["receiptdb/migrate.py"], "true"),
    (["ee/receiptdb_ee/migrations/0099_x.sql"], "true"),
    (["receiptdb/server.py"], "true"),
    (["receiptdb/config.py"], "true"),
    (["Dockerfile"], "true"),
    (["ee/Dockerfile"], "true"),
    (["tests/kind/values.yaml"], "true"),
    (["scripts/kind-smoke.sh"], "true"),
    (["scripts/smoke-api.sh"], "true"),
    (["scripts/kind-tools.sh"], "true"),
    (["receiptdb/cli.py"], "true"),
    ([".github/workflows/ci.yml"], "true"),
    (["tests/test_helm_chart.py"], "false"),
])
def test_deploy_reads_the_pull_requests_whole_diff(tmp_path, files, deploy):
    """M6-06 scenario 8: `deploy` is true when a pull request's whole diff touches what a cluster install runs."""
    if community_copy() and files[0].startswith("ee/"):
        pytest.skip("the Community export has no Enterprise tree")
    repo = scratch(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    sha = commit(repo, *files)
    got = run_changes(repo, tmp_path, fixtures(tmp_path), EVENT="pull_request", ACTION="opened", BASE=base, SHA=sha)
    assert got["deploy"] == deploy, got


@needs_tools
def test_deploy_holds_for_a_later_push_and_every_other_event(tmp_path):
    """A later push of only notes to a pull request whose diff has a chart edit still has `deploy` (the whole diff, not
    the pushed commits); a push to main, the nightly run and a run by hand always do."""
    repo = scratch(tmp_path)
    base = git(repo, "rev-parse", "HEAD")
    commit(repo, "deploy/helm/receiptdb/values.yaml")
    before = git(repo, "rev-parse", "HEAD")
    sha = commit(repo, "internal/n.md")
    runs = {before: [{"databaseId": 1, "status": "completed", "conclusion": "success"}]}
    got = run_changes(repo, tmp_path, fixtures(tmp_path, runs), EVENT="pull_request", ACTION="synchronize",
                      BEFORE=before, BASE=base, SHA=sha)
    assert got["deploy"] == "true", got
    for event in ("push", "schedule", "workflow_dispatch"):
        sha = commit(repo, "receiptdb/x.py")
        got = run_changes(repo, tmp_path, fixtures(tmp_path), EVENT=event, SHA=sha)
        assert got["deploy"] == "true", (event, got)


def test_the_legs_refuse_skips_and_measure_coverage():
    """M5-12: every python leg and the Semantic Kernel job run under the skip policy (tests/skips.py); the Test step
    alone sets coverage's start-up variables, absolute, with the literal run line the export rewrites; each leg uploads
    its combined data named by the leg; the coverage job combines whatever legs ran, installs only its group and checks
    the floors."""
    jobs = ci()["jobs"]
    python, sk, cov = jobs["python"], jobs["semantic-kernel"], jobs["coverage"]
    assert python["env"]["RECEIPTDB_TEST_STRICT_SKIPS"] == "1"
    sk_tests = [s for s in sk["steps"] if "pytest" in str(s.get("run", ""))]  # the adapter's file, the hunt's probes
    assert len(sk_tests) == 2 and all(s["env"]["RECEIPTDB_TEST_STRICT_SKIPS"] == "1" for s in sk_tests)
    install = next(s["run"] for s in python["steps"] if s.get("name") == "Install")
    assert "--group coverage" in install.splitlines()[0]
    names = [s.get("name") for s in python["steps"]]
    test = python["steps"][names.index("Test (Community and Enterprise)" if HAS_EE else "Test")]
    assert test["run"].endswith("python -m pytest -q tests" + (" ee/tests" if HAS_EE else ""))
    assert test["env"] == {"COVERAGE_PROCESS_START": "${{ github.workspace }}/pyproject.toml",
                           "COVERAGE_FILE": "${{ github.workspace }}/.coverage", "RECEIPTDB_SRC": "${{ github.workspace }}",
                           "RECEIPTDB_TEST_SHARD": "${{ matrix.shard }}/6",
                           "RECEIPTDB_TEST_SHARD_REPORT": "${{ github.workspace }}/shard-report.json",
                           "RECEIPTDB_TEST_SHARD_FILES": "${{ runner.temp }}/shard-files.txt"}
    for s in python["steps"]:
        if s is not test:
            assert not any(k.startswith(("COVERAGE_", "RECEIPTDB_TEST_SHARD")) for k in s.get("env", {})), s.get("name")
    assert "RECEIPTDB_TEST_SHARD" not in python["env"]  # the crash and restore steps' pytest runs aren't sharded
    data = python["steps"][names.index("Coverage data")]
    assert "coverage combine" in data["run"] and "coverage json" not in data["run"]  # the coverage job writes the one report
    # each shard's data and report named by its leg and shard: the shards of a leg can't overwrite each other's
    assert '.coverage.$leg-${{ matrix.shard }}"' in data["run"] and '/shard.$leg.${{ matrix.shard }}.json"' in data["run"]
    assert 'leg=$leg-shard${{ matrix.shard }}' in data["run"]
    upload = python["steps"][names.index("Coverage data") + 1]
    assert upload["uses"].startswith("actions/upload-artifact@") and upload["with"]["include-hidden-files"] is True
    assert upload["with"]["name"] == "coverage-leg-${{ steps.cov.outputs.leg }}"
    union = next(s for s in cov["steps"] if s.get("with", {}).get("name") == "coverage-union")
    assert upload["with"]["overwrite"] is True and union["with"]["overwrite"] is True  # a rerun uploads the same name
    runs = [str(s.get("run", "")) for s in cov["steps"]]
    assert "uv sync --frozen --only-group coverage" in runs and "python scripts/check-coverage.py coverage.json" in runs
    assert "python scripts/check-shards.py coverage-data" in runs
    download = next(s for s in cov["steps"] if str(s.get("uses", "")).startswith("actions/download-artifact@"))
    assert download["with"] == {"pattern": "coverage-leg-*", "merge-multiple": True, "path": "coverage-data"}
    for s in python["steps"] + cov["steps"]:
        if "uses" in s:
            assert re.fullmatch(r"[\w./-]+@[0-9a-f]{40}", s["uses"]), s["uses"]


def load_semgrep():
    spec = importlib.util.spec_from_file_location("scan_semgrep", ROOT / "scripts/scan-semgrep.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_semgrep_runs_pinned_and_offline_on_every_pull_request(monkeypatch):
    """M5-44: Semgrep's open-source engine on every pull request and push to main (no paths filter, a workflow of its own
    as secrets.yml), the engine's image by digest with its version, the rules by a commit SHA, and nothing that talks
    to Semgrep's service: no `semgrep ci`, no registry config, no token, metrics and the version check off, the container
    with no network."""
    wf = load(WORKFLOWS / "semgrep.yml")
    assert set(wf["on"]) == {"push", "pull_request", "workflow_dispatch"} and wf["on"]["pull_request"] in (None, {})
    assert wf["on"]["push"] == {"branches": ["main"]}
    (job,) = wf["jobs"].values()
    assert [s.get("run") for s in job["steps"] if "run" in s] == ["python3 scripts/scan-semgrep.py"]
    for path in all_workflows():
        text = path.read_text()
        assert "SEMGREP_APP_TOKEN" not in text and "semgrep ci" not in text and "returntocorp/semgrep-action" not in text, path.name
    src = (ROOT / "scripts/scan-semgrep.py").read_text()
    assert re.search(r'^SEMGREP = "semgrep/semgrep@sha256:[0-9a-f]{64}"  # \d+\.\d+\.\d+$', src, re.M)
    assert re.search(r'^RULES_SHA = "[0-9a-f]{40}"', src, re.M)
    mod = load_semgrep()
    cmd = []
    real_run = mod.subprocess.run

    def fake_run(c, **kw):
        if c[0] == "docker":
            cmd.extend(c)
            return subprocess.CompletedProcess(c, 0, json.dumps({"results": [], "errors": []}), "")
        return real_run(c, **kw)

    monkeypatch.setattr(mod.subprocess, "run", fake_run)
    mod.scan(Path("/rules"), ["receiptdb/ledger.py"])
    i = cmd.index(mod.SEMGREP)
    docker, semgrep = cmd[:i], cmd[i + 1:]
    assert docker[:4] == ["docker", "run", "--rm", "--network"] and docker[4] == "none"
    assert semgrep[:2] == ["semgrep", "scan"]
    for flag in ("--metrics=off", "--disable-version-check", "--oss-only", "--json"):
        assert flag in semgrep, flag
    assert semgrep[semgrep.index("--config") + 1] == "/rules"  # the pinned checkout's rules, never p/... or auto
    assert semgrep.count("--config") == 1


def finding(path: str, line: int, sev: str, rule: str = "python.lang.security.probe") -> dict:
    return {"check_id": f"rules.{rule}", "path": path, "start": {"line": line}, "end": {"line": line},
            "extra": {"severity": sev, "message": "probe"}}


@pytest.mark.parametrize("sev,accepted,code", [
    ("ERROR", False, 1),  # a new High fails
    ("ERROR", True, 0),  # its baseline entry accepts it
    ("WARNING", False, 0),  # reported, never failed
    ("INFO", False, 0),
])
def test_semgrep_fails_only_on_an_error_finding_the_baseline_lacks(tmp_path, monkeypatch, capsys, sev, accepted, code):
    mod = load_semgrep()
    monkeypatch.setattr(mod, "ROOT", tmp_path)
    (tmp_path / "a.py").write_text("import os\nos.system(x)\n")
    entries = []
    if accepted:
        entries = [{"rule": "python.lang.security.probe", "_file": "b.toml",
                    "at": [{"path": "a.py", "match": mod.fingerprint("a.py", 2, 2)}]}]
    assert mod.report({"results": [finding("a.py", 2, sev)], "errors": []}, entries, 1) == code
    out = capsys.readouterr().out
    assert ("1 ERROR finding(s) not in the baseline" in out) == bool(code)


def test_a_semgrep_fingerprint_follows_the_code_not_the_line(tmp_path, monkeypatch, capsys):
    """A moved match keeps its entry (whitespace aside); an edited one is new, and the entry it leaves is stale."""
    mod = load_semgrep()
    monkeypatch.setattr(mod, "ROOT", tmp_path)
    (tmp_path / "a.py").write_text("os.system(x)\n")
    entry = {"rule": "python.lang.security.probe", "_file": "b.toml", "at": [{"path": "a.py", "match": mod.fingerprint("a.py", 1, 1)}]}
    (tmp_path / "a.py").write_text("\n\n    os.system(x)  \n")
    assert mod.report({"results": [finding("a.py", 3, "ERROR")], "errors": []}, [entry], 1) == 0
    (tmp_path / "a.py").write_text("os.system(y)\n")
    assert mod.report({"results": [finding("a.py", 1, "ERROR")], "errors": []}, [entry], 1) == 1
    assert "stale (b.toml)" in capsys.readouterr().out


def test_an_expired_semgrep_entry_is_not_applied(tmp_path, capsys):
    mod = load_semgrep()
    f = tmp_path / "b.toml"
    f.write_text('[[accept]]\nrule = "r"\nexpires = 2026-01-01\nat = []\n')
    assert mod.load_baselines([f], datetime.date(2026, 1, 2)) == []
    assert "expired (b.toml)" in capsys.readouterr().out
    assert len(mod.load_baselines([f], datetime.date(2026, 1, 1))) == 1


def test_semgrep_scans_the_shipped_code_and_not_the_tests():
    mod = load_semgrep()
    for path in ("receiptdb/ledger.py", "clients/typescript/src/index.ts", "Dockerfile", ".github/workflows/ci.yml",
                 "scripts/scan-trivy.sh", "docker-compose.yml"):
        assert mod.SCANNED.search(path) and not mod.NOT_SCANNED.search(path), path
    for path in ("tests/test_api.py", "ee/tests/test_rbac.py", "clients/typescript/test/client.test.ts", "bench/run.py",
                 "internal/audit/repro/conftest.py", "deploy/helm/receiptdb/templates/deployment.yaml"):
        assert mod.NOT_SCANNED.search(path), path
    assert "python/sqlalchemy/" in mod.RULES_LEFT_OUT


def test_our_psycopg_rule_is_mounted_at_error():
    """Fable's read of M5-44: the SQLAlchemy directory is left out, but its raw-query patterns are generic and the only
    ERROR-severity SQL rule, so they run as ours: every built-SQL form at ERROR, psycopg's literal-template composition
    excepted, copied beside the pinned rules."""
    mod = load_semgrep()
    rule, = yaml.safe_load((mod.LOCAL_RULES / "psycopg.yaml").read_text())["rules"]
    assert rule["id"] == "psycopg-execute-built-sql" and rule["severity"] == "ERROR" and rule["languages"] == ["python"]
    text = (mod.LOCAL_RULES / "psycopg.yaml").read_text()
    for form in ("$CONN.execute($SQL + ..., ...)", "$CONN.execute($SQL % (...), ...)", "$CONN.execute($SQL.format(...), ...)",
                 '$CONN.execute(f"...{...}...", ...)'):
        assert form in text, form
    assert 'pattern-not: $CONN.execute(sql.SQL("...").format(...), ...)' in text
    assert "LOCAL_RULES.glob" in (ROOT / "scripts/scan-semgrep.py").read_text()


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("path", [p for p in (WORKFLOWS / "release.yml", TEMPLATE) if p.exists()], ids=lambda p: p.parent.name)
@pytest.mark.parametrize("tag,ok,minor,candidate", [
    ("1.0.0-rc.1", True, "1.0", "true"),
    ("1.0.0", True, "1.0", "false"),
    ("1.4.2", True, "1.4", "false"),
    ("1.0.0rc1", False, None, None),  # the tag is semver; only the wheel is PEP 440's
    ("1.0.0-beta.1", False, None, None),
])
def test_the_release_workflows_read_a_candidate(tmp_path, path, tag, ok, minor, candidate):
    """Decision 98 (D): one source string, `1.0.0-rc.N`, in the tag, `_version.py` and package.json; a candidate's
    minor is still X.Y (its X.Y image tag is switched off), and it is marked so the later jobs publish a pre-release."""
    wf = yaml.safe_load(path.read_text())
    (step,) = [s for s in wf["jobs"]["verify"]["steps"] if s.get("id") == "v"]
    for f, text in {"receiptdb/_version.py": f'__version__ = "{tag}"\n', "ee/receiptdb_ee/_version.py": f'__version__ = "{tag}"\n',
                    "clients/typescript/package.json": json.dumps({"version": tag}), "CHANGELOG.md": f"## [{tag}] — 2026-11-27\n",
                    "ee/receiptdb_ee/license.py": 'PUBLIC_KEY_B64 = "abc"\n',
                    "deploy/helm/receiptdb/Chart.yaml": f'name: receiptdb\nversion: {tag}\nappVersion: "{tag}"\n'}.items():
        (tmp_path / f).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / f).write_text(text)
    out = tmp_path / "out"
    env = {**os.environ, "GITHUB_REF_NAME": f"v{tag}", "GITHUB_OUTPUT": str(out),
           "PATH": f"{Path(sys.executable).parent}:{os.environ['PATH']}"}  # `python` as the runner has it
    r = subprocess.run(["bash", "-eo", "pipefail", "-c", step["run"]], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60)
    assert (r.returncode == 0) == ok, r.stdout + r.stderr
    if ok:
        got = dict(line.split("=", 1) for line in out.read_text().splitlines())
        assert (got["version"], got["minor"], got["candidate"]) == (tag, minor, candidate)
    jobs = path.read_text()
    assert "enable=${{ needs.verify.outputs.candidate != 'true' }}" in jobs  # no X.Y image tag for a candidate
    assert 'needs.verify.outputs.candidate }}" = true ]' in jobs  # a GitHub pre-release
    if "npm publish" in jobs:
        assert "--tag \"$DIST_TAG\"" in jobs and "'next'" in jobs
    npm = yaml.safe_load(jobs)["jobs"].get("npm")
    if npm and path == TEMPLATE:  # the Community release: trusted publishing, never a token (no NPM_TOKEN to leak)
        assert npm["environment"] == "npm" and npm["permissions"] == {"contents": "read", "id-token": "write"}
        assert "secrets." not in yaml.safe_dump(npm)
        node = next(st for st in npm["steps"] if "setup-node" in st.get("uses", ""))
        assert int(str(node["with"]["node-version"])) >= 24  # its npm 11: trusted publishing needs 11.5.1
        publish = next(st for st in npm["steps"] if "npm publish" in st.get("run", ""))
        assert publish["if"] == "vars.NPM_TRUSTED_PUBLISHING == 'true'"


@pytest.mark.skipif(not TEMPLATE.exists(), reason="no scripts/community/ in this tree (the Community export)")
def test_the_community_image_names_its_licence_and_description():
    """RC1's public-surface checklist: `docker inspect` of the Community image shows the licence and the package's
    one description (pyproject.toml's), not whatever GitHub detects for the repository."""
    import tomllib
    wf = yaml.safe_load(TEMPLATE.read_text())
    (meta,) = [s for s in wf["jobs"]["image"]["steps"] if s.get("id") == "meta"]
    labels = dict(line.split("=", 1) for line in meta["with"]["labels"].strip().splitlines())
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    assert labels["org.opencontainers.image.licenses"] == project["license"]  # the licence, by its one definition (an SPDX expression, as the label wants)
    assert labels["org.opencontainers.image.description"] == project["description"]
    assert labels["org.opencontainers.image.documentation"].startswith("https://github.com/counterfoillabs/receiptdb/")


@pytest.mark.skipif(not TEMPLATE.exists(), reason="no scripts/community/ in this tree (the Community export)")
def test_the_community_release_publishes_the_packages_after_the_image():
    """The pre-RC1 rehearsal (2026-11-27): PyPI and npm take no version twice, so they publish only once every
    repeatable push (the image, and the chart once it has a job) has succeeded; a failed push then stops the release
    before anything irreversible, and a re-run of the tag publishes the lot."""
    jobs = yaml.safe_load(TEMPLATE.read_text())["jobs"]
    repeatable = {"image", "chart"} & set(jobs)
    for name in ("python", "npm"):
        needs = jobs[name]["needs"]
        assert repeatable <= set([needs] if isinstance(needs, str) else needs), name


def chart_workflows() -> list[Path]:
    """The release workflows that publish the chart (M6-35): the Community template here, its release.yml in the export."""
    return [p for p in (WORKFLOWS / "release.yml", TEMPLATE) if p.exists() and "chart" in load(p)["jobs"]]


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("path", chart_workflows(), ids=lambda p: p.parent.name)
@pytest.mark.parametrize("chart,ok", [
    ('version: 1.0.0\nappVersion: "1.0.0"\n', True),
    ('version: 0.6.0\nappVersion: "1.0.0"\n', False),  # bump-version.sh left the chart behind
    ('version: 1.0.0\nappVersion: "0.6.0"\n', False),
    ('version: 1.0.0-rc.1\nappVersion: "1.0.0"\n', False),
])
def test_the_community_release_refuses_a_chart_at_another_version(tmp_path, path, chart, ok):
    """M6-35: the chart the Community release publishes carries the tag as its version and appVersion, or verify fails
    before anything is published."""
    (step,) = [s for s in load(path)["jobs"]["verify"]["steps"] if s.get("id") == "v"]
    tag = "1.0.0"
    for f, text in {"receiptdb/_version.py": f'__version__ = "{tag}"\n', "clients/typescript/package.json": json.dumps({"version": tag}),
                    "CHANGELOG.md": f"## [{tag}] — 2026-11-27\n", "deploy/helm/receiptdb/Chart.yaml": "name: receiptdb\n" + chart}.items():
        (tmp_path / f).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / f).write_text(text)
    env = {**os.environ, "GITHUB_REF_NAME": f"v{tag}", "GITHUB_OUTPUT": str(tmp_path / "out")}
    r = subprocess.run(["bash", "-eo", "pipefail", "-c", step["run"]], cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60)
    assert (r.returncode == 0) == ok, r.stdout + r.stderr
    if not ok:
        assert "version and appVersion must both be 1.0.0" in r.stdout


@pytest.mark.parametrize("path", chart_workflows(), ids=lambda p: p.parent.name)
def test_the_community_release_publishes_the_chart_beside_the_image(path):
    """M6-35: a chart job packages the chart and pushes it to ghcr.io/<owner>/charts with the kind job's Helm (by hash),
    the release waits for it and attaches it, and the notes name the install."""
    wf = load(path)
    job = wf["jobs"]["chart"]
    assert job["needs"] == ["verify", "test", "image"] and "chart" in wf["jobs"]["release"]["needs"]  # never before its image
    run = "\n".join(s.get("run", "") for s in job["steps"])
    assert "KIND_TOOLS=helm scripts/kind-tools.sh" in run
    assert 'helm package deploy/helm/receiptdb --destination dist' in run
    assert 'helm push "dist/receiptdb-$V.tgz" "oci://ghcr.io/$owner/charts"' in run
    assert "--password-stdin" in run and "secrets.GITHUB_TOKEN" in str(job)
    assert any(s.get("with", {}).get("name") == "chart" for s in job["steps"])
    assert "helm install receiptdb oci://ghcr.io/%s/charts/receiptdb --version %s" in path.read_text()
    assert 'dir=$(KIND_TOOLS=helm scripts/kind-tools.sh) && echo "$dir"' in run  # a failed fetch stops the job


@pytest.mark.parametrize("path", chart_workflows(), ids=lambda p: p.parent.name)
def test_the_chart_is_signed_by_digest_and_verified_as_the_jobs_last_step(path):
    """Decision 116 (c), design section 2's note for the chart: the chart job mints its own token, logs Docker in with
    the image job's pin (cosign reads Docker's credentials), takes the digest from `helm push`, signs it (one manifest,
    no --recursive) and verifies by digest and by tag with this workflow's identity and GitHub's issuer, last."""
    wf = load(path)
    job = wf["jobs"]["chart"]
    assert job["permissions"] == {"contents": "read", "packages": "write", "id-token": "write"}
    steps = job["steps"]
    uses = [s.get("uses", "") for s in steps]
    (login,) = [i for i, u in enumerate(uses) if u.startswith("docker/login-action@")]
    assert uses[login] == next(s["uses"] for s in wf["jobs"]["image"]["steps"] if s.get("uses", "").startswith("docker/login-action@"))
    assert steps[login]["with"]["registry"] == "ghcr.io"
    push = next(i for i, s in enumerate(steps) if s.get("id") == "push")
    assert login < push
    assert 'sed -n \'s/^Digest: //p\'' in steps[push]["run"] and '[[ $digest =~ ^sha256:[0-9a-f]{64}$ ]]' in steps[push]["run"]
    assert 'echo "digest=$digest" >> "$GITHUB_OUTPUT"' in steps[push]["run"]
    installer = uses.index("sigstore/cosign-installer@881c63bd87e38389154debd8331404ce7ca8a3ab")
    assert installer > push
    sign, verify = steps[installer + 1], steps[installer + 2]
    assert sign["env"]["DIGEST"] == verify["env"]["DIGEST"] == "${{ steps.push.outputs.digest }}"
    assert '[[ $DIGEST =~ ^sha256:[0-9a-f]{64}$ ]]' in sign["run"]
    assert 'cosign sign --yes "ghcr.io/$owner/charts/receiptdb@$DIGEST"' in sign["run"]
    assert "--recursive" not in sign["run"] and ":$V" not in sign["run"]  # never by tag
    assert "tr '[:upper:]' '[:lower:]'" in sign["run"]
    run = verify["run"]
    assert "[[ $GITHUB_REF == refs/tags/v* ]]" in run
    assert "issuer=https://token.actions.githubusercontent.com" in run
    assert 'identity="https://github.com/$GITHUB_REPOSITORY/.github/workflows/release.yml@$GITHUB_REF"' in run
    assert 'cosign verify "$chart@$DIGEST" --certificate-identity "$identity" --certificate-oidc-issuer "$issuer"' in run
    assert 'cosign verify "$chart:$V" --certificate-identity "$identity" --certificate-oidc-issuer "$issuer"' in run
    assert steps[installer + 3:] == []  # the verify is the job's last step
    assert "continue-on-error" not in str(job)


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
@pytest.mark.parametrize("path", chart_workflows(), ids=lambda p: p.parent.name)
@pytest.mark.parametrize("pushed,ref,ok", [
    ("Pushed: ghcr.io/x/charts/receiptdb:1.0.0\nDigest: sha256:" + "ab" * 32, "refs/tags/v1.0.0", True),
    ("Pushed: ghcr.io/x/charts/receiptdb:1.0.0", "refs/tags/v1.0.0", False),  # no Digest: line
    ("Pushed: ghcr.io/x/charts/receiptdb:1.0.0\nDigest: sha256:abc", "refs/tags/v1.0.0", False),  # not 64 hex
    ("Pushed: ghcr.io/x/charts/receiptdb:1.0.0\nDigest: sha256:" + "ab" * 32, "refs/heads/main", False),  # not a tag
])
def test_the_chart_steps_sign_the_pushed_digest_and_verify_it(tmp_path, path, pushed, ref, ok):
    """The push, sign and verify steps under bash with stand-in `helm` and `cosign`: the digest read from `helm push`'s
    output (a missing or malformed one refused before cosign runs), signed by digest under the lowercased owner, then
    verified by digest and by tag with the exact identity and issuer; a run off a tag is refused before a verify."""
    steps = load(path)["jobs"]["chart"]["steps"]
    push = next(s for s in steps if s.get("id") == "push")
    sign, verify = (next(s for s in steps if s.get("name", "").startswith(p)) for p in ("Sign the chart", "Verify the chart"))
    bindir = tmp_path / "bin"
    bindir.mkdir()
    log = tmp_path / "cosign.log"
    (bindir / "helm").write_text(f"""#!/bin/bash
case "$1" in
  push) printf '{pushed}\\n' ;;
  show) echo 'appVersion: 1.0.0' ;;
esac
""")
    (bindir / "cosign").write_text(f'#!/bin/bash\nprintf "%s\\037" "$@" >> "{log}"\necho >> "{log}"\n')
    for f in ("helm", "cosign"):
        (bindir / f).chmod(0o755)
    (tmp_path / "dist").mkdir()
    (tmp_path / "dist/receiptdb-1.0.0.tgz").write_text("")
    out = tmp_path / "out"
    env = {**os.environ, "PATH": f"{bindir}:{os.environ['PATH']}", "GITHUB_REPOSITORY": "counterfoillabs/receiptdb",
           "GITHUB_REPOSITORY_OWNER": "CounterfoilLabs", "GITHUB_REF": ref, "GITHUB_ACTOR": "a", "GITHUB_OUTPUT": str(out),
           "V": "1.0.0", "TOKEN": "t"}

    def run(step, **extra):
        return subprocess.run(["bash", "-eo", "pipefail", "-c", step["run"]], cwd=tmp_path, env={**env, **extra},
                              capture_output=True, text=True, timeout=60)

    r = run(push)
    if r.returncode:
        assert not ok and "gave no chart digest" in r.stdout and not log.exists()
        return
    digest = dict(line.split("=", 1) for line in out.read_text().splitlines())["digest"]
    assert digest == "sha256:" + "ab" * 32
    r = run(sign, DIGEST="sha256:abc")
    assert r.returncode == 1 and "no chart digest" in r.stdout and not log.exists()
    assert run(sign, DIGEST=digest).returncode == 0
    r = run(verify, DIGEST=digest)
    assert (r.returncode == 0) == ok, r.stdout + r.stderr
    calls = [line.split("\037")[:-1] for line in log.read_text().splitlines()]
    chart = "ghcr.io/counterfoillabs/charts/receiptdb"
    assert calls[0] == ["sign", "--yes", f"{chart}@{digest}"]
    if not ok:
        assert len(calls) == 1 and "not a tag" in r.stdout
        return
    identity = f"https://github.com/counterfoillabs/receiptdb/.github/workflows/release.yml@{ref}"
    issuer = "https://token.actions.githubusercontent.com"
    assert calls[1:] == [["verify", f"{chart}@{digest}", "--certificate-identity", identity, "--certificate-oidc-issuer", issuer],
                         ["verify", f"{chart}:1.0.0", "--certificate-identity", identity, "--certificate-oidc-issuer", issuer]]
    page = (ROOT / "docs/verifying-releases.md").read_text()  # the chart's command, beside the image's (one definition)
    assert f"cosign verify ghcr.io/counterfoillabs/charts/receiptdb:{current_version()} \\" in page
    assert f"--certificate-identity https://github.com/counterfoillabs/receiptdb/.github/workflows/release.yml@refs/tags/v{current_version()} \\" in page
    assert f"--certificate-oidc-issuer {issuer}" in page


@pytest.mark.skipif(shutil.which("bash") is None, reason="needs bash")
def test_kind_tools_refuses_an_unknown_selection(tmp_path):
    """M6-35: KIND_TOOLS is `all` (the kind job) or `helm` (the chart job); anything else is refused before a download."""
    r = subprocess.run(["bash", str(ROOT / "scripts/kind-tools.sh"), str(tmp_path)], env={**os.environ, "KIND_TOOLS": "kind"},
                       capture_output=True, text=True, timeout=60)
    assert r.returncode == 2 and "all or helm" in r.stderr and not list(tmp_path.iterdir())


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
@pytest.mark.parametrize("shape,ok", [
    ("changelog", True),              # #309: the CHANGELOG commit's run, legs and all, reads the code it equals
    ("changelog-then-docs", True),    # the same, and a docs commit after it has its `reference` run read
    ("later-red", False),             # the later run is red too: the code commit's run is read and refused
    ("later-in-progress", False),     # the later run hasn't finished: not a read
    ("later-without-legs", False),    # the later run is `reference` alone: no legs ran on the code
    ("code-in-progress", False),      # the code commit's own run hasn't finished: wait for it, never read past it
    ("main-side", False),             # a green run on main's commit the merge brought: main's code tree, not the branch's
])
def test_the_merge_script_reads_a_later_green_run_of_a_red_code_commits_tree(tmp_path, shape, ok):
    """#309: the code commit's run failed only `changelog`; the next commit added the CHANGELOG line alone and its run
    was green with every job. That run is of the code commit's tree outside docs/ and CHANGELOG.md, legs and all, so it
    reads the code. A run that is red, unfinished, without legs or of another code tree does not."""
    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "-q", "--bare", str(remote))
    repo = scratch(tmp_path)
    git(repo, "branch", "-M", "main")
    git(repo, "remote", "add", "origin", str(remote))
    git(repo, "checkout", "-qb", "b")
    code = commit(repo, "receiptdb/x.py")
    red = {"status": "completed", "jobs": green()["jobs"] + [{"name": "changelog", "conclusion": "failure"}]}
    docs_run = {"status": "completed", "jobs": [{"name": "reference", "conclusion": "success"},
                                                 {"name": PY17, "conclusion": "skipped"}]}
    lists = {code: [{"databaseId": 5, "status": "in_progress" if shape == "code-in-progress" else "completed",
                     "conclusion": "" if shape == "code-in-progress" else "failure"}]}
    views = {5: red, 6: green(), 7: docs_run}
    if shape == "main-side":
        git(repo, "checkout", "-q", "main")
        later = commit(repo, "CHANGELOG.md")
        git(repo, "checkout", "-q", "b")
        git(repo, "merge", "-q", "--no-ff", "-m", "Merge main", "main")
    else:
        later = commit(repo, "CHANGELOG.md")
    status, view = {"later-red": ("completed", red), "later-in-progress": ("in_progress", green(status="in_progress")),
                    "later-without-legs": ("completed", docs_run)}.get(shape, ("completed", green()))
    lists[later] = [{"databaseId": 6, "status": status, "conclusion": "success" if status == "completed" else ""}]
    views[6] = view
    docs = None
    if shape == "changelog-then-docs":
        docs = commit(repo, "docs/a.md")
        lists[docs] = [{"databaseId": 7, "status": "completed", "conclusion": "success"}]
    tip = git(repo, "rev-parse", "HEAD")
    assert git(repo, "diff", "--name-only", code, tip, "--", ".", ":!docs", ":!CHANGELOG.md") == ""
    git(repo, "checkout", "-q", "main")
    git(repo, "push", "-q", "origin", "main", "b")
    lists.setdefault(tip, []).extend(read_green())
    gh = fixtures(tmp_path, lists, views)
    r = subprocess.run(["bash", str(MERGE_ITEM), "b"], cwd=repo, env={**os.environ, **GIT_IDENTITY, **gh},
                       capture_output=True, text=True, timeout=60)
    assert (r.returncode == 0) == ok, r.stdout + r.stderr
    assert ("Merged b" in r.stdout) == ok
    assert (f"{code[:7]}'s CI run is red; {later[:7]} has its code tree" in r.stderr) == ok, r.stderr
    if ok:
        assert f"CI run 6 for {later[:7]}: every job green" in r.stdout
        assert "CI run 5 for" not in r.stdout
        assert ("CI run 7 for" in r.stdout) == bool(docs)
    elif shape == "code-in-progress":
        assert f"CI run 5 for {code[:7]} is in_progress: wait for it" in r.stderr, r.stderr
    elif shape == "later-in-progress":  # the later run may yet read the code: wait for it, not the red run's reason
        assert f"CI run 6 for {later[:7]} has {code[:7]}'s code tree and is in_progress: wait for it" in r.stderr, r.stderr
        assert "not green" not in r.stderr
    else:
        assert f"CI run 5 for {code[:7]} is not green" in r.stderr and "changelog: failure" in r.stderr, r.stderr
        assert "CI run 6" not in r.stdout + r.stderr  # the later run is never read in its place


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
@pytest.mark.parametrize("conclusion,jobs", [
    ("startup_failure", []),  # ci.yml didn't parse: the run completed with no jobs
    ("success", []),          # no jobs is never "every job green", whatever the conclusion says
    ("failure", [{"name": PY17, "conclusion": "success"}]),  # the run's own conclusion is read, not only its jobs
])
def test_the_merge_script_refuses_a_run_that_completed_without_green_jobs(tmp_path, conclusion, jobs):
    repo = scratch(tmp_path)
    sha = git(repo, "rev-parse", "HEAD")
    gh = fixtures(tmp_path, {sha: [{"databaseId": 5, "status": "completed", "conclusion": conclusion}]},
                  {5: {"status": "completed", "jobs": jobs}})
    r = subprocess.run(["bash", str(MERGE_ITEM), "--check", sha], cwd=repo, env={**os.environ, **gh}, capture_output=True, text=True)
    assert r.returncode != 0 and "every job green" not in r.stdout, r.stdout + r.stderr
    assert f"CI run 5 for {sha[:7]} is not green" in r.stderr, r.stderr


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
@pytest.mark.parametrize("shape,ok", [
    ("docs-on-top", True),        # the merge of main's run has legs; a docs commit after it runs `reference` alone
    ("docs-on-top-red", False),   # the merge's run is red: its reason refuses, not the docs run's skipped legs
])
def test_the_merge_script_reads_past_a_docs_run_to_the_run_with_legs(tmp_path, shape, ok):
    """#293 with a docs commit on top: the newest commit with the code's tree has only a `reference` run, which is no
    read of the code; the merge of main's run, legs and all, is. Fail-closed: red, it is what refuses."""
    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "-q", "--bare", str(remote))
    repo = scratch(tmp_path)
    git(repo, "branch", "-M", "main")
    git(repo, "remote", "add", "origin", str(remote))
    git(repo, "checkout", "-qb", "b")
    code = commit(repo, "receiptdb/x.py")
    git(repo, "checkout", "-q", "main")
    commit(repo, "site/index.html")
    git(repo, "checkout", "-q", "b")
    git(repo, "merge", "-q", "--no-ff", "-m", "Merge main", "main")
    merge = git(repo, "rev-parse", "HEAD")
    docs = commit(repo, "docs/a.md")
    git(repo, "checkout", "-q", "main")
    git(repo, "push", "-q", "origin", "main", "b")
    docs_run = {"status": "completed", "jobs": [{"name": "reference", "conclusion": "success"},
                                                 {"name": PY17, "conclusion": "skipped"}]}
    lists = {merge: [{"databaseId": 5, "status": "completed", "conclusion": "success" if ok else "failure"}],
             docs: [{"databaseId": 6, "status": "completed", "conclusion": "success"}] + read_green()}
    gh = fixtures(tmp_path, lists, {5: green() if ok else green(python="failure"), 6: docs_run})
    r = subprocess.run(["bash", str(MERGE_ITEM), "b"], cwd=repo, env={**os.environ, **GIT_IDENTITY, **gh},
                       capture_output=True, text=True, timeout=60)
    assert (r.returncode == 0) == ok, r.stdout + r.stderr
    assert f"{code[:7]} has no CI run; {merge[:7]} has its code tree and a run" in r.stderr, r.stderr
    if ok:
        assert f"CI run 5 for {merge[:7]}: every job green" in r.stdout and f"CI run 6 for {docs[:7]}: every job green" in r.stdout
    else:
        assert f"CI run 5 for {merge[:7]} is not green" in r.stderr and f"{PY17}: failure" in r.stderr, r.stderr


@pytest.mark.skipif(not (MERGE_ITEM.exists() and all(shutil.which(t) for t in ("git", "bash", "jq"))), reason="needs the merge script, git, bash and jq")
def test_a_gh_failure_while_finding_the_code_run_stops_the_gate(tmp_path):
    """A gh that fails is not "no run" or "red": the gate says so and stops."""
    remote = tmp_path / "remote.git"
    git(tmp_path, "init", "-q", "--bare", str(remote))
    repo = scratch(tmp_path)
    git(repo, "branch", "-M", "main")
    git(repo, "remote", "add", "origin", str(remote))
    git(repo, "checkout", "-qb", "b")
    commit(repo, "receiptdb/x.py")
    git(repo, "checkout", "-q", "main")
    git(repo, "push", "-q", "origin", "main", "b")
    gh = fixtures(tmp_path)
    (tmp_path / "ghfix" / "bin" / "gh").write_text("#!/bin/sh\necho 'gh: HTTP 502' >&2\nexit 1\n")
    r = subprocess.run(["bash", str(MERGE_ITEM), "b"], cwd=repo, env={**os.environ, **GIT_IDENTITY, **gh},
                       capture_output=True, text=True, timeout=60)
    assert r.returncode != 0 and "Merged b" not in r.stdout, r.stdout + r.stderr
    assert "gh failed listing the CI runs for" in r.stderr, r.stderr
