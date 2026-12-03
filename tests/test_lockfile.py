"""`uv.lock`, the one lock the Makefile and the images install from (M5-04 piece 1, decision 66 (b); the design is
`internal/roadmap/m5-04-design.md`, section 1). No database.

What it holds: the lock is current; it names no Enterprise package, and Enterprise's dependencies are inside the
`server` extra's locked closure, so `--no-deps` on top leaves nothing missing; the Dockerfiles install from the lock
and nothing else, on bases pinned by digest; for every extra set an image, CI or the Makefile installs, what
`uv export` lists is what `uv sync --frozen` installs (ER-2: nothing dropped between the SBOM's source and the
install); and `scripts/check-image-lock.py` passes against a locally built image and fails on any difference.
The tests that run `uv` skip without it, and the image's without Docker, each naming why.
"""

import importlib.util
import os
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
from packaging.markers import default_environment
from packaging.requirements import Requirement

ROOT = Path(__file__).resolve().parents[1]
UV = shutil.which("uv")
needs_uv = pytest.mark.skipif(UV is None, reason="needs uv on the path (brew install uv, or pipx install uv)")
ENTERPRISE = re.compile(r"receiptdb[_-]ee", re.I)
HAS_EE = (ROOT / "ee/pyproject.toml").exists()  # the Community export has no ee/
BENCH_SETUP = ROOT / "bench/setup-server.sh"


def load_checker():
    spec = importlib.util.spec_from_file_location("check_image_lock", ROOT / "scripts/check-image-lock.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


chk = load_checker()


def linux(env: dict) -> dict:
    return env | {"sys_platform": "linux", "platform_system": "Linux", "os_name": "posix"}


def test_the_lock_is_current():
    if UV is None:
        pytest.skip("needs uv on the path (brew install uv, or pipx install uv)")
    r = subprocess.run([UV, "lock", "--check", "--offline"], cwd=ROOT, capture_output=True, text=True, timeout=60)
    assert r.returncode == 0, "uv.lock is stale: run make lock and commit it\n" + r.stderr[-2000:]


def test_the_lock_names_no_enterprise_package():
    text = (ROOT / "uv.lock").read_text()
    assert not ENTERPRISE.search(text)
    lock = tomllib.loads(text)
    assert {p["name"] for p in lock["package"]} >= {"receiptdb", "fastapi", "torch"}
    # one universal lock, Linux and macOS (pyproject.toml's [tool.uv] environments); torch from the CPU index on Linux
    torch = [p for p in lock["package"] if p["name"] == "torch"]
    sources = {p["source"].get("registry") for p in torch}
    assert sources == {"https://pypi.org/simple", "https://download.pytorch.org/whl/cpu"}, sources
    assert all("nvidia" not in p["name"] for p in lock["package"])
    # the Semantic Kernel extra forks mcp (it pins mcp<2) instead of the lock failing
    mcp = sorted(int(p["version"].split(".")[0]) for p in lock["package"] if p["name"] == "mcp")
    assert mcp[0] < 2 <= mcp[-1], mcp


@needs_uv
@pytest.mark.skipif(not HAS_EE, reason="no ee/ in this tree (the Community export)")
def test_enterprise_dependencies_are_inside_the_server_closure():
    ee = tomllib.loads((ROOT / "ee/pyproject.toml").read_text())["project"]["dependencies"]
    lines = chk.export_lines(["server"])
    for env in (default_environment(), linux(default_environment())):
        locked = chk.locked_set(lines, env)
        for dep in map(Requirement, ee):
            name = chk.normalise(dep.name)
            if name == "receiptdb":  # the project itself: what it asks for is the server extra this set is
                assert dep.extras <= {"server"}, dep
                continue
            assert name in locked, f"{dep} is outside the server extra's locked closure: add it to the lock"
            assert dep.specifier.contains(locked[name], prereleases=True), (dep, locked[name])
            for extra in dep.extras:  # pyjwt[crypto] brings cryptography, which Enterprise also names
                assert "cryptography" in locked, (dep, extra)


def dockerfiles() -> list[Path]:
    return [ROOT / "Dockerfile"] + ([ROOT / "ee/Dockerfile"] if HAS_EE else [])


def test_the_third_party_images_the_kit_and_the_chart_pull_are_pinned_by_digest():
    """GB-20: as the Dockerfiles' bases are. The kit's PostgreSQL is the digest CI's tests run (one definition:
    .github/service-images.txt's pgvector:pg17 line, which moves it), and the chart's Presidio analyzer has a digest
    for its tag (pii.analyzer.image.digest). Read as text: the supply-chain job has no YAML parser."""
    kit = (ROOT / "deploy/quickstart/docker-compose.yml").read_text()
    images = re.findall(r"^\s*image:\s*(\S+)", kit, re.M)
    third_party = [i for i in images if not i.startswith("${")]  # the ReceiptDB image is the user's choice of release
    assert third_party and all(re.search(r"@sha256:[0-9a-f]{64}$", i) for i in third_party), images
    tested = [line for line in (ROOT / ".github/service-images.txt").read_text().splitlines()
              if line.startswith("pgvector/pgvector:pg17@")]
    assert third_party == tested, (third_party, tested)
    values = (ROOT / "deploy/helm/receiptdb/values.yaml").read_text()
    analyzer = values[values.index("\n  analyzer:"):values.index("\n  scanJob:")]
    assert re.search(r'^      tag: "[0-9.]+"', analyzer, re.M), analyzer
    assert re.search(r'^      digest: "sha256:[0-9a-f]{64}"', analyzer, re.M), analyzer


def test_the_dev_compose_and_the_benchmarks_pull_the_images_ci_pins():
    """GB-20's follow-up: the repository's own compose files (`make up`, bench/run-all.sh's passes) and the fault
    harness (bench/faults/) pull each third-party image at the digest CI's tests run, the line of
    .github/service-images.txt that moves it, so a benchmark measures the database the suite tested."""
    pinned = {line for line in (ROOT / ".github/service-images.txt").read_text().splitlines()
              if line and not line.startswith("#")}
    refs = []
    for compose in sorted(ROOT.glob("docker-compose*.yml")) + [ROOT / "bench/faults/pair.compose.yml"]:
        for ref in re.findall(r"^\s*image:\s*(\S+)", compose.read_text(), re.M):
            refs.append((compose.name, re.sub(r"^\$\{\w+:-(.*)\}$", r"\1", ref)))  # ${HA_IMAGE:-default}: the default
    for harness in ("bench/faults/pair.py", "bench/faults/stack.py"):
        refs += [(harness, ref) for ref in re.findall(r'^\w*IMAGE = "([^"]+)"', (ROOT / harness).read_text(), re.M)]
    assert len(refs) >= 24, refs
    for where, ref in refs:
        assert ref in pinned, f"{where}: {ref} is not a line of .github/service-images.txt (pinned by digest)"


@pytest.mark.parametrize("path", dockerfiles(), ids=lambda p: str(p.relative_to(ROOT)))
def test_the_dockerfiles_install_from_the_lock_only(path):
    text = re.sub(r"\\\n", " ", re.sub(r"(?m)^\s*#.*\n", "", path.read_text()))  # comments out
    froms = re.findall(r"^FROM (\S+)", text, re.M)
    assert froms and all(re.search(r"@sha256:[0-9a-f]{64}$", f) for f in froms), froms
    for line in text.splitlines():
        if "pip install" in line:  # only receiptdb-ee on top of the lock's set, without resolving anything
            assert re.search(r"uv pip install .*--no-deps \./ee", line), line
    syncs = [line for line in text.splitlines() if "uv sync" in line]
    assert len(syncs) == 2 and all("--frozen" in s for s in syncs), syncs
    final = text[text.rindex("\nFROM "):]  # the final stage: no uv, the environment copied in
    assert not re.search(r"\buv\b", final), final
    assert "COPY --from=build /app/.venv /app/.venv" in final and "USER receipt" in final
    # the base's own pip removed, as root, before the user switch: no pip anywhere in the image (ET-2)
    assert re.search(r"^RUN (?:[^\s=]+=\S+ )*python -m pip uninstall -y", final, re.M), final
    assert final.index("pip uninstall") < final.index("USER receipt")
    assert 'CMD ["receipt", "serve", "--host", "0.0.0.0", "--port", "8321"]' in final
    extras, ee = chk.dockerfile_install(path)
    assert {"server", "otel", "pdf", "office"} <= set(extras) and ee == (path.parent.name == "ee")


@needs_uv
@pytest.mark.parametrize("path", dockerfiles(), ids=lambda p: str(p.relative_to(ROOT)))
def test_the_images_lock_no_numpy(path):
    """The server images' extras lock no numpy (M5-34, Fable's design read): the batch writer's vector path takes
    numpy where it is installed and the standard library's fallback in the image, until `bench.api_load`'s batch
    route against the image decides whether the `server` extra should carry it (about 40 MB installed)."""
    extras, _ = chk.dockerfile_install(path)
    lines = chk.export_lines(list(extras))
    for env in (default_environment(), linux(default_environment())):
        assert "numpy" not in chk.locked_set(lines, env), (path.name, extras)


def install_sets() -> list[tuple[str, tuple[str, ...], tuple[str, ...]]]:
    """Every extra set the images, CI's workflows and the Makefile install, read from where each is defined."""
    found: dict[tuple, str] = {}
    for path in dockerfiles():
        extras, _ = chk.dockerfile_install(path)
        found.setdefault((tuple(sorted(extras)), ()), str(path.relative_to(ROOT)))
    workflows = sorted((ROOT / ".github/workflows").glob("*.yml")) + sorted(ROOT.glob("scripts/community/release.yml"))
    makefile = re.sub(r"\\\n", " ", (ROOT / "Makefile").read_text())
    sync = re.search(r"^SYNC = (.*)$", makefile, re.M)
    sources = [(p, p.read_text()) for p in workflows]
    sources.append((ROOT / "Makefile", makefile.replace("$(SYNC)", "uv sync" if sync else "$(SYNC)")))
    sources.append((BENCH_SETUP, BENCH_SETUP.read_text()))  # the benchmark servers' app role (ET-3)
    for path, text in sources:
        for line in text.splitlines():  # no workflow installs with pip since piece 2 (tests/test_workflows.py)
            if "uv sync" in line:
                extras = tuple(sorted(re.findall(r"--extra[ =]([a-z0-9-]+)", line)))
                groups = tuple(sorted(re.findall(r"--group[ =]([a-z0-9-]+)", line)))
                if extras or groups:
                    found.setdefault((extras, groups), str(path.relative_to(ROOT)))
    # Each locked group on its own too (CI's playwright, the release tools, the bench smoke's numpy, the parity job's
    # pytest, the image check's packaging), as `--group` adds it beside the project's own dependencies.
    for group in tomllib.loads((ROOT / "pyproject.toml").read_text()).get("dependency-groups", {}):
        found.setdefault(((), (group,)), "pyproject.toml")
    return [(where, extras, groups) for (extras, groups), where in sorted(found.items())]


def test_the_install_sets_are_found():
    sets = {(e, g) for _, e, g in install_sets()}
    assert (("anthropic", "office", "otel", "pdf", "server"), ()) in sets  # both images' (the Community one's since G-37)
    assert (("dev", "semantic-kernel"), ()) in sets  # ci.yml's Semantic Kernel job, the conflicting extra
    assert (("dev",), ()) in sets and (("dev", "examples"), ()) in sets  # the Makefile's
    assert (("bench", "dev", "live", "server"), ()) in sets  # the benchmark servers' (bench/setup-server.sh, ET-3)
    assert len(sets) >= 8, sets


def test_every_install_set_names_a_declared_extra_or_group():
    """A misspelt or removed extra on a sync line fails here, not on a server or in an image build."""
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    extras = set(project["project"]["optional-dependencies"])
    groups = set(project.get("dependency-groups", {}))
    for where, e, g in install_sets():
        assert set(e) <= extras and set(g) <= groups, (where, set(e) - extras, set(g) - groups)


def test_the_bench_servers_install_from_the_lock():
    """bench/setup-server.sh's app role installs the benchmark set with `uv sync --frozen` and Enterprise on top with
    --no-deps, as the Makefile does, and resolves nothing with pip (ET-3); its uv tarball is checked by hash."""
    text = BENCH_SETUP.read_text()
    code = re.sub(r"(?m)^\s*#.*\n", "", text)
    assert "pip install" not in code.replace("uv pip install", ""), code
    assert "-m venv" not in code
    syncs = [line for line in code.splitlines() if "uv sync" in line]
    assert len(syncs) == 1 and "--frozen" in syncs[0], syncs
    assert re.search(r"uv pip install .*--no-deps -e ee", code)
    assert "sha256sum -c" in code and re.search(r'UV_VERSION=(\S+)', code).group(1) in (ROOT / "Dockerfile").read_text()


def sync_plan(extras, groups, tmp_path) -> dict[str, str]:
    """What `uv sync --frozen` would install into an empty environment, without the project itself."""
    env = {**os.environ, "UV_PROJECT_ENVIRONMENT": str(tmp_path / "env")}
    env.pop("VIRTUAL_ENV", None)
    cmd = [UV, "sync", "--frozen", "--dry-run", "--offline", "--no-progress", "--python", sys.executable]
    cmd += [a for e in extras for a in ("--extra", e)] + [a for g in groups for a in ("--group", g)]
    r = subprocess.run(cmd, cwd=ROOT, env=env, capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]
    out = {}
    for line in (r.stdout + r.stderr).splitlines():
        m = re.match(r"^ \+ ([A-Za-z0-9_.-]+)==(\S+)", line)
        if m and chk.normalise(m.group(1)) != "receiptdb":
            out[chk.normalise(m.group(1))] = m.group(2)
    assert not (tmp_path / "env").exists()  # a dry run: nothing written
    return out


@needs_uv
@pytest.mark.parametrize("where,extras,groups", install_sets(),
                         ids=lambda v: v if isinstance(v, str) else ",".join(v) or "-")
def test_the_export_is_what_the_sync_installs(where, extras, groups, tmp_path):
    exported = chk.locked_set(chk.export_lines(list(extras), tuple(groups)), default_environment())
    planned = sync_plan(extras, groups, tmp_path)
    assert exported, where
    assert chk.compare(exported, planned) == [], where
    # The lock's one warning, `huggingface-hub==1.33.0` has no extra `inference`: llama-index-embeddings-huggingface
    # asks for huggingface-hub[inference], an extra huggingface-hub 1.x dropped (its packages became its own
    # dependencies), so the extra is empty and nothing is dropped. The sets that bring it hold huggingface-hub in both.
    if "llama-index-embeddings-huggingface" in exported:
        assert "huggingface-hub" in exported and "huggingface-hub" in planned


def test_check_image_lock_compares_names_and_versions():
    lock = {"fastapi": "0.161.1", "httpx": "0.28.1"}
    assert chk.compare(lock, dict(lock)) == []
    assert chk.compare(lock, {"fastapi": "0.161.1"}) == ["missing from the image: httpx==0.28.1"]
    assert chk.compare(lock, lock | {"pip": "25.0.1"}) == ["in the image, not in the lock: pip==25.0.1"]
    assert chk.compare(lock, lock | {"httpx": "0.27.0"}) == ["httpx: the image has 0.27.0, the lock 0.28.1"]
    lines = ["torch==2.14.1 ; sys_platform == 'darwin'", "torch==2.14.1+cpu ; sys_platform == 'linux'", "anyio==4.15.1"]
    assert chk.locked_set(lines, linux(default_environment())) == {"torch": "2.14.1+cpu", "anyio": "4.15.1"}
    assert chk.normalise("Typing_Extensions") == "typing-extensions"


@pytest.mark.parametrize("written, installed", [("1.0.0-rc.1", "1.0.0rc1"), ("1.0.0", "1.0.0"), ("1.2.3-rc.10", "1.2.3rc10")])
def test_check_image_lock_reads_the_projects_versions_as_the_image_spells_them(written, installed, tmp_path, monkeypatch):
    """A release candidate's `_version.py` says 1.0.0-rc.1 and the installed distribution 1.0.0rc1 (PEP 440): the same
    version, so the check passes (RC1's release commit failed CI's `docker` job on the spelling)."""
    for path in ("receiptdb/_version.py", "ee/receiptdb_ee/_version.py"):
        (tmp_path / path).parent.mkdir(parents=True)
        (tmp_path / path).write_text(f'__version__ = "{written}"\n')
    monkeypatch.setattr(chk, "ROOT", tmp_path)
    assert chk.project_versions(ee=True) == {"receiptdb": installed, "receiptdb-ee": installed}
    assert chk.compare(chk.project_versions(ee=False), {"receiptdb": installed}) == []


def docker_available() -> str | None:
    if shutil.which("docker") is None:
        return "needs Docker to build the image"
    if subprocess.run(["docker", "info"], capture_output=True, timeout=30).returncode != 0:
        return "needs a running Docker daemon to build the image"
    return None


@needs_uv
@pytest.mark.timeout(1200)
def test_check_image_lock_passes_against_a_built_image():
    """The Community image built from this tree (or RECEIPTDB_TEST_IMAGE, already built from it) holds exactly the
    lock's set for its extras and no pip (ET-2); a cached build takes seconds, a cold one a few minutes. Opt-in, like
    the crash tests (ET-1): CI's `docker` job builds the image anyway and runs the script on it directly."""
    image = os.environ.get("RECEIPTDB_TEST_IMAGE")
    built = None
    if not image and os.environ.get("RECEIPTDB_IMAGE_TESTS") != "1":
        pytest.skip("builds the Community image: set RECEIPTDB_IMAGE_TESTS=1, or RECEIPTDB_TEST_IMAGE to a built one")
    if not image:
        why = docker_available()
        if why:
            pytest.skip(why)
        image = built = "receiptdb-lock-test:local"
        r = subprocess.run(["docker", "build", "-q", "-t", image, "."], cwd=ROOT, capture_output=True, text=True,
                           timeout=1100)
        assert r.returncode == 0, r.stderr[-3000:]
    try:
        r = subprocess.run([sys.executable, str(ROOT / "scripts/check-image-lock.py"), image], cwd=ROOT,
                           capture_output=True, text=True, timeout=120)
        assert r.returncode == 0, r.stdout + r.stderr
        assert "the lock's set for extras server,otel,pdf,office" in r.stdout
    finally:
        if built:
            subprocess.run(["docker", "image", "rm", "-f", built], capture_output=True, timeout=60)
