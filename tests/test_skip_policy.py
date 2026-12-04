"""The skip policy (M5-12, `tests/skips.py`): the rule as a table over `classify`, then the hooks end to end in a
subprocess (a test's skip, a module's, an allowed one, strict off, and a tree shaped like `ee/tests` with its own
conftest), so the plugin is seen to load for a tree outside `tests/` and to register once."""

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from tests import skips
from tests.skips import classify

ROOT = Path(__file__).resolve().parent.parent
HUNT = "issue-hunt reproduction; run with RECEIPTDB_HUNT=1"
PG = "Postgres not running; `make up`"
CRASH = "restarts the database: RECEIPTDB_CRASH_TESTS=1 (make test-crash)"


@pytest.fixture
def trees(tmp_path):
    """A private-shaped tree (ee/, site/, internal/ ...) and an export-shaped one (none of them)."""
    private, export = tmp_path / "private", tmp_path / "export"
    for rel in ("ee", "site/counterfoil/openlineage", "internal", "scripts/community", ".git", "docs-site"):
        (private / rel).mkdir(parents=True)
    for rel in ("scripts/export_checks.py", ".github/dependabot.yml", ".github/workflows/docs-parity.yml", "scripts/merge-item.sh"):
        (private / rel).parent.mkdir(parents=True, exist_ok=True)
        (private / rel).write_text("")
    export.mkdir()
    return private, export


@pytest.mark.parametrize("nodeid, reason, env, want", [
    ("tests/test_acl.py::test_a", PG, {}, None),                                    # the database, in every form
    ("tests/test_acl.py::test_a", "Postgres not running", {}, None),
    ("tests/test_acl.py::test_a", "Postgres not running; `make up-postgres`", {}, None),
    ("tests/test_importers.py::test_q", "Qdrant not running; `make up`", {}, None),   # a service
    ("tests/test_pooling.py::test_p", "RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN not set", {}, None),
    ("tests/test_explorer.py::test_e", "no Chromium for Playwright (x)", {}, None),
    ("tests/test_helm_chart.py::test_h", "helm not installed", {}, None),
    ("tests/test_upgrade_from_release.py::test_u", "release 0.6.0 (x) is neither in this checkout's history", {}, None),
    ("tests/hunt/test_gate3_paths.py::test_x", HUNT, {}, "opt-in"),                 # the hunt by path
    ("ee/tests/hunt/test_tenants.py::test_x", HUNT, {}, "opt-in"),
    ("tests/test_acl.py::test_a", HUNT, {}, None),                                  # the same reason elsewhere
    ("tests/hunt/test_gate3_paths.py::test_x", HUNT, {"RECEIPTDB_HUNT": "1"}, None),  # asked for, and still skipped
    ("tests/test_crash.py::test_c", CRASH, {}, "opt-in"),
    ("tests/test_crash.py::test_c", CRASH, {"RECEIPTDB_CRASH_TESTS": "1"}, None),   # the gate's variable set
    ("tests/test_scanners.py::test_l", "set RECEIPTDB_LAKERA_API_KEY to run", {}, "opt-in"),
    ("tests/test_scanners.py::test_l", "set RECEIPTDB_LAKERA_API_KEY to run", {"RECEIPTDB_LAKERA_API_KEY": "k"}, None),
    ("tests/test_lockfile.py::test_check_image_lock_passes_against_a_built_image",
     "builds the Community image: set RECEIPTDB_IMAGE_TESTS=1, or RECEIPTDB_TEST_IMAGE to a built one",
     {"RECEIPTDB_TEST_IMAGE": "img"}, None),
    ("tests/test_pii.py", "could not import 'presidio_analyzer': No module named 'presidio_analyzer'", {}, "not-in-ci"),
    ("tests/test_scanners.py::test_t", "could not import 'transformers': No module named 'transformers'", {}, None),
    ("tests/test_server.py", "could not import 'fastapi': No module named 'fastapi'", {}, None),
    ("tests/test_anthropic_integration.py", "could not import 'anthropic': No module named 'anthropic'", {}, None),
    ("tests/test_semantic_kernel.py", "could not import 'semantic_kernel': No module named 'semantic_kernel'", {},
     "not-in-ci"),
    ("tests/hunt/test_gate4_adapters.py::test_s", "could not import 'semantic_kernel': x", {}, None),
    ("tests/test_scanners.py::test_prompt_guard_segments_with_a_real_tokenizer_and_model",
     "the tiny test model isn't reachable: not cached, and x", {}, "external"),
    ("tests/test_scanners.py::test_other", "the tiny test model isn't reachable: x", {}, None),  # its test alone
    ("tests/test_scanners.py::test_prompt_guard_segments_with_a_real_tokenizer_and_model",
     "the tiny test model isn't reachable", {}, None),                                 # with its why, always
    # each dynamic prefix only for its own test
    ("tests/test_pii.py::test_the_corpus_with_the_real_model", "the spaCy model en_core_web_lg isn't installed: x", {},
     "not-in-ci"),
    ("tests/test_pii.py::test_other", "the spaCy model en_core_web_lg isn't installed: x", {}, None),
    ("tests/test_pii.py::test_the_corpus_with_the_real_model",
     "RECEIPTDB_SCAN=pii without RECEIPTDB_PII_URL needs Presidio in this process: x", {}, "not-in-ci"),
    ("tests/test_lockfile.py::test_check_image_lock_passes_against_a_built_image", "needs Docker to build the image", {},
     "not-in-ci"),
    ("tests/test_lockfile.py::test_other", "needs Docker to build the image", {}, None),
    ("tests/test_crash.py::test_c", "docker isn't available", {}, None),
    ("tests/test_bench_compare.py::test_a", "Enterprise and the office readers (`make install-ee`)", {}, None),
])
def test_the_rule(nodeid, reason, env, want, trees):
    private, _ = trees
    assert classify(nodeid, reason, private, env) == want


@pytest.mark.parametrize("reason", [
    "no ee/ in this tree (the Community export)", "could not import 'receiptdb_ee': No module named 'receiptdb_ee'",
    "could not import 'receiptdb_ee.license': No module named 'receiptdb_ee.license'",
    "no ee/ here (the Community export)", "the export's rule isn't in this tree (the Community export runs it as it builds)",
    "the Community export has no Enterprise tree", "no merge script in this tree", "needs the merge script, git, bash and jq",
    "no site/ here (the exports leave it out)", "no site/ here, or no rsync",
    "no docs-site/ here", "site/counterfoil/openlineage is not in this tree",
    "no internal/ in this tree", "the Community export ignores the README alone",
    "no scripts/community/ in this tree (the Community export)", "no scripts/export_checks.py here (the exports leave it out)",
    "the exports remove dependabot.yml", "the Community export has no parity workflow",
    "no history here (an export): the commit is checked in the private tree",
    "the allowlist is checked against the private tree's sources",
    "Enterprise and the office readers (`make install-ee`)", "Enterprise and the PDF reader (`make install-ee`)",
])
def test_the_exports_absences_only_where_absent(reason, trees):
    """Allowed in a tree without the thing, refused in one with it: a broken Enterprise import can't pass as the
    export's skip in the private tree."""
    private, export = trees
    assert classify("tests/test_x.py::test_y", reason, export, {}) == "export"
    assert classify("tests/test_x.py::test_y", reason, private, {}) is None


@pytest.mark.parametrize("nodeid, reason, want", [
    ("tests/test_upgrade_from_release.py::test_u", "release 0.6.0 (x) is neither in this checkout's history", "export"),
    ("tests/test_acl.py::test_a", "release 0.6.0 (x) is neither in this checkout's history", None),
    ("tests/test_upgrade_from_release.py::test_u", "release 1.0.0 (x) is neither in this checkout's history", None),
])
def test_the_0x_releases_skip_only_in_an_exports_upgrade_tests(nodeid, reason, want, trees):
    """The public history starts at 1.0.0-rc.1 (decision 27): its upgrade tests skip the 0.x trees, never a 1.x one."""
    private, export = trees
    assert classify(nodeid, reason, export, {}) == want
    assert classify(nodeid, reason, private, {}) is None


@pytest.mark.parametrize("linux, want", [(False, "platform"), (True, None)])
def test_a_linux_only_skip_is_allowed_off_linux_alone(linux, want, trees, monkeypatch):
    """`tests/test_pinning.py`'s affinity tests skip on macOS, where a laptop runs the suite strict; on Linux, CI's
    runners, the same skip is refused, and the reason elsewhere is refused everywhere."""
    private, _ = trees
    monkeypatch.setattr(skips, "LINUX", linux)
    reason = "CPU affinity is Linux's"
    assert classify("tests/test_pinning.py::test_receipt_serve_pins_each_worker_and_not_the_supervisor", reason, private,
                    {}) == want
    assert classify("tests/test_acl.py::test_a", reason, private, {}) is None


def test_every_allowed_reason_is_one_the_tree_can_raise():
    """An entry whose reason no test (or function a test skips with) still says is dead weight in a default-deny list:
    a reworded gate shows here, not as a red leg. The private tree's check: the export removes some of the sources."""
    if not (ROOT / "ee").is_dir():
        pytest.skip("the allowlist is checked against the private tree's sources")
    sources = "\n".join(p.read_text() for d in ("tests", "ee/tests") if (ROOT / d).exists()
                        for p in (ROOT / d).rglob("*.py") if p.name != "skips.py" and p.name != Path(__file__).name)
    sources += (ROOT / "receiptdb/pii.py").read_text()  # PiiDetector's RuntimeErrors, which `_real()` skips with
    sources += "\n".join(re.findall(r'pytest\.skip\("([^"]*)"\)', Path(__file__).read_text()))  # this file's own skip
    for entry in skips.ALLOWED:
        if m := re.fullmatch(r"could not import '([\w.]+)'(?:: No module named '\1')?", entry.reason):
            assert f'importorskip("{m.group(1)}")' in sources, entry
        else:
            assert entry.reason.rstrip() in sources, entry


# ------------------------------------------------------------------ the hooks, end to end

def run(tree: Path, *args: str, strict: bool = True, plugin: bool = True) -> subprocess.CompletedProcess:
    env = {k: v for k, v in os.environ.items() if k not in (skips.VAR, "RECEIPTDB_HUNT", "PYTEST_ADDOPTS")}
    env["PYTHONPATH"] = os.pathsep.join([str(ROOT), env.get("PYTHONPATH", "")]).rstrip(os.pathsep)
    if strict:
        env[skips.VAR] = "1"
    cmd = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-c", str(tree / "pytest.ini"),
           "--rootdir", str(tree), *(["-p", "tests.skips"] if plugin else []), *args]
    return subprocess.run(cmd, cwd=tree, env=env, capture_output=True, text=True, timeout=120)


def write(tree: Path, files: dict[str, str]) -> Path:
    (tree / "pytest.ini").write_text("[pytest]\n")
    for rel, text in files.items():
        (tree / rel).parent.mkdir(parents=True, exist_ok=True)
        (tree / rel).write_text(text)
    return tree


DB_SKIP = "import pytest\n\ndef test_db():\n    pytest.skip('Postgres not running; `make up`')\n\ndef test_ok():\n    pass\n"
HUNT_SKIP = f"import pytest\n\n@pytest.mark.skip(reason={HUNT!r})\ndef test_h():\n    pass\n"


def test_a_refused_skip_fails_the_run_naming_it(tmp_path):
    r = run(write(tmp_path, {"test_a.py": DB_SKIP}))
    assert r.returncode == 1, r.stdout + r.stderr
    assert "REFUSED test_a.py::test_db: Postgres not running; `make up`" in r.stdout
    # a failed report, not a skip: the counts and the exit status agree
    assert re.match(r"1 failed, 1 passed(, \d+ warnings?)? in", r.stdout.splitlines()[-1]) and "refused 1; allowed 0" in r.stdout
    assert "FAILED test_a.py::test_db" in r.stdout


def test_a_module_level_importorskip_is_refused_through_the_collect_report(tmp_path):
    r = run(write(tmp_path, {"test_b.py": "import pytest\n\npytest.importorskip('no_such_module_m512')\n\n"
                                          "def test_never():\n    pass\n"}))
    assert r.returncode == 2, r.stdout + r.stderr  # a collection error: the run stops before its tests
    assert re.search(r"^REFUSED test_b\.py: could not import 'no_such_module_m512'", r.stdout, re.M), r.stdout
    assert "1 error" in r.stdout and "ERROR test_b.py" in r.stdout


def test_an_allowed_skip_passes_with_the_census(tmp_path):
    r = run(write(tmp_path, {"tests/hunt/test_h.py": HUNT_SKIP,
                             "tests/test_x.py": "import pytest\n\n@pytest.mark.xfail(strict=True)\ndef test_x():\n"
                                                "    assert False\n"}))  # an xfail isn't a skip
    assert r.returncode == 0, r.stdout + r.stderr
    assert "skip policy (RECEIPTDB_TEST_STRICT_SKIPS=1): refused 0; allowed 1: opt-in 1" in r.stdout
    assert "REFUSED" not in r.stdout


def test_strict_off_changes_nothing(tmp_path):
    r = run(write(tmp_path, {"test_a.py": DB_SKIP}), strict=False)
    assert r.returncode == 0, r.stdout + r.stderr
    assert "skip policy" not in r.stdout and "REFUSED" not in r.stdout


EE_CONFTEST = f"""import sys
sys.path.insert(0, {str(ROOT / 'tests')!r})
import skips  # as ee/tests/conftest.py imports it: a second module object beside tests.skips


def pytest_configure(config):
    skips.install(config)
"""


@pytest.mark.parametrize("plugin", [True, False])
def test_an_ee_tests_shaped_tree_is_seen_once(tmp_path, plugin):
    """Its own conftest installs the plugin (and `-p tests.skips` too, when given): registered once by name, its skips
    reach it (a conftest's own report hooks would be path-scoped), each counted once."""
    tree = write(tmp_path, {"ee/tests/conftest.py": EE_CONFTEST, "ee/tests/hunt/test_h.py": HUNT_SKIP,
                            "ee/tests/hunt/test_h2.py": HUNT_SKIP, "ee/tests/test_e.py": DB_SKIP})
    r = run(tree, "ee/tests", plugin=plugin)
    assert r.returncode == 1, r.stdout + r.stderr
    assert "refused 1; allowed 2: opt-in 2" in r.stdout, r.stdout
    assert r.stdout.count("REFUSED ee/tests/test_e.py::test_db") == 1
    assert r.stdout.count("skip policy (") == 1
