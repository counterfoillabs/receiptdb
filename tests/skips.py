"""The skip policy (M5-12): with RECEIPTDB_TEST_STRICT_SKIPS=1, as CI's legs run, every skip is refused unless its reason
is on `ALLOWED` with its condition holding, and a refused skip fails the run. Default-deny: "Postgres not running" in
every form, a service, PgBouncer, Vault, Chromium, helm, npm, uv, docker, an installed extra and a missing release all
fail the leg instead of passing green. Off by default, so a laptop with services down stays usable;
`RECEIPTDB_TEST_STRICT_SKIPS=1 make test` shows the census locally.

One plugin object, registered by name from `tests/conftest.py` and `ee/tests/conftest.py` (`install`): a conftest's
report hooks are path-scoped (pytest calls them through `item.ihook`), so hooks there would miss `ee/tests`' skips, and
`ee/tests/conftest.py` imports this file as `skips` through `sys.path` while `tests/conftest.py` imports `tests.skips`,
so the guard is the plugin's name, not the module. `python -m pytest -p tests.skips` loads it for any test tree.

An entry is added only for a skip that is a choice, with its reason beside it; a new entry is a review question.
"""

from __future__ import annotations

import os
import sys
from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
NAME = "receiptdb-skip-policy"
VAR = "RECEIPTDB_TEST_STRICT_SKIPS"

Condition = Callable[[str, Path, Mapping[str, str]], bool]  # (node ID, the tree's root, the environment)


@dataclass(frozen=True)
class Allowed:
    cls: str          # opt-in, not-in-ci, platform, external, export
    reason: str       # the exact reason, or its start when `prefix`
    when: Condition
    prefix: bool = False

    def matches(self, nodeid: str, reason: str, tree: Path, env: Mapping[str, str]) -> bool:
        said = reason.startswith(self.reason) if self.prefix else reason == self.reason
        return said and self.when(nodeid, tree, env)


def always(nodeid, tree, env) -> bool:
    return True


def not_one(var: str) -> Condition:
    """The gate's variable isn't `1` (the gates test `!= "1"`): a gate whose variable is set and still skips is refused."""
    return lambda nodeid, tree, env: env.get(var) != "1"


def empty(*names: str) -> Condition:
    """Every one of the gate's variables unset or empty (the gates test truthiness)."""
    return lambda nodeid, tree, env: not any(env.get(v) for v in names)


def under(*prefixes: str) -> Condition:
    return lambda nodeid, tree, env: nodeid.startswith(prefixes)


def node(*ids: str) -> Condition:
    """That test (any of its parameters) or that module's collection, and nothing else."""
    return lambda nodeid, tree, env: any(nodeid == i or nodeid.startswith((i + "::", i + "[")) for i in ids)


def absent(rel: str) -> Condition:
    """Only in a tree without `rel`: the private tree refuses the export's absences, so a broken Enterprise import or a
    lost file can't pass as an export's skip."""
    return lambda nodeid, tree, env: not (tree / rel).exists()


LINUX = sys.platform == "linux"  # CI's runners; a test monkeypatches it to check both sides


def off_linux(nodeid, tree, env) -> bool:
    """Only off Linux (a laptop's macOS): on Linux, where CI runs, the same skip is refused."""
    return not LINUX


def both(a: Condition, b: Condition) -> Condition:
    return lambda nodeid, tree, env: a(nodeid, tree, env) and b(nodeid, tree, env)


IMAGE_TEST = "tests/test_lockfile.py::test_check_image_lock_passes_against_a_built_image"
REAL_PII = "tests/test_pii.py::test_the_corpus_with_the_real_model"
TINY_MODEL = "tests/test_scanners.py::test_prompt_guard_segments_with_a_real_tokenizer_and_model"  # tests/models.py
SK_MISSING = "could not import 'semantic_kernel': No module named 'semantic_kernel'"  # pytest.importorskip's, exactly

ALLOWED: tuple[Allowed, ...] = (
    # opt-in: what a later step or a person runs, gated by a variable CI leaves unset (the crash and restore steps set
    # theirs and run under the policy, so a crash test that skips for want of docker fails)
    Allowed("opt-in", "issue-hunt reproduction; run with RECEIPTDB_HUNT=1",
            both(under("tests/hunt/", "ee/tests/hunt/"), not_one("RECEIPTDB_HUNT"))),  # the hunt by path, which is exact
    Allowed("opt-in", "restarts the database: RECEIPTDB_CRASH_TESTS=1 (make test-crash)", not_one("RECEIPTDB_CRASH_TESTS")),
    Allowed("opt-in", "starts a container and restores a dump: RECEIPTDB_RESTORE_TESTS=1 (make test-restore)",
            not_one("RECEIPTDB_RESTORE_TESTS")),
    Allowed("opt-in", "runs the fault harness against its own containers: RECEIPTDB_FAULT_HISTORIES=1 "
                      "(make test-fault-histories)", not_one("RECEIPTDB_FAULT_HISTORIES")),  # M5-46; CI's step is piece 7
    # M5-46 piece 8a's failover pair (M5-10): ha-nightly.yml sets RECEIPTDB_HA_TESTS and runs under the policy, so a
    # case that skips there fails; CI's legs leave it unset
    Allowed("opt-in", "starts a primary and a standby and fails them over: RECEIPTDB_HA_TESTS=1 (make test-ha)",
            not_one("RECEIPTDB_HA_TESTS")),
    # FZ-13 and FZ-4's pair tests (the gap fixes, 2026-11-30), the same opt-in; ha-nightly.yml runs them (#277)
    Allowed("opt-in", "starts a primary and a standby, kills and promotes them: RECEIPTDB_HA_TESTS=1 (make test-ha)",
            not_one("RECEIPTDB_HA_TESTS")),
    Allowed("opt-in", "starts a primary and a synchronous standby and freezes the standby: RECEIPTDB_HA_TESTS=1 "
                      "(make test-ha)", not_one("RECEIPTDB_HA_TESTS")),
    Allowed("opt-in", "opt-in (RECEIPTDB_ZAP_PLANTED=1, Docker): runs the real ZAP image for a few minutes",
            not_one("RECEIPTDB_ZAP_PLANTED")),
    # GH-6: CI's Postgres doesn't preload pg_stat_statements; the test starts one that does (Fable's review of #324)
    Allowed("opt-in", "starts a Postgres that preloads pg_stat_statements: RECEIPTDB_STATEMENTS_TESTS=1",
            not_one("RECEIPTDB_STATEMENTS_TESTS")),
    Allowed("opt-in", "builds the Community image: set RECEIPTDB_IMAGE_TESTS=1, or RECEIPTDB_TEST_IMAGE to a built one",
            both(not_one("RECEIPTDB_IMAGE_TESTS"), empty("RECEIPTDB_TEST_IMAGE"))),  # the docker job builds it (ET-1)
    Allowed("opt-in", "no Langfuse (RECEIPTDB_TEST_LANGFUSE_URL; docs/ops/integrations.md)",
            empty("RECEIPTDB_TEST_LANGFUSE_URL")),  # six containers; run live by hand
    Allowed("opt-in", "no DataHub; RECEIPTDB_TEST_DATAHUB_URL names one (docs/ops/integrations.md)",
            empty("RECEIPTDB_TEST_DATAHUB_URL")),  # five containers and about 4 GB; run live by hand
    Allowed("opt-in", "no primary waiting on a missing synchronous standby: RECEIPTDB_TEST_SYNC_STANDBY_DSN names one",
            empty("RECEIPTDB_TEST_SYNC_STANDBY_DSN")),  # M5-10 PR-A: a throwaway server, synchronous_standby_names set
    Allowed("opt-in", "set RECEIPTDB_LAKERA_API_KEY to run", empty("RECEIPTDB_LAKERA_API_KEY")),  # a paid API
    Allowed("opt-in", "set RECEIPTDB_TEST_PROMPT_GUARD=1 with the gated weights reachable (HF_TOKEN) to run",
            empty("RECEIPTDB_TEST_PROMPT_GUARD")),  # gated weights
    Allowed("opt-in", "coverage is measured on CI's Test step: COVERAGE_PROCESS_START unset",
            both(node("tests/test_check_coverage.py::test_a_cli_subprocess_is_measured_and_an_old_tree_is_not"),
                 empty("COVERAGE_PROCESS_START"))),  # scenario 5 of M5-12: CI's Test step sets it
    # not-in-ci: an extra CI's install line leaves out. Any other `could not import` is refused, so a dropped extra fails.
    Allowed("not-in-ci", "could not import 'presidio_analyzer'", always, prefix=True),  # the pii extra (spaCy's model too)
    Allowed("not-in-ci", "RECEIPTDB_SCAN=pii without RECEIPTDB_PII_URL needs Presidio", node(REAL_PII), prefix=True),
    Allowed("not-in-ci", "the spaCy model ", node(REAL_PII), prefix=True),  # PiiDetector's RuntimeErrors, as `_real()` skips
    Allowed("not-in-ci", "could not import 'semantic_kernel'",  # it pins mcp<2: its own job runs this file (ci.yml)
            node("tests/test_semantic_kernel.py"), prefix=True),
    # the hunt's Semantic Kernel probes (BY-3, BY-8), outside the semantic-kernel job, which runs them (ci.yml)
    Allowed("not-in-ci", SK_MISSING,
            node("tests/hunt/test_gate4_access.py::test_a_semantic_kernel_store_lists_collections_its_policy_cannot_read",
                 "tests/hunt/test_gate4_adapters.py::test_two_upserts_of_one_semantic_kernel_key_leave_two_active_versions",
                 "tests/hunt/test_gate4_adapters.py::test_a_collection_deleted_while_a_key_is_upserted")),
    # #264's Semantic Kernel row of M5-56 with a real key store: Enterprise needs the server extra, which uv.lock keeps
    # apart from Semantic Kernel's (mcp<2 against mcp>=2.2), so no CI environment has both. The behaviour it checks
    # runs in the semantic-kernel job as `tests/test_semantic_kernel.py::test_a_get_leaves_out_a_record_it_cannot_open`
    # (FY-2), so only the module's absence is allowed here, never an import that breaks.
    Allowed("not-in-ci", SK_MISSING,
            node("ee/tests/test_sealed_vectors.py::test_a_semantic_kernel_get_leaves_out_a_record_it_cannot_open")),
    Allowed("not-in-ci", "needs Docker to build the image", node(IMAGE_TEST)),  # docker_available()'s two reasons, past
    Allowed("not-in-ci", "needs a running Docker daemon to build the image", node(IMAGE_TEST)),  # the image gate above
    # platform: what only Linux has, skipped on a laptop's macOS and refused on Linux, so CI's legs still run it
    Allowed("platform", "CPU affinity is Linux's", both(node("tests/test_pinning.py"), off_linux)),  # M5-41's pinning
    # external: the one network-dependent allowance (a Hugging Face download; its outage must not fail a leg). A second
    # one is a review question.
    Allowed("external", "the tiny test model isn't reachable: ", node(TINY_MODEL), prefix=True),  # its why follows
    # export: the Community export's absences, each only where the thing is absent
    Allowed("export", "no ee/ in this tree (the Community export)", absent("ee")),
    Allowed("export", "could not import 'receiptdb_ee'", absent("ee"), prefix=True),
    Allowed("export", "no site/ here (the exports leave it out)", absent("site")),
    Allowed("export", "no docs-site/ here", absent("docs-site")),  # tests/test_docs_site_prep.py
    Allowed("export", "no site/ here, or no rsync", absent("site")),
    Allowed("export", "site/counterfoil/openlineage is not in this tree", absent("site/counterfoil/openlineage")),
    Allowed("export", "no internal/ in this tree", absent("internal")),
    Allowed("export", "the Community export ignores the README alone", absent("internal")),
    Allowed("export", "no scripts/community/ in this tree (the Community export)", absent("scripts/community")),
    Allowed("export", "no scripts/export_checks.py here (the exports leave it out)", absent("scripts/export_checks.py")),
    Allowed("export", "the exports remove dependabot.yml", absent(".github/dependabot.yml")),
    Allowed("export", "the Community export has no parity workflow", absent(".github/workflows/docs-parity.yml")),
    Allowed("export", "no history here (an export): the commit is checked in the private tree", absent(".git")),
    Allowed("export", "no history here (an export): the commit is checked in the private tree", absent("internal")),
    Allowed("export", "the allowlist is checked against the private tree's sources", absent("ee")),
    Allowed("export", "the Community export has no Enterprise tree", absent("ee")),  # tests/test_workflows.py's ee/ diffs
    Allowed("export", "needs bash and the files the script bumps (the preview's tree)", absent("site")),  # /start's page
    Allowed("export", "no merge script in this tree", absent("scripts/merge-item.sh")),  # the exports drop it (#306)
    Allowed("export", "could not import 'receiptdb_ee.license'", absent("ee"), prefix=True),  # tests/test_bench_restore.py
    Allowed("export", "no ee/ here (the Community export)", absent("ee")),  # tests/test_reference.py
    Allowed("export", "the export's rule isn't in this tree (the Community export runs it as it builds)",
            absent("scripts/export_checks.py")),  # tests/test_openapi_ids.py
    Allowed("export", "the 0.4 -> 0.5 window's notes are internal, not in this tree",
            absent("internal")),  # tests/test_rolling_upgrade.py
    # The 0.x releases' trees: the public repository's history starts at 1.0.0-rc.1 (decision 27: nothing owed to 0.x
    # installs), so the upgrade-from-release tests run in the private tree alone (tests/releases.py)
    Allowed("export", "release 0.", lambda nodeid, tree, env: not (tree / "internal").exists() and "upgrade" in nodeid,
            prefix=True),  # tests/releases.py's skip, in the upgrade tests alone
    Allowed("export", "needs the merge script, git, bash and jq", absent("scripts/merge-item.sh")),
    Allowed("export", "Enterprise and the office readers (`make install-ee`)", absent("ee")),  # tests/test_bench_compare.py
    Allowed("export", "Enterprise and the PDF reader (`make install-ee`)", absent("ee")),
)


def classify(nodeid: str, reason: str, tree: Path = ROOT, env: Mapping[str, str] | None = None) -> str | None:
    """The allowed class of a skip, or None: refused."""
    env = os.environ if env is None else env
    for entry in ALLOWED:
        if entry.matches(nodeid, reason, tree, env):
            return entry.cls
    return None


def reason_of(longrepr) -> str:
    """A skip report's reason: `longrepr` is (path, line, "Skipped: <reason>") for a test's and a module's skip."""
    text = longrepr[2] if isinstance(longrepr, tuple) and len(longrepr) == 3 else str(longrepr)
    return text.removeprefix("Skipped: ")


class Policy:
    def __init__(self, tree: Path = ROOT):
        self.tree = tree
        self.allowed: Counter[str] = Counter()
        self.refused: list[tuple[str, str]] = []

    def _refuse(self, report) -> None:
        """A refused skip becomes a failed report, so the counts, the colour and the exit status agree."""
        reason = reason_of(report.longrepr)
        cls = classify(report.nodeid, reason, self.tree)
        if cls:
            self.allowed[cls] += 1
            return
        self.refused.append((report.nodeid, reason))
        report.outcome = "failed"
        report.longrepr = f"skip refused by tests/skips.py ({VAR}=1): {reason}"

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_makereport(self, item, call):
        report = (yield).get_result()
        # an xfail reports as skipped with `wasxfail`: it isn't a skip
        if report.skipped and report.when in ("setup", "call") and not hasattr(report, "wasxfail"):
            self._refuse(report)

    @pytest.hookimpl(hookwrapper=True)
    def pytest_make_collect_report(self, collector):
        # a module-level importorskip or allow_module_level skip: refused, it is a collection error, which stops the
        # run before its tests (pytest's rule for any collection error), so the leg fails in seconds, naming it
        report = (yield).get_result()
        if report.skipped:
            self._refuse(report)

    def pytest_terminal_summary(self, terminalreporter) -> None:
        tr = terminalreporter
        counts = ", ".join(f"{c} {n}" for c, n in sorted(self.allowed.items())) or "none"
        tr.write_line(f"skip policy ({VAR}=1): refused {len(self.refused)}; allowed {sum(self.allowed.values())}: {counts}")
        if self.refused:
            tr.write_sep("=", f"{len(self.refused)} skip(s) refused by tests/skips.py", red=True)
            for nodeid, reason in self.refused:
                tr.write_line(f"REFUSED {nodeid}: {reason}")


def install(config) -> None:
    """Called from both conftests' `pytest_configure` (and this module's, under `-p tests.skips`): one plugin, by name."""
    if os.environ.get(VAR) == "1" and not config.pluginmanager.has_plugin(NAME):
        config.pluginmanager.register(Policy(Path(str(config.rootpath))), name=NAME)


@pytest.hookimpl
def pytest_configure(config) -> None:  # `-p tests.skips`
    install(config)
