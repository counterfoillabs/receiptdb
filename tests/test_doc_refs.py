"""`scripts/check-doc-refs.py`: every reference to the docs in the shipped trees resolves (a Markdown link, a docs path
with or without its anchor, a heading named in quotes after its page), so a page or a heading moves only with every
reference to it. The repository passes; then each form, broken in a small tree, fails with what it names."""

import importlib.util
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("check_doc_refs", ROOT / "scripts" / "check-doc-refs.py")
refs = importlib.util.module_from_spec(spec)
spec.loader.exec_module(refs)

PAGE = """# Deploying

## The search index

- **Metrics:** what is served.
- **Logs** (<a id="logs"></a>): lines.

**Running it.** A process.
"""


def tree(tmp_path: Path, files: dict[str, str]) -> list[str]:
    (tmp_path / "docs").mkdir()
    (tmp_path / "docs/deployment.md").write_text(PAGE)
    for name, text in files.items():
        (tmp_path / name).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / name).write_text(text)
    return refs.check(tmp_path, [tmp_path / name for name in files])


def test_the_repository_resolves():
    out = subprocess.run([sys.executable, str(ROOT / "scripts" / "check-doc-refs.py")], cwd=ROOT, capture_output=True,
                         text=True)
    assert out.returncode == 0, out.stdout + out.stderr


def test_every_shipped_tree_is_read_and_tests_and_internal_are_not():
    seen = {p.relative_to(ROOT).parts[0] for p in refs.shipped(ROOT)}
    # the Community export ships this test without ee/ and site/
    assert {"receiptdb", "deploy", "docs", "scripts", "README.md"} | {t for t in ("ee", "site") if (ROOT / t).is_dir()} <= seen
    assert not {"internal", "research", "tests"} & seen
    assert not any("tests" in p.relative_to(ROOT).parts for p in refs.shipped(ROOT))


def test_references_that_resolve_pass(tmp_path):
    assert tree(tmp_path, {
        "README.md": "[deploy](docs/deployment.md) and [index](docs/deployment.md#the-search-index)\n",
        "docs/other.md": "[here](#a) [back](deployment.md#logs)\n\n## A\n",
        "receiptdb/cli.py": 'help="see docs/deployment.md, \\"The search index\\" and docs/deployment.md#logs"\n',
        "deploy/values.yaml": "# docs/deployment.md, \"Metrics\"; docs/deployment.md, \"Running it\"\n",
        "site/index.html": '<a href="https://github.com/counterfoillabs/receiptdb/blob/main/docs/deployment.md">d</a>'
                           '<a href="https://github.com/other/project/blob/main/docs/missing.md">elsewhere</a>\n',
    }) == []


def test_a_missing_page_fails_in_a_link_and_in_text(tmp_path):
    assert tree(tmp_path, {
        "README.md": "[gone](docs/gone.md)\n",
        "receiptdb/x.py": "# see docs/ops/deploy.md\n",
        "site/a.html": '<a href="https://github.com/counterfoillabs/receiptdb/blob/main/docs/moved.md">m</a>\n',
    }) == ["README.md: links docs/gone.md, which doesn't exist",
           "receiptdb/x.py: names docs/ops/deploy.md, which doesn't exist",
           "site/a.html: names docs/moved.md, which doesn't exist"]


def test_a_titled_link_is_checked_and_code_is_not(tmp_path):
    assert tree(tmp_path, {
        "README.md": '[t](docs/gone.md "Title") [ok](docs/deployment.md "Deploying")\n\n'
                     "```md\n[in a fence](docs/fenced.md)\n```\n\nInline `[code](docs/inline.md)` too.\n",
    }) == ["README.md: links docs/gone.md, which doesn't exist"]


def test_a_missing_anchor_fails_in_a_link_and_in_text(tmp_path):
    assert tree(tmp_path, {
        "docs/other.md": "[x](deployment.md#sizing) [y](#nowhere)\n",
        "ee/y.py": "# docs/deployment.md#sizing\n",
    }) == ["docs/other.md: links #nowhere, and other.md has no heading #nowhere",
           "docs/other.md: links deployment.md#sizing, and deployment.md has no heading #sizing",
           "ee/y.py: names docs/deployment.md#sizing, and docs/deployment.md has no such heading"]


def test_a_quoted_heading_fails_when_it_moves_even_wrapped(tmp_path):
    # the forms the code and the chart use: one line, a comment's next line, a Python string's next piece
    assert tree(tmp_path, {
        "deploy/values.yaml": "# or Vault: docs/deployment.md,\n# \"Secrets from Vault\", and more\n",
        "receiptdb/cli.py": 'p.add_argument(help="secrets (docs/deployment.md, \\"The "\n'
                            '                       "support bundle\\"); never contacts it")\n',
        "ee/z.py": 'raise X("docs/deployment.md, \\"Health\\"")\n',
    }) == ['deploy/values.yaml: names docs/deployment.md, "Secrets from Vault", and docs/deployment.md has no such heading',
           'ee/z.py: names docs/deployment.md, "Health", and docs/deployment.md has no such heading',
           'receiptdb/cli.py: names docs/deployment.md, "The support bundle", and docs/deployment.md has no such heading']


def test_the_changelog_links_are_checked_and_its_plain_text_is_history(tmp_path):
    assert tree(tmp_path, {
        "CHANGELOG.md": "Moved from `docs/old.md`, \"Old heading\". See [upgrading](docs/upgrading.md#0x).\n",
    }) == ["CHANGELOG.md: links docs/upgrading.md#0x, which doesn't exist"]


def test_a_migrations_text_is_frozen_and_left_as_written(tmp_path):
    """A migration's comments are in its fingerprint, so a docs path in one stays as written; other SQL is checked."""
    assert tree(tmp_path, {
        "receiptdb/migrations/0001_x.sql": "-- a deployment's choice (docs/old.md)\n",
        "ee/receiptdb_ee/migrations/audit_chain/0001_y.sql": "-- see docs/old.md\n",
        "receiptdb/schema.sql": "-- see docs/old.md\n",
    }) == ["receiptdb/schema.sql: names docs/old.md, which doesn't exist"]


def test_a_validation_runs_recorded_output_is_left_as_written(tmp_path):
    """A validation record's JSON is what the code printed on the day, so a docs path in a message stays as written;
    the record's page is checked."""
    assert tree(tmp_path, {
        "docs/validation/vault-2026-10-07.json": '{"message": "rewrap it (docs/old.md)"}\n',
        "docs/validation/vault.md": "As the CLI says (`docs/old.md`).\n",
    }) == ["docs/validation/vault.md: names docs/old.md, which doesn't exist"]


def test_a_community_template_resolves_from_where_the_export_puts_it(tmp_path):
    (tmp_path / "scripts/community").mkdir(parents=True)
    (tmp_path / "scripts/community/LICENSE").write_text("licence")
    assert tree(tmp_path, {
        "scripts/community/CODE_OF_CONDUCT.md": "[d](docs/deployment.md#the-search-index) [r](README.md)\n",
        "scripts/community/CONTRIBUTING.md": "[l](LICENSE) [d](docs/deployment.md) [x](docs/nope.md)\n",
        "README.md": "hi\n",
    }) == ["scripts/community/CONTRIBUTING.md: links docs/nope.md, which doesn't exist"]
