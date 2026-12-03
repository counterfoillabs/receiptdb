"""A cold evaluator's first runs (M6-20, DM-4, DM-5, DM-7): the demo and example targets start PostgreSQL alone, a
missing need is one line rather than a traceback, `make demo-ui` brings a throwaway master key that stays the same
from run to run, and the offline engineering demo answers with one passage and no `[unknown-provenance]` on pages
whose origin is known.

The Makefile's tests read `make -n` or run a target with a stub interpreter (`PY=`), so no target starts Docker; the
modules' checks run in process with no key and no `.env`, and must exit before anything connects to PostgreSQL.
"""

import base64
import importlib.util
import os
import re
import shutil
import stat
import subprocess
import sys
from pathlib import Path

import psycopg
import pytest

from demo import needs
from tests.helpers import DSN

ROOT = Path(__file__).resolve().parents[1]
DEMOS = ("demo", "demo-assistant", "demo-enterprise", "demo-enterprise-live", "demo-ui", "demo-engineering", "demo-engineering-live", "demo-memory", "example-langchain",
         "example-llamaindex")
make = pytest.mark.skipif(shutil.which("make") is None, reason="needs make")
# demo-ui with its PostgreSQL prerequisite taken as done: these tests run the target from a scratch directory with a stub
# interpreter, and `test_demo_targets_start_postgres_alone` covers the prerequisite (EN-1)
UI = ("-o", "up-postgres", "demo-ui")


def run_make(*args: str, cwd: Path = ROOT, env: dict | None = None) -> subprocess.CompletedProcess:
    base = {k: v for k, v in os.environ.items() if not k.startswith(("RECEIPTDB_", "MAKE"))}
    return subprocess.run(["make", "-s", "-f", str(ROOT / "Makefile"), "-C", str(cwd), *args], env={**base, **(env or {})},
                          capture_output=True, text=True, timeout=60)


@make
@pytest.mark.parametrize("target", DEMOS)
def test_demo_targets_start_postgres_alone(target):
    r = run_make("-n", target)
    assert r.returncode == 0, r.stderr
    assert "docker compose up -d --wait postgres" in r.stdout
    assert not re.search(r"docker compose up -d --wait\s*$", r.stdout, re.M), "the whole stack"
    assert "healthz" not in r.stdout  # the vector stores' wait belongs to `up`


@make
def test_the_whole_stack_target_is_unchanged():
    r = run_make("-n", "up")
    assert re.search(r"^docker compose up -d --wait$", r.stdout, re.M) and "healthz" in r.stdout


@make
@pytest.mark.parametrize("target", ["needs-venv", "demo", "demo-enterprise", "demo-ui"])
def test_no_virtualenv_is_one_line(target, tmp_path):
    r = run_make(target, f"PY={tmp_path}/missing/bin/python")
    assert r.returncode != 0
    assert r.stdout.strip() == "needs the virtualenv: run make install first"


def stub_python(tmp_path: Path, enterprise: bool = True) -> Path:
    """An interpreter that has (or lacks) Enterprise and, asked to serve, prints the master key it was given."""
    stub = tmp_path / "python"
    stub.write_text("#!/bin/sh\n"
                    f'if [ "$1" = -c ]; then exit {0 if enterprise else 1}; fi\n'
                    'echo "served with master key: ${RECEIPTDB_MASTER_KEY:-none}"\n')
    stub.chmod(0o755)
    return stub


def served_key(out: str) -> str:
    return re.search(r"^served with master key: (\S+)$", out, re.M).group(1)


@make
@pytest.mark.skipif(shutil.which("openssl") is None, reason="needs openssl")
def test_demo_ui_brings_a_throwaway_master_key(tmp_path):
    """DM-4: a trial licence includes crypto-shredding, which refuses to start without a master key. Unset, the target
    makes one (base64url of 32 bytes, as `enterprise/crypto-shredding.md`'s one-liner does), owner-only, and the next run uses the same
    one: the ledger records which key it was first served with and refuses another."""
    py = stub_python(tmp_path)
    first = run_make(*UI, f"PY={py}", cwd=tmp_path, env={"RECEIPTDB_LICENSE": "a-licence"})
    assert first.returncode == 0, first.stdout + first.stderr
    key = served_key(first.stdout)
    assert len(base64.urlsafe_b64decode(key)) == 32
    assert "a throwaway one for the demo, in .demo-master-key" in first.stdout
    kept = tmp_path / ".demo-master-key"
    assert kept.read_text().strip() == key and stat.S_IMODE(kept.stat().st_mode) == 0o600
    second = run_make(*UI, f"PY={py}", cwd=tmp_path, env={"RECEIPTDB_LICENSE": "a-licence"})
    assert served_key(second.stdout) == key
    # a key the operator set is used as given, and the kept one is left alone
    own = base64.urlsafe_b64encode(b"o" * 32).decode()
    third = run_make(*UI, f"PY={py}", cwd=tmp_path, env={"RECEIPTDB_LICENSE": "a-licence", "RECEIPTDB_MASTER_KEY": own})
    assert served_key(third.stdout) == own and "throwaway" not in third.stdout
    assert kept.read_text().strip() == key
    assert (ROOT / ".gitignore").read_text().count("\n.demo-master-key\n") == 1


@make
def test_demo_ui_needs_are_one_line(tmp_path):
    r = run_make(*UI, f"PY={stub_python(tmp_path)}", cwd=tmp_path)
    assert r.returncode != 0 and r.stdout.strip() == "set RECEIPTDB_LICENSE to an Enterprise licence that includes ui"
    r = run_make(*UI, f"PY={stub_python(tmp_path, enterprise=False)}", cwd=tmp_path, env={"RECEIPTDB_LICENSE": "x"})
    # the Community export words the same refusal without a make target for the tree it doesn't ship (G-41)
    ee_line = "needs ReceiptDB Enterprise: run make install-ee first" if (ROOT / "ee").exists() else (
        "needs ReceiptDB Enterprise, installed with its licence (counterfoillabs.com)")
    assert r.returncode != 0 and r.stdout.strip() == ee_line
    assert not (tmp_path / ".demo-master-key").exists()


# -- the modules' own checks


@pytest.fixture
def cold(monkeypatch, tmp_path):
    """No key in the environment, no `.env`, and a ledger that must not be reached."""
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    monkeypatch.setattr(needs, "ENV", tmp_path / ".env")

    def refuse(*a, **k):
        raise AssertionError("connected to PostgreSQL before saying what's missing")

    monkeypatch.setattr("receiptdb.Ledger.connect", refuse)
    return tmp_path


def exit_line(e: pytest.ExceptionInfo) -> str:
    message = str(e.value.code)
    assert "\n" not in message and "Traceback" not in message
    return message


def load_scenario(name: str):
    spec = importlib.util.spec_from_file_location(f"scenario_{name}", ROOT / "examples" / name / "scenario.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_require_names_the_missing_extra(cold):
    with pytest.raises(SystemExit) as e:
        needs.require(key=True, modules=("receiptdb_no_such_extra", "no_such_parent.child"), install="make install-live")
    assert exit_line(e) == "needs receiptdb_no_such_extra, no_such_parent.child: run `make install-live` first"


def test_require_reads_the_key_from_dotenv(cold):
    with pytest.raises(SystemExit) as e:
        needs.require(key=True)
    assert exit_line(e).startswith("needs an Anthropic API key: put ANTHROPIC_API_KEY=... in .env")
    (cold / ".env").write_text("# a comment\nANTHROPIC_API_KEY=sk-from-dotenv\n")
    needs.require(key=True)
    assert os.environ.pop("ANTHROPIC_API_KEY") == "sk-from-dotenv"  # the fixture restores the caller's own


@pytest.mark.parametrize("entry", ["demo.flagship --live", "demo.run_demo --live", "demo.memory_demo",
                                   "examples/langchain_rag", "examples/llamaindex_rag"])
def test_each_live_entry_point_says_what_it_needs_first(cold, monkeypatch, entry):
    if entry.startswith("examples/"):
        main = load_scenario(entry.split("/")[1]).main
        install = "make install-examples"
    else:
        module, *argv = entry.split()
        monkeypatch.setattr("sys.argv", [module, *argv])
        main = importlib.import_module(module).main
        install = "make install-live"
    with pytest.raises(SystemExit) as e:
        main()
    line = exit_line(e)
    # whichever is missing first on this machine: an extra (named with its install target) or the key
    assert line.startswith("needs an Anthropic API key") or line.endswith(f"run `{install}` first"), line


def test_live_entry_points_check_the_extra_before_importing_it(cold, monkeypatch):
    """`demo.needs` imports nothing optional, so the check runs even when an extra is missing (a blocked module)."""
    code = ("import sys; sys.modules['anthropic'] = None; sys.modules['sentence_transformers'] = None\n"
            "from demo import needs\n"
            "needs.require(key=True, modules=('anthropic', 'sentence_transformers'), install='make install-live')\n")
    r = subprocess.run([sys.executable, "-c", code], cwd=ROOT, capture_output=True, text=True, timeout=60,
                       env={**os.environ, "PYTHONPATH": os.pathsep.join([str(ROOT), *sys.path])})
    assert r.returncode == 1 and r.stderr.strip() == "needs anthropic, sentence_transformers: run `make install-live` first"


def fake(name: str, base: type = Exception) -> type:
    """A class shaped like the SDK's, by module and name, so the test needs no `anthropic` installed."""
    return type(name, (base,), {"__module__": "anthropic._exceptions"})


CONNECTION = fake("APIConnectionError")


@pytest.mark.parametrize("error, says", [
    (fake("AuthenticationError")("boom\nsecond line"), "the Anthropic API refused the key (401)"),
    (CONNECTION("boom"), "couldn't reach the Anthropic API"),
    (fake("APITimeoutError", CONNECTION)("boom"), "couldn't reach the Anthropic API"),  # a subclass counts
])
def test_run_makes_the_api_failures_one_line(error, says):
    def main():
        raise error

    with pytest.raises(SystemExit) as e:
        needs.run(main)
    assert exit_line(e).startswith(says)


def test_run_makes_no_postgres_one_line():
    def main():
        psycopg.connect("postgresql://receipt:receipt@127.0.0.1:1/receipt", connect_timeout=2)

    with pytest.raises(SystemExit) as e:
        needs.run(main)
    line = exit_line(e)
    assert line.startswith("couldn't reach PostgreSQL (") and line.endswith("run `make up-postgres`, or set RECEIPTDB_DSN")


def test_run_lets_any_other_error_through():
    def main():
        raise KeyError("a bug is a traceback")

    with pytest.raises(KeyError):
        needs.run(main)


def test_a_failed_model_download_is_one_line(capsys):
    with pytest.raises(SystemExit) as e:
        with needs.model_download("bge-small-en-v1.5", "about 130 MB"):
            raise OSError("We couldn't connect to 'https://huggingface.co' to load the files.\nmore detail")
    assert exit_line(e) == ("couldn't load bge-small-en-v1.5: the first run downloads it from Hugging Face, so it needs "
                            "the network (We couldn't connect to 'https://huggingface.co' to load the files.)")
    assert "the first run downloads about 130 MB" in capsys.readouterr().out


# -- the offline engineering demo reads cleanly (DM-7)


def test_engineering_demo_answers_with_one_passage(capsys, monkeypatch):
    from demo import run_demo
    try:
        psycopg.connect(DSN).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up-postgres`")
    monkeypatch.setattr(run_demo, "SCHEMA", "receipt_test_engineering")  # never reset the demo's own schema
    monkeypatch.setattr("sys.argv", ["run_demo"])
    run_demo.main()
    out = re.sub(r"\x1b\[[0-9;]*m", "", capsys.readouterr().out)
    scene = lambda n: out.split(f"── {n}.")[1].split(f"── {n + 1}.")[0]  # noqa: E731
    s2 = scene(2)
    assert "both answers rely on the 2024 policy" in s2
    assert s2.count("cites: https://wiki.acme.internal/it/hardware-policy-2024\n") == 2  # one passage, one source
    assert "Laptops" not in s2  # the handbook's unrelated paragraph is no longer glued on
    s3 = scene(3)
    assert "$450" in s3 and "unknown-provenance" not in s3  # verified pages of known origin
    assert "940 Mbps" not in scene(4)  # the VPN answer is the VPN passage alone
    assert "940 Mbps" in scene(5).split("commercial context")[0]


def test_the_demos_detector_needs_no_presidio(monkeypatch):
    """Both demos screen sources for personal data with the built-in pattern engine (M6-30): no Presidio, no spaCy
    model. The terminal demo builds `PiiDetector(engine="patterns")`; the launcher starts receipt serve with
    RECEIPTDB_SCAN=pii,heuristics and RECEIPTDB_PII_ENGINE=patterns. With neither package importable, the detector
    still finds the support ticket's address."""
    for name in ("presidio_analyzer", "spacy"):
        monkeypatch.setitem(sys.modules, name, None)  # an import of either fails
    from receiptdb.pii import PiiDetector
    spec = importlib.util.spec_from_file_location("demo_assistant_needs", ROOT / "examples/demo/assistant.py")
    assistant = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(assistant)
    [found] = PiiDetector(engine="patterns")._analyze([assistant.TICKET_TEXT])
    assert [(f.entity_type, f.score) for f in found] == [("EMAIL_ADDRESS", 1.0)]
    spec = importlib.util.spec_from_file_location("demo_web_launch_needs", ROOT / "examples/demo/web/launch.py")
    launch = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(launch)
    assert launch.SCAN.split(",")[0] == "pii" and launch.PII_ENGINE == "patterns"


@make
def test_the_suite_env_names_the_direct_dsn_and_the_collectors_directory(tmp_path):
    """The suite's env (PGBOUNCER_ENV) has RECEIPTDB_DIRECT_DSN in both pooler modes, as ci.yml's, and the collector's
    directory is where the running collector writes, else beside this Makefile: never the directory make ran in
    (HANDOFF's loose end, 2026-11-09). With no collector published on 54388 (and without Docker at all, on a Mac), the
    fallback: Linux runners have docker in /usr/bin, and pass because CI's collector is on 24388."""
    direct = re.search(r"^ +RECEIPTDB_DIRECT_DSN: (\S+)$", (ROOT / ".github/workflows/ci.yml").read_text(), re.M)[1]
    for target in ("test", "test-transaction-pooler"):
        r = run_make("-n", "-o", "up", target, cwd=tmp_path, env={"PATH": "/usr/bin:/bin"})
        assert r.returncode == 0, r.stderr
        assert r.stdout.count(f"RECEIPTDB_DIRECT_DSN={direct} ") == 1, r.stdout
        assert f"RECEIPTDB_TEST_COLLECTOR_DIR={ROOT}/.collector " in r.stdout, r.stdout
        assert str(tmp_path) not in r.stdout
