"""The configuration registry (receiptdb.config, roadmap M1-13): every setting the code reads is defined
once, documented in docs/configuration.md, parsed the same way everywhere, and checked by
`receipt config check`, which prints secrets redacted and exits 1 on a bad value."""

import json
import re
from pathlib import Path

import pytest

from receiptdb import cli, config

ROOT = Path(__file__).resolve().parents[1]
PACKAGES = [ROOT / "receiptdb", ROOT / "ee" / "receiptdb_ee"]
DOC = ROOT / "docs" / "configuration.md"


def _derived(name: str) -> bool:
    """A secret setting's file form (`NAME_FILE`, ADR-0029): derived by the rule, not registered one by one."""
    base = config.SETTINGS.get(name.removesuffix(config.FILE_SUFFIX))
    return name.endswith(config.FILE_SUFFIX) and base is not None and base.secret


def _source_files():
    for package in PACKAGES:
        if package.exists():
            yield from package.rglob("*.py")


def test_every_variable_the_code_reads_is_registered_and_read_through_the_registry():
    """A setting read straight from os.environ would escape validation, the check and the docs."""
    reads = re.compile(r"""os\.environ(?:\.get|\.setdefault)?\(?\[?\s*["']([A-Z][A-Z0-9_]+)["']""")
    raw_reads = {}
    for path in _source_files():
        if path.name in ("config.py", "client.py"):  # the registry itself; the client's docstring shows a user's code
            continue
        for m in reads.finditer(path.read_text()):
            raw_reads.setdefault(m.group(1), []).append(path.relative_to(ROOT))
    allowed = {"USER",                                        # the CLI's default operator name
               "HF_HUB_DISABLE_PROGRESS_BARS", "TRANSFORMERS_VERBOSITY",  # set, not read: quiet model downloads
               "RECEIPTDB_DSN", "RECEIPTDB_SCHEMA",           # the CLI hands --dsn/--schema to worker processes
               "RECEIPTDB_PIN_SLOTS", "RECEIPTDB_PIN_PORT",   # and the worker count and address to pin by (M5-41)
               "XDG_RUNTIME_DIR"}                             # where the workers' slot files go
    unexpected = {name: files for name, files in raw_reads.items() if name not in allowed}
    assert not unexpected, f"read through receiptdb.config.get instead: {unexpected}"
    # every registered name that the code mentions is one the code reads through config.get
    mentioned = set()
    for path in _source_files():
        mentioned.update(re.findall(r"""config\.(?:get|raw|is_set|default)\(\s*["']([A-Z][A-Z0-9_]+)["']""", path.read_text()))
    unknown = mentioned - set(config.SETTINGS)
    assert not unknown, f"config.get of names the registry doesn't have: {unknown}"
    # and every RECEIPTDB_* literal anywhere in the packages is registered (a setting only a docstring names is drift)
    literals = set()
    for path in _source_files():
        literals.update(re.findall(r"\bRECEIPTDB_[A-Z0-9_]+\b", path.read_text()))
    ignore = {"RECEIPTDB_MCP_", "RECEIPTDB_MASTER_KEY_", "RECEIPTDB_TEST_",  # prefixes named as families
              "RECEIPTDB_PIN_SLOTS", "RECEIPTDB_PIN_PORT"}  # the CLI's hand-off to its workers, not settings (M5-41)
    unregistered = {n for n in literals if n not in config.SETTINGS and n not in config.KIT_VARIABLES and not _derived(n) and not any(n.startswith(p) or n == p.rstrip("_") for p in ignore)}
    assert not unregistered, f"named in the code but not in receiptdb.config: {unregistered}"


def test_every_setting_has_an_area_an_edition_and_a_description():
    """docs/configuration.md is rendered from these (M6-24 piece 6): a setting without them would have no row. A row
    shared with another setting (`row`) names one in the same area and edition that has its own description."""
    for s in config.SETTINGS.values():
        assert s.area in config.AREAS, (s.name, s.area)
        assert s.edition in config.EDITIONS, (s.name, s.edition)
        if s.row:
            head = config.SETTINGS[s.row]
            assert not s.description and not s.shown_default, f"{s.name} shares {s.row}'s row: its text is there"
            assert not head.row and (head.area, head.edition) == (s.area, s.edition), (s.name, s.row)
        assert config.description(s.name).strip(), f"{s.name} has no description"
        if s.shown_default is not None and s.default is not None:  # the Default column's text says the default
            assert s.default in s.shown_default.replace("`", ""), (s.name, s.shown_default)


def test_every_registered_setting_is_documented_and_the_doc_names_nothing_else():
    doc = DOC.read_text()
    documented = set(re.findall(r"`([A-Z][A-Z0-9_]+)`", doc)) | set(re.findall(r"\b((?:RECEIPTDB|OTEL|OPENAI|ANTHROPIC|AWS|GOOGLE|GRAPH|SLACK|CONFLUENCE)_[A-Z0-9_]+)\b", doc))
    missing = set(config.SETTINGS) - documented
    assert not missing, f"registered but not in docs/configuration.md: {missing}"
    stray = {n for n in documented if n.startswith("RECEIPTDB_") and n not in config.SETTINGS and not n.endswith("_")
             and n not in config.KIT_VARIABLES
             and not _derived(n)}
    assert not stray, f"docs/configuration.md names settings the code doesn't read: {stray}"


def test_defaults_in_the_registry_match_the_reference():
    """The `Default` column of the server table is the registry's default, so neither drifts."""
    doc = DOC.read_text()
    table = {}
    for line in doc.splitlines():
        m = re.match(r"\| `(RECEIPTDB_[A-Z0-9_]+)` \| (.*?) \| ", line)
        if m:
            table[m.group(1)] = m.group(2)
    assert table, "the server table has a Default column"
    for name, shown in table.items():
        setting = config.SETTINGS[name]
        if setting.default is not None:  # a None default is explained in prose (the server's own, half the pool, ...)
            assert setting.default in shown.replace("`", ""), (name, shown)


@pytest.mark.parametrize("name,raw,expected", [
    ("RECEIPTDB_METRICS", "off", False), ("RECEIPTDB_METRICS", "0", False), ("RECEIPTDB_METRICS", "TRUE", True),
    ("RECEIPTDB_AUTO_INDEX", "yes", True), ("RECEIPTDB_POOL_SIZE", " 12 ", 12), ("RECEIPTDB_MODEL_TIMEOUT", "7", 7.0),
    ("RECEIPTDB_POOLER", "None", "session"), ("RECEIPTDB_POOLER", "TRANSACTION", "transaction"),
    ("RECEIPTDB_GROUNDING", "claude", "model"), ("RECEIPTDB_GROUNDING", "false", "off"),
    ("RECEIPTDB_SCAN", "1", ("heuristics",)),
    ("RECEIPTDB_SCAN", "Heuristics, PromptGuard,lakera", ("heuristics", "prompt-guard", "lakera")), ("RECEIPTDB_WEBHOOK_OPS", " retract, erase ,", ("retract", "erase")),
    ("RECEIPTDB_SUBJECT_SECRET_PREVIOUS", "first,second", ("first", "second")),
    ("RECEIPTDB_MASTER_KEY", "abc", "abc"),
])
def test_values_parse_the_same_way_everywhere(name, raw, expected):
    assert config.get(name, {name: raw}) == expected


@pytest.mark.parametrize("name,raw", [
    ("RECEIPTDB_POOL_SIZE", "ten"), ("RECEIPTDB_POOL_SIZE", "0"), ("RECEIPTDB_STATEMENT_TIMEOUT", "-1"),
    ("RECEIPTDB_METRICS", "maybe"), ("RECEIPTDB_POOLER", "statement"), ("RECEIPTDB_LOG_FORMAT", "yaml"),
    ("RECEIPTDB_OIDC_MATCH", "name"), ("RECEIPTDB_SCAN", "heuristics,llamaguard"), ("RECEIPTDB_SCHEMA", "Receipt Ledger"), ("RECEIPTDB_CONTROL_SCHEMA", "1st"),
])
def test_a_bad_value_is_refused_naming_the_variable(name, raw):
    with pytest.raises(config.ConfigError, match=name):
        config.get(name, {name: raw})


def test_an_empty_value_means_unset():
    assert config.get("RECEIPTDB_POOL_SIZE", {"RECEIPTDB_POOL_SIZE": ""}) == 10
    assert config.get("RECEIPTDB_DIRECT_DSN", {"RECEIPTDB_DIRECT_DSN": "  "}) is None
    assert config.get("RECEIPTDB_GROUNDING", {"RECEIPTDB_GROUNDING": ""}) == "lexical"


def test_the_check_says_when_requiring_a_tenant_refuses_every_transcend_webhook():
    """BM-5: without Enterprise there is no tenant to name, so the setting refuses every webhook."""
    on = {"RECEIPTDB_TRANSCEND_REQUIRE_TENANT": "on"}
    assert "has no effect without RECEIPTDB_TRANSCEND_SOMBRA_URL" in "\n".join(config.check(on, enterprise=True).warnings)
    on["RECEIPTDB_TRANSCEND_SOMBRA_URL"], on["RECEIPTDB_TRANSCEND_SOMBRA_KEY"] = "https://sombra.example", "k"
    assert "refuses every Transcend webhook" in "\n".join(config.check(on, enterprise=False).warnings)
    assert "REQUIRE_TENANT" not in "\n".join(config.check(on, enterprise=True).warnings)


def test_the_check_finds_bad_values_and_combinations_that_dont_work_together(tmp_path):
    env = {"RECEIPTDB_POOL_SIZE": "ten", "RECEIPTDB_POOLER": "transaction", "RECEIPTDB_WEBHOOK_URL": "https://h/x",
           "RECEIPTDB_SIGNING_KEY": str(tmp_path / "missing.pem"), "RECEIPTDB_DSN": "not a dsn at all",
           "RECEIPTDB_GROUNDING_MODEL": "nonsense", "RECEIPTDB_WEBHOOK_OPS": "retract,teleport",
           "RECEIPTDB_SUBJECT_SECRET_PREVIOUS": "old", "RECEIPTDB_TYPO": "1", "RECEIPTDB_TRACING_STATEMENTS": "on",
           "RECEIPTDB_MEMORY_MODEL": "ollama:llama3.3", "RECEIPTDB_WEBHOOK_SECRET_PREVIOUS": "a hex secret 0.5 took"}
    report = config.check(env, enterprise=True)
    assert not report.ok
    joined = "\n".join(report.errors)
    for expected in ("RECEIPTDB_POOL_SIZE='ten'", "RECEIPTDB_DIRECT_DSN", "RECEIPTDB_WEBHOOK_SECRET", "missing.pem",
                     "not a PostgreSQL connection string", "RECEIPTDB_GROUNDING_MODEL", "teleport",
                     "RECEIPTDB_SUBJECT_SECRET_PREVIOUS", "RECEIPTDB_MEMORY_MODEL needs an embedder",
                     "RECEIPTDB_WEBHOOK_SECRET_PREVIOUS: a webhook secret is whsec_"):
        assert expected in joined, expected
    warnings = "\n".join(report.warnings)
    assert "RECEIPTDB_TYPO is not a ReceiptDB setting" in warnings
    kit = config.check({"RECEIPTDB_IMAGE": "ghcr.io/x/receiptdb-ee", "RECEIPTDB_VERSION": "1.0.0", "RECEIPTDB_PORT": "8321",
                        "RECEIPTDB_PG_PORT": "54329"}, enterprise=True)
    assert not [w for w in kit.warnings if "not a ReceiptDB setting" in w]  # the kit's own .env lines (G-37)
    assert "RECEIPTDB_TRACING_STATEMENTS has no effect" in warnings
    assert "not a dsn at all" not in json.dumps(report.as_dict())  # never the value of a DSN that failed to parse

    good = {"RECEIPTDB_API_KEY": "k", "RECEIPTDB_SUBJECT_SECRET": "s", "RECEIPTDB_POOLER": "transaction",
            "RECEIPTDB_DIRECT_DSN": "postgresql://u:p@h/d", "RECEIPTDB_WEBHOOK_URL": "https://h/x",
            "RECEIPTDB_WEBHOOK_SECRET": "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw", "RECEIPTDB_OIDC_ISSUER": "https://idp", "RECEIPTDB_OIDC_CLIENT_ID": "c",
            "RECEIPTDB_MASTER_KEY": "m", "RECEIPTDB_LICENSE": ""}
    report = config.check(good, enterprise=True)
    assert report.ok, report.errors
    assert any("RECEIPTDB_LICENSE is not" in w for w in report.warnings)
    assert any("RECEIPTDB_SUBJECT_SECRET is ignored" in w for w in report.warnings)


def test_the_check_command_prints_secrets_redacted_and_exits_1_on_an_error(capsys, monkeypatch):
    monkeypatch.setenv("RECEIPTDB_API_KEY", "hunter2")
    monkeypatch.setenv("RECEIPTDB_DSN", "postgresql://receipt:sw0rdfish@db.internal:5432/receipt?sslmode=require")
    monkeypatch.setenv("RECEIPTDB_MODEL_API_KEY", "sk-secret")
    cli.main(["config", "check", "--offline"])
    out = capsys.readouterr().out
    assert "hunter2" not in out and "sw0rdfish" not in out and "sk-secret" not in out
    assert "postgresql://receipt:***@db.internal:5432/receipt?sslmode=require" in out
    assert "RECEIPTDB_API_KEY" in out and "set (redacted)" in out
    assert "ok:" in out and "Database" not in out

    monkeypatch.setenv("RECEIPTDB_LOG_FORMAT", "yaml")  # found by the check, not by logging's setup
    with pytest.raises(SystemExit) as e:
        cli.main(["config", "check", "--offline", "--json"])
    assert e.value.code == 1
    report = json.loads(capsys.readouterr().out)
    assert report["ok"] is False and any("RECEIPTDB_LOG_FORMAT" in err for err in report["errors"])
    assert report["settings"]["RECEIPTDB_API_KEY"] == {"value": "set (redacted)", "source": "set"}
    assert report["settings"]["RECEIPTDB_POOL_SIZE"] == {"value": "10", "source": "default"}


@pytest.mark.parametrize("dsn", [
    r"host=db user=receipt password='it\'s-a-SECRETTAIL' dbname=receipt",  # libpq's escaped quote
    r"host=db user=receipt password=two\ SECRETTAIL dbname=receipt",       # and escaped space
    r"host=db password='a\\b SECRETTAIL' dbname=receipt",                  # an escaped backslash inside quotes
    "host=db password='left open SECRETTAIL",                               # a quote never closed
    "postgresql://receipt:pa@SECRETTAIL@db/receipt",                       # an @ inside the userinfo
    "postgresql://receipt@db/receipt?password=SECRETTAIL",
])
def test_redact_dsn_hides_the_whole_password_whatever_escapes_it(dsn):
    """Review GB-18: the password ended at its first quote or space, and libpq lets a backslash escape either."""
    shown = config.redact_dsn(dsn)
    assert "SECRETTAIL" not in shown and "***" in shown, shown
    assert "db" in shown


def test_the_check_command_reports_the_database_the_server_would_use(capsys):
    """Against the docker Postgres: versions, the schema's state, and the pooler probe, nothing created."""
    import psycopg

    try:
        cli.main(["--schema", "receipt_config_check_never_created", "config", "check"])
    except SystemExit as e:  # a check that fails is a failed test, unless there's no database at all
        out = capsys.readouterr().out
        if "can't connect" in out:
            pytest.skip("Postgres not running; `make up`")
        raise AssertionError(out) from e
    out = capsys.readouterr().out
    assert "Database" in out and "pgvector" in out
    assert "session (direct connections" in out or "transaction (RECEIPTDB_DIRECT_DSN" in out  # whichever mode the suite runs in
    assert "not created yet" in out
    # M5-10: whether a synchronous standby confirms commits (the suite's database is a single node, commits on)
    assert "replication" in out and "no streaming standby" in out
    with psycopg.connect(config.get("RECEIPTDB_DSN")) as conn:
        row = conn.execute("SELECT 1 FROM information_schema.schemata WHERE schema_name = %s",
                           ("receipt_config_check_never_created",)).fetchone()
        assert row is None


def test_every_secret_setting_can_be_read_from_a_file(tmp_path):
    """ADR-0029 point 5: NAME_FILE names a file holding the value (what Vault Agent and the CSI driver write), its
    trailing newline stripped; both set is an error; only secrets have the form."""
    f = tmp_path / "key"
    f.write_text("hunter2\n")
    assert config.get("RECEIPTDB_API_KEY", {"RECEIPTDB_API_KEY_FILE": str(f)}) == "hunter2"
    assert config.get("RECEIPTDB_MASTER_KEY", {"RECEIPTDB_MASTER_KEY_FILE": str(f)}) == "hunter2"  # as before: the rule
    assert config.get("VAULT_TOKEN", {"VAULT_TOKEN_FILE": str(f)}) == "hunter2"                  # other services' too
    with pytest.raises(config.ConfigError, match="RECEIPTDB_API_KEY and RECEIPTDB_API_KEY_FILE are both set"):
        config.get("RECEIPTDB_API_KEY", {"RECEIPTDB_API_KEY": "x", "RECEIPTDB_API_KEY_FILE": str(f)})
    with pytest.raises(config.ConfigError, match="RECEIPTDB_LICENSE_FILE names a file that can't be read"):
        config.get("RECEIPTDB_LICENSE", {"RECEIPTDB_LICENSE_FILE": str(tmp_path / "missing")})
    # Not a secret: RECEIPTDB_SIGNING_KEY is a path already, so no RECEIPTDB_SIGNING_KEY_FILE.
    assert config.get("RECEIPTDB_SIGNING_KEY", {"RECEIPTDB_SIGNING_KEY_FILE": str(f)}) is None
    (tmp_path / "empty").write_text("\n")
    assert config.get("RECEIPTDB_API_KEY", {"RECEIPTDB_API_KEY_FILE": str(tmp_path / "empty")}) is None


def test_a_file_form_for_another_services_setting(tmp_path):
    """BZ-8: `AWS_ACCESS_KEY_ID` is a secret (STS and IRSA rotate it with the secret), so its `_FILE` is read, and read
    again at each use; `check` warns on a `_FILE` for any registered setting that has none, not only `RECEIPTDB_*`."""
    f = tmp_path / "key-id"
    f.write_text("AKIAFIRST\n")
    env = {"AWS_ACCESS_KEY_ID_FILE": str(f), "AWS_REGION_FILE": str(f)}
    key_id = config.secret("AWS_ACCESS_KEY_ID", env)
    assert callable(key_id) and key_id() == "AKIAFIRST"
    f.write_text("AKIASECOND\n")
    assert key_id() == "AKIASECOND"
    warnings = config.check(env, enterprise=True).warnings
    assert any("AWS_REGION_FILE is not read" in w for w in warnings)
    assert not any("AWS_ACCESS_KEY_ID_FILE" in w for w in warnings)
    assert not any("HOME" in w for w in config.check({"HOME_FILE": "/x"}).warnings)  # not a setting: not ours


def test_a_file_backed_dsn_is_read_at_each_connection(tmp_path):
    """The DSNs are handed on as a function that reads the file when called: the pools call it for each new
    connection, so a password Vault rotates reaches them without a restart (ADR-0029 point 6)."""
    f = tmp_path / "dsn"
    f.write_text("postgresql://u:first@h/d\n")
    env = {"RECEIPTDB_DSN_FILE": str(f)}
    dsn = config.conninfo("RECEIPTDB_DSN", env)
    assert callable(dsn) and config.resolve(dsn) == "postgresql://u:first@h/d"
    f.write_text("postgresql://u:second@h/d\n")
    assert config.resolve(dsn) == "postgresql://u:second@h/d"
    assert config.conninfo("RECEIPTDB_DSN", {"RECEIPTDB_DSN": "postgresql://u:p@h/d"}) == "postgresql://u:p@h/d"
    assert config.conninfo("RECEIPTDB_DIRECT_DSN", {}) is None
    with pytest.raises(config.ConfigError, match="both set"):  # said at once, not at the first connection
        config.conninfo("RECEIPTDB_DSN", {**env, "RECEIPTDB_DSN": "postgresql://u:p@h/d"})


def test_the_check_reads_files_and_the_vault_settings(tmp_path):
    (tmp_path / "dsn").write_text("postgresql://u:fil3d@h/d\n")
    (tmp_path / "bad-dsn").write_text("not a dsn at all, from a file\n")
    env = {"RECEIPTDB_DSN_FILE": str(tmp_path / "dsn"), "RECEIPTDB_DIRECT_DSN_FILE": str(tmp_path / "bad-dsn"),
           "RECEIPTDB_API_KEY": "k", "RECEIPTDB_API_KEY_FILE": str(tmp_path / "dsn"),
           "RECEIPTDB_LICENSE_FILE": str(tmp_path / "missing"), "RECEIPTDB_SIGNING_KEY_FILE": "/x",
           "RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT": "dmF1bHQ6djE6YWJj", "RECEIPTDB_VAULT_AUTH": "approle",
           "VAULT_TOKEN": "s.root-ish"}
    report = config.check(env, enterprise=True)
    out = json.dumps(report.as_dict())
    assert report.as_dict()["settings"]["RECEIPTDB_DSN"] == {"value": "postgresql://u:***@h/d", "source": "file"}
    assert "fil3d" not in out and "from a file" not in out and "s.root-ish" not in out
    joined = "\n".join(report.errors)
    for expected in ("RECEIPTDB_DIRECT_DSN is not a PostgreSQL connection string",
                     "RECEIPTDB_API_KEY and RECEIPTDB_API_KEY_FILE are both set", "RECEIPTDB_LICENSE_FILE names a file",
                     "Transit's own form, vault:v<n>", "needs RECEIPTDB_MASTER_KEY_VAULT_KEY", "needs VAULT_ADDR",
                     "RECEIPTDB_VAULT_AUTH=approle needs RECEIPTDB_VAULT_ROLE_ID"):
        assert expected in joined, expected
    assert any("RECEIPTDB_SIGNING_KEY_FILE is not read" in w for w in report.warnings)
    assert not any("RECEIPTDB_DSN_FILE" in w for w in report.warnings)  # a _FILE of a secret is a known name

    vault = {"RECEIPTDB_MASTER_KEY_VAULT_CIPHERTEXT": "vault:v1:abc", "RECEIPTDB_MASTER_KEY_VAULT_KEY": "mk",
             "VAULT_ADDR": "https://vault:8200", "RECEIPTDB_LICENSE": ""}
    assert "RECEIPTDB_VAULT_AUTH=token needs VAULT_TOKEN" in "\n".join(config.check(vault, enterprise=True).errors)
    for auth, more, error in (("agent", {}, None), ("kubernetes", {}, "needs RECEIPTDB_VAULT_ROLE"),
                              ("kubernetes", {"RECEIPTDB_VAULT_ROLE": "r"}, None)):
        errors = config.check({**vault, "RECEIPTDB_VAULT_AUTH": auth, **more}, enterprise=True).errors
        assert (error in "\n".join(errors)) if error else not errors, (auth, errors)


# -- the support bundle's redaction classes (ADR-0034, decision 90: decided points 4, 6, 7 and 8; FM-2, FM-9, FM-10)

URL_ROWS = {"VAULT_ADDR", "CONFLUENCE_URL", "RECEIPTDB_OIDC_ISSUER"}
PRESENT_ROWS = {
    "RECEIPTDB_MASTER_KEY_KMS_KEY_ID", "RECEIPTDB_MASTER_KEY_GCP_KMS_KEY", "RECEIPTDB_MASTER_KEY_AZURE_KEY_ID",
    "RECEIPTDB_MASTER_KEY_VAULT_KEY", "CONFLUENCE_EMAIL", "RECEIPTDB_MCP_PRINCIPALS", "RECEIPTDB_TRANSCEND_PUBLIC_KEY",
    "RECEIPTDB_LANGFUSE_PUBLIC_KEY", "RECEIPTDB_EE_PUBLIC_KEY", "RECEIPTDB_ONETRUST_CLIENT_ID", "RECEIPTDB_OIDC_CLIENT_ID",
    "RECEIPTDB_LAKERA_PROJECT_ID", "RECEIPTDB_OPENLINEAGE_OWNERS", "RECEIPTDB_OIDC_ADMIN_GROUPS",
    "RECEIPTDB_OIDC_WRITE_GROUPS", "RECEIPTDB_OIDC_AUDIT_GROUPS", "RECEIPTDB_VAULT_ROLE_ID", "RECEIPTDB_MCP_USER",
    "RECEIPTDB_OIDC_AUDIENCE"}


def test_every_open_setting_has_a_show_class():
    """A setting of an open kind (str, list, path) that isn't secret can carry a credential or a name, so its row says
    what the bundle shows of it; a new row without a class fails here, by name."""
    missing = [s.name for s in config.SETTINGS.values()
               if s.kind in config.OPEN_KINDS and not s.secret and s.show is None]
    assert not missing, f"no show= class (value, url or present) on {missing}: ADR-0034's rule decides it"
    assert {s.show for s in config.SETTINGS.values() if s.show is not None} <= set(config.SHOW_CLASSES)
    assert all(config.show_class(s) == "present" for s in config.SETTINGS.values() if s.secret)
    dsns = [s for s in config.SETTINGS.values() if s.kind == "dsn"]
    assert dsns and all(s.secret for s in dsns), "a DSN carries its password: its row is secret (FN-3)"


def test_a_dsn_row_shows_present_whatever_its_row_says():
    """A `dsn` row that isn't marked secret would otherwise be a closed kind, shown whole with its password (FN-3)."""
    setting = config.Setting("X_DSN", "dsn")
    assert config.show_class(setting) == "present"
    shown = config.described(setting, {"X_DSN": "postgresql://u:hunter2@h/db"})
    assert "hunter2" not in json.dumps(shown) and shown["class"] == "present"


def test_the_first_classing():
    """Decided point 8's table: every URL setting `url`; what names a person, an account or a group `present`; the rest
    of the open rows `value`."""
    for s in config.SETTINGS.values():
        if s.secret or s.kind not in config.OPEN_KINDS:
            continue
        expected = ("url" if s.name.endswith("_URL") or s.name in URL_ROWS else
                    "present" if s.name in PRESENT_ROWS else "value")
        assert config.show_class(s) == expected, s.name


@pytest.mark.parametrize("raw, shape", [
    ("https://u:p@splunk.example:8088/services/collector?token=t0k#fr4gm3nt",
     {"scheme": "https", "host": "splunk.example", "port": 8088, "path_segments": 2, "query": True, "fragment": True}),
    ("https://hooks.slack.com/services/T0001/B0002/s3cr3tPathPart",
     {"scheme": "https", "host": "hooks.slack.com", "port": None, "path_segments": 4, "query": False, "fragment": False}),
    ("http://[::1]:8200", {"scheme": "http", "host": "[::1]", "port": 8200, "path_segments": 0, "query": False,
                           "fragment": False}),
    ("tcp://syslog.internal:514", {"scheme": "tcp", "host": "syslog.internal", "port": 514, "path_segments": 0,
                                   "query": False, "fragment": False}),
    ("https://user%3Apass@h.example/x", {"scheme": "https", "host": "h.example", "port": None, "path_segments": 1,
                                         "query": False, "fragment": False}),
    ("user:pass@host:8088/x", None),          # parses as scheme `user`, the password as the path (FM-2)
    ("splunk:8088", None),                    # scheme `splunk`, no host
    ("ftp://files.example/x", None),          # not a scheme a receiver here takes
    ("https://h.example:notaport/x", None),   # a port that isn't one
    ("https://[::1/x", None),                 # an unbalanced bracket
])
def test_the_url_class_over_the_probe_strings(raw, shape):
    assert config.url_shape(raw) == shape
    setting = config.SETTINGS["RECEIPTDB_WEBHOOK_URL"]
    shown = config.described(setting, {"RECEIPTDB_WEBHOOK_URL": raw})
    text = json.dumps(shown) + config.shown(setting, raw)
    for part in ("u:p", "t0k", "fr4gm3nt", "s3cr3tPathPart", "T0001", "pass", "collector", "/x"):
        assert part not in text, (raw, part, text)
    assert shown["class"] == ("url" if shape else "present")


def test_present_shows_no_length(tmp_path):
    secret = tmp_path / "token"
    secret.write_text("short\n")  # the newline is the file form's own: it is taken off
    env = {"RECEIPTDB_API_KEY_FILE": str(secret), "RECEIPTDB_MCP_PRINCIPALS": "alice@example.com, group:ops ",
           "CONFLUENCE_EMAIL": "bob@example.com \t", "RECEIPTDB_POOL_SIZE": "4"}
    key = config.described(config.SETTINGS["RECEIPTDB_API_KEY"], env)
    assert key == {"class": "present", "source": "file", "set": True, "trailing_whitespace": False}
    principals = config.described(config.SETTINGS["RECEIPTDB_MCP_PRINCIPALS"], env)
    assert principals == {"class": "present", "source": "environment", "set": True, "trailing_whitespace": True,
                          "items": 2}
    email = config.described(config.SETTINGS["CONFLUENCE_EMAIL"], env)
    assert email == {"class": "present", "source": "environment", "set": True, "trailing_whitespace": True}
    assert config.described(config.SETTINGS["RECEIPTDB_POOL_SIZE"], env) == {
        "class": "value", "source": "environment", "value": 4}
    assert config.described(config.SETTINGS["RECEIPTDB_WEBHOOK_URL"], env) == {
        "class": "url", "source": "default", "set": False}
    # A value that doesn't parse: never the value, nor the parser's message that quotes it
    bad = config.described(config.SETTINGS["RECEIPTDB_POOL_SIZE"], {"RECEIPTDB_POOL_SIZE": "s3cr3t"})
    assert bad == {"class": "value", "source": "environment", "set": True, "valid": False}


def test_config_check_cuts_urls(capsys, monkeypatch):
    """`config check` prints a URL setting by the same cut as the bundle (decided point 4); a DSN still shows all but
    its password, a `present` row as configured (its own redaction is `secret` only)."""
    monkeypatch.setenv("RECEIPTDB_SIEM_SPLUNK_URL", "https://splunk:t0ken@hec.example:8088/services/collector?k=v")
    monkeypatch.setenv("RECEIPTDB_WEBHOOK_URL", "user:hunter2@hooks.example/x")
    with pytest.raises(SystemExit):  # the webhook URL needs its secret: an error, beside the rows
        cli.main(["config", "check", "--offline", "--json"])
    report = json.loads(capsys.readouterr().out)
    assert report["settings"]["RECEIPTDB_SIEM_SPLUNK_URL"]["value"] == "https://hec.example:8088/…(2 segments)?…"
    assert report["settings"]["RECEIPTDB_WEBHOOK_URL"]["value"].startswith("set (not shown")
    assert "t0ken" not in json.dumps(report) and "hunter2" not in json.dumps(report)


def test_the_doc_names_each_settings_class():
    """docs/configuration.md's "What the support bundle shows" lists the `present` and `url` rows that aren't secret,
    exactly; every other row is `value` or a secret."""
    doc = DOC.read_text()
    section = doc[doc.index("## What the support bundle shows of each setting"):]
    section = section[:section.index("\n## ", 3)]
    for cls in ("present", "url"):
        item = section[section.index(f"- **{cls}**"):]
        item = item[:item.index("\n- **", 3)]
        named = set(re.findall(r"`([A-Z][A-Z0-9_]+)`", item))
        assert named == {s.name for s in config.SETTINGS.values() if not s.secret and config.show_class(s) == cls}, cls


def test_the_check_command_warns_when_the_role_cant_merge_the_acl_index(capsys, monkeypatch):
    """M5-43: batch writes merge the ACL index's pending list, which only its owner may; `config check` warns when
    the connecting role isn't (as the ledger finds with `acl_index_owner`), naming the owner and the fix."""
    from receiptdb import Ledger, ledger as ledger_mod
    import psycopg

    try:
        led = Ledger.connect(schema="receipt_config_check_acl")
    except psycopg.OperationalError:
        pytest.skip("Postgres not running; `make up`")
    led.init_schema(reset=True)
    real = ledger_mod.acl_index_owner

    def check(owns):
        monkeypatch.setattr(ledger_mod, "acl_index_owner",
                            lambda conn, schema: {**real(conn, schema), **({} if owns else {"owns": False})})
        try:
            cli.main(["--schema", "receipt_config_check_acl", "config", "check"])
        except SystemExit:
            pass
        return capsys.readouterr().out

    assert "doesn't own records_acl_principals_idx" not in check(True)  # the suite's role owns it
    try:
        out = check(False)
        assert "warning: the connecting role" in out and "doesn't own records_acl_principals_idx (owner " in out, out
    finally:
        led.conn.execute("DROP SCHEMA receipt_config_check_acl CASCADE")
        led.close()
