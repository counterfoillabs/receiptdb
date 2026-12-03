"""What a demo or example needs, checked before it starts, so a missing need is one line and not a traceback.

Importable without any extra installed: the live demos and the examples call `require` before they import
`anthropic`, the embedding models or the framework they show.
"""

import contextlib
import importlib.util
import os
import sys
from pathlib import Path

ENV = Path(__file__).resolve().parent.parent / ".env"
KEY_HELP = "put ANTHROPIC_API_KEY=... in .env (git-ignored) or export it"


def load_env(path: Path | None = None) -> None:
    """Minimal .env loader (the repository's `.env` by default); existing environment variables win."""
    path = path or ENV
    if not path.exists():
        return
    for line in path.read_text().splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            os.environ.setdefault(key.strip(), value.strip())


def _installed(module: str) -> bool:
    try:
        return importlib.util.find_spec(module) is not None
    except (ModuleNotFoundError, ValueError):  # a parent package is missing, or the module is blocked
        return False


def require(*, key: bool = False, modules: tuple[str, ...] = (), install: str = "") -> None:
    """Exit with one line when an extra (`modules`, installed by `install`) or the Anthropic key is missing."""
    missing = [m for m in modules if not _installed(m)]
    if missing:
        sys.exit(f"needs {', '.join(missing)}: run `{install}` first")
    if key:
        load_env()
        if not os.environ.get("ANTHROPIC_API_KEY", "").strip():
            sys.exit(f"needs an Anthropic API key: {KEY_HELP}")


@contextlib.contextmanager
def model_download(models: str, size: str):
    """Around loading local embedding models: says the first run downloads them, and makes a failed download one line."""
    print(f"loading the local embedding model{'s' if ',' in models else ''} ({models}; the first run downloads {size})…",
          flush=True)
    try:
        yield
    except OSError as e:
        sys.exit(f"couldn't load {models}: the first run downloads it from Hugging Face, so it needs the network "
                 f"({str(e).splitlines()[0] if str(e) else type(e).__name__})")


def run(main) -> None:
    """Run a demo's `main`, turning the failures a cold evaluator meets into one line each."""
    try:
        main()
    except Exception as e:
        # by name, so neither package need be installed; a subclass (psycopg's ConnectionTimeout) counts
        kinds = {(c.__module__.split(".")[0], c.__name__) for c in type(e).__mro__}
        if ("anthropic", "AuthenticationError") in kinds:
            sys.exit(f"the Anthropic API refused the key (401): {KEY_HELP}")
        if ("anthropic", "APIConnectionError") in kinds:  # APITimeoutError is one
            sys.exit("couldn't reach the Anthropic API: the live demos and the examples need the network")
        if ("psycopg", "OperationalError") in kinds:
            sys.exit(f"couldn't reach PostgreSQL ({str(e).splitlines()[0] if str(e) else 'no detail'}): "
                     "run `make up-postgres`, or set RECEIPTDB_DSN")
        raise
