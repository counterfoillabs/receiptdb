"""Start the live web demo: its schema, `receipt serve` and the page's app, all on 127.0.0.1 (`make demo-web`).

    make demo-web                  offline and deterministic: no model, no API key for one
    make demo-web ARGS=--live      the model RECEIPTDB_MODEL names writes the answers (docs/getting-started.md)

It works in its own schema, `receipt_demo_quillmere_web` (RECEIPTDB_DEMO_WEB_SCHEMA overrides it), which it makes
again at each start and each reset; it refuses a schema of that name that it didn't make. `receipt serve` always runs
with an API key (RECEIPTDB_API_KEY, or one made for this run): unset on loopback it would run unauthenticated. The
key stays in this process and the app; the page never sees it. `receipt serve` screens each new source with
RECEIPTDB_SCAN=pii,heuristics on the built-in pattern engine (RECEIPTDB_PII_ENGINE=patterns: step 5's support ticket,
offline, no model) and the offline heuristics (step 4's poisoned source), whatever RECEIPTDB_SCAN and
RECEIPTDB_PII_ENGINE say in your environment. The page's
Reset restarts the stack: the server stopped, the schema made again, the server started, the sources ingested again.
"""

import argparse
import os
import secrets
import subprocess
import sys
import threading
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT))
from demo import needs  # noqa: E402

SCHEMA = os.environ.get("RECEIPTDB_DEMO_WEB_SCHEMA", "receipt_demo_quillmere_web")
MARKER = "receiptdb demo: the live web demo (made again by each start and reset)"
# receipt serve screens each new source offline: the personal-data detector on the pattern engine raises step 5's
# support ticket (pii first, as `receipt config check` asks), and the heuristics hold step 4's planted note
SCAN, PII_ENGINE = "pii,heuristics", "patterns"


class StackError(RuntimeError):
    """The stack didn't start: one line for the terminal, or for the page's Reset."""


def fresh_schema() -> None:
    from psycopg import sql

    from receiptdb import Ledger

    led = Ledger.connect(schema=SCHEMA)
    try:
        row = led.conn.execute(
            """SELECT obj_description(n.oid, 'pg_namespace') AS note,
                      (SELECT count(*) FROM information_schema.tables t WHERE t.table_schema = n.nspname) AS tables
               FROM pg_namespace n WHERE n.nspname = %s""", (SCHEMA,)).fetchone()
        if row and row["tables"] and row["note"] != MARKER:
            raise StackError(f"schema {SCHEMA} holds tables this demo didn't make; set RECEIPTDB_DEMO_WEB_SCHEMA to "
                             "another name")
        led.init_schema(reset=True)
        led.conn.execute(sql.SQL("COMMENT ON SCHEMA {} IS {}").format(sql.Identifier(SCHEMA), sql.Literal(MARKER)))
    finally:
        led.close()


class Stack:
    """`receipt serve` on the demo's schema, bound to 127.0.0.1, with the key; restarted on reset."""

    def __init__(self, port: int, key: str):
        self.port, self.key, self.proc = port, key, None
        self.lock = threading.Lock()

    def start(self) -> None:
        fresh_schema()
        # set after the copy of the environment: a RECEIPTDB_SCAN or RECEIPTDB_PII_ENGINE of the user's never
        # combines with the demo's scanners
        env = {**os.environ, "RECEIPTDB_API_KEY": self.key, "RECEIPTDB_LOG_LEVEL": "WARNING", "RECEIPTDB_SCAN": SCAN,
               "RECEIPTDB_PII_ENGINE": PII_ENGINE}
        # constant arguments: this interpreter, the demo's schema, loopback and the port
        self.proc = subprocess.Popen([sys.executable, "-m", "receiptdb", "--schema", SCHEMA, "serve",
                                      "--host", "127.0.0.1", "--port", str(self.port)], env=env)
        import httpx
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise StackError(f"receipt serve stopped at start (exit {self.proc.returncode}); its output is above")
            try:
                if httpx.get(f"http://127.0.0.1:{self.port}/health", timeout=1).status_code == 200:
                    return
            except httpx.TransportError:
                pass
            time.sleep(0.2)
        self.stop()
        raise StackError(f"receipt serve didn't answer on 127.0.0.1:{self.port} within 60 s")

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.proc = None

    def restart(self) -> None:
        with self.lock:
            self.stop()
            self.start()


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--live", action="store_true", help="the model RECEIPTDB_MODEL names writes the answers")
    ap.add_argument("--port", type=int, default=8335, help="the page's port on 127.0.0.1 (default 8335)")
    ap.add_argument("--api-port", type=int, default=8336, help="receipt serve's port on 127.0.0.1 (default 8336)")
    args = ap.parse_args(argv)
    needs.require(modules=("fastapi", "uvicorn", "httpx", "psycopg_pool"),
                  install="pip install 'receiptdb[server]'")  # make demo-web names the clone's uv command
    if args.live:
        try:
            needs.load_env()  # the repository's .env (ANTHROPIC_API_KEY=...), as the other live demos read it
            from receiptdb.llm import chat_from_spec
            chat_from_spec()  # a missing key or SDK is one line, before anything starts
        except Exception as e:  # noqa: BLE001 - receiptdb.llm.ModelError, or the provider's own
            sys.exit(f"--live: {e} (set RECEIPTDB_MODEL and its settings: docs/getting-started.md)")

    import uvicorn

    from receiptdb.client import ReceiptClient

    from receiptdb import config

    sys.path.insert(0, str(HERE))
    from app import Checks, create_app

    stack = Stack(args.api_port, os.environ.get("RECEIPTDB_API_KEY") or secrets.token_hex(32))
    try:
        stack.start()
        rdb = ReceiptClient(f"http://127.0.0.1:{args.api_port}", api_key=stack.key)
        # the operator's check reads the database as receipt serve does: the same DSN, the demo's schema
        dsn = config.resolve(config.conninfo("RECEIPTDB_DSN")) or config.default("RECEIPTDB_DSN")
        app = create_app(rdb, live=args.live, reset=stack.restart, checks=Checks(SCHEMA, dsn))
        print(f"\nthe live demo: http://127.0.0.1:{args.port}/   (receipt serve on 127.0.0.1:{args.api_port}, "
              f"schema {SCHEMA}; Ctrl-C to stop)\n", flush=True)
        uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")
    except StackError as e:
        sys.exit(str(e))
    finally:
        stack.stop()
    return 0


if __name__ == "__main__":
    needs.run(lambda: sys.exit(main()))
