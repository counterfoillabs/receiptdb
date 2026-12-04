"""The Hugging Face model the suite loads for real, pinned by revision, and how it reaches the test: from the cache.

    python -m tests.models        # fetch it into the Hugging Face cache, a bounded attempt at a time (ci.yml)

CI's "The model a test loads" step runs this before pytest on the shard that runs tests/test_scanners.py, so the
download is outside every test's 120 s timeout and retried there, and says `::warning::` when the model is still
not cached. The test loads the cached snapshot by its path (no request to huggingface.co), tries one bounded fetch
itself if it isn't cached (a laptop's first run), and skips with UNREACHABLE (tests/skips.py's one network allowance, for that test alone) only when the Hub can't be reached: a
connection refused or lost, a timeout, a 429 or 5xx. Any other failure (a revision gone, a broken install) fails.

Each attempt runs in a child process with a deadline and over plain HTTP, not Xet: on 2026-12-04 Xet transfers from
GitHub's runners stalled past the 120 s timeout on two legs of one run with nothing to end them, and the HTTP download
of the next run read slowly enough on a third to pass it."""

import os
import subprocess
import sys
import time
from pathlib import Path

# The tiny random DeBERTa-v2 (Prompt Guard 2's architecture): the files its tokenizer and PyTorch weights need, not
# the repository's ONNX and TensorFlow copies (about 19 MB against 61)
TINY_DEBERTA = ("hf-internal-testing/tiny-random-DebertaV2ForSequenceClassification",
                "035f03d5411169990d9ac33970a084ad98c0769a",
                ("*.json", "spm.model", "pytorch_model.bin"))
NEEDED = ("config.json", "spm.model", "pytorch_model.bin")
MODELS = (TINY_DEBERTA,)
UNREACHABLE = "the tiny test model isn't reachable"


ROOT = Path(__file__).resolve().parents[1]
UNREACHABLE_EXIT = 3  # the child's exit status for a Hub it couldn't reach (any other failure: 1)


class Unreachable(Exception):
    """Every attempt found the Hub unreachable: no connection, a timeout, a 429 or 5xx. The test skips with it; any
    other failure (a revision or file gone, a broken install) raises as itself and fails."""


def cached(model=TINY_DEBERTA) -> str | None:
    """The cached snapshot's directory if every file the test loads is in it, else None (not cached, or cached in
    part). Reads no network. Errors other than "not in the cache" raise."""
    from huggingface_hub import snapshot_download
    from huggingface_hub.errors import LocalEntryNotFoundError
    repo, revision, patterns = model
    try:
        path = snapshot_download(repo, revision=revision, allow_patterns=list(patterns), local_files_only=True)
    except LocalEntryNotFoundError:
        return None
    return path if all((Path(path) / name).is_file() for name in NEEDED) else None


def network_error(exc: BaseException) -> bool:
    """Whether `exc`, or an exception it was raised from, says the Hub couldn't be reached: a connection refused or
    lost, a timeout, a 429 or 5xx answer, or huggingface_hub's own "couldn't reach the Hub, nothing cached"."""
    import httpx
    from huggingface_hub.errors import HfHubHTTPError, LocalEntryNotFoundError, OverloadedError
    seen = set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        if isinstance(exc, (httpx.TransportError, LocalEntryNotFoundError, OverloadedError, ConnectionError,
                            TimeoutError)):
            return True
        if isinstance(exc, HfHubHTTPError) and exc.response is not None and (
                exc.response.status_code == 429 or exc.response.status_code >= 500):
            return True
        exc = exc.__cause__ or exc.__context__
    return False


def _child(repo: str, revision: str, patterns: list[str]) -> int:
    """One download attempt (`fetch`'s child process): 0, UNREACHABLE_EXIT, or 1 with the error printed."""
    from huggingface_hub import snapshot_download
    try:
        snapshot_download(repo, revision=revision, allow_patterns=patterns)
    except Exception as e:  # noqa: BLE001 - classified and printed: the parent decides
        print(f"{type(e).__name__}: {str(e).splitlines()[0][:300] if str(e) else ''}", file=sys.stderr)
        return UNREACHABLE_EXIT if network_error(e) else 1
    return 0


def fetch(model=TINY_DEBERTA, attempts: int = 1, timeout: float = 60.0) -> str:
    """Download `model` into the cache, each attempt in a child process killed at `timeout` seconds, over HTTP; its
    snapshot's directory. Raises Unreachable when every attempt found the Hub unreachable (or ran out of time), and
    RuntimeError at once for any other failure, which no retry mends."""
    repo, revision, patterns = model
    env = {**os.environ, "HF_HUB_DISABLE_XET": "1", "HF_HUB_DISABLE_PROGRESS_BARS": "1"}
    outcome = "no attempt"
    for attempt in range(1, attempts + 1):
        started = time.monotonic()
        try:
            done = subprocess.run([sys.executable, "-m", "tests.models", "--child", repo, revision, *patterns],
                                  cwd=ROOT, env=env, timeout=timeout, capture_output=True, text=True)
            said = (done.stderr.strip().splitlines() or [f"exit {done.returncode}"])[-1][:300]
            outcome = "ok" if done.returncode == 0 else said
        except subprocess.TimeoutExpired:
            done, outcome = None, f"no answer within {timeout:.0f} s"
        print(f"{repo}@{revision[:12]}: attempt {attempt}, {time.monotonic() - started:.1f} s, {outcome}",
              file=sys.stderr)
        if done is not None and done.returncode == 0:
            if (path := cached(model)) is None:
                raise RuntimeError(f"{repo}@{revision}: downloaded, but the cache lacks one of {NEEDED}")
            return path
        if done is not None and done.returncode != UNREACHABLE_EXIT:
            raise RuntimeError(f"{repo}@{revision}: the download failed, not for want of the network: {outcome}")
        if attempt < attempts:
            time.sleep(5 * attempt)
    raise Unreachable(f"{repo}@{revision[:12]}, {attempts} attempt(s): {outcome}")


def main(argv: list[str]) -> int:
    """Each model fetched in up to three attempts of 90 s. An unreachable Hub is a GitHub `::warning::` and exit 0
    (the test skips as UNREACHABLE, saying why: an outage of Hugging Face's must not fail a leg); any other failure an
    `::error::` and exit 1."""
    if argv[:1] == ["--child"]:
        return _child(argv[1], argv[2], argv[3:])
    failed = 0
    for model in MODELS:
        try:
            if cached(model) is None:
                fetch(model, attempts=3, timeout=90.0)
        except Unreachable as e:
            print(f"::warning::{model[0]} isn't cached and the Hub wasn't reachable ({e}); its test will skip: "
                  f"{UNREACHABLE}")
        except Exception as e:  # noqa: BLE001 - named for the log, and the step fails
            print(f"::error::{model[0]}: {type(e).__name__}: {e}")
            failed = 1
    return failed


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
