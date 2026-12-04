# Contributing to ReceiptDB

Thanks for your interest. Bug reports, questions and pull requests are all welcome.

## Before you start
- **Bugs and feature ideas:** open an issue first for anything larger than a small fix, so we can
  agree on the approach before you spend time on it.
- **Security problems:** please don't open a public issue. See [SECURITY.md](SECURITY.md).
- **Conduct:** everyone taking part follows our [Code of Conduct](CODE_OF_CONDUCT.md).

## Development setup
```bash
make install     # .venv with ReceiptDB and its development dependencies, from uv.lock (needs uv)
make up          # PostgreSQL + pgvector and the services the integration tests use, in Docker (this machine only)
make up-postgres # PostgreSQL + pgvector alone (port 54329): enough for the demos and examples
make test        # the test suite
make demo        # the offline demo, make demo-assistant (docs/demo.md)
```

`make install` installs the exact versions in `uv.lock` with [uv](https://docs.astral.sh/uv/) (`brew install uv` or
`pipx install uv`). To add or change a dependency, edit its range in `pyproject.toml`, run `make lock`, and commit
both files; a stale lock fails the tests.

CI runs the suite with `RECEIPTDB_TEST_STRICT_SKIPS=1`: a skipped test fails the run unless its reason is one
`tests/skips.py` allows (an opt-in gate, an extra CI doesn't install), so a database or service test can't pass by
skipping. `RECEIPTDB_TEST_STRICT_SKIPS=1 make test` shows the same census locally. CI also measures line coverage and
fails a file that drops under its floor in `tests/coverage_floors.json`; a new module gets a floor in the change that
adds it. `make coverage` runs the suite under coverage in both pooler modes and writes an HTML report to `htmlcov/`.
Each CI leg runs as six shards (`RECEIPTDB_TEST_SHARD=1/6` to `6/6`, `tests/shard.py`), split by file on the
seconds in `tests/shard_durations.json`; `scripts/check-shards.py` checks that they ran every test once.

## Pull requests
- Add or update tests for what you change. Every guarantee ReceiptDB makes (labels, access,
  retraction, erasure) has a test; keep it that way.
- Schema changes that can't be written idempotently in `receiptdb/schema.sql` need a numbered
  migration and an upgrade test (see `receiptdb/migrations/README.md`).
- Note user-visible changes under **Unreleased** in `CHANGELOG.md`. A deprecation goes under its **Deprecated**
  heading, naming the thing in backticks and what replaces it, in the same change that marks it in the code
  ([docs/stability.md](docs/stability.md#versioning-and-deprecation)); a breaking change goes under **Changed** with its upgrade step.

## Sign your commits (DCO)
By contributing you certify the [Developer Certificate of Origin](https://developercertificate.org/):
that you wrote the change or otherwise have the right to submit it under this project's licence.
Add a `Signed-off-by` line to each commit with `git commit -s`.

## Licence
See [LICENSE](LICENSE). ReceiptDB Enterprise is a separate, commercial product and isn't developed
in this repository.
