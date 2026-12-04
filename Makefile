PY := .venv/bin/python
# CI's Python; the venv should match it
PYTHON ?= python3.12

.PHONY: test-fresh test-timing install install-live install-examples up up-postgres needs-venv down demo demo-enterprise demo-enterprise-live demo-ui demo-engineering demo-engineering-live demo-memory example-langchain example-llamaindex example-every-copy demo-assistant demo-web bench bench-real test test-transaction-pooler test-crash test-fault-histories test-ha test-ts coverage serve docker clean lock docs-site

# The installs come from uv.lock (M5-04): `uv sync --frozen` keeps .venv and the editable install, and --inexact keeps a
# developer's other packages. `make lock` after changing pyproject.toml's dependencies; LOCK_ARGS="--upgrade-package
# NAME" for one package.
UV ?= uv
NEEDS_UV = @command -v $(UV) >/dev/null || { echo "needs uv: brew install uv, or pipx install uv (https://docs.astral.sh/uv/)"; exit 1; }
SYNC = $(UV) sync --frozen --inexact --python $(PYTHON)

install:
	$(NEEDS_UV)
	$(SYNC) --extra dev


install-live:
	$(NEEDS_UV)
	$(SYNC) --extra dev --extra live

install-examples:
	$(NEEDS_UV)
	$(SYNC) --extra dev --extra examples

lock:
	$(NEEDS_UV)
	$(UV) lock $(LOCK_ARGS)

# The vector stores (M3-16, M4-17) have no healthcheck their images can run, so they are awaited from here: without it a
# suite started at once skips their round trips. Elasticsearch and OpenSearch take up to a minute to start.

# The docs site (roadmap M6-04, decision 124): prep turns docs/ into Starlight's pages, then Astro builds docs-site/dist
# (links checked, search indexed, the OpenAPI reference). Node 22.23.4 or later; DOCS_VERSION and DOCS_REF as prep.py's.
docs-site: docs-site/node_modules/.package-lock.json
	$(PY) docs-site/prep.py --version $${DOCS_VERSION:-1.0} --ref $${DOCS_REF:-main}
	cd docs-site && ASTRO_TELEMETRY_DISABLED=1 npx --no-install astro build
docs-site/node_modules/.package-lock.json: docs-site/package-lock.json
	cd docs-site && npm ci

up:
	docker compose up -d --wait
	@for i in $$(seq 1 120); do curl -sf -o /dev/null http://127.0.0.1:54633/healthz \
	  && curl -sf -o /dev/null http://127.0.0.1:54680/v1/.well-known/ready \
	  && curl -sf -o /dev/null -X POST -H 'content-type: application/json' -d '{}' http://127.0.0.1:54640/describe_index_stats \
	  && curl -sf -o /dev/null http://127.0.0.1:54900/minio/health/live \
	  && curl -sf -o /dev/null 'http://127.0.0.1:54932/?Action=ListQueues' \
	  && curl -sf -o /dev/null http://127.0.0.1:54943/storage/v1/b \
	  && curl -s -o /dev/null http://127.0.0.1:54910/ && curl -s -o /dev/null http://127.0.0.1:54911/ \
	  && curl -sf -o /dev/null http://127.0.0.1:54920/ && curl -sf -o /dev/null http://127.0.0.1:54921/ \
	  && curl -sf -o /dev/null http://127.0.0.1:54922/api/v2/heartbeat \
	  && exit 0; sleep 1; done; \
	  echo "Qdrant, Weaviate, Pinecone Local, MinIO, ElasticMQ, fake-gcs-server, Azurite, Elasticsearch, OpenSearch or Chroma not ready after 120 s"; exit 1

# The demos and examples need PostgreSQL alone, not the whole stack `up` starts (M6-20, DM-5).
up-postgres:
	@command -v docker >/dev/null || { echo "needs Docker (with docker compose) to run PostgreSQL"; exit 1; }
	docker compose up -d --wait postgres

needs-venv:
	@test -x $(PY) || { echo "needs the virtualenv: run make install first"; exit 1; }

down:
	docker compose down

# `make demo` is the first-meeting demo, demo-assistant (below; docs/demo.md).
demo: demo-assistant

# The Enterprise walk-through: Acme's legal and HR assistant (add ARGS=--pause for presenter mode). Offline: no API keys.
demo-enterprise: needs-venv up-postgres
	$(PY) -m demo.flagship $(ARGS)

# Live: needs ANTHROPIC_API_KEY (.env or the environment) and make install-live; the first run downloads ~130 MB.
demo-enterprise-live: needs-venv up-postgres
	$(PY) -m demo.flagship --live $(ARGS)

# Browse the walk-through's ledger in the Enterprise explorer (run `make demo-enterprise` first).
# Needs ReceiptDB Enterprise installed and RECEIPTDB_LICENSE with the ui feature. A trial licence
# includes crypto-shredding, which needs a master key: unless RECEIPTDB_MASTER_KEY is set, a throwaway one is made
# once and kept in .demo-master-key (git-ignored), so the next run's key matches the one the ledger recorded (DM-4).
DEMO_MASTER_KEY = .demo-master-key
demo-ui: needs-venv up-postgres
	@$(PY) -c 'import receiptdb_ee' 2>/dev/null || { echo "needs ReceiptDB Enterprise, installed with its licence (counterfoillabs.com)"; exit 1; }
	@test -n "$$RECEIPTDB_LICENSE" || { echo "set RECEIPTDB_LICENSE to an Enterprise licence that includes ui"; exit 1; }
	@if [ -z "$$RECEIPTDB_MASTER_KEY" ] && [ ! -s $(DEMO_MASTER_KEY) ]; then \
	  (umask 077; openssl rand -base64 32 | tr '+/' '-_' > $(DEMO_MASTER_KEY)); fi
	@key=demo-$$(openssl rand -hex 6); echo "explorer: http://127.0.0.1:8330/ui   API key: $$key   (Ctrl-C to stop)"; \
	[ -n "$$RECEIPTDB_MASTER_KEY" ] || { echo "master key: a throwaway one for the demo, in $(DEMO_MASTER_KEY)"; \
	  RECEIPTDB_MASTER_KEY=$$(cat $(DEMO_MASTER_KEY)); export RECEIPTDB_MASTER_KEY; }; \
	RECEIPTDB_API_KEY=$$key $(PY) -m receiptdb --schema receipt_demo_acme serve --port 8330

# The engineering demo: IT help desk, embedding-model migration, licence policy. Offline: no API keys.
demo-engineering: needs-venv up-postgres
	$(PY) -m demo.run_demo

# Live: needs ANTHROPIC_API_KEY and make install-live; the first run downloads two models, ~220 MB.
demo-engineering-live: needs-venv up-postgres
	$(PY) -m demo.run_demo --live

# Live: needs ANTHROPIC_API_KEY and make install-live; the first run downloads ~130 MB.
demo-memory: needs-venv up-postgres
	$(PY) -m demo.memory_demo

# Live: needs ANTHROPIC_API_KEY and make install-examples; the first run downloads ~130 MB.
example-langchain: needs-venv up-postgres
	cd examples/langchain_rag && ../../$(PY) scenario.py

example-llamaindex: needs-venv up-postgres
	cd examples/llamaindex_rag && ../../$(PY) scenario.py

# Offline: the core package and PostgreSQL, no model or key (docs/worked-example.md).
example-every-copy: needs-venv up-postgres
	cd examples/every_copy && ../../$(PY) walkthrough.py

# The first-meeting demo, "the AI assistant that shows its work" (docs/demo.md): offline, no model or key.
# ARGS=--pause to present it, ARGS="--step N" to jump, ARGS=--live for the model RECEIPTDB_MODEL names.
demo-assistant: needs-venv up-postgres
	cd examples/demo && ../../$(PY) assistant.py $(ARGS)

# The same demo as a live web page (M6-26, M6-29), in seven steps: PostgreSQL, `receipt serve` and the page's app,
# on 127.0.0.1, offline by default (examples/demo/web/launch.py). ARGS=--live for the model RECEIPTDB_MODEL names.
# The demo extra is step 5's plain stack (LangChain's InMemoryVectorStore beside ReceiptDB, whose search needs numpy).
demo-web: needs-venv up-postgres
	@$(PY) -c 'import fastapi, uvicorn, psycopg_pool, langchain_core, numpy' 2>/dev/null || { echo "needs the server and demo extras: run $(SYNC) --extra dev --extra server --extra demo"; exit 1; }
	$(PY) examples/demo/web/launch.py $(ARGS)

bench: up
	$(PY) -m bench.bench --data clustered

bench-real: up
	$(PY) -m bench.real_embeddings

# `make up` also starts PgBouncer in transaction mode (54330) and session mode (54331) for the pooler tests.
# And the two Vaults of the Vault tests (ADR-0029): Vault reaches Postgres by its compose name, not this machine's port.
# And the OpenTelemetry Collector of the SIEM export's contract tests (M3-22), which writes what it accepts to .collector/.
# And Arize Phoenix for the answer-span contract tests (M3-07), and Marquez for the OpenLineage export's (M3-08).
# And SpiceDB and OpenFGA for the authorization-engine tests (M3-10).
# And Qdrant, Weaviate and Pinecone Local for the importers' round trips (M3-16); Elasticsearch, OpenSearch and Chroma (M4-17).
# And MinIO, ElasticMQ, fake-gcs-server and Azurite for the object storage connector (M4-05).
# The collector's directory is where the running one writes: its /out bind mount, the .collector/ beside the
# docker-compose.yml whose `make up` started it (the main checkout's, for a suite run from a worktree); this Makefile's
# own directory when no collector is published on 54388 (and without Docker at all, on a Mac). Not $(CURDIR):
# `make -C` and `make -f` from elsewhere name another directory.
MAKEFILE_DIR := $(patsubst %/,%,$(dir $(abspath $(lastword $(MAKEFILE_LIST)))))
COLLECTOR_DIR = $(or $(shell docker ps -q --filter publish=54388 2>/dev/null | head -n 1 | xargs docker inspect \
	-f '{{range .Mounts}}{{if eq .Destination "/out"}}{{.Source}}{{end}}{{end}}' 2>/dev/null),$(MAKEFILE_DIR)/.collector)
# RECEIPTDB_DIRECT_DSN in both modes, as ci.yml's env: the tests that need a direct connection take it from there.
PGBOUNCER_ENV = RECEIPTDB_DIRECT_DSN=postgresql://receipt:receipt@localhost:54329/receipt \
	RECEIPTDB_TEST_PGBOUNCER_TRANSACTION_DSN=postgresql://receipt:receipt@127.0.0.1:54330/receipt \
	RECEIPTDB_TEST_PGBOUNCER_SESSION_DSN=postgresql://receipt:receipt@127.0.0.1:54331/receipt \
	RECEIPTDB_TEST_VAULT_ADDR=http://127.0.0.1:54382 RECEIPTDB_TEST_VAULT_SEALED_ADDR=http://127.0.0.1:54383 \
	RECEIPTDB_TEST_VAULT_PG_URL='postgresql://{{username}}:{{password}}@postgres:5432/receipt?sslmode=disable' \
	RECEIPTDB_TEST_COLLECTOR_DIR=$(COLLECTOR_DIR) RECEIPTDB_TEST_HEC_URL=http://127.0.0.1:54388 \
	RECEIPTDB_TEST_OTLP_URL=http://127.0.0.1:54318 RECEIPTDB_TEST_SYSLOG_URL=tcp://127.0.0.1:54514 \
	RECEIPTDB_TEST_PHOENIX_URL=http://127.0.0.1:54606 RECEIPTDB_TEST_MARQUEZ_URL=http://127.0.0.1:54500 \
	RECEIPTDB_TEST_SPICEDB_URL=http://127.0.0.1:54443 RECEIPTDB_TEST_OPENFGA_URL=http://127.0.0.1:54480 \
	RECEIPTDB_TEST_QDRANT_URL=http://127.0.0.1:54633 RECEIPTDB_TEST_WEAVIATE_URL=http://127.0.0.1:54680 \
	RECEIPTDB_TEST_PINECONE_URL=http://127.0.0.1:54640 RECEIPTDB_TEST_ELASTICSEARCH_URL=http://127.0.0.1:54920 \
	RECEIPTDB_TEST_OPENSEARCH_URL=http://127.0.0.1:54921 RECEIPTDB_TEST_CHROMA_URL=http://127.0.0.1:54922 \
	RECEIPTDB_TEST_MINIO_URL=http://127.0.0.1:54900 RECEIPTDB_TEST_SQS_URL=http://127.0.0.1:54932 \
	RECEIPTDB_TEST_GCS_URL=http://127.0.0.1:54943 RECEIPTDB_TEST_AZURITE_BLOB_URL=http://127.0.0.1:54910/devstoreaccount1 \
	RECEIPTDB_TEST_AZURITE_QUEUE_URL=http://127.0.0.1:54911/devstoreaccount1

reference:  ## re-render docs/cli.md, docs/http-api.md, docs/dsr-openapi.json and docs/configuration.md from the code (tests/test_reference.py checks them)
	$(PY) scripts/reference.py

test: up
	$(PGBOUNCER_ENV) $(PY) -m pytest -q tests $$( [ -d ee ] && $(PY) -c 'import receiptdb_ee' 2>/dev/null && echo ee/tests )

# A suite on a database like CI's: the test schemas a laptop collects (receipt, receipt_demo_acme, receipt_probe_*) dropped first.
test-fresh: up
	$(PY) scripts/drop_test_schemas.py
	$(MAKE) test

# The timing-marked tests ten times in one pooler mode (the nightly job runs both); N=3 for a quicker look.
test-timing: up
	for i in $$(seq 1 $${N:-10}); do $(PGBOUNCER_ENV) $(PY) -m pytest -q -m timing tests $$( [ -d ee ] && $(PY) -c 'import receiptdb_ee' 2>/dev/null && echo ee/tests ) || exit 1; done

# The whole suite with every request in one transaction (RECEIPTDB_POOLER=transaction, M1-01), as CI runs it too.
test-transaction-pooler: up
	$(PGBOUNCER_ENV) RECEIPTDB_POOLER=transaction $(PY) -m pytest -q tests $$( [ -d ee ] && $(PY) -c 'import receiptdb_ee' 2>/dev/null && echo ee/tests )

# The suite under line coverage on the local stack (M5-12): both pooler modes, their data combined, an HTML report in
# htmlcov/ and the total; `python scripts/check-coverage.py` then reads coverage.json against tests/coverage_floors.json.
COVERAGE_ENV = COVERAGE_PROCESS_START=$(CURDIR)/pyproject.toml COVERAGE_FILE=$(CURDIR)/.coverage RECEIPTDB_SRC=$(CURDIR)
coverage: up
	$(NEEDS_UV)
	$(SYNC) --group coverage
	rm -f .coverage .coverage.*
	$(COVERAGE_ENV) $(PGBOUNCER_ENV) $(PY) -m pytest -q tests $$( [ -d ee ] && $(PY) -c 'import receiptdb_ee' 2>/dev/null && echo ee/tests ) || true
	$(COVERAGE_ENV) $(PGBOUNCER_ENV) RECEIPTDB_POOLER=transaction $(PY) -m pytest -q tests $$( [ -d ee ] && $(PY) -c 'import receiptdb_ee' 2>/dev/null && echo ee/tests ) || true
	$(PY) -m coverage combine -q && $(PY) -m coverage json -q -o coverage.json && $(PY) -m coverage html -q
	$(PY) -m coverage report --format=total

# A real Postgres crash mid-retract (M2-19): SIGKILLs a backend in the local container, so Postgres restarts.
test-crash: up
	RECEIPTDB_CRASH_TESTS=1 $(PY) -m pytest -q tests/test_crash.py

# The fault harness's deterministic cases and a short randomized run in both pooler modes (M5-46, bench/faults/):
# its own Postgres and PgBouncers in Docker, removed after.
test-fault-histories:
	RECEIPTDB_FAULT_HISTORIES=1 $(PY) -m pytest -q tests/test_fault_histories.py

# The failover pair's smoke tests (M5-46 piece 8a, M5-10, bench/faults/pair.py): a primary and a streaming standby in
# Docker (compose project nsha, ports 56300-56303), synchronous and asynchronous, killed, black-holed and promoted;
# and a physical copy's feed fork on it (FZ-13: a base backup recovered and promoted, a crash restart), and the server
# with its synchronous standby frozen (FZ-4: reads and /ready served, writes waiting, the cause logged).
test-ha:
	RECEIPTDB_HA_TESTS=1 $(PY) -m pytest -q tests/test_failover_pair.py tests/test_physical_restore.py tests/test_standby_loss.py

serve: up
	$(PY) -m receiptdb serve

# Starts a throwaway server on :8399 (schema receipt_test_ts), runs the TypeScript client tests, stops it.
test-ts: up
	$(PY) -c "from receiptdb import Ledger; Ledger.connect(schema='receipt_test_ts').init_schema(reset=True)"
	RECEIPTDB_API_KEY=ts-test $(PY) -m receiptdb --schema receipt_test_ts serve --port 8399 & echo $$! > .ts-server.pid; \
	for i in $$(seq 1 50); do curl -sf http://127.0.0.1:8399/health >/dev/null && break; sleep 0.2; done; \
	cd clients/typescript && RECEIPTDB_URL=http://127.0.0.1:8399 RECEIPTDB_API_KEY=ts-test npm test; status=$$?; \
	kill $$(cat ../../.ts-server.pid); rm -f ../../.ts-server.pid; exit $$status

docker:
	docker compose --profile api up -d --build --wait

clean: down
	rm -rf .venv *.egg-info .pytest_cache
