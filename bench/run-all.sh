#!/bin/bash
# Every benchmark, one at a time, first on Postgres's defaults (with pg_stat_statements loaded unless STATEMENTS=0) and
# then tuned (bench/tuning.md).
# Meant for dedicated Linux machines with nothing else running. Results and logs go to
# bench/runs/<date>-<commit>-<topology>-<pass>/ and the step timings to bench/runs/<...>-progress.log
# (the layout bench/results/ keeps; bench/runs/LATEST names the run). A repeat on the same date, commit and
# topology is <...>.2, <...>.3: a run's directory is never reused.
#   bench/run-all.sh                 both passes, Postgres on this machine
#   bench/run-all.sh default         one pass
#   STEPS="realism restricted" bench/run-all.sh   only these steps (names as in bench/runs/.../<name>.log)
#   CASCADE_FANOUT=50000 STEPS=cascade bench/run-all.sh default   the 10M cascade small, for a dry run
#   STATEMENTS=0 STEPS=api bench/run-all.sh default   the default pass without pg_stat_statements, as a control (P21)
#   SCALE_ARGS="--ef-construction 128" STEPS=scale bench/run-all.sh tuned   the scale step's own arguments, as API_ARGS
#   API_ARGS="--workers 1 2 4 8 16 24 --seconds 60 --repeat 2 --clients-per-process 8" STEPS=api bench/run-all.sh
#                                    the api step's own arguments (M5-36: the database's search ceiling)
#   API_ENV="RECEIPTDB_SEARCH_FEWER_MESSAGES=0 RECEIPTDB_SEARCH_GENERIC_PLAN=0" STEPS=api bench/run-all.sh tuned
#                                    the api steps' server with these settings (an A/B arm; NAME=VALUE words), and no
#                                    other step: environment.txt records them ("none": the commit's defaults, both
#                                    search switches on since 2026-11-05, so the example is the switches-off arm); the
#                                    generic-plan 2x2 (RECEIPTDB_SEARCH_GENERIC_PLAN) is in bench/tuning.md
#   API_POOLER=transaction STEPS=api bench/run-all.sh tuned
#                                    the api steps' server through PgBouncer in transaction mode (RECEIPTDB_POOLER=
#                                    transaction: a search opens no transaction by default; with
#                                    API_ENV="RECEIPTDB_SEARCH_IMPLICIT=0" it takes the savepoint path, the arm to
#                                    compare with), PgBouncer on the database machine
#                                    (docker-compose.pooler.yml) for those two steps alone, API_POOLER_POOL server
#                                    connections (default four times the database machine's vCPUs); bench/tuning.md
#   SOAK_MINUTES=1440 STEPS=soak-steady bench/run-all.sh tuned
#                                    GH-13's steady-state soak, on the tuned pass and only when STEPS names it: bench.soak
#                                    --profile steady (1M chunks preloaded and indexed, then RECEIPTDB_AUTO_INDEX=on, a
#                                    5,000-word Zipf vocabulary, retract rate 0.05 and ingest holding the corpus at the
#                                    preload's size), aborting under 10 GB free on the database machine. The
#                                    `soak` step is the gh13 profile, as before. SOAK_MINUTES is its length (default 60);
#                                    SOAK_ARGS its own arguments, later so they win (e.g. "--preload 2000000
#                                    --retract-rate 0.1": the vectors and their index, ~2 GB a million chunks of the
#                                    database's ~6 GB, fit the tuned pass's 8GB shared_buffers; 10M would not);
#                                    results-soak.json records every setting and shared_buffers
# Besides the figures, each pass profiles the API server under load and a batch writer with py-spy (profile-api,
# profile-writer: <pass>/profiles/, a flame graph and the top functions each; bench/profiles.py), separately from the
# steps that measure them, and ends with index-usage.txt: index and table statistics and, where pg_stat_statements is
# loaded, the costliest statements (roadmap M4-37: what the run is read for, not only its regressions).
# Each pass starts docker-compose.yml's postgres service alone (its other services are the test suite's sidecars, which
# no step uses), refuses if anything else runs on the database machine, and records in environment.txt, before the first
# step, the machine's containers and its idle CPU (as the steps' "DB CPU" reads it) and that pg_stat_statements was
# created and reset (where loaded), so bench.realism's P38 resets find it (IDLE_SECONDS, 10: the sample). Those resets
# (before each timed relabel, in the realism and cascade steps) mean index-usage.txt's costliest statements are those since
# the last one, from erasure on; the list's header says so, with pg_stat_statements_info's stats_reset.
# Postgres on another machine (the production shape): run this on the client/API machine, with the
# repository at /opt/receiptdb on both, and
#   DB_SSH=root@10.0.0.3 DB_IP=10.0.0.3 bench/run-all.sh
# DB_SSH is how to reach the database machine; DB_IP is the address Postgres listens on for this one.
# The api step's load from a third machine (so the API has every core of this one), bench/deploy.sh's `load` role:
#   DB_SSH=root@10.0.0.3 DB_IP=10.0.0.3 LOAD_SSH=root@10.0.0.4 LOAD_IP=10.0.0.4 bench/run-all.sh
# LOAD_SSH is how to reach the load machine; LOAD_IP its private address. The api and profile-api steps' servers then
# listen on this machine's address on that network (the route to LOAD_IP's source) and their load processes run there
# (bench.api_load --load-ssh); results-api.json records load_host and the load machine's CPU. Every other step is as before.
# A small API machine's figure: API_VCPUS=8 (with LOAD_SSH) runs the api steps under taskset on 8 of this machine's vCPUs,
# whole cores with their SMT siblings (4 cores x 2 on a CCX53), so the server's own pinning (API_PIN) pins inside them;
# results-api.json's server_vcpus says how many it had. Give it the counts it can use: API_ARGS="--workers 2 4 8 ...".
# The api step ends with one more search sample at its largest count under py-spy (profiles/api-step/, the run's
# results-api.json's profiled_sample), after the measured ones, so the profiler is in none of its figures.
#
# Copy every run back before the next (from your machine: bench/fetch.sh <this machine's address>): a run
# refuses to start while an earlier one here hasn't been fetched, unless AGAIN=1 (M3-30).
#
# One run at a time: bench/runs/.lock is held for the whole run (the Python steps see
# RECEIPTDB_BENCH_LOCK_HELD and don't take it again). Preflight refuses a run that couldn't finish or
# would measure the wrong thing. Each step runs in its own process group; on exit, however it happens,
# the step's group and any server a step recorded in bench/runs/pids/ are terminated and Postgres is
# stopped, so a killed run leaves nothing competing with the next one.
set -u
cd "$(dirname "$0")/.."
PY=${PY:-.venv/bin/python}  # another virtualenv for an A/B of the packages (FP-1: bench/venv-before.sh)
PASSES=${1:-"default tuned"}
DB_SSH=${DB_SSH:-}
DB_IP=${DB_IP:-}
LOAD_SSH=${LOAD_SSH:-}
LOAD_IP=${LOAD_IP:-}
LOAD_ARGS=  # the api steps' load machine (LOAD_SSH), set by the preflight
API_VCPUS=${API_VCPUS:-}  # the api steps on this many of this machine's vCPUs (whole cores), with LOAD_SSH
API_PY=  # the api steps' interpreter: $PY, under taskset with API_VCPUS
CASCADE_FANOUT=${CASCADE_FANOUT:-5000000}  # chunks under the one source: twice as many descendants
MIN_FREE_GB=${MIN_FREE_GB:-20}
STATEMENTS=${STATEMENTS:-1}  # 0: the default pass without pg_stat_statements (the tuned pass's settings load it)
# The api step's server pins its workers as `receipt serve` does (M5-41's default, one core a worker), so the one-process
# figure FP-1 reads is the pinned one; where pinning can't apply (macOS, a small set, a quota) each worker says why in
# results-api.json's workers_cpus. API_ARGS="--pin off" (later on the line, so it wins) for the unpinned control.
API_PIN="--pin auto --pin-cores 1"
API_POOLER=${API_POOLER:-}  # transaction: the api steps' server through PgBouncer on the database machine
API_POOLER_POOL=${API_POOLER_POOL:-}  # PgBouncer's server connections with API_POOLER (default: 4 x the DB machine's vCPUs)
POOLER_ADDR=  # PgBouncer's host:port with API_POOLER, set by the preflight
POOLER_ARGS=  # bench.api_load --pooler-dsn, set by pooler() each pass with API_POOLER
API_ENV=${API_ENV:-}  # NAME=VALUE words for the api steps' server alone (an A/B arm, 2026-11-05), recorded in environment.txt
DB_LOG_STEPS="chain"  # the steps whose Postgres log is kept beside them, as <step>-postgres.log (M4-61)
mkdir -p bench/runs

refuse() { echo "benchmark refused: $*" >&2; exit 1; }
for p in $PASSES; do  # an unknown name would run as neither pass's settings, and skip checks that are per pass
  case "$p" in default|tuned) ;; *) refuse "a pass is default or tuned, not '$p'" ;; esac
done
case "$STATEMENTS" in
  1) ;;
  0) [[ " $PASSES " != *" tuned "* ]] || refuse "STATEMENTS=0 is for the default pass; the tuned pass always loads pg_stat_statements" ;;
  *) refuse "STATEMENTS is 0 or 1, not '$STATEMENTS'" ;;
esac

# --- the lock
exec 9>bench/runs/.lock
flock -n 9 || refuse "another benchmark holds bench/runs/.lock: $(cat bench/runs/.lock)"
echo "$$ $0 $*" >&9
export RECEIPTDB_BENCH_LOCK_HELD=1
rm -f bench/runs/LATEST  # until this run is named: a fetch meanwhile must not take the last run for the one in progress

# --- preflight
$PY -c "import fastapi, uvicorn, httpx, numpy, pyarrow, huggingface_hub, sentence_transformers" || \
  refuse "missing dependencies: pip install -e '.[dev,live,server]' numpy pyarrow huggingface_hub"
$PY -c "import receiptdb_ee" 2>/dev/null || refuse "ReceiptDB Enterprise isn't installed (pip install -e ee): sync-memory needs it"
why=$($PY -m bench.profiles check 2>&1) || refuse "the profiles can't run: ${why}"
if [ -n "$DB_SSH" ]; then  # Postgres runs in Docker on the database machine; this one only needs ssh to it
  ssh -o BatchMode=yes "$DB_SSH" "command -v docker" >/dev/null || refuse "docker isn't installed on $DB_SSH"
else
  command -v docker >/dev/null || refuse "docker isn't installed"
fi
command -v setsid >/dev/null || refuse "setsid isn't available (this runner is for Linux)"
[ -x /usr/bin/time ] || refuse "/usr/bin/time isn't installed (apt install time)"
free_gb=$(df -BG --output=avail bench | tail -1 | tr -dc 0-9)
[ "$free_gb" -ge "$MIN_FREE_GB" ] || refuse "${free_gb} GB free under bench/; ${MIN_FREE_GB} GB needed (MIN_FREE_GB)"
reaped=$($PY -c "from bench.harness import kill_tracked; print('\n'.join(kill_tracked()))")
[ -z "$reaped" ] || echo "servers a previous run left behind: $reaped" >&2
for port in 8601 8602 8604 8608; do  # the API benchmark's ports
  ! (ss -Hltn "sport = :$port" 2>/dev/null | grep -q .) || refuse "port $port is in use"
done
if [ -n "$DB_SSH" ]; then
  [ -n "$DB_IP" ] || refuse "DB_IP is needed with DB_SSH"
  export RECEIPTDB_DSN="postgresql://receipt:receipt@$DB_IP:54329/receipt"
  ssh -o BatchMode=yes "$DB_SSH" true || refuse "can't reach $DB_SSH over ssh"
  topology=two-machines
else
  topology=one-machine
fi
if [ -n "$LOAD_SSH" ]; then  # the api steps' load generator on a third machine: its system python3, no venv
  [ -n "$LOAD_IP" ] || refuse "LOAD_IP is needed with LOAD_SSH"
  [ -n "$DB_SSH" ] || refuse "LOAD_SSH is for the two-machine run (DB_SSH): a third machine for the api steps' load"
  ssh -o BatchMode=yes "$LOAD_SSH" "python3 -c 'import sys; assert sys.version_info >= (3, 10)' && test -f /opt/receiptdb/bench/load_client.py" ||
    refuse "$LOAD_SSH needs ssh, python3 3.10 or later and /opt/receiptdb/bench/load_client.py (bench/deploy.sh's load role)"
  APP_IP=$(ip -o route get "$LOAD_IP" 2>/dev/null | sed -n 's/.* src \([^ ]*\).*/\1/p')
  [ -n "$APP_IP" ] || refuse "no route from this machine to LOAD_IP $LOAD_IP"
  LOAD_ARGS="--load-ssh $LOAD_SSH --server-host $APP_IP"
  topology=three-machines
fi
API_PY=$PY
if [ -n "$API_VCPUS" ]; then
  [ -n "$LOAD_SSH" ] || refuse "API_VCPUS needs LOAD_SSH: the load runs on another machine, so the API's vCPUs are its own"
  command -v taskset >/dev/null || refuse "taskset isn't installed (util-linux)"
  # whole cores first: the CPUs sorted by core, so 8 is 4 cores and their siblings on an SMT machine
  API_CPUS=$(lscpu -p=CPU,CORE | grep -v '^#' | sort -t, -k2,2n -k1,1n | head -n "$API_VCPUS" | cut -d, -f1 | paste -sd, -)
  [ "$(tr ',' '\n' <<<"$API_CPUS" | grep -c .)" = "$API_VCPUS" ] || refuse "API_VCPUS=$API_VCPUS: this machine has $(nproc) vCPUs"
  API_PY="taskset -c $API_CPUS $PY"
  # In words, for environment.txt and results-api.json's server_cpus_note (on the CCX53 pair: "the API on 8 of a 32-vCPU
  # machine's vCPUs (4 cores and their SMT siblings, taskset) against a 32-vCPU database host"; a CCX53's slice, not a CCX33)
  # The cores the CPUs make up, in words from lscpu's threads per core: "4 cores and their SMT siblings", or "8 cores"
  api_cores=$(lscpu -p=CPU,CORE | grep -v '^#' | grep -E "^($(tr ',' '|' <<<"$API_CPUS")),")
  api_cores=$(cut -d, -f2 <<<"$api_cores" | sort -u | grep -c .)
  if [ "$(lscpu | sed -n 's/^Thread(s) per core: *//p')" -gt 1 ] 2>/dev/null; then api_shape="$api_cores cores and their SMT siblings"
  else api_shape="$api_cores cores"; fi
  API_CPUS_NOTE="the API on $API_VCPUS of a $(nproc)-vCPU machine's vCPUs ($api_shape, taskset) against a $(ssh -o BatchMode=yes "$DB_SSH" nproc)-vCPU database host"
  export RECEIPTDB_BENCH_CPUS_NOTE=$API_CPUS_NOTE
fi
for word in $API_ENV; do  # word-split on purpose: each a setting for the api steps' server
  [[ "$word" =~ ^RECEIPTDB_[A-Z0-9_]+=[^[:space:]]*$ ]] || refuse "API_ENV: '$word' isn't RECEIPTDB_NAME=VALUE"
done
[ -z "$API_ENV" ] || API_PY="env $API_ENV $API_PY"  # the two api steps alone (bench.api_load's server inherits its env)
case "$API_POOLER" in
  "") [ -z "$API_POOLER_POOL" ] || refuse "API_POOLER_POOL is for API_POOLER=transaction" ;;
  transaction)
    # Four times the database machine's vCPUs: behind the pooler a search's round trips hold its backend idle in
    # transaction (2026-11-09, 8 vCPUs, 64 clients: a pool of 16 left 22-27 clients waiting, 32 left 0.1-1.3)
    if [ -z "$API_POOLER_POOL" ]; then
      if [ -n "$DB_SSH" ]; then db_vcpus=$(ssh -o BatchMode=yes "$DB_SSH" nproc); else db_vcpus=$(nproc); fi
      API_POOLER_POOL=$((4 * db_vcpus))
    fi
    [[ "$API_POOLER_POOL" =~ ^[1-9][0-9]*$ ]] || refuse "API_POOLER_POOL is a count of connections, not '$API_POOLER_POOL'"
    # The default pass's 100 is Postgres's own: none of the default pass's compose files may set another
    ! grep -q max_connections docker-compose.yml docker-compose.statements.yml docker-compose.remote.yml ||
      refuse "a default-pass compose file sets max_connections; the preflight's 100 for it (API_POOLER_POOL) is stale"
    for p in $PASSES; do  # a pool past a pass's max_connections would skip every api count of it (bench.api_load)
      case "$p" in
        default) max_conn=100 ;;  # Postgres's own default: docker-compose.yml sets none (checked above)
        tuned)
          max_conn=$(sed -n 's/^[[:space:]]*- max_connections=\([0-9][0-9]*\).*/\1/p' docker-compose.bench.yml)
          [[ "$max_conn" =~ ^[0-9]+$ ]] || refuse "couldn't read one max_connections=N from docker-compose.bench.yml" \
            "(got '$max_conn'); the preflight needs it to size API_POOLER_POOL" ;;
      esac
      [ $((API_POOLER_POOL + 10)) -le "$max_conn" ] || refuse "API_POOLER_POOL=$API_POOLER_POOL and 10 spare exceed the" \
        "$p pass's max_connections $max_conn; set a smaller API_POOLER_POOL or PASSES=tuned (the default, four times the" \
        "database machine's vCPUs, fits the default pass up to 22 vCPUs)"
    done
    # PgBouncer listens where Postgres does for this machine: DB_IP, or localhost on one machine
    POOLER_ADDR="${DB_IP:-127.0.0.1}:54330"
    ;;
  *) refuse "API_POOLER is transaction or unset, not '$API_POOLER'" ;;
esac
unfetched=$($PY -c "from bench.harness import unfetched; print(' '.join(unfetched()))")
[ -z "$unfetched" ] || [ "${AGAIN:-}" = 1 ] || refuse "earlier runs here haven't been copied back: $unfetched." \
  "From your machine: bench/fetch.sh <this machine's address>; or AGAIN=1 to run anyway"
tree=$($PY -c "from bench.harness import describe_tree; print(describe_tree())")  # is the code the commit named?
COMMIT_ID=$(cat COMMIT 2>/dev/null || git rev-parse HEAD)

# --- the run directory: one per run, never reused
RUN="bench/runs/$($PY -c "from bench.harness import run_name; print(run_name('$(date -u +%F)-$(git rev-parse --short HEAD 2>/dev/null || cut -c1-7 COMMIT)-$topology'))")"
PROGRESS="$RUN-progress.log"
echo "=== run ${RUN#bench/runs/} $(date -u +%FT%TZ): passes $PASSES, steps ${STEPS:-all}" > "$PROGRESS"
echo "${RUN#bench/runs/}" > bench/runs/LATEST
echo "run: $RUN"

db() {  # a shell command on the database machine (this one, or DB_SSH)
  if [ -n "$DB_SSH" ]; then ssh -o BatchMode=yes "$DB_SSH" "cd /opt/receiptdb && $*"; else bash -c "$*"; fi
}

compose() {  # compose <pass> <args...>, on the database machine
  local files="-f docker-compose.yml"
  [ "$1" = tuned ] && files="$files -f docker-compose.bench.yml"
  [ "$1" = default ] && [ "$STATEMENTS" = 1 ] && files="$files -f docker-compose.statements.yml"  # M4-37: its cost is under the noise
  # Remote, defaults: publish Postgres on the private address. Tuned uses host networking and listens there.
  [ "$1" = default ] && [ -n "$DB_IP" ] && files="$files -f docker-compose.remote.yml"
  [ -z "$API_POOLER" ] || files="$files -f docker-compose.pooler.yml"  # the api steps' PgBouncer (started by pooler)
  local listen=localhost; [ -n "$DB_IP" ] && listen="localhost,$DB_IP"
  db "RECEIPTDB_BIND_IP=$DB_IP RECEIPTDB_LISTEN=$listen RECEIPTDB_POOLER_POOL=${API_POOLER_POOL:-0} docker compose $files ${*:2}"
}

# --- cleanup, on any exit
STEP_PGID=
CURRENT_PASS=
cleanup() {
  local status=$?
  trap - EXIT INT TERM
  if [ -n "$STEP_PGID" ] && kill -0 -- "-$STEP_PGID" 2>/dev/null; then
    echo "=== stopping the running step (process group $STEP_PGID)" >> "$PROGRESS"
    kill -TERM -- "-$STEP_PGID" 2>/dev/null; sleep 3; kill -KILL -- "-$STEP_PGID" 2>/dev/null
  fi
  $PY -c "from bench.harness import kill_tracked; print('\n'.join(kill_tracked()))" 2>/dev/null | sed 's/^/=== /' >> "$PROGRESS"
  [ -z "$LOAD_SSH" ] || ssh -o BatchMode=yes "$LOAD_SSH" "pkill -f bench/load_client.py" >/dev/null 2>&1
  [ -z "$CURRENT_PASS" ] || compose "$CURRENT_PASS" down >/dev/null 2>&1
  echo "=== exit $status $(date -u +%T)" >> "$PROGRESS"
  exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

environment() {
  {
    echo "pass: $1"
    echo "commit: $COMMIT_ID"
    echo "$tree"
    echo "date: $(date -u +%FT%TZ)"
    echo "api step: bench.api_load $API_PIN ${API_ARGS:-}"  # the server's pinning (FP-1, M5-41) and any override
    echo "api steps' server settings (API_ENV): ${API_ENV:-none}"  # the A/B arm: e.g. RECEIPTDB_SEARCH_FEWER_MESSAGES=0
    if [ -n "$API_POOLER" ]; then  # the pool mode and PgBouncer's version are read again by bench.api_load (`pooler`)
      echo "api steps' pooler (API_POOLER): PgBouncer in $API_POOLER mode on the database machine, $API_POOLER_POOL server connections, at $POOLER_ADDR"
    else
      echo "api steps' pooler (API_POOLER): none (the server connects to Postgres directly)"
    fi
    [ -z "${SCALE_ARGS:-}" ] || echo "scale step: bench.scale --seconds 60 --builds 3 $SCALE_ARGS"
    if [ -n "$LOAD_SSH" ]; then  # the api steps' load machine (its CPU per run is in results-api.json's load_host_cpu)
      echo "api steps' load: $LOAD_ARGS"
      [ -z "$API_VCPUS" ] || echo "api steps' server: $API_CPUS_NOTE (API_VCPUS; CPUs $API_CPUS)"
      echo "load generator: on $(ssh -o BatchMode=yes "$LOAD_SSH" hostname) ($LOAD_IP); the api steps' server listens on $APP_IP"
      echo "round trip to the load machine: $(ping -c 20 -i 0.2 -q "$LOAD_IP" | tail -1)"
      echo "--- load machine"; ssh -o BatchMode=yes "$LOAD_SSH" "cd /opt/receiptdb && lscpu | grep -E 'Model name|^CPU\(s\)'; free -g | head -2; uname -r; python3 --version"
      ssh -o BatchMode=yes "$LOAD_SSH" "cd /opt/receiptdb && python3 bench/harness.py costs" || echo "per-call costs: failed (exit $?)"
    fi
    [ "$1" != default ] || echo "pg_stat_statements: $([ "$STATEMENTS" = 1 ] && echo loaded || echo "not loaded (STATEMENTS=0)")"
    if [ -n "$DB_SSH" ]; then
      echo "topology: two machines; Postgres at $DB_IP, benchmarks and API on $(hostname)"
      echo "round trip to the database machine: $(ping -c 20 -i 0.2 -q "$DB_IP" | tail -1)"
      echo "--- database machine"; db "lscpu | grep -E 'Model name|^CPU\(s\)'; free -g | head -2; uname -r"
      db "python3 bench/harness.py costs" || echo "per-call costs: failed (exit $?)"  # P28: the system python, no venv there
      echo "--- this machine"
    else
      echo "topology: one machine"
    fi
    lscpu | grep -E "Model name|^CPU\(s\)|Thread"
    free -g | head -2
    uname -r; lsb_release -ds 2>/dev/null
    docker --version 2>/dev/null
    $PY bench/harness.py costs || echo "per-call costs: failed (exit $?)"  # P28: what a pair's per-call figures turn on
    $PY - <<'PYEOF'
import os, psycopg
from bench.harness import client_environment
from receiptdb.ledger import DEFAULT_DSN
dsn = os.environ.get("RECEIPTDB_DSN", DEFAULT_DSN)
print("\n".join(client_environment(dsn)))  # P21: what a pair-to-pair comparison of small statements turns on
with psycopg.connect(dsn) as c:
    print(c.execute("select version()").fetchone()[0])
    print("pgvector", c.execute("select default_version from pg_available_extensions where name = 'vector'").fetchone()[0])
    for name, setting, unit in c.execute("""select name, setting, coalesce(unit, '') from pg_settings where name in
        ('shared_buffers','shared_preload_libraries','effective_cache_size','work_mem','maintenance_work_mem','max_parallel_maintenance_workers',
         'max_parallel_workers_per_gather','random_page_cost','effective_io_concurrency','wal_buffers','max_wal_size',
         'checkpoint_timeout','wal_compression','jit','huge_pages','synchronous_commit','fsync') order by 1"""):
        print(f"{name} = {setting} {unit}".rstrip())
PYEOF
    echo "database machine: $(db 'echo vm.nr_hugepages=$(sysctl -n vm.nr_hugepages) vm.dirty_bytes=$(sysctl -n vm.dirty_bytes)')"
  } > "$RUN-$1/environment.txt" 2>&1
  # Every package and its version, so two pairs' figures can be compared on what was installed (FP-1)
  { echo "python: $PY"; uv pip freeze --python "$PY" 2>/dev/null || $PY -m pip freeze; } > "$RUN-$1/pip-freeze.txt" 2>&1
}

index_usage() {  # index and table statistics since the pass started, for the index audit (M1-20)
  $PY - > "$RUN-$1/index-usage.txt" 2>&1 <<'PYEOF'
import os, psycopg
from receiptdb.ledger import DEFAULT_DSN
def show(rows, desc):
    names = [d.name for d in desc]; rows = [[str(v) for v in r] for r in rows]
    widths = [max(len(n), *(len(r[i]) for r in rows)) if rows else len(n) for i, n in enumerate(names)]
    print(" | ".join(n.ljust(w) for n, w in zip(names, widths)))
    print("-+-".join("-" * w for w in widths))
    for r in rows:
        print(" | ".join(v.ljust(w) for v, w in zip(r, widths)))
    print()
with psycopg.connect(os.environ.get("RECEIPTDB_DSN", DEFAULT_DSN)) as c:
    cur = c.execute("""select schemaname as schema, relname as "table", indexrelname as index, idx_scan as scans,
        idx_tup_read as tuples_read, pg_size_pretty(pg_relation_size(indexrelid)) as size
        from pg_stat_user_indexes where schemaname like 'receipt%' order by relname, indexrelname, schemaname""")
    show(cur.fetchall(), cur.description)
    cur = c.execute("""select schemaname as schema, relname as "table", n_tup_ins as inserts, n_tup_upd as updates,
        n_tup_hot_upd as hot_updates, n_tup_del as deletes, seq_scan, idx_scan, n_live_tup as live, n_dead_tup as dead,
        pg_size_pretty(pg_total_relation_size(relid)) as total_size
        from pg_stat_user_tables where schemaname like 'receipt%' order by relname, schemaname""")
    show(cur.fetchall(), cur.description)
    if c.execute("select 1 from pg_settings where name = 'shared_preload_libraries' "
                 "and setting like '%pg_stat_statements%'").fetchone():  # tuned always; default unless STATEMENTS=0
        c.execute("create extension if not exists pg_stat_statements")
        reset = c.execute("select stats_reset from pg_stat_statements_info").fetchone()[0]
        print(f"statements since the last reset, {reset.isoformat(timespec='seconds')} (bench.realism resets before each timed relabel, "
              "in the realism and cascade steps: the steps from erasure on)")
        # One row per statement (its whole text, cut for the list): a queryid holds its tables' OIDs, and every step
        # makes its schema afresh (CO-3). text_md5 names the whole text, so two statements alike for the cut's 160
        # characters (the records insert's variants differ some 700 in) are told apart (CO-4).
        # plan_ms: planning time, counted where pg_stat_statements.track_planning is on (the tuned pass, 2026-11-05)
        cur = c.execute("""select sum(calls) as calls, round(sum(total_exec_time))::bigint as total_ms,
            round((sum(total_exec_time) / nullif(sum(calls), 0))::numeric, 2) as mean_ms,
            round(sum(total_plan_time))::bigint as plan_ms, sum(rows) as rows,
            left(md5(query), 8) as text_md5, left(query, 160) as query
            from (select calls, total_exec_time, total_plan_time, rows, regexp_replace(query, '\\s+', ' ', 'g') as query
                  from pg_stat_statements) s
            group by s.query order by sum(total_exec_time) desc limit 40""")
        show(cur.fetchall(), cur.description)
PYEOF
}

db_host_record() {  # before a pass's first step: the database machine runs Postgres alone, its idle CPU, statements reset
  local pass=$1 pg running others
  pg=$(compose "$pass" ps -q postgres 2>/dev/null)
  running=$(db "docker ps -q --no-trunc")
  others=$(grep -vxF -e "${pg:-none}" <<<"$running" | grep . )
  {
    echo "--- database machine before the first step"
    echo "containers running:"
    db "docker ps --format '{{.Names}}  {{.Image}}  {{.Status}}'" | sed 's/^/  /'
  } | tee -a "$RUN-$pass/environment.txt"
  [ -n "$pg" ] || refuse "no Postgres container for the $pass pass"
  [ -z "$others" ] || refuse "the database machine runs containers besides Postgres (listed above, in $RUN-$pass/environment.txt);" \
    "stop them first: they'd be inside every database-CPU figure"
  # The tuned pass always loads pg_stat_statements; the default pass unless STATEMENTS=0. Created and reset here, so its
  # statistics are the steps' (on a fresh database the extension only existed once index_usage made it, after them).
  local statements=0; { [ "$pass" = tuned ] || [ "$STATEMENTS" = 1 ]; } && statements=1
  STATEMENTS_EXPECTED=$statements IDLE_SECONDS=${IDLE_SECONDS:-10} $PY - 2>&1 <<'PYEOF' | tee -a "$RUN-$pass/environment.txt"
import os, sys, time, psycopg
from bench.dbwatch import _cpu_line, cpu_cores
from receiptdb.ledger import DEFAULT_DSN
seconds = float(os.environ["IDLE_SECONDS"])
with psycopg.connect(os.environ.get("RECEIPTDB_DSN", DEFAULT_DSN), autocommit=True) as c:
    try:  # as DatabaseSampler reads it under the steps: the host's /proc/stat through Postgres
        before = _cpu_line(c.execute("select pg_read_file('/proc/stat')").fetchone()[0])
        time.sleep(seconds)
        cpu = cpu_cores(before, _cpu_line(c.execute("select pg_read_file('/proc/stat')").fetchone()[0]))
        print(f"idle CPU over {seconds:g} s: {cpu['busy']} busy cores of {cpu['cpus']} (iowait {cpu['iowait']}, steal {cpu['steal']})")
    except (psycopg.Error, ValueError, IndexError) as e:
        print(f"idle CPU: unavailable ({type(e).__name__}: {str(e).strip()})")
    loaded = bool(c.execute("select 1 from pg_settings where name = 'shared_preload_libraries' "
                            "and setting like '%pg_stat_statements%'").fetchone())
    if os.environ["STATEMENTS_EXPECTED"] == "1":
        if not loaded:
            print("pg_stat_statements: expected in shared_preload_libraries and missing")
            sys.exit(2)
        c.execute("create extension if not exists pg_stat_statements")
        c.execute("select pg_stat_statements_reset()")
        version = c.execute("select extversion from pg_extension where extname = 'pg_stat_statements'").fetchone()[0]
        print(f"pg_stat_statements: extension {version} created and its statistics reset before the first step")
    else:
        print(f"pg_stat_statements: not loaded (STATEMENTS=0){'; preloaded all the same' if loaded else ''}")
PYEOF
  [ "${PIPESTATUS[0]}" = 0 ] || refuse "the database machine's record before the steps failed (in $RUN-$pass/environment.txt)"
}

run() {  # run <pass> <name> <python args...>: one step, in its own process group, its output in <name>.log
  local pass=$1 name=$2; shift 2
  if [ -n "${STEPS:-}" ] && [[ " $STEPS " != *" $name "* ]]; then return; fi  # not among the steps asked for
  echo "=== $pass $name start $(date -u +%T)" >> "$PROGRESS"
  local since; since=$(date -u +%FT%TZ)
  touch "$RUN-$pass/.started"
  setsid /usr/bin/time -v $PY "$@" > "$RUN-$pass/$name.log" 2>&1 &
  STEP_PGID=$!
  wait "$STEP_PGID"; local status=$?
  STEP_PGID=
  echo "=== $pass $name exit $status end $(date -u +%T)" >> "$PROGRESS"
  # Only results this step wrote (bench/ also holds older, committed ones).
  find bench -maxdepth 1 -name 'results-*.json' -newer "$RUN-$pass/.started" -exec cp {} "$RUN-$pass/" \;
  # M4-61 (P31): the chain's writers log a statement or a lock wait over 100 ms; the server's log for the step is kept
  if [[ " $DB_LOG_STEPS " == *" $name "* ]]; then
    compose "$pass" logs --no-color --since "$since" postgres > "$RUN-$pass/$name-postgres.log" 2>&1
  fi
}

pooler_cpu() {  # pooler_cpu <pass> <when>: PgBouncer's cumulative CPU, so its share of the DB host's figures can be sized
  local id stat  # its cgroup's usage_usec (cgroup v2), else its process's utime + stime in clock ticks
  id=$(compose "$1" ps -q pgbouncer 2>/dev/null)
  stat=$( [ -z "$id" ] || db "docker exec $id cat /sys/fs/cgroup/cpu.stat" 2>/dev/null | grep '^usage_usec')
  [ -n "$stat" ] || stat=$( [ -z "$id" ] || db "docker exec $id cat /proc/1/stat" 2>/dev/null |
    awk '{print "utime_stime_ticks", $14 + $15}')
  echo "$2 $(date -u +%s.%N) ${stat:-unavailable}" >> "$RUN-$1/pgbouncer-cpu.txt"
}

pooler() {  # pooler <pass> up|down: API_POOLER's PgBouncer around the api steps, if either of them runs
  [ -n "$API_POOLER" ] || return 0
  if [ -n "${STEPS:-}" ] && [[ " $STEPS " != *" api "* && " $STEPS " != *" profile-api "* ]]; then return 0; fi
  if [ "$2" = up ]; then  # after db_host_record, so the database machine's record is Postgres alone
    POOLER_ARGS="--pooler-dsn postgresql://receipt:receipt@$POOLER_ADDR/receipt"
    if compose "$1" up -d --no-deps pgbouncer >"$RUN-$1/pgbouncer-up.log" 2>&1; then
      echo "=== $1 pgbouncer up ($API_POOLER mode, pool $API_POOLER_POOL) $(date -u +%T)" >> "$PROGRESS"
      pooler_cpu "$1" up
    else  # why, kept; and both api steps refuse at once instead of waiting for a console that never comes
      compose "$1" logs --no-color pgbouncer >> "$RUN-$1/pgbouncer-up.log" 2>&1
      echo "=== $1 pgbouncer failed to start $(date -u +%T): $RUN-$1/pgbouncer-up.log" >> "$PROGRESS"
      POOLER_ARGS="$POOLER_ARGS --pooler-wait 0"
    fi
  else
    pooler_cpu "$1" down
    # its log, kept before the container goes: a PgBouncer that started and then exited (port taken, Postgres
    # unreachable, a bad setting) passed `up`, and this is where it says why
    compose "$1" logs --no-color pgbouncer > "$RUN-$1/pgbouncer.log" 2>&1
    compose "$1" rm -sf pgbouncer >/dev/null 2>&1
    echo "=== $1 pgbouncer down $(date -u +%T)" >> "$PROGRESS"
  fi
}

for pass in $PASSES; do
  CURRENT_PASS=$pass
  mkdir -p "$RUN-$pass"
  compose default down -v >/dev/null 2>&1  # a fresh database for each pass
  if [ "$pass" = tuned ]; then
    db "sysctl -q vm.nr_hugepages=4400 vm.dirty_background_bytes=268435456 vm.dirty_bytes=1073741824"
  fi
  # Postgres alone: docker-compose.yml's other services (PgBouncer, Vault, the collector, the vector stores and the rest)
  # are the test suite's; no step uses them, and idle they kept 0.67 of the database host's cores busy (2026-11-03).
  compose "$pass" up -d --wait postgres >/dev/null 2>&1 || { echo "=== $pass postgres failed to start" >> "$PROGRESS"; continue; }
  environment "$pass"
  db_host_record "$pass"
  run "$pass" bench-clustered -m bench.bench --data clustered
  run "$pass" bench-uniform -m bench.bench --data uniform
  run "$pass" real -m bench.real_embeddings
  run "$pass" vector-memory -m bench.vector_memory --chunks 1000000 --builds 3  # M2-20, M5-20: halfvec against vector, 3 builds each, ef_search 40/100/400; after `real` (its cache)
  run "$pass" hybrid -m bench.hybrid
  run "$pass" restricted -m bench.restricted
  run "$pass" realism -m bench.realism --chunks 1000000 --fanout 1000000  # M2-17: selectivity, shapes, provenance tax
  if [ "$pass" = default ]; then  # M4-37: one source's cascade at 10M descendants (limitations.md names 6M); ~40 min
    run "$pass" cascade -m bench.realism --parts cascade --fanout "$CASCADE_FANOUT" --out bench/results-cascade.json
  fi
  run "$pass" erasure -m bench.erasure  # M2-18: a subject over 101,000 records erased under live load, webhook included
  pooler "$pass" up  # API_POOLER: the two api steps' PgBouncer, for them alone
  PY=$API_PY run "$pass" api -m bench.api_load $API_PIN ${API_ARGS:-} $LOAD_ARGS $POOLER_ARGS --profile-top "$RUN-$pass/profiles/api-step"  # word-split on purpose: bench.api_load's own arguments (M5-36)
  # M4-37: the profiles, each its own step so no figure above is taken under py-spy
  PY=$API_PY run "$pass" profile-api -m bench.api_load --workers 4 --seconds 30 --profile "$RUN-$pass/profiles" \
    --out "$RUN-$pass/results-profile-api.json" $LOAD_ARGS $POOLER_ARGS
  pooler "$pass" down
  run "$pass" profile-writer -m bench.profiles writer --out "$RUN-$pass/profiles"
  run "$pass" chain -m bench.chain  # M3-04: writes/s with the Enterprise audit chain on and off (ADR-0009)
  run "$pass" import-batch -m bench.import_batch --out bench/results-import-batch.json  # M4-08: batch source writes
  for mode in session transaction; do  # M4-28: a connector pass's memory and time over 200,000 rows of sync state
    run "$pass" sync-memory-$mode -m bench.sync_memory --pooler $mode --label "$COMMIT_ID" \
      --out bench/results-sync-memory-$mode.json
  done
  # Webhook catch-up of 1M events; 1M answers' export, the 10-source retract and the followups (prepared, and the
  # export again with nothing prepared, as the API's connections are behind a transaction-mode pooler: the connection
  # itself stays direct, no pooler in the path); per-tenant metering off and on
  run "$pass" webhook-catchup -m bench.webhook_catchup --events 1000000
  run "$pass" answers-scale -m bench.answers_scale --answers 1000000 --passages 10000
  run "$pass" answers-scale-unprepared -m bench.answers_scale --answers 1000000 --passages 10000 --parts export --unprepared --out bench/results-answers-scale-unprepared.json
  run "$pass" metering -m bench.metering --threads 1 4 16 32 --seconds 30 --rounds 3 --api-workers 4
  # M5-40: three builds of the 1M index on the one corpus, each fingerprinted, in results-scale.json's `builds` and
  # `build_spread` (the first build's rows stay at the top level). It replaces the `scale-m24` step and its
  # results-scale-m24.json, a replicate of the build `scale` already picks at 1M (m=24, ef_construction=256 since
  # 2026-11-04; 128 before, in the earlier runs' files).
  run "$pass" scale -m bench.scale --seconds 60 --builds 3 ${SCALE_ARGS:-}  # SCALE_ARGS="--ef-construction 128": later, so it wins
  if [ "$pass" = default ]; then run "$pass" upgrade -m bench.upgrade --chunks 1000000; fi  # 0.3.1 -> this code at 1M (M1-05)
  if [ "$pass" = default ]; then run "$pass" feed_backfill -m bench.feed_backfill --events 1000000; fi  # migration 0012 at 1M events (M2-14)
  if [ "$pass" = default ]; then RECEIPTDB_HUNT=1 run "$pass" ids -m tests.hunt.probe_random_ids 1000000; fi  # H-006: content IDs vs ordered keys (M2-15)
  if [ "$pass" = tuned ] && [[ " ${STEPS:-} " == *" soak-steady "* ]]; then  # GH-13's steady state, only when named
    run "$pass" soak-steady -m bench.soak --profile steady --minutes "${SOAK_MINUTES:-60}" ${DB_SSH:+--db-ssh "$DB_SSH"} ${SOAK_ARGS:-}
  fi
  if [ "$pass" = default ]; then run "$pass" events_retention -m bench.events_retention; fi  # archive-and-delete at 5M events (M2-13, ADR-0008)
  if [ "$pass" = default ]; then run "$pass" soak -m bench.soak --minutes 60; fi
  index_usage "$pass"
  compose "$pass" down >/dev/null 2>&1
  CURRENT_PASS=
done
echo "=== all done $(date -u +%T)" >> "$PROGRESS"
echo "done: copy it back from your machine with bench/fetch.sh <this machine's address>"
