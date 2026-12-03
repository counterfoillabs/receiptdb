#!/bin/bash
# Copy every finished run on a benchmark server back to bench/runs/ here, and mark each one fetched there:
# bench/run-all.sh refuses to start while an earlier run on its machine hasn't been (M3-30).
#   bench/fetch.sh <public IP of the machine that ran bench/run-all.sh>
# The same key and KNOWN_HOSTS as bench/deploy.sh. A run still going is left for the next fetch. A run whose
# name is already taken here (fresh servers, the same date and commit) is renamed <name>.2, <name>.3.
# Keeping a run is then `cp -r bench/runs/<run>-* bench/results/` and a row in bench/results/README.md.
# Never point this at a host the forbidden-hosts guard names (bench/forbidden-hosts.sh).
set -euo pipefail
HOST=${1:?public IP of the machine that ran bench/run-all.sh}
cd "$(dirname "$0")/.."
. bench/forbidden-hosts.sh
refuse_forbidden "$HOST"
KEY=~/.ssh/receiptdb-bench
KNOWN=${KNOWN_HOSTS:-$HOME/.ssh/known_hosts}
s() { ssh -i "$KEY" -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$KNOWN" "root@$HOST" "cd /opt/receiptdb && $*"; }
names=$(s ".venv/bin/python -c 'from bench.harness import unfetched; print(\" \".join(unfetched(skip_running=True)))'")
[ -n "$names" ] || { echo "nothing to fetch on $HOST"; exit 0; }
mkdir -p bench/runs
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
for name in $names; do
  mkdir "$tmp/$name"
  s "cd bench/runs && tar -c $name-*" | tar -x -C "$tmp/$name"
  here=$(.venv/bin/python -c "from bench.harness import run_name; print(run_name('$name'))")
  for f in "$tmp/$name/$name"-*; do mv "$f" "bench/runs/$here${f#"$tmp/$name/$name"}"; done
  s "touch bench/runs/$name.fetched"
  if [ "$here" = "$name" ]; then echo "fetched bench/runs/$name-*"; else echo "fetched $name as bench/runs/$here-* (the name was taken here)"; fi
done
