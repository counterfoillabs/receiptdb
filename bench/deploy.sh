#!/bin/bash
# Put this working tree on fresh throwaway servers and prepare them for bench/run-all.sh (two machines).
#   bench/deploy.sh <db public IP> <app public IP> <db private IP> [<load public IP> <load private IP>]
# The optional third machine (a CCX33 is enough: bench/tuning.md) runs the api steps' load generator, so the API has
# every core of the app machine; it gets the same tree, the `load` role, and the app machine's key over the private network.
# Uses ~/.ssh/receiptdb-bench, ships the committed tree (git archive HEAD) plus bench/ as it is on disk
# to /opt/receiptdb on both, names the hosts, lets the app machine ssh to the database machine over
# the private network, and runs bench/setup-server.sh with the right role on each. Then, on the app machine:
#   DB_SSH=root@<db private IP> DB_IP=<db private IP> bench/run-all.sh
# (with a load machine, add LOAD_SSH=root@<load private IP> LOAD_IP=<load private IP>)
# and after each run, from here: bench/fetch.sh <app public IP>. A server's tree has no git: COMMIT names the
# commit and .shipped lists a checksum of every file shipped, so a run's environment.txt names any file
# changed since (one copied over by hand).
# Never point this at a host the forbidden-hosts guard names (bench/forbidden-hosts.sh).
set -eu
DB=${1:?db public IP} APP=${2:?app public IP} DB_PRIV=${3:?db private IP} LOAD=${4:-} LOAD_PRIV=${5:-}
[ -z "$LOAD" ] || [ -n "$LOAD_PRIV" ] || { echo "a load machine needs its private IP too (the fifth argument)" >&2; exit 1; }
cd "$(dirname "$0")/.."
. bench/forbidden-hosts.sh
refuse_forbidden "$DB" "$APP" "$DB_PRIV" ${LOAD:+"$LOAD" "$LOAD_PRIV"}
KEY=~/.ssh/receiptdb-bench
# Recreated servers reuse IPs with new host keys: KNOWN_HOSTS=<file> keeps them out of ~/.ssh/known_hosts.
KNOWN=${KNOWN_HOSTS:-$HOME/.ssh/known_hosts}
s() { ssh -i "$KEY" -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$KNOWN" "$@"; }
commit=$(git rev-parse HEAD)
for pair in "$DB db" "$APP app" ${LOAD:+"$LOAD load"}; do
  set -- $pair
  git archive --format=tar HEAD | s "root@$1" "mkdir -p /opt/receiptdb && tar -x -C /opt/receiptdb"
  tar -c bench/*.sh | s "root@$1" "tar -x -C /opt/receiptdb"   # the runner and setup as they are on disk
  scripts/release-archives.sh >/dev/null && tar -c tests/releases | s "root@$1" "tar -x -C /opt/receiptdb"  # for bench/upgrade.py
  s "root@$1" "echo $commit > /opt/receiptdb/COMMIT && hostnamectl set-hostname receiptdb-bench-$2"
  s "root@$1" "cd /opt/receiptdb && find . -type f ! -path './.venv*/*' ! -path './bench/runs/*' ! -path './bench/.cache/*' \
    ! -path '*/__pycache__/*' ! -path '*.egg-info/*' ! -path './tests/releases/*' ! -name .shipped -print0 | sort -z | xargs -0 sha256sum > .shipped"
  echo "shipped $commit to receiptdb-bench-$2 ($1)"
done
pub=$(s "root@$APP" 'test -f ~/.ssh/id_ed25519 || ssh-keygen -q -t ed25519 -N "" -f ~/.ssh/id_ed25519; cat ~/.ssh/id_ed25519.pub')
for pair in "$DB $DB_PRIV" ${LOAD:+"$LOAD $LOAD_PRIV"}; do  # the app machine reaches each over the private network
  set -- $pair
  s "root@$1" "grep -qF '$pub' ~/.ssh/authorized_keys || echo '$pub' >> ~/.ssh/authorized_keys"
  s "root@$APP" "ssh -o BatchMode=yes -o StrictHostKeyChecking=accept-new root@$2 hostname"
done
s "root@$DB" "cd /opt/receiptdb && bash bench/setup-server.sh db" > /dev/null &
[ -z "$LOAD" ] || s "root@$LOAD" "cd /opt/receiptdb && bash bench/setup-server.sh load" > /dev/null &
s "root@$APP" "cd /opt/receiptdb && bash bench/setup-server.sh app" > /dev/null
wait
echo "ready: on root@$APP run  cd /opt/receiptdb && DB_SSH=root@$DB_PRIV DB_IP=$DB_PRIV${LOAD:+ LOAD_SSH=root@$LOAD_PRIV LOAD_IP=$LOAD_PRIV} bench/run-all.sh"
