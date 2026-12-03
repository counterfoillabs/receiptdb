#!/usr/bin/env bash
# The hosts the benchmark scripts must never touch, kept out of the repository so no export ships them (DM-2): the
# variable BENCH_FORBIDDEN_HOSTS (space- or comma-separated) and the untracked file
# ${BENCH_FORBIDDEN_HOSTS_FILE:-~/.config/receiptdb/forbidden-hosts} (one host per line; # starts a comment; CRLF line endings read the same).
#   . bench/forbidden-hosts.sh; refuse_forbidden "$host" ...   # exits 1 if the guard names any of them
#   bench/forbidden-hosts.sh                                    # prints the hosts, one a line (the exports' checks read it)
# With neither set, the guard names nothing and the benchmark scripts run; the exports refuse to publish without it.
forbidden_hosts() {
  local file=${BENCH_FORBIDDEN_HOSTS_FILE:-$HOME/.config/receiptdb/forbidden-hosts}
  {
    printf '%s\n' "${BENCH_FORBIDDEN_HOSTS:-}"
    [ ! -f "$file" ] || sed -e 's/#.*//' "$file"
  } | tr ' \t,\r' '\n\n\n\n' | sed -e '/^$/d' | sort -u
}

refuse_forbidden() {
  local list h
  list=$(forbidden_hosts)
  for h in "$@"; do
    if [ -n "$list" ] && printf '%s\n' "$list" | grep -qxF -- "${h#*@}"; then
      echo "refusing to touch $h: the forbidden-hosts guard names it (bench/forbidden-hosts.sh)" >&2
      exit 1
    fi
  done
}

[ "${BASH_SOURCE[0]}" != "$0" ] || forbidden_hosts
