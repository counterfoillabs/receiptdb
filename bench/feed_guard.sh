#!/usr/bin/env bash
# The cost of the feed's statement trigger on `events` (migration 0033, as 0036 left it; roadmap M5-10 PR-C, Fable's S4): pgbench A/B/C of a
# one-event INSERT into a ledger's `events`, (a) without the trigger, (b) as built, (c) with the guard's
# `SET search_path FROM CURRENT` removed (the GUC set and reset per statement). Each variant runs on its own copy of
# the same ledger schema; the difference of (b) from (a) is the trigger's cost per statement, (c) from (b) the pinned
# search path's share.
#
#   bench/feed_guard.sh <dsn> [seconds=30] [clients=8]
#
# Needs pgbench and psql, and a database with ReceiptDB's schema at version 36 or later in `receipt_bench_guard`
# (the guard as since migration 0036: a read of each of the unlogged `feed_floor` and `feed_start`, and of
# `pg_postmaster_start_time()`; the jump stubbed, never reached. To 2026-12-01 this script modelled 0033's guard, the
# one read of `feed_floor`: results before that date are that guard's)
# (`RECEIPTDB_DSN=<dsn> RECEIPTDB_SCHEMA=receipt_bench_guard receipt migrate`). Writes nothing outside the three
# schemas it makes (`receipt_bench_guard_a`, `_b`, `_c`) and drops them at the end. Not run in CI: a server measurement.
set -euo pipefail

DSN=${1:?usage: bench/feed_guard.sh <dsn> [seconds] [clients]}
SECONDS_EACH=${2:-30}
CLIENTS=${3:-8}
SOURCE=receipt_bench_guard
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

psql "$DSN" -v ON_ERROR_STOP=1 -q -c "SELECT version FROM $SOURCE.schema_versions WHERE component = 'core'" >/dev/null

for variant in a b c; do
    target="${SOURCE}_${variant}"
    psql "$DSN" -v ON_ERROR_STOP=1 -q <<SQL
DROP SCHEMA IF EXISTS $target CASCADE;
CREATE SCHEMA $target;
CREATE TABLE $target.events (LIKE $SOURCE.events INCLUDING ALL);
CREATE TABLE $target.settings (LIKE $SOURCE.settings INCLUDING ALL);
CREATE UNLOGGED SEQUENCE $target.feed_floor MINVALUE 0 START 0;
CREATE UNLOGGED SEQUENCE $target.feed_start MINVALUE 0 START 0;
SELECT setval('$target.feed_floor', 0, true),  -- jumped, under this PostgreSQL start: the guard's steady state
       setval('$target.feed_start', (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint, true);
SQL
    case $variant in
        b)  psql "$DSN" -v ON_ERROR_STOP=1 -q <<SQL
SET search_path TO $target, public;
CREATE FUNCTION $target.receiptdb_feed_jump(force boolean DEFAULT false) RETURNS bigint LANGUAGE sql AS 'SELECT NULL::bigint';
CREATE FUNCTION $target.receiptdb_feed_guard() RETURNS trigger LANGUAGE plpgsql SET search_path FROM CURRENT AS \$\$
BEGIN
    IF pg_sequence_last_value('feed_floor') IS NULL
       OR pg_sequence_last_value('feed_start')
           IS DISTINCT FROM (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint THEN
        PERFORM receiptdb_feed_jump();
    END IF;
    RETURN NULL;
END \$\$;
CREATE TRIGGER receiptdb_feed_guard BEFORE INSERT ON $target.events FOR EACH STATEMENT
    EXECUTE FUNCTION $target.receiptdb_feed_guard();
SQL
            ;;
        c)  psql "$DSN" -v ON_ERROR_STOP=1 -q <<SQL
CREATE FUNCTION $target.receiptdb_feed_jump(force boolean DEFAULT false) RETURNS bigint LANGUAGE sql AS 'SELECT NULL::bigint';
CREATE FUNCTION $target.receiptdb_feed_guard() RETURNS trigger LANGUAGE plpgsql AS \$\$
BEGIN
    IF pg_sequence_last_value('$target.feed_floor') IS NULL
       OR pg_sequence_last_value('$target.feed_start')
           IS DISTINCT FROM (extract(epoch FROM pg_postmaster_start_time()) * 1000000)::bigint THEN
        PERFORM $target.receiptdb_feed_jump();
    END IF;
    RETURN NULL;
END \$\$;
CREATE TRIGGER receiptdb_feed_guard BEFORE INSERT ON $target.events FOR EACH STATEMENT
    EXECUTE FUNCTION $target.receiptdb_feed_guard();
SQL
            ;;
    esac
    printf 'INSERT INTO %s.events (op, detail) VALUES (%s, %s);\n' "$target" "'bench'" "'{}'" >"$WORK/$variant.sql"
done

for round in 1 2 3; do  # interleaved, three rounds, so drift on the host lands on every variant
    for variant in a b c; do
        tps=$(pgbench "$DSN" -n -M prepared -c "$CLIENTS" -j "$CLIENTS" -T "$SECONDS_EACH" -f "$WORK/$variant.sql" \
              | awk '/^tps/ {print $3; exit}')
        echo "round $round variant $variant tps $tps"
    done
done

for variant in a b c; do
    psql "$DSN" -q -c "DROP SCHEMA IF EXISTS ${SOURCE}_${variant} CASCADE"
done
