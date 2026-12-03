"""Whether the database replicates synchronously (roadmap M5-10, gap 4): the supported HA configuration.

With a synchronous standby and `synchronous_commit` on (or `remote_write`, `remote_apply`), a write that returned is on
the standby before a failover can promote it, so a failover loses no write that returned. Asynchronous replication can lose writes that returned (a retraction, an
erasure) and is unsupported; the feed forks itself after such a loss (migration 0033), so no event ID is handed out
twice, but what was lost stays lost. `read(conn)` is one query; `assess()` is pure. The server logs the warnings at
its start, `receipt config check` prints them, `/v1/status` reports the counts (`database.replication`) and the gauge
`receiptdb_database_synchronous_replication` follows them once a minute. Nothing refuses to start: managed HA that
replicates at the storage level shows no standby, and Patroni outside strict mode empties `synchronous_standby_names`
while its standby is away, exactly when HA is degraded and the API should keep serving.

What `pg_stat_replication` shows of a standby other than its existence needs `pg_monitor` (or superuser): without it a
standby's `sync_state` is NULL, which says nothing about whether it is synchronous (Fable's read D10). A logical
replication connection (a walsender on a logical slot: CDC, Debezium, a subscriber) is not a standby and isn't counted,
nor is a base backup (`pg_basebackup`) or a WAL archiver (`pg_receivewal`, Barman's under its own name) streaming from
it: they receive WAL and replay none (GA-10).
"""

# One literal statement (no text formatted in): each count reads the physical standbys streaming from this server. A
# walsender that isn't one is left out (GA-10): a logical one (CDC on a logical slot), one starting or stopping, and
# one whose client replays no WAL: a base backup (`pg_basebackup`: state `backup`, and its WAL stream) and a WAL
# archiver (`pg_receivewal`, Barman's `barman_receive_wal`) report no `replay_lsn`, which a standby reports from its
# first reply, whatever the client calls itself. One that is synchronous counts all the same (`pg_receivewal
# --synchronous` named in `synchronous_standby_names`: commits do wait for it). Without `pg_monitor` every column but
# the name reads NULL: the walsender counts as an unknown standby unless it has one of the two tools' own names, the
# one thing left to tell by (the name is matched there only, and never returned).
QUERY = """WITH standbys AS (
                SELECT sync_state FROM pg_stat_replication r
                WHERE CASE WHEN r.state IS NULL
                           THEN coalesce(r.application_name, '') NOT IN ('pg_basebackup', 'pg_receivewal')
                           ELSE r.state IN ('streaming', 'catchup')
                                AND (r.replay_lsn IS NOT NULL OR r.sync_state IN ('sync', 'quorum')) END
                  AND NOT EXISTS (SELECT 1 FROM pg_replication_slots s
                                  WHERE s.slot_type = 'logical' AND s.active_pid = r.pid))
           SELECT current_setting('synchronous_commit') AS synchronous_commit,
                  current_setting('synchronous_standby_names') <> '' AS standby_names_set,
                  (SELECT count(*) FROM standbys) AS standbys,
                  (SELECT count(*) FROM standbys WHERE sync_state IN ('sync', 'quorum')) AS synchronous,
                  (SELECT count(*) FROM standbys WHERE sync_state IS NULL) AS unknown"""

# Values of the gauge receiptdb_database_synchronous_replication
SYNCHRONOUS, NOT_SYNCHRONOUS, UNKNOWN = 1, 0, -1


def read(conn) -> dict:
    """The replication settings and standbys the connected server reports, in one statement: `synchronous_commit`,
    whether `synchronous_standby_names` is set (never the names), and how many standbys stream from it, are
    synchronous (`sync` or `quorum`), and can't be judged (`sync_state` unreadable without `pg_monitor`)."""
    row = conn.execute(QUERY).fetchone()
    if not isinstance(row, dict):
        row = dict(zip(("synchronous_commit", "standby_names_set", "standbys", "synchronous", "unknown"), row))
    return {"synchronous_commit": row["synchronous_commit"], "standby_names_set": bool(row["standby_names_set"]),
            "standbys": int(row["standbys"]), "synchronous": int(row["synchronous"]), "unknown": int(row["unknown"])}


def state(d: dict) -> int:
    """The gauge's value: SYNCHRONOUS (1) when a synchronous standby confirms each commit, UNKNOWN (-1) when standbys
    stream but whether one is synchronous can't be read (no `pg_monitor`), NOT_SYNCHRONOUS (0) otherwise: no standby
    confirms commits (none streams, none is synchronous, or `synchronous_commit` is `off` or `local`). A single node
    and storage-level managed HA read 0 too: alert on it only where a streaming standby is the HA."""
    if d["synchronous_commit"] in ("off", "local"):
        return NOT_SYNCHRONOUS
    if d["standby_names_set"] and d["synchronous"] > 0:
        return SYNCHRONOUS
    if d["standby_names_set"] and d["unknown"] > 0:
        return UNKNOWN
    return NOT_SYNCHRONOUS


def assess(d: dict) -> list[str]:
    """What to warn about in `read()`'s result: commits that don't wait for durability (`off`, `local`), streaming
    standbys none of which is synchronous, and a synchronous standby named but none connected (commits wait). None for
    a single node or storage-level managed HA (no streaming standby, commits on), nor for standbys whose state can't
    be read (no `pg_monitor`: unknown is not "none")."""
    out = []
    commit = d["synchronous_commit"]
    if commit == "off":
        out.append("synchronous_commit is off: a crash can lose writes that returned (retractions and erasures "
                   "included), and a failover can too; the supported setting is on")
    elif commit == "local":
        out.append("synchronous_commit is local: commits don't wait for a standby, so a failover can lose writes that "
                   "returned (retractions and erasures included); the supported setting is on, with a synchronous "
                   "standby")
    if d["standbys"] and not d["standby_names_set"]:
        out.append(f"{_standbys(d['standbys'])}, none synchronous (synchronous_standby_names is empty): if one is your "
                   "failover target, a failover can lose writes that returned (a read replica beside storage-level HA "
                   "is fine); synchronous replication is the supported HA configuration "
                   "(docs/ops/postgres.md#high-availability)")
    elif d["standbys"] and d["standby_names_set"] and not d["synchronous"] and not d["unknown"]:
        out.append(f"{_standbys(d['standbys'])}, none synchronous now (synchronous_standby_names names none that is "
                   "connected): if one is your failover target, a failover can lose writes that returned until one is")
    elif not d["standbys"] and d["standby_names_set"] and commit not in ("off", "local"):
        out.append("synchronous_standby_names is set and no standby is connected: commits wait until one is")
    return out


def summary(d: dict) -> dict:
    """What `/v1/status` reports (`database.replication`): booleans and counts only, never a standby's name or
    address. `synchronous` is None when it can't be read (no `pg_monitor`)."""
    return {"synchronous": {SYNCHRONOUS: True, NOT_SYNCHRONOUS: False, UNKNOWN: None}[state(d)],
            "synchronous_commit_on": d["synchronous_commit"] not in ("off", "local"),
            "standby_names_set": d["standby_names_set"], "standbys": d["standbys"],
            "synchronous_standbys": d["synchronous"], "unknown_standbys": d["unknown"], "warnings": len(assess(d))}


def _standbys(n: int) -> str:
    return "1 streaming standby" if n == 1 else f"{n} streaming standbys"


def _verb(n: int) -> str:
    return "confirms" if n == 1 else "confirm"


def describe(d: dict) -> str:
    """One line for `receipt config check`'s database section."""
    commit = f"synchronous_commit {d['synchronous_commit']}"
    if not d["standbys"]:
        return f"no streaming standby (a single node, or HA at the storage level); {commit}"
    if d["synchronous"]:
        return f"synchronous: {d['synchronous']} of {_standbys(d['standbys'])} {_verb(d['synchronous'])} each commit; {commit}"
    if d["standby_names_set"] and d["unknown"]:
        return (f"{_standbys(d['standbys'])}, whether synchronous unknown (their state needs pg_monitor); "
                f"synchronous_standby_names is set; {commit}")
    return f"asynchronous: {_standbys(d['standbys'])}, none synchronous; {commit}"
