"""The M5-09 restore harness's pure part (`bench/restore_checks.py`, `internal/roadmap/m5-09-design.md` section 5) and
`bench.harness.licensed`, without a database or Docker: the change feed after a restore on four histories (W4's
identity `(id, op, at)`, "redacted" content), state diffs, the recovery settings and the commands' guards, the anchors
a restored chain can pass, the expectations and verdicts over every cell with and without PR-B and PR-C, the plan and
its disk refusal, the summary, and the facts read from captured recovery logs."""

import os
from pathlib import Path

import pytest

from bench import restore_checks as rc
from bench.restore_checks import FORK_GAP, Cell

def ev(i, seq, op="write", at=None, detail=None, record_id=None):
    return {"id": i, "feed_seq": seq, "op": op, "at": at or f"2026-11-25T10:00:{i % 60:02d}+00:00",
            "record_id": record_id or f"r{i}", "detail": detail or {"n": i}}


# The consumer's history before the loss: events 1..10, its cursor c2 = 10. The restore keeps 1..4 (max 4).
BEFORE = [ev(i, i) for i in range(1, 11)]
SEEN = {e["id"]: rc.event_identity(e) for e in BEFORE}
C2 = 10
FIXTURES = Path(__file__).parent / "fixtures" / "restore"  # bench.restore_stack rehearse --fixtures


def after_restore(new_ids, *, kept=4, redact=()):
    """The restored ledger's events (1..kept, their content redacted for `redact`) and new events with `new_ids` (an
    hour later: another `at`), each stamped in feed order after the restored ones."""
    kept_events = [ev(i, i, detail={"redacted": True}) if i in redact else ev(i, i) for i in range(1, kept + 1)]
    new = [ev(i, kept + n + 1, op="retract", at=f"2026-11-25T11:00:{n:02d}+00:00") for n, i in enumerate(new_ids)]
    return kept_events + new, [e["id"] for e in new]


def test_no_loss_delivers_only_the_new_events():
    """P-end's history: the cursor's event is there, new IDs follow it; nothing replayed, skipped or reused."""
    events, new = after_restore(range(11, 16), kept=10)
    got = rc.classify_feed(SEEN, rc.model_feed_after(events, C2), new, 10)
    assert (got["new"], got["replay"], got["w4_violation"], got["skipped"]) == (5, 0, 0, 0)
    assert got["w4_holds"] and got["first_new"] == "max+1"


def test_a_lost_cursor_replays_from_the_start_and_reused_ids_violate_w4():
    """Five new events after the restore, none reaching the cursor's ID: the feed replays everything (the cursor's ID
    names no event), and the five new ones carry IDs the consumer saw on other events (W4), which a de-duplicating
    consumer drops; one restored event whose detail an erasure redacted is the same event, not a violation."""
    events, new = after_restore(range(5, 10), redact=(2,))
    delivered = rc.model_feed_after(events, C2)
    assert [e["id"] for e in delivered] == [1, 2, 3, 4, 5, 6, 7, 8, 9]
    got = rc.classify_feed(SEEN, delivered, new, 4)
    assert (got["replay"], got["redacted"], got["w4_violation"], got["skipped"]) == (3, 1, 5, 0)
    assert got["violation_ids"] == [5, 6, 7, 8, 9] and got["lost_by_dedup"] == 5 and not got["w4_holds"]


def test_a_new_event_reusing_the_cursors_id_makes_the_feed_skip_the_ones_before_it():
    """Enough new events to reuse the cursor's ID: the feed seeks from that new event, silently skipping 5..10."""
    events, new = after_restore(range(5, 21))
    delivered = rc.model_feed_after(events, C2)
    assert [e["id"] for e in delivered] == list(range(11, 21))
    got = rc.classify_feed(SEEN, delivered, new, 4)
    assert (got["new"], got["w4_violation"], got["skipped"]) == (10, 0, 6)
    assert got["skipped_ids"] == [5, 6, 7, 8, 9, 10] and got["lost_by_dedup"] == 6


def test_a_forked_sequence_keeps_w4_and_replays_instead():
    """PR-C's fork, or the manual setval: new IDs past 2^32 + max. The cursor still names no event, so the feed replays
    from the start, but no ID is reused and nothing is skipped."""
    events, new = after_restore(range(FORK_GAP + 5, FORK_GAP + 10))
    got = rc.classify_feed(SEEN, rc.model_feed_after(events, C2), new, 4)
    assert (got["replay"], got["new"], got["w4_violation"], got["skipped"]) == (4, 5, 0, 0)
    assert got["w4_holds"] and got["first_new"] == ">max+2^32"


def test_a_duplicate_in_one_resumption_is_counted_once():
    events, new = after_restore(range(11, 13), kept=10)
    delivered = rc.model_feed_after(events, C2)
    got = rc.classify_feed(SEEN, delivered + delivered[-1:], new, 10)
    assert (got["new"], got["duplicate"]) == (2, 1)


def test_the_model_pages_and_an_empty_cursor_reads_from_the_start():
    events, _ = after_restore(range(5, 8))
    assert [e["id"] for e in rc.model_feed_after(events, 0, limit=3)] == [1, 2, 3]
    assert [e["id"] for e in rc.model_feed_after(events, 4)] == [5, 6, 7]


@pytest.mark.parametrize("first, cls", [(5, "max+1"), (6, "<=max+33"), (37, "<=max+33"), (38, "other"),
                                        (FORK_GAP + 5, ">max+2^32"), (None, None)])
def test_where_the_first_new_id_lands(first, cls):
    assert rc.first_new_class(first, 4) == cls


def test_webhooks_reuse_a_message_id_for_other_events():
    """The webhook cursor came back with the ledger (it lives in `settings`): the next batch covers IDs 5..9 again,
    under the `webhook-id` the receiver saw for the lost batch, so a receiver de-duplicating by message ID drops it."""
    seen = [{"webhook_id": "msg_s_c_1_4", "events": BEFORE[:4]}, {"webhook_id": "msg_s_c_5_9", "events": BEFORE[4:9]},
            {"webhook_id": "msg_s_c_10_10", "events": BEFORE[9:]}]
    events, new = after_restore(range(5, 10))
    after = [{"webhook_id": "msg_s_c_5_9", "events": events[4:]}]
    got = rc.classify_webhooks(seen, after, new, 4)
    assert (got["w4_violation"], got["webhook_id_reuse"], got["deliveries"]) == (5, 1, 1)
    assert got["reused_ids"] == ["msg_s_c_5_9"]
    # The same batch re-delivered unchanged (a retry after a crash) is not a reuse.
    again = rc.classify_webhooks(seen, [seen[1]], [], 10)
    assert (again["webhook_id_reuse"], again["replay"]) == (0, 5)


# ----------------------------------------------------------------------------------------------------- states

STATE = {"tables": {"records": {"n": 10, "h": "123"}, "events": {"n": 40, "h": "-9"}}, "max_event_id": 40,
         "chain_head": "ab", "timeline": 1}


def test_identical_states_have_no_diff_and_each_difference_is_named():
    assert rc.diff_states(STATE, dict(STATE)) == []
    other = {**STATE, "tables": {**STATE["tables"], "events": {"n": 41, "h": "7"}, "edges": {"n": 0, "h": "0"}},
             "max_event_id": 41}
    assert rc.diff_states(STATE, other) == ["table edges: only in the second", "table events: 40 rows -9 != 41 rows 7",
                                            "max_event_id: 40 != 41"]
    assert rc.diff_states(STATE, other, ignore=("edges", "events", "max_event_id")) == []


def test_the_timeline_points_must_differ():
    t1 = {**STATE, "tables": {**STATE["tables"], "events": {"n": 80, "h": "1"}}}
    assert rc.distinct_states(STATE, t1) and not rc.distinct_states(STATE, t1, dict(STATE))


def test_the_fingerprint_is_order_free_and_quotes_its_names():
    sql = rc.fingerprint_sql("receipt_bench_restore", 'we"ird')
    assert 'FROM "receipt_bench_restore"."we""ird" t' in sql and "hashtextextended(t::text, 0)" in sql
    assert rc.FINGERPRINT_SETTINGS["TimeZone"] == "UTC" and rc.FINGERPRINT_SETTINGS["bytea_output"] == "hex"


# --------------------------------------------------------------------------------------------------- commands

def test_recovery_conf_for_each_target():
    rest = "restore_command = 'cp /m509/archive/%f %p'"
    assert rc.recovery_conf(None) == ["archive_mode = 'off'"]
    assert rc.recovery_conf({}) == ["archive_mode = 'off'", rest]
    assert rc.recovery_conf({"name": "m509_t1"}) == [
        "archive_mode = 'off'", rest, "recovery_target_name = 'm509_t1'", "recovery_target_action = 'promote'"]
    assert rc.recovery_conf({"lsn": "0/3000060"}) == [
        "archive_mode = 'off'", rest, "recovery_target_lsn = '0/3000060'", "recovery_target_inclusive = 'true'",
        "recovery_target_action = 'promote'"]
    assert rc.recovery_conf({"time": "2026-11-25 10:00:01.123456+00"})[2] == \
        "recovery_target_time = '2026-11-25 10:00:01.123456+00'"


@pytest.mark.parametrize("target, why", [
    ({"name": "a", "lsn": "0/1"}, "one recovery target at a time"),
    ({"xid": "5"}, "unknown recovery targets"),
    ({"time": "2026-11-25 10:00:01"}, "microseconds and a zone"),
    ({"name": "a'b"}, "quote"),
])
def test_recovery_conf_refuses(target, why):
    with pytest.raises(ValueError, match=why):
        rc.recovery_conf(target)


def test_only_the_negative_control_dumps_unlogged_data():
    """D's and the key store's dumps carry `--no-unlogged-table-data` (else a restored ledger serves the sealed copy's
    plaintext vectors without a rebuild); DU, the negative control, is the one argv without it."""
    args = ("127.0.0.1", 56310, "receipt", "receipt", "/m509/dumps/x.dump")
    assert "--no-unlogged-table-data" in rc.dump_argv("D", *args, schema="receipt_bench_restore")
    assert "--no-unlogged-table-data" in rc.dump_argv("keys", *args)
    du = rc.dump_argv("DU", *args, schema="receipt_bench_restore")
    assert "--no-unlogged-table-data" not in du and du[du.index("-n") + 1] == "receipt_bench_restore" and "-Fc" in du
    with pytest.raises(ValueError, match="dump kind"):
        rc.dump_argv("plain", *args)


def test_the_base_backup_is_plain_with_streamed_wal_and_the_restore_stops_on_error():
    bb = rc.basebackup_argv("m509-ledger", 5432, "receipt", "/m509/base/T0", "m509-T0")
    assert "-Fp" in bb and "-Xs" in bb
    assert bb[bb.index("-c") + 1] == "fast" and bb[bb.index("-l") + 1] == "m509-T0"
    assert rc.verifybackup_argv("/m509/base/T0") == ["pg_verifybackup", "/m509/base/T0"]
    r = rc.restore_argv("127.0.0.1", 56312, "receipt", "cell", "/m509/dumps/D.dump", jobs=4)
    assert "--exit-on-error" in r and r[r.index("-j") + 1] == "4"
    assert rc.listing_argv("/m509/dumps/D.dump") == ["pg_restore", "-f", "-", "/m509/dumps/D.dump"]


# ------------------------------------------------------------------------------------------------------ chain

def test_anchors_upto_the_restored_position():
    anchors = [{"chain_seq": 5, "head": "a"}, {"chain_seq": 50, "head": "b"}, {"chain_seq": 160, "head": "c"}]
    kept, lost = rc.anchors_upto(anchors, 50)
    assert [a["chain_seq"] for a in kept] == [5, 50] and [a["chain_seq"] for a in lost] == [160]
    assert rc.anchors_upto(anchors, 4) == ([], anchors)


# ----------------------------------------------------------------------------------------------- expectations

def test_the_backup_restored_with_live_keys_today():
    """D at T0 with the live key store: bob and carol unreadable (destroyed after the backup), erin readable (her
    pending destruction was lost with the ledger), dave and alice readable; anchors from the lost history truncated;
    event IDs reused, W4 broken; the dump restores the sequence exactly."""
    e = rc.expected(Cell("D"))
    assert e["readable"] == {"alice": True, "bob": False, "carol": False, "dave": True, "erin": True}
    assert e["gone"] == ["bob", "carol"] and e["vectors_before_rebuild"] == "empty"
    assert (e["anchors_all"], e["anchors_filtered"], e["anchors_after_writes"]) == ("truncated", "ok", "rewritten")
    assert e["id_reuse"] and not e["w4_holds"] and e["sequences"]["events.id"] == (1, 1)


def test_older_key_stores_and_the_pending_destruction():
    assert rc.expected(Cell("B", "t0"))["readable"] == {s: True for s in ("alice", "bob", "carol", "dave", "erin")}
    assert rc.expected(Cell("D", "pre"))["readable"]["dave"] is False  # the key store older than the ledger: data loss
    p = rc.expected(Cell("P-name", "t0"))  # key-store-only loss: frank keyed after the key store's copy
    assert p["readable"]["frank"] is False and p["readable"]["bob"] is False and p["readable"]["carol"] is True
    assert p["gone"] == []  # F6: a missing key's copy is kept unopened, never deleted (only a destroyed key's goes)
    r = rc.expected(Cell("B"), erin_refused=True)  # main: erin's erasure refused with the key store down, then retried
    assert r["readable"]["erin"] is False and r["gone"] == ["bob", "carol", "erin"] and r["erin_key_destroyed"]
    assert rc.expected(Cell("B", "t0"), erin_refused=True)["readable"]["erin"] is True
    end = rc.expected(Cell("P-end"))  # erin's destruction comes back and completes at start
    assert end["readable"]["erin"] is False and not end["id_reuse"] and end["anchors_all"] == "ok"


def test_the_unlogged_negative_control_serves_plaintext_vectors():
    e = rc.expected(Cell("DU"))
    assert e["vectors_before_rebuild"] == "restored" and e["plaintext_vector_served"]


@pytest.mark.parametrize("restore, today, with_c", [   # with PR-C and no clock floor given: above max + 1
    ("B", (1, 1), (2, None)),
    ("D", (1, 1), (2, None)),
    ("P-name", (1, 33), (2, None)),
    ("P-lsn", (1, 33), (2, None)),
    ("P-end", (1, 33), (2, None)),
    ("S", (1, 33), (2, None)),                  # a promoted standby replayed the same WAL a PITR does
    ("DU", (1, 1), (1, 1)),                     # PR-C doesn't see this restore: `receipt feed fork` by hand
    ("F", (FORK_GAP + 1, FORK_GAP + 33), (FORK_GAP + 1, None)),  # with PR-C its own fork follows the setval
    ("C", (2, None), (2, None)),                # the clean-stop copy: `receipt feed fork` by hand, the clock's floor
])
def test_the_sequence_ranges(restore, today, with_c):
    """The events sequence per restore, today and with PR-C's fork; the status history's is never forked (F's restore
    is a dump: +1)."""
    assert rc.expected(Cell(restore))["sequences"]["events.id"] == today
    assert rc.expected(Cell(restore), pr_c=True)["sequences"]["events.id"] == with_c
    status = (1, 1) if restore in ("F", "C") else today   # F's restore is a dump; C's copy a clean stop's
    for pr_c in (False, True):
        assert rc.expected(Cell(restore), pr_c=pr_c)["sequences"]["status_history.seq"] == status


def test_the_fork_at_a_postgresql_start_forks_the_dump_with_unlogged_data_and_the_clean_stop_copy():
    """Migration 0036 (`feed_start`): a restore put in place under another PostgreSQL than its feed last jumped under
    forks by itself, DU's dump (which carries the feed's unlogged markers) and C's copy included, so neither reuses an
    ID; C no longer runs `receipt feed fork` (it ran after the rebuild's event, too late for it)."""
    for restore in ("DU", "C"):
        e = rc.expected(Cell(restore), pr_b=True, pr_c=True, feed_start=True, fork_floor_offset=10)
        assert e["sequences"]["events.id"] == (11, None) and not e["id_reuse"] and e["w4_holds"] and not e["skips"]
        assert e["sequences"]["status_history.seq"] == (1, 1)
    before = rc.expected(Cell("DU"), pr_b=True, pr_c=True)
    assert before["id_reuse"] and before["sequences"]["events.id"] == (1, 1)
    c = rc.expected(Cell("C"), pr_c=True, feed_start=True)
    assert c["ids_past_lost_history"] and "feed_fork" not in c
    assert rc.expected(Cell("C"), pr_c=True)["feed_fork"] == 0
    # The finding the cell made: the rebuild's event one past the restored max, with the fork run by hand after it
    seen = {**c, "sequences": {"events.id": 1, "status_history.seq": 1}, "ids_past_lost_history": False}
    v = rc.judge(Cell("C"), seen, pr_c=True, feed_start=True)
    assert v["sequences"] == v["ids_past_lost_history"] == "finding"
    good = {**c, "sequences": {"events.id": 2, "status_history.seq": 1}}
    assert "finding" not in rc.judge(Cell("C"), good, pr_c=True, feed_start=True).values()
    du = rc.expected(Cell("DU"), pr_c=True, feed_start=True)
    v = rc.judge(Cell("DU"), {**du, "sequences": {"events.id": 2, "status_history.seq": 1}}, pr_c=True, feed_start=True)
    assert v["id_reuse"] == v["sequences"] == "as expected after the PR"
    for other in ("B", "D", "P-name", "P-end", "S", "F"):  # forked already: nothing changes for them
        assert rc.expected(Cell(other), pr_b=True, pr_c=True, feed_start=True) == \
            rc.expected(Cell(other), pr_b=True, pr_c=True), other


def test_a_time_target_allows_the_next_transactions_draws():
    assert rc.expected(Cell("P-time"), post_target_draws=7)["sequences"]["events.id"] == (1, 40)


@pytest.mark.parametrize("cell", rc.SMALL_CELLS, ids=lambda c: c.id)
@pytest.mark.parametrize("pr_b, pr_c", [(False, False), (True, False), (False, True), (True, True)])
def test_every_cell_is_judged_as_expected_on_its_own_expectation(cell, pr_b, pr_c):
    """Observing exactly what's expected is never a finding, and a check the PR changes reads "after the PR"."""
    want = rc.expected(cell, pr_b=pr_b, pr_c=pr_c)
    seen = {**want, "sequences": {s: lo for s, (lo, _hi) in want["sequences"].items()}}
    v = rc.judge(cell, seen, pr_b=pr_b, pr_c=pr_c)
    assert "finding" not in v.values()
    today = rc.expected(cell)
    for k in rc.PR_DEPENDENT:
        assert (v[k] == "as expected after the PR") == (want[k] != today[k]), k


def test_todays_behaviour_after_a_pr_is_a_finding_and_unrun_checks_say_so():
    cell = Cell("D")
    today = rc.expected(cell)
    seen = {"id_reuse": today["id_reuse"], "w4_holds": today["w4_holds"],
            "sequences": {s: 1 for s in rc.SEQUENCES}, "readable": today["readable"]}
    v = rc.judge(cell, seen, pr_c=True)
    assert v["id_reuse"] == v["w4_holds"] == v["sequences"] == "finding"
    assert v["readable"] == "as expected" and v["anchors_all"] == "not run"
    erin_unreadable = {**today["readable"], "erin": False}
    assert rc.judge(cell, {"readable": erin_unreadable})["readable"] == "finding"
    assert rc.judge(cell, {"sequences": {"events.id": 1}})["sequences"] == "finding"  # a sequence not observed


def test_cells_refuse_unknown_names():
    with pytest.raises(ValueError):
        Cell("Q")
    with pytest.raises(ValueError):
        Cell("D", "old")


# ------------------------------------------------------------------------------------------------------- plan

def test_the_1m_plan_and_its_disk_refusal():
    p = rc.plan("1m", free_gb=240)  # the small matrix whole, at 1M records
    assert p["cells"] == rc.plan("small")["cells"] and p["checks"] == rc.plan("small")["checks"]
    assert p["rebuild"] == rc.plan("small")["rebuild"] and p["rebuild_cap_min"] == 90
    q = rc.plan("100k", free_gb=240)
    assert q["cells"] == ["Bxlive", "Dxlive", "P-namexlive"] and q["rebuild"] == ["P-name"]
    assert q["checks"] == ["crypto", "vectors", "chain", "feed"]
    with pytest.raises(rc.PlanRefused, match="needs 50 GB free"):
        rc.plan("1m", free_gb=45)
    with pytest.raises(rc.PlanRefused, match="scale"):
        rc.plan("10m")


def test_the_small_plan_covers_every_restore_and_key_store():
    p = rc.plan("small")
    assert {c.split("x")[0] for c in p["cells"]} == set(rc.RESTORES)
    assert {"Dxt0", "Bxt0", "P-namext0", "Dxpre"} <= set(p["cells"]) and "api" in p["checks"]


def test_the_summary_names_findings():
    cells = {"Dxlive": {"target": "T0", "verdicts": {"readable": "as expected", "id_reuse": "finding",
                                                     "w4_holds": "as expected after the PR"}},
             "Bxlive": {"target": "T0", "verdicts": {"readable": "as expected"}}}
    md = rc.render_summary({"run": "2026-11-25-x-restore-small", "scale": "small", "prs": {"pr_c": True},
                            "cells": cells, "timings": {"basebackup": 1.25}})
    assert "PR-B absent, PR-C present, the fork at a PostgreSQL start (0036) absent." in md
    assert "| Dxlive | T0 | 1 | 1 | id_reuse |" in md and "| Bxlive | T0 | 1 | 0 | none |" in md
    assert "1 finding." in md and "| basebackup | 1.2 |" in md


# ----------------------------------------------------------------------------------------------------- licensed

def test_licensed_issues_a_throwaway_licence_for_the_features(monkeypatch):
    lic = pytest.importorskip("receiptdb_ee.license")
    from bench.harness import licensed
    monkeypatch.setattr(lic, "PUBLIC_KEY_B64", lic.PUBLIC_KEY_B64)  # restored afterwards
    # Recorded before licensed() sets it, so monkeypatch puts back what was there (nothing, usually): recorded after,
    # the throwaway licence outlived the test and every later one read "invalid license key" (#252's CI)
    monkeypatch.setenv("RECEIPTDB_LICENSE", "")
    licence = licensed("crypto_shredding", "signed_certificates")
    assert os.environ["RECEIPTDB_LICENSE"] == licence
    got = lic.from_env()
    assert got.features == {"crypto_shredding", "signed_certificates"} and got.licensee == "Bench"
    with pytest.raises(ValueError, match="unknown licence features"):
        licensed("teleport")
    with pytest.raises(ValueError, match="at least one"):
        licensed()


# ------------------------------------------------------------------------------------------------ recovery facts

@pytest.mark.parametrize("restore, kind, target", [
    ("P-name", "at", {"name": "m509_t1"}),
    ("P-lsn", "after", {"lsn": None}),    # the LSN the rehearsal's restore point returned
    ("P-time", "before", {"xid": None}),  # stops before the first commit past the time
])
def test_the_pitr_logs_say_where_recovery_stopped(restore, kind, target):
    """The rehearsal's logs (pgvector/pgvector:pg17, PostgreSQL 17.11): each PITR names its stop, switches to
    timeline 2 from WAL restored out of the archive, finishes archive recovery and comes up, with no FATAL line."""
    f = rc.recovery_facts((FIXTURES / f"{restore}.log").read_text())
    assert f["stop_kind"] == kind and set(f["stop_target"]) == set(target)
    if target.get("name"):
        assert f["stop_target"] == target and f["stop"].startswith('recovery stopping at restore point "m509_t1"')
    assert f["timeline"] == 2 and f["restored_files"] >= 2 and f["pitr_start"] and f["backup_recovery_start"]
    assert f["archive_recovery_complete"] and f["ready"] and f["errors"] == [] and f["redo_done"]
    if kind == "before":
        assert isinstance(f["stop_target"]["xid"], int) and f["stop_time"]


def test_recovery_to_the_end_of_the_archive_has_no_stop_line():
    """P-end: no target, so no "recovery stopping" line: redo runs to the archive's last segment, then a new timeline."""
    f = rc.recovery_facts((FIXTURES / "P-end.log").read_text())
    assert "stop" not in f and "pitr_start" not in f and f["archive_recovery_start"]
    assert f["timeline"] == 2 and f["redo_done"] and f["last_xact"] and f["ready"] and f["errors"] == []


def test_a_base_backup_alone_recovers_from_its_own_wal_on_the_same_timeline():
    """B: backup recovery from the WAL pg_basebackup streamed (-Xs), nothing from the archive, timeline 1 kept."""
    f = rc.recovery_facts((FIXTURES / "B.log").read_text())
    assert f["backup_recovery_start"] and f["timeline"] is None and f["restored_files"] == 0
    assert "archive_recovery_complete" not in f and f["redo_done"] == f["consistent_at"] and f["ready"]


def test_fatal_lines_are_collected():
    log = ("2026-11-25 10:00:00.000 UTC [29] FATAL:  recovery ended before configured recovery target was reached\n"
           "2026-11-25 10:00:00.001 UTC [1] LOG:  startup process (PID 29) exited with exit code 1\n")
    assert rc.recovery_facts(log)["errors"] == ["FATAL: recovery ended before configured recovery target was reached"]


# ------------------------------------------------------------------------------------------- the stack's guards

def test_the_stack_stays_on_its_own_ports_and_names():
    """No Docker needed: the names and labels `down` filters on, and a DSN refused outside the port base (the shared
    database's ports are never the harness's)."""
    from bench.restore_stack import Stack, StackError
    s = Stack("m509", 56310)
    assert (s.name("ledger"), s.data("r"), s.work, s.network) == ("m509-ledger", "m509-r-data", "m509-work", "m509")
    assert s.labels() == ["--label", "receiptdb.bench=restore", "--label", "receiptdb.prefix=m509"]
    assert ":56312/" in s.dsn("r") and ":56310/" in s.dsn("ledger", "cell")
    from tests.dsn_guard import DEFAULT  # the shared database's endpoints, named in one place
    for port in (*{int(p) for _, p in DEFAULT}, 55700, 56309, 56315):
        with pytest.raises(StackError, match="outside this stack"):
            s.check_port(port)
    with pytest.raises(ValueError, match="prefix"):
        Stack("m509; rm")


# ------------------------------------------------------------------------------- the later steps' expectations

def test_the_unlogged_dump_rebuilds_nothing_and_serves_every_restored_vector():
    """DU's `vectors_ready` came back with its data: nothing rebuilt or deleted, bob's vector served though his key is
    destroyed (why `--no-unlogged-table-data` is required)."""
    e = rc.expected(Cell("DU"))
    assert e["gone"] == [] and e["vectors_kept"]["bob"] is True and e["readable"]["bob"] is False


def test_certificates_receipts_and_remediation_per_point():
    d, p, end = rc.expected(Cell("D")), rc.expected(Cell("P-name")), rc.expected(Cell("P-end"))
    assert d["erasure_verify"] == {"bob": 1, "carol": 1, "erin": 1} and d["remediated"] == ["bob", "carol", "erin"]
    assert p["erasure_verify"] == {"bob": 0, "carol": 1, "erin": 1} and p["remediated"] == ["carol", "erin"]
    assert end["erasure_verify"] == {"bob": 0, "carol": 0, "erin": 0} and end["remediated"] == []
    assert d["receipts"] == {"alice-T0": 0, "bob-T0": 3, "alice-T1": 1, "alice-T2": 1}
    assert rc.expected(Cell("D", "t0"))["receipts"]["bob-T0"] == 0   # bob's key is back with the old key store
    assert p["receipts"]["alice-T1"] == 0 and p["receipts"]["alice-T2"] == 1
    assert rc.expected(Cell("D", "t0"))["readable_after_remediation"]["bob"] is False
    assert rc.expected(Cell("D", "t0"))["receipts_after_remediation"]["bob-T0"] == 3
    assert d["remediation_verify"] == {"bob": 0, "carol": 0, "erin": 0}


@pytest.mark.parametrize("stdout, code, verdict", [
    ("OK: 21 chained events checked, 1 anchor", 0, "ok"),
    ("TAMPERED: 21 chained events checked; events up to anchored position 67 are missing (the chain was truncated)", 1,
     "truncated"),
    ("TAMPERED: 180 chained events checked; the chain was rewritten before anchored position 67", 1, "rewritten"),
    ("TAMPERED: 5 chained events checked; first bad event 3: event content was modified", 1, "tampered"),
    ("", 2, "tampered"),
])
def test_verify_logs_verdicts(stdout, code, verdict):
    assert rc.classify_log(stdout, code) == verdict


def test_the_tiny_plan_is_the_opt_in_tests():
    assert rc.plan("tiny")["cells"] == ["Dxlive", "P-namexlive", "P-endxlive", "P-namext0", "Sxlive", "Cxlive"]
    assert "api" not in rc.plan("tiny")["checks"] and "api" in rc.plan("small")["checks"]  # cell 13: small only


def test_pr_cs_fork_is_floored_at_the_clock():
    """PR-C's fork: `setval(greatest(clock_us, greatest(last_value, max) + 1))`, so its first ID is above the clock in
    microseconds at the fork and above the restored max; past max + 2^32 only on a first fork, so not asserted."""
    now_us = 1_764_000_000_000_000
    restored_max = 4
    floor = now_us - restored_max                              # the restore's µs as an offset from the max
    want = rc.expected(Cell("P-name"), pr_c=True, fork_floor_offset=floor)["sequences"]["events.id"]
    assert want == (floor + 1, None)
    seen = {"sequences": {"events.id": FORK_GAP + 5, "status_history.seq": 1}}  # past 2^32, below the clock
    assert rc.judge(Cell("P-name"), seen, pr_c=True, fork_floor_offset=floor)["sequences"] == "finding"
    seen["sequences"]["events.id"] = floor + 1
    assert rc.judge(Cell("P-name"), seen, pr_c=True, fork_floor_offset=floor)["sequences"] == "as expected after the PR"
    assert rc.first_new_class(now_us + 1, restored_max, floor_us=now_us) == ">time"
    assert rc.first_new_class(FORK_GAP + 5, restored_max, floor_us=now_us) == ">max+2^32"
    # A later fork of a ledger whose IDs already passed the clock: above the max, not 2^32 past it.
    later = rc.expected(Cell("D"), pr_c=True, fork_floor_offset=-5)["sequences"]["events.id"]
    assert later == (2, None)


def test_a_restored_event_never_seen_nor_delivered_is_counted():
    """Fable's S1: event 11 came back with the restore, past the consumer's cursor (it never saw it), and the feed
    seeked past it: `skipped` (new events only) can't see it; `unseen_skipped` does."""
    events = [ev(i, i) for i in range(1, 12)] + [ev(10 + 100, 12, op="retract", at="2026-11-25T11:00:00+00:00")]
    events[9] = ev(10, 13, op="retract", at="2026-11-25T11:00:01+00:00")  # a new event reusing the cursor's ID
    delivered = rc.model_feed_after(events, C2)
    got = rc.classify_feed(SEEN, delivered, [110, 10], 11, restored_ids=list(range(1, 10)) + [11])
    assert got["unseen_skipped"] == 1 and got["unseen_skipped_ids"] == [11]


def test_the_summary_lists_warnings_apart_from_findings():
    md = rc.render_summary({"cells": {"Dxlive": {"target": "T0", "verdicts": {"readable": "as expected",
                                                                             "clock_behind": "warning"}}}})
    assert "| Dxlive | T0 | 1 | 0 | clock_behind (warning) |" in md and "0 findings." in md


def test_the_api_cell_today_and_after_the_prs():
    today = rc.expected_api()
    assert (today["ready_without_search"], today["first_search"], today["events_after_c2"]) == (False, 503, "from_start")
    assert rc.judge_api(today) == {k: "as expected" for k in today}
    after = rc.expected_api(pr_b=True, pr_c=True)
    v = rc.judge_api(after, pr_b=True, pr_c=True)
    assert v["first_search"] == v["events_after_c2"] == v["api_id_reuse"] == "as expected after the PR"
    assert rc.judge_api({**today, "first_search": 500})["first_search"] == "finding"
    assert rc.judge_api({})["retractions"] == "not run"


GOOD_CONTROLS = {"stopped_ledger": {"bob_vector": 1, "payload": 0, "uri": 4}, "base": {"bob_vector": 0, "payload": 0},
                 "archive": {"bob_vector": 0, "payload": 0}, "dump_D_sql": {"uri": 4, "payload": 0, "bob_vector_text": 0},
                 "dump_DU_sql": {"uri": 4, "payload": 0, "bob_vector_text": 1}}


def test_the_controls_are_judged():
    """Fable's S6: a needle matching everything (bob's vector "in" the base backup) or nothing is a finding."""
    assert set(rc.judge_controls(GOOD_CONTROLS).values()) == {"as expected"}
    everywhere = {**GOOD_CONTROLS, "base": {"bob_vector": 1139, "payload": 0}}
    assert rc.judge_controls(everywhere)["base_has_no_bob_vector"] == "finding"
    nowhere = {**GOOD_CONTROLS, "stopped_ledger": {"bob_vector": 0, "payload": 0, "uri": 4}}
    assert rc.judge_controls(nowhere)["stopped_ledger_has_bob_vector"] == "finding"
    md = rc.render_summary({"cells": {}, "controls_verdicts": rc.judge_controls(everywhere)})
    assert "findings: base_has_no_bob_vector" in md and "1 finding." in md


def test_the_standby_controls_are_judged_when_the_standby_ran():
    """The standby cell's controls: its files hold bob's URI (the scan reads them) and not his vector bytes, while the
    ledger served that vector; without the standby the seven controls stand alone."""
    sb = {"standby_following": {"bob_vector": 0, "payload": 0, "uri": 3, "primary_serves_bob_vector": True},
          "standby_promoted": {"bob_vector": 0, "payload": 0, "uri": 3}}
    v = rc.judge_controls({**GOOD_CONTROLS, **sb})
    assert len(v) == 11 and set(v.values()) == {"as expected"}
    assert len(rc.judge_controls(GOOD_CONTROLS)) == 7
    leaked = {**sb, "standby_promoted": {"bob_vector": 1, "payload": 0, "uri": 3}}
    assert rc.judge_controls({**GOOD_CONTROLS, **leaked})["promoted_standby_has_no_bob_vector"] == "finding"
    blind = {**sb, "standby_following": {**sb["standby_following"], "uri": 0}}
    assert rc.judge_controls({**GOOD_CONTROLS, **blind})["standby_has_uri"] == "finding"
    idle = {**sb, "standby_following": {**sb["standby_following"], "primary_serves_bob_vector": False}}
    assert rc.judge_controls({**GOOD_CONTROLS, **idle})["standby_primary_had_bob_vector"] == "finding"


def test_the_standby_cell_lands_on_t2_and_its_server_follows_the_failover():
    e = rc.expected(Cell("S"))
    assert e["target"] == "T2" and e["anchors_all"] == "ok" and not e["id_reuse"]
    assert e == rc.expected(Cell("P-end")) and "Sxlive" in rc.plan("tiny")["cells"]
    today, after = rc.expected_failover(), rc.expected_failover(pr_b=True, pr_c=True)
    assert today["first_search"] == 503 and after["ready_without_search"] and after["first_search"] == 200
    assert after["events_after_c2"] == today["events_after_c2"] == "after_cursor" and not after["api_id_reuse"]
    v = rc.judge_failover(after, pr_b=True, pr_c=True)
    assert v["ready_without_search"] == "as expected after the PR" and v["incarnation_changed"] == "as expected"
    assert rc.judge_failover({**after, "incarnation_changed": False}, pr_b=True)["incarnation_changed"] == "finding"


def test_the_cleancopy_controls_are_judged_when_the_copy_ran():
    """The clean-stop copy's controls: its files hold bob's URI and erin's vector (the scan reads them; her search
    copy as it stood) and not bob's vector bytes; without the copy the seven controls stand alone."""
    cc = {"cleancopy": {"bob_vector": 0, "payload": 0, "uri": 2, "erin_vector": 1}}
    v = rc.judge_controls({**GOOD_CONTROLS, **cc})
    assert len(v) == 10 and set(v.values()) == {"as expected"}
    leaked = {"cleancopy": {**cc["cleancopy"], "bob_vector": 1}}
    assert rc.judge_controls({**GOOD_CONTROLS, **leaked})["cleancopy_has_no_bob_vector"] == "finding"
    blind = {"cleancopy": {**cc["cleancopy"], "uri": 0, "erin_vector": 0}}
    bv = rc.judge_controls({**GOOD_CONTROLS, **blind})
    assert bv["cleancopy_has_uri"] == bv["cleancopy_has_erin_vector"] == "finding"
    plain = {"cleancopy": {**cc["cleancopy"], "payload": 1}}
    assert rc.judge_controls({**GOOD_CONTROLS, **plain})["payload_nowhere"] == "finding"


def test_the_cleancopy_cell_lands_on_tc_and_rebuilds_without_whoever_was_erased_since():
    """C: bob and carol erased in the copy, erin erased after it. With the watermark and erin's key destroyed on the
    live key store, the copy's search copy is withheld and rebuilt without her; nobody saw the events after the copy,
    the chain's anchors all precede it, and the feed is forked by hand."""
    e = rc.expected(Cell("C"), erin_refused=True, watermark=True, pr_b=True, pr_c=True)
    assert e["target"] == "Tc" and "Cxlive" in rc.plan("tiny")["cells"] and "Cxlive" in rc.plan("small")["cells"]
    assert e["vectors_before_rebuild"] == "withheld" and not e["plaintext_vector_served"] and e["gone"] == ["erin"]
    assert e["readable"] == {"alice": True, "bob": False, "carol": False, "dave": True, "erin": False, "frank": True}
    assert e["erasure_verify"] == {"bob": 0, "carol": 0, "erin": 1} and e["remediated"] == ["erin"]
    assert e["uris"]["erin"] and not e["uris"]["carol"]
    assert e["receipts"] == {"alice-T0": 0, "bob-T0": 3, "alice-T1": 0, "alice-T2": 0}   # t2's answer precedes Tc
    assert e["anchors_all"] == e["anchors_after_writes"] == "ok" and not e["id_reuse"]
    assert e["feed_fork"] == 0 and e["ids_past_lost_history"] and e["sequences"]["status_history.seq"] == (1, 1)
    assert "feed_fork" not in rc.expected(Cell("C"), erin_refused=True, watermark=True, pr_b=True, pr_c=True,
                                          feed_start=True)  # 0036: it forks by itself
    # erin's destruction pending instead (before the keystore-erase change): no key destroyed since the copy, so its
    # search copy is served as it is, nobody erased in it
    old = rc.expected(Cell("C"), watermark=True)
    assert old["vectors_before_rebuild"] == "restored" and old["readable"]["erin"] and old["gone"] == []
    # T1's restores still lose the t2 answer
    assert rc.expected(Cell("P-name"))["receipts"]["alice-T2"] == 1


def test_the_cleancopy_server_follows_the_postgresql_start():
    today, after = rc.expected_cleancopy_server(), rc.expected_cleancopy_server(pr_b=True, pr_c=True)
    assert not today["incarnation_changed"] and not after["incarnation_changed"]
    assert after["restart_noticed"] and after["ready_without_search"] and after["first_search"] == 200
    assert not after["erased_since_copy_served"]
    v = rc.judge_cleancopy_server(after, pr_b=True, pr_c=True)
    assert v["restart_noticed"] == "as expected after the PR" and v["incarnation_changed"] == "as expected"
    assert rc.judge_cleancopy_server({**after, "erased_since_copy_served": True},
                                     pr_b=True)["erased_since_copy_served"] == "finding"
    assert rc.judge_cleancopy_server({})["first_search"] == "not run"
    # What the copy writes under the server (the rebuild's event first) takes no ID of the events after the copy:
    # only with the fork at PostgreSQL's start (migration 0036)
    assert not after["ids_past_lost_history"]
    started = rc.expected_cleancopy_server(pr_b=True, pr_c=True, feed_start=True)
    assert started["ids_past_lost_history"]
    v = rc.judge_cleancopy_server(started, pr_b=True, pr_c=True, feed_start=True)
    assert v["ids_past_lost_history"] == "as expected after the PR"
    assert rc.judge_cleancopy_server({**started, "ids_past_lost_history": False}, pr_b=True, pr_c=True,
                                     feed_start=True)["ids_past_lost_history"] == "finding"


def test_erins_key_uris_and_vectors_after_remediation():
    """Fable's S4 and S7: erin's key is destroyed only where her pending row came back (P-end); erased subjects' URIs
    are hashes; after remediation no erased subject keeps a vector, DU's served plaintext copy included."""
    assert rc.expected(Cell("P-end"))["erin_key_destroyed"] and not rc.expected(Cell("D"))["erin_key_destroyed"]
    assert rc.expected(Cell("P-name"))["uris"]["bob"] is False and rc.expected(Cell("D"))["uris"]["bob"] is True
    du = rc.expected(Cell("DU"))
    assert du["vectors_kept"]["bob"] and not du["vectors_kept_after_remediation"]["bob"]
    # Remediation compacts (VACUUM FULL): no copy of bob's vector in the restored files, DU's or one rebuilt under an
    # old key store included (it mustn't pass on presence).
    assert not du["bob_vector_in_files"] and not rc.expected(Cell("D", "t0"))["bob_vector_in_files"]
    assert "bob_vector_in_files" not in rc.expected(Cell("B"))
