"""The operational metrics' sampler (GH-4 4a): `/metrics` serves the last sample and never runs a statement.

A scrape used to sample every ledger inline when its process's 10 s cache had gone stale: about 20 statements a
ledger on a pooled connection, 1.9 s for 101 ledgers at 1,000 tenants, and with P workers behind one port nearly every
scrape found its process's cache stale. Here a thread of its own, on a direct connection of its own, takes the sample:
at start and then every `interval` seconds while the process is being scraped (a start counts as a scrape). Unscraped for longer than its window,
it closes its connection and waits, running nothing, until a scrape wakes it. A scrape reads the last sample and its
age, so a burst of scrapes costs no statement and the sample served is at most `interval` plus one refresh old while
scraped.

The window is learned (Fable's review of #327): P workers behind one port share the scrapes, so each process is
scraped about every P × the scrape interval, at random. A fixed two minutes left a process idle between its scrapes,
and served a third of the scrapes at 8 workers (more than three quarters at 32) a sample as old as the gap. Each
process starts at `ACTIVE_CAP_SECONDS`, keeps the gaps between its last `GAPS` scrapes and, once it has seen
`LEARNED_AFTER`, stays active for `WINDOW_FACTOR` times the longest, at least `ACTIVE_SECONDS` and at most the cap; a
gap over the cap is an idle spell, not the cadence, and isn't learned (nor is the span from the start to the first
scrape). So the first hour after a start lands on no idle process either; a process whose scraper never comes, or
stops soon after a start, samples for up to the cap. Simulated with scrapes every 15 s spread at random (tests/test_metrics_sampler.py), over 200 hours and three
seeds: no scrape lands on an idle process at 8 or 32 workers (at 3 × the gap, a few in 100,000), about 0.06% at 64,
where the cap binds (2% at 32 workers with a 30-minute cap). One worker scraped every 15 s still goes
idle two minutes after its last scrape; the cap is what a large deployment pays after its scraper stops.

Not stale-while-revalidate (the design, Fable): with P workers behind one port a process is scraped every P × 15 s,
so a sample refreshed by the scrape would be served up to a minute old. Not a job on the shared background worker: a
refresh must not queue behind a thousand index checks.

The first scrape after an idle spell is served the sample the thread took before it went idle, with its age (the
age gauge says how old), and wakes the thread, which refreshes at once; the next scrape has the new one. The first
scrape after a start may come before the start's sample is taken: there is none, the age gauge says -1, and the
operational gauges are left as they are. A refresh that raises keeps the last sample (its age grows) and is counted.
`overdue()` is how far the thread is behind its timer while active, 0 on the first scrape after an idle spell: what
an alert reads, since only it tells a stuck sampler from an idle one. With several workers behind one port only 1 scrape
in P reaches a stuck worker, so an alert on its own value fires late or flaps (Fable on #328: at 64 workers and a
30 s scrape no range over the series fires within 30 minutes). So each worker publishes its timer state to a file in
a directory of its own port's (`peers_dir`, under `receipt serve`: the uid and the address, as pinning's slots), and
`overdue()` is the worst of this process and its live peers: every scrape carries a stuck worker's.
"""

from __future__ import annotations

import json
import logging
import os
import stat
import tempfile
import threading
import time
from collections import deque
from collections.abc import Callable
from pathlib import Path

from . import pooling

log = logging.getLogger("receiptdb.metrics")

INTERVAL_SECONDS = 10.0   # a refresh while scraped: the age of what a scrape is served, at most this plus one refresh
ACTIVE_SECONDS = 120.0    # the window's floor: scraped within it, the thread refreshes; unscraped longer, it goes idle
ACTIVE_CAP_SECONDS = 7200.0  # the window's ceiling, and the longest gap learned as cadence
WINDOW_FACTOR = 4.0       # the window: this many times the longest recent gap between scrapes
GAPS = 64                 # the recent gaps a process keeps
LEARNED_AFTER = 8         # gaps seen before the window shrinks from the cap to the learned one
PUBLISH_SECONDS = 1.0     # a scrape republishes this process's state at most this often (a sample or a wake at once)
PEERS_SECONDS = 1.0       # a scrape rereads its peers' states at most this often


PEER_GRACE_SECONDS = 5.0  # a peer's file that reads badly keeps its last good state this long
_warned: set = set()      # the directories refused, each warned about once


def _usable(d: Path) -> bool:
    """Make `d` (0700) if it is missing, and whether it is safe to share state in: a directory, not a link (lstat), ours,
    and open to nobody else (no group or other bits). Checked before every publish and every read of the peers, so a
    directory swapped for a link after the start is refused then too. A refused one is warned about once; the process
    then reports its own lag only."""
    try:
        d.mkdir(mode=0o700, exist_ok=True)
        st = os.lstat(d)
    except OSError as e:
        why = f"it can't be made or read ({e})"
    else:
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            why = "it isn't a directory"
        elif st.st_uid != os.getuid():
            why = "another user owns it"
        elif st.st_mode & 0o077:
            why = f"group or others have access to it (mode {stat.S_IMODE(st.st_mode):o}, not 700)"
        else:
            return True
    if str(d) not in _warned:
        _warned.add(str(d))
        log.warning("the metrics sampler's shared directory %s is refused: %s; each worker reports its own sampler's "
                    "lag only, so receiptdb_metrics_sample_overdue_seconds misses a stuck peer (docs/ops/monitoring.md)",
                    d, why)
    return False


def peers_dir() -> Path | None:
    """The directory the workers behind one `receipt serve` address share their samplers' state in, or None outside
    `receipt serve` (one process, or bare `uvicorn --workers`: nothing shared) and when it isn't safe (`_usable`)."""
    port = os.environ.get("RECEIPTDB_PIN_PORT")
    if not port:
        return None
    base = Path(os.environ.get("XDG_RUNTIME_DIR") or tempfile.gettempdir())
    d = base / f"receiptdb-metrics-{os.getuid()}-{port.replace(':', '_')}"
    return d if _usable(d) else None


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except OSError:  # someone else's: alive
        return True
    return True


def _start_time(pid: int) -> str | None:
    """When `pid` started, from /proc (Linux: clock ticks since boot), so a file left by a dead process whose pid was
    reused reads as dead; None where there is no /proc (the pid's liveness alone, then)."""
    try:
        text = Path(f"/proc/{pid}/stat").read_text()
        return text[text.rindex(")") + 2:].split()[19]
    except (OSError, ValueError, IndexError):
        return None


def _valid(state) -> bool:
    """A peer's state as `_state` writes it: a pid in range, finite times."""
    import math
    if not isinstance(state, dict):
        return False
    pid = state.get("pid")
    if not isinstance(pid, int) or isinstance(pid, bool) or not 0 < pid < 2 ** 31:
        return False
    for k in ("since", "scraped", "window", "interval"):
        if not isinstance(state.get(k), (int, float)) or isinstance(state.get(k), bool) or not math.isfinite(state[k]):
            return False
    at = state.get("at")
    return at is None or (isinstance(at, (int, float)) and not isinstance(at, bool) and math.isfinite(at))


class MetricsSampler:
    """`take(conn)` takes one sample on the sampler's connection and returns it (a dict); it raises to fail the sample.
    `connect()` opens the sampler's direct connection (autocommit). `failed()` is called after a failed refresh (the
    failure counter). `latest()` is the scrape's read: (sample or None, its age in seconds or None)."""

    def __init__(self, take: Callable, connect: Callable, *, interval: float | None = None,
                 active: float = ACTIVE_SECONDS, cap: float = ACTIVE_CAP_SECONDS, failed: Callable[[], None] | None = None,
                 clock: Callable[[], float] = time.monotonic, peers: Path | None = None, ident: str | None = None):
        self.take, self.connect = take, connect
        self.interval = INTERVAL_SECONDS if interval is None else interval  # read at construction: a test may shorten it
        self.active, self.cap, self.clock = active, cap, clock
        self.failed = failed or (lambda: None)
        self.value: dict | None = None
        self.at: float | None = None          # when the last good sample was taken (clock)
        self.refreshes = 0                    # samples attempted, good or failed (the tests read it)
        # A start counts as a scrape: the thread samples on its timer from the start, for the window
        self._scraped: float = clock()        # the last scrape, or the start (clock)
        self._started = True                  # no real scrape yet: the start-to-first-scrape span isn't a gap
        self._gaps: deque[float] = deque(maxlen=GAPS)  # the recent gaps between scrapes, the cap's and under
        self._window = cap                    # how long unscraped before idle: the cap until LEARNED_AFTER gaps
        self._since: float = self._scraped    # when the thread last became active (the start, or a scrape's wake)
        # The peers' directory (`peers_dir`) and this process's file in it; CLOCK_MONOTONIC is the host's, so the
        # peers' times compare (a test gives its simulated samplers one clock and idents of their own)
        self.peers = peers
        self._file = None if peers is None else peers / f"{ident or os.getpid()}.json"
        self._published = float("-inf")
        self._publishing = threading.Lock()   # one publish at a time; each through a temporary file of its own
        self._serial = 0
        self._start = _start_time(os.getpid())
        self._good: dict[str, tuple[dict, float]] = {}  # each peer file's last good state, and when it was read
        self._peers_read = float("-inf")
        self._peers_overdue = 0.0
        self.idle_scrapes = 0                 # scrapes that found the process past its window (the simulation reads it)
        self._idle = False
        self._conn = None
        self._lock = threading.Lock()         # value and at, read together
        self._sampling = threading.Lock()     # one refresh at a time on the one connection (the thread, a test's)
        self._wake = threading.Event()
        self._stopping = False
        self._thread: threading.Thread | None = None

    # ------------------------------------------------------------------ the scrape's side

    def latest(self) -> tuple[dict | None, float | None]:
        """The last sample and its age; marks the process scraped, and wakes the thread if it has gone idle. No
        statement, no connection, no wait."""
        now = self.clock()
        with self._lock:
            last, self._scraped = self._scraped, now
            gap = now - last
            if gap > self._window or self._idle:
                self.idle_scrapes += 1
                self._since = now  # woken now: not overdue until an interval from here
            if self._started:
                self._started = False
            elif gap <= self.cap:
                self._gaps.append(gap)
                if len(self._gaps) >= LEARNED_AFTER:
                    self._window = min(self.cap, max(self.active, WINDOW_FACTOR * max(self._gaps)))
            value, at = self.value, self.at
            woke = self._since == now
        if self._file is not None and (woke or now - self._published >= PUBLISH_SECONDS):
            self._publish(now)
        if self._idle:
            self._wake.set()
        return value, (None if at is None else max(0.0, now - at))

    def overdue(self) -> float:
        """How far the thread is behind its timer while active: the seconds past `interval` since the later of the last
        good sample and the moment it last became active (the start, or a scrape that woke it). 0 while it keeps up and
        on the first scrape after an idle spell, which an old sample's age can't tell apart; it grows while samples fail
        or one hangs, so an alert on it pages for a stuck sampler and never for an idle one."""
        now = self.clock()
        with self._lock:
            own = self._state()
        return max(self._overdue(own, now), self._peers(now))

    def _state(self) -> dict:
        return {"pid": os.getpid(), "start": self._start, "at": self.at, "since": self._since,
                "scraped": self._scraped, "window": self._window, "interval": self.interval}

    @staticmethod
    def _overdue(state: dict, now: float) -> float:
        """A sampler's lag behind its timer from its state: 0 when it isn't active (unscraped past its window)."""
        if now - state["scraped"] > state["window"]:
            return 0.0
        since = state["since"] if state["at"] is None else max(state["at"], state["since"])
        return max(0.0, now - since - state["interval"])

    def _publish(self, now: float) -> None:
        """This process's state to its file, replaced whole by a rename from a temporary file of this publish's own, one
        publish at a time (a reader never sees half of one, nor two writers' halves). The directory is made again if a
        temporary-file cleaner removed it. Every write is preceded by `_usable`'s check of the directory (a link swapped
        in after the start is refused), and the temporary file is created exclusively, never through a link. Never
        raises."""
        self._published = now
        try:
            with self._publishing:
                if not _usable(self.peers):
                    return
                with self._lock:
                    body = json.dumps(self._state()).encode()
                self._serial += 1
                tmp = self.peers / f".{self._file.stem}.{self._serial}.tmp"
                flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0)
                try:
                    fd = os.open(tmp, flags, 0o600)
                    try:
                        os.write(fd, body)
                    finally:
                        os.close(fd)
                    os.replace(tmp, self._file)
                finally:
                    tmp.unlink(missing_ok=True)
        except Exception as e:  # noqa: BLE001 - the store is best effort; the scrape and the sampler go on
            log.debug("publishing the metrics sampler's state failed: %s", e)

    def _peers(self, now: float) -> float:
        """The worst lag among the live peers' published states (cached PEERS_SECONDS); a dead peer's file goes."""
        if self.peers is None:
            return 0.0
        if now - self._peers_read < PEERS_SECONDS:
            return self._peers_overdue
        self._peers_read, worst = now, 0.0
        try:
            files = [f for f in self.peers.iterdir() if f.suffix == ".json" and f != self._file] \
                if _usable(self.peers) else []
        except Exception:  # noqa: BLE001 - no store: this process's own lag only
            files = []
        seen = set()
        for f in files:
            try:
                seen.add(f.name)
                try:
                    state = json.loads(f.read_text())
                    if not _valid(state):
                        raise ValueError("not a sampler's state")
                except FileNotFoundError:  # gone between the listing and the read: its process stopped
                    self._good.pop(f.name, None)
                    continue
                except Exception:  # noqa: BLE001 - torn or corrupt: its last good state, for a short grace
                    last = self._good.get(f.name)
                    if last is None or now - last[1] > PEER_GRACE_SECONDS:
                        continue
                    state = last[0]
                else:
                    self._good[f.name] = (state, now)
                start = state.get("start")
                if not _alive(state["pid"]) or (start is not None and _start_time(state["pid"]) not in (None, start)):
                    f.unlink(missing_ok=True)  # dead, or its pid reused by another process
                    self._good.pop(f.name, None)
                    continue
                worst = max(worst, self._overdue(state, now))
            except Exception as e:  # noqa: BLE001 - a scrape never fails over the store
                log.debug("reading a metrics sampler peer's state %s failed: %s", f.name, e)
        for gone in set(self._good) - seen:
            del self._good[gone]
        self._peers_overdue = worst
        return worst

    # ------------------------------------------------------------------ the thread's side

    def _connection(self):
        if self._conn is None or self._conn.closed:
            self._conn = self.connect()
        return self._conn

    def _close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:  # noqa: BLE001 - it is gone either way
                pass
        self._conn = None

    def refresh(self) -> bool:
        """Take one sample now, on the sampler's connection (the thread's step; the tests call it). A failure keeps the
        last sample, counted and logged; a lost connection is opened again next time."""
        with self._sampling:
            return self._refresh()

    def _refresh(self) -> bool:
        self.refreshes += 1
        conn = None
        try:
            conn = self._connection()
            value = self.take(conn)
        except Exception as e:  # noqa: BLE001 - never a reason to stop sampling
            if conn is None or pooling.lost(e, conn):
                self._close()
            pooling.log_failure(log, e, "sampling operational metrics failed")
            try:
                self.failed()
            except Exception:  # noqa: BLE001 - a counter never stops the sampler
                log.exception("counting a failed metrics sample failed")
            return False
        with self._lock:
            self.value, self.at = value, self.clock()
        if self._file is not None:
            self._publish(self.at)
        return True

    def _active(self) -> bool:
        return self._scraped is not None and self.clock() - self._scraped <= self._window

    def _loop(self) -> None:
        self.refresh()  # once at start, scraped or not: the first scrape has something to serve
        while not self._stopping:
            if not self._active():
                self._idle = True
                if self._active():  # a scrape between the check and the flag: it didn't see the flag to wake us
                    self._idle = False
                    continue
                with self._sampling:
                    self._close()  # idle: no statement and no connection
                self._wake.wait()
                self._wake.clear()
                self._idle = False
                continue
            due = self.interval - (self.clock() - self.at) if self.at is not None else 0.0
            if due > 0:
                self._wake.wait(due)
                self._wake.clear()
                continue
            # A failed refresh doesn't set `at`: retried after `interval`, not at once in a loop
            if not self.refresh():
                self._wake.wait(self.interval)
                self._wake.clear()

    def start(self) -> None:
        if self._file is not None:
            self._publish(self.clock())
        self._thread = threading.Thread(target=self._loop, name="receiptdb-metrics-sampler", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        """Stop the thread (a sample under way finishes first, up to `timeout`) and close its connection."""
        self._stopping = True
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout)
            if self._thread.is_alive():  # a statement still running: closing under it would race; the daemon goes
                return
        with self._sampling:
            self._close()
        if self._file is not None:
            try:
                self._file.unlink(missing_ok=True)
            except OSError:
                pass
