"""The nemesis: one interface for every fault, `start(kind, **args)` and `heal()`, each recorded in the history.

Piece 1 builds the local backend over `CutProxy` (the API's connections to PgBouncer), with the kinds a proxy can
make:

| kind        | args                    | what it does                                                         |
|-------------|-------------------------|----------------------------------------------------------------------|
| `cut`       |                         | every live connection reset now (instantaneous: nothing to heal)     |
| `arm`       | `pattern: bytes`        | the wire-triggered cut, after the next message containing `pattern` |
| `partition` |                         | forwarding stops, nothing closes, until `heal()`                     |
| `latency`   | `seconds: float`        | every chunk delayed, until `heal()`                                  |

The seams the design names for later pieces: piece 5 adds the local kinds that aren't the proxy's (a uvicorn worker
or `receipt serve` killed, a Postgres backend killed, Postgres and PgBouncer restarted) as more `kind`s on
`LocalNemesis`; piece 8a the failover pair (`FailoverNemesis`, below); piece 8b `ServerNemesis` (Toxiproxy and `iptables` over ssh) with the same
two calls. A runner only ever calls `start` and `heal`, so a backend swaps in without touching a workload.

`FailoverNemesis` is the failover pair's backend (`pair.py`, piece 8a), its VIP a `CutProxy`:

| kind        | args                    | what it does                                                             |
|-------------|-------------------------|--------------------------------------------------------------------------|
| `kill`      | node                    | SIGKILL of the node's postmaster (primary by default): a crash          |
| `isolate`   | node                    | the node off the pair's network, still running (a black hole), until `heal()` |
| `promote`   | node, repoint, cut      | the node (standby by default) promoted (`pg_promote`, waited for), then, with `repoint` (default), the VIP moved to it, its live connections reset with `cut` (default); `seconds` |
| `repoint`   | node, cut               | the VIP moved to the node, live connections reset with `cut` (default) or left on the old one |
| `cut`, `arm`, `partition`, `latency` | as above | `LocalNemesis`'s kinds, on the VIP                       |

`heal()` reconnects what `isolate` took off and heals the VIP (`CutProxy.heal`), one history row for both; a node whose
reconnect fails stays in `isolated` (and the row's `still_isolated`), for the next `heal()`. It doesn't re-form the pair: a promoted standby and a reconnected old
primary are two read-write nodes (split brain), the VIP on the new one, which is why a real failover fences.

`schedule(seed, ...)` is a run's seeded fault plan: the same seed gives the same faults at the same offsets."""

from __future__ import annotations

import random
from typing import Protocol

from bench.faults.history import History
from bench.faults.pair import Pair
from bench.faults.proxy import CutProxy


class Nemesis(Protocol):
    def start(self, kind: str, **args) -> dict: ...

    def heal(self) -> None: ...


class LocalNemesis:
    KINDS = ("cut", "arm", "partition", "latency")

    def __init__(self, proxy: CutProxy, history: History):
        self.proxy, self.history = proxy, history
        self.active: set[str] = set()

    def start(self, kind: str, **args) -> dict:
        if kind == "cut":
            return self.history.fault("cut", sockets=self.proxy.cut())
        if kind == "arm":
            self.proxy.arm(args["pattern"])
            return self.history.fault("arm", pattern=args["pattern"].decode(errors="replace"))
        if kind == "partition":
            self.proxy.partition(True)
        elif kind == "latency":
            self.proxy.latency(float(args["seconds"]))
        else:
            raise ValueError(f"the local nemesis has no fault {kind!r} ({', '.join(self.KINDS)})")
        self.active.add(kind)
        return self.history.fault(kind, **args)

    def heal(self) -> None:
        self.proxy.heal()
        self.history.fault("heal", healed=sorted(self.active))
        self.active.clear()


class FailoverNemesis:
    KINDS = ("kill", "isolate", "promote", "repoint", *LocalNemesis.KINDS)

    def __init__(self, pair: Pair, vip: CutProxy, history: History):
        self.pair, self.vip, self.history = pair, vip, history
        self.local = LocalNemesis(vip, history)  # the proxy's kinds, on the VIP
        self.isolated: list[str] = []

    def start(self, kind: str, **args) -> dict:
        if kind in LocalNemesis.KINDS:
            return self.local.start(kind, **args)
        if kind == "kill":
            node = args.get("node", "primary")
            self.pair.kill(node)
            return self.history.fault("kill", node=node)
        if kind == "isolate":
            node = args.get("node", "primary")
            self.pair.isolate(node)
            self.isolated.append(node)
            return self.history.fault("isolate", node=node)
        if kind == "promote":
            node, cut = args.get("node", "standby"), args.get("cut", True)
            seconds = self.pair.promote(node)
            if not args.get("repoint", True):
                return self.history.fault("promote", node=node, seconds=round(seconds, 3), vip=None)
            sockets = self.vip.repoint(self.pair.addr(node), cut=cut)
            return self.history.fault("promote", node=node, seconds=round(seconds, 3), vip=node, sockets=sockets)
        if kind == "repoint":
            node, cut = args.get("node", "standby"), args.get("cut", True)
            return self.history.fault("repoint", vip=node, sockets=self.vip.repoint(self.pair.addr(node), cut=cut))
        raise ValueError(f"the failover nemesis has no fault {kind!r} ({', '.join(self.KINDS)})")

    def heal(self) -> None:
        healed = sorted(self.local.active)
        try:
            while self.isolated:
                self.pair.reconnect(self.isolated[0])
                healed.append(f"isolate:{self.isolated.pop(0)}")  # a node whose reconnect raised stays isolated
        finally:
            self.vip.heal()
            self.history.fault("heal", healed=healed, **({"still_isolated": list(self.isolated)} if self.isolated else {}))
            self.local.active.clear()


def schedule(seed: int, duration: float, gap_min: float, gap_max: float, kinds: tuple[str, ...] = ("cut",),
             lull: tuple[int, float, float] | None = None) -> list[tuple[float, str]]:
    """(offset in seconds from the run's start, kind) for each fault: gaps drawn uniformly from [gap_min, gap_max].

    `lull` is (every, low, high): every `every`-th gap is drawn from [low, high] instead, a quiet spell longer than an
    erasure (evenly spaced, not a random share: a share left one seed's first lull after 56 cuts, past the end of its
    cut phase), so a run whose gaps are all shorter than one (the nightly's dense profile) still has erasures that commit
    between its cuts. Each lull is marked by a `(offset, "lull")` entry where it begins (no fault: the runner reads it,
    `erasure_cut.Run.faults`, and holds the lull open until an erasure commits). Without it the plan is what it always
    was for the seed."""
    if not 0 < gap_min <= gap_max:
        raise ValueError("the gaps need 0 < gap_min <= gap_max")
    if lull is not None and not (lull[0] >= 1 and 0 < lull[1] <= lull[2]):
        raise ValueError("a lull is (every, low, high) with every >= 1 and 0 < low <= high")
    rng = random.Random(seed)
    out, t, n = [], 0.0, 0
    while True:
        n += 1
        quiet = lull is not None and n % lull[0] == 0
        begins = t
        t += rng.uniform(lull[1], lull[2]) if quiet else rng.uniform(gap_min, gap_max)
        if t >= duration:
            return out
        if quiet:
            out.append((round(begins, 6), "lull"))
        out.append((round(t, 6), rng.choice(kinds)))
