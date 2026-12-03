"""A history: the operations clients invoked and how each completed, and the faults injected, in time order.

Each operation is two events with the same `index`: an `invoke` and a completion, whose `type` is

- `ok`: it took effect, and `result` says what it returned (for a read, which documents' content it carried);
- `fail`: it definitely did not: the API said so (a 4xx, or a 504 with the API's own `CascadeTimeout` body);
- `info`: unknown: a transport error, a client timeout, a 503 from a lost database connection, a gateway's 502 or 504.
  The commit may have happened, even after the API answered, so an `info` operation is concurrent with everything
  after it and no invariant reads it as either outcome.

A `nemesis` event is a fault, with its time and what it did. Times are `time.monotonic_ns()` in the harness's one
process, so "b after a" (b invoked after a completed) is real time between operations of different clients, which is
what "takes effect at once" means to a caller.

`dump` writes Jepsen's event shape, one JSON object a line (`history.jsonl`); `load` reads it back into a `History`,
so a run's checker can be re-run on its history, and the unit tests build histories by hand with `at=`."""

from __future__ import annotations

import itertools
import json
import threading
import time
from dataclasses import dataclass, field
from typing import Any

TYPES = ("ok", "fail", "info")


@dataclass
class Op:
    index: int
    process: str
    f: str
    value: Any
    invoke: int
    complete: int | None = None
    type: str | None = None          # ok | fail | info; None while in flight
    result: Any = None
    note: str = ""

    @property
    def doc(self) -> str | None:
        """The document the operation is about (every erasure-workload operation names one)."""
        return (self.value or {}).get("doc")

    def brief(self) -> dict:
        """The operation as a report's slice shows it."""
        return {"index": self.index, "process": self.process, "f": self.f, "value": self.value, "type": self.type,
                "invoke": self.invoke, "complete": self.complete, "note": self.note}


@dataclass
class History:
    ops: list[Op] = field(default_factory=list)
    faults: list[dict] = field(default_factory=list)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _ids: itertools.count = field(default_factory=itertools.count, repr=False)

    def invoke(self, process: str, f: str, value: Any, at: int | None = None) -> Op:
        with self._lock:
            op = Op(next(self._ids), process, f, value, time.monotonic_ns() if at is None else at)
            self.ops.append(op)
        return op

    def complete(self, op: Op, type_: str, result: Any = None, note: str = "", at: int | None = None) -> Op:
        if type_ not in TYPES:
            raise ValueError(f"a completion is one of {TYPES}, not {type_!r}")
        if op.complete is not None:
            raise ValueError(f"operation {op.index} already completed")
        op.result, op.note, op.type = result, note, type_
        op.complete = time.monotonic_ns() if at is None else at  # last: whoever sees `complete` sees the rest
        return op

    def fault(self, kind: str, at: int | None = None, **detail) -> dict:
        event = {"time": time.monotonic_ns() if at is None else at, "kind": kind, **detail}
        with self._lock:
            self.faults.append(event)
        return event

    def completed(self) -> list[Op]:
        """The completed operations by invocation time. One still in flight at the run's end was never answered: an
        `info` with nothing to read, so it is left out."""
        with self._lock:
            ops = list(self.ops)
        return sorted((o for o in ops if o.complete is not None), key=lambda o: o.invoke)

    def events(self) -> list[dict]:
        """The history as Jepsen writes it: one event per invocation, per completion and per fault, in time order."""
        out = []
        for op in self.ops:
            out.append({"index": op.index, "process": op.process, "type": "invoke", "f": op.f, "value": op.value,
                        "time": op.invoke})
            if op.complete is not None:
                out.append({"index": op.index, "process": op.process, "type": op.type, "f": op.f, "value": op.value,
                            "result": op.result, "note": op.note, "time": op.complete})
        out += [{"type": "nemesis", **f} for f in self.faults]
        return sorted(out, key=lambda e: (e["time"], e["type"] != "invoke"))

    def dump(self, path) -> None:
        with open(path, "w") as fh:
            for e in self.events():
                fh.write(json.dumps(e, default=str) + "\n")

    @classmethod
    def load(cls, path) -> History:
        h = cls()
        by_index: dict[int, Op] = {}
        with open(path) as fh:
            for line in fh:
                e = json.loads(line)
                if e["type"] == "nemesis":
                    h.faults.append({k: v for k, v in e.items() if k != "type"})
                elif e["type"] == "invoke":
                    by_index[e["index"]] = op = Op(e["index"], e["process"], e["f"], e["value"], e["time"])
                    h.ops.append(op)
                else:
                    op = by_index[e["index"]]
                    op.complete, op.type, op.result, op.note = e["time"], e["type"], e.get("result"), e.get("note", "")
        h._ids = itertools.count(max(by_index, default=-1) + 1)
        return h

    def summary(self) -> dict:
        """Operations counted by `f:type` (`erase:ok`, `get:info`, ...)."""
        out: dict = {}
        for op in self.ops:
            key = f"{op.f}:{op.type or 'in-flight'}"
            out[key] = out.get(key, 0) + 1
        return dict(sorted(out.items()))
