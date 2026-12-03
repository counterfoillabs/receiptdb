"""Fault injection with histories (roadmap M5-46): the product's invariants under cut connections, checked on what
clients saw and what the database kept.

A Jepsen-style loop in Python. Concurrent clients drive the HTTP API and record a history (`history.py`: each
operation's invocation and completion, with what it returned, on one monotonic clock); a nemesis injects faults
(`nemesis.py`, over the cutting proxy `proxy.py`); a checker reads the history and the database's final state and
states, per invariant, which operations break it (`checker.py`, E0 to E6 over the `erasure` workload of
`workload.py`). `commit_cut.py` runs the deterministic cases (cuts placed on the wire, every plant), `erasure_cut.py`
the randomized run; `runner.py`, `server.py`, `client.py` and `report.py` are what they share; `stack.py` starts the
throwaway Postgres and PgBouncers; `plants/` holds the planted bugs. README.md says how to run it and what each
result means."""
