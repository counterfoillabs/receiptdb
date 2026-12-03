# Smoke-gate baselines

`python -m bench.smoke` compares its reduced run with the baseline for the hardware it
runs on, `smoke-<label>.json` here, and fails on a regression: p50 latency more than 20% worse,
throughput more than 20% lower, or recall under the filter more than 0.01 below the baseline
(`bench/harness.py::compare`). Without a baseline for the
label the run reports its numbers and passes: the gate is armed by storing one.

To store a baseline, run the smoke on the hardware in question and keep the result:

    python -m bench.smoke --label github-ubuntu-latest --write-baseline

For the nightly job (`.github/workflows/bench-smoke.yml`, label `github-ubuntu-latest`), download the
`smoke` artifact of a run whose numbers look right and commit it as `smoke-github-ubuntu-latest.json`.
GitHub's hosted runners aren't fixed hardware: a failure there means "look", and one on the dedicated
nightly machine (once there is one) means a regression. Re-baseline, in a commit that says why, when a change is
meant to move a number.

## The stored baseline (2026-10-05)
`smoke-github-ubuntu-latest.json` is a **floor**, not a typical night: the worst of the seven nightly runs of 2026-10-02 to
2026-10-05 for each figure (minimum throughput, maximum latency). GitHub's hosted runners vary a lot (the API figures moved
35% to 50% between nights: 153 to 317 searches/s), so a baseline from one good night would fail on noise. With the floor, a
failure means a regression larger than the runners' own spread plus the 20% tolerance (roughly 30% or more on a typical night):
"look". The numbers: `search_p50_ms` 4.17, `ingest_chunks_per_s` 2,667, `api_searches_per_s` 153, `api_search_p50_ms` 99.7.
Tighten it by re-baselining from a dedicated machine, in a commit that says why.
