# Benchmark results

The result files of each run a page in `docs/` cites: its JSON results (gzipped when large), `environment.txt` (the commit, the
machines, the PostgreSQL settings and the topology). One directory per
run, `<date>-<commit>-<topology>-<pass>/`; [docs/benchmarks.md](../../docs/benchmarks.md) gives each figure with its
run and method, and `bench/run-all.sh` reproduces them. Each run's logs and profiles are kept by the maintainers and
are available on request. Recorded run files aren't edited, except to strip internal identifiers before a release.
