"""Soak test: mixed load against the HTTP API for a long time, watching for leaks and slowdowns.

    python -m bench.soak --minutes 1440 --workers 8          # a day, the gh13 profile (as the soaks so far)
    python -m bench.soak --minutes 20                        # a quick check
    python -m bench.soak --profile steady --minutes 1440     # GH-13's steady state

Starts `receipt serve` in a subprocess on its own schema, runs workers that ingest, search (vector and hybrid), record
answers, retract, relabel and erase, and every `--every` seconds records: server memory (RSS), database connections,
table and index size, dead rows, the live corpus (active chunks), the search index's state, free disk, and request
latency (p50, p95) overall and by operation, with errors. Writes bench/results-soak.json after every sample (so a run
cut short keeps what it measured, with its `outcome`) and prints one line per sample. A healthy run has flat memory
and connections, latency that doesn't creep up, and no errors.

Two profiles (`--profile`); each setting below can also be given on its own, and wins over the profile's:

- `gh13` (the default: a bare `python -m bench.soak` is the soak as it was before GH-13): RECEIPTDB_AUTO_INDEX=off,
  GH-13's 20-word vocabulary (the finding says 21) that puts every query word in ~46% of chunks, retract rate 0.15,
  no preload, 50 data subjects, so the corpus grows all run and search is exact: the no-index curve GH-13 measured.
- `steady`: a bounded corpus at its steady state. It preloads `--preload` chunks (1,000,000) straight into the
  ledger, with the texts, labels and embeddings the API writes, then builds the search index at that size
  (POST /v1/ann-index, waiting for `ready`), then runs the load with RECEIPTDB_AUTO_INDEX=on, the Zipf vocabulary,
  retract rate 0.05, and as many data subjects as a fifth of the preloaded documents (an erase takes about one). The
  corpus is held at its preloaded size: in the long run erasure takes every document about a subject (a fifth of
  those ingested), so the base ingest rate is retract / 0.8, and each sample moves it by `--hold-gain` (5) times the
  active chunks' shortfall from the preload's, so ingest makes up for what retraction and erasure take (a static mix
  grew a 20,000-chunk corpus 35% in 5 minutes, as erases of subjects already erased found nothing). Each sample has
  `active_chunks` and the `ingest_share` it set.

The server's RECEIPTDB_AUTO_INDEX is always set, never left to the server's default, and the JSON records what the
index did, not only what was asked: the preload's build and its seconds, and each sample's `ann_index` state. With the
index on, a run whose index isn't `ready` `--index-wait` minutes (30) after the corpus needs one is aborted.

`--vocabulary zipf` draws words from `--vocab-size` made-up words (5,000) with Zipf weights (`--zipf-s`, 1.0), the same
words for the same `--seed`. Documents use every word; queries leave out the stop words, those in more than
`--stopword-share` of chunks (10%: the top dozen), as real search does. The JSON has the query words' chunk shares
(mean, median, p90). `--retract-rate` is the share of loop iterations (not of HTTP calls: an ingest is three calls) that
retract a document; the JSON has the expected and the measured share of calls too.

Latency percentiles are of the calls that did their work: 4xx (`rejected`, expected under churn), timeouts and other
failures are counted beside them, per operation, not timed. The run is aborted, its JSON kept, when the server exits,
when more than `--error-rate-max` (1%) of calls fail for `--error-samples` (3) samples in a row, when free disk on the
database's machine (`--db-ssh`, else this one, at `--disk-path`) is under `--min-free-gb` (10) or can't be read for
`--disk-tries` (3) samples in a row, or on SIGTERM. Each sample also has every row (`records`, `vectors`: retraction
keeps rows, so the tables grow under a flat active corpus) and `db`: the main tables' live and dead rows and
autovacuums, the checkpointer's counters, the database's size and the active backends' wait event types, so a stall
can be named from the JSON.
"""

import argparse
import itertools
import json
import os
import random
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import httpx
import psycopg

from receiptdb import HashEmbedder, Ledger
from receiptdb.ledger import DEFAULT_DSN, record_id

SCHEMA = "receipt_soak"
KEY = "soak-key"
EMB = HashEmbedder()
LEGACY_WORDS = ("policy expense travel monitor laptop vpn contract notice liability salary review budget roadmap "
                "invoice vendor security incident onboarding benefits holiday").split()  # GH-13's soak: 20 words, uniform
CHUNK_WORDS = 12  # words in a chunk
QUERY_WORDS = 3   # words in a query
CHUNKS_PER_DOC = (2, 6)  # a document's chunks, uniform: 4 on average
SUBJECT_SHARE = 0.2  # documents about a data subject
# The mix of operations, as shares of loop iterations. gh13: GH-13's soak, search taking up a retract rate's change.
# steady: ingest is retract / (1 - SUBJECT_SHARE) (erasure takes the rest in the long run), search the rest.
GH13_MIX = (("ingest", 0.25), ("search", 0.40), ("retract", 0.15), ("relabel", 0.10), ("erase", 0.03), ("followups", 0.07))
STEADY_FIXED = {"relabel": 0.10, "erase": 0.03, "followups": 0.07}
CALLS_PER_OP = {"ingest": 3, "search": 1.5, "retract": 1, "relabel": 1, "erase": 1, "followups": 1}  # search: half answer
WRITE_KINDS = ("sources", "batch", "embeddings", "answers")
OP_KINDS = ("search", "search_vector", "search_hybrid", "write", *WRITE_KINDS, "retract", "relabel", "erase", "followups")
PROFILES = {
    "gh13": {"auto_index": "off", "vocabulary": "legacy", "retract_rate": 0.15, "preload": 0, "mix": "gh13"},
    "steady": {"auto_index": "on", "vocabulary": "zipf", "retract_rate": 0.05, "preload": 1_000_000, "mix": "steady"},
}
# Made-up words, so Postgres's English stemmer and stop words leave each its own lexeme: consonant-vowel syllables
# with no e, i or y (the stemmer's endings) and no s
_ONSETS = "b d f g k l m n p r t v z br dr gr kr pl tr".split()
_VOWELS = "a o u".split()


class SoakAbort(Exception):
    """A reason to stop the run early, its JSON kept."""


def chunk_share(p: float) -> float:
    """The share of chunks a word drawn with chance p (at each of a chunk's words) is in."""
    return 1 - (1 - p) ** CHUNK_WORDS


class Vocabulary:
    """The words a soak's chunks and queries are drawn from, and their weights: the same for the same arguments.
    Queries leave out the stop words: those in more than `stopword_share` of chunks (None: none left out)."""

    def __init__(self, kind: str = "zipf", size: int = 5000, s: float = 1.0, seed: int = 0,
                 stopword_share: float | None = 0.10):
        self.kind, self.s, self.seed = kind, s, seed
        if kind == "legacy":
            self.words = list(LEGACY_WORDS)
            self.weights = [1.0] * len(self.words)
            stopword_share = None  # every legacy word is in ~46% of chunks: GH-13's queries used them all
        elif kind == "zipf":
            if size < 2 or s <= 0:
                raise ValueError("a zipf vocabulary needs --vocab-size 2 or more and --zipf-s above 0")
            rnd, seen, words = random.Random(f"soak-vocabulary:{seed}"), set(), []
            while len(words) < size:
                w = "".join(rnd.choice(_ONSETS) + rnd.choice(_VOWELS) for _ in range(rnd.randint(2, 4)))
                if w not in seen:
                    seen.add(w)
                    words.append(w)
            self.words = words
            self.weights = [1.0 / (rank ** s) for rank in range(1, size + 1)]  # rank 1 the commonest
        else:
            raise ValueError(f"the vocabulary is zipf or legacy, not {kind!r}")
        self.stopword_share = stopword_share
        self.cum = list(itertools.accumulate(self.weights))
        total = self.cum[-1]
        self.p = [w / total for w in self.weights]  # a word's chance at each draw in a document
        keep = [i for i, p in enumerate(self.p) if stopword_share is None or chunk_share(p) <= stopword_share]
        if not keep:
            raise ValueError(f"--stopword-share {stopword_share} leaves no word for queries")
        kept = set(keep)
        self.stopwords = [w for i, w in enumerate(self.words) if i not in kept]
        self.query_words = [self.words[i] for i in keep]
        self.query_cum = list(itertools.accumulate(self.weights[i] for i in keep))
        qtotal = self.query_cum[-1]
        self.query_p = [self.weights[i] / qtotal for i in keep]  # a query word's chance at each draw
        self.query_shares = [chunk_share(self.p[i]) for i in keep]  # the share of chunks each query word is in

    def draw(self, rnd: random.Random, k: int) -> list[str]:
        """A document's words."""
        return rnd.choices(self.words, cum_weights=self.cum, k=k)

    def draw_query(self, rnd: random.Random, k: int) -> list[str]:
        """A query's words: the documents' distribution without the stop words."""
        return rnd.choices(self.query_words, cum_weights=self.query_cum, k=k)

    def query_selectivity(self) -> dict:
        """The share of chunks a query word is in, over query words as queries draw them: mean, median and p90."""
        out = {"mean": sum(p * s for p, s in zip(self.query_p, self.query_shares))}
        pairs = sorted(zip(self.query_shares, self.query_p))
        for name, q in (("median", 0.5), ("p90", 0.9)):
            acc = 0.0
            for share, p in pairs:
                acc += p
                if acc >= q - 1e-12:
                    out[name] = share
                    break
        return {k: round(v, 4) for k, v in out.items()}

    def describe(self) -> dict:
        d = {"kind": self.kind, "size": len(self.words), "stopword_share": self.stopword_share,
             "stopwords": len(self.stopwords), "query_word_chunk_share": self.query_selectivity(),
             "top_word_chunk_share": round(chunk_share(self.p[0]), 4)}
        if self.kind == "zipf":
            d.update(zipf_s=self.s, seed=self.seed)
        return d


def op_mix(retract_rate: float = 0.15, mix: str = "gh13", ingest: float | None = None) -> list[tuple[str, float]]:
    """The soak's operations with their cumulative thresholds, as shares of loop iterations. gh13: GH-13's mix,
    search taking up a retract rate's change. steady: ingest is `ingest`, by default retract / (1 - SUBJECT_SHARE):
    erasure, in the long run, takes every document about a subject, so that is no net growth; search takes the rest."""
    if mix == "gh13":
        base = dict(GH13_MIX)
        if not 0 <= retract_rate <= base["search"] + base["retract"]:
            raise ValueError(f"--retract-rate is between 0 and {base['search'] + base['retract']:.2f}, not {retract_rate}")
        shares = {**base, "search": base["search"] + base["retract"] - retract_rate, "retract": retract_rate}
    elif mix == "steady":
        ingest = retract_rate / (1 - SUBJECT_SHARE) if ingest is None else ingest
        search = 1 - ingest - retract_rate - sum(STEADY_FIXED.values())
        if retract_rate < 0 or ingest < 0 or search < 0.2:
            raise ValueError(f"--retract-rate {retract_rate} (ingest {ingest:.3f}) leaves search under a fifth of the mix")
        shares = {"ingest": ingest, "search": search, "retract": retract_rate, **STEADY_FIXED}
    else:
        raise ValueError(f"the mix is gh13 or steady, not {mix!r}")
    names = [name for name, _ in GH13_MIX]
    return list(zip(names, itertools.accumulate(shares[name] for name in names)))


def mix_shares(mix: list[tuple[str, float]]) -> dict[str, float]:
    return {name: round(upto - prev, 4) for (name, upto), prev in zip(mix, [0.0] + [u for _, u in mix])}


def expected_call_share(mix: list[tuple[str, float]], op: str = "retract") -> float:
    """An operation's expected share of HTTP calls, from its share of iterations (an ingest is three calls, a search
    one and an answer half the time)."""
    shares = mix_shares(mix)
    return shares[op] * CALLS_PER_OP[op] / sum(s * CALLS_PER_OP[name] for name, s in shares.items())


def hold_ingest(base: float, target: int, active: int | None, gain: float) -> float:
    """The steady mix's ingest share for a sample: the base moved by `gain` times the active chunks' shortfall from
    `target` (a share of it), between none and twice the base."""
    if not gain or active is None or target <= 0:
        return base
    return base * min(2.0, max(0.0, 1 + gain * (target - active) / target))


def latency_stats(lat: list[float]) -> dict:
    """n, p50 and p95 in ms of one interval's latencies (p95 from 21 calls up)."""
    return {"n": len(lat), "p50_ms": round(statistics.median(lat) * 1000, 1) if lat else None,
            "p95_ms": round(statistics.quantiles(lat, n=20)[18] * 1000, 1) if len(lat) > 20 else None}


def by_op(lat_by_kind: dict[str, list[float]], counts: dict[str, dict] | None = None) -> dict:
    """Each kind of operation's latency for one interval, from its successful calls (`n`), with the calls refused
    with a 4xx (`rejected`), timed out (`timeouts`) or failed (`errors`: 5xx and transport errors, timeouts among
    them) beside it. search is its vector and hybrid calls together, write its four kinds of write."""
    lat = {k: list(lat_by_kind.get(k, ())) for k in OP_KINDS}
    lat["search"] = lat["search_vector"] + lat["search_hybrid"]
    lat["write"] = [x for k in WRITE_KINDS for x in lat[k]]
    counts = counts or {}
    out = {}
    for k in OP_KINDS:
        parts = {"search": ("search_vector", "search_hybrid"), "write": WRITE_KINDS}.get(k, (k,))
        c = {f: sum(counts.get(p, {}).get(f, 0) for p in parts) for f in ("rejected", "timeouts", "errors")}
        out[k] = {**latency_stats(lat[k]), **c}
    return out


class Reservoir:
    """A worker's documents to retract and relabel, at most `cap` of them: past it, a new one takes a random slot (the
    one it replaces stays in the ledger, only no longer picked)."""

    def __init__(self, cap: int, rnd: random.Random):
        self.cap, self.rnd, self.items = cap, rnd, []

    def __len__(self):
        return len(self.items)

    def add(self, item):
        if len(self.items) < self.cap:
            self.items.append(item)
        else:
            self.items[self.rnd.randrange(self.cap)] = item

    def pop(self):
        i = self.rnd.randrange(len(self.items))
        self.items[i], self.items[-1] = self.items[-1], self.items[i]
        return self.items.pop()

    def choice(self):
        return self.rnd.choice(self.items)


class IndexWatch:
    """Aborts a run whose search index isn't `ready` `wait_s` seconds after the corpus first needs one. Once the corpus
    has passed the threshold (a sample saw `needed`, or an index `ready`), any state but `ready` runs the clock,
    `needed` or not: `needed` is false below the threshold, and a corpus that has passed it and shrinks back (a burst
    of erasure) still searches through no index; only before the threshold is no index expected."""

    def __init__(self, wait_s: float):
        self.wait_s, self.since, self.passed = wait_s, None, False

    def update(self, state: dict | None, now: float) -> None:
        if not state:
            return  # unreadable this sample: neither proof nor disproof
        self.passed = self.passed or state.get("state") == "ready" or bool(state.get("needed"))
        if state.get("state") == "ready":
            self.since = None
        elif self.passed:
            self.since = self.since if self.since is not None else now
            if now - self.since > self.wait_s:
                raise SoakAbort(f"the search index isn't ready {(now - self.since) / 60:.0f} minutes after the corpus "
                                f"passed the threshold (state {state.get('state')!r}, needed "
                                f"{state.get('needed')}; --index-wait)")


class DiskWatch:
    """Aborts under `min_gb` free, and when free disk can't be read `tries` samples in a row: a guard that can't see
    the disk (ssh down, df missing) is no guard, so it stops the run rather than let it fill the disk unwatched."""

    def __init__(self, min_gb: float, tries: int = 3, where: str = "local:/"):
        self.min_gb, self.tries, self.where, self.misses = min_gb, tries, where, 0

    def update(self, gb: float | None) -> None:
        if not self.min_gb:
            return
        if gb is None:
            self.misses += 1
            print(f"WARNING: free disk at {self.where} unreadable ({self.misses} of {self.tries})", file=sys.stderr,
                  flush=True)
            if self.misses >= self.tries:
                raise SoakAbort(f"free disk at {self.where} unreadable {self.misses} samples in a row: the disk guard "
                                "is blind (--min-free-gb 0 to run without it)")
            return
        self.misses = 0
        if gb < self.min_gb:
            raise SoakAbort(f"{gb} GB free at {self.where}, under --min-free-gb")


class ErrorWatch:
    """Aborts a run with more than `max_rate` of its calls failing for `samples` samples in a row (0: never)."""

    def __init__(self, max_rate: float, samples: int):
        self.max_rate, self.samples, self.run = max_rate, samples, 0

    def update(self, failed: int, calls: int) -> None:
        self.run = self.run + 1 if calls and failed / calls > self.max_rate else 0
        if self.samples and self.run >= self.samples:
            raise SoakAbort(f"over {self.max_rate:.1%} of calls failed for {self.run} samples in a row (--error-rate-max)")


def free_gb(path: str, ssh: str | None = None) -> float | None:
    """Free disk at `path`, on `ssh`'s machine or this one; None if it can't be read."""
    try:
        if ssh:
            out = subprocess.run(["ssh", "-o", "BatchMode=yes", ssh, f"df -Pk {path} 2>/dev/null || df -Pk /"],
                                 capture_output=True, text=True, timeout=20).stdout.splitlines()
            return round(int(out[-1].split()[3]) / 1024 ** 2, 1)
        return round(shutil.disk_usage(path).free / 1024 ** 3, 1)
    except (OSError, subprocess.SubprocessError, IndexError, ValueError):
        return None


def rss_mb(pid: int) -> float:
    out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True).stdout.strip()
    return int(out or 0) / 1024


def new_document(rnd: random.Random, vocabulary: "Vocabulary", subjects: int) -> tuple[dict, list[str]]:
    """A document's source labels and chunk texts, as the workers and the preload write them."""
    readers = rnd.choice([["*"], ["group:eng"], ["group:hr"]])
    subject = [f"person:p{rnd.randrange(subjects)}"] if rnd.random() < SUBJECT_SHARE else []
    labels = {"trust": "verified", "license": "internal", "readers": readers, "subjects": subject}
    return labels, [" ".join(vocabulary.draw(rnd, CHUNK_WORDS)) for _ in range(rnd.randint(*CHUNKS_PER_DOC))]


def preload(dsn: str, vocabulary: Vocabulary, chunks: int, subjects: int, seed: int, workers: int = 4,
            batch_docs: int = 250) -> tuple[list[str], dict]:
    """About `chunks` chunks straight into the ledger, as the API writes them: each batch's sources (put_sources),
    then their chunks and supplied embeddings (derive_many, as /v1/records/batch and /v1/embeddings do). Returns the
    documents' URIs and what it took."""
    t = time.perf_counter()
    batches = max(1, round(chunks / (batch_docs * sum(CHUNKS_PER_DOC) / 2)))

    def one(b: int) -> tuple[list[str], int]:
        rnd = random.Random(f"soak-preload:{seed}:{b}")
        docs = [(f"soak://pre/{b}/{j}", *new_document(rnd, vocabulary, subjects)) for j in range(batch_docs)]
        led = Ledger.connect(dsn, schema=SCHEMA)
        try:
            ids = led.put_sources([{"uri": uri, "text": f"doc {uri}", "labels": labels} for uri, labels, _ in docs])
            items = []
            for sid, (_, _, texts) in zip(ids, docs):
                for text in texts:
                    cid = record_id("chunk", text, [sid], "split@1", None)
                    items.append({"kind": "chunk", "payload": text, "inputs": [sid], "transform": "split@1"})
                    items.append({"kind": "embedding", "payload": "", "inputs": [cid], "transform": f"embed:{EMB.model}",
                                  "embedding": EMB.embed(text), "embedding_model": EMB.model,
                                  "meta": {"supplied": True}, "labels": None})
            led.derive_many(items)
        finally:
            led.close()
        return [uri for uri, _, _ in docs], len(items) // 2

    uris, n = [], 0
    with ThreadPoolExecutor(workers) as ex:
        for got, k in ex.map(one, range(batches)):
            uris += got
            n += k
    secs = time.perf_counter() - t
    return uris, {"chunks": n, "documents": len(uris), "seconds": round(secs, 1), "chunks_per_s": round(n / secs, 1)}


class Load:
    def __init__(self, base: str, vocabulary: Vocabulary | None = None, mix: list[tuple[str, float]] | None = None,
                 seed: int = 0, subjects: int = 50, reservoir: int = 10_000, timeout: float = 60,
                 retract_rate: float = 0.15):
        self.http = httpx.Client(base_url=base, headers={"Authorization": f"Bearer {KEY}"}, timeout=timeout)
        self.vocabulary = vocabulary or Vocabulary("legacy")
        self.mix = mix or op_mix()
        self.retract_rate = retract_rate
        self.seed, self.subjects, self.reservoir = seed, subjects, reservoir
        self.preloaded: list[list[str]] = []  # each worker's share of the preloaded documents
        self.lat: list[float] = []
        self.lat_by_kind: dict[str, list[float]] = {k: [] for k in OP_KINDS}
        self.counts: dict[str, dict] = {}
        self.errors: list[str] = []
        self.ops = 0
        self.lock = threading.Lock()
        self.stop = threading.Event()

    def call(self, method, path, kind="sources", **kw):
        t = time.perf_counter()
        outcome = "ok"
        try:
            r = self.http.request(method, path, **kw)
            if r.status_code >= 500:
                outcome = "errors"
                self._error(f"{method} {path} {r.status_code} {r.text[:200]}")
            elif r.status_code >= 400:
                outcome = "rejected"  # e.g. a retracted input: expected under churn
            return r if outcome == "ok" else None
        except httpx.TimeoutException as e:
            outcome = "timeouts"
            self._error(f"{method} {path} {type(e).__name__}: {e}")
            return None
        except httpx.HTTPError as e:
            outcome = "errors"
            self._error(f"{method} {path} {type(e).__name__}: {e}")
            return None
        finally:
            took = time.perf_counter() - t  # before the lock: the wait for it isn't the call's
            with self.lock:
                self.ops += 1
                c = self.counts.setdefault(kind, {"calls": 0, "rejected": 0, "timeouts": 0, "errors": 0})
                c["calls"] += 1
                if outcome == "ok":  # percentiles of the calls that did their work
                    self.lat.append(took)
                    self.lat_by_kind[kind].append(took)
                else:
                    c[outcome] += 1
                    if outcome == "timeouts":
                        c["errors"] += 1  # a timeout is an error too, and counted apart

    def _error(self, msg):
        with self.lock:
            self.errors.append(msg)

    def take(self) -> tuple[list[float], dict, dict, list[str], int]:
        """This interval's latencies, by kind, its counts and errors, reset; and the operations so far."""
        with self.lock:
            lat, self.lat = self.lat, []
            by_kind, self.lat_by_kind = self.lat_by_kind, {k: [] for k in OP_KINDS}
            counts, self.counts = self.counts, {}
            errors, self.errors = self.errors, []
            return lat, by_kind, counts, errors, self.ops

    def set_ingest(self, share: float) -> None:
        """The steady mix with this ingest share (search takes up the difference); a list swapped whole, so a worker
        reads the old one or the new."""
        self.mix = op_mix(self.retract_rate, "steady", share)

    def pick(self, r: float) -> str:
        return next((name for name, upto in self.mix if r < upto), self.mix[-1][0])

    def worker(self, n: int):
        rnd = random.Random(n + 10007 * self.seed)  # seed 0: GH-13's streams
        docs = Reservoir(self.reservoir, random.Random(f"soak-reservoir:{self.seed}:{n}"))
        for uri in (self.preloaded[n] if n < len(self.preloaded) else ()):
            docs.add(uri)
        while not self.stop.is_set():
            op = self.pick(rnd.random())
            if op == "ingest" or len(docs) < 5:  # ingest a document with a few chunks
                uri = f"soak://w{n}/{rnd.getrandbits(40):x}"
                labels, texts = new_document(rnd, self.vocabulary, self.subjects)
                r = self.call("POST", "/v1/sources", kind="sources",
                              json={"uri": uri, "text": f"doc {uri}", "labels": labels})
                if not r:
                    continue
                r = self.call("POST", "/v1/records/batch", kind="batch", json={"items": [
                    {"kind": "chunk", "payload": t, "inputs": [r.json()["id"]], "transform": "split@1"} for t in texts]})
                if r:
                    ids = r.json()["ids"]
                    self.call("POST", "/v1/embeddings", kind="embeddings", json={"model": EMB.model, "items": [
                        {"record_id": i, "vector": EMB.embed(t)} for i, t in zip(ids, texts)]})
                    docs.add(uri)
            elif op == "search":  # search, sometimes hybrid, as some caller
                q = " ".join(self.vocabulary.draw_query(rnd, QUERY_WORDS))
                mode = rnd.choice(["vector", "hybrid"])
                r = self.call("POST", "/v1/search", kind=f"search_{mode}", json={
                    "vector": EMB.embed(q), "model": EMB.model, "k": 5, "query": q, "mode": mode,
                    "policy": {"principals": rnd.choice([[], ["group:eng"], ["group:hr", "group:eng"]])}})
                if r and r.json()["hits"] and rnd.random() < 0.5:
                    self.call("POST", "/v1/answers", kind="answers", json={
                        "question": q, "answer": "soak", "transform": "agent@1",
                        "inputs": [h["id"] for h in r.json()["hits"][:2]], "asked_by": f"user{n}"})
            elif op == "retract" and docs:
                self.call("POST", "/v1/retract", kind="retract", json={"uri": docs.pop(), "reason": "soak"})
            elif op == "relabel" and docs:
                self.call("POST", "/v1/relabel", kind="relabel", json={
                    "uri": docs.choice(), "reason": "soak", "labels": {"readers": rnd.choice([["*"], ["group:legal"]])}})
            elif op == "erase":
                self.call("POST", "/v1/erase", kind="erase",
                          json={"subject": f"person:p{rnd.randrange(self.subjects)}", "reason": "soak"})
            elif op == "followups":
                self.call("GET", "/v1/followups", kind="followups", params={"limit": 50})


def summarize(settings: dict, samples: list[dict], outcome: str, totals: dict) -> dict:
    """The run's JSON: its settings, outcome, first-and-last figures (when it has samples) and every sample."""
    out = {**settings, "outcome": outcome, "samples_taken": len(samples), "calls_by_kind": totals}
    calls = sum(c["calls"] for c in totals.values())
    if calls:
        out["retract_share_of_calls_measured"] = round(totals.get("retract", {}).get("calls", 0) / calls, 4)
    if samples:
        first, last = samples[0], samples[-1]
        out.update(total_ops=last["ops"], errors=sum(s["errors"] for s in samples),
                   rss_mb=[first["rss_mb"], last["rss_mb"]], connections=[first["connections"], last["connections"]],
                   p95_ms=[first["p95_ms"], last["p95_ms"]], live_rows=last["live_rows"],
                   records=[first.get("records"), last.get("records")], vectors=[first.get("vectors"), last.get("vectors")],
                   active_chunks=[first["active_chunks"], last["active_chunks"]])
    out["samples"] = samples
    return out


def write_json(path: str, data: dict) -> None:
    """Atomically: a reader, or a kill mid-write, never sees half a file."""
    tmp = Path(f"{path}.tmp")
    tmp.write_text(json.dumps(data, indent=2))
    os.replace(tmp, path)


DIAG_TABLES = ("records", "vectors", "edges", "status_history", "events")  # the soak's main tables


def db_diagnostics(admin, snapshots: int = 5, gap: float = 0.2) -> dict:
    """What names a stall's cause: each main table's live and dead rows and autovacuums, the checkpointer's counters
    (pg_stat_checkpointer from PG17, pg_stat_bgwriter before), the database's size, and the active backends' wait
    event types summed over `snapshots` looks `gap` seconds apart."""
    tables = {r[0]: {"live": r[1], "dead": r[2], "last_autovacuum": r[3].isoformat() if r[3] else None,
                     "autovacuum_count": r[4], "last_autoanalyze": r[5].isoformat() if r[5] else None}
              for r in admin.execute(
                  """SELECT relname, n_live_tup, n_dead_tup, last_autovacuum, autovacuum_count, last_autoanalyze
                     FROM pg_stat_user_tables WHERE schemaname = %s AND relname = ANY(%s)""",
                  (SCHEMA, list(DIAG_TABLES))).fetchall()}
    if admin.info.server_version >= 170000:
        r = admin.execute("SELECT num_timed, num_requested, buffers_written, write_time, sync_time "
                          "FROM pg_stat_checkpointer").fetchone()
    else:
        r = admin.execute("SELECT checkpoints_timed, checkpoints_req, buffers_checkpoint, checkpoint_write_time, "
                          "checkpoint_sync_time FROM pg_stat_bgwriter").fetchone()
    checkpoints = {"timed": r[0], "requested": r[1], "buffers_written": r[2], "write_ms": float(r[3]),
                   "sync_ms": float(r[4])}
    waits: dict[str, int] = {}
    for i in range(snapshots):
        for kind, n in admin.execute(
                """SELECT coalesce(wait_event_type, 'CPU'), count(*) FROM pg_stat_activity
                   WHERE datname = current_database() AND state = 'active' AND pid <> pg_backend_pid()
                   GROUP BY 1""").fetchall():
            waits[kind] = waits.get(kind, 0) + n
        if i < snapshots - 1:
            time.sleep(gap)
    return {"tables": tables, "checkpoints": checkpoints,
            "database_mb": round(admin.execute("SELECT pg_database_size(current_database())").fetchone()[0] / 1e6, 1),
            "wait_events": {"snapshots": snapshots, "by_type": waits}}


def db_sample(admin) -> dict:
    row = admin.execute(
        """SELECT (SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()) AS connections,
                  (SELECT sum(pg_total_relation_size(c.oid)) FROM pg_class c JOIN pg_namespace n
                     ON n.oid = c.relnamespace WHERE n.nspname = %s) AS bytes,
                  (SELECT sum(n_dead_tup) FROM pg_stat_user_tables WHERE schemaname = %s) AS dead,
                  (SELECT sum(n_live_tup) FROM pg_stat_user_tables WHERE schemaname = %s) AS live""",
        (SCHEMA, SCHEMA, SCHEMA)).fetchone()
    # Every row, not only the active corpus: retraction keeps a record and its vector (retired), so the tables grow
    # under a flat active corpus
    counts = admin.execute(f"""SELECT (SELECT count(*) FROM {SCHEMA}.records),
                                      (SELECT count(*) FROM {SCHEMA}.vectors),
                                      (SELECT count(*) FROM {SCHEMA}.records WHERE kind = 'chunk' AND status = 'active')"""
                           ).fetchone()
    return {"connections": row[0], "mb": round(float(row[1] or 0) / 1e6, 1), "dead_rows": int(row[2] or 0),
            "live_rows": int(row[3] or 0), "records": int(counts[0]), "vectors": int(counts[1]),
            "active_chunks": int(counts[2]), "db": db_diagnostics(admin)}


def parse(argv=None) -> argparse.Namespace:
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", choices=sorted(PROFILES), default="gh13",
                    help="gh13 (the soak before GH-13, the default) or steady (a bounded corpus, indexed)")
    ap.add_argument("--minutes", type=float, default=20)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--every", type=float, default=60)
    ap.add_argument("--port", type=int, default=8390)
    ap.add_argument("--out", default="bench/results-soak.json")
    ap.add_argument("--auto-index", choices=["on", "off"], nargs="?", const="on",
                    help="the server's RECEIPTDB_AUTO_INDEX, always set (bare --auto-index: on; default: the profile's)")
    ap.add_argument("--vocabulary", choices=["zipf", "legacy"],
                    help="zipf: --vocab-size words with Zipf weights; legacy: GH-13's 20 words, uniform")
    ap.add_argument("--vocab-size", type=int, default=5000)
    ap.add_argument("--zipf-s", type=float, default=1.0, help="the Zipf exponent: a word's weight is 1/rank^s")
    ap.add_argument("--stopword-share", type=float, default=0.10,
                    help="queries leave out words in more than this share of chunks (zipf)")
    ap.add_argument("--seed", type=int, default=0, help="the vocabulary's, preload's and workers' seed (0: GH-13's streams)")
    ap.add_argument("--retract-rate", type=float, help="the share of loop iterations that retract (gh13 0.15, steady 0.05)")
    ap.add_argument("--preload", type=int, help="chunks loaded and indexed before the load (gh13 0, steady 1000000)")
    ap.add_argument("--preload-workers", type=int, default=4)
    ap.add_argument("--subjects", type=int,
                    help="data subjects (default: 50, or with a preload a fifth of its documents: an erase takes ~1)")
    ap.add_argument("--hold-gain", type=float, default=5,
                    help="steady with a preload: how hard ingest holds the corpus at its preloaded size (0: a static mix)")
    ap.add_argument("--reservoir", type=int, default=10_000, help="each worker's documents to retract and relabel, at most")
    ap.add_argument("--index-wait", type=float, default=30,
                    help="minutes the index may be other than ready once the corpus needs one, with the index on")
    ap.add_argument("--error-rate-max", type=float, default=0.01)
    ap.add_argument("--error-samples", type=int, default=3, help="samples in a row over --error-rate-max to abort (0: never)")
    ap.add_argument("--min-free-gb", type=float, default=10, help="abort under this much free disk (0: never)")
    ap.add_argument("--disk-tries", type=int, default=3,
                    help="samples in a row free disk may be unreadable before the run is aborted")
    ap.add_argument("--disk-path", default="/var/lib/docker" if Path("/var/lib/docker").exists() else "/")
    ap.add_argument("--db-ssh", help="the database's machine, for its free disk (bench/run-all.sh's DB_SSH)")
    args = ap.parse_args(argv)
    prof = PROFILES[args.profile]
    args.auto_index = args.auto_index or prof["auto_index"]
    args.vocabulary = args.vocabulary or prof["vocabulary"]
    args.retract_rate = prof["retract_rate"] if args.retract_rate is None else args.retract_rate
    args.preload = prof["preload"] if args.preload is None else args.preload
    args.mix_kind = prof["mix"]
    preload_docs = round(args.preload / (sum(CHUNKS_PER_DOC) / 2))
    args.subjects = args.subjects or max(50, round(SUBJECT_SHARE * preload_docs))
    try:
        args.vocab = Vocabulary(args.vocabulary, args.vocab_size, args.zipf_s, args.seed, args.stopword_share)
        args.mix = op_mix(args.retract_rate, args.mix_kind)
    except ValueError as e:
        ap.error(str(e))
    return args


def settings_of(args: argparse.Namespace) -> dict:
    """What the JSON records of the run's settings, before it starts."""
    shares = mix_shares(args.mix)
    return {"profile": args.profile, "minutes": args.minutes, "workers": args.workers, "auto_index": args.auto_index,
            "vocabulary": args.vocab.describe(), "seed": args.seed,
            "retract_rate": args.retract_rate, "retract_rate_is": "a share of loop iterations, not of HTTP calls",
            "retract_share_of_calls_expected": round(expected_call_share(args.mix), 4), "op_mix": shares,
            "subjects": args.subjects,
            "corpus": ({"held_at": "the preload's chunks", "ingest_base": shares["ingest"], "hold_gain": args.hold_gain}
                       if args.mix_kind == "steady" and args.preload else "grows"),
            "reservoir": args.reservoir, "index_wait_minutes": args.index_wait,
            "abort": {"error_rate_max": args.error_rate_max, "error_samples": args.error_samples,
                      "min_free_gb": args.min_free_gb, "disk_tries": args.disk_tries, "disk": f"{args.db_ssh or 'local'}:{args.disk_path}"}}


def main(argv=None):
    args = parse(argv)
    settings = settings_of(args)
    print(json.dumps({"settings": settings}), flush=True)

    dsn = os.environ.get("RECEIPTDB_DSN", DEFAULT_DSN)
    led = Ledger.connect(dsn, schema=SCHEMA)
    led.init_schema(reset=True)
    led.close()
    uris: list[str] = []
    if args.preload:
        uris, settings["preload"] = preload(dsn, args.vocab, args.preload, args.subjects, args.seed, args.preload_workers)
        print(json.dumps({"preload": settings["preload"]}), flush=True)
    env = {**os.environ, "RECEIPTDB_API_KEY": KEY, "RECEIPTDB_METRICS": "off", "RECEIPTDB_AUTO_INDEX": args.auto_index}
    # The server's log to a file, never a pipe nobody reads: a full pipe blocks its next log line and so every
    # request behind it (12.5's soak hung a minute in, 2026-10-14).
    server_log = tempfile.TemporaryFile()
    server = subprocess.Popen([sys.executable, "-m", "receiptdb", "--schema", SCHEMA, "serve", "--port", str(args.port)],
                              env=env, stdout=subprocess.DEVNULL, stderr=server_log)
    base = f"http://127.0.0.1:{args.port}"
    samples: list[dict] = []
    totals: dict[str, dict] = {}
    outcome = "running"
    load, threads, admin = None, [], None

    def on_sigterm(signum, frame):
        raise SoakAbort("SIGTERM")

    signal.signal(signal.SIGTERM, on_sigterm)
    try:
        for _ in range(100):
            try:
                if httpx.get(f"{base}/health").status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(0.2)
        else:  # never answered: a soak against a dead server only measures connection errors
            raise SoakAbort("the server didn't start")
        if args.preload:  # the index at the preloaded size, before any load: what the steady state searches
            t = time.perf_counter()
            r = httpx.post(f"{base}/v1/ann-index", json={}, headers={"Authorization": f"Bearer {KEY}"}, timeout=60)
            r.raise_for_status()
            state = r.json()
            while not (state.get("state") == "ready" and not state.get("building") and not state.get("leftover")):
                if server.poll() is not None:
                    raise SoakAbort(f"the server exited ({server.returncode}) during the preload's index build")
                if time.perf_counter() - t > args.index_wait * 60:
                    raise SoakAbort(f"the preload's index wasn't ready after {args.index_wait} minutes ({state})")
                time.sleep(2)
                state = httpx.get(f"{base}/ready", timeout=30).json().get("ann_index", {})
            settings["preload"]["index"] = {"how": "POST /v1/ann-index after the preload", "state": state.get("state"),
                                            "seconds": round(time.perf_counter() - t, 1)}
            print(json.dumps({"preload_index": settings["preload"]["index"]}), flush=True)
        load = Load(base, args.vocab, args.mix, args.seed, args.subjects, args.reservoir, retract_rate=args.retract_rate)
        hold = args.mix_kind == "steady" and args.preload and args.hold_gain
        ingest_base = mix_shares(args.mix)["ingest"]
        load.preloaded = [uris[n::args.workers] for n in range(args.workers)]
        threads = [threading.Thread(target=load.worker, args=(n,), daemon=True) for n in range(args.workers)]
        for t in threads:
            t.start()
        index_watch = IndexWatch(args.index_wait * 60)
        disk_watch = DiskWatch(args.min_free_gb, args.disk_tries, settings["abort"]["disk"])
        error_watch = ErrorWatch(args.error_rate_max, args.error_samples)
        start = time.time()
        end = start + args.minutes * 60
        last_ops, last_t = 0, start
        while time.time() < end:
            time.sleep(min(args.every, max(end - time.time(), 0.1)))
            lat, lat_by_kind, counts, errors, ops = load.take()
            for k, c in counts.items():
                tot = totals.setdefault(k, {"calls": 0, "rejected": 0, "timeouts": 0, "errors": 0})
                for f, v in c.items():
                    tot[f] += v
            now = time.time()
            ops_per_s, last_ops, last_t = round((ops - last_ops) / max(now - last_t, 1e-9), 1), ops, now
            s = {"t_min": round((now - start) / 60, 1), "ops": ops, "ops_per_s": ops_per_s,
                 "rss_mb": round(rss_mb(server.pid), 1)}
            try:  # a lost connection is this sample's gap, not the run's end: reconnect for the next
                if admin is None:
                    admin = psycopg.connect(dsn, autocommit=True, connect_timeout=10)
                    settings["shared_buffers"] = admin.execute("SHOW shared_buffers").fetchone()[0]
                s.update(db_sample(admin))
            except psycopg.Error as e:
                s.update(connections=None, mb=None, dead_rows=None, live_rows=None, records=None, vectors=None,
                         active_chunks=None, db=None,
                         db_error=f"{type(e).__name__}: {e}"[:300])
                if admin is not None:
                    admin.close()
                admin = None
            try:
                ann = httpx.get(f"{base}/ready", timeout=30).json().get("ann_index")
            except (httpx.HTTPError, ValueError):
                ann = None
            s["ann_index"] = {k: ann.get(k) for k in ("state", "needed", "building")} if ann else None
            s["free_gb"] = free_gb(args.disk_path, args.db_ssh)
            if hold:  # the next interval's ingest, from this sample's corpus
                share = hold_ingest(ingest_base, settings["preload"]["chunks"], s.get("active_chunks"), args.hold_gain)
                load.set_ingest(share)
                s["ingest_share"] = round(share, 4)
            calls = sum(c["calls"] for c in counts.values())
            failed = sum(c["errors"] for c in counts.values())
            s.update({**latency_stats(lat), "calls": calls, "errors": failed,
                      "rejected": sum(c["rejected"] for c in counts.values()),
                      "timeouts": sum(c["timeouts"] for c in counts.values()),
                      "first_error": errors[0] if errors else None, "by_op": by_op(lat_by_kind, counts)})
            samples.append(s)
            print(json.dumps(s), flush=True)
            write_json(args.out, summarize(settings, samples, "running", totals))
            if server.poll() is not None:
                raise SoakAbort(f"the server exited ({server.returncode})")
            if args.auto_index == "on":
                index_watch.update(ann, now)
            error_watch.update(failed, calls)
            disk_watch.update(s["free_gb"])
        outcome = "completed"
    except SoakAbort as e:
        outcome = f"aborted: {e}"
    except BaseException as e:
        outcome = f"failed: {type(e).__name__}: {e}"
        raise
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        if load is not None:
            load.stop.set()
        for t in threads:
            t.join(timeout=30)
        if server.poll() is None:
            server.terminate()
            try:
                server.wait(timeout=30)
            except subprocess.TimeoutExpired:
                server.kill()
        if admin is not None:
            admin.close()
        server_log.seek(0)
        lines = server_log.read().decode(errors="replace").splitlines()
        print(f"the server logged {len(lines)} lines; the last 20:", *lines[-20:], sep="\n", flush=True)
        summary = summarize(settings, samples, outcome, totals)
        write_json(args.out, summary)
        print(json.dumps({k: v for k, v in summary.items() if k != "samples"}), flush=True)
    if outcome != "completed":
        raise SystemExit(f"soak {outcome}")


if __name__ == "__main__":
    main()
