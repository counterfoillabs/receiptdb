"""The engineering demo: an IT help desk, a superseded policy, an embedding-model migration and licence policy.

    make demo-engineering        offline: hash embedder + rule-based extractor/answerer, no API keys
    make demo-engineering-live   Claude extractor/answerer + two local embedding models (needs ANTHROPIC_API_KEY,
                                 `make install-live`, and downloads about 220 MB of models on the first run)
"""

import argparse
import dataclasses
import textwrap

from receiptdb import HashEmbedder, Ledger, ModelMismatchError, Policy, RetractedSourceError
from receiptdb.ledger import counted, plural

from . import needs
from .pipeline import CORPUS, answer, first_sentence, ingest, load_corpus, rule_composer, rule_extractor, summarize

OUTDATED = "https://wiki.acme.internal/it/hardware-policy-2024"
TRUST = ["untrusted", "low", "medium", "verified"]
SCHEMA, LIVE_SCHEMA = "receipt_demo", "receipt_live"


def scene(n: int, title: str) -> None:
    print(f"\n\033[1m── {n}. {title} {'─' * (60 - len(title))}\033[0m")


def show(ans, label: str = "agent") -> None:
    print(textwrap.fill(f"{label}: {ans.text}", 100, subsequent_indent="       "))
    if ans.origins:
        print(f"       cites: {', '.join(ans.origins)}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--live", action="store_true", help="use Claude and local embedding models")
    args = ap.parse_args()

    if args.live:
        needs.require(key=True, modules=("anthropic", "sentence_transformers"), install="make install-live")
        from .live import Claude, embedders

        claude = Claude()
        extractor, composer = claude.extract, claude.compose
        with needs.model_download("all-MiniLM-L6-v2, bge-small-en-v1.5", "about 220 MB"):
            V1, V2 = embedders()
        schema = LIVE_SCHEMA
    else:
        claude = None
        extractor, composer = rule_extractor, rule_composer
        V1, V2 = HashEmbedder("hash-bow@v1"), HashEmbedder("hash-bow@v2", bigrams=True)
        schema = SCHEMA

    led = Ledger.connect(schema=schema)
    led.init_schema(reset=True)
    docs = load_corpus()

    def ask(q, emb, policy=None, user="user"):
        # The agent retrieves chunks and memories; the cached digest is for other consumers.
        policy = dataclasses.replace(policy or Policy(), kinds=("chunk", "memory"))
        return answer(led, q, emb, policy, composer, asked_by=user)

    scene(1, "Ingest with receipts")
    print(f"  embedder {V1.model}, extractor {extractor(docs[0].body)[1] if not args.live else 'claude (live)'}")
    support_chunks = []
    for doc in docs:
        chunks = ingest(led, doc, V1, extractor)
        if doc.topic == "it-support":
            support_chunks += chunks
        print(f"  {doc.labels['trust']:>8} {doc.labels['license']:<9} {doc.uri}")
    digest = led.get(summarize(led, support_chunks, V1))
    print(f"\n  digest built from {plural(len(support_chunks), 'chunk')} → trust={TRUST[digest['trust']]}"
          " (one input is a low-trust web page; trust = min over inputs)")
    # oldest first; the limit is far above one page's memories (list_records reads 50 by default, newest first)
    outdated_memories = reversed(led.list_records(kind="memory", uri=OUTDATED, limit=1000))
    print("  memories extracted from the 2024 hardware policy (verified, internal, and about to be superseded):")
    for m in outdated_memories:
        print(textwrap.fill(f"- {m['payload']}", 100, initial_indent="    ", subsequent_indent="      "))
    print(f"  ledger: {counted(led.stats()['active'])}")

    q = "How much can I expense for a home-office monitor?"
    scene(2, "A plausible but outdated policy reaches the agent")
    print("  nothing here looks wrong: the page is internal, verified, and the only source on the topic")
    for user in ("alice", "bob"):
        print(f"{user}:  {q}")
        show(first := ask(q, V1, user=user), "agent")
    if OUTDATED in first.origins:
        print("  ⚠ both answers rely on the 2024 policy, which finance replaced this morning")

    scene(3, "Retract the superseded page")
    print(f"  {led.retract(OUTDATED, 'superseded by 2026 hardware policy', dry_run=True).summary()}")
    impact = led.retract(OUTDATED, "superseded by 2026 hardware policy")
    print(f"  {impact.summary()}")
    affected = [rid for rid, kind in impact.records if kind == "answer"]
    print(f"  answers already given from the old policy ({len(affected)}), for follow-up:")
    for rid in affected:
        print(f"    {rid[:10]}  {led.get(rid)['payload'].splitlines()[0]}")
    rebuild = {"summarize:": lambda old, inputs: "IT support digest: " + " ".join(first_sentence(i["payload"]) for i in inputs)}
    report = led.rederive(rebuild, embedder=V1)
    for new in report["done"]:
        r = led.get(new)
        print(f"  digest rebuilt from its {plural(len(r['origins']), 'remaining source')}"
              f" → {new[:10]} (trust={TRUST[r['trust']]}, replaces {r['meta']['rederived_from'][:10]})")
    for doc in load_corpus(CORPUS.parent / "corpus_updates"):
        ingest(led, doc, V1, extractor)
        print(f"  ingested {doc.uri}")
    print(f"\nalice:  {q}")
    show(second := ask(q, V1, user="alice"))
    assert OUTDATED not in second.seen_origins
    print("\n  why? receipt for the new answer:")
    print(textwrap.indent(led.explain(second.record_id), "    "))
    try:
        ingest(led, next(doc for doc in docs if doc.uri == OUTDATED), V1, extractor)
    except RetractedSourceError as e:
        print(f"\n  re-ingesting the page → refused: {e}")

    scene(4, "Upgrade the embedding model without silent garbage")
    q2 = "How do I connect to the VPN?"
    try:
        led.search(q2, V2)
    except ModelMismatchError as e:
        print(f"  querying with {V2.model} before migration → refused: {e}")
    pending = len(led.pending_reembed(V2))
    print(f"  {plural(pending, 'record')} {'needs' if pending == 1 else 'need'} a {V2.model} embedding; backfilling "
          f"({V1.model} keeps serving)…")
    led.backfill(V2)
    show(ask(q2, V1), f"  agent ({V1.model})")
    print(f"  {led.cutover(V2).summary()}")
    print(f"  active model: {led.active_model()}")
    show(ask(q2, V2), f"  agent ({V2.model})")

    scene(5, "License policy enforced at read time")
    q3 = "What throughput did Acme Connect reach in the benchmark?"
    print(f"user:  {q3}")
    show(ask(q3, V2, Policy(commercial_use=False)), "  internal research context")
    show(ask(q3, V2, Policy(commercial_use=True)), "  commercial context")
    print("  (the partner benchmark is cc-by-nc; its chunks, memories and embeddings inherit that license)")

    print("\nfinal ledger:")
    for status, kinds in sorted(led.stats().items()):
        print(f"  {status:>9}: {counted(kinds)}")
    if claude:
        print(f"claude usage: {plural(claude.calls, 'call')}, {claude.input_tokens} input / {claude.output_tokens} output tokens")
    led.close()


if __name__ == "__main__":
    needs.run(main)
