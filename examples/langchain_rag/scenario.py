"""Runs the superseded-policy scenario against before.py, then after.py. Usage: make example-langchain

Needs ANTHROPIC_API_KEY (in the repository's .env or the environment), `make install-examples`, PostgreSQL
(`make up-postgres`), and downloads about 130 MB of embedding model on the first run.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).parent))
from demo import needs  # noqa: E402

OLD = "https://wiki.acme.internal/it/hardware-policy-2024"
Q = "How much can I expense for a home-office monitor?"


def main() -> None:
    needs.require(key=True, modules=("anthropic", "langchain_huggingface", "langchain_text_splitters"),
                  install="make install-examples")
    from corpus import load_documents

    from receiptdb import Ledger
    from receiptdb.ledger import counted, plural

    print("── before: the app on LangChain's InMemoryVectorStore")
    with needs.model_download("bge-small-en-v1.5", "about 130 MB"):
        import before
    print(f"alice: {Q}\nagent: {before.ask(Q, 'alice')}\n")
    before.store.add_documents(before.splitter.split_documents(load_documents("corpus_updates")))
    print("finance publishes the 2026 policy and the app re-indexes:")
    sources = sorted({d.metadata["source"] for d in before.retriever.invoke(Q)})
    print("  the retriever now returns chunks of " + " and ".join(sources))
    print(f"alice: {Q}\nagent: {before.ask(Q, 'alice')}")
    print("  the 2024 policy is still in the store, and nothing records who was told $300\n")

    print("── after: the same app on ReceiptDB")
    # Start from a fresh ledger so the run is repeatable; importing `after` builds the index.
    Ledger.connect(schema="receipt_langchain").init_schema(reset=True)
    import after

    for user in ("alice", "bob"):
        print(f"{user}: {Q}\nagent: {after.ask(Q, user)}\n")

    impact = after.store.retract(OLD, "superseded by 2026 hardware policy")
    print(f"finance retracts the 2024 policy: {plural(impact.count, 'record')} with it ({counted(impact.by_kind)})")
    for rid, kind in impact.records:
        if kind == "answer":
            print("  follow up:", after.store.ledger.get(rid)["payload"].splitlines()[0])

    after.store.add_documents(after.splitter.split_documents(load_documents("corpus_updates")))
    print(f"\nalice: {Q}\nagent: {after.ask(Q, 'alice')}")


if __name__ == "__main__":
    needs.run(main)
