"""Superseded-policy scenario through LlamaIndex's own update path, against before.py, then after.py.
Usage: make example-llamaindex

Needs ANTHROPIC_API_KEY (in the repository's .env or the environment), `make install-examples`, PostgreSQL
(`make up-postgres`), and downloads about 130 MB of embedding model on the first run.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
sys.path.insert(0, str(Path(__file__).parent))
from demo import needs  # noqa: E402

POLICY = "https://wiki.acme.internal/it/hardware-policy-2024"
Q = "How much can I expense for a home-office monitor?"


def main() -> None:
    needs.require(key=True, modules=("anthropic", "llama_index.core", "llama_index.embeddings.huggingface"),
                  install="make install-examples")
    from corpus import load_documents
    from llama_index.core import Document

    from receiptdb import Ledger
    from receiptdb.ledger import counted, plural

    # Finance edits the policy page in place; the app re-syncs with LlamaIndex's standard refresh.
    new_text = next(d for d in load_documents("corpus_updates")).text
    edited = Document(text=new_text, id_=POLICY, metadata={"source": POLICY, "topic": "it-support"})

    print("── before: the app on LlamaIndex's default in-memory store")
    with needs.model_download("bge-small-en-v1.5", "about 130 MB"):
        import before
    for user in ("alice", "bob"):
        print(f"{user}: {Q}\nagent: {before.ask(Q, user)}\n")
    before.index.refresh_ref_docs([edited])
    # a retriever over the default store searches the nodes it was built with, so the app builds it again
    before.retriever = before.index.as_retriever(similarity_top_k=3)
    print("finance edits the policy page and the app refreshes it:")
    print(f"alice: {Q}\nagent: {before.ask(Q, 'alice')}")
    print("  nothing records that alice and bob were told $300, so nobody can tell them\n")

    print("── after: the same app on ReceiptDB")
    # Start from a fresh ledger so the run is repeatable; importing `after` builds the index.
    Ledger.connect(schema="receipt_llamaindex").init_schema(reset=True)
    import after

    for user in ("alice", "bob"):
        print(f"{user}: {Q}\nagent: {after.ask(Q, user)}\n")

    after.index.refresh_ref_docs([edited])
    for impact in after.store.take_impacts():
        print(f"finance edits the policy page: the old version is superseded, {plural(impact.count, 'record')} "
              f"with it ({counted(impact.by_kind)})")
    for a in after.store.ledger.audit_answers():
        print(f"  answer given to {a['asked_by']}: {a['status']}")

    print(f"\nalice: {Q}\nagent: {after.ask(Q, 'alice')}")


if __name__ == "__main__":
    needs.run(main)
