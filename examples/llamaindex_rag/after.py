"""The same app after adopting ReceiptDB."""

import anthropic
from llama_index.core import Settings, StorageContext, VectorStoreIndex
from llama_index.embeddings.huggingface import HuggingFaceEmbedding
from receiptdb.integrations.llamaindex import ReceiptVectorStore

from corpus import load_documents, source_labels

Settings.embed_model = HuggingFaceEmbedding(model_name="BAAI/bge-small-en-v1.5")
store = ReceiptVectorStore(source_labels=source_labels(), schema="receipt_llamaindex")
index = VectorStoreIndex.from_documents(load_documents(), storage_context=StorageContext.from_defaults(vector_store=store))
retriever = index.as_retriever(similarity_top_k=3)
client = anthropic.Anthropic()


def ask(question: str, user: str) -> str:
    nodes = retriever.retrieve(question)
    context = "\n\n".join(n.node.get_content() for n in nodes)
    response = client.beta.messages.create(
        model="claude-opus-5-5",
        max_tokens=16000,
        betas=["server-side-fallback-2026-07-01"],
        fallbacks="default",
        system="You are an internal IT help agent. Answer in 1-2 sentences using only the context.",
        messages=[{"role": "user", "content": f"Context:\n{context}\n\nQuestion: {question}"}],
    )
    if response.stop_reason == "refusal":
        return "(declined)"
    answer = next(b.text for b in response.content if b.type == "text")
    store.record_answer(question, answer, nodes, transform=f"agent:{response.model}@p1", asked_by=user)
    return answer
