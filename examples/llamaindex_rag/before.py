"""A typical small LlamaIndex RAG app, before adopting ReceiptDB."""

import anthropic
from llama_index.core import Settings, VectorStoreIndex
from llama_index.embeddings.huggingface import HuggingFaceEmbedding

from corpus import load_documents

Settings.embed_model = HuggingFaceEmbedding(model_name="BAAI/bge-small-en-v1.5")
index = VectorStoreIndex.from_documents(load_documents())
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
    return answer
