"""A typical small LangChain RAG app, before adopting ReceiptDB."""

import anthropic
from langchain_core.vectorstores import InMemoryVectorStore
from langchain_huggingface import HuggingFaceEmbeddings
from langchain_text_splitters import RecursiveCharacterTextSplitter

from corpus import load_documents

embeddings = HuggingFaceEmbeddings(model_name="BAAI/bge-small-en-v1.5")
splitter = RecursiveCharacterTextSplitter(chunk_size=400, chunk_overlap=0)
store = InMemoryVectorStore(embeddings)
store.add_documents(splitter.split_documents(load_documents()))
retriever = store.as_retriever(search_kwargs={"k": 3})
client = anthropic.Anthropic()


def ask(question: str, user: str) -> str:
    docs = retriever.invoke(question)
    context = "\n\n".join(d.page_content for d in docs)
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
