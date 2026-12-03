"""Loads the demo corpus as LlamaIndex Documents with stable IDs (like filename_as_id=True)."""

from pathlib import Path

from llama_index.core import Document

ROOT = Path(__file__).resolve().parents[2] / "demo"


def _parse(path: Path) -> tuple[dict, str]:
    header, body = path.read_text().split("\n\n", 1)
    return dict(line.split(": ", 1) for line in header.splitlines()), body.strip()


def load_documents(folder: str = "corpus") -> list[Document]:
    docs = []
    for f in sorted((ROOT / folder).glob("*.md")):
        meta, body = _parse(f)
        docs.append(Document(text=body, id_=meta["uri"], metadata={"source": meta["uri"], "topic": meta["topic"]}))
    return docs


def source_labels() -> dict[str, dict]:
    """Trust and license per source URI, as a governance team would maintain them."""
    labels = {}
    for folder in ("corpus", "corpus_updates"):
        for f in sorted((ROOT / folder).glob("*.md")):
            meta, _ = _parse(f)
            labels[meta["uri"]] = {"trust": meta["trust"], "license": meta["license"]}
    return labels
