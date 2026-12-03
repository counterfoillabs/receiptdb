"""Text chunking shared by `receipt ingest` and the Enterprise connectors."""

import re


def paragraphs(text: str, max_chars: int = 1200) -> list[str]:
    """Pack consecutive paragraphs into chunks of up to `max_chars`, splitting long ones on sentences.

    Packing keeps a heading or a one-line paragraph with the text that follows it, so a clause
    doesn't lose the name of the document or section it belongs to.
    """
    pieces = []
    for para in (p.strip() for p in re.split(r"\n\s*\n", text) if p.strip()):
        while len(para) > max_chars:
            cut = para.rfind(". ", 0, max_chars)
            cut = cut + 1 if cut > max_chars // 2 else max_chars
            pieces.append(para[:cut].strip())
            para = para[cut:].strip()
        if para:
            pieces.append(para)
    chunks: list[str] = []
    for piece in pieces:
        if chunks and len(chunks[-1]) + 2 + len(piece) <= max_chars:
            chunks[-1] += "\n\n" + piece
        else:
            chunks.append(piece)
    return chunks
