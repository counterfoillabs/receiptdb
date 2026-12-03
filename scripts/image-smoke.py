"""Reads a PDF, a Word and a PowerPoint file through `receiptdb.ingest.read_text` inside an image (BZ-9).

    docker run --rm -v "$PWD/scripts/image-smoke.py:/tmp/image-smoke.py:ro" receiptdb-ee python /tmp/image-smoke.py

The CI `docker` job runs it in both images: `receipt ingest` and the object-store connectors read these formats only
with the `pdf` and `office` extras installed. The files are written here, the PDF by hand (one page, one line of
Helvetica), so the check needs nothing beyond what the image holds. Exits 1 naming the format that failed.
"""

import sys
import tempfile
from pathlib import Path

from receiptdb.ingest import read_text

TEXT = "Expense policy smoke test"


def pdf(path: Path) -> None:
    stream = f"BT /F1 12 Tf 72 720 Td ({TEXT}) Tj ET".encode()
    objects = [b"<< /Type /Catalog /Pages 2 0 R >>",
               b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
               b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R "
               b"/Resources << /Font << /F1 5 0 R >> >> >>",
               b"<< /Length %d >>\nstream\n" % len(stream) + stream + b"\nendstream",
               b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"]
    out, offsets = bytearray(b"%PDF-1.4\n"), []
    for n, body in enumerate(objects, 1):
        offsets.append(len(out))
        out += b"%d 0 obj\n" % n + body + b"\nendobj\n"
    xref = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objects) + 1)
    out += b"".join(b"%010d 00000 n \n" % o for o in offsets)
    out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (len(objects) + 1, xref)
    path.write_bytes(bytes(out))


def docx(path: Path) -> None:
    from docx import Document
    d = Document()
    d.add_paragraph(TEXT)
    d.save(str(path))


def pptx(path: Path) -> None:
    from pptx import Presentation
    from pptx.util import Inches
    p = Presentation()
    slide = p.slides.add_slide(p.slide_layouts[6])
    slide.shapes.add_textbox(Inches(1), Inches(1), Inches(6), Inches(1)).text_frame.text = TEXT
    p.save(str(path))


def main() -> int:
    failed = []
    with tempfile.TemporaryDirectory() as tmp:
        for suffix, write in ((".pdf", pdf), (".docx", docx), (".pptx", pptx)):
            path = Path(tmp) / f"smoke{suffix}"
            try:
                write(path)
                text = read_text(path) or ""
            except Exception as e:  # noqa: BLE001 - every format is tried, each failure named
                failed.append(f"{suffix}: {type(e).__name__}: {e}")
                continue
            if TEXT not in text:
                failed.append(f"{suffix}: read {text[:80]!r}, not the text written")
    for line in failed:
        print(f"image smoke: {line}", file=sys.stderr)
    if not failed:
        print("image smoke: PDF, Word and PowerPoint read")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
