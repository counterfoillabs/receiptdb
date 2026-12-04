"""What a Word, PowerPoint or PDF file costs to read at the connectors' parse bounds (roadmap M4-53, review DV).
Usage:
    python -m bench.parse_bounds [--case NAME ...] [--repeat N] [--out bench/results-parse-bounds.json]
    python -m bench.parse_bounds --against main [--case NAME ...] [--repeat 5] [--line 0.05]
Needs ReceiptDB Enterprise and the readers installed (`make install-ee`, the `pdf` and `office` extras); no database.

`--against REF` judges an item's "within 5%" line (roadmap M5-27): REF's tree in a temporary git worktree and this
tree run each case alternately, `--repeat` times a side (5 by default there), compared on the median for time and the
most for memory, past both the line and a floor (`bench/compare.py`); a case past the line either way is run again
before it counts. It exits 1 when a case is over or couldn't be compared. The comparison, naming both commits, goes to
`--compare-out`; the published figures come from a plain run (`--out` under `--against` only when given). Cost: ten
reads a case, twenty for one run again, at up to a minute a read for the dearest cases (`pdf_tj`, `pdf_inline`): the
whole bench is an hour or more, so name the cases an item's change can reach with `--case`.

Each case builds a file in memory and reads it through `extract.read` at the default `Bounds` in a fresh process,
`--repeat` times (3 by default), reporting the outcome (its text's length, or the bound that refused it), and the most
of the reads' times and of the process's peak RSS growth: the peak varies by run (`pdf_strings` from +217 to +377 MB,
review DV-20), so a figure is the most of several. The hostile cases are the shapes that cost the most per bound
(review DV, and the fixes' measurements); each is sized past its bound, or as close to it as the shape allows, so the
figure is what the bound lets a file cost. The benign ones are the large ordinary files the bounds must keep reading. `docs/enterprise/connectors/reference.md` ("Parse bounds") and `change-feeds.md` ("Sizing") quote the
worst of each:
    docx_tags      Word: 166,000 one-letter paragraphs, just under the tag bound                        reads
    pptx_shapes    PowerPoint: one slide of 57,000 text shapes, just under the tag bound                reads
    docx_report    Word: a 300-page report of 2,400 paragraphs and 300 tables of 30 x 6                 reads
    pdf_tj_arrays  PDF: pages of 1 MiB of `TJ` arrays of 1,000 strings and kerns (the dearest tokens)   tokens
    pdf_tj         PDF: pages of 1 MiB of `(a) Tj`                                                      tokens
    pdf_numbers    PDF: pages of 1 MiB of numeric operands                                              tokens
    pdf_strings    PDF: pages of one 1 MiB string                                                       text
    pdf_comments   PDF: pages of a 1 MiB comment                                                        content
    pdf_cmap       PDF: 2,000 pages whose font has a 1.3 MB `/ToUnicode` CMap, parsed at each page      content
    pdf_cmap_expansion PDF: 200 pages of one 1 MiB string whose font's CMap takes each byte to 256
                   characters (review EF-2: built before it was counted), charged before pypdf expands it   text
    pdf_cmap_at_text PDF: one page of a 62,000-byte string through that CMap, 15.9 million characters,
                   just under the text bound                                                         reads
    pdf_glyph_name PDF: 200 pages of one 1 MiB string whose font's `/Differences` names each byte a
                   1,000-character glyph, a two-byte CMap taking each of its characters to 256 (EF-2's
                   cheaper encoding: 256,000 a byte)                                                text
    pdf_form_cmap  PDF: 20 pages each drawing a form 5,000 times, its font's CMap 1.3 MB                content
    pdf_font_names PDF: 1,300 pages under one resources dictionary naming one font 1,999 times          tokens
    pdf_nested_forms PDF: 300 pages drawing a chain of 20 forms, each naming one font 99 times          reads
    pdf_differences PDF: 10 pages naming 1,999 times a font of 99,000 `/Differences` elements         tokens
    pdf_dictionaries PDF: 1,000 pages each with its own dictionary naming one font 1,999 times (24 MB)  reads
    pdf_packed_dictionaries PDF: 1,048 such pages packed in one object stream, just under the object streams'
                   bound (0.2 MB, M4-59)                                                            reads
    pdf_packed_unnamed PDF: a page in an object stream beside 1,040 such dictionaries the tree never names,
                   just under the object streams' bound (0.2 MB, review EB-1)                       reads
    pdf_form_draws PDF: 150 pages each drawing an empty form 5,000 times (pypdf's cap a page)          tokens
    pdf_nested_tj  PDF: pages of 1 MiB of `[[...1,000 strings and kerns...]] TJ`                      tokens
    pdf_inline     PDF: pages of 1 MiB of one-pixel inline images                                     content
    pdf_ocr        PDF: 600 pages of 1,500 word-by-word positioned words (3,000 operators a page)       reads
    pdf_plain      PDF: 10,000 pages of eight short lines                                               reads
    pdf_long_document PDF: NIST SP 800-53A r5, 733 pages, 15.1 million tokens (fetched once into
                   bench/.cache/, its SHA-256 pinned; skipped with a line when it can't be; review EB-3)   reads
Writes bench/results-parse-bounds.json.
"""

import argparse
import contextlib
import hashlib
import io
import json
import os
import resource
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request
import zipfile
import zlib

MB = 1024 * 1024
W = "http://schemas.openxmlformats.org/wordprocessingml/2006/main"


def rss_mb() -> float:
    kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return kb / MB if sys.platform == "darwin" else kb / 1024  # macOS reports bytes, Linux KiB


# --- Office ------------------------------------------------------------------------------------------------------------

def docx(document: bytes) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("[Content_Types].xml", '<?xml version="1.0"?><Types xmlns="http://schemas.openxmlformats.org/'
                   'package/2006/content-types"><Default Extension="xml" ContentType="application/xml"/><Override '
                   'PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.'
                   'wordprocessingml.document.main+xml"/></Types>')
        z.writestr("_rels/.rels", '<?xml version="1.0"?><Relationships xmlns="http://schemas.openxmlformats.org/'
                   'package/2006/relationships"><Relationship Id="rId1" Type="http://schemas.openxmlformats.org/'
                   'officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/></Relationships>')
        z.writestr("word/document.xml", f'<?xml version="1.0"?><w:document xmlns:w="{W}"><w:body>'.encode()
                   + document + b"</w:body></w:document>")
    return buf.getvalue()


def docx_tags():
    return docx(b"<w:p><w:r><w:t>x</w:t></w:r></w:p>" * 166_000), ".docx"


def pptx_shapes():
    import pptx
    deck = pptx.Presentation()
    deck.slides.add_slide(deck.slide_layouts[6])
    src = io.BytesIO()
    deck.save(src)
    shape = (b'<p:sp><p:nvSpPr><p:cNvPr id="%d" name="s"/><p:cNvSpPr/><p:nvPr/></p:nvSpPr><p:spPr/>'
             b'<p:txBody><a:bodyPr/><a:p><a:r><a:t>x</a:t></a:r></a:p></p:txBody></p:sp>')
    shapes = b"".join(shape % i for i in range(2, 57_002))
    zin, out = zipfile.ZipFile(io.BytesIO(src.getvalue())), io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for info in zin.infolist():
            data = zin.read(info)
            if info.filename == "ppt/slides/slide1.xml":
                data = data.replace(b"</p:spTree>", shapes + b"</p:spTree>")
            z.writestr(info.filename, data)
    return out.getvalue(), ".pptx"


def docx_report():
    import docx as d
    doc = d.Document()
    for page in range(300):
        doc.add_heading(f"Section {page}", 1)
        for _ in range(8):
            doc.add_paragraph("The quarterly plan is confidential. " * 12)
        for row in doc.add_table(rows=30, cols=6).rows:
            for c in row.cells:
                c.text = "12,345"
    out = io.BytesIO()
    doc.save(out)
    return out.getvalue(), ".docx"


# --- PDF ---------------------------------------------------------------------------------------------------------------

def stream(entries: bytes, data: bytes) -> bytes:
    data = zlib.compress(data, 9)
    return b"<< /Length %d /Filter /FlateDecode %s >>\nstream\n" % (len(data), entries) + data + b"\nendstream"


def pdf(pages: list[bytes], to_unicode: bytes | None = None, form: bytes | None = None, names: int = 1) -> bytes:
    """Objects: 1 the catalog, 2 the page tree, 3 Helvetica (as /F1, and /F2 to /F`names`), 4 the form /X0, 5 the
    CMap, 6 the resources, then a page and its content for each page. Pages sharing a content share its stream."""
    font = b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica" + (b" /ToUnicode 5 0 R" if to_unicode else b"") + b" >>"
    objects = [b"<< /Type /Catalog /Pages 2 0 R >>", None, font,
               stream(b"/Type /XObject /Subtype /Form /BBox [0 0 10 10] /Resources << /Font << /F1 3 0 R >> >>",
                      form or b""),
               stream(b"", to_unicode or b""),
               b"<< /Font << " + b"".join(b"/F%d 3 0 R " % i for i in range(1, names + 1)) + b">> /XObject << /X0 4 0 R >> >>"]
    streams: dict[bytes, int] = {}
    kids = []
    for content in pages:
        if content not in streams:
            objects.append(stream(b"", content))
            streams[content] = len(objects)
        objects.append(b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources 6 0 R /Contents %d 0 R >>"
                       % streams[content])
        kids.append(b"%d 0 R" % len(objects))
    objects[1] = b"<< /Type /Pages /Count %d /Kids [%s] >>" % (len(pages), b" ".join(kids))
    return written(objects)


def written(objects: list[bytes]) -> bytes:
    out, offsets = bytearray(b"%PDF-1.7\n"), []
    for i, obj in enumerate(objects, 1):
        offsets.append(len(out))
        out += b"%d 0 obj\n" % i + obj + b"\nendobj\n"
    xref = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objects) + 1) + b"".join(b"%010d 00000 n \n" % o for o in offsets)
    out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (len(objects) + 1, xref)
    return bytes(out)


PAGE = MB - 2000  # a page's content just under the page bound


def filled(op: bytes, head: bytes = b"BT /F1 12 Tf ", tail: bytes = b"ET") -> bytes:
    return head + op * (PAGE // len(op)) + tail


def cmap(entries: int = 99_000) -> bytes:
    """A `/ToUnicode` CMap of `entries` mappings, under pypdf's own 100,000."""
    out = (b"/CIDInit /ProcSet findresource begin begincmap /CMapName /X def 1 begincodespacerange <0000> <ffff> "
           b"endcodespacerange\n")
    for k in range(0, entries, 100):
        out += b"100 beginbfchar\n" + b"".join(b"<%04x> <0041>\n" % (i % 65536) for i in range(k, k + 100)) + b"endbfchar\n"
    return out + b"endcmap CMapName currentdict /CMap defineresource pop end end"


def expanding(code: int = 2, dst: bytes = b"0041" * 256, codes=range(256)) -> bytes:
    """A `/ToUnicode` CMap taking each of `codes` (`code` bytes) to `dst` (hex: 256 characters, pypdf's longest)."""
    out = (b"/CIDInit /ProcSet findresource begin begincmap /CMapName /X def 1 begincodespacerange <%s> <%s> "
           b"endcodespacerange\n" % (b"00" * code, b"ff" * code))
    codes = list(codes)
    for k in range(0, len(codes), 100):
        out += b"%d beginbfchar\n" % len(codes[k:k + 100]) + b"".join(
            b"<%0*x> <%s>\n" % (2 * code, c, dst) for c in codes[k:k + 100]) + b"endbfchar\n"
    return out + b"endcmap CMapName currentdict /CMap defineresource pop end end"


def glyph_name(pages: int) -> bytes:
    """Pages of one 1 MiB string of `A`, a font whose `/Differences` names `A` a 1,000-character glyph pypdf doesn't
    know (so shows as the name), its `/ToUnicode` taking `/` and `x` (two-byte codes) each to 256 characters."""
    cmap = expanding(2, codes=[0x2F, 0x78])
    font = (b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding << /Differences [65 /" + b"x" * 999
            + b"] >> /ToUnicode 4 0 R >>")
    return pages_of([b"<< /Font << /F1 3 0 R >> >>"] * pages, b"BT /F1 12 Tf (" + b"A" * PAGE + b") Tj ET",
                    [stream(b"", cmap)], font=font)


LINE = b"BT /F1 12 Tf 72 700 Td (merger plan) Tj ET\n"
HELVETICA = b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"


def names(n: int, ref: int = 3) -> bytes:
    return b"/Font << " + b"".join(b"/F%d %d 0 R " % (i, ref) for i in range(1, n + 1)) + b">>"


def pages_of(resources: list[bytes], content: bytes, extra: list[bytes], packed: bool = False,
             font: bytes = HELVETICA) -> bytes:
    """Objects: 1 the catalog, 2 the page tree, 3 Helvetica, `extra` from 4, the content, then a page for each of
    `resources` (each page's own dictionary, written in it), `font` 3 (Helvetica by default); `packed`, every object but a stream and the catalog in one
    object stream."""
    objects = [b"<< /Type /Catalog /Pages 2 0 R >>", None, font, *extra, stream(b"", content)]
    at, kids = len(objects), []
    for r in resources:
        objects.append(b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources %s /Contents %d 0 R >>" % (r, at))
        kids.append(b"%d 0 R" % len(objects))
    objects[1] = b"<< /Type /Pages /Count %d /Kids [%s] >>" % (len(kids), b" ".join(kids))
    return packed_in_stream(objects) if packed else written(objects)


def packed_in_stream(objects: list[bytes], objstm=stream) -> bytes:
    """`objects` written with every one but a stream and the catalog in one object stream, after them (written by
    `objstm`, Flate by default), and a cross-reference stream (PDF 1.5): pypdf parses the whole object stream when it
    reads any object in it (M4-59)."""
    inside = [i for i, obj in enumerate(objects, 1) if i > 1 and b"\nstream\n" not in obj]
    head, body = [], bytearray()
    for i in inside:
        head.append(b"%d %d" % (i, len(body)))
        body += objects[i - 1] + b"\n"
    first = b" ".join(head) + b"\n"
    out, offsets, at = bytearray(b"%PDF-1.7\n"), {}, len(objects) + 1
    for i, obj in enumerate(objects, 1):
        if i not in inside:
            offsets[i] = len(out)
            out += b"%d 0 obj\n" % i + obj + b"\nendobj\n"
    offsets[at] = len(out)
    out += b"%d 0 obj\n" % at + objstm(b"/Type /ObjStm /N %d /First %d" % (len(inside), len(first)), first + body) + b"\nendobj\n"
    index = {i: k for k, i in enumerate(inside)}
    rows = [b"\x00" * 5 + b"\xff\xff"] + [b"\x02" + at.to_bytes(4, "big") + index[i].to_bytes(2, "big") if i in index
                                         else b"\x01" + offsets[i].to_bytes(4, "big") + b"\x00\x00" for i in range(1, at + 1)]
    rows.append(b"\x01" + len(out).to_bytes(4, "big") + b"\x00\x00")
    xref = b"".join(rows)
    return bytes(out + b"%d 0 obj\n<< /Type /XRef /Size %d /W [1 4 2] /Root 1 0 R /Length %d >>\nstream\n" % (at + 1, at + 2, len(xref))
                 + xref + b"\nendstream\nendobj\nstartxref\n%d\n%%%%EOF\n" % len(out))


LONG_DOCUMENT = "https://nvlpubs.nist.gov/nistpubs/SpecialPublications/NIST.SP.800-53Ar5.pdf"  # a US government work
LONG_DOCUMENT_SHA256 = "75665570048b969ad465a4f4f1db425ce505c374951c2c64e462949c6b21be47"  # 7,469,808 bytes, 2026-10-22
CACHE = os.path.join(os.path.dirname(__file__), ".cache")


class Unfetched(Exception):
    """A real document the bench reads couldn't be fetched, or isn't the one pinned."""


def fetched(url: str, sha256: str) -> bytes:
    """A real document, fetched once into `bench/.cache/` (7 MiB: too large for the repo) and checked by its hash."""
    path = os.path.join(CACHE, url.rsplit("/", 1)[1])
    if not os.path.exists(path):
        try:
            ask = urllib.request.Request(url, headers={"User-Agent": "receiptdb-bench"})  # NIST refuses Python's own
            with urllib.request.urlopen(ask, timeout=60) as r:
                data = r.read()
        except OSError as e:
            raise Unfetched(f"{url}: {e}") from e
        os.makedirs(CACHE, exist_ok=True)
        with open(path, "wb") as f:
            f.write(data)
    with open(path, "rb") as f:
        data = f.read()
    if hashlib.sha256(data).hexdigest() != sha256:
        raise Unfetched(f"{path} isn't the document pinned (its SHA-256 differs)")
    return data


def chain(depth: int, each: int, pages: int) -> bytes:
    """Pages drawing a chain of `depth` forms, each naming Helvetica `each` times and drawing the next (DV-18)."""
    forms = [stream(b"/Type /XObject /Subtype /Form /BBox [0 0 1 1] /Resources << %s%s >>"
                    % (names(each), b" /XObject << /X0 %d 0 R >>" % (5 + i) if i + 1 < depth else b""),
                    LINE + (b"/X0 Do" if i + 1 < depth else b"")) for i in range(depth)]
    return pages_of([b"<< /Font << /F1 3 0 R >> /XObject << /X0 4 0 R >> >>"] * pages, b"/X0 Do", forms)


def differences(pages: int) -> bytes:
    """Pages naming, 1,999 times, a font whose `/Differences` array has 99,000 elements (DV-19)."""
    font = b"<< /Type /Font /Subtype /Type1 /BaseFont /X /Encoding << /Differences [0" + b" /a" * 98_999 + b"] >> >>"
    return pages_of([b"<< %s >>" % names(1_999, ref=4)] * pages, LINE, [font])
CASES = {
    "docx_tags": docx_tags,
    "pptx_shapes": pptx_shapes,
    "docx_report": docx_report,
    "pdf_tj_arrays": lambda: (pdf([filled(b"[" + b"(a)1" * 1000 + b"] TJ\n")] * 200), ".pdf"),
    "pdf_tj": lambda: (pdf([filled(b"(a) Tj ")] * 200), ".pdf"),
    "pdf_numbers": lambda: (pdf([filled(b"1 ", tail=b" Td (x) Tj ET")] * 200), ".pdf"),
    "pdf_strings": lambda: (pdf([b"BT /F1 12 Tf 72 700 Td (" + b"A" * PAGE + b") Tj ET"] * 200), ".pdf"),
    "pdf_comments": lambda: (pdf([b"BT /F1 12 Tf 72 700 Td (x) Tj %" + b" " * PAGE + b"\nET"] * 200), ".pdf"),
    "pdf_cmap": lambda: (pdf([LINE] * 2_000, to_unicode=cmap()), ".pdf"),
    "pdf_cmap_expansion": lambda: (pdf([b"BT /F1 12 Tf (" + b"A" * PAGE + b") Tj ET"] * 200,
                                       to_unicode=expanding(1)), ".pdf"),
    "pdf_cmap_at_text": lambda: (pdf([b"BT /F1 12 Tf (" + b"A" * 62_000 + b") Tj ET"], to_unicode=expanding(1)), ".pdf"),
    "pdf_glyph_name": lambda: (glyph_name(200), ".pdf"),
    "pdf_form_cmap": lambda: (pdf([b"/X0 Do " * 5_000] * 20, to_unicode=cmap(), form=b"q Q"), ".pdf"),
    "pdf_font_names": lambda: (pdf([LINE] * 1_300, names=1_999), ".pdf"),
    "pdf_form_draws": lambda: (pdf([b"/X0 Do " * 5_000] * 150, form=b"q Q"), ".pdf"),
    "pdf_nested_tj": lambda: (pdf([filled(b"[[" + b"(a)1" * 1000 + b"]] TJ\n")] * 200), ".pdf"),
    "pdf_nested_forms": lambda: (chain(20, 99, 300), ".pdf"),
    "pdf_differences": lambda: (differences(10), ".pdf"),
    "pdf_dictionaries": lambda: (pages_of([b"<< %s >>" % names(1_999)] * 1_000, LINE, []), ".pdf"),
    "pdf_packed_dictionaries": lambda: (pages_of([b"<< %s >>" % names(1_999)] * 1_048, LINE, [], packed=True), ".pdf"),
    "pdf_packed_unnamed": lambda: (pages_of([b"<< /Font << /F1 3 0 R >> >>"], LINE,
                                            [b"<< /Type /Junk /Resources << %s >> >>" % names(1_999)] * 1_040,
                                            packed=True), ".pdf"),
    "pdf_inline": lambda: (pdf([filled(b"BI /W 1 /H 1 /CS /G /BPC 8 ID x EI\n", head=b"q ", tail=b" Q")] * 200), ".pdf"),
    "pdf_ocr": lambda: (pdf([b"BT /F1 10 Tf " + b"".join(b"%d %d Td (word) Tj " % (i % 50, i % 70)
                                                           for i in range(1_500)) + b"ET"] * 600), ".pdf"),
    "pdf_plain": lambda: (pdf([LINE * 8] * 10_000), ".pdf"),
    "pdf_long_document": lambda: (fetched(LONG_DOCUMENT, LONG_DOCUMENT_SHA256), ".pdf"),
}


def one(name: str) -> dict:
    import receiptdb_ee
    from receiptdb_ee.connectors.base import Unreadable
    from receiptdb_ee.connectors.extract import read
    # the tree whose readers this read ran: `<tree>/ee/receiptdb_ee`, so a figure says what it measured (FG-7)
    code = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(receiptdb_ee.__file__))))
    try:
        content, suffix = CASES[name]()
    except Unfetched as e:
        return {"case": name, "outcome": f"skipped: {e}", "code": code}
    before, t = rss_mb(), time.monotonic()
    try:
        outcome = f"read: {len(read(content, suffix) or ''):,} characters"
    except Unreadable as e:
        outcome = f"refused: {e}"
    return {"case": name, "file_mb": round(len(content) / MB, 2), "outcome": outcome,
            "seconds": round(time.monotonic() - t, 2), "rss_grew_mb": round(rss_mb() - before), "code": code}


ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _tree_env(tree: str) -> dict:
    """The environment a child of `tree` runs in: its `receiptdb` and `ee/` first on the path, ahead of whatever the
    environment has installed (an editable install points at another checkout), the inherited path kept after."""
    path = os.pathsep.join(p for p in (tree, os.path.join(tree, "ee"), os.environ.get("PYTHONPATH", "")) if p)
    return {**os.environ, "PYTHONWARNINGS": "ignore", "PYTHONPATH": path}


_starting = False  # a child is being started: a stop now waits until it has a handle, so it can be killed
_held: list[int] = []  # the stop that came while one was starting


def _stop(signum, _frame):
    """A stop's handler while REF's worktree exists (`worktree_of`): unwind, through the `finally` that removes it."""
    if _starting:
        _held.append(signum)
        return
    raise SystemExit(128 + signum)


def _run(args, check=False, capture_output=False, **kw) -> subprocess.CompletedProcess:
    """`subprocess.run`, but a stop that lands while the child is starting doesn't leave it running. `subprocess.run`
    kills its child on an exception only once `Popen` has returned; one raised inside `Popen` (between the fork and the
    child's exec, a few ms of every start, longer on a busy machine) leaves the child running with no handle to kill
    it by: a read still going after the run was stopped, or a `git worktree add` still writing the tree being
    removed. So the stop is held across the start, and raised once there's a child to kill."""
    global _starting
    if capture_output:
        kw |= {"stdout": subprocess.PIPE, "stderr": subprocess.PIPE}
    _starting = True
    try:
        p = subprocess.Popen(args, **kw)
    except BaseException:
        _starting = False
        raise
    with p:
        try:  # still held until here: a stop between `Popen` returning and this `try` would skip the kill below
            _starting = False
            if _held:
                raise SystemExit(128 + _held[0])
            out, err = p.communicate()
        except BaseException:
            p.kill()
            raise
    r = subprocess.CompletedProcess(args, p.returncode, out, err)
    if check:
        r.check_returncode()
    return r


def run_in(tree: str, name: str) -> dict:
    """One read of a case in a fresh process of `tree`'s own code."""
    r = _run([sys.executable, "-m", "bench.parse_bounds", "--one", name], capture_output=True, text=True,
                       cwd=tree, env=_tree_env(tree))
    if r.returncode == 0 and r.stdout.strip():
        return json.loads(r.stdout.strip().splitlines()[-1])
    return {"case": name, "error": r.stderr.strip()[-300:] or f"exit {r.returncode}"}


def cases_in(tree: str) -> list[str] | None:
    """The cases `tree`'s bench has, or None when the tree has no bench to ask (one from before `bench/parse_bounds.py`,
    `772a1b4`), or a broken one."""
    r = _run([sys.executable, "-c", "import json, bench.parse_bounds as b; print(json.dumps(sorted(b.CASES)))"],
                       capture_output=True, text=True, cwd=tree, env=_tree_env(tree))
    return json.loads(r.stdout) if r.returncode == 0 else None


def head_of() -> dict:
    """What the head side measured: this tree's commit and whether its tracked files differ from it (FG-2)."""
    commit = subprocess.run(["git", "rev-parse", "HEAD"], capture_output=True, text=True, cwd=ROOT).stdout.strip()
    dirty = bool(subprocess.run(["git", "status", "--porcelain", "--untracked-files=no"], capture_output=True,
                                text=True, cwd=ROOT).stdout.strip())
    return {"commit": commit, "dirty": dirty}


@contextlib.contextmanager
def worktree_of(ref: str):
    """REF's tree in a temporary git worktree, removed however the run ends: an error, Ctrl-C (a SIGINT, even in a run
    started with SIGINT ignored), or a SIGTERM or SIGHUP (a `kill`, a cancelled job), which Python would otherwise die of
    without running the removal. A second signal during the removal is ignored, so it can't leave the worktree. Its `bench/.cache` is
    this tree's, so the real document is fetched once and read on both sides (FG-9)."""
    sha = subprocess.run(["git", "rev-parse", "--verify", "--quiet", f"{ref}^{{commit}}"], capture_output=True,
                         text=True, cwd=ROOT).stdout.strip()
    if not sha:
        raise SystemExit(f"parse_bounds: --against {ref!r} names no commit here")
    path = tempfile.mkdtemp(prefix="parse-bounds-base.")
    # SIGINT too: Python's own Ctrl-C handler isn't installed in a process that starts with SIGINT ignored (anything
    # started in the background by a non-interactive shell, `nohup`), so it would ignore a SIGINT and keep the worktree.
    previous = {s: signal.signal(s, _stop) for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
    try:
        _run(["git", "worktree", "add", "--detach", "--quiet", path, sha], check=True, cwd=ROOT)
        os.makedirs(CACHE, exist_ok=True)
        if os.path.isdir(os.path.join(path, "bench")) and not os.path.exists(os.path.join(path, "bench", ".cache")):
            os.symlink(CACHE, os.path.join(path, "bench", ".cache"))
        yield path, sha
    finally:
        for s in previous:  # a second Ctrl-C mid-removal would interrupt `git worktree remove` and keep the tree
            signal.signal(s, signal.SIG_IGN)
        # `--force` twice: a stop during `git worktree add` kills it with the tree still locked ("initializing"), which
        # one `--force` refuses to remove and `prune` keeps; the lock is ours, from the add this run started
        subprocess.run(["git", "worktree", "remove", "--force", "--force", path], cwd=ROOT, capture_output=True)
        # an add stopped before it wrote `path/.git` fails that removal and keeps its lock, which `prune` respects:
        # unlock it (ours, as above) and prune it once the directory is gone. The rmtree takes an empty `mkdtemp` too
        subprocess.run(["git", "worktree", "unlock", path], cwd=ROOT, capture_output=True)
        shutil.rmtree(path, ignore_errors=True)
        subprocess.run(["git", "worktree", "prune"], cwd=ROOT, capture_output=True)
        _held.clear()
        for s, h in previous.items():
            signal.signal(s, h)


def every_case(head: list[str], base: list[str]) -> list[str]:
    """The cases to compare when none is named: either side's, so one the branch dropped is reported as gone."""
    return sorted(set(head) | set(base))


def most_of(name: str, runs: list[dict]) -> dict:
    """A case's published row: the most of its reads' time and memory, or the read that failed or was skipped."""
    timed = [r for r in runs if "seconds" in r]
    if len(timed) < len(runs):
        return next(r for r in runs if "seconds" not in r)
    row = {**runs[0], "seconds": max(r["seconds"] for r in runs), "rss_grew_mb": max(r["rss_grew_mb"] for r in runs),
           "runs": [[r["seconds"], r["rss_grew_mb"]] for r in runs], "reads": len(runs)}
    if len({r.get("outcome") for r in runs}) > 1:
        row["outcomes"] = sorted({r.get("outcome") for r in runs})
    return row


def against(a) -> int:
    """The comparison (`--against`): both sides interleaved, judged, a case past the line either way run again.
    Returns the exit status: 1 when a case is over the line or couldn't be compared (FG-4)."""
    from bench import compare
    head = head_of()
    with worktree_of(a.against) as (base, sha):
        have = cases_in(base)
        if have is None:
            raise SystemExit(f"parse_bounds: {a.against} ({sha[:12]}) has no bench/parse_bounds.py that lists its "
                             "cases: nothing to compare against")
        # every case either side has, so one the branch dropped is said ("gone"), not silently absent (FG-3)
        names = a.case or every_case(list(CASES), have)

        def run_base(name):
            return run_in(base, name) if name in have else {"case": name, "missing": True}

        def run_head(name):
            return run_in(ROOT, name) if name in CASES else {"case": name, "missing": True}
        rows = compare.interleave(names, a.repeat, run_base, run_head)
        report = compare.judge(rows, a.line)
        if report["again"]:  # past the line either way: run again, the same way, before it counts
            print(f"past the line, run again: {', '.join(report['again'])}", flush=True)
            rows = compare.merged(rows, compare.interleave(report["again"], a.repeat, run_base, run_head))
            report = {**compare.judge(rows, a.line), "run_again": report["again"]}
    report |= {"date": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "base": {"ref": a.against, "commit": sha},
               "head": head, "repeat": a.repeat}
    for name in names:
        print(compare.line_of(name, report["cases"][name]), flush=True)
    with open(a.compare_out, "w") as f:
        json.dump(report, f, indent=2)
    if a.out:  # only when asked: the public figures come from a plain run, the most of three (FG-6)
        with open(a.out, "w") as f:
            json.dump([{**most_of(n, rows[n]["head"]), "commit": head["commit"]} for n in names if n in CASES], f, indent=2)
    text, ok = compare.summary(report)
    print(f"{text} (head {head['commit'][:12]}{' with uncommitted changes' if head['dirty'] else ''}, "
          f"base {a.against} {sha[:12]})")
    return 0 if ok else 1


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--case", action="append", choices=sorted(CASES), help="run only these (default: all)")
    ap.add_argument("--repeat", type=int, help="reads of each case (default: 3, keeping the most; 5 a side with --against)")
    ap.add_argument("--out", help="the published figures (default: bench/results-parse-bounds.json; with --against, "
                                  "written only when given)")
    ap.add_argument("--against", metavar="REF", help="compare with REF's code, run alternately (M5-27)")
    ap.add_argument("--line", type=float, default=0.05, help="with --against: the line, a fraction (default: 0.05)")
    ap.add_argument("--compare-out", default="bench/results-parse-bounds-compare.json")
    ap.add_argument("--one", help=argparse.SUPPRESS)  # a case in this process: what each child runs
    a = ap.parse_args()
    if a.one:
        print(json.dumps(one(a.one)))
        return
    if a.against:
        a.repeat = a.repeat or 5
        sys.exit(against(a))
    a.repeat = a.repeat or 3
    a.out = a.out or "bench/results-parse-bounds.json"
    commit = head_of()["commit"]
    rows = []
    for name in a.case or CASES:
        row = {**most_of(name, [run_in(ROOT, name) for _ in range(a.repeat)]), "commit": commit}  # this tree's code (FG-7)
        rows.append(row)
        print(f"{name:14} {row.get('file_mb', ''):>6} MB  {row.get('seconds', ''):>6} s  +{row.get('rss_grew_mb', '')} MB  "
              f"{row.get('outcome', row.get('error'))}", flush=True)
    with open(a.out, "w") as f:
        json.dump(rows, f, indent=2)


if __name__ == "__main__":
    main()
