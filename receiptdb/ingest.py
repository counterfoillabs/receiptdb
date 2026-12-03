"""Ingest files from disk: `receipt ingest ./docs`, or `ingest_path(ledger, "./docs", embedder)`.

Each file becomes a source (URI ``file://<absolute path>``) with the labels you give, split into
paragraph chunks and embedded. Re-running is cheap and safe:

    unchanged file   → nothing happens
    changed file     → the new version is ingested and the old one superseded, with everything
                       derived from it (answers already given included; see the report)
    deleted file     → with ``prune=True``, retracted along with everything derived from it
    unreadable file  → skipped with the reason; never pruned for it (it is there: the next run reads it)
    unlistable dir   → what is under a directory that can't be listed is skipped, never pruned for it
    link out of it   → a symbolic link whose target is outside the directory is skipped, never read through; the
                       file is opened from the directory down, no link followed, so one swapped in after the
                       check isn't read through either (GB-26)
    hard link        → a file with more than one name isn't read: another of its names may be outside the
                       directory. Skipped with the reason, never pruned for it (``follow_hard_links``,
                       ``--follow-hard-links``, reads it). One file given by name is read whatever its links.

Text formats are read directly. PDFs need ``receiptdb[pdf]`` (the text layer only, no OCR); Word
(.docx) and PowerPoint (.pptx) need ``receiptdb[office]``.
"""

import errno
import io
import os
import stat
from dataclasses import dataclass, field
from pathlib import Path
from typing import BinaryIO
from urllib.parse import urlsplit
from urllib.request import url2pathname

from .chunking import paragraphs
from .embedders import Embedder
from .hashing import sha256_hex
from .ledger import SCREEN_HOLD, ErasedSourceError, Impact, Ledger, ReceiptError, RetractedSourceError, plural

TEXT_SUFFIXES = {".md", ".markdown", ".txt", ".rst", ".csv", ".json", ".html", ".htm", ".xml", ".yaml", ".yml"}
TRANSFORM = "ingest:paragraphs@1"
BATCH = 64  # files written in one transaction
OUTSIDE = "a symbolic link to a file outside the ingested directory: not read (ingest the file's own directory)"
SWAPPED = "it, or a directory above it, became a symbolic link (or stopped being a directory) after it was checked: not read"
HARD_LINKED = ("a hard link: {total} names for this file, so another may be outside the ingested directory: not read "
               "(--follow-hard-links reads it)")
SUPPORTED = TEXT_SUFFIXES | {".docx", ".pptx", ".pdf"}


@dataclass
class IngestReport:
    added: list[str] = field(default_factory=list)
    changed: list[str] = field(default_factory=list)
    unchanged: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    held: list[str] = field(default_factory=list)  # files this run screened and a scanner held: new, or held again (M3-33)
    released: list[str] = field(default_factory=list)  # held files a scanner couldn't screen before, screened and let in
    # files let in as declared with the personal-data detector's error kept (RECEIPTDB_PII_ON_ERROR=allow, M4-30)
    unanalysed: list[str] = field(default_factory=list)
    skipped: list[tuple[str, str]] = field(default_factory=list)  # (path, why)
    chunks: int = 0
    impacts: list[Impact] = field(default_factory=list)

    @property
    def answers_affected(self) -> int:
        return sum(i.by_kind.get("answer", 0) for i in self.impacts)

    def summary(self) -> str:
        parts = [f"{len(self.added)} added", f"{len(self.changed)} changed", f"{len(self.unchanged)} unchanged"]
        for name, items in (("held by a scanner", self.held), ("released after screening again", self.released),
                            ("let in unanalysed (the personal-data detector couldn't answer; receipt pii scan "
                             "analyses them)", self.unanalysed),
                            ("removed", self.removed), ("skipped", self.skipped)):
            if items:
                parts.append(f"{len(items)} {name}")
        line = ", ".join(parts) + f"; {plural(self.chunks, 'new chunk')}"
        n = self.answers_affected
        if n:
            line += (f"; {plural(n, 'earlier answer')} {'was' if n == 1 else 'were'} based on "
                     f"{'an old version' if n == 1 else 'old versions'} and {'is' if n == 1 else 'are'} now flagged")
        return line


def read_text(path: Path, stream: BinaryIO | None = None) -> str | None:
    """The file's text, or None if its type isn't supported (by `path`'s suffix). `stream`: the file already open
    (binary, at its start), read in place of opening `path` again."""
    suffix = path.suffix.lower()
    source = stream if stream is not None else str(path)
    if suffix in TEXT_SUFFIXES:
        if stream is None:
            return path.read_text(encoding="utf-8", errors="replace")
        # as `Path.read_text`: universal newlines, so a file's text (and its hash) is the same either way
        return io.TextIOWrapper(stream, encoding="utf-8", errors="replace").read()
    if suffix == ".docx":
        return _docx_text(source)
    if suffix == ".pptx":
        return _pptx_text(source)
    if suffix == ".pdf":
        try:
            from pypdf import PdfReader
        except ImportError:
            raise RuntimeError("PDF support needs pypdf: pip install 'receiptdb[pdf]'") from None
        return "\n\n".join((page.extract_text() or "") for page in PdfReader(source).pages)
    return None


def _docx_text(path) -> str:
    """Paragraphs and tables in reading order; each table row as "cell | cell"."""
    try:
        import docx
    except ImportError:
        raise RuntimeError("Word documents need python-docx: pip install 'receiptdb[office]'") from None
    from docx.table import Table, _Cell

    blocks = []
    for item in docx.Document(path).iter_inner_content():
        if isinstance(item, Table):
            # a cell once per `<w:tc>`: `row.cells` yields a cell once per column it spans and walks a merged cell's
            # rows up to its first, so a file's cost grew with what its attributes claim, not with its markup (DV-3)
            rows = [" | ".join(_Cell(tc, item).text.strip() for tc in row._tr.tc_lst) for row in item.rows]
            blocks.append("\n".join(r for r in rows if r.strip(" |")))
        elif item.text.strip():
            blocks.append(item.text.strip())
    return "\n\n".join(b for b in blocks if b)


def _pptx_text(path) -> str:
    """One block per slide: its title, text, tables and speaker notes."""
    try:
        from pptx import Presentation
    except ImportError:
        raise RuntimeError("PowerPoint files need python-pptx: pip install 'receiptdb[office]'") from None
    slides = []
    for n, slide in enumerate(Presentation(path).slides, 1):
        heading = slide.shapes.title  # found once a slide: python-pptx walks the slide's shapes for it (DV-2)
        title = heading.text.strip() if heading is not None and heading.has_text_frame else ""
        lines = [f"Slide {n}" + (f": {title}" if title else "")]
        for shape in slide.shapes:
            if heading is not None and shape._element is heading._element:
                continue
            if shape.has_text_frame and shape.text_frame.text.strip():
                lines.append(shape.text_frame.text.strip())
            if getattr(shape, "has_table", False) and shape.has_table:
                for row in shape.table.rows:
                    lines.append(" | ".join(c.text.strip() for c in row.cells))
        if slide.has_notes_slide and slide.notes_slide.notes_text_frame.text.strip():
            lines.append("Notes: " + slide.notes_slide.notes_text_frame.text.strip())
        slides.append("\n".join(lines))
    return "\n\n".join(slides)


def _real_inside(file: Path, root: Path) -> Path | None:
    """`file`'s real path, its links followed, if it is `root` (already resolved) or under it; None otherwise. A link
    that can't be resolved (a loop) is not."""
    try:
        real = file.resolve()
    except (OSError, RuntimeError):
        return None
    return real if real == root or root in real.parents else None


def _inside(file: Path, root: Path) -> bool:
    """Whether `file`, its links followed, is `root` (already resolved) or under it."""
    return _real_inside(file, root) is not None


NOFOLLOW = getattr(os, "O_NOFOLLOW", 0)
WALKS = bool(NOFOLLOW) and os.open in os.supports_dir_fd and hasattr(os, "O_DIRECTORY")


class _Refused(OSError):
    """A file `_open_inside` won't read: its `strerror` says why (the skip's reason)."""


class _Swapped(_Refused):
    """The file, or a directory between it and the root, became a symbolic link after the check (GB-26)."""


class _HardLinked(_Refused):
    """A file with more than one name: another may be outside the directory (GB-26's hard links)."""


def _links_ok(st: os.stat_result, any_links: bool) -> None:
    """Raises `_HardLinked` unless the open file has one name (or `any_links`). A hard link isn't a symbolic link: it
    is the file, so `_real_inside` can't tell that `notes.md` is also `~/.aws/credentials`. Linux's default
    `fs.protected_hardlinks=1` lets someone link only a file they own or may read and write; macOS has no such guard,
    so whoever may write in the directory could link any file on its filesystem whose path they can reach and have it
    read as the account that runs the ingest. `st_nlink` is the open file's, so there is no window: the name opened
    is inside the directory, and a second name, wherever and whenever it was made, is refused. Counting a file's
    names inside the directory during the walk, to read one whose every name is inside, was tried and withdrawn
    (Fable's read, 2026-12-01): one name moved from a directory the walk has listed to one it hasn't is counted
    twice, which made up for the name outside, and nothing a process can ask of a file's names is atomic."""
    if not any_links and st.st_nlink > 1:
        raise _HardLinked(errno.EMLINK, HARD_LINKED.format(total=st.st_nlink))


def _open_inside(file: Path, root: Path, any_links: bool = False) -> BinaryIO | None:
    """`file` opened for reading if its real path is under `root` (already resolved); None if it leaves it. The check
    and the read are one step (GB-26: a link swapped in between them was read through): the real path is opened from
    the root's directory down, one component at a time relative to the one before (`dir_fd`) and none of them
    followed if it is a link (`O_NOFOLLOW`), so what is opened is the checked path's file or nothing (`_Swapped`).
    Only a regular file is opened (`O_NONBLOCK`: a FIFO swapped in doesn't hang the run; cleared once the file is
    known to be regular, so its reads are as any other open's). Where the platform lacks `dir_fd` or `O_NOFOLLOW`
    (Windows), the real path is checked and then opened by name, links followed: the window is still there. A file
    with more than one name (a hard link) isn't read (`_links_ok`) unless `any_links`."""
    real = _real_inside(file, root)
    if real is None:
        return None
    if not WALKS:
        f = open(real, "rb")  # noqa: SIM115 - the caller closes it
        try:
            _links_ok(os.fstat(f.fileno()), any_links)
        except BaseException:
            f.close()
            raise
        return f
    base = root if real != root else root.parent
    *dirs, name = real.relative_to(base).parts
    try:
        # `base` is a real path's (resolved), so its last component is no link either unless it was swapped for one
        at = os.open(base, os.O_RDONLY | os.O_DIRECTORY | NOFOLLOW | getattr(os, "O_CLOEXEC", 0))
        try:
            for d in dirs:
                nxt = os.open(d, os.O_RDONLY | os.O_DIRECTORY | NOFOLLOW | getattr(os, "O_CLOEXEC", 0), dir_fd=at)
                os.close(at)
                at = nxt
            fd = os.open(name, os.O_RDONLY | NOFOLLOW | os.O_NONBLOCK | getattr(os, "O_CLOEXEC", 0), dir_fd=at)
        finally:
            os.close(at)
    except OSError as e:
        if e.errno in (errno.ELOOP, errno.ENOTDIR):  # a link where O_NOFOLLOW met it, or a directory no longer one
            raise _Swapped(e.errno, SWAPPED) from e
        raise
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode):
            raise _Swapped(errno.EINVAL, "it is no longer a regular file: not read")
        _links_ok(st, any_links)
        os.set_blocking(fd, True)
        return os.fdopen(fd, "rb")
    except BaseException:
        os.close(fd)
        raise


def _path(uri: str) -> str:
    """The path of a `file://` URI as `Path.as_uri` wrote it."""
    return url2pathname(urlsplit(uri).path)


def _unseeable(uri: str) -> str | None:
    """Why the file at `uri` can't be looked at (permission denied on a directory above it, an I/O error), or None:
    it is there, or it is gone. Only "gone" is prune's to retract."""
    try:
        os.lstat(_path(uri))
    except (FileNotFoundError, NotADirectoryError):
        return None
    except OSError as e:
        return f"{type(e).__name__}: {e.strerror or e}"
    return None


def _is_file(p: Path) -> bool:
    """Whether `p` is a file, its links followed. One that can't be looked at (its directory lists but may not be
    searched) is taken for one: it is there, and its read says why it is skipped, where `Path.is_file` raised and
    ended the run."""
    try:
        return p.is_file()
    except OSError:
        return True


def _files(root: Path, unlisted: dict[str, str] | None = None) -> list[Path]:
    """The directory's files, sorted; hidden ones, and what is under a hidden directory, passed over; a linked
    directory isn't walked. A directory that can't be listed is noted in `unlisted` with why (`rglob` passed over one
    without a word), so prune keeps what is under it whether or not its files can still be looked at by name (a
    directory that may be searched but not listed, GB-25).

    `os.walk` takes an entry it can't `stat` for a file: on a filesystem whose listing doesn't give each entry's type
    (`DT_UNKNOWN`: some network and FUSE ones), a directory listed by name but not to be looked at was walked past as a
    file, so what was ingested under it was pruned as gone. Each such name is looked at with `lstat`: one that can't be
    is noted as unlisted with why (and still taken for a file: its read says why it is skipped, and it is kept), and one
    that is a directory after all is noted as unlisted. A file that is there but can't be read is as before."""
    if root.is_file():
        return [root]
    out: list[Path] = []

    def note(e: OSError) -> None:
        if unlisted is not None:
            unlisted[str(Path(e.filename))] = f"{type(e).__name__}: {e.strerror or e}"

    for d, dirs, names in os.walk(root, onerror=note):
        dirs[:] = [n for n in dirs if not n.startswith(".")]
        for n in names:
            if n.startswith("."):
                continue
            p = Path(d) / n
            try:
                mode = os.lstat(p).st_mode
            except (FileNotFoundError, NotADirectoryError):
                continue  # removed since the walk listed it: gone
            except OSError as e:  # can't tell what it is: what is under it, if anything, isn't seen this run
                note(e)
                out.append(p)
                continue
            if stat.S_ISDIR(mode):  # a directory the walk couldn't look at when it listed it: not walked
                if unlisted is not None:
                    unlisted[str(p)] = "listed without its type and couldn't be looked at then, so not walked"
            elif stat.S_ISREG(mode) or (stat.S_ISLNK(mode) and _is_file(p)):
                out.append(p)
    return sorted(out)


def _there(ledger: Ledger, uris: list[str]) -> dict[str, list[dict]]:
    """The versions at these URIs, in one query: the active ones and the ones a scanner holds (a held version is the
    file's too: a new text supersedes it, and an unchanged re-run doesn't report it added again), each with its content
    hash, its labels, why it is held (`held_by`) and whether an earlier run finished it (`ingested`: it has chunks, and
    every one of them an embedding that is active, or held with the source)."""
    out: dict[str, list[dict]] = {}
    for r in ledger.conn.execute(
            f"""SELECT r.id, r.uri, r.content_hash, r.own_labels, {SCREEN_HOLD} AS held_by,
                       (SELECT count(*) > 0 AND count(*) FILTER (WHERE NOT EXISTS (
                                   SELECT 1 FROM edges ee JOIN records em ON em.id = ee.child
                                   WHERE ee.parent = c.id AND em.kind = 'embedding'
                                     AND em.status IN ('active', 'quarantined'))) = 0
                        FROM edges e JOIN records c ON c.id = e.child
                        WHERE e.parent = r.id AND c.kind = 'chunk' AND c.transform = %s) AS ingested
                FROM records r WHERE r.kind = 'source' AND r.uri = ANY(%s) AND r.status IN ('active', 'quarantined')""",
            (TRANSFORM, uris)):
        out.setdefault(r["uri"], []).append(r)
    return out


def check_embedder(labels: dict | None, embedder: Embedder, uri: str = "file:///") -> None:
    """Refuse, before anything is read or written, an embedder that `labels`' egress don't allow (GB-8): `receipt
    ingest ./privileged --egress local --embed-model openai:...` would otherwise send every chunk to the endpoint.
    The ledger refuses it record by record too (`Ledger.embed_many`); this says so before the run starts."""
    from .embedders import destination_of
    from .labels import may_send, source_labels
    from .ledger import EgressError
    destination = destination_of(embedder)
    if destination is not None and not may_send(source_labels(labels, uri).egress, destination):
        raise EgressError(f"the egress labels don't allow the embedder {embedder.model} (destination {destination!r}): "
                          "nothing was ingested; choose an embedder they allow, one in the process (the default "
                          "sentence-transformers model, hash) or an endpoint on this machine")


def ingest_path(ledger: Ledger, path: str | Path, embedder: Embedder, labels: dict | None = None, *,
                prune: bool = False, chunker=paragraphs, batch: int = BATCH,
                follow_hard_links: bool = False) -> IngestReport:
    """`follow_hard_links`: read a file with more than one name too (`_links_ok`); one file given by name is read
    whatever its links, as a directory given through a symbolic link is."""
    root = Path(path).expanduser().resolve()
    if not root.exists():
        raise FileNotFoundError(root)
    labels = labels or {}
    check_embedder(labels, embedder, root.as_uri())
    report = IngestReport()
    seen: set[str] = set()
    files: list[tuple[Path, str, str]] = []  # (file, URI, text): a batch's readable files
    unlisted: dict[str, str] = {}  # the directories the walk couldn't list, each with why
    any_links = follow_hard_links or root.is_file()
    for file in _files(root, unlisted):
        uri = file.as_uri()
        # A link that leaves the directory isn't the directory's content: `notes.md -> ~/.aws/credentials` in a shared
        # folder or a cloned repository would be read as this account and stored under the directory's labels (GB-26).
        # A link to a file inside it is read, under the link's own path. Not counted as seen: a version an earlier
        # release stored through such a link is pruned as gone. The check and the read are one step (`_open_inside`),
        # so a link swapped in after the check isn't read through. Its type first: an unsupported file is never opened.
        if file.suffix.lower() not in SUPPORTED:
            if not _inside(file, root):
                report.skipped.append((str(file), OUTSIDE))
            else:
                report.skipped.append((str(file), f"unsupported type {file.suffix or '(none)'}"))
            continue
        try:
            opened = _open_inside(file, root, any_links)
            if opened is None:
                report.skipped.append((str(file), OUTSIDE))
                continue
            with opened:
                text = read_text(file, opened)
        except Exception as e:  # noqa: BLE001 - a damaged file is skipped with its reason, never fatal
            # There, whatever its reader made of it: prune retracts what is gone from disk, and a file that wasn't
            # read this run (damaged, a parser's limit, the `pdf` or `office` extra missing) isn't gone (GB-25)
            seen.add(uri)
            report.skipped.append((str(file), e.strerror if isinstance(e, _Refused)
                                   else f"couldn't read it: {type(e).__name__}: {e}"
                                   if not isinstance(e, RuntimeError) else str(e)))
            continue
        if text is None:
            report.skipped.append((str(file), f"unsupported type {file.suffix or '(none)'}"))
            continue
        if not text.strip():
            report.skipped.append((str(file), "no text"))
            continue
        seen.add(uri)
        files.append((file, uri, text))
        if len(files) >= batch:
            _ingest_batch(ledger, files, embedder, labels, chunker, report)
            files = []
    if files:
        _ingest_batch(ledger, files, embedder, labels, chunker, report)
    if prune and root.is_dir():
        prefix = root.as_uri().rstrip("/") + "/"
        gone = [r["uri"] for r in ledger.conn.execute(
            # held versions too: the file is gone, whatever a scanner said of it
            "SELECT DISTINCT uri FROM records WHERE kind = 'source' AND status IN ('active', 'quarantined') "
            "AND starts_with(uri, %s)",
            (prefix,)) if r["uri"] not in seen]
        for uri in gone:
            # Gone, or only out of this run's sight? The walk passes over a directory it may not list without a word,
            # so everything under one was "gone" (GB-25): a path that can't be looked at is kept, and said
            if (why := _unseeable(uri)) is not None:
                report.skipped.append((_path(uri), f"couldn't look at it, so not pruned: {why}"))
                continue
            # There to look at by name, under a directory the walk couldn't list (one that may be searched but not
            # listed): not seen this run for that alone, so kept
            at = Path(_path(uri))
            # by each parent's own path: `unlisted` has a name for every one a directory wouldn't let it look at
            if (d := next((str(a) for a in at.parents if str(a) in unlisted), None)) is not None:
                report.skipped.append((str(at), f"couldn't list {d}, so not pruned: {unlisted[d]}"))
                continue
            impact = ledger.retract(uri, "deleted from disk")
            report.removed.append(uri)
            if impact.count:
                report.impacts.append(impact)
    return report


def _ingest_batch(ledger: Ledger, files: list[tuple[Path, str, str]], embedder: Embedder, labels: dict, chunker,
                  report: IngestReport) -> None:
    """A batch of files: the unchanged ones found in one query and left alone, the rest written in one transaction
    (`put_sources`), chunked in one and embedded in one model call, and the earlier versions of the changed ones
    superseded, one file at a time (each is a cascade over what was built on it)."""
    there = _there(ledger, [uri for _, uri, _ in files])
    writing = ledger._writing(labels, root=True)  # the labels as put_source will apply them
    fresh = []  # (file, URI, text)
    for file, uri, text in files:
        versions = there.get(uri, [])
        # Unchanged only if an earlier run finished this version, it is the file's only one, a scanner isn't waiting to
        # screen it again, and this run's labels change nothing (stricter ones relabel it, through put_sources). A run
        # that stopped part way (after writing the new version, before chunking, embedding or superseding the old one)
        # is finished now: chunks and embeddings are idempotent, and any other current version is superseded.
        if len(versions) == 1 and versions[0]["content_hash"] in ledger.hasher.forms(text) + [sha256_hex(text)] \
                and versions[0]["ingested"] and not (ledger.scanners and versions[0]["held_by"] == "error") \
                and not Ledger._tightens(versions[0]["own_labels"], writing, uri):
            report.unchanged.append(str(file))
        else:
            fresh.append((file, uri, text))
    if not fresh:
        return
    results = ledger.put_sources([{"text": text, "uri": uri, "labels": labels} for _, uri, text in fresh],
                                 revert=lambda it, n: f"revert-{n}")  # back to an earlier version's text: a new version
    written = []  # (file, URI, text, source)
    for (file, uri, text), src in zip(fresh, results):
        if isinstance(src, (RetractedSourceError, ErasedSourceError)):  # withdrawn on purpose: never silently re-added
            report.skipped.append((str(file), str(src)))
        elif isinstance(src, ReceiptError):
            raise src
        else:
            written.append((file, uri, text, src))
    if not written:
        return
    if ledger.scanners:  # screened this run (new, or waiting to be screened again): what came of it
        held = {r["id"] for r in ledger.conn.execute(
            "SELECT id FROM records WHERE id = ANY(%s) AND status = 'quarantined'", ([w[3] for w in written],))}
        unanalysed = ledger.unanalysed([w[3] for w in written])
        for file, uri, _, src in written:
            previous = {v["id"]: v["held_by"] for v in there.get(uri, [])}
            if src not in previous or previous[src] == "error":
                (report.held if src in held else report.released if src in previous else []).append(str(file))
                if src in unanalysed:
                    report.unanalysed.append(str(file))
    finished = {v["id"] for vs in there.values() for v in vs if v["ingested"]}
    others = {src: {v["id"] for v in there.get(uri, [])} - {src} for _, uri, _, src in written}
    todo = [w for w in written if others[w[3]] or w[3] not in finished]  # the rest: screened again, else as they were
    items = [{"kind": "chunk", "payload": c, "inputs": [src], "transform": TRANSFORM,
              "meta": {"file": str(file), "title": file.name}} for file, _, text, src in todo for c in chunker(text)]
    chunks = ledger.derive_many(items) if items else []
    ledger.embed_many(chunks, embedder)
    report.chunks += len(chunks)
    for file, uri, _, src in written:
        if not others[src] and src in finished:
            report.unchanged.append(str(file))
        elif others[src]:
            report.changed.append(str(file))
            impact = ledger.supersede(uri, src, reason="changed on disk")  # the URI names the file
            if impact.count:
                report.impacts.append(impact)
        else:
            report.added.append(str(file))
