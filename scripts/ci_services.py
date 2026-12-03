#!/usr/bin/env python3
"""CI's service images: a mirror on ghcr.io pinned by digest, and each python shard's own services (ci.yml).

    scripts/ci_services.py mirror                          # copy each listed image to the mirror (mirror-images.yml)
    scripts/ci_services.py prepare --shard K/N --leg IMAGE [--files PATH]  # the shard's services: their images
                                                           # pulled, `<group>=true` out, its test files listed in PATH
    scripts/ci_services.py image REPO                      # a tool's image (TOOLS) present locally: its reference out

`.github/service-images.txt` lists every third-party image the python legs run, `upstream@sha256:digest` a line: the one
place their versions are pinned. It also pins the tools the scripts run under Docker (TOOLS: gitleaks, for
scripts/scan-secrets.sh and scripts/export_checks.py), which `image` resolves the same way: the mirror's copy in CI,
the upstream's by the same digest elsewhere (a developer's laptop has no access to the private mirror). The mirror is `ghcr.io/<owner>/ci-mirror/<path>:<tag>` (the upstream's path without its
registry; an image pinned by digest alone is tagged `sha256-<hex>`), copied by digest, so its digest is the upstream's.
Docker Hub, docker.elastic.co and the other registries were slow or failing on CI's runners (a 20-minute Elasticsearch
pull on 2026-11-05 put two shards past their timeout; a refused collector pull on 2026-11-04).

`prepare` collects the shard's tests (the Test step's own selection, tests/shard.py), reads which RECEIPTDB_TEST_*
variables their files (and the test modules they import, and the conftests) name, and pulls the images of the groups
those need, in parallel, from the mirror, or from the upstream by the same digest when the mirror lacks one (a new line
not mirrored yet, or a fork). Each pulled image is tagged locally with its upstream name, so ci.yml's `docker run`
lines and the tests' own containers find it without a pull. A variable the job sets that no group claims is refused:
a new service is added here and in ci.yml together. A collection that fails starts every group (the Test step reports
the error). With `--files`, the shard's test files are written there, one a line (or a first line saying the
collection failed): the Test step compares its own shard's files with them and stops on a difference (tests/shard.py,
FY-3), since this collection, made before Postgres is up, could pick other files. Standard library only.
"""

import argparse
import ast
import os
import re
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LIST = ROOT / ".github/service-images.txt"
PREFIX = "RECEIPTDB_TEST_"
PULL_TIMEOUT = 900  # seconds a pull may take, per attempt; then the next attempt or source
TOOL_PULL_TIMEOUT = 120  # a tool's pull (`image`): a hung source gets no second try, a failed one gets two; four (two sources, two tries) must fit secrets.yml's job

# Each group: the images its containers run (ci.yml's steps start them, under `if: steps.services.outputs.<group>`),
# and the RECEIPTDB_TEST_ variables (by prefix) whose tests need it. `postgres` is every shard's (with the leg's image).
GROUPS: dict[str, tuple[list[str], tuple[str, ...]]] = {
    "postgres": (["edoburu/pgbouncer:v1.24.1-p1"], ("PGBOUNCER_",)),
    "vault": (["hashicorp/vault:2.1.1"], ("VAULT_",)),
    "collector": (["otel/opentelemetry-collector-contrib:0.161.0"], ("COLLECTOR_", "HEC_", "OTLP_", "SYSLOG_")),
    "phoenix": (["arizephoenix/phoenix:version-20.19.0"], ("PHOENIX_",)),
    "marquez": (["postgres:17-alpine", "marquezproject/marquez:0.50.0"], ("MARQUEZ_",)),
    "authz": (["authzed/spicedb:v1.56.2", "openfga/openfga:v1.21.0"], ("SPICEDB_", "OPENFGA_")),
    "objects": (["cgr.dev/chainguard/minio:sha256-59667194421209c2c1eacbe761e24787e047985c5dfa96b15da9b59fe9b55cd0",
                 "softwaremill/elasticmq-native:1.6.14", "fsouza/fake-gcs-server:1.52.3",
                 "mcr.microsoft.com/azure-storage/azurite:3.35.0"], ("MINIO_", "SQS_", "GCS_", "AZURITE_")),
    "importers": (["qdrant/qdrant:v1.19.1", "cr.weaviate.io/semitechnologies/weaviate:1.39.8",
                   "ghcr.io/pinecone-io/pinecone-index:v1.0.0.rc0", "docker.elastic.co/elasticsearch/elasticsearch:9.5.5",
                   "opensearchproject/opensearch:3.9.0", "chromadb/chroma:1.5.9"],
                  ("QDRANT_", "WEAVIATE_", "PINECONE_", "ELASTICSEARCH_", "OPENSEARCH_", "CHROMA_")),
}
NOT_SERVICES = ("STRICT_SKIPS", "SHARD")  # variables the job sets that start nothing
# The images the scripts run themselves, not services: `image REPO` gives each one's digest-pinned reference, present locally.
# gitleaks (M5-04 piece 3): scripts/scan-secrets.sh (secrets.yml) and scripts/export_checks.py (the exports, the tests).
GITLEAKS = "zricethezav/gitleaks"
TOOLS = [f"{GITLEAKS}:v8.30.1"]
ENTRY = re.compile(r"(?P<ref>[a-z0-9][\w.\-/:]*?)@(?P<digest>sha256:[0-9a-f]{64})")


class BadList(RuntimeError):
    """A line of the list that isn't `upstream@sha256:<64 hex>`."""


def entries(path: Path = LIST) -> list[tuple[str, str]]:
    """(local name, digest) per line: the upstream `repo:tag`, or `repo:sha256-<hex>` for one pinned by digest alone.
    A malformed line raises BadList (the command line exits with it)."""
    out = []
    for n, line in enumerate(path.read_text().splitlines(), 1):
        line = line.split("#", 1)[0].strip()
        if not line:
            continue
        m = ENTRY.fullmatch(line)
        if not m:
            raise BadList(f"{path.name}:{n}: expected upstream@sha256:<64 hex>, got {line!r}")
        ref = m["ref"]
        if ":" not in ref.rsplit("/", 1)[-1]:
            ref += ":" + m["digest"].replace(":", "-")
        out.append((ref, m["digest"]))
    return out


def split(ref: str) -> tuple[str, str, str]:
    """`registry/path:tag` as (registry or "", path, tag); Docker Hub's official images under `library/`."""
    repo, tag = ref.rsplit(":", 1)
    first, _, rest = repo.partition("/")
    if rest and ("." in first or ":" in first):
        return first, rest, tag
    return "", repo, tag


def upstream(ref: str, digest: str) -> str:
    registry, path, _ = split(ref)
    return f"{registry or 'docker.io'}/{path if registry or '/' in path else 'library/' + path}@{digest}"


def mirror_repo(ref: str, owner: str) -> str:
    return f"ghcr.io/{owner.lower()}/ci-mirror/{split(ref)[1]}"


def run(cmd: list[str], **kw) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, **kw)


def mirror(owner: str) -> int:
    """Copy each listed image to the mirror by digest with crane (an index as an index, a single manifest as itself: the
    digest is kept, which `docker buildx imagetools create` doesn't for a single manifest), a present one left; then
    check each mirror tag's digest."""
    bad = []
    for ref, digest in entries():
        target = f"{mirror_repo(ref, owner)}:{split(ref)[2]}"
        if got_digest(target) == digest:
            print(f"present  {target}@{digest}")
            continue
        t = time.monotonic()
        for attempt in range(1, 4):
            r = run(["crane", "copy", upstream(ref, digest), target], timeout=1800)
            if r.returncode == 0:
                break
            print(f"attempt {attempt} for {target} failed: {r.stderr.strip()[-500:]}", file=sys.stderr)
            time.sleep(10 * attempt)
        found = got_digest(target)
        print(f"{'copied' if found == digest else 'FAILED'}   {target}@{digest} ({time.monotonic() - t:.0f} s)")
        if found != digest:
            bad.append(f"{target}: {found or 'missing'}, expected {digest}")
    for b in bad:
        print(f"::error::{b}")
    return 1 if bad else 0


def got_digest(ref: str) -> str:
    r = run(["crane", "digest", ref])
    return r.stdout.strip() if r.returncode == 0 else ""


def shard_files(shard: str, dirs: list[str]) -> list[str] | None:
    """The test files the Test step's selection gives this shard, or None if the collection failed."""
    env = {**os.environ, "RECEIPTDB_TEST_SHARD": shard}
    env.pop("RECEIPTDB_TEST_SHARD_REPORT", None)
    env.pop("RECEIPTDB_TEST_SHARD_FILES", None)  # the list this collection writes, not one it is compared with
    r = run([sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider", *dirs], cwd=ROOT, env=env)
    if r.returncode != 0:
        print(r.stdout[-3000:], r.stderr[-3000:], sep="\n", file=sys.stderr)
        return None
    return sorted({line.split("::", 1)[0] for line in r.stdout.splitlines() if "::" in line})


def imported(path: Path, tree: ast.AST, roots: list[Path]) -> list[Path]:
    """The test-tree modules a file imports: `import a, b`, `from a import b` (b as a module too), and relative imports
    against the file's package; looked up under the repository root, the test directories (their conftests put them on
    sys.path: `from engines import`) and the file's own directory, by path."""
    names: list[tuple[Path | None, str]] = []  # (a relative import's base directory, or None; the dotted name)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names += [(None, a.name) for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = None
            if node.level:
                base = path.parent
                for _ in range(node.level - 1):
                    base = base.parent
            mod = node.module or ""
            if mod:
                names.append((base, mod))
            names += [(base, f"{mod}.{a.name}" if mod else a.name) for a in node.names if a.name != "*"]
    out = []
    for base, dotted in names:
        rel = Path(*dotted.split("."))
        for root in ([base] if base is not None else [*roots, path.parent]):
            for cand in (root / rel.with_suffix(".py"), root / rel / "__init__.py"):
                if cand.is_file():
                    out.append(cand.resolve())
    return out


def names(files: list[str], dirs: list[str], root: Path = ROOT) -> set[str]:
    """The RECEIPTDB_TEST_* names in the files, the conftests and the test modules they import (transitively; a module
    outside the test directories, the package itself, isn't followed)."""
    tests = [(root / d).resolve() for d in dirs]
    roots = [root.resolve(), *tests]
    todo = [(root / f).resolve() for f in files] + [p.resolve() for d in tests for p in d.rglob("conftest.py")]
    seen: set[Path] = set()
    found: set[str] = set()
    while todo:
        p = todo.pop()
        if p in seen or not p.is_file() or not any(p.is_relative_to(d) for d in tests):
            continue
        seen.add(p)
        text = p.read_text()
        found |= set(re.findall(PREFIX + r"([A-Z0-9_]+)", text))
        try:
            todo += imported(p, ast.parse(text), roots)
        except SyntaxError:
            pass  # the collection reports it
    return found


def groups_for(found: set[str], environ: dict[str, str]) -> tuple[list[str], list[str]]:
    """The groups the names need (postgres always), and the names the job sets that no group claims."""
    need, unclaimed = {"postgres"}, []
    for name in sorted(found):
        claimed = [g for g, (_, prefixes) in GROUPS.items() if name.startswith(prefixes)]
        need.update(claimed)
        if not claimed and PREFIX + name in environ and not name.startswith(NOT_SERVICES):
            unclaimed.append(PREFIX + name)
    return [g for g in GROUPS if g in need], unclaimed


def sources(ref: str, digest: str, owner: str) -> list[str]:
    """Where an image is pulled from, by digest: the mirror (when there is an owner), then the upstream."""
    return ([f"{mirror_repo(ref, owner)}@{digest}"] if owner else []) + [upstream(ref, digest)]


def pull(ref: str, digest: str, owner: str) -> str:
    """Pull one image by digest (the mirror, then the upstream) and tag it with its local name; returns where from."""
    for source in sources(ref, digest, owner):
        for attempt in range(1, 3):
            t = time.monotonic()
            try:
                r = run(["docker", "pull", "-q", source], timeout=PULL_TIMEOUT)
            except subprocess.TimeoutExpired:
                print(f"::warning::pull {source} (attempt {attempt}): no answer in {PULL_TIMEOUT} s")
                continue
            if r.returncode == 0 and run(["docker", "tag", source, ref]).returncode == 0:
                return f"{ref} from {source.split('/', 1)[0]} in {time.monotonic() - t:.0f} s"
            print(f"::warning::pull {source} (attempt {attempt}): {(r.stderr or r.stdout).strip()[-300:]}")
    raise RuntimeError(f"{ref}@{digest}: no source answered")


def image(repo: str, owner: str) -> str:
    """A tool's (TOOLS) digest-pinned reference, present locally: one already there (the mirror's or the upstream's), else
    pulled from the mirror (CI, logged in to ghcr.io) or the upstream by the same digest (a laptop: no owner). Both
    references carry the listed digest, so the run is the pinned image whichever answered. A pull has
    TOOL_PULL_TIMEOUT; a source that hangs isn't tried again (the mirror's two hangs mustn't spend the job's minutes
    before Docker Hub is asked). Raises RuntimeError (BadList for a malformed list); messages go to stderr."""
    pinned = dict(entries())
    ref = next((t for t in TOOLS if t.rsplit(":", 1)[0] == repo), None)
    if ref is None or ref not in pinned:
        raise RuntimeError(f"{repo}: not a tool in TOOLS and {LIST.name}")
    candidates = sources(ref, pinned[ref], owner)
    try:
        for source in candidates:
            if run(["docker", "image", "inspect", "--format", "{{.Id}}", source]).returncode == 0:
                return source
        for source in candidates:
            for attempt in range(1, 3):
                try:
                    r = run(["docker", "pull", "-q", source], timeout=TOOL_PULL_TIMEOUT)
                except subprocess.TimeoutExpired:
                    print(f"pull {source} (attempt {attempt}): no answer in {TOOL_PULL_TIMEOUT} s", file=sys.stderr)
                    break  # a hang: the next source
                if r.returncode == 0:
                    return source
                print(f"pull {source} (attempt {attempt}): {(r.stderr or r.stdout).strip()[-300:]}", file=sys.stderr)
    except FileNotFoundError:
        raise RuntimeError("docker isn't installed") from None
    raise RuntimeError(f"{ref}@{pinned[ref]}: no source answered")


# tests/shard.py's first line for a list whose collection failed (EVERY_GROUP there)
EVERY_GROUP = "# the collection failed: every service group started"


def write_files(path: str, files: list[str] | None) -> None:
    """The shard's test files, one a line, for the Test step to compare with its own (tests/shard.py, FY-3)."""
    Path(path).write_text("\n".join([EVERY_GROUP] if files is None else files) + "\n")


def prepare(shard: str, leg: str, owner: str, files_out: str | None = None) -> int:
    dirs = [d for d in ("tests", "ee/tests") if (ROOT / d).is_dir()]
    files = shard_files(shard, dirs)
    if files_out:
        write_files(files_out, files)
    if files is None:
        print("::warning::the collection failed: every service group starts")
        groups = list(GROUPS)
    else:
        groups, unclaimed = groups_for(names(files, dirs), dict(os.environ))
        if unclaimed:
            print(f"::error::no service group claims {', '.join(unclaimed)}: add it to GROUPS in scripts/ci_services.py")
            return 1
        print(f"shard {shard}: {len(files)} test files; service groups: {' '.join(groups)}")
    pinned = dict(entries())
    wanted = [leg] + [img for g in groups for img in GROUPS[g][0]]
    missing = [w for w in wanted if w not in pinned]
    if missing:
        print(f"::error::not in {LIST.name}: {', '.join(missing)}")
        return 1
    t = time.monotonic()
    with ThreadPoolExecutor(max_workers=6) as pool:
        for line in pool.map(lambda ref: pull(ref, pinned[ref], owner), wanted):
            print(f"pulled {line}")
    print(f"{len(wanted)} images in {time.monotonic() - t:.0f} s")
    if out := os.environ.get("GITHUB_OUTPUT"):
        with open(out, "a") as f:
            f.write(f"groups={' '.join(groups)}\n" + "".join(f"{g}=true\n" for g in groups))
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("mirror")
    p = sub.add_parser("prepare")
    p.add_argument("--shard", required=True, help="K/N, as RECEIPTDB_TEST_SHARD")
    p.add_argument("--leg", required=True, help="the leg's Postgres image")
    p.add_argument("--files", help="write the shard's test files here, for the Test step's comparison (tests/shard.py)")
    sub.add_parser("image").add_argument("repo", help="a tool's repository, as TOOLS names it (zricethezav/gitleaks)")
    a = ap.parse_args()
    owner = os.environ.get("GITHUB_REPOSITORY_OWNER", "")
    try:
        entries()
    except BadList as e:
        sys.exit(str(e))
    if a.cmd == "image":
        try:
            print(image(a.repo, owner))
        except RuntimeError as e:  # BadList too
            sys.exit(f"ci_services: {e}")
        return 0
    if a.cmd == "mirror":
        if not owner:
            sys.exit("GITHUB_REPOSITORY_OWNER is unset: the mirror is ghcr.io/<owner>/ci-mirror")
        return mirror(owner)
    return prepare(a.shard, a.leg, owner, a.files)


if __name__ == "__main__":
    sys.exit(main())
