#!/usr/bin/env python3
"""Fail when an image's installed Python packages differ from what `uv.lock` gives for that image's extras (M5-04).

    python scripts/check-image-lock.py receiptdb                        # the Community image, ./Dockerfile
    python scripts/check-image-lock.py receiptdb-ee --dockerfile ee/Dockerfile

The extras are read from the Dockerfile's last `uv sync` line, so they are defined once; an Enterprise Dockerfile (one
that installs `./ee` with `--no-deps`) also expects `receiptdb-ee`. The expected set is `uv export --frozen` for those
extras, its markers evaluated in the image's own environment; the installed set is every distribution the image's
`python` sees (`importlib.metadata`: the final stage has no uv). Any package missing, extra or at another version
fails, naming it, and so does any pip in the image (on `PATH`, in the venv or in the base interpreter's site-packages:
the Dockerfiles remove the base's). Needs `uv` and Docker on the path; `tests/test_lockfile.py` runs it against a
locally built image when asked (`RECEIPTDB_IMAGE_TESTS=1`). CI's `docker` job runs it on both images it builds (M5-04
piece 2); the release jobs will on the images they push (piece 5).
"""
import argparse
import json
import pathlib
import re
import subprocess
import sys

from packaging.markers import Marker
from packaging.version import Version

ROOT = pathlib.Path(__file__).resolve().parent.parent

# Run inside the image: its marker environment (the keys packaging's default_environment() gives) and its distributions.
PROBE = r"""
import importlib.metadata as m, importlib.util, json, os, platform, shutil, sys, sysconfig
v = sys.implementation.version
iv = f"{v.major}.{v.minor}.{v.micro}" + ("" if v.releaselevel == "final" else v.releaselevel[0] + str(v.serial))
env = {"implementation_name": sys.implementation.name, "implementation_version": iv, "os_name": os.name,
       "platform_machine": platform.machine(), "platform_release": platform.release(),
       "platform_system": platform.system(), "platform_version": platform.version(),
       "python_full_version": platform.python_version(),
       "platform_python_implementation": platform.python_implementation(),
       "python_version": ".".join(platform.python_version_tuple()[:2]), "sys_platform": sys.platform}
# Any pip in the image: on PATH, importable here, or in the base interpreter's own site-packages (ET-2).
base = sysconfig.get_path("purelib", vars={"base": sys.base_prefix, "platbase": sys.base_prefix})
pips = [p for p in map(shutil.which, ("pip", "pip3", f"pip{sys.version_info[0]}.{sys.version_info[1]}")) if p]
pips += [s.origin for s in [importlib.util.find_spec("pip")] if s] + [base + "/pip"] * os.path.isdir(base + "/pip")
print(json.dumps({"env": env, "dists": [[d.metadata["Name"], d.version] for d in m.distributions()], "pip": pips}))
"""


def normalise(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def dockerfile_install(path: pathlib.Path) -> tuple[list[str], bool]:
    """The extras of the Dockerfile's last `uv sync` (the one that installs the project), and whether it adds ./ee."""
    text = re.sub(r"\\\n", " ", re.sub(r"(?m)^\s*#.*\n", "", path.read_text()))
    syncs = [line for line in text.splitlines() if "uv sync" in line]
    if not syncs:
        raise SystemExit(f"{path}: no `uv sync` line")
    extras = re.findall(r"--extra[ =]([A-Za-z0-9_-]+)", syncs[-1].split("uv sync", 1)[1].split("&&", 1)[0])
    return extras, bool(re.search(r"uv pip install\b[^\n]*--no-deps[^\n]*\./ee\b", text))


def export_lines(extras: list[str], groups: tuple[str, ...] = (), root: pathlib.Path = ROOT) -> list[str]:
    """`uv export --frozen` for the extras and groups: one `name==version ; marker` per locked package, no project."""
    cmd = ["uv", "export", "--frozen", "--no-hashes", "--no-header", "--no-annotate", "--no-emit-project",
           "--format", "requirements-txt", "--quiet"]
    cmd += [a for e in extras for a in ("--extra", e)] + [a for g in groups for a in ("--group", g)]
    out = subprocess.run(cmd, cwd=root, capture_output=True, text=True, check=True).stdout
    return [line.strip() for line in out.splitlines() if line.strip() and not line.lstrip().startswith(("#", "-"))]


def locked_set(lines: list[str], env: dict) -> dict[str, str]:
    """The packages an environment with marker values `env` gets from the export's lines: name -> version."""
    out = {}
    for line in lines:
        req, _, marker = line.partition(";")
        name, _, version = req.strip().partition("==")
        if marker.strip() and not Marker(marker.strip()).evaluate(env):
            continue
        out[normalise(name)] = version.strip()
    return out


def project_versions(ee: bool) -> dict[str, str]:
    """The project's own versions as an installed distribution spells them (PEP 440): a release candidate's
    `1.0.0-rc.1` in `_version.py` is `1.0.0rc1` in the image's metadata."""
    def version(path: pathlib.Path) -> str:
        return str(Version(re.search(r'__version__\s*=\s*"([^"]+)"', path.read_text()).group(1)))
    out = {"receiptdb": version(ROOT / "receiptdb" / "_version.py")}
    if ee:
        out["receiptdb-ee"] = version(ROOT / "ee" / "receiptdb_ee" / "_version.py")
    return out


def compare(expected: dict[str, str], installed: dict[str, str]) -> list[str]:
    problems = [f"missing from the image: {n}=={v}" for n, v in sorted(expected.items()) if n not in installed]
    problems += [f"in the image, not in the lock: {n}=={v}" for n, v in sorted(installed.items()) if n not in expected]
    problems += [f"{n}: the image has {installed[n]}, the lock {v}" for n, v in sorted(expected.items())
                 if n in installed and installed[n] != v]
    return problems


def probe(image: str) -> dict:
    out = subprocess.run(["docker", "run", "--rm", "--entrypoint", "python", image, "-c", PROBE],
                         capture_output=True, text=True, check=True).stdout
    return json.loads(out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("image")
    ap.add_argument("--dockerfile", default="Dockerfile", help="relative to the repository root (default: Dockerfile)")
    args = ap.parse_args(argv)
    extras, ee = dockerfile_install(ROOT / args.dockerfile)
    seen = probe(args.image)
    expected = locked_set(export_lines(extras), seen["env"]) | project_versions(ee)
    installed = {normalise(n): v for n, v in seen["dists"]}
    problems = compare(expected, installed) + [f"a pip in the image: {p}" for p in seen.get("pip", [])]
    for p in problems:
        print(f"{args.image}: {p}", file=sys.stderr)
    if problems:
        return 1
    print(f"{args.image}: {len(installed)} packages, the lock's set for extras {','.join(extras)}"
          + (" plus receiptdb-ee" if ee else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
