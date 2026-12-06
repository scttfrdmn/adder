"""Environment snapshot and Docker image management."""

from __future__ import annotations

import hashlib
import importlib.metadata
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import warnings
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlparse
from urllib.request import url2pathname

from .errors import BurstSetupError

if TYPE_CHECKING:
    from .config import Config

EXCLUDE_PACKAGES = frozenset(
    {
        "pip",
        "setuptools",
        "wheel",
        "pkg-resources",
        "distribute",
        "packaging",
        "hatchling",
        "hatch",
        "hatch-vcs",
    }
)

ARCHES = ("amd64", "arm64")

# Packages installed from this machine (a local directory or archive) are
# copied into this directory of the build context, which the Dockerfile copies
# to /app/local in the image.
LOCAL_DIR = "local"
_IMAGE_LOCAL_URL = "file:///app/local"

# Debian packages the image needs to pip install from each VCS.
_VCS_APT_PACKAGES = {"git": "git", "hg": "mercurial", "svn": "subversion", "bzr": "bzr"}
# URL schemes a VCS requirement can be fetched over from inside the image.
_VCS_REMOTE_SCHEMES = frozenset({"http", "https", "git"})

# Left out when a local project directory is copied into the image.
_SKIP_DIRS = frozenset(
    {
        ".git",
        ".hg",
        ".svn",
        ".venv",
        ".tox",
        ".nox",
        ".eggs",
        "__pycache__",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        ".ipynb_checkpoints",
        "node_modules",
    }
)
# Left out only at the top of the project: build output and virtualenvs.
_SKIP_TOP_DIRS = frozenset({"build", "dist", "venv"})
_SKIP_SUFFIXES = (".pyc", ".pyo")
_SKIP_FILES = frozenset({".DS_Store"})


@dataclass(frozen=True)
class LocalSource:
    """A package source on this machine that the image build copies in.

    ``dest`` is its name under ``local/`` in the build context. For a
    directory, ``files`` lists the relative paths that are copied (and were
    hashed); for an archive it is empty.
    """

    src: Path
    dest: str
    files: tuple[str, ...] = ()


@dataclass
class EnvironmentSnapshot:
    """What the worker image installs, and the hash that tags it."""

    requirements: str
    env_hash: str
    local_sources: list[LocalSource] = field(default_factory=list)
    apt_packages: list[str] = field(default_factory=list)


def _canonical_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _file_url_path(url: str) -> Path:
    return Path(url2pathname(urlparse(url).path))


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def _project_files(root: Path) -> tuple[str, ...]:
    """Files of a local project directory to copy into the image, sorted.

    Leaves out VCS metadata, virtualenvs (any directory with a pyvenv.cfg),
    caches and build output.
    """
    files = []
    for dirpath, dirnames, filenames in os.walk(root):
        top = Path(dirpath) == root
        dirnames[:] = sorted(
            d
            for d in dirnames
            if d not in _SKIP_DIRS
            and not d.endswith(".egg-info")
            and not (top and d in _SKIP_TOP_DIRS)
            and not (Path(dirpath) / d / "pyvenv.cfg").exists()
        )
        for name in filenames:
            path = Path(dirpath) / name
            if name in _SKIP_FILES or name.endswith(_SKIP_SUFFIXES) or not path.is_file():
                continue
            files.append(path.relative_to(root).as_posix())
    return tuple(sorted(files))


def _tree_digest(root: Path, files: tuple[str, ...]) -> str:
    h = hashlib.sha256()
    for rel in files:
        h.update(f"{rel}\0{_sha256_file(root / rel)}\n".encode())
    return h.hexdigest()


def _requirement(
    dist: importlib.metadata.Distribution, name: str, version: str
) -> tuple[str, LocalSource | None, str | None]:
    """Return (requirement line, local source to copy, apt package) for dist.

    The line installs the distribution from where it was installed, using
    its PEP 610 ``direct_url.json``: a VCS URL at the installed commit, a
    copy of a local directory or archive, or a remote archive URL. Without
    ``direct_url.json`` it was installed from an index: ``name==version``.
    A source the image build can't reach falls back to ``name==version``
    with a warning.
    """
    pinned = f"{name}=={version}"
    raw = dist.read_text("direct_url.json")
    if not raw:
        return pinned, None, None
    try:
        direct = json.loads(raw)
        url = direct["url"]
    except (ValueError, KeyError, TypeError):
        _warn_fallback(pinned, "its direct_url.json can't be read")
        return pinned, None, None
    fragment = f"#subdirectory={direct['subdirectory']}" if direct.get("subdirectory") else ""

    if "vcs_info" in direct:
        vcs_info = direct["vcs_info"]
        vcs = vcs_info.get("vcs", "git")
        if vcs not in _VCS_APT_PACKAGES or urlparse(url).scheme not in _VCS_REMOTE_SCHEMES:
            _warn_fallback(pinned, f"the image build can't fetch {vcs}+{url}")
            return pinned, None, None
        line = f"{name} @ {vcs}+{url}@{vcs_info['commit_id']}{fragment}"
        return line, None, _VCS_APT_PACKAGES[vcs]

    if "dir_info" in direct:
        root = _file_url_path(url)
        if not root.is_dir():
            _warn_fallback(pinned, f"it was installed from {root}, which no longer exists")
            return pinned, None, None
        canonical = _canonical_name(name)
        files = _project_files(root)
        line = f"{name} @ {_IMAGE_LOCAL_URL}/{canonical}  # sha256:{_tree_digest(root, files)}"
        return line, LocalSource(src=root, dest=canonical, files=files), None

    if "archive_info" in direct:
        if urlparse(url).scheme != "file":
            return f"{name} @ {url}{fragment}", None, None
        archive = _file_url_path(url)
        if not archive.is_file():
            _warn_fallback(pinned, f"it was installed from {archive}, which no longer exists")
            return pinned, None, None
        line = (
            f"{name} @ {_IMAGE_LOCAL_URL}/{archive.name}{fragment}"
            f"  # sha256:{_sha256_file(archive)}"
        )
        return line, LocalSource(src=archive, dest=archive.name), None

    _warn_fallback(pinned, f"its direct_url.json names no known source ({url})")
    return pinned, None, None


def _warn_fallback(pinned: str, reason: str) -> None:
    warnings.warn(
        f"adder: {reason}; the worker image installs {pinned} from PyPI instead",
        stacklevel=4,
    )


def _dist_field(dist: importlib.metadata.Distribution, key: str) -> str:
    try:
        return dist.metadata[key] or ""
    except KeyError:  # importlib.metadata raises for missing keys on newer Pythons
        return ""


def snapshot_environment(arch: str = "amd64") -> EnvironmentSnapshot:
    """Snapshot the current Python environment for a worker image.

    The requirements text starts with a comment naming the Python version and
    platform, followed by one requirement per installed distribution, sorted.
    Its SHA256 is the env hash, which tags the image, so the hash differs by
    Python version, architecture, package versions and, for packages copied
    from this machine, their content.
    """
    if arch not in ARCHES:
        raise ValueError(f"arch must be one of {', '.join(ARCHES)}, not {arch!r}")

    lines: list[str] = []
    local_sources: list[LocalSource] = []
    apt_packages: set[str] = set()
    seen: set[str] = set()
    # distributions() follows sys.path order; the first of a name is the one
    # Python imports, so later duplicates are left out.
    for dist in importlib.metadata.distributions():
        name = _dist_field(dist, "Name")
        version = _dist_field(dist, "Version")
        canonical = _canonical_name(name)
        if not name or not version or canonical in EXCLUDE_PACKAGES or canonical in seen:
            continue
        seen.add(canonical)
        line, local, apt = _requirement(dist, name, version)
        lines.append(line)
        if local is not None:
            local_sources.append(local)
        if apt is not None:
            apt_packages.add(apt)
    lines.sort()

    header = f"# python {_python_version()} linux/{arch}"
    requirements = "\n".join([header, *lines]) + "\n"
    env_hash = hashlib.sha256(requirements.encode()).hexdigest()
    return EnvironmentSnapshot(
        requirements=requirements,
        env_hash=env_hash,
        local_sources=sorted(local_sources, key=lambda s: s.dest),
        apt_packages=sorted(apt_packages),
    )


def capture_environment(arch: str = "amd64") -> tuple[str, str]:
    """Capture the current Python environment.

    Returns:
        (requirements_txt, env_hash): the worker image's requirements file
        (see snapshot_environment) and its SHA256.
    """
    snap = snapshot_environment(arch)
    return snap.requirements, snap.env_hash


def _python_version() -> str:
    v = sys.version_info
    return f"{v.major}.{v.minor}"


_INLINE_TEMPLATE = (
    "FROM python:{python_version}-slim\n"
    "WORKDIR /app\n"
    "{system_packages}"
    "COPY requirements.txt .\n"
    "{local_packages}"
    "RUN pip install --no-cache-dir -r requirements.txt\n"
    "COPY worker_entrypoint.py .\n"
    "ENV PYTHONUNBUFFERED=1\n"
    'CMD ["python", "worker_entrypoint.py"]\n'
)


def _render_dockerfile(apt_packages: list[str] | None = None, local: bool = False) -> str:
    """Render the worker Dockerfile.

    apt_packages are installed first (the VCS tools pip needs); local adds
    the copy of the build context's local/ directory.
    """
    template_path = Path(__file__).parent.parent / "Dockerfile.worker"
    template = template_path.read_text() if template_path.exists() else _INLINE_TEMPLATE
    system_packages = ""
    if apt_packages:
        system_packages = (
            "RUN apt-get update \\\n"
            f"    && apt-get install -y --no-install-recommends {' '.join(apt_packages)} \\\n"
            "    && rm -rf /var/lib/apt/lists/*\n"
        )
    local_packages = f"COPY {LOCAL_DIR}/ ./{LOCAL_DIR}/\n" if local else ""
    return (
        template.replace("{python_version}", _python_version())
        .replace("{system_packages}", system_packages)
        .replace("{local_packages}", local_packages)
    )


def write_build_context(snap: EnvironmentSnapshot, directory: Path) -> Path:
    """Write the worker image's build context into directory.

    Writes requirements.txt, the Dockerfile, worker_entrypoint.py and, under
    local/, the packages copied from this machine. Returns the Dockerfile path.
    """
    (directory / "requirements.txt").write_text(snap.requirements)
    dockerfile = directory / "Dockerfile"
    dockerfile.write_text(_render_dockerfile(snap.apt_packages, bool(snap.local_sources)))
    shutil.copyfile(Path(__file__).parent / "worker.py", directory / "worker_entrypoint.py")

    for source in snap.local_sources:
        dest = directory / LOCAL_DIR / source.dest
        if not source.files:
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source.src, dest)
            continue
        for rel in source.files:
            target = dest / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(source.src / rel, target)
    return dockerfile


def build_image(env_hash: str, dockerfile_path: str, arch: str = "amd64") -> str:
    """Shell out to burst-core to build and push the Docker image.

    burst-core's build output goes to stderr, which is left attached to the
    terminal; the image URI is read from stdout. Needs burst-core 0.4.2 or
    later (``--arch``).

    Returns the ECR image URI.
    """
    cmd = [
        "burst-core",
        "image",
        "build",
        "--lang",
        "python",
        "--env-hash",
        env_hash,
        "--dockerfile",
        dockerfile_path,
        "--arch",
        arch,
    ]
    try:
        result = subprocess.run(cmd, stdout=subprocess.PIPE, text=True, check=True)
    except FileNotFoundError as e:
        raise BurstSetupError(
            step="image build",
            cause="burst-core not found in PATH",
            remediation="Install it: curl -fsSL https://burst-core.dev/install | sh",
        ) from e
    except subprocess.CalledProcessError as e:
        raise BurstSetupError(
            step="image build",
            cause=f"burst-core image build exited with status {e.returncode}",
            remediation="See burst-core's output above. Docker (or Podman) must be running.",
        ) from e
    return result.stdout.strip()


def ensure_image(cfg: "Config", arch: str = "amd64") -> str:
    """Ensure a Docker image exists in ECR for the current environment.

    Checks ECR for an image tagged with the env hash of the environment and
    arch, and builds and pushes one via burst-core if there is none.

    Returns the ECR image URI.
    """
    import boto3

    snap = snapshot_environment(arch)

    # Check ECR for existing image
    ecr = boto3.client("ecr", region_name=cfg.region)
    repo_name = "burst-workers-python"
    try:
        resp = ecr.describe_images(
            repositoryName=repo_name,
            imageIds=[{"imageTag": snap.env_hash}],
        )
        if resp.get("imageDetails"):
            return f"{cfg.ecr_base_uri}/{repo_name}:{snap.env_hash}"
    except Exception:
        pass

    # Build and push via burst-core
    with tempfile.TemporaryDirectory() as tmpdir:
        dockerfile_path = write_build_context(snap, Path(tmpdir))
        return build_image(snap.env_hash, str(dockerfile_path), arch)
