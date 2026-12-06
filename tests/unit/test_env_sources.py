"""The worker image installs each package from where it was installed (#22),
and its hash covers the architecture and Python version (#26)."""

from __future__ import annotations

import hashlib
import importlib.metadata
import json
import subprocess
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from adder import env
from adder.config import Config
from adder.env import (
    _INLINE_TEMPLATE,
    _render_dockerfile,
    build_image,
    ensure_image,
    snapshot_environment,
    write_build_context,
)
from adder.errors import BurstSetupError

COMMIT = "31db3e807a5d6a7063d7859780b5eac9585b933f"


def _dist(site: Path, name: str, version: str, direct_url: dict | None = None):
    """Create an installed distribution (a .dist-info directory) under site."""
    info = site / f"{name.replace('-', '_')}-{version}.dist-info"
    info.mkdir(parents=True)
    (info / "METADATA").write_text(f"Metadata-Version: 2.1\nName: {name}\nVersion: {version}\n")
    if direct_url is not None:
        (info / "direct_url.json").write_text(json.dumps(direct_url))
    return importlib.metadata.PathDistribution(info)


def _project(root: Path) -> Path:
    """A small local project with the junk a checkout accumulates."""
    (root / "adder").mkdir(parents=True)
    (root / "pyproject.toml").write_text('[project]\nname = "adder"\nversion = "0.1.0"\n')
    (root / "adder" / "__init__.py").write_text("X = 1\n")
    (root / "adder" / "__pycache__").mkdir()
    (root / "adder" / "__pycache__" / "x.cpython-312.pyc").write_bytes(b"\0")
    (root / ".git").mkdir()
    (root / ".git" / "HEAD").write_text("ref: refs/heads/main\n")
    (root / "dist").mkdir()
    (root / "dist" / "adder-0.1.0-py3-none-any.whl").write_bytes(b"old wheel")
    (root / "myenv").mkdir()
    (root / "myenv" / "pyvenv.cfg").write_text("home = /usr/bin\n")
    (root / "myenv" / "big.bin").write_bytes(b"\0" * 10)
    return root


def _snapshot(dists, arch: str = "amd64"):
    with patch.object(importlib.metadata, "distributions", return_value=dists):
        return snapshot_environment(arch)


def _lines(snap) -> list[str]:
    return [line for line in snap.requirements.splitlines() if not line.startswith("#")]


# ── requirement lines ─────────────────────────────────────────────────────────


def test_index_install_is_pinned(tmp_path):
    snap = _snapshot([_dist(tmp_path, "boto3", "1.34.0")])
    assert _lines(snap) == ["boto3==1.34.0"]
    assert snap.local_sources == []
    assert snap.apt_packages == []


def test_git_install_uses_the_installed_commit(tmp_path):
    """The documented install, pip install git+https://github.com/scttfrdmn/adder."""
    dist = _dist(
        tmp_path,
        "adder",
        "0.1.0",
        {
            "url": "https://github.com/scttfrdmn/adder",
            "vcs_info": {"vcs": "git", "commit_id": COMMIT},
        },
    )
    snap = _snapshot([dist])
    assert _lines(snap) == [f"adder @ git+https://github.com/scttfrdmn/adder@{COMMIT}"]
    assert "adder==0.1.0" not in snap.requirements
    assert snap.apt_packages == ["git"]


def test_git_install_subdirectory(tmp_path):
    dist = _dist(
        tmp_path,
        "pkg",
        "1.0",
        {
            "url": "https://example.com/repo.git",
            "vcs_info": {"vcs": "git", "commit_id": COMMIT, "requested_revision": "main"},
            "subdirectory": "python",
        },
    )
    assert _lines(_snapshot([dist])) == [
        f"pkg @ git+https://example.com/repo.git@{COMMIT}#subdirectory=python"
    ]


def test_editable_local_directory_is_copied(tmp_path):
    root = _project(tmp_path / "src" / "adder")
    dist = _dist(
        tmp_path / "site",
        "adder",
        "0.1.0",
        {"url": root.as_uri(), "dir_info": {"editable": True}},
    )
    snap = _snapshot([dist])

    [line] = _lines(snap)
    assert line.startswith("adder @ file:///app/local/adder  # sha256:")
    [source] = snap.local_sources
    assert source.src == root
    assert source.dest == "adder"
    # VCS metadata, caches, build output and virtualenvs are left out
    assert source.files == ("adder/__init__.py", "pyproject.toml")


def test_local_directory_path_with_a_space(tmp_path):
    root = _project(tmp_path / "my projects" / "adder")
    assert "%20" in root.as_uri()
    dist = _dist(tmp_path / "site", "adder", "0.1.0", {"url": root.as_uri(), "dir_info": {}})
    [source] = _snapshot([dist]).local_sources
    assert source.src == root


def test_local_directory_hash_follows_its_content(tmp_path):
    root = _project(tmp_path / "proj")
    dist = _dist(tmp_path / "site", "adder", "0.1.0", {"url": root.as_uri(), "dir_info": {}})
    before = _snapshot([dist]).env_hash
    (root / "adder" / "__init__.py").write_text("X = 2\n")
    after = _snapshot([dist]).env_hash
    assert before != after


def test_local_wheel_is_copied(tmp_path):
    wheel = tmp_path / "dist" / "adder-0.1.0-py3-none-any.whl"
    wheel.parent.mkdir()
    wheel.write_bytes(b"wheel bytes")
    dist = _dist(
        tmp_path / "site",
        "adder",
        "0.1.0",
        {"url": wheel.as_uri(), "archive_info": {"hashes": {"sha256": "x"}}},
    )
    snap = _snapshot([dist])
    digest = hashlib.sha256(b"wheel bytes").hexdigest()
    assert _lines(snap) == [
        f"adder @ file:///app/local/adder-0.1.0-py3-none-any.whl  # sha256:{digest}"
    ]
    [source] = snap.local_sources
    assert source.src == wheel
    assert source.dest == wheel.name
    assert source.files == ()


def test_remote_archive_url_is_kept(tmp_path):
    url = "https://example.com/pkg-1.0-py3-none-any.whl"
    dist = _dist(tmp_path, "pkg", "1.0", {"url": url, "archive_info": {}})
    snap = _snapshot([dist])
    assert _lines(snap) == [f"pkg @ {url}"]
    assert snap.local_sources == []


@pytest.mark.parametrize(
    "direct_url",
    [
        {"url": "file:///nonexistent/adder", "dir_info": {"editable": True}},
        {"url": "file:///nonexistent/adder-0.1.0-py3-none-any.whl", "archive_info": {}},
        {"url": "file:///srv/repo.git", "vcs_info": {"vcs": "git", "commit_id": COMMIT}},
        {"url": "ssh://git@github.com/o/r.git", "vcs_info": {"vcs": "git", "commit_id": COMMIT}},
    ],
)
def test_unreachable_source_falls_back_with_a_warning(tmp_path, direct_url):
    dist = _dist(tmp_path, "adder", "0.1.0", direct_url)
    with pytest.warns(UserWarning, match="installs adder==0.1.0 from PyPI instead"):
        snap = _snapshot([dist])
    assert _lines(snap) == ["adder==0.1.0"]
    assert snap.local_sources == []


def test_duplicate_distribution_keeps_the_first(tmp_path):
    first = _dist(tmp_path / "a", "requests", "2.32.0")
    second = _dist(tmp_path / "b", "requests", "2.31.0")
    assert _lines(_snapshot([first, second])) == ["requests==2.32.0"]


def test_excluded_packages_by_canonical_name(tmp_path):
    dists = [_dist(tmp_path / "a", "pkg_resources", "0.0.0"), _dist(tmp_path / "b", "Pip", "24.0")]
    assert _lines(_snapshot(dists)) == []


# ── hash: architecture and Python version (#26) ───────────────────────────────


def test_hash_differs_by_arch(tmp_path):
    dists = [_dist(tmp_path, "boto3", "1.34.0")]
    amd = _snapshot(dists, "amd64")
    arm = _snapshot(dists, "arm64")
    assert amd.env_hash != arm.env_hash
    assert amd.requirements.splitlines()[0].endswith("linux/amd64")
    assert arm.requirements.splitlines()[0].endswith("linux/arm64")


def test_hash_differs_by_python_version(tmp_path):
    dists = [_dist(tmp_path, "boto3", "1.34.0")]
    with patch("adder.env._python_version", return_value="3.11"):
        py311 = _snapshot(dists)
    with patch("adder.env._python_version", return_value="3.12"):
        py312 = _snapshot(dists)
    assert py311.env_hash != py312.env_hash
    assert py311.requirements.startswith("# python 3.11 linux/amd64\n")


def test_hash_is_sha256_of_requirements(tmp_path):
    snap = _snapshot([_dist(tmp_path, "boto3", "1.34.0")])
    assert snap.env_hash == hashlib.sha256(snap.requirements.encode()).hexdigest()


def test_invalid_arch_rejected(tmp_path):
    with pytest.raises(ValueError, match="amd64, arm64"):
        _snapshot([], "x86_64")


# ── build context and Dockerfile ──────────────────────────────────────────────


def test_build_context_for_git_and_local_packages(tmp_path):
    root = _project(tmp_path / "proj")
    wheel = tmp_path / "mylib-2.0-py3-none-any.whl"
    wheel.write_bytes(b"wheel")
    dists = [
        _dist(tmp_path / "s1", "adder", "0.1.0", {"url": root.as_uri(), "dir_info": {}}),
        _dist(tmp_path / "s2", "mylib", "2.0", {"url": wheel.as_uri(), "archive_info": {}}),
        _dist(
            tmp_path / "s3",
            "other",
            "1.0",
            {"url": "https://example.com/o.git", "vcs_info": {"vcs": "git", "commit_id": COMMIT}},
        ),
    ]
    snap = _snapshot(dists)
    ctx = tmp_path / "ctx"
    ctx.mkdir()
    dockerfile = write_build_context(snap, ctx)

    assert (ctx / "requirements.txt").read_text() == snap.requirements
    assert (ctx / "worker_entrypoint.py").exists()
    assert (ctx / "local" / "adder" / "pyproject.toml").exists()
    assert (ctx / "local" / "adder" / "adder" / "__init__.py").read_text() == "X = 1\n"
    assert not (ctx / "local" / "adder" / ".git").exists()
    assert not (ctx / "local" / "adder" / "dist").exists()
    assert not (ctx / "local" / "adder" / "myenv").exists()
    assert (ctx / "local" / wheel.name).read_bytes() == b"wheel"

    text = dockerfile.read_text()
    assert "apt-get install -y --no-install-recommends git" in text
    assert "COPY local/ ./local/" in text
    # git and the local packages are in place before pip install runs
    assert text.index("apt-get") < text.index("RUN pip install")
    assert text.index("COPY local/") < text.index("RUN pip install")


def test_dockerfile_for_index_only_environment():
    text = _render_dockerfile()
    assert "apt-get" not in text
    assert "COPY local/" not in text
    assert "{" not in text  # every placeholder filled


def test_template_file_matches_inline_template():
    """Dockerfile.worker (used from a checkout) and the inline fallback agree."""
    template_file = Path(env.__file__).parent.parent / "Dockerfile.worker"
    assert template_file.read_text() == _INLINE_TEMPLATE


# ── build_image and ensure_image ──────────────────────────────────────────────


def test_build_image_passes_arch():
    with patch("subprocess.run") as run:
        run.return_value = MagicMock(stdout="123.dkr.ecr.us-east-1.amazonaws.com/r:h\n")
        build_image("h", "/ctx/Dockerfile", "arm64")
    cmd = run.call_args[0][0]
    assert cmd[cmd.index("--arch") + 1] == "arm64"
    assert cmd[cmd.index("--env-hash") + 1] == "h"


def test_build_image_failure_raises_setup_error():
    with patch("subprocess.run", side_effect=subprocess.CalledProcessError(1, ["burst-core"])):
        with pytest.raises(BurstSetupError, match="exited with status 1"):
            build_image("h", "/ctx/Dockerfile")


def test_build_image_without_burst_core_raises_setup_error():
    with patch("subprocess.run", side_effect=FileNotFoundError("burst-core")):
        with pytest.raises(BurstSetupError, match="burst-core not found"):
            build_image("h", "/ctx/Dockerfile")


def _cfg() -> Config:
    return Config(
        region="us-east-1",
        s3_bucket="burst-us-east-1",
        ecr_base_uri="123456789012.dkr.ecr.us-east-1.amazonaws.com",
        execution_role_arn="arn:aws:iam::123:role/exec",
        task_role_arn="arn:aws:iam::123:role/task",
    )


def test_ensure_image_builds_git_install_for_arch(tmp_path):
    dist = _dist(
        tmp_path,
        "adder",
        "0.1.0",
        {
            "url": "https://github.com/scttfrdmn/adder",
            "vcs_info": {"vcs": "git", "commit_id": COMMIT},
        },
    )
    ecr = MagicMock()
    ecr.describe_images.side_effect = Exception("ImageNotFoundException")
    seen = {}

    def fake_build(env_hash, dockerfile_path, arch):
        ctx = Path(dockerfile_path).parent
        seen["requirements"] = (ctx / "requirements.txt").read_text()
        seen["dockerfile"] = Path(dockerfile_path).read_text()
        seen["arch"] = arch
        seen["hash"] = env_hash
        return f"uri:{env_hash}"

    with (
        patch.object(importlib.metadata, "distributions", return_value=[dist]),
        patch("boto3.client", return_value=ecr),
        patch("adder.env.build_image", side_effect=fake_build),
    ):
        uri = ensure_image(_cfg(), "arm64")

    assert seen["arch"] == "arm64"
    assert f"adder @ git+https://github.com/scttfrdmn/adder@{COMMIT}" in seen["requirements"]
    assert "adder==" not in seen["requirements"]
    assert "git" in seen["dockerfile"]
    assert seen["hash"] == hashlib.sha256(seen["requirements"].encode()).hexdigest()
    assert uri == f"uri:{seen['hash']}"
    ecr.describe_images.assert_called_once_with(
        repositoryName="burst-workers-python", imageIds=[{"imageTag": seen["hash"]}]
    )


def test_pool_builds_and_launches_its_arch(tmp_path, monkeypatch):
    from adder import Pool

    cfg = _cfg()
    with (
        patch("adder.pool.load_config", return_value=cfg),
        patch("adder.env.ensure_image", return_value="img") as ensure,
        patch("adder.session.Session.run", return_value=[2]) as run,
        patch("adder.session.Session.__init__", return_value=None) as init,
    ):
        assert Pool(arch="arm64").map([1], lambda x: x * 2) == [2]

    ensure.assert_called_once_with(cfg, "arm64")
    assert init.call_args.kwargs["arch"] == "arm64"
    run.assert_called_once()
