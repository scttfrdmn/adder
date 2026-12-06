"""Config file read/write for ~/.burst/config.json."""

from __future__ import annotations

import json
import os
import stat
from dataclasses import asdict, dataclass
from pathlib import Path

_DEFAULT_CONFIG_PATH = Path.home() / ".burst" / "config.json"


def _config_path() -> Path:
    env = os.environ.get("BURST_CONFIG_PATH")
    if env:
        return Path(env)
    return _DEFAULT_CONFIG_PATH


@dataclass
class Config:
    region: str = "us-east-1"
    s3_bucket: str = ""
    ecs_cluster: str = "burst-cluster"
    ecr_base_uri: str = ""
    execution_role_arn: str = ""
    task_role_arn: str = ""
    default_cpu: int = 2
    default_memory_gb: int = 4
    default_workers: int = 10
    max_cost_per_job: float = 0.0
    cost_alert_threshold: float = 0.0
    backend: str = "fargate"
    spot: bool = False
    fargate_quota_vcpu: float = 0.0

    def validate(self) -> None:
        """Raise BurstSetupError if required fields are missing."""
        from .errors import BurstSetupError

        required = [
            "s3_bucket",
            "ecs_cluster",
            "ecr_base_uri",
            "execution_role_arn",
            "task_role_arn",
        ]
        missing = [f for f in required if not getattr(self, f)]
        if missing:
            raise BurstSetupError(
                step="config",
                cause=f"Missing required config fields: {', '.join(missing)}",
                remediation="Run `adder setup` or `burst-core setup` to provision AWS resources.",
            )


# Built-in defaults, used when neither the call nor the config file sets an option.
DEFAULT_WORKERS = 10
DEFAULT_CPU = 2
DEFAULT_MEMORY_GB = 4
DEFAULT_BACKEND = "fargate"


@dataclass(frozen=True)
class Options:
    """Per-job options after merging the call, the config file and the defaults."""

    workers: int
    cpu: int
    memory_gb: int
    backend: str
    spot: bool
    max_cost: float | None
    cost_alert: float | None


def parse_memory_gb(memory: str) -> int:
    """Parse memory string like '4GB' or '512MB' into GB (int, at least 1)."""
    memory = memory.strip().upper()
    if memory.endswith("GB"):
        return int(memory[:-2])
    if memory.endswith("MB"):
        return max(1, int(memory[:-2]) // 1024)
    # Assume GB if no unit
    return int(memory)


def resolve_options(
    cfg: Config,
    *,
    workers: int | None = None,
    cpu: int | None = None,
    memory: str | None = None,
    backend: str | None = None,
    spot: bool | None = None,
    max_cost: float | None = None,
    cost_alert: float | None = None,
) -> Options:
    """Merge per-call options over the config file over the built-in defaults.

    ARCHITECTURE.md: "All per-call options override config file values. Config
    file values override defaults." An option left as None takes the config
    value (default_workers, default_cpu, default_memory_gb, backend, spot,
    max_cost_per_job, cost_alert_threshold); a config limit of null or 0 is no
    limit. Raises ValueError if workers, cpu or memory isn't positive.
    """
    opts = Options(
        workers=workers if workers is not None else cfg.default_workers or DEFAULT_WORKERS,
        cpu=cpu if cpu is not None else cfg.default_cpu or DEFAULT_CPU,
        memory_gb=(
            parse_memory_gb(memory)
            if memory is not None
            else cfg.default_memory_gb or DEFAULT_MEMORY_GB
        ),
        backend=backend if backend is not None else cfg.backend or DEFAULT_BACKEND,
        spot=spot if spot is not None else bool(cfg.spot),
        max_cost=max_cost if max_cost is not None else (cfg.max_cost_per_job or None),
        cost_alert=cost_alert if cost_alert is not None else (cfg.cost_alert_threshold or None),
    )
    for name in ("workers", "cpu", "memory_gb"):
        value = getattr(opts, name)
        if not isinstance(value, int) or isinstance(value, bool) or value < 1:
            raise ValueError(f"{name} must be a whole number of at least 1, not {value!r}")
    return opts


def load() -> Config:
    """Load config from ~/.burst/config.json (or BURST_CONFIG_PATH)."""
    path = _config_path()
    if not path.exists():
        return Config()
    with open(path) as f:
        data = json.load(f)
    # Only set fields that exist in Config; ignore unknown keys
    valid_fields = {f.name for f in Config.__dataclass_fields__.values()}  # type: ignore[attr-defined]
    filtered = {k: v for k, v in data.items() if k in valid_fields}
    return Config(**filtered)


def save(cfg: Config) -> None:
    """Write config to ~/.burst/config.json with 0600 permissions."""
    path = _config_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    data = asdict(cfg)
    with open(path, "w") as f:
        json.dump(data, f, indent=2)
    os.chmod(path, stat.S_IRUSR | stat.S_IWUSR)
