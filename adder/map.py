"""adder.map() — the primary user-facing API for cloud bursting."""

from __future__ import annotations

from typing import Callable, Iterable, Literal, TypeVar

from .config import parse_memory_gb
from .executor import CloudExecutor

T = TypeVar("T")
U = TypeVar("U")

# Kept for callers of the old private name.
_parse_memory_gb = parse_memory_gb


def map(
    items: Iterable[T],
    fn: Callable[[T], U],
    *,
    workers: int | None = None,
    cpu: int | None = None,
    memory: str | None = None,
    backend: Literal["fargate", "ec2"] | None = None,
    spot: bool | None = None,
    max_cost: float | None = None,
    cost_alert: float | None = None,
    timeout: int | None = None,
    region: str | None = None,
    arch: str = "amd64",
) -> list[U]:
    """Distribute items across AWS ECS workers and collect results.

    Synchronous — blocks until all tasks complete or an error occurs.
    Returns results in the same order as the input items. Options left as
    None take their value from ~/.burst/config.json (default_workers,
    default_cpu, default_memory_gb, backend, spot, max_cost_per_job,
    cost_alert_threshold), else the defaults shown.

    Args:
        items: Input items to process.
        fn: Function to apply to each item.
        workers: Number of parallel ECS workers (default 10).
        cpu: Whole vCPUs per worker: 1, 2, 4, 8 or 16 (default 2). Fractional
            Fargate sizes (0.25, 0.5) are not supported.
        memory: Memory per worker (e.g. "4GB", "512MB"; default "4GB").
        backend: "fargate" (serverless) or "ec2" (default "fargate").
        spot: Use Fargate Spot for ~70% cost savings (with interruption risk).
        max_cost: Refuse to start if the estimated hourly cost exceeds this USD amount.
        cost_alert: Print warning if the estimated hourly cost exceeds this USD amount.
        timeout: Maximum seconds to wait for completion.
        region: AWS region (defaults to ~/.burst/config.json value).
        arch: Worker CPU architecture, "amd64" or "arm64" (Graviton); the worker
            image is built for it.

    Returns:
        List of results in the same order as items.

    Raises:
        BurstPartialError: If some items fail.
        BurstCostLimitError: If max_cost is exceeded.
        BurstQuotaError: If the Fargate vCPU quota fits no worker. When it fits
            fewer workers than requested, map() warns and uses fewer.
        BurstTimeoutError: If timeout is exceeded.
        BurstSetupError: If AWS configuration is missing (run `adder setup`).
    """
    with CloudExecutor(
        workers=workers,
        cpu=cpu,
        memory=memory,
        backend=backend,
        spot=spot,
        max_cost=max_cost,
        cost_alert=cost_alert,
        region=region,
        arch=arch,
    ) as executor:
        return list(executor.map(fn, items, timeout=float(timeout) if timeout else None))


def map_tolerant(
    items: Iterable[T],
    fn: Callable[[T], U],
    *,
    workers: int | None = None,
    cpu: int | None = None,
    memory: str | None = None,
    backend: Literal["fargate", "ec2"] | None = None,
    spot: bool | None = None,
    max_cost: float | None = None,
    cost_alert: float | None = None,
    timeout: int | None = None,
    region: str | None = None,
    arch: str = "amd64",
) -> tuple[list, list]:
    """Distribute items across AWS ECS workers, returning (results, errors).

    Like map() but never raises BurstPartialError. results[i] is None where
    item i failed; errors[i] is an error message string or None on success.
    Options as for map().

    Returns:
        Tuple of (results, errors). results[i] is the return value of fn(items[i])
        or None if the item failed. errors[i] is None on success or an error
        message string on failure.

    Raises:
        BurstCostLimitError: If max_cost is exceeded.
        BurstQuotaError: If the Fargate vCPU quota fits no worker.
        BurstTimeoutError: If timeout is exceeded.
        BurstSetupError: If AWS configuration is missing (run `adder setup`).
    """
    executor = CloudExecutor(
        workers=workers,
        cpu=cpu,
        memory=memory,
        backend=backend,
        spot=spot,
        max_cost=max_cost,
        cost_alert=cost_alert,
        region=region,
        arch=arch,
    )
    results, errors = executor._run_batch(
        list(items), fn, timeout=float(timeout) if timeout else None, tolerant=True
    )
    return results, errors
