"""adder — Cloud bursting for Python.

Drop-in replacement for ProcessPoolExecutor with transparent AWS ECS bursting.

Quick start::

    import adder

    results = adder.map(items, my_function, workers=50)

Or use the concurrent.futures interface::

    with adder.CloudExecutor(workers=50) as executor:
        results = list(executor.map(my_function, items))

Or as a joblib backend for scikit-learn::

    from joblib import parallel_backend
    import adder  # registers 'adder' backend

    with parallel_backend('adder', workers=50):
        grid_search.fit(X, y)
"""

from __future__ import annotations

from typing import Any

from ._version import __version__

from .map import map, map_tolerant
from .executor import CloudExecutor
from .pool import Pool
from .errors import (
    BurstError,
    BurstPartialError,
    BurstQuotaError,
    BurstCostLimitError,
    BurstTimeoutError,
    BurstSetupError,
)
from .session import DetachedSession, attach as _attach_impl

import joblib
from .joblib_backend import AdderBackend

joblib.register_parallel_backend("adder", AdderBackend)


def session(
    workers: int | None = None,
    cpu: int | None = None,
    memory: str | None = None,
    backend: str | None = None,
    spot: bool | None = None,
    region: str | None = None,
    detached: bool = True,
    arch: str = "amd64",
    max_cost: float | None = None,
    cost_alert: float | None = None,
    timeout: int | None = None,
) -> DetachedSession:
    """Create a DetachedSession with these options; start it with submit().

    The workers keep running after the calling process exits. Options left
    as None come from ~/.burst/config.json, as for map(). ``timeout`` is
    collect()'s default timeout in seconds. ``detached`` is accepted for
    compatibility; every session made here is detached.

    Usage::

        session = adder.session(workers=50)
        session_id = session.submit(items, fn)
        # Process can exit — job continues in AWS

        # Later, reattach:
        session = adder.attach(session_id)
        results = session.collect()
        session.cleanup()
    """
    from .config import load as load_config

    cfg = load_config()
    if region:
        cfg.region = region
    options: dict[str, Any] = {
        "workers": workers,
        "cpu": cpu,
        "memory": memory,
        "backend": backend,
        "spot": spot,
        "arch": arch,
        "max_cost": max_cost,
        "cost_alert": cost_alert,
        "timeout": timeout,
    }
    return DetachedSession(cfg=cfg, **{k: v for k, v in options.items() if v is not None})


def attach(session_id: str) -> DetachedSession:
    """Reattach to an existing detached session.

    Args:
        session_id: The session ID returned by DetachedSession.submit().

    Returns:
        A DetachedSession connected to the existing session.
    """
    return _attach_impl(session_id)


__all__ = [
    "map",
    "map_tolerant",
    "CloudExecutor",
    "Pool",
    "session",
    "attach",
    "DetachedSession",
    "BurstError",
    "BurstPartialError",
    "BurstQuotaError",
    "BurstCostLimitError",
    "BurstTimeoutError",
    "BurstSetupError",
    "__version__",
]
