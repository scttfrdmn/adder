"""Pool — reusable cluster that amortizes worker startup across multiple map calls."""

from __future__ import annotations

from typing import Callable, Iterable, Literal, TypeVar

from .config import Config, load as load_config, resolve_options

T = TypeVar("T")
U = TypeVar("U")


class Pool:
    """Options, config and worker image shared by several map calls.

    The config and the worker image are looked up once; each map() still
    starts its own session with new ECS workers.

    Usage::

        pool = Pool(workers=20, cpu=4)
        results1 = pool.map(items1, fn1)
        results2 = pool.map(items2, fn2)
        pool.shutdown()
    """

    def __init__(
        self,
        workers: int | None = None,
        cpu: int | None = None,
        memory: str | None = None,
        backend: Literal["fargate", "ec2"] | None = None,
        spot: bool | None = None,
        region: str | None = None,
        arch: str = "amd64",
    ) -> None:
        # None: take the value from ~/.burst/config.json, else the default.
        self._workers = workers
        self._cpu = cpu
        self._memory = memory
        self._backend = backend
        self._spot = spot
        self._region = region
        self._arch = arch
        self._image_uri: str | None = None
        self._cfg: Config | None = None

    def _get_cfg_and_image(self) -> tuple[Config, str]:
        if self._cfg is None or self._image_uri is None:
            from .env import ensure_image

            cfg = load_config()
            if self._region:
                cfg.region = self._region
            cfg.validate()
            self._image_uri = ensure_image(cfg, self._arch)
            self._cfg = cfg
        return self._cfg, self._image_uri

    def map(
        self,
        items: Iterable[T],
        fn: Callable[[T], U],
        *,
        timeout: int | None = None,
        max_cost: float | None = None,
        cost_alert: float | None = None,
    ) -> list[U]:
        """Map fn over items, as a new session on new workers.

        Returns results in the same order as items. Empty input returns []
        without reading the config or calling AWS.
        """
        from .session import Session

        items = list(items)
        if not items:
            return []
        cfg, image_uri = self._get_cfg_and_image()
        opts = resolve_options(
            cfg,
            workers=self._workers,
            cpu=self._cpu,
            memory=self._memory,
            backend=self._backend,
            spot=self._spot,
            max_cost=max_cost,
            cost_alert=cost_alert,
        )
        sess = Session(
            cfg=cfg,
            workers=opts.workers,
            cpu=opts.cpu,
            memory_gb=opts.memory_gb,
            backend=opts.backend,
            spot=opts.spot,
            max_cost=opts.max_cost,
            cost_alert=opts.cost_alert,
            timeout=timeout,
            arch=self._arch,
        )
        return sess.run(items, fn, image_uri)  # type: ignore[return-value]

    def shutdown(self) -> None:
        """Forget the cached config and image URI."""
        self._cfg = None
        self._image_uri = None
