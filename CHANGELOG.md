# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed
- Worker images install each package from where it was installed, using its PEP 610
  `direct_url.json`: a git URL at the installed commit, a copy of a local directory
  or of a wheel/sdist file, or the same version from PyPI. Before, every package was
  pinned as `name==version` from PyPI, so a git or local install of adder (whose
  `adder==0.1.0` resolves to PyPI's unrelated package) couldn't build an image (#22).
- `arch` reaches the image build: adder passes `--arch` to `burst-core image build`
  (needs burst-core 0.4.2 or later), and the image tag covers the architecture and
  the Python version, so amd64 and arm64 images no longer share a tag. `Pool` takes
  `arch` (#26).
- A failed `burst-core image build` raises `BurstSetupError`, and burst-core's build
  output is shown instead of captured.
- Workers log to `/burst/workers`, the CloudWatch Logs group `burst-core setup` creates,
  with `awslogs-create-group`. The task definition named `/ecs/burst`, which nothing
  creates, so on AWS the awslogs driver stopped every worker before it started (#23).
- A chunk that fails as a whole now gives one `None` result and one copy of its error
  for each of its items, in `map_tolerant()`, `BurstPartialError` and
  `DetachedSession.collect()`. It gave a single `None`, so with multi-item chunks the
  lists were shorter than the input and later results sat at the wrong positions.
  `BurstPartialError.success_count` counts the items without an error, including
  those whose function returned `None` (#24).
- A worker whose ECS task stops without writing a status (image pull failure, a
  container that can't start, an OOM kill, a Spot interruption) no longer leaves
  `map()`, `map_tolerant()`, `Pool.map()` or `DetachedSession.collect()` waiting until
  `timeout`. Every 15 seconds adder asks ECS for the session's tasks and marks such a
  task failed, writing its `.error` (the stop reason) and status `failed`, as aji does.
  This needs `ecs:ListTasks` and `ecs:DescribeTasks`; without them adder warns once and
  waits on the status files. A RunTask call that starts no task raises
  `BurstSetupError` (#25).
- `spot=True` launches workers with the `FARGATE_SPOT` capacity provider. It passed
  `launchType="FARGATE_SPOT"`, which isn't a launch type, so ECS would reject every
  RunTask call (#27).
- `map()`, `map_tolerant()`, `CloudExecutor`, `Pool` and the joblib backend take unset
  options from `~/.burst/config.json` (`default_workers`, `default_cpu`,
  `default_memory_gb`, `backend`, `spot`, `max_cost_per_job`, `cost_alert_threshold`),
  then the built-in defaults; per-call values win. Non-positive `workers`, `cpu` or
  memory raise `ValueError` before any AWS call (#31).
- The session manifest has `env_hash` (`sha256:` + the image tag) and moves from
  `initializing` to `running` after launch and to `complete` after collection, with
  `cost_actual`, `tasks_complete`, `tasks_failed` and `elapsed_seconds`; `failed` if
  the launch fails (#32).
- After collection, including a partial failure, adder deletes the task objects and
  deregisters the session's task definition. After a timeout both stay, so the
  session can still be collected with `attach()`. `map_tolerant()` runs the same code
  as `map()` instead of a copy (#28).
- The Fargate vCPU quota comes from Service Quotas (on-demand, or Spot for `spot=True`),
  falling back to `fargate_quota_vcpu` in the config. A quota that fits fewer workers
  warns and uses fewer; one that fits none raises `BurstQuotaError` before anything is
  written. It crashed with `ZeroDivisionError` (#33).
- `map([])`, `CloudExecutor.map()` and `Pool.map()` on empty input return `[]` without
  reading the config or calling AWS (#37).
- Detached sessions work as documented: `adder.session(...)` keeps its options
  (unset ones come from the config file; `timeout` is `collect()`'s default) and
  `DetachedSession.submit(items, fn)` starts the session through the same code as
  `map()` and returns its ID. `adder.session()` ignored every option but `region`,
  and `submit()` didn't exist. While the session runs, `status()` counts the `done`
  and `failed` status objects, as aji does; the manifest's counts never changed.
  `collect()` marks the manifest complete, `cleanup()` also deregisters the task
  definition, and using a session before `submit()` raises a clear error (#29).
- The console output matches the contract's cost reporting format: `✓ Submitted` and
  `✓ Completed` use U+2713 (they printed ✅), a `⏳ Progress: {done}/{total} tasks
  ({elapsed} elapsed)` line is printed each time the count of finished tasks changes
  instead of a progress bar, a blank line precedes `✓ Completed`, and durations are
  formatted as aji does (`15.3s`, `2m 4.5s`). The lines are plain text on stderr, so
  long warnings are no longer wrapped to the terminal width (#35).
- The README and docstrings match the source: `Pool` shares options, the config and the
  worker image, not workers (each `pool.map()` starts new ECS workers); `cpu` is a whole
  number of vCPUs; `arch`, `map_tolerant()` and `BurstQuotaError` are documented as they
  behave (#36).
- The version is 0.2.0, matching the v0.2.0 tag and release: `pyproject.toml`,
  `adder.__version__` (`adder version`) and the manifests' `library_version` said
  0.1.0. The manifests now use `adder.__version__` (#38).

## [0.2.0] - 2026-06-07

### Added
- `adder.map_tolerant()`: returns `(results, errors)` instead of raising `BurstPartialError`
- `arch` option (`"amd64"` or `"arm64"`) for `map()`, `map_tolerant()` and `CloudExecutor`:
  the task definition's CPU architecture, for Graviton workers

### Fixed
- S3 uses path-style addressing
- The joblib backend's `configure()` returns an int, as joblib expects

### Changed
- Development and CI use uv instead of hatch; integration tests run against substrate,
  or real AWS with `BURST_USE_REAL_AWS=1`

## [0.1.0] - 2026-03-27

### Added
- `adder.map()`: synchronous cloud map — distributes items across AWS ECS Fargate workers, returns results in original order
- `CloudExecutor`: `concurrent.futures.Executor` drop-in replacement for `ProcessPoolExecutor`
- `Pool`: reusable cluster that provisions workers once across multiple map calls
- `DetachedSession`: long-running sessions that survive process exit; reattach with `adder.attach(session_id)`
- joblib backend (`AdderBackend`): registered as `'adder'`; enables transparent cloud bursting for scikit-learn and any joblib-using library
- `adder/session.py`: full 7-step worker lifecycle (env snapshot → container build → session init → task decomposition → worker launch → execution → collection)
- `adder/serialize.py`: cloudpickle-based task/result serialization; handles lambdas, closures, interactively-defined functions
- `adder/worker.py`: self-contained ECS worker entrypoint (no adder package required in container)
- `adder/env.py`: environment snapshot via `importlib.metadata`, Docker image management via `burst-core`
- `adder/config.py`: `Config` dataclass reading/writing `~/.burst/config.json` (respects `BURST_CONFIG_PATH` env var)
- `adder/cost.py`: Fargate cost estimation and exact display format from ARCHITECTURE.md
- `adder/errors.py`: `BurstError` hierarchy — `BurstPartialError`, `BurstQuotaError`, `BurstCostLimitError`, `BurstTimeoutError`, `BurstSetupError`
- `adder/cli.py`: `adder` CLI — `setup`, `status`, `session list/status/cleanup`, `config set/show`, `version`
- Unit tests: moto-based, covering serialization, errors, config, cost, env, session lifecycle, executor, joblib backend
- Integration tests: substrate-based, covering full orchestration with S3 (worker completion simulated)

[Unreleased]: https://github.com/scttfrdmn/adder/compare/v0.2.0...HEAD
[0.2.0]: https://github.com/scttfrdmn/adder/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/scttfrdmn/adder/releases/tag/v0.1.0
