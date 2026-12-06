# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Fixed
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
