# API reference

Everything below is importable from `adder` unless the section says
otherwise. Signatures are copied from the source.

## `adder.map(items, fn, *, workers=10, cpu=2, memory="4GB", backend="fargate", spot=False, max_cost=None, cost_alert=None, timeout=None, region=None, arch="amd64")`

Runs `fn` over `items` on ECS Fargate workers and returns the results in
input order. Blocks until every chunk finishes. Note the argument order:
items first, function second.

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `items` | `Iterable[T]` | required | Inputs. Read into a list before anything is sent. |
| `fn` | `Callable[[T], U]` | required | Function applied to each item. Serialized with cloudpickle. |
| `workers` | `int` | `10` | Number of ECS tasks. The run uses `min(workers, len(items))` chunks, one task per chunk. |
| `cpu` | `int` | `2` | vCPUs per worker. The task definition gets `cpu * 1024` CPU units. |
| `memory` | `str` | `"4GB"` | Memory per worker, such as `"4GB"` or `"512MB"`. MB values are rounded down to whole GB (minimum 1 GB); a bare number is read as GB. |
| `backend` | `"fargate"` or `"ec2"` | `"fargate"` | Recorded in the session manifest. Workers launch on Fargate either way. |
| `spot` | `bool` | `False` | Launch with `launchType="FARGATE_SPOT"` instead of `"FARGATE"`. |
| `max_cost` | `float` or `None` | `None` | Raise `BurstCostLimitError` before launching if the estimated hourly cost (USD) is higher. |
| `cost_alert` | `float` or `None` | `None` | Print a warning if the estimated hourly cost (USD) is higher. |
| `timeout` | `int` or `None` | `None` | Seconds to wait, counted from session start. `None` waits indefinitely. |
| `region` | `str` or `None` | `None` | AWS region. `None` uses `region` from `~/.burst/config.json`. |
| `arch` | `str` | `"amd64"` | `"arm64"` sets the task's CPU architecture to `ARM64`; anything else gives `X86_64`. |

**Returns** `list[U]`, one result per item, in input order.

**Raises** `BurstPartialError` if any chunk fails, `BurstCostLimitError`,
`BurstTimeoutError`, `BurstSetupError` if the config is incomplete. See
[Errors](#errors).

The config file supplies the AWS resource names, the default `region` and
`fargate_quota_vcpu` (see [Architecture](architecture.md#quotas)). Its
`default_workers`, `default_cpu`, `default_memory_gb`, `backend`, `spot`,
`max_cost_per_job` and `cost_alert_threshold` fields don't change these
defaults.

!!! warning "arm64"
    The worker image is tagged with a hash of the installed packages only,
    and adder doesn't pass an architecture to `burst-core image build`.
    `arch="arm64"` changes the ECS task's CPU architecture, not the image's;
    the tasks only run if the image under that tag was built for arm64.

## `adder.map_tolerant(items, fn, *, workers=10, cpu=2, memory="4GB", backend="fargate", spot=False, max_cost=None, cost_alert=None, timeout=None, region=None, arch="amd64")`

Same parameters and behavior as `adder.map()`, but returns failures instead
of raising `BurstPartialError`.

**Returns** `tuple[list, list]`: `(results, errors)`. For a successful chunk,
each item contributes its result to `results` and `None` to `errors`. A
failed chunk contributes one `None` to `results` and its error text (the
worker's traceback) to `errors`. With an empty `items`, returns `([], [])`
without any AWS calls.

**Raises** `BurstCostLimitError`, `BurstTimeoutError`, `BurstSetupError`.

## `adder.CloudExecutor(workers=10, cpu=2, memory="4GB", backend="fargate", spot=False, max_cost=None, cost_alert=None, region=None, arch="amd64")`

A `concurrent.futures.Executor` that runs work on ECS Fargate. The parameters
mean the same as in `adder.map()`. The config is loaded on first use. Works
as a context manager.

### `CloudExecutor.map(fn, *iterables, timeout=None, chunksize=1)`

Runs `fn` over the items and returns an iterator over the results, in order.
With several iterables, items are zipped and `fn` is called as
`fn(*args)`. The whole batch runs before the iterator is returned.
`timeout` is in seconds. `chunksize` is accepted and ignored; chunking
follows `workers`.

**Raises** the same errors as `adder.map()`, and `RuntimeError` after
`shutdown()`.

### `CloudExecutor.submit(fn, /, *args, **kwargs)`

Runs `fn(*args, **kwargs)` on a background thread as a one-item session (one
ECS task) and returns a `concurrent.futures.Future`. Errors, including
`BurstPartialError` when the task fails, are set on the future. Raises
`RuntimeError` after `shutdown()`.

### `CloudExecutor.shutdown(wait=True, cancel_futures=False)`

Marks the executor as shut down so later `map()` and `submit()` calls raise
`RuntimeError`. It doesn't wait for or cancel running work; both arguments
are accepted and ignored.

## `adder.Pool(workers=10, cpu=2, memory="4GB", backend="fargate", spot=False, region=None)`

Holds worker settings across several `map()` calls. On the first `map()` it
loads and validates the config and resolves the worker image, then reuses
both. Each `map()` call launches a new set of ECS tasks. There is no `arch`
parameter; pool workers are `X86_64`.

### `Pool.map(items, fn, *, timeout=None, max_cost=None, cost_alert=None)`

Same as `adder.map()` with the pool's `workers`, `cpu`, `memory`, `backend`
and `spot`. Returns `list[U]` in input order and raises the same errors.

### `Pool.shutdown()`

Drops the cached config and image URI. The next `map()` loads them again.

## `AdderBackend(nesting_level=None, inner_max_num_threads=None, workers=10, cpu=2, memory="4GB", backend="fargate", spot=False, max_cost=None, region=None, **kwargs)`

The joblib backend, in `adder.joblib_backend`. `import adder` registers it
with `joblib.register_parallel_backend("adder", AdderBackend)`, so it is
selected with `parallel_backend("adder", ...)`; keyword arguments to
`parallel_backend` become these parameters. Other keyword arguments are
accepted and ignored.

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `workers` | `int` | `10` | `workers` of the underlying `CloudExecutor`, and the value of `n_jobs=-1`. |
| `cpu` | `int` | `2` | vCPUs per worker. |
| `memory` | `str` | `"4GB"` | Memory per worker. |
| `backend` | `str` | `"fargate"` | As in `adder.map()`. |
| `spot` | `bool` | `False` | As in `adder.map()`. |
| `max_cost` | `float` or `None` | `None` | As in `adder.map()`. |
| `region` | `str` or `None` | `None` | AWS region. |

`n_jobs=-1` maps to `workers`, other negative values to
`workers + 1 + n_jobs` (at least 1), and positive values pass through. Each
batch joblib dispatches goes to `CloudExecutor.submit()`, so it runs as its
own one-task session.

## `adder.session(workers=10, cpu=2, memory="4GB", backend="fargate", spot=False, region=None, detached=False)`

Loads the config, applies `region`, and returns
`DetachedSession(session_id="", cfg=cfg)`. The other parameters are accepted
and not used, and `DetachedSession` has no `submit()` method, so this
function doesn't start a session. Use `submit_detached` to start one.

## `submit_detached(items, fn, cfg, **kwargs)`

Starts a detached session and returns its session ID once the workers are
launched; the calling process can then exit. It lives in `adder.session` and
isn't re-exported from `adder`. Import it with
`from adder.session import submit_detached` (the attribute `adder.session`
is the function above, not the module).

| Parameter | Type | Default | Meaning |
| --- | --- | --- | --- |
| `items` | iterable | required | Inputs. |
| `fn` | callable | required | Function applied to each item. |
| `cfg` | `Config` | required | Usually `adder.config.load()`. Not validated here. |
| `workers` | `int` | `cfg.default_workers` | Requested workers. The session uses `min(workers, len(items))` chunks, one ECS task each. |
| `cpu` | `int` | `cfg.default_cpu` | vCPUs per worker. |
| `memory_gb` | `int` | `cfg.default_memory_gb` | Memory per worker in GB (an integer, not a string). |
| `backend` | `str` | `cfg.backend` | Recorded in the manifest. |
| `spot` | `bool` | `cfg.spot` | As in `adder.map()`. |
| `arch` | `str` | `"amd64"` | As in `adder.map()`. |

**Returns** the session ID, a `str` of the form `py-{yyyymmdd}-{8 hex}`.

It prints no cost lines and doesn't apply `max_cost`. When
`fargate_quota_vcpu` in the config allows fewer workers than chunks, it
launches in waves and returns only after launching the last wave.

## `adder.attach(session_id)`

Loads the config and returns a `DetachedSession` for an existing session ID.
Makes no AWS calls.

## `adder.DetachedSession(session_id, cfg)`

A handle on a session whose workers run independently of this process.

### `DetachedSession.session_id`

The session ID (read-only property).

### `DetachedSession.status()`

Reads `sessions/{session_id}/manifest.json` and returns a `SessionStatus`.
adder writes the manifest once, at submission, and doesn't update it, so the
values are those from submission unless another tool has rewritten the
manifest.

### `DetachedSession.collect(timeout=None, tolerant=False)`

Polls the chunks' status objects every 2 seconds until all are `done` or
`failed`, then returns the results in order. With `tolerant=True`, returns
`(results, errors)` in the `map_tolerant()` layout instead of raising
`BurstPartialError`. Doesn't delete anything.

**Raises** `BurstPartialError` (when `tolerant=False`) and
`BurstTimeoutError` when `timeout` seconds pass.

### `DetachedSession.cleanup()`

Deletes every S3 object under `sessions/{session_id}/`, manifest included.

## `SessionStatus`

A dataclass in `adder.session`, returned by `DetachedSession.status()` and
attached to `BurstTimeoutError`.

| Field | Type | Meaning |
| --- | --- | --- |
| `session_id` | `str` | Session ID. |
| `status` | `str` | `initializing`, `running`, `complete`, `failed` or `partial`. |
| `tasks_total` | `int` | Number of chunks. |
| `tasks_complete` | `int` | Chunks reported `done`. |
| `tasks_failed` | `int` | Chunks reported `failed`. |
| `workers_active` | `int` | Workers running. |
| `elapsed_seconds` | `float` | Seconds since start. |
| `cost_actual` | `float` | Cost so far (USD). |
| `cost_estimate` | `float` | Estimated cost per hour (USD). |

From `DetachedSession.status()` these come from the manifest. On a
`BurstTimeoutError` raised by `map()`, adder builds the status from the S3
status objects: `status` is `running`, `workers_active` is the number of
chunks not yet finished, and `cost_actual` is `0.0`.

## `adder.config.load()` and `adder.config.Config`

`load()` reads `~/.burst/config.json`, or the path in `BURST_CONFIG_PATH`,
and returns a `Config` dataclass. A missing file gives the defaults, and
keys that aren't `Config` fields are ignored. `Config.validate()` raises
`BurstSetupError` if `s3_bucket`, `ecs_cluster`, `ecr_base_uri`,
`execution_role_arn` or `task_role_arn` is empty. The fields are listed in
[Architecture](architecture.md#config-file).

## Errors

All adder errors subclass `adder.BurstError`, which subclasses `Exception`.
The names and attributes follow the error types in the
[burst-core contract](https://burst-core.dev/burst-core/architecture/).

| adder class | Raised by adder | Attributes |
| --- | --- | --- |
| `BurstPartialError` | Yes | `results`, `errors`, `failed_count`, `success_count` |
| `BurstCostLimitError` | Yes | `limit`, `estimated_cost`, `partial_results` |
| `BurstTimeoutError` | Yes | `session_id`, `timeout_seconds`, `status` |
| `BurstSetupError` | Yes | `step`, `cause`, `remediation` |
| `BurstQuotaError` | No; defined and exported only | `requested_workers`, `actual_workers`, `quota_name`, `quota_value` |

### `BurstPartialError(results, errors)`

Raised by `map()`, `CloudExecutor`, `Pool.map()` and
`DetachedSession.collect()` when at least one chunk fails. `results` and
`errors` use the `map_tolerant()` layout. `failed_count` is the number of
non-`None` entries in `errors` (one per failed chunk) and `success_count` the
number of non-`None` entries in `results`, so items whose result is `None`
aren't counted. The message is `"{failed_count} of {failed_count +
success_count} tasks failed"`.

### `BurstCostLimitError(limit, estimated, partial_results)`

Raised before any session is created or worker launched, when `max_cost` is
lower than the estimated hourly cost. `limit` is `max_cost`,
`estimated_cost` is the hourly estimate, and `partial_results` is always
`[]`.

### `BurstTimeoutError(session_id, timeout_seconds, status)`

Raised when `timeout` passes before every chunk finishes. `status` is a
`SessionStatus`. adder doesn't stop the ECS tasks or delete the session's S3
objects when it raises this.

### `BurstSetupError(step, cause, remediation)`

Raised by `Config.validate()`, with `step="config"`, when required config
fields are empty. `remediation` suggests running `adder setup` or
`burst-core setup`.

### `BurstQuotaError(requested, actual, quota_name, quota_value)`

Exported for parity with the other burst libraries but never raised. When
`fargate_quota_vcpu` limits the worker count, adder prints a warning and runs
with fewer workers instead.

### Other exceptions

Errors from boto3 and botocore propagate unchanged. If the image build
fails, `subprocess.CalledProcessError` from `burst-core image build`
propagates; if `burst-core` isn't on `PATH`, `FileNotFoundError` does.

## `adder.__version__`

The package version string, `"0.1.0"`.

## Command-line interface

Installing adder adds an `adder` command. Apart from `config` and `version`,
each command runs the matching `burst-core` command and exits with an error
if `burst-core` isn't found.

| Command | What it does |
| --- | --- |
| `adder setup [--region REGION] [--profile PROFILE]` | Runs `burst-core setup` with the same flags. |
| `adder status` | Runs `burst-core status`. |
| `adder session list` | Runs `burst-core session list`. |
| `adder session status SESSION_ID` | Runs `burst-core session status SESSION_ID`. |
| `adder session cleanup SESSION_ID [--force]` | Runs `burst-core session cleanup SESSION_ID [--force]`. |
| `adder config set KEY VALUE` | Sets a `Config` field in the config file. The value is converted to the field's type; for booleans, `true`, `1` and `yes` mean true. |
| `adder config show` | Prints the config as JSON. |
| `adder version` | Prints the adder version and, if found, the burst-core version. |
