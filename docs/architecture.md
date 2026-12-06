# Architecture

This page describes how adder implements the burst-core contract, from the
adder source. The full contract that every burst library shares (S3 layout,
manifest, status values, error types, cost format, config file) is at
[burst-core.dev/burst-core/architecture](https://burst-core.dev/burst-core/architecture/).

## Lifecycle of a `map()` call

`adder.map()`, `CloudExecutor`, `Pool.map()` and `adder.map_tolerant()` all
run the same steps:

1. Load `~/.burst/config.json` and check the required fields
   (`BurstSetupError` if any is empty).
2. Find or build the worker image for the local environment
   ([Worker image](#worker-image)).
3. Compute the hourly cost estimate and print the start and estimate lines.
   Print the alert line if `cost_alert` is exceeded; raise
   `BurstCostLimitError` if `max_cost` is exceeded.
4. Generate a session ID, `py-{yyyymmdd}-{8 hex}` (UTC date, 4 random bytes).
5. Cap the worker count by `fargate_quota_vcpu` ([Quotas](#quotas)).
6. Split the items into `min(workers, len(items))` chunks. Sizes differ by at
   most one, and the first chunks take the extra items.
7. Write the session manifest, then one `.task` object per chunk.
8. Register an ECS task definition and call `RunTask` once per chunk.
9. Poll every chunk's `.status` object every 2 seconds until all are `done`
   or `failed`, or until `timeout` passes.
10. Download the `.result` and `.error` objects on 20 threads and reassemble
    the results in chunk order.
11. Print the completion and actual-cost lines and delete the chunks'
    `.task`, `.result`, `.status` and `.error` objects, keeping the manifest.

`map()` raises `BurstPartialError` at step 10 if any chunk failed, and
`BurstTimeoutError` at step 9. In both cases step 11 doesn't run: no
completion lines are printed and the task objects stay in S3.
`map_tolerant()` returns at step 11 instead of raising for failed chunks.

## Serialization

| Object | Format | Contents |
| --- | --- | --- |
| Task | cloudpickle | `{"fn": fn, "items": [...chunk...], "python_version": (major, minor, micro)}` |
| Result | cloudpickle | The list of `fn(item)` values for the chunk, in order |
| Error | UTF-8 text | The worker's Python traceback |
| Status | UTF-8 text | `running`, `done` or `failed` |

The worker doesn't check `python_version`. The worker image uses the local
interpreter's major and minor version, so the client and worker normally
match.

## S3 keys

Every object is in the bucket named by `s3_bucket` in the config file. The
client uses path-style S3 addressing.

| Key | Written by | Read by |
| --- | --- | --- |
| `sessions/{session-id}/manifest.json` | client, once at submission | `DetachedSession.status()`, `DetachedSession.collect()` |
| `sessions/{session-id}/tasks/task-NNNN.task` | client | worker |
| `sessions/{session-id}/tasks/task-NNNN.status` | worker | client (polling) |
| `sessions/{session-id}/tasks/task-NNNN.result` | worker, on success | client |
| `sessions/{session-id}/tasks/task-NNNN.error` | worker, on failure | client |

Task IDs are zero-padded to four digits: `task-0000`, `task-0001`, and so
on, one per chunk.

## Session manifest

adder writes the manifest before uploading any task. For 100 items on 10
workers at the defaults it looks like this:

```json
{
  "session_id": "py-20261206-1a2b3c4d",
  "language": "python",
  "library_version": "0.1.0",
  "status": "initializing",
  "workers_requested": 10,
  "workers_actual": 10,
  "cpu": 2,
  "memory_gb": 4,
  "backend": "fargate",
  "spot": false,
  "region": "us-east-1",
  "cost_estimate_per_hour": 0.9874,
  "task_count": 10,
  "chunk_count": 10,
  "created_at": "2026-12-06T18:00:00.512345+00:00",
  "updated_at": "2026-12-06T18:00:00.512345+00:00",
  "tasks_total": 10,
  "tasks_complete": 0,
  "tasks_failed": 0,
  "workers_active": 0,
  "cost_actual": 0.0
}
```

`task_count`, `chunk_count` and `tasks_total` are all the number of chunks.
`workers_actual` is the worker count after the quota cap (for
`submit_detached`, the number of chunks). Neither the client nor the worker
updates the manifest after this, so `status` stays `initializing` and the
counters stay at zero. `DetachedSession.collect()` reads `chunk_count` from
it.

## ECS launch

adder registers one task definition per session:

| Setting | Value |
| --- | --- |
| Family | `burst-{session-id}` |
| Roles | `task_role_arn` and `execution_role_arn` from the config |
| Network mode | `awsvpc` |
| Compatibility | `FARGATE` |
| CPU and memory | `cpu * 1024` CPU units, `memory_gb * 1024` MiB |
| Runtime platform | `LINUX`, `ARM64` when `arch="arm64"`, otherwise `X86_64` |
| Container | `burst-worker`, the image from [Worker image](#worker-image) |
| Environment | `BURST_SESSION_ID`, `BURST_S3_BUCKET`, `BURST_REGION`, `BURST_LANG=python` |
| Logs | `awslogs`, group `/ecs/burst`, stream prefix `burst` |

It then calls `RunTask` once per chunk on the `ecs_cluster` cluster, with
`launchType` `FARGATE` (or `FARGATE_SPOT` when `spot=True`), all subnets of
the region's default VPC, that VPC's `default` security group, a public IP,
a `BURST_TASK_ID` container override and a `burst-session-id` tag. The
`backend` option is only recorded in the manifest. Task definitions aren't
deregistered afterwards.

## Worker mode

The worker entrypoint is `adder/worker.py`, copied into the image as
`worker_entrypoint.py`. It doesn't import adder; it needs only boto3 and
cloudpickle, which are in the image because adder depends on them. Each ECS
task:

1. Reads `BURST_SESSION_ID`, `BURST_TASK_ID`, `BURST_S3_BUCKET` and
   `BURST_REGION`.
2. Writes `running` to its `.status` object.
3. Downloads and unpickles its `.task` object.
4. Calls `fn(item)` for each item in the chunk, in order.
5. On success, writes the pickled result list to `.result`, then `done` to
   `.status`.
6. On any exception, writes the traceback to `.error`, then `failed` to
   `.status`, and exits with status 1.

A worker that stops before step 5 or 6 (for example, because the container
can't start) leaves no terminal status. adder doesn't query ECS for stopped
tasks, so the client waits until `timeout`.

## Worker image

`ensure_image()` in `adder/env.py` runs before every session (once per `Pool`):

1. Snapshot the environment: every installed distribution reported by
   `importlib.metadata`, as `name==version`, sorted, one per line. It leaves
   out `pip`, `setuptools`, `wheel`, `pkg-resources`, `pkg_resources`,
   `distribute`, `packaging`, `hatchling`, `hatch` and `hatch-vcs`.
2. Hash the snapshot with SHA-256. The hex digest is the image tag.
3. Look for that tag in the ECR repository `burst-workers-python`. If it is
   there, use `{ecr_base_uri}/burst-workers-python:{hash}`.
4. Otherwise, write `requirements.txt`, a Dockerfile and
   `worker_entrypoint.py` to a temporary directory and run
   `burst-core image build --lang python --env-hash {hash} --dockerfile {dir}/Dockerfile`.
   burst-core builds and pushes the image and prints its URI on stdout,
   which adder uses.

The Dockerfile, with `{python_version}` replaced by the local `major.minor`:

```dockerfile
FROM python:{python_version}-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY worker_entrypoint.py .
ENV PYTHONUNBUFFERED=1
CMD ["python", "worker_entrypoint.py"]
```

Consequences of this design:

- The image contains the pinned packages and the entrypoint, nothing else.
  Local modules that aren't installed as packages aren't in it.
- `pip install` in the image fetches every pinned version from PyPI. Packages
  installed from git or a local path, including adder itself today
  (`adder==0.1.0` isn't on PyPI), make the build fail.
- The hash covers the package list only. It doesn't include the Python
  version or the CPU architecture, and adder doesn't pass `--arch` to
  `burst-core image build`.

## Config file

adder reads `~/.burst/config.json`, or the file named by the
`BURST_CONFIG_PATH` environment variable. A missing file gives the defaults
below, and keys that aren't listed are ignored.

| Field | adder default | How adder uses it |
| --- | --- | --- |
| `region` | `"us-east-1"` | Region when a call doesn't pass `region` |
| `s3_bucket` | `""` | Required. Bucket for all session objects |
| `ecs_cluster` | `"burst-cluster"` | Required. Cluster for `RunTask` |
| `ecr_base_uri` | `""` | Required. Prefix of the image URI |
| `execution_role_arn` | `""` | Required. Task definition execution role |
| `task_role_arn` | `""` | Required. Task definition task role |
| `default_cpu` | `2` | `submit_detached` default only |
| `default_memory_gb` | `4` | `submit_detached` default only |
| `default_workers` | `10` | `submit_detached` default only |
| `backend` | `"fargate"` | `submit_detached` default only |
| `spot` | `false` | `submit_detached` default only |
| `max_cost_per_job` | `0.0` | Not used |
| `cost_alert_threshold` | `0.0` | Not used |
| `fargate_quota_vcpu` | `0.0` | Worker cap, see [Quotas](#quotas) |

`adder config set KEY VALUE` writes the whole file back with these fields
only, mode `0600`; any other keys in the file are dropped.

## Quotas

adder doesn't call Service Quotas. When `fargate_quota_vcpu` in the config is
greater than zero, it allows at most `floor(fargate_quota_vcpu / cpu)`
workers. If that is fewer than requested, `map()` and the other synchronous
calls print the two quota warning lines and run with the smaller number.
`submit_detached` doesn't reduce the worker count; it launches the tasks in
waves of that size, waiting for each wave to finish before launching the
next.

## Differences from the contract

From the adder source, compared with the burst-core contract:

- The manifest isn't updated after submission (no final `status` or cost),
  and it has no `env_hash` field. `task_count` is the number of chunks.
- ECS task definitions aren't deregistered after collection.
- `BurstQuotaError` is never raised; the worker count is reduced instead.
- Config file defaults (`default_workers`, `default_cpu`,
  `default_memory_gb`, `backend`, `spot`, `max_cost_per_job`,
  `cost_alert_threshold`) don't apply to `map()`, `CloudExecutor` or
  `Pool`.
- Progress shows as a rich progress bar labelled "Collecting results", not
  the contract's `Progress: {done}/{total} tasks` line.
- Workers that stop without writing a status aren't detected; only
  `timeout` ends the wait.

Open issues are on [GitHub](https://github.com/scttfrdmn/adder/issues).
