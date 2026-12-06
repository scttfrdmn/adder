"""Session and DetachedSession — manages the full 7-step worker lifecycle."""

from __future__ import annotations

import concurrent.futures
import json
import secrets
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, TypeVar

import boto3
from botocore.config import Config as BotocoreConfig
from rich.progress import BarColumn, Progress, SpinnerColumn, TextColumn, TimeElapsedColumn

from . import cost as cost_mod
from ._version import __version__
from .config import Config, load as load_config, resolve_options
from .errors import (
    BurstCostLimitError,
    BurstError,
    BurstPartialError,
    BurstQuotaError,
    BurstTimeoutError,
)
from .serialize import deserialize_result, deserialize_task, serialize_task

T = TypeVar("T")
U = TypeVar("U")

_POLL_INTERVAL = 2.0  # seconds between S3 status polls
_WORKER_LOG_GROUP = "/burst/workers"  # CloudWatch Logs group created by burst-core setup


@dataclass
class SessionStatus:
    session_id: str
    status: str  # initializing|running|complete|failed|partial
    tasks_total: int
    tasks_complete: int
    tasks_failed: int
    workers_active: int
    elapsed_seconds: float
    cost_actual: float
    cost_estimate: float


def generate_session_id() -> str:
    """Generate a session ID in the format py-{yyyymmdd}-{random8hex}."""
    date_str = datetime.now(timezone.utc).strftime("%Y%m%d")
    rand_hex = secrets.token_hex(4)
    return f"py-{date_str}-{rand_hex}"


def _task_id(index: int) -> str:
    return f"task-{index:04d}"


def _task_key(session_id: str, task_index: int, ext: str) -> str:
    return f"sessions/{session_id}/tasks/{_task_id(task_index)}.{ext}"


def _manifest_key(session_id: str) -> str:
    return f"sessions/{session_id}/manifest.json"


# How often waiting asks ECS whether unfinished tasks' workers are alive.
_LIVENESS_INTERVAL = 15.0


def _is_terminal(status: str) -> bool:
    return status in ("done", "failed")


class _TaskWatcher:
    """Polls a session's .status objects and checks its workers' liveness.

    Every _LIVENESS_INTERVAL seconds it also asks ECS for the session's tasks
    (by task definition family). A task whose ECS task has stopped without
    writing a terminal status (image pull failure, a container that can't
    start, an OOM kill, a Spot interruption) is marked failed on the worker's
    behalf: .error gets the stop reason and .status "failed", so every reader
    sees the same state, as aji does. If ECS can't be queried (for example,
    no ecs:ListTasks permission), it warns once and relies on the status
    objects and the caller's timeout.

    ECS keeps stopped tasks for about an hour, so a worker that died longer
    ago than that can't be detected.
    """

    def __init__(self, s3: Any, ecs: Any, cfg: Config, session_id: str, chunk_count: int) -> None:
        self._s3 = s3
        self._ecs = ecs
        self._cfg = cfg
        self._session_id = session_id
        self.statuses = [""] * chunk_count
        self._last_liveness = time.monotonic()
        self._warned = False

    def poll(self, start: int = 0, end: int | None = None) -> None:
        """Re-read unfinished statuses in [start, end); check liveness when due."""
        end = len(self.statuses) if end is None else end
        self._refresh(start, end)
        due = time.monotonic() - self._last_liveness >= _LIVENESS_INTERVAL
        if due and not self.all_terminal(start, end):
            self.check_liveness(start, end)
            self._last_liveness = time.monotonic()

    def all_terminal(self, start: int = 0, end: int | None = None) -> bool:
        end = len(self.statuses) if end is None else end
        return all(_is_terminal(s) for s in self.statuses[start:end])

    def counts(self) -> tuple[int, int]:
        """(done, failed) as last read."""
        return self.statuses.count("done"), self.statuses.count("failed")

    def _read_status(self, index: int) -> str:
        key = _task_key(self._session_id, index, "status")
        resp = self._s3.get_object(Bucket=self._cfg.s3_bucket, Key=key)
        return resp["Body"].read().decode()

    def _refresh(self, start: int, end: int) -> None:
        for i in range(start, end):
            if _is_terminal(self.statuses[i]):
                continue
            try:
                self.statuses[i] = self._read_status(i)
            except Exception:
                pass  # no status yet

    def check_liveness(self, start: int = 0, end: int | None = None) -> None:
        """Mark unfinished tasks in [start, end) whose ECS tasks all stopped as failed."""
        end = len(self.statuses) if end is None else end
        try:
            by_task_id = self._session_tasks()
        except Exception as e:
            if not self._warned:
                cost_mod.print_warning(
                    f"Cannot check ECS task state ({e}); waiting on S3 status files only"
                )
                self._warned = True
            return

        for i in range(start, end):
            if _is_terminal(self.statuses[i]):
                continue
            tasks = by_task_id.get(_task_id(i), [])
            if not tasks or any(t.get("lastStatus") != "STOPPED" for t in tasks):
                continue  # not launched yet as far as ECS knows, or still alive
            # The worker may have written its final status just before it stopped.
            try:
                status = self._read_status(i)
            except Exception as e:
                if not _is_no_such_key(e):
                    continue  # can't tell; try again at the next check
                status = ""
            if _is_terminal(status):
                self.statuses[i] = status
                continue
            try:
                bucket = self._cfg.s3_bucket
                reason = _stopped_task_reason(tasks[-1])
                self._s3.put_object(
                    Bucket=bucket, Key=_task_key(self._session_id, i, "error"), Body=reason.encode()
                )
                self._s3.put_object(
                    Bucket=bucket, Key=_task_key(self._session_id, i, "status"), Body=b"failed"
                )
            except Exception:
                continue
            self.statuses[i] = "failed"

    def _session_tasks(self) -> dict[str, list[dict]]:
        """The session's ECS tasks (RUNNING or STOPPED), by BURST_TASK_ID."""
        cluster = self._cfg.ecs_cluster
        arns: list[str] = []
        for desired in ("RUNNING", "STOPPED"):
            kwargs: dict[str, Any] = {
                "cluster": cluster,
                "family": f"burst-{self._session_id}",
                "desiredStatus": desired,
            }
            while True:
                resp = self._ecs.list_tasks(**kwargs)
                arns.extend(a for a in resp.get("taskArns", []) if a not in arns)
                if not resp.get("nextToken"):
                    break
                kwargs["nextToken"] = resp["nextToken"]

        by_task_id: dict[str, list[dict]] = {}
        for i in range(0, len(arns), 100):  # DescribeTasks takes at most 100
            resp = self._ecs.describe_tasks(cluster=cluster, tasks=arns[i : i + 100])
            for task in resp.get("tasks", []):
                task_id = _burst_task_id(task)
                if task_id:
                    by_task_id.setdefault(task_id, []).append(task)
        return by_task_id


def _burst_task_id(task: dict) -> str:
    """The BURST_TASK_ID a task was launched with (its container override)."""
    for override in task.get("overrides", {}).get("containerOverrides", []):
        for var in override.get("environment", []):
            if var.get("name") == "BURST_TASK_ID":
                return var.get("value", "")
    return ""


def _stopped_task_reason(task: dict) -> str:
    """e.g. 'ECS task stopped: OutOfMemoryError: Container killed ... (exit 137)'."""
    detail = ""
    exit_code = None
    for container in task.get("containers", []):
        detail = detail or container.get("reason", "")
        if exit_code is None:
            exit_code = container.get("exitCode")
    detail = detail or task.get("stoppedReason", "") or task.get("stopCode", "")
    message = f"ECS task stopped: {detail or 'no reason reported'}"
    if exit_code is not None:
        message += f" (exit {exit_code})"
    return message


def _is_no_such_key(e: Exception) -> bool:
    code = getattr(e, "response", {}).get("Error", {}).get("Code", "")
    return code in ("NoSuchKey", "404")


def _chunk_items(items: list, n: int) -> list[list]:
    """Split items into n roughly equal chunks."""
    if not items:
        return []
    n = min(n, len(items))
    size, rem = divmod(len(items), n)
    chunks = []
    start = 0
    for i in range(n):
        end = start + size + (1 if i < rem else 0)
        chunks.append(items[start:end])
        start = end
    return chunks


def _boto3_client(service: str, region: str) -> Any:
    if service == "s3":
        return boto3.client(
            service,
            region_name=region,
            config=BotocoreConfig(s3={"addressing_style": "path"}),
        )
    return boto3.client(service, region_name=region)


def _download_results(
    s3: Any,
    bucket: str,
    session_id: str,
    chunk_count: int,
    chunk_sizes: list[int] | None = None,
) -> tuple[list, list[str | None]]:
    """Download every chunk's outcome and flatten it into item order.

    Returns (results, errors), one entry per item: a done chunk contributes
    its results with None errors; a failed chunk contributes None results and
    its error message for each of its items (ARCHITECTURE.md,
    BurstPartialError). The item count of a failed chunk comes from
    chunk_sizes, or else from its .task object.
    """

    def outcome(i: int) -> tuple[list, list[str | None]]:
        try:
            status = s3.get_object(Bucket=bucket, Key=_task_key(session_id, i, "status"))
            done = status["Body"].read().decode() == "done"
        except Exception:
            done = False
        if done:
            data = s3.get_object(Bucket=bucket, Key=_task_key(session_id, i, "result"))
            chunk_results = deserialize_result(data["Body"].read())
            return chunk_results, [None] * len(chunk_results)

        try:
            err = s3.get_object(Bucket=bucket, Key=_task_key(session_id, i, "error"))
            message = err["Body"].read().decode().strip() or f"Task {_task_id(i)} failed"
        except Exception:
            message = f"Task {_task_id(i)} failed with unknown error"
        if chunk_sizes is not None:
            n = chunk_sizes[i]
        else:
            n = _count_task_items(s3, bucket, session_id, i)
        return [None] * n, [message] * n

    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as pool:
        outcomes = list(pool.map(outcome, range(chunk_count)))

    results: list = []
    errors: list[str | None] = []
    for chunk_results, chunk_errors in outcomes:
        results.extend(chunk_results)
        errors.extend(chunk_errors)
    return results, errors


def _count_task_items(s3: Any, bucket: str, session_id: str, index: int) -> int:
    """Number of items in a task's .task object."""
    try:
        data = s3.get_object(Bucket=bucket, Key=_task_key(session_id, index, "task"))
        _fn, items = deserialize_task(data["Body"].read())
    except Exception as e:
        raise BurstError(
            f"Task {_task_id(index)} failed, and its items can't be counted "
            f"from its .task object: {e}"
        ) from e
    return len(items)


@dataclass
class _Launch:
    """A launched session, from Session._start to Session._finish."""

    session_id: str
    chunk_sizes: list[int]
    workers: int
    start_time: float
    manifest: dict
    task_def_arn: str | None
    s3: Any
    ecs: Any


def _env_hash(image_uri: str) -> str:
    """The manifest's env_hash: the worker image's tag, which is its env hash."""
    name = image_uri.rsplit("/", 1)[-1]
    return f"sha256:{name.rsplit(':', 1)[1]}" if ":" in name else ""


def _update_manifest(s3: Any, bucket: str, manifest: dict, **fields: Any) -> None:
    """Rewrite the manifest with fields changed. Errors are ignored, as in aji:
    the manifest records progress; it doesn't drive the session."""
    manifest.update(fields, updated_at=datetime.now(timezone.utc).isoformat())
    try:
        s3.put_object(
            Bucket=bucket,
            Key=_manifest_key(manifest["session_id"]),
            Body=json.dumps(manifest).encode(),
        )
    except Exception:
        pass


def _failed_chunks(errors: list, chunk_sizes: list[int]) -> int:
    """Number of chunks whose items failed (a failed chunk fails all its items)."""
    failed = 0
    offset = 0
    for size in chunk_sizes:
        if size and errors[offset] is not None:
            failed += 1
        offset += size
    return failed


def _deregister_task_definition(ecs: Any, task_def_arn: str | None) -> None:
    """Deregister a session's task definition (ARCHITECTURE.md step 7). Best effort."""
    if not task_def_arn:
        return
    try:
        ecs.deregister_task_definition(taskDefinition=task_def_arn)
    except Exception:
        pass


# Fargate vCPU quotas, as reported in BurstQuotaError.quota_name (same as aji).
_QUOTA_ON_DEMAND = ("L-3032A538", "Fargate On-Demand vCPU resource count")
_QUOTA_SPOT = ("L-36FBB829", "Fargate Spot vCPU resource count")


def _fargate_vcpu_quota(cfg: Config, spot: bool) -> tuple[str, float]:
    """Name and value of the Fargate vCPU quota that limits a job's workers.

    Reads the Spot quota for a Spot job, falling back to the on-demand quota,
    from Service Quotas. If neither can be read, uses fargate_quota_vcpu from
    the config. A value of 0 means unknown: no cap.
    """
    client = _boto3_client("service-quotas", cfg.region)
    for code, name in [_QUOTA_SPOT, _QUOTA_ON_DEMAND] if spot else [_QUOTA_ON_DEMAND]:
        try:
            resp = client.get_service_quota(ServiceCode="fargate", QuotaCode=code)
            value = resp["Quota"]["Value"]
        except Exception:
            continue
        if isinstance(value, (int, float)) and not isinstance(value, bool) and value > 0:
            return f"{name} ({code})", float(value)
    if cfg.fargate_quota_vcpu and cfg.fargate_quota_vcpu > 0:
        return "fargate_quota_vcpu (config)", float(cfg.fargate_quota_vcpu)
    return "", 0.0


def _workers_within_quota(requested: int, cpu: int, quota_name: str, quota_vcpu: float) -> int:
    """How many of the requested workers, at cpu vCPUs each, fit in the quota.

    A quota of 0 is unknown and allows all of them. Raises BurstQuotaError if
    not even one fits.
    """
    if quota_vcpu <= 0:
        return requested
    fit = int(quota_vcpu // cpu)
    if fit >= requested:
        return requested
    if fit < 1:
        raise BurstQuotaError(
            requested=requested, actual=0, quota_name=quota_name, quota_value=quota_vcpu
        )
    return fit


class Session:
    """Manages the full 7-step worker lifecycle synchronously."""

    def __init__(
        self,
        cfg: Config,
        workers: int,
        cpu: int,
        memory_gb: int,
        backend: str,
        spot: bool,
        max_cost: float | None,
        cost_alert: float | None,
        timeout: int | None,
        arch: str = "amd64",
    ) -> None:
        self._cfg = cfg
        self._workers = workers
        self._cpu = cpu
        self._memory_gb = memory_gb
        self._backend = backend
        self._spot = spot
        self._max_cost = max_cost
        self._cost_alert = cost_alert
        self._timeout = timeout
        self._arch = arch

    def run(
        self, items: list, fn: Callable, image_uri: str, tolerant: bool = False
    ) -> list | tuple[list, list]:
        """Run the whole lifecycle and return results in input order.

        With tolerant=True, return (results, errors) instead of raising
        BurstPartialError.
        """
        items = list(items)
        if not items:
            return ([], []) if tolerant else []
        return self._finish(self._start(items, fn, image_uri), tolerant)

    def submit(self, items: list, fn: Callable, image_uri: str) -> str:
        """Run steps 1-5 (through worker launch) and return the session ID.

        The workers keep running after the caller exits; collect with
        attach(session_id).collect().
        """
        items = list(items)
        if not items:
            raise ValueError("nothing to submit: items is empty")
        return self._start(items, fn, image_uri).session_id

    def _start(self, items: list, fn: Callable, image_uri: str) -> _Launch:
        """Check cost and quota, write the manifest and tasks, launch workers."""
        cfg = self._cfg

        # Cost and quota checks before anything is written to S3
        rate = cost_mod.estimate_cost_per_hour(self._cpu, self._memory_gb, self._workers)
        if self._max_cost is not None and rate > self._max_cost:
            raise BurstCostLimitError(limit=self._max_cost, estimated=rate, partial_results=[])
        quota_name, quota_vcpu = _fargate_vcpu_quota(cfg, self._spot)
        workers = _workers_within_quota(self._workers, self._cpu, quota_name, quota_vcpu)

        if workers < self._workers:
            cost_mod.print_quota_warning(
                self._workers, self._workers * self._cpu, workers, workers * self._cpu
            )
        if self._cost_alert is not None and rate > self._cost_alert:
            cost_mod.print_cost_alert(self._cost_alert)
        cost_mod.print_start(workers)
        cost_mod.print_cost_estimate(rate)

        chunks = _chunk_items(items, workers)
        cost_mod.print_processing(len(items), workers)
        cost_mod.print_chunks(len(chunks), len(items) // len(chunks))

        s3 = _boto3_client("s3", cfg.region)
        ecs = _boto3_client("ecs", cfg.region)
        session_id = generate_session_id()
        manifest = self._new_manifest(session_id, image_uri, workers, rate, len(chunks))
        s3.put_object(
            Bucket=cfg.s3_bucket,
            Key=_manifest_key(session_id),
            Body=json.dumps(manifest).encode(),
        )

        start_time = time.monotonic()
        try:
            for i, chunk in enumerate(chunks):
                s3.put_object(
                    Bucket=cfg.s3_bucket,
                    Key=_task_key(session_id, i, "task"),
                    Body=serialize_task(fn, chunk),
                )
            task_def_arn = self._launch_workers(ecs, s3, session_id, image_uri, len(chunks))
        except Exception:
            _update_manifest(s3, cfg.s3_bucket, manifest, status="failed")
            raise
        cost_mod.print_submitted(len(chunks))
        _update_manifest(s3, cfg.s3_bucket, manifest, status="running")

        return _Launch(
            session_id=session_id,
            chunk_sizes=[len(c) for c in chunks],
            workers=workers,
            start_time=start_time,
            manifest=manifest,
            task_def_arn=task_def_arn,
            s3=s3,
            ecs=ecs,
        )

    def _finish(self, launch: _Launch, tolerant: bool) -> list | tuple[list, list]:
        """Wait for the workers, collect, record the outcome and clean up.

        A BurstTimeoutError propagates with the session left as is: workers
        may still be running, and attach(session_id).collect() can finish it.
        """
        cfg = self._cfg
        chunk_count = len(launch.chunk_sizes)
        results, errors = self._collect(
            launch.s3,
            launch.session_id,
            chunk_count,
            launch.start_time,
            tolerant=True,
            chunk_sizes=launch.chunk_sizes,
        )

        elapsed = time.monotonic() - launch.start_time
        cost_mod.print_completed(f"{elapsed:.1f}s")
        actual_cost = cost_mod.estimate_cost(
            self._cpu, self._memory_gb, launch.workers, elapsed / 3600
        )
        cost_mod.print_actual_cost(actual_cost)

        failed_tasks = _failed_chunks(errors, launch.chunk_sizes)
        _update_manifest(
            launch.s3,
            cfg.s3_bucket,
            launch.manifest,
            status="complete",
            tasks_complete=chunk_count - failed_tasks,
            tasks_failed=failed_tasks,
            workers_active=0,
            elapsed_seconds=elapsed,
            cost_actual=actual_cost,
        )
        self._cleanup_tasks(launch.s3, launch.session_id, chunk_count)
        _deregister_task_definition(launch.ecs, launch.task_def_arn)

        if tolerant:
            return results, errors
        if any(e is not None for e in errors):
            raise BurstPartialError(results=results, errors=errors)
        return results

    def _new_manifest(
        self, session_id: str, image_uri: str, workers: int, rate: float, chunk_count: int
    ) -> dict:
        now = datetime.now(timezone.utc).isoformat()
        return {
            "session_id": session_id,
            "language": "python",
            "library_version": __version__,
            "env_hash": _env_hash(image_uri),
            "status": "initializing",
            "workers_requested": self._workers,
            "workers_actual": workers,
            "cpu": self._cpu,
            "memory_gb": self._memory_gb,
            "backend": self._backend,
            "spot": self._spot,
            "region": self._cfg.region,
            "cost_estimate_per_hour": rate,
            "task_count": chunk_count,
            "chunk_count": chunk_count,
            "created_at": now,
            "updated_at": now,
            "tasks_total": chunk_count,
            "tasks_complete": 0,
            "tasks_failed": 0,
            "workers_active": 0,
            "elapsed_seconds": 0.0,
            "cost_actual": 0.0,
        }

    def _launch_workers(
        self,
        ecs: Any,
        s3: Any,
        session_id: str,
        image_uri: str,
        chunk_count: int,
    ) -> str:
        """Register the session's task definition and run one task per chunk.

        Returns the task definition ARN.
        """
        cfg = self._cfg

        # Describe VPC subnets/security groups
        ec2 = _boto3_client("ec2", cfg.region)
        vpc_resp = ec2.describe_vpcs(Filters=[{"Name": "isDefault", "Values": ["true"]}])
        vpc_id = vpc_resp["Vpcs"][0]["VpcId"]
        subnets_resp = ec2.describe_subnets(Filters=[{"Name": "vpc-id", "Values": [vpc_id]}])
        subnet_ids = [s["SubnetId"] for s in subnets_resp["Subnets"]]
        sg_resp = ec2.describe_security_groups(
            Filters=[
                {"Name": "vpc-id", "Values": [vpc_id]},
                {"Name": "group-name", "Values": ["default"]},
            ]
        )
        sg_ids = [g["GroupId"] for g in sg_resp["SecurityGroups"]]

        # Register task definition
        task_def = {
            "family": f"burst-{session_id}",
            "taskRoleArn": cfg.task_role_arn,
            "executionRoleArn": cfg.execution_role_arn,
            "networkMode": "awsvpc",
            "requiresCompatibilities": ["FARGATE"],
            "cpu": str(self._cpu * 1024),
            "memory": str(self._memory_gb * 1024),
            "runtimePlatform": {
                "cpuArchitecture": "ARM64" if self._arch == "arm64" else "X86_64",
                "operatingSystemFamily": "LINUX",
            },
            "containerDefinitions": [
                {
                    "name": "burst-worker",
                    "image": image_uri,
                    "essential": True,
                    "environment": [
                        {"name": "BURST_SESSION_ID", "value": session_id},
                        {"name": "BURST_S3_BUCKET", "value": cfg.s3_bucket},
                        {"name": "BURST_REGION", "value": cfg.region},
                        {"name": "BURST_LANG", "value": "python"},
                    ],
                    # burst-core setup creates /burst/workers; the execution
                    # role may recreate it (awslogs-create-group) if deleted.
                    "logConfiguration": {
                        "logDriver": "awslogs",
                        "options": {
                            "awslogs-group": _WORKER_LOG_GROUP,
                            "awslogs-region": cfg.region,
                            "awslogs-stream-prefix": "burst",
                            "awslogs-create-group": "true",
                        },
                    },
                }
            ],
        }
        reg_resp = ecs.register_task_definition(**task_def)
        task_def_arn = reg_resp["taskDefinition"]["taskDefinitionArn"]

        # FARGATE_SPOT is a capacity provider (burst-core's cluster has it),
        # not a launch type; RunTask takes one or the other.
        capacity: dict[str, Any]
        if self._spot:
            capacity = {
                "capacityProviderStrategy": [{"capacityProvider": "FARGATE_SPOT", "weight": 1}]
            }
        else:
            capacity = {"launchType": "FARGATE"}

        # Wave-based launch if quota limits workers
        wave_size = chunk_count
        if self._cfg.fargate_quota_vcpu > 0:
            max_at_once = int(self._cfg.fargate_quota_vcpu // self._cpu)
            if max_at_once < chunk_count:
                wave_size = max_at_once

        launched = 0
        while launched < chunk_count:
            wave_end = min(launched + wave_size, chunk_count)
            for i in range(launched, wave_end):
                task_id = _task_id(i)
                resp = ecs.run_task(
                    cluster=cfg.ecs_cluster,
                    taskDefinition=task_def_arn,
                    **capacity,
                    networkConfiguration={
                        "awsvpcConfiguration": {
                            "subnets": subnet_ids,
                            "securityGroups": sg_ids,
                            "assignPublicIp": "ENABLED",
                        }
                    },
                    overrides={
                        "containerOverrides": [
                            {
                                "name": "burst-worker",
                                "environment": [
                                    {"name": "BURST_TASK_ID", "value": task_id},
                                ],
                            }
                        ]
                    },
                    tags=[{"key": "burst-session-id", "value": session_id}],
                )
                _check_run_task(resp, task_id)
            launched = wave_end
            # If more waves, wait for this wave to finish before launching next
            if launched < chunk_count:
                self._wait_wave(s3, session_id, launched - wave_size, launched)
        return task_def_arn

    def _wait_wave(self, s3: Any, session_id: str, start: int, end: int) -> None:
        """Poll until all tasks in [start, end) are in a terminal state."""
        cfg = self._cfg
        ecs = _boto3_client("ecs", cfg.region)
        watcher = _TaskWatcher(s3, ecs, cfg, session_id, end)
        while True:
            watcher.poll(start, end)
            if watcher.all_terminal(start, end):
                return
            time.sleep(_POLL_INTERVAL)

    def _collect(
        self,
        s3: Any,
        session_id: str,
        chunk_count: int,
        start_time: float,
        tolerant: bool = False,
        chunk_sizes: list[int] | None = None,
    ) -> list | tuple[list, list]:
        """Poll until all tasks complete, then download and assemble results.

        chunk_sizes gives each chunk's item count, so a chunk that failed as a
        whole fills its positions; without it the counts are read from the
        failed chunks' .task objects.
        """
        cfg = self._cfg
        deadline = start_time + self._timeout if self._timeout is not None else None

        with Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            TextColumn("{task.completed}/{task.total}"),
            TimeElapsedColumn(),
        ) as progress:
            task = progress.add_task("Collecting results", total=chunk_count)
            ecs = _boto3_client("ecs", cfg.region)
            watcher = _TaskWatcher(s3, ecs, cfg, session_id, chunk_count)

            while True:
                if deadline and time.monotonic() > deadline:
                    status = self._get_status(s3, session_id, chunk_count, start_time)
                    raise BurstTimeoutError(
                        session_id=session_id,
                        timeout_seconds=self._timeout,  # type: ignore[arg-type]
                        status=status,
                    )

                watcher.poll()
                done_count, failed_count = watcher.counts()
                progress.update(task, completed=done_count + failed_count)

                if watcher.all_terminal():
                    break

                time.sleep(_POLL_INTERVAL)

        results, errors = _download_results(s3, cfg.s3_bucket, session_id, chunk_count, chunk_sizes)
        if tolerant:
            return results, errors
        if any(e is not None for e in errors):
            raise BurstPartialError(results=results, errors=errors)
        return results

    def _count_statuses(self, s3: Any, session_id: str, chunk_count: int) -> tuple[int, int]:
        """Return (done_count, failed_count) across all tasks."""
        cfg = self._cfg
        done = 0
        failed = 0
        for i in range(chunk_count):
            key = _task_key(session_id, i, "status")
            try:
                resp = s3.get_object(Bucket=cfg.s3_bucket, Key=key)
                status = resp["Body"].read().decode()
                if status == "done":
                    done += 1
                elif status == "failed":
                    failed += 1
            except Exception:
                pass
        return done, failed

    def _get_status(
        self, s3: Any, session_id: str, chunk_count: int, start_time: float
    ) -> SessionStatus:
        done, failed = self._count_statuses(s3, session_id, chunk_count)
        elapsed = time.monotonic() - start_time
        return SessionStatus(
            session_id=session_id,
            status="running",
            tasks_total=chunk_count,
            tasks_complete=done,
            tasks_failed=failed,
            workers_active=chunk_count - done - failed,
            elapsed_seconds=elapsed,
            cost_actual=0.0,
            cost_estimate=cost_mod.estimate_cost_per_hour(
                self._cpu, self._memory_gb, self._workers
            ),
        )

    def _cleanup_tasks(self, s3: Any, session_id: str, chunk_count: int) -> None:
        """Delete task/result/status/error files (keep manifest)."""
        cfg = self._cfg
        for i in range(chunk_count):
            for ext in ("task", "result", "status", "error"):
                try:
                    s3.delete_object(Bucket=cfg.s3_bucket, Key=_task_key(session_id, i, ext))
                except Exception:
                    pass


class DetachedSession:
    """A session whose workers keep running after the calling process exits.

    Create one with adder.session(...) and start it with submit(items, fn),
    or reattach to a submitted one with adder.attach(session_id).
    """

    def __init__(self, session_id: str = "", cfg: Config | None = None, **options: Any) -> None:
        """options are the job's options for submit(): workers, cpu, memory,
        backend, spot, arch, max_cost, cost_alert. Unset ones come from the
        config file. timeout, if given, is collect()'s default timeout."""
        self._session_id = session_id
        self._cfg = cfg if cfg is not None else load_config()
        self._timeout: int | None = options.pop("timeout", None)
        self._options = options

    @property
    def session_id(self) -> str:
        return self._session_id

    def submit(self, items: list, fn: Callable) -> str:
        """Launch workers for fn over items and return the session ID.

        Runs steps 1-5 of the lifecycle (image, quota, manifest, tasks,
        launch), as map() does, then returns. The calling process can exit.
        """
        if self._session_id:
            raise RuntimeError(f"session {self._session_id} has already been submitted")
        self._session_id = submit_detached(items, fn, self._cfg, **self._options)
        return self._session_id

    def _require_submitted(self) -> None:
        if not self._session_id:
            raise RuntimeError("this session hasn't been submitted; call submit(items, fn) first")

    def _read_manifest(self, s3: Any) -> dict:
        resp = s3.get_object(Bucket=self._cfg.s3_bucket, Key=_manifest_key(self._session_id))
        return json.loads(resp["Body"].read())

    def status(self) -> SessionStatus:
        """Current status: the manifest, with task counts from the status objects.

        Once collect() has marked the session complete, the counts are the
        ones recorded in the manifest (cleanup() deletes the status objects).
        """
        self._require_submitted()
        s3 = _boto3_client("s3", self._cfg.region)
        data = self._read_manifest(s3)
        total = data.get("chunk_count", data.get("tasks_total", 0))
        state = data.get("status", "running")

        if state in ("initializing", "running"):
            watcher = _TaskWatcher(s3, None, self._cfg, self._session_id, total)
            watcher._refresh(0, total)  # status objects only; no ECS call
            done, failed = watcher.counts()
            active = total - done - failed
            elapsed = _seconds_since(data.get("created_at"))
        else:
            done = data.get("tasks_complete", 0)
            failed = data.get("tasks_failed", 0)
            active = 0
            elapsed = data.get("elapsed_seconds", 0.0)

        return SessionStatus(
            session_id=data["session_id"],
            status=state,
            tasks_total=total,
            tasks_complete=done,
            tasks_failed=failed,
            workers_active=active,
            elapsed_seconds=elapsed,
            cost_actual=data.get("cost_actual", 0.0),
            cost_estimate=data.get("cost_estimate_per_hour", 0.0),
        )

    def collect(
        self, timeout: int | None = None, tolerant: bool = False
    ) -> list | tuple[list, list]:
        """Block until all tasks complete, then return results in order.

        Marks the manifest complete. The session's objects stay in S3 until
        cleanup(). timeout defaults to the session's timeout option.
        """
        self._require_submitted()
        if timeout is None:
            timeout = self._timeout
        cfg = self._cfg
        s3 = _boto3_client("s3", cfg.region)
        manifest = self._read_manifest(s3)
        chunk_count = manifest["chunk_count"]

        deadline = time.monotonic() + timeout if timeout is not None else None

        with Progress(
            SpinnerColumn(),
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            TextColumn("{task.completed}/{task.total}"),
            TimeElapsedColumn(),
        ) as progress:
            ptask = progress.add_task("Collecting results", total=chunk_count)
            ecs = _boto3_client("ecs", cfg.region)
            watcher = _TaskWatcher(s3, ecs, cfg, self._session_id, chunk_count)

            while True:
                if deadline and time.monotonic() > deadline:
                    st = self.status()
                    raise BurstTimeoutError(
                        session_id=self._session_id,
                        timeout_seconds=timeout,  # type: ignore[arg-type]
                        status=st,
                    )

                watcher.poll()
                done, failed = watcher.counts()
                progress.update(ptask, completed=done + failed)
                if watcher.all_terminal():
                    break
                time.sleep(_POLL_INTERVAL)

        results, errors = _download_results(s3, cfg.s3_bucket, self._session_id, chunk_count)

        if manifest.get("status") != "complete":
            done, failed = watcher.counts()
            elapsed = _seconds_since(manifest.get("created_at"))
            cost = cost_mod.estimate_cost(
                manifest.get("cpu", 0),
                manifest.get("memory_gb", 0),
                manifest.get("workers_actual", 0),
                elapsed / 3600,
            )
            _update_manifest(
                s3,
                cfg.s3_bucket,
                manifest,
                status="complete",
                tasks_complete=done,
                tasks_failed=failed,
                workers_active=0,
                elapsed_seconds=elapsed,
                cost_actual=cost,
            )

        if tolerant:
            return results, errors
        if any(e is not None for e in errors):
            raise BurstPartialError(results=results, errors=errors)
        return results

    def cleanup(self) -> None:
        """Delete all S3 objects for this session and deregister its task definition."""
        self._require_submitted()
        cfg = self._cfg
        s3 = _boto3_client("s3", cfg.region)
        prefix = f"sessions/{self._session_id}/"
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=cfg.s3_bucket, Prefix=prefix):
            objects = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
            if objects:
                s3.delete_objects(Bucket=cfg.s3_bucket, Delete={"Objects": objects})

        ecs = _boto3_client("ecs", cfg.region)
        try:
            resp = ecs.list_task_definitions(
                familyPrefix=f"burst-{self._session_id}", status="ACTIVE"
            )
            arns = resp.get("taskDefinitionArns", [])
        except Exception:
            arns = []
        for arn in arns:
            _deregister_task_definition(ecs, arn)


def _seconds_since(iso_timestamp: str | None) -> float:
    if not iso_timestamp:
        return 0.0
    try:
        then = datetime.fromisoformat(iso_timestamp.replace("Z", "+00:00"))
    except ValueError:
        return 0.0
    return max(0.0, (datetime.now(timezone.utc) - then).total_seconds())


def _check_run_task(resp: dict, task_id: str) -> None:
    """Raise BurstSetupError if RunTask started no task."""
    from .errors import BurstSetupError

    failures = resp.get("failures") or []
    if resp.get("tasks") and not failures:
        return
    reason = "; ".join(
        f.get("reason", "unknown reason") + (f" ({f['detail']})" if f.get("detail") else "")
        for f in failures
    )
    raise BurstSetupError(
        step="run_task",
        cause=f"ECS didn't start worker {task_id}: {reason or 'RunTask returned no task'}",
        remediation="Check the ECS cluster, the default VPC's subnets and your Fargate quota.",
    )


def submit_detached(items: list, fn: Callable, cfg: Config, **kwargs: Any) -> str:
    """Start a detached session and return its ID.

    The calling process can exit after this returns. kwargs are the job's
    options: workers, cpu, memory (e.g. "4GB") or memory_gb, backend, spot,
    arch, max_cost, cost_alert. Unset ones come from the config file.
    """
    from .env import ensure_image

    items = list(items)
    if not items:
        raise ValueError("nothing to submit: items is empty")
    cfg.validate()
    memory = kwargs.get("memory")
    if memory is None and kwargs.get("memory_gb") is not None:
        memory = str(kwargs["memory_gb"])
    opts = resolve_options(
        cfg,
        workers=kwargs.get("workers"),
        cpu=kwargs.get("cpu"),
        memory=memory,
        backend=kwargs.get("backend"),
        spot=kwargs.get("spot"),
        max_cost=kwargs.get("max_cost"),
        cost_alert=kwargs.get("cost_alert"),
    )
    arch = kwargs.get("arch", "amd64")
    image_uri = ensure_image(cfg, arch)
    sess = Session(
        cfg,
        opts.workers,
        opts.cpu,
        opts.memory_gb,
        opts.backend,
        opts.spot,
        opts.max_cost,
        opts.cost_alert,
        None,
        arch=arch,
    )
    return sess.submit(items, fn, image_uri)


def attach(session_id: str, cfg: Config | None = None) -> DetachedSession:
    """Reattach to an existing detached session."""
    if cfg is None:
        cfg = load_config()
    return DetachedSession(session_id=session_id, cfg=cfg)
