"""A worker whose ECS task stops without writing a status fails its chunk
instead of hanging the wait, and RunTask failures raise (#25)."""

from __future__ import annotations

import importlib
import time
from unittest.mock import MagicMock, patch

import boto3
import cloudpickle
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

from adder.config import Config
from adder.errors import BurstSetupError
from adder.serialize import serialize_task
from adder.session import Session, _task_key, _TaskWatcher

# adder.session the module (the adder package exports a session() function)
session_mod = importlib.import_module("adder.session")

SESSION_ID = "py-20261206-0dead0ff"


def _cfg() -> Config:
    return Config(
        region="us-east-1",
        s3_bucket="burst-us-east-1",
        ecs_cluster="burst-cluster",
        ecr_base_uri="123456789012.dkr.ecr.us-east-1.amazonaws.com",
        execution_role_arn="arn:aws:iam::123456789012:role/burst-execution-role",
        task_role_arn="arn:aws:iam::123456789012:role/burst-task-role",
    )


def _ecs_task(task_id: str, last_status: str, **fields) -> dict:
    """An ECS DescribeTasks entry for a worker launched with BURST_TASK_ID=task_id."""
    return {
        "taskArn": f"arn:aws:ecs:us-east-1:123456789012:task/burst-cluster/{task_id}",
        "lastStatus": last_status,
        "desiredStatus": "STOPPED" if last_status == "STOPPED" else "RUNNING",
        "overrides": {
            "containerOverrides": [
                {
                    "name": "burst-worker",
                    "environment": [{"name": "BURST_TASK_ID", "value": task_id}],
                }
            ]
        },
        **fields,
    }


class FakeECS:
    """ListTasks/DescribeTasks over a fixed set of tasks, with paging."""

    def __init__(self, tasks: list[dict], page_size: int = 1) -> None:
        self.tasks = tasks
        self.page_size = page_size
        self.list_calls: list[dict] = []

    def list_tasks(self, **kwargs):
        self.list_calls.append(kwargs)
        assert kwargs["cluster"] == "burst-cluster"
        assert kwargs["family"] == f"burst-{SESSION_ID}"
        arns = [t["taskArn"] for t in self.tasks if t["desiredStatus"] == kwargs["desiredStatus"]]
        start = int(kwargs.get("nextToken", 0))
        page = arns[start : start + self.page_size]
        resp: dict = {"taskArns": page}
        if start + self.page_size < len(arns):
            resp["nextToken"] = str(start + self.page_size)
        return resp

    def describe_tasks(self, cluster, tasks):
        assert len(tasks) <= 100
        return {"tasks": [t for t in self.tasks if t["taskArn"] in tasks], "failures": []}


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=_cfg().s3_bucket)
        yield client


def _put(s3, index: int, ext: str, body: bytes) -> None:
    s3.put_object(Bucket=_cfg().s3_bucket, Key=_task_key(SESSION_ID, index, ext), Body=body)


def _get(s3, index: int, ext: str) -> str:
    key = _task_key(SESSION_ID, index, ext)
    return s3.get_object(Bucket=_cfg().s3_bucket, Key=key)["Body"].read().decode()


def test_stopped_worker_without_status_is_marked_failed(s3):
    ecs = FakeECS(
        [
            _ecs_task(
                "task-0000",
                "STOPPED",
                stopCode="TaskFailedToStart",
                stoppedReason="CannotPullContainerError: pull image manifest has been retried",
                containers=[{"name": "burst-worker"}],
            ),
            _ecs_task("task-0001", "RUNNING"),
            _ecs_task(
                "task-0002",
                "STOPPED",
                containers=[
                    {
                        "name": "burst-worker",
                        "reason": "OutOfMemoryError: Container killed due to memory usage",
                        "exitCode": 137,
                    }
                ],
            ),
        ]
    )
    watcher = _TaskWatcher(s3, ecs, _cfg(), SESSION_ID, 3)
    watcher.check_liveness()

    assert watcher.statuses == ["failed", "", "failed"]
    assert _get(s3, 0, "status") == "failed"
    assert _get(s3, 0, "error") == (
        "ECS task stopped: CannotPullContainerError: pull image manifest has been retried"
    )
    assert _get(s3, 2, "error") == (
        "ECS task stopped: OutOfMemoryError: Container killed due to memory usage (exit 137)"
    )
    # the running worker is left alone
    with pytest.raises(ClientError):
        _get(s3, 1, "status")
    # both desired statuses were listed, across pages
    assert [c["desiredStatus"] for c in ecs.list_calls].count("STOPPED") == 2


def test_status_written_just_before_stopping_is_kept(s3):
    _put(s3, 0, "status", b"done")
    ecs = FakeECS([_ecs_task("task-0000", "STOPPED", containers=[{"exitCode": 0}])])
    watcher = _TaskWatcher(s3, ecs, _cfg(), SESSION_ID, 1)
    watcher.check_liveness()
    assert watcher.statuses == ["done"]
    with pytest.raises(ClientError):
        _get(s3, 0, "error")


def test_task_unknown_to_ecs_is_left_pending(s3):
    watcher = _TaskWatcher(s3, FakeECS([]), _cfg(), SESSION_ID, 1)
    watcher.check_liveness()
    assert watcher.statuses == [""]


def test_relaunched_task_alive_is_left_pending(s3):
    """Only a task whose every ECS task stopped is failed."""
    ecs = FakeECS(
        [
            _ecs_task("task-0000", "STOPPED", stoppedReason="Spot interruption"),
            {**_ecs_task("task-0000", "RUNNING"), "taskArn": "arn:aws:ecs:::task/again"},
        ]
    )
    watcher = _TaskWatcher(s3, ecs, _cfg(), SESSION_ID, 1)
    watcher.check_liveness()
    assert watcher.statuses == [""]


def test_ecs_error_warns_once_and_keeps_polling(s3):
    ecs = MagicMock()
    ecs.list_tasks.side_effect = ClientError(
        {"Error": {"Code": "AccessDeniedException", "Message": "not authorized"}}, "ListTasks"
    )
    watcher = _TaskWatcher(s3, ecs, _cfg(), SESSION_ID, 1)
    with patch("adder.cost.print_warning") as warn:
        watcher.check_liveness()
        watcher.check_liveness()
    warn.assert_called_once()
    assert "Cannot check ECS task state" in warn.call_args[0][0]
    assert watcher.statuses == [""]


def test_collect_fails_the_chunk_of_a_dead_worker(s3, monkeypatch):
    """On main this waits for the 5 s timeout; now the dead worker's chunk fails."""
    monkeypatch.setattr(session_mod, "_POLL_INTERVAL", 0.01)
    monkeypatch.setattr(session_mod, "_LIVENESS_INTERVAL", 0.0)
    for i in range(2):
        _put(s3, i, "task", serialize_task(abs, [i]))
    _put(s3, 0, "result", cloudpickle.dumps([10]))
    _put(s3, 0, "status", b"done")
    ecs = FakeECS(
        [_ecs_task("task-0001", "STOPPED", stoppedReason="Essential container in task exited")]
    )
    sess = Session(_cfg(), 2, 1, 1, "fargate", False, None, None, timeout=5)

    with patch("adder.session._boto3_client", return_value=ecs):
        results, errors = sess._collect(s3, SESSION_ID, 2, time.monotonic(), tolerant=True)

    assert results[0] == 10
    assert errors[0] is None
    assert results[1] is None
    assert errors[1] == "ECS task stopped: Essential container in task exited"


# ── RunTask failures ──────────────────────────────────────────────────────────


def _launch(run_task_response: dict) -> None:
    sess = Session(_cfg(), 1, 1, 2, "fargate", False, None, None, None)
    ec2 = MagicMock()
    ec2.describe_vpcs.return_value = {"Vpcs": [{"VpcId": "vpc-1"}]}
    ec2.describe_subnets.return_value = {"Subnets": [{"SubnetId": "subnet-1"}]}
    ec2.describe_security_groups.return_value = {"SecurityGroups": [{"GroupId": "sg-1"}]}
    ecs = MagicMock()
    ecs.register_task_definition.return_value = {
        "taskDefinition": {"taskDefinitionArn": "arn:aws:ecs:us-east-1:1:task-definition/x:1"}
    }
    ecs.run_task.return_value = run_task_response
    with patch("adder.session._boto3_client", return_value=ec2):
        sess._launch_workers(ecs, MagicMock(), SESSION_ID, "img:tag", 1)


def test_run_task_failure_raises():
    resp = {"tasks": [], "failures": [{"reason": "RESOURCE:FARGATE", "detail": "no capacity"}]}
    with pytest.raises(BurstSetupError, match=r"task-0000: RESOURCE:FARGATE \(no capacity\)"):
        _launch(resp)


def test_run_task_without_task_raises():
    with pytest.raises(BurstSetupError, match="RunTask returned no task"):
        _launch({"tasks": [], "failures": []})


def test_run_task_success_passes():
    _launch({"tasks": [{"taskArn": "arn:task"}], "failures": []})
