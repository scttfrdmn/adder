"""Detached sessions: adder.session() keeps its options, submit() starts the
session, status() counts the status objects as they change (#29)."""

from __future__ import annotations

import dataclasses
import importlib
import json
from unittest.mock import MagicMock, patch

import boto3
import cloudpickle
import pytest
from moto import mock_aws

import adder
from adder.config import Config
from adder.errors import BurstTimeoutError
from adder.session import Session, _task_key

# adder.session the module (the adder package exports a session() function)
session_mod = importlib.import_module("adder.session")

BUCKET = "burst-us-east-1"
IMAGE = "123456789012.dkr.ecr.us-east-1.amazonaws.com/burst-workers-python:" + "cd" * 32
TASK_DEF = "arn:aws:ecs:us-east-1:123456789012:task-definition/burst-x:1"


def _double(x):
    return x * 2


class Env:
    """A config file, moto S3, a stubbed ECS client and a recorded launch."""

    def __init__(self, tmp_path, monkeypatch, **config) -> None:
        cfg = Config(
            region="us-east-1",
            s3_bucket=BUCKET,
            ecs_cluster="burst-cluster",
            ecr_base_uri="123456789012.dkr.ecr.us-east-1.amazonaws.com",
            execution_role_arn="arn:aws:iam::123456789012:role/burst-execution-role",
            task_role_arn="arn:aws:iam::123456789012:role/burst-task-role",
            **config,
        )
        path = tmp_path / "config.json"
        path.write_text(json.dumps(dataclasses.asdict(cfg)))
        monkeypatch.setenv("BURST_CONFIG_PATH", str(path))

        self.s3 = boto3.client("s3", region_name="us-east-1")
        self.s3.create_bucket(Bucket=BUCKET)
        self.ecs = MagicMock()
        self.ecs.list_tasks.return_value = {"taskArns": []}
        self.ecs.list_task_definitions.return_value = {"taskDefinitionArns": [TASK_DEF]}
        self.quotas = MagicMock()
        self.quotas.get_service_quota.side_effect = RuntimeError("NoSuchResourceException")
        self.launches: list[tuple[str, int]] = []

    def client(self, service: str, region: str):
        return {"s3": self.s3, "ecs": self.ecs, "service-quotas": self.quotas}[service]

    def launch(self, ecs, s3, session_id, image_uri, chunk_count):
        self.launches.append((session_id, chunk_count))
        return TASK_DEF

    def manifest(self, session_id: str) -> dict:
        key = f"sessions/{session_id}/manifest.json"
        return json.loads(self.s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())

    def keys(self, session_id: str) -> list[str]:
        resp = self.s3.list_objects_v2(Bucket=BUCKET, Prefix=f"sessions/{session_id}/")
        return sorted(o["Key"] for o in resp.get("Contents", []))

    def finish(self, session_id: str, index: int, items: list, failed: bool = False) -> None:
        """Do what a worker does when its chunk is done."""
        if failed:
            self.s3.put_object(
                Bucket=BUCKET, Key=_task_key(session_id, index, "error"), Body=b"boom"
            )
        else:
            body = cloudpickle.dumps([_double(x) for x in items])
            self.s3.put_object(Bucket=BUCKET, Key=_task_key(session_id, index, "result"), Body=body)
        status = b"failed" if failed else b"done"
        self.s3.put_object(Bucket=BUCKET, Key=_task_key(session_id, index, "status"), Body=status)


@pytest.fixture
def env(tmp_path, monkeypatch):
    with mock_aws():
        e = Env(tmp_path, monkeypatch, default_workers=7, default_cpu=4)
        with (
            patch("adder.env.ensure_image", return_value=IMAGE) as ensure,
            patch("adder.session._boto3_client", side_effect=e.client),
            patch.object(Session, "_launch_workers", side_effect=e.launch),
        ):
            e.ensure = ensure
            yield e


def test_readme_example(env, monkeypatch):
    """The README's detached-session example, end to end."""
    monkeypatch.setattr(session_mod, "_POLL_INTERVAL", 0.01)
    items = [1, 2, 3, 4]

    session = adder.session(workers=2, cpu=1, memory="2GB", spot=True, detached=True)
    session_id = session.submit(items, _double)

    assert session_id.startswith("py-")
    assert session.session_id == session_id
    assert env.launches == [(session_id, 2)]
    manifest = env.manifest(session_id)
    assert manifest["status"] == "running"
    assert (manifest["workers_requested"], manifest["cpu"], manifest["memory_gb"]) == (2, 1, 2)
    assert manifest["spot"] is True
    assert f"sessions/{session_id}/tasks/task-0001.task" in env.keys(session_id)

    # Later, from another process
    later = adder.attach(session_id)
    status = later.status()
    assert (status.status, status.tasks_total, status.tasks_complete) == ("running", 2, 0)
    assert status.workers_active == 2

    env.finish(session_id, 0, [1, 2])
    env.finish(session_id, 1, [3, 4])
    assert later.collect() == [2, 4, 6, 8]
    final = env.manifest(session_id)
    assert (final["status"], final["tasks_complete"], final["tasks_failed"]) == ("complete", 2, 0)

    later.cleanup()
    assert env.keys(session_id) == []
    env.ecs.list_task_definitions.assert_called_once_with(
        familyPrefix=f"burst-{session_id}", status="ACTIVE"
    )
    env.ecs.deregister_task_definition.assert_called_once_with(taskDefinition=TASK_DEF)


def test_unset_options_come_from_the_config_file(env):
    session_id = adder.session().submit(list(range(20)), _double)
    manifest = env.manifest(session_id)
    assert (manifest["workers_requested"], manifest["cpu"], manifest["memory_gb"]) == (7, 4, 4)
    assert env.launches == [(session_id, 7)]


def test_arch_reaches_the_image_build(env):
    adder.session(workers=1, arch="arm64").submit([1], _double)
    assert env.ensure.call_args.args[1] == "arm64"


def test_status_counts_change_as_workers_finish(env):
    session = adder.session(workers=3)
    session_id = session.submit([1, 2, 3], _double)

    def counts():
        st = session.status()
        return st.tasks_complete, st.tasks_failed, st.workers_active

    assert counts() == (0, 0, 3)
    env.finish(session_id, 0, [1])
    assert counts() == (1, 0, 2)
    env.finish(session_id, 2, [3], failed=True)
    assert counts() == (1, 1, 1)
    assert session.status().elapsed_seconds >= 0.0


def test_submit_twice_raises(env):
    session = adder.session(workers=1)
    session.submit([1], _double)
    with pytest.raises(RuntimeError, match="already been submitted"):
        session.submit([2], _double)
    assert len(env.launches) == 1


@pytest.mark.parametrize("method", ["status", "collect", "cleanup"])
def test_use_before_submit_raises(env, method):
    session = adder.session()
    with pytest.raises(RuntimeError, match=r"call submit\(items, fn\) first"):
        getattr(session, method)()


def test_submit_empty_raises_before_aws(env):
    with pytest.raises(ValueError, match="items is empty"):
        adder.session().submit([], _double)
    env.ensure.assert_not_called()
    assert env.launches == []


def test_timeout_option_is_collects_default(env, monkeypatch):
    monkeypatch.setattr(session_mod, "_POLL_INTERVAL", 0.01)
    session = adder.session(workers=1, timeout=0)
    session_id = session.submit([1], _double)
    with pytest.raises(BurstTimeoutError) as exc_info:
        session.collect()
    assert exc_info.value.session_id == session_id
    assert env.manifest(session_id)["status"] == "running"
