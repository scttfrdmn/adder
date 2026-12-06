"""The map lifecycle: cleanup and deregistration (#28), the manifest (#32),
the Fargate quota (#33), config defaults (#31) and empty input (#37)."""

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
from adder.config import Config, resolve_options
from adder.errors import BurstPartialError, BurstQuotaError, BurstTimeoutError
from adder.session import Session, _chunk_items, _task_key

# adder.session the module (the adder package exports a session() function)
session_mod = importlib.import_module("adder.session")

IMAGE = "123456789012.dkr.ecr.us-east-1.amazonaws.com/burst-workers-python:" + "ab" * 32
TASK_DEF = "arn:aws:ecs:us-east-1:123456789012:task-definition/burst-py-x:1"


def _cfg(**overrides) -> Config:
    base = dict(
        region="us-east-1",
        s3_bucket="burst-us-east-1",
        ecs_cluster="burst-cluster",
        ecr_base_uri="123456789012.dkr.ecr.us-east-1.amazonaws.com",
        execution_role_arn="arn:aws:iam::123456789012:role/burst-execution-role",
        task_role_arn="arn:aws:iam::123456789012:role/burst-task-role",
    )
    base.update(overrides)
    return Config(**base)


class AWS:
    """moto S3 plus stubbed ECS and Service Quotas, as _boto3_client returns them."""

    def __init__(self, quotas: dict[str, float] | None = None) -> None:
        self.s3 = boto3.client("s3", region_name="us-east-1")
        self.s3.create_bucket(Bucket="burst-us-east-1")
        self.ecs = MagicMock()
        self.ecs.list_tasks.return_value = {"taskArns": []}
        self.quotas = MagicMock()
        quotas = quotas or {}

        def get_service_quota(ServiceCode, QuotaCode):
            assert ServiceCode == "fargate"
            if QuotaCode not in quotas:
                raise RuntimeError("NoSuchResourceException")
            return {"Quota": {"QuotaCode": QuotaCode, "Value": quotas[QuotaCode]}}

        self.quotas.get_service_quota.side_effect = get_service_quota

    def client(self, service: str, region: str):
        return {"s3": self.s3, "ecs": self.ecs, "service-quotas": self.quotas}[service]

    def keys(self, session_id: str) -> list[str]:
        resp = self.s3.list_objects_v2(Bucket="burst-us-east-1", Prefix=f"sessions/{session_id}/")
        return sorted(o["Key"] for o in resp.get("Contents", []))

    def manifest(self, session_id: str) -> dict:
        key = f"sessions/{session_id}/manifest.json"
        return json.loads(self.s3.get_object(Bucket="burst-us-east-1", Key=key)["Body"].read())


@pytest.fixture
def aws():
    with mock_aws():
        yield AWS()


def _double(x):
    return x * 2


def _workers_that(aws: AWS, items: list, workers: int, failed: set[int], seen: dict):
    """A _launch_workers stand-in: workers finish (or fail) at once."""

    def launch(ecs, s3, session_id, image_uri, chunk_count):
        seen["session_id"] = session_id
        seen["manifest_at_launch"] = aws.manifest(session_id)
        for i, chunk in enumerate(_chunk_items(items, workers)):
            if i in failed:
                s3.put_object(
                    Bucket="burst-us-east-1", Key=_task_key(session_id, i, "error"), Body=b"boom"
                )
                s3.put_object(
                    Bucket="burst-us-east-1", Key=_task_key(session_id, i, "status"), Body=b"failed"
                )
            else:
                result = cloudpickle.dumps([_double(x) for x in chunk])
                s3.put_object(
                    Bucket="burst-us-east-1", Key=_task_key(session_id, i, "result"), Body=result
                )
                s3.put_object(
                    Bucket="burst-us-east-1", Key=_task_key(session_id, i, "status"), Body=b"done"
                )
        return TASK_DEF

    return launch


def _session(cfg: Config | None = None, workers: int = 2, cpu: int = 1, **kw) -> Session:
    return Session(
        cfg or _cfg(),
        workers,
        cpu,
        2,
        "fargate",
        kw.pop("spot", False),
        None,
        None,
        kw.pop("timeout", None),
    )


# ── #28: cleanup and deregistration ───────────────────────────────────────────


@pytest.mark.parametrize("tolerant", [False, True])
def test_partial_failure_cleans_up_and_deregisters(aws, tolerant):
    items = [1, 2, 3, 4]
    sess = _session()
    seen: dict = {}
    with (
        patch("adder.session._boto3_client", side_effect=aws.client),
        patch.object(sess, "_launch_workers", side_effect=_workers_that(aws, items, 2, {1}, seen)),
    ):
        if tolerant:
            results, errors = sess.run(items, _double, IMAGE, tolerant=True)
            assert results == [2, 4, None, None]
            assert errors == [None, None, "boom", "boom"]
        else:
            with pytest.raises(BurstPartialError):
                sess.run(items, _double, IMAGE)

    sid = seen["session_id"]
    assert aws.keys(sid) == [f"sessions/{sid}/manifest.json"]  # task objects gone
    aws.ecs.deregister_task_definition.assert_called_once_with(taskDefinition=TASK_DEF)


def test_timeout_leaves_the_session_for_attach(aws, monkeypatch):
    monkeypatch.setattr(session_mod, "_POLL_INTERVAL", 0.01)
    sess = _session(timeout=0)
    seen: dict = {}

    def launch(ecs, s3, session_id, image_uri, chunk_count):
        seen["session_id"] = session_id
        return TASK_DEF  # workers never report

    with (
        patch("adder.session._boto3_client", side_effect=aws.client),
        patch.object(sess, "_launch_workers", side_effect=launch),
    ):
        with pytest.raises(BurstTimeoutError):
            sess.run([1, 2], _double, IMAGE)

    sid = seen["session_id"]
    assert f"sessions/{sid}/tasks/task-0000.task" in aws.keys(sid)
    aws.ecs.deregister_task_definition.assert_not_called()
    assert aws.manifest(sid)["status"] == "running"


# ── #32: the manifest ─────────────────────────────────────────────────────────


def test_manifest_has_env_hash_and_ends_complete(aws):
    items = [1, 2, 3, 4, 5]
    sess = _session()
    seen: dict = {}
    with (
        patch("adder.session._boto3_client", side_effect=aws.client),
        patch.object(sess, "_launch_workers", side_effect=_workers_that(aws, items, 2, {0}, seen)),
    ):
        sess.run(items, _double, IMAGE, tolerant=True)

    at_launch = seen["manifest_at_launch"]
    assert at_launch["status"] == "initializing"
    assert at_launch["env_hash"] == "sha256:" + "ab" * 32

    final = aws.manifest(seen["session_id"])
    assert final["env_hash"] == "sha256:" + "ab" * 32
    assert final["status"] == "complete"
    assert (final["tasks_total"], final["tasks_complete"], final["tasks_failed"]) == (2, 1, 1)
    assert final["workers_active"] == 0
    assert final["cost_actual"] >= 0.0
    assert final["elapsed_seconds"] > 0.0
    assert final["updated_at"] >= final["created_at"]


def test_manifest_running_after_launch(aws, monkeypatch):
    monkeypatch.setattr(session_mod, "_POLL_INTERVAL", 0.01)
    sess = _session(timeout=0)
    seen: dict = {}

    def launch(ecs, s3, session_id, image_uri, chunk_count):
        seen["session_id"] = session_id
        return TASK_DEF

    with (
        patch("adder.session._boto3_client", side_effect=aws.client),
        patch.object(sess, "_launch_workers", side_effect=launch),
    ):
        with pytest.raises(BurstTimeoutError):
            sess.run([1], _double, IMAGE)
    assert aws.manifest(seen["session_id"])["status"] == "running"


def test_launch_failure_marks_the_manifest_failed(aws):
    sess = _session()
    seen: dict = {}

    def launch(ecs, s3, session_id, image_uri, chunk_count):
        seen["session_id"] = session_id
        raise RuntimeError("RunTask failed")

    with (
        patch("adder.session._boto3_client", side_effect=aws.client),
        patch.object(sess, "_launch_workers", side_effect=launch),
    ):
        with pytest.raises(RuntimeError):
            sess.run([1], _double, IMAGE)
    assert aws.manifest(seen["session_id"])["status"] == "failed"


# ── #33: the Fargate vCPU quota ───────────────────────────────────────────────


def _run_with_quotas(quotas: dict[str, float], cfg: Config | None = None, **kw):
    with mock_aws():
        aws = AWS(quotas)
        items = list(range(10))
        workers = kw.pop("workers", 10)
        sess = Session(
            cfg or _cfg(), workers, 2, 4, "fargate", kw.pop("spot", False), None, None, None
        )
        seen: dict = {}

        def launch(ecs, s3, session_id, image_uri, chunk_count):
            seen["chunk_count"] = chunk_count
            return _workers_that(aws, items, chunk_count, set(), seen)(
                ecs, s3, session_id, image_uri, chunk_count
            )

        with (
            patch("adder.session._boto3_client", side_effect=aws.client),
            patch.object(sess, "_launch_workers", side_effect=launch),
            patch("adder.cost.print_quota_warning") as warn,
        ):
            results = sess.run(items, _double, IMAGE)
        assert results == [x * 2 for x in items]
        seen["manifest"] = aws.manifest(seen["session_id"])  # inside mock_aws
        return seen, warn, aws


def test_quota_fits_fewer_workers_warns_and_uses_fewer():
    seen, warn, aws = _run_with_quotas({"L-3032A538": 8.0})  # 8 vCPUs / 2 per worker
    assert seen["chunk_count"] == 4
    warn.assert_called_once_with(10, 20, 4, 8)
    assert seen["manifest"]["workers_actual"] == 4


def test_spot_uses_the_spot_quota():
    seen, warn, _ = _run_with_quotas({"L-36FBB829": 6.0, "L-3032A538": 100.0}, spot=True)
    assert seen["chunk_count"] == 3


def test_quota_falls_back_to_config():
    seen, _, _ = _run_with_quotas({}, cfg=_cfg(fargate_quota_vcpu=4.0))
    assert seen["chunk_count"] == 2


def test_unknown_quota_does_not_cap():
    seen, warn, _ = _run_with_quotas({})
    assert seen["chunk_count"] == 10
    warn.assert_not_called()


def test_quota_that_fits_no_worker_raises_before_writing(aws):
    aws_with_quota = AWS({"L-3032A538": 1.0})
    sess = Session(_cfg(), 10, 2, 4, "fargate", False, None, None, None)
    with (
        patch("adder.session._boto3_client", side_effect=aws_with_quota.client),
        patch.object(sess, "_launch_workers") as launch,
    ):
        with pytest.raises(BurstQuotaError) as exc_info:
            sess.run([1, 2, 3], _double, IMAGE)
    e = exc_info.value
    assert (e.requested_workers, e.actual_workers, e.quota_value) == (10, 0, 1.0)
    assert "L-3032A538" in e.quota_name
    launch.assert_not_called()
    assert aws.s3.list_objects_v2(Bucket="burst-us-east-1").get("KeyCount", 0) == 0


# ── #31: config file defaults ─────────────────────────────────────────────────


def _config_file(tmp_path, monkeypatch, **fields) -> Config:
    cfg = _cfg(**fields)
    path = tmp_path / "config.json"
    path.write_text(json.dumps(dataclasses.asdict(cfg)))
    monkeypatch.setenv("BURST_CONFIG_PATH", str(path))
    return cfg


CONFIG_DEFAULTS = dict(
    default_workers=3,
    default_cpu=4,
    default_memory_gb=8,
    backend="ec2",
    spot=True,
    max_cost_per_job=50.0,
    cost_alert_threshold=20.0,
)


def _session_kwargs(call) -> dict:
    with (
        patch("adder.env.ensure_image", return_value=IMAGE),
        patch("adder.session.Session") as MockSession,
    ):
        MockSession.return_value.run.return_value = [1]
        call()
    return MockSession.call_args.kwargs


@pytest.mark.parametrize(
    "call",
    [
        lambda: adder.map([1], _double),
        lambda: adder.CloudExecutor().map(_double, [1]),
        lambda: adder.Pool().map([1], _double),
    ],
    ids=["map", "CloudExecutor", "Pool"],
)
def test_config_defaults_apply(tmp_path, monkeypatch, call):
    _config_file(tmp_path, monkeypatch, **CONFIG_DEFAULTS)
    kw = _session_kwargs(call)
    assert (kw["workers"], kw["cpu"], kw["memory_gb"]) == (3, 4, 8)
    assert (kw["backend"], kw["spot"]) == ("ec2", True)
    if "max_cost" in kw:
        assert (kw["max_cost"], kw["cost_alert"]) == (50.0, 20.0)


def test_per_call_options_win(tmp_path, monkeypatch):
    _config_file(tmp_path, monkeypatch, **CONFIG_DEFAULTS)
    kw = _session_kwargs(
        lambda: adder.map(
            [1],
            _double,
            workers=5,
            cpu=1,
            memory="2GB",
            backend="fargate",
            spot=False,
            max_cost=1.0,
            cost_alert=0.5,
        )
    )
    assert (kw["workers"], kw["cpu"], kw["memory_gb"]) == (5, 1, 2)
    assert (kw["backend"], kw["spot"], kw["max_cost"], kw["cost_alert"]) == (
        "fargate",
        False,
        1.0,
        0.5,
    )


def test_map_tolerant_uses_config_defaults(tmp_path, monkeypatch):
    _config_file(tmp_path, monkeypatch, **CONFIG_DEFAULTS)
    with (
        patch("adder.env.ensure_image", return_value=IMAGE),
        patch("adder.session.Session") as MockSession,
    ):
        MockSession.return_value.run.return_value = ([2], [None])
        assert adder.map_tolerant([1], _double) == ([2], [None])
    kw = MockSession.call_args.kwargs
    assert (kw["workers"], kw["cpu"], kw["memory_gb"]) == (3, 4, 8)
    MockSession.return_value.run.assert_called_once_with([1], _double, IMAGE, tolerant=True)


def test_no_config_file_uses_built_in_defaults():
    opts = resolve_options(Config())
    assert (opts.workers, opts.cpu, opts.memory_gb, opts.backend, opts.spot) == (
        10,
        2,
        4,
        "fargate",
        False,
    )
    assert (opts.max_cost, opts.cost_alert) == (None, None)


@pytest.mark.parametrize("bad", [{"workers": 0}, {"cpu": 0}, {"memory": "0GB"}])
def test_invalid_options_rejected_before_aws(tmp_path, monkeypatch, bad):
    _config_file(tmp_path, monkeypatch)
    with patch("adder.env.ensure_image") as ensure:
        with pytest.raises(ValueError, match="at least 1"):
            adder.map([1], _double, **bad)
    ensure.assert_not_called()


# ── #37: empty input ──────────────────────────────────────────────────────────


@pytest.mark.parametrize(
    "call,expected",
    [
        (lambda: adder.map([], _double), []),
        (lambda: list(adder.CloudExecutor().map(_double, [])), []),
        (lambda: adder.Pool().map([], _double), []),
        (lambda: adder.map_tolerant([], _double), ([], [])),
    ],
    ids=["map", "CloudExecutor", "Pool", "map_tolerant"],
)
def test_empty_input_touches_nothing(call, expected):
    with (
        patch("adder.executor.load_config", side_effect=AssertionError("config read")),
        patch("adder.pool.load_config", side_effect=AssertionError("config read")),
        patch("adder.env.ensure_image", side_effect=AssertionError("image lookup")),
        patch("adder.session._boto3_client", side_effect=AssertionError("AWS call")),
    ):
        assert call() == expected
