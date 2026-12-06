"""The console output of a run matches ARCHITECTURE.md, "Cost Reporting
Format", line for line (#35)."""

from __future__ import annotations

import importlib
import re
from unittest.mock import MagicMock, patch

import boto3
import cloudpickle
import pytest
from moto import mock_aws

from adder import cost
from adder.config import Config
from adder.session import Session, _chunk_items, _ProgressPrinter, _task_key

# adder.session the module (the adder package exports a session() function)
session_mod = importlib.import_module("adder.session")

BUCKET = "burst-us-east-1"
IMAGE = "123456789012.dkr.ecr.us-east-1.amazonaws.com/burst-workers-python:" + "ef" * 32
ELAPSED = r"\d+\.\ds"  # format_duration under a minute


def _cfg() -> Config:
    return Config(
        region="us-east-1",
        s3_bucket=BUCKET,
        ecs_cluster="burst-cluster",
        ecr_base_uri="123456789012.dkr.ecr.us-east-1.amazonaws.com",
        execution_role_arn="arn:aws:iam::123456789012:role/burst-execution-role",
        task_role_arn="arn:aws:iam::123456789012:role/burst-task-role",
    )


def _double(x):
    return x * 2


def _run(items: list, workers: int, cpu: int, memory_gb: int, quota: float | None = None, **kw):
    """Run a session whose workers finish at once; return what it printed."""
    with mock_aws():
        s3 = boto3.client("s3", region_name="us-east-1")
        s3.create_bucket(Bucket=BUCKET)
        ecs = MagicMock()
        ecs.list_tasks.return_value = {"taskArns": []}
        quotas = MagicMock()
        if quota is None:
            quotas.get_service_quota.side_effect = RuntimeError("NoSuchResourceException")
        else:
            quotas.get_service_quota.return_value = {"Quota": {"Value": quota}}
        clients = {"s3": s3, "ecs": ecs, "service-quotas": quotas}

        def launch(ecs, s3, session_id, image_uri, chunk_count):
            for i, chunk in enumerate(_chunk_items(items, chunk_count)):
                body = cloudpickle.dumps([_double(x) for x in chunk])
                s3.put_object(Bucket=BUCKET, Key=_task_key(session_id, i, "result"), Body=body)
                s3.put_object(Bucket=BUCKET, Key=_task_key(session_id, i, "status"), Body=b"done")
            return "arn:aws:ecs:us-east-1:123456789012:task-definition/burst-x:1"

        sess = Session(
            _cfg(),
            workers,
            cpu,
            memory_gb,
            "fargate",
            False,
            None,
            kw.get("cost_alert"),
            None,
        )
        with (
            patch("adder.session._boto3_client", side_effect=lambda svc, region: clients[svc]),
            patch.object(sess, "_launch_workers", side_effect=launch),
        ):
            assert sess.run(items, _double, IMAGE) == [x * 2 for x in items]


def _assert_lines(actual: list[str], expected: list[str | re.Pattern]) -> None:
    assert len(actual) == len(expected), "\n".join(actual)
    for got, want in zip(actual, expected):
        if isinstance(want, re.Pattern):
            assert want.fullmatch(got), f"{got!r} doesn't match {want.pattern!r}"
        else:
            assert got == want


def test_run_output_matches_the_contract(capsys):
    _run(list(range(10)), workers=2, cpu=2, memory_gb=4)
    rate = cost.estimate_cost_per_hour(2, 4, 2)
    _assert_lines(
        capsys.readouterr().err.splitlines(),
        [
            "🚀 Starting burst cluster with 2 workers",
            f"💰 Estimated cost: ~${rate:.2f}/hour",
            "📊 Processing 10 items with 2 workers",
            "📦 Created 2 chunks (avg 5 items per chunk)",
            "🚀 Submitting tasks...",
            "✓ Submitted 2 tasks",
            re.compile(rf"⏳ Progress: 2/2 tasks \({ELAPSED} elapsed\)"),
            "",
            re.compile(rf"✓ Completed in {ELAPSED}"),
            "💰 Actual cost: $0.00",
        ],
    )


def test_warnings_come_first_unwrapped(capsys):
    """Quota and cost-alert warnings come before the other lines, one line each."""
    _run(list(range(4)), workers=4, cpu=2, memory_gb=4, quota=4.0, cost_alert=0.01)
    lines = capsys.readouterr().err.splitlines()
    assert lines[:3] == [
        "⚠ Requested 4 workers (8 vCPUs) but quota allows 2 workers (4 vCPUs)",
        "⚠ Using 2 workers instead. Request quota increase: "
        "https://console.aws.amazon.com/servicequotas/",
        "⚠ Estimated cost exceeds alert threshold of $0.01",
    ]
    assert lines[3] == "🚀 Starting burst cluster with 2 workers"


def test_contract_characters(capsys):
    """✓ is U+2713 (rich's :white_check_mark: gave U+2705), and no symbol has a
    variation selector."""
    cost.print_submitted(1)
    cost.print_progress(0, 1, 0.0)
    cost.print_completed(1.0)
    cost.print_warning("x")
    lines = [line for line in capsys.readouterr().err.splitlines() if line]
    assert [f"U+{ord(line[0]):04X}" for line in lines] == ["U+2713", "U+23F3", "U+2713", "U+26A0"]
    assert all(line[1] == " " for line in lines)


def test_progress_lines_only_when_the_count_changes(capsys, monkeypatch):
    now = [0.0]
    monkeypatch.setattr(session_mod.time, "monotonic", lambda: now[0])
    progress = _ProgressPrinter(3, 0.0)
    for t, done, failed in [
        (10.0, 0, 0),
        (10.5, 0, 0),  # unchanged: no line
        (11.0, 1, 0),
        (12.5, 1, 1),
        (13.0, 1, 1),  # unchanged: no line
        (75.3, 2, 1),
    ]:
        now[0] = t
        progress.update(done, failed)
    assert capsys.readouterr().err.splitlines() == [
        "⏳ Progress: 0/3 tasks (10.0s elapsed)",
        "⏳ Progress: 1/3 tasks (11.0s elapsed)",
        "⏳ Progress: 2/3 tasks (12.5s elapsed)",
        "⏳ Progress: 3/3 tasks (1m 15.3s elapsed)",
    ]


@pytest.mark.parametrize(
    "seconds,expected",
    [(0, "0.0s"), (15.3, "15.3s"), (59.94, "59.9s"), (60, "1m 0.0s"), (124.5, "2m 4.5s")],
)
def test_format_duration_matches_aji(seconds, expected):
    """aji's internal/cost formatDuration: "15.3s", "2m 4.5s"."""
    assert cost.format_duration(seconds) == expected
