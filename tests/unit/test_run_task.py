"""RunTask arguments for on-demand and Spot workers (#27)."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import botocore.session
import pytest

from adder.config import Config
from adder.session import Session


def _run_task_calls(spot: bool) -> list[dict]:
    cfg = Config(
        region="us-east-1",
        s3_bucket="burst-123456789012-us-east-1",
        ecs_cluster="burst-cluster",
        ecr_base_uri="123456789012.dkr.ecr.us-east-1.amazonaws.com",
        execution_role_arn="arn:aws:iam::123456789012:role/burst-execution-role",
        task_role_arn="arn:aws:iam::123456789012:role/burst-task-role",
    )
    sess = Session(cfg, 2, 1, 2, "fargate", spot, None, None, None)
    ec2 = MagicMock()
    ec2.describe_vpcs.return_value = {"Vpcs": [{"VpcId": "vpc-1"}]}
    ec2.describe_subnets.return_value = {"Subnets": [{"SubnetId": "subnet-1"}]}
    ec2.describe_security_groups.return_value = {"SecurityGroups": [{"GroupId": "sg-1"}]}
    ecs = MagicMock()
    ecs.register_task_definition.return_value = {
        "taskDefinition": {"taskDefinitionArn": "arn:aws:ecs:us-east-1:1:task-definition/x:1"}
    }
    ecs.run_task.return_value = {"tasks": [{"taskArn": "arn:task"}], "failures": []}
    with patch("adder.session._boto3_client", return_value=ec2):
        sess._launch_workers(ecs, MagicMock(), "py-20261206-0123abcd", "img:tag", 2)
    return [c.kwargs for c in ecs.run_task.call_args_list]


def test_on_demand_uses_fargate_launch_type():
    calls = _run_task_calls(spot=False)
    assert len(calls) == 2
    for call in calls:
        assert call["launchType"] == "FARGATE"
        assert "capacityProviderStrategy" not in call


def test_spot_uses_the_fargate_spot_capacity_provider():
    """FARGATE_SPOT is a capacity provider, not a launch type; RunTask takes
    one or the other. burst-core's cluster has FARGATE_SPOT."""
    calls = _run_task_calls(spot=True)
    assert len(calls) == 2
    for call in calls:
        assert "launchType" not in call
        assert call["capacityProviderStrategy"] == [
            {"capacityProvider": "FARGATE_SPOT", "weight": 1}
        ]


@pytest.mark.parametrize("spot", [False, True])
def test_launch_type_is_valid_for_ecs(spot):
    valid = botocore.session.get_session().get_service_model("ecs").shape_for("LaunchType").enum
    for call in _run_task_calls(spot):
        if "launchType" in call:
            assert call["launchType"] in valid
