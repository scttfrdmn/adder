"""The worker task definition matches what burst-core provisions (#23)."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

from adder.config import Config
from adder.session import Session


def _registered_task_definition() -> dict:
    cfg = Config(
        region="us-west-2",
        s3_bucket="burst-123456789012-us-west-2",
        ecs_cluster="burst-cluster",
        ecr_base_uri="123456789012.dkr.ecr.us-west-2.amazonaws.com",
        execution_role_arn="arn:aws:iam::123456789012:role/burst-execution-role",
        task_role_arn="arn:aws:iam::123456789012:role/burst-task-role",
    )
    sess = Session(cfg, 1, 1, 2, "fargate", False, None, None, None)
    ec2 = MagicMock()
    ec2.describe_vpcs.return_value = {"Vpcs": [{"VpcId": "vpc-1"}]}
    ec2.describe_subnets.return_value = {"Subnets": [{"SubnetId": "subnet-1"}]}
    ec2.describe_security_groups.return_value = {"SecurityGroups": [{"GroupId": "sg-1"}]}
    ecs = MagicMock()
    ecs.register_task_definition.return_value = {
        "taskDefinition": {"taskDefinitionArn": "arn:aws:ecs:us-west-2:1:task-definition/x:1"}
    }
    ecs.run_task.return_value = {"tasks": [{"taskArn": "arn:task"}], "failures": []}
    with patch("adder.session._boto3_client", return_value=ec2):
        sess._launch_workers(ecs, MagicMock(), "py-20261206-0123abcd", "img:tag", 1)
    return ecs.register_task_definition.call_args.kwargs


def test_logs_go_to_the_group_burst_core_creates():
    """burst-core setup creates /burst/workers, and the execution role may only
    create log groups under that name; /ecs/burst doesn't exist, so the awslogs
    driver would stop every worker before it starts."""
    [container] = _registered_task_definition()["containerDefinitions"]
    log = container["logConfiguration"]
    assert log["logDriver"] == "awslogs"
    assert log["options"] == {
        "awslogs-group": "/burst/workers",
        "awslogs-region": "us-west-2",
        "awslogs-stream-prefix": "burst",
        "awslogs-create-group": "true",
    }


def test_task_definition_family_and_environment():
    td = _registered_task_definition()
    assert td["family"] == "burst-py-20261206-0123abcd"
    [container] = td["containerDefinitions"]
    env = {e["name"]: e["value"] for e in container["environment"]}
    assert env == {
        "BURST_SESSION_ID": "py-20261206-0123abcd",
        "BURST_S3_BUCKET": "burst-123456789012-us-west-2",
        "BURST_REGION": "us-west-2",
        "BURST_LANG": "python",
    }
