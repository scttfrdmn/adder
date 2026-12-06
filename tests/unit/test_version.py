"""One version, matching the released tag (#38)."""

from __future__ import annotations

import json
import re
from pathlib import Path
from unittest.mock import patch

import boto3
from moto import mock_aws

import adder
from adder.config import Config
from adder.session import Session, _manifest_key


def test_pyproject_and_package_agree():
    pyproject = (Path(__file__).parents[2] / "pyproject.toml").read_text()
    [version] = re.findall(r'^version = "([^"]+)"', pyproject, re.M)
    assert version == adder.__version__ == "0.2.0"


@mock_aws
def test_manifest_library_version():
    cfg = Config(
        region="us-east-1",
        s3_bucket="burst-us-east-1",
        ecr_base_uri="123456789012.dkr.ecr.us-east-1.amazonaws.com",
        execution_role_arn="arn:aws:iam::123456789012:role/burst-execution-role",
        task_role_arn="arn:aws:iam::123456789012:role/burst-task-role",
    )
    s3 = boto3.client("s3", region_name="us-east-1")
    s3.create_bucket(Bucket=cfg.s3_bucket)
    sess = Session(cfg, 1, 1, 1, "fargate", False, None, None, None)
    seen = {}

    def fake_launch(ecs, s3_client, session_id, image_uri, chunk_count):
        seen["session_id"] = session_id
        raise RuntimeError("stop after the manifest")

    with patch.object(sess, "_launch_workers", side_effect=fake_launch):
        try:
            sess.run([1], abs, "img")
        except RuntimeError:
            pass

    body = s3.get_object(Bucket=cfg.s3_bucket, Key=_manifest_key(seen["session_id"]))["Body"]
    assert json.loads(body.read())["library_version"] == adder.__version__
