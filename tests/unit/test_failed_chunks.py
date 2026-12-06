"""A chunk that fails as a whole gives one None and one error per item (#24)."""

from __future__ import annotations

import json
import time
from unittest.mock import patch

import boto3
import cloudpickle
import pytest
from moto import mock_aws

from adder.config import Config
from adder.errors import BurstPartialError
from adder.serialize import serialize_task
from adder.session import DetachedSession, Session, _chunk_items, _task_key

SESSION_ID = "py-20261206-0badc0de"


def _cfg() -> Config:
    return Config(
        region="us-east-1",
        s3_bucket="burst-us-east-1",
        ecs_cluster="burst-cluster",
        ecr_base_uri="123456789012.dkr.ecr.us-east-1.amazonaws.com",
        execution_role_arn="arn:aws:iam::123456789012:role/burst-execution-role",
        task_role_arn="arn:aws:iam::123456789012:role/burst-task-role",
    )


def _session(workers: int = 2) -> Session:
    return Session(_cfg(), workers, 1, 1, "fargate", False, None, None, None)


def _double(x):
    return x * 2


def _write_chunks(s3, session_id: str, items: list, workers: int, failed: set[int]) -> list:
    """Write what workers leave behind: .task for every chunk, then .result and
    "done", or .error and "failed" for the chunks in failed."""
    bucket = _cfg().s3_bucket
    chunks = _chunk_items(items, workers)
    for i, chunk in enumerate(chunks):
        s3.put_object(
            Bucket=bucket, Key=_task_key(session_id, i, "task"), Body=serialize_task(_double, chunk)
        )
        if i in failed:
            s3.put_object(
                Bucket=bucket, Key=_task_key(session_id, i, "error"), Body=f"boom {i}".encode()
            )
            s3.put_object(Bucket=bucket, Key=_task_key(session_id, i, "status"), Body=b"failed")
        else:
            result = cloudpickle.dumps([_double(x) for x in chunk])
            s3.put_object(Bucket=bucket, Key=_task_key(session_id, i, "result"), Body=result)
            s3.put_object(Bucket=bucket, Key=_task_key(session_id, i, "status"), Body=b"done")
    return chunks


@pytest.fixture
def s3():
    with mock_aws():
        client = boto3.client("s3", region_name="us-east-1")
        client.create_bucket(Bucket=_cfg().s3_bucket)
        yield client


def test_run_raises_with_one_error_per_item(s3):
    """map(): 4 items on 2 workers, the second chunk fails."""
    items = [1, 2, 3, 4]
    sess = _session(workers=2)

    def fake_launch(ecs, s3_client, session_id, image_uri, chunk_count):
        _write_chunks(s3_client, session_id, items, 2, failed={1})

    with (
        patch("adder.session._boto3_client", return_value=s3),
        patch.object(sess, "_launch_workers", side_effect=fake_launch),
    ):
        with pytest.raises(BurstPartialError) as exc_info:
            sess.run(items, _double, "img")

    e = exc_info.value
    assert e.results == [2, 4, None, None]
    assert e.errors == [None, None, "boom 1", "boom 1"]
    assert (e.success_count, e.failed_count) == (2, 2)


def test_collect_tolerant_keeps_positions_with_uneven_chunks(s3):
    """map_tolerant(): 5 items in chunks of 3 and 2, the first fails."""
    items = [1, 2, 3, 4, 5]
    chunks = _write_chunks(s3, SESSION_ID, items, 2, failed={0})
    results, errors = _session()._collect(
        s3, SESSION_ID, 2, time.monotonic(), tolerant=True, chunk_sizes=[len(c) for c in chunks]
    )
    assert results == [None, None, None, 8, 10]
    assert errors == ["boom 0", "boom 0", "boom 0", None, None]
    assert len(results) == len(errors) == len(items)


def test_collect_counts_items_from_task_files_without_sizes(s3):
    items = list(range(7))
    _write_chunks(s3, SESSION_ID, items, 3, failed={1, 2})
    results, errors = _session(3)._collect(s3, SESSION_ID, 3, time.monotonic(), tolerant=True)
    assert results == [0, 2, 4, None, None, None, None]
    assert errors == [None, None, None, "boom 1", "boom 1", "boom 2", "boom 2"]


def test_detached_collect_one_error_per_item(s3):
    items = [10, 20, 30, 40, 50, 60]
    _write_chunks(s3, SESSION_ID, items, 3, failed={1})
    manifest = {"session_id": SESSION_ID, "status": "running", "chunk_count": 3}
    s3.put_object(
        Bucket=_cfg().s3_bucket,
        Key=f"sessions/{SESSION_ID}/manifest.json",
        Body=json.dumps(manifest).encode(),
    )
    ds = DetachedSession(session_id=SESSION_ID, cfg=_cfg())

    with patch("adder.session._boto3_client", return_value=s3):
        results, errors = ds.collect(tolerant=True)
        with pytest.raises(BurstPartialError) as exc_info:
            ds.collect()

    assert results == [20, 40, None, None, 100, 120]
    assert errors == [None, None, "boom 1", "boom 1", None, None]
    assert exc_info.value.results == results
    assert exc_info.value.errors == errors


def test_every_chunk_failed(s3):
    items = [1, 2, 3, 4]
    chunks = _write_chunks(s3, SESSION_ID, items, 2, failed={0, 1})
    with pytest.raises(BurstPartialError) as exc_info:
        _session()._collect(
            s3, SESSION_ID, 2, time.monotonic(), chunk_sizes=[len(c) for c in chunks]
        )
    e = exc_info.value
    assert e.results == [None] * 4
    assert e.errors == ["boom 0", "boom 0", "boom 1", "boom 1"]
    assert (e.success_count, e.failed_count) == (0, 4)


def test_success_count_includes_items_that_returned_none():
    e = BurstPartialError(results=[None, 1, None], errors=[None, None, "boom"])
    assert (e.success_count, e.failed_count) == (2, 1)
    assert "1 of 3 items failed" in str(e)
