"""Regressions for publication and serving waits used by sealed-data fixtures."""

from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from common import compaction_utils
from pymilvus import MilvusException
from pymilvus.grpc_gen import common_pb2


def _segments(ids=(1,), rows=100, assigned=True):
    return SimpleNamespace(
        status=common_pb2.Status(),
        infos=[
            SimpleNamespace(
                segmentID=i,
                collectionID=1,
                num_rows=rows,
                state=common_pb2.Sealed,
                nodeIds=[10] if assigned else [],
                is_sorted=True,
                level=common_pb2.SegmentLevel.L1,
                storage_version=3,
            )
            for i in ids
        ],
    )


@pytest.fixture
def sealed_wait(monkeypatch):
    clock = SimpleNamespace(now=0.0)
    monkeypatch.setattr(
        compaction_utils,
        "time",
        SimpleNamespace(
            monotonic=lambda: clock.now,
            sleep=lambda seconds: setattr(clock, "now", clock.now + seconds),
        ),
    )
    stub = SimpleNamespace(
        GetPersistentSegmentInfo=Mock(return_value=_segments()),
        GetQuerySegmentInfo=Mock(return_value=_segments()),
        LoadCollection=Mock(return_value=common_pb2.Status()),
        GetLoadingProgress=Mock(
            return_value=SimpleNamespace(status=common_pb2.Status(), progress=100, refresh_progress=100)
        ),
    )
    handler = SimpleNamespace(_stub=stub)

    def wait(timeout=5):
        return compaction_utils.wait_for_sealed_rows(handler, "sealed_fixture", 100, timeout=timeout, poll_interval=1)

    return clock, stub, wait


def test_sealed_rows_waits_for_full_coverage_and_handoff(sealed_wait):
    clock, stub, wait = sealed_wait
    stub.GetQuerySegmentInfo.side_effect = [
        _segments(()),
        _segments((2,)),
        _segments(assigned=False),
        _segments((1, 1)),
    ]
    stub.GetLoadingProgress.side_effect = [
        SimpleNamespace(status=common_pb2.Status(), progress=100, refresh_progress=0),
        SimpleNamespace(status=common_pb2.Status(), progress=100, refresh_progress=100),
    ]
    result = wait()
    assert [s.segmentID for s in result] == [1], "replicas must not duplicate row counts"
    assert clock.now == 4
    assert stub.LoadCollection.call_args.args[0].refresh
    assert stub.GetLoadingProgress.call_count == 2, "ordinary load progress cannot satisfy refresh"


def test_sealed_rows_retries_retired_segment_listing(sealed_wait):
    clock, stub, wait = sealed_wait
    stub.GetPersistentSegmentInfo.side_effect = [MilvusException(code=600, message="segment not found"), _segments()]
    wait()
    assert clock.now == 1


def test_sealed_rows_preserves_nontransient_failure(sealed_wait):
    _, stub, wait = sealed_wait
    stub.GetPersistentSegmentInfo.side_effect = MilvusException(code=1100, message="invalid collection")
    with pytest.raises(MilvusException, match="invalid collection"):
        wait()
    stub.LoadCollection.assert_not_called()


def test_sealed_rows_rejects_late_matching_response(sealed_wait):
    clock, stub, wait = sealed_wait

    def late(*args, **kwargs):
        clock.now = 6
        return _segments()

    stub.GetQuerySegmentInfo.side_effect = late
    with pytest.raises(AssertionError, match="did not publish/load"):
        wait()
    stub.LoadCollection.assert_not_called()


def test_sealed_rows_keeps_private_replacement_out_of_frontier(sealed_wait):
    _, stub, wait = sealed_wait
    stub.GetPersistentSegmentInfo.return_value = _segments((1, 2))
    with pytest.raises(AssertionError, match="did not publish/load"):
        wait(timeout=2)
    stub.LoadCollection.assert_not_called()
