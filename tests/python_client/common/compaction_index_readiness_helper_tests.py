"""Server-independent regressions for compaction candidate index readiness."""

import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
import requests
from common import compaction_utils
from pymilvus import DataType, MilvusException
from pymilvus.grpc_gen import common_pb2

pytestmark = pytest.mark.tags("CompactionIntegrityUnit")


def _compaction_candidate_response(segment_ids=(1, 2, 3)):
    return SimpleNamespace(
        status=common_pb2.Status(),
        infos=[
            SimpleNamespace(
                segmentID=segment_id,
                collectionID=1,
                num_rows=100,
                is_sorted=True,
                state=common_pb2.SegmentState.Flushed,
                level=common_pb2.SegmentLevel.L1,
                storage_version=2,
            )
            for segment_id in segment_ids
        ],
    )


def _compaction_index_response(state=common_pb2.Finished, total_rows=300, indexed_rows=300, pending_rows=0):
    return SimpleNamespace(
        status=common_pb2.Status(),
        index_descriptions=[
            SimpleNamespace(
                index_name="vector",
                state=state,
                total_rows=total_rows,
                indexed_rows=indexed_rows,
                pending_index_rows=pending_rows,
                index_state_fail_reason="index worker failed",
            )
        ],
    )


@pytest.fixture
def compaction_index_wait(monkeypatch):
    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", "either")
    clock = SimpleNamespace(now=0.0)

    def advance(seconds):
        clock.now += seconds

    monkeypatch.setattr(compaction_utils, "time", SimpleNamespace(monotonic=lambda: clock.now, sleep=advance))
    stub = SimpleNamespace(
        GetPersistentSegmentInfo=Mock(side_effect=lambda *args, **kwargs: _compaction_candidate_response()),
        DescribeIndex=Mock(side_effect=lambda *args, **kwargs: _compaction_index_response()),
    )
    stub.GetVersion = Mock(return_value=SimpleNamespace(status=common_pb2.Status(), version="master-20261223-ba9b301"))
    handler = SimpleNamespace(_stub=stub)

    def wait(**kwargs):
        return compaction_utils.wait_for_compaction_eligible_segments(
            handler, "candidate_collection", minimum_segment_count=3, timeout=5, poll_interval=1, **kwargs
        )

    return clock, stub, wait


@pytest.mark.parametrize(
    "not_ready",
    [
        pytest.param(_compaction_index_response(state=common_pb2.InProgress, pending_rows=300), id="building"),
        pytest.param(_compaction_index_response(pending_rows=300), id="finished-ancestor-has-pending-sources"),
        pytest.param(_compaction_index_response(total_rows=0, indexed_rows=0), id="stale-empty-progress"),
        pytest.param(_compaction_index_response(total_rows=600, indexed_rows=600), id="stale-row-overcount"),
        pytest.param(_compaction_index_response(indexed_rows=200), id="incomplete-row-coverage"),
        pytest.param(SimpleNamespace(status=common_pb2.Status(), index_descriptions=[]), id="missing-description"),
    ],
)
def test_compaction_candidates_wait_for_index_coverage(compaction_index_wait, not_ready):
    clock, stub, wait = compaction_index_wait
    stub.DescribeIndex.side_effect = [not_ready, _compaction_index_response(), _compaction_index_response()]

    result = wait(index_name="vector")

    assert [segment.segment_id for segment in result] == [1, 2, 3]
    assert clock.now == 2
    assert stub.DescribeIndex.call_count == 3
    for call in stub.DescribeIndex.call_args_list:
        assert call.args[0].collection_name == "candidate_collection"
        assert call.args[0].index_name == "vector"


def test_compaction_candidates_restart_stability_after_index_regresses(compaction_index_wait):
    clock, stub, wait = compaction_index_wait
    stub.DescribeIndex.side_effect = [
        _compaction_index_response(),
        _compaction_index_response(pending_rows=100),
        _compaction_index_response(),
        _compaction_index_response(),
    ]

    wait(index_name="vector")

    assert stub.DescribeIndex.call_count == 4
    assert clock.now == 3


def test_compaction_candidates_restart_stability_for_replaced_sources(compaction_index_wait):
    clock, stub, wait = compaction_index_wait
    stub.GetPersistentSegmentInfo.side_effect = [
        _compaction_candidate_response(),
        _compaction_candidate_response((4, 5, 6)),
        _compaction_candidate_response((4, 5, 6)),
    ]

    result = wait(index_name="vector")

    assert [segment.segment_id for segment in result] == [4, 5, 6]
    assert stub.DescribeIndex.call_count == 3
    assert clock.now == 2


def test_compaction_candidates_index_failure_is_immediate(compaction_index_wait):
    clock, stub, wait = compaction_index_wait
    stub.DescribeIndex.side_effect = [_compaction_index_response(state=common_pb2.Failed)]

    with pytest.raises(AssertionError, match="Index vector.*failed: index worker failed"):
        wait(index_name="vector")

    assert stub.DescribeIndex.call_count == 1
    assert clock.now == 0


def test_compaction_candidates_pending_index_times_out_with_progress(compaction_index_wait):
    clock, stub, wait = compaction_index_wait
    stub.DescribeIndex.side_effect = lambda *args, **kwargs: _compaction_index_response(
        state=common_pb2.InProgress, indexed_rows=100, pending_rows=200
    )

    with pytest.raises(AssertionError, match="index vector:.*InProgress.*pending_index_rows.*200"):
        wait(index_name="vector")

    assert clock.now == 5
    assert stub.DescribeIndex.call_count == 5


def test_compaction_candidates_reject_late_index_completion(compaction_index_wait):
    clock, stub, wait = compaction_index_wait
    timeouts = []

    def describe(request, timeout, metadata):
        timeouts.append(timeout)
        clock.now += 1 if len(timeouts) == 1 else timeout + 0.01
        return _compaction_index_response()

    stub.DescribeIndex.side_effect = describe

    with pytest.raises(AssertionError, match="did not become stable compaction candidates.*5 seconds"):
        wait(index_name="vector")

    assert timeouts == [5, 3]
    assert clock.now == pytest.approx(5.01)


def test_compaction_candidates_do_not_retry_unrelated_index_errors(compaction_index_wait):
    clock, stub, wait = compaction_index_wait
    stub.DescribeIndex.side_effect = MilvusException(code=1100, message="invalid index request")

    with pytest.raises(MilvusException, match="invalid index request"):
        wait(index_name="vector")

    assert stub.DescribeIndex.call_count == 1
    assert clock.now == 0


def test_compaction_candidates_index_gate_is_opt_in(compaction_index_wait):
    clock, stub, wait = compaction_index_wait
    stub.DescribeIndex.side_effect = AssertionError("legacy caller must not describe indexes")

    assert len(wait()) == 3
    stub.DescribeIndex.assert_not_called()
    assert clock.now == 1


def test_compaction_waits_for_every_pk_lookup_and_restarts_after_regression(compaction_index_wait, monkeypatch):
    clock, stub, wait = compaction_index_wait
    snapshot = _compaction_candidate_response()
    snapshot.infos[1].is_sorted = snapshot.infos[2].is_sorted = False
    stub.GetPersistentSegmentInfo.side_effect = lambda *args, **kwargs: snapshot
    ready = Mock(side_effect=[dict.fromkeys(ids, True) for ids in [(2, 4), (2, 3), (3,), (2, 3), (2, 3)]])
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", lambda timeout: "either")
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", ready)

    assert [s.segment_id for s in wait(index_name="vector")] == [1, 2, 3]
    assert clock.now == 4
    assert [call.args for call in ready.call_args_list] == [(1, t) for t in (5, 4, 3, 2, 1)]
    assert stub.DescribeIndex.call_count == 3


@pytest.mark.parametrize("policy", ["none", "sorted"])
def test_mix_requires_sorted_inputs_without_lookup_builds(compaction_index_wait, monkeypatch, policy):
    clock, stub, wait = compaction_index_wait
    unsorted = _compaction_candidate_response()
    unsorted.infos[1].is_sorted = False
    stub.GetPersistentSegmentInfo.side_effect = [
        unsorted,
        unsorted,
        _compaction_candidate_response(),
        _compaction_candidate_response(),
    ]
    get_policy = Mock(return_value=policy)
    ready = Mock(return_value={1: True, 2: True, 3: True})
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", get_policy)
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", ready)
    assert all(s.is_sorted for s in wait(index_name="vector"))
    assert clock.now == 3
    assert get_policy.call_count == 2
    ready.assert_not_called()
    assert stub.DescribeIndex.call_count == 2


@pytest.mark.parametrize(
    "expected,server,legacy",
    [
        ("sorted", "master-20261223-ba9b301", True),
        ("either", "3.0-20261223-0514d775520", True),
        ("either", "v3.0.8", True),
        ("either", "3.0.0-beta", False),
        ("either", "master-20261223-ba9b301", False),
        ("pk_indexed", "3.0.8", False),
    ],
)
def test_mix_waits_for_sort_on_30(compaction_index_wait, monkeypatch, expected, server, legacy):
    _, stub, _ = compaction_index_wait
    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", expected)
    monkeypatch.setenv("MILVUS_MIXCOORD_MANAGEMENT_URI", "http://coord:9091")
    pending = _compaction_candidate_response()
    pending.infos[1].is_sorted = False
    sorted_inputs = _compaction_candidate_response((1, 4, 3))
    stub.GetPersistentSegmentInfo.side_effect = [pending, pending, sorted_inputs, sorted_inputs]
    stub.GetVersion.return_value.version = server
    handler = SimpleNamespace(_stub=stub)
    denied = Mock(
        return_value={
            "configs": [
                {"key": "dataCoord.segmentPKReadyPolicy", "error": "access to unregistered config key is denied"}
            ]
        }
    )
    monkeypatch.setattr(compaction_utils, "management_get", denied)

    def wait():
        return compaction_utils.wait_for_compaction_eligible_segments(handler, "c", 3, timeout=5, poll_interval=1)

    if legacy:
        assert [s.segment_id for s in wait()] == [1, 4, 3]
        assert stub.GetVersion.call_count == int(expected != "sorted")
        denied.assert_not_called()
    else:
        with pytest.raises(ValueError, match="cannot verify dataCoord.segmentPKReadyPolicy"):
            wait()
        denied.assert_called_once()


def test_mix_cannot_use_none_readiness(compaction_index_wait, monkeypatch):
    clock, stub, wait = compaction_index_wait
    candidates = _compaction_candidate_response()
    for segment in candidates.infos:
        segment.is_sorted = False
    stub.GetPersistentSegmentInfo.side_effect = lambda *args, **kwargs: candidates
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", lambda timeout: "none")
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", Mock(return_value={1: True, 2: True, 3: True}))
    with pytest.raises(AssertionError, match=r"pending PK lookup: \[1, 2, 3\].*policy=none"):
        wait(index_name="vector")
    assert clock.now == 5
    stub.DescribeIndex.assert_not_called()


def test_mix_rechecks_policy_and_shares_deadline(compaction_index_wait, monkeypatch):
    clock, stub, wait = compaction_index_wait
    candidates = _compaction_candidate_response()
    candidates.infos[1].is_sorted = False
    stub.GetPersistentSegmentInfo.side_effect = lambda *args, **kwargs: candidates
    modes = iter(["either", "none", "pk_indexed", "pk_indexed", "pk_indexed", "pk_indexed"])

    def policy(timeout):
        clock.now += 0.25
        return next(modes)

    ready = Mock(return_value={2: True})
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", policy)
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", ready)
    assert len(wait()) == 3
    assert [call.args for call in ready.call_args_list] == [(1, 4.75), (1, 3.25), (1, 1.75)]


def test_pending_pk_does_not_block_backup(compaction_index_wait, monkeypatch):
    clock, stub, wait = compaction_index_wait
    snapshot = _compaction_candidate_response()
    snapshot.infos[1].is_sorted = False
    stub.GetPersistentSegmentInfo.side_effect = lambda *args, **kwargs: snapshot
    ready = Mock(return_value={})
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", lambda timeout: "either")
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", ready)
    with pytest.raises(AssertionError, match=r"pending PK lookup: \[2\]"):
        wait()
    assert clock.now == 5
    ready.reset_mock()
    sources = compaction_utils.wait_for_stable_flushed_segments(
        SimpleNamespace(_stub=stub), "candidate_collection", expected_rows=300, timeout=5, poll_interval=1
    )
    assert [s.segment_id for s in sources] == [1, 2, 3]
    ready.assert_not_called()
    stub.DescribeIndex.assert_not_called()


@pytest.mark.parametrize(
    "uri,management_uri,endpoint",
    [
        ("proxy:19530", "", "http://proxy:9091"),
        ("https://[::1]:19530", "", "https://[::1]:9091"),
        ("http://proxy:19530", "http://localhost:19091/", "http://localhost:19091"),
    ],
)
def test_pk_readiness_requires_visible_matching_segment(monkeypatch, uri, management_uri, endpoint):
    from common.common_func import param_info

    monkeypatch.setenv("MILVUS_MANAGEMENT_URI", management_uri)
    monkeypatch.setattr(param_info, "param_uri", uri)
    monkeypatch.setattr(param_info, "param_secure", False)
    monkeypatch.setattr(param_info, "param_token", "")
    segment = {"collection_id": "1", "state": "Flushed", "level": "L1", "pk_lookup_ready": True}
    response = Mock()
    response.json.return_value = [
        dict(segment, segment_id="1"),
        dict(segment, segment_id="2", is_invisible=True),
        dict(segment, segment_id="3", is_importing=True),
        dict(segment, segment_id="4", collection_id="2"),
        dict(segment, segment_id="5", pk_lookup_ready=False),
        dict(segment, segment_id="6", state="Dropped"),
        dict(segment, segment_id="7", level="L0"),
        {"segment_id": "8", "collection_id": "1", "state": "Flushed", "level": "L1"},
    ]
    get = Mock(return_value=response)
    monkeypatch.setattr(compaction_utils.requests, "get", get)
    assert compaction_utils.pk_lookup_snapshot(1, 3) == {1: True, 5: False, 8: None}
    assert get.call_args.args == (f"{endpoint}/api/v1/_dc/segments",)
    assert get.call_args.kwargs["params"] == {"in": "dc", "collection_id": 1}
    assert get.call_args.kwargs["timeout"] == 3
    response.raise_for_status.assert_called_once()


@pytest.mark.parametrize("strict,manifest", [(False, False), (True, False), (True, True)])
def test_snapshot_config_uses_authenticated_management_request(monkeypatch, strict, manifest):
    from common.common_func import param_info
    from common.snapshot_import_common import ownership_runtime_config

    monkeypatch.setenv("MILVUS_MANAGEMENT_URI", "http://proxy:9091/")
    monkeypatch.setattr(param_info, "param_token", "tester:test-only")
    response = Mock()
    response.json.return_value = {
        "commonstorageuseloonffi": "true[FileSource]",
        "datanodetextinlinethreshold": "65536[FileSource]",
        "indexcoordsegmentminsegmentnumrowstoenableindex": "1024[FileSource]",
    }
    get = Mock(return_value=response)
    monkeypatch.setattr(compaction_utils.requests, "get", get)
    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", "pk_indexed" if strict else "either")
    check = Mock(return_value=manifest)
    monkeypatch.setattr("common.snapshot_import_common.writes_segment_indexes_to_manifest", check)
    settings = ownership_runtime_config()
    assert settings["target_storage_version"] == 3
    assert settings["require_pk_manifest"] is (strict and manifest)
    assert check.call_count == int(strict)
    assert get.call_args.args == ("http://proxy:9091/api/v1/_cluster/configs",)
    assert get.call_args.kwargs["auth"] == ("tester", "test-only")
    assert get.call_args.kwargs["allow_redirects"] is False
    assert get.call_args.kwargs["headers"]["X-Milvus-Admin-Request"] == "true"


def _loaded_segment(segment_id, num_rows, **kwargs):
    return SimpleNamespace(
        segment_id=segment_id,
        num_rows=num_rows,
        partition_id=4,
        storage_version=3,
        is_sorted=True,
        state_name="Sealed",
        node_ids=[9],
        level_name="L1",
        **kwargs,
    )


def _persistent(*segments):
    return [SimpleNamespace(**{**vars(s), "state_name": "Flushed"}) for s in segments]


def _evidence(rows, eligible):
    return {
        "segment_rows": rows,
        "segment_layout": {sid: (4, 3, True, "L1") for sid in rows},
        "eligible_segments": eligible,
        "index_id": 7,
    }


@pytest.mark.parametrize("view", ["DataCoord", "QueryView"])
@pytest.mark.parametrize(
    "field,bad",
    [
        ("level_name", "L2"),
        ("partition_id", 7),
        ("storage_version", 2),
        ("is_sorted", False),
        ("state_name", "Growing"),
    ],
)
def test_snapshot_rejects_inconsistent_physical_segments(view, field, bad):
    from common.snapshot_import_common import _snapshot_segment_rows

    segment = _loaded_segment(21, 4096)
    if view == "DataCoord":
        segment = _persistent(segment)[0]
    setattr(segment, field, bad)
    with pytest.raises(AssertionError):
        _snapshot_segment_rows([segment], {21: 4096}, {21: (4, 3, True, "L1")}, view)


def test_snapshot_rejects_missing_serving_node():
    from common.snapshot_import_common import _snapshot_segment_rows

    segment = _loaded_segment(21, 4096)
    segment.node_ids = []
    with pytest.raises(AssertionError, match="unplaced"):
        _snapshot_segment_rows([segment], {21: 4096}, {21: (4, 3, True, "L1")}, "QueryView")


@pytest.mark.parametrize(
    "bad",
    [None, "system_pk", "zero", "wrong_type", "wrong_vector", "pending", "coverage", "failed", "total", "missing_gate"],
)
def test_snapshot_handoff_requires_matching_indexes(monkeypatch, bad):
    from common import snapshot_import_common as snapshot

    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", "pk_indexed")
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", lambda timeout: "pk_indexed")
    monkeypatch.setattr(snapshot.time, "sleep", lambda seconds: None)
    gate = Mock(side_effect=[{21: False}, {21: None if bad == "missing_gate" else True}])
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", gate)
    client = Mock()
    client.describe_collection.return_value = {"collection_id": 11, "fields": [{"is_primary": True, "field_id": 102}]}
    segment = _loaded_segment(21, 4096, index_id=7, index_name="vec_index")
    if bad == "system_pk":
        segment.index_id, segment.index_name = -102, "STL_SORT"
    if bad == "zero":
        segment.index_id = 0
    if bad == "wrong_type":
        segment.index_name = "INVERTED"
    if bad == "wrong_vector":
        segment.index_id, segment.index_name = 6, "IVF_FLAT"
    client.list_segments.return_value = _persistent(segment)
    client.list_loaded_segments.side_effect = [[SimpleNamespace(segment_id=20, num_rows=4096, index_id=0)], [segment]]
    client.describe_index.return_value = {
        "field_name": "vec",
        "index_type": "IVF_FLAT",
        "pending_index_rows": int(bad == "pending"),
        "state": "Failed" if bad == "failed" else "Finished",
        "total_rows": 8192 if bad == "total" else 4096,
        "indexed_rows": 4095 if bad == "coverage" else 4096,
    }

    def check():
        snapshot.wait_for_owned_indexes(
            client,
            "test",
            _evidence({21: 4096}, [21]),
            "vec_index",
            "IVF_FLAT",
            4096,
        )

    if bad == "system_pk":
        with pytest.raises(AssertionError, match="exposed internal index"):
            check()
        assert gate.call_count == 1
        return
    if bad:
        with pytest.raises(AssertionError):
            check()
    else:
        check()
    assert gate.call_count == (1 if bad in ("wrong_type", "wrong_vector") else 2)


@pytest.mark.parametrize("delay", ["small_pk", "stale", "missing_small", "stale_dc", "foreign_small", "valid_small"])
def test_snapshot_requires_all_nonempty_segments(monkeypatch, delay):
    from common import snapshot_import_common as snapshot

    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", "pk_indexed")
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", lambda timeout: "pk_indexed")
    monkeypatch.setattr(snapshot.time, "sleep", lambda _: None)
    gate = Mock(
        side_effect=[{10: True, 11: delay not in ("small_pk", "foreign_small", "valid_small")}, {10: True, 11: True}]
    )
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", gate)
    client = Mock()
    client.describe_collection.return_value = {"collection_id": 1, "fields": [{"is_primary": True, "field_id": 100}]}
    large = _loaded_segment(10, 3900, index_id=7, index_name="vec_index")
    small = _loaded_segment(11, 196, index_id=0)
    if delay in ("foreign_small", "valid_small"):
        small.index_id, small.index_name = 7, "vec_index"
    old = SimpleNamespace(segment_id=9, num_rows=196, index_id=0)
    first = {
        "small_pk": [large, small],
        "stale": [large, small, old],
        "missing_small": [large, old],
        "foreign_small": [large, _loaded_segment(11, 196, index_id=999, index_name="vec_index")],
        "valid_small": [_loaded_segment(10, 3900, index_id=0), small],
    }
    client.list_loaded_segments.side_effect = [first.get(delay, [large, small]), [large, small]]
    client.list_segments.side_effect = [
        _persistent(large, old if delay == "stale_dc" else small),
        _persistent(large, small),
    ]
    client.describe_index.return_value = {
        "field_name": "vec",
        "index_type": "IVF_FLAT",
        "pending_index_rows": 0,
        "state": "Finished",
        "total_rows": 4096,
        "indexed_rows": 4096,
    }
    evidence = _evidence({10: 3900, 11: 196}, [10])
    if delay == "foreign_small":
        with pytest.raises(AssertionError, match="999"):
            snapshot.wait_for_owned_indexes(client, "test", evidence, "vec_index", "IVF_FLAT", 4096)
        client.list_loaded_segments.assert_called_once()
    else:
        snapshot.wait_for_owned_indexes(client, "test", evidence, "vec_index", "IVF_FLAT", 4096)
        assert gate.call_count == 2


@pytest.mark.parametrize("view", ["DataCoord", "QueryView"])
@pytest.mark.parametrize("counts", [(1, 1), (3899, 197), (3900, 195)])
@pytest.mark.parametrize("policy", ["either", "pk_indexed"])
def test_snapshot_rejects_per_segment_row_corruption(monkeypatch, view, counts, policy):
    from common import snapshot_import_common as snapshot

    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", policy)
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", lambda timeout: policy)
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", lambda *args: {10: True, 11: True})
    client = Mock()
    client.describe_collection.return_value = {"collection_id": 1, "fields": [{"is_primary": True, "field_id": 100}]}
    client.describe_index.return_value = {
        "field_name": "vec",
        "index_type": "IVF_FLAT",
        "pending_index_rows": 0,
        "state": "Finished",
        "total_rows": 4096,
        "indexed_rows": 4096,
    }

    def segments(rows):
        return [
            _loaded_segment(10, rows[0], index_id=7, index_name="vec_index"),
            _loaded_segment(11, rows[1], index_id=0),
        ]

    client.list_segments.return_value = _persistent(*segments(counts if view == "DataCoord" else (3900, 196)))
    client.list_loaded_segments.return_value = segments(counts if view == "QueryView" else (3900, 196))
    evidence = _evidence({10: 3900, 11: 196}, [10])
    with pytest.raises(AssertionError, match=f"{view} row mismatch"):
        snapshot.wait_for_owned_indexes(client, "test", evidence, "vec_index", "IVF_FLAT", 4096)


def test_imported_mix_frontier():
    from pymilvus.client.types import CompactionTaskState, CompactionType

    def plan(sources, targets, kind=CompactionType.MixCompaction, state=CompactionTaskState.Completed):
        return SimpleNamespace(sources=sources, targets=targets, compaction_type=kind, state=state, failure_reason="")

    inputs, groups = {1, 2, 3}, [{1}, {2}]
    outputs = compaction_utils.imported_mix_outputs(inputs, groups, [plan([4], [6, 7]), plan([1, 2], [4, 5])])
    assert outputs == ({3, 5, 6, 7}, {1, 2, 4})
    for duplicate in [plan([1, 1, 2], [4]), plan([1, 2], [4, 4])]:
        with pytest.raises(AssertionError, match="duplicate Mix"):
            compaction_utils.imported_mix_outputs(inputs, groups, [duplicate])
    for wrong in [
        plan([1, 2], [4], CompactionType.Level0DeleteCompaction),
        plan([1, 2], [4], state=CompactionTaskState.Failed),
        plan([1, 3], [4]),
    ]:
        with pytest.raises(AssertionError, match="no successful Mix"):
            compaction_utils.imported_mix_outputs(inputs, groups, [wrong])


@pytest.mark.parametrize("keys", [[1, 3, 2, 4], ["k1", "k2", "k10", "k3"]])
def test_pk_cursor_rejects_cross_page_regression(keys):
    from milvus_client.test_milvus_client_pk_lookup import _check_iterator

    client = Mock()
    cursor = client.query_iterator.return_value
    rows = [{"id": key, "row_token": str(key)} for key in keys]
    cursor.next.side_effect = [rows[:2], rows[2:], []]
    with pytest.raises(AssertionError, match="PK order regressed"):
        _check_iterator(client, "test", {key: str(key) for key in keys}, 2)
    cursor.close.assert_called_once()


@pytest.mark.parametrize("with_management", [False, True])
def test_large_pk_iterator(monkeypatch, with_management):
    from milvus_client import test_milvus_client_pk_lookup as lookup

    monkeypatch.setenv("MILVUS_MANAGEMENT_URI", "http://proxy:9091" if with_management else "")
    window = Mock(return_value=1)
    monkeypatch.setattr(lookup, "query_window", window)
    client = Mock()
    client.query.side_effect = [[{"id": 1}], MilvusException(message="invalid max query result window")]
    cursor = Mock()
    cursor.next.side_effect = [[{"id": 1, "row_token": "one"}], []]
    client.query_iterator.side_effect = [MilvusException(message="invalid max query result window"), cursor]
    lookup._check_large_iterator(client, "c", {1: "one"})
    sizes = [call.kwargs["batch_size"] for call in client.query_iterator.call_args_list]
    assert len(sizes) == 2 and sizes[0] > sizes[1]
    assert window.call_count == int(with_management)
    assert [c.kwargs["offset"] for c in client.query.call_args_list] == ([0, 1] if with_management else [])
    cursor.close.assert_called_once()
    client.query_iterator.side_effect = MilvusException(message="other failure")
    with pytest.raises(MilvusException, match="other failure"):
        lookup._check_large_iterator(client, "c", {1: "one"})


@pytest.mark.parametrize(
    "config,expected",
    [
        ({"datacoordsegmentpkreadypolicy": "auto[FileSource]"}, 16384),
        ({"quotaandlimits.limits.maxqueryresultwindow": "8192[FileSource]"}, 8192),
        ({"quotaandlimitslimitsmaxqueryresultwindow": "32768[EtcdSource]"}, 32768),
    ],
)
def test_query_window(monkeypatch, config, expected):
    from common import pk_lookup_oracle as lookup

    monkeypatch.setattr(lookup, "management_get", lambda *args, **kwargs: config)
    assert lookup.query_window() == expected


@pytest.mark.parametrize("config", [{}, {"error": "access denied"}, []])
def test_query_window_requires_proxy_config(monkeypatch, config):
    from common import pk_lookup_oracle as lookup

    monkeypatch.setattr(lookup, "management_get", lambda *args, **kwargs: config)
    with pytest.raises(ValueError, match="Proxy configuration unavailable"):
        lookup.query_window()


@pytest.mark.parametrize(
    "bad", [{"indexed_rows": 0, "pending_index_rows": 4096}, {"total_rows": 8192}, {"state": "Failed"}]
)
def test_user_pk_index_requires_complete_coverage(bad):
    from common.pk_lookup_oracle import assert_index_coverage

    info = dict(
        field_name="id",
        index_type="STL_SORT",
        state="Finished",
        indexed_rows=4096,
        total_rows=4096,
        pending_index_rows=0,
    )
    assert_index_coverage(info, "id", "STL_SORT", 4096)
    with pytest.raises(AssertionError):
        assert_index_coverage(info | bad, "id", "STL_SORT", 4096)


def _pk_index_response(info):
    description = SimpleNamespace(
        **(info | {"state": common_pb2.IndexState.Value(info["state"])}),
        index_name="user_pk",
        params=[SimpleNamespace(key="index_type", value=info["index_type"])],
    )
    return SimpleNamespace(status=common_pb2.Status(), index_descriptions=[description])


@pytest.mark.parametrize("pending", [0, 1, 4097])
def test_user_pk_coverage_after_upsert(monkeypatch, pending):
    from common import pk_lookup_oracle as oracle

    client = Mock()
    ready = dict(
        field_name="id", index_type="TRIE", state="Finished", indexed_rows=4097, total_rows=4097, pending_index_rows=0
    )
    stale = dict(ready, indexed_rows=4097 - pending, pending_index_rows=pending)
    if not pending:
        stale.update(total_rows=4096, indexed_rows=4096)
    describe = client._get_connection.return_value._stub.DescribeIndex
    describe.side_effect = [_pk_index_response(stale), _pk_index_response(ready)]
    monkeypatch.setattr(oracle.time, "sleep", Mock())
    oracle.wait_for_user_pk_coverage(client, "c", "TRIE", 4097)
    assert describe.call_count == 2
    with pytest.raises(AssertionError):
        oracle.assert_index_coverage(stale, "id", "TRIE", 4097)


@pytest.mark.parametrize("failed", [False, True])
def test_user_pk_coverage_fails_closed(monkeypatch, failed):
    from common import pk_lookup_oracle as oracle

    client = Mock()
    describe = client._get_connection.return_value._stub.DescribeIndex
    describe.return_value = _pk_index_response(
        dict(
            field_name="id",
            index_type="TRIE",
            state="Failed" if failed else "Finished",
            indexed_rows=4096,
            total_rows=4097,
            pending_index_rows=1,
        )
    )
    clock = SimpleNamespace(now=0)
    clock.monotonic = lambda: clock.now
    clock.sleep = lambda duration: setattr(clock, "now", clock.now + duration)
    monkeypatch.setattr(oracle, "time", clock)
    monkeypatch.setattr(compaction_utils, "time", clock)
    with pytest.raises(AssertionError, match="user_pk"):
        oracle.wait_for_user_pk_coverage(client, "c", "TRIE", 4097, timeout=2)
    assert describe.call_count == (1 if failed else 2)


@pytest.mark.parametrize("strict", [True, False])
def test_import_checks_exact_pk_ids_even_if_sorted(monkeypatch, strict):
    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", "pk_indexed" if strict else "either")
    policy = Mock(return_value="pk_indexed")
    gate = Mock(side_effect=[{1: True, 3: True}, {1: True, 2: False}, {1: True, 2: True}])
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", policy)
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", gate)
    monkeypatch.setattr(compaction_utils.time, "sleep", lambda _: None)
    compaction_utils.wait_for_strict_pk_indexes(42, {1, 2})
    assert gate.call_count == (3 if strict else 0)
    if strict:
        policy.return_value = "either"
        with pytest.raises(AssertionError, match="either"):
            compaction_utils.wait_for_strict_pk_indexes(42, {1, 2})


@pytest.mark.parametrize("bad", [None, "duplicate_page", "missing_last_page"])
def test_pk_visibility_uses_windowed_scan(monkeypatch, bad):
    from common import pk_lookup_oracle as oracle

    rows = [{"id": i, "vector": [0.0] * 4} for i in range(4096)]
    client = Mock()
    client.query.side_effect = lambda name, filter, output_fields, **kwargs: (
        [{"count(*)": len(rows)}]
        if output_fields == ["count(*)"]
        else [rows[i] for i in json.loads(filter.removeprefix("id in "))]
    )
    client.get.side_effect = lambda name, ids, **kwargs: [rows[i] for i in ids]
    monkeypatch.setattr(oracle, "management_get", Mock(side_effect=AssertionError("unexpected management call")))
    monkeypatch.setattr(oracle, "assert_filtered_search", lambda *args: None)
    iterator = client.query_iterator.return_value
    pages = [rows[i : i + 1024] for i in range(0, len(rows), 1024)]
    if bad == "duplicate_page":
        pages[-1] = pages[0]
    elif bad == "missing_last_page":
        pages.pop()
    iterator.next.side_effect = pages + [[]]
    if bad:
        with pytest.raises(AssertionError):
            oracle.assert_visible(client, "c", rows)
    else:
        oracle.assert_visible(client, "c", rows)
        assert max(len(c.kwargs["ids"]) for c in client.get.call_args_list) <= 1024
    assert client.query_iterator.call_args.kwargs["batch_size"] == 1024
    iterator.close.assert_called_once()


@pytest.mark.parametrize("bad", ["malformed", "late"])
def test_import_rejects_invalid_or_late_readiness(monkeypatch, bad):
    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", "pk_indexed")
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", lambda timeout: "pk_indexed")
    clock = SimpleNamespace(now=0)
    monkeypatch.setattr(compaction_utils, "time", SimpleNamespace(monotonic=lambda: clock.now, sleep=Mock()))

    def snapshot(collection, timeout):
        assert collection == 42
        if bad == "late":
            clock.now += timeout
            return {1: True}
        return {1: 1}

    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", snapshot)
    with pytest.raises(AssertionError, match="missing DataCoord|expected PK indexes"):
        compaction_utils.wait_for_strict_pk_indexes(42, {1}, timeout=2)


@pytest.mark.parametrize("fault", ["first_policy", "dc", "last_policy"])
def test_pk_readiness_retries_whole_sample(compaction_index_wait, monkeypatch, fault):
    clock, _, _ = compaction_index_wait
    # A failed final policy check must invalidate the previous positive DC sample.
    mode = "pk_indexed"
    actions = {
        "first_policy": [requests.ReadTimeout(), mode],
        "dc": [mode, mode],
        "last_policy": [mode, requests.ReadTimeout(), mode],
    }
    samples = {
        "first_policy": [{21: False}],
        "dc": [requests.ConnectionError("connection reset"), {21: False}],
        "last_policy": [{21: True}, {21: False}],
    }
    policy = Mock(side_effect=actions[fault])
    gate = Mock(side_effect=samples[fault])
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", policy)
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", gate)
    assert compaction_utils.strict_pk_snapshot(11, {21}, 5) == {21: False}
    assert 0 < clock.now < 5
    assert policy.call_count == len(actions[fault])
    assert gate.call_count == len(samples[fault])
    gate.assert_called_with(11, 5 - clock.now)


@pytest.mark.parametrize(
    "error,count",
    [(requests.ReadTimeout(), 3), (requests.HTTPError(), 1), (requests.exceptions.SSLError(), 1), (ValueError(), 1)],
)
def test_pk_readiness_bounded_retries(compaction_index_wait, monkeypatch, error, count):
    policy = Mock(side_effect=error)
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", policy)
    with pytest.raises(type(error)):
        compaction_utils.strict_pk_snapshot(11, {21}, 5)
    assert policy.call_count == count


def test_pk_readiness_retry_preserves_deadline(compaction_index_wait, monkeypatch):
    clock, _, _ = compaction_index_wait
    policy = Mock(side_effect=requests.ReadTimeout())
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", policy)
    assert compaction_utils.strict_pk_snapshot(11, {21}, 0.01) == {}
    assert clock.now <= 0.01
    policy.assert_called_once_with(0.01)


@pytest.mark.parametrize("policy", ["pk_indexed ", "bad", ""])
@pytest.mark.parametrize("kind", ["import", "snapshot", "manifest"])
def test_import_rejects_invalid_pk_policy(monkeypatch, kind, policy):
    from common import snapshot_import_common as snapshot

    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", policy)
    client = Mock()
    client.describe_collection.side_effect = AssertionError("unexpected RPC")
    monkeypatch.setattr(snapshot, "management_get", Mock(side_effect=AssertionError("unexpected HTTP request")))
    with pytest.raises(ValueError, match="MILVUS_EXPECTED_PK_POLICY"):
        if kind == "import":
            compaction_utils.wait_for_strict_pk_indexes(11, {21})
        elif kind == "manifest":
            snapshot.ownership_runtime_config()
        else:
            snapshot.wait_for_owned_indexes(client, "c", _evidence({21: 4096}, [21]), "vec_index", "IVF_FLAT", 4096)


@pytest.mark.parametrize("kind", ["import", "snapshot"])
@pytest.mark.parametrize("transition", ["between_polls", "during_sample"])
def test_strict_import_rejects_policy_change(monkeypatch, kind, transition):
    from common import snapshot_import_common as snapshot

    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", "pk_indexed")
    monkeypatch.setattr(compaction_utils.time, "sleep", lambda _: None)
    policy = Mock(side_effect=["pk_indexed", "none"])
    gate = Mock(side_effect=[{21: transition == "during_sample"}, {21: True}])
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", policy)
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", gate)
    client = Mock()
    client.describe_collection.return_value = {"collection_id": 11}
    segment = _loaded_segment(21, 4096, index_id=7, index_name="vec_index")
    client.list_segments.return_value = _persistent(segment)
    client.list_loaded_segments.return_value = [segment]
    evidence = _evidence({21: 4096}, [21])
    with pytest.raises(AssertionError, match="MixCoord reports none"):
        if kind == "import":
            compaction_utils.wait_for_strict_pk_indexes(11, {21})
        else:
            snapshot.wait_for_owned_indexes(client, "test", evidence, "vec_index", "IVF_FLAT", 4096)
    assert gate.call_count == 1
    assert policy.call_count == 2


@pytest.mark.parametrize("size", [0, 1, 5])
def test_pk_lifecycle_needs_only_grpc(monkeypatch, size):
    from common import pk_lookup_oracle as oracle

    monkeypatch.setattr(oracle, "management_get", Mock(side_effect=AssertionError("unexpected management call")))
    monkeypatch.setattr(oracle, "assert_filtered_search", Mock())
    rows = [{"id": i, "vector": [0.0] * 4} for i in range(size)]
    client = Mock()
    client.query.side_effect = [[{"count(*)": size}], rows, rows]
    client.get.return_value = rows
    oracle.assert_visible(client, "c", rows, missing=[99])
    client.query_iterator.assert_not_called()
    client.get.assert_called_once()


@pytest.mark.parametrize("size", [1023, 1024, 4096])
def test_pk_visibility_retries_small_proxy_window(monkeypatch, size):
    from common import pk_lookup_oracle as oracle

    rows = [{"id": i, "vector": [0.0] * 4} for i in range(size)]
    client = Mock()
    window_error = MilvusException(message="invalid max query result window")

    def query(name, filter, output_fields, **kwargs):
        if output_fields == ["count(*)"]:
            return [{"count(*)": size}]
        if kwargs.get("limit", 0) > 512:
            raise window_error
        return [rows[i] for i in json.loads(filter.removeprefix("id in ")) if i < size]

    client.query.side_effect = query
    client.get.side_effect = lambda name, ids, **kwargs: [rows[i] for i in ids if i < size]
    monkeypatch.setattr(oracle, "management_get", Mock(side_effect=AssertionError("unexpected management call")))
    monkeypatch.setattr(oracle, "assert_filtered_search", lambda *args: None)
    partial, small = Mock(), Mock()
    partial.next.side_effect = [rows[:512], window_error]
    small.next.side_effect = [rows[i : i + 512] for i in range(0, size, 512)] + [[]]
    client.query_iterator.side_effect = [partial, small] if size >= 1024 else [small]
    oracle.assert_visible(client, "c", rows, [size])
    if size >= 1024:
        partial.close.assert_called_once()
    small.close.assert_called_once()
    assert client.query_iterator.call_args.kwargs["batch_size"] == 512
    assert max(len(c.kwargs["ids"]) for c in client.get.call_args_list) <= 512
    client.query_iterator.side_effect = MilvusException(message="other failure")
    with pytest.raises(MilvusException, match="other failure"):
        oracle.assert_visible(client, "c", rows)


@pytest.mark.parametrize(
    "value,expected",
    [("false", False), ("true", True), (None, True), ("invalid", None), ("tRuE", None), ("1", True), ("f", False)],
)
def test_snapshot_manifest_mode_from_mixcoord(monkeypatch, value, expected):
    monkeypatch.setenv("MILVUS_MIXCOORD_MANAGEMENT_URI", "http://coord:9091")
    key = "dataCoord.index.writeSegmentIndexToManifest"
    item = {"error": "key not found"} if value is None else {"value": value}
    read = Mock(return_value={"configs": [dict(item, key=key)]})
    monkeypatch.setattr(compaction_utils, "management_get", read)
    if expected is None:
        with pytest.raises(ValueError):
            compaction_utils.writes_segment_indexes_to_manifest(3)
    else:
        assert compaction_utils.writes_segment_indexes_to_manifest(3) is expected
    read.assert_called_once_with("/management/config/get", {"keys": key}, 3, "http://coord:9091")


@pytest.mark.parametrize(
    "fault",
    [
        None,
        "duplicate",
        "missing",
        "index_id",
        "field_id",
        "index_type",
        "num_rows",
        "path",
        "index_file_keys",
        "serialized_size",
        "empty",
        "build_id",
        "index_version",
        "zero_version_and_path",
        "flipped_id",
        "extra_user",
        "wrong_name",
        "optional_marker_false",
        "legacy_missing_marker",
        "marker_false",
        "marker_absent",
        "legacy_v1",
        "index_name",
        "mem_size",
        "noncanonical",
        "legacy_v0",
    ],
)
def test_snapshot_pk_manifest_ownership(fault):
    from common.snapshot_import_common import IndexEvidencePending, _owned_pk_files

    segment = {"segment_id": 5, "partition_id": 4, "num_of_rows": 3, "manifest_has_index": True}
    entry = dict(
        index_id=-100,
        index_name="__milvus_pk_lookup",
        mem_size=10,
        field_id=100,
        index_type="STL_SORT",
        num_rows=3,
        serialized_size=7,
        index_file_keys=["a", "b"],
        index_store_path_version=2,
        build_id=17,
        index_version=1,
        path="17/1",
    )
    manifest = {"indexes": [entry]}
    store = Mock()
    store.stat_object.side_effect = [SimpleNamespace(size=n) for n in ([0, 7] if fault == "empty" else [3, 4])]
    base = "root/insert_log/3/4/5"

    def inspect(required=True):
        return _owned_pk_files(store, "bucket", base, manifest, segment, 100, "root", 3, required)

    if fault in ("flipped_id", "extra_user", "wrong_name", "optional_marker_false"):
        if fault == "flipped_id":
            entry["index_id"] = 100
        elif fault == "extra_user":
            manifest["indexes"].append(dict(entry, index_id=100, index_file_keys=["missing"]))
        elif fault == "wrong_name":
            entry["index_name"] = "user_sort"
        else:
            segment["manifest_has_index"] = False
        with pytest.raises(AssertionError):
            inspect(required=fault in ("extra_user", "wrong_name"))
    elif fault == "missing":
        manifest["indexes"] = []
        assert inspect(False) == []
        with pytest.raises(IndexEvidencePending):
            inspect()
    elif fault == "legacy_missing_marker":
        del segment["manifest_has_index"]
        assert inspect(False) == [base + "/_index/17/1/a", base + "/_index/17/1/b"]
    elif fault in ("legacy_v1", "legacy_v0"):
        version = int(fault[-1])
        suffix = "index_v1/3/4/5/17/1" if version else "index_files/17/1/4/5"
        entry.update(index_store_path_version=version, path="../../../../../" + suffix)
        with pytest.raises(AssertionError, match="segment-rooted"):
            inspect()
        assert inspect(False) == [f"root/{suffix}/a", f"root/{suffix}/b"]
    elif fault is None:
        assert inspect() == [base + "/_index/17/1/a", base + "/_index/17/1/b"]
    else:
        if fault == "marker_false":
            segment["manifest_has_index"] = False
        elif fault == "marker_absent":
            del segment["manifest_has_index"]
        elif fault == "noncanonical":
            entry["path"] = "17//1"
        elif fault == "zero_version_and_path":
            entry.update(index_version=0, path="17/0")
        elif fault == "duplicate":
            manifest["indexes"].append(entry)
        elif fault != "empty":
            entry[fault] = {
                "path": "../../6/_index/17/1",
                "index_name": "",
                "mem_size": -1,
                "index_file_keys": [],
                "index_type": "INVERTED",
                "index_id": -101,
            }.get(fault, 0)
        with pytest.raises(AssertionError):
            inspect()


def test_pk_search_rejects_reversed_scores_for_equidistant_rows():
    from common.pk_lookup_oracle import assert_filtered_search

    client = Mock()
    rows = {i: {"id": i, "vector": [float(i)]} for i in (1, -1)}
    client.search.return_value = [[{"id": i, "entity": row, "distance": 1.0 + i * 1e-6} for i, row in rows.items()]]
    with pytest.raises(AssertionError):
        assert_filtered_search(client, "c", "", rows, [0.0])
    client.search.return_value[0].reverse()
    assert_filtered_search(client, "c", "", rows, [0.0])


@pytest.mark.parametrize("is_sorted", [None, False, True])
@pytest.mark.parametrize("marker", [None, False, True])
def test_inline_v3_snapshot_flags(monkeypatch, is_sorted, marker):
    from common import snapshot_import_common as snapshot

    meta = {"partition_id": "4", "num_of_rows": "4096", "segment_level": "L1", "channel_name": "c0"}
    if is_sorted is not None:
        meta["is_sorted"] = is_sorted
    if marker is not None:
        meta["manifest_has_index"] = marker
    data = {
        "layout": 1,
        "format_version": 6,
        "segment_ids": [21],
        "storagev2_manifest_list": [{"segment_id": 21, "segment_meta": meta}],
    }
    monkeypatch.setattr(snapshot, "_read_object", lambda *args: json.dumps(data).encode())
    _, segments, _, _ = snapshot._read_snapshot_segments(
        None, "b", "s3://minio/b/root/snapshots/9/metadata/8.json", "referenced"
    )
    assert segments[0]["is_sorted"] is bool(is_sorted)
    assert segments[0]["manifest_has_index"] is bool(marker)


@pytest.mark.parametrize("dtype", [DataType.INT64, DataType.VARCHAR])
def test_filtered_search_rejects_stale_vector_score(dtype):
    from common.pk_lookup_oracle import assert_filtered_search, make_row

    probe = make_row(dtype, 0, 2)["vector"]
    updated = make_row(dtype, 4095, 2)
    stale = make_row(dtype, 4095)

    def distance(row):
        return sum((x - y) ** 2 for x, y in zip(row["vector"], probe, strict=True))

    key = updated["id"]
    hit = {"id": key, "entity": updated, "distance": distance(stale)}
    client = Mock()
    client.search.return_value = [[hit]]
    with pytest.raises(AssertionError):
        assert_filtered_search(client, "c", "", {key: updated}, probe)
    hit["distance"] = distance(updated)
    assert_filtered_search(client, "c", "", {key: updated}, probe)


def test_cluster_never_reads_mixcoord_settings_from_proxy(monkeypatch):
    monkeypatch.setenv("MILVUS_CLUSTER_ENABLED", "true")
    monkeypatch.setenv("MILVUS_MANAGEMENT_URI", "http://proxy:9091")
    monkeypatch.setenv("MILVUS_MIXCOORD_MANAGEMENT_URI", "")
    get = Mock()
    monkeypatch.setattr(compaction_utils, "management_get", get)
    with pytest.raises(AssertionError, match="MILVUS_MIXCOORD_MANAGEMENT_URI"):
        compaction_utils.pk_ready_policy(1)
    get.assert_not_called()


@pytest.mark.parametrize("server,ready", [("3.0.8", True), ("master-20261223-ba9b301", False)])
def test_snapshot_omitted_queryview_version(monkeypatch, server, ready):
    from common.snapshot_import_common import wait_for_owned_indexes

    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", "sorted")
    client = Mock()
    client._get_connection.return_value._stub.GetVersion.return_value = SimpleNamespace(
        status=common_pb2.Status(), version=server
    )
    client.describe_collection.return_value = {"fields": [{"is_primary": True, "field_id": 100}]}
    segment = _loaded_segment(21, 4096, index_id=7, index_name="vec_index")
    client.list_segments.return_value = _persistent(segment)
    segment.storage_version = 0
    client.list_loaded_segments.return_value = [segment]
    client.describe_index.return_value = dict(
        field_name="vec",
        index_type="IVF_FLAT",
        state="Finished",
        total_rows=4096,
        indexed_rows=4096,
        pending_index_rows=0,
    )

    def check():
        wait_for_owned_indexes(client, "c", _evidence({21: 4096}, [21]), "vec_index", "IVF_FLAT", 4096)

    if ready:
        check()
    else:
        with pytest.raises(AssertionError, match="layout mismatch"):
            check()
    client._get_connection.return_value._stub.GetVersion.assert_called_once()


def test_snapshot_queryview_exhausts_deadline(monkeypatch):
    from common import snapshot_import_common as snapshot

    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", "sorted")
    clock = SimpleNamespace(now=0)
    monkeypatch.setattr(snapshot, "time", SimpleNamespace(monotonic=lambda: clock.now))
    client = Mock()
    client.describe_collection.return_value = {"fields": [{"is_primary": True, "field_id": 100}]}
    segment = _loaded_segment(21, 4096, index_id=7, index_name="vec_index")
    client.list_segments.return_value = _persistent(segment)

    def delayed_view(*args, **kwargs):
        clock.now += 100
        segment.storage_version = 0
        return [segment]

    client.list_loaded_segments.side_effect = delayed_view
    with pytest.raises(AssertionError, match="FN-17 expected"):
        snapshot.wait_for_owned_indexes(client, "c", _evidence({21: 4096}, [21]), "vec_index", "IVF_FLAT", 4096)
    client._get_connection.return_value._stub.GetVersion.assert_not_called()
    client.describe_index.assert_not_called()


@pytest.mark.parametrize("swapped", [False, True])
def test_pk_visibility_is_scoped_to_partition(swapped):
    from common.pk_lookup_oracle import assert_visible, make_row

    own, peer = [make_row(DataType.INT64, i) for i in (0, 1)]
    client = Mock()
    client.query.side_effect = [[{"count(*)": 1}], [peer if swapped else own], [own]]
    client.get.return_value = [own]
    client.search.return_value = [[{"id": 0, "entity": own, "distance": 0.0}]]

    def check():
        assert_visible(client, "c", [own], missing=[peer["id"]], partition="p0")

    if swapped:
        with pytest.raises(AssertionError):
            check()
        return
    check()
    for method in (client.query, client.get, client.search):
        assert method.called
        assert all(call.kwargs["partition_names"] == ["p0"] for call in method.call_args_list)
    assert client.get.call_args.kwargs["ids"] == [0, 1]
    assert client.search.call_args.kwargs["filter"] == "id in [0, 1]"


@pytest.mark.parametrize(
    "raw, expected", [("true", True), ("false", False), ("1", True), ("0", False), ("T", True), ("F", False)]
)
def test_schema_bump_uses_mixcoord_setting(monkeypatch, raw, expected):
    key = "dataCoord.compaction.bumpSchemaVersion.enabled"
    monkeypatch.setenv("MILVUS_MANAGEMENT_URI", "http://proxy:9091")
    monkeypatch.setenv("MILVUS_MIXCOORD_MANAGEMENT_URI", "http://mixcoord:9091")

    def get(url, **kwargs):
        response = Mock()
        if url == "http://proxy:9091/api/v1/_cluster/configs":
            response.json.return_value = {key.lower(): f"{str(not expected).lower()}[FileSource]"}
        else:
            assert url == "http://mixcoord:9091/management/config/get"
            assert kwargs["params"] == {"keys": key}
            response.json.return_value = {"configs": [{"key": key, "value": raw}]}
        return response

    monkeypatch.setattr(compaction_utils.requests, "get", get)
    assert compaction_utils.is_schema_bump_enabled() is expected


@pytest.mark.parametrize("raw", ["TrUe", "false "])
def test_schema_bump_rejects_malformed_bool(monkeypatch, raw):
    key = "dataCoord.compaction.bumpSchemaVersion.enabled"
    monkeypatch.setattr(compaction_utils, "_mixcoord_settings", Mock(return_value=[{"key": key, "value": raw}]))
    with pytest.raises(ValueError, match="invalid setting"):
        compaction_utils.is_schema_bump_enabled()


@pytest.mark.parametrize("key", ["enableCompaction", "sortCompaction.enable", "statsTask.enable"])
@pytest.mark.parametrize(
    "raw", ["1", "t", "T", "TRUE", "True", "true", "0", "f", "F", "FALSE", "False", "false", "tRuE", "false "]
)
def test_auto_pk_go_bool(monkeypatch, key, raw):
    def settings(keys, timeout):
        return [
            {"key": k, "value": raw if k == "dataCoord." + key else "auto" if k.endswith("Policy") else "true"}
            for k in keys
        ]

    monkeypatch.setattr(compaction_utils, "_mixcoord_settings", settings)
    if raw in {"tRuE", "false "}:
        with pytest.raises(ValueError):
            compaction_utils.pk_ready_policy(1)
    else:
        expected = "either" if raw in {"1", "t", "T", "TRUE", "True", "true"} else "none"
        assert compaction_utils.pk_ready_policy(1) == expected


@pytest.mark.parametrize("raw,expected", [("true", "none"), ("TRUE", "either"), ("1", "either"), (None, "none")])
def test_auto_pk_fallback_uses_unparsed_sort_value(monkeypatch, raw, expected):
    def settings(keys, timeout):
        values = ["auto", "true", raw, "false"]
        return [
            dict(key=k, **({"value": v} if v is not None else {"error": "key not found"}))
            for k, v in zip(keys, values, strict=True)
        ]

    monkeypatch.setattr(compaction_utils, "_mixcoord_settings", settings)
    assert compaction_utils.pk_ready_policy(1) == expected


def test_snapshot_detects_wrong_captured_level():
    from common.snapshot_import_common import _snapshot_segment_rows

    with pytest.raises(AssertionError, match="layout mismatch"):
        _snapshot_segment_rows(
            _persistent(_loaded_segment(21, 4096)), {21: 4096}, {21: (4, 3, True, "L2")}, "DataCoord"
        )


@pytest.mark.parametrize("policy", ["either", "sorted", "none"])
def test_lifecycle_only_requires_dc_in_strict_mode(monkeypatch, policy):
    from common import pk_lookup_oracle as oracle

    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", policy)
    client = Mock()
    check = Mock()
    monkeypatch.setattr(oracle, "strict_pk_snapshot", check)
    original = oracle.wait_for_lifecycle_indexes(client, "c", 4096)
    oracle.assert_lifecycle_indexes_preserved(original)
    client.list_segments.assert_not_called()
    check.assert_not_called()


@pytest.mark.parametrize("missing", [None, 21, 22])
def test_lifecycle_preserves_original_and_upsert_index(monkeypatch, missing):
    from common import pk_lookup_oracle as oracle

    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", "pk_indexed")
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", lambda _: "pk_indexed")
    monkeypatch.setattr(compaction_utils.time, "sleep", lambda _: None)
    # A later positive observation must not rescue a missing lookup at drop.
    both = {21: True, 22: True}
    after_drop = {key: True for key in both if key != missing}
    gate = Mock(side_effect=[{21: True}, {21: True, 22: False}, both, after_drop, both])
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", gate)
    client = Mock()
    first = _loaded_segment(21, 4096, collection_id=42)
    upsert = _loaded_segment(22, 1, collection_id=42)
    delta = _loaded_segment(23, 2, collection_id=42)
    delta.level_name = "L0"
    client.list_segments.side_effect = [_persistent(first), _persistent(delta, upsert, first)]
    original = oracle.wait_for_lifecycle_indexes(client, "c", 4096)
    flushed = oracle.wait_for_lifecycle_indexes(client, "c", 4097, original)
    assert flushed == (42, {21: 4096, 22: 1})
    assert gate.call_count == 3
    if missing is None:
        oracle.assert_lifecycle_indexes_preserved(flushed)
    else:
        with pytest.raises(AssertionError, match="system PK index lost"):
            oracle.assert_lifecycle_indexes_preserved(flushed)
    assert gate.call_count == 4


@pytest.mark.parametrize("replacement", [[(21, 4097)], [(31, 4096), (22, 1)], [(21, 4096)]])
def test_lifecycle_rejects_replaced_or_incomplete_l1s(monkeypatch, replacement):
    from common import pk_lookup_oracle as oracle

    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", "pk_indexed")
    client = Mock()
    client.list_segments.return_value = _persistent(
        *[_loaded_segment(sid, rows, collection_id=42) for sid, rows in replacement]
    )
    wait = Mock()
    monkeypatch.setattr(oracle, "wait_for_strict_pk_indexes", wait)
    with pytest.raises(AssertionError):
        oracle.wait_for_lifecycle_indexes(client, "c", 4097, (42, {21: 4096}))
    wait.assert_not_called()


@pytest.mark.parametrize("policy", ["either", "pk_indexed"])
def test_snapshot_never_exposes_system_index_during_handoff(monkeypatch, policy):
    from common.snapshot_import_common import wait_for_owned_indexes

    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", policy)
    client = Mock()
    client.describe_collection.return_value = {"collection_id": 42}
    segment = _loaded_segment(21, 4096, index_id=7, index_name="vec_index")
    client.list_segments.return_value = _persistent(segment)
    stale = _loaded_segment(20, 196, index_id=-102, index_name="STL_SORT")
    client.list_loaded_segments.side_effect = [[stale], [segment]]
    with pytest.raises(AssertionError, match="exposed internal index"):
        wait_for_owned_indexes(client, "c", _evidence({21: 4096}, [21]), "vec_index", "IVF_FLAT", 4096)
    client.list_loaded_segments.assert_called_once()


@pytest.mark.parametrize("bad", ["shift", "extra", "duplicate", "none"])
def test_lifecycle_dc_inventory(monkeypatch, bad):
    from common.pk_lookup_oracle import assert_lifecycle_indexes_preserved

    monkeypatch.setattr(compaction_utils, "pk_ready_policy", lambda _: "pk_indexed")

    def segment(sid, rows, **kwargs):
        return (
            dict(
                collection_id="42",
                segment_id=str(sid),
                num_of_rows=str(rows),
                state="Flushed",
                level="L1",
                pk_lookup_ready=True,
            )
            | kwargs
        )

    response = [
        segment(21, 4096),
        segment(22, 1),
        segment(23, 2, level="L0"),
        segment(24, 5, is_invisible=True),
        segment(25, 8, is_importing=True),
    ]
    if bad == "shift":
        response[:2] = [segment(21, 4095), segment(22, 2)]
    elif bad == "extra":
        response.append(segment(26, 9))
    elif bad == "duplicate":
        response.append(segment(21, 4096))
    monkeypatch.setattr(compaction_utils, "management_get", Mock(return_value=response))
    prior = (42, {21: 4096, 22: 1})
    if bad == "none":
        assert_lifecycle_indexes_preserved(prior)
    else:
        with pytest.raises(AssertionError, match="L1 inventory"):
            assert_lifecycle_indexes_preserved(prior)


@pytest.mark.parametrize("lost", [{21: False}, {}])
def test_snapshot_reload_rejects_pk_rebuild(monkeypatch, lost):
    from common.snapshot_import_common import wait_for_owned_indexes

    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", "pk_indexed")
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", lambda _: "pk_indexed")
    monkeypatch.setattr(compaction_utils.time, "sleep", lambda _: None)
    gate = Mock(side_effect=[lost, {21: True}])
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", gate)
    client = Mock()
    client.describe_collection.return_value = {"collection_id": 11}
    seg = _loaded_segment(21, 4096, index_id=7, index_name="vec_index")
    client.list_segments.return_value = _persistent(seg)
    client.list_loaded_segments.return_value = [seg]
    with pytest.raises(AssertionError, match="system PK index lost"):
        wait_for_owned_indexes(
            client, "test", _evidence({21: 4096}, [21]), "vec_index", "IVF_FLAT", 4096, reloaded=True
        )
    assert gate.call_count == 1


@pytest.mark.parametrize("fault", ["missing", "build", "version", "files", "new"])
def test_snapshot_preserves_observed_pk_on_reload(fault):
    from common.snapshot_import_common import assert_owned_reload

    before = _evidence({21: 3000, 22: 1096}, [21, 22])
    before.update(index_files=["vec"], pk_builds={21: (17, 1, ("a", "b"))})
    current = dict(before, pk_builds={22: (18, 1, ("c",))})
    if fault == "new":
        current["pk_builds"].update(before["pk_builds"])
        assert_owned_reload(before, current)
        return
    if fault != "missing":
        current["pk_builds"][21] = {
            "build": (77, 1, ("a", "b")),
            "version": (17, 2, ("a", "b")),
            "files": (17, 1, ("a",)),
        }[fault]
    with pytest.raises(AssertionError, match="21"):
        assert_owned_reload(before, current)


def test_user_pk_coverage_rejects_late_success(monkeypatch):
    from common import pk_lookup_oracle as oracle

    clock = SimpleNamespace(now=0)
    clock.monotonic = lambda: clock.now
    monkeypatch.setattr(oracle, "time", clock)
    monkeypatch.setattr(compaction_utils, "time", clock)
    client = Mock()

    def delayed(*args, **kwargs):
        clock.now += kwargs["timeout"] + 1
        return _pk_index_response(
            dict(
                field_name="id",
                index_type="TRIE",
                state="Finished",
                indexed_rows=4097,
                total_rows=4097,
                pending_index_rows=0,
            )
        )

    client._get_connection.return_value._stub.DescribeIndex.side_effect = delayed
    with pytest.raises(TimeoutError, match="user_pk"):
        oracle.wait_for_user_pk_coverage(client, "c", "TRIE", 4097, timeout=2)


def test_version_retry_stops_at_deadline(compaction_index_wait):
    import grpc

    clock, stub, _ = compaction_index_wait
    error = grpc.RpcError()
    error.code = lambda: grpc.StatusCode.UNAVAILABLE

    def near_deadline(request, timeout, metadata):
        assert timeout == pytest.approx(0.1)
        clock.now += 0.099
        raise error

    stub.GetVersion = Mock(side_effect=near_deadline)
    handler = SimpleNamespace(_stub=stub)
    with pytest.raises(TimeoutError, match="get_server_version"):
        compaction_utils.is_milvus_30(handler, deadline=0.1, context=None)
    stub.GetVersion.assert_called_once()


@pytest.mark.parametrize("policy, legacy", [("sorted", False), ("either", True), ("either", False)])
def test_snapshot_unsorted_layout_requires_pk_readiness(monkeypatch, policy, legacy):
    from common import snapshot_import_common as snapshot

    monkeypatch.setenv("MILVUS_EXPECTED_PK_POLICY", policy)
    monkeypatch.setattr(compaction_utils, "pk_ready_policy", lambda _: "pk_indexed")
    gate = Mock(side_effect=[{21: False}, {21: True}, {21: False}])
    monkeypatch.setattr(compaction_utils, "pk_lookup_snapshot", gate)
    monkeypatch.setattr(snapshot.time, "sleep", lambda _: None)
    monkeypatch.setattr(snapshot, "is_milvus_30", lambda *a, **kw: legacy)
    client = Mock()
    client.describe_collection.return_value = {"collection_id": 11}
    client.describe_index.return_value = dict(
        field_name="vec",
        index_type="IVF_FLAT",
        state="Finished",
        total_rows=4096,
        indexed_rows=4096,
        pending_index_rows=0,
    )
    large = _loaded_segment(21, 3900, index_id=7, index_name="vec_index")
    large.is_sorted = False
    small = _loaded_segment(22, 196, index_id=0)
    client.list_segments.return_value = _persistent(large, small)
    client.list_loaded_segments.return_value = [large, small]
    evidence = _evidence({21: 3900, 22: 196}, [21])
    evidence["segment_layout"][21] = (4, 3, False, "L1")
    args = (client, "c", evidence, "vec_index", "IVF_FLAT", 4096)
    if policy == "sorted" or legacy:
        with pytest.raises(AssertionError, match="unsorted"):
            snapshot.wait_for_owned_indexes(*args)
        gate.assert_not_called()
    else:
        snapshot.wait_for_owned_indexes(*args)
        assert gate.call_count == 2
        with pytest.raises(AssertionError, match="lost on reload"):
            snapshot.wait_for_owned_indexes(*args, reloaded=True)


@pytest.mark.parametrize("location", ["metadata", "index_files"])
def test_snapshot_rejects_system_index_outside_packed_manifest(location):
    from common.snapshot_import_common import _snapshot_vector_definition

    vector = {"index_name": "vec", "fieldID": 101, "indexID": 7}
    metadata = {"indexes": [vector]}
    segment = {"segment_id": 21, "index_files": [{"field_id": 101, "index_id": 7}]}
    assert _snapshot_vector_definition(metadata, [segment], 101, "vec") == vector
    if location == "metadata":
        metadata["indexes"].append({"index_name": "__milvus_pk_lookup", "fieldID": 100, "indexID": -100})
    else:
        segment["index_files"].append({"field_id": 100, "index_id": -100})
    with pytest.raises(AssertionError, match="unexpected snapshot index"):
        _snapshot_vector_definition(metadata, [segment], 101, "vec")


@pytest.mark.parametrize(
    "host, status, override, expected_host",
    [
        ("release-milvus.ns.svc.cluster.local", 404, False, "release-milvus-mixcoord.ns.svc.cluster.local"),
        ("release-milvus.jenkins-milvus-ci", 404, False, "release-milvus-mixcoord.jenkins-milvus-ci.svc.cluster.local"),
        ("release-milvus.ns.svc.cluster.local", 403, False, None),
        ("release-milvus.ns.svc.cluster.local", 404, True, None),
        ("release-milvus.ns", 401, False, None),
        ("release-milvus.ns", 404, True, None),
        ("release-milvus.ns.example.com", 404, False, None),
    ],
)
def test_direct_helm_runner_mixcoord(monkeypatch, host, status, override, expected_host):
    from common.common_func import param_info

    monkeypatch.setattr(param_info, "param_host", host)
    monkeypatch.setattr(param_info, "param_uri", "")
    monkeypatch.setattr(param_info, "param_secure", False)
    for key in ("MILVUS_CLUSTER_ENABLED", "MILVUS_MANAGEMENT_URI", "MILVUS_MIXCOORD_MANAGEMENT_URI"):
        monkeypatch.delenv(key, raising=False)
    if override:
        monkeypatch.setenv("MILVUS_MIXCOORD_MANAGEMENT_URI", f"http://{host}:9091")
    failed = requests.Response()
    failed.status_code = status
    failed.url = f"http://{host}:9091/management/config/get"
    ok = Mock()
    ok.json.return_value = {"configs": [{"key": "dataCoord.segmentPKReadyPolicy", "value": "pk_indexed"}]}
    get = Mock(side_effect=[failed, ok])
    monkeypatch.setattr(compaction_utils.requests, "get", get)
    if expected_host is None:
        with pytest.raises(requests.HTTPError):
            compaction_utils.pk_ready_policy(3)
        get.assert_called_once()
    else:
        assert compaction_utils.pk_ready_policy(3) == "pk_indexed"
        assert get.call_count == 2
        assert get.call_args.args == (f"http://{expected_host}:9091/management/config/get",)
        assert 0 < get.call_args.kwargs["timeout"] <= 3


def test_pk_mixed_read_waits_for_sealed_handoff(monkeypatch):
    from milvus_client import test_milvus_client_pk_lookup as lookup

    client = Mock()
    monkeypatch.setattr(lookup, "create_pk_collection", lambda *args: "c")
    monkeypatch.setattr(lookup, "assert_visible", Mock())
    events = []
    client.insert.side_effect = lambda name, rows: events.append(len(rows))
    samples = iter([[], [{"id": 30}], [{"id": 30}, {"id": 10}]])

    def query(name, **kwargs):
        assert kwargs["ignore_growing"] and kwargs["timeout"] > 0
        events.append("sealed")
        return next(samples)

    client.query.side_effect = query
    suite = Mock()
    suite._client.return_value = client
    with pytest.raises(AssertionError, match="sealed"):
        lookup.TestMilvusClientPKLookup.test_pk_lookup_unique_lifecycle(suite, DataType.INT64)
    assert events == [1, "sealed", "sealed", 4, "sealed"]
