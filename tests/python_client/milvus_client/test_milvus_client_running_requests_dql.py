"""Running-request cancellation across DQL execution paths."""

from concurrent.futures import ThreadPoolExecutor
from math import isfinite
from statistics import median
from threading import Barrier
from time import perf_counter
from uuid import uuid4

import numpy as np
import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import (
    DIM,
    NQ,
    TOPK,
    management_records,
    search_collection,
    wait_for_requests,
)
from milvus_client.running_requests_helpers import (
    management_clients as management_clients,
)
from pymilvus import AnnSearchRequest, MilvusException, RRFRanker


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize(
    ("request_type", "index_type"),
    [
        pytest.param("HybridSearch", "FLAT", id="hybrid"),
        pytest.param("Query", "FLAT", id="query"),
        pytest.param("Search", "FLAT", id="flat"),
        pytest.param("Search", "IVF_FLAT", id="ivf-flat"),
    ],
)
def test_cancel_dql_on_configured_endpoint(management_clients, request_type, index_type):
    app, operator = management_clients
    collection = f"running_requests_dql_{uuid4().hex}"
    fields = ("vector", "vector_b") if request_type == "HybridSearch" else ("vector",)
    query_limit = 12_000
    reason = f"dql-{uuid4().hex}"
    target_expr, control_expr = (f"id < {2 * query_limit} and id % 2 == {parity}" for parity in (0, 1))
    nq = 2048 if request_type == "HybridSearch" else NQ

    with search_collection(app, collection, fields=fields, index_type=index_type) as vectors:
        if index_type == "IVF_FLAT":
            segments = app.list_loaded_segments(collection, timeout=10)
            assert segments and all(segment.state_name == "Sealed" and segment.index_id > 0 for segment in segments), (
                segments
            )

        def execute(client, expr, data):
            if request_type == "Query":
                return client.query(
                    collection,
                    filter=expr,
                    output_fields=["id", "vector"],
                    limit=query_limit,
                    timeout=90,
                )
            if request_type == "HybridSearch":
                requests = [
                    AnnSearchRequest(
                        data=data,
                        anns_field=field,
                        param={"metric_type": "L2"},
                        limit=TOPK,
                        expr=expr,
                    )
                    for field in fields
                ]
                return client.hybrid_search(collection, requests, RRFRanker(), limit=TOPK, timeout=90)
            return client.search(
                collection,
                data,
                anns_field="vector",
                filter=expr,
                limit=TOPK,
                search_params={"metric_type": "L2", "params": {"nprobe": 128} if index_type == "IVF_FLAT" else {}},
                timeout=90,
            )

        # Repeating the control vector keeps the workload concurrent while a
        # single-vector call provides an independent baseline for every hit set.
        if request_type != "Query":
            baseline = execute(app, control_expr, vectors[:1])[0]
            assert len(baseline) == TOPK
            expected_ids = [hit["id"] for hit in baseline]
            expected_scores = pytest.approx([hit["distance"] for hit in baseline])
        start = Barrier(2)

        def invoke(expr, data):
            start.wait(timeout=10)
            return execute(app, expr, data)

        with ThreadPoolExecutor(max_workers=2) as pool:
            calls = {
                target_expr: pool.submit(invoke, target_expr, vectors[:nq]),
                control_expr: pool.submit(invoke, control_expr, np.repeat(vectors[:1], nq, axis=0)),
            }
            live = wait_for_requests(operator, collection, calls, request_type)
            target, control = live[target_expr], live[control_expr]
            assert target.request_id != control.request_id
            for row in live.values():
                assert row.cancellable and row.collection_name == collection, row
                if request_type != "Query":
                    assert row.nq == nq * len(fields) and row.topk == TOPK, row
            assert not any(call.done() for call in calls.values()), "Both calls must be in flight before Cancel"

            canceled = operator.cancel_requests([target.request_id], reason=reason, timeout=10)
            assert [row.request_id for row in canceled.canceled] == [target.request_id], canceled
            assert canceled.not_found == canceled.undetermined == [], canceled
            with pytest.raises(MilvusException) as error:
                calls[target_expr].result(timeout=60)
            assert error.value.code == 3002 and reason in error.value.message

            assert any(
                row.request_id == control.request_id for row in management_records(operator, collection_name=collection)
            ), "Control must remain visible after Cancel"
            result = calls[control_expr].result(timeout=90)
            if request_type == "Query":
                assert sorted(row["id"] for row in result) == list(range(1, 2 * query_limit, 2))
                assert all(len(row["vector"]) == DIM and all(map(isfinite, row["vector"])) for row in result)
            else:
                assert len(result) == nq
                for hits in result:
                    assert [hit["id"] for hit in hits] == expected_ids
                    assert [hit["distance"] for hit in hits] == expected_scores

        remaining = management_records(operator, collection_name=collection)
        assert {target.request_id, control.request_id}.isdisjoint(row.request_id for row in remaining)


@pytest.mark.tags(CaseLabel.L1)
def test_invalid_nq_and_placeholders_do_not_leave_registered_requests(management_clients):
    from pymilvus.client.prepare import Prepare
    from pymilvus.grpc_gen import milvus_pb2

    app, operator = management_clients
    collection = f"running_requests_nq_{uuid4().hex}"
    stub = app._get_connection()._stub
    with search_collection(app, collection) as vectors:
        request = Prepare.search_requests_with_expr(
            collection_name=collection,
            anns_field="vector",
            data=vectors[:2].tolist(),
            param={"metric_type": "L2"},
            limit=1,
        )
        positive = stub.Search(request, timeout=20)
        assert positive.status.code == 0 and positive.status.error_code == 0, positive.status
        valid = request.placeholder_group
        cases = [
            ("nq-mismatch", 3, valid, "does not match"),
            ("no-placeholder", 2, b"", None),
            ("bad-top-level-tag", 2, b"\x00", "placeholder"),
            ("truncated-group", 2, b"\x0a\x05\x00", "placeholder"),
            ("bad-nested-tag", 2, b"\x0a\x01\x00", "placeholder"),
            ("bad-nested-wire-value", 2, b"\x0a\x02\x18\x80", "placeholder"),
            ("truncated-value", 2, b"\x0a\x03\x1a\x05\x00", "placeholder"),
            ("invalid-utf8-tag", 2, b"\x0a\x03\x0a\x01\xff", "placeholder"),
        ]
        for name, nq, payload, message in cases:
            malformed = milvus_pb2.SearchRequest()
            malformed.CopyFrom(request)
            malformed.nq, malformed.placeholder_group = nq, payload
            status = stub.Search(malformed, timeout=20).status
            assert status.code or status.error_code, (name, status)
            if name != "no-placeholder":
                assert status.code == 1100, (name, status)
            if message:
                assert message in status.reason.lower(), (name, status)
            assert not management_records(operator, collection_name=collection), (name, status)


@pytest.mark.tags(CaseLabel.L1)
def test_query_observation_window_calibration(management_clients):
    app, _ = management_clients
    collection = f"rr_query_calibrate_{uuid4().hex}"
    limit = 12_000
    timings = []
    with search_collection(app, collection):
        for _ in range(3):
            start = perf_counter()
            rows = app.query(
                collection,
                filter=f"id < {2 * limit} and id % 2 == 0",
                output_fields=["id", "vector"],
                limit=limit,
                timeout=90,
            )
            timings.append(perf_counter() - start)
            assert sorted(row["id"] for row in rows) == list(range(0, 2 * limit, 2))
            assert all(len(row["vector"]) == DIM and all(map(isfinite, row["vector"])) for row in rows)
    print(f"returned_rows={limit} client_rpc_seconds={timings} median={median(timings):.3f}")
