"""Running-request cancellation across DQL execution paths."""

from concurrent.futures import ThreadPoolExecutor
from math import isfinite
from threading import Barrier
from uuid import uuid4

import numpy as np
import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import (
    DIM,
    NQ,
    TOPK,
    management_clients,
    management_records,
    search_collection,
    wait_for_requests,
)
from pymilvus import AnnSearchRequest, MilvusException, RRFRanker


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("request_type", ["HybridSearch", "Query", "Search"], ids=["hybrid", "query", "ivf-flat"])
def test_cancel_dql_on_configured_endpoint(management_clients, request_type):
    # T02 covers HybridSearch and Query. T13 covers the IVF_FLAT Search path.
    app, operator = management_clients
    collection = f"running_requests_dql_{uuid4().hex}"
    fields = ("vector", "vector_b") if request_type == "HybridSearch" else ("vector",)
    index_type = "IVF_FLAT" if request_type == "Search" else "FLAT"
    query_limit = 12_000
    reason = f"dql-{uuid4().hex}"
    target_expr, control_expr = (f"id < {2 * query_limit} and id % 2 == {parity}" for parity in (0, 1))
    nq = 2048 if request_type == "HybridSearch" else NQ

    with search_collection(app, collection, fields=fields, index_type=index_type) as vectors:
        def execute(client, expr, data):
            if request_type == "Query":
                return client.query(
                    collection, filter=expr, output_fields=["id", "vector"], limit=query_limit, timeout=90,
                )
            if request_type == "HybridSearch":
                requests = [
                    AnnSearchRequest(
                        data=data, anns_field=field, param={"metric_type": "L2"}, limit=TOPK, expr=expr,
                    )
                    for field in fields
                ]
                return client.hybrid_search(collection, requests, RRFRanker(), limit=TOPK, timeout=90)
            return client.search(
                collection, data, anns_field="vector", filter=expr, limit=TOPK,
                search_params={"metric_type": "L2", "params": {"nprobe": 128}}, timeout=90,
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
