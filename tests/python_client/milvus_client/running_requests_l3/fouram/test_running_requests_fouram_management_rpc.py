"""4am fault-image test for partial management responses and recovery."""

from concurrent.futures import ThreadPoolExecutor
from os import environ
from threading import Barrier
from uuid import uuid4

import numpy as np
import pytest
import requests
from common.common_type import CaseLabel
from milvus_client.running_requests_checkpoints import checkpoint_pod
from milvus_client.running_requests_helpers import (
    NQ,
    TOPK,
    management_records,
    search_collection,
    search_for_management,
    wait_for_requests,
)
from milvus_client.running_requests_l3.test_milvus_client_running_requests_cluster import (
    running_request_proxy_clients as running_request_proxy_clients,
)
from pymilvus import MilvusException


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("transport", ["python", "rest"])
def test_partial_list_and_batch_cancel_when_one_proxy_management_rpc_fails(
    transport, running_request_proxy_clients, token, request
):
    if not request.config.getoption("--run-running-requests-4am") or "L3" not in (
        request.config.getoption("--tags", default=[]) or []
    ):
        pytest.skip("Requires --tags L3 --run-running-requests-4am")
    marker = environ.get("MILVUS_TEST_MANAGEMENT_RPC_FAULT_FILE")
    if not marker:
        pytest.skip("Requires the management-RPC fault image and its configured marker")
    assert marker.startswith("/tmp/fouram-management-rpc-") and "/" not in marker[5:]
    node = checkpoint_pod("proxy")
    a, _, b = running_request_proxy_clients
    a_uri = environ["MILVUS_RUNNING_REQUEST_PROXY_URIS"].split()[0]
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    collection = f"running_requests_partial_{uuid4().hex}"
    expr_a, expr_b = "id >= -1", "id >= -2"
    reason = f"partial-cancel-{uuid4().hex}"

    def manage(action, ids=None):
        if transport == "python":
            if action == "list":
                response = a.list_running_requests(collection_name=collection, timeout=10)
                rows = response.requests
            else:
                response = a.cancel_requests(ids, reason=reason, timeout=10)
                rows = response.canceled
            nodes = {item.node_id: (item.answered, item.unimplemented, item.error) for item in response.node_results}
            return (
                nodes,
                [row.request_id for row in rows],
                getattr(response, "not_found", []),
                getattr(response, "undetermined", []),
            )

        payload = {"collectionName": collection} if action == "list" else {"requestIds": ids, "reason": reason}
        reply = requests.post(
            f"{a_uri}/v2/vectordb/requests/running/{action}",
            json=payload,
            headers=headers,
            timeout=10,
        )
        reply.raise_for_status()
        body = reply.json()
        assert body["code"] == 0, body
        data = body["data"]
        nodes = {
            item["nodeId"]: (item["code"] == 0, item["unimplemented"], item["message"]) for item in data["nodeResults"]
        }
        rows = data["requests" if action == "list" else "canceled"] or []
        return nodes, [row["requestId"] for row in rows], data.get("notFound") or [], data.get("undetermined") or []

    def expect_fault(nodes, healthy, faulted, method):
        assert set(nodes) == {healthy, faulted}, nodes
        assert nodes[healthy][:2] == (True, False) and nodes[faulted][:2] == (False, False), nodes
        assert f"fouram test: {method} fault" in (nodes[faulted][2] or ""), nodes

    with search_collection(a, collection) as vectors, ThreadPoolExecutor(max_workers=2) as pool:
        baseline = search_for_management(b, collection, vectors[:1], expr_b)[0]
        assert len(baseline) == TOPK
        start = Barrier(2, timeout=10)

        def invoke(app, value, expr):
            start.wait()
            return search_for_management(app, collection, value, expr)

        target = pool.submit(invoke, a, vectors, expr_a)
        control = pool.submit(invoke, b, np.repeat(vectors[:1], NQ, axis=0), expr_b)
        jobs = {expr_a: target, expr_b: control}
        rows = wait_for_requests(a, collection, jobs)
        row_a, row_b = rows[expr_a], rows[expr_b]
        assert row_a.proxy_id != row_b.proxy_id and row_a.request_id != row_b.request_id
        assert all(row.cancellable for row in rows.values())

        node.run(
            "sh",
            "-ec",
            'test "$MILVUS_TEST_MANAGEMENT_RPC_FAULT_FILE" = "$1"; umask 077; set -C; : > "$1"',
            "fault",
            marker,
        )
        try:
            nodes, listed, _, _ = manage("list")
            expect_fault(nodes, row_a.proxy_id, row_b.proxy_id, "ListLocalRunningRequests")
            assert listed == [row_a.request_id], listed
            nodes, canceled, not_found, undetermined = manage("cancel", [row_a.request_id, row_b.request_id])
            expect_fault(nodes, row_a.proxy_id, row_b.proxy_id, "CancelLocalRequests")
            assert canceled == [row_a.request_id] and undetermined == [row_b.request_id] and not not_found
        finally:
            node.run("rm", "-f", "--", marker)

        nodes, _, _, _ = manage("list")
        assert set(nodes) == {row_a.proxy_id, row_b.proxy_id}
        assert all(answered and not unimplemented for answered, unimplemented, _ in nodes.values()), nodes
        missing = f"unknown_{uuid4().hex}"
        _, canceled, not_found, undetermined = manage("cancel", [missing])
        assert not canceled and not undetermined and not_found == [missing]
        with pytest.raises(MilvusException) as error:
            target.result(timeout=90)
        assert error.value.code == 3002 and reason in error.value.message
        results = control.result(timeout=90)
        assert len(results) == NQ
        expected_ids = [hit["id"] for hit in baseline]
        expected_scores = pytest.approx([hit["distance"] for hit in baseline])
        for hits in results:
            assert [hit["id"] for hit in hits] == expected_ids
            assert [hit["distance"] for hit in hits] == expected_scores
        assert not management_records(a, collection_name=collection)
