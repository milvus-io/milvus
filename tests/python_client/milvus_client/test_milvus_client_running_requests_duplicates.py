"""Duplicate IDs and post-exit cancellation through SDK and REST."""

from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
import requests
from common.common_type import CaseLabel
from common.running_requests import management_clients as management_clients
from common.running_requests import (
    management_records,
    search_collection,
    search_for_management,
    wait_for_requests,
)
from common.running_requests import running_requests_endpoint as running_requests_endpoint
from pymilvus import MilvusException


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("transport", ["python", "rest"])
def test_duplicate_live_cancel_id_and_post_exit_retry(
    running_requests_endpoint, transport, management_clients, host, port, token
):
    app, operator = management_clients
    collection = f"running_requests_duplicate_{uuid4().hex}"
    expr = "id >= 0"
    reason = f"duplicate-{uuid4().hex}"
    unknown = f"unknown_{uuid4().hex}"
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    def cancel(ids):
        if transport == "python":
            result = operator.cancel_requests(ids, reason=reason, timeout=10)
            assert result.node_results, result
            assert all(node.answered and not node.unimplemented for node in result.node_results), result
            return [(row.request_id, row.state) for row in result.canceled], result.not_found, result.undetermined
        response = requests.post(
            f"{running_requests_endpoint}/v2/vectordb/requests/running/cancel",
            headers=headers,
            json={"requestIds": ids, "reason": reason},
            timeout=10,
        )
        response.raise_for_status()
        body = response.json()
        assert body["code"] == 0, body
        data = body["data"]
        assert data["nodeResults"], data
        assert all(node["code"] == 0 and not node["unimplemented"] for node in data["nodeResults"]), data
        return (
            [(row["requestId"], row["state"]) for row in data["canceled"] or []],
            data["notFound"] or [],
            data["undetermined"] or [],
        )

    with search_collection(app, collection) as vectors, ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(search_for_management, app, collection, vectors, expr)
        row = wait_for_requests(operator, collection, {expr: call})[expr]
        request_id = row.request_id
        canceled, not_found, undetermined = cancel([request_id, request_id, unknown])
        assert [request for request, _ in canceled] == [request_id], canceled
        assert canceled[0][1] in {"Queued", "Running"}, canceled
        assert not_found == [unknown] and not undetermined, (not_found, undetermined)
        with pytest.raises(MilvusException) as error:
            call.result(timeout=90)
        assert error.value.code == 3002 and reason in error.value.message
        assert all(item.request_id != request_id for item in management_records(operator, collection_name=collection))
        assert cancel([request_id, request_id]) == ([], [request_id], [])
