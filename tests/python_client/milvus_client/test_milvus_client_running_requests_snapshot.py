"""Running-request expression and snapshot coverage."""

from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pytest
import requests
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import (
    management_clients as management_clients,
)
from milvus_client.running_requests_helpers import (
    management_records,
    search_collection,
    search_for_management,
    wait_for_requests,
)
from pymilvus import MilvusException


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("boundary", [255, 256, 257, "utf8-at-254", "utf8-at-255"])
def test_running_request_expression_prefix(boundary, host, port, token, management_clients):
    app, operator = management_clients
    collection = f"running_requests_expression_{uuid4().hex}"
    if isinstance(boundary, int):
        expr = "id >= 0".ljust(boundary)
        assert len(expr.encode("utf-8")) == boundary
    else:
        offset = int(boundary.rsplit("-", 1)[1])
        expr = "id >= 0 and ".ljust(offset - 1) + '"你" == "你"'
        assert expr.encode("utf-8").index("你".encode()) == offset
    expected = expr.encode("utf-8")[:256].decode("utf-8", errors="ignore")
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    with search_collection(app, collection) as vectors, ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(search_for_management, app, collection, vectors, expr)
        row = wait_for_requests(operator, collection, {expected: call})[expected]
        assert row.expr == expected
        response = requests.post(
            f"http://{host}:{port}/v2/vectordb/requests/running/list",
            headers=headers,
            json={"dbName": "default", "collectionName": collection},
            timeout=10,
        )
        response.raise_for_status()
        body = response.json()
        assert body["code"] == 0, body
        matching = [item for item in body["data"]["requests"] or [] if item["requestId"] == row.request_id]
        assert len(matching) == 1, body
        assert matching[0]["expr"] == expected
        assert len(matching[0]["expr"].encode("utf-8")) <= 256

        result = operator.cancel_requests([row.request_id], timeout=10)
        assert [item.request_id for item in result.canceled] == [row.request_id], result
        assert result.not_found == result.undetermined == [], result
        with pytest.raises(MilvusException) as error:
            call.result(timeout=60)
        assert error.value.code == 3002
        assert all(
            item.request_id != row.request_id for item in management_records(operator, collection_name=collection)
        )
