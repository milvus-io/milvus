"""Exercise List scope and explicit REST database precedence."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from time import monotonic, sleep
from uuid import uuid4

import pytest
import requests
from common.common_type import CaseLabel
from common.running_requests import NQ, search_collection, search_for_management
from common.running_requests import management_clients as management_clients
from common.running_requests import running_requests_endpoint as running_requests_endpoint
from pymilvus import MilvusClient, MilvusException


@pytest.mark.tags(CaseLabel.L1)
def test_rest_list_database_scope_with_same_named_collections(
    running_requests_endpoint, management_clients, host, port, token
):
    default, operator = management_clients
    uri = f"{running_requests_endpoint}"
    db = f"running_requests_db_{uuid4().hex}"
    collection = f"running_requests_same_name_{uuid4().hex}"
    reason = f"db-scope-{uuid4().hex}"
    expr = "id >= 0"
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    def records(payload, *, header_db=None):
        request_headers = {**headers, **({"DB-Name": header_db} if header_db else {})}
        response = requests.post(
            f"{uri}/v2/vectordb/requests/running/list",
            headers=request_headers,
            json={"collectionName": collection, **payload},
            timeout=10,
        )
        response.raise_for_status()
        body = response.json()
        assert body["code"] == 0, body
        result = body["data"]
        assert result["nodeResults"] and all(
            node["code"] == 0 and not node["unimplemented"] for node in result["nodeResults"]
        ), result
        return result["requests"] or []

    default.create_database(db, timeout=30)
    try:
        other = MilvusClient(uri=uri, token=token, db_name=db, dedicated=True)
        try:
            with (
                search_collection(default, collection) as first_vectors,
                search_collection(other, collection) as second_vectors,
                ThreadPoolExecutor(max_workers=2) as pool,
            ):
                barrier = Barrier(2, timeout=10)

                def invoke(client, vectors):
                    barrier.wait()
                    return search_for_management(client, collection, vectors, expr)

                calls = {
                    "default": pool.submit(invoke, default, first_vectors),
                    db: pool.submit(invoke, other, second_vectors),
                }
                deadline = monotonic() + 30
                while monotonic() < deadline:
                    rows = records({})
                    if {row["dbName"] for row in rows} == calls.keys():
                        assert len(rows) == len(calls), rows
                        break
                    for call in calls.values():
                        if call.done():
                            call.result()
                            pytest.fail("Search completed before both databases appeared in the same List")
                    sleep(0.02)
                else:
                    pytest.fail("Unscoped List did not find both same-name collections")
                for row in rows:
                    assert row["type"] == "Search" and row["nq"] == NQ and row["collectionName"] == collection
                ids = {row["dbName"]: row["requestId"] for row in rows}
                assert len(set(ids.values())) == 2
                assert [row["requestId"] for row in records({"dbName": "default"})] == [ids["default"]]
                assert [row["requestId"] for row in records({"dbName": db}, header_db="default")] == [ids[db]]
                assert not any(call.done() for call in calls.values())

                cancel = operator.cancel_requests(list(ids.values()), reason=reason, timeout=10)
                assert set(ids.values()) == {row.request_id for row in cancel.canceled}, cancel
                assert not cancel.not_found and not cancel.undetermined, cancel
                for call in calls.values():
                    with pytest.raises(MilvusException) as failure:
                        call.result(timeout=90)
                    assert failure.value.code == 3002 and reason in failure.value.message
                assert not records({})
        finally:
            other.close()
    finally:
        default.drop_database(db, timeout=30)
