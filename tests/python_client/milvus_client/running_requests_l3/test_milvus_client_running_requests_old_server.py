"""New clients against the explicitly selected pre-List/Cancel server."""

from os import environ
from uuid import uuid4

import grpc
import pytest
import requests
from common.common_type import CaseLabel
from pymilvus import AnnSearchRequest, DataType, MilvusClient, MilvusException, RRFRanker


@pytest.fixture
def running_requests_old_server(token):
    uri = environ.get("MILVUS_RUNNING_REQUEST_OLD_SERVER_URI")
    if not uri:
        pytest.skip("Requires MILVUS_RUNNING_REQUEST_OLD_SERVER_URI pointing to a pre-feature server")
    expected = environ.get("MILVUS_RUNNING_REQUEST_OLD_SERVER_VERSION", "3.0.6").removeprefix("v")
    app = MilvusClient(uri=uri, token=token, dedicated=True)
    try:
        version = app.get_server_version(timeout=10).removeprefix("v").split("-", 1)[0]
        assert version == expected, (version, expected)
        assert isinstance(app.list_collections(timeout=10), list)
        yield app, uri.rstrip("/")
    finally:
        app.close()


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("action", ["list", "cancel"])
def test_new_pymilvus_reports_unimplemented_management_on_old_server(action, running_requests_old_server):
    app, _ = running_requests_old_server
    with pytest.raises((grpc.RpcError, MilvusException)) as failure:
        if action == "list":
            app.list_running_requests(timeout=10)
        else:
            app.cancel_requests(["999-compat-unknown"], timeout=10)
    error = failure.value
    code = error.code() if isinstance(error, grpc.RpcError) else error.code
    assert code in (grpc.StatusCode.UNIMPLEMENTED, grpc.StatusCode.UNIMPLEMENTED.value[0]), error
    assert isinstance(app.list_collections(timeout=10), list)


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("action", ["list", "cancel"])
def test_rest_management_route_absent_on_old_server(action, running_requests_old_server, token):
    _, uri = running_requests_old_server
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    root = f"{uri}/v2/vectordb"
    ordinary = requests.post(f"{root}/collections/list", json={}, headers=headers, timeout=10)
    assert ordinary.status_code == 200 and ordinary.json()["code"] == 0
    result = requests.post(
        f"{root}/requests/running/{action}",
        json={} if action == "list" else {"requestIds": ["999-compat-unknown"]},
        headers=headers,
        timeout=10,
    )
    assert result.status_code == 404, result.status_code


@pytest.fixture
def old_server_dql_data(request, running_requests_old_server):
    app, _ = running_requests_old_server
    collection = f"running_requests_compat_{uuid4().hex}"
    vectors = [[float(i)] * 8 for i in range(4)]
    schema = app.create_schema(auto_id=False, enable_dynamic_field=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    schema.add_field("vector", DataType.FLOAT_VECTOR, dim=8)
    app.create_collection(collection, schema=schema, consistency_level="Strong", timeout=60)
    request.addfinalizer(lambda: app.drop_collection(collection, timeout=30))
    app.insert(collection, [{"id": i, "vector": vector} for i, vector in enumerate(vectors)], timeout=30)
    app.flush(collection, timeout=60)
    indexes = app.prepare_index_params()
    indexes.add_index("vector", index_type="FLAT", metric_type="L2")
    app.create_index(collection, indexes, timeout=60)
    app.load_collection(collection, timeout=60)
    return collection, vectors


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("kind", ["Search", "HybridSearch", "Query"])
def test_new_pymilvus_and_rest_preserve_dql_on_old_server(
    kind, running_requests_old_server, old_server_dql_data, token
):
    app, uri = running_requests_old_server
    collection, vectors = old_server_dql_data
    expr = "id >= 1"
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    payload = {"collectionName": collection, "filter": expr, "limit": 2}
    if kind == "Query":
        sdk_rows = app.query(collection, filter="id in [1, 2]", output_fields=["id", "vector"], timeout=30)
        payload.update(filter="id in [1, 2]", outputFields=["id", "vector"])
        endpoint = "query"
    elif kind == "Search":
        sdk_hits = app.search(
            collection,
            [vectors[1]],
            anns_field="vector",
            filter=expr,
            limit=2,
            search_params={"metric_type": "L2"},
            timeout=30,
        )[0]
        payload.update(data=[vectors[1]], annsField="vector", searchParams={"metric_type": "L2"})
        endpoint = "search"
    else:
        ann = AnnSearchRequest([vectors[1]], "vector", {"metric_type": "L2"}, limit=2, expr=expr)
        sdk_hits = app.hybrid_search(collection, [ann, ann], RRFRanker(k=60), limit=2, timeout=30)[0]
        rest_ann = {
            "data": [vectors[1]],
            "annsField": "vector",
            "filter": expr,
            "limit": 2,
            "params": {"metric_type": "L2"},
        }
        payload = {
            "collectionName": collection,
            "search": [rest_ann, rest_ann],
            "rerank": {"strategy": "rrf", "params": {"k": 60}},
            "limit": 2,
        }
        endpoint = "hybrid_search"

    response = requests.post(f"{uri}/v2/vectordb/entities/{endpoint}", json=payload, headers=headers, timeout=30)
    response.raise_for_status()
    body = response.json()
    assert body["code"] == 0, body
    if kind == "Query":
        expected = [(1, vectors[1]), (2, vectors[2])]
        for rows in (sdk_rows, body["data"]):
            assert sorted((int(row["id"]), row["vector"]) for row in rows) == expected
        return

    for hits in (sdk_hits, body["data"]):
        assert [int(hit["id"]) for hit in hits] == [1, 2], hits
    scores = [hit["distance"] for hit in sdk_hits]
    assert [hit["distance"] for hit in body["data"]] == pytest.approx(scores)
    if kind == "Search":
        assert scores == pytest.approx([0.0, 8.0])
