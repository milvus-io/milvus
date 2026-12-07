"""HTTP and collection fixtures for running-request REST E2E."""

import json
from time import monotonic, sleep
from uuid import uuid4

import numpy as np
import pytest
import requests

NQ = 16_384
TOPK = 10


@pytest.fixture(scope="module")
def rest(endpoint, token):
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    def post(path, payload, timeout=10, *, allow_int64=False):
        response = requests.post(
            f"{endpoint.rstrip('/')}/v2/vectordb/{path}",
            data=json.dumps(payload, separators=(",", ":")),
            headers={
                "Content-Type": "application/json",
                **headers,
                "Accept-Type-Allow-Int64": str(allow_int64).lower(),
            },
            timeout=timeout,
        )
        assert response.status_code == 200, response.text
        return response.json()

    return post


def successful(post, path, payload, timeout=10):
    body = post(path, payload, timeout)
    assert body["code"] == 0, body
    return body["data"]


@pytest.fixture(scope="module")
def single_proxy_id(rest):
    data = successful(rest, "requests/running/list", {"collectionName": f"missing_{uuid4().hex}"})
    nodes = data["nodeResults"]
    ids = [node["nodeId"] for node in nodes]
    assert len(set(ids)) == len(ids), data
    if len(ids) > 1:
        pytest.skip("Requires a single Proxy")
    return single_node_id(data)


def single_node_id(data):
    nodes = data["nodeResults"]
    assert len(nodes) == 1, data
    node = nodes[0]
    assert node["code"] == 0 and node["message"] == "", node
    assert node["unimplemented"] is False, node
    assert type(node["nodeId"]) is int and node["nodeId"] > 0, node
    return node["nodeId"]


@pytest.fixture(scope="module")
def rest_search_workload(rest, request, single_proxy_id):
    collection = f"running_requests_{uuid4().hex}"
    filters = {"collectionName": collection}
    node_id = single_proxy_id
    successful(
        rest,
        "collections/create",
        {
            "collectionName": collection,
            "consistencyLevel": "Strong",
            "schema": {
                "autoId": False,
                "enableDynamicField": False,
                "fields": [
                    {"fieldName": "id", "dataType": "Int64", "isPrimary": True},
                    {"fieldName": "vector", "dataType": "FloatVector", "elementTypeParams": {"dim": "128"}},
                ],
            },
            "indexParams": [
                {"fieldName": "vector", "indexName": "vector_index", "indexType": "FLAT", "metricType": "L2"},
            ],
        },
        timeout=120,
    )
    request.addfinalizer(lambda: successful(rest, "collections/drop", filters, timeout=60))
    generator = np.random.default_rng(1113)
    for start in range(0, 100_000, 5000):
        vectors = generator.random((5000, 128), dtype=np.float32).tolist()
        inserted = successful(
            rest,
            "entities/insert",
            {**filters, "data": [{"id": start + i, "vector": v} for i, v in enumerate(vectors)]},
            timeout=60,
        )
        assert inserted["insertCount"] == 5000, inserted
    successful(rest, "collections/flush", filters, timeout=120)
    successful(rest, "collections/load", filters, timeout=120)
    deadline = monotonic() + 120
    while successful(rest, "collections/get_load_state", filters)["loadState"] != "LoadStateLoaded":
        assert monotonic() < deadline, "Collection did not load"
        sleep(0.5)

    vectors = generator.random((NQ, 128), dtype=np.float32).astype("float64").round(6).tolist()
    return filters, node_id, vectors
