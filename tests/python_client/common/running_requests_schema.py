"""Search cancellation with MMAP, nullable fields and schema evolution."""

from concurrent.futures import ThreadPoolExecutor
from time import monotonic, sleep
from uuid import uuid4

import numpy as np
import pytest
import requests
from common.running_requests import NQ, management_records, wait_for_requests
from common.running_requests import management_clients as management_clients
from common.running_requests import running_requests_endpoint as running_requests_endpoint
from common.running_requests_transport import management_call
from pymilvus import DataType, MilvusException


@pytest.fixture
def running_request_schema_collection(request, management_clients, variant):
    app, _ = management_clients
    collection = f"running_requests_schema_{uuid4().hex}"
    schema = app.create_schema(auto_id=False, enable_dynamic_field=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    schema.add_field("vector", DataType.FLOAT_VECTOR, dim=128)
    if variant == "nullable":
        schema.add_field("extra", DataType.INT64, nullable=True)
    app.create_collection(collection, schema=schema, consistency_level="Strong", timeout=60)
    request.addfinalizer(lambda: app.drop_collection(collection, timeout=60))
    vectors = np.random.default_rng(1315).random((40_000, 128), dtype=np.float32)
    for start in range(0, len(vectors), 1000):
        rows = [{"id": i, "vector": vectors[i].tolist()} for i in range(start, start + 1000)]
        if variant == "nullable":
            for row in rows:
                row["extra"] = None if row["id"] % 2 == 0 else row["id"]
        app.insert(collection, rows, timeout=60)
    app.flush(collection, timeout=120)
    if variant == "add-field":
        app.add_collection_field(collection, "extra", DataType.INT64, nullable=True, default_value=7, timeout=60)
    if variant == "mmap":
        app.alter_collection_properties(collection, {"mmap.enabled": True}, timeout=30)
        properties = app.describe_collection(collection)["properties"]
        assert str(properties.get("mmap.enabled")).lower() == "true", properties
    indexes = app.prepare_index_params()
    indexes.add_index("vector", index_type="FLAT", metric_type="L2")
    app.create_index(collection, indexes, timeout=120)
    app.load_collection(collection, timeout=120)
    return collection, vectors


def check_cancel_search_on_evolved_or_mapped_schema(
    running_requests_endpoint,
    variant,
    transport,
    running_request_schema_collection,
    management_clients,
    host,
    port,
    token,
):
    app, operator = management_clients
    collection, vectors = running_request_schema_collection
    expr = "id >= 0 and extra is null" if variant == "nullable" else "id >= 0"
    fields = ["extra"] if variant != "mmap" else []
    reason = f"schema-cancel-{uuid4().hex}"
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    def post(path, payload, timeout=10):
        response = requests.post(
            f"{running_requests_endpoint}/v2/vectordb/{path}", headers=headers, json=payload, timeout=timeout
        )
        response.raise_for_status()
        return response.json()

    def manage(action, payload):
        body = post(f"requests/running/{action}", payload)
        assert body["code"] == 0, body
        data = body["data"]
        assert data["nodeResults"] and all(
            node["code"] == 0 and not node["unimplemented"] for node in data["nodeResults"]
        ), data
        return data

    probe = vectors[1] if variant == "nullable" else vectors[0]
    expected_id, expected_distance = 0, 0.0
    distance_tolerance = 1e-5
    if variant == "nullable":
        eligible = np.arange(0, len(vectors), 2)
        effective_probe = probe.astype(np.float64)
        if transport not in ("python", "go", "rest-management"):
            effective_probe = effective_probe.round(6).astype(np.float32)
        distances = np.sum((vectors[eligible].astype(np.float64) - effective_probe) ** 2, axis=1)
        distance_tolerance = 1e-3  # Server-side float32 accumulation.
        nearest = int(np.argmin(distances))
        expected_id, expected_distance = int(eligible[nearest]), distances[nearest]

    def search(client, data):
        if transport in ("python", "go", "rest-management"):
            return client.search(
                collection,
                data,
                anns_field="vector",
                filter=expr,
                limit=1,
                output_fields=fields,
                search_params={"metric_type": "L2"},
                timeout=90,
            )
        return post(
            "entities/search",
            {
                "collectionName": collection,
                "data": data.astype("float64").round(6).tolist(),
                "annsField": "vector",
                "filter": expr,
                "limit": 1,
                "outputFields": fields,
            },
            timeout=90,
        )

    def check_control():
        result = search(operator, probe[None, :])
        if transport in ("python", "go", "rest-management"):
            assert len(result) == len(result[0]) == 1, result
            hit = result[0][0]
            entity = hit.get("entity", {})
        else:
            assert result["code"] == 0 and result["topks"] == [1] and len(result["data"]) == 1, result
            hit = entity = result["data"][0]
        assert int(hit["id"]) == expected_id
        assert hit["distance"] == pytest.approx(expected_distance, abs=distance_tolerance), hit
        if variant == "nullable":
            assert entity["extra"] is None
        if variant == "add-field":
            assert int(entity["extra"]) == 7

    check_control()
    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(search, app, vectors[: NQ if transport == "python" else 8192])
        if transport in ("python", "go", "rest-management"):
            row = wait_for_requests(operator, collection, {expr: call})[expr]
            assert row.cancellable
            request_id = row.request_id
            if transport in ("go", "rest-management"):
                management = "go" if transport == "go" else "rest"
                listed = management_call(
                    management, f"{running_requests_endpoint}", token, "list", collection=collection
                )
                assert listed["code"] == 0 and [item["id"] for item in listed["rows"]] == [request_id], listed
                reply = management_call(
                    management, f"{running_requests_endpoint}", token, "cancel", ids=[request_id], reason=reason
                )
                assert reply["code"] == 0 and [item["id"] for item in reply["rows"]] == [request_id], reply
                assert not reply["not_found"] and not reply["undetermined"], reply
                (first,) = reply["rows"]
                assert (first["kind"], first["proxy"], first["user"], first["collection"]) == (
                    row.type,
                    row.proxy_id,
                    row.user,
                    collection,
                ), first
                from types import SimpleNamespace

                result = SimpleNamespace(
                    canceled=[SimpleNamespace(request_id=item["id"]) for item in reply["rows"]],
                    not_found=reply["not_found"],
                    undetermined=reply["undetermined"],
                )
            else:
                result = operator.cancel_requests([request_id], reason=reason, timeout=10)
            assert [item.request_id for item in result.canceled] == [request_id], result
            assert result.not_found == result.undetermined == [], result
            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert error.value.code == 3002 and reason in error.value.message
        else:
            deadline = monotonic() + 30
            while monotonic() < deadline:
                rows = manage("list", {"collectionName": collection})["requests"] or []
                if rows:
                    assert len(rows) == 1 and rows[0]["type"] == "Search" and rows[0]["expr"] == expr, rows
                    assert rows[0]["cancellable"]
                    request_id = rows[0]["requestId"]
                    break
                if call.done():
                    pytest.fail(f"Search completed before REST List captured it: {call.result()}")
                sleep(0.02)
            else:
                pytest.fail("REST List did not capture Search")
            result = manage("cancel", {"requestIds": [request_id], "reason": reason})
            assert [item["requestId"] for item in result["canceled"]] == [request_id], result
            assert result["notFound"] == result["undetermined"] == [], result
            (first,) = result["canceled"]
            for field in ("proxyId", "type", "user", "collectionName"):
                assert first[field] == rows[0][field], (first, rows)
            outcome = call.result(timeout=95)
            assert outcome["code"] == 3002 and reason in outcome["message"], outcome
    assert all(row.request_id != request_id for row in management_records(operator, collection_name=collection))
    check_control()
