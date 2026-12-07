"""Cancel Search and Query against a refreshed external Parquet collection."""

from concurrent.futures import ThreadPoolExecutor
from io import BytesIO
from time import monotonic, sleep
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from common.external_table_common import build_external_spec, upload_parquet
from common.external_table_fixtures import external_prefix as external_prefix
from common.external_table_fixtures import minio_env as minio_env
from common.running_requests import (
    NQ,
    management_records,
    wait_for_requests,
)
from common.running_requests import management_clients as management_clients
from common.running_requests import running_requests_endpoint as running_requests_endpoint
from common.running_requests_transport import management_call
from pymilvus import DataType, MilvusException


@pytest.fixture
def running_request_external_collection(request, management_clients, minio_env, external_prefix, kind):
    app, _ = management_clients
    minio, config = minio_env
    collection = f"running_requests_external_{uuid4().hex}"
    dim = 512 if kind == "Query" else 128
    vectors = np.random.default_rng(1314).random((40_000, dim), dtype=np.float32)
    table = pa.table(
        {
            "id": pa.array(np.arange(len(vectors))),
            "embedding": pa.array(vectors.tolist(), type=pa.list_(pa.float32())),
        }
    )
    with BytesIO() as data:
        pq.write_table(table, data)
        upload_parquet(minio, config["bucket"], f"{external_prefix['key']}/data.parquet", data.getvalue())

    schema = app.create_schema(external_source=external_prefix["url"], external_spec=build_external_spec(config))
    schema.add_field("id", DataType.INT64, external_field="id")
    schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=dim, external_field="embedding")
    app.create_collection(collection, schema=schema, timeout=90)
    request.addfinalizer(lambda: app.drop_collection(collection, timeout=60))
    job = app.refresh_external_collection(collection, timeout=30)
    deadline = monotonic() + 180
    while monotonic() < deadline:
        progress = app.get_refresh_external_collection_progress(job, timeout=10)
        assert progress.state != "RefreshFailed", "External Parquet refresh failed"
        if progress.state == "RefreshCompleted":
            break
        sleep(1)
    else:
        pytest.fail("External Parquet refresh did not finish within 180 seconds")

    indexes = app.prepare_index_params()
    indexes.add_index("embedding", index_type="FLAT", metric_type="L2")
    app.create_index(collection, indexes, timeout=120)
    app.load_collection(collection, timeout=120)
    return collection, vectors


def check_cancel_external_dql(
    running_requests_endpoint,
    kind,
    transport,
    running_request_external_collection,
    management_clients,
    host,
    port,
    token,
):
    app, operator = management_clients
    collection, vectors = running_request_external_collection
    expr = "id >= 0"
    reason = f"external-cancel-{uuid4().hex}"
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    def post(action, payload):
        reply = requests.post(
            f"{running_requests_endpoint}/v2/vectordb/requests/running/{action}",
            headers=headers,
            json=payload,
            timeout=10,
        )
        reply.raise_for_status()
        body = reply.json()
        assert body["code"] == 0, body
        data = body["data"]
        assert data["nodeResults"] and all(
            node["code"] == 0 and not node["unimplemented"] for node in data["nodeResults"]
        ), data
        return data

    def invoke(client, nq, filter_expr=expr):
        if transport == "rest-query" or (transport == "rest" and kind == "Query"):
            payload = {"collectionName": collection, "filter": filter_expr}
            if kind == "Search":
                payload.update(
                    data=vectors[:nq].astype("float64").round(6).tolist(),
                    annsField="embedding",
                    limit=1,
                    outputFields=["id"],
                    searchParams={"metric_type": "L2"},
                )
            else:
                payload.update(outputFields=["id", "embedding"], limit=16_000)
            response = requests.post(
                f"{running_requests_endpoint}/v2/vectordb/entities/{kind.lower()}",
                headers=headers,
                json=payload,
                timeout=90,
            )
            response.raise_for_status()
            body = response.json()
            if body["code"]:
                raise MilvusException(code=body["code"], message=body.get("message", ""))
            if kind == "Query":
                return body["data"]
            assert body["topks"] == [1] * nq, body
            return [[hit] for hit in body["data"]]
        if kind == "Search":
            return client.search(
                collection,
                vectors[:nq],
                anns_field="embedding",
                output_fields=["id"],
                filter=filter_expr,
                limit=1,
                search_params={"metric_type": "L2"},
                timeout=90,
            )
        return client.query(collection, filter=filter_expr, output_fields=["id", "embedding"], limit=16_000, timeout=90)

    def check_search_result(result):
        ((hit,),) = result
        if transport == "rest-query":
            entity = hit.get("entity", hit)
        else:
            entity = hit.get("entity")
        assert entity is not None and "id" in entity and int(entity["id"]) == 0, hit
        assert hit["distance"] == pytest.approx(0, abs=1e-5), hit
        return hit["id"]

    def check_query_result(rows):
        ids = [int(row["id"]) for row in rows]
        assert len(ids) == 16_000 and set(ids) == set(range(16_000))
        embeddings = np.asarray([row["embedding"] for row in rows])
        expected = vectors[ids]
        assert embeddings.shape == expected.shape, (
            f"External Query returned embedding shape {embeddings.shape}, expected {expected.shape}"
        )
        assert np.allclose(embeddings, expected), "External Query returned incorrect embeddings"

    control_filter = "id >= 0 and id < 16000" if kind == "Query" else expr
    baseline = invoke(operator, 1, control_filter)
    if kind == "Search":
        expected_virtual_id = check_search_result(baseline)
    else:
        check_query_result(baseline)

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(invoke, app, NQ)
        if transport == "go":
            row = wait_for_requests(operator, collection, {expr: call}, kind)[expr]
            listed = management_call("go", f"{running_requests_endpoint}", token, "list", collection=collection)
            assert listed["code"] == 0 and [item["id"] for item in listed["rows"]] == [row.request_id], listed
            request_id = row.request_id
            result = management_call(
                "go", f"{running_requests_endpoint}", token, "cancel", ids=[request_id], reason=reason
            )
            assert result["code"] == 0 and [item["id"] for item in result["rows"]] == [request_id], result
            (canceled_row,) = result["rows"]
            assert (canceled_row["kind"], canceled_row["proxy"], canceled_row["user"], canceled_row["collection"]) == (
                row.type,
                row.proxy_id,
                row.user,
                collection,
            ), canceled_row
            assert not result["not_found"] and not result["undetermined"], result
        elif transport in ("rest", "rest-query"):
            deadline = monotonic() + 30
            while monotonic() < deadline:
                listed = post("list", {"collectionName": collection})
                rows = [row for row in listed["requests"] or [] if row["expr"] == expr and row["type"] == kind]
                if rows:
                    assert len(rows) == 1, rows
                    request_id = rows[0]["requestId"]
                    break
                if call.done():
                    call.result()
                    pytest.fail("External request completed before REST List captured it")
                sleep(0.02)
            else:
                pytest.fail("REST List did not capture the external request")
            canceled = post("cancel", {"requestIds": [request_id], "reason": reason})
            assert [row["requestId"] for row in canceled["canceled"]] == [request_id], canceled
            assert canceled["notFound"] == canceled["undetermined"] == [], canceled
            (first,) = canceled["canceled"]
            for field in ("proxyId", "type", "user", "collectionName"):
                assert first[field] == rows[0][field], (first, rows)
        else:
            request_id = wait_for_requests(operator, collection, {expr: call}, kind)[expr].request_id
            canceled = operator.cancel_requests([request_id], reason=reason, timeout=10)
            assert [row.request_id for row in canceled.canceled] == [request_id], canceled
            assert canceled.not_found == canceled.undetermined == [], canceled

        with pytest.raises(MilvusException) as error:
            call.result(timeout=90)
        assert error.value.code == 3002 and reason in error.value.message

    assert all(row.request_id != request_id for row in management_records(operator, collection_name=collection))
    actual = invoke(operator, 1, control_filter)
    if kind == "Search":
        assert check_search_result(actual) == expected_virtual_id
    else:
        check_query_result(actual)
