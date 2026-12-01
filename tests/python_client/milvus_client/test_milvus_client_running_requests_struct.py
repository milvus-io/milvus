"""Search and Query cancellation against StructArray data."""

from concurrent.futures import ThreadPoolExecutor
from operator import itemgetter
from time import monotonic, sleep
from uuid import uuid4

import numpy as np
import pytest
import requests
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import management_clients as management_clients
from milvus_client.running_requests_helpers import management_records, wait_for_requests
from milvus_client.running_requests_l3.running_requests_management_transport import management_call
from pymilvus import DataType, MilvusException
from pymilvus.client.embedding_list import EmbeddingList

ROWS = 20_000
DIM = 32


@pytest.fixture
def running_request_struct_collection(request, management_clients):
    app, _ = management_clients
    collection = f"running_requests_struct_{uuid4().hex}"
    schema = app.create_schema(auto_id=False, enable_dynamic_field=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    struct = app.create_struct_field_schema()
    struct.add_field("value", DataType.INT64)
    struct.add_field("embedding", DataType.FLOAT_VECTOR, dim=DIM)
    schema.add_field("chunks", DataType.ARRAY, element_type=DataType.STRUCT, struct_schema=struct, max_capacity=2)
    app.create_collection(collection, schema=schema, consistency_level="Strong", timeout=90)
    request.addfinalizer(lambda: app.drop_collection(collection, timeout=60))
    rng = np.random.default_rng(1313)
    for start in range(0, ROWS, 1000):
        app.insert(
            collection,
            [
                {"id": i, "chunks": [{"value": i % 2, "embedding": rng.random(DIM).tolist()} for _ in range(2)]}
                for i in range(start, start + 1000)
            ],
            timeout=60,
        )
    app.flush(collection, timeout=120)
    indexes = app.prepare_index_params()
    indexes.add_index(
        "chunks[embedding]",
        index_type="HNSW",
        metric_type="MAX_SIM_COSINE",
        params={"M": 8, "efConstruction": 64},
    )
    app.create_index(collection, indexes, timeout=120)
    app.load_collection(collection, timeout=120)
    return collection


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("transport", ["python", "rest"])
@pytest.mark.parametrize("kind", ["Search", "Query"])
def test_cancel_struct_array_dql(
    kind, management_clients, running_request_struct_collection, transport, host, port, token
):
    app, operator = management_clients
    collection = running_request_struct_collection
    expr = "MATCH_ANY(chunks, $[value] == 0)"
    reason = f"struct-cancel-{uuid4().hex}"
    query = EmbeddingList()
    query.add(np.random.default_rng(14).random(DIM).tolist())

    def invoke(nq):
        if kind == "Search":
            return app.search(
                collection,
                [query] * nq,
                anns_field="chunks[embedding]",
                filter=expr,
                limit=10,
                search_params={"metric_type": "MAX_SIM_COSINE", "params": {"ef": 64}},
                timeout=90,
            )
        return app.query(collection, filter=expr, output_fields=["id", "chunks"], limit=ROWS // 2, timeout=90)

    baseline = invoke(1)
    if kind == "Search":
        assert len(baseline[0]) == 10 and all(hit["id"] % 2 == 0 for hit in baseline[0])
    else:
        assert sorted(row["id"] for row in baseline) == list(range(0, ROWS, 2))
        assert all(
            len(row["chunks"]) == 2
            and all(item["value"] == 0 and len(item["embedding"]) == DIM for item in row["chunks"])
            for row in baseline
        )

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(invoke, 2048)
        row = wait_for_requests(operator, collection, {expr: call}, kind)[expr]
        if transport in ("rest", "go"):
            uri = f"http://{host}:{port}"
            listed = management_call(transport, uri, token, "list", collection=collection)
            assert listed["code"] == 0, listed
            matches = [record for record in listed["rows"] if record["id"] == row.request_id]
            assert len(matches) == 1 and matches[0]["kind"] == kind, listed
            result = management_call(transport, uri, token, "cancel", ids=[matches[0]["id"]], reason=reason)
            assert result["code"] == 0, result
            assert [record["id"] for record in result["rows"]] == [row.request_id], result
            assert result["not_found"] == result["undetermined"] == [], result
            (canceled_row,) = result["rows"]
            assert (canceled_row["kind"], canceled_row["proxy"], canceled_row["user"], canceled_row["collection"]) == (
                row.type,
                row.proxy_id,
                row.user,
                row.collection_name,
            ), canceled_row
        else:
            canceled = operator.cancel_requests([row.request_id], reason=reason, timeout=10)
            assert [item.request_id for item in canceled.canceled] == [row.request_id], canceled
            assert canceled.not_found == canceled.undetermined == [], canceled
        with pytest.raises(MilvusException) as error:
            call.result(timeout=90)
        assert error.value.code == 3002 and reason in error.value.message
    assert all(item.request_id != row.request_id for item in management_records(operator, collection_name=collection))

    actual = invoke(1)
    if kind == "Search":
        assert [hit["id"] for hit in actual[0]] == [hit["id"] for hit in baseline[0]]
        assert [hit["distance"] for hit in actual[0]] == pytest.approx([hit["distance"] for hit in baseline[0]])
    else:
        by_id = itemgetter("id")
        assert sorted(actual, key=by_id) == sorted(baseline, key=by_id)


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("kind", ["Search", "Query"])
def test_rest_cancel_struct_array_dql(kind, running_request_struct_collection, host, port, token):
    collection = running_request_struct_collection
    uri = f"http://{host}:{port}"
    expr = "MATCH_ANY(chunks, $[value] == 0)"
    reason = f"rest-struct-cancel-{uuid4().hex}"
    vector = np.random.default_rng(14).random(DIM).tolist()

    def invoke(control=False):
        payload = {"collectionName": collection, "filter": expr}
        if kind == "Search":
            payload.update(
                data=[[vector]] * (1 if control else 2048),
                annsField="chunks[embedding]",
                limit=10,
                searchParams={"params": {"ef": 64}},
            )
        else:
            payload.update(outputFields=["id", "chunks"], limit=1 if control else ROWS // 2)
            if control:
                payload["filter"] = f"id == 0 and {expr}"
        response = requests.post(
            f"{uri}/v2/vectordb/entities/{kind.lower()}",
            headers={"Authorization": f"Bearer {token}"} if token else {},
            json=payload,
            timeout=90,
        )
        response.raise_for_status()
        return response.json()

    def records():
        result = management_call("rest", uri, token, "list", collection=collection)
        assert result["code"] == 0, result
        return result["rows"]

    def control_result():
        body = invoke(control=True)
        assert body["code"] == 0, body
        if kind == "Search":
            assert body["topks"] == [10] and len(body["data"]) == 10, body
            assert all(int(hit["id"]) % 2 == 0 for hit in body["data"])
        else:
            assert len(body["data"]) == 1 and int(body["data"][0]["id"]) == 0, body
            chunks = body["data"][0]["chunks"]
            assert len(chunks) == 2 and all(item["value"] == 0 and len(item["embedding"]) == DIM for item in chunks), (
                chunks
            )
        return body["data"]

    baseline = control_result()
    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(invoke)
        deadline = monotonic() + 30
        while monotonic() < deadline:
            matches = [row for row in records() if row["expr"] == expr and row["kind"] == kind]
            if matches:
                assert len(matches) == 1, matches
                request_id = matches[0]["id"]
                break
            assert not call.done(), "REST DQL finished before List captured it"
            sleep(0.02)
        else:
            pytest.fail("REST List did not capture StructArray DQL")
        canceled = management_call("rest", uri, token, "cancel", ids=[request_id], reason=reason)
        assert canceled["code"] == 0 and [row["id"] for row in canceled["rows"]] == [request_id], canceled
        assert canceled["not_found"] == canceled["undetermined"] == [], canceled
        outcome = call.result(timeout=95)
        assert outcome["code"] == 3002 and reason in outcome["message"], outcome
    assert all(row["id"] != request_id for row in records())
    actual = control_result()
    if kind == "Search":
        assert [int(hit["id"]) for hit in actual] == [int(hit["id"]) for hit in baseline]
        assert [hit["distance"] for hit in actual] == pytest.approx([hit["distance"] for hit in baseline])
    else:
        assert actual == baseline
