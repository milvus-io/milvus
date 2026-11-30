"""Search and Query cancellation against StructArray data."""

from concurrent.futures import ThreadPoolExecutor
from operator import itemgetter
from uuid import uuid4

import numpy as np
import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import management_clients as management_clients
from milvus_client.running_requests_helpers import management_records, wait_for_requests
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
@pytest.mark.parametrize("kind", ["Search", "Query"])
def test_cancel_struct_array_dql(kind, management_clients, running_request_struct_collection):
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
