"""Running-request cancellation on Binary, Sparse and BM25 indexes."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import numpy as np
import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import ROWS, TOPK, management_records, wait_for_requests
from milvus_client.running_requests_helpers import management_clients as management_clients
from pymilvus import DataType, Function, FunctionType, MilvusException


@pytest.fixture
def indexed_search(request, management_clients):
    path = request.param
    target, operator = management_clients
    collection = f"running_t13_{path}_{uuid4().hex[:12]}"
    nq = 8192
    schema = target.create_schema(auto_id=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    rng = np.random.default_rng(13)
    if path == "binary":
        schema.add_field("vector", DataType.BINARY_VECTOR, dim=128)
        index, metric = "BIN_FLAT", "HAMMING"

        def samples(count):
            return [row.tobytes() for row in rng.integers(0, 256, (count, 16), dtype=np.uint8)]
    else:
        schema.add_field("vector", DataType.SPARSE_FLOAT_VECTOR)
        index, metric = "SPARSE_INVERTED_INDEX", "BM25" if path == "bm25" else "IP"
        if path == "bm25":
            schema.add_field("text", DataType.VARCHAR, max_length=128, enable_analyzer=True)
            schema.add_function(
                Function(
                    name="bm25",
                    input_field_names=["text"],
                    output_field_names=["vector"],
                    function_type=FunctionType.BM25,
                )
            )

        def samples(count):
            if path == "bm25":
                return ["request cancellation" if i % 2 else "request cancellation search" for i in range(count)]
            return [{0: 1.0, int(i): float(rng.random())} for i in rng.integers(1, 64, count)]

    target.create_collection(collection, schema=schema, consistency_level="Strong", timeout=120)
    request.addfinalizer(lambda: target.drop_collection(collection, timeout=30))
    input_field = "text" if path == "bm25" else "vector"
    for first in range(0, ROWS, 5000):
        data = samples(min(5000, ROWS - first))
        target.insert(collection, [{"id": first + i, input_field: value} for i, value in enumerate(data)], timeout=60)
    target.flush(collection, timeout=120)
    indexes = target.prepare_index_params()
    indexes.add_index("vector", index_type=index, metric_type=metric)
    target.create_index(collection, indexes, timeout=120)
    target.load_collection(collection, timeout=120)

    def invoke(client, data, *, filter_expr="", limit=TOPK):
        return client.search(
            collection,
            data,
            anns_field="vector",
            limit=limit,
            filter=filter_expr,
            search_params={"metric_type": metric},
            timeout=90,
        )

    return path, collection, target, operator, samples(nq), invoke


def assert_ranked_control(actual, baseline, vectors, invoke, control, *, descending):
    assert len(actual) == len(baseline) == len(vectors)
    verified = set()
    for hits, expected, vector in zip(actual, baseline, vectors):
        scores = [hit["distance"] for hit in hits]
        expected_scores = [hit["distance"] for hit in expected]
        assert len(scores) == len(expected_scores) == TOPK
        assert scores == sorted(scores, reverse=descending)
        assert scores == pytest.approx(expected_scores)
        ids = {hit["id"] for hit in hits}
        assert len(ids) == TOPK
        cutoff = expected_scores[-1]
        assert {hit["id"] for hit in expected if hit["distance"] != cutoff} <= ids
        extra = ids - {hit["id"] for hit in expected}
        if not extra:
            continue
        assert all(hit["distance"] == pytest.approx(cutoff) for hit in hits if hit["id"] in extra)
        key = repr(vector), frozenset(extra), cutoff
        if key in verified:
            continue
        (candidates,) = invoke(control, [vector], filter_expr=f"id in {sorted(extra)}", limit=len(extra))
        assert {hit["id"] for hit in candidates} == extra
        assert all(hit["distance"] == pytest.approx(cutoff) for hit in candidates)
        verified.add(key)


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("indexed_search", ["binary", "sparse", "bm25"], indirect=True)
def test_cancel_search_on_specialized_index(indexed_search):
    path, collection, app, operator, vectors, search = indexed_search
    target_expr, control_expr = "id >= 0", "id >= -1"
    reason = f"indexed-cancel-{uuid4().hex}"
    baseline = search(app, vectors, filter_expr=control_expr)
    start = Barrier(2)

    def invoke(expr):
        start.wait(timeout=10)
        return search(app, vectors, filter_expr=expr)

    with ThreadPoolExecutor(max_workers=2) as pool:
        calls = {expr: pool.submit(invoke, expr) for expr in (target_expr, control_expr)}
        rows = wait_for_requests(operator, collection, calls)
        target, control = rows[target_expr], rows[control_expr]
        for row in rows.values():
            assert row.nq == len(vectors) and row.topk == TOPK and row.cancellable, row
        assert target.request_id != control.request_id
        assert not any(call.done() for call in calls.values()), "Both searches must be live before Cancel"

        canceled = operator.cancel_requests([target.request_id], reason=reason, timeout=10)
        assert [row.request_id for row in canceled.canceled] == [target.request_id], canceled
        assert canceled.not_found == canceled.undetermined == [], canceled
        with pytest.raises(MilvusException) as error:
            calls[target_expr].result(timeout=60)
        assert error.value.code == 3002 and reason in error.value.message
        assert_ranked_control(
            calls[control_expr].result(timeout=90),
            baseline,
            vectors,
            search,
            app,
            descending=path != "binary",
        )

    remaining = management_records(operator, collection_name=collection)
    assert {target.request_id, control.request_id}.isdisjoint(row.request_id for row in remaining)
