"""Running-request cancellation on Binary, Sparse and BM25 indexes."""

from base64 import b64encode
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from threading import Barrier
from time import monotonic, sleep
from uuid import uuid4

import numpy as np
import pytest
import requests
from common.running_requests import ROWS, TOPK, management_records, resolve_endpoint, wait_for_requests
from common.running_requests import management_clients as management_clients
from common.running_requests import running_requests_endpoint as running_requests_endpoint
from common.running_requests_rpc_attempts import dql_rpc_attempts
from common.running_requests_transport import management_call
from pymilvus import DataType, Function, FunctionType, MilvusClient, MilvusException


@pytest.fixture(scope="module")
def indexed_searches(request):
    option = request.config.getoption
    uri = resolve_endpoint(option("--host"), option("--port"), option("--uri"))
    with ExitStack() as resources:
        clients = []
        for _ in range(2):
            client = MilvusClient(
                uri=uri, token=option("--token"), dedicated=True, grpc_options={"grpc.use_local_subchannel_pool": 1}
            )
            resources.callback(client.close)
            clients.append(client)
        yield {}, resources, clients


@pytest.fixture
def indexed_search(request, indexed_searches):
    datasets, resources, clients = indexed_searches
    path = request.param
    if path not in datasets:
        datasets[path] = prepare_indexed_search(path, resources, *clients)
    return datasets[path]


def prepare_indexed_search(path, resources, target, operator):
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
    elif path == "ivf":
        schema.add_field("vector", DataType.FLOAT_VECTOR, dim=128)
        index, metric = "IVF_FLAT", "L2"

        def samples(count):
            return rng.random((count, 128), dtype=np.float32).astype("float64").round(6).tolist()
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
    resources.callback(target.drop_collection, collection, timeout=30)
    input_field = "text" if path == "bm25" else "vector"
    for first in range(0, ROWS, 5000):
        data = samples(min(5000, ROWS - first))
        target.insert(collection, [{"id": first + i, input_field: value} for i, value in enumerate(data)], timeout=60)
    target.flush(collection, timeout=120)
    indexes = target.prepare_index_params()
    indexes.add_index("vector", index_type=index, metric_type=metric, params={"nlist": 64} if path == "ivf" else {})
    target.create_index(collection, indexes, timeout=120)
    target.load_collection(collection, timeout=120)
    if path == "ivf":
        segments = target.list_loaded_segments(collection, timeout=10)
        assert segments and all(segment.state_name == "Sealed" and segment.index_id > 0 for segment in segments), (
            segments
        )

    def invoke(client, data, *, filter_expr="", limit=TOPK):
        return client.search(
            collection,
            data,
            anns_field="vector",
            limit=limit,
            filter=filter_expr,
            search_params={"metric_type": metric, "params": {"nprobe": 64} if path == "ivf" else {}},
            timeout=90,
        )

    vectors = samples(nq)
    if path == "sparse":
        # Exercise more posting lists per query so mmap and cached searches
        # leave time for the management client to observe the request.
        vectors = [{**{dim: 1.0 / (dim + 1) for dim in range(1, 64)}, **vector} for vector in vectors]
    return path, collection, target, operator, vectors, invoke


def assert_ranked_control(actual, baseline, vectors, invoke, control, *, descending, eligible):
    assert len(actual) == len(baseline) == len(vectors)
    verified = set()
    for hits, expected, vector in zip(actual, baseline, vectors):
        assert all(eligible(hit["id"]) for hit in expected), expected
        assert all(eligible(hit["id"]) for hit in hits), hits
        scores = [hit["distance"] for hit in hits]
        expected_scores = [hit["distance"] for hit in expected]
        assert len(scores) == len(expected_scores) == TOPK
        assert scores == sorted(scores, reverse=descending)
        assert scores == pytest.approx(expected_scores)
        expected_by_id = {hit["id"]: hit["distance"] for hit in expected}
        for hit in hits:
            if hit["id"] in expected_by_id:
                assert hit["distance"] == pytest.approx(expected_by_id[hit["id"]]), hit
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


def check_cancel_search_on_specialized_index(
    running_requests_endpoint, indexed_search, management_transport="python", token=None
):
    path, collection, app, operator, vectors, search = indexed_search
    # Each partition retains both even- and odd-ID BM25 text samples.
    target_expr, control_expr = "id % 4 < 2", "id % 4 >= 2"
    reason = f"indexed-cancel-{uuid4().hex}"
    baseline = search(app, vectors, filter_expr=control_expr)
    start = Barrier(2)

    def invoke(expr):
        start.wait(timeout=10)
        return search(app, vectors, filter_expr=expr)

    with dql_rpc_attempts(app) as attempts, ThreadPoolExecutor(max_workers=2) as pool:
        calls = {expr: pool.submit(invoke, expr) for expr in (target_expr, control_expr)}
        rows = wait_for_requests(operator, collection, calls)
        target, control = rows[target_expr], rows[control_expr]
        for row in rows.values():
            assert row.nq == len(vectors) and row.topk == TOPK and row.cancellable, row
        assert target.request_id != control.request_id

        def require_in_flight():
            for expr, call in calls.items():
                if call.done():
                    call.result()
                    pytest.fail(f"Search {expr!r} completed before Cancel")

        if management_transport == "python":
            require_in_flight()
            canceled = operator.cancel_requests([target.request_id], reason=reason, timeout=10)
            canceled_ids = [row.request_id for row in canceled.canceled]
            not_found, undetermined = canceled.not_found, canceled.undetermined
        else:
            uri = f"{running_requests_endpoint}"
            snapshot = management_call(management_transport, uri, token, "list", collection=collection)
            assert snapshot["code"] == 0, snapshot
            selected = [row for row in snapshot["rows"] if row["id"] == target.request_id]
            (item,) = selected
            assert item["proxy"] == target.proxy_id and item["kind"] == "Search" and item["cancellable"], item
            require_in_flight()
            reply = management_call(management_transport, uri, token, "cancel", ids=[target.request_id], reason=reason)
            assert reply["code"] == 0, reply
            canceled_ids = [row["id"] for row in reply["rows"]]
            not_found, undetermined = reply["not_found"], reply["undetermined"]
        assert canceled_ids == [target.request_id], canceled_ids
        assert not_found == undetermined == [], (not_found, undetermined)
        with pytest.raises(MilvusException) as error:
            calls[target_expr].result(timeout=60)
        assert error.value.code == 3002 and reason in error.value.message
        control_hits = calls[control_expr].result(timeout=90)
        assert attempts[control_expr] == 1, f"Control Search was sent {attempts[control_expr]} times"
        assert_ranked_control(
            control_hits,
            baseline,
            vectors,
            search,
            app,
            descending=path in ("sparse", "bm25"),
            eligible=lambda pk: 0 <= pk < ROWS and pk % 4 >= 2,
        )

    remaining = management_records(operator, collection_name=collection)
    assert {target.request_id, control.request_id}.isdisjoint(row.request_id for row in remaining)


def check_rest_manage_indexed_search(
    running_requests_endpoint, indexed_search, query_transport, token, management_transport="rest"
):
    path, collection, app, _, vectors, search = indexed_search
    uri = f"{running_requests_endpoint}"
    expr = "id >= 0"
    reason = f"rest-indexed-cancel-{uuid4().hex}"

    def records():
        result = management_call(management_transport, uri, token, "list", collection=collection)
        assert result["code"] == 0, result
        return result["rows"]

    def rest_search(data):
        if path == "binary":
            data = [b64encode(value).decode("ascii") for value in data]
        response = requests.post(
            f"{uri}/v2/vectordb/entities/search",
            headers={"Authorization": f"Bearer {token}"} if token else {},
            json={
                "collectionName": collection,
                "annsField": "vector",
                "data": data,
                "filter": expr,
                "limit": TOPK,
                "searchParams": {"params": {"nprobe": 64} if path == "ivf" else {}},
            },
            timeout=90,
        )
        response.raise_for_status()
        return response.json()

    baseline = search(app, vectors[:1], filter_expr=expr)
    with ThreadPoolExecutor(max_workers=1) as pool:
        call = (
            pool.submit(rest_search, vectors)
            if query_transport == "rest"
            else pool.submit(search, app, vectors, filter_expr=expr)
        )
        deadline = monotonic() + 30
        while monotonic() < deadline:
            rows = [row for row in records() if row["expr"] == expr and row["kind"] == "Search"]
            if rows:
                assert len(rows) == 1, rows
                request_id = rows[0]["id"]
                break
            if call.done():
                outcome = call.result()
                if query_transport == "rest":
                    assert outcome["code"] == 0, outcome
                pytest.fail("Search completed before REST List captured it")
            sleep(0.02)
        else:
            pytest.fail("REST List did not capture indexed Search")
        canceled = management_call(management_transport, uri, token, "cancel", ids=[request_id], reason=reason)
        assert canceled["code"] == 0, canceled
        assert [row["id"] for row in canceled["rows"]] == [request_id], canceled
        assert canceled["not_found"] == canceled["undetermined"] == [], canceled
        if query_transport == "rest":
            outcome = call.result(timeout=95)
            assert outcome["code"] == 3002 and reason in outcome["message"], outcome
        else:
            with pytest.raises(MilvusException) as error:
                call.result(timeout=95)
            assert error.value.code == 3002 and reason in error.value.message
    assert all(row["id"] != request_id for row in records())
    if query_transport == "rest":
        result = rest_search(vectors[:1])
        assert result["code"] == 0 and result["topks"] == [TOPK], result
        actual = [[{"id": int(hit["id"]), "distance": hit["distance"]} for hit in result["data"]]]
    else:
        actual = search(app, vectors[:1], filter_expr=expr)
    assert_ranked_control(
        actual,
        baseline,
        vectors[:1],
        search,
        app,
        descending=path in {"sparse", "bm25"},
        eligible=lambda pk: 0 <= pk < ROWS,
    )
