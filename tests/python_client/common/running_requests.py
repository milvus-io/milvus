"""Fixtures and checks for running-request E2E tests."""

import json
import re
import subprocess
from base64 import b64encode
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from io import BytesIO
from os import environ
from threading import Barrier, Lock
from time import monotonic, sleep
from urllib.parse import urlsplit
from uuid import uuid4

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import requests
from common.external_table_common import build_external_source, build_external_spec, upload_parquet
from common.external_table_fixtures import minio_env as minio_env
from pymilvus import DataType, Function, FunctionType, MilvusClient, MilvusException
from utils.util_log import test_log

DIM = 128
ROWS = 100_000
NQ = 16_384
TOPK = 10


@contextmanager
def _drop_after_use(app, collection):
    """Keep the original failure visible if an unavailable server also prevents cleanup."""
    try:
        yield
    except BaseException:
        try:
            app.drop_collection(collection, timeout=30)
        except Exception:
            test_log.warning("Collection cleanup also failed: %s", collection, exc_info=True)
        raise
    else:
        app.drop_collection(collection, timeout=30)


@contextmanager
def search_collection(app, collection, *, fields=("vector",), index_type="FLAT", rows=ROWS, on_insert=None):
    with ExitStack() as resources:
        schema = app.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        for field in fields:
            schema.add_field(field, DataType.FLOAT_VECTOR, dim=DIM)
        resources.enter_context(_drop_after_use(app, collection))
        app.create_collection(collection, schema=schema, consistency_level="Strong", timeout=120)
        generator = np.random.default_rng(1113)
        for start in range(0, rows, 5000):
            count = min(5000, rows - start)
            columns = [generator.random((count, DIM), dtype=np.float32).tolist() for _ in fields]
            batch = [
                {"id": start + offset, **dict(zip(fields, vectors))} for offset, vectors in enumerate(zip(*columns))
            ]
            app.insert(collection, batch, timeout=60)
            if on_insert is not None:
                on_insert(batch)
        app.flush(collection, timeout=120)
        indexes = app.prepare_index_params()
        index_params = {"nlist": 128} if index_type == "IVF_FLAT" else {}
        for field in fields:
            indexes.add_index(field, index_type=index_type, metric_type="L2", params=index_params)
        app.create_index(collection, indexes, timeout=120)
        app.load_collection(collection, timeout=120)
        visible = app.query(
            collection,
            filter="id >= 0",
            output_fields=["count(*)"],
            consistency_level="Strong",
            timeout=30,
        )
        assert visible == [{"count(*)": rows}], (collection, visible)
        yield generator.random((NQ, DIM), dtype=np.float32)


def resolve_endpoint(host, port, uri):
    """Honor the same --uri precedence as the standard client framework."""
    return (uri or f"http://{host}:{port}").rstrip("/")


@pytest.fixture
def running_requests_endpoint(host, port, uri):
    return resolve_endpoint(host, port, uri)


@pytest.fixture
def management_clients(host, port, uri, token):
    """Use the configured endpoint for both clients, including on Standalone."""
    with ExitStack() as resources:
        clients = []
        for _ in range(2):
            client = MilvusClient(
                uri=resolve_endpoint(host, port, uri),
                token=token,
                dedicated=True,
                grpc_options={"grpc.use_local_subchannel_pool": 1},
            )
            resources.callback(client.close)
            clients.append(client)
        yield tuple(clients)


def search_for_management(client, collection, vectors, expr, *, client_request_id=None, timeout=90):
    options = {} if client_request_id is None else {"client_request_id": client_request_id}
    return client.search(
        collection,
        vectors,
        anns_field="vector",
        filter=expr,
        limit=TOPK,
        search_params={"metric_type": "L2"},
        timeout=timeout,
        **options,
    )


def assert_running_request_owner_answer(result, owning_proxy_id):
    owner_answers = [node for node in result.node_results if node.node_id == owning_proxy_id]
    assert len(owner_answers) == 1, f"Expected one response from owning Proxy {owning_proxy_id}: {result}"
    (owner_answer,) = owner_answers
    assert owner_answer.answered and not owner_answer.unimplemented, owner_answer


def management_records(operator, *, owning_proxy_id=None, **filters):
    result = operator.list_running_requests(timeout=10, **filters)
    return validate_management_records(result, owning_proxy_id=owning_proxy_id)


def validate_management_records(result, *, owning_proxy_id=None):
    nodes = result.node_results
    assert result.complete and nodes, result
    node_ids = {node.node_id for node in nodes}
    assert len(node_ids) == len(nodes) and all(node_id > 0 for node_id in node_ids), result
    assert all(node.answered and not node.unimplemented for node in nodes), result
    if owning_proxy_id is not None:
        assert_running_request_owner_answer(result, owning_proxy_id)
    assert all(row.proxy_id in node_ids for row in result.requests), result
    return result.requests


def wait_for_requests(operator, collection, calls, request_type="Search"):
    """Locate in-flight calls keyed by distinct filter expressions within this collection."""
    deadline = monotonic() + 30
    while monotonic() < deadline:
        matches = [
            row
            for row in management_records(operator, collection_name=collection)
            if row.type == request_type and row.expr in calls
        ]
        if {row.expr for row in matches} == calls.keys():
            assert len(matches) == len(calls), matches
            return {row.expr: row for row in matches}
        for call in calls.values():
            if call.done():
                call.result()
                pytest.fail(f"{request_type} completed before List captured all expected requests")
        sleep(0.02)
    pytest.fail("List did not capture all expected requests within 30 seconds")


def post_running_requests_rest(uri, path, *, json, **options):
    endpoint = urlsplit(uri)
    database = endpoint.path.strip("/")
    if database and "dbName" not in json:
        json = {**json, "dbName": database}
    response = requests.post(
        f"{endpoint.scheme}://{endpoint.netloc}/v2/vectordb/{path}", json=json, allow_redirects=False, **options
    )
    assert not 300 <= response.status_code < 400, (path, response.status_code)
    return response


def management_call(transport, uri, token, action, *, collection="", user="", ids=(), reason="", db=""):
    if transport == "go":
        worker = environ.get("MILVUS_RUNNING_REQUEST_GO_MANAGEMENT")
        if not worker:
            pytest.fail("Build the Go management worker and set MILVUS_RUNNING_REQUEST_GO_MANAGEMENT")
        payload = dict(
            URI=uri, Token=token, Action=action, Collection=collection, User=user, IDs=ids, Reason=reason, DB=db
        )
        child = subprocess.run([worker], input=json.dumps(payload), capture_output=True, text=True, timeout=15)
        assert child.returncode == 0, "Go management worker failed"
        reply = json.loads(child.stdout)
        if "Result" not in reply:
            return reply
        data = reply["Result"]
        rows_key = "Requests" if action == "list" else "Canceled"
        rows = [
            dict(
                id=row["ID"],
                trace=row["TraceID"],
                proxy=row["ProxyID"],
                tasks=row["TaskIDs"] or [],
                kind=row["Type"],
                user=row["User"],
                db=row["DBName"],
                state=row["State"],
                collection=row["CollectionName"],
                cancellable=row["Cancellable"],
                expr=row["Expr"],
                address=row["ClientAddr"],
            )
            for row in data[rows_key] or []
        ]
        nodes = data["NodeResults"]
        assert nodes and all(node["Err"] is None and node["Unimplemented"] is False for node in nodes), nodes
        assert all(type(node["NodeID"]) is int and node["NodeID"] > 0 for node in nodes), nodes
        node_ids = {node["NodeID"] for node in nodes}
        assert len(node_ids) == len(nodes), nodes
        return dict(
            code=0,
            rows=rows,
            nodes=node_ids,
            not_found=data.get("NotFound") or [],
            undetermined=data.get("Undetermined") or [],
        )

    payload = {"collectionName": collection} if action == "list" else {"requestIds": list(ids), "reason": reason}
    if db and action == "list":
        payload["dbName"] = db
    if user:
        payload["user"] = user
    headers = {"Accept-Type-Allow-Int64": "true"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    response = post_running_requests_rest(
        uri.rstrip("/"),
        f"requests/running/{action}",
        json=payload,
        headers=headers,
        timeout=10,
    )
    if response.status_code == 401:
        return {"code": 401}
    response.raise_for_status()
    reply = response.json()
    code = reply["code"]
    assert type(code) is int, reply
    if code != 0:
        return {"code": code, "message": reply.get("message", "")}
    data = reply["data"]
    key = "requests" if action == "list" else "canceled"
    assert isinstance(data[key], list), data
    for row in data[key]:
        assert {
            "requestId",
            "proxyId",
            "type",
            "dbName",
            "collectionName",
            "user",
            "clientAddr",
            "nq",
            "topk",
            "expr",
            "startTimeMs",
            "queuedMs",
            "elapsedMs",
            "state",
            "taskIds",
            "traceId",
            "cancellable",
        } <= row.keys(), row
        assert isinstance(row["requestId"], str) and row["requestId"], row
        assert type(row["proxyId"]) is int and row["proxyId"] > 0, row
        assert isinstance(row["taskIds"], list), row
        assert all(type(task) is int and 0 < task < 2**63 for task in row["taskIds"]), row
    rows = [
        dict(
            id=row["requestId"],
            trace=row.get("traceId"),
            proxy=row["proxyId"],
            tasks=row["taskIds"],
            kind=row["type"],
            user=row.get("user"),
            db=row.get("dbName"),
            state=row.get("state"),
            collection=row["collectionName"],
            cancellable=row["cancellable"],
            expr=row.get("expr"),
            address=row.get("clientAddr"),
        )
        for row in data[key] or []
    ]
    nodes = data["nodeResults"]
    assert nodes and all(
        {"nodeId", "code", "message", "unimplemented"} <= node.keys()
        and type(node["nodeId"]) is int
        and node["nodeId"] > 0
        and type(node["code"]) is int
        and node["code"] == 0
        and node["message"] == ""
        and node["unimplemented"] is False
        for node in nodes
    )
    node_ids = {node["nodeId"] for node in nodes}
    assert len(node_ids) == len(nodes), nodes
    assert all(row["proxy"] in node_ids for row in rows), data
    not_found, undetermined = [], []
    if action == "cancel":
        not_found, undetermined = data["notFound"], data["undetermined"]
        for outcome in (not_found, undetermined):
            assert isinstance(outcome, list) and all(isinstance(item, str) and item for item in outcome), data
    return dict(code=0, rows=rows, nodes=node_ids, not_found=not_found, undetermined=undetermined)


@contextmanager
def dql_rpc_attempts(*clients):
    counts = Counter()
    lock = Lock()
    originals = []

    class ObservedCall:
        def __init__(self, call):
            self.call = call

        def record(self, request):
            if hasattr(request, "requests"):
                expressions = {subrequest.dsl for subrequest in request.requests}
                assert len(expressions) == 1, "Expected a shared filter for all HybridSearch branches"
                (expression,) = expressions
            else:
                expression = request.dsl if hasattr(request, "dsl") else request.expr
            with lock:
                counts[expression] += 1

        def __call__(self, request, *args, **kwargs):
            self.record(request)
            return self.call(request, *args, **kwargs)

        def future(self, request, *args, **kwargs):
            self.record(request)
            return self.call.future(request, *args, **kwargs)

        def __getattr__(self, name):
            return getattr(self.call, name)

    try:
        for client in clients:
            stub = client._get_connection()._stub
            for name in ("Search", "HybridSearch", "Query"):
                call = getattr(stub, name, None)
                if call is None:
                    continue
                originals.append((stub, name, call))
                setattr(stub, name, ObservedCall(call))
        yield counts
    finally:
        for stub, name, call in reversed(originals):
            setattr(stub, name, call)


# External Parquet collections


def prepare_running_request_external_collection(request, management_clients, minio_env, kind):
    app, _ = management_clients
    minio, config = minio_env
    collection = f"running_requests_external_{uuid4().hex}"
    dim = 512 if kind == "Query" else 128
    vectors = np.random.default_rng(1314).random((40_000, dim), dtype=np.float32)
    table = pa.table(
        {
            "id": pa.array(np.arange(len(vectors))),
            "embedding": pa.FixedSizeListArray.from_arrays(vectors.ravel(), list_size=dim),
        }
    )
    prefix = f"external-e2e-core/{collection}"
    object_key = f"{prefix}/data.parquet"
    collection_attempted = False

    def cleanup_external():
        if collection_attempted:
            app.drop_collection(collection, timeout=60)
            assert not app.has_collection(collection, timeout=10), (
                f"External collection {collection} still exists; retained Parquet object {object_key}"
            )
        minio.remove_object(config["bucket"], object_key)

    with BytesIO() as data:
        pq.write_table(table, data)
        request.addfinalizer(cleanup_external)
        upload_parquet(minio, config["bucket"], object_key, data.getvalue())

    schema = app.create_schema(
        external_source=build_external_source(config, prefix), external_spec=build_external_spec(config)
    )
    schema.add_field("id", DataType.INT64, external_field="id")
    schema.add_field("embedding", DataType.FLOAT_VECTOR, dim=dim, external_field="embedding")
    collection_attempted = True
    app.create_collection(collection, schema=schema, timeout=90)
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


# Iterator batch cancellation


def check_cancel_iterator_batch_preserves_independent_iterator(
    running_requests_endpoint,
    kind,
    management_clients,
    monkeypatch,
    transport,
    host,
    port,
    token,
    *,
    finish_checkpoint=None,
):
    app, operator = management_clients
    collection = f"running_requests_iterator_{uuid4().hex}"
    expr = f"id >= -{int(uuid4().hex[:7], 16)}"
    reason = f"iterator-batch-{uuid4().hex}"

    batch_size = 8192 if kind == "Search" else 16384
    inserted_vectors = {}

    def capture_vectors(batch):
        inserted_vectors.update((row["id"], row["vector"]) for row in batch if row["id"] < 2 * batch_size)

    capture = capture_vectors if kind == "Query" else None
    with search_collection(app, collection, on_insert=capture) as vectors, ExitStack() as resources:

        def iterator(client):
            if kind == "Search":
                return client.search_iterator(
                    collection,
                    data=vectors[:1].tolist(),
                    anns_field="vector",
                    batch_size=8192,
                    limit=24576,
                    filter=expr,
                    search_params={"metric_type": "L2"},
                    timeout=90,
                )
            return client.query_iterator(
                collection,
                batch_size=16384,
                limit=49152,
                filter=expr,
                output_fields=["id", "vector"],
                timeout=90,
            )

        target = iterator(app)
        resources.callback(target.close)
        reference = iterator(operator)
        resources.callback(reference.close)

        def page_ids(page):
            ids = list(page.ids()) if kind == "Search" else [row["id"] for row in page]
            assert len(ids) == batch_size
            assert all(
                isinstance(pk, (int, np.integer)) and not isinstance(pk, bool) and 0 <= pk < ROWS for pk in ids
            ), "Invalid Int64 primary key in iterator page"
            assert len(set(ids)) == batch_size
            return ids

        first = reference.next()
        first_ids = page_ids(first)
        if kind == "Search":
            with ExitStack() as baseline_resources:
                baseline = iterator(operator)
                baseline_resources.callback(baseline.close)
                baseline_first = baseline.next()
                baseline_next = baseline.next()

        def assert_page(actual, actual_ids, expected):
            expected_ids = page_ids(expected)
            if kind == "Search":
                distances = list(actual.distances())
                expected_distances = list(expected.distances())
                assert len(distances) == len(expected_distances) == batch_size
                assert all(left <= right for left, right in zip(distances, distances[1:])), "L2 page is out of order"
                assert set(actual_ids) == set(expected_ids)
                assert dict(zip(actual_ids, distances)) == pytest.approx(dict(zip(expected_ids, expected_distances)))

        def assert_query_page(page, ids, start):
            assert ids == list(range(start, start + batch_size))
            for row in page:
                assert row["vector"] == inserted_vectors[row["id"]], f"Wrong vector for ID {row['id']}"

        if kind == "Search":
            assert_page(first, first_ids, baseline_first)
        else:
            assert_query_page(first, first_ids, 0)

        stub = app._get_connection()._stub
        original = getattr(stub, kind)
        attempts = []

        def counted_rpc(*args, **kwargs):
            attempts.append(1)
            return original(*args, **kwargs)

        with (
            monkeypatch.context() as patch,
            ThreadPoolExecutor(max_workers=1) as pool,
            ExitStack() as checkpoint_context,
        ):
            patch.setattr(stub, kind, counted_rpc)
            checkpoint = checkpoint_context.enter_context(finish_checkpoint(collection)) if finish_checkpoint else None
            call = pool.submit(target.next)
            hit = checkpoint.wait(timeout=15) if checkpoint else None
            row = wait_for_requests(operator, collection, {expr: call}, kind)[expr]
            if hit:
                assert row.request_id == hit.request_id
            assert len(attempts) == 1 and row.cancellable and row.collection_name == collection, row
            if transport in ("rest", "go"):
                uri = f"{running_requests_endpoint}"
                listed = management_call(transport, uri, token, "list", collection=collection)
                assert listed["code"] == 0, listed
                matches = [record for record in listed["rows"] if record["id"] == row.request_id]
                assert len(matches) == 1 and matches[0]["kind"] == kind, listed
                result = management_call(transport, uri, token, "cancel", ids=[matches[0]["id"]], reason=reason)
                assert result["code"] == 0, result
                assert [record["id"] for record in result["rows"]] == [row.request_id], result
                assert result["not_found"] == result["undetermined"] == [], result
                (canceled_row,) = result["rows"]
                assert (
                    canceled_row["kind"],
                    canceled_row["proxy"],
                    canceled_row["user"],
                    canceled_row["collection"],
                ) == (row.type, row.proxy_id, row.user, row.collection_name), canceled_row
            else:
                canceled = operator.cancel_requests([row.request_id], reason=reason, timeout=10)
                assert [item.request_id for item in canceled.canceled] == [row.request_id], canceled
                assert canceled.not_found == canceled.undetermined == [], canceled
            if checkpoint:
                checkpoint_context.close()
            with pytest.raises(MilvusException) as error:
                call.result(timeout=90)
            assert error.value.code == 3002 and reason in error.value.message
            assert len(attempts) == 1
        remaining = management_records(operator, owning_proxy_id=row.proxy_id, collection_name=collection)
        assert not remaining, remaining
        if kind == "Search":
            with dql_rpc_attempts(operator) as reference_attempts:
                following = reference.next()
            assert sum(reference_attempts.values()) == 1, (
                f"Control SearchIterator page must use one RPC: {reference_attempts}"
            )
        else:
            following = reference.next()
        following_ids = page_ids(following)
        assert set(first_ids).isdisjoint(following_ids)
        if kind == "Search":
            assert_page(following, following_ids, baseline_next)
        else:
            assert_query_page(following, following_ids, batch_size)


# Specialized schemas, StructArray fields, and indexes


def prepare_running_request_schema_collection(request, management_clients, variant):
    app, _ = management_clients
    collection = f"running_requests_schema_{uuid4().hex}"
    schema = app.create_schema(auto_id=False, enable_dynamic_field=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    schema.add_field("vector", DataType.FLOAT_VECTOR, dim=128)
    if variant == "nullable":
        schema.add_field("extra", DataType.INT64, nullable=True)
    request.addfinalizer(lambda: app.drop_collection(collection, timeout=60))
    app.create_collection(collection, schema=schema, consistency_level="Strong", timeout=60)
    vectors = np.random.default_rng(1315).random((40_000, 128), dtype=np.float32)
    for start in range(0, len(vectors), 1000):
        rows = [{"id": i, "vector": vectors[i].tolist()} for i in range(start, start + 1000)]
        if variant == "nullable":
            for row in rows:
                row["extra"] = None if row["id"] % 2 == 0 else row["id"]
        app.insert(collection, rows, timeout=60)
    app.flush(collection, timeout=120)
    return collection, vectors


def load_running_request_schema_collection(app, collection, variant):
    if variant == "mmap":
        app.alter_collection_properties(collection, {"mmap.enabled": True}, timeout=30)
        properties = app.describe_collection(collection)["properties"]
        assert str(properties.get("mmap.enabled")).lower() == "true", properties
    indexes = app.prepare_index_params()
    indexes.add_index("vector", index_type="FLAT", metric_type="L2")
    app.create_index(collection, indexes, timeout=120)
    app.load_collection(collection, timeout=120)


STRUCT_ROWS = 20_000
STRUCT_DIM = 32


def prepare_running_request_struct_collection(request, management_clients):
    app, _ = management_clients
    collection = f"running_requests_struct_{uuid4().hex}"
    schema = app.create_schema(auto_id=False, enable_dynamic_field=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    struct = app.create_struct_field_schema()
    struct.add_field("value", DataType.INT64)
    struct.add_field("embedding", DataType.FLOAT_VECTOR, dim=STRUCT_DIM)
    schema.add_field("chunks", DataType.ARRAY, element_type=DataType.STRUCT, struct_schema=struct, max_capacity=2)
    request.addfinalizer(lambda: app.drop_collection(collection, timeout=60))
    app.create_collection(collection, schema=schema, consistency_level="Strong", timeout=90)
    embeddings = np.random.default_rng(1313).random((STRUCT_ROWS, 2, STRUCT_DIM)).astype(np.float32)
    for start in range(0, STRUCT_ROWS, 1000):
        app.insert(
            collection,
            [
                {"id": i, "chunks": [{"value": i % 2, "embedding": vector.tolist()} for vector in embeddings[i]]}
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
    return collection, embeddings


def int64_value(value):
    assert (
        isinstance(value, (int, np.integer))
        and not isinstance(value, bool)
        or isinstance(value, str)
        and re.fullmatch(r"-?[0-9]+", value)
    ), f"Invalid Int64 value: {value!r}"
    result = int(value)
    assert -(2**63) <= result < 2**63, value
    return result


def assert_struct_query_rows(rows, expected_ids, embeddings):
    ids = [int64_value(row["id"]) for row in rows]
    assert sorted(ids) == expected_ids
    for pk, row in zip(ids, rows):
        chunks = row["chunks"]
        assert len(chunks) == 2 and all(int64_value(item["value"]) == 0 for item in chunks), pk
        actual = np.asarray([item["embedding"] for item in chunks])
        assert actual.shape == embeddings[pk].shape and actual.dtype.kind in "fi", pk
        np.testing.assert_array_equal(actual.astype(np.float32), embeddings[pk], err_msg=f"StructArray ID {pk}")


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

    resources.callback(target.drop_collection, collection, timeout=30)
    target.create_collection(collection, schema=schema, consistency_level="Strong", timeout=120)
    input_field = "text" if path == "bm25" else "vector"
    for first in range(0, ROWS, 5000):
        data = samples(min(5000, ROWS - first))
        target.insert(collection, [{"id": first + i, input_field: value} for i, value in enumerate(data)], timeout=60)
    target.flush(collection, timeout=120)
    indexes = target.prepare_index_params()
    indexes.add_index("vector", index_type=index, metric_type=metric, params={"nlist": 64} if path == "ivf" else {})
    target.create_index(collection, indexes, timeout=120)
    target.load_collection(collection, timeout=120)
    segments = target.list_loaded_segments(collection, timeout=10)
    assert segments and all(segment.state_name == "Sealed" and segment.index_id > 0 for segment in segments), (
        path,
        segments,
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
        assert np.isfinite(scores).all() and np.isfinite(expected_scores).all(), (
            "Indexed Search returned a non-finite score",
            scores,
            expected_scores,
        )
        assert scores == sorted(scores, reverse=descending)
        assert scores == pytest.approx(expected_scores)
        expected_by_id = {hit["id"]: hit["distance"] for hit in expected}
        assert len(expected_by_id) == TOPK, expected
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
        assert len(candidates) == len(extra) and {hit["id"] for hit in candidates} == extra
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

    remaining = operator.list_running_requests(collection_name=collection, timeout=10)
    assert remaining.complete, remaining
    for owner in {target.proxy_id, control.proxy_id}:
        assert_running_request_owner_answer(remaining, owner)
    assert {target.request_id, control.request_id}.isdisjoint(row.request_id for row in remaining.requests)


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
        response = post_running_requests_rest(
            uri,
            "entities/search",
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
        assert result["code"] == 0 and result["topks"] == [TOPK] and type(result["topks"][0]) is int, result
        actual = [[{"id": int64_value(hit["id"]), "distance": hit["distance"]} for hit in result["data"]]]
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
