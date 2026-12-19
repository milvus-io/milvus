"""Fixtures and checks for running-request E2E tests."""

import json
import re
import subprocess
from collections import Counter
from contextlib import ExitStack, contextmanager
from io import BytesIO
from os import environ
from threading import Lock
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
from pymilvus import DataType, Function, FunctionType, MilvusClient
from utils.util_log import test_log

DIM = 128
ROWS = 100_000
INDEXED_ROWS = 60_000
INDEXED_BM25_ROWS = 50_000
NQ = 12_288
TOPK = 10


@contextmanager
def _drop_after_use(app, collection, *, timeout):
    """Keep the original failure visible if an unavailable server also prevents cleanup."""
    try:
        yield
    except BaseException:
        try:
            app.drop_collection(collection, timeout=timeout)
        except Exception:
            test_log.warning("Collection cleanup also failed: %s", collection, exc_info=True)
        raise
    else:
        app.drop_collection(collection, timeout=timeout)


@contextmanager
def search_collection(
    app, collection, *, fields=("vector",), index_type="FLAT", rows=ROWS, on_insert=None, drop_timeout=30
):
    with ExitStack() as resources:
        schema = app.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        for field in fields:
            schema.add_field(field, DataType.FLOAT_VECTOR, dim=DIM)
        resources.enter_context(_drop_after_use(app, collection, timeout=drop_timeout))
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


def _assert_unique_request_ids(request_ids):
    """Check each List snapshot before filtering rows or polling again."""
    seen = set()
    for request_id in request_ids:
        assert isinstance(request_id, str) and request_id, request_id
        assert request_id not in seen, f"Duplicate request ID in List: {request_id}"
        seen.add(request_id)


def validate_management_records(result, *, owning_proxy_id=None):
    nodes = result.node_results
    assert result.complete and nodes, result
    node_ids = {node.node_id for node in nodes}
    assert len(node_ids) == len(nodes) and all(node_id > 0 for node_id in node_ids), result
    assert all(node.answered and not node.unimplemented for node in nodes), result
    if owning_proxy_id is not None:
        assert_running_request_owner_answer(result, owning_proxy_id)
    assert all(row.proxy_id in node_ids for row in result.requests), result
    _assert_unique_request_ids(row.request_id for row in result.requests)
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
        # A call can finish while List is in flight, even when its snapshot still contains the row.
        for call in calls.values():
            if call.done():
                call.result()
                pytest.fail(f"{request_type} completed before List returned all expected requests")
        for row in matches:
            assert row.collection_name == collection, (collection, row)
            assert row.state in {"Queued", "Running"} and row.cancellable, row
        if {row.expr for row in matches} == calls.keys():
            assert len(matches) == len(calls), matches
            return {row.expr: row for row in matches}
        sleep(0.02)
    pytest.fail("List did not capture all expected requests within 30 seconds")


def post_running_requests_rest(uri, path, *, json, **options):
    endpoint = urlsplit(uri)
    database = endpoint.path.strip("/").split("/", 1)[0]
    if database and not path.startswith("requests/running/") and "dbName" not in json:
        json = {**json, "dbName": database}
    host = endpoint.hostname or "localhost"
    if ":" in host:
        host = f"[{host}]"
    scheme = "https" if endpoint.scheme == "https" else "http"
    port = endpoint.port or (443 if scheme == "https" else 19530)
    headers = requests.structures.CaseInsensitiveDict(options.pop("headers", None))
    if endpoint.username and "Authorization" not in headers:
        token = f"{endpoint.username}:{endpoint.password}" if endpoint.password else endpoint.username
        headers["Authorization"] = f"Bearer {token}"
    # An explicit auth hook prevents Requests from replacing the SDK identity via netrc.
    options.setdefault("auth", lambda request: request)
    response = requests.post(
        f"{scheme}://{host}:{port}/v2/vectordb/{path}",
        json=json,
        headers=headers,
        allow_redirects=False,
        **options,
    )
    assert not 300 <= response.status_code < 400, (path, response.status_code)
    return response


def management_call(transport, uri, token, action, *, collection="", user="", ids=(), reason="", db=""):
    def check_list_filters(rows):
        if action == "list":
            _assert_unique_request_ids(row["id"] for row in rows)
            for row in rows:
                for field, expected in (("collection", collection), ("db", db), ("user", user)):
                    if expected:
                        assert row[field] == expected, ("List filter mismatch", field, expected, row)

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
        check_list_filters(rows)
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
        for field in ("dbName", "collectionName", "user", "clientAddr", "expr", "traceId"):
            assert isinstance(row[field], str), (field, row)
        assert row["type"] in {"Search", "HybridSearch", "Query"}, row
        assert row["state"] in {"Queued", "Running", "Canceling"}, row
        assert row["cancellable"] is True, row
        for field in ("nq", "topk", "startTimeMs", "queuedMs", "elapsedMs"):
            assert type(row[field]) is int, (field, row)
        assert row["queuedMs"] >= 0 and row["elapsedMs"] >= 0, row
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
    check_list_filters(rows)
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
    monitored = []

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
            handler = client._get_connection()
            stub = handler._stub
            monitored.append((client, handler, stub))
            for name in ("Search", "HybridSearch", "Query"):
                call = getattr(stub, name, None)
                if call is None:
                    continue
                originals.append((stub, name, call))
                setattr(stub, name, ObservedCall(call))
        yield counts
        for client, handler, stub in monitored:
            assert client._get_connection() is handler and handler._stub is stub, (
                "SDK replaced the monitored connection or stub; RPC attempt counts are incomplete"
            )
    finally:
        for stub, name, call in reversed(originals):
            setattr(stub, name, call)


# External Parquet collections


def prepare_running_request_external_collection(request, app, minio_env, kind):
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


# Specialized schemas, StructArray fields, and indexes


def _insert_schema_batch(app, collection, rows):
    result = app.insert(collection, rows, timeout=60)
    assert result["insert_count"] == len(rows), (
        f"{collection} batch starting at ID {rows[0]['id']}: expected {len(rows)}, insert_count={result['insert_count']}"
    )


def prepare_running_request_schema_collection(request, app, variant):
    collection = f"running_requests_schema_{uuid4().hex}"
    schema = app.create_schema(auto_id=False, enable_dynamic_field=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    schema.add_field("vector", DataType.FLOAT_VECTOR, dim=128)
    if variant == "nullable":
        schema.add_field("extra", DataType.INT64, nullable=True)
    request.addfinalizer(lambda: app.drop_collection(collection, timeout=60))
    app.create_collection(collection, schema=schema, consistency_level="Strong", timeout=60)
    vectors = np.random.default_rng(1315).random((32_000, 128), dtype=np.float32)
    for start in range(0, len(vectors), 1000):
        rows = [{"id": i, "vector": vectors[i].tolist()} for i in range(start, start + 1000)]
        if variant == "nullable":
            for row in rows:
                row["extra"] = None if row["id"] % 2 == 0 else row["id"]
        _insert_schema_batch(app, collection, rows)
    app.flush(collection, timeout=120)
    return collection, vectors


def load_running_request_schema_collection(app, collection, variant):
    if variant == "mmap":
        app.alter_collection_properties(collection, {"mmap.enabled": True}, timeout=30)
        properties = app.describe_collection(collection, timeout=30)["properties"]
        assert str(properties.get("mmap.enabled")).lower() == "true", properties
    indexes = app.prepare_index_params()
    indexes.add_index("vector", index_type="FLAT", metric_type="L2")
    app.create_index(collection, indexes, timeout=120)
    app.load_collection(collection, timeout=120)


STRUCT_ROWS = 20_000
STRUCT_DIM = 32


def prepare_running_request_struct_collection(request, app):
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
        rows = [
            {"id": i, "chunks": [{"value": i % 2, "embedding": vector.tolist()} for vector in embeddings[i]]}
            for i in range(start, start + 1000)
        ]
        if start == 0:
            # The REST control reads IDs 0 through 2. Make MATCH_ANY depend on opposite chunks for IDs 0 and 2.
            rows[0]["chunks"][1]["value"] = 1
            rows[2]["chunks"][0]["value"] = 1
        _insert_schema_batch(app, collection, rows)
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
        expected_values = {0: [0, 1], 2: [1, 0]}.get(pk, [0, 0])
        assert [int64_value(item["value"]) for item in chunks] == expected_values, pk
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
    nq = 4096 if path == "bm25" else 5120
    row_count = INDEXED_BM25_ROWS if path == "bm25" else INDEXED_ROWS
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
    for first in range(0, row_count, 5000):
        data = samples(min(5000, row_count - first))
        rows = [{"id": first + i, input_field: value} for i, value in enumerate(data)]
        _insert_schema_batch(target, collection, rows)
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
    # Replicas share a segment ID. The indexed segments must cover the full insert-only workload.
    rows_by_segment = {segment.segment_id: segment.num_rows for segment in segments}
    assert len(rows_by_segment) == len(segments), (path, segments)
    assert sum(rows_by_segment.values()) == row_count, (path, row_count, rows_by_segment)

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
