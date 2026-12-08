"""Fixtures and checks for running-request E2E tests."""

import json
import subprocess
from base64 import b64encode
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from io import BytesIO
from os import environ
from threading import Barrier, Lock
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
from pymilvus import DataType, Function, FunctionType, MilvusClient, MilvusException
from pymilvus.client.embedding_list import EmbeddingList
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


def search_for_management(client, collection, vectors, expr, *, client_request_id=None):
    options = {} if client_request_id is None else {"client_request_id": client_request_id}
    return client.search(
        collection,
        vectors,
        anns_field="vector",
        filter=expr,
        limit=TOPK,
        search_params={"metric_type": "L2"},
        timeout=90,
        **options,
    )


def assert_running_request_owner_answer(result, owning_proxy_id):
    owner_answers = [node for node in result.node_results if node.node_id == owning_proxy_id]
    assert len(owner_answers) == 1, f"Expected one List outcome for owning Proxy {owning_proxy_id}: {result}"
    (owner_answer,) = owner_answers
    assert owner_answer.answered and not owner_answer.unimplemented, owner_answer


def management_records(operator, *, owning_proxy_id=None, **filters):
    result = operator.list_running_requests(timeout=10, **filters)
    assert result.complete and result.node_results, result
    if owning_proxy_id is not None:
        assert_running_request_owner_answer(result, owning_proxy_id)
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
        assert nodes and all(node["Err"] is None and not node["Unimplemented"] for node in nodes)
        return dict(
            code=0,
            rows=rows,
            nodes={node["NodeID"] for node in nodes},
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
    response = requests.post(
        f"{uri.rstrip('/')}/v2/vectordb/requests/running/{action}",
        json=payload,
        headers=headers,
        timeout=10,
        allow_redirects=False,
    )
    assert not 300 <= response.status_code < 400, (action, response.status_code)
    if response.status_code == 401:
        return {"code": 401}
    response.raise_for_status()
    reply = response.json()
    if reply["code"]:
        return {"code": reply["code"], "message": reply.get("message", "")}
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
        and node["code"] == 0
        and node["message"] == ""
        and not node["unimplemented"]
        for node in nodes
    )
    assert len({node["nodeId"] for node in nodes}) == len(nodes)
    return dict(
        code=0,
        rows=rows,
        nodes={node["nodeId"] for node in nodes},
        not_found=data.get("notFound") or [],
        undetermined=data.get("undetermined") or [],
    )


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
    request.addfinalizer(lambda: app.drop_collection(collection, timeout=60))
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
            request_id, owner = row.request_id, row.proxy_id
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
                    request_id, owner = rows[0]["requestId"], rows[0]["proxyId"]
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
            row = wait_for_requests(operator, collection, {expr: call}, kind)[expr]
            request_id, owner = row.request_id, row.proxy_id
            canceled = operator.cancel_requests([request_id], reason=reason, timeout=10)
            assert [row.request_id for row in canceled.canceled] == [request_id], canceled
            assert canceled.not_found == canceled.undetermined == [], canceled

        with pytest.raises(MilvusException) as error:
            call.result(timeout=90)
        assert error.value.code == 3002 and reason in error.value.message

    remaining = management_records(operator, owning_proxy_id=owner, collection_name=collection)
    assert not remaining, remaining
    actual = invoke(operator, 1, control_filter)
    if kind == "Search":
        assert check_search_result(actual) == expected_virtual_id
    else:
        check_query_result(actual)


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
                assert all(pk >= 0 for pk in actual_ids)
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
        assert all(
            item.request_id != row.request_id for item in management_records(operator, collection_name=collection)
        )
        following = reference.next()
        following_ids = page_ids(following)
        assert set(first_ids).isdisjoint(following_ids)
        if kind == "Search":
            assert_page(following, following_ids, baseline_next)
        else:
            assert_query_page(following, following_ids, batch_size)


# Specialized schemas, StructArray fields, and indexes


@pytest.fixture
def running_request_schema_collection(request, management_clients, variant):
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
        pk = hit["id"]
        assert (type(pk) is int and pk == expected_id) or (type(pk) is str and pk == str(expected_id)), hit
        assert hit["distance"] == pytest.approx(expected_distance, abs=distance_tolerance), hit
        if variant == "nullable":
            assert entity["extra"] is None
        if variant == "add-field":
            value = entity["extra"]
            assert (type(value) is int and value == 7) or (type(value) is str and value == "7"), hit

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


STRUCT_ROWS = 20_000
STRUCT_DIM = 32


@pytest.fixture
def running_request_struct_collection(request, management_clients):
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


def assert_struct_query_rows(rows, expected_ids, embeddings):
    rows = sorted(rows, key=lambda row: int(row["id"]))
    assert [int(row["id"]) for row in rows] == expected_ids
    for pk, row in zip(expected_ids, rows):
        chunks = row["chunks"]
        assert len(chunks) == 2 and all(int(item["value"]) == 0 for item in chunks), pk
        actual = np.asarray([item["embedding"] for item in chunks])
        assert actual.shape == embeddings[pk].shape and actual.dtype.kind in "fi", pk
        np.testing.assert_array_equal(actual.astype(np.float32), embeddings[pk], err_msg=f"StructArray ID {pk}")


def check_cancel_struct_array_dql(
    running_requests_endpoint, kind, management_clients, running_request_struct_collection, transport, host, port, token
):
    app, operator = management_clients
    collection, embeddings = running_request_struct_collection
    expr = "MATCH_ANY(chunks, $[value] == 0)"
    reason = f"struct-cancel-{uuid4().hex}"
    query = EmbeddingList()
    query.add(np.random.default_rng(14).random(STRUCT_DIM).tolist())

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
        return app.query(collection, filter=expr, output_fields=["id", "chunks"], limit=STRUCT_ROWS // 2, timeout=90)

    baseline = invoke(1)
    if kind == "Search":
        assert len(baseline[0]) == 10 and all(hit["id"] % 2 == 0 for hit in baseline[0])
    else:
        assert_struct_query_rows(baseline, list(range(0, STRUCT_ROWS, 2)), embeddings)

    with ThreadPoolExecutor(max_workers=1) as pool:
        call = pool.submit(invoke, 2048)
        row = wait_for_requests(operator, collection, {expr: call}, kind)[expr]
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
        assert_struct_query_rows(actual, list(range(0, STRUCT_ROWS, 2)), embeddings)


def check_rest_cancel_struct_array_dql(
    running_requests_endpoint, kind, running_request_struct_collection, host, port, token
):
    collection, embeddings = running_request_struct_collection
    uri = f"{running_requests_endpoint}"
    expr = "MATCH_ANY(chunks, $[value] == 0)"
    reason = f"rest-struct-cancel-{uuid4().hex}"
    vector = np.random.default_rng(14).random(STRUCT_DIM).tolist()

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
            payload.update(outputFields=["id", "chunks"], limit=1 if control else STRUCT_ROWS // 2)
            if control:
                payload["filter"] = f"id == 0 and {expr}"
        response = requests.post(
            f"{uri}/v2/vectordb/entities/{kind.lower()}",
            headers={"Authorization": f"Bearer {token}"} if token else {},
            json=payload,
            timeout=90,
            allow_redirects=False,
        )
        assert response.status_code == 200, (kind, response.status_code)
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
            assert_struct_query_rows(body["data"], [0], embeddings)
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
