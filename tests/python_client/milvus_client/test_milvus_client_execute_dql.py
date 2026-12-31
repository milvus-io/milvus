"""Public ExecuteDQL contracts for ordinary Search requests."""

import asyncio
import inspect
import math
import re
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from uuid import uuid4

import grpc
import ml_dtypes
import numpy as np
import pymilvus
import pytest
import pytest_asyncio
from base.client_v2_base import TestMilvusClientV2Base
from common import common_func as cf
from common.common_type import CaseLabel
from pymilvus import AnnSearchRequest, AsyncMilvusClient, DataType, MilvusClient
from pymilvus.exceptions import MilvusException, ParamError
from pymilvus.grpc_gen import common_pb2, milvus_pb2, milvus_pb2_grpc, schema_pb2
from utils.util_log import test_log as log

pytestmark = pytest.mark.xdist_group("ExecuteDQL")


def resource_name(prefix):
    # pytest-random-order can seed the global random generator identically on every worker.
    return f"{prefix}_{uuid4().hex[:16]}"


def search(name, **options):
    params = {"anns_field": "v", "data": [[0.2, 0.0]], "limit": 2}
    params.update(options)
    return pymilvus.SearchRequest(name, **params)


def ids(item):
    return [[hit["id"] for hit in group] for group in item.unwrap()]


def assert_same_hits(actual, expected):
    """Iterate both groups so PyMilvus decodes lazy vector and JSON fields before comparison."""
    assert list(actual) == list(expected)


def assert_failed(item, code, *keywords):
    assert not item.ok and item.result is None
    assert isinstance(item.error, MilvusException)
    assert item.error.code == code, item.error
    for keyword in keywords:
        assert keyword.casefold() in item.error.message.casefold(), item.error
    with pytest.raises(MilvusException) as exc:
        item.unwrap()
    assert exc.value is item.error


def assert_vector_size_mismatch(item, expected_bytes, actual_bytes):
    assert_failed(item, 2000, "vector dimension mismatch")
    match = re.search(r"expected vector size\(byte\) (\d+), actual (\d+)\b", item.error.message, re.IGNORECASE)
    assert match, item.error
    assert tuple(map(int, match.groups())) == (expected_bytes, actual_bytes), item.error


@pytest.mark.tags(CaseLabel.L1)
def test_invalid_search_descriptors():
    """S02/N11. Reject invalid descriptors without connecting to the server.
    1. Construct an abstract request and invalid SearchRequest variants.
    2. Require the specific constructor error for each invalid field.
    """
    docs = "invalid_descriptor"
    with pytest.raises(TypeError, match="abstract"):
        pymilvus.DQLRequest(collection_name=docs)
    with pytest.raises(ParamError, match="ids"):
        pymilvus.SearchRequest(docs, anns_field="v", ids=[])
    with pytest.raises(ParamError, match="limit"):
        search(docs, limit=-1)
    for timeout in (None, 0, 1):
        with pytest.raises(TypeError, match="timeout"):
            search(docs, timeout=timeout)


@contextmanager
def loopback_server(service):
    with ThreadPoolExecutor(max_workers=2) as pool:
        server = grpc.server(pool)
        milvus_pb2_grpc.add_MilvusServiceServicer_to_server(service, server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        try:
            yield f"http://127.0.0.1:{port}"
        finally:
            server.stop(None).wait()


@pytest_asyncio.fixture
async def recording_client(client_kind):
    """Expose schema lookups and actual batch dispatch during client-side preparation."""
    calls, lookups = [], []

    class Service(milvus_pb2_grpc.MilvusServiceServicer):
        def Connect(self, request, context):
            return milvus_pb2.ConnectResponse(identifier=1)

        def DescribeCollection(self, request, context):
            lookups.append(request.collection_name)
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "unexpected schema lookup")

        def ExecuteDQL(self, request, context):
            calls.append(request)
            data = schema_pb2.SearchResultData(
                num_queries=1,
                top_k=2,
                topks=[2],
                scores=[0.04, 0.64],
                ids=schema_pb2.IDs(int_id=schema_pb2.LongArray(data=[1000, 1001])),
            )
            item = milvus_pb2.DQLResult(search=milvus_pb2.SearchResults(results=data))
            return milvus_pb2.ExecuteDQLResponse(results=[item] * len(request.requests))

    client_type = MilvusClient if client_kind == "sync" else AsyncMilvusClient
    with loopback_server(Service()) as uri:
        client = client_type(uri=uri, dedicated=True)
        try:
            yield client, calls, lookups
        finally:
            await resolve(client.close())


def assert_single_vector_request(entry, name, vector_type, vector):
    req = entry.search
    assert req.collection_name == name
    assert req.nq == 1
    params = {param.key: param.value for param in req.search_params}
    assert params["anns_field"] == "v"
    assert params["topk"] == "2"
    (placeholder,) = common_pb2.PlaceholderGroup.FromString(req.placeholder_group).placeholders
    assert placeholder.type == vector_type
    assert list(placeholder.values) == [vector]


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.asyncio
async def test_unsupported_request_types(recording_client):
    """S02/N04/N07. Reject invalid batches before dispatch.
    1. Reject invalid items and options before schema lookup or batch dispatch.
    2. Reuse the valid request twice and check both encoded vectors, fields and limits.
    """
    api, calls, lookups = recording_client
    docs = "docs"
    valid = search(docs)
    ann = AnnSearchRequest(data=[[0.2, 0.0]], anns_field="v", param={}, limit=1)
    missing_input = pymilvus.SearchRequest(docs, anns_field="v")
    # These bytes require a schema lookup unless validation catches the next item first.
    cold = search(resource_name("execute_dql_cold"), data=[np.array([0.2, 0], dtype=np.float16).tobytes()])
    for bad, reason in (
        ([], "reqs.*empty"),
        ("text", "reqs.*str"),
        ((i for i in [valid]), "reqs.*generator"),
        ([valid, {}], r"reqs\[1\].*dict"),
        ([valid, ann], r"reqs\[1\].*AnnSearchRequest"),
        ([valid, missing_input, valid], "ids.*data"),
        ([cold, missing_input], "ids.*data"),
    ):
        with pytest.raises(ParamError, match=reason):
            await execute(api, bad)
        assert not calls and not lookups, reason
    with pytest.raises(TypeError, match="positional"):
        await execute(api, [valid], 2)
    assert not calls and not lookups
    with pytest.raises(ParamError, match="db_name"):
        await execute(api, [valid], db_name="default")
    assert not calls and not lookups
    assert [ids(item) for item in await execute(api, [valid, valid])] == [[[1000, 1001]]] * 2
    (batch,) = calls
    assert not lookups
    assert valid.data == [[0.2, 0.0]]
    assert len(batch.requests) == 2
    expected = np.array([0.2, 0.0], dtype=np.float32).tobytes()
    for entry in batch.requests:
        assert_single_vector_request(entry, docs, common_pb2.PlaceholderType.FloatVector, expected)


@pytest.mark.tags(CaseLabel.L2)
@pytest.mark.asyncio
async def test_explicit_schema_encoding(recording_client):
    """S03. Encode raw FP16 bytes without fetching a collection schema.
    1. Send a single request with a fresh name and an explicit FP16 schema.
    2. Check that only ExecuteDQL ran and that its placeholder retained the type and bytes.
    """
    api, calls, lookups = recording_client
    name = resource_name("execute_dql_alias")
    vector = np.array([0.2, 0], dtype=np.float16).tobytes()
    schema = {"fields": [{"name": "v", "type": DataType.FLOAT16_VECTOR, "params": {"dim": 2}}]}
    (item,) = await execute(api, [search(name, data=[vector], schema=schema)])
    assert ids(item) == [[1000, 1001]]
    assert not lookups
    (batch,) = calls
    (entry,) = batch.requests
    assert_single_vector_request(entry, name, common_pb2.PlaceholderType.Float16Vector, vector)


@pytest.mark.tags(CaseLabel.L2)
@pytest.mark.asyncio
async def test_execute_dql_item_metadata(client_kind):
    """S07. Preserve the source and position of per-search metadata.
    1. Return distinct costs and timestamps around a failed item over local gRPC.
    2. Check nested Search status precedence and the fallback to the item status.
    """

    class Service(milvus_pb2_grpc.MilvusServiceServicer):
        def Connect(self, request, context):
            return milvus_pb2.ConnectResponse(identifier=1)

        def ExecuteDQL(self, request, context):
            # Live searches can have identical (or absent) metadata.
            def success(pk, ts, item_cost, search_cost=None):
                data = schema_pb2.SearchResultData(
                    num_queries=1,
                    top_k=1,
                    topks=[1],
                    scores=[0.0],
                    ids=schema_pb2.IDs(int_id=schema_pb2.LongArray(data=[pk])),
                )
                result = milvus_pb2.SearchResults(results=data, session_ts=ts)
                if search_cost is not None:
                    result.status.extra_info["report_value"] = str(search_cost)
                return milvus_pb2.DQLResult(
                    status=common_pb2.Status(extra_info={"report_value": str(item_cost)}), search=result
                )

            failure = milvus_pb2.DQLResult(status=common_pb2.Status(code=100, reason="missing"))
            return milvus_pb2.ExecuteDQLResponse(results=[success(7, 101, 99, 3), failure, success(8, 202, 5)])

    with loopback_server(Service()) as uri:
        client_type = MilvusClient if client_kind == "sync" else AsyncMilvusClient
        client = client_type(uri=uri, dedicated=True)
        try:
            first, bad, last = await execute(client, [search(name, limit=1) for name in ("a", "missing", "b")])
            assert_failed(bad, 100, "missing")
            for item, pk, cost, ts in ((first, 7, 3, 101), (last, 8, 5, 202)):
                assert ids(item) == [[pk]]
                assert item.result.extra["cost"] == cost
                assert item.result.get_session_ts() == ts
        finally:
            await resolve(client.close())


@pytest.mark.tags(CaseLabel.L2)
@pytest.mark.asyncio
async def test_execute_dql_wire_options(client_kind):
    """F09/S06. Check consistency, session timestamps and batch options on the wire.
    1. Record distinct mutation timestamps for the same collection in two databases.
    2. Inspect the outgoing searches and distinguish absent, zero and rounded timeout budgets.
    """
    calls = []

    class Service(milvus_pb2_grpc.MilvusServiceServicer):
        def Connect(self, request, context):
            return milvus_pb2.ConnectResponse(identifier=1)

        def Delete(self, request, context):
            db = dict(context.invocation_metadata())["dbname"]
            return milvus_pb2.MutationResult(timestamp={"default": 101, "archive": 202}[db], delete_cnt=1)

        def ExecuteDQL(self, request, context):
            calls.append(request)
            data = schema_pb2.SearchResultData(num_queries=1, topks=[0])
            item = milvus_pb2.DQLResult(search=milvus_pb2.SearchResults(results=data))
            return milvus_pb2.ExecuteDQLResponse(results=[item] * len(request.requests))

    client_type = MilvusClient if client_kind == "sync" else AsyncMilvusClient
    with loopback_server(Service()) as uri:
        client = client_type(uri=uri, db_name="default", dedicated=True)
        try:
            await resolve(client.delete("docs", filter="id == 1"))
            other = client_type(uri=uri, db_name="archive", dedicated=True)
            try:
                await resolve(other.delete("docs", filter="id == 2"))
            finally:
                await resolve(other.close())

            # Live results may all be up to date even if every item falls back to Strong.
            cases = [
                ("archive", "Session", 202),
                ("default", "Strong", 0),
                ("archive", "Bounded", 2),
                ("default", "Eventually", 1),
                ("default", "Session", 101),
            ]
            queries = [search("docs", db_name=db, consistency_level=level) for db, level, _ in cases]
            for concurrency, timeout, ms in [(0, None, None), (1, 0, 0), (2**32 - 1, 0.0001, 1), (3, 1.25, 1250)]:
                await execute(client, queries, max_concurrency=concurrency, timeout=timeout)
                (batch,) = calls
                calls.clear()
                assert batch.max_concurrency == concurrency
                assert batch.HasField("timeout_ms") == (ms is not None)
                if ms is not None:
                    assert batch.timeout_ms == ms
                for item, (db, level, ts) in zip(batch.requests, cases, strict=True):
                    req = item.search
                    assert req.db_name == db
                    assert not req.use_default_consistency
                    assert req.consistency_level == common_pb2.ConsistencyLevel.Value(level)
                    assert req.guarantee_timestamp == ts, (db, level, req)
        finally:
            await resolve(client.close())


@pytest.mark.tags(CaseLabel.L2)
@pytest.mark.asyncio
async def test_cancel_inflight_execute_dql():
    """S09. Propagate cancellation of a dispatched RPC without canceling its sibling.
    1. Hold both calls at a local gRPC service until the 64-item call is canceled.
    2. Require server-side cancellation before releasing the sibling's successful response.
    """
    # A real collection can finish before the client cancels. Keep this transport check
    # separate from the live test for early cancellation, Search and client reuse.
    batch_started = asyncio.Event()
    sibling_started = asyncio.Event()
    batch_canceled = asyncio.Event()

    class Service(milvus_pb2_grpc.MilvusServiceServicer):
        async def Connect(self, request, context):
            return milvus_pb2.ConnectResponse(identifier=1)

        async def ExecuteDQL(self, request, context):
            if len(request.requests) == 64:
                batch_started.set()
                try:
                    await asyncio.Future()
                except asyncio.CancelledError:
                    batch_canceled.set()
                    raise
            sibling_started.set()
            await batch_canceled.wait()
            result = schema_pb2.SearchResultData(
                num_queries=1,
                top_k=1,
                topks=[1],
                scores=[0.0],
                ids=schema_pb2.IDs(int_id=schema_pb2.LongArray(data=[1007])),
            )
            item = milvus_pb2.DQLResult(search=milvus_pb2.SearchResults(results=result))
            return milvus_pb2.ExecuteDQLResponse(results=[item])

    server = grpc.aio.server()
    milvus_pb2_grpc.add_MilvusServiceServicer_to_server(Service(), server)
    port = server.add_insecure_port("127.0.0.1:0")
    await server.start()
    try:
        async with AsyncMilvusClient(uri=f"http://127.0.0.1:{port}", dedicated=True) as client:
            query = search("docs", limit=1)
            batch = asyncio.create_task(client.execute_dql([query] * 64))
            sibling = asyncio.create_task(client.execute_dql([query]))
            try:
                await asyncio.wait_for(asyncio.gather(batch_started.wait(), sibling_started.wait()), timeout=10)
                assert not batch_canceled.is_set()
                assert not batch.done() and not sibling.done()
                batch.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await asyncio.wait_for(batch, timeout=10)
                try:
                    await asyncio.wait_for(batch_canceled.wait(), timeout=10)
                except TimeoutError:
                    pytest.fail("The client task was canceled but the server still holds the 64-item RPC")
                (item,) = await asyncio.wait_for(sibling, timeout=10)
                assert ids(item) == [[1007]]
            finally:
                for task in (batch, sibling):
                    if not task.done():
                        task.cancel()
                await asyncio.gather(batch, sibling, return_exceptions=True)
    finally:
        await server.stop(None)


def connection_params():
    params = cf.param_info
    uri = params.param_uri or f"http://{params.param_host}:{params.param_port}"
    token = params.param_token
    if not token and params.param_user and params.param_password:
        token = f"{params.param_user}:{params.param_password}"
    return uri, token or ""


def connect(client_type=MilvusClient, db="default"):
    uri, token = connection_params()
    # The event loop for an async test closes after its fixture. Release its channel there.
    return client_type(uri=uri, token=token, db_name=db, dedicated=client_type is AsyncMilvusClient)


@pytest.fixture(scope="module")
def clients(request):
    """Use the same collection name in two databases to expose misrouting."""
    main = connect()
    request.addfinalizer(main.close)
    db = resource_name("execute_dql_db")
    main.create_database(db)
    request.addfinalizer(lambda: main.drop_database(db))
    other = connect(db=db)
    request.addfinalizer(other.close)
    return main, other, db


def create_test_collection(request, client, name, schema, **options):
    # With index_params the SDK can fail during indexing or loading after the collection exists.
    def drop_if_created():
        if client.has_collection(name):
            client.drop_collection(name)

    request.addfinalizer(drop_if_created)
    client.create_collection(name, schema=schema, consistency_level="Strong", **options)


def create_target(request, client, name, start, *, sealed=True, vector_type=DataType.FLOAT_VECTOR):
    schema = client.create_schema(auto_id=False, enable_dynamic_field=True)
    schema.add_field("id", DataType.INT64, is_primary=True)
    schema.add_field("v", vector_type, dim=2)
    schema.add_field("tag", DataType.INT64)
    schema.add_field("title", DataType.VARCHAR, max_length=32, nullable=True)
    schema.add_field("meta", DataType.JSON)
    schema.add_field("labels", DataType.ARRAY, element_type=DataType.INT64, max_capacity=4)
    index = client.prepare_index_params()
    index.add_index("v", index_type="FLAT", metric_type="L2")
    create_test_collection(request, client, name, schema, index_params=index)
    rows = [
        dict(
            id=start + i,
            v=[float(i), 0.0],
            tag=i % 2,
            title=f"title{i}" if i % 2 else None,
            meta={"row": i},
            labels=[i, i + 1],
            source=start,
            cohort=i % 3,
        )
        for i in range(256)
    ]
    if vector_type != DataType.FLOAT_VECTOR:
        dtype = np.float16 if vector_type == DataType.FLOAT16_VECTOR else ml_dtypes.bfloat16
        for row in rows:
            row["v"] = np.array(row["v"], dtype=dtype)
    assert client.insert(name, rows)["insert_count"] == len(rows)
    if sealed:
        client.flush(name)
    client.load_collection(name)


def sealed_segments(client, name):
    """Count each loaded sealed segment once across replicas."""
    return {s.segment_id: s.num_rows for s in client.list_loaded_segments(name) if s.state_name == "Sealed"}


def wait_for_sealed(client, name, expected):
    """Wait for handoff of freshly flushed rows."""
    deadline = time.monotonic() + 60
    while True:
        loaded = sealed_segments(client, name)
        count = sum(loaded.values())
        if count == expected:
            log.info(f"ExecuteDQL {name} sealed segments {loaded}")
            return
        if time.monotonic() >= deadline or count > expected:
            pytest.fail(f"{name}: expected {expected} sealed rows, loaded {loaded}")
        time.sleep(0.5)


def cache_by_segment_state(create, clients, base_rows):
    """Reuse read-only collections across randomized test order, checking for external flushes."""
    names = {}

    def get(state):
        name = names.get(state)
        if name is not None and state != "sealed":
            # Another suite can flush all databases. If any growing rows became
            # sealed, retire the entire same-name pair before reusing this state.
            expected = 0 if state == "growing" else base_rows
            if any(sum(sealed_segments(client, name).values()) > expected for client in clients):
                for client in clients:
                    client.drop_collection(name)
                del names[state]
        if state not in names:
            names[state] = create(state)
        return names[state]

    return get


@pytest.fixture(scope="module")
def read_only_targets(request, clients):
    main, other, _ = clients

    def create(state):
        name = resource_name("execute_dql_" + state)
        for client, start in [(main, 1000), (other, 2000)]:
            create_target(request, client, name, start, sealed=state != "growing")
            if state == "mixed":
                # Match both filtered searches so each combines a sealed hit with this growing row.
                sentinel_row = dict(
                    id=start + 300,
                    v=[300.0, 0.0],
                    tag=0,
                    title="growing",
                    meta={"row": 2},
                    labels=[3, 4],
                    source=start,
                    cohort=0,
                )
                client.insert(name, [sentinel_row])
            wait_for_sealed(client, name, 0 if state == "growing" else 256)
            if state != "sealed":
                sentinel = start if state == "growing" else start + 300
                assert client.query(name, filter=f"id == {sentinel}", output_fields=["id"]) == [{"id": sentinel}]
                assert not client.query(name, filter=f"id == {sentinel}", ignore_growing=True)
        return name

    return cache_by_segment_state(create, (main, other), base_rows=256)


@pytest.fixture(params=["growing", "sealed", "mixed"])
def targets(request, clients, read_only_targets):
    # Check the cached state for every case, even for consecutive identical parameters.
    state = request.param
    return read_only_targets(state), clients[2], state


@pytest.fixture(scope="module")
def docs(read_only_targets):
    return read_only_targets("sealed")


@pytest.fixture(params=["sync", "async"])
def client_kind(request):
    return request.param


@pytest_asyncio.fixture
async def api(client_kind, clients):
    if client_kind == "sync":
        yield clients[0]
    else:
        client = connect(AsyncMilvusClient)
        try:
            yield client
        finally:
            await client.close()


async def resolve(result):
    """Share assertions across the sync and async client APIs."""
    return await result if inspect.isawaitable(result) else result


async def execute(client, *args, **kwargs):
    return await resolve(client.execute_dql(*args, **kwargs))


async def check_interleaved_search(api, docs):
    # Neither an iterator page nor the ORM future can satisfy this request.
    (item,) = await execute(api, [search(docs, data=[[7.2, 0.0]])])
    assert ids(item) == [[1007, 1008]]
    assert [hit["distance"] for hit in item.result[0]] == pytest.approx([0.04, 0.64], abs=1e-6)


def segment_matrix(core_level):
    # Keep only the sealed sync case in the short CI run. Reuse module-scoped targets at all levels.
    return pytest.mark.parametrize(
        "targets,client_kind",
        [
            pytest.param(
                state, kind, marks=pytest.mark.tags(core_level if (state, kind) == ("sealed", "sync") else CaseLabel.L2)
            )
            for state in ("growing", "sealed", "mixed")
            for kind in ("sync", "async")
        ],
        indirect=["targets"],
    )


@pytest.mark.asyncio
class TestExecuteDQLSealedAndGrowing(TestMilvusClientV2Base):
    """When to add tests here: read-only contracts shared by both databases in targets."""

    skip_global_role_cleanup = True

    @pytest.mark.tags(CaseLabel.L0)
    async def test_ordered_mixed_searches(self, api, targets):
        """A01/B01/S01. Preserve input order across databases.
        1. Mix two query vectors, a DB override, an empty filter result and a repeated request.
        2. Check each ID group, L2 scores, source and the extra growing row in mixed mode.
        """
        name, db, state = targets
        query_x = (0.2, 7.3)
        vectors = [[x, 0.0] for x in query_x]
        first = search(name, data=vectors, output_fields=["source", "v"])
        batch = [
            first,
            search(name, db_name=db, limit=1, output_fields=["source"]),
            search(name, filter="id < 0"),
            first,
        ]
        if state == "mixed":
            batch.append(search(name, filter="id == 1300", limit=1))
        results = await execute(api, batch, max_concurrency=4)
        assert vectors == [[x, 0.0] for x in query_x]
        assert len(results) == len(batch)
        assert all(isinstance(req, pymilvus.DQLRequest) for req in batch)
        assert all(isinstance(item, pymilvus.DQLResult) and item.ok for item in results)
        for item in (results[0], results[3]):
            assert ids(item) == [[1000, 1001], [1007, 1008]]
            for hits, x in zip(item.result, query_x, strict=True):
                # The wire query is float32 and row 1000+i stores [i, 0].
                q = float(np.float32(x))
                distances = [(hit["id"] - 1000 - q) ** 2 for hit in hits]
                assert [hit["distance"] for hit in hits] == pytest.approx(distances)
                assert [dict(hit["entity"]) for hit in hits] == [
                    {"source": 1000, "v": [float(hit["id"] - 1000), 0.0]} for hit in hits
                ]
        assert ids(results[1]) == [[2000]]
        other = results[1].result[0][0]
        assert other["distance"] == pytest.approx(0.04)
        assert dict(other["entity"]) == {"source": 2000}
        assert ids(results[2]) == [[]]
        if state == "mixed":
            assert ids(results[4]) == [[1300]]

    @pytest.mark.parametrize(
        "targets",
        [
            pytest.param("growing", marks=pytest.mark.tags(CaseLabel.L2)),
            pytest.param("sealed", marks=pytest.mark.tags(CaseLabel.L0)),
            pytest.param("mixed", marks=pytest.mark.tags(CaseLabel.L2)),
        ],
        indirect=True,
    )
    async def test_independent_parameters(self, api, targets):
        """F01. Keep search parameters local to each item.
        1. Use opposite parity filters with distinct offsets, limits, rounding and projections.
        2. Check tag-only hits for 1000 and, in mixed mode, 1300. Expect titles only for 1003 and 1005.
        """
        name, _, state = targets
        even_vectors = [[0.8, 0.0]]
        if state == "mixed":
            even_vectors.append([300.0, 0.0])
        queries = [
            search(
                name,
                data=[[0.23, 0.0]] if i else even_vectors,
                filter="tag == {parity}",
                filter_params={"parity": i},
                output_fields=[field],
                offset=i,
                limit=i + 1,
                round_decimal=i + 1,
            )
            for i, field in enumerate(("tag", "title"))
        ]
        a, b = await execute(api, tuple(queries))
        assert ids(a) == ([[1000], [1300]] if state == "mixed" else [[1000]])
        assert ids(b) == [[1003, 1005]]
        # Without the even filter 0.8 would select 1001. Rounding 0.64 to zero places would give 1.
        distances = [0.6, 0.0] if state == "mixed" else [0.6]
        assert [group[0]["distance"] for group in a.result] == pytest.approx(distances)
        # Squared distances 7.6729 and 22.7529 must both round to two decimal places.
        assert [hit["distance"] for hit in b.result[0]] == pytest.approx([7.67, 22.75])
        for group in a.result:
            assert dict(group[0]["entity"]) == {"tag": 0}
        assert [dict(hit["entity"]) for hit in b.result[0]] == [{"title": "title3"}, {"title": "title5"}]

    @pytest.mark.tags(CaseLabel.L1)
    async def test_filter_and_output_isolation(self, api, targets):
        """F02/F03/N09. Isolate predicates and output fields.
        1. Put an invalid expression between JSON and array predicates.
        2. Check error 1100 and both projections. In mixed mode both filters must also return growing ID 1300.
        """
        name, _, state = targets
        reqs = [
            search(name, filter='meta["row"] == 2', output_fields=["labels", "v", "title", "source"]),
            search(name, filter="id =="),
            # The cohort predicate excludes 1002 even though its labels contain 3.
            search(name, filter="array_contains(labels, 3) and cohort == 0", partition_names=["_default"]),
        ]
        a, bad, b = await execute(api, reqs)
        growing = [1300] if state == "mixed" else []
        assert ids(a) == [[1002, *growing]]
        assert dict(a.result[0][0]["entity"]) == {"labels": [2, 3], "v": [2.0, 0.0], "title": None, "source": 1000}
        if growing:
            assert dict(a.result[0][1]["entity"]) == {
                "labels": [3, 4],
                "v": [300.0, 0.0],
                "title": "growing",
                "source": 1000,
            }
        assert_failed(bad, 1100, "expression", "id ==")
        assert ids(b) == [[1003, *growing]]
        for hit in b.result[0]:
            assert dict(hit["entity"]) == {}

    @segment_matrix(CaseLabel.L0)
    async def test_mixed_results(self, api, targets):
        """A02. Distinguish an error from an empty result in each segment state.
        1. Place a missing table between a successful search and an empty search.
        2. Check positions, including the growing hit before its sealed neighbor in mixed mode.
        """
        name, _, state = targets
        missing = name + "_missing"
        valid = search(name, data=[[300.0, 0.0]]) if state == "mixed" else search(name)
        a, b, c = await execute(api, [valid, search(missing), search(name, filter="id < 0")])
        assert ids(a) == ([[1300, 1255]] if state == "mixed" else [[1000, 1001]])
        assert_failed(b, 100, missing)
        assert ids(c) == [[]]

    @pytest.mark.tags(CaseLabel.L2)
    async def test_group_range_and_aggregation(self, api, targets, clients):
        """F05/F06. Isolate grouping, range search and nested aggregation.
        1. Mix two aggregation queries with grouped, ranged, empty and ordinary searches.
        2. Check ordered IDs and L2 scores, then compare each bucket tree with a single-query Search.
        """
        docs, _, state = targets
        # In mixed mode ID 1300 at x=300 must rank ahead of the last sealed rows at x=255,254,253.
        mixed = state == "mixed"
        query_x = (299.0 if mixed else 0.2, 7.3)
        center = [[query_x[0], 0.0]]
        radius = 2000 if mixed else 4
        agg = pymilvus.SearchAggregation(
            fields=["tag"],
            size=2,
            sub_aggregation=pymilvus.SearchAggregation(fields=["id"], size=2, top_hits=pymilvus.TopHits(size=1)),
        )
        vectors = [[x, 0.0] for x in query_x]
        queries = [
            search(
                docs, data=center, group_by_field="tag", group_size=2, strict_group_size=True, output_fields=["tag"]
            ),
            search(docs, data=vectors, search_aggregation=agg),
            search(
                docs,
                data=center,
                limit=4,
                search_params={"metric_type": "L2", "params": {"radius": radius, "range_filter": 0.5}},
            ),
            search(docs, filter="id < 0", search_aggregation=agg),
            search(docs),
        ]
        grouped, aggregated, ranged, empty, plain = await execute(api, queries)
        assert center == [[query_x[0], 0.0]]
        assert vectors == [[x, 0.0] for x in query_x]
        assert ids(grouped) == ([[1300, 1254, 1255, 1253]] if mixed else [[1000, 1002, 1001, 1003]])
        assert [hit["entity"]["tag"] for hit in grouped.result[0]] == [0, 0, 1, 1]
        assert [hit["distance"] for hit in grouped.result[0]] == pytest.approx(
            [1, 2025, 1936, 2116] if mixed else [0.04, 3.24, 0.64, 7.84]
        )

        # Aggregation returns buckets, with one empty ordinary hit group per query.
        assert ids(aggregated) == [[], []]
        buckets = aggregated.result.agg_buckets
        # Four nearest rows per query give two parity buckets, each with two distinct IDs.
        first_groups = ((1300, 1254), (1255, 1253)) if mixed else ((1000, 1002), (1001, 1003))
        expected_groups = [first_groups, ((1007, 1009), (1008, 1006))]
        for x, group, expected in zip(query_x, buckets, expected_groups, strict=True):
            native = clients[0].search(docs, data=[[x, 0.0]], anns_field="v", limit=2, search_aggregation=agg)
            (reference,) = native.agg_buckets
            for bucket, baseline, keys in zip(group, reference, expected, strict=True):
                assert bucket.key == baseline.key
                (key,) = bucket.key
                assert (key["field_name"], key["value"]) == ("tag", keys[0] % 2)
                assert bucket.count == baseline.count == 2
                for child, expected_child, pk in zip(bucket.sub_groups, baseline.sub_groups, keys, strict=True):
                    assert child.key == expected_child.key
                    assert child.count == expected_child.count == 1
                    (hit,) = child.hits
                    (expected_hit,) = expected_child.hits
                    (child_key,) = child.key
                    assert (child_key["field_name"], child_key["value"]) == ("id", pk)
                    assert hit.pk == expected_hit.pk == pk
                    distance = (pk - 1000 - float(np.float32(x))) ** 2
                    assert [hit.score, expected_hit.score] == pytest.approx([distance, distance])
        assert ids(ranged) == ([[1300, 1255]] if mixed else [[1001, 1002]])
        assert [hit["distance"] for hit in ranged.result[0]] == pytest.approx([1, 1936] if mixed else [0.64, 3.24])
        # PyMilvus exposes NQ on the hits even when there are no serialized buckets.
        assert ids(empty) == [[]]
        assert empty.result.agg_buckets == []
        with pytest.raises(ParamError, match="search_aggregation.*group_by_field"):
            await execute(api, [search(docs), search(docs, search_aggregation=agg, group_by_field="tag")])
        assert ids(plain) == [[1000, 1001]]
        assert plain.result.agg_buckets == []

    @segment_matrix(CaseLabel.L1)
    async def test_ordinary_search_and_query(self, api, targets):
        """R01. Preserve ordinary DQL after partial failure.
        1. Mix a valid search with a dimension error and repeat the search through both entry points.
        2. Check the baseline, scalar query, reverse ID order and hybrid matches.
        """
        docs, _, state = targets
        mixed = state == "mixed"
        q = dict(data=[[299.0 if mixed else 0.2, 0.0]], limit=2, anns_field="v", output_fields=["tag"])
        before = await resolve(api.search(docs, **q))
        req = search(docs, **q)
        good, bad = await execute(api, [req, search(docs, data=[[1.0]])])
        # In 3.0 the dimension check occurs in segcore, as for ordinary Search.
        assert_vector_size_mismatch(bad, 8, 4)
        # The typed and ordinary paths share the decoder. Check known rows before comparing them.
        (baseline,) = before
        assert [h["id"] for h in baseline] == ([1300, 1255] if mixed else [1000, 1001])
        assert [h["distance"] for h in baseline] == pytest.approx([1, 1936] if mixed else [0.04, 0.64])
        assert [dict(h["entity"]) for h in baseline] == [{"tag": 0}, {"tag": 1}]
        for result in (good.unwrap(), await resolve(api.search(req)), await resolve(api.search(docs, **q))):
            (group,) = result
            assert_same_hits(group, baseline)
        first = 1300 if mixed else 1001
        rows = await resolve(api.query(docs, filter=f"id == {first}", output_fields=["id", "tag"]))
        assert rows == [{"id": first, "tag": first % 2}]
        keys = [first, 1000]
        hits = await resolve(api.search(docs, ids=keys, anns_field="v", limit=1))
        assert keys == [first, 1000]
        assert [[hit["id"] for hit in group] for group in hits] == [[first], [1000]]
        # 1001 ranks second in both lists, behind 1000 and 1002 respectively.
        branches = [
            AnnSearchRequest(data=[[x, 0.0]], anns_field="v", param={"metric_type": "L2"}, limit=2) for x in (0.2, 1.8)
        ]
        fused = await resolve(api.hybrid_search(docs, branches, pymilvus.RRFRanker(k=60), limit=1))
        (group,) = fused
        (winner,) = group
        assert winner["id"] == 1001
        assert winner["distance"] == pytest.approx(2 / (60 + 2))

    @pytest.mark.tags(CaseLabel.L2)
    async def test_interleaved_iterator(self, clients, api, targets):
        """R07. Preserve search iterator position.
        1. Run ExecuteDQL between two pages of a four-hit search.
        2. Check both pages, the growing row on page two in mixed mode and an empty final page.
        """
        client = clients[0]
        docs, _, state = targets
        # search_iterator is synchronous. Interleave both public ExecuteDQL entry points.
        mixed = state == "mixed"
        vector = [[276.75 if mixed else 0.2, 0.0]]
        expected = [1255, 1254, 1300, 1253] if mixed else [1000, 1001, 1002, 1003]
        iterator = client.search_iterator(docs, data=vector, anns_field="v", batch_size=2, limit=4)
        try:
            assert [hit["id"] for hit in iterator.next()] == expected[:2]
            await check_interleaved_search(api, docs)
            assert [hit["id"] for hit in iterator.next()] == expected[2:]
            assert not iterator.next()
        finally:
            iterator.close()

    @pytest.mark.tags(CaseLabel.L2)
    async def test_orm_future_and_query_iterator(self, api, targets):
        """R07. Preserve an ORM future and query cursor across a batch.
        1. Start an async ORM search and fetch one query page before ExecuteDQL.
        2. Check the callback fires once, the future returns both hits and the cursor loses no rows.
        """
        docs, _, state = targets
        expected = [1253, 1254, 1255, 1300] if state == "mixed" else [1000, 1001, 1002, 1003]
        uri, token = connection_params()
        alias = resource_name("execute_dql_orm")
        pymilvus.connections.connect(alias=alias, uri=uri, token=token)
        try:
            collection = pymilvus.Collection(docs, using=alias)
            callbacks = []

            def record(hits):
                callbacks.append([hit.id for hit in hits[0]])

            future = collection.search(
                [[0.2, 0.0]], "v", {"metric_type": "L2"}, 2, _async=True, _callback=record, timeout=10
            )
            cursor = await resolve(
                api.query_iterator(docs, filter=f"id in {expected}", batch_size=2, output_fields=["id"])
            )
            try:
                first = await resolve(cursor.next())
                assert len(first) == 2
                await check_interleaved_search(api, docs)
                assert [hit.id for hit in future.result()[0]] == [1000, 1001]
                assert callbacks == [[1000, 1001]]
                second = await resolve(cursor.next())
                assert len(second) == 2
                assert sorted(row["id"] for row in first + second) == expected
                assert not await resolve(cursor.next())
            finally:
                await resolve(cursor.close())
        finally:
            pymilvus.connections.remove_connection(alias)


def client_matrix(sync_level):
    """Keep the sync case at its CI level and run the async variant nightly."""
    return pytest.mark.parametrize(
        "client_kind",
        [
            pytest.param("sync", marks=pytest.mark.tags(sync_level)),
            pytest.param("async", marks=pytest.mark.tags(CaseLabel.L2)),
        ],
        indirect=True,
    )


class TestExecuteDQLSealedOnly(TestMilvusClientV2Base):
    """Read-only API checks sharing a collection after sealed segment handoff."""

    skip_global_role_cleanup = True

    @pytest.fixture(scope="module")
    def empty_docs(self, clients, request):
        client = clients[0]
        name = resource_name("execute_dql_empty")
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("v", DataType.FLOAT_VECTOR, dim=2)
        index = client.prepare_index_params()
        index.add_index("v", index_type="FLAT", metric_type="L2")
        create_test_collection(request, client, name, schema, index_params=index)
        client.load_collection(name)
        return name

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.asyncio
    async def test_query_counts_and_empty_collection(self, api, docs, empty_docs):
        """Preserve query boundaries and wildcard projection around an empty collection.
        1. Send 10 and 100 distinct exact matches around two queries on an empty collection.
        2. Check each ID, zero distance, both empty groups and the projected fields on each side.
        """
        # SearchRequest retains its input lists. Keep the oracle independent of any SDK mutation.
        first_keys, last_keys = range(10), range(199, 99, -1)
        first = [[float(i), 0.0] for i in first_keys]
        last = [[float(i), 0.0] for i in last_keys]
        full, empty, limited = await execute(
            api,
            [
                search(docs, data=first, limit=1, output_fields=["*"]),
                search(empty_docs, data=first[:2]),
                search(docs, data=last, limit=1, output_fields=["tag"]),
            ],
        )
        assert ids(empty) == [[], []]
        for item, vectors, keys in [(full, first, first_keys), (limited, last, last_keys)]:
            assert vectors == [[float(i), 0.0] for i in keys]
            for group, i in zip(item.unwrap(), keys, strict=True):
                (hit,) = group
                assert hit["id"] == 1000 + i
                assert hit["distance"] == 0
                expected = {"tag": i % 2}
                if item is full:
                    expected.update(
                        id=1000 + i,
                        v=[float(i), 0.0],
                        title=f"title{i}" if i % 2 else None,
                        meta={"row": i},
                        labels=[i, i + 1],
                        source=1000,
                        cohort=i % 3,
                    )
                assert dict(hit["entity"]) == expected

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.asyncio
    async def test_all_failed_and_recovery(self, api, docs):
        """S07/S08. Preserve the client after item failures.
        1. Mix precisions around a missing target, then fail all items and retry.
        2. Check the errors and rounding, then verify IDs, L2 distances and JSON fields again after recovery.
        """

        def check_valid(item):
            (hits,) = item.unwrap()
            assert [hit["id"] for hit in hits] == [1000, 1001]
            assert [hit["distance"] for hit in hits] == pytest.approx([0.04, 0.64])
            assert [dict(hit["entity"]) for hit in hits] == [{"meta": {"row": i}} for i in (0, 1)]

        valid = search(docs, output_fields=["meta"])
        missing = search(docs + "_missing")
        rounded = search(docs, data=[[0.4, 0.0]], limit=1, round_decimal=1, output_fields=["tag"])
        first, bad, last = await execute(api, [valid, missing, rounded])
        check_valid(first)
        assert_failed(bad, 100, docs + "_missing")
        assert ids(last) == [[1000]]
        assert last.result[0][0]["distance"] == pytest.approx(0.2)
        assert dict(last.result[0][0]["entity"]) == {"tag": 0}
        absent = [docs + "_left", docs + "_right"]
        errors = await execute(api, [search(name) for name in absent])
        for item, name in zip(errors, absent, strict=True):
            assert_failed(item, 100, name)
        (recovered,) = await execute(api, [valid])
        check_valid(recovered)

    @client_matrix(CaseLabel.L0)
    @pytest.mark.asyncio
    async def test_zero_budget(self, api, docs):
        """T01. Enforce a zero execution budget.
        1. Send the same two requests with zero and positive timeouts.
        2. Expect two deadline errors followed by both complete ID groups.
        """
        requests = [search(docs), search(docs, limit=1)]
        expected = [[[1000, 1001]], [[1000]]]
        assert [ids(item) for item in await execute(api, requests)] == expected
        expired = await execute(api, requests, timeout=0, max_concurrency=1)
        assert len(expired) == 2
        for item in expired:
            assert_failed(item, 10001, "deadline")
        assert [ids(item) for item in await execute(api, requests, timeout=30)] == expected

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.asyncio
    async def test_pk_order_and_invalid_ids(self, api, docs):
        """B05/N13/N14. Preserve input order during primary-key lookup.
        1. Mix reversed, duplicate and missing keys with a vector search.
        2. Check one match per reversed ID, two specific errors and an unaffected final search.
        """

        def pk(*values):
            return pymilvus.SearchRequest(docs, ids=list(values), anns_field="v", limit=1)

        valid, duplicate, missing, tail = await execute(
            api, [pk(1007, 1001), pk(1001, 1001), pk(1001, 999999), search(docs)]
        )
        assert ids(valid) == [[1007], [1001]]
        assert_failed(duplicate, 1100, "duplicate", "ID")
        assert_failed(missing, 1100, "missing", "999999")
        assert ids(tail) == [[1000, 1001]]

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.asyncio
    async def test_batch_boundaries(self, api, docs):
        """S06/N08. Validate concurrency and execution budgets.
        1. Submit invalid numbers, both uint32 extremes and a sub-millisecond timeout.
        2. Check rejection reasons and require either the exact hit or a deadline for the tiny budget.
        """
        q = [search(docs, limit=1)]
        for bad, reason in ((-1, "4294967295"), (True, "bool"), (1.5, "float"), ("1", "str"), (2**32, "4294967295")):
            with pytest.raises(ParamError, match=f"max_concurrency.*{reason}"):
                await execute(api, q, max_concurrency=bad)
        for bad, reason in (
            (-1, "negative"),
            (True, "bool"),
            (float("nan"), "finite"),
            (float("inf"), "finite"),
            (9223372036.855, "maximum"),
        ):
            with pytest.raises(ParamError, match=f"timeout.*{reason}"):
                await execute(api, q, timeout=bad)
        for concurrency, timeout in [(0, None), (1, 1.25), (2**32 - 1, 9223372036.854)]:
            (item,) = await execute(api, q, max_concurrency=concurrency, timeout=timeout)
            assert ids(item) == [[1000]]
        (item,) = await execute(api, q, timeout=0.0001)
        if item.ok:
            assert ids(item) == [[1000]]
        else:
            assert_failed(item, 10001, "deadline")

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.asyncio
    async def test_no_global_pagination(self, api, docs):
        """N15. Keep pagination local to each search.
        1. Vary top-level union, offset and limit around two overlapping searches.
        2. Expect unchanged ordered groups of two and three hits for each variant.
        """
        queries = [search(docs), search(docs, limit=3, offset=1)]
        for options in ({}, {"union": True}, {"offset": 9}, {"limit": 1}, {"limit": 30}):
            a, b = await execute(api, queries, **options)
            assert ids(a) == [[1000, 1001]]
            assert ids(b) == [[1001, 1002, 1003]]

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.asyncio
    async def test_reordered_long_batches(self, api, docs):
        """A06. Preserve every position across worker boundaries.
        1. Permute filters in batches of up to 128 items and force an empty middle result.
        2. Compare every group with the requested key, including duplicate keys and the empty slot.
        """
        for length, concurrency in [(1, 1), (2, 1), (17, 4), (128, 2**32 - 1)]:
            # 13 is coprime to the 256 fixture keys. Only the intentional duplicate may replay.
            keys = [(i * 13) % 256 for i in range(length)]
            if length > 2:
                keys[-1] = keys[0]
            keys[length // 2] = -1
            batch = [search(docs, filter=f"id == {1000 + key}") for key in keys]
            out = await execute(api, batch, max_concurrency=concurrency)
            assert [ids(item) for item in out] == [[[]] if k == -1 else [[1000 + k]] for k in keys]

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.asyncio
    async def test_concurrent_reuse_and_cancellation(self, docs):
        """S09. Isolate early task cancellation on an established async client.
        1. Schedule a long batch, a sibling and an ordinary search together, then cancel the first task.
        2. Require both siblings and a retry to return the expected IDs with unchanged input parameters.
        """
        client = connect(AsyncMilvusClient)
        params = {"metric_type": "L2", "params": {}}
        query = search(docs, search_params=params)
        other = search(docs, data=[[7.2, 0.0]], search_params=params)
        tasks = []
        try:
            # Reuse the same descriptors concurrently, with distinct first hits for each call.
            (warm,) = await client.execute_dql([query])
            assert ids(warm) == [[1000, 1001]]
            tasks.append(asyncio.create_task(client.execute_dql([query, other] * 32, max_concurrency=1)))
            tasks.append(asyncio.create_task(client.execute_dql([other])))
            tasks.append(asyncio.create_task(client.search(docs, anns_field="v", data=[[13.2, 0.0]], limit=2)))
            cancelled, survivor, native = tasks
            await asyncio.sleep(0)
            cancelled.cancel()
            with pytest.raises(asyncio.CancelledError):
                await cancelled
            (item,) = await survivor
            assert ids(item) == [[1007, 1008]]
            (hits,) = await native
            assert [hit["id"] for hit in hits] == [1013, 1014]
            (retry,) = await client.execute_dql([query])
            assert ids(retry) == [[1000, 1001]]
            assert query.data == [[0.2, 0.0]]
            assert other.data == [[7.2, 0.0]]
            assert params == {"metric_type": "L2", "params": {}}
        finally:
            for task in tasks:
                if not task.done():
                    task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await client.close()

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.asyncio
    async def test_ranker_and_chain(self, api, clients, docs):
        """F08. Apply reranking independently.
        1. Compare a function chain, a ranker and a plain sibling with separate Search calls.
        2. Check descending ID scores, Gaussian decay of normalized L2 scores and rejection of conflicting options.
        """
        from pymilvus.function_chain import col, fn

        client = clients[0]
        chain = (
            pymilvus.FunctionChain(pymilvus.FunctionChainStage.L2_RERANK)
            .map("$score", fn.num_combine(col("$id"), col("$id"), mode="avg"))
            .sort(col("$score"), desc=True, tie_break_col=col("$id"))
        )
        ranker = pymilvus.Function(
            name="recency",
            function_type=pymilvus.FunctionType.RERANK,
            input_field_names=["tag"],
            params={"reranker": "decay", "function": "gauss", "origin": 1, "scale": 1},
        )
        options = [dict(function_chains=chain), dict(ranker=ranker), {}]
        queries = [dict(data=[[0.2, 0.0]], limit=4, anns_field="v", **params) for params in options]
        results = await execute(api, [search(docs, **q) for q in queries])
        keys = [1000, 1001, 1002, 1003]
        distances = [0.04, 0.64, 3.24, 7.84]
        # L2 normalization followed by Gaussian decay. tag = i % 2 is either at the
        # origin (factor 1) or one scale away (default decay 0.5).
        decayed = [(1 - 2 * math.atan(d) / math.pi) * (1 if i % 2 else 0.5) for i, d in enumerate(distances)]
        # The odd tag now promotes 1001 over 1000. Re-scoring alone cannot pass.
        order = [1, 0, 2, 3]
        expected = [
            (keys[::-1], keys[::-1]),
            ([keys[i] for i in order], [decayed[i] for i in order]),
            (keys, distances),
        ]
        for item, query, (expected_ids, scores) in zip(results, queries, expected, strict=True):
            (hits,) = item.unwrap()
            (native,) = client.search(docs, **query)
            assert [h["id"] for h in hits] == expected_ids
            assert [h["distance"] for h in hits] == pytest.approx(scores)
            assert_same_hits(hits, native)
        with pytest.raises(ParamError, match="function_chains.*ranker"):
            await execute(api, [search(docs), search(docs, ranker=ranker, function_chains=chain)])


class TestExecuteDQLIndependent(TestMilvusClientV2Base):
    """When to add tests here: distinct client lifetimes, writes or special schemas with clients."""

    skip_global_role_cleanup = True

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.asyncio
    async def test_session_visibility(self, api, clients, request):
        """S01/S05. Isolate database overrides on a DQL session.
        1. Alternate explicit and default databases, inject a missing target, then close the session.
        2. Check per-database IDs, rejection after close and the unchanged default on the parent client.
        """
        main, other, db = clients
        name = resource_name("execute_dql_session")
        for client, start in [(main, 1000), (other, 2000)]:
            create_target(request, client, name, start, sealed=False)

        async def check_session(parent, override, inherited_ids, override_ids):
            session = parent.session("execute-dql-test")
            inherited = search(name, consistency_level="Session")
            explicit = search(name, db_name=override, consistency_level="Session")
            try:
                results = await execute(session, (inherited, explicit, inherited))
                assert [ids(item) for item in results] == [inherited_ids, override_ids, inherited_ids]
                a, bad, b = await execute(session, [explicit, search(name + "_missing"), inherited])
                assert ids(a) == override_ids
                assert_failed(bad, 100, name + "_missing")
                assert ids(b) == inherited_ids
            finally:
                await resolve(session.close())
            with pytest.raises(MilvusException, match="session is closed"):
                await execute(session, [inherited])
            (item,) = await execute(parent, [search(name)])
            assert ids(item) == inherited_ids

        default_ids, other_ids = [[1000, 1001]], [[2000, 2001]]
        await check_session(api, db, default_ids, other_ids)
        # Only a non-default parent distinguishes inherited routing from a fallback to default.
        if api is main:
            await check_session(other, "default", other_ids, default_ids)
        else:
            async with connect(AsyncMilvusClient, db=db) as parent:
                await check_session(parent, "default", other_ids, default_ids)

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.asyncio
    async def test_bytes_schema_and_preparation(self, api, clients, request):
        """S03/S04. Resolve byte vectors against the correct database.
        1. Mix FP16 and BF16 targets with the same name, then send untyped and conflicting inputs.
        2. Check the nearest keys, distinguish item and preparation errors and retry a valid request.
        """
        main, other, db = clients
        target = resource_name("execute_dql_bytes")
        create_target(request, main, target, 1000, vector_type=DataType.FLOAT16_VECTOR)
        create_target(request, other, target, 2000, vector_type=DataType.BFLOAT16_VECTOR)
        # Inserts warm the schema under the collection name. Use a fresh alias in both databases.
        name = resource_name("execute_dql_alias")
        for client in (main, other):
            client.create_alias(target, name)
            request.addfinalizer(lambda c=client: c.drop_alias(name))
        a = np.array([7, 0], dtype=np.float16)
        b = np.array([3, 0], dtype=ml_dtypes.bfloat16)
        first = search(name, data=[a.tobytes()], limit=1)
        second = search(name, data=[b.tobytes()], db_name=db, limit=1)
        for stage, requests in [
            ("cold", [first, second, first]),
            ("warm", [second, first, second]),
            ("numpy", [search(name, data=[a], limit=1), second, first]),
            (
                "explicit",
                [search(name, data=[a.tobytes()], schema=main.describe_collection(target), limit=1), second, first],
            ),
        ]:
            result = await execute(api, requests)
            expected = [2003, 1007, 2003] if stage == "warm" else [1007, 2003, 1007]
            assert [ids(item) for item in result] == [[[pk]] for pk in expected], stage
        # With no field hint, the SDK treats raw bytes as a binary vector.
        with pytest.raises(MilvusException) as exc:
            main.search(name, data=[a.tobytes()], limit=1)
        assert exc.value.code == 1100 and "BinaryVector" in exc.value.message
        untyped = pymilvus.SearchRequest(name, data=[a.tobytes()], limit=1)
        before, bad_type, after = await execute(api, [first, untyped, second])
        assert ids(before) == [[1007]] and ids(after) == [[2003]]
        assert_failed(bad_type, exc.value.code, "Float16Vector", "BinaryVector")
        for bad, reason in (
            (search(name, ids=[1000]), "ids.*data"),
            (search(name, offset=1, search_params={"offset": 2}), "offset"),
        ):
            with pytest.raises(ParamError, match=reason):
                await execute(api, [first, bad])
        missing = name + "_missing"
        with pytest.raises(MilvusException, match=missing) as exc:
            await execute(api, [first, search(missing, data=[a.tobytes()])])
        assert exc.value.code == 100
        (item,) = await execute(api, [first])
        assert ids(item) == [[1007]]

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.asyncio
    async def test_writes_and_consistency(self, api, clients, request):
        """F09. Verify write visibility in same-named collections in two databases.
        1. Upsert, delete and insert, then read with Session before mixing consistency levels.
        2. Check row versions, squared L2 and rank on every read, allowing only weak reads to lag.
        3. Verify growing visibility before and after flush in both databases.
        """
        main, other, db = clients
        name = resource_name("execute_dql_writes")
        for client, start in [(main, 1000), (other, 2000)]:
            create_target(request, client, name, start)
            client.upsert(name, [dict(id=start, v=[720.0, 0.0], tag=0, meta={}, labels=[])])
            client.delete(name, ids=[start + 1])
            client.insert(name, [dict(id=start + 300, v=[300.0, 0.0], tag=0, meta={}, labels=[])])

        targets = [("default", 1000), (db, 2000)]
        session_reads = [search(name, db_name=target, consistency_level="Session") for target, _ in targets]
        levels = ("Session", "Strong", "Bounded", "Eventually")
        cases = [(level, target, start) for level in levels for target, start in targets]
        changes = [
            search(
                name,
                db_name=target,
                consistency_level=level,
                limit=3,
                filter=f"id in [{start}, {start + 1}, {start + 300}]",
                output_fields=["v"],
            )
            for level, target, start in cases
        ]

        def checked_versions(item, start):
            # A stale read can see the original row, the upsert or neither.
            # Neither staleness nor handoff can change a row's vector or its distance.
            allowed = {start: (0.0, 720.0), start + 1: (1.0,), start + 300: (300.0,)}
            (hits,) = item.unwrap()
            versions = []
            for hit in hits:
                pk = hit["id"]
                x, y = hit["entity"]["v"]
                assert pk in allowed and x in allowed[pk] and y == 0, hit
                assert hit["distance"] == pytest.approx((x - 0.2) ** 2), hit
                versions.append((pk, x))
            assert len({pk for pk, _ in versions}) == len(versions), versions
            scores = [hit["distance"] for hit in hits]
            assert scores == sorted(scores)
            return versions

        for sealed in (False, True):
            if sealed:
                for client in (main, other):
                    client.flush(name)
                    client.load_collection(name)
            for item, (_, start) in zip(await execute(api, session_reads), targets, strict=True):
                assert ids(item) == [[start + 2, start + 3]]
                assert [hit["distance"] for hit in item.result[0]] == pytest.approx([3.24, 7.84])
            # Weak reads can lag. Session and Strong must be correct on every attempt.
            deadline = time.monotonic() + 60
            while True:
                pending = {}
                for item, (level, target, start) in zip(await execute(api, changes), cases, strict=True):
                    actual = checked_versions(item, start)
                    expected = [(start + 300, 300.0), (start, 720.0)]
                    if level in ("Bounded", "Eventually") and actual != expected:
                        pending[level, target] = actual
                    else:
                        assert actual == expected, (level, target, sealed)
                if not pending:
                    break
                if time.monotonic() >= deadline:
                    pytest.fail(f"Stale ExecuteDQL results after flush={sealed}: {pending}")
                await asyncio.sleep(0.5)
            probe_cases = [(target, start + 300, ignore) for target, start in targets for ignore in (False, True)]
            probes = [
                search(name, db_name=target, filter="id in [1300,2300]", ignore_growing=ignore)
                for target, _, ignore in probe_cases
            ]
            # Only reads that exclude growing segments can miss a row during handoff.
            deadline = time.monotonic() + 60
            while True:
                pending = []
                results = await execute(api, probes)
                for item, (target, pk, ignore) in zip(results, probe_cases, strict=True):
                    (visible,) = ids(item)
                    if sealed and ignore and not visible:
                        pending.append(target)
                        continue
                    expected = [] if ignore and not sealed else [pk]
                    assert visible == expected, (target, ignore, sealed, visible)
                    if visible:
                        assert item.result[0][0]["distance"] == pytest.approx((300 - 0.2) ** 2)
                if not pending:
                    break
                if time.monotonic() >= deadline:
                    pytest.fail(f"Sentinels still missing from sealed segments in {pending}")
                await asyncio.sleep(0.5)


class TestExecuteDQLSharedIndexes(TestMilvusClientV2Base):
    """Read-only searches over shared sparse and multi-vector collections."""

    skip_global_role_cleanup = True

    @pytest.fixture(scope="module")
    def text_targets(self, request, clients):
        def create(state):
            return self._create_text_target(request, clients[0], state)

        return cache_by_segment_state(create, (clients[0],), base_rows=4096)

    @pytest.fixture
    def text_target(self, targets, text_targets):
        return text_targets(targets[2])

    def _create_text_target(self, request, client, state):
        name = resource_name("execute_dql_text")
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        schema.add_field("body", DataType.VARCHAR, max_length=128, enable_analyzer=True)
        schema.add_field("generated", DataType.SPARSE_FLOAT_VECTOR)
        schema.add_field("sparse", DataType.SPARSE_FLOAT_VECTOR)
        schema.add_function(
            pymilvus.Function(
                name="text_score",
                function_type=pymilvus.FunctionType.BM25,
                input_field_names=["body"],
                output_field_names=["generated"],
            )
        )
        index = client.prepare_index_params()
        index.add_index("generated", index_type="SPARSE_INVERTED_INDEX", metric_type="BM25")
        index.add_index("sparse", index_type="SPARSE_INVERTED_INDEX", metric_type="IP")
        rows = [
            dict(id=i, body="red maple leaf" if i == 9 else "blue sky", sparse={1: {4095: 8.0, 4094: 4.0}.get(i, 1.0)})
            for i in range(4096)
        ]
        if state == "growing":
            create_test_collection(request, client, name, schema, index_params=index, num_shards=1)
            assert client.insert(name, rows)["insert_count"] == len(rows)
            wait_for_sealed(client, name, 0)
        else:
            self._load_indexed(client, request, name, schema, index, rows)
        if state == "mixed":
            client.insert(name, [dict(id=4096, body="maple", sparse={1: 16.0})])
        if state != "sealed":
            sentinel = 4096 if state == "mixed" else 9
            assert client.query(name, filter=f"id == {sentinel}", output_fields=["id"]) == [{"id": sentinel}]
            assert not client.query(name, filter=f"id == {sentinel}", ignore_growing=True)
        return name

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.asyncio
    async def test_sparse_bm25_and_highlighting(self, api, clients, targets, text_target):
        """F07/F08. Isolate highlighting and generated vector restrictions.
        1. Mix two BM25 queries, a forbidden output, sparse IP and dense L2 in all segment states.
        2. Check fragments only on the highlighted item and require the new mixed-state row in all three searches.
        """
        client = clients[0]
        name = text_target
        docs, _, state = targets
        mixed = state == "mixed"
        query = dict(
            data=["maple"],
            anns_field="generated",
            search_params={"metric_type": "BM25"},
            output_fields=["body"],
            limit=2,
        )
        highlighter = pymilvus.LexicalHighlighter(pre_tags=["<em>"], post_tags=["</em>"], highlight_search_text=True)
        (reference,) = client.search(name, highlighter=highlighter, **query)
        sparse_query = dict(anns_field="sparse", data=[{1: 1.0}], output_fields=["sparse"], limit=2)
        requests = [
            search(name, **query),
            search(name, **query, highlighter=highlighter),
            search(name, **{**query, "output_fields": ["generated"]}),
            search(name, **sparse_query),
            search(docs, data=[[300.0 if mixed else 0.2, 0.0]]),
        ]
        plain, marked, denied, sparse, dense = await execute(api, requests)
        bodies = {9: "red maple leaf"}
        if mixed:
            bodies[4096] = "maple"
        assert sorted(hit["id"] for hit in reference) == sorted(bodies)
        bm25_scores = [hit["distance"] for hit in reference]
        assert bm25_scores == sorted(bm25_scores, reverse=True)
        assert all(score > 0 for score in bm25_scores)
        for item, highlighted in ((plain, False), (marked, True)):
            (hits,) = item.unwrap()
            for hit, baseline in zip(hits, reference, strict=True):
                assert hit["id"] == baseline["id"]
                assert dict(hit["entity"]) == {"body": bodies[hit["id"]]}
                assert hit["distance"] == pytest.approx(baseline["distance"])
                if not highlighted:
                    assert not hit.get("highlight")
                else:
                    fragments = hit["highlight"]["body"]["fragments"]
                    assert fragments == baseline["highlight"]["body"]["fragments"]
                    assert any("<em>maple</em>" in fragment for fragment in fragments)
        assert_failed(denied, 1100, "generated", "not allowed")
        native = client.search(name, **sparse_query)
        expected_ids, scores = ([4096, 4095], (16.0, 8.0)) if mixed else ([4095, 4094], (8.0, 4.0))
        assert ids(sparse) == [[hit["id"] for hit in native[0]]] == [expected_ids]
        for hit, baseline, score in zip(sparse.result[0], native[0], scores, strict=True):
            assert hit["distance"] == pytest.approx(score)
            assert hit["entity"]["sparse"] == baseline["entity"]["sparse"] == {1: score}
        assert ids(dense) == ([[1300, 1255]] if mixed else [[1000, 1001]])
        assert [hit["distance"] for hit in dense.result[0]] == pytest.approx([0, 2025] if mixed else [0.04, 0.64])

    @staticmethod
    def _load_indexed(client, request, name, schema, index, rows, *, mmap_index=None):
        create_test_collection(request, client, name, schema, num_shards=1)
        assert client.insert(name, rows)["insert_count"] == len(rows)
        client.flush(name)
        client.create_index(name, index)
        if mmap_index:
            client.alter_index_properties(name, mmap_index, {"mmap.enabled": True})
        client.load_collection(name)
        wait_for_sealed(client, name, len(rows))
        expected = {param.field_name: (param.index_type, param.to_dict()["metric_type"]) for param in index}
        actual = {}
        for idx in client.list_indexes(name):
            info = client.describe_index(name, idx)
            log.info(f"ExecuteDQL {name} index {idx} {info}")
            assert info["indexed_rows"] == len(rows), info
            if idx == mmap_index:
                assert str(info["mmap.enabled"]).lower() == "true", info
            actual[info["field_name"]] = (info["index_type"], info["metric_type"])
        assert actual == expected

    @pytest.fixture(scope="module")
    def vector_target(self, request, clients):
        client = clients[0]
        name = resource_name("execute_dql_vectors")
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.VARCHAR, max_length=32, is_primary=True)
        schema.add_field("parity", DataType.INT64)
        schema.add_field("cos", DataType.FLOAT_VECTOR, dim=8)
        schema.add_field("ip", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("bits", DataType.BINARY_VECTOR, dim=16)
        schema.add_field("tiny", DataType.INT8_VECTOR, dim=8)
        schema.add_field("fp16", DataType.FLOAT16_VECTOR, dim=8)
        schema.add_field("bf16", DataType.BFLOAT16_VECTOR, dim=8)
        index = client.prepare_index_params()
        for field, metric in [("cos", "COSINE"), ("tiny", "IP"), ("fp16", "IP"), ("bf16", "IP")]:
            index.add_index(field, index_type="HNSW", metric_type=metric, params={"M": 8, "efConstruction": 64})
        index.add_index("ip", index_type="IVF_FLAT", metric_type="IP", params={"nlist": 16})
        index.add_index("bits", index_type="BIN_FLAT", metric_type="HAMMING")
        # Give each IP field a different maximum so swapping results cannot pass.
        rows = [
            dict(
                id=f"k{i}",
                parity=i % 2,
                cos=[1.0, float(i)] + [0.0] * 6,
                ip=[float(i), 1.0, 0.0, 0.0],
                bits=i.to_bytes(2, "little"),
                fp16=np.array([63 - i // 64, i % 64] + [0] * 6, dtype=np.float16),
                bf16=np.array([i // 64, 63 - i % 64] + [0] * 6, dtype=ml_dtypes.bfloat16),
                tiny=np.array([(i // 64 + 32) % 64, i % 64] + [0] * 6, dtype=np.int8),
            )
            for i in range(4096)
        ]
        self._load_indexed(client, request, name, schema, index, rows, mmap_index="ip")
        return name, rows[0]["cos"], rows[5]["bits"]

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.asyncio
    async def test_index_and_vector_types(self, api, clients, docs, vector_target):
        """F04/F05/F10. Preserve typed results across fields and indexes.
        1. Mix six encodings, grouping and range on mmap-enabled IVF_FLAT, and two errors before a dense search.
        2. Verify the cosine and IP order, compare hits with ordinary Search and distinguish the two errors.
        """
        client = clients[0]
        name, cosine, binary = vector_target
        fields = [
            ("cos", cosine),
            ("ip", [1.0, 0.0, 0.0, 0.0]),
            ("bits", binary),
            ("tiny", np.array([1, 1] + [0] * 6, dtype=np.int8)),
            ("fp16", np.array([2, 1] + [0] * 6, dtype=np.float16)),
            ("bf16", np.array([1, 3] + [0] * 6, dtype=ml_dtypes.bfloat16)),
        ]
        # Probe every IVF list and use an explicit HNSW search width for the exact fixture checks.
        params = {field: {"ef": 128} for field in ("cos", "tiny", "fp16", "bf16")}
        params["ip"] = {"nprobe": 16}
        queries = [
            dict(
                anns_field=f,
                data=[v],
                limit=3 if f in ("cos", "ip") else 1,
                output_fields=["parity"],
                search_params={"params": params[f]} if f in params else {},
            )
            for f, v in fields
        ]
        reqs = [search(name, **query) for query in queries]
        reqs.extend(
            [
                search(
                    name,
                    # Probe every IVF list so group order is independent of ANN recall.
                    anns_field="ip",
                    data=[[1.0, 0.0, 0.0, 0.0]],
                    search_params={"params": {"nprobe": 16}},
                    group_by_field="parity",
                    group_size=2,
                    strict_group_size=True,
                    output_fields=["parity"],
                ),
                search(
                    name,
                    anns_field="ip",
                    data=[[1.0, 0.0, 0.0, 0.0]],
                    limit=5,
                    search_params={"params": {"nprobe": 16, "radius": 4091.5, "range_filter": 4094.5}},
                ),
                search(name, anns_field="cos", data=[[1.0]]),
                search(name, anns_field="cos", data=[cosine], search_params={"metric_type": "HAMMING"}),
                search(docs),
            ]
        )
        results = await execute(api, reqs)
        assert len(results) == len(reqs)
        # Expected keys and scores follow the input field order. At each typed IP
        # maximum both coordinates are 63, with query weights summing to 2, 3 or 4.
        expected = [
            (["k0", "k1", "k2"], [1, 2**-0.5, 5**-0.5]),
            (["k4095", "k4094", "k4093"], [4095, 4094, 4093]),
            (["k5"], [0]),
            (["k2047"], [126]),
            (["k63"], [189]),
            (["k4032"], [252]),
        ]
        for result, query, (keys, scores) in zip(results[: len(queries)], queries, expected, strict=True):
            (native,) = client.search(name, **query)
            (hits,) = result.unwrap()
            for group in (hits, native):
                assert [hit["id"] for hit in group] == keys, query["anns_field"]
                assert [hit["distance"] for hit in group] == pytest.approx(scores, abs=1e-5), query["anns_field"]
                assert [dict(hit["entity"]) for hit in group] == [{"parity": int(pk[1:]) % 2} for pk in keys]
        grouped, ranged = results[-5:-3]
        assert ids(grouped) == [["k4095", "k4093", "k4094", "k4092"]]
        assert [hit["entity"]["parity"] for hit in grouped.result[0]] == [1, 1, 0, 0]
        assert [hit["distance"] for hit in grouped.result[0]] == pytest.approx([4095, 4093, 4094, 4092])
        assert ids(ranged) == [["k4094", "k4093", "k4092"]]
        assert [hit["distance"] for hit in ranged.result[0]] == pytest.approx([4094, 4093, 4092])
        assert_vector_size_mismatch(results[-3], 32, 4)
        assert_failed(results[-2], 1100, "metric", "[expected=COSINE]", "[actual=HAMMING]")
        assert ids(results[-1]) == [[1000, 1001]]


class TestExecuteDQLIndependentSchemas(TestMilvusClientV2Base):
    """Isolate per-test struct indexes and partition layouts."""

    skip_global_role_cleanup = True

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("embedding_list", [True, False])
    @pytest.mark.asyncio
    async def test_struct_vector_and_dense(self, api, clients, docs, request, embedding_list):
        """F10. Preserve the structure of an embedding-list or element result.
        1. Batch a struct search with a dense search and compare the first with ordinary Search.
        2. Expect document 1, element offset 1 when applicable and both dense IDs.
        """
        from pymilvus.client.embedding_list import EmbeddingList

        client = clients[0]
        name = resource_name("execute_dql_struct")
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        child = client.create_struct_field_schema()
        child.add_field("feature", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("parts", DataType.ARRAY, element_type=DataType.STRUCT, struct_schema=child, max_capacity=4)
        field = "parts[feature]"
        metric = "MAX_SIM_COSINE" if embedding_list else "COSINE"
        index = client.prepare_index_params()
        index.add_index(field, index_type="HNSW", metric_type=metric, params={"M": 8, "efConstruction": 64})
        create_test_collection(request, client, name, schema, index_params=index)
        x, y, z = np.eye(4, dtype=np.float32).tolist()[:3]
        # These two rows exercise the result shape, not HNSW index construction.
        client.insert(name, [dict(id=1, parts=[{"feature": y}, {"feature": x}]), dict(id=2, parts=[{"feature": z}])])
        client.flush(name)
        client.load_collection(name)
        tensor = EmbeddingList()
        tensor.add(x)
        tensor.add([0.0, 3.0, 4.0, 0.0])
        query = dict(
            data=[tensor if embedding_list else x], anns_field=field, limit=1, search_params={"metric_type": metric}
        )
        native = client.search(name, **query)
        result, sibling = await execute(api, [search(name, **query), search(docs)])
        (group,) = result.unwrap()
        (hit,) = group
        assert hit["id"] == 1
        # Document 1 scores 1 + 3/5. Duplicating x would give 2 and dropping the second vector gives 1.
        assert hit["distance"] == pytest.approx(1.6 if embedding_list else 1.0)
        if not embedding_list:
            assert hit["offset"] == 1
        (reference,) = native
        assert_same_hits(group, reference)
        assert ids(sibling) == [[1000, 1001]]

    @client_matrix(CaseLabel.L1)
    @pytest.mark.asyncio
    async def test_partition_key_and_explicit_partitions(self, api, clients, request):
        """F02. Isolate explicit partitions and partition-key filters.
        1. Mix two partition names and two tenant predicates in a single batch.
        2. Expect one hit per request in the order 1, 2, 101, 102.
        """
        client = clients[0]
        queries = []
        for keyed in (False, True):
            name = resource_name("execute_dql_partition")
            schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
            schema.add_field("id", DataType.INT64, is_primary=True)
            schema.add_field("tenant", DataType.INT64, is_partition_key=keyed)
            schema.add_field("v", DataType.FLOAT_VECTOR, dim=2)
            index = client.prepare_index_params()
            index.add_index("v", index_type="FLAT", metric_type="L2")
            opts = {"num_partitions": 2} if keyed else {}
            create_test_collection(request, client, name, schema, index_params=index, **opts)
            for key in (1, 2):
                row = dict(id=(100 if keyed else 0) + key, tenant=key, v=[float(key), 0.0])
                if keyed:
                    client.insert(name, [row])
                    predicate = "tenant == 1" if key == 1 else "tenant in [2]"
                    queries.append(search(name, filter=predicate))
                else:
                    partition = f"part_{key}"
                    client.create_partition(name, partition)
                    client.insert(name, [row], partition_name=partition)
                    queries.append(search(name, partition_names=[partition]))
            client.load_collection(name)
        results = await execute(api, queries)
        assert [ids(item) for item in results] == [[[1]], [[2]], [[101]], [[102]]]
