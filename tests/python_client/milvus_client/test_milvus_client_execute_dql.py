"""Public ExecuteDQL contracts for ordinary Search requests."""

import asyncio
import inspect
import time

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
from utils.util_log import test_log as log

# The server and SDK ship separately. Keep collection working with older client pins.
pytestmark = [
    pytest.mark.skipif(not hasattr(MilvusClient, "execute_dql"), reason="Requires PyMilvus ExecuteDQL (#3948)"),
    pytest.mark.xdist_group("ExecuteDQL"),
]


def search(name, **options):
    params = {"anns_field": "v", "data": [[0.2, 0.0]], "limit": 2}
    params.update(options)
    return pymilvus.SearchRequest(name, **params)


def ids(item):
    return [[hit["id"] for hit in group] for group in item.unwrap()]


def assert_failed(item, code, *keywords):
    assert not item.ok and item.result is None
    assert isinstance(item.error, MilvusException)
    assert item.error.code == code, item.error
    for keyword in keywords:
        assert keyword.casefold() in item.error.message.casefold(), item.error
    with pytest.raises(MilvusException) as exc:
        item.unwrap()
    assert exc.value is item.error


def connect(client_type=MilvusClient, db="default"):
    uri, token = TestMilvusClientV2Base._connection_params()
    # The event loop for an async test closes after its fixture. Release its channel there.
    return client_type(uri=uri, token=token or "", db_name=db, dedicated=client_type is AsyncMilvusClient)


@pytest.fixture(scope="module")
def clients(request):
    """Use the same collection name in two databases to expose misrouting."""
    main = connect()
    request.addfinalizer(main.close)
    db = cf.gen_unique_str("execute_dql_db")
    main.create_database(db)
    request.addfinalizer(lambda: main.drop_database(db))
    other = connect(db=db)
    request.addfinalizer(other.close)
    return main, other, db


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
    client.create_collection(name, schema=schema, index_params=index, consistency_level="Strong")
    request.addfinalizer(lambda: client.drop_collection(name))
    rows = [
        dict(
            id=start + i,
            v=[float(i), 0.0],
            tag=i % 2,
            title=f"title{i}" if i % 2 else None,
            meta={"row": i},
            labels=[i, i + 1],
            source=start,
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


def wait_for_sealed(client, name, expected):
    """Check loaded rows after handoff without counting replicas more than once."""
    deadline = time.monotonic() + 60
    while True:
        loaded = {s.segment_id: s.num_rows for s in client.list_loaded_segments(name) if s.state_name == "Sealed"}
        if sum(loaded.values()) == expected:
            log.info(f"ExecuteDQL {name} sealed segments {loaded}")
            return
        if time.monotonic() >= deadline or not expected:
            pytest.fail(f"{name}: expected {expected} sealed rows, loaded {loaded}")
        time.sleep(0.5)


@pytest.fixture(scope="module", params=["growing", "sealed", "mixed"])
def targets(request, clients):
    main, other, db = clients
    name = cf.gen_unique_str("execute_dql_" + request.param)
    for client, start in [(main, 1000), (other, 2000)]:
        create_target(request, client, name, start, sealed=request.param != "growing")
        # A flush can be followed by asynchronous handoff. Only count loaded sealed rows.
        if request.param == "mixed":
            client.insert(name, [dict(id=start + 300, v=[300.0, 0.0], tag=0, meta={}, labels=[], source=start)])
        wait_for_sealed(client, name, 0 if request.param == "growing" else 256)
        if request.param != "sealed":
            sentinel = start if request.param == "growing" else start + 300
            assert not client.query(name, filter=f"id == {sentinel}", ignore_growing=True)
    return name, db, request.param


@pytest.fixture(scope="module")
def docs(request, clients):
    name = cf.gen_unique_str("execute_dql_sealed")
    create_target(request, clients[0], name, 1000)
    return name


@pytest_asyncio.fixture(params=["sync", "async"])
async def api(request, clients):
    if request.param == "sync":
        yield clients[0]
    else:
        client = connect(AsyncMilvusClient)
        try:
            yield client
        finally:
            await client.close()


async def execute(client, *args, **kwargs):
    """Use identical assertions for the two public clients and their sessions."""
    result = client.execute_dql(*args, **kwargs)
    return await result if inspect.isawaitable(result) else result


@pytest.mark.asyncio
class TestExecuteDQLSealedAndGrowing(TestMilvusClientV2Base):
    """When to add tests here: read-only contracts shared by both databases in targets."""

    skip_global_role_cleanup = True

    @pytest.mark.tags(CaseLabel.L0)
    async def test_ordered_mixed_searches(self, api, targets):
        """A01/B01/S01: route each item independently and preserve duplicate and empty results."""
        name, db, state = targets
        first = search(name, data=[[0.2, 0.0], [7.3, 0.0]], output_fields=["source"])
        batch = [first, search(name, db_name=db, limit=1), search(name, filter="id < 0"), first]
        if state == "mixed":
            batch.append(search(name, filter="id == 1300", limit=1))
        results = await execute(api, batch, max_concurrency=4)
        assert len(results) == len(batch)
        assert all(isinstance(req, pymilvus.DQLRequest) for req in batch)
        assert all(isinstance(item, pymilvus.DQLResult) and item.ok for item in results)
        assert ids(results[0]) == ids(results[3]) == [[1000, 1001], [1007, 1008]]
        assert ids(results[1]) == [[2000]]
        assert ids(results[2]) == [[]]
        assert [hit["distance"] for hit in results[0].result[0]] == pytest.approx([0.04, 0.64])
        assert results[0].result[0][0]["entity"]["source"] == 1000
        if state == "mixed":
            assert ids(results[4]) == [[1300]]

    @pytest.mark.tags(CaseLabel.L0)
    async def test_independent_parameters(self, api, targets):
        """F01: template values, offset, rounding and projections belong to one item."""
        name, _, _ = targets
        queries = [
            search(
                name,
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
        assert ids(a) == [[1000]]
        assert ids(b) == [[1003, 1005]]
        assert a.result[0][0]["distance"] == 0.0
        assert b.result[0][0]["distance"] == pytest.approx(7.84)
        assert dict(a.result[0][0]["entity"]) == {"tag": 0}
        assert dict(b.result[0][0]["entity"]) == {"title": "title3"}

    @pytest.mark.tags(CaseLabel.L1)
    async def test_filter_and_output_isolation(self, api, targets):
        """F02/F03/N09: compare independent predicates and projections around a bad expression."""
        name, _, _ = targets
        reqs = [
            search(name, filter='meta["row"] == 2', output_fields=["labels", "v", "title", "source"]),
            search(name, filter="id =="),
            search(name, filter="array_contains(labels, 3) and source == 1000", partition_names=["_default"]),
        ]
        a, bad, b = await execute(api, reqs)
        assert ids(a) == [[1002]]
        assert dict(a.result[0][0]["entity"]) == {"labels": [2, 3], "v": [2.0, 0.0], "title": None, "source": 1000}
        assert_failed(bad, 1100, "expression", "id ==")
        assert ids(b) == [[1002, 1003]]


@pytest.mark.asyncio
class TestExecuteDQLSealedOnly(TestMilvusClientV2Base):
    """When to add tests here: use docs for SDK validation and immutable result checks."""

    skip_global_role_cleanup = True

    @pytest.mark.tags(CaseLabel.L0)
    async def test_mixed_results(self, api, docs):
        """A02: distinguish unsuccessful items from successful empty results."""
        valid = search(docs)
        missing = search(docs + "_missing")
        a, b, c = await execute(api, [valid, missing, search(docs, filter="id < 0")])
        assert ids(a) == [[1000, 1001]]
        assert_failed(b, 100, docs + "_missing")
        assert ids(c) == [[]]

    @pytest.mark.tags(CaseLabel.L1)
    async def test_all_failed_and_recovery(self, api, docs):
        """S07/S08: preserve positions, partial precision and subsequent client usability."""
        valid = search(docs)
        missing = search(docs + "_missing")
        rounded = search(docs, limit=1, round_decimal=1, output_fields=["tag"])
        first, bad, last = await execute(api, [valid, missing, rounded])
        assert ids(first) == [[1000, 1001]]
        assert first.result[0][0]["distance"] == pytest.approx(0.04)
        assert_failed(bad, 100, docs + "_missing")
        assert ids(last) == [[1000]]
        assert last.result[0][0]["distance"] == 0.0
        assert dict(last.result[0][0]["entity"]) == {"tag": 0}
        errors = await execute(api, [missing, missing])
        assert len(errors) == 2
        for item in errors:
            assert_failed(item, 100, docs + "_missing")
        assert ids((await execute(api, [valid]))[0]) == [[1000, 1001]]

    @pytest.mark.tags(CaseLabel.L0)
    async def test_zero_budget(self, api, docs):
        """T01: an explicit zero budget expires every item, unlike an omitted timeout."""
        requests = [search(docs), search(docs, limit=1)]
        expired = await execute(api, requests, timeout=0, max_concurrency=1)
        assert len(expired) == 2
        for item in expired:
            assert_failed(item, 10001, "deadline")
        assert [ids(item) for item in await execute(api, requests, timeout=30)] == [[[1000, 1001]], [[1000]]]

    @pytest.mark.tags(CaseLabel.L1)
    async def test_unsupported_request_types(self, api, docs):
        """S02/N04/N07/N11: reject invalid descriptors before delivering a partial list."""
        valid = search(docs)
        # SearchRequest validates individual fields at construction, before batch preparation.
        with pytest.raises(TypeError, match="abstract"):
            pymilvus.DQLRequest(collection_name=docs)
        with pytest.raises(ParamError, match="ids"):
            pymilvus.SearchRequest(docs, anns_field="v", ids=[])
        with pytest.raises(ParamError, match="limit"):
            search(docs, limit=-1)
        for timeout in (None, 0, 1):
            with pytest.raises(TypeError, match="timeout"):
                search(docs, timeout=timeout)

        ann = AnnSearchRequest(data=[[0.2, 0.0]], anns_field="v", param={}, limit=1)
        missing_input = pymilvus.SearchRequest(docs, anns_field="v")
        for bad, reason in (
            ([], "reqs.*empty"),
            ("text", "reqs.*str"),
            ((i for i in [valid]), "reqs.*generator"),
            ([valid, {}], r"reqs\[1\].*dict"),
            ([valid, ann], r"reqs\[1\].*AnnSearchRequest"),
            ([valid, missing_input, valid], "ids.*data"),
        ):
            with pytest.raises(ParamError, match=reason):
                await execute(api, bad)
        with pytest.raises(TypeError, match="positional"):
            await execute(api, [valid], 2)
        with pytest.raises(ParamError, match="db_name"):
            await execute(api, [valid], db_name="default")
        assert [ids(item) for item in await execute(api, [valid, valid])] == [[[1000, 1001]]] * 2

    @pytest.mark.tags(CaseLabel.L1)
    async def test_pk_order_and_invalid_ids(self, api, docs):
        """B05/N13/N14: reverse primary keys must survive the internal vector lookup."""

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
    async def test_batch_boundaries(self, api, docs):
        """S06/N08: validate unsigned concurrency and nonnegative finite timeout boundaries."""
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
            assert ids((await execute(api, q, max_concurrency=concurrency, timeout=timeout))[0]) == [[1000]]
        (item,) = await execute(api, q, timeout=0.0001)
        if item.ok:
            assert ids(item) == [[1000]]
        else:
            assert_failed(item, 10001, "deadline")

    @pytest.mark.tags(CaseLabel.L2)
    async def test_no_global_pagination(self, api, docs):
        """N15: top-level extensions leave independent K, offset and overlapping IDs unchanged."""
        queries = [search(docs), search(docs, limit=3, offset=1)]
        for options in ({}, {"union": True}, {"offset": 9}, {"limit": 30}):
            a, b = await execute(api, queries, **options)
            assert ids(a) == [[1000, 1001]]
            assert ids(b) == [[1001, 1002, 1003]]

    @pytest.mark.tags(CaseLabel.L2)
    async def test_reordered_long_batches(self, api, docs):
        """A06: mix duplicate hits and a short result across worker-sized boundaries."""
        for length, concurrency in [(1, 1), (2, 1), (17, 4), (128, 2**32 - 1)]:
            keys = [(i * 13) % 17 for i in range(length)]
            keys[length // 2] = -1
            batch = [search(docs, filter=f"id == {1000 + key}") for key in keys]
            out = await execute(api, batch, max_concurrency=concurrency)
            assert [ids(item) for item in out] == [[[]] if k == -1 else [[1000 + k]] for k in keys]

    @pytest.mark.tags(CaseLabel.L2)
    async def test_group_range_and_aggregation(self, api, docs):
        """F05/F06: a bucketed item must not change how sibling hits are decoded."""
        agg = pymilvus.SearchAggregation(
            fields=["tag"],
            size=2,
            sub_aggregation=pymilvus.SearchAggregation(fields=["id"], size=1, top_hits=pymilvus.TopHits(size=1)),
        )
        queries = [
            search(docs, group_by_field="tag", group_size=2, strict_group_size=True, output_fields=["tag"]),
            search(docs, data=[[0.0, 0.0], [3.0, 0.0]], search_aggregation=agg),
            search(docs, search_params={"metric_type": "L2", "params": {"radius": 4, "range_filter": 0.5}}),
            search(docs, filter="id < 0", search_aggregation=agg),
            search(docs),
        ]
        grouped, aggregated, ranged, empty, plain = await execute(api, queries)
        assert sorted(hit["entity"]["tag"] for hit in grouped.unwrap()[0]) == [0, 0, 1, 1]
        buckets = aggregated.unwrap().agg_buckets
        assert len(buckets) == 2
        for group in buckets:
            assert sorted(bucket.key[0]["value"] for bucket in group) == [0, 1]
            for bucket in group:
                assert bucket.count > 0
                assert len(bucket.sub_groups) == 1
                child = bucket.sub_groups[0]
                assert len(child.hits) == 1
                assert child.hits[0].pk == child.key[0]["value"]
        assert ids(ranged) == [[1001, 1002]]
        assert not any(empty.unwrap().agg_buckets)
        with pytest.raises(ParamError, match="search_aggregation.*group_by_field"):
            await execute(api, [search(docs), search(docs, search_aggregation=agg, group_by_field="tag")])
        assert ids(plain) == [[1000, 1001]]


class TestExecuteDQLIndependent(TestMilvusClientV2Base):
    """When to add tests here: distinct client lifetimes, writes or special schemas with clients."""

    skip_global_role_cleanup = True

    @pytest.mark.tags(CaseLabel.L1)
    @pytest.mark.asyncio
    async def test_session_visibility(self, api, clients, request):
        """S01/S05: pin a Session and verify explicit overrides do not change the default DB."""
        main, other, db = clients
        name = cf.gen_unique_str("execute_dql_session")
        for client, start in [(main, 1000), (other, 2000)]:
            create_target(request, client, name, start, sealed=False)
        session = api.session("execute-dql-test")
        queries = tuple(search(name, db_name=target, consistency_level="Session") for target in (db, None, db))
        try:
            results = await execute(session, queries)
            assert [ids(item) for item in results] == [[[2000, 2001]], [[1000, 1001]], [[2000, 2001]]]
            a, bad, b = await execute(session, [queries[0], search(name + "_missing"), queries[1]])
            assert ids(a) == [[2000, 2001]]
            assert_failed(bad, 100, name + "_missing")
            assert ids(b) == [[1000, 1001]]
        finally:
            closed = session.close()
            if inspect.isawaitable(closed):
                await closed
        with pytest.raises(MilvusException, match="session is closed"):
            await execute(session, queries)
        assert ids((await execute(api, [search(name)]))[0]) == [[1000, 1001]]

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.asyncio
    async def test_bytes_schema_and_preparation(self, api, clients, request):
        """S03/S04: distinguish FP16 and BF16 on same-named targets, then recover from a bad item."""
        main, other, db = clients
        name = cf.gen_unique_str("execute_dql_bytes")
        create_target(request, main, name, 1000, vector_type=DataType.FLOAT16_VECTOR)
        create_target(request, other, name, 2000, vector_type=DataType.BFLOAT16_VECTOR)
        a = np.array([7, 0], dtype=np.float16)
        b = np.array([3, 0], dtype=ml_dtypes.bfloat16)
        first = search(name, data=[a.tobytes()], limit=1)
        second = search(name, data=[b.tobytes()], db_name=db, limit=1)
        for req in (first, first, search(name, data=[a], limit=1)):
            result = await execute(api, [req, second, first])
            assert [ids(item) for item in result] == [[[1007]], [[2003]], [[1007]]]
        explicit = search(name, data=[a.tobytes()], schema=main.describe_collection(name), limit=1)
        result = await execute(api, [explicit, second, first])
        assert [ids(item) for item in result] == [[[1007]], [[2003]], [[1007]]]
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
        assert ids((await execute(api, [first]))[0]) == [[1007]]

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.asyncio
    async def test_concurrent_reuse_and_cancellation(self, docs):
        """S09: cancelling a task does not cancel a sibling or mutate caller-owned arguments."""
        client = connect(AsyncMilvusClient)
        params = {"metric_type": "L2", "params": {}}
        query = search(docs, search_params=params)
        try:
            # Finish lazy connection setup before cancelling a request on the shared client.
            assert ids((await client.execute_dql([query]))[0]) == [[1000, 1001]]
            cancelled = asyncio.create_task(client.execute_dql([query] * 64, max_concurrency=1))
            survivor = asyncio.create_task(client.execute_dql([query]))
            native = asyncio.create_task(client.search(docs, anns_field="v", data=[[0.2, 0.0]], limit=2))
            await asyncio.sleep(0)
            cancelled.cancel()
            with pytest.raises(asyncio.CancelledError):
                await cancelled
            assert ids((await survivor)[0]) == [[1000, 1001]]
            assert [hit["id"] for hit in (await native)[0]] == [1000, 1001]
            assert ids((await client.execute_dql([query]))[0]) == [[1000, 1001]]
            assert params == {"metric_type": "L2", "params": {}}
        finally:
            await client.close()

    @pytest.mark.tags(CaseLabel.L2)
    def test_writes_and_consistency(self, clients, request):
        """F09: upserts and deletes must stay visible on the right side of a cross-DB batch."""
        main, other, db = clients
        name = cf.gen_unique_str("execute_dql_writes")
        for client, start in [(main, 1000), (other, 2000)]:
            create_target(request, client, name, start)
            client.upsert(name, [dict(id=start, v=[720.0, 0.0], tag=0, meta={}, labels=[])])
            client.delete(name, ids=[start + 1])
            client.insert(name, [dict(id=start + 300, v=[300.0, 0.0], tag=0, meta={}, labels=[])])
        for sealed in (False, True):
            if sealed:
                for client in (main, other):
                    client.flush(name)
                    client.load_collection(name)
            for consistency in ("Strong", "Session", "Bounded", "Eventually"):
                searches = [search(name, db_name=target, consistency_level=consistency) for target in ("default", db)]
                a, b = main.execute_dql(searches)
                for query, start in ((a, 1000), (b, 2000)):
                    hits = ids(query)[0]
                    assert len(hits) == 2 and all(start <= pk < start + 256 for pk in hits)
                    if consistency == "Strong":
                        assert hits == [start + 2, start + 3]
            probes = [
                search(name, db_name=target, filter="id in [1300,2300]", ignore_growing=ignore)
                for target in ("default", db)
                for ignore in (False, True)
            ]
            expected = [[[1300]], [[1300]] if sealed else [[]], [[2300]], [[2300]] if sealed else [[]]]
            deadline = time.monotonic() + 60
            while True:
                visible = [ids(item) for item in main.execute_dql(probes)]
                if visible == expected:
                    break
                if not sealed or time.monotonic() >= deadline:
                    pytest.fail(f"Unexpected sentinel visibility after flush={sealed}: {visible}")
                time.sleep(0.5)

    @pytest.mark.tags(CaseLabel.L1)
    def test_ordinary_search_and_query(self, clients, docs):
        """R01: standalone DQL still observes the same data after mixed success and failure."""
        client = clients[0]
        q = dict(data=[[0.2, 0.0]], limit=2, anns_field="v", output_fields=["tag"])
        before = client.search(docs, **q)
        req = search(docs, **q)
        good, bad = client.execute_dql([req, search(docs, data=[[1.0]])])
        assert_failed(bad, 2032, "dimension")
        assert good.unwrap()[0] == before[0] == client.search(req)[0] == client.search(docs, **q)[0]
        assert client.query(docs, filter="id == 1000", output_fields=["tag"])[0]["tag"] == 0
        hits = client.search(docs, ids=[1001, 1000], anns_field="v", limit=1)
        assert [group[0]["id"] for group in hits] == [1001, 1000]
        ann = AnnSearchRequest(data=q["data"], anns_field="v", param={"metric_type": "L2"}, limit=2)
        fused = client.hybrid_search(docs, [ann, ann], pymilvus.RRFRanker(), limit=2)
        assert [hit["id"] for hit in fused[0]] == [1000, 1001]

    @pytest.mark.tags(CaseLabel.L2)
    def test_interleaved_iterator(self, clients, docs):
        """R07: ExecuteDQL leaves the standalone iterator's snapshot and position intact."""
        client = clients[0]
        iterator = client.search_iterator(docs, data=[[0.2, 0.0]], anns_field="v", batch_size=2, limit=4)
        try:
            page = list(iterator.next())
            assert ids(client.execute_dql([search(docs)])[0]) == [[1000, 1001]]
            page.extend(iterator.next())
            assert [hit["id"] for hit in page] == [1000, 1001, 1002, 1003]
            assert not iterator.next()
        finally:
            iterator.close()

    @pytest.mark.tags(CaseLabel.L2)
    def test_sparse_bm25_and_highlighting(self, clients, docs, request):
        """F07/F08: highlight only the requested item and reject raw BM25 output per item."""
        client = clients[0]
        name = cf.gen_unique_str("execute_dql_text")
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
        self._load_indexed(client, request, name, schema, index, rows)
        query = dict(
            data=["maple"],
            anns_field="generated",
            search_params={"metric_type": "BM25"},
            output_fields=["body"],
            limit=2,
        )
        highlighter = pymilvus.LexicalHighlighter(pre_tags=["<em>"], post_tags=["</em>"], highlight_search_text=True)
        reference = client.search(name, highlighter=highlighter, **query)
        requests = [
            search(name, **query),
            search(name, **query, highlighter=highlighter),
            search(name, **{**query, "output_fields": ["generated"]}),
            search(name, anns_field="sparse", data=[{1: 1.0}]),
            search(docs),
        ]
        plain, marked, denied, sparse, dense = client.execute_dql(requests)
        assert ids(plain) == ids(marked) == [[9]]
        assert not plain.result[0][0].get("highlight")
        fragments = marked.result[0][0]["highlight"]["body"]["fragments"]
        assert fragments == reference[0][0]["highlight"]["body"]["fragments"]
        assert any("<em>maple</em>" in fragment for fragment in fragments)
        assert_failed(denied, 1100, "generated", "not allowed")
        native = client.search(name, anns_field="sparse", data=[{1: 1.0}], limit=2)
        assert ids(sparse) == [[hit["id"] for hit in native[0]]] == [[4095, 4094]]
        assert [hit["distance"] for hit in sparse.result[0]] == pytest.approx([8.0, 4.0])
        assert ids(dense) == [[1000, 1001]]

    @staticmethod
    def _load_indexed(client, request, name, schema, index, rows):
        client.create_collection(name, schema=schema, consistency_level="Strong", num_shards=1)
        request.addfinalizer(lambda: client.drop_collection(name))
        assert client.insert(name, rows)["insert_count"] == len(rows)
        client.flush(name)
        client.create_index(name, index)
        client.load_collection(name)
        wait_for_sealed(client, name, len(rows))
        for idx in client.list_indexes(name):
            info = client.describe_index(name, idx)
            log.info(f"ExecuteDQL {name} index {idx} {info}")
            assert info["indexed_rows"] == len(rows), info

    @pytest.mark.tags(CaseLabel.L2)
    def test_index_and_vector_types(self, clients, docs, request):
        """F04/F10: mix vector encodings, dimensions and metrics around a bad dimension."""
        client = clients[0]
        name = cf.gen_unique_str("execute_dql_vectors")
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.VARCHAR, max_length=32, is_primary=True)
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
        rows = [
            dict(
                id=f"k{i}",
                cos=[1.0, float(i)] + [0.0] * 6,
                ip=[float(i), 1.0, 0.0, 0.0],
                bits=i.to_bytes(2, "little"),
                fp16=np.array([i // 64, i % 64] + [1] * 6, dtype=np.float16),
                bf16=np.array([i // 64, i % 64] + [1] * 6, dtype=ml_dtypes.bfloat16),
                tiny=np.array([i // 64, i % 64] + [1] * 6, dtype=np.int8),
            )
            for i in range(4096)
        ]
        self._load_indexed(client, request, name, schema, index, rows)
        fields = [
            ("cos", rows[0]["cos"]),
            ("ip", [1.0, 0.0, 0.0, 0.0]),
            ("bits", rows[5]["bits"]),
            ("tiny", rows[-1]["tiny"]),
            ("fp16", rows[-1]["fp16"]),
            ("bf16", rows[-1]["bf16"]),
        ]
        queries = [
            dict(anns_field=f, data=[v], limit=1, search_params={"params": {"nprobe": 16}} if f == "ip" else {})
            for f, v in fields
        ]
        reqs = [search(name, **query) for query in queries]
        reqs.extend(
            [
                search(name, anns_field="cos", data=[[1.0]]),
                search(name, anns_field="cos", data=[rows[0]["cos"]], search_params={"metric_type": "HAMMING"}),
                search(docs),
            ]
        )
        results = client.execute_dql(reqs)
        assert len(results) == len(reqs)
        for result, query in zip(results, queries):
            native = client.search(name, **query)
            assert ids(result) == [[native[0][0]["id"]]]
            assert result.result[0][0]["distance"] == pytest.approx(native[0][0]["distance"])
        assert ids(results[1]) == [["k4095"]]
        assert ids(results[2]) == [["k5"]]
        assert_failed(results[-3], 2032, "dimension")
        assert_failed(results[-2], 1100, "metric", "COSINE", "HAMMING")
        assert ids(results[-1]) == [[1000, 1001]]

    @pytest.mark.tags(CaseLabel.L2)
    def test_ranker_and_chain(self, clients, docs):
        """F08: compare each reranked item with standalone Search and an untreated sibling."""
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
            params={"reranker": "decay", "function": "gauss", "origin": 0, "scale": 1},
        )
        options = [dict(function_chains=chain), dict(ranker=ranker), {}]
        queries = [dict(data=[[0.2, 0.0]], limit=4, anns_field="v", **params) for params in options]
        results = client.execute_dql([search(docs, **q) for q in queries])
        assert len(results) == len(queries)
        for item, query in zip(results, queries):
            native = client.search(docs, **query)
            assert ids(item) == [[hit["id"] for hit in native[0]]]
            assert [h["distance"] for h in item.result[0]] == pytest.approx([h["distance"] for h in native[0]])
        assert ids(results[0]) != ids(results[2])
        with pytest.raises(ParamError, match="function_chains.*ranker"):
            client.execute_dql([search(docs), search(docs, ranker=ranker, function_chains=chain)])

    @pytest.mark.tags(CaseLabel.L2)
    @pytest.mark.parametrize("embedding_list", [True, False])
    def test_struct_vector_and_dense(self, clients, docs, request, embedding_list):
        """F10: an EmbeddingList or an element-level query occupies one batch position."""
        from pymilvus.client.embedding_list import EmbeddingList

        client = clients[0]
        name = cf.gen_unique_str("execute_dql_struct")
        schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
        schema.add_field("id", DataType.INT64, is_primary=True)
        child = client.create_struct_field_schema()
        child.add_field("feature", DataType.FLOAT_VECTOR, dim=4)
        schema.add_field("parts", DataType.ARRAY, element_type=DataType.STRUCT, struct_schema=child, max_capacity=4)
        field = "parts[feature]"
        metric = "MAX_SIM_COSINE" if embedding_list else "COSINE"
        index = client.prepare_index_params()
        index.add_index(field, index_type="HNSW", metric_type=metric, params={"M": 8, "efConstruction": 64})
        client.create_collection(name, schema=schema, index_params=index, consistency_level="Strong")
        request.addfinalizer(lambda: client.drop_collection(name))
        x, y, z = np.eye(4, dtype=np.float32).tolist()[:3]
        client.insert(name, [dict(id=1, parts=[{"feature": y}, {"feature": x}]), dict(id=2, parts=[{"feature": z}])])
        client.flush(name)
        client.load_collection(name)
        tensor = EmbeddingList()
        tensor.add(x)
        tensor.add(y)
        query = dict(
            data=[tensor if embedding_list else x], anns_field=field, limit=1, search_params={"metric_type": metric}
        )
        native = client.search(name, **query)
        result, sibling = client.execute_dql([search(name, **query), search(docs)])
        assert ids(result) == [[1]]
        assert result.result[0][0] == native[0][0]
        if not embedding_list:
            assert result.result[0][0]["offset"] == 1
        assert ids(sibling) == [[1000, 1001]]

    @pytest.mark.tags(CaseLabel.L1)
    def test_partition_key_and_explicit_partitions(self, clients, request):
        """F02: explicit partition lists and partition-key predicates are local to each request."""
        client = clients[0]
        queries = []
        for keyed in (False, True):
            name = cf.gen_unique_str("execute_dql_partition")
            schema = client.create_schema(auto_id=False, enable_dynamic_field=False)
            schema.add_field("id", DataType.INT64, is_primary=True)
            schema.add_field("tenant", DataType.INT64, is_partition_key=keyed)
            schema.add_field("v", DataType.FLOAT_VECTOR, dim=2)
            index = client.prepare_index_params()
            index.add_index("v", index_type="FLAT", metric_type="L2")
            opts = {"num_partitions": 2} if keyed else {}
            client.create_collection(name, schema=schema, index_params=index, consistency_level="Strong", **opts)
            request.addfinalizer(lambda target=name: client.drop_collection(target))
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
        assert [ids(item) for item in client.execute_dql(queries)] == [[[1]], [[2]], [[101]], [[102]]]

    @pytest.mark.tags(CaseLabel.L2)
    def test_orm_future_and_query_iterator(self, clients, docs):
        """R07: an independent ORM search and query cursor survive a concurrent batch on the public client."""
        client = clients[0]
        uri, token = self._connection_params()
        alias = cf.gen_unique_str("execute_dql_orm")
        pymilvus.connections.connect(alias=alias, uri=uri, token=token or "")
        try:
            collection = pymilvus.Collection(docs, using=alias)
            callbacks = []

            def record(hits):
                callbacks.append([hit.id for hit in hits[0]])

            future = collection.search(
                [[0.2, 0.0]], "v", {"metric_type": "L2"}, 2, _async=True, _callback=record, timeout=10
            )
            cursor = client.query_iterator(docs, filter="id < 1004", batch_size=2, output_fields=["id"])
            try:
                page = cursor.next()
                assert ids(client.execute_dql([search(docs)])[0]) == [[1000, 1001]]
                assert [hit.id for hit in future.result()[0]] == [1000, 1001]
                assert callbacks == [[1000, 1001]]
                assert sorted(row["id"] for row in page + cursor.next()) == [1000, 1001, 1002, 1003]
                assert not cursor.next()
            finally:
                cursor.close()
        finally:
            pymilvus.connections.remove_connection(alias)
