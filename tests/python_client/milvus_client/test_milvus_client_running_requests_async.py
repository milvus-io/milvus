"""Async PyMilvus running-request contract coverage."""

import asyncio
from contextlib import AsyncExitStack
from uuid import uuid4

import pytest
from common.common_type import CaseLabel
from common.running_requests import NQ, TOPK, search_collection
from common.running_requests import management_clients as management_clients
from common.running_requests import running_requests_endpoint as running_requests_endpoint
from pymilvus import AsyncMilvusClient, MilvusException
from pymilvus.exceptions import ParamError


@pytest.mark.tags(CaseLabel.L1)
def test_async_list_and_cancel_search_without_retry(
    running_requests_endpoint, host, port, token, management_clients, monkeypatch
):
    app, _ = management_clients
    collection = f"running_requests_async_{uuid4().hex}"
    reason = f"async-cancel-{uuid4().hex}"
    uri = f"{running_requests_endpoint}"

    async def exercise(vectors):
        async with AsyncExitStack() as resources:
            connection_options = dict(
                uri=uri, token=token, dedicated=True, grpc_options={"grpc.use_local_subchannel_pool": 1}
            )
            caller = AsyncMilvusClient(**connection_options)
            resources.push_async_callback(caller.close)
            operator = AsyncMilvusClient(**connection_options)
            resources.push_async_callback(operator.close)

            caller_handler = await caller._get_connection()
            operator_handler = await operator._get_connection()
            assert caller_handler is not operator_handler

            def unexpected_cancel_rpc(*args, **kwargs):
                pytest.fail("Empty IDs must be rejected before issuing a Cancel RPC")

            with monkeypatch.context() as patch:
                patch.setattr(operator_handler._async_stub, "CancelRequests", unexpected_cancel_rpc)
                with pytest.raises(ParamError) as invalid:
                    await operator.cancel_requests([], timeout=10)
            assert invalid.value.code == 1

            options = dict(anns_field="vector", limit=TOPK, search_params={"metric_type": "L2"})
            baseline = await caller.search(collection, vectors[:1], timeout=90, **options)
            assert len(baseline) == 1 and len(baseline[0]) == TOPK, baseline
            search_stub = caller_handler._async_stub
            search_rpc = search_stub.Search
            attempts = []

            def counted_search(*args, **kwargs):
                attempts.append(1)
                return search_rpc(*args, **kwargs)

            monkeypatch.setattr(search_stub, "Search", counted_search)

            async def records():
                result = await operator.list_running_requests(collection_name=collection, timeout=10)
                assert result.complete and result.node_results, result
                return result.requests

            search = asyncio.create_task(
                caller.search(
                    collection,
                    vectors,
                    anns_field="vector",
                    limit=TOPK,
                    search_params={"metric_type": "L2"},
                    timeout=90,
                )
            )
            try:
                deadline = asyncio.get_running_loop().time() + 30
                while asyncio.get_running_loop().time() < deadline:
                    rows = await records()
                    if rows:
                        assert len(rows) == 1, rows
                        break
                    if search.done():
                        await search
                        pytest.fail("Search completed before async List captured it")
                    await asyncio.sleep(0.02)
                else:
                    pytest.fail("Async List did not capture the Search")

                row = rows[0].to_dict()
                request_id = row["request_id"]
                assert isinstance(request_id, str) and request_id
                assert row["type"] == "Search" and row["nq"] == NQ and row["topk"] == TOPK
                assert type(row["elapsed_ms"]) is int and row["elapsed_ms"] >= 0
                assert isinstance(row["task_ids"], list) and all(type(task) is int for task in row["task_ids"])
                canceled = await operator.cancel_requests([request_id], reason=reason, timeout=10)
                assert [item.request_id for item in canceled.canceled] == [request_id], canceled
                assert canceled.not_found == canceled.undetermined == [], canceled
                with pytest.raises(MilvusException) as error:
                    await search
                assert error.value.code == 3002 and reason in error.value.message
                assert len(attempts) == 1
                assert all(item.request_id != request_id for item in await records())
                control = await caller.search(collection, vectors[:1], timeout=90, **options)
                assert len(control) == len(baseline) == 1
                for actual, expected in zip(control, baseline):
                    assert [hit["id"] for hit in actual] == [hit["id"] for hit in expected]
                    assert [hit["distance"] for hit in actual] == pytest.approx([hit["distance"] for hit in expected])
            finally:
                if not search.done():
                    search.cancel()
                    await asyncio.gather(search, return_exceptions=True)

    with search_collection(app, collection) as vectors:
        asyncio.run(exercise(vectors))
