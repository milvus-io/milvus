"""Cancel individual in-flight iterator batch RPCs."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from uuid import uuid4

import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import DIM, management_records, search_collection, wait_for_requests
from milvus_client.running_requests_helpers import management_clients as management_clients
from milvus_client.running_requests_l3.running_requests_management_transport import management_call
from pymilvus import MilvusException


@pytest.mark.tags(CaseLabel.L1)
@pytest.mark.parametrize("transport", ["python", "rest"])
@pytest.mark.parametrize("kind", ["Search", "Query"], ids=["search-iterator", "query-iterator"])
def test_cancel_iterator_batch_preserves_independent_iterator(
    kind, management_clients, monkeypatch, transport, host, port, token, *, finish_checkpoint=None
):
    app, operator = management_clients
    collection = f"running_requests_iterator_{uuid4().hex}"
    expr = f"id >= -{int(uuid4().hex[:7], 16)}"
    reason = f"iterator-batch-{uuid4().hex}"

    with search_collection(app, collection) as vectors, ExitStack() as resources:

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
        baseline = reference.next()
        assert len(baseline) > 0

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
        assert len(following) > 0
        if kind == "Search":
            assert set(baseline.ids()).isdisjoint(following.ids())
        else:
            assert {row["id"] for row in baseline}.isdisjoint(row["id"] for row in following)
            assert all(len(row["vector"]) == DIM for row in following)
