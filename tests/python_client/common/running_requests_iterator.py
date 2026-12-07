"""Cancel individual in-flight iterator batch RPCs."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from uuid import uuid4

import pytest
from common.running_requests import DIM, management_records, search_collection, wait_for_requests
from common.running_requests import management_clients as management_clients
from common.running_requests import running_requests_endpoint as running_requests_endpoint
from common.running_requests_transport import management_call
from pymilvus import MilvusException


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
        batch_size = 8192 if kind == "Search" else 16384

        def page_ids(page):
            ids = list(page.ids()) if kind == "Search" else [row["id"] for row in page]
            assert len(ids) == batch_size
            assert len(set(ids)) == batch_size
            return ids

        first = reference.next()
        first_ids = page_ids(first)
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
            else:
                # QueryIterator advances by primary key on this unchanged collection.
                assert actual_ids == expected_ids
                for row, baseline_row in zip(actual, expected):
                    assert len(row["vector"]) == len(baseline_row["vector"]) == DIM
                    assert row["vector"] == baseline_row["vector"], f"Wrong vector for ID {row['id']}"

        assert_page(first, first_ids, baseline_first)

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
        assert_page(following, following_ids, baseline_next)
