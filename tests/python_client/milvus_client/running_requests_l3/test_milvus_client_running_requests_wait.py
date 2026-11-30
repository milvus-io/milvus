"""Controlled QueryNode wait cancellation on a checkpoint image."""

import re
from concurrent.futures import ThreadPoolExecutor
from time import monotonic, sleep
from uuid import uuid4

import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_checkpoints import checkpoint_pod
from milvus_client.running_requests_helpers import (
    TOPK,
    management_records,
    search_collection,
    search_for_management,
)
from milvus_client.running_requests_helpers import management_clients as management_clients
from pymilvus import MilvusException

WAIT_IDENTITY = re.compile(r"\[segmentID=(\d+)\].*\[spanID=([0-9a-f]+)\]")


@pytest.mark.tags(CaseLabel.L3)
def test_cancel_releases_querynode_segment_wait(management_clients):
    node = checkpoint_pod("querynode")
    app, operator = management_clients
    collection = f"running_requests_l1_{uuid4().hex}"
    trace_id = uuid4().hex
    gate = f"/tmp/milvus-rr-t14-{trace_id}"
    reason = f"querynode-wait-{trace_id}"
    expr = "id >= 0"

    def trace_lines():
        return [line for line in node.logs().splitlines() if trace_id in line]

    def wait_for_log(message, timeout):
        deadline = monotonic() + timeout
        while monotonic() < deadline:
            match = next((line for line in trace_lines() if message in line), None)
            if match:
                return match
            sleep(0.1)
        pytest.fail(f"QueryNode did not report {message} for trace {trace_id}")

    with search_collection(app, collection) as vectors:
        baseline = search_for_management(operator, collection, vectors[:1], expr)[0]
        assert len(baseline) == TOPK
        with ThreadPoolExecutor(max_workers=1) as pool, node.arm(gate):
            call = pool.submit(
                app.search,
                collection,
                vectors[:1],
                anns_field="vector",
                filter=expr,
                limit=TOPK,
                search_params={"metric_type": "L2"},
                timeout=30,
                client_request_id=trace_id,
            )
            entered = wait_for_log("T14 segment wait entered", 10)
            assert not call.done()
            rows = management_records(operator, collection_name=collection)
            match = [row for row in rows if row.trace_id == trace_id]
            assert len(match) == 1 and match[0].type == "Search" and match[0].cancellable, rows
            request_id = match[0].request_id
            canceled = operator.cancel_requests([request_id], reason=reason, timeout=10)
            assert [row.request_id for row in canceled.canceled] == [request_id], canceled
            assert canceled.not_found == canceled.undetermined == [], canceled
            with pytest.raises(MilvusException) as error:
                call.result(timeout=30)
            assert error.value.code == 3002 and reason in error.value.message
            exited = wait_for_log("T14 segment wait exited on cancellation", 18)
            before, after = WAIT_IDENTITY.search(entered), WAIT_IDENTITY.search(exited)
            assert before is not None and after is not None and before.groups() == after.groups(), (entered, exited)
            assert "context canceled" in exited
            assert not any('["search segment..."]' in line or "PhyVectorSearchNode" in line for line in trace_lines())
            assert not management_records(operator, collection_name=collection)

        actual = search_for_management(operator, collection, vectors[:1], expr)[0]
        assert [hit["id"] for hit in actual] == [hit["id"] for hit in baseline]
        assert [hit["distance"] for hit in actual] == pytest.approx([hit["distance"] for hit in baseline])
