"""Verify that canceling one HybridSearch stops both QueryNode child tasks."""

import json
from concurrent.futures import ThreadPoolExecutor
from os import environ
from time import monotonic, sleep, time
from uuid import uuid4

import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_checkpoints import checkpoint_pod
from milvus_client.running_requests_helpers import TOPK, management_records, search_collection
from milvus_client.running_requests_l3.test_milvus_client_running_requests_checkpoint import (
    checkpoint_clients as checkpoint_clients,
)
from pymilvus import AnnSearchRequest, MilvusException, RRFRanker

CHILD_GATE = "/tmp/milvus-rr19/t12"


@pytest.mark.tags(CaseLabel.L3)
def test_checkpoint_hybrid_cancel_stops_both_children(checkpoint_clients):
    proxy, app, _ = checkpoint_clients
    node = checkpoint_pod("querynode")
    assert not environ.get("PYTEST_XDIST_WORKER"), "The HybridSearch checkpoint uses a shared QueryNode gate"
    collection = f"running_requests_l1_{uuid4().hex}"
    proxy_gate = f"/tmp/milvus-rr-t12-hybrid-{collection}"
    reason = f"hybrid-checkpoint-{uuid4().hex}"
    fields = ("vector", "vector_b")

    def child_events(phase):
        reply = node.run("cat", f"{CHILD_GATE}-{phase}.jsonl", check=False)
        if reply.returncode:
            assert reply.returncode == 1 and "No such file" in reply.stderr, reply.stderr
            return []
        return [json.loads(line) for line in reply.stdout.splitlines() if line]

    def wait_children(phase):
        deadline = monotonic() + 30
        while monotonic() < deadline:
            rows = child_events(phase)
            if len(rows) >= 2:
                assert len(rows) == 2, rows
                return rows
            sleep(0.1)
        pytest.fail(f"Expected both HybridSearch child {phase} events")

    def hybrid(data):
        requests = [AnnSearchRequest(data, field, {"metric_type": "L2"}, limit=TOPK) for field in fields]
        return app.hybrid_search(collection, requests, RRFRanker(), limit=TOPK, timeout=90)

    with search_collection(app, collection, fields=fields) as vectors, ThreadPoolExecutor(max_workers=1) as pool:
        expected = hybrid(vectors[:1])[0]
        assert len(expected) == TOPK
        config = {
            "collection_id": int(app.describe_collection(collection, timeout=15)["collection_id"]),
            "expires": int(time()) + 120,
        }
        files = [f"{CHILD_GATE}{ext}" for ext in (".json", "-start.jsonl", "-exit.jsonl")]
        node.run("mkdir", "-p", "/tmp/milvus-rr19")
        node.run("rm", "-f", *files)
        node.run("tee", f"{CHILD_GATE}.json", input_text=json.dumps(config))
        try:
            with proxy.arm(proxy_gate, cleanup=("advance", "before", "during", "exit", "unexpected")):
                call = pool.submit(hybrid, vectors[:2])
                before = json.loads(proxy.wait_for_file(f"{proxy_gate}.before"))
                request_id = before["request_id"]
                proxy.run("touch", f"{proxy_gate}.advance")
                during = json.loads(proxy.wait_for_file(f"{proxy_gate}.during"))
                assert during["request_id"] == request_id
                snapshot = management_records(app, collection_name=collection)
                assert [row.request_id for row in snapshot] == [request_id], snapshot
                assert snapshot[0].type == "HybridSearch" and snapshot[0].nq == 4
                assert set(snapshot[0].task_ids) == set(during["task_ids"])
                started = wait_children("start")
                assert len({row["task_id"] for row in started}) == 2, started
                canceled = app.cancel_requests([request_id], reason=reason, timeout=10)
                assert [row.request_id for row in canceled.canceled] == [request_id], canceled
                assert canceled.not_found == canceled.undetermined == [], canceled
                proxy.run("rm", "-f", f"{proxy_gate}.armed")
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=90)
                assert error.value.code == 3002 and reason in error.value.message
                exited = wait_children("exit")
                assert all(row["canceled"] for row in exited), exited
                assert {(row["task_id"], row["trace_id"]) for row in started} == {
                    (row["task_id"], row["trace_id"]) for row in exited
                }
                assert len(child_events("start")) == 2
                assert not management_records(app, collection_name=collection)
        finally:
            node.run("rm", "-f", *files)
        actual = hybrid(vectors[:1])[0]
        assert [row["id"] for row in actual] == [row["id"] for row in expected]
        assert [row["distance"] for row in actual] == pytest.approx([row["distance"] for row in expected])
