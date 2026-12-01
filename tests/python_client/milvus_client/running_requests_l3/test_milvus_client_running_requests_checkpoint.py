"""Functional cancellation states and internal tasks on a checkpoint image."""

import json
from concurrent.futures import ThreadPoolExecutor
from os import environ
from uuid import uuid4

import pytest
import requests
from common.common_type import CaseLabel
from milvus_client.running_requests_checkpoints import checkpoint_pod
from milvus_client.running_requests_helpers import TOPK, management_records, search_collection, search_for_management
from pymilvus import MilvusClient, MilvusException


@pytest.fixture
def checkpoint_clients(token):
    pod = checkpoint_pod("proxy")
    uri = environ.get("MILVUS_RUNNING_REQUEST_CHECKPOINT_PROXY_URI")
    if not uri:
        pytest.skip("Requires the direct URI for the configured checkpoint Proxy Pod")
    app = MilvusClient(uri=uri, token=token, dedicated=True)
    try:
        yield pod, app, uri.rstrip("/")
    finally:
        app.close()


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("state", ["Queued", "Running"])
@pytest.mark.parametrize("transport", ["python", "rest"])
def test_checkpoint_cancel_and_repeat_while_request_exit_is_held(state, transport, checkpoint_clients, token):
    pod, app, uri = checkpoint_clients
    collection = f"running_requests_l1_{uuid4().hex}"
    prefix = "queued-" if state == "Queued" else ""
    gate = f"/tmp/milvus-rr-t04-{prefix}{collection}"
    reason = f"checkpoint-cancel-{uuid4().hex}"

    def cancel(request_id):
        if transport == "python":
            result = app.cancel_requests([request_id], reason=reason, timeout=10)
            assert result.node_results and all(node.answered and not node.unimplemented for node in result.node_results)
            return [(row.request_id, row.state) for row in result.canceled], result.not_found, result.undetermined

        headers = {"Authorization": f"Bearer {token}"} if token else {}
        response = requests.post(
            f"{uri}/v2/vectordb/requests/running/cancel",
            headers=headers,
            json={"requestIds": [request_id], "reason": reason},
            timeout=10,
        )
        response.raise_for_status()
        body = response.json()
        assert body["code"] == 0, body
        data = body["data"]
        assert data["nodeResults"] and all(
            node["code"] == 0 and not node["unimplemented"] for node in data["nodeResults"]
        )
        return (
            [(row["requestId"], row["state"]) for row in data["canceled"] or []],
            data["notFound"] or [],
            data["undetermined"] or [],
        )

    def records():
        return management_records(app, collection_name=collection)

    with search_collection(app, collection) as vectors, ThreadPoolExecutor(max_workers=1) as pool:
        with pod.arm(gate):
            if state == "Queued":
                call = pool.submit(app.query, collection, filter="id == 0", timeout=90)
            else:
                call = pool.submit(search_for_management, app, collection, vectors, "id >= 0")
            request_id = pod.wait_for_file(f"{gate}.reached")
            snapshot = records()
            assert [(row.request_id, row.state) for row in snapshot] == [(request_id, state)], snapshot
            if state == "Queued":
                assert snapshot[0].queued_ms == 0 and not snapshot[0].task_ids
            for expected in (state, "Canceling"):
                assert cancel(request_id) == ([(request_id, expected)], [], [])
                assert [(row.request_id, row.state) for row in records()] == [(request_id, "Canceling")]
        with pytest.raises(MilvusException) as error:
            call.result(timeout=90)
        assert error.value.code == 3002 and reason in error.value.message
        assert not records()
        assert cancel(request_id) == ([], [request_id], [])


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("path", ["requery", "search_by_id", "retry"])
def test_checkpoint_cancel_preserves_request_identity_across_internal_tasks(path, checkpoint_clients):
    pod, app, _ = checkpoint_clients
    collection = f"running_requests_l1_{uuid4().hex}"
    gate = f"/tmp/milvus-rr-t12-{path}-{collection}"
    reason = f"internal-cancel-{uuid4().hex}"
    trace_id = uuid4().hex

    def event(phase):
        return json.loads(pod.wait_for_file(f"{gate}.{phase}"))

    def invoke(vectors):
        options = {"anns_field": "vector", "limit": TOPK, "search_params": {"metric_type": "L2"}, "timeout": 90}
        if path == "search_by_id":
            return app.search(collection, ids=[0, 1], client_request_id=trace_id, **options)
        fields = ["vector"] if path == "requery" else []
        return app.search(collection, vectors[:2], output_fields=fields, client_request_id=trace_id, **options)

    with search_collection(app, collection) as vectors, ThreadPoolExecutor(max_workers=2) as pool:
        control_collection = f"{collection}_control"
        with search_collection(app, control_collection) as control_vectors:
            baseline = search_for_management(app, control_collection, control_vectors[:1], "id >= 0")
            control = pool.submit(search_for_management, app, control_collection, control_vectors[:1], "id >= 0")
            with pod.arm(gate, cleanup=("advance", "before", "during", "exit", "retry", "unexpected")):
                call = pool.submit(invoke, vectors)
                before = event("before")
                request_id = before["request_id"]
                rows = management_records(app, collection_name=collection)
                assert [row.request_id for row in rows] == [request_id], rows
                assert before["task_id"] in before["task_ids"]
                assert set(rows[0].task_ids) == set(before["task_ids"])
                pod.run("touch", f"{gate}.advance")
                during = event("during")
                assert during["request_id"] == request_id and during["task_id"] in during["task_ids"], during
                rows = management_records(app, collection_name=collection)
                assert [row.request_id for row in rows] == [request_id], rows
                assert set(rows[0].task_ids) == set(during["task_ids"])
                assert rows[0].trace_id == trace_id
                if path == "retry":
                    first = event("retry")
                    assert first["request_id"] == request_id and first["task_id"] != during["task_id"], first

                canceled = app.cancel_requests([request_id], reason=reason, timeout=10)
                assert [row.request_id for row in canceled.canceled] == [request_id], canceled
                assert canceled.not_found == canceled.undetermined == [], canceled
                # The first gate must be released before observing the task exit.
                pod.run("rm", "-f", f"{gate}.armed")
                with pytest.raises(MilvusException) as error:
                    call.result(timeout=90)
                assert error.value.code == 3002 and reason in error.value.message
                exited = event("exit")
                assert exited["request_id"] == request_id and exited["task_id"] == during["task_id"], exited
                assert exited["canceled"] is True
                assert pod.run("test", "-e", f"{gate}.unexpected", check=False).returncode == 1
            assert not management_records(app, collection_name=collection)
            actual = control.result(timeout=90)
            assert len(actual) == len(baseline)
            assert [[hit["id"] for hit in hits] for hits in actual] == [
                [hit["id"] for hit in hits] for hits in baseline
            ]
            for hits, expected in zip(actual, baseline):
                assert [hit["distance"] for hit in hits] == pytest.approx([hit["distance"] for hit in expected])
            assert not management_records(app, collection_name=control_collection)
