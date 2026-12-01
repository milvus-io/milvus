"""Verify worker exit for Search canceled through the native Python client."""

import json
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from os import environ
from time import monotonic, sleep, time
from uuid import uuid4

import pytest
from common.common_type import CaseLabel
from milvus_client.running_requests_checkpoints import checkpoint_pod
from milvus_client.running_requests_helpers import TOPK, management_records, search_collection
from pymilvus import MilvusClient, MilvusException


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("stage", ["waiting", "computing", "compute_log"])
def test_python_long_search_worker_exit(stage, token):
    uris = environ.get("MILVUS_RUNNING_REQUEST_PROXY_URIS", "").split()
    if not uris:
        pytest.skip("Requires two direct Proxy URIs and the T14 checkpoint image")
    assert len(uris) == len(set(uris)) == 2, uris
    assert not environ.get("PYTEST_XDIST_WORKER"), "The T14 checkpoint requires serial execution"
    worker = checkpoint_pod("querynode")
    proxy = checkpoint_pod("proxy") if stage == "compute_log" else None
    root = "/tmp/milvus-rr19"
    trace = uuid4().hex
    collection = f"rr_t14_{trace}"
    reason = f"t14-{stage}-{trace}"
    gate_files = [f"{root}/{name}" for name in ("t14.json", "t14-start.jsonl", "t14-exit.jsonl", "t14.release")]

    def wait_for(read, description):
        deadline = monotonic() + 30
        while monotonic() < deadline:
            value = read()
            if value:
                return value
            sleep(0.1)
        pytest.fail(f"Missing {description} for trace {trace}")

    def events(event):
        response = worker.run("cat", f"{root}/t14-{event}.jsonl", check=False)
        if response.returncode:
            assert "No such file" in response.stderr, response.stderr
            return []
        parsed = [json.loads(line) for line in response.stdout.splitlines() if line.strip()]
        return [row for row in parsed if row["trace_id"] == trace]

    with ExitStack() as cleanup:
        app, operator = (MilvusClient(uri, token=token, dedicated=True) for uri in uris)
        cleanup.callback(app.close)
        cleanup.callback(operator.close)
        vectors = cleanup.enter_context(search_collection(app, collection))
        target_vectors = vectors[:-1]

        def search(data, **kwargs):
            return app.search(collection, data, anns_field="vector", limit=TOPK,
                              search_params={"metric_type": "L2"}, consistency_level="Eventually",
                              timeout=90, **kwargs)

        def records():
            return management_records(operator, collection_name=collection)

        baseline = search(vectors)
        config = {"collection_id": int(app.describe_collection(collection)["collection_id"]),
                  "expires": int(time()) + 120, "stage": stage, "nq": len(target_vectors)}
        worker.run("mkdir", "-p", root)
        worker.run("sh", "-c", 'set -C; test ! -e "$2" && test ! -e "$3" && test ! -e "$4" && cat > "$1"',
                   "sh", *gate_files, input_text=json.dumps(config))
        cleanup.callback(worker.run, "rm", "-f", *gate_files)
        pool = cleanup.enter_context(ThreadPoolExecutor(max_workers=2))
        target = pool.submit(search, target_vectors, client_request_id=trace)
        control = pool.submit(search, vectors)

        row, = wait_for(lambda: [item for item in records() if item.trace_id == trace], "List record")
        assert row.type == "Search" and row.cancellable and row.nq == len(target_vectors), row
        started, = wait_for(lambda: events("start"), "worker start")
        assert started["stage"] == stage and started["task_id"], started
        prefix = f"{root}/native-{started['task_id']}"
        if stage == "compute_log":
            cleanup.callback(worker.run, "rm", "-f", *(f"{prefix}.{ext}" for ext in
                             ("entered.json", "canceled.json", "released.json", "release")))
            checkpoint = json.loads(worker.wait_for_file(f"{prefix}.entered.json"))
            assert checkpoint["trace_id"] == trace and checkpoint["position"] == "between_vector_batches"
            assert checkpoint["completed_queries"] == 1
            assert checkpoint["remaining_queries"] == len(target_vectors) - 1

        assert not target.done() and not events("exit")
        result = operator.cancel_requests([row.request_id], reason=reason, timeout=10)
        assert [item.request_id for item in result.canceled] == [row.request_id], result
        assert not result.not_found and not result.undetermined, result
        with pytest.raises(MilvusException) as error:
            target.result(timeout=30)
        assert error.value.code == 3002 and reason in error.value.message
        stopped, = wait_for(lambda: events("exit"), "worker exit")
        for field in ("task_id", "node_id", "clock_id"):
            assert started[field] and started[field] == stopped[field], (started, stopped)
        assert stopped["canceled"] and not stopped["completed_normally"], stopped
        assert started["started_at"] < stopped["exited_at"], stopped
        if stage == "waiting":
            assert stopped["wait_ended_by_cancel"], stopped
            assert started["started_at"] < stopped["cancel_arrived_at"] <= stopped["exited_at"], stopped
        else:
            assert started["exclusive_execution"] and stopped["exclusive_execution"], stopped
            wait_for(lambda: any(
                f"[{trace}]" in line and "[CGO] [exec/Driver.cpp:" in line
                and "Operator::GetOutput failed" in line and "cancelled by the caller" in line
                for line in worker.logs().splitlines()
            ), "C++ cancellation log")
        if stage == "compute_log":
            def audits():
                return [line for line in proxy.logs().splitlines()
                        if trace in line and reason in line
                        and '["request canceled by operator"]' in line
                        and f"[requestID={row.request_id}]" in line and "[servedByProxyID=" not in line]

            assert len(wait_for(audits, "owning Proxy cancellation audit")) == 1
            canceled = json.loads(worker.wait_for_file(f"{prefix}.canceled.json"))
            assert canceled["trace_id"] == trace and canceled["canceled"], canceled
            assert worker.run("test", "!", "-e", f"{prefix}.released.json", check=False).returncode == 0
        assert len(events("start")) == 1, "Unexpected worker restart"
        actual = control.result(timeout=90)
        assert len(actual) == len(baseline)
        for hits, expected in zip(actual, baseline):
            assert [hit["id"] for hit in hits] == [hit["id"] for hit in expected]
            assert [hit["distance"] for hit in hits] == pytest.approx([hit["distance"] for hit in expected])
        assert not records()
