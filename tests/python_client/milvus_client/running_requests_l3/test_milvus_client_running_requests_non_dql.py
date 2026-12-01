"""Prove a List RPC overlaps an Insert or CreateIndex on the server."""

import re
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from os import environ
from threading import Barrier, Event
from time import monotonic, sleep
from uuid import uuid4

import pytest
import requests
from common.common_type import CaseLabel
from milvus_client.running_requests_helpers import DIM
from milvus_client.running_requests_l3.test_milvus_client_running_requests_checkpoint import (
    checkpoint_clients as checkpoint_clients,
)
from pymilvus import DataType

ACCESS_LINE = re.compile(
    r"\[T02-RPC\] \[([0-9a-f]{32})\] "
    r"\[(Insert|CreateIndex|ListRunningRequests|/v2/vectordb/requests/running/list)\] "
    r"\[([^\]]+)\] \[([^\]]+)\]"
)


@pytest.mark.tags(CaseLabel.L3)
@pytest.mark.parametrize("operation", ["Insert", "CreateIndex"])
@pytest.mark.parametrize("transport", ["python", "rest"])
def test_running_request_list_excludes_inflight_non_dql(operation, transport, checkpoint_clients, token):
    if environ.get("MILVUS_RUNNING_REQUEST_ACCESS_LOG") != "1":
        pytest.skip("Requires the correlated T02 Proxy access-log format")
    pod, app, uri = checkpoint_clients
    method = "ListRunningRequests" if transport == "python" else "/v2/vectordb/requests/running/list"
    headers = {"Authorization": f"Bearer {token}"} if token else {}

    def sample(collection, trace):
        if transport == "python":
            result = app.list_running_requests(collection_name=collection, client_request_id=trace, timeout=10)
            assert result.complete and result.node_results, result
            return result.requests
        reply = requests.post(
            f"{uri}{method}",
            headers={**headers, "traceparent": f"00-{trace}-{uuid4().hex[:16]}-01"},
            json={"collectionName": collection},
            timeout=10,
        )
        reply.raise_for_status()
        body = reply.json()
        assert body["code"] == 0, body
        data = body["data"]
        assert data["nodeResults"] and all(
            node["code"] == 0 and not node["unimplemented"] for node in data["nodeResults"]
        ), data
        return data["requests"] or []

    schema = app.create_schema(auto_id=False, enable_dynamic_field=False)
    schema.add_field("id", DataType.INT64, is_primary=True)
    schema.add_field("vector", DataType.FLOAT_VECTOR, dim=DIM)
    indexes = app.prepare_index_params()
    indexes.add_index("vector", index_type="FLAT", metric_type="L2")
    data = [{"id": i, "vector": [0.5] * DIM} for i in range(32_768)] if operation == "Insert" else []
    samplers = 1 if operation == "Insert" else 4

    for _ in range(4 if operation == "Insert" else 12):
        collection = f"running_requests_non_dql_{uuid4().hex}"
        rpc_id = uuid4().hex
        app.create_collection(collection, schema=schema, timeout=30)
        try:
            ready = Barrier(samplers + 1)
            done = Event()

            def sample_until_done():
                observations = {}
                ready.wait(timeout=10)
                while not done.is_set():
                    trace = uuid4().hex
                    observations[trace] = sample(collection, trace)
                return observations

            with ThreadPoolExecutor(max_workers=samplers) as pool:
                futures = [pool.submit(sample_until_done) for _ in range(samplers)]
                try:
                    ready.wait(timeout=10)
                    if operation == "Insert":
                        result = app.insert(collection, data, timeout=90, client_request_id=rpc_id)
                        assert result["insert_count"] == len(data)
                    else:
                        app.create_index(collection, indexes, sync=False, timeout=90, client_request_id=rpc_id)
                finally:
                    done.set()
                snapshots = {key: value for future in futures for key, value in future.result().items()}

            keys = {(rpc_id, operation)} | {(trace, method) for trace in snapshots}
            deadline = monotonic() + 15
            while True:
                spans = {}
                for trace, endpoint, start, end in ACCESS_LINE.findall(pod.logs()):
                    key = trace, endpoint
                    if key in keys:
                        bounds = tuple(datetime.strptime(value, "%Y/%m/%d %H:%M:%S.%f %z") for value in (start, end))
                        spans.setdefault(key, []).append(bounds)
                if keys <= spans.keys() or monotonic() >= deadline:
                    break
                sleep(0.2)
            assert keys <= spans.keys(), f"Missing correlated access logs for {keys - spans.keys()}"
            assert all(len(items) == 1 for items in spans.values()), spans
            ((rpc_start, rpc_end),) = spans[(rpc_id, operation)]
            for trace, snapshot in snapshots.items():
                ((list_start, list_end),) = spans[(trace, method)]
                if rpc_start < list_start <= list_end < rpc_end:
                    assert not snapshot, f"{operation} appeared in a List taken during its server RPC: {snapshot}"
                    return
        finally:
            app.drop_collection(collection, timeout=60)
    pytest.fail(f"No List RPC was fully inside the server's {operation} interval")
